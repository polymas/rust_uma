use std::{
    collections::HashMap,
    io,
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

use reqwest::Client;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::watch;
use tracing::{info, warn};

use crate::{
    config::Config,
    model::MarketEnrichment,
    stats::Stats,
    storage::{Storage, StorageError},
};

struct CatalogEntry {
    market: Arc<MarketEnrichment>,
    /// Day (since the Unix epoch) Gamma last listed this market in any sync
    /// pass — what `Catalog::evict_unseen` keys on.
    seen_day: u32,
}

#[derive(Default)]
struct CatalogIndexes {
    by_condition: HashMap<[u8; 32], CatalogEntry>,
    market_to_condition: HashMap<u64, [u8; 32]>,
    /// Highest Gamma market id ever upserted — the stop point for
    /// `sync_newest_markets` (Gamma ids are assigned in creation order).
    max_market_id: u64,
    /// Gamma event id -> the base condition id (sub-market index zeroed) of
    /// its V3 Neg Risk conditions. An atomic Neg Risk request only names the
    /// event, and the sub-markets are then found by index (`atomic_group`).
    /// `None` marks an event Gamma listed with two different bases: never
    /// resolved.
    event_base: HashMap<u64, Option<[u8; 32]>>,
    /// Set whenever `event_base` changes; cleared by `take_event_links`.
    event_base_dirty: bool,
}

/// Result of looking up every sub-market of a Gamma event.
#[derive(Debug)]
pub enum AtomicGroup {
    /// Every sub-market, ordered by index (`[i]` has condition index `i`).
    Found(Vec<Arc<MarketEnrichment>>),
    /// The event is not linked, or a sub-market is missing or malformed.
    Incomplete,
    /// More sub-markets than the caller's limit.
    TooLarge,
}

/// Byte range of the sub-market count in a V3 condition id.
const V3_ARITY: std::ops::Range<usize> = 17..19;
/// Byte range of the sub-market index in a V3 condition id.
const V3_INDEX: std::ops::Range<usize> = 29..31;

/// The base of a V3 Neg Risk condition id (`0x02…`): the id with the
/// sub-market index zeroed. `None` for any other id.
fn v3_neg_risk_base(condition_id: &[u8; 32]) -> Option<[u8; 32]> {
    if condition_id[0] != 2 || !crate::uma::events::is_v3_condition_id(condition_id) {
        return None;
    }
    let mut base = *condition_id;
    base[V3_INDEX].fill(0);
    Some(base)
}

pub struct Catalog {
    indexes: RwLock<CatalogIndexes>,
}

/// Rows loaded from a `catalog.bin` without last-seen days (written before
/// eviction existed) expire this many days after the upgrade unless Gamma
/// lists them again. Two days is ~8 full reconciliation walks at the default
/// 6h interval: enough that a live market is not lost to one walk Gamma's
/// pagination happened to drop it from, short enough that the backlog (3.1M
/// rows / 409 MB in production on 2026-11-18, ~85% of them long closed) is
/// gone within days instead of a full retention period.
const LEGACY_GRACE_DAYS: u64 = 2;

/// Removals per write-lock hold in `Catalog::evict_unseen`. The hot path's
/// `resolve()` waits on that lock, so the purge is cut into sub-millisecond
/// slices instead of one hold over millions of rows.
const EVICT_CHUNK: usize = 2048;

/// Days since the Unix epoch (UTC).
pub fn today_day() -> u32 {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default();
    (secs / 86_400) as u32
}

/// What one `Catalog::evict_unseen` call did.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Eviction {
    /// Rows removed.
    pub evicted: usize,
    /// Rows Gamma listed on or after `fresh_day` — the size of the set the
    /// walk that just finished confirmed.
    pub fresh: usize,
    /// True when stale rows existed but `fresh` was below the caller's floor,
    /// so nothing was removed.
    pub skipped: bool,
}

impl Catalog {
    /// Every market counts as seen today. For tests and callers without
    /// stored last-seen days; production startup uses `from_stored`.
    pub fn new(markets: Vec<MarketEnrichment>) -> Self {
        let catalog = Self {
            indexes: RwLock::new(CatalogIndexes::default()),
        };
        let today = today_day();
        for market in markets {
            catalog.upsert_seen(market, today);
        }
        catalog
    }

    /// Builds the catalog from `Storage::load_catalog_rows`. Rows without a
    /// stored last-seen day get one that expires `LEGACY_GRACE_DAYS` from now
    /// under `retention_days` (see that constant).
    pub fn from_stored(rows: Vec<(MarketEnrichment, Option<u32>)>, retention_days: u64) -> Self {
        let today = today_day();
        let legacy_day =
            today.saturating_sub(retention_days.saturating_sub(LEGACY_GRACE_DAYS) as u32);
        let catalog = Self {
            indexes: RwLock::new(CatalogIndexes::default()),
        };
        {
            let mut indexes = catalog.indexes.write().unwrap_or_else(|e| e.into_inner());
            indexes.by_condition.reserve(rows.len());
            indexes.market_to_condition.reserve(rows.len());
        }
        for (market, seen_day) in rows {
            // `.min(today)`: a day from the future (clock stepped back since
            // the file was written) must not make a row immortal.
            catalog.upsert_seen(market, seen_day.unwrap_or(legacy_day).min(today));
        }
        catalog
    }

    pub fn get(&self, condition_id: &[u8; 32]) -> Option<Arc<MarketEnrichment>> {
        self.indexes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .by_condition
            .get(condition_id)
            .map(|entry| entry.market.clone())
    }

    pub fn get_by_market_id(&self, market_id: u64) -> Option<Arc<MarketEnrichment>> {
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        indexes
            .market_to_condition
            .get(&market_id)
            .and_then(|condition_id| indexes.by_condition.get(condition_id))
            .map(|entry| entry.market.clone())
    }

    /// Records that Gamma lists `condition_id` under event `event_id`. Only a
    /// V3 Neg Risk condition id is kept; anything else is ignored.
    pub fn link_event(&self, event_id: u64, condition_id: &[u8; 32]) {
        let Some(base) = v3_neg_risk_base(condition_id) else {
            return;
        };
        if event_id == 0 {
            return;
        }
        // Read lock first: after the first listing this is a no-op, and the
        // Gamma walks call it for every market.
        {
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            match indexes.event_base.get(&event_id) {
                Some(Some(known)) if *known == base => return,
                Some(None) => return,
                _ => {}
            }
        }
        let mut indexes = self.indexes.write().unwrap_or_else(|e| e.into_inner());
        let slot = indexes.event_base.entry(event_id).or_insert(Some(base));
        if *slot != Some(base) {
            *slot = None;
        }
        indexes.event_base_dirty = true;
    }

    /// Every sub-market of Gamma event `event_id`, or why not. All-or-nothing:
    /// the count comes from the condition id itself, and each index from 0 to
    /// count - 1 must be in the catalog as a two-token Neg Risk market.
    pub fn atomic_group(&self, event_id: u64, max_markets: usize) -> AtomicGroup {
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let Some(Some(base)) = indexes.event_base.get(&event_id) else {
            return AtomicGroup::Incomplete;
        };
        let arity = u16::from_be_bytes([base[V3_ARITY.start], base[V3_ARITY.start + 1]]) as usize;
        if arity < 2 {
            return AtomicGroup::Incomplete;
        }
        if arity > max_markets {
            return AtomicGroup::TooLarge;
        }
        let mut markets = Vec::with_capacity(arity);
        for index in 0..arity as u16 {
            let mut condition_id = *base;
            condition_id[V3_INDEX].copy_from_slice(&index.to_be_bytes());
            match indexes.by_condition.get(&condition_id) {
                Some(entry) if entry.market.neg_risk && entry.market.token_ids.len() == 2 => {
                    markets.push(entry.market.clone());
                }
                _ => return AtomicGroup::Incomplete,
            }
        }
        AtomicGroup::Found(markets)
    }

    /// Event links to persist, if they changed since the last call. Links
    /// whose first sub-market has left the catalog are dropped here.
    pub fn take_event_links(&self) -> Option<Vec<(u64, [u8; 32])>> {
        let mut indexes = self.indexes.write().unwrap_or_else(|e| e.into_inner());
        if !std::mem::take(&mut indexes.event_base_dirty) {
            return None;
        }
        let CatalogIndexes {
            event_base,
            by_condition,
            ..
        } = &mut *indexes;
        event_base.retain(|_, base| base.is_none_or(|base| by_condition.contains_key(&base)));
        Some(
            event_base
                .iter()
                .filter_map(|(event_id, base)| Some((*event_id, (*base)?)))
                .collect(),
        )
    }

    /// Loads links saved by a previous run (`Storage::load_event_links`).
    pub fn restore_event_links(&self, links: Vec<(u64, [u8; 32])>) {
        let mut indexes = self.indexes.write().unwrap_or_else(|e| e.into_inner());
        for (event_id, base) in links {
            if v3_neg_risk_base(&base) == Some(base) {
                indexes.event_base.entry(event_id).or_insert(Some(base));
            }
        }
    }

    /// Resolves enrichment for a decoded UMA event, preferring `market_id`.
    ///
    /// Gamma's `condition_id` is authoritative for every Polymarket adapter
    /// (standard binary UmaCtfAdapter and Neg Risk alike), so a market_id hit
    /// is always correct and requires no on-chain call. `derived_condition_id`
    /// (the `keccak256(adapter, question_id, 2)` formula) only holds for
    /// standard binary adapters, so it is used purely as a fallback for the
    /// rare event whose ancillary data omits market_id.
    pub fn resolve(
        &self,
        market_id: Option<u64>,
        derived_condition_id: &[u8; 32],
    ) -> Option<Arc<MarketEnrichment>> {
        market_id
            .and_then(|id| self.get_by_market_id(id))
            .or_else(|| self.get(derived_condition_id))
    }

    /// Inserts or updates a market Gamma just listed, and records today as
    /// its last-seen day. Returns whether the market's content changed
    /// (a last-seen refresh alone is not a change).
    pub fn upsert(&self, market: MarketEnrichment) -> bool {
        self.upsert_seen(market, today_day())
    }

    fn upsert_seen(&self, market: MarketEnrichment, seen_day: u32) -> bool {
        let mut indexes = self.indexes.write().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = indexes.by_condition.get_mut(&market.condition_id)
            && existing.market.as_ref() == &market
        {
            existing.seen_day = existing.seen_day.max(seen_day);
            return false;
        }
        indexes.max_market_id = indexes.max_market_id.max(market.market_id);
        if let Some(previous) = indexes
            .market_to_condition
            .insert(market.market_id, market.condition_id)
            && previous != market.condition_id
        {
            indexes.by_condition.remove(&previous);
        }
        indexes.by_condition.insert(
            market.condition_id,
            CatalogEntry {
                market: Arc::new(market),
                seen_day,
            },
        );
        true
    }

    /// Removes every market Gamma has not listed since `cutoff_day`
    /// (`seen_day < cutoff_day`).
    ///
    /// The catalog only ever grew before this existed: a market enters while
    /// active or recently closed and nothing took it out again, so production
    /// went from ~350k rows (2026-09) to 3.1M rows / 409 MB (2026-11-18) on a
    /// 2 GB host. Long-closed markets cannot produce another ProposePrice /
    /// DisputePrice, and a bigger catalog also raises the odds that a foreign
    /// contract's unrelated `market_id` collides with a row.
    ///
    /// Only call this right after a from-scratch walk (`reconcile_full`) that
    /// started on `fresh_day`: that walk re-stamps every market Gamma still
    /// lists, so what is left unstamped for a whole retention period is
    /// neither active nor recently closed. `min_fresh` is the safety catch
    /// for a walk Gamma cut short — if fewer rows than that were stamped on
    /// or after `fresh_day`, nothing is removed.
    ///
    /// Blocking CPU work over the whole catalog: run it via `spawn_blocking`.
    /// Victims are picked under the read lock and removed in `EVICT_CHUNK`
    /// slices so `resolve()` on the hot path never waits behind one long
    /// write-lock hold.
    pub fn evict_unseen(&self, cutoff_day: u32, fresh_day: u32, min_fresh: usize) -> Eviction {
        let mut victims = Vec::new();
        let mut fresh = 0;
        {
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            for (condition_id, entry) in &indexes.by_condition {
                if entry.seen_day < cutoff_day {
                    victims.push(*condition_id);
                } else if entry.seen_day >= fresh_day {
                    fresh += 1;
                }
            }
        }
        if victims.is_empty() {
            return Eviction {
                evicted: 0,
                fresh,
                skipped: false,
            };
        }
        if fresh < min_fresh {
            return Eviction {
                evicted: 0,
                fresh,
                skipped: true,
            };
        }

        let mut evicted = 0;
        let mut dropped = Vec::with_capacity(EVICT_CHUNK);
        for chunk in victims.chunks(EVICT_CHUNK) {
            {
                let mut indexes = self.indexes.write().unwrap_or_else(|e| e.into_inner());
                for condition_id in chunk {
                    // Re-check: a sync pass may have listed it again since
                    // the scan above.
                    if indexes
                        .by_condition
                        .get(condition_id)
                        .is_none_or(|entry| entry.seen_day >= cutoff_day)
                    {
                        continue;
                    }
                    if let Some(entry) = indexes.by_condition.remove(condition_id) {
                        if indexes.market_to_condition.get(&entry.market.market_id)
                            == Some(condition_id)
                        {
                            indexes.market_to_condition.remove(&entry.market.market_id);
                        }
                        dropped.push(entry);
                    }
                }
            }
            // Free the rows (two `Vec`s each) after the lock is released.
            evicted += dropped.len();
            dropped.clear();
            // Let waiting readers in before taking the write lock again;
            // re-locking straight away can starve them across many slices.
            std::thread::yield_now();
        }

        // A purge that removed most of the table (the first one after the
        // upgrade) leaves the maps sized for the old row count. Give that
        // back. `shrink_to_fit` rehashes the survivors under the write lock:
        // replaying the production catalog of 2026-11-18 (3.1M rows, 2.6M
        // evicted) on a dev machine, `resolve()` waited ~44 ms exactly once
        // during the whole purge, and that wait is this step. So only do it
        // when it frees a lot (in practice: the first purge after the
        // upgrade), and one map per hold.
        let oversized = {
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            indexes.by_condition.capacity() > indexes.by_condition.len().saturating_mul(4) + 1024
        };
        if oversized {
            self.indexes
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .by_condition
                .shrink_to_fit();
            self.indexes
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .market_to_condition
                .shrink_to_fit();
        }

        Eviction {
            evicted,
            fresh,
            skipped: false,
        }
    }

    pub fn len(&self) -> usize {
        self.indexes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .by_condition
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn max_market_id(&self) -> u64 {
        self.indexes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .max_market_id
    }

    /// Pointer clones only (`Arc` refcount bumps), so the read lock is held
    /// for a few ms at production scale rather than the tens of ms a deep
    /// copy of ~350k rows (two `Vec`s each) used to cost. That matters
    /// beyond throughput: Linux's std `RwLock` parks new readers while a
    /// writer is queued, so a long snapshot with a concurrent `upsert`
    /// (the reconcile task) waiting behind it stalls the hot path's
    /// `resolve()` for the whole hold.
    ///
    /// Each row comes with its last-seen day, for `Storage::save_catalog_seen`.
    pub fn snapshot(&self) -> Vec<(Arc<MarketEnrichment>, u32)> {
        self.indexes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .by_condition
            .values()
            .map(|entry| (entry.market.clone(), entry.seen_day))
            .collect()
    }
}

/// Backoff between retries of one keyset page; its length is the retry count.
const KEYSET_RETRY_DELAYS: [Duration; 3] = [
    Duration::from_millis(500),
    Duration::from_millis(1500),
    Duration::from_millis(4000),
];

#[derive(Clone, Copy, Debug)]
enum KeysetOrder {
    /// Most recently updated first — the incremental cursor walk.
    UpdatedAtDesc,
    /// Newest market first — `sync_newest_markets`. Ids are unique, so this
    /// ordering has none of the tied-sort-key page drops `updatedAt` has.
    IdDesc,
}

#[derive(Clone)]
pub struct GammaClient {
    client: Client,
    base_url: String,
}

#[derive(Debug, Error)]
pub enum EnrichmentError {
    #[error("Gamma request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Gamma returned HTTP {0}")]
    Status(reqwest::StatusCode),
    #[error("Gamma response exceeds 16 MiB")]
    Oversized,
    #[error("Gamma JSON decode failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("catalog storage failed: {0}")]
    Storage(#[from] crate::storage::StorageError),
    #[error("invalid market identity: {0}")]
    Identity(&'static str),
}

impl EnrichmentError {
    /// Network hiccups, 5xx/429 and truncated bodies are worth retrying;
    /// anything else (4xx, bad identity, storage) will fail the same way again.
    fn is_transient(&self) -> bool {
        match self {
            Self::Http(_) | Self::Json(_) => true,
            Self::Status(status) => {
                status.is_server_error() || *status == reqwest::StatusCode::TOO_MANY_REQUESTS
            }
            Self::Oversized | Self::Storage(_) | Self::Identity(_) => false,
        }
    }
}

/// `Display` plus every `source()` below it. reqwest's own `Display` stops at
/// "error sending request for url (...)", which hid whether the 2026-09-26
/// refresh failures were timeouts, resets or TLS errors.
struct ErrorChain<'a>(&'a (dyn std::error::Error + 'static));

impl std::fmt::Display for ErrorChain<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)?;
        let mut source = self.0.source();
        while let Some(error) = source {
            write!(f, ": {error}")?;
            source = error.source();
        }
        Ok(())
    }
}

impl GammaClient {
    pub fn new(base_url: String) -> Result<Self, reqwest::Error> {
        Ok(Self {
            client: Client::builder()
                .timeout(Duration::from_secs(10))
                .user_agent("rust_uma/0.1")
                .build()?,
            base_url,
        })
    }

    async fn keyset(
        &self,
        cursor: Option<&str>,
        order: KeysetOrder,
        closed: bool,
    ) -> Result<GammaPage, EnrichmentError> {
        let mut request = self
            .client
            .get(format!("{}/markets/keyset", self.base_url))
            .query(&[
                ("limit", "100"),
                ("closed", if closed { "true" } else { "false" }),
                ("include_tag", "true"),
            ]);
        match order {
            KeysetOrder::UpdatedAtDesc => {
                request = request.query(&[("order", "updatedAt"), ("ascending", "false")]);
            }
            KeysetOrder::IdDesc => {
                request = request.query(&[("order", "id"), ("ascending", "false")]);
            }
        }
        if let Some(cursor) = cursor {
            request = request.query(&[("after_cursor", cursor)]);
        }
        self.get_json(request).await
    }

    /// `keyset` with a short retry for transient failures. A single refresh
    /// pass can need hundreds of pages (Gamma periodically re-stamps ~40k
    /// open markets with one shared `updatedAt`, all of which sort ahead of
    /// the cursor), and one dropped connection used to throw the whole pass
    /// away: from 2026-09-26 production saw ~85% of passes fail this way.
    async fn keyset_with_retry(
        &self,
        cursor: Option<&str>,
        order: KeysetOrder,
        closed: bool,
    ) -> Result<GammaPage, EnrichmentError> {
        let mut attempt = 0;
        loop {
            match self.keyset(cursor, order, closed).await {
                Ok(page) => return Ok(page),
                Err(error) if attempt < KEYSET_RETRY_DELAYS.len() && error.is_transient() => {
                    tokio::time::sleep(KEYSET_RETRY_DELAYS[attempt]).await;
                    attempt += 1;
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn get_json<T: for<'de> Deserialize<'de>>(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<T, EnrichmentError> {
        let response = request.send().await?;
        if !response.status().is_success() {
            return Err(EnrichmentError::Status(response.status()));
        }
        let body = response.bytes().await?;
        if body.len() > 16 << 20 {
            return Err(EnrichmentError::Oversized);
        }
        Ok(serde_json::from_slice(&body)?)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct EnrichmentCursor {
    updated_at: String,
    market_id: u64,
}

impl EnrichmentCursor {
    fn is_older(&self, updated_at: &str) -> bool {
        updated_at < self.updated_at.as_str()
    }

    fn advance(&mut self, updated_at: &str, market_id: u64) {
        if (updated_at, market_id) > (self.updated_at.as_str(), self.market_id) {
            self.updated_at = updated_at.to_owned();
            self.market_id = market_id;
        }
    }
}

/// Loads/persists the two independent cursor streams (active markets, and
/// recently-closed markets) under one shared name so the call sites in
/// `sync_catalog_before_uma` / `run_catalog_sync` don't repeat themselves.
struct CursorPair {
    active: Option<EnrichmentCursor>,
    closed: Option<EnrichmentCursor>,
}

impl CursorPair {
    fn load(storage: &Storage) -> Result<Self, EnrichmentError> {
        Ok(Self {
            active: storage
                .load_enrichment_cursor()?
                .map(|value| serde_json::from_str(&value))
                .transpose()?,
            closed: storage
                .load_closed_market_cursor()?
                .map(|value| serde_json::from_str(&value))
                .transpose()?,
        })
    }
}

/// How long `persist_catalog` spent in each of its two phases, surfaced on
/// the sync/reconcile log lines so production numbers are visible without
/// a profiler.
#[derive(Clone, Copy, Debug)]
pub struct PersistTimings {
    pub snapshot: Duration,
    pub save: Duration,
}

/// Makes the catalog durable, then (only then) the cursors — the "catalog
/// before cursor" invariant every caller relies on.
///
/// Everything blocking (sort, serialize ~46 MB, fsync, rename, plus the
/// cursor writes) runs on the blocking pool via `spawn_blocking`, never on
/// a runtime worker: production has two workers total, and a worker pinned
/// for hundreds of ms once a minute is a direct hot-path tail-latency hit
/// (the live reader / batcher / WSS sessions all need a free worker).
async fn persist_catalog(
    storage: &Storage,
    catalog: &Catalog,
    active_cursor: Option<String>,
    closed_cursor: Option<String>,
) -> Result<PersistTimings, EnrichmentError> {
    let started = Instant::now();
    let snapshot = catalog.snapshot();
    let event_links = catalog.take_event_links();
    let snapshot_elapsed = started.elapsed();

    let storage = storage.clone();
    let started = Instant::now();
    tokio::task::spawn_blocking(move || -> Result<(), StorageError> {
        storage.save_catalog_seen(&snapshot)?;
        if let Some(links) = event_links {
            storage.save_event_links(&links)?;
        }
        if let Some(value) = active_cursor {
            storage.save_enrichment_cursor(&value)?;
        }
        if let Some(value) = closed_cursor {
            storage.save_closed_market_cursor(&value)?;
        }
        Ok(())
    })
    .await
    .map_err(|error| StorageError::Io(io::Error::other(error)))??;
    Ok(PersistTimings {
        snapshot: snapshot_elapsed,
        save: started.elapsed(),
    })
}

/// One combined sync pass: the always-cached active (closed=false) set, plus
/// Gamma markets that closed within `closed_lookback_days` — bounded so the
/// catalog doesn't grow to hold every market that has ever closed, while
/// still covering the window ProposePrice/DisputePrice realistically lands
/// in (see the `closed_market_lookback_days` doc comment on Config).
async fn sync_both(
    gamma: &GammaClient,
    catalog: &Catalog,
    cursors: &CursorPair,
    closed_lookback_days: u64,
) -> Result<(usize, Option<EnrichmentCursor>, Option<EnrichmentCursor>), EnrichmentError> {
    let (changed_active, next_active) = sync_incremental(
        gamma,
        catalog,
        cursors.active.as_ref(),
        false,
        None,
        usize::MAX,
    )
    .await?;
    let boundary = lookback_boundary_date(closed_lookback_days);
    let (changed_closed, next_closed) = sync_incremental(
        gamma,
        catalog,
        cursors.closed.as_ref(),
        true,
        Some(&boundary),
        usize::MAX,
    )
    .await?;
    Ok((changed_active + changed_closed, next_active, next_closed))
}

pub async fn sync_catalog_before_uma(
    gamma: &GammaClient,
    catalog: &Catalog,
    storage: &Storage,
    closed_lookback_days: u64,
) -> Result<usize, EnrichmentError> {
    let cursors = CursorPair::load(storage)?;
    let (changed, next_active, next_closed) =
        sync_both(gamma, catalog, &cursors, closed_lookback_days).await?;

    // The catalog must become durable before either cursor advances.
    let timings = persist_catalog(
        storage,
        catalog,
        next_active
            .map(|next| serde_json::to_string(&next))
            .transpose()?,
        next_closed
            .map(|next| serde_json::to_string(&next))
            .transpose()?,
    )
    .await?;
    info!(
        snapshot_ms = timings.snapshot.as_millis(),
        save_ms = timings.save.as_millis(),
        "catalog persisted at startup"
    );
    Ok(changed)
}

pub async fn run_catalog_sync(
    config: Arc<Config>,
    gamma: GammaClient,
    catalog: Arc<Catalog>,
    storage: Storage,
    stats: Arc<Stats>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut interval = tokio::time::interval(config.gamma_refresh_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval.tick().await;
    loop {
        tokio::select! {
            _ = shutdown.changed() => if *shutdown.borrow() { break; },
            _ = interval.tick() => {
                let cursors = match CursorPair::load(&storage) {
                    Ok(cursors) => cursors,
                    Err(error) => { warn!(%error, "loading Gamma cursors"); continue; }
                };
                match sync_both(&gamma, &catalog, &cursors, config.closed_market_lookback_days).await {
                    Ok((changed, next_active, next_closed))
                        if changed > 0 || next_active != cursors.active || next_closed != cursors.closed =>
                    {
                        let cursors = next_active
                            .as_ref()
                            .map(serde_json::to_string)
                            .transpose()
                            .and_then(|active| {
                                next_closed
                                    .as_ref()
                                    .map(serde_json::to_string)
                                    .transpose()
                                    .map(|closed| (active, closed))
                            });
                        let persisted = match cursors {
                            Ok((active, closed)) => persist_catalog(&storage, &catalog, active, closed).await,
                            Err(error) => Err(error.into()),
                        };
                        let timings = match persisted {
                            Ok(timings) => timings,
                            Err(error) => {
                                warn!(%error, "Gamma incremental catalog persistence failed");
                                continue;
                            }
                        };
                        stats.catalog_markets.store(catalog.len() as u64, std::sync::atomic::Ordering::Relaxed);
                        info!(
                            changed,
                            markets = catalog.len(),
                            snapshot_ms = timings.snapshot.as_millis(),
                            save_ms = timings.save.as_millis(),
                            "Gamma incremental catalog sync complete"
                        );
                    }
                    Ok(_) => {}
                    Err(error) => warn!(error = %ErrorChain(&error), "Gamma recent catalog refresh failed"),
                }
            }
        }
    }
}

/// Independent background task: every `config.catalog_reconcile_interval`,
/// re-walk the entire active (closed=false) and recently-closed Gamma set
/// from scratch — ignoring the incremental cursors — and merge any missing
/// markets into the catalog.
///
/// This exists because Gamma's keyset pagination has been observed in
/// production to silently drop entries (most reliably reproduced with a
/// batch of Neg Risk sibling markets sharing a near-identical `updatedAt`,
/// which likely straddles a page boundary on a tied sort key). Once the
/// incremental cursor in `run_catalog_sync` advances past a missed market's
/// timestamp, that fast path can never recover it — only a from-scratch walk
/// can. Deliberately does not touch the persisted incremental cursors (it
/// discards the `next` cursor `sync_incremental` would have returned), so it
/// can never regress or race the fast path's own progress; it purely adds
/// whatever the fast path missed. Because the walk also re-stamps every
/// market Gamma still lists, it is the one safe point to evict the ones it
/// no longer does (`evict_after_reconcile`). Runs as its own task (not a branch in
/// `run_catalog_sync`'s select loop) so a multi-minute full walk never
/// delays the 60s-scale incremental refresh.
pub async fn run_catalog_reconcile(
    config: Arc<Config>,
    gamma: GammaClient,
    catalog: Arc<Catalog>,
    storage: Storage,
    stats: Arc<Stats>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut interval = tokio::time::interval(config.catalog_reconcile_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval.tick().await; // consume the immediate first tick; reconcile only after a full interval
    let mut last_fresh = 0;
    loop {
        tokio::select! {
            _ = shutdown.changed() => if *shutdown.borrow() { break; },
            _ = interval.tick() => {
                // Taken before the walk: everything the walk lists is stamped
                // with this day or a later one.
                let walk_day = today_day();
                match reconcile_full(&gamma, &catalog, config.closed_market_lookback_days).await {
                    Ok(changed) => {
                        let eviction = evict_after_reconcile(
                            &catalog,
                            config.catalog_retention_days,
                            walk_day,
                            &mut last_fresh,
                        )
                        .await;
                        if changed > 0 || eviction.evicted > 0 {
                            // Never writes the incremental cursors — see the doc comment above.
                            match persist_catalog(&storage, &catalog, None, None).await {
                                Ok(timings) => info!(
                                    snapshot_ms = timings.snapshot.as_millis(),
                                    save_ms = timings.save.as_millis(),
                                    "catalog persisted after reconciliation"
                                ),
                                Err(error) => warn!(%error, "persist catalog after reconciliation"),
                            }
                            stats.catalog_markets.store(catalog.len() as u64, std::sync::atomic::Ordering::Relaxed);
                        }
                        if eviction.evicted > 0 {
                            stats.catalog_markets_evicted.fetch_add(eviction.evicted as u64, std::sync::atomic::Ordering::Relaxed);
                        }
                        if changed > 0 {
                            stats.catalog_reconcile_gaps_closed.fetch_add(changed as u64, std::sync::atomic::Ordering::Relaxed);
                            info!(changed, markets = catalog.len(), "Gamma full catalog reconciliation closed a coverage gap");
                        } else {
                            info!("Gamma full catalog reconciliation found no gap");
                        }
                    }
                    Err(error) => warn!(error = %ErrorChain(&error), "Gamma full catalog reconciliation failed"),
                }
            }
        }
    }
}

/// Runs `Catalog::evict_unseen` after a successful from-scratch walk.
///
/// `last_fresh` is how many rows the previous walk confirmed; a walk that
/// confirms fewer than half of that is treated as cut short by Gamma (an
/// early empty `next_cursor` looks exactly like a normal end of listing) and
/// evicts nothing. `retention_days == 0` turns eviction off.
async fn evict_after_reconcile(
    catalog: &Arc<Catalog>,
    retention_days: u64,
    walk_day: u32,
    last_fresh: &mut usize,
) -> Eviction {
    if retention_days == 0 {
        return Eviction::default();
    }
    let cutoff_day = today_day().saturating_sub(retention_days.min(u32::MAX as u64) as u32);
    let min_fresh = (*last_fresh / 2).max(1);
    let task = {
        let catalog = catalog.clone();
        tokio::task::spawn_blocking(move || {
            let started = Instant::now();
            let eviction = catalog.evict_unseen(cutoff_day, walk_day, min_fresh);
            (eviction, started.elapsed())
        })
    };
    let (eviction, elapsed) = match task.await {
        Ok(result) => result,
        Err(error) => {
            warn!(%error, "catalog eviction task failed");
            return Eviction::default();
        }
    };
    if eviction.skipped {
        warn!(
            fresh = eviction.fresh,
            min_fresh,
            "catalog eviction skipped: the reconciliation walk confirmed too few markets"
        );
        return eviction;
    }
    *last_fresh = eviction.fresh;
    if eviction.evicted > 0 {
        info!(
            evicted = eviction.evicted,
            markets = catalog.len(),
            retention_days,
            elapsed_ms = elapsed.as_millis(),
            "catalog evicted markets Gamma no longer lists"
        );
    }
    eviction
}

async fn reconcile_full(
    gamma: &GammaClient,
    catalog: &Catalog,
    closed_lookback_days: u64,
) -> Result<usize, EnrichmentError> {
    let (changed_active, _) =
        sync_incremental(gamma, catalog, None, false, None, usize::MAX).await?;
    let boundary = lookback_boundary_date(closed_lookback_days);
    let (changed_closed, _) =
        sync_incremental(gamma, catalog, None, true, Some(&boundary), usize::MAX).await?;
    Ok(changed_active + changed_closed)
}

/// Pages of newest-by-id markets `sync_newest_markets` may walk per tick.
/// Production creates ~20 markets per 5 minutes, so one 100-market page
/// normally covers a 10s tick; the cap only bounds a burst, and anything
/// beyond it is still picked up by the regular `updatedAt` walk.
const NEW_MARKET_MAX_PAGES: usize = 5;

/// Independent background task: every `config.gamma_new_market_interval`,
/// pull the newest markets by id and upsert any the catalog doesn't have yet.
///
/// Exists because the `updatedAt` walk in `run_catalog_sync` stopped keeping
/// up with fresh markets. Since 2026-09-26 Gamma re-stamps ~40k open markets
/// with a single shared `updatedAt`, so every incremental pass walks 400+
/// pages (~2 minutes) before reaching its cursor, most passes failed outright
/// until the per-page retry was added, and within such a tied run keyset
/// pagination is known to skip entries (see `run_catalog_reconcile`).
/// Short-lived sports/esports markets get proposed 2–4 minutes after
/// creation, so they were missing from the catalog when their ProposePrice
/// arrived and were never broadcast — 37 active markets over three days, 8
/// of them traded. Ordering by id is immune to both problems and needs one
/// page per tick.
///
/// Memory only: it never persists the catalog or touches either cursor.
/// Writing the ~46 MB catalog file every few seconds would be pure churn;
/// the next `run_catalog_sync` pass (or startup sync after a restart) sees
/// the same markets through the normal path and persists them.
pub async fn run_new_market_watch(
    config: Arc<Config>,
    gamma: GammaClient,
    catalog: Arc<Catalog>,
    stats: Arc<Stats>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut interval = tokio::time::interval(config.gamma_new_market_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval.tick().await;
    loop {
        tokio::select! {
            _ = shutdown.changed() => if *shutdown.borrow() { break; },
            _ = interval.tick() => {
                match sync_newest_markets(&gamma, &catalog, NEW_MARKET_MAX_PAGES).await {
                    Ok(0) => {}
                    Ok(added) => {
                        stats.catalog_markets.store(catalog.len() as u64, std::sync::atomic::Ordering::Relaxed);
                        stats.catalog_new_markets_added.fetch_add(added as u64, std::sync::atomic::Ordering::Relaxed);
                        info!(added, markets = catalog.len(), "Gamma new markets added to catalog");
                    }
                    Err(error) => warn!(error = %ErrorChain(&error), "Gamma new market watch failed"),
                }
            }
        }
    }
}

/// Walks active markets newest-id-first and upserts each one until it
/// reaches an id at or below the catalog's highest known id (everything past
/// that point is already covered by earlier ticks or the regular sync).
/// Returns how many markets were added or changed.
///
/// A market Gamma lists before it has a `conditionId` fails `compact_market`
/// and is skipped; it doesn't raise the stop point, so the next tick sees it
/// again once Gamma fills it in.
async fn sync_newest_markets(
    gamma: &GammaClient,
    catalog: &Catalog,
    max_pages: usize,
) -> Result<usize, EnrichmentError> {
    let known_max = catalog.max_market_id();
    let mut page_cursor: Option<String> = None;
    let mut changed = 0;
    for _ in 0..max_pages.max(1) {
        let page = gamma
            .keyset_with_retry(page_cursor.as_deref(), KeysetOrder::IdDesc, false)
            .await?;
        if page.markets.is_empty() {
            break;
        }
        let mut reached_known = false;
        for raw in page.markets {
            if raw.id.parse::<u64>().is_ok_and(|id| id <= known_max) {
                reached_known = true;
                break;
            }
            if upsert_gamma_market(catalog, raw).unwrap_or(false) {
                changed += 1;
            }
        }
        if reached_known
            || page.next_cursor.is_empty()
            || page.next_cursor == "LTE="
            || page_cursor.as_deref() == Some(&page.next_cursor)
        {
            break;
        }
        page_cursor = Some(page.next_cursor);
    }
    Ok(changed)
}

/// `YYYY-MM-DD` for `days_ago` days before now (UTC), used as a lexicographic
/// lower bound against Gamma's `updatedAt` (also UTC, ISO 8601) — no need to
/// pull in a date/time crate for a day-granularity cutoff.
fn lookback_boundary_date(days_ago: u64) -> String {
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default();
    let boundary_days = now_secs / 86_400 - days_ago.min(now_secs / 86_400);
    let (y, m, d) = civil_from_days(boundary_days as i64);
    format!("{y:04}-{m:02}-{d:02}")
}

/// Howard Hinnant's `civil_from_days`: days-since-1970-01-01 -> (year, month, day).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

async fn sync_incremental(
    gamma: &GammaClient,
    catalog: &Catalog,
    previous: Option<&EnrichmentCursor>,
    closed: bool,
    lookback_boundary: Option<&str>,
    max_pages: usize,
) -> Result<(usize, Option<EnrichmentCursor>), EnrichmentError> {
    let mut page_cursor: Option<String> = None;
    let mut changed = 0;
    let mut newest = previous.cloned();
    for _ in 0..max_pages.max(1) {
        let page = gamma
            .keyset_with_retry(page_cursor.as_deref(), KeysetOrder::UpdatedAtDesc, closed)
            .await?;
        if page.markets.is_empty() {
            break;
        }
        let mut reached_previous = false;
        for raw in page.markets {
            let market_id = raw.id.parse::<u64>().ok();
            if previous.is_some_and(|cursor| cursor.is_older(&raw.updated_at)) {
                reached_previous = true;
                continue;
            }
            if lookback_boundary.is_some_and(|boundary| raw.updated_at.as_str() < boundary) {
                reached_previous = true;
                continue;
            }
            let updated_at = raw.updated_at.clone();
            let event_id = gamma_event_id(&raw);
            let Ok(market) = compact_market(raw) else {
                continue;
            };
            if let Some(market_id) = market_id {
                match &mut newest {
                    Some(cursor) => cursor.advance(&updated_at, market_id),
                    None => {
                        newest = Some(EnrichmentCursor {
                            updated_at,
                            market_id,
                        })
                    }
                }
            }
            let condition_id = market.condition_id;
            if catalog.upsert(market) {
                changed += 1;
            }
            if let Some(event_id) = event_id {
                catalog.link_event(event_id, &condition_id);
            }
        }
        if reached_previous {
            break;
        }
        if page.next_cursor.is_empty()
            || page.next_cursor == "LTE="
            || page_cursor.as_deref() == Some(&page.next_cursor)
        {
            break;
        }
        page_cursor = Some(page.next_cursor);
    }
    Ok((changed, newest))
}

#[derive(Debug, Deserialize)]
struct GammaPage {
    #[serde(default)]
    markets: Vec<GammaMarket>,
    #[serde(default)]
    next_cursor: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GammaMarket {
    id: String,
    #[serde(default)]
    updated_at: String,
    condition_id: String,
    #[serde(default, deserialize_with = "string_list")]
    clob_token_ids: Vec<String>,
    #[serde(default)]
    tags: Vec<GammaTag>,
    #[serde(default)]
    events: Vec<GammaEvent>,
    #[serde(default)]
    neg_risk: bool,
    // Both only used transiently in `compact_market` to derive
    // `category`/`bet_type` (see `crate::category::classify`) — neither is
    // kept on `MarketEnrichment` itself, same reasoning as the tag *labels*
    // never being kept (see `GammaTag`): the catalog only holds what
    // downstream classification needs, not the raw text it was computed
    // from.
    #[serde(default)]
    sports_market_type: Option<String>,
    #[serde(default)]
    question: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GammaTag {
    id: String,
}

#[derive(Debug, Deserialize)]
struct GammaEvent {
    /// Kept only to link V3 Neg Risk markets to their event
    /// (`Catalog::link_event`).
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    tags: Vec<GammaTag>,
}

/// The Gamma event a market belongs to, when it belongs to exactly one.
fn gamma_event_id(raw: &GammaMarket) -> Option<u64> {
    match raw.events.as_slice() {
        [event] => event.id.as_deref()?.parse().ok().filter(|id| *id != 0),
        _ => None,
    }
}

/// `compact_market`, then the upsert and the event link. Returns whether the
/// market's content changed.
fn upsert_gamma_market(catalog: &Catalog, raw: GammaMarket) -> Result<bool, EnrichmentError> {
    let event_id = gamma_event_id(&raw);
    let market = compact_market(raw)?;
    let condition_id = market.condition_id;
    let changed = catalog.upsert(market);
    if let Some(event_id) = event_id {
        catalog.link_event(event_id, &condition_id);
    }
    Ok(changed)
}

fn string_list<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Value {
        List(Vec<String>),
        Encoded(String),
    }
    match Option::<Value>::deserialize(deserializer)? {
        Some(Value::List(values)) => Ok(values),
        Some(Value::Encoded(value)) if value.trim().is_empty() => Ok(Vec::new()),
        Some(Value::Encoded(value)) => {
            serde_json::from_str(&value).map_err(serde::de::Error::custom)
        }
        None => Ok(Vec::new()),
    }
}

fn compact_market(raw: GammaMarket) -> Result<MarketEnrichment, EnrichmentError> {
    let market_id = raw
        .id
        .parse()
        .map_err(|_| EnrichmentError::Identity("market_id"))?;
    let condition_id = parse_hex_32(&raw.condition_id)?;
    let token_ids = raw
        .clob_token_ids
        .iter()
        .map(|value| parse_uint256(value))
        .collect::<Result<Vec<_>, _>>()?;
    let mut tag_ids = raw
        .tags
        .iter()
        .chain(raw.events.iter().flat_map(|event| event.tags.iter()))
        .filter_map(|tag| tag.id.parse::<u32>().ok())
        .collect::<Vec<_>>();
    tag_ids.sort_unstable();
    tag_ids.dedup();
    let (category, bet_type) = crate::category::classify(
        &tag_ids,
        raw.sports_market_type.as_deref(),
        raw.question.as_deref(),
    );
    Ok(MarketEnrichment {
        market_id,
        condition_id,
        token_ids,
        tag_ids,
        category,
        bet_type,
        neg_risk: raw.neg_risk,
    })
}

fn parse_hex_32(value: &str) -> Result<[u8; 32], EnrichmentError> {
    let raw = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
        .unwrap_or(value);
    let decoded = hex::decode(raw).map_err(|_| EnrichmentError::Identity("condition_id"))?;
    decoded
        .try_into()
        .map_err(|_| EnrichmentError::Identity("condition_id"))
}

pub fn parse_uint256(value: &str) -> Result<[u8; 32], EnrichmentError> {
    if value.starts_with("0x") || value.starts_with("0X") {
        return parse_hex_32(value).map_err(|_| EnrichmentError::Identity("token_id"));
    }
    if value.is_empty() {
        return Err(EnrichmentError::Identity("token_id"));
    }
    let mut bytes = [0_u8; 32];
    for digit in value.bytes() {
        if !digit.is_ascii_digit() {
            return Err(EnrichmentError::Identity("token_id"));
        }
        let mut carry = (digit - b'0') as u16;
        for byte in bytes.iter_mut().rev() {
            let next = (*byte as u16) * 10 + carry;
            *byte = next as u8;
            carry = next >> 8;
        }
        if carry != 0 {
            return Err(EnrichmentError::Identity("token_id overflow"));
        }
    }
    Ok(bytes)
}

/// A catalog filled, through the same path as a Gamma walk, from
/// `testdata/gamma_v3_atomic_events.json`: the 6 sub-markets of Gamma event
/// 1496120 and the 7 of event 1490777, as `/markets/keyset` returned them on
/// 2026-12-04 (fields this service does not read were cut). Markets whose id
/// is in `skip` are left out.
#[cfg(test)]
pub(crate) fn atomic_fixture_catalog(extra: Vec<MarketEnrichment>, skip: &[u64]) -> Catalog {
    let page: GammaPage =
        serde_json::from_str(include_str!("testdata/gamma_v3_atomic_events.json")).unwrap();
    assert_eq!(page.markets.len(), 13);
    let catalog = Catalog::new(extra);
    for raw in page.markets {
        if !skip.contains(&raw.id.parse().unwrap()) {
            upsert_gamma_market(&catalog, raw).unwrap();
        }
    }
    catalog
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, RwLock};

    use axum::{Json, Router, extract::State, routing::get};
    use serde_json::{Value, json};
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn uint256_decimal_round_trip_for_small_value() {
        let value = parse_uint256("258").unwrap();
        assert_eq!(&value[30..], &[1, 2]);
    }

    #[test]
    fn civil_from_days_matches_known_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(20_698), (2026, 9, 2));
        assert_eq!(civil_from_days(20_695), (2026, 8, 30));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29)); // leap day
    }

    #[test]
    fn resolves_neg_risk_market_via_market_id_not_binary_formula() {
        // Same real market as uma::events::tests::
        // neg_risk_event_binary_formula_yields_wrong_condition_id: Gamma id
        // 907474, a Neg Risk market whose on-chain binary-adapter condition_id
        // formula gives the wrong answer. Gamma's real condition_id, fetched
        // from https://gamma-api.polymarket.com/markets/907474 in the same
        // session that added this test:
        let gamma_condition_id = crate::uma::events::decode_fixed::<32>(
            "0xa50547851bf565603ad7e866d9d2aa2c6c2ee77b2d390e581bf2e8a53b466902",
            "condition_id",
        )
        .unwrap();
        let catalog = Catalog::new(vec![MarketEnrichment {
            market_id: 907_474,
            condition_id: gamma_condition_id,
            token_ids: vec![[0x11; 32]],
            tag_ids: vec![7],
            category: crate::model::Category::Unspecified,
            bet_type: crate::model::BetType::Unspecified,
            neg_risk: true,
        }]);

        // Stand-in for whatever the (wrong, for this market) binary formula
        // would have produced — resolve() must not use it when market_id hits.
        let wrong_derived_condition_id = [0xAB; 32];

        let resolved = catalog
            .resolve(Some(907_474), &wrong_derived_condition_id)
            .expect("market_id lookup must hit");
        assert_eq!(resolved.condition_id, gamma_condition_id);

        // No market_id: falls back to the derived value, which is the only
        // thing available for standard binary markets missing market_id.
        assert!(catalog.resolve(None, &wrong_derived_condition_id).is_none());
        assert!(catalog.resolve(None, &gamma_condition_id).is_some());
    }

    fn row(market_id: u64) -> MarketEnrichment {
        MarketEnrichment {
            market_id,
            condition_id: [market_id as u8; 32],
            token_ids: vec![[market_id as u8; 32]],
            tag_ids: vec![1],
            category: crate::model::Category::Unspecified,
            bet_type: crate::model::BetType::Unspecified,
            neg_risk: false,
        }
    }

    #[test]
    fn eviction_removes_only_markets_gamma_stopped_listing() {
        let today = today_day();
        let catalog = Catalog::from_stored(
            vec![
                (row(1), Some(today - 30)), // closed long ago
                (row(2), Some(today - 30)), // quiet but still listed: re-stamped below
                (row(3), Some(today - 13)), // inside the retention window
                (row(4), Some(today)),
            ],
            14,
        );
        // The reconciliation walk lists market 2 again, unchanged: that is
        // not a content change, but it must refresh the last-seen day.
        assert!(!catalog.upsert(row(2)));

        let eviction = catalog.evict_unseen(today - 14, today, 1);
        assert_eq!(
            eviction,
            Eviction {
                evicted: 1,
                fresh: 2,
                skipped: false
            }
        );
        assert!(catalog.get_by_market_id(1).is_none());
        assert!(catalog.get(&[1; 32]).is_none());
        for id in [2, 3, 4] {
            assert!(catalog.get_by_market_id(id).is_some(), "market {id}");
        }
        assert_eq!(catalog.len(), 3);
        // The highest id is the new-market watch's stop point; eviction must
        // not move it.
        assert_eq!(catalog.max_market_id(), 4);
        // Nothing left to evict.
        assert_eq!(catalog.evict_unseen(today - 14, today, 1).evicted, 0);
    }

    /// A walk Gamma cut short stamps almost nothing. Evicting on the back of
    /// it would drop live markets, so the purge must refuse.
    #[test]
    fn eviction_is_skipped_when_the_walk_confirmed_too_few_markets() {
        let today = today_day();
        let catalog = Catalog::from_stored(
            vec![
                (row(1), Some(today - 30)),
                (row(2), Some(today - 30)),
                (row(3), Some(today)),
            ],
            14,
        );
        let eviction = catalog.evict_unseen(today - 14, today, 2);
        assert_eq!(
            eviction,
            Eviction {
                evicted: 0,
                fresh: 1,
                skipped: true
            }
        );
        assert_eq!(catalog.len(), 3);
    }

    /// Rows from a catalog.bin written before eviction existed carry no
    /// last-seen day. They must outlive the first walks after the upgrade
    /// (grace period) and go once the grace period is over.
    #[test]
    fn rows_without_a_last_seen_day_expire_after_the_grace_period() {
        let today = today_day();
        let catalog = Catalog::from_stored(vec![(row(1), None), (row(2), Some(today))], 14);
        let grace = LEGACY_GRACE_DAYS as u32;
        for day in today..=today + grace {
            assert_eq!(
                catalog.evict_unseen(day - 14, today, 1).evicted,
                0,
                "day +{}",
                day - today
            );
        }
        assert_eq!(
            catalog
                .evict_unseen(today + grace + 1 - 14, today, 1)
                .evicted,
            1
        );
        assert!(catalog.get_by_market_id(1).is_none());
        assert!(catalog.get_by_market_id(2).is_some());

        // A stored day from the future must not make a row immortal.
        let catalog = Catalog::from_stored(vec![(row(1), Some(today + 1000))], 14);
        assert_eq!(catalog.snapshot()[0].1, today);
    }

    /// End to end through the reconcile task's own helpers: a full walk
    /// against a Gamma stand-in, then eviction, then persistence.
    #[tokio::test]
    async fn reconcile_then_evict_drops_stale_rows_and_persists_last_seen_days() {
        fn market(id: u64) -> Value {
            json!({
                "id": id.to_string(),
                "updatedAt": "2026-01-01T00:00:00Z",
                "conditionId": format!("0x{}", format!("{id:02x}").repeat(32)),
                "clobTokenIds": [id.to_string()],
                "tags": [],
                "events": []
            })
        }
        async fn list_markets(State(markets): State<Arc<RwLock<Vec<Value>>>>) -> Json<Value> {
            Json(json!({ "markets": markets.read().unwrap().clone(), "next_cursor": "" }))
        }
        let listed = Arc::new(RwLock::new(vec![market(10)]));
        let app = Router::new()
            .route("/markets/keyset", get(list_markets))
            .with_state(listed.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let gamma = GammaClient::new(format!("http://{address}")).unwrap();

        // Market 10 as Gamma describes it, last seen long ago; market 99 is
        // one Gamma no longer lists at all.
        let known: GammaMarket = serde_json::from_value(market(10)).unwrap();
        let today = today_day();
        let catalog = Arc::new(Catalog::from_stored(
            vec![
                (compact_market(known).unwrap(), Some(today - 40)),
                (row(99), Some(today - 40)),
            ],
            14,
        ));

        let walk_day = today_day();
        assert_eq!(reconcile_full(&gamma, &catalog, 0).await.unwrap(), 0);
        let mut last_fresh = 0;
        let eviction = evict_after_reconcile(&catalog, 14, walk_day, &mut last_fresh).await;
        assert_eq!(eviction.evicted, 1);
        assert_eq!(last_fresh, 1);
        assert!(catalog.get_by_market_id(10).is_some());
        assert!(catalog.get_by_market_id(99).is_none());

        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        persist_catalog(&storage, &catalog, None, None)
            .await
            .unwrap();
        let rows = storage.load_catalog_rows().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0.market_id, 10);
        assert_eq!(rows[0].1, Some(today));

        // The next walk comes back empty (Gamma cut it short): the guard
        // keeps market 10 even once it looks stale.
        listed.write().unwrap().clear();
        assert_eq!(reconcile_full(&gamma, &catalog, 0).await.unwrap(), 0);
        let eviction = catalog.evict_unseen(today + 1, today + 1, (last_fresh / 2).max(1));
        assert!(eviction.skipped);
        assert!(catalog.get_by_market_id(10).is_some());

        // Retention 0 turns eviction off.
        assert_eq!(
            evict_after_reconcile(&catalog, 0, walk_day, &mut last_fresh).await,
            Eviction::default()
        );
        server.abort();
    }

    fn group_ids(catalog: &Catalog, event_id: u64, max: usize) -> Result<Vec<u64>, &'static str> {
        match catalog.atomic_group(event_id, max) {
            AtomicGroup::Found(markets) => Ok(markets.iter().map(|m| m.market_id).collect()),
            AtomicGroup::Incomplete => Err("incomplete"),
            AtomicGroup::TooLarge => Err("too large"),
        }
    }

    /// Real Gamma rows: the group comes back whole, in sub-market index
    /// order (which here is also market id order).
    #[test]
    fn atomic_group_lists_every_sub_market_of_a_real_gamma_event() {
        let catalog = atomic_fixture_catalog(vec![], &[]);
        assert_eq!(
            group_ids(&catalog, 1_496_120, 100),
            Ok((7_538_186..=7_538_191).collect())
        );
        assert_eq!(
            group_ids(&catalog, 1_490_777, 100),
            Ok((7_510_971..=7_510_977).collect())
        );
        for market in match catalog.atomic_group(1_490_777, 100) {
            AtomicGroup::Found(markets) => markets,
            _ => unreachable!(),
        } {
            assert!(market.neg_risk);
            assert_eq!(market.token_ids.len(), 2);
            assert_ne!(market.token_ids[0], market.token_ids[1]);
        }
        // An event Gamma never listed.
        assert_eq!(group_ids(&catalog, 42, 100), Err("incomplete"));
    }

    /// All or nothing: one sub-market missing (any index, also the first
    /// and the last) gives no group at all.
    #[test]
    fn atomic_group_is_incomplete_when_any_sub_market_is_missing() {
        for missing in [7_538_186, 7_538_188, 7_538_191] {
            let catalog = atomic_fixture_catalog(vec![], &[missing]);
            assert_eq!(
                group_ids(&catalog, 1_496_120, 100),
                Err("incomplete"),
                "{missing}"
            );
            // The other event is not affected.
            assert!(group_ids(&catalog, 1_490_777, 100).is_ok());
        }
    }

    #[test]
    fn atomic_group_over_the_limit_is_too_large() {
        let catalog = atomic_fixture_catalog(vec![], &[]);
        assert!(group_ids(&catalog, 1_496_120, 6).is_ok());
        assert_eq!(group_ids(&catalog, 1_496_120, 5), Err("too large"));
        assert_eq!(group_ids(&catalog, 1_490_777, 6), Err("too large"));
    }

    /// A market that says it belongs to an event whose sub-markets have a
    /// different base id makes the event ambiguous: no group, for good.
    #[test]
    fn an_event_with_two_different_bases_never_gives_a_group() {
        let catalog = atomic_fixture_catalog(vec![], &[]);
        let foreign = catalog.get_by_market_id(7_510_971).unwrap().condition_id;
        catalog.link_event(1_496_120, &foreign);
        assert_eq!(group_ids(&catalog, 1_496_120, 100), Err("incomplete"));
        // A V2 (hashed) condition id is not a link at all.
        catalog.link_event(1_490_777, &[0xab; 32]);
        assert!(group_ids(&catalog, 1_490_777, 100).is_ok());
    }

    /// Event links survive a restart through `event_links.json`.
    #[test]
    fn event_links_round_trip_through_storage() {
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        assert!(storage.load_event_links().is_empty());

        let catalog = atomic_fixture_catalog(vec![], &[]);
        let links = catalog.take_event_links().expect("links changed");
        assert_eq!(links.len(), 2);
        assert!(catalog.take_event_links().is_none(), "nothing new to save");
        storage.save_event_links(&links).unwrap();

        // A new process: same markets from catalog.bin, links from the file.
        let markets = catalog
            .snapshot()
            .into_iter()
            .map(|(market, _)| (*market).clone())
            .collect();
        let restarted = Catalog::new(markets);
        assert_eq!(group_ids(&restarted, 1_496_120, 100), Err("incomplete"));
        restarted.restore_event_links(storage.load_event_links());
        assert_eq!(
            group_ids(&restarted, 1_496_120, 100),
            Ok((7_538_186..=7_538_191).collect())
        );
        assert_eq!(group_ids(&restarted, 1_490_777, 100).unwrap().len(), 7);
    }

    #[test]
    fn compacts_and_deduplicates_market_and_event_tags() {
        let raw: GammaMarket = serde_json::from_str(&format!(
            r#"{{"id":"42","conditionId":"0x{}","clobTokenIds":"[\"1\",\"2\"]","tags":[{{"id":"1"}}],"events":[{{"tags":[{{"id":"1"}},{{"id":"64"}}]}}]}}"#,
            "11".repeat(32)
        ))
        .unwrap();
        let market = compact_market(raw).unwrap();
        assert_eq!(market.market_id, 42);
        assert_eq!(market.tag_ids, vec![1, 64]);
        assert_eq!(market.token_ids.len(), 2);
    }

    #[test]
    fn compact_market_derives_category_and_bet_type_from_real_gamma_response() {
        // Real, unmodified body from
        // `curl https://gamma-api.polymarket.com/markets/3931114?include_tag=true`
        // (captured in the session that added this test) — exercises the
        // actual `sportsMarketType`/`question` field names/casing Gamma sends,
        // not a hand-typed guess at its shape.
        let raw: GammaMarket = serde_json::from_str(
            r#"{"id":"3931114","conditionId":"0xd670e99f38952e39ddf04cd4e19c0df4e8fecd7ac5dd63cb3231c14870c528f9","clobTokenIds":"[\"8221408449366099042936974108854776883972296916119694421577391243493411386529\", \"16025064474467412105709960145278891958438836213695532074918067345023077403103\"]","tags":[{"id":"1"},{"id":"100639"},{"id":"100381"},{"id":"678"}],"sportsMarketType":"moneyline","question":"New York Yankees vs. Los Angeles Angels"}"#,
        )
        .unwrap();
        let market = compact_market(raw).unwrap();
        assert_eq!(market.market_id, 3_931_114);
        assert_eq!(market.category, crate::model::Category::Sports);
        assert_eq!(market.bet_type, crate::model::BetType::Moneyline);
        assert!(!market.neg_risk, "this real market is not Neg Risk");
    }

    #[test]
    fn compact_market_derives_crypto_category_and_bet_type_from_real_gamma_response() {
        // Real, unmodified body from
        // `curl https://gamma-api.polymarket.com/markets/701502?include_tag=true`
        // (captured in the session that added this test) — Gamma's
        // `sportsMarketType` is absent entirely for crypto markets (unlike
        // weather, where it's present but `null`), so this also exercises
        // `compact_market` with that field genuinely missing from the JSON.
        let raw: GammaMarket = serde_json::from_str(
            r#"{"id":"701502","conditionId":"0x024b68f77bfc019341ee3db8f57c103334e4b9430bba4746d8c94aafd8b36fee","clobTokenIds":"[\"9894510651052373088408067031031513212801618531203062911959630395716258202132\", \"20326394798700413571801660749437036272627203479853632032510011746755865615562\"]","tags":[{"id":"21"},{"id":"235"},{"id":"1312"},{"id":"102134"},{"id":"102536"},{"id":"102458"}],"question":"Will Bitcoin dip to $45,000 by December 31, 2026?"}"#,
        )
        .unwrap();
        let market = compact_market(raw).unwrap();
        assert_eq!(market.market_id, 701_502);
        assert_eq!(market.category, crate::model::Category::Crypto);
        assert_eq!(market.bet_type, crate::model::BetType::PriceTarget);
        assert!(!market.neg_risk, "this real market is not Neg Risk");
    }

    #[test]
    fn compact_market_carries_neg_risk_flag_from_real_gamma_response() {
        // Real, unmodified body from
        // `curl https://gamma-api.polymarket.com/markets/907474?include_tag=true`
        // (captured in the session that added this field) — same market as
        // `resolves_neg_risk_market_via_market_id_not_binary_formula` above
        // and `uma::events::tests::neg_risk_event_binary_formula_yields_wrong_condition_id`,
        // confirmed there to be a genuine Neg Risk market via its adapter
        // requester address; this proves Gamma's own `negRisk` flag for the
        // same market reads `true` and survives `compact_market` unchanged.
        let raw: GammaMarket = serde_json::from_str(
            r#"{"id":"907474","conditionId":"0xa50547851bf565603ad7e866d9d2aa2c6c2ee77b2d390e581bf2e8a53b466902","clobTokenIds":["17475510683200848732023427231607713644344302760946880422689479764378729943963","82234437478180534939203909772091271039341484839669360098313580187608349272477"],"tags":[{"id":"2"}],"negRisk":true}"#,
        )
        .unwrap();
        let market = compact_market(raw).unwrap();
        assert_eq!(market.market_id, 907_474);
        assert!(market.neg_risk);
    }

    #[tokio::test]
    async fn startup_sync_persists_cursor_then_only_applies_increment() {
        type Markets = Arc<RwLock<Vec<Value>>>;

        async fn list_markets(State(markets): State<Markets>) -> Json<Value> {
            Json(json!({
                "markets": markets.read().unwrap().clone(),
                "next_cursor": ""
            }))
        }

        fn market(id: u64, updated_at: &str) -> Value {
            json!({
                "id": id.to_string(),
                "updatedAt": updated_at,
                "conditionId": format!("0x{}", format!("{id:02x}").repeat(32)),
                "clobTokenIds": [id.to_string()],
                "tags": [{"id": "2"}],
                "events": [{"tags": [{"id": "1"}, {"id": "2"}]}]
            })
        }

        let markets = Arc::new(RwLock::new(vec![
            market(2, "2026-09-01T00:00:02Z"),
            market(1, "2026-09-01T00:00:01Z"),
        ]));
        let app = Router::new()
            .route("/markets/keyset", get(list_markets))
            .with_state(markets.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        let catalog = Catalog::new(Vec::new());
        let gamma = GammaClient::new(format!("http://{address}")).unwrap();

        assert_eq!(
            sync_catalog_before_uma(&gamma, &catalog, &storage, 7)
                .await
                .unwrap(),
            2
        );
        assert_eq!(catalog.len(), 2);
        let first: EnrichmentCursor = serde_json::from_str(
            storage
                .load_enrichment_cursor()
                .unwrap()
                .as_deref()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(first.market_id, 2);

        *markets.write().unwrap() = vec![
            market(3, "2026-09-01T00:00:03Z"),
            market(2, "2026-09-01T00:00:02Z"),
            market(1, "2026-09-01T00:00:01Z"),
        ];
        assert_eq!(
            sync_catalog_before_uma(&gamma, &catalog, &storage, 7)
                .await
                .unwrap(),
            1
        );
        assert_eq!(catalog.len(), 3);
        let second: EnrichmentCursor = serde_json::from_str(
            storage
                .load_enrichment_cursor()
                .unwrap()
                .as_deref()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(second.market_id, 3);
        server.abort();
    }

    /// Regression test for the miss-rate bug: ProposePrice/DisputePrice fire
    /// right as a market closes, so an active-only (closed=false) catalog
    /// systematically misses almost every real event. This proves the
    /// closed-market sync (a) picks up a market that just closed, within the
    /// lookback window, and (b) still excludes one that closed long before
    /// it — the catalog isn't supposed to hold every market that has ever
    /// closed, only a bounded recent window.
    #[tokio::test]
    async fn recently_closed_markets_are_cached_but_old_ones_are_not() {
        use axum::extract::Query;
        use std::collections::HashMap;

        #[derive(Clone, Default)]
        struct MarketsByStatus {
            active: Arc<RwLock<Vec<Value>>>,
            closed: Arc<RwLock<Vec<Value>>>,
        }

        async fn list_markets(
            State(markets): State<MarketsByStatus>,
            Query(query): Query<HashMap<String, String>>,
        ) -> Json<Value> {
            let source = if query.get("closed").map(String::as_str) == Some("true") {
                &markets.closed
            } else {
                &markets.active
            };
            Json(json!({ "markets": source.read().unwrap().clone(), "next_cursor": "" }))
        }

        fn market(id: u64, updated_at: &str) -> Value {
            json!({
                "id": id.to_string(),
                "updatedAt": updated_at,
                "conditionId": format!("0x{}", format!("{id:02x}").repeat(32)),
                "clobTokenIds": [id.to_string()],
                "tags": [],
                "events": []
            })
        }

        let now = lookback_boundary_date(0); // today, YYYY-MM-DD
        let today_ts = format!("{now}T12:00:00Z");
        let state = MarketsByStatus {
            active: Arc::new(RwLock::new(vec![market(10, &today_ts)])),
            closed: Arc::new(RwLock::new(vec![
                market(20, &today_ts),              // just closed: must be cached
                market(30, "2020-01-01T00:00:00Z"), // closed ages ago: must NOT be cached
            ])),
        };
        let app = Router::new()
            .route("/markets/keyset", get(list_markets))
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        let catalog = Catalog::new(Vec::new());
        let gamma = GammaClient::new(format!("http://{address}")).unwrap();

        sync_catalog_before_uma(&gamma, &catalog, &storage, 3)
            .await
            .unwrap();

        assert!(
            catalog.get_by_market_id(10).is_some(),
            "active market must be cached"
        );
        assert!(
            catalog.get_by_market_id(20).is_some(),
            "market closed today must be cached — this is the ProposePrice miss-rate fix"
        );
        assert!(
            catalog.get_by_market_id(30).is_none(),
            "market closed in 2020 must stay outside the bounded lookback window"
        );
        server.abort();
    }

    /// Regression test for the second, distinct real-world gap: Gamma's
    /// keyset pagination can silently drop a market (production evidence:
    /// several batches of Neg Risk siblings, all created within the same
    /// second, were entirely absent from the catalog days later). Once the
    /// incremental cursor has advanced past a missed market's `updatedAt`,
    /// `sync_incremental`'s own `is_older` check makes that market
    /// permanently unreachable via the fast path — this proves
    /// `reconcile_full` (which ignores the cursor) recovers it anyway, and
    /// that doing so never disturbs the persisted incremental cursor.
    #[tokio::test]
    async fn full_reconciliation_recovers_a_market_the_incremental_cursor_has_passed_by() {
        fn market(id: u64, updated_at: &str) -> Value {
            json!({
                "id": id.to_string(),
                "updatedAt": updated_at,
                "conditionId": format!("0x{}", format!("{id:02x}").repeat(32)),
                "clobTokenIds": [id.to_string()],
                "tags": [],
                "events": []
            })
        }

        async fn list_markets(State(markets): State<Arc<RwLock<Vec<Value>>>>) -> Json<Value> {
            Json(json!({ "markets": markets.read().unwrap().clone(), "next_cursor": "" }))
        }

        // A single market that Gamma's pagination "lost": present in the
        // active listing, but the sync will run with a cursor already past it.
        let markets = Arc::new(RwLock::new(vec![market(10, "2026-01-01T00:00:00Z")]));
        let app = Router::new()
            .route("/markets/keyset", get(list_markets))
            .with_state(markets.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        let catalog = Catalog::new(Vec::new());
        let gamma = GammaClient::new(format!("http://{address}")).unwrap();

        // Simulate "the fast path already moved past this point in time" —
        // exactly what happens after a pagination gap once real, newer
        // markets keep advancing the cursor.
        let stale_cursor = EnrichmentCursor {
            updated_at: "2026-06-01T00:00:00Z".into(),
            market_id: 999,
        };
        storage
            .save_enrichment_cursor(&serde_json::to_string(&stale_cursor).unwrap())
            .unwrap();

        let cursors = CursorPair::load(&storage).unwrap();
        sync_both(&gamma, &catalog, &cursors, 3).await.unwrap();
        assert!(
            catalog.get_by_market_id(10).is_none(),
            "sanity check: the incremental path must indeed miss it, matching the real bug"
        );

        let changed = reconcile_full(&gamma, &catalog, 3).await.unwrap();
        assert_eq!(changed, 1);
        assert!(
            catalog.get_by_market_id(10).is_some(),
            "reconciliation must recover the market the incremental cursor skipped"
        );
        assert_eq!(
            storage.load_enrichment_cursor().unwrap().unwrap(),
            serde_json::to_string(&stale_cursor).unwrap(),
            "reconciliation must never touch the persisted incremental cursor"
        );

        // Idempotent: reconciling again with the market already present
        // finds nothing new to merge.
        assert_eq!(reconcile_full(&gamma, &catalog, 3).await.unwrap(), 0);
        server.abort();
    }

    /// Real, unmodified body of
    /// `curl 'https://gamma-api.polymarket.com/markets/keyset?limit=3&closed=false&include_tag=true&order=id&ascending=false'`
    /// captured 2026-09-28 02:25Z in the session that added
    /// `run_new_market_watch`: two short esports markets (5060739, 5060738)
    /// created seconds before, and a crypto Up/Down market (5060737).
    const REAL_NEWEST_BY_ID_PAGE: &str =
        include_str!("testdata/gamma_keyset_newest_by_id_2026-09-28.json");

    /// Regression test for the 2026-09-26 miss wave: fresh short-lived
    /// markets were proposed before the slow `updatedAt` walk had cached
    /// them. The newest-by-id pass must request `order=id&ascending=false`,
    /// add exactly the markets newer than the catalog's highest id, and stop
    /// there instead of walking the rest of Gamma.
    #[tokio::test]
    async fn newest_market_watch_adds_only_markets_newer_than_the_catalog() {
        use axum::extract::Query;
        use std::collections::HashMap;

        #[derive(Clone, Default)]
        struct Seen(Arc<RwLock<Vec<HashMap<String, String>>>>);

        async fn list_markets(
            State(seen): State<Seen>,
            Query(query): Query<HashMap<String, String>>,
        ) -> Json<Value> {
            seen.0.write().unwrap().push(query);
            Json(serde_json::from_str(REAL_NEWEST_BY_ID_PAGE).unwrap())
        }

        let seen = Seen::default();
        let app = Router::new()
            .route("/markets/keyset", get(list_markets))
            .with_state(seen.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let gamma = GammaClient::new(format!("http://{address}")).unwrap();

        // The catalog already knows 5060737 (the oldest market on the page).
        let known: GammaPage = serde_json::from_str(REAL_NEWEST_BY_ID_PAGE).unwrap();
        let oldest = known.markets.into_iter().last().unwrap();
        assert_eq!(oldest.id, "5060737");
        let catalog = Catalog::new(vec![compact_market(oldest).unwrap()]);
        assert_eq!(catalog.max_market_id(), 5_060_737);

        let added = sync_newest_markets(&gamma, &catalog, NEW_MARKET_MAX_PAGES)
            .await
            .unwrap();
        assert_eq!(added, 2);
        for id in [5_060_739, 5_060_738] {
            let market = catalog
                .get_by_market_id(id)
                .expect("new market must be cached");
            assert_eq!(
                market.token_ids.len(),
                2,
                "real market {id} has YES/NO tokens"
            );
        }
        assert_eq!(catalog.max_market_id(), 5_060_739);

        let queries = seen.0.read().unwrap().clone();
        assert_eq!(queries.len(), 1, "must stop at the known id, not page on");
        assert_eq!(queries[0].get("order").map(String::as_str), Some("id"));
        assert_eq!(
            queries[0].get("ascending").map(String::as_str),
            Some("false")
        );
        assert_eq!(queries[0].get("closed").map(String::as_str), Some("false"));

        // Nothing newer than the catalog now: no changes, still one request.
        assert_eq!(
            sync_newest_markets(&gamma, &catalog, NEW_MARKET_MAX_PAGES)
                .await
                .unwrap(),
            0
        );
        assert_eq!(seen.0.read().unwrap().len(), 2);
        server.abort();
    }

    /// Regression test for the ~85% refresh failure rate since 2026-09-26:
    /// one failed page used to discard the whole pass. A transient failure
    /// is now retried and the pass completes.
    #[tokio::test]
    async fn incremental_sync_retries_a_transiently_failing_page() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        async fn flaky(State(calls): State<Arc<AtomicUsize>>) -> axum::response::Response {
            use axum::response::IntoResponse;
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                return axum::http::StatusCode::BAD_GATEWAY.into_response();
            }
            Json(serde_json::from_str::<Value>(REAL_NEWEST_BY_ID_PAGE).unwrap()).into_response()
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/markets/keyset", get(flaky))
            .with_state(calls.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let gamma = GammaClient::new(format!("http://{address}")).unwrap();
        let catalog = Catalog::new(Vec::new());

        // max_pages = 1: the real page's next_cursor would otherwise loop.
        let (changed, next) = sync_incremental(&gamma, &catalog, None, false, None, 1)
            .await
            .unwrap();
        assert_eq!(changed, 3);
        assert!(next.is_some());
        assert_eq!(calls.load(Ordering::SeqCst), 2, "one 502, then one retry");

        // A 4xx is not transient: fail fast instead of retrying.
        assert!(!EnrichmentError::Status(reqwest::StatusCode::BAD_REQUEST).is_transient());
        server.abort();
    }
}
