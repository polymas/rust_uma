use std::{
    collections::{HashSet, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info, warn};

use crate::{
    config::{Config, V3Mode},
    enrichment::{AtomicGroup, Catalog},
    forfeit::ForfeitBlocklist,
    hub::{EventHub, FrameHub},
    model::{
        EventKey, EventKind, EventRecord, MarketEnrichment, MultiMarket, PriceOutcome, hex_prefixed,
    },
    stats::{RouteCounts, Stats},
    storage::StorageCommand,
    uma::events::{
        DecodeError, DecodeOptions, RpcLog,
        common::{Route, V3Shape},
        decode_fixed, decode_signal_log, decode_signal_log_with, is_v3_condition_id,
    },
    wire::{WireConfig, encode_frame, encoded_event_len, now_us},
};

/// Size of the trailing enrichment-outcome window backing
/// `Stats::enrichment_recent_hits`/`enrichment_recent_total` — a "how are we
/// doing right now" complement to the all-time counters (see the doc comment
/// on those fields).
const RECENT_ENRICHMENT_WINDOW: usize = 1000;

pub struct Processor {
    config: Arc<Config>,
    catalog: Arc<Catalog>,
    events: Arc<EventHub>,
    batch_tx: mpsc::Sender<Arc<EventRecord>>,
    storage_tx: mpsc::Sender<StorageCommand>,
    stats: Arc<Stats>,
    /// 电竞弃权排除名单：命中的事件不广播。未启用时是空名单。
    forfeit: Arc<ForfeitBlocklist>,
    sequence: AtomicU64,
    /// Ring of the last `RECENT_ENRICHMENT_WINDOW` enrichment outcomes
    /// (true = hit). A plain `Mutex` is fine here: multiple WSS racers can
    /// call `process` concurrently, but each hold is O(1) with no I/O —
    /// nowhere near the hot-path cost of the network calls this project
    /// actually needs to keep off the hot path.
    recent_enrichment: Mutex<VecDeque<bool>>,
    /// Non-Polymarket requesters already logged once. Each new one gets a
    /// single `info!` (so a future Polymarket adapter that somehow lacks
    /// `market_id` still shows up in the journal), repeats stay silent —
    /// one requester posts 70–110 requests per tx. Only touched on the skip
    /// path, never for events we broadcast.
    seen_foreign_requesters: Mutex<HashSet<[u8; 20]>>,
    /// `(tx, log_index)` of the off-allowlist logs tallied most recently, so
    /// the copies every WSS racer and each backfill deliver count once.
    /// Bounded by `OFF_LIST_RECENT`.
    off_list_recent: Mutex<RecentLogs>,
}

/// Outcome of `Processor::resolve_atomic`.
enum Atomic {
    Found(Arc<MarketEnrichment>, MultiMarket),
    /// The event or one of its sub-markets is not in the catalog.
    Miss,
    /// A price no sub-market answers to, or too many sub-markets.
    Unsupported,
}

/// What becomes of one unique event. Exactly one applies; `RouteCounts` has
/// a counter for each (plus `forfeit_blocked`, decided after `Deliver`).
enum Fate {
    /// Resolved and allowed out (subject to the forfeit blocklist). The
    /// second field is set for a request that settles several markets.
    Deliver(Arc<MarketEnrichment>, Option<MultiMarket>),
    /// V3, resolved, held back because `V3_MODE` is not `on`.
    Shadow(Arc<MarketEnrichment>, Option<MultiMarket>),
    Miss,
    Unsupported,
    RouteMismatch,
}

impl Fate {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Deliver(..) => "deliver",
            Self::Shadow(..) => "shadow",
            Self::Miss => "miss",
            Self::Unsupported => "unsupported",
            Self::RouteMismatch => "route_mismatch",
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum FateKind {
    Deliver,
    Shadow,
    Miss,
    Unsupported,
    RouteMismatch,
}

/// `(transaction hash, log index)` as the RPC sent them.
type LogId = (String, String);
/// Membership set plus insertion order, for a bounded "seen recently" window.
type RecentLogs = (HashSet<LogId>, VecDeque<LogId>);

const OFF_LIST_RECENT: usize = 4096;

impl Processor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: Arc<Config>,
        catalog: Arc<Catalog>,
        events: Arc<EventHub>,
        batch_tx: mpsc::Sender<Arc<EventRecord>>,
        storage_tx: mpsc::Sender<StorageCommand>,
        stats: Arc<Stats>,
        forfeit: Arc<ForfeitBlocklist>,
        initial_sequence: u64,
    ) -> Self {
        Self {
            config,
            catalog,
            events,
            batch_tx,
            storage_tx,
            stats,
            forfeit,
            sequence: AtomicU64::new(initial_sequence),
            recent_enrichment: Mutex::new(VecDeque::with_capacity(RECENT_ENRICHMENT_WINDOW)),
            seen_foreign_requesters: Mutex::new(HashSet::new()),
            off_list_recent: Mutex::new((HashSet::new(), VecDeque::new())),
        }
    }

    /// A log whose emitter is not in `UMA_CONTRACT_ADDRESSES`. It is never
    /// broadcast, never enters the dedup ring and never reaches the WAL — a
    /// ring entry would make the dedup check swallow the event later, when
    /// the emitter has been added to the allowlist and a backfill redelivers
    /// it. What it does get is a tally of how it *would* have fared: decoded
    /// with the allowlist off and looked up in the catalog (see
    /// `stats::OffListEmitter` for why that ratio matters).
    ///
    /// Off the broadcast path by construction: the log is already rejected.
    fn note_off_list(&self, raw: &RpcLog, received_at_us: u64) {
        {
            let mut recent = self
                .off_list_recent
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let key = (raw.transaction_hash.clone(), raw.log_index.clone());
            if !recent.0.insert(key.clone()) {
                return;
            }
            recent.1.push_back(key);
            if recent.1.len() > OFF_LIST_RECENT
                && let Some(oldest) = recent.1.pop_front()
            {
                recent.0.remove(&oldest);
            }
        }
        let Ok(emitter) = decode_fixed::<20>(&raw.address, "address") else {
            return;
        };
        // Same decode as the main path minus the allowlist; a log that is
        // malformed or has no market_id simply cannot be a hit.
        let decoded = decode_signal_log(raw, received_at_us, &[], self.config.require_market_id);
        let (requester, hit) = match &decoded {
            Ok(event) => {
                let request = event.request();
                let market_id = request.ancillary.market_id;
                let hit = self
                    .catalog
                    .resolve(market_id, &request.condition_id)
                    .map(|market| market.market_id);
                (request.requester, hit)
            }
            Err(DecodeError::MissingMarketId { requester }) => (*requester, None),
            Err(_) => ([0; 20], None),
        };
        let first = self.stats.record_off_list(
            emitter,
            requester,
            received_at_us,
            hit.map(|market_id| (market_id, raw.transaction_hash.as_str())),
        );
        if first {
            info!(
                emitter = %hex_prefixed(&emitter),
                requester = %hex_prefixed(&requester),
                tx = %raw.transaction_hash,
                "UMA event from an emitter outside UMA_CONTRACT_ADDRESSES: not broadcasting; further ones are only counted"
            );
        }
        if let Some(market_id) = hit {
            // Every would-be broadcast is logged: this line (with the block)
            // is what a backfill starts from if the emitter turns out to be
            // a contract Polymarket moved to.
            warn!(
                emitter = %hex_prefixed(&emitter),
                requester = %hex_prefixed(&requester),
                market_id,
                tx = %raw.transaction_hash,
                block = %raw.block_number,
                "off-allowlist UMA event resolves in the catalog: not broadcast"
            );
        }
    }

    /// `source` identifies which upstream feed delivered this log (a WSS racer
    /// index/tag, or "backfill"). It's only used for tracing/verification and
    /// the `Stats::source_race` win-rate tally — deduplication and correctness
    /// never depend on it.
    pub async fn process(&self, raw: RpcLog, received_at_us: u64, source: &str) {
        Stats::increment(&self.stats.rpc_logs_received);
        self.stats
            .last_upstream_received_at_us
            .store(received_at_us, Ordering::Relaxed);
        let decoded = match decode_signal_log_with(
            &raw,
            received_at_us,
            &DecodeOptions {
                allowed_emitters: &self.config.contract_address_bytes,
                require_market_id: self.config.require_market_id,
                v3_requesters: self.config.active_v3_requesters(),
            },
        ) {
            Ok(event) => event,
            Err(DecodeError::MissingMarketId { requester }) => {
                Stats::increment(&self.stats.foreign_requests_skipped);
                let first = self
                    .seen_foreign_requesters
                    .lock()
                    .map(|mut seen| seen.insert(requester))
                    .unwrap_or(false);
                if first {
                    info!(
                        requester = %hex_prefixed(&requester),
                        tx = %raw.transaction_hash,
                        "skipping UMA requests without market_id from new requester (not Polymarket); further ones are only counted"
                    );
                }
                return;
            }
            Err(DecodeError::Emitter) => {
                self.note_off_list(&raw, received_at_us);
                return;
            }
            Err(error) => {
                Stats::increment(&self.stats.decode_errors);
                // `warn!` (not `debug!`) deliberately: production runs at the
                // default `info` level, so a `debug!` here left
                // `decode_errors_total` with no way to tell which tx or which
                // `DecodeError` variant caused it — this is rare enough
                // (well under 1% of received logs) that it belongs in the
                // default-level journal, not gated behind a log level nobody
                // enables in prod.
                warn!(%error, tx=%raw.transaction_hash, "discarding undecodable RPC log");
                return;
            }
        };
        let chain = decoded.chain();
        let key = EventKey {
            transaction_hash: chain.transaction_hash,
            log_index: chain.log_index,
            removed: chain.removed,
        };
        if self.events.contains(&key) {
            Stats::increment(&self.stats.duplicates);
            self.stats.record_source_race(source, false);
            return;
        }
        // Resolve enrichment by market_id first: Gamma's condition_id is
        // authoritative for every adapter type (standard and Neg Risk alike),
        // and the catalog is pre-warmed, so this is a local O(1) lookup with no
        // extra RPC round trip. The on-chain derived condition_id only covers
        // standard binary UmaCtfAdapter markets and is the fallback for the
        // rare event whose ancillary data omits market_id.
        let market_id = decoded.request().ancillary.market_id;
        let route = decoded.route();
        let is_v3 = matches!(route, Route::V3(_));
        let found = match route {
            Route::V2 => self
                .catalog
                .resolve(market_id, &decoded.request().condition_id),
            // V3 resolves by `integration_id` only. The derived condition_id
            // is the V2 adapter formula and means nothing for this requester.
            Route::V3(V3Shape::Binary) => {
                market_id.and_then(|id| self.catalog.get_by_market_id(id))
            }
            // Resolved further down, through the event index only.
            Route::V3(V3Shape::Atomic { .. } | V3Shape::Unsupported) => None,
        };
        let atomic = match route {
            Route::V3(V3Shape::Atomic { event_id }) if self.config.v3_atomic => {
                Some(self.resolve_atomic(event_id, &decoded.request().proposed_price))
            }
            _ => None,
        };
        // The market a request resolves to must belong to the same stack as
        // its requester: a V3 request to a structured V3 condition id, a V2
        // request to a hashed one. Anything else is an id collision between
        // two numbering spaces (what broadcast two wrong signals on
        // 2026-11-17).
        let mismatch = found
            .as_ref()
            .is_some_and(|market| is_v3_condition_id(&market.condition_id) != is_v3);
        let fate = match (route, found, mismatch) {
            (Route::V3(V3Shape::Atomic { .. }), _, _) => match atomic {
                Some(Atomic::Found(winner, multi)) => match self.config.v3_mode {
                    V3Mode::On => Fate::Deliver(winner, Some(multi)),
                    V3Mode::Shadow | V3Mode::Off => Fate::Shadow(winner, Some(multi)),
                },
                Some(Atomic::Miss) => Fate::Miss,
                Some(Atomic::Unsupported) | None => Fate::Unsupported,
            },
            (Route::V3(V3Shape::Unsupported), _, _) => Fate::Unsupported,
            (Route::V3(_), Some(_), true) => Fate::RouteMismatch,
            (Route::V3(_), Some(market), false) => match self.config.v3_mode {
                V3Mode::On => Fate::Deliver(market, None),
                V3Mode::Shadow | V3Mode::Off => Fate::Shadow(market, None),
            },
            // V2 is production traffic and this check is new: a mismatch
            // here is only reported, the event still goes out as before.
            (Route::V2, Some(market), mismatch) => {
                if mismatch {
                    warn!(
                        tx = %raw.transaction_hash,
                        market_id = ?market_id,
                        condition_id = %hex_prefixed(&market.condition_id),
                        requester = %hex_prefixed(&decoded.request().requester),
                        "V2 request resolves to a V3 condition id: broadcasting unchanged, check the id spaces"
                    );
                }
                Fate::Deliver(market, None)
            }
            (_, None, _) => Fate::Miss,
        };
        // V3 stays out of the all-time and recent enrichment figures (and so
        // out of the console's miss-rate alerts) until it is live traffic.
        let counts_as_enrichment = !is_v3 || self.config.v3_mode == V3Mode::On;
        match &fate {
            Fate::Deliver(..) if counts_as_enrichment => {
                self.record_recent_enrichment(true);
                Stats::increment(&self.stats.enrichment_hits);
                if market_id.is_some() {
                    Stats::increment(&self.stats.enrichment_hits_via_market_id);
                }
            }
            Fate::Miss if counts_as_enrichment => {
                self.record_recent_enrichment(false);
                Stats::increment(&self.stats.enrichment_misses);
            }
            _ => {}
        }
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed) + 1;
        let block_number = decoded.chain().block_number;
        // A DisputePrice's price is the value under dispute, not a fresh
        // answer — only a Propose's own price is a real signal (see
        // proto/polyuma/wire/v1/uma.proto's UmaEvent.price_outcome doc comment).
        let price_outcome = match (decoded.kind(), route) {
            // The top-level market of an atomic request is its winner, which
            // resolves Yes whatever the numeric price is (`k * 1e18`: read as
            // a binary price, k = 0 would say token 1).
            (EventKind::Propose, Route::V3(V3Shape::Atomic { .. })) => PriceOutcome::Token0,
            (EventKind::Propose, _) => {
                PriceOutcome::from_propose_price(&decoded.request().proposed_price)
            }
            (EventKind::Dispute, _) => PriceOutcome::Unspecified,
        };
        match &fate {
            Fate::Deliver(..) => {}
            Fate::Miss => {
                // At `warn!` (not `debug!`) deliberately: this is the only record
                // of the event — an enrichment miss is no longer broadcast (see
                // below, `batch_tx.send` is skipped for it), so this line and the
                // stats counters above are the entire "local record" of it. Must
                // be visible in production logs at the default log level, not
                // only when someone happens to be running with RUST_LOG=debug.
                // Carries enough to investigate without a follow-up query:
                // market_id (or its absence — a different root cause than
                // "market_id present but uncached"), the derived condition_id
                // (what a standard-adapter lookup would have used), requester
                // (which Adapter this is — helps spot Neg Risk/unknown adapter
                // patterns), and the tx/block to cross-reference on-chain.
                warn!(
                    tx = %raw.transaction_hash,
                    block = block_number,
                    kind = ?decoded.kind(),
                    market_id = ?market_id,
                    derived_condition_id = %hex_prefixed(&decoded.request().condition_id),
                    requester = %hex_prefixed(&decoded.request().requester),
                    route = if is_v3 { "v3" } else { "v2" },
                    source,
                    "enrichment miss: not broadcasting, logged locally only"
                );
            }
            Fate::Shadow(market, multi) => {
                // The whole point of shadow mode: this line is what gets
                // checked against Gamma's final results before going live.
                info!(
                    tx = %raw.transaction_hash,
                    log_index = decoded.chain().log_index,
                    block = block_number,
                    kind = ?decoded.kind(),
                    market_id = market.market_id,
                    condition_id = %hex_prefixed(&market.condition_id),
                    price_outcome = ?price_outcome,
                    neg_risk = market.neg_risk,
                    related_markets = multi.as_ref().map_or(0, |multi| multi.others.len()),
                    winner_index = multi.as_ref().map(|multi| multi.winner_index),
                    expires_at_unix = decoded.request().expires_at_unix,
                    "v3 shadow: resolved, not broadcasting"
                );
            }
            Fate::Unsupported => {
                info!(
                    tx = %raw.transaction_hash,
                    log_index = decoded.chain().log_index,
                    block = block_number,
                    kind = ?decoded.kind(),
                    "v3 request with an unsupported shape (atomic Neg Risk?): not broadcasting"
                );
            }
            Fate::RouteMismatch => {
                warn!(
                    tx = %raw.transaction_hash,
                    block = block_number,
                    market_id = ?market_id,
                    "v3 request resolves to a market that is not V3 (id collision): not broadcasting"
                );
            }
        }
        debug!(
            source,
            tx = %raw.transaction_hash,
            market_id = ?market_id,
            fate = fate.as_str(),
            "event accepted"
        );
        let kind = decoded.kind();
        // Only an event that may be broadcast keeps its enrichment. Every
        // other fate is stored the way a miss is, so the journal, the resume
        // cursor computed from it at startup (`main.rs`) and any replay all
        // agree it was never sent.
        let (enrichment, multi, fate) = match fate {
            Fate::Deliver(market, multi) => (Some(market), multi, FateKind::Deliver),
            Fate::Shadow(..) => (None, None, FateKind::Shadow),
            Fate::Miss => (None, None, FateKind::Miss),
            Fate::Unsupported => (None, None, FateKind::Unsupported),
            Fate::RouteMismatch => (None, None, FateKind::RouteMismatch),
        };
        let record = Arc::new(EventRecord {
            sequence,
            event: decoded,
            enrichment,
            price_outcome,
            multi,
        });
        if !self.events.insert(record.clone()) {
            Stats::increment(&self.stats.duplicates);
            self.stats.record_source_race(source, false);
            return;
        }
        self.stats.record_source_race(source, true);
        Stats::increment(&self.stats.events_decoded);
        Stats::set_max(&self.stats.latest_block, block_number);

        if self
            .storage_tx
            .try_send(StorageCommand::Event(record.clone()))
            .is_err()
        {
            Stats::increment(&self.stats.storage_queue_dropped);
        }
        let mut counts = RouteCounts {
            events: 1,
            proposes: (kind == EventKind::Propose) as u64,
            disputes: (kind == EventKind::Dispute) as u64,
            ..Default::default()
        };
        // An event that is not delivered has no token_ids to act on (or must
        // not be acted on) — it stops here: dedup ring + WAL + the log line
        // above are its only record, never `batch_tx`/WSS.
        match fate {
            FateKind::Deliver => {}
            FateKind::Shadow => counts.shadowed = 1,
            FateKind::Miss => counts.misses = 1,
            FateKind::Unsupported => counts.unsupported = 1,
            FateKind::RouteMismatch => counts.route_mismatch = 1,
        }
        if fate != FateKind::Deliver {
            self.stats
                .routes
                .record(is_v3, received_at_us / 1_000_000, &counts);
            return;
        }
        // 电竞弃权排除名单：这场比赛有局被判弃权，结果可能因争议反转，不广播。
        // 和 miss 一样照样进去重环与 WAL；只是一次读锁 + HashMap 查询，不碰网络。
        // 一个请求决定多个子市场时，任何一个子市场在名单里都整条不发。
        let blocked = record
            .condition_ids()
            .find_map(|condition_id| self.forfeit.lookup(&condition_id));
        if let Some(match_id) = blocked {
            self.forfeit.record_blocked(&record, match_id);
            warn!(
                tx = %raw.transaction_hash,
                condition_id = %hex_prefixed(&record.resolved_condition_id()),
                pandascore_match_id = match_id,
                "forfeit blocklist hit: not broadcasting"
            );
            counts.forfeit_blocked = 1;
            self.stats
                .routes
                .record(is_v3, received_at_us / 1_000_000, &counts);
            return;
        }
        counts.broadcast = 1;
        self.stats
            .routes
            .record(is_v3, received_at_us / 1_000_000, &counts);
        if self.batch_tx.send(record).await.is_err() {
            error!("batch pipeline stopped");
        }
    }

    /// Maps an atomic Neg Risk request to its winner and the other
    /// sub-markets. `price` is `k * 1e18`: sub-market `k` resolves Yes. For a
    /// dispute it is the price under dispute, so the same winner comes out.
    fn resolve_atomic(&self, event_id: u64, price: &[u8; 32]) -> Atomic {
        const E18: u128 = 1_000_000_000_000_000_000;
        // The contract rejects a negative price, one that is not a multiple
        // of 1e18 and an index past the last sub-market
        // (`OOReporterModule._getSettledResult`): such a proposal can sit on
        // the oracle but can never settle a market.
        if price[..16].iter().any(|byte| *byte != 0) {
            return Atomic::Unsupported;
        }
        let value = u128::from_be_bytes(price[16..].try_into().expect("16 bytes"));
        if value % E18 != 0 {
            return Atomic::Unsupported;
        }
        let winner_index = value / E18;
        let mut markets = match self
            .catalog
            .atomic_group(event_id, crate::config::V3_ATOMIC_MAX_MARKETS)
        {
            AtomicGroup::Found(markets) => markets,
            AtomicGroup::Incomplete => return Atomic::Miss,
            AtomicGroup::TooLarge => return Atomic::Unsupported,
        };
        if winner_index >= markets.len() as u128 {
            return Atomic::Unsupported;
        }
        let winner = markets.remove(winner_index as usize);
        Atomic::Found(
            winner,
            MultiMarket {
                winner_index: winner_index as u32,
                others: markets,
            },
        )
    }

    /// Pushes one outcome into the trailing window and republishes the
    /// window's hit count / size onto `Stats` — see `RECENT_ENRICHMENT_WINDOW`
    /// and the doc comment on `Stats::enrichment_recent_hits`.
    fn record_recent_enrichment(&self, hit: bool) {
        let mut window = self
            .recent_enrichment
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        window.push_back(hit);
        if hit {
            Stats::increment(&self.stats.enrichment_recent_hits);
        }
        if window.len() > RECENT_ENRICHMENT_WINDOW && window.pop_front() == Some(true) {
            Stats::decrement_saturating(&self.stats.enrichment_recent_hits);
        }
        self.stats
            .enrichment_recent_total
            .store(window.len() as u64, Ordering::Relaxed);
    }

    pub fn checkpoint(&self, block: u64) {
        if self
            .storage_tx
            .try_send(StorageCommand::Checkpoint(block))
            .is_err()
        {
            Stats::increment(&self.stats.storage_queue_dropped);
        }
    }
}

pub async fn run_batcher(
    config: Arc<Config>,
    frames: Arc<FrameHub>,
    stats: Arc<Stats>,
    mut rx: mpsc::Receiver<Arc<EventRecord>>,
    mut shutdown: watch::Receiver<bool>,
) {
    let wire_config = WireConfig {
        zstd_threshold: config.zstd_threshold,
        max_decompressed_bytes: config.max_decompressed_bytes,
    };
    let mut batch_sequence = 0_u64;
    let mut pending = None;
    loop {
        let first = if let Some(event) = pending.take() {
            event
        } else {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() { break; }
                    continue;
                }
                event = rx.recv() => match event {
                    Some(event) => event,
                    None => break,
                }
            }
        };
        let mut estimated_bytes = encoded_event_len(&first);
        let mut batch = vec![first];
        while batch.len() < config.batch_max_events.max(1) {
            let Ok(next) = rx.try_recv() else {
                break;
            };
            let next_size = encoded_event_len(&next);
            if estimated_bytes + next_size > config.batch_max_bytes && !batch.is_empty() {
                pending = Some(next);
                break;
            }
            estimated_bytes += next_size;
            batch.push(next);
        }
        batch_sequence = batch_sequence.wrapping_add(1).max(1);
        match encode_frame(batch_sequence, &batch, &wire_config) {
            Ok(frame) => {
                stats
                    .last_broadcast_at_us
                    .store(now_us(), Ordering::Relaxed);
                frames.publish(Arc::new(frame));
            }
            Err(error) => error!(%error, events=batch.len(), "encode WSS batch"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::test_config,
        model::{BetType, Category, MarketEnrichment},
        uma::events::{RpcLog, TOPIC_PROPOSE_PRICE},
    };

    fn abi_word(value: u64) -> [u8; 32] {
        let mut word = [0_u8; 32];
        word[24..].copy_from_slice(&value.to_be_bytes());
        word
    }

    fn address_word(byte: u8) -> [u8; 32] {
        let mut word = [0_u8; 32];
        word[12..].fill(byte);
        word
    }

    /// Minimal but genuinely ABI-decodable ProposePrice log — just enough for
    /// `decode_signal_log` to succeed with `market_id: 42` in the ancillary
    /// text, so these tests exercise the real decode path rather than a
    /// hand-built `UmaEvent`. Mirrors
    /// `uma::events::tests::log` (kept local rather than shared/exported —
    /// this only needs "some valid propose log", not decode-correctness
    /// coverage, which belongs to that module).
    fn propose_log() -> RpcLog {
        let ancillary = b"q: Will it happen? res_data: p1: 0, p2: 1, p3: 0.5, market_id: 42, initializer: 1111111111111111111111111111111111111111";
        let offset = 6 * 32;
        let mut data = vec![0_u8; offset + 32 + ancillary.len()];
        data[..32].fill(0x44);
        data[32..64].copy_from_slice(&abi_word(100));
        data[64..96].copy_from_slice(&abi_word(offset as u64));
        data[96..128].fill(0x55);
        data[128..160].copy_from_slice(&abi_word(200));
        data[160..192].copy_from_slice(&address_word(0x66));
        data[offset..offset + 32].copy_from_slice(&abi_word(ancillary.len() as u64));
        data[offset + 32..].copy_from_slice(ancillary);
        RpcLog {
            address: format!("0x{}", "aa".repeat(20)),
            topics: vec![
                TOPIC_PROPOSE_PRICE.into(),
                format!("0x{}", hex::encode(address_word(1))),
                format!("0x{}", hex::encode(address_word(2))),
            ],
            data: format!("0x{}", hex::encode(data)),
            block_number: "0xa".into(),
            block_hash: format!("0x{}", "bb".repeat(32)),
            transaction_hash: format!("0x{}", "cc".repeat(32)),
            transaction_index: Some("0x2".into()),
            log_index: "0x1".into(),
            removed: false,
        }
    }

    /// Builds a `Processor` wired to channels the test can poll, plus the
    /// `Catalog` it should resolve against (empty catalog => every event
    /// misses enrichment; a catalog seeded with `market_id: 42` => hits).
    fn build_processor(
        catalog: Catalog,
    ) -> (
        Processor,
        mpsc::Receiver<Arc<EventRecord>>,
        mpsc::Receiver<StorageCommand>,
    ) {
        build_processor_with(catalog, Arc::new(ForfeitBlocklist::disabled()))
    }

    fn build_processor_with(
        catalog: Catalog,
        forfeit: Arc<ForfeitBlocklist>,
    ) -> (
        Processor,
        mpsc::Receiver<Arc<EventRecord>>,
        mpsc::Receiver<StorageCommand>,
    ) {
        let (batch_tx, batch_rx) = mpsc::channel(4);
        let (storage_tx, storage_rx) = mpsc::channel(4);
        let processor = Processor::new(
            Arc::new(test_config()),
            Arc::new(catalog),
            Arc::new(EventHub::new(16)),
            batch_tx,
            storage_tx,
            Arc::new(Stats::default()),
            forfeit,
            0,
        );
        (processor, batch_rx, storage_rx)
    }

    /// Real non-Polymarket requests (see the fixture's doc in
    /// `uma::events::tests`) are skipped and counted as foreign, never as
    /// decode errors, and nothing reaches storage or the batcher. A batch of
    /// them must not inflate `decode_errors_total` — that is what kept the
    /// console's "decode errors surging" alert firing.
    #[tokio::test]
    async fn foreign_requests_are_counted_apart_from_decode_errors() {
        let mut config = test_config();
        config.require_market_id = true;
        let (batch_tx, mut batch_rx) = mpsc::channel(4);
        let (storage_tx, mut storage_rx) = mpsc::channel(4);
        let processor = Processor::new(
            Arc::new(config),
            Arc::new(Catalog::new(Vec::new())),
            Arc::new(EventHub::new(16)),
            batch_tx,
            storage_tx,
            Arc::new(Stats::default()),
            Arc::new(ForfeitBlocklist::disabled()),
            0,
        );
        let logs: Vec<RpcLog> =
            serde_json::from_str(include_str!("uma/events/testdata/foreign_requests.json"))
                .unwrap();
        for raw in &logs {
            processor.process(raw.clone(), 1, "test").await;
            processor.process(raw.clone(), 2, "test").await;
        }
        let mut broken = propose_log();
        broken.data = "0x00".into();
        processor.process(broken, 3, "test").await;

        assert_eq!(
            processor
                .stats
                .foreign_requests_skipped
                .load(Ordering::Relaxed),
            (logs.len() * 2) as u64
        );
        assert_eq!(processor.stats.decode_errors.load(Ordering::Relaxed), 1);
        assert_eq!(processor.seen_foreign_requesters.lock().unwrap().len(), 2);
        assert!(batch_rx.try_recv().is_err());
        assert!(storage_rx.try_recv().is_err());
    }

    /// Real log, unmodified: tx 0xc7aa7075…34df, log 1304 (fetched with
    /// `eth_getTransactionReceipt` on 2026-11-19). Emitter 0x57827d48… is not
    /// a Polymarket oracle; its ancillary reads "Bitcoin Up or Down - Nov 17,
    /// 9:15PM-9:30PM ET" with `market_id: 1076131`, an id from that project's
    /// own numbering. Gamma's market 1076131 is "Will Pudgy Penguins floor
    /// price reach 10 ETH before 2027?", so with the allowlist off this
    /// propose was broadcast on 2026-11-17 as a signal for that still-open
    /// market.
    const OFF_LIST_PROPOSE: &str = include_str!("uma/events/testdata/offlist_emitter_propose.json");

    fn colliding_market() -> MarketEnrichment {
        MarketEnrichment {
            market_id: 1_076_131,
            condition_id: [0x77; 32],
            token_ids: vec![[1; 32], [2; 32]],
            tag_ids: vec![1],
            category: crate::model::Category::Unspecified,
            bet_type: crate::model::BetType::Unspecified,
            neg_risk: false,
        }
    }

    fn processor_with_allowlist(
        allowlist: Vec<[u8; 20]>,
    ) -> (
        Processor,
        mpsc::Receiver<Arc<EventRecord>>,
        mpsc::Receiver<StorageCommand>,
    ) {
        let mut config = test_config();
        config.require_market_id = true;
        config.contract_address_bytes = allowlist;
        let (batch_tx, batch_rx) = mpsc::channel(4);
        let (storage_tx, storage_rx) = mpsc::channel(4);
        let processor = Processor::new(
            Arc::new(config),
            Arc::new(Catalog::new(vec![colliding_market()])),
            Arc::new(EventHub::new(16)),
            batch_tx,
            storage_tx,
            Arc::new(Stats::default()),
            Arc::new(ForfeitBlocklist::disabled()),
            0,
        );
        (processor, batch_rx, storage_rx)
    }

    /// The bug this guards against, reproduced: without the allowlist the
    /// foreign propose resolves by id collision and goes out.
    #[tokio::test]
    async fn without_the_allowlist_a_foreign_emitter_colliding_id_is_broadcast() {
        let raw: RpcLog = serde_json::from_str(OFF_LIST_PROPOSE).unwrap();
        let (processor, mut batch_rx, _storage_rx) = processor_with_allowlist(Vec::new());
        processor.process(raw, 1, "test").await;
        let sent = batch_rx.try_recv().expect("broadcast (the 2026-11-17 bug)");
        assert_eq!(sent.enrichment.as_ref().unwrap().market_id, 1_076_131);
    }

    #[tokio::test]
    async fn off_allowlist_emitter_is_tallied_with_its_catalog_hit_but_never_broadcast() {
        let raw: RpcLog = serde_json::from_str(OFF_LIST_PROPOSE).unwrap();
        let polymarket_oracle =
            decode_fixed::<20>("0x2c0367a9db231ddebd88a94b4f6461a6e47c58b1", "address").unwrap();
        let (processor, mut batch_rx, mut storage_rx) =
            processor_with_allowlist(vec![polymarket_oracle]);

        // Two deliveries of the same log (WSS racer + backfill) count once.
        processor.process(raw.clone(), 10, "wss[0]").await;
        processor.process(raw.clone(), 11, "backfill").await;

        assert!(batch_rx.try_recv().is_err(), "must not be broadcast");
        assert!(storage_rx.try_recv().is_err(), "must not reach the WAL");
        assert!(
            processor.events.snapshot().is_empty(),
            "must not enter the dedup ring: a later backfill has to be able to deliver it"
        );
        let stats = &processor.stats;
        assert_eq!(stats.off_list_events.load(Ordering::Relaxed), 1);
        assert_eq!(stats.off_list_catalog_hits.load(Ordering::Relaxed), 1);
        assert_eq!(stats.decode_errors.load(Ordering::Relaxed), 0);
        let emitters = stats.off_list_emitters.lock().unwrap();
        let emitter =
            decode_fixed::<20>("0x57827d48da09ba227afda89c083b4e35972aa741", "address").unwrap();
        let tally = emitters.get(&emitter).expect("tracked per emitter");
        assert_eq!((tally.events, tally.catalog_hits), (1, 1));
        assert_eq!(tally.last_hit_market_id, 1_076_131);
        assert_eq!(
            tally.last_requester,
            decode_fixed::<20>("0xc97c5aa5180731c7bb741fc9b3c293272ca8d33d", "requester").unwrap()
        );
        assert_eq!(tally.first_seen_us, 10);
    }

    /// The other half: the same event from an emitter that *is* on the list
    /// still goes out, i.e. the allowlist is the only thing that changed.
    #[tokio::test]
    async fn allowlisted_emitter_is_still_broadcast() {
        let raw: RpcLog = serde_json::from_str(OFF_LIST_PROPOSE).unwrap();
        let emitter = decode_fixed::<20>(&raw.address, "address").unwrap();
        let (processor, mut batch_rx, _storage_rx) = processor_with_allowlist(vec![emitter]);
        processor.process(raw, 1, "test").await;
        assert!(batch_rx.try_recv().is_ok());
        assert_eq!(processor.stats.off_list_events.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn enrichment_miss_is_recorded_locally_but_never_broadcast() {
        let (processor, mut batch_rx, mut storage_rx) = build_processor(Catalog::new(Vec::new()));

        processor.process(propose_log(), 1, "test").await;

        // Never handed to the batcher — nothing to broadcast downstream.
        assert!(batch_rx.try_recv().is_err());
        // Still the "local record": written to storage (events.wal).
        assert!(matches!(
            storage_rx.try_recv(),
            Ok(StorageCommand::Event(_))
        ));
        assert_eq!(processor.stats.enrichment_misses.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn enrichment_hit_is_broadcast() {
        let market = MarketEnrichment {
            market_id: 42,
            condition_id: [9; 32],
            token_ids: vec![[1; 32], [2; 32]],
            tag_ids: vec![],
            category: Category::Unspecified,
            bet_type: BetType::Unspecified,
            neg_risk: false,
        };
        let (processor, mut batch_rx, mut storage_rx) = build_processor(Catalog::new(vec![market]));

        processor.process(propose_log(), 1, "test").await;

        assert!(batch_rx.try_recv().is_ok());
        assert!(matches!(
            storage_rx.try_recv(),
            Ok(StorageCommand::Event(_))
        ));
        assert_eq!(processor.stats.enrichment_hits.load(Ordering::Relaxed), 1);
    }

    /// 端到端：解码 → Catalog::resolve 命中 → condition_id 在弃权排除名单里 →
    /// 不进 batcher（不广播），但照样写 WAL、记一条被拦事件。
    #[tokio::test]
    async fn forfeit_blocklisted_condition_is_stored_but_never_broadcast() {
        use crate::forfeit::pb;
        let market = MarketEnrichment {
            market_id: 42,
            condition_id: [9; 32],
            token_ids: vec![[1; 32], [2; 32]],
            tag_ids: vec![],
            category: Category::Unspecified,
            bet_type: BetType::Unspecified,
            neg_risk: false,
        };
        let forfeit = Arc::new(ForfeitBlocklist::enabled_for_test());
        forfeit.apply(&pb::ForfeitEvent {
            sequence: 1,
            pandascore_match_id: 77,
            lookup_status: pb::LookupStatus::Matched as i32,
            condition_ids: vec![vec![9; 32]],
            ..Default::default()
        });
        let (processor, mut batch_rx, mut storage_rx) =
            build_processor_with(Catalog::new(vec![market]), forfeit.clone());

        processor.process(propose_log(), 1, "test").await;

        assert!(batch_rx.try_recv().is_err());
        assert!(matches!(
            storage_rx.try_recv(),
            Ok(StorageCommand::Event(_))
        ));
        assert_eq!(forfeit.blocked_events_total(), 1);
        let view = forfeit.view();
        assert_eq!(view.recent_blocked[0].pandascore_match_id, 77);
        assert_eq!(view.matches[0].blocked_events, 1);
    }

    /// Two racers deliver the same log; whichever wins the dedup race (here,
    /// "wss[0]" — first to call `process`) gets credited a win, the loser
    /// only a delivery. Exercises `Stats::record_source_race`'s three call
    /// sites in `Processor::process` end to end, not just the helper itself.
    #[tokio::test]
    async fn source_race_credits_the_winner_and_not_the_duplicate() {
        let market = MarketEnrichment {
            market_id: 42,
            condition_id: [9; 32],
            token_ids: vec![[1; 32], [2; 32]],
            tag_ids: vec![],
            category: Category::Unspecified,
            bet_type: BetType::Unspecified,
            neg_risk: false,
        };
        let (processor, mut batch_rx, _storage_rx) = build_processor(Catalog::new(vec![market]));

        processor.process(propose_log(), 1, "wss[0]").await;
        processor.process(propose_log(), 2, "wss[1]").await;

        assert!(batch_rx.try_recv().is_ok()); // only the winner's copy is broadcast
        assert!(batch_rx.try_recv().is_err());

        let race = processor.stats.source_race.lock().unwrap();
        assert_eq!(race["wss[0]"].received, 1);
        assert_eq!(race["wss[0]"].won, 1);
        assert_eq!(race["wss[1]"].received, 1);
        assert_eq!(race["wss[1]"].won, 0);
    }

    // ---- Polymarket V3, on the real logs of `uma/events/testdata/v3_requests.json` ----

    use crate::uma::events::tests::{V3_REQUESTER, v3_logs};

    /// A V3 market as Gamma lists it: token ids are the condition id with
    /// the outcome index in the last byte.
    fn v3_market(market_id: u64, condition_id: &str, neg_risk: bool) -> MarketEnrichment {
        let condition_id = decode_fixed::<32>(condition_id, "condition_id").unwrap();
        let mut no = condition_id;
        no[31] = 1;
        MarketEnrichment {
            market_id,
            condition_id,
            token_ids: vec![condition_id, no],
            tag_ids: vec![],
            category: Category::Unspecified,
            bet_type: BetType::Unspecified,
            neg_risk,
        }
    }

    /// Gamma markets 7554418 (binary), 7363565 (incremental Neg Risk),
    /// 7545901 (tie), 7492178 (disputed), plus 1496120: a 2026-03 V2 market
    /// whose id equals the `integration_id` of the atomic fixture.
    fn v3_catalog() -> Catalog {
        let mut old_v2 = colliding_market();
        old_v2.market_id = 1_496_120;
        old_v2.condition_id = decode_fixed::<32>(
            "0x248bd20bcb8c083d4d5802a80130d81a0518009c9155f6124fe0f08fe7b8e496",
            "condition_id",
        )
        .unwrap();
        Catalog::new(vec![
            v3_market(
                7_554_418,
                "0x01d8997255cfd33411933cd6c1c15fd672000000000000000000000000000000",
                false,
            ),
            v3_market(
                7_363_565,
                "0x025ba5c3e0d5da1f38650433e0a7bd9021000b00000000000000000000000100",
                true,
            ),
            v3_market(
                7_545_901,
                "0x019f215f3cf8f0831a27fe4b82613114fe000000000000000000000000000000",
                false,
            ),
            v3_market(
                7_492_178,
                "0x01830bef19aa396d49ea8fbc5b042846a5000000000000000000000000000000",
                false,
            ),
            old_v2,
        ])
    }

    fn v3_processor(
        mode: V3Mode,
        catalog: Catalog,
    ) -> (
        Processor,
        mpsc::Receiver<Arc<EventRecord>>,
        mpsc::Receiver<StorageCommand>,
    ) {
        let mut config = test_config();
        config.require_market_id = true;
        config.v3_mode = mode;
        config.v3_requesters = vec![decode_fixed::<20>(V3_REQUESTER, "requester").unwrap()];
        let (batch_tx, batch_rx) = mpsc::channel(64);
        let (storage_tx, storage_rx) = mpsc::channel(64);
        let processor = Processor::new(
            Arc::new(config),
            Arc::new(catalog),
            Arc::new(EventHub::new(64)),
            batch_tx,
            storage_tx,
            Arc::new(Stats::default()),
            Arc::new(ForfeitBlocklist::disabled()),
            0,
        );
        (processor, batch_rx, storage_rx)
    }

    /// Unix seconds, so the stats land in a real 10-minute bucket.
    const T: u64 = 1_796_400_000;

    async fn feed(processor: &Processor, names: &[&str]) {
        for name in names {
            for raw in v3_logs(name) {
                processor.process(raw, T * 1_000_000, "test").await;
            }
        }
    }

    const ALL_V3: [&str; 7] = [
        "binary_propose_token0",
        "neg_risk_incremental_propose",
        "tie_propose",
        "dispute_first",
        "dispute_second",
        "atomic_price_1",
        "atomic_price_5",
    ];

    #[tokio::test]
    async fn v3_shadow_resolves_and_counts_but_never_broadcasts() {
        let (processor, mut batch_rx, mut storage_rx) = v3_processor(V3Mode::Shadow, v3_catalog());
        feed(&processor, &ALL_V3).await;
        // A second delivery of everything (another racer, a backfill).
        feed(&processor, &ALL_V3).await;

        assert!(batch_rx.try_recv().is_err(), "shadow must not broadcast");

        let v3 = processor.stats.routes.snapshot().v3;
        // 11 + 1 + 1 proposes, 2 disputes, 2 atomic proposes — each once.
        assert_eq!(v3.total.events, 17);
        assert_eq!(v3.total.proposes, 15);
        assert_eq!(v3.total.disputes, 2);
        // In the catalog: 7554418, 7363565, 7545901 and both disputes.
        assert_eq!(v3.total.shadowed, 5);
        // The other 10 of the 11-propose batch are not in this catalog.
        assert_eq!(v3.total.misses, 10);
        assert_eq!(v3.total.unsupported, 2);
        assert_eq!(v3.total.broadcast, 0);
        assert_eq!(v3.total.route_mismatch, 0);
        assert_eq!(v3.last_24h(T), v3.total);
        assert_eq!(processor.stats.routes.snapshot().v2.total.events, 0);

        // Journaled the way a miss is — nothing that reads the WAL back
        // (resume cursor, replay) can mistake a shadowed event for a sent one.
        let mut journaled = 0;
        while let Ok(StorageCommand::Event(record)) = storage_rx.try_recv() {
            journaled += 1;
            assert!(record.enrichment.is_none());
            assert_eq!(
                record.to_proto().enrichment_status,
                crate::wire::pb::EnrichmentStatus::Miss as i32
            );
        }
        assert_eq!(journaled, 17);

        // Shadow traffic stays out of the figures the miss-rate alert reads,
        // and is no longer "foreign".
        let stats = &processor.stats;
        assert_eq!(stats.enrichment_hits.load(Ordering::Relaxed), 0);
        assert_eq!(stats.enrichment_misses.load(Ordering::Relaxed), 0);
        assert_eq!(stats.enrichment_recent_total.load(Ordering::Relaxed), 0);
        assert_eq!(stats.foreign_requests_skipped.load(Ordering::Relaxed), 0);
        assert_eq!(stats.decode_errors.load(Ordering::Relaxed), 0);
        assert_eq!(stats.duplicates.load(Ordering::Relaxed), 17);
    }

    #[tokio::test]
    async fn v3_on_broadcasts_gamma_ids_tokens_outcome_and_expiration() {
        let (processor, mut batch_rx, _storage_rx) = v3_processor(V3Mode::On, v3_catalog());
        feed(&processor, &ALL_V3).await;

        let mut sent = Vec::new();
        while let Ok(record) = batch_rx.try_recv() {
            sent.push(record.to_proto());
        }
        let by_market = |id: u64, kind: EventKind| {
            sent.iter()
                .find(|event| event.market_id == id && event.event_type == kind.to_proto())
                .unwrap_or_else(|| panic!("market {id} {kind:?} not broadcast"))
        };
        use crate::wire::pb::PriceOutcome as Pb;
        assert_eq!(sent.len(), 5);

        // Gamma 7554418 "Map 2 Total Rounds: Over/Under 21.5": proposed 1e18,
        // resolved to outcomes[0] ("Over") = clobTokenIds[0].
        let binary = by_market(7_554_418, EventKind::Propose);
        assert_eq!(
            hex::encode(&binary.condition_id),
            "01d8997255cfd33411933cd6c1c15fd672000000000000000000000000000000"
        );
        assert_eq!(binary.token_ids.len(), 2);
        assert_eq!(binary.token_ids[0][31], 0);
        assert_eq!(binary.token_ids[1][31], 1);
        assert_eq!(binary.price_outcome, Pb::Token0 as i32);
        assert_eq!(binary.expires_at_unix, 1_796_355_970);
        assert!(!binary.neg_risk);

        let neg_risk = by_market(7_363_565, EventKind::Propose);
        assert_eq!(neg_risk.price_outcome, Pb::Token1 as i32);
        assert!(neg_risk.neg_risk);
        assert_eq!(neg_risk.expires_at_unix, 1_795_907_847);

        assert_eq!(
            by_market(7_545_901, EventKind::Propose).price_outcome,
            Pb::Tie as i32
        );

        // Both disputes of 7492178 go out, with no outcome and no expiration.
        let disputes: Vec<_> = sent
            .iter()
            .filter(|event| event.event_type == EventKind::Dispute.to_proto())
            .collect();
        assert_eq!(disputes.len(), 2);
        for dispute in disputes {
            assert_eq!(dispute.market_id, 7_492_178);
            assert_eq!(dispute.price_outcome, Pb::Unspecified as i32);
            assert_eq!(dispute.expires_at_unix, 0);
        }

        let v3 = processor.stats.routes.snapshot().v3.total;
        assert_eq!((v3.events, v3.broadcast, v3.shadowed), (17, 5, 0));
        assert_eq!((v3.misses, v3.unsupported), (10, 2));
        // Live V3 traffic counts in the global enrichment figures.
        let stats = &processor.stats;
        assert_eq!(stats.enrichment_hits.load(Ordering::Relaxed), 5);
        assert_eq!(stats.enrichment_misses.load(Ordering::Relaxed), 10);
    }

    /// The trap this guards: atomic Neg Risk proposes carry
    /// `integration_id` 1496120 — a Gamma event id — with price 1e18. Market
    /// 1496120 exists too (an old Valorant market, in the catalog here).
    /// Read naively this is "token 0 of that market wins".
    #[tokio::test]
    async fn v3_atomic_neg_risk_never_resolves_to_the_colliding_old_market() {
        for mode in [V3Mode::Shadow, V3Mode::On] {
            let (processor, mut batch_rx, mut storage_rx) = v3_processor(mode, v3_catalog());
            assert!(processor.catalog.get_by_market_id(1_496_120).is_some());
            feed(&processor, &["atomic_price_1", "atomic_price_5"]).await;

            assert!(batch_rx.try_recv().is_err());
            let v3 = processor.stats.routes.snapshot().v3.total;
            assert_eq!((v3.events, v3.unsupported), (2, 2));
            assert_eq!((v3.shadowed, v3.broadcast, v3.route_mismatch), (0, 0, 0));
            while let Ok(StorageCommand::Event(record)) = storage_rx.try_recv() {
                assert_eq!(record.event.market_id(), 0);
                assert!(record.enrichment.is_none());
            }
        }
    }

    // ---- Atomic Neg Risk with `V3_ATOMIC=true`: the same two real logs, and the
    // real Gamma sub-markets of their events (`enrichment::atomic_fixture_catalog`).
    // Gamma's final results: event 1496120 → market 7538187 Yes, event
    // 1490777 → market 7510976 Yes, every other sub-market No. ----

    fn atomic_processor(
        mode: V3Mode,
        skip: &[u64],
        forfeit: Arc<ForfeitBlocklist>,
    ) -> (
        Processor,
        mpsc::Receiver<Arc<EventRecord>>,
        mpsc::Receiver<StorageCommand>,
    ) {
        // The old market whose id equals event id 1496120 is in the catalog.
        let mut old_v2 = colliding_market();
        old_v2.market_id = 1_496_120;
        let catalog = crate::enrichment::atomic_fixture_catalog(vec![old_v2], skip);
        let (mut processor, batch_rx, storage_rx) = v3_processor(mode, catalog);
        let mut config = (*processor.config).clone();
        config.v3_atomic = true;
        processor.config = Arc::new(config);
        processor.forfeit = forfeit;
        (processor, batch_rx, storage_rx)
    }

    #[tokio::test]
    async fn v3_atomic_broadcasts_the_winner_on_top_and_every_other_sub_market_in_the_list() {
        let (processor, mut batch_rx, _storage_rx) =
            atomic_processor(V3Mode::On, &[], Arc::new(ForfeitBlocklist::disabled()));
        feed(&processor, &["atomic_price_1", "atomic_price_5"]).await;

        use crate::wire::pb::{EnrichmentStatus, PriceOutcome as Pb};
        let mut sent = Vec::new();
        while let Ok(record) = batch_rx.try_recv() {
            // What a subscriber gets, and what a replay after restart gives.
            let proto = record.to_proto();
            let replayed = EventRecord::from_proto(proto.clone()).unwrap().to_proto();
            assert_eq!(replayed, proto);
            sent.push(proto);
        }
        assert_eq!(sent.len(), 2);

        for (event, winner, winner_index, others) in [
            (
                &sent[0],
                7_538_187u64,
                1u32,
                vec![7_538_186u64, 7_538_188, 7_538_189, 7_538_190, 7_538_191],
            ),
            (
                &sent[1],
                7_510_976,
                5,
                vec![
                    7_510_971, 7_510_972, 7_510_973, 7_510_974, 7_510_975, 7_510_977,
                ],
            ),
        ] {
            // Top level: what a subscriber that knows nothing of the list
            // reads. A plain "token 0 of this market wins" — true.
            assert_eq!(event.event_type, EventKind::Propose.to_proto());
            assert_eq!(event.market_id, winner);
            assert_eq!(event.enrichment_status, EnrichmentStatus::Hit as i32);
            assert_eq!(event.price_outcome, Pb::Token0 as i32);
            assert_eq!(event.token_ids.len(), 2);
            assert!(event.neg_risk);
            assert_ne!(event.expires_at_unix, 0);
            assert_eq!(event.winner_index, winner_index);
            // The winner's own condition id: sub-market index in bytes 29..31.
            assert_eq!(event.condition_id[0], 2);
            assert_eq!(
                u16::from_be_bytes([event.condition_id[29], event.condition_id[30]]) as u32,
                winner_index
            );

            // The list: every other sub-market, each with its own ids, No.
            let listed: Vec<u64> = event.related_markets.iter().map(|m| m.market_id).collect();
            assert_eq!(listed, others);
            let mut conditions = vec![event.condition_id.clone()];
            for related in &event.related_markets {
                assert_eq!(related.price_outcome, Pb::Token1 as i32);
                assert_eq!(related.token_ids.len(), 2);
                assert_eq!(related.condition_id.len(), 32);
                // Same event: same base, another index.
                assert_eq!(related.condition_id[..29], event.condition_id[..29]);
                assert!(!event.token_ids.contains(&related.token_ids[0]));
                assert!(!event.token_ids.contains(&related.token_ids[1]));
                conditions.push(related.condition_id.clone());
            }
            conditions.sort();
            conditions.dedup();
            assert_eq!(conditions.len(), others.len() + 1);
        }

        let v3 = processor.stats.routes.snapshot().v3.total;
        assert_eq!((v3.events, v3.broadcast, v3.unsupported), (2, 2, 0));
        assert_eq!((v3.misses, v3.route_mismatch), (0, 0));
    }

    /// A subscriber built before fields 17 and 18 existed decodes the same
    /// bytes into a correct single-market event.
    #[tokio::test]
    async fn v3_atomic_event_read_by_an_old_schema_is_a_correct_single_market_event() {
        /// `UmaEvent` as of wire v1.0.0 — the copy uma_trader compiles in.
        #[derive(Clone, PartialEq, prost::Message)]
        struct OldUmaEvent {
            #[prost(uint64, tag = "1")]
            sequence: u64,
            #[prost(int32, tag = "2")]
            event_type: i32,
            #[prost(uint64, tag = "5")]
            market_id: u64,
            #[prost(bytes = "vec", tag = "6")]
            condition_id: Vec<u8>,
            #[prost(bytes = "vec", repeated, tag = "7")]
            token_ids: Vec<Vec<u8>>,
            #[prost(int32, tag = "11")]
            enrichment_status: i32,
            #[prost(int32, tag = "12")]
            price_outcome: i32,
            #[prost(bool, tag = "15")]
            neg_risk: bool,
        }

        use prost::Message as _;
        let (processor, mut batch_rx, _storage_rx) =
            atomic_processor(V3Mode::On, &[], Arc::new(ForfeitBlocklist::disabled()));
        feed(&processor, &["atomic_price_1"]).await;
        let new = batch_rx.try_recv().unwrap().to_proto();
        let old = OldUmaEvent::decode(new.encode_to_vec().as_slice()).unwrap();

        assert_eq!(old.market_id, 7_538_187);
        assert_eq!(old.condition_id, new.condition_id);
        assert_eq!(old.token_ids, new.token_ids);
        assert_eq!(old.token_ids.len(), 2);
        assert_eq!(
            old.price_outcome,
            crate::wire::pb::PriceOutcome::Token0 as i32
        );
        assert!(old.neg_risk);
    }

    /// One sub-market not in the catalog: nothing goes out for that event,
    /// not even the winner (a partial list reads as "these are all").
    #[tokio::test]
    async fn v3_atomic_with_an_incomplete_group_is_a_miss_and_is_not_broadcast() {
        // 7538190 is a loser of event 1496120; 7510976 the winner of 1490777.
        let (processor, mut batch_rx, mut storage_rx) = atomic_processor(
            V3Mode::On,
            &[7_538_190, 7_510_976],
            Arc::new(ForfeitBlocklist::disabled()),
        );
        feed(&processor, &["atomic_price_1", "atomic_price_5"]).await;

        assert!(batch_rx.try_recv().is_err());
        let v3 = processor.stats.routes.snapshot().v3.total;
        assert_eq!((v3.events, v3.misses, v3.broadcast), (2, 2, 0));
        while let Ok(StorageCommand::Event(record)) = storage_rx.try_recv() {
            assert!(record.enrichment.is_none());
            assert!(record.multi.is_none());
            assert!(record.to_proto().related_markets.is_empty());
        }
    }

    #[tokio::test]
    async fn v3_atomic_in_shadow_mode_resolves_but_does_not_broadcast() {
        let (processor, mut batch_rx, _storage_rx) =
            atomic_processor(V3Mode::Shadow, &[], Arc::new(ForfeitBlocklist::disabled()));
        feed(&processor, &["atomic_price_1", "atomic_price_5"]).await;

        assert!(batch_rx.try_recv().is_err());
        let v3 = processor.stats.routes.snapshot().v3.total;
        assert_eq!((v3.events, v3.shadowed, v3.broadcast), (2, 2, 0));
    }

    /// A price the contract cannot settle on (not a whole multiple of 1e18,
    /// negative, or an index past the last sub-market) maps to nothing.
    #[tokio::test]
    async fn v3_atomic_price_that_names_no_sub_market_is_unsupported() {
        let (processor, _batch_rx, _storage_rx) =
            atomic_processor(V3Mode::On, &[], Arc::new(ForfeitBlocklist::disabled()));
        let price = |value: u128| {
            let mut word = [0u8; 32];
            word[16..].copy_from_slice(&value.to_be_bytes());
            word
        };
        const E18: u128 = 1_000_000_000_000_000_000;
        // Event 1496120 has 6 sub-markets: indexes 0 to 5.
        for index in 0..6u128 {
            match processor.resolve_atomic(1_496_120, &price(index * E18)) {
                Atomic::Found(winner, multi) => {
                    assert_eq!(winner.market_id, 7_538_186 + index as u64);
                    assert_eq!(multi.winner_index, index as u32);
                    assert_eq!(multi.others.len(), 5);
                    assert!(multi.others.iter().all(|m| m.market_id != winner.market_id));
                }
                _ => panic!("index {index} must resolve"),
            }
        }
        let mut high_bits = price(E18);
        high_bits[0] = 1;
        for bad in [
            price(6 * E18),
            price(E18 / 2),
            price(E18 + 1),
            price(1),
            [0xff; 32], // -1
            high_bits,
        ] {
            assert!(
                matches!(
                    processor.resolve_atomic(1_496_120, &bad),
                    Atomic::Unsupported
                ),
                "{}",
                hex::encode(bad)
            );
        }
        // An event the catalog does not know is a miss, whatever the price.
        assert!(matches!(
            processor.resolve_atomic(42, &price(E18)),
            Atomic::Miss
        ));
    }

    /// No atomic Neg Risk request had been disputed on chain when this was
    /// written, so this DisputePrice log is DERIVED, not captured: the real
    /// `atomic_price_1` propose with the topic and the data layout of the
    /// real `dispute_first` (identifier, timestamp, offset 0x80, price,
    /// ancillary). Replace it with a real log once one exists.
    #[tokio::test]
    async fn v3_atomic_dispute_covers_every_sub_market_and_carries_no_outcome() {
        let propose = v3_logs("atomic_price_1").remove(0);
        let mut dispute = v3_logs("dispute_first").remove(0);
        let data = propose.data.trim_start_matches("0x");
        let word = |index: usize| &data[index * 64..(index + 1) * 64];
        // ProposePrice keeps the ancillary at offset 0xc0 (word 6).
        assert_eq!(usize::from_str_radix(word(2), 16).unwrap(), 0xc0);
        dispute.data = format!(
            "0x{}{}{:064x}{}{}",
            word(0),
            word(1),
            0x80,
            word(3),
            &data[6 * 64..]
        );
        dispute.topics[1] = propose.topics[1].clone();
        dispute.topics[2] = propose.topics[2].clone();

        let (processor, mut batch_rx, _storage_rx) =
            atomic_processor(V3Mode::On, &[], Arc::new(ForfeitBlocklist::disabled()));
        processor.process(propose, T * 1_000_000, "test").await;
        processor.process(dispute, T * 1_000_000, "test").await;

        let proposed = batch_rx.try_recv().unwrap().to_proto();
        let disputed = batch_rx.try_recv().unwrap().to_proto();
        use crate::wire::pb::PriceOutcome as Pb;
        assert_eq!(disputed.event_type, EventKind::Dispute.to_proto());
        assert_eq!(disputed.price_outcome, Pb::Unspecified as i32);
        assert_eq!(disputed.expires_at_unix, 0);
        // Same markets, in the same places, as the proposal under dispute.
        assert_eq!(disputed.market_id, proposed.market_id);
        assert_eq!(disputed.condition_id, proposed.condition_id);
        assert_eq!(disputed.winner_index, proposed.winner_index);
        assert_eq!(disputed.related_markets.len(), 5);
        for (after, before) in disputed
            .related_markets
            .iter()
            .zip(&proposed.related_markets)
        {
            assert_eq!(after.condition_id, before.condition_id);
            assert_eq!(after.token_ids, before.token_ids);
            assert_eq!(after.price_outcome, Pb::Unspecified as i32);
        }
    }

    /// A forfeited match that covers any sub-market — here one that is only
    /// in the list — holds the whole event back.
    #[tokio::test]
    async fn v3_atomic_is_held_back_when_any_sub_market_is_on_the_forfeit_list() {
        let forfeit = Arc::new(ForfeitBlocklist::enabled_for_test());
        let listed_only =
            crate::enrichment::atomic_fixture_catalog(vec![], &[]).get_by_market_id(7_538_190);
        use crate::forfeit::pb;
        forfeit.apply(&pb::ForfeitEvent {
            sequence: 1,
            pandascore_match_id: 77,
            lookup_status: pb::LookupStatus::Matched as i32,
            condition_ids: vec![listed_only.unwrap().condition_id.to_vec()],
            ..Default::default()
        });
        let (processor, mut batch_rx, _storage_rx) =
            atomic_processor(V3Mode::On, &[], forfeit.clone());
        feed(&processor, &["atomic_price_1", "atomic_price_5"]).await;

        // Event 1490777 is not affected.
        let sent = batch_rx.try_recv().unwrap();
        assert_eq!(sent.to_proto().market_id, 7_510_976);
        assert!(batch_rx.try_recv().is_err());
        assert_eq!(forfeit.blocked_events_total(), 1);
    }

    /// Second line of defence, should the shape check ever let one through:
    /// a V3 request whose id resolves to a market with a hashed (V2)
    /// condition id is not broadcast.
    #[tokio::test]
    async fn v3_request_resolving_to_a_v2_market_is_a_route_mismatch() {
        let mut wrong = colliding_market();
        wrong.market_id = 7_554_418;
        let (processor, mut batch_rx, _storage_rx) =
            v3_processor(V3Mode::On, Catalog::new(vec![wrong]));
        let raw = v3_logs("binary_propose_token0").remove(0);
        processor.process(raw, T * 1_000_000, "test").await;

        assert!(batch_rx.try_recv().is_err());
        let v3 = processor.stats.routes.snapshot().v3.total;
        assert_eq!((v3.events, v3.route_mismatch, v3.broadcast), (1, 1, 0));
        assert_eq!(processor.stats.enrichment_hits.load(Ordering::Relaxed), 0);
    }

    /// `V3_MODE=off` is the behaviour before this change, bit for bit:
    /// counted as foreign, nothing stored, no route stats.
    #[tokio::test]
    async fn v3_off_keeps_skipping_the_requester_as_foreign() {
        let (processor, mut batch_rx, mut storage_rx) = v3_processor(V3Mode::Off, v3_catalog());
        feed(&processor, &ALL_V3).await;

        assert!(batch_rx.try_recv().is_err());
        assert!(storage_rx.try_recv().is_err());
        let stats = &processor.stats;
        assert_eq!(stats.foreign_requests_skipped.load(Ordering::Relaxed), 17);
        assert_eq!(stats.routes.snapshot().v3.total.events, 0);
    }

    /// V2 traffic is untouched by any V3 mode and is counted on its own row.
    #[tokio::test]
    async fn v2_events_are_broadcast_and_counted_as_v2_in_every_mode() {
        for mode in [V3Mode::Off, V3Mode::Shadow, V3Mode::On] {
            let market = MarketEnrichment {
                market_id: 42,
                condition_id: [9; 32],
                token_ids: vec![[1; 32], [2; 32]],
                tag_ids: vec![],
                category: Category::Unspecified,
                bet_type: BetType::Unspecified,
                neg_risk: false,
            };
            let (processor, mut batch_rx, _storage_rx) =
                v3_processor(mode, Catalog::new(vec![market]));
            processor
                .process(propose_log(), T * 1_000_000, "test")
                .await;
            // A V2 request the catalog does not know.
            let mut unknown = propose_log();
            unknown.log_index = "0x9".into();
            unknown.data = unknown.data.replace(
                &hex::encode(b"market_id: 42"),
                &hex::encode(b"market_id: 43"),
            );
            processor.process(unknown, T * 1_000_000, "test").await;

            assert!(batch_rx.try_recv().is_ok());
            assert!(batch_rx.try_recv().is_err());
            let routes = processor.stats.routes.snapshot();
            assert_eq!(routes.v2.total.events, 2);
            assert_eq!(routes.v2.total.broadcast, 1);
            assert_eq!(routes.v2.total.misses, 1);
            assert_eq!(routes.v3.total.events, 0);
            assert_eq!(processor.stats.enrichment_hits.load(Ordering::Relaxed), 1);
            assert_eq!(processor.stats.enrichment_misses.load(Ordering::Relaxed), 1);
        }
    }
}
