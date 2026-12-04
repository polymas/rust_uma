use std::{
    borrow::Borrow,
    collections::VecDeque,
    fs::{self, File, OpenOptions},
    io::{self, BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use prost::Message;
use thiserror::Error;
use tokio::sync::{mpsc, watch};
use tracing::{error, warn};

use crate::{
    hub::EventHub,
    model::{BetType, Category, EventRecord, MarketEnrichment},
    stats::{EnrichmentStatsSnapshot, RouteStatsSnapshot, Stats},
    wire::pb,
};

const CATALOG_MAGIC: &[u8; 8] = b"UMACAT3\0";
// Previous catalog.bin formats — recognized on load so an upgrade doesn't
// hard-fail startup on a cache written before a field existed. See "升级" in
// docs/WORKFLOW.md: cross-version cache data must never silently
// misdeserialize, but a clean, well-understood old-format cache is a case we
// can self-heal from (full Gamma re-sync), not one that needs a hard error.
const CATALOG_MAGIC_V1: &[u8; 8] = b"UMACAT1\0"; // no category/bet_type bytes per record
const CATALOG_MAGIC_V2: &[u8; 8] = b"UMACAT2\0"; // no neg_risk byte per record
/// Optional trailer after the last catalog record: this magic, then one
/// big-endian `u32` per record (same order) holding the day the market was
/// last listed by Gamma (days since the Unix epoch) — what catalog eviction
/// keys on (see `enrichment::Catalog::evict_unseen`).
///
/// A trailer rather than a new `UMACAT4` record layout on purpose: the loader
/// before this change reads exactly `count` records and never looks at what
/// follows, so a binary rolled back with `deploy/rollback.sh` still boots
/// from this file. A new magic would make the rolled-back binary refuse to
/// start until someone deleted the cache by hand.
const CATALOG_SEEN_MAGIC: &[u8; 8] = b"UMASEEN1";
const WAL_MAGIC: &[u8; 8] = b"UMAWAL1\0";
const MAX_WAL_RECORD: usize = 1 << 20;

#[derive(Clone)]
pub struct Storage {
    dir: Arc<PathBuf>,
}

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("invalid storage format: {0}")]
    Format(&'static str),
    #[error("protobuf decode failed: {0}")]
    Protobuf(#[from] prost::DecodeError),
}

impl Storage {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, StorageError> {
        let dir = path.into();
        fs::create_dir_all(&dir)?;
        Ok(Self { dir: Arc::new(dir) })
    }

    fn catalog_path(&self) -> PathBuf {
        self.dir.join("catalog.bin")
    }

    fn wal_path(&self) -> PathBuf {
        self.dir.join("events.wal")
    }

    fn enrichment_cursor_path(&self) -> PathBuf {
        self.dir.join("enrichment.cursor")
    }

    fn closed_market_cursor_path(&self) -> PathBuf {
        self.dir.join("enrichment_closed.cursor")
    }

    fn uma_cursor_path(&self) -> PathBuf {
        self.dir.join("uma.cursor")
    }

    fn enrichment_stats_path(&self) -> PathBuf {
        self.dir.join("enrichment_stats.json")
    }

    pub fn load_catalog(&self) -> Result<Vec<MarketEnrichment>, StorageError> {
        Ok(self
            .load_catalog_rows()?
            .into_iter()
            .map(|(market, _)| market)
            .collect())
    }

    /// Catalog rows plus, when the file carries the `UMASEEN1` trailer, the
    /// day each market was last listed by Gamma. `None` means the file was
    /// written before the trailer existed (or by `save_catalog`).
    pub fn load_catalog_rows(&self) -> Result<Vec<(MarketEnrichment, Option<u32>)>, StorageError> {
        let path = self.catalog_path();
        if !path.exists() {
            return Ok(Vec::new());
        }
        let mut reader = BufReader::new(File::open(path)?);
        let mut magic = [0_u8; 8];
        reader.read_exact(&mut magic)?;
        if magic == *CATALOG_MAGIC_V1 {
            self.discard_stale_catalog("pre-category/bet_type", CATALOG_MAGIC_V1)?;
            return Ok(Vec::new());
        }
        if magic == *CATALOG_MAGIC_V2 {
            self.discard_stale_catalog("pre-neg_risk", CATALOG_MAGIC_V2)?;
            return Ok(Vec::new());
        }
        if magic != *CATALOG_MAGIC {
            return Err(StorageError::Format("catalog magic"));
        }
        let count = read_u32(&mut reader)? as usize;
        let mut markets = Vec::with_capacity(count);
        for _ in 0..count {
            let market_id = read_u64(&mut reader)?;
            let mut condition_id = [0_u8; 32];
            reader.read_exact(&mut condition_id)?;
            let token_count = read_u16(&mut reader)? as usize;
            let mut token_ids = Vec::with_capacity(token_count);
            for _ in 0..token_count {
                let mut token = [0_u8; 32];
                reader.read_exact(&mut token)?;
                token_ids.push(token);
            }
            let tag_count = read_u16(&mut reader)? as usize;
            let mut tag_ids = Vec::with_capacity(tag_count);
            for _ in 0..tag_count {
                tag_ids.push(read_u32(&mut reader)?);
            }
            let category = Category::from_proto(read_u8(&mut reader)? as i32);
            // `BetType` values are `CCCBBB`-encoded (see proto/polyuma/wire/v1/uma.proto) and
            // can reach into the low hundred-thousands, so unlike `category`
            // this doesn't fit in one byte.
            let bet_type = BetType::from_proto(read_i32(&mut reader)?);
            let neg_risk = read_u8(&mut reader)? != 0;
            markets.push((
                MarketEnrichment {
                    market_id,
                    condition_id,
                    token_ids,
                    tag_ids,
                    category,
                    bet_type,
                    neg_risk,
                },
                None,
            ));
        }
        match read_seen_trailer(&mut reader, count) {
            Ok(Some(days)) => {
                for ((_, seen_day), day) in markets.iter_mut().zip(days) {
                    *seen_day = Some(day);
                }
            }
            Ok(None) => {}
            // The records above are complete and valid; only the eviction
            // bookkeeping is unreadable. Treat it like a file without a
            // trailer (rows get the legacy grace period) instead of refusing
            // to start.
            Err(error) => warn!(%error, "catalog.bin last-seen trailer unreadable; ignoring it"),
        }
        Ok(markets)
    }

    /// Self-heal path for an old `catalog.bin` format: log, discard it, and
    /// return an empty catalog so startup proceeds instead of hard-failing.
    ///
    /// Critically, this also deletes the two incremental-sync cursor files
    /// (`enrichment.cursor` / `enrichment_closed.cursor`), not just the
    /// catalog. `sync_catalog_before_uma` only walks Gamma pages newer than
    /// the persisted cursor watermark — if a cursor survives while the
    /// catalog it was scoped to gets wiped, the boot-time sync silently does
    /// almost no work (the cursor is typically only seconds stale, from the
    /// run that just stopped) and the service starts back up with an
    /// effectively empty in-memory catalog that only self-corrects up to
    /// `catalog_reconcile_interval` (6h by default) later, via
    /// `run_catalog_reconcile`'s from-scratch walk. That's hours of
    /// near-total enrichment miss — no `token_ids`, nothing broadcast — for
    /// every real event during the window, silently, with `/healthz` still
    /// reporting `ok`. Deleting the cursors here makes the discarded catalog
    /// and the cursors that describe its sync progress fail together, so
    /// the very next `sync_catalog_before_uma` does a genuine full walk, the
    /// way "discarding it and re-syncing" is supposed to read.
    fn discard_stale_catalog(&self, reason: &str, magic: &[u8; 8]) -> Result<(), StorageError> {
        warn!(
            "catalog.bin is the {reason} format ({:?}); discarding it and its \
             incremental sync cursors so the next sync does a full Gamma \
             re-sync, instead of failing startup or silently booting with an \
             empty catalog",
            String::from_utf8_lossy(magic)
        );
        for path in [
            self.enrichment_cursor_path(),
            self.closed_market_cursor_path(),
        ] {
            if let Err(error) = fs::remove_file(&path)
                && error.kind() != io::ErrorKind::NotFound
            {
                return Err(error.into());
            }
        }
        Ok(())
    }

    /// Blocking: sorts, serializes, fsyncs and renames. Generic over the
    /// element type so callers can hand over `Catalog::snapshot()`'s
    /// `Arc<MarketEnrichment>`s (pointer clones, no deep copy under the
    /// catalog lock) as well as plain `MarketEnrichment` rows. Run it via
    /// `spawn_blocking` from async code — at production scale (~350k
    /// markets, ~46 MB) this holds a thread for tens to hundreds of ms.
    pub fn save_catalog<M: Borrow<MarketEnrichment>>(
        &self,
        markets: &[M],
    ) -> Result<(), StorageError> {
        let ordered = markets
            .iter()
            .map(|market| (market.borrow(), 0))
            .collect::<Vec<_>>();
        self.write_catalog(ordered, false)
    }

    /// `save_catalog` plus the last-seen trailer (see `CATALOG_SEEN_MAGIC`).
    /// Blocking, same as `save_catalog`.
    pub fn save_catalog_seen<M: Borrow<MarketEnrichment>>(
        &self,
        markets: &[(M, u32)],
    ) -> Result<(), StorageError> {
        let ordered = markets
            .iter()
            .map(|(market, seen_day)| (market.borrow(), *seen_day))
            .collect::<Vec<_>>();
        self.write_catalog(ordered, true)
    }

    fn write_catalog(
        &self,
        mut ordered: Vec<(&MarketEnrichment, u32)>,
        with_seen: bool,
    ) -> Result<(), StorageError> {
        let path = self.catalog_path();
        let temp = temporary_path(&path);
        ordered.sort_unstable_by_key(|(market, _)| market.market_id);
        let file = File::create(&temp)?;
        let mut writer = BufWriter::new(file);
        writer.write_all(CATALOG_MAGIC)?;
        writer.write_all(&(ordered.len() as u32).to_be_bytes())?;
        for (market, _) in &ordered {
            let token_count: u16 = market
                .token_ids
                .len()
                .try_into()
                .map_err(|_| StorageError::Format("too many token IDs"))?;
            let tag_count: u16 = market
                .tag_ids
                .len()
                .try_into()
                .map_err(|_| StorageError::Format("too many tag IDs"))?;
            writer.write_all(&market.market_id.to_be_bytes())?;
            writer.write_all(&market.condition_id)?;
            writer.write_all(&token_count.to_be_bytes())?;
            for token in &market.token_ids {
                writer.write_all(token)?;
            }
            writer.write_all(&tag_count.to_be_bytes())?;
            for tag in &market.tag_ids {
                writer.write_all(&tag.to_be_bytes())?;
            }
            writer.write_all(&[market.category.to_proto() as u8])?;
            writer.write_all(&market.bet_type.to_proto().to_be_bytes())?;
            writer.write_all(&[market.neg_risk as u8])?;
        }
        if with_seen {
            writer.write_all(CATALOG_SEEN_MAGIC)?;
            for (_, seen_day) in &ordered {
                writer.write_all(&seen_day.to_be_bytes())?;
            }
        }
        writer.flush()?;
        writer.get_ref().sync_all()?;
        drop(writer);
        fs::rename(temp, path)?;
        Ok(())
    }

    pub fn load_events(&self, capacity: usize) -> Result<Vec<Arc<EventRecord>>, StorageError> {
        let path = self.wal_path();
        if !path.exists() {
            return Ok(Vec::new());
        }
        let mut reader = BufReader::new(File::open(path)?);
        let mut magic = [0_u8; 8];
        reader.read_exact(&mut magic)?;
        if &magic != WAL_MAGIC {
            return Err(StorageError::Format("event WAL magic"));
        }
        let mut events = VecDeque::with_capacity(capacity.min(65_536));
        while let Some(value) = read_u32_eof(&mut reader)? {
            let length = value as usize;
            if length > MAX_WAL_RECORD {
                warn!(length, "stopping WAL recovery at oversized tail record");
                break;
            }
            let expected_crc = match read_u32_eof(&mut reader)? {
                Some(value) => value,
                None => break,
            };
            let mut payload = vec![0_u8; length];
            if let Err(error) = reader.read_exact(&mut payload) {
                if error.kind() == io::ErrorKind::UnexpectedEof {
                    warn!("ignoring incomplete WAL tail record");
                    break;
                }
                return Err(error.into());
            }
            if crc32fast::hash(&payload) != expected_crc {
                warn!("ignoring WAL tail after CRC mismatch");
                break;
            }
            let proto = pb::UmaEvent::decode(payload.as_slice())?;
            if let Some(event) = EventRecord::from_proto(proto) {
                events.push_back(Arc::new(event));
                while events.len() > capacity.max(1) {
                    events.pop_front();
                }
            }
        }
        Ok(events.into())
    }

    pub fn load_enrichment_cursor(&self) -> Result<Option<String>, StorageError> {
        let path = self.enrichment_cursor_path();
        if !path.exists() {
            return Ok(None);
        }
        let value = fs::read_to_string(path)?;
        let value = value.trim();
        Ok((!value.is_empty()).then(|| value.to_owned()))
    }

    pub fn save_enrichment_cursor(&self, cursor: &str) -> Result<(), StorageError> {
        atomic_write(&self.enrichment_cursor_path(), cursor.as_bytes())
    }

    /// Cursor for the separate "recently-closed Gamma markets" incremental
    /// sync (see `enrichment::sync_both`), independent of the active-market
    /// cursor above since the two queries (`closed=false` vs `closed=true`)
    /// are unrelated streams.
    pub fn load_closed_market_cursor(&self) -> Result<Option<String>, StorageError> {
        let path = self.closed_market_cursor_path();
        if !path.exists() {
            return Ok(None);
        }
        let value = fs::read_to_string(path)?;
        let value = value.trim();
        Ok((!value.is_empty()).then(|| value.to_owned()))
    }

    pub fn save_closed_market_cursor(&self, cursor: &str) -> Result<(), StorageError> {
        atomic_write(&self.closed_market_cursor_path(), cursor.as_bytes())
    }

    pub fn load_uma_cursor(&self) -> Result<Option<u64>, StorageError> {
        let path = self.uma_cursor_path();
        if !path.exists() {
            return Ok(None);
        }
        let value = fs::read_to_string(path)?;
        value
            .trim()
            .parse()
            .map(Some)
            .map_err(|_| StorageError::Format("UMA cursor"))
    }

    pub fn save_uma_cursor(&self, block: u64) -> Result<(), StorageError> {
        atomic_write(&self.uma_cursor_path(), block.to_string().as_bytes())
    }

    /// All-time enrichment hit/miss counters, so a restart resumes the
    /// running total instead of dropping back to zero (the point of this
    /// dashboard metric is to reflect the service's whole operating history,
    /// not just this process's uptime).
    pub fn load_enrichment_stats(&self) -> Result<Option<EnrichmentStatsSnapshot>, StorageError> {
        let path = self.enrichment_stats_path();
        if !path.exists() {
            return Ok(None);
        }
        let bytes = fs::read(path)?;
        Ok(Some(
            serde_json::from_slice(&bytes).map_err(|_| StorageError::Format("enrichment stats"))?,
        ))
    }

    pub fn save_enrichment_stats(
        &self,
        snapshot: &EnrichmentStatsSnapshot,
    ) -> Result<(), StorageError> {
        let bytes =
            serde_json::to_vec(snapshot).map_err(|_| StorageError::Format("enrichment stats"))?;
        atomic_write(&self.enrichment_stats_path(), &bytes)
    }

    fn event_links_path(&self) -> PathBuf {
        self.dir.join("event_links.json")
    }

    /// Gamma event id -> base condition id of its V3 Neg Risk sub-markets
    /// (`Catalog::link_event`). Kept beside `catalog.bin` instead of inside
    /// it: a new catalog format would discard the whole catalog on upgrade.
    /// A missing or damaged file is an empty list — the next Gamma walk
    /// rebuilds it, and until then an atomic request is a miss.
    pub fn load_event_links(&self) -> Vec<(u64, [u8; 32])> {
        let Ok(bytes) = fs::read(self.event_links_path()) else {
            return Vec::new();
        };
        let Ok(rows) = serde_json::from_slice::<Vec<(u64, String)>>(&bytes) else {
            warn!("event_links.json unreadable; ignoring it");
            return Vec::new();
        };
        rows.into_iter()
            .filter_map(|(event_id, base)| {
                let base: [u8; 32] = hex::decode(base).ok()?.try_into().ok()?;
                Some((event_id, base))
            })
            .collect()
    }

    pub fn save_event_links(&self, links: &[(u64, [u8; 32])]) -> Result<(), StorageError> {
        let mut rows: Vec<(u64, String)> = links
            .iter()
            .map(|(event_id, base)| (*event_id, hex::encode(base)))
            .collect();
        rows.sort_unstable();
        let bytes = serde_json::to_vec(&rows).map_err(|e| StorageError::Io(io::Error::other(e)))?;
        atomic_write(&self.event_links_path(), &bytes)
    }

    fn route_stats_path(&self) -> PathBuf {
        self.dir.join("route_stats.json")
    }

    /// Per-route event counts (`stats::RouteStats`). `None` when the file is
    /// absent or unreadable: these are dashboard figures, a damaged file
    /// restarts the count instead of stopping the service.
    pub fn load_route_stats(&self) -> Option<RouteStatsSnapshot> {
        let bytes = fs::read(self.route_stats_path()).ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    pub fn save_route_stats(&self, snapshot: &RouteStatsSnapshot) -> Result<(), StorageError> {
        let bytes =
            serde_json::to_vec(snapshot).map_err(|_| StorageError::Format("route stats"))?;
        atomic_write(&self.route_stats_path(), &bytes)
    }
}

/// Reads the optional last-seen trailer. `Ok(None)`: the file ends right
/// after the records (no trailer).
fn read_seen_trailer(
    reader: &mut impl Read,
    count: usize,
) -> Result<Option<Vec<u32>>, StorageError> {
    let mut magic = [0_u8; 8];
    let mut filled = 0;
    while filled < magic.len() {
        match reader.read(&mut magic[filled..])? {
            0 => break,
            n => filled += n,
        }
    }
    if filled == 0 {
        return Ok(None);
    }
    if filled < magic.len() || magic != *CATALOG_SEEN_MAGIC {
        return Err(StorageError::Format("catalog last-seen trailer magic"));
    }
    let mut days = Vec::with_capacity(count);
    for _ in 0..count {
        days.push(read_u32(reader)?);
    }
    Ok(Some(days))
}

pub(crate) fn atomic_write(path: &Path, value: &[u8]) -> Result<(), StorageError> {
    let temp = temporary_path(path);
    let mut file = File::create(&temp)?;
    file.write_all(value)?;
    file.sync_all()?;
    drop(file);
    fs::rename(temp, path)?;
    Ok(())
}

pub enum StorageCommand {
    Event(Arc<EventRecord>),
    Checkpoint(u64),
}

pub async fn run_storage_writer(
    storage: Storage,
    event_hub: Arc<EventHub>,
    event_capacity: usize,
    stats: Arc<Stats>,
    mut commands: mpsc::Receiver<StorageCommand>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut journal = match Journal::open(storage.wal_path()) {
        Ok(value) => value,
        Err(error) => {
            error!(%error, "event journal unavailable");
            return;
        }
    };
    let mut uma_cursor = storage.load_uma_cursor().ok().flatten().unwrap_or_default();
    let mut last_enrichment_snapshot = EnrichmentStatsSnapshot::default();
    let mut route_stats_saved = tokio::time::Instant::now();
    let mut flush = tokio::time::interval(Duration::from_secs(1));
    flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() { break; }
            }
            _ = flush.tick() => {
                if let Err(error) = journal.flush() {
                    error!(%error, "flush event journal");
                }
                if uma_cursor > 0 && let Err(error) = storage.save_uma_cursor(uma_cursor) {
                    error!(%error, uma_cursor, "save UMA cursor");
                }
                last_enrichment_snapshot = persist_enrichment_stats(&storage, &stats, last_enrichment_snapshot);
                // Up to 288 buckets of JSON: not worth rewriting every second.
                if route_stats_saved.elapsed() >= ROUTE_STATS_SAVE_INTERVAL {
                    route_stats_saved = tokio::time::Instant::now();
                    persist_route_stats(&storage, &stats);
                }
            }
            command = commands.recv() => {
                match command {
                    Some(StorageCommand::Event(event)) => {
                        if let Err(error) = journal.append(&event) {
                            error!(%error, sequence=event.sequence, "append event journal");
                        }
                        if journal.records > event_capacity.saturating_mul(2).max(2) {
                            let snapshot = event_hub.snapshot();
                            if let Err(error) = journal.rewrite(&snapshot) {
                                error!(%error, "compact event journal");
                            }
                        }
                    }
                    Some(StorageCommand::Checkpoint(block)) => uma_cursor = uma_cursor.max(block),
                    None => break,
                }
            }
        }
    }
    let _ = journal.flush();
    if uma_cursor > 0 {
        let _ = storage.save_uma_cursor(uma_cursor);
    }
    persist_enrichment_stats(&storage, &stats, last_enrichment_snapshot);
    persist_route_stats(&storage, &stats);
}

const ROUTE_STATS_SAVE_INTERVAL: Duration = Duration::from_secs(10);

fn persist_route_stats(storage: &Storage, stats: &Stats) {
    if let Some(snapshot) = stats.routes.take_dirty()
        && let Err(error) = storage.save_route_stats(&snapshot)
    {
        error!(%error, "save route stats");
    }
}

/// Reads the current all-time enrichment counters off `stats` and persists
/// them if they moved since `previous` — skipping the write entirely while
/// idle (nothing to enrich between ticks) avoids a needless disk write every
/// second. Returns the snapshot actually observed, for the caller to pass
/// back in as `previous` next time.
fn persist_enrichment_stats(
    storage: &Storage,
    stats: &Stats,
    previous: EnrichmentStatsSnapshot,
) -> EnrichmentStatsSnapshot {
    let current = EnrichmentStatsSnapshot {
        hits: stats.enrichment_hits.load(Ordering::Relaxed),
        hits_via_market_id: stats.enrichment_hits_via_market_id.load(Ordering::Relaxed),
        misses: stats.enrichment_misses.load(Ordering::Relaxed),
    };
    if current.hits == previous.hits
        && current.hits_via_market_id == previous.hits_via_market_id
        && current.misses == previous.misses
    {
        return previous;
    }
    if let Err(error) = storage.save_enrichment_stats(&current) {
        error!(%error, "save enrichment stats");
    }
    current
}

struct Journal {
    path: PathBuf,
    writer: BufWriter<File>,
    records: usize,
}

impl Journal {
    fn open(path: PathBuf) -> Result<Self, StorageError> {
        let exists = path.exists();
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)?;
        let mut writer = BufWriter::new(file);
        if !exists || writer.get_ref().metadata()?.len() == 0 {
            writer.write_all(WAL_MAGIC)?;
            writer.flush()?;
        }
        Ok(Self {
            path,
            writer,
            records: 0,
        })
    }

    fn append(&mut self, event: &EventRecord) -> Result<(), StorageError> {
        let payload = event.to_proto().encode_to_vec();
        if payload.len() > MAX_WAL_RECORD {
            return Err(StorageError::Format("event WAL record too large"));
        }
        self.writer
            .write_all(&(payload.len() as u32).to_be_bytes())?;
        self.writer
            .write_all(&crc32fast::hash(&payload).to_be_bytes())?;
        self.writer.write_all(&payload)?;
        self.records += 1;
        Ok(())
    }

    fn flush(&mut self) -> Result<(), StorageError> {
        self.writer.flush()?;
        Ok(())
    }

    fn rewrite(&mut self, events: &[Arc<EventRecord>]) -> Result<(), StorageError> {
        self.writer.flush()?;
        let temp = temporary_path(&self.path);
        let mut writer = BufWriter::new(File::create(&temp)?);
        writer.write_all(WAL_MAGIC)?;
        for event in events {
            let payload = event.to_proto().encode_to_vec();
            writer.write_all(&(payload.len() as u32).to_be_bytes())?;
            writer.write_all(&crc32fast::hash(&payload).to_be_bytes())?;
            writer.write_all(&payload)?;
        }
        writer.flush()?;
        writer.get_ref().sync_all()?;
        drop(writer);
        fs::rename(&temp, &self.path)?;
        self.writer = BufWriter::new(
            OpenOptions::new()
                .append(true)
                .read(true)
                .open(&self.path)?,
        );
        self.records = events.len();
        Ok(())
    }
}

fn temporary_path(path: &Path) -> PathBuf {
    path.with_extension(format!(
        "{}.tmp",
        path.extension().and_then(|v| v.to_str()).unwrap_or("bin")
    ))
}

fn read_i32(reader: &mut impl Read) -> io::Result<i32> {
    let mut value = [0_u8; 4];
    reader.read_exact(&mut value)?;
    Ok(i32::from_be_bytes(value))
}

fn read_u8(reader: &mut impl Read) -> io::Result<u8> {
    let mut value = [0_u8; 1];
    reader.read_exact(&mut value)?;
    Ok(value[0])
}

fn read_u16(reader: &mut impl Read) -> io::Result<u16> {
    let mut value = [0_u8; 2];
    reader.read_exact(&mut value)?;
    Ok(u16::from_be_bytes(value))
}

fn read_u32(reader: &mut impl Read) -> io::Result<u32> {
    let mut value = [0_u8; 4];
    reader.read_exact(&mut value)?;
    Ok(u32::from_be_bytes(value))
}

fn read_u32_eof(reader: &mut impl Read) -> io::Result<Option<u32>> {
    let mut value = [0_u8; 4];
    match reader.read_exact(&mut value) {
        Ok(()) => Ok(Some(u32::from_be_bytes(value))),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(None),
        Err(error) => Err(error),
    }
}

fn read_u64(reader: &mut impl Read) -> io::Result<u64> {
    let mut value = [0_u8; 8];
    reader.read_exact(&mut value)?;
    Ok(u64::from_be_bytes(value))
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn compact_catalog_round_trip() {
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        let market = MarketEnrichment {
            market_id: 42,
            condition_id: [1; 32],
            token_ids: vec![[2; 32], [3; 32]],
            tag_ids: vec![1, 64, 100_021],
            category: Category::Sports,
            bet_type: BetType::Moneyline,
            neg_risk: true,
        };
        storage.save_catalog(std::slice::from_ref(&market)).unwrap();
        assert_eq!(storage.load_catalog().unwrap(), vec![market]);
    }

    fn sample_market(market_id: u64) -> MarketEnrichment {
        MarketEnrichment {
            market_id,
            condition_id: [market_id as u8; 32],
            token_ids: vec![[2; 32], [3; 32]],
            tag_ids: vec![1, 64],
            category: Category::Sports,
            bet_type: BetType::Moneyline,
            neg_risk: false,
        }
    }

    #[test]
    fn catalog_last_seen_trailer_round_trips_and_is_optional() {
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        // Out of id order on purpose: the trailer must follow the sorted
        // record order, not the caller's.
        let rows = vec![(sample_market(9), 20_700_u32), (sample_market(4), 20_650)];
        storage.save_catalog_seen(&rows).unwrap();
        assert_eq!(
            storage.load_catalog_rows().unwrap(),
            vec![
                (sample_market(4), Some(20_650)),
                (sample_market(9), Some(20_700)),
            ]
        );

        // A file without the trailer (what every build before eviction
        // wrote) loads with no last-seen days.
        storage
            .save_catalog(&[sample_market(4), sample_market(9)])
            .unwrap();
        assert_eq!(
            storage.load_catalog_rows().unwrap(),
            vec![(sample_market(4), None), (sample_market(9), None)]
        );
    }

    /// Rollback safety: the record section of a file with the trailer is
    /// byte-identical to the file the previous build wrote, and that build's
    /// loader stops after `count` records. So `deploy/rollback.sh` leaves a
    /// binary that still boots from the new file.
    #[test]
    fn catalog_with_trailer_keeps_the_previous_record_layout_as_a_prefix() {
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        storage
            .save_catalog(&[sample_market(4), sample_market(9)])
            .unwrap();
        let without = fs::read(dir.path().join("catalog.bin")).unwrap();
        storage
            .save_catalog_seen(&[(sample_market(4), 1_u32), (sample_market(9), 2)])
            .unwrap();
        let with = fs::read(dir.path().join("catalog.bin")).unwrap();
        assert_eq!(&with[..without.len()], without.as_slice());
        assert_eq!(with.len(), without.len() + 8 + 2 * 4);
    }

    #[test]
    fn damaged_last_seen_trailer_does_not_cost_the_catalog() {
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        storage
            .save_catalog_seen(&[(sample_market(4), 1_u32), (sample_market(9), 2)])
            .unwrap();
        let path = dir.path().join("catalog.bin");
        let bytes = fs::read(&path).unwrap();
        // Cut inside the trailer: the records are intact, the days are not.
        fs::write(&path, &bytes[..bytes.len() - 3]).unwrap();
        assert_eq!(
            storage.load_catalog_rows().unwrap(),
            vec![(sample_market(4), None), (sample_market(9), None)]
        );
    }

    /// docs/WORKFLOW.md section 5: a storage format change must be checked
    /// against a real production `catalog.bin`. Run with
    /// `RUST_UMA_PROD_CATALOG=/path/to/catalog.bin cargo test --release
    /// production_catalog -- --ignored --nocapture`.
    #[test]
    #[ignore = "needs a production catalog.bin copy (RUST_UMA_PROD_CATALOG)"]
    fn production_catalog_loads_and_survives_a_trailer_rewrite() {
        let source = std::env::var("RUST_UMA_PROD_CATALOG").expect("RUST_UMA_PROD_CATALOG");
        let original = fs::read(&source).unwrap();
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("catalog.bin"), &original).unwrap();
        let storage = Storage::open(dir.path()).unwrap();

        let rows = storage.load_catalog_rows().unwrap();
        assert!(!rows.is_empty());
        let had_trailer = rows.iter().all(|(_, seen)| seen.is_some());
        println!("rows={} had_trailer={had_trailer}", rows.len());

        let stamped = rows
            .iter()
            .map(|(market, seen)| (market, seen.unwrap_or(20_775)))
            .collect::<Vec<_>>();
        storage.save_catalog_seen(&stamped).unwrap();
        let rewritten = fs::read(dir.path().join("catalog.bin")).unwrap();
        let record_bytes = rewritten.len() - 8 - 4 * rows.len();
        assert_eq!(
            &rewritten[..record_bytes],
            &original[..record_bytes],
            "record section must stay readable by the previous build"
        );
        let reloaded = storage.load_catalog_rows().unwrap();
        assert_eq!(reloaded.len(), rows.len());
        assert!(
            reloaded
                .iter()
                .zip(&rows)
                .all(|((a, seen), (b, _))| a == b && seen.is_some())
        );
    }

    #[test]
    fn old_catalog_format_self_heals_to_an_empty_catalog_instead_of_hard_failing() {
        // A `UMACAT1\0` file (pre category/bet_type) must not crash startup —
        // it should be treated like "no cache yet" and trigger a full Gamma
        // re-sync. Hand-written in the old (still-supported-for-reading)
        // wire shape: magic, count=1, one record with no trailing
        // category/bet_type bytes.
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(CATALOG_MAGIC_V1);
        bytes.extend_from_slice(&1_u32.to_be_bytes()); // count
        bytes.extend_from_slice(&42_u64.to_be_bytes()); // market_id
        bytes.extend_from_slice(&[7; 32]); // condition_id
        bytes.extend_from_slice(&0_u16.to_be_bytes()); // token_count
        bytes.extend_from_slice(&0_u16.to_be_bytes()); // tag_count
        fs::write(dir.path().join("catalog.bin"), &bytes).unwrap();

        // A cursor left over from before the restart, as production always
        // has one once the service has run for a while.
        storage.save_enrichment_cursor("stale-watermark").unwrap();
        storage
            .save_closed_market_cursor("stale-watermark")
            .unwrap();

        assert_eq!(storage.load_catalog().unwrap(), Vec::new());

        // Regression: a cursor surviving a discarded catalog makes the next
        // `sync_catalog_before_uma` think it's already caught up and skip
        // almost every market — see `discard_stale_catalog`'s doc comment.
        // The self-heal must clear both cursors too, not just the catalog.
        assert_eq!(
            storage.load_enrichment_cursor().unwrap(),
            None,
            "stale cursor must not survive a discarded catalog"
        );
        assert_eq!(
            storage.load_closed_market_cursor().unwrap(),
            None,
            "stale closed-market cursor must not survive a discarded catalog"
        );
    }

    #[test]
    fn v2_catalog_format_self_heals_to_an_empty_catalog_instead_of_hard_failing() {
        // A `UMACAT2\0` file (category/bet_type present, no neg_risk byte)
        // must not crash startup either — same self-heal contract as the V1
        // case above, one version later. Hand-written in the old
        // (still-supported-for-reading) wire shape: magic, count=1, one
        // record with no trailing neg_risk byte.
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(CATALOG_MAGIC_V2);
        bytes.extend_from_slice(&1_u32.to_be_bytes()); // count
        bytes.extend_from_slice(&42_u64.to_be_bytes()); // market_id
        bytes.extend_from_slice(&[7; 32]); // condition_id
        bytes.extend_from_slice(&0_u16.to_be_bytes()); // token_count
        bytes.extend_from_slice(&0_u16.to_be_bytes()); // tag_count
        bytes.push(Category::Sports.to_proto() as u8); // category
        bytes.extend_from_slice(&BetType::Moneyline.to_proto().to_be_bytes()); // bet_type
        fs::write(dir.path().join("catalog.bin"), &bytes).unwrap();
        storage.save_enrichment_cursor("stale-watermark").unwrap();
        storage
            .save_closed_market_cursor("stale-watermark")
            .unwrap();

        assert_eq!(storage.load_catalog().unwrap(), Vec::new());
        assert_eq!(
            storage.load_enrichment_cursor().unwrap(),
            None,
            "stale cursor must not survive a discarded catalog"
        );
        assert_eq!(
            storage.load_closed_market_cursor().unwrap(),
            None,
            "stale closed-market cursor must not survive a discarded catalog"
        );
    }

    /// End-to-end proof of the actual production sequence in `main.rs`
    /// (`load_catalog` then `sync_catalog_before_uma`) against a real,
    /// running Gamma stand-in: an old-format `catalog.bin` plus a cursor
    /// already past a mock market must still result in that market being
    /// synced, not silently skipped. Before `discard_stale_catalog` cleared
    /// the cursors, this reproduced with `catalog.len() == 0` after boot —
    /// the exact failure mode described in its doc comment.
    #[tokio::test]
    async fn boot_sync_recovers_fully_after_a_catalog_format_self_heal() {
        use axum::{Json, Router, extract::State, routing::get};
        use serde_json::{Value, json};
        use std::sync::{Arc as StdArc, RwLock};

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
        async fn list_markets(State(markets): State<StdArc<RwLock<Vec<Value>>>>) -> Json<Value> {
            Json(json!({ "markets": markets.read().unwrap().clone(), "next_cursor": "" }))
        }

        let markets = StdArc::new(RwLock::new(vec![market(1, "2026-01-01T00:00:00Z")]));
        let app = Router::new()
            .route("/markets/keyset", get(list_markets))
            .with_state(markets.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();

        // Old-format catalog.bin (V2), plus a cursor already past the mock
        // market — exactly what a real host has moments before a restart.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(CATALOG_MAGIC_V2);
        bytes.extend_from_slice(&0_u32.to_be_bytes());
        fs::write(dir.path().join("catalog.bin"), &bytes).unwrap();
        storage
            .save_enrichment_cursor(r#"{"updated_at":"2026-06-01T00:00:00Z","market_id":999}"#)
            .unwrap();

        let catalog_rows = storage.load_catalog().unwrap();
        assert_eq!(catalog_rows.len(), 0, "sanity: old format was discarded");
        let catalog = crate::enrichment::Catalog::new(catalog_rows);
        let gamma = crate::enrichment::GammaClient::new(format!("http://{address}")).unwrap();
        crate::enrichment::sync_catalog_before_uma(&gamma, &catalog, &storage, 3)
            .await
            .unwrap();

        assert_eq!(
            catalog.len(),
            1,
            "boot sync must recover the mock market once the stale cursor is cleared"
        );
        server.abort();
    }

    #[test]
    fn independent_cursors_round_trip() {
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        storage.save_enrichment_cursor("gamma-watermark").unwrap();
        storage
            .save_closed_market_cursor("gamma-closed-watermark")
            .unwrap();
        storage.save_uma_cursor(123).unwrap();
        assert_eq!(
            storage.load_enrichment_cursor().unwrap().as_deref(),
            Some("gamma-watermark")
        );
        assert_eq!(
            storage.load_closed_market_cursor().unwrap().as_deref(),
            Some("gamma-closed-watermark")
        );
        assert_eq!(storage.load_uma_cursor().unwrap(), Some(123));
        assert!(dir.path().join("enrichment.cursor").is_file());
        assert!(dir.path().join("enrichment_closed.cursor").is_file());
        assert!(dir.path().join("uma.cursor").is_file());
    }

    #[test]
    fn route_stats_round_trip_and_a_damaged_file_restarts_the_count() {
        use crate::stats::{RouteCounts, RouteStats};
        let directory = tempfile::tempdir().unwrap();
        let storage = Storage::open(directory.path()).unwrap();
        assert!(storage.load_route_stats().is_none());

        let stats = RouteStats::default();
        stats.restore(Default::default(), 1_796_400_000);
        let counts = RouteCounts {
            events: 1,
            proposes: 1,
            shadowed: 1,
            ..Default::default()
        };
        stats.record(true, 1_796_400_100, &counts);
        let snapshot = stats.take_dirty().unwrap();
        storage.save_route_stats(&snapshot).unwrap();
        assert_eq!(storage.load_route_stats().unwrap(), snapshot);

        // A restart resumes both the total and the 24-hour window.
        let restarted = RouteStats::default();
        restarted.restore(storage.load_route_stats().unwrap(), 1_796_500_000);
        let resumed = restarted.snapshot();
        assert_eq!(resumed.since_unix, 1_796_400_000);
        assert_eq!(resumed.v3.total, counts);
        assert_eq!(resumed.v3.last_24h(1_796_400_200), counts);

        fs::write(directory.path().join("route_stats.json"), b"{not json").unwrap();
        assert!(storage.load_route_stats().is_none());
    }

    #[test]
    fn enrichment_stats_round_trip_and_default_to_none() {
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        assert!(storage.load_enrichment_stats().unwrap().is_none());

        let snapshot = EnrichmentStatsSnapshot {
            hits: 42,
            hits_via_market_id: 40,
            misses: 3,
        };
        storage.save_enrichment_stats(&snapshot).unwrap();
        let loaded = storage.load_enrichment_stats().unwrap().unwrap();
        assert_eq!(loaded.hits, 42);
        assert_eq!(loaded.hits_via_market_id, 40);
        assert_eq!(loaded.misses, 3);
    }

    #[tokio::test]
    async fn storage_writer_persists_enrichment_stats_across_a_restart() {
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        let event_hub = Arc::new(EventHub::new(16));
        let stats = Arc::new(Stats::default());
        stats.enrichment_hits.store(7, Ordering::Relaxed);
        stats
            .enrichment_hits_via_market_id
            .store(5, Ordering::Relaxed);
        stats.enrichment_misses.store(2, Ordering::Relaxed);

        let (_storage_tx, storage_rx) = mpsc::channel(1);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let writer = tokio::spawn(run_storage_writer(
            storage.clone(),
            event_hub,
            16,
            stats,
            storage_rx,
            shutdown_rx,
        ));
        // No flush.tick() has necessarily fired yet — shutdown must still
        // persist the latest snapshot on its way out (mirrors the uma_cursor
        // final-flush behavior right above it in run_storage_writer).
        let _ = shutdown_tx.send(true);
        writer.await.unwrap();

        // Simulates "process restarted": a fresh Storage handle over the same
        // directory must see what the previous run persisted.
        let restarted = Storage::open(dir.path()).unwrap();
        let snapshot = restarted.load_enrichment_stats().unwrap().unwrap();
        assert_eq!(snapshot.hits, 7);
        assert_eq!(snapshot.hits_via_market_id, 5);
        assert_eq!(snapshot.misses, 2);
    }
}
