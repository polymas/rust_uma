use std::{env, net::SocketAddr, path::PathBuf, str::FromStr, time::Duration};

use thiserror::Error;
use url::Url;

/// The Polygon oracle contracts Polymarket's requests were emitted from as of
/// 2026-11-19 (a 7-day `eth_getLogs` scan: the only two emitters whose events
/// matched Gamma). Reference only, not a default — production sets
/// `UMA_CONTRACT_ADDRESSES` to this in its env file. The list this constant
/// held before (0xCB18…5130, 0xeE3A…7c24) had gone stale within weeks: by
/// then 99% of events came from 0x2c0367a9…, which is why a stale allowlist
/// must be loud (see `stats::OffListEmitter`).
pub const KNOWN_UMA_ORACLE_ADDRESSES: &str =
    "0x2c0367a9db231ddebd88a94b4f6461a6e47c58b1,0xeE3Afe347D5C74317041E2618C49534dAf887c24";

/// UMA's `PolymarketOOReporter` proxy on Polygon: the requester of every
/// Polymarket V3 (OracleAggregator) market that resolves through UMA.
/// Default for `V3_REQUESTERS`.
/// Most sub-markets an atomic Neg Risk event may have and still be
/// broadcast (`UmaEvent.related_markets` then has one entry fewer).
pub const V3_ATOMIC_MAX_MARKETS: usize = 100;

pub const KNOWN_V3_REQUESTERS: &str = "0x53703dd6129d723066b6362510e5ae2fecd48218";

/// What to do with requests from `V3_REQUESTERS`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum V3Mode {
    /// Not recognised: no `market_id`, skipped and counted in
    /// `foreign_requests_skipped_total` (the behaviour before V3 support).
    Off,
    /// Decoded, resolved, counted, logged and journaled — never broadcast.
    Shadow,
    /// Broadcast like V2 events.
    On,
}

impl V3Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Shadow => "shadow",
            Self::On => "on",
        }
    }
}

impl FromStr for V3Mode {
    type Err = ();

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "off" => Ok(Self::Off),
            "shadow" => Ok(Self::Shadow),
            "on" => Ok(Self::On),
            _ => Err(()),
        }
    }
}

#[derive(Clone)]
pub struct Config {
    pub api_addr: SocketAddr,
    pub polygon_wss_url: String,
    /// Polygon WSS endpoints raced against each other for live subscription.
    /// Always non-empty; degenerates to a single connection (`polygon_wss_url`)
    /// when only one endpoint is configured.
    pub wss_rpc_urls: Vec<String>,
    pub polygon_rpc_url: String,
    pub contract_addresses: Vec<String>,
    pub contract_address_bytes: Vec<[u8; 20]>,
    pub data_dir: PathBuf,
    pub start_block: Option<u64>,
    pub initial_backfill_days: u64,
    pub backfill_batch_blocks: u64,
    pub live_buffer: usize,
    /// Stall watchdog for each live WSS subscription (`uma/rpc.rs`): after
    /// this long without a single log on a session, a background
    /// `eth_getLogs` checks whether the chain had matching logs that the
    /// subscription never pushed; only then is the session torn down and
    /// reconnected. Zero disables the watchdog.
    pub rpc_idle_check: Duration,
    pub event_ring_capacity: usize,
    pub frame_ring_capacity: usize,
    pub batch_max_events: usize,
    pub batch_max_bytes: usize,
    pub zstd_threshold: usize,
    pub max_decompressed_bytes: usize,
    pub gamma_base_url: String,
    pub gamma_refresh_interval: Duration,
    /// How often `enrichment::run_new_market_watch` pulls the newest
    /// markets by id. Short-lived markets are proposed minutes after
    /// creation, so this has to be much tighter than the full refresh.
    pub gamma_new_market_interval: Duration,
    /// How many days back to also cache recently-*closed* Gamma markets, in
    /// addition to the always-cached active (closed=false) set. ProposePrice
    /// mostly fires right as a market closes, so an active-only cache misses
    /// most real events; but caching every closed market ever would grow
    /// unbounded for no benefit once past UMA's dispute window. This bounds
    /// intake to a rolling recent window instead of full history.
    pub closed_market_lookback_days: u64,
    /// How often to re-walk the entire Gamma active + recently-closed set
    /// from scratch (ignoring the incremental cursor) and merge any missing
    /// markets into the catalog. Exists because Gamma's keyset pagination has
    /// been observed to silently drop entries — most reliably reproduced with
    /// a batch of Neg Risk sibling markets sharing a near-identical
    /// `updatedAt` — and once the incremental cursor advances past a missed
    /// market's timestamp, the fast path can never pick it up again. Runs as
    /// an independent background task so it never delays the incremental
    /// sync or the hot path.
    pub catalog_reconcile_interval: Duration,
    /// Days a market stays in the catalog after Gamma last listed it (active,
    /// or closed within `closed_market_lookback_days`). Without this the
    /// catalog only grew — 3.1M rows / 409 MB in production by 2026-11-18.
    /// Eviction runs after each successful reconciliation walk; 0 disables it.
    pub catalog_retention_days: u64,
    pub require_market_id: bool,
    /// `V3_MODE`. Defaults to `off`: turning V3 on is a deliberate step.
    pub v3_mode: V3Mode,
    /// `V3_REQUESTERS`. Only consulted when `v3_mode` is not `Off`.
    pub v3_requesters: Vec<[u8; 20]>,
    /// `V3_ATOMIC`. Whether an atomic Neg Risk request (one request settles
    /// every sub-market of a Gamma event) is mapped at all. Off: counted as
    /// an unsupported shape, as before v0.16.0. On: it follows `v3_mode`.
    pub v3_atomic: bool,
    pub ws_write_timeout: Duration,
    /// Shared-secret query token gating `/dashboard` and `/uma/v1/dashboard-data`.
    /// `None` (unset) leaves those routes closed — the monitoring panel refuses
    /// to serve rather than default to open on a fresh deploy.
    pub dashboard_token: Option<String>,
    /// forfeit-feed 的 WSS 地址（`tools/forfeit-feed`）。设置后订阅它维护电竞弃权
    /// 排除名单，命中名单的事件不广播（见 `forfeit.rs`）；不设则不启用。
    pub forfeit_feed_url: Option<String>,
    pub forfeit_feed_token: Option<String>,
    /// 每次连上让 forfeit-feed 补推的历史条数——名单靠重放整段历史保持完整，
    /// 要覆盖 TTL 窗口内的全部弃权（实测约 1 场/天）。
    pub forfeit_feed_backfill: u64,
    /// 一场比赛进名单多久后移出。
    pub forfeit_block_ttl: Duration,
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("WSS_RPC is required")]
    MissingWss,
    #[error("{0} is required")]
    Missing(&'static str),
    #[error("invalid {key}: {value}")]
    Invalid { key: &'static str, value: String },
}

/// Minimal `Config` for tests that need a `Processor`/`Config` but don't
/// exercise config parsing itself (e.g. `pipeline.rs`'s tests) — every field
/// is a permissive/inert default (no emitter allowlist, market_id not
/// required, ...), not meant to resemble a real deployment.
#[cfg(test)]
pub(crate) fn test_config() -> Config {
    Config {
        api_addr: "127.0.0.1:0".parse().unwrap(),
        polygon_wss_url: String::new(),
        wss_rpc_urls: Vec::new(),
        polygon_rpc_url: String::new(),
        contract_addresses: Vec::new(),
        contract_address_bytes: Vec::new(),
        data_dir: PathBuf::new(),
        start_block: None,
        initial_backfill_days: 0,
        backfill_batch_blocks: 1,
        live_buffer: 16,
        rpc_idle_check: Duration::ZERO,
        event_ring_capacity: 16,
        frame_ring_capacity: 16,
        batch_max_events: 16,
        batch_max_bytes: 1 << 16,
        zstd_threshold: 1 << 20,
        max_decompressed_bytes: 1 << 20,
        gamma_base_url: String::new(),
        gamma_refresh_interval: Duration::from_secs(60),
        gamma_new_market_interval: Duration::from_secs(10),
        closed_market_lookback_days: 0,
        catalog_reconcile_interval: Duration::from_secs(3600),
        catalog_retention_days: 14,
        require_market_id: false,
        v3_mode: V3Mode::Off,
        v3_requesters: Vec::new(),
        v3_atomic: false,
        ws_write_timeout: Duration::from_secs(5),
        dashboard_token: None,
        forfeit_feed_url: None,
        forfeit_feed_token: None,
        forfeit_feed_backfill: 0,
        forfeit_block_ttl: Duration::ZERO,
    }
}

impl Config {
    /// The requesters to decode as V3 — none while `V3_MODE=off`.
    pub fn active_v3_requesters(&self) -> &[[u8; 20]] {
        match self.v3_mode {
            V3Mode::Off => &[],
            V3Mode::Shadow | V3Mode::On => &self.v3_requesters,
        }
    }

    pub fn from_env() -> Result<Self, ConfigError> {
        let extra_wss_urls: Vec<String> = nonempty("WSS_RPC_LIST")
            .map(|raw| {
                raw.split(',')
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let polygon_wss_url = match extra_wss_urls.first() {
            Some(first) => first.clone(),
            None => required_any("WSS_RPC", "POLYGON_WSS_URL")?,
        };
        // De-duplicate while preserving order, so a WSS_RPC_LIST entry that also
        // matches WSS_RPC/POLYGON_WSS_URL doesn't open a redundant connection.
        let mut wss_rpc_urls = Vec::with_capacity(extra_wss_urls.len().max(1));
        for url in extra_wss_urls
            .into_iter()
            .chain(nonempty("WSS_RPC").or_else(|| nonempty("POLYGON_WSS_URL")))
        {
            if !wss_rpc_urls.contains(&url) {
                wss_rpc_urls.push(url);
            }
        }
        if wss_rpc_urls.is_empty() {
            wss_rpc_urls.push(polygon_wss_url.clone());
        }
        let polygon_rpc_url = match nonempty("HTTP_RPC").or_else(|| nonempty("POLYGON_RPC_URL")) {
            Some(value) => value,
            None => derive_http_url(&polygon_wss_url)?,
        };
        // Empty means "accept ProposePrice/DisputePrice from any emitter".
        // That was the production setting until 2026-11: it avoids dropping
        // real events when the oracle contract is rotated, but it also let a
        // foreign project's events through whenever their market_id collided
        // with the catalog. Production now sets the list; events from other
        // emitters are tallied, not broadcast (`Processor::note_off_list`),
        // and a high catalog hit ratio there raises an alert.
        let contract_addresses = nonempty("UMA_CONTRACT_ADDRESSES")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let contract_address_bytes = contract_addresses
            .iter()
            .map(|value| parse_fixed_hex::<20>("UMA_CONTRACT_ADDRESSES", value))
            .collect::<Result<Vec<_>, _>>()?;

        Ok(Self {
            api_addr: parse("API_ADDR", "127.0.0.1:8011")?,
            polygon_wss_url,
            wss_rpc_urls,
            polygon_rpc_url,
            contract_addresses,
            contract_address_bytes,
            data_dir: PathBuf::from(nonempty("DATA_DIR").unwrap_or_else(|| "./.cache".into())),
            start_block: optional_parse("START_BLOCK")?,
            initial_backfill_days: parse("INITIAL_BACKFILL_DAYS", "7")?,
            backfill_batch_blocks: parse("RPC_BACKFILL_BATCH_BLOCKS", "1000")?,
            live_buffer: parse("RPC_LIVE_BUFFER", "8192")?,
            rpc_idle_check: Duration::from_secs(parse("RPC_IDLE_CHECK_SECONDS", "60")?),
            event_ring_capacity: parse("EVENT_RING_CAPACITY", "10000")?,
            frame_ring_capacity: parse("FRAME_RING_CAPACITY", "2048")?,
            batch_max_events: parse("BATCH_MAX_EVENTS", "64")?,
            batch_max_bytes: parse("BATCH_MAX_BYTES", "32768")?,
            zstd_threshold: parse("ZSTD_THRESHOLD", "4096")?,
            max_decompressed_bytes: parse("MAX_DECOMPRESSED_BYTES", "262144")?,
            gamma_base_url: nonempty("GAMMA_BASE_URL")
                .unwrap_or_else(|| "https://gamma-api.polymarket.com".into())
                .trim_end_matches('/')
                .to_owned(),
            // `.max(1)`: these back `tokio::time::interval`, which panics
            // outright on a zero period — a bad env value must degrade to
            // "sync very often", never crash the process (production incident:
            // a temporary CATALOG_RECONCILE_INTERVAL_HOURS=0 for testing
            // aborted the whole service in a restart loop, panic=abort makes
            // any panic anywhere fatal to the whole process, not just the task).
            gamma_refresh_interval: Duration::from_secs(
                parse::<u64>("GAMMA_REFRESH_INTERVAL_SECONDS", "60")?.max(1),
            ),
            gamma_new_market_interval: Duration::from_secs(
                parse::<u64>("GAMMA_NEW_MARKET_INTERVAL_SECONDS", "10")?.max(1),
            ),
            closed_market_lookback_days: parse("CLOSED_MARKET_LOOKBACK_DAYS", "3")?,
            catalog_reconcile_interval: Duration::from_secs(
                parse::<u64>("CATALOG_RECONCILE_INTERVAL_HOURS", "6")?.max(1) * 3600,
            ),
            catalog_retention_days: parse("CATALOG_RETENTION_DAYS", "14")?,
            require_market_id: parse_bool("REQUIRE_MARKET_ID", true)?,
            v3_mode: parse("V3_MODE", "off")?,
            v3_requesters: nonempty("V3_REQUESTERS")
                .unwrap_or_else(|| KNOWN_V3_REQUESTERS.to_owned())
                .split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(|value| parse_fixed_hex::<20>("V3_REQUESTERS", value))
                .collect::<Result<Vec<_>, _>>()?,
            v3_atomic: parse_bool("V3_ATOMIC", false)?,
            ws_write_timeout: Duration::from_millis(parse("WS_WRITE_TIMEOUT_MS", "5000")?),
            dashboard_token: nonempty("DASHBOARD_TOKEN"),
            forfeit_feed_url: nonempty("FORFEIT_FEED_URL"),
            forfeit_feed_token: nonempty("FORFEIT_FEED_TOKEN"),
            forfeit_feed_backfill: parse("FORFEIT_FEED_BACKFILL", "5000")?,
            forfeit_block_ttl: Duration::from_secs(
                parse::<u64>("FORFEIT_BLOCK_TTL_DAYS", "30")?.max(1) * 86_400,
            ),
        })
    }
}

fn required_any(primary: &'static str, fallback: &'static str) -> Result<String, ConfigError> {
    nonempty(primary)
        .or_else(|| nonempty(fallback))
        .ok_or(ConfigError::MissingWss)
}

pub(crate) fn nonempty(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|v| !v.is_empty())
}

pub(crate) fn parse<T>(key: &'static str, default: &str) -> Result<T, ConfigError>
where
    T: FromStr,
{
    let value = nonempty(key).unwrap_or_else(|| default.to_owned());
    value
        .parse()
        .map_err(|_| ConfigError::Invalid { key, value })
}

pub(crate) fn optional_parse<T>(key: &'static str) -> Result<Option<T>, ConfigError>
where
    T: FromStr,
{
    nonempty(key)
        .map(|value| {
            value
                .parse()
                .map_err(|_| ConfigError::Invalid { key, value })
        })
        .transpose()
}

pub(crate) fn parse_bool(key: &'static str, default: bool) -> Result<bool, ConfigError> {
    let Some(value) = nonempty(key) else {
        return Ok(default);
    };
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(ConfigError::Invalid { key, value }),
    }
}

fn derive_http_url(wss: &str) -> Result<String, ConfigError> {
    let mut url = Url::parse(wss).map_err(|_| ConfigError::Invalid {
        key: "WSS_RPC",
        value: "<redacted>".into(),
    })?;
    let scheme = match url.scheme() {
        "wss" => "https",
        "ws" => "http",
        _ => {
            return Err(ConfigError::Invalid {
                key: "WSS_RPC",
                value: "<redacted>".into(),
            });
        }
    };
    url.set_scheme(scheme).map_err(|_| ConfigError::Invalid {
        key: "WSS_RPC",
        value: "<redacted>".into(),
    })?;
    Ok(url.to_string())
}

fn parse_fixed_hex<const N: usize>(key: &'static str, value: &str) -> Result<[u8; N], ConfigError> {
    let raw = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
        .unwrap_or(value);
    let decoded = hex::decode(raw).map_err(|_| ConfigError::Invalid {
        key,
        value: value.to_owned(),
    })?;
    decoded.try_into().map_err(|_| ConfigError::Invalid {
        key,
        value: value.to_owned(),
    })
}
