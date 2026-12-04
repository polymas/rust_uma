use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use axum::{
    Json, Router,
    body::Body,
    extract::{
        Query, State, WebSocketUpgrade,
        ws::{CloseFrame, Message, WebSocket},
    },
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tracing::warn;

use crate::{
    config::Config,
    enrichment::Catalog,
    forfeit::{ForfeitBlocklist, ForfeitView},
    hub::{EventHub, FrameHub, FrameReadError},
    stats::{ROUTE_BUCKET_SECONDS, ROUTE_WINDOW_BUCKETS, RouteCounts, Stats},
};

const SUBPROTOCOL: &str = "uma.pb.v1";

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub events: Arc<EventHub>,
    pub frames: Arc<FrameHub>,
    pub catalog: Arc<Catalog>,
    pub stats: Arc<Stats>,
    pub forfeit: Arc<ForfeitBlocklist>,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(health))
        .route("/metrics", get(metrics))
        .route("/llms.txt", get(llms))
        .route("/uma/v1/ws", get(websocket))
        .route("/dashboard", get(dashboard_page))
        .route("/uma/v1/dashboard-data", get(dashboard_data))
        .with_state(state)
}

pub async fn serve(
    state: AppState,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), std::io::Error> {
    let listener = crate::net::bind_nodelay(state.config.api_addr).await?;
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async move {
            while !*shutdown.borrow() {
                if shutdown.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    rpc_connected: bool,
    rpc_sources_connected: u64,
    rpc_sources_configured: usize,
    rpc_reconnects_total: u64,
    rpc_stall_reconnects_total: u64,
    rpc_logs_received_total: u64,
    events_decoded_total: u64,
    decode_errors_total: u64,
    foreign_requests_skipped_total: u64,
    duplicates_total: u64,
    enrichment_hits_total: u64,
    enrichment_hits_via_market_id_total: u64,
    enrichment_misses_total: u64,
    catalog_markets: u64,
    catalog_reconcile_gaps_closed_total: u64,
    catalog_new_markets_added_total: u64,
    catalog_markets_evicted_total: u64,
    /// Number of addresses in `UMA_CONTRACT_ADDRESSES`; 0 = allowlist off.
    emitter_allowlist_size: usize,
    off_list_events_total: u64,
    off_list_catalog_hits_total: u64,
    off_list_emitters: Vec<OffListEmitterView>,
    /// `V3_MODE`: "off", "shadow" or "on".
    v3_mode: &'static str,
    /// `V3_ATOMIC`: whether atomic Neg Risk requests are mapped.
    v3_atomic: bool,
    route_stats: RouteStatsView,
    last_upstream_received_at_us: u64,
    last_broadcast_at_us: u64,
    subscribers: u64,
    slow_clients_dropped_total: u64,
    ws_cursor_rejected_total: u64,
    storage_queue_dropped_total: u64,
    latest_block: u64,
    event_ring_oldest_sequence: u64,
    event_ring_latest_sequence: u64,
    forfeit_enabled: bool,
    forfeit_feed_connected: bool,
    forfeit_blocked_condition_ids: usize,
    forfeit_blocked_events_total: u64,
}

async fn health(State(state): State<AppState>) -> Json<HealthResponse> {
    let rpc_connected = state.stats.rpc_connected.load(Ordering::Relaxed);
    let (oldest, latest) = state.events.bounds();
    Json(HealthResponse {
        status: if rpc_connected { "ok" } else { "degraded" },
        rpc_connected,
        rpc_sources_connected: state.stats.rpc_sources_connected.load(Ordering::Relaxed),
        rpc_sources_configured: state.config.wss_rpc_urls.len(),
        rpc_reconnects_total: state.stats.rpc_reconnects.load(Ordering::Relaxed),
        rpc_stall_reconnects_total: state.stats.rpc_stall_reconnects.load(Ordering::Relaxed),
        rpc_logs_received_total: state.stats.rpc_logs_received.load(Ordering::Relaxed),
        events_decoded_total: state.stats.events_decoded.load(Ordering::Relaxed),
        decode_errors_total: state.stats.decode_errors.load(Ordering::Relaxed),
        foreign_requests_skipped_total: state
            .stats
            .foreign_requests_skipped
            .load(Ordering::Relaxed),
        duplicates_total: state.stats.duplicates.load(Ordering::Relaxed),
        enrichment_hits_total: state.stats.enrichment_hits.load(Ordering::Relaxed),
        enrichment_hits_via_market_id_total: state
            .stats
            .enrichment_hits_via_market_id
            .load(Ordering::Relaxed),
        enrichment_misses_total: state.stats.enrichment_misses.load(Ordering::Relaxed),
        catalog_markets: state.stats.catalog_markets.load(Ordering::Relaxed),
        catalog_reconcile_gaps_closed_total: state
            .stats
            .catalog_reconcile_gaps_closed
            .load(Ordering::Relaxed),
        catalog_new_markets_added_total: state
            .stats
            .catalog_new_markets_added
            .load(Ordering::Relaxed),
        catalog_markets_evicted_total: state.stats.catalog_markets_evicted.load(Ordering::Relaxed),
        emitter_allowlist_size: state.config.contract_address_bytes.len(),
        off_list_events_total: state.stats.off_list_events.load(Ordering::Relaxed),
        off_list_catalog_hits_total: state.stats.off_list_catalog_hits.load(Ordering::Relaxed),
        off_list_emitters: off_list_emitters(&state.stats),
        v3_mode: state.config.v3_mode.as_str(),
        v3_atomic: state.config.v3_atomic,
        route_stats: route_stats(&state.stats),
        last_upstream_received_at_us: state
            .stats
            .last_upstream_received_at_us
            .load(Ordering::Relaxed),
        last_broadcast_at_us: state.stats.last_broadcast_at_us.load(Ordering::Relaxed),
        subscribers: state.stats.subscribers.load(Ordering::Relaxed),
        slow_clients_dropped_total: state.stats.slow_clients_dropped.load(Ordering::Relaxed),
        ws_cursor_rejected_total: state.stats.ws_cursor_rejected.load(Ordering::Relaxed),
        storage_queue_dropped_total: state.stats.storage_queue_dropped.load(Ordering::Relaxed),
        latest_block: state.stats.latest_block.load(Ordering::Relaxed),
        event_ring_oldest_sequence: oldest,
        event_ring_latest_sequence: latest,
        forfeit_enabled: state.forfeit.is_enabled(),
        forfeit_feed_connected: state.forfeit.feed.connected.load(Ordering::Relaxed),
        forfeit_blocked_condition_ids: state.forfeit.blocked_condition_ids(),
        forfeit_blocked_events_total: state.forfeit.blocked_events_total(),
    })
}

async fn metrics(State(state): State<AppState>) -> Response {
    let (oldest, latest) = state.events.bounds();
    let values = [
        (
            "rust_uma_rpc_connected",
            state.stats.rpc_connected.load(Ordering::Relaxed) as u64,
        ),
        (
            "rust_uma_rpc_sources_connected",
            state.stats.rpc_sources_connected.load(Ordering::Relaxed),
        ),
        (
            "rust_uma_rpc_sources_configured",
            state.config.wss_rpc_urls.len() as u64,
        ),
        (
            "rust_uma_rpc_reconnects_total",
            state.stats.rpc_reconnects.load(Ordering::Relaxed),
        ),
        (
            "rust_uma_rpc_stall_reconnects_total",
            state.stats.rpc_stall_reconnects.load(Ordering::Relaxed),
        ),
        (
            "rust_uma_rpc_logs_received_total",
            state.stats.rpc_logs_received.load(Ordering::Relaxed),
        ),
        (
            "rust_uma_events_decoded_total",
            state.stats.events_decoded.load(Ordering::Relaxed),
        ),
        (
            "rust_uma_decode_errors_total",
            state.stats.decode_errors.load(Ordering::Relaxed),
        ),
        (
            "rust_uma_foreign_requests_skipped_total",
            state.stats.foreign_requests_skipped.load(Ordering::Relaxed),
        ),
        (
            "rust_uma_duplicates_total",
            state.stats.duplicates.load(Ordering::Relaxed),
        ),
        (
            "rust_uma_enrichment_hits_total",
            state.stats.enrichment_hits.load(Ordering::Relaxed),
        ),
        (
            "rust_uma_enrichment_hits_via_market_id_total",
            state
                .stats
                .enrichment_hits_via_market_id
                .load(Ordering::Relaxed),
        ),
        (
            "rust_uma_enrichment_misses_total",
            state.stats.enrichment_misses.load(Ordering::Relaxed),
        ),
        ("rust_uma_catalog_markets", state.catalog.len() as u64),
        (
            "rust_uma_catalog_reconcile_gaps_closed_total",
            state
                .stats
                .catalog_reconcile_gaps_closed
                .load(Ordering::Relaxed),
        ),
        (
            "rust_uma_catalog_new_markets_added_total",
            state
                .stats
                .catalog_new_markets_added
                .load(Ordering::Relaxed),
        ),
        (
            "rust_uma_catalog_markets_evicted_total",
            state.stats.catalog_markets_evicted.load(Ordering::Relaxed),
        ),
        (
            "rust_uma_off_list_events_total",
            state.stats.off_list_events.load(Ordering::Relaxed),
        ),
        (
            "rust_uma_off_list_catalog_hits_total",
            state.stats.off_list_catalog_hits.load(Ordering::Relaxed),
        ),
        (
            "rust_uma_subscribers",
            state.stats.subscribers.load(Ordering::Relaxed),
        ),
        (
            "rust_uma_slow_clients_dropped_total",
            state.stats.slow_clients_dropped.load(Ordering::Relaxed),
        ),
        (
            "rust_uma_ws_cursor_rejected_total",
            state.stats.ws_cursor_rejected.load(Ordering::Relaxed),
        ),
        ("rust_uma_event_ring_oldest_sequence", oldest),
        ("rust_uma_event_ring_latest_sequence", latest),
        (
            "rust_uma_forfeit_feed_connected",
            state.forfeit.feed.connected.load(Ordering::Relaxed) as u64,
        ),
        (
            "rust_uma_forfeit_blocked_condition_ids",
            state.forfeit.blocked_condition_ids() as u64,
        ),
        (
            "rust_uma_forfeit_blocked_events_total",
            state.forfeit.blocked_events_total(),
        ),
    ];
    let mut body = values
        .into_iter()
        .map(|(name, value)| format!("{name} {value}\n"))
        .collect::<String>();
    // Per-route totals (counters since `route_stats.since_unix`).
    let routes = state.stats.routes.snapshot();
    for (route, counts) in [("v2", routes.v2.total), ("v3", routes.v3.total)] {
        for (fate, value) in [
            ("broadcast", counts.broadcast),
            ("shadowed", counts.shadowed),
            ("miss", counts.misses),
            ("unsupported", counts.unsupported),
            ("route_mismatch", counts.route_mismatch),
            ("forfeit_blocked", counts.forfeit_blocked),
        ] {
            body.push_str(&format!(
                "rust_uma_route_events_total{{route=\"{route}\",fate=\"{fate}\"}} {value}\n"
            ));
        }
    }
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/plain; version=0.0.4")
        .body(Body::from(body))
        .expect("metrics response")
}

/// Static shell for the read-only ops dashboard. Not gated on its own — it
/// contains no data, only JS that calls `dashboard_data` with the token from
/// its own query string, so an unauthorized visitor sees an empty page that
/// fails to load, not a leak.
async fn dashboard_page() -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .body(Body::from(include_str!("../internal/api/dashboard.html")))
        .expect("dashboard response")
}

#[derive(Deserialize)]
struct DashboardQuery {
    token: Option<String>,
}

#[derive(Serialize)]
struct DashboardData {
    server_time_us: u64,
    rpc_connected: bool,
    rpc_sources_connected: u64,
    rpc_sources_configured: usize,
    rpc_reconnects_total: u64,
    rpc_logs_received_total: u64,
    rpc_bytes_received_total: u64,
    rpc_bytes_sent_total: u64,
    events_decoded_total: u64,
    decode_errors_total: u64,
    foreign_requests_skipped_total: u64,
    duplicates_total: u64,
    enrichment_hits_total: u64,
    enrichment_hits_via_market_id_total: u64,
    enrichment_misses_total: u64,
    /// Hits within the trailing `RECENT_ENRICHMENT_WINDOW` (see pipeline.rs)
    /// — a live complement to the all-time totals above.
    enrichment_recent_hits: u64,
    /// Size of that trailing window (<=1000; smaller right after startup).
    enrichment_recent_total: u64,
    catalog_markets: u64,
    catalog_reconcile_gaps_closed_total: u64,
    last_upstream_received_at_us: u64,
    last_broadcast_at_us: u64,
    subscribers: u64,
    ws_frames_sent_total: u64,
    ws_bytes_sent_total: u64,
    slow_clients_dropped_total: u64,
    ws_cursor_rejected_total: u64,
    storage_queue_dropped_total: u64,
    latest_block: u64,
    event_ring_oldest_sequence: u64,
    event_ring_latest_sequence: u64,
    /// Per-source ("wss[N]" racer tag, or "backfill") dedup race tallies —
    /// "抢达率": how often each upstream feed's copy of an event was the
    /// fastest one to actually get stored. See `Stats::source_race`. Sorted by
    /// `source` for a stable dashboard row order across polls.
    rpc_source_race: Vec<SourceRace>,
    /// Number of addresses in `UMA_CONTRACT_ADDRESSES`; 0 = allowlist off.
    emitter_allowlist_size: usize,
    off_list_events_total: u64,
    off_list_catalog_hits_total: u64,
    off_list_emitters: Vec<OffListEmitterView>,
    /// `V3_MODE`: "off", "shadow" or "on".
    v3_mode: &'static str,
    route_stats: RouteStatsView,
    /// 电竞弃权排除名单：订阅状态、名单明细、最近被拦下的事件。
    forfeit: ForfeitView,
}

/// One row of `Stats::off_list_emitters` (see `stats::OffListEmitter`).
#[derive(Serialize)]
struct OffListEmitterView {
    emitter: String,
    last_requester: String,
    events_total: u64,
    catalog_hits_total: u64,
    first_seen_at_us: u64,
    last_seen_at_us: u64,
    last_hit_market_id: u64,
    last_hit_tx: String,
}

/// Unique events per settlement route. `total` counts since `since_unix`
/// (kept across restarts); `last_24h` is a rolling window by processing time.
#[derive(Serialize)]
struct RouteStatsView {
    since_unix: u64,
    window_seconds: u64,
    v2: RouteView,
    v3: RouteView,
}

#[derive(Serialize)]
struct RouteView {
    total: RouteCounts,
    last_24h: RouteCounts,
}

fn route_stats(stats: &crate::stats::Stats) -> RouteStatsView {
    let snapshot = stats.routes.snapshot();
    let now_unix = crate::wire::now_us() / 1_000_000;
    let view = |tally: &crate::stats::RouteTally| RouteView {
        total: tally.total,
        last_24h: tally.last_24h(now_unix),
    };
    RouteStatsView {
        since_unix: snapshot.since_unix,
        window_seconds: ROUTE_BUCKET_SECONDS * ROUTE_WINDOW_BUCKETS,
        v2: view(&snapshot.v2),
        v3: view(&snapshot.v3),
    }
}

fn off_list_emitters(stats: &crate::stats::Stats) -> Vec<OffListEmitterView> {
    let map = stats
        .off_list_emitters
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let mut list: Vec<OffListEmitterView> = map
        .iter()
        .map(|(emitter, tally)| OffListEmitterView {
            emitter: format!("0x{}", hex::encode(emitter)),
            last_requester: format!("0x{}", hex::encode(tally.last_requester)),
            events_total: tally.events,
            catalog_hits_total: tally.catalog_hits,
            first_seen_at_us: tally.first_seen_us,
            last_seen_at_us: tally.last_seen_us,
            last_hit_market_id: tally.last_hit_market_id,
            last_hit_tx: tally.last_hit_tx.clone(),
        })
        .collect();
    list.sort_by(|a, b| a.emitter.cmp(&b.emitter));
    list
}

#[derive(Serialize)]
struct SourceRace {
    source: String,
    received: u64,
    won: u64,
}

/// Requires `?token=` to exactly match `DASHBOARD_TOKEN`. An unset
/// `DASHBOARD_TOKEN` closes this route entirely rather than defaulting open.
fn check_dashboard_token(state: &AppState, provided: Option<&str>) -> Result<(), ApiError> {
    let expected = state.config.dashboard_token.as_deref();
    match (expected, provided) {
        (Some(expected), Some(provided)) if !expected.is_empty() && expected == provided => Ok(()),
        _ => Err(ApiError {
            status: StatusCode::FORBIDDEN,
            message: "invalid or missing token",
        }),
    }
}

async fn dashboard_data(
    State(state): State<AppState>,
    Query(query): Query<DashboardQuery>,
) -> Result<Json<DashboardData>, ApiError> {
    check_dashboard_token(&state, query.token.as_deref())?;
    let (oldest, latest) = state.events.bounds();
    Ok(Json(DashboardData {
        server_time_us: crate::wire::now_us(),
        rpc_connected: state.stats.rpc_connected.load(Ordering::Relaxed),
        rpc_sources_connected: state.stats.rpc_sources_connected.load(Ordering::Relaxed),
        rpc_sources_configured: state.config.wss_rpc_urls.len(),
        rpc_reconnects_total: state.stats.rpc_reconnects.load(Ordering::Relaxed),
        rpc_logs_received_total: state.stats.rpc_logs_received.load(Ordering::Relaxed),
        rpc_bytes_received_total: state.stats.rpc_bytes_received.load(Ordering::Relaxed),
        rpc_bytes_sent_total: state.stats.rpc_bytes_sent.load(Ordering::Relaxed),
        events_decoded_total: state.stats.events_decoded.load(Ordering::Relaxed),
        decode_errors_total: state.stats.decode_errors.load(Ordering::Relaxed),
        foreign_requests_skipped_total: state
            .stats
            .foreign_requests_skipped
            .load(Ordering::Relaxed),
        duplicates_total: state.stats.duplicates.load(Ordering::Relaxed),
        enrichment_hits_total: state.stats.enrichment_hits.load(Ordering::Relaxed),
        enrichment_hits_via_market_id_total: state
            .stats
            .enrichment_hits_via_market_id
            .load(Ordering::Relaxed),
        enrichment_misses_total: state.stats.enrichment_misses.load(Ordering::Relaxed),
        enrichment_recent_hits: state.stats.enrichment_recent_hits.load(Ordering::Relaxed),
        enrichment_recent_total: state.stats.enrichment_recent_total.load(Ordering::Relaxed),
        catalog_markets: state.catalog.len() as u64,
        catalog_reconcile_gaps_closed_total: state
            .stats
            .catalog_reconcile_gaps_closed
            .load(Ordering::Relaxed),
        last_upstream_received_at_us: state
            .stats
            .last_upstream_received_at_us
            .load(Ordering::Relaxed),
        last_broadcast_at_us: state.stats.last_broadcast_at_us.load(Ordering::Relaxed),
        subscribers: state.stats.subscribers.load(Ordering::Relaxed),
        ws_frames_sent_total: state.stats.ws_frames_sent.load(Ordering::Relaxed),
        ws_bytes_sent_total: state.stats.ws_bytes_sent.load(Ordering::Relaxed),
        slow_clients_dropped_total: state.stats.slow_clients_dropped.load(Ordering::Relaxed),
        ws_cursor_rejected_total: state.stats.ws_cursor_rejected.load(Ordering::Relaxed),
        storage_queue_dropped_total: state.stats.storage_queue_dropped.load(Ordering::Relaxed),
        latest_block: state.stats.latest_block.load(Ordering::Relaxed),
        event_ring_oldest_sequence: oldest,
        event_ring_latest_sequence: latest,
        emitter_allowlist_size: state.config.contract_address_bytes.len(),
        off_list_events_total: state.stats.off_list_events.load(Ordering::Relaxed),
        off_list_catalog_hits_total: state.stats.off_list_catalog_hits.load(Ordering::Relaxed),
        off_list_emitters: off_list_emitters(&state.stats),
        v3_mode: state.config.v3_mode.as_str(),
        route_stats: route_stats(&state.stats),
        rpc_source_race: {
            let map = state
                .stats
                .source_race
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let mut list: Vec<SourceRace> = map
                .iter()
                .map(|(source, tally)| SourceRace {
                    source: source.clone(),
                    received: tally.received,
                    won: tally.won,
                })
                .collect();
            list.sort_by(|a, b| a.source.cmp(&b.source));
            list
        },
        forfeit: state.forfeit.view(),
    }))
}

async fn llms() -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Body::from(include_str!("../internal/api/llms.txt")))
        .expect("llms response")
}

#[derive(Deserialize)]
struct WsQuery {
    after_sequence: Option<u64>,
}

async fn websocket(
    State(state): State<AppState>,
    Query(query): Query<WsQuery>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let offered = headers
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.split(',').any(|item| item.trim() == SUBPROTOCOL));
    if !offered {
        return (
            StatusCode::BAD_REQUEST,
            "Sec-WebSocket-Protocol: uma.pb.v1 is required",
        )
            .into_response();
    }
    ws.protocols([SUBPROTOCOL])
        .on_upgrade(move |socket| websocket_session(socket, state, query.after_sequence))
}

async fn websocket_session(mut socket: WebSocket, state: AppState, requested_after: Option<u64>) {
    state.stats.subscribers.fetch_add(1, Ordering::Relaxed);
    let _guard = SubscriberGuard(state.stats.clone());
    let mut notifications = state.frames.subscribe();
    let mut after = requested_after.unwrap_or_else(|| state.frames.latest_sequence());
    let mut heartbeat = tokio::time::interval(Duration::from_secs(20));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        match send_available(&mut socket, &state, &mut after).await {
            Ok(()) => {}
            Err(SendFailure::CursorTooOld) => {
                // The only case that may close with 1013: edges (and the
                // console feed) read 1013 as "your cursor is gone" and redial
                // without it.
                state
                    .stats
                    .ws_cursor_rejected
                    .fetch_add(1, Ordering::Relaxed);
                warn!(
                    after,
                    "downstream cursor older than frame ring; closing with 1013"
                );
                let _ = timed_send(
                    &mut socket,
                    Message::Close(Some(CloseFrame {
                        code: 1013,
                        reason: "cursor older than frame ring".into(),
                    })),
                    state.config.ws_write_timeout,
                )
                .await;
                break;
            }
            Err(SendFailure::Write(WriteError::Timeout)) => {
                // No close frame: a write that just timed out would block
                // again, and 1013 here used to make edges drop a perfectly
                // good cursor and skip frames on every 5s link stall. Dropping
                // the socket makes the peer reconnect with its cursor intact.
                state
                    .stats
                    .slow_clients_dropped
                    .fetch_add(1, Ordering::Relaxed);
                warn!(after, "downstream write timed out; dropping connection");
                break;
            }
            Err(SendFailure::Write(WriteError::Closed)) => break,
        }
        tokio::select! {
            changed = notifications.changed() => if changed.is_err() { break; },
            _ = heartbeat.tick() => {
                if timed_send(&mut socket, Message::Ping(Vec::new().into()), state.config.ws_write_timeout).await.is_err() {
                    break;
                }
            }
            message = socket.recv() => match message {
                Some(Ok(Message::Ping(payload))) => {
                    if timed_send(&mut socket, Message::Pong(payload), state.config.ws_write_timeout).await.is_err() { break; }
                }
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                _ => {}
            }
        }
    }
}

enum SendFailure {
    CursorTooOld,
    Write(WriteError),
}

enum WriteError {
    Timeout,
    Closed,
}

async fn send_available(
    socket: &mut WebSocket,
    state: &AppState,
    after: &mut u64,
) -> Result<(), SendFailure> {
    let frames = state
        .frames
        .after(*after)
        .map_err(|FrameReadError::Lagged| SendFailure::CursorTooOld)?;
    for frame in frames {
        let frame_len = frame.bytes.len() as u64;
        timed_send(
            socket,
            Message::Binary(frame.bytes.clone()),
            state.config.ws_write_timeout,
        )
        .await
        .map_err(SendFailure::Write)?;
        state.stats.ws_frames_sent.fetch_add(1, Ordering::Relaxed);
        state
            .stats
            .ws_bytes_sent
            .fetch_add(frame_len, Ordering::Relaxed);
        *after = (*after).max(frame.last_sequence);
    }
    Ok(())
}

async fn timed_send(
    socket: &mut WebSocket,
    message: Message,
    timeout: Duration,
) -> Result<(), WriteError> {
    tokio::time::timeout(timeout, socket.send(message))
        .await
        .map_err(|_| WriteError::Timeout)?
        .map_err(|_| WriteError::Closed)
}

struct SubscriberGuard(Arc<Stats>);

impl Drop for SubscriberGuard {
    fn drop(&mut self) {
        self.0.subscribers.fetch_sub(1, Ordering::Relaxed);
    }
}

struct ApiError {
    status: StatusCode,
    message: &'static str,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(serde_json::json!({"error": self.message})),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use futures_util::StreamExt;
    use tokio_tungstenite::{
        connect_async,
        tungstenite::{self, client::IntoClientRequest},
    };

    use super::*;
    use crate::{config::test_config, wire::WireFrame};

    async fn start(frames: FrameHub, write_timeout: Duration) -> (SocketAddr, Arc<Stats>) {
        let mut config = test_config();
        config.ws_write_timeout = write_timeout;
        let stats = Arc::new(Stats::default());
        let state = AppState {
            config: Arc::new(config),
            events: Arc::new(EventHub::new(16)),
            frames: Arc::new(frames),
            catalog: Arc::new(Catalog::new(Vec::new())),
            stats: stats.clone(),
            forfeit: Arc::new(ForfeitBlocklist::disabled()),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router(state)).await });
        (addr, stats)
    }

    async fn connect(
        addr: SocketAddr,
        after: u64,
    ) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>
    {
        let mut request = format!("ws://{addr}/uma/v1/ws?after_sequence={after}")
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert("Sec-WebSocket-Protocol", SUBPROTOCOL.parse().unwrap());
        connect_async(request).await.unwrap().0
    }

    fn frame(first: u64, last: u64, len: usize) -> Arc<WireFrame> {
        Arc::new(WireFrame {
            batch_sequence: first,
            first_sequence: first,
            last_sequence: last,
            bytes: bytes::Bytes::from(vec![0_u8; len]),
        })
    }

    async fn wait_for(counter: &std::sync::atomic::AtomicU64) {
        for _ in 0..500 {
            if counter.load(Ordering::Relaxed) > 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("counter never moved");
    }

    /// A client that stops reading must be dropped *without* 1013: edges treat
    /// 1013 as "cursor gone" and would redial without `after_sequence`,
    /// skipping every frame of the stall.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn write_timeout_drops_the_socket_without_1013() {
        let frames = FrameHub::new(64);
        for i in 1..=64 {
            frames.publish(frame(i, i, 1 << 20));
        }
        let (addr, stats) = start(frames, Duration::from_millis(50)).await;
        let mut ws = connect(addr, 0).await;
        // Don't read: kernel buffers fill, the server's write times out.
        wait_for(&stats.slow_clients_dropped).await;

        let mut close_codes = Vec::new();
        while let Some(message) = ws.next().await {
            match message {
                Ok(tungstenite::Message::Close(frame)) => {
                    close_codes.push(frame.map(|f| u16::from(f.code)));
                }
                Ok(_) => {}
                Err(_) => break,
            }
        }
        assert!(close_codes.is_empty(), "got close frames {close_codes:?}");
        assert_eq!(stats.ws_cursor_rejected.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn cursor_older_than_the_ring_closes_with_1013() {
        let frames = FrameHub::resuming_after(16, 100);
        frames.publish(frame(102, 102, 16));
        let (addr, stats) = start(frames, Duration::from_secs(5)).await;
        let mut ws = connect(addr, 50).await;
        let code = loop {
            match ws.next().await {
                Some(Ok(tungstenite::Message::Close(frame))) => {
                    break frame.map(|f| u16::from(f.code));
                }
                Some(Ok(_)) => {}
                other => panic!("expected a close frame, got {other:?}"),
            }
        };
        assert_eq!(code, Some(1013));
        assert_eq!(stats.ws_cursor_rejected.load(Ordering::Relaxed), 1);
        assert_eq!(stats.slow_clients_dropped.load(Ordering::Relaxed), 0);
    }
}
