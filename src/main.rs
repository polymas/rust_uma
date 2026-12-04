use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use rust_uma::{
    api::{AppState, serve},
    config::Config,
    enrichment::{
        Catalog, GammaClient, run_catalog_reconcile, run_catalog_sync, run_new_market_watch,
        sync_catalog_before_uma,
    },
    forfeit::{ForfeitBlocklist, run_forfeit_feed},
    hub::{EventHub, FrameHub},
    pipeline::{Processor, run_batcher},
    stats::Stats,
    storage::{Storage, run_storage_writer},
    uma::rpc::run_rpc_loop,
};
use tokio::sync::{mpsc, watch};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .compact()
        .init();

    if let Err(error) = run().await {
        error!(%error, "rust_uma stopped with an error");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let config = Arc::new(Config::from_env()?);
    let storage = Storage::open(config.data_dir.clone())?;
    let catalog = Arc::new(Catalog::from_stored(
        storage.load_catalog_rows()?,
        config.catalog_retention_days,
    ));
    catalog.restore_event_links(storage.load_event_links());
    let events = Arc::new(EventHub::new(config.event_ring_capacity));
    // 弃权排除名单要在恢复 WAL 之前读回：算续传下限时要知道哪些事件当初被拦下了。
    let forfeit = Arc::new(ForfeitBlocklist::from_config(&config));
    // A WAL this build can't decode (e.g. a wire schema change since the last
    // run — see docs/WORKFLOW.md "升级") must not be fatal: that turns one
    // stale local file into a full outage via systemd's restart loop, for
    // data that's only a resume-cache (events.wal), never authoritative.
    // Degrade to an empty event history and keep booting instead.
    let recovered = storage
        .load_events(config.event_ring_capacity)
        .unwrap_or_else(|error| {
            warn!(%error, "event WAL unreadable; starting with empty event history");
            Vec::new()
        });
    let mut initial_sequence = 0;
    // Only enriched events were ever broadcast (see `Processor::process`), so
    // this — not `initial_sequence` — is the newest cursor a downstream can
    // legitimately hold from the previous process. Events the forfeit
    // blocklist held back weren't broadcast either.
    let mut last_broadcast_sequence = 0;
    for event in recovered {
        initial_sequence = initial_sequence.max(event.sequence);
        if event.enrichment.is_some()
            && !event.condition_ids().any(|condition_id| {
                forfeit.blocked_before(&condition_id, event.event.chain().upstream_received_at_us)
            })
        {
            last_broadcast_sequence = last_broadcast_sequence.max(event.sequence);
        }
        events.insert(event);
    }
    let frames = Arc::new(FrameHub::resuming_after(
        config.frame_ring_capacity,
        last_broadcast_sequence,
    ));
    let stats = Arc::new(Stats::default());
    stats
        .catalog_markets
        .store(catalog.len() as u64, Ordering::Relaxed);
    // Resume the all-time enrichment hit/miss counters from the last run
    // instead of dropping back to zero on every restart — see
    // `storage::{load_enrichment_stats, save_enrichment_stats}`.
    if let Some(snapshot) = storage.load_enrichment_stats()? {
        stats
            .enrichment_hits
            .store(snapshot.hits, Ordering::Relaxed);
        stats
            .enrichment_hits_via_market_id
            .store(snapshot.hits_via_market_id, Ordering::Relaxed);
        stats
            .enrichment_misses
            .store(snapshot.misses, Ordering::Relaxed);
    }
    stats.routes.restore(
        storage.load_route_stats().unwrap_or_default(),
        rust_uma::wire::now_us() / 1_000_000,
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (batch_tx, batch_rx) = mpsc::channel(config.live_buffer.max(1));
    let (storage_tx, storage_rx) = mpsc::channel(config.live_buffer.max(1));
    let gamma = GammaClient::new(config.gamma_base_url.clone())?;

    let changed = sync_catalog_before_uma(
        &gamma,
        &catalog,
        &storage,
        config.closed_market_lookback_days,
    )
    .await?;
    stats
        .catalog_markets
        .store(catalog.len() as u64, Ordering::Relaxed);
    info!(
        changed,
        markets = catalog.len(),
        "Gamma catalog synchronized before UMA"
    );
    stats.latest_block.store(
        storage.load_uma_cursor()?.unwrap_or_default(),
        Ordering::Relaxed,
    );

    let processor = Arc::new(Processor::new(
        config.clone(),
        catalog.clone(),
        events.clone(),
        batch_tx,
        storage_tx,
        stats.clone(),
        forfeit.clone(),
        initial_sequence,
    ));

    let tasks = vec![
        tokio::spawn(run_storage_writer(
            storage.clone(),
            events.clone(),
            config.event_ring_capacity,
            stats.clone(),
            storage_rx,
            shutdown_rx.clone(),
        )),
        tokio::spawn(run_batcher(
            config.clone(),
            frames.clone(),
            stats.clone(),
            batch_rx,
            shutdown_rx.clone(),
        )),
        tokio::spawn(run_catalog_sync(
            config.clone(),
            gamma.clone(),
            catalog.clone(),
            storage.clone(),
            stats.clone(),
            shutdown_rx.clone(),
        )),
        tokio::spawn(run_new_market_watch(
            config.clone(),
            gamma.clone(),
            catalog.clone(),
            stats.clone(),
            shutdown_rx.clone(),
        )),
        tokio::spawn(run_catalog_reconcile(
            config.clone(),
            gamma,
            catalog.clone(),
            storage.clone(),
            stats.clone(),
            shutdown_rx.clone(),
        )),
        tokio::spawn(run_forfeit_feed(
            config.clone(),
            forfeit.clone(),
            shutdown_rx.clone(),
        )),
        tokio::spawn(run_rpc_loop(
            config.clone(),
            storage,
            processor,
            stats.clone(),
            shutdown_rx.clone(),
        )),
    ];

    let state = AppState {
        config: config.clone(),
        events,
        frames,
        catalog,
        stats,
        forfeit,
    };
    info!(
        v3_mode = config.v3_mode.as_str(),
        v3_requesters = config.v3_requesters.len(),
        v3_atomic = config.v3_atomic,
        "V3 (OracleAggregator / OOReporter) handling"
    );
    info!(address=%config.api_addr, recovered_events=initial_sequence, "rust_uma API listening");
    tokio::select! {
        result = serve(state, shutdown_rx.clone()) => result?,
        _ = shutdown_signal() => info!("shutdown signal received"),
    }
    let _ = shutdown_tx.send(true);
    for task in tasks {
        let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    }
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
