//! Prediction Market Arbitrage Trading System
//!
//! A high-performance, production-ready arbitrage trading system for cross-platform
//! prediction markets. This system monitors price discrepancies between Kalshi and
//! Polymarket, executing risk-free arbitrage opportunities in real-time.
//!
//! ## Strategy
//!
//! The core arbitrage strategy exploits the fundamental property of prediction markets:
//! YES + NO = $1.00 (guaranteed). Arbitrage opportunities exist when:
//!
//! ```
//! Best YES ask (Platform A) + Best NO ask (Platform B) < $1.00
//! ```
//!
//! ## Architecture
//!
//! - **Real-time price monitoring** via WebSocket connections to both platforms
//! - **Kalshi-only triggering**: Only Kalshi WS price updates trigger opportunity checks
//! - **Polymarket WS is informational only**: Updates state but doesn't trigger execution
//!   (Polymarket WS prices are 2¢+ stale, causing false positives)
//! - **REST-based confirmation**: Both platforms verified via REST orderbooks before execution
//! - **Lock-free orderbook cache** using atomic operations for zero-copy updates
//! - **SIMD-accelerated arbitrage detection** for sub-millisecond latency
//! - **Concurrent order execution** with automatic position reconciliation
//! - **Circuit breaker protection** with configurable risk limits
//! - **Market discovery system** with intelligent caching and incremental updates

mod cache;
mod circuit_breaker;
mod config;
mod crypto_safety;
mod discovery;
mod event_log;
mod execution;
mod kalshi;
mod maker;
mod polymarket;
mod polymarket_clob;
mod polymarket_user_ws;
mod position_tracker;
mod preflight_analytics;
mod types;
mod ui;

use anyhow::{Context, Result};
use chrono::{DateTime, Local, NaiveTime, TimeZone};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{error, info, warn};

use cache::TeamCache;
use circuit_breaker::{CircuitBreaker, CircuitBreakerConfig};
use config::{ARB_THRESHOLD, WS_RECONNECT_DELAY_SECS};
use discovery::DiscoveryClient;
use execution::{create_execution_channel, run_execution_loop, ExecutionEngine};
use kalshi::{KalshiApiClient, KalshiConfig};
use polymarket_clob::{PolymarketAsyncClient, PreparedCreds, SharedAsyncClient};
use polymarket_user_ws::PolyUserFillTracker;
use position_tracker::{create_position_channel, position_writer_loop, PositionTracker};
use types::fxhash_str;
use types::{GlobalState, PriceCents, WsReload};

/// Polymarket CLOB API host
const POLY_CLOB_HOST: &str = "https://clob.polymarket.com";
/// Polygon chain ID
const POLYGON_CHAIN_ID: u64 = 137;
/// Maximum delay between WebSocket reconnect attempts.
const WS_MAX_RECONNECT_BACKOFF_SECS: u64 = 60;
/// Connection lifetime that resets reconnect backoff.
const WS_RECONNECT_RESET_AFTER_SECS: u64 = 30;

fn ws_initial_backoff_secs() -> u64 {
    WS_RECONNECT_DELAY_SECS.max(2)
}

fn ws_reconnect_jitter_secs() -> u64 {
    rand::random::<u64>() % 3
}

fn ws_next_backoff_secs(current_backoff: u64, connected_for: std::time::Duration) -> u64 {
    if connected_for > std::time::Duration::from_secs(WS_RECONNECT_RESET_AFTER_SECS) {
        ws_initial_backoff_secs()
    } else {
        (current_backoff * 2).min(WS_MAX_RECONNECT_BACKOFF_SECS)
    }
}

/// Assign a hot-swap router+market slot to every ENABLED 15m coin — whether or
/// not it was discovered at startup. A coin missing at boot (e.g. fresh start in
/// the ~2-min window-boundary dead zone) gets a reserved empty slot that its
/// hot-swap task populates as soon as the window lists. Previously only
/// discovered coins got tasks, so a boot during the dead zone left the bot
/// permanently inert with 0 coin markets. Must run during the mutable build
/// phase (reserving slots needs &mut). Returns (coin, market_id, router_slot).
fn assign_coin_slots(
    s: &mut GlobalState,
    enabled_leagues: &[String],
) -> Vec<(&'static discovery::CoinConfig, u16, usize)> {
    let coin_enabled = |lg: &str| {
        enabled_leagues.is_empty() || enabled_leagues.iter().any(|e| e.eq_ignore_ascii_case(lg))
    };
    let mut assigned = Vec::new();
    for coin in discovery::COIN_CONFIGS {
        if !coin_enabled(coin.league) {
            continue;
        }
        let router_slot = assigned.len();
        if router_slot >= s.coin_routers.len() {
            warn!(
                "[COIN] No router slot left for {} (max {})",
                coin.league,
                s.coin_routers.len()
            );
            break;
        }
        // Was this coin already discovered (a real pair added to a slot)?
        let mut found: Option<u16> = None;
        for i in 0..s.market_count() {
            if let Some(p) = s.markets[i].pair() {
                if p.league.eq_ignore_ascii_case(coin.league) {
                    found = Some(i as u16);
                    break;
                }
            }
        }
        let market_id = match found {
            Some(id) => {
                if let Some(p) = s.markets[id as usize].pair() {
                    s.coin_routers[router_slot].update(
                        id,
                        &p.kalshi_market_ticker,
                        &p.poly_yes_token,
                        &p.poly_no_token,
                    );
                }
                id
            }
            None => match s.reserve_coin_slot() {
                Some(id) => {
                    info!(
                        "[{}] reserved empty slot {} (window not listed yet; hot-swap will populate)",
                        coin.league.to_uppercase(),
                        id
                    );
                    id
                }
                None => {
                    warn!(
                        "[COIN] MAX_MARKETS reached; cannot reserve slot for {}",
                        coin.league
                    );
                    break;
                }
            },
        };
        assigned.push((coin, market_id, router_slot));
    }
    assigned
}

async fn run_coin_hot_swap(
    state: Arc<GlobalState>,
    discovery: DiscoveryClient,
    poly_async: Arc<SharedAsyncClient>,
    reload_version: Arc<AtomicU64>,
    coin: &'static discovery::CoinConfig,
    market_id: u16,
    router_slot: usize,
) {
    let tag = coin.league.to_uppercase();

    // Initial populate: if this slot is empty or holds a stale window (fresh boot,
    // especially in the boundary dead zone where startup discovery found nothing),
    // fill the CURRENT window now instead of waiting up to 15 min for the next
    // boundary. Retries through the ~2-min Kalshi listing lag, but bails if the
    // window rolls (the main loop then handles the new one). No-op for a coin that
    // booted already holding its current pair.
    {
        let cur = discovery::current_coin_window(coin);
        let needs = state.markets[market_id as usize].pair().map_or(true, |p| {
            !p.kalshi_market_ticker
                .eq_ignore_ascii_case(&cur.kalshi_ticker)
        });
        if needs {
            for _ in 0..30 {
                if discovery::current_coin_window(coin).start_ts != cur.start_ts {
                    break; // window rolled; main loop will handle it
                }
                match discovery.discover_coin_pair(coin).await {
                    Ok(Some(pair)) => {
                        let fee_bps = crate::types::poly_fee_bps_for_pair(&pair);
                        poly_async.cache_fee_rate(&pair.poly_yes_token, fee_bps);
                        poly_async.cache_fee_rate(&pair.poly_no_token, fee_bps);
                        state.markets[market_id as usize].set_pair(Arc::new(pair));
                        state.markets[market_id as usize].reset_books();
                        if let Some(p) = state.markets[market_id as usize].pair() {
                            state.coin_routers[router_slot].update(
                                market_id,
                                &p.kalshi_market_ticker,
                                &p.poly_yes_token,
                                &p.poly_no_token,
                            );
                        }
                        reload_version.fetch_add(1, Ordering::AcqRel);
                        info!("[{}] initial populate: {}", tag, cur.kalshi_ticker);
                        break;
                    }
                    _ => tokio::time::sleep(tokio::time::Duration::from_secs(5)).await,
                }
            }
        }
    }

    let mut last_window_start = discovery::current_coin_window(coin).start_ts;

    loop {
        let window = discovery::current_coin_window(coin);
        let next_boundary = window.start_ts + 15 * 60;
        let now_secs = (crate::types::unix_time_ms() / 1000) as i64;
        if next_boundary > now_secs {
            tokio::time::sleep(tokio::time::Duration::from_secs(
                (next_boundary - now_secs) as u64,
            ))
            .await;
        }

        let target_start = discovery::current_coin_window(coin).start_ts;
        if target_start == last_window_start {
            tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
            continue;
        }

        let mut attempts = 0u32;
        loop {
            let current_window = discovery::current_coin_window(coin);
            if current_window.start_ts != target_start {
                break;
            }

            let maybe_pair = match discovery.discover_coin_pair(coin).await {
                Ok(pair) => pair,
                Err(e) => {
                    warn!("[{}] Hot swap discovery failed: {}", tag, e);
                    None
                }
            };

            let Some(pair) = maybe_pair else {
                attempts += 1;
                if attempts % 10 == 0 {
                    warn!(
                        "[{}] Waiting for new window markets ({} attempts)...",
                        tag, attempts
                    );
                }
                tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
                continue;
            };

            let current_pair = state.markets[market_id as usize].pair();
            if let Some(existing) = current_pair.as_ref() {
                if existing.kalshi_market_ticker == pair.kalshi_market_ticker {
                    last_window_start = current_window.start_ts;
                    break;
                }
            }

            // Force WS reconnect before and after updating pair to avoid stale subscriptions.
            reload_version.fetch_add(1, Ordering::AcqRel);
            tokio::time::sleep(tokio::time::Duration::from_millis(250)).await;

            state.markets[market_id as usize].set_pair(Arc::new(pair));
            state.markets[market_id as usize].reset_books();

            if let Some(updated) = state.markets[market_id as usize].pair() {
                let fee_bps = crate::types::poly_fee_bps_for_pair(&updated);
                poly_async.cache_fee_rate(&updated.poly_yes_token, fee_bps);
                poly_async.cache_fee_rate(&updated.poly_no_token, fee_bps);
                state.coin_routers[router_slot].update(
                    market_id,
                    &updated.kalshi_market_ticker,
                    &updated.poly_yes_token,
                    &updated.poly_no_token,
                );
                info!(
                    "[{}] Swapped to new 15m window: Kalshi={} Poly={}",
                    tag, updated.kalshi_market_ticker, updated.poly_slug
                );
            }

            reload_version.fetch_add(1, Ordering::AcqRel);
            last_window_start = current_window.start_ts;
            break;
        }
    }
}

fn next_force_discovery_time(now: DateTime<Local>) -> DateTime<Local> {
    let today = now.date_naive();
    let noon = today.and_time(NaiveTime::from_hms_opt(12, 0, 0).unwrap());
    let midnight_next =
        (today + chrono::Duration::days(1)).and_time(NaiveTime::from_hms_opt(0, 0, 0).unwrap());

    let next_naive = if now.naive_local() < noon {
        noon
    } else {
        midnight_next
    };
    Local
        .from_local_datetime(&next_naive)
        .single()
        .unwrap_or_else(|| Local.from_utc_datetime(&next_naive))
}

fn apply_discovery_refresh(
    state: &GlobalState,
    poly_async: &SharedAsyncClient,
    pairs: Vec<types::MarketPair>,
) -> (usize, usize, usize, usize) {
    let mut by_ticker: HashMap<String, types::MarketPair> = HashMap::new();
    for pair in pairs.into_iter() {
        if pair.league.eq_ignore_ascii_case("btc") {
            continue;
        }
        by_ticker.insert(pair.kalshi_market_ticker.to_string(), pair);
    }

    let market_count = state.market_count();
    let mut open_slots: Vec<usize> = Vec::new();
    let mut updated = 0usize;

    for idx in 0..market_count {
        let market = &state.markets[idx];
        if let Some(existing) = market.pair() {
            if existing.league.eq_ignore_ascii_case("btc") {
                continue;
            }
            if let Some(pair) = by_ticker.remove(existing.kalshi_market_ticker.as_ref()) {
                let fee_bps = crate::types::poly_fee_bps_for_pair(&pair);
                poly_async.cache_fee_rate(&pair.poly_yes_token, fee_bps);
                poly_async.cache_fee_rate(&pair.poly_no_token, fee_bps);
                market.set_pair(Arc::new(pair));
                market.reset_books();
                updated += 1;
                continue;
            }
        }
        open_slots.push(idx);
    }

    let mut remaining: Vec<types::MarketPair> = by_ticker.into_values().collect();
    let fill_count = open_slots.len().min(remaining.len());
    let mut inserted = 0usize;
    let mut cleared = 0usize;

    for (slot, pair) in open_slots
        .iter()
        .take(fill_count)
        .copied()
        .zip(remaining.drain(..fill_count))
    {
        let fee_bps = crate::types::poly_fee_bps_for_pair(&pair);
        poly_async.cache_fee_rate(&pair.poly_yes_token, fee_bps);
        poly_async.cache_fee_rate(&pair.poly_no_token, fee_bps);
        state.markets[slot].set_pair(Arc::new(pair));
        state.markets[slot].reset_books();
        inserted += 1;
    }

    for slot in open_slots.iter().skip(fill_count) {
        state.markets[*slot].clear_pair();
        state.markets[*slot].reset_books();
        cleared += 1;
    }

    let dropped = remaining.len();
    state.rebuild_indexes();
    (updated, inserted, cleared, dropped)
}

async fn run_scheduled_discovery(
    state: Arc<GlobalState>,
    poly_async: Arc<SharedAsyncClient>,
    reload_version: Arc<AtomicU64>,
    enabled_leagues: Vec<String>,
) {
    loop {
        let now = Local::now();
        let next = next_force_discovery_time(now);
        let sleep = match (next - now).to_std() {
            Ok(dur) => dur,
            Err(_) => std::time::Duration::from_secs(60),
        };

        info!(
            "[DISCOVERY] Next forced refresh scheduled for {}",
            next.format("%Y-%m-%d %H:%M:%S %Z")
        );
        tokio::time::sleep(sleep).await;

        let kalshi_config = match KalshiConfig::from_env() {
            Ok(cfg) => cfg,
            Err(e) => {
                warn!("[DISCOVERY] Skipping forced refresh: {}", e);
                continue;
            }
        };
        let discovery =
            DiscoveryClient::new(KalshiApiClient::new(kalshi_config), TeamCache::load());
        let enabled_refs: Vec<&str> = enabled_leagues.iter().map(|s| s.as_str()).collect();

        info!("[DISCOVERY] Running forced refresh...");
        let result = discovery.discover_all_force(&enabled_refs).await;
        if !result.errors.is_empty() {
            for err in &result.errors {
                warn!("[DISCOVERY] Refresh warning: {}", err);
            }
        }
        let (updated, inserted, cleared, dropped) =
            apply_discovery_refresh(&state, &poly_async, result.pairs);
        info!(
            "[DISCOVERY] Refresh applied: updated={} inserted={} cleared={} dropped={}",
            updated, inserted, cleared, dropped
        );
        reload_version.fetch_add(1, Ordering::AcqRel);
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize logging (allow RUST_LOG to override; default to info)
    let log_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));

    // Log to stderr (journal) + file appender if logs/ dir exists
    let log_dir = std::path::Path::new("logs");
    if log_dir.is_dir() {
        use tracing_subscriber::layer::SubscriberExt;
        use tracing_subscriber::util::SubscriberInitExt;

        let file_appender = tracing_appender::rolling::daily(log_dir, "bot.log");
        let file_layer = tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(file_appender);
        let stderr_layer = tracing_subscriber::fmt::layer();

        tracing_subscriber::registry()
            .with(log_filter)
            .with(stderr_layer)
            .with(file_layer)
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(log_filter).init();
    }

    // A .env parse error must be fatal: dotenvy stops at the bad line and every
    // var below it silently falls back to code defaults (this once flipped a
    // shadow-mode config into a dry-run with no circuit-breaker overrides).
    match dotenvy::dotenv() {
        Ok(path) => info!("[ENV] loaded {}", path.display()),
        Err(e) if e.not_found() => {
            info!("[ENV] no .env file found; using process environment only")
        }
        Err(e) => {
            error!(
                "[ENV] FATAL: .env exists but failed to parse — refusing to run with a half-loaded config: {}",
                e
            );
            std::process::exit(1);
        }
    }

    // Single-writer guard: in shadow mode, hold an exclusive lock on the P&L
    // file for the whole process lifetime. A second instance exits here, at
    // boot, instead of interleaving rows into the same shadow files.
    let _shadow_writer_lock = if std::env::var("EXEC_SHADOW_MODE")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
    {
        let pnl_path = std::env::var("EXEC_SHADOW_PNL_FILE")
            .unwrap_or_else(|_| "shadow_pnl.jsonl".to_string());
        Some(execution::acquire_shadow_writer_lock(&pnl_path))
    } else {
        None
    };

    info!("🚀 Prediction Market Arbitrage System v2.0");
    info!(
        "   Profit threshold: <{:.1}¢ ({:.1}% minimum profit)",
        ARB_THRESHOLD * 100.0,
        (1.0 - ARB_THRESHOLD) * 100.0
    );
    let enabled_leagues = config::enabled_leagues();
    if enabled_leagues.is_empty() {
        info!("   Monitored leagues: ALL");
    } else {
        info!("   Monitored leagues: {:?}", enabled_leagues);
    }

    // Check for dry run mode
    let dry_run = std::env::var("DRY_RUN")
        .map(|v| v == "1" || v == "true")
        .unwrap_or(true);
    if dry_run {
        info!("   Mode: DRY RUN (set DRY_RUN=0 to execute)");
    } else {
        warn!("   Mode: LIVE EXECUTION");
    }

    // Load Kalshi credentials
    let kalshi_config = KalshiConfig::from_env()?;
    info!("[KALSHI] API key loaded");

    // Load Polymarket credentials
    let poly_private_key = std::env::var("POLY_PRIVATE_KEY").context("POLY_PRIVATE_KEY not set")?;
    let poly_funder =
        std::env::var("POLY_FUNDER").context("POLY_FUNDER not set (your wallet address)")?;

    // Create async Polymarket client and derive API credentials
    info!("[POLYMARKET] Creating async client and deriving API credentials...");
    let poly_async_client = PolymarketAsyncClient::new(
        POLY_CLOB_HOST,
        POLYGON_CHAIN_ID,
        &poly_private_key,
        &poly_funder,
    )?;
    let api_creds = poly_async_client.derive_api_key(0).await?;
    let prepared_creds = PreparedCreds::from_api_creds(&api_creds)?;
    let poly_user_fills = Some(Arc::new(PolyUserFillTracker::new()));

    if let Some(ref tracker) = poly_user_fills {
        let ws_creds = prepared_creds.clone();
        let ws_tracker = tracker.clone();
        tokio::spawn(async move {
            polymarket_user_ws::run_user_ws(ws_creds, ws_tracker).await;
        });
    }

    let mut poly_async =
        SharedAsyncClient::new(poly_async_client, prepared_creds, POLYGON_CHAIN_ID);
    if let Some(ref tracker) = poly_user_fills {
        poly_async.set_fill_tracker(tracker.clone());
    }
    let poly_async = Arc::new(poly_async);

    // Load neg_risk cache from Python script output
    match poly_async.load_cache(".clob_market_cache.json") {
        Ok(count) => info!("[POLYMARKET] Loaded {} neg_risk entries from cache", count),
        Err(e) => warn!("[POLYMARKET] Could not load neg_risk cache: {}", e),
    }

    info!("[POLYMARKET] Client ready for {}", &poly_funder[..10]);

    // Load team code mapping cache
    let team_cache = TeamCache::load();
    info!("📂 Loaded {} team code mappings", team_cache.len());

    // Create Kalshi API client
    let kalshi_api = Arc::new(KalshiApiClient::new(kalshi_config));

    // CHECK_BALANCE=1: authoritative venue balances via the bot's own CLOB/Kalshi
    // auth (the /balance-allowance endpoint the front-end reads), then exit. Placed
    // before discovery/WS so it does no market work and places no orders.
    if std::env::var("CHECK_BALANCE").ok().as_deref() == Some("1") {
        println!("=== CHECK_BALANCE ===");
        match poly_async.get_collateral_balance_cents().await {
            Ok(c) => println!(
                "POLY_FREE_COLLATERAL_CENTS={} (${:.2})",
                c,
                c as f64 / 100.0
            ),
            Err(e) => println!("POLY_BALANCE_ERR={}", e),
        }
        match kalshi_api.get_balance_cents().await {
            Ok(c) => println!("KALSHI_FREE_BALANCE_CENTS={} (${:.2})", c, c as f64 / 100.0),
            Err(e) => println!("KALSHI_BALANCE_ERR={}", e),
        }
        std::process::exit(0);
    }

    // Run discovery (with caching support)
    let force_discovery = std::env::var("FORCE_DISCOVERY")
        .map(|v| v == "1" || v == "true")
        .unwrap_or(false);

    info!(
        "🔍 Market discovery{}...",
        if force_discovery {
            " (forced refresh)"
        } else {
            ""
        }
    );

    let discovery =
        DiscoveryClient::new(KalshiApiClient::new(KalshiConfig::from_env()?), team_cache);

    let enabled_league_refs: Vec<&str> = enabled_leagues.iter().map(|s| s.as_str()).collect();
    let result = if force_discovery {
        discovery.discover_all_force(&enabled_league_refs).await
    } else {
        discovery.discover_all(&enabled_league_refs).await
    };

    info!("📊 Market discovery complete:");
    info!("   - Matched market pairs: {}", result.pairs.len());

    if !result.errors.is_empty() {
        for err in &result.errors {
            warn!("   ⚠️ {}", err);
        }
    }

    if result.pairs.is_empty() {
        error!("No market pairs found!");
        return Ok(());
    }

    // Display discovered market pairs
    info!("📋 Discovered market pairs:");
    for pair in &result.pairs {
        info!(
            "   ✅ {} | {} | Kalshi: {}",
            pair.description, pair.market_type, pair.kalshi_market_ticker
        );
    }

    // Build global state
    let mut coin_assignments: Vec<(&'static discovery::CoinConfig, u16, usize)> = Vec::new();
    let state = Arc::new({
        let mut s = GlobalState::new();
        for pair in result.pairs {
            let fee_bps = crate::types::poly_fee_bps_for_pair(&pair);
            poly_async.cache_fee_rate(&pair.poly_yes_token, fee_bps);
            poly_async.cache_fee_rate(&pair.poly_no_token, fee_bps);
            s.add_pair(pair);
        }
        // Reserve a hot-swap slot for every enabled coin (discovered or not) so a
        // boot in the window-boundary dead zone still recovers.
        coin_assignments = assign_coin_slots(&mut s, &enabled_leagues);
        info!(
            "📡 Global state initialized: tracking {} markets ({} coin hot-swap slots)",
            s.market_count(),
            coin_assignments.len()
        );
        s
    });

    // === TEST TRADE MODE ===
    // Purpose: place a tiny hedged test trade (1 contract) on both platforms.
    //
    // Required:
    //   TEST_TRADE=1
    //   TEST_TRADE_TICKER=<Kalshi market ticker, e.g. KXNBAGAME-26JAN07CHIDET-CHI>
    //
    // Optional:
    //   TEST_TRADE_KALSHI_SIDE=yes|no   (default: yes)
    //   TEST_TRADE_CONTRACTS=1         (default: 1)
    //   TEST_TRADE_WAIT_SECS=10        (default: 10)
    //
    // Behavior:
    //   - Buys 1 contract on Kalshi on the chosen side (YES or NO)
    //   - Buys 1 share on Polymarket on the opposite side (so you're hedged)
    //   - Uses current best ask prices from the live orderbooks
    //   - Exits after placing the orders
    let test_trade = std::env::var("TEST_TRADE")
        .map(|v| v == "1" || v == "true")
        .unwrap_or(false);
    let test_trade_ticker = std::env::var("TEST_TRADE_TICKER").ok();

    if test_trade {
        let ticker = test_trade_ticker.context("TEST_TRADE=1 but TEST_TRADE_TICKER is not set")?;
        let kalshi_side =
            std::env::var("TEST_TRADE_KALSHI_SIDE").unwrap_or_else(|_| "yes".to_string());
        let contracts: i64 = std::env::var("TEST_TRADE_CONTRACTS")
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(1);
        let wait_secs: u64 = std::env::var("TEST_TRADE_WAIT_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(10);

        // IMPORTANT: run websockets with threshold=0 to avoid the normal arb detector
        // spamming execution requests while you're test-trading.
        let (dummy_tx, _dummy_rx) = create_execution_channel();

        // Fill tracker active in test mode: a taker IOC fill also emits on the
        // authenticated fill channel, so a cheap test trade verifies the
        // channel's live message format and latency without resting anything.
        let test_fill_tracker = Some(Arc::new(kalshi::KalshiFillTracker::new()));

        // Start WS feeds (needed to populate orderbooks so we can choose a sane limit price)
        let kalshi_ws_config = KalshiConfig::from_env()?;
        let kalshi_state = state.clone();
        let kalshi_tx = dummy_tx.clone();
        let kalshi_test_tracker = test_fill_tracker.clone();
        tokio::spawn(async move {
            let mut backoff = ws_initial_backoff_secs();
            loop {
                let start = std::time::Instant::now();
                let result = kalshi::run_ws(
                    &kalshi_ws_config,
                    kalshi_state.clone(),
                    kalshi_tx.clone(),
                    0,
                    None,
                    kalshi_test_tracker.clone(),
                    None,
                )
                .await;
                let connected_for = start.elapsed();
                if let Err(e) = result {
                    let sleep_secs = backoff + ws_reconnect_jitter_secs();
                    error!(
                        "[KALSHI] WebSocket disconnected (test mode): {} - reconnecting in {}s...",
                        e, sleep_secs
                    );
                    tokio::time::sleep(std::time::Duration::from_secs(sleep_secs)).await;
                } else {
                    tokio::time::sleep(std::time::Duration::from_secs(
                        backoff + ws_reconnect_jitter_secs(),
                    ))
                    .await;
                }
                backoff = ws_next_backoff_secs(backoff, connected_for);
            }
        });

        let poly_state = state.clone();
        let poly_tx = dummy_tx.clone();
        tokio::spawn(async move {
            let mut backoff = ws_initial_backoff_secs();
            loop {
                let start = std::time::Instant::now();
                let result = polymarket::run_ws(poly_state.clone(), poly_tx.clone(), 0, None).await;
                let connected_for = start.elapsed();
                if let Err(e) = result {
                    let sleep_secs = backoff + ws_reconnect_jitter_secs();
                    error!(
                        "[POLYMARKET] WebSocket disconnected (test mode): {} - reconnecting in {}s...",
                        e,
                        sleep_secs
                    );
                    tokio::time::sleep(std::time::Duration::from_secs(sleep_secs)).await;
                } else {
                    tokio::time::sleep(std::time::Duration::from_secs(
                        backoff + ws_reconnect_jitter_secs(),
                    ))
                    .await;
                }
                backoff = ws_next_backoff_secs(backoff, connected_for);
            }
        });

        // Run the test trade and exit.
        run_test_trade(
            kalshi_api.clone(),
            poly_async.clone(),
            state.clone(),
            &ticker,
            &kalshi_side,
            contracts,
            wait_secs,
            test_fill_tracker,
        )
        .await?;

        return Ok(());
    }

    let ws_reload_version = Arc::new(AtomicU64::new(0));
    // One hot-swap task per discovered 15m coin market (btc/eth/sol/xrp/doge).
    for (coin, market_id, router_slot) in coin_assignments {
        let coin_discovery = DiscoveryClient::new(
            KalshiApiClient::new(KalshiConfig::from_env()?),
            TeamCache::load(),
        );
        let coin_state = state.clone();
        let coin_poly = poly_async.clone();
        let coin_reload = ws_reload_version.clone();
        info!(
            "[{}] 15m hot swap active (market_id={}, slot={})",
            coin.league.to_uppercase(),
            market_id,
            router_slot
        );
        tokio::spawn(async move {
            run_coin_hot_swap(
                coin_state,
                coin_discovery,
                coin_poly,
                coin_reload,
                coin,
                market_id,
                router_slot,
            )
            .await;
        });
    }

    let discovery_state = state.clone();
    let discovery_poly = poly_async.clone();
    let discovery_reload = ws_reload_version.clone();
    let discovery_leagues = enabled_leagues.clone();
    tokio::spawn(async move {
        run_scheduled_discovery(
            discovery_state,
            discovery_poly,
            discovery_reload,
            discovery_leagues,
        )
        .await;
    });

    // Account-level Kalshi fill events (maker-leg hedging trigger). Created
    // unconditionally: the WS fill subscription is cheap and the tracker is
    // the ground-truth fast path for any order's fills.
    let kalshi_fill_tracker = Some(Arc::new(kalshi::KalshiFillTracker::new()));

    // Initialize execution infrastructure
    let (exec_tx, exec_rx) = create_execution_channel();
    let circuit_breaker = Arc::new(CircuitBreaker::new(CircuitBreakerConfig::from_env()));

    let position_tracker = Arc::new(RwLock::new(PositionTracker::new()));
    let (position_channel, position_rx) = create_position_channel();

    tokio::spawn(position_writer_loop(position_rx, position_tracker));

    let threshold_cents: PriceCents = ((ARB_THRESHOLD * 100.0).round() as u16).max(1);
    info!("   Execution threshold: {} cents", threshold_cents);

    // Maker-leg engine (DESIGN-MAKER-V1.md). Constructed whenever enabled;
    // ghost vs live is decided inside (EXEC_MAKER_SHADOW and DRY_RUN both
    // force ghost — two switches must be thrown before real money moves).
    let maker_cfg = maker::MakerConfig::from_env();
    // Public trade prints feed the ghost-fill simulation; only needed when
    // maker mode is on (subscribing costs a little WS traffic otherwise).
    let kalshi_trade_feed = if maker_cfg.enabled {
        Some(Arc::new(kalshi::KalshiTradeFeed::new()))
    } else {
        None
    };
    let maker_engine = if maker_cfg.enabled {
        let engine = Arc::new(maker::MakerEngine::new(
            maker_cfg.clone(),
            kalshi_api.clone(),
            poly_async.clone(),
            state.clone(),
            circuit_breaker.clone(),
            kalshi_fill_tracker
                .clone()
                .expect("fill tracker exists when maker mode is on"),
            kalshi_trade_feed.clone(),
            dry_run,
        ));
        info!(
            "[MAKER] engine enabled: leagues={:?} live={} ttl={}s",
            maker_cfg.leagues,
            engine.live(),
            maker_cfg.ttl_secs
        );
        if engine.live() {
            engine.startup_reconcile().await;
            // Breaker trips exit the process; make them cancel live rests first.
            let hook_engine = engine.clone();
            circuit_breaker.set_pre_exit_hook(std::sync::Arc::new(move || {
                let e = hook_engine.clone();
                Box::pin(async move { e.emergency_cancel_all().await })
            }));
            // Advisory position reconciliation (alerts only, never auto-acts).
            tokio::spawn(engine.clone().run_reconcile_loop());
        }
        Some(engine)
    } else {
        None
    };

    let engine = Arc::new(ExecutionEngine::new(
        kalshi_api.clone(),
        poly_async.clone(),
        state.clone(),
        circuit_breaker.clone(),
        position_channel,
        poly_user_fills.clone(),
        dry_run,
        maker_engine,
    ));

    // Fetch balances/allowances once before execution starts. Live mode fails closed
    // on unknown balances; shadow paper mode can also require this preflight so the
    // simulated account rejects trades that a funded account would reject.
    engine.refresh_balances().await;

    // Balance gate: fetch free balances now and keep them fresh so sizing never
    // commits cash a venue doesn't actually have (EXEC_BALANCE_REFRESH_SECS, default 30).
    {
        let engine = engine.clone();
        tokio::spawn(async move {
            let secs: u64 = std::env::var("EXEC_BALANCE_REFRESH_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(30)
                .max(5);
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(secs));
            loop {
                interval.tick().await;
                engine.refresh_balances().await;
            }
        });
    }

    // Keep reference to analytics for periodic saving and shutdown
    let analytics = engine.analytics().clone();
    let analytics_for_save = analytics.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(60));
        loop {
            interval.tick().await;
            analytics_for_save.save();
        }
    });
    let ui_state = state.clone();
    let ui_analytics = analytics.clone();
    let ui_poly = poly_async.clone();
    tokio::spawn(async move {
        ui::run_ui_server(ui_state, ui_analytics, ui_poly).await;
    });

    let exec_handle = tokio::spawn(run_execution_loop(exec_rx, engine, None));

    // === TEST MODE: Synthetic arbitrage injection ===
    // TEST_ARB=1 to enable, TEST_ARB_TYPE=poly_yes_kalshi_no|kalshi_yes_poly_no|poly_only|kalshi_only
    let test_arb = std::env::var("TEST_ARB")
        .map(|v| v == "1" || v == "true")
        .unwrap_or(false);
    if test_arb {
        let test_state = state.clone();
        let test_exec_tx = exec_tx.clone();
        let test_dry_run = dry_run;

        // Parse arb type from environment (default: poly_yes_kalshi_no)
        let arb_type_str =
            std::env::var("TEST_ARB_TYPE").unwrap_or_else(|_| "poly_yes_kalshi_no".to_string());

        tokio::spawn(async move {
            use types::{ArbType, FastExecutionRequest};

            // Wait for WebSocket connections to establish and populate orderbooks
            info!("[TEST] Injecting synthetic arbitrage opportunity in 10 seconds...");
            tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;

            // Parse arb type
            let arb_type = match arb_type_str.to_lowercase().as_str() {
                "poly_yes_kalshi_no" | "pykn" | "0" => ArbType::PolyYesKalshiNo,
                "kalshi_yes_poly_no" | "kypn" | "1" => ArbType::KalshiYesPolyNo,
                "poly_only" | "poly" | "2" => ArbType::PolyOnly,
                "kalshi_only" | "kalshi" | "3" => ArbType::KalshiOnly,
                _ => {
                    warn!(
                        "[TEST] Unknown TEST_ARB_TYPE='{}', defaulting to PolyYesKalshiNo",
                        arb_type_str
                    );
                    warn!("[TEST] Valid values: poly_yes_kalshi_no, kalshi_yes_poly_no, poly_only, kalshi_only");
                    ArbType::PolyYesKalshiNo
                }
            };

            // Set prices based on arb type for realistic test scenarios
            let (yes_price, no_price, description) = match arb_type {
                ArbType::PolyYesKalshiNo => {
                    (40, 50, "P_yes=40¢ + K_no=50¢ + fee≈2¢ = 92¢ → 8¢ profit")
                }
                ArbType::KalshiYesPolyNo => {
                    (40, 50, "K_yes=40¢ + P_no=50¢ + fee≈2¢ = 92¢ → 8¢ profit")
                }
                ArbType::PolyOnly => (
                    48,
                    50,
                    "P_yes=48¢ + P_no=50¢ + fee=0¢ = 98¢ → 2¢ profit (NO FEES!)",
                ),
                ArbType::KalshiOnly => (
                    44,
                    44,
                    "K_yes=44¢ + K_no=44¢ + fee≈4¢ = 92¢ → 8¢ profit (DOUBLE FEES)",
                ),
            };

            // Find first market with valid state
            let market_count = test_state.market_count();
            for market_id in 0..market_count {
                if let Some(market) = test_state.get_by_id(market_id as u16) {
                    if let Some(pair) = market.pair() {
                        let poly_fee_bps = crate::types::poly_fee_bps_for_pair(&pair);
                        // SIZE: 1000 cents = 10 contracts (Poly $1 min requires ~3 contracts at 40¢)
                        let fake_req = FastExecutionRequest {
                            market_id: market_id as u16,
                            yes_price,
                            no_price,
                            yes_size: 1000, // 1000¢ = 10 contracts
                            no_size: 1000,  // 1000¢ = 10 contracts
                            arb_type,
                            poly_fee_bps,
                            detected_ns: 0,
                            detected_at_ms: crate::types::unix_time_ms(),
                        };

                        warn!(
                            "[TEST] 🧪 Injecting synthetic {:?} arbitrage for: {}",
                            arb_type, pair.description
                        );
                        warn!("[TEST]    Scenario: {}", description);
                        warn!("[TEST]    Position size capped to 10 contracts for safety");
                        warn!("[TEST]    Execution mode: DRY_RUN={}", test_dry_run);

                        if let Err(e) = test_exec_tx.send(fake_req).await {
                            error!("[TEST] Failed to send fake arb: {}", e);
                        }
                        break;
                    }
                }
            }
        });
    }

    // Initialize Kalshi WebSocket connection (config reused on reconnects)
    let kalshi_state = state.clone();
    let kalshi_exec_tx = exec_tx.clone();
    let kalshi_threshold = threshold_cents;
    let kalshi_ws_config = KalshiConfig::from_env()?;
    let kalshi_reload = ws_reload_version.clone();
    let kalshi_handle = tokio::spawn(async move {
        let mut backoff = ws_initial_backoff_secs();
        loop {
            let start = std::time::Instant::now();
            let reload = Some(WsReload::new(kalshi_reload.clone()));
            let result = kalshi::run_ws(
                &kalshi_ws_config,
                kalshi_state.clone(),
                kalshi_exec_tx.clone(),
                kalshi_threshold,
                reload,
                kalshi_fill_tracker.clone(),
                kalshi_trade_feed.clone(),
            )
            .await;
            let connected_for = start.elapsed();
            if let Err(e) = result {
                let sleep_secs = backoff + ws_reconnect_jitter_secs();
                error!(
                    "[KALSHI] WebSocket disconnected: {} - reconnecting in {}s...",
                    e, sleep_secs
                );
                tokio::time::sleep(std::time::Duration::from_secs(sleep_secs)).await;
            } else {
                tokio::time::sleep(std::time::Duration::from_secs(
                    backoff + ws_reconnect_jitter_secs(),
                ))
                .await;
            }
            backoff = ws_next_backoff_secs(backoff, connected_for);
        }
    });

    // Initialize Polymarket WebSocket connection
    let poly_state = state.clone();
    let poly_exec_tx = exec_tx.clone();
    let poly_threshold = threshold_cents;
    let poly_reload = ws_reload_version.clone();
    let poly_handle = tokio::spawn(async move {
        let mut backoff = ws_initial_backoff_secs();
        loop {
            let start = std::time::Instant::now();
            let reload = Some(WsReload::new(poly_reload.clone()));
            let result = polymarket::run_ws(
                poly_state.clone(),
                poly_exec_tx.clone(),
                poly_threshold,
                reload,
            )
            .await;
            let connected_for = start.elapsed();
            if let Err(e) = result {
                let sleep_secs = backoff + ws_reconnect_jitter_secs();
                error!(
                    "[POLYMARKET] WebSocket disconnected: {} - reconnecting in {}s...",
                    e, sleep_secs
                );
                tokio::time::sleep(std::time::Duration::from_secs(sleep_secs)).await;
            } else {
                tokio::time::sleep(std::time::Duration::from_secs(
                    backoff + ws_reconnect_jitter_secs(),
                ))
                .await;
            }
            backoff = ws_next_backoff_secs(backoff, connected_for);
        }
    });

    // System health monitoring and arbitrage diagnostics
    let heartbeat_enabled = std::env::var("ENABLE_HEARTBEAT")
        .map(|v| v == "1" || v == "true")
        .unwrap_or(false);
    let best_opp_enabled = std::env::var("ENABLE_BEST_OPP_LOG")
        .map(|v| v == "1" || v == "true")
        .unwrap_or(false);

    // Heartbeat task - shows system health stats
    let heartbeat_handle = if heartbeat_enabled || best_opp_enabled {
        let heartbeat_state = state.clone();
        let heartbeat_threshold = threshold_cents;
        tokio::spawn(async move {
            use crate::types::{kalshi_fee_cents, poly_fee_cents};

            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(10));

            // Avoid spamming the same "Best opportunity" log when nothing materially changes
            let best_log_min_secs: u64 = std::env::var("BEST_OPP_LOG_MIN_SECS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(10);
            let best_log_min_interval = tokio::time::Duration::from_secs(best_log_min_secs);
            let mut last_best_sig: Option<String> = None;
            let mut last_best_logged_at = std::time::Instant::now() - best_log_min_interval;

            loop {
                interval.tick().await;

                let market_count = heartbeat_state.market_count();
                let mut with_kalshi = 0;
                let mut with_poly = 0;
                let mut with_both = 0;

                // Track best executable edge (profit/contract): sell Kalshi at bid, buy Polymarket at ask
                let mut best: Option<(i16, usize, bool, u16, u16, u16, u16, u16, u16, u16, u16)> =
                    None;
                // (edge, index, is_yes_leg, p_yes, p_no, k_yes_bid, k_no_bid, k_fee_yes, k_fee_no, p_fee_yes, p_fee_no)

                for (idx, market) in heartbeat_state
                    .markets
                    .iter()
                    .take(market_count)
                    .enumerate()
                {
                    let (k_yes, k_no, _, _) = market.kalshi.load();
                    let (p_yes, p_no, _, _) = market.poly.load();

                    if k_yes > 0 || k_no > 0 {
                        with_kalshi += 1;
                    }
                    if p_yes > 0 || p_no > 0 {
                        with_poly += 1;
                    }

                    let has_k = k_yes > 0 && k_no > 0;
                    let has_p = p_yes > 0 && p_no > 0;
                    if !(has_k && has_p) {
                        continue;
                    }
                    with_both += 1;

                    // Only calculate best opportunity if it's enabled
                    if best_opp_enabled {
                        let (k_yes_bid, k_no_bid) = market.kalshi.load_bids();
                        if k_yes_bid == 0 || k_no_bid == 0 {
                            continue;
                        }

                        let fee_yes = kalshi_fee_cents(k_yes_bid);
                        let poly_fee_bps = market
                            .pair()
                            .map(|p| crate::types::poly_fee_bps_for_pair(&p))
                            .unwrap_or(0);
                        let poly_fee_yes = poly_fee_cents(p_yes, poly_fee_bps);
                        let edge_yes: i16 =
                            k_yes_bid as i16 - p_yes as i16 - fee_yes as i16 - poly_fee_yes as i16;

                        let fee_no = kalshi_fee_cents(k_no_bid);
                        let poly_fee_no = poly_fee_cents(p_no, poly_fee_bps);
                        let edge_no: i16 =
                            k_no_bid as i16 - p_no as i16 - fee_no as i16 - poly_fee_no as i16;

                        let (edge, is_yes_leg) = if edge_yes >= edge_no {
                            (edge_yes, true)
                        } else {
                            (edge_no, false)
                        };

                        match best {
                            None => {
                                best = Some((
                                    edge,
                                    idx,
                                    is_yes_leg,
                                    p_yes,
                                    p_no,
                                    k_yes_bid,
                                    k_no_bid,
                                    fee_yes,
                                    fee_no,
                                    poly_fee_yes,
                                    poly_fee_no,
                                ))
                            }
                            Some((best_edge, ..)) if edge > best_edge => {
                                best = Some((
                                    edge,
                                    idx,
                                    is_yes_leg,
                                    p_yes,
                                    p_no,
                                    k_yes_bid,
                                    k_no_bid,
                                    fee_yes,
                                    fee_no,
                                    poly_fee_yes,
                                    poly_fee_no,
                                ))
                            }
                            _ => {}
                        }
                    }
                }

                // Only log heartbeat if enabled
                if heartbeat_enabled {
                    info!(
                        "💓 System heartbeat | Markets: {} total, {} with Kalshi prices, {} with Polymarket prices, {} with both | threshold={}¢",
                        market_count, with_kalshi, with_poly, with_both, heartbeat_threshold
                    );

                    if with_both == 0 {
                        warn!(
                            "   ⚠️  No markets with both Kalshi and Polymarket prices - verify WebSocket connections"
                        );
                    }
                }

                // Only log best opportunity if enabled
                if best_opp_enabled {
                    if let Some((
                        best_edge,
                        best_idx,
                        is_yes_leg,
                        p_yes,
                        p_no,
                        k_yes_bid,
                        k_no_bid,
                        fee_yes,
                        fee_no,
                        poly_fee_yes,
                        poly_fee_no,
                    )) = best
                    {
                        let desc = heartbeat_state
                            .markets
                            .get(best_idx)
                            .and_then(|m| m.pair())
                            .map(|p| p.description.to_string())
                            .unwrap_or_else(|| "Unknown".to_string());

                        let _edge_yes: i16 =
                            k_yes_bid as i16 - p_yes as i16 - fee_yes as i16 - poly_fee_yes as i16;
                        let _edge_no: i16 =
                            k_no_bid as i16 - p_no as i16 - fee_no as i16 - poly_fee_no as i16;

                        // Use best leg (YES or NO) - whichever has better edge
                        let (kalshi_price, poly_price, kalshi_fee, poly_fee, profit_cents) =
                            if is_yes_leg {
                                // YES leg: selling Kalshi YES = buying Kalshi NO at complement price
                                let kalshi_no_price = 100 - k_yes_bid;
                                let total_cost = p_yes + kalshi_no_price + fee_yes + poly_fee_yes;
                                let profit = 100 - total_cost as i16;
                                (kalshi_no_price, p_yes, fee_yes, poly_fee_yes, profit)
                            } else {
                                // NO leg: selling Kalshi NO = buying Kalshi YES at complement price
                                let kalshi_yes_price = 100 - k_no_bid;
                                let total_cost = p_no + kalshi_yes_price + fee_no + poly_fee_no;
                                let profit = 100 - total_cost as i16;
                                (kalshi_yes_price, p_no, fee_no, poly_fee_no, profit)
                            };

                        let sig = format!(
                            "{}|{}|{}|{}|{}",
                            best_idx,
                            best_edge,
                            p_yes,
                            p_no,
                            if is_yes_leg { "YES" } else { "NO" }
                        );
                        let now = std::time::Instant::now();
                        let unchanged = last_best_sig.as_deref() == Some(&sig);

                        if !unchanged
                            || now.duration_since(last_best_logged_at) >= best_log_min_interval
                        {
                            last_best_sig = Some(sig);
                            last_best_logged_at = now;
                            info!(
                                "📊 Best opportunity: {} | K={}¢ P={}¢ k_fee={}¢ p_fee={}¢ profit={:+}¢",
                                desc, kalshi_price, poly_price, kalshi_fee, poly_fee, profit_cents
                            );
                        }
                    }
                }
            }
        })
    } else {
        info!("   Heartbeat and Best Opp Log both disabled");
        tokio::spawn(async {})
    };

    // Main event loop - run until termination
    info!("✅ All systems operational - entering main event loop");

    // Set up ctrl+c handler to save analytics before exit
    let analytics_shutdown = analytics.clone();
    tokio::spawn(async move {
        if let Ok(()) = tokio::signal::ctrl_c().await {
            info!("[SHUTDOWN] Saving preflight analytics...");
            analytics_shutdown.save();
            analytics_shutdown.print_analysis();
            info!("[SHUTDOWN] Analytics saved. Exiting.");
            std::process::exit(0);
        }
    });

    let _ = tokio::join!(kalshi_handle, poly_handle, heartbeat_handle, exec_handle);

    // Final save on normal exit
    analytics.save();
    analytics.print_analysis();

    Ok(())
}

/// Place a tiny hedged test trade:
/// - Buy YES or NO on Kalshi (IOC limit at current ask)
/// - Buy the opposite side on Polymarket (FOK at current ask)
///
/// This is meant purely to validate that trading plumbing works on both platforms.
async fn run_test_trade(
    kalshi_api: Arc<KalshiApiClient>,
    poly: Arc<SharedAsyncClient>,
    state: Arc<GlobalState>,
    kalshi_market_ticker: &str,
    kalshi_side: &str,
    contracts: i64,
    wait_secs: u64,
    fill_tracker: Option<Arc<kalshi::KalshiFillTracker>>,
) -> Result<()> {
    use tokio::time::{Duration, Instant};

    let kalshi_side = kalshi_side.to_lowercase();
    if kalshi_side != "yes" && kalshi_side != "no" {
        anyhow::bail!(
            "TEST_TRADE_KALSHI_SIDE must be 'yes' or 'no' (got '{}')",
            kalshi_side
        );
    }

    let market_id = state
        .id_by_kalshi_hash(fxhash_str(kalshi_market_ticker))
        .with_context(|| format!("Unknown Kalshi market ticker: {}", kalshi_market_ticker))?;

    let market = state
        .get_by_id(market_id)
        .context("Market id not found in state")?;

    let pair = market.pair().context("Market has no pair metadata")?;
    info!(
        "[TEST_TRADE] Using market_id={} | {}",
        market_id, pair.description
    );
    info!("[TEST_TRADE] Kalshi ticker: {}", pair.kalshi_market_ticker);
    info!("[TEST_TRADE] Poly yes token: {}", pair.poly_yes_token);
    info!("[TEST_TRADE] Poly no  token: {}", pair.poly_no_token);

    // Wait for BOTH platforms to have prices for this market.
    let deadline = Instant::now() + Duration::from_secs(wait_secs);
    loop {
        let (k_yes, k_no, _, _) = market.kalshi.load();
        let (p_yes, p_no, _, _) = market.poly.load();

        let have_k = k_yes > 0 && k_no > 0;
        let have_p = p_yes > 0 && p_no > 0;

        if have_k && have_p {
            break;
        }

        if Instant::now() >= deadline {
            anyhow::bail!(
                "Timed out waiting for prices (Kalshi yes/no={}¢/{}¢, Poly yes/no={}¢/{}¢)",
                k_yes,
                k_no,
                p_yes,
                p_no
            );
        }

        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let (k_yes, k_no, _, _) = market.kalshi.load();
    let (p_yes, p_no, _, _) = market.poly.load();

    // Determine which side to buy on Polymarket (opposite of Kalshi side).
    let (kalshi_price_cents, poly_token, poly_price_cents) = if kalshi_side == "yes" {
        (k_yes as i64, &*pair.poly_no_token, p_no)
    } else {
        (k_no as i64, &*pair.poly_yes_token, p_yes)
    };

    // Clamp prices to sane bounds.
    let kalshi_price_cents = kalshi_price_cents.clamp(1, 99);
    let poly_price = (poly_price_cents.max(1) as f64) / 100.0;

    info!(
        "[TEST_TRADE] Prices: Kalshi yes/no={}¢/{}¢ | Poly yes/no={}¢/{}¢",
        k_yes, k_no, p_yes, p_no
    );
    // Polymarket enforces a $1.00 minimum notional for marketable BUYs.
    // For test trades we want to keep the *size* fixed to TEST_TRADE_CONTRACTS.
    // If the observed top price would violate min-notional, raise the *limit price*
    // just enough to satisfy the constraint (capped to $0.99), rather than bumping size.
    let poly_size = contracts as f64;
    let min_price_needed = 1.0f64 / poly_size;
    let poly_price = poly_price.max(min_price_needed).min(0.99);

    info!(
        "[TEST_TRADE] Placing: Kalshi BUY {} @{}¢ x{}  AND  Poly BUY {} @${:.2} x{}",
        kalshi_side,
        kalshi_price_cents,
        contracts,
        if kalshi_side == "yes" { "NO" } else { "YES" },
        poly_price,
        contracts
    );

    // 1) Kalshi IOC buy
    let k_resp = kalshi_api
        .buy_ioc(
            kalshi_market_ticker,
            &kalshi_side,
            kalshi_price_cents,
            contracts,
        )
        .await
        .context("Kalshi buy_ioc failed")?;

    info!(
        "[TEST_TRADE] Kalshi order: id={} status={} filled={}",
        k_resp.order.order_id,
        k_resp.order.status,
        k_resp.order.filled_count()
    );

    // === FILL-CHANNEL VERIFICATION ===
    // A taker fill also emits on the authenticated fill WS channel. Compare
    // what the channel reports (and how fast) against the REST response —
    // this is the maker engine's hedge trigger, so format+latency matter.
    if let Some(tracker) = &fill_tracker {
        let placed_ms = crate::types::unix_time_ms();
        let rest_filled = k_resp.order.filled_count();
        match tracker
            .wait_for_fill(&k_resp.order.order_id, 0, Duration::from_secs(5))
            .await
        {
            Some(ws_state) => {
                let latency_ms = ws_state.last_fill_ms.saturating_sub(placed_ms);
                let agree = ws_state.filled == rest_filled;
                info!(
                    "[TEST_TRADE] ✅ FILL CHANNEL: ws_filled={} cost={}¢ latency≈{}ms after REST ack | REST filled={} | {}",
                    ws_state.filled,
                    ws_state.cost_cents,
                    latency_ms,
                    rest_filled,
                    if agree { "WS/REST AGREE" } else { "⚠️ WS/REST DISAGREE — investigate before maker pings" }
                );
            }
            None => {
                if rest_filled > 0 {
                    warn!(
                        "[TEST_TRADE] ⚠️ FILL CHANNEL SILENT: REST reports {} filled but no WS fill event within 5s — maker engine would rely on REST polling (750ms). Check channel name/format before maker pings.",
                        rest_filled
                    );
                } else {
                    info!("[TEST_TRADE] No Kalshi fill (order didn't execute) — fill channel untested, retry with a marketable price");
                }
            }
        }
    }

    // 2) Polymarket FOK buy (exact contracts; never bump size)
    let p_fill = poly
        .buy_fok_exact(poly_token, poly_price, poly_size)
        .await
        .context("Polymarket buy_fok failed")?;

    info!(
        "[TEST_TRADE] Polymarket order: id={} filled={:.2} cost=${:.4}",
        p_fill.order_id, p_fill.filled_size, p_fill.fill_cost
    );

    // Check if we should close positions
    let close_positions = std::env::var("TEST_TRADE_CLOSE_POSITIONS")
        .map(|v| v == "1" || v.to_lowercase() == "true")
        .unwrap_or(false);

    if close_positions {
        let kalshi_filled = k_resp.order.filled_count();
        let poly_filled = p_fill.filled_size;

        if kalshi_filled > 0 || poly_filled > 0.0 {
            info!(
                "[TEST_TRADE] Waiting {}s before closing positions...",
                wait_secs
            );
            tokio::time::sleep(Duration::from_secs(wait_secs)).await;

            // Close Kalshi position (sell what we bought)
            if kalshi_filled > 0 {
                info!(
                    "[TEST_TRADE] Closing Kalshi: SELL {} @1¢ x{}",
                    kalshi_side, kalshi_filled
                );
                match kalshi_api
                    .sell_ioc(kalshi_market_ticker, &kalshi_side, 1, kalshi_filled)
                    .await
                {
                    Ok(resp) => {
                        info!(
                            "[TEST_TRADE] Kalshi close: id={} status={} filled={}",
                            resp.order.order_id,
                            resp.order.status,
                            resp.order.filled_count()
                        );
                    }
                    Err(e) => {
                        warn!("[TEST_TRADE] Kalshi close failed: {}", e);
                    }
                }
            }

            // Close Poly position (sell what we bought)
            if poly_filled > 0.01 {
                // Fetch current bid for the token we bought
                let current_bid = poly.get_best_bid_price(poly_token).await.unwrap_or(0.01);
                let sell_price = current_bid.max(0.01);

                info!(
                    "[TEST_TRADE] Closing Poly: SELL @${:.2} x{:.2}",
                    sell_price, poly_filled
                );
                match poly.sell_fok(poly_token, sell_price, poly_filled).await {
                    Ok(fill) => {
                        info!(
                            "[TEST_TRADE] Poly close: id={} filled={:.2} revenue=${:.4}",
                            fill.order_id, fill.filled_size, fill.fill_cost
                        );
                    }
                    Err(e) => {
                        warn!("[TEST_TRADE] Poly close failed: {}", e);
                    }
                }
            }

            info!("[TEST_TRADE] ✅ Positions closed.");
        }
    }

    info!("[TEST_TRADE] ✅ Test trade complete.");
    Ok(())
}
