//! High-performance order execution engine for arbitrage opportunities.
//!
//! This module handles concurrent order execution across both platforms,
//! position reconciliation, and automatic exposure management.

use anyhow::{anyhow, Result};
use chrono::Timelike;
use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, Mutex};
use tracing::{debug, error, info, warn};

use crate::circuit_breaker::CircuitBreaker;
use crate::kalshi::KalshiApiClient;
use crate::polymarket_clob::SharedAsyncClient;
use crate::polymarket_user_ws::PolyUserFillTracker;
use crate::position_tracker::{FillRecord, PositionChannel};
use crate::preflight_analytics::{OrderbookSnapshot, PreflightRecord, TradeOutcome};
use crate::types::{
    cents_to_price, ArbType, DepthMetrics, FastExecutionRequest, GlobalState, MarketPair,
};

use reqwest::Client;
use serde_json::json;

// =============================================================================
// MARKET FAILURE TRACKER (auto-blacklist)
// =============================================================================

/// Tracks consecutive execution failures per market for adaptive cooldowns.
struct MarketFailureEntry {
    consecutive_failures: u32,
    last_failure: Instant,
    blacklisted_until: Option<Instant>,
}

struct MarketFailureTracker {
    entries: HashMap<u16, MarketFailureEntry>,
}

impl MarketFailureTracker {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
        }
    }

    /// Record a failure for a market. Returns the new cooldown duration.
    fn record_failure(&mut self, market_id: u16) -> Duration {
        let now = Instant::now();
        let entry = self.entries.entry(market_id).or_insert(MarketFailureEntry {
            consecutive_failures: 0,
            last_failure: now,
            blacklisted_until: None,
        });

        entry.consecutive_failures += 1;
        entry.last_failure = now;

        // Escalating cooldowns: 5 failures=5min, 10=1hr, 20=session (4hr)
        let cooldown = if entry.consecutive_failures >= 20 {
            Duration::from_secs(4 * 3600) // 4 hours (session blacklist)
        } else if entry.consecutive_failures >= 10 {
            Duration::from_secs(3600) // 1 hour
        } else if entry.consecutive_failures >= 5 {
            Duration::from_secs(300) // 5 minutes
        } else {
            Duration::from_secs(0) // use default cooldown
        };

        if !cooldown.is_zero() {
            entry.blacklisted_until = Some(now + cooldown);
        }

        cooldown
    }

    /// Record a success for a market — resets the failure counter.
    fn record_success(&mut self, market_id: u16) {
        self.entries.remove(&market_id);
    }

    /// Check if a market is currently blacklisted. Returns remaining duration if so.
    fn is_blacklisted(&self, market_id: u16) -> Option<Duration> {
        let entry = self.entries.get(&market_id)?;
        let until = entry.blacklisted_until?;
        let now = Instant::now();
        if now < until {
            Some(until - now)
        } else {
            None
        }
    }

    /// Get the consecutive failure count for a market.
    fn failure_count(&self, market_id: u16) -> u32 {
        self.entries
            .get(&market_id)
            .map(|e| e.consecutive_failures)
            .unwrap_or(0)
    }
}

// =============================================================================
// DISCORD NOTIFICATIONS
// =============================================================================

fn order_debug_enabled() -> bool {
    std::env::var("ORDER_DEBUG")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

/// Per-league minimum profit: checks MIN_PROFIT_CENTS_{LEAGUE} first, falls back to global.
fn min_profit_for_league(league: &str) -> i16 {
    let global: i16 = std::env::var("MIN_PROFIT_CENTS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3);

    // Try league-specific override: MIN_PROFIT_CENTS_NBA, MIN_PROFIT_CENTS_EPL, etc.
    let key = format!("MIN_PROFIT_CENTS_{}", league.to_uppercase());
    std::env::var(&key)
        .ok()
        .and_then(|v| v.parse::<i16>().ok())
        .unwrap_or(global)
}

fn exec_guaranteed_min_profit_cents(default_min: i16) -> i64 {
    std::env::var("EXEC_GUARANTEED_MIN_PROFIT_CENTS")
        .ok()
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(default_min as i64)
        .max(0)
        .min(99)
}

fn exec_max_poly_slippage_cents() -> Option<i64> {
    std::env::var("EXEC_MAX_POLY_SLIPPAGE_CENTS")
        .ok()
        .and_then(|v| v.parse::<i64>().ok())
        .map(|v| v.max(0))
}

fn exec_min_kalshi_depth() -> u16 {
    std::env::var("EXEC_MIN_KALSHI_DEPTH")
        .ok()
        .and_then(|v| v.parse::<u16>().ok())
        .unwrap_or(5)
}

fn env_bool(key: &str, default: bool) -> bool {
    std::env::var(key)
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(default)
}

fn env_i64(key: &str, default: i64) -> i64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(default)
}

/// Identifies this bot process in every shadow JSONL row, so restart boundaries
/// and overlapping-writer incidents are visible in the data itself.
struct RunInfo {
    run_id: String,
    pid: u32,
    proc_start_ms: u64,
}

fn run_info() -> &'static RunInfo {
    static RUN_INFO: std::sync::OnceLock<RunInfo> = std::sync::OnceLock::new();
    RUN_INFO.get_or_init(|| {
        let pid = std::process::id();
        let proc_start_ms = crate::types::unix_time_ms();
        RunInfo {
            run_id: format!("run-{}-pid{}", proc_start_ms, pid),
            pid,
            proc_start_ms,
        }
    })
}

/// Polymarket rejects marketable buys under $1.00 notional. Minimum contracts
/// needed at `price_cents` to clear `min_notional_cents` (ceiling division).
fn min_contracts_for_poly_notional(price_cents: i64, min_notional_cents: i64) -> i64 {
    if price_cents <= 0 {
        return i64::MAX;
    }
    (min_notional_cents + price_cents - 1) / price_cents
}

/// Append one JSONL row atomically: run metadata is injected, the full line is
/// serialized to a single buffer, an exclusive flock is taken on the data file
/// (serializing writers across processes AND across handles in-process), a
/// missing trailing newline from a previous crashed writer is healed, and the
/// line lands in one write_all. This is the only function that may write to the
/// shadow trade/P&L files — the 2026-06-11 corrupted row came from Display-streaming
/// a serde_json::Value in many small write() syscalls with no cross-process lock.
pub(crate) fn append_shadow_jsonl(path: &str, mut row: serde_json::Value) -> std::io::Result<()> {
    use fs2::FileExt;
    use std::io::{Read as _, Seek, SeekFrom, Write as _};

    let info = run_info();
    if let Some(obj) = row.as_object_mut() {
        obj.insert(
            "run_id".to_string(),
            serde_json::Value::String(info.run_id.clone()),
        );
        obj.insert("pid".to_string(), serde_json::json!(info.pid));
        obj.insert(
            "proc_start_ms".to_string(),
            serde_json::json!(info.proc_start_ms),
        );
    }
    let mut line = serde_json::to_string(&row)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    line.push('\n');

    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(path)?;
    f.lock_exclusive()?;
    let result = (|| {
        // Heal: if a previous writer died mid-row, the file ends without '\n'.
        // Terminate that partial line so this row starts clean.
        let len = f.metadata()?.len();
        if len > 0 {
            f.seek(SeekFrom::Start(len - 1))?;
            let mut last = [0u8; 1];
            f.read_exact(&mut last)?;
            if last[0] != b'\n' {
                f.write_all(b"\n")?;
            }
        }
        f.write_all(line.as_bytes())?;
        f.flush()
    })();
    let _ = f.unlock();
    result
}

/// Hold an exclusive lock on `<pnl_path>.lock` for the life of the process so a
/// second bot instance cannot interleave rows into the same shadow files. Exits
/// with a clear error instead of silently corrupting the dataset. Called once
/// from main at startup (flock conflicts between two handles even within one
/// process, so it must not be acquired a second time).
pub fn acquire_shadow_writer_lock(pnl_path: &str) -> std::fs::File {
    use fs2::FileExt;
    let lock_path = format!("{}.lock", pnl_path);
    let file = match std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .open(&lock_path)
    {
        Ok(f) => f,
        Err(e) => {
            error!("[SHADOW] cannot open writer lock {}: {}", lock_path, e);
            std::process::exit(1);
        }
    };
    if let Err(e) = file.try_lock_exclusive() {
        error!(
            "[SHADOW] another bot process holds {} — refusing to start a second shadow writer ({}). \
             Stop the other instance or point EXEC_SHADOW_PNL_FILE elsewhere.",
            lock_path, e
        );
        std::process::exit(1);
    }
    file
}

#[inline(always)]
fn hedge_qty_from_fill(raw_filled: f64) -> i64 {
    if !raw_filled.is_finite() || raw_filled <= 0.0 {
        return 0;
    }
    let rounded = (raw_filled + 0.5).floor();
    if rounded <= 0.0 {
        0
    } else {
        rounded as i64
    }
}

fn quantize_poly_sell_size(size: f64) -> f64 {
    if !size.is_finite() || size <= 0.0 {
        return 0.0;
    }
    let micro = crate::polymarket_clob::size_to_share_micro_2dp_floor(size);
    if micro == 0 {
        return 0.0;
    }
    micro as f64 / 1_000_000.0
}

/// Simulated outcome of a shadow-mode would-be trade at the decision latency.
/// If the hedge limit is still marketable, the trade completes at the *live* bid —
/// bid drift since confirmation adjusts the realized edge, mirroring IOC fill
/// behavior (a small adverse drift can make a "filled" hedge slightly negative,
/// matching the live hedge-retry path). If the bid is gone, the position is
/// assumed unwound at `unwind_loss_per_contract` cents per contract.
fn simulate_shadow_outcome(
    hedge_alive: bool,
    modeled_failure: bool,
    est_profit_cents: i64,
    live_bid: i64,
    confirm_bid: i64,
    contracts: i64,
    unwind_loss_per_contract: i64,
    extra_slippage_cents: i64,
) -> (&'static str, i64) {
    if hedge_alive && !modeled_failure {
        let per_contract = est_profit_cents + (live_bid - confirm_bid) - extra_slippage_cents;
        ("hedge_filled", per_contract * contracts)
    } else {
        let outcome = if hedge_alive {
            "stress_failed"
        } else {
            "hedge_failed"
        };
        (outcome, -unwind_loss_per_contract * contracts)
    }
}

fn shadow_modeled_failure(key: &str, detected_at_ms: u64, failure_bps: i64) -> bool {
    if failure_bps <= 0 {
        return false;
    }
    if failure_bps >= 10_000 {
        return true;
    }
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    detected_at_ms.hash(&mut hasher);
    let bucket = (hasher.finish() % 10_000) as i64;
    bucket < failure_bps
}

/// Cumulative simulated P&L for a shadow-mode session. A snapshot is embedded in
/// every row appended to EXEC_SHADOW_PNL_FILE, so the file's last line is always
/// the running session total.
struct ShadowPnl {
    trades: AtomicI64,
    skipped: AtomicI64,
    rejected: AtomicI64,
    hedge_filled: AtomicI64,
    hedge_failed: AtomicI64,
    profit_cents: AtomicI64, // sum of positive trade outcomes
    loss_cents: AtomicI64,   // sum of |negative| trade outcomes
    paper: Mutex<PaperAccount>,
    write_lock: Mutex<()>,
    // Reject aggregation: candidate rejects fire ~100x/sec on crypto WS ticks;
    // writing a row each ballooned the P&L file to 130MB/day. Buckets keyed by
    // (reason, stage, league) flush as one summary row per flush interval.
    reject_agg: Mutex<HashMap<(String, String, String), RejectBucket>>,
    reject_last_flush: Mutex<Instant>,
}

#[derive(Default)]
struct RejectBucket {
    count: i64,
    contracts_total: i64,
    sample_market: String,
    sample_detail: Option<serde_json::Value>,
    best_would_profit_cents: i16,
}

/// EXEC_SHADOW_REJECT_ROWS: "summary" (default) = one row per reason/league per
/// flush window; "all" = legacy row-per-reject; "off" = counters only.
fn shadow_reject_row_mode() -> &'static str {
    static MODE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    MODE.get_or_init(|| {
        std::env::var("EXEC_SHADOW_REJECT_ROWS").unwrap_or_else(|_| "summary".to_string())
    })
    .as_str()
}

fn shadow_reject_flush_secs() -> u64 {
    env_i64("EXEC_SHADOW_REJECT_FLUSH_SECS", 60).max(5) as u64
}

impl Default for ShadowPnl {
    fn default() -> Self {
        Self {
            trades: AtomicI64::new(0),
            skipped: AtomicI64::new(0),
            rejected: AtomicI64::new(0),
            hedge_filled: AtomicI64::new(0),
            hedge_failed: AtomicI64::new(0),
            profit_cents: AtomicI64::new(0),
            loss_cents: AtomicI64::new(0),
            paper: Mutex::new(PaperAccount::from_env()),
            write_lock: Mutex::new(()),
            reject_agg: Mutex::new(HashMap::new()),
            reject_last_flush: Mutex::new(Instant::now()),
        }
    }
}

#[derive(Clone)]
struct ShadowSample {
    ms: u64,
    row: serde_json::Value,
    live_score_cents: i64,
    fill_price_cents: i64,
    alive: bool,
}

#[derive(Clone, Copy)]
struct DepthFill {
    alive: bool,
    fill_price_cents: i64,
    fill_source: &'static str,
}

fn depth_fill_buy(
    best_ask: i64,
    best_size: i64,
    depth: DepthMetrics,
    limit_cents: i64,
    contracts: i64,
) -> DepthFill {
    if best_ask <= 0 || best_ask > limit_cents || contracts <= 0 {
        return DepthFill {
            alive: false,
            fill_price_cents: best_ask,
            fill_source: "unfillable",
        };
    }
    if best_size >= contracts {
        return DepthFill {
            alive: true,
            fill_price_cents: best_ask,
            fill_source: "top",
        };
    }
    if limit_cents >= best_ask + 5 && depth.depth_5c as i64 >= contracts {
        return DepthFill {
            alive: true,
            fill_price_cents: best_ask + 5,
            fill_source: "depth_5c",
        };
    }
    if limit_cents >= best_ask + 10 && depth.depth_10c as i64 >= contracts {
        return DepthFill {
            alive: true,
            fill_price_cents: best_ask + 10,
            fill_source: "depth_10c",
        };
    }
    DepthFill {
        alive: false,
        fill_price_cents: best_ask,
        fill_source: "insufficient_depth",
    }
}

fn depth_fill_sell(
    best_bid: i64,
    best_size: i64,
    depth: DepthMetrics,
    min_price_cents: i64,
    contracts: i64,
) -> DepthFill {
    if best_bid <= 0 || best_bid < min_price_cents || contracts <= 0 {
        return DepthFill {
            alive: false,
            fill_price_cents: best_bid,
            fill_source: "unfillable",
        };
    }
    if best_size >= contracts {
        return DepthFill {
            alive: true,
            fill_price_cents: best_bid,
            fill_source: "top",
        };
    }
    if min_price_cents <= best_bid - 5 && depth.depth_5c as i64 >= contracts {
        return DepthFill {
            alive: true,
            fill_price_cents: best_bid - 5,
            fill_source: "depth_5c",
        };
    }
    if min_price_cents <= best_bid - 10 && depth.depth_10c as i64 >= contracts {
        return DepthFill {
            alive: true,
            fill_price_cents: best_bid - 10,
            fill_source: "depth_10c",
        };
    }
    DepthFill {
        alive: false,
        fill_price_cents: best_bid,
        fill_source: "insufficient_depth",
    }
}

#[derive(Clone, Copy)]
enum PaperVenue {
    Poly,
    Kalshi,
}

struct PaperApplyResult {
    outcome: String,
    pnl_cents: i64,
    rejected: bool,
    reason: Option<&'static str>,
    snapshot: serde_json::Value,
}

struct PaperAccount {
    enabled: bool,
    require_live_preflight: bool,
    poly_cash_cents: i64,
    kalshi_cash_cents: i64,
    poly_locked_cents: i64,
    kalshi_locked_cents: i64,
    expected_net_cents: i64,
    rejected: i64,
    preflight_failed: i64,
    insufficient_balance: i64,
    hedge_failed: i64,
    hedged: i64,
    // Open hedged positions: locked capital returns (plus the guaranteed
    // 100c/contract payout) when the market settles, recycling the bankroll.
    // Without this the $20/$20 account starved ~3 minutes into a session.
    open_lots: Vec<PaperLot>,
    settled: i64,
    settled_returned_cents: i64,
}

struct PaperLot {
    settle_at_ms: u64,
    poly_locked_cents: i64,
    kalshi_locked_cents: i64,
    payout_cents: i64, // 100c * contracts: a hedged YES+NO pair always pays out
}

/// How long paper capital stays locked. Crypto 15m windows resolve fast;
/// sports games take hours. Real settlement detection isn't modeled.
fn paper_settle_secs_for_league(league: &str) -> u64 {
    if crate::discovery::coin_config(league).is_some() {
        env_i64("EXEC_PAPER_SETTLE_CRYPTO_SECS", 900).max(0) as u64
    } else {
        env_i64("EXEC_PAPER_SETTLE_SPORTS_SECS", 4 * 3600).max(0) as u64
    }
}

impl PaperAccount {
    fn from_env() -> Self {
        Self {
            enabled: env_bool("EXEC_PAPER_ACCOUNT_ENABLED", true),
            require_live_preflight: env_bool("EXEC_PAPER_REQUIRE_LIVE_PREFLIGHT", true),
            poly_cash_cents: env_i64("EXEC_PAPER_POLY_BALANCE_CENTS", 2_000).max(0),
            kalshi_cash_cents: env_i64("EXEC_PAPER_KALSHI_BALANCE_CENTS", 2_000).max(0),
            poly_locked_cents: 0,
            kalshi_locked_cents: 0,
            expected_net_cents: 0,
            rejected: 0,
            preflight_failed: 0,
            insufficient_balance: 0,
            hedge_failed: 0,
            hedged: 0,
            open_lots: Vec::new(),
            settled: 0,
            settled_returned_cents: 0,
        }
    }

    fn snapshot(&self) -> serde_json::Value {
        serde_json::json!({
            "enabled": self.enabled,
            "require_live_preflight": self.require_live_preflight,
            "poly_cash_cents": self.poly_cash_cents,
            "kalshi_cash_cents": self.kalshi_cash_cents,
            "poly_locked_cents": self.poly_locked_cents,
            "kalshi_locked_cents": self.kalshi_locked_cents,
            "expected_net_cents": self.expected_net_cents,
            "hedged": self.hedged,
            "hedge_failed": self.hedge_failed,
            "rejected": self.rejected,
            "preflight_failed": self.preflight_failed,
            "insufficient_balance": self.insufficient_balance,
            "open_lots": self.open_lots.len(),
            "settled": self.settled,
            "settled_returned_cents": self.settled_returned_cents,
        })
    }

    /// Release every lot whose settlement time has passed: locked capital comes
    /// back and the guaranteed payout surplus is split evenly across venues
    /// (in reality one venue pays the full 100c/contract and the trader
    /// rebalances; the even split models the long-run average).
    fn settle_due(&mut self, now_ms: u64) {
        let mut i = 0;
        while i < self.open_lots.len() {
            if self.open_lots[i].settle_at_ms <= now_ms {
                let lot = self.open_lots.swap_remove(i);
                let cost = lot.poly_locked_cents + lot.kalshi_locked_cents;
                let surplus = (lot.payout_cents - cost).max(0);
                self.poly_locked_cents -= lot.poly_locked_cents;
                self.kalshi_locked_cents -= lot.kalshi_locked_cents;
                self.poly_cash_cents += lot.poly_locked_cents + surplus / 2;
                self.kalshi_cash_cents += lot.kalshi_locked_cents + (surplus - surplus / 2);
                self.settled += 1;
                self.settled_returned_cents +=
                    lot.poly_locked_cents + lot.kalshi_locked_cents + surplus;
            } else {
                i += 1;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply(
        &mut self,
        requested_outcome: &str,
        requested_pnl_cents: i64,
        contracts: i64,
        first_venue: PaperVenue,
        poly_cost_per_contract: i64,
        kalshi_cost_per_contract: i64,
        live_poly_balance_cents: i64,
        live_kalshi_balance_cents: i64,
        league: &str,
        now_ms: u64,
    ) -> PaperApplyResult {
        self.settle_due(now_ms);
        if !self.enabled {
            return PaperApplyResult {
                outcome: requested_outcome.to_string(),
                pnl_cents: requested_pnl_cents,
                rejected: false,
                reason: None,
                snapshot: self.snapshot(),
            };
        }

        let hedge_filled = requested_outcome == "hedge_filled";
        let poly_needed = poly_cost_per_contract.max(0) * contracts.max(0);
        let kalshi_needed = kalshi_cost_per_contract.max(0) * contracts.max(0);

        if self.require_live_preflight {
            let poly_bad = poly_needed > 0
                && (live_poly_balance_cents == i64::MAX || live_poly_balance_cents < poly_needed);
            let kalshi_bad = kalshi_needed > 0
                && (live_kalshi_balance_cents == i64::MAX
                    || live_kalshi_balance_cents < kalshi_needed);
            if poly_bad || kalshi_bad {
                self.rejected += 1;
                self.preflight_failed += 1;
                return PaperApplyResult {
                    outcome: "preflight_failed".to_string(),
                    pnl_cents: 0,
                    rejected: true,
                    reason: Some("live_balance_or_allowance_unavailable"),
                    snapshot: self.snapshot(),
                };
            }
        }

        if hedge_filled {
            if self.poly_cash_cents < poly_needed || self.kalshi_cash_cents < kalshi_needed {
                self.rejected += 1;
                self.insufficient_balance += 1;
                return PaperApplyResult {
                    outcome: "paper_insufficient_balance".to_string(),
                    pnl_cents: 0,
                    rejected: true,
                    reason: Some("paper_balance"),
                    snapshot: self.snapshot(),
                };
            }
            self.poly_cash_cents -= poly_needed;
            self.kalshi_cash_cents -= kalshi_needed;
            self.poly_locked_cents += poly_needed;
            self.kalshi_locked_cents += kalshi_needed;
            self.expected_net_cents += requested_pnl_cents;
            self.hedged += 1;
            self.open_lots.push(PaperLot {
                settle_at_ms: now_ms + paper_settle_secs_for_league(league).saturating_mul(1000),
                poly_locked_cents: poly_needed,
                kalshi_locked_cents: kalshi_needed,
                payout_cents: 100 * contracts.max(0),
            });
            return PaperApplyResult {
                outcome: requested_outcome.to_string(),
                pnl_cents: requested_pnl_cents,
                rejected: false,
                reason: None,
                snapshot: self.snapshot(),
            };
        }

        let first_cost = match first_venue {
            PaperVenue::Poly => poly_needed,
            PaperVenue::Kalshi => kalshi_needed,
        };
        let first_cash_available = match first_venue {
            PaperVenue::Poly => self.poly_cash_cents,
            PaperVenue::Kalshi => self.kalshi_cash_cents,
        };
        if first_cash_available < first_cost {
            self.rejected += 1;
            self.insufficient_balance += 1;
            return PaperApplyResult {
                outcome: "paper_insufficient_first_leg_balance".to_string(),
                pnl_cents: 0,
                rejected: true,
                reason: Some("paper_first_leg_balance"),
                snapshot: self.snapshot(),
            };
        }

        let realized_loss = (-requested_pnl_cents).max(0);
        match first_venue {
            PaperVenue::Poly => {
                self.poly_cash_cents = self.poly_cash_cents.saturating_sub(realized_loss);
            }
            PaperVenue::Kalshi => {
                self.kalshi_cash_cents = self.kalshi_cash_cents.saturating_sub(realized_loss);
            }
        }
        self.expected_net_cents += requested_pnl_cents;
        self.hedge_failed += 1;
        PaperApplyResult {
            outcome: requested_outcome.to_string(),
            pnl_cents: requested_pnl_cents,
            rejected: false,
            reason: None,
            snapshot: self.snapshot(),
        }
    }
}

#[derive(Clone, Copy)]
enum ShadowHedgeSide {
    Kalshi {
        side: &'static str,
        limit_cents: i64,
        confirm_score_cents: i64,
    },
    Poly {
        outcome: &'static str,
        limit_cents: i64,
        confirm_score_cents: i64,
        contracts: i64,
    },
}

/// Why a snapshot confirmation failed, plus machine-readable context for the
/// shadow P&L row (e.g. exact notional math for poly_min_notional rejects).
struct SnapshotReject {
    reason: &'static str,
    detail: Option<serde_json::Value>,
}

impl SnapshotReject {
    fn bare(reason: &'static str) -> Self {
        Self {
            reason,
            detail: None,
        }
    }
}

struct ConfirmedOpportunity {
    confirmed_profit_cents: i16,
    poly_exec_price_cents: i64,
    poly_max_price_cents: i64,
    kalshi_exec_price_cents: i64,
    kalshi_fee_cents: i64,
    kalshi_sell_side: &'static str,
    kalshi_sell_limit: i64,
    kalshi_best_bid: i64,
}

pub(crate) async fn discord_alert(message: &str) {
    let webhook = match std::env::var("DISCORD_WEBHOOK_URL") {
        Ok(v) if !v.trim().is_empty() => v,
        _ => return,
    };

    // Send alert immediately - no cooldown
    // Every trade gets its own notification for complete transparency
    let client = Client::new();
    let _ = client
        .post(webhook)
        .json(&json!({ "content": message }))
        .send()
        .await;
}

// =============================================================================
// EXECUTION ENGINE
// =============================================================================

/// High-precision monotonic clock for latency measurement and performance tracking
pub struct NanoClock {
    start: Instant,
}

impl NanoClock {
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
        }
    }

    #[inline(always)]
    pub fn now_ns(&self) -> u64 {
        self.start.elapsed().as_nanos() as u64
    }
}

impl Default for NanoClock {
    fn default() -> Self {
        Self::new()
    }
}

/// Core execution engine for processing arbitrage opportunities
pub struct ExecutionEngine {
    kalshi: Arc<KalshiApiClient>,
    poly_async: Arc<SharedAsyncClient>,
    poly_user_fills: Option<Arc<PolyUserFillTracker>>,
    state: Arc<GlobalState>,
    circuit_breaker: Arc<CircuitBreaker>,
    position_channel: PositionChannel,
    in_flight: Arc<[AtomicU64; 8]>,
    clock: NanoClock,
    pub dry_run: bool,
    /// EXEC_SHADOW_MODE=1: detect and size opportunities but never trade; instead
    /// re-sample the Kalshi book at hedge-relevant delays and append results to
    /// EXEC_SHADOW_FILE so hedge fill rates can be measured without risking capital.
    shadow_mode: bool,
    test_mode: bool,
    verbose_exec_logs: bool,

    // Track consecutive failed confirmations to detect stale WS data
    consecutive_failed_confirmations: AtomicU64,

    // Preflight analytics collector
    analytics: Arc<crate::preflight_analytics::PreflightAnalytics>,
    detail_log_limiter: Mutex<HashMap<u16, Instant>>,
    snapshot_fail_limiter: Mutex<HashMap<(u16, String), Instant>>,

    // Auto-blacklist: tracks consecutive failures per market
    failure_tracker: Mutex<MarketFailureTracker>,

    // Kalshi tickers with unhedged (naked) positions — prevents re-entry
    naked_kalshi_tickers: Mutex<HashSet<String>>,

    // Cached free balances in cents, refreshed by the refresh_balances loop and
    // optimistically decremented at sizing time. i64::MAX = unknown (gate inactive).
    poly_balance_cents: AtomicI64,
    kalshi_balance_cents: AtomicI64,

    // Running simulated P&L for shadow mode (written to EXEC_SHADOW_PNL_FILE).
    shadow_pnl: Arc<ShadowPnl>,
    shadow_pnl_last_counted: std::sync::Mutex<HashMap<String, Instant>>,

    // Maker-leg engine (DESIGN-MAKER-V1.md): confirmed crypto opportunities in
    // maker leagues divert here instead of the taker path.
    maker: Option<Arc<crate::maker::MakerEngine>>,

    filled_trade_limiter: crate::crypto_safety::FilledTradeLimiter,
}

impl ExecutionEngine {
    pub fn new(
        kalshi: Arc<KalshiApiClient>,
        poly_async: Arc<SharedAsyncClient>,
        state: Arc<GlobalState>,
        circuit_breaker: Arc<CircuitBreaker>,
        position_channel: PositionChannel,
        poly_user_fills: Option<Arc<PolyUserFillTracker>>,
        dry_run: bool,
        maker: Option<Arc<crate::maker::MakerEngine>>,
    ) -> Self {
        let test_mode = std::env::var("TEST_ARB")
            .map(|v| v == "1" || v == "true")
            .unwrap_or(false);

        let verbose_exec_logs = std::env::var("EXEC_VERBOSE_ARB_LOGS")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);

        let shadow_mode = std::env::var("EXEC_SHADOW_MODE")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        if shadow_mode {
            let pnl_path = std::env::var("EXEC_SHADOW_PNL_FILE")
                .unwrap_or_else(|_| "shadow_pnl.jsonl".to_string());
            info!(
                "[EXEC] 👻 SHADOW MODE ENABLED — no orders will be placed; run_id={} writing {}",
                run_info().run_id,
                pnl_path
            );
        }
        let filled_trade_limiter = crate::crypto_safety::FilledTradeLimiter::new(
            std::env::var("EXEC_HALT_AFTER_FILLED_TRADES")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0),
        );
        if filled_trade_limiter.limit() > 0 {
            info!(
                "[EXEC] halt_after_filled_trades enabled: {} completed attempts",
                filled_trade_limiter.limit()
            );
        }

        Self {
            kalshi,
            poly_async,
            poly_user_fills,
            state,
            circuit_breaker,
            position_channel,
            in_flight: Arc::new(std::array::from_fn(|_| AtomicU64::new(0))),
            clock: NanoClock::new(),
            dry_run,
            shadow_mode,
            test_mode,
            verbose_exec_logs,
            consecutive_failed_confirmations: AtomicU64::new(0),
            analytics: Arc::new(crate::preflight_analytics::PreflightAnalytics::load()),
            detail_log_limiter: Mutex::new(HashMap::new()),
            snapshot_fail_limiter: Mutex::new(HashMap::new()),
            failure_tracker: Mutex::new(MarketFailureTracker::new()),
            naked_kalshi_tickers: Mutex::new(HashSet::new()),
            poly_balance_cents: AtomicI64::new(i64::MAX),
            kalshi_balance_cents: AtomicI64::new(i64::MAX),
            shadow_pnl: Arc::new(ShadowPnl::default()),
            shadow_pnl_last_counted: std::sync::Mutex::new(HashMap::new()),
            maker,
            filled_trade_limiter,
        }
    }

    fn live_trade_halt_reached(&self) -> bool {
        !self.dry_run && !self.shadow_mode && self.filled_trade_limiter.reached()
    }

    fn record_completed_live_attempt(&self, trade_id: &str, reason: &str) {
        if self.dry_run || self.shadow_mode {
            return;
        }
        let completed = self.filled_trade_limiter.record_attempt();
        crate::event_log::append_event(
            "risk_events",
            serde_json::json!({
                "trade_id": trade_id,
                "event": "completed_live_attempt",
                "reason": reason,
                "completed_attempts": completed,
                "halt_after": self.filled_trade_limiter.limit(),
            }),
        );
    }

    fn emit_reject_event(
        &self,
        trade_id: &str,
        req: &FastExecutionRequest,
        pair: &MarketPair,
        contracts: i64,
        reason: &str,
        stage: &str,
        detail: Option<serde_json::Value>,
    ) {
        crate::event_log::append_event(
            "reject_events",
            serde_json::json!({
                "trade_id": trade_id,
                "market_id": req.market_id,
                "pair_id": pair.pair_id.as_ref(),
                "coin": pair.league.as_ref(),
                "arb_type": format!("{:?}", req.arb_type),
                "requested_contracts": contracts,
                "reason": reason,
                "stage": stage,
                "kalshi_strike": pair.kalshi_strike,
                "poly_strike": pair.poly_strike,
                "poly_strike_self_referential": pair.poly_strike_self_referential,
                "detail": detail,
            }),
        );
    }

    fn emit_trade_event(
        &self,
        trade_id: &str,
        req: &FastExecutionRequest,
        pair: &MarketPair,
        requested_contracts: i64,
        yes_filled: i64,
        no_filled: i64,
        yes_cost: i64,
        no_cost: i64,
        yes_order_id: &str,
        no_order_id: &str,
        actual_profit: i16,
        outcome: &str,
    ) {
        crate::event_log::append_event(
            "trade_events",
            serde_json::json!({
                "trade_id": trade_id,
                "market_id": req.market_id,
                "pair_id": pair.pair_id.as_ref(),
                "coin": pair.league.as_ref(),
                "arb_type": format!("{:?}", req.arb_type),
                "requested_contracts": requested_contracts,
                "yes_filled": yes_filled,
                "no_filled": no_filled,
                "matched_contracts": yes_filled.min(no_filled),
                "yes_cost_cents": yes_cost,
                "no_cost_cents": no_cost,
                "yes_order_id": yes_order_id,
                "no_order_id": no_order_id,
                "total_cost_cents": yes_cost + no_cost,
                "realized_profit_cents": actual_profit,
                "hedge_ratio": if yes_filled.max(no_filled) > 0 {
                    yes_filled.min(no_filled) as f64 / yes_filled.max(no_filled) as f64
                } else {
                    0.0
                },
                "kalshi_strike": pair.kalshi_strike,
                "poly_strike": pair.poly_strike,
                "outcome": outcome,
            }),
        );
        let (yes_venue, yes_side, no_venue, no_side) = match req.arb_type {
            ArbType::PolyYesKalshiNo => ("polymarket", "yes", "kalshi", "no"),
            ArbType::KalshiYesPolyNo => ("kalshi", "yes", "polymarket", "no"),
            ArbType::PolyOnly => ("polymarket", "yes", "polymarket", "no"),
            ArbType::KalshiOnly => ("kalshi", "yes", "kalshi", "no"),
        };
        for (venue, side, filled, cost, order_id) in [
            (yes_venue, yes_side, yes_filled, yes_cost, yes_order_id),
            (no_venue, no_side, no_filled, no_cost, no_order_id),
        ] {
            if filled > 0 || !order_id.is_empty() {
                crate::event_log::append_event(
                    "venue_orders",
                    serde_json::json!({
                        "trade_id": trade_id,
                        "market_id": req.market_id,
                        "pair_id": pair.pair_id.as_ref(),
                        "coin": pair.league.as_ref(),
                        "arb_type": format!("{:?}", req.arb_type),
                        "venue": venue,
                        "side": side,
                        "filled_contracts": filled,
                        "cost_cents": cost,
                        "avg_cost_cents": if filled > 0 { cost as f64 / filled as f64 } else { 0.0 },
                        "order_id": order_id,
                    }),
                );
            }
        }
    }

    /// Refresh cached venue balances from both REST APIs. Failures keep the previous
    /// value so a transient API error never zeroes the gate.
    pub async fn refresh_balances(&self) {
        match self.poly_async.get_collateral_balance_cents().await {
            Ok(c) => {
                self.poly_balance_cents.store(c, Ordering::Relaxed);
                debug!("[BALANCE] Poly free collateral: {}c", c);
            }
            Err(e) => warn!("[BALANCE] Poly balance fetch failed: {}", e),
        }
        match self.kalshi.get_balance_cents().await {
            Ok(c) => {
                self.kalshi_balance_cents.store(c, Ordering::Relaxed);
                debug!("[BALANCE] Kalshi free balance: {}c", c);
            }
            Err(e) => warn!("[BALANCE] Kalshi balance fetch failed: {}", e),
        }
    }

    async fn record_shadow_reject(
        &self,
        req: &FastExecutionRequest,
        pair: &MarketPair,
        contracts: i64,
        reason: &str,
        stage: &str,
        profit_cents: i16,
        detail: Option<serde_json::Value>,
    ) {
        if !self.shadow_mode {
            return;
        }
        let skipped = self.shadow_pnl.skipped.fetch_add(1, Ordering::Relaxed) + 1;
        let rejected = self.shadow_pnl.rejected.fetch_add(1, Ordering::Relaxed) + 1;

        match shadow_reject_row_mode() {
            "off" => return,
            "all" => {} // legacy: one row per reject, below
            _ => {
                // summary mode (default): aggregate, flush periodically
                {
                    let mut agg = self.shadow_pnl.reject_agg.lock().await;
                    let bucket = agg
                        .entry((
                            reason.to_string(),
                            stage.to_string(),
                            pair.league.to_string(),
                        ))
                        .or_default();
                    bucket.count += 1;
                    bucket.contracts_total += contracts.max(0);
                    if bucket.sample_market.is_empty() || detail.is_some() {
                        bucket.sample_market = pair.description.to_string();
                    }
                    if detail.is_some() {
                        bucket.sample_detail = detail;
                    }
                    if profit_cents > bucket.best_would_profit_cents {
                        bucket.best_would_profit_cents = profit_cents;
                    }
                }
                let flush_due = {
                    let mut last = self.shadow_pnl.reject_last_flush.lock().await;
                    if last.elapsed() >= Duration::from_secs(shadow_reject_flush_secs()) {
                        *last = Instant::now();
                        true
                    } else {
                        false
                    }
                };
                if flush_due {
                    self.flush_reject_summaries().await;
                }
                return;
            }
        }

        let _write_guard = self.shadow_pnl.write_lock.lock().await;
        let trades = self.shadow_pnl.trades.load(Ordering::Relaxed);
        let filled = self.shadow_pnl.hedge_filled.load(Ordering::Relaxed);
        let failed = self.shadow_pnl.hedge_failed.load(Ordering::Relaxed);
        let profit = self.shadow_pnl.profit_cents.load(Ordering::Relaxed);
        let loss = self.shadow_pnl.loss_cents.load(Ordering::Relaxed);
        let net = profit - loss;
        let paper_snapshot = self.shadow_pnl.paper.lock().await.snapshot();
        let pnl_path = std::env::var("EXEC_SHADOW_PNL_FILE")
            .unwrap_or_else(|_| "shadow_pnl.jsonl".to_string());
        let row = serde_json::json!({
            "ts_ms": crate::types::unix_time_ms(),
            "detected_at_ms": req.detected_at_ms,
            "market": pair.description,
            "league": pair.league,
            "arb_type": format!("{:?}", req.arb_type),
            "contracts": contracts.max(0),
            "event": "candidate_rejected",
            "candidate_seen": true,
            "candidate_confirmed": false,
            "paper_counted": false,
            "counted": false,
            "stage": stage,
            "reject_stage": stage,
            "outcome": "rejected",
            "skip_reason": reason,
            "reject_reason": reason,
            "reject_detail": detail,
            "pnl_cents": 0,
            "would_have_profit_cents_per_contract": profit_cents,
            "paper": paper_snapshot,
            "cumulative": {
                "trades": trades,
                "skipped": skipped,
                "rejected": rejected,
                "hedge_filled": filled,
                "hedge_failed": failed,
                "hedge_fill_rate": if trades > 0 { filled as f64 / trades as f64 } else { 0.0 },
                "profit_cents": profit,
                "loss_cents": loss,
                "net_cents": net,
            },
        });
        if let Err(e) = append_shadow_jsonl(&pnl_path, row) {
            warn!("[SHADOW] failed to write {}: {}", pnl_path, e);
        }
    }

    /// Drain the reject buckets into one summary row per (reason, stage, league).
    /// Counts are exact; `sample_*` fields carry one representative market and,
    /// where the reject produced structured math (min-notional/min-depth), the
    /// most recent reject_detail for that bucket.
    async fn flush_reject_summaries(&self) {
        let buckets: Vec<((String, String, String), RejectBucket)> = {
            let mut agg = self.shadow_pnl.reject_agg.lock().await;
            agg.drain().collect()
        };
        if buckets.is_empty() {
            return;
        }
        let _write_guard = self.shadow_pnl.write_lock.lock().await;
        let trades = self.shadow_pnl.trades.load(Ordering::Relaxed);
        let skipped = self.shadow_pnl.skipped.load(Ordering::Relaxed);
        let rejected = self.shadow_pnl.rejected.load(Ordering::Relaxed);
        let filled = self.shadow_pnl.hedge_filled.load(Ordering::Relaxed);
        let failed = self.shadow_pnl.hedge_failed.load(Ordering::Relaxed);
        let profit = self.shadow_pnl.profit_cents.load(Ordering::Relaxed);
        let loss = self.shadow_pnl.loss_cents.load(Ordering::Relaxed);
        let paper_snapshot = self.shadow_pnl.paper.lock().await.snapshot();
        let pnl_path = std::env::var("EXEC_SHADOW_PNL_FILE")
            .unwrap_or_else(|_| "shadow_pnl.jsonl".to_string());
        let ts = crate::types::unix_time_ms();
        for ((reason, stage, league), bucket) in buckets {
            let row = serde_json::json!({
                "ts_ms": ts,
                "event": "candidate_rejects_summary",
                "window_secs": shadow_reject_flush_secs(),
                "reject_reason": reason,
                "reject_stage": stage,
                "league": league,
                "count": bucket.count,
                "contracts_total": bucket.contracts_total,
                "best_would_profit_cents_per_contract": bucket.best_would_profit_cents,
                "sample_market": bucket.sample_market,
                "sample_detail": bucket.sample_detail,
                "paper": paper_snapshot.clone(),
                "cumulative": {
                    "trades": trades,
                    "skipped": skipped,
                    "rejected": rejected,
                    "hedge_filled": filled,
                    "hedge_failed": failed,
                    "hedge_fill_rate": if trades > 0 { filled as f64 / trades as f64 } else { 0.0 },
                    "profit_cents": profit,
                    "loss_cents": loss,
                    "net_cents": profit - loss,
                },
            });
            if let Err(e) = append_shadow_jsonl(&pnl_path, row) {
                warn!("[SHADOW] failed to write {}: {}", pnl_path, e);
            }
        }
    }

    /// Shadow mode sampler: re-reads the live Kalshi book at 300ms (≈ new FOK
    /// fast-ack hedge latency), 1500ms, and 3500ms (≈ old REST-poll hedge latency)
    /// after a would-be trade, recording whether the hedge limit was still
    /// marketable at each point. One JSONL row per opportunity.
    fn spawn_shadow_sampler(
        &self,
        req: &FastExecutionRequest,
        pair: &MarketPair,
        contracts: i64,
        est_profit_cents: i16,
        confirmed: &ConfirmedOpportunity,
    ) {
        let state = self.state.clone();
        let market_idx = req.market_id as usize;
        let description = pair.description.to_string();
        let league = pair.league.to_string();
        let arb_type = format!("{:?}", req.arb_type);
        let pnl_key = format!("{}|{}", pair.pair_id, arb_type);
        let live_poly_balance_cents = self.poly_balance_cents.load(Ordering::Relaxed);
        let live_kalshi_balance_cents = self.kalshi_balance_cents.load(Ordering::Relaxed);
        let poly_fee_per_contract =
            crate::types::poly_fee_cents(confirmed.poly_exec_price_cents as u16, req.poly_fee_bps)
                as i64;
        let poly_fee_bps = req.poly_fee_bps;
        let confirmed_poly_cost_per_contract =
            confirmed.poly_exec_price_cents + poly_fee_per_contract;
        let confirmed_kalshi_cost_per_contract =
            confirmed.kalshi_exec_price_cents + confirmed.kalshi_fee_cents;
        // Both legs' maker rest-prices, logged so the joint maker-fill analyzer has
        // both sides regardless of which leg is the hedge (crypto rows previously
        // logged only the Poly hedge side).
        let maker_kalshi_side = confirmed.kalshi_sell_side;
        let maker_kalshi_limit = confirmed.kalshi_sell_limit;
        let maker_kalshi_exec = confirmed.kalshi_exec_price_cents;
        let maker_poly_outcome = match req.arb_type {
            ArbType::PolyYesKalshiNo => "yes",
            ArbType::KalshiYesPolyNo => "no",
            _ => "unknown",
        };
        let maker_poly_limit = confirmed.poly_max_price_cents;
        let maker_poly_exec = confirmed.poly_exec_price_cents;
        let first_venue = if crate::config::is_kalshi_first_league(pair.league.as_ref())
            && matches!(
                req.arb_type,
                ArbType::PolyYesKalshiNo | ArbType::KalshiYesPolyNo
            )
            && !crate::config::is_simultaneous_league(pair.league.as_ref())
        {
            PaperVenue::Kalshi
        } else {
            PaperVenue::Poly
        };
        let hedge_side = if crate::config::is_kalshi_first_league(pair.league.as_ref())
            && matches!(
                req.arb_type,
                ArbType::PolyYesKalshiNo | ArbType::KalshiYesPolyNo
            )
            && !crate::config::is_simultaneous_league(pair.league.as_ref())
        {
            let outcome = match req.arb_type {
                ArbType::PolyYesKalshiNo => "yes",
                ArbType::KalshiYesPolyNo => "no",
                _ => "unknown",
            };
            ShadowHedgeSide::Poly {
                outcome,
                limit_cents: confirmed.poly_max_price_cents.clamp(1, 99),
                confirm_score_cents: -confirmed.poly_exec_price_cents,
                contracts,
            }
        } else {
            ShadowHedgeSide::Kalshi {
                side: confirmed.kalshi_sell_side,
                limit_cents: confirmed.kalshi_sell_limit,
                confirm_score_cents: confirmed.kalshi_best_bid,
            }
        };
        let detected_at_ms = req.detected_at_ms;
        // Crypto: one counted trade per 15m window per coin — a persistent
        // mispricing inside one window must not be re-counted every cooldown
        // (real capital is already positioned; CB position caps block re-entry).
        let dedupe_secs: u64 = if crate::discovery::coin_config(pair.league.as_ref()).is_some() {
            env_i64("EXEC_SHADOW_PNL_DEDUPE_CRYPTO_SECS", 900).max(0) as u64
        } else {
            std::env::var("EXEC_SHADOW_PNL_DEDUPE_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(60)
        };
        let count_for_pnl = if dedupe_secs == 0 {
            true
        } else {
            let now = Instant::now();
            match self.shadow_pnl_last_counted.lock() {
                Ok(mut last_counted) => match last_counted.get(&pnl_key) {
                    Some(prev) if now.duration_since(*prev) < Duration::from_secs(dedupe_secs) => {
                        false
                    }
                    _ => {
                        last_counted.insert(pnl_key.clone(), now);
                        true
                    }
                },
                Err(_) => true,
            }
        };

        let shadow_pnl = self.shadow_pnl.clone();
        tokio::spawn(async move {
            let mut samples: Vec<ShadowSample> = Vec::with_capacity(3);
            let mut elapsed_ms: u64 = 0;
            for target_ms in [300u64, 1500, 3500] {
                tokio::time::sleep(Duration::from_millis(target_ms - elapsed_ms)).await;
                elapsed_ms = target_ms;
                match hedge_side {
                    ShadowHedgeSide::Kalshi {
                        side, limit_cents, ..
                    } => {
                        let market = &state.markets[market_idx];
                        let (yes_bid, no_bid, yes_bid_size, no_bid_size) =
                            market.kalshi.load_bids_with_sizes();
                        let (live, size, depth) = if side == "yes" {
                            (
                                yes_bid as i64,
                                yes_bid_size as i64,
                                market.kalshi.load_yes_depth(),
                            )
                        } else {
                            (
                                no_bid as i64,
                                no_bid_size as i64,
                                market.kalshi.load_no_depth(),
                            )
                        };
                        let fill = depth_fill_sell(live, size, depth, limit_cents, contracts);
                        samples.push(ShadowSample {
                            ms: target_ms,
                            row: serde_json::json!({
                                "ms": target_ms,
                                "hedge_venue": "kalshi",
                                "kalshi_side": side,
                                "kalshi_yes_bid": yes_bid,
                                "kalshi_no_bid": no_bid,
                                "kalshi_yes_bid_size": yes_bid_size,
                                "kalshi_no_bid_size": no_bid_size,
                                "depth_5c": depth.depth_5c,
                                "depth_10c": depth.depth_10c,
                                "depth_levels": depth.num_levels,
                                "top_fillable": live >= limit_cents && size >= contracts,
                                "fill_source": fill.fill_source,
                                "paper_fill_price_cents": fill.fill_price_cents,
                                "hedge_alive": fill.alive,
                            }),
                            live_score_cents: fill.fill_price_cents,
                            fill_price_cents: fill.fill_price_cents,
                            alive: fill.alive,
                        });
                    }
                    ShadowHedgeSide::Poly {
                        outcome,
                        limit_cents,
                        contracts,
                        ..
                    } => {
                        let market = &state.markets[market_idx];
                        let (yes_ask, no_ask, yes_size, no_size) = market.poly.load();
                        let (ask, size, depth) = if outcome == "yes" {
                            (
                                yes_ask as i64,
                                yes_size as i64,
                                market.poly.load_yes_depth(),
                            )
                        } else {
                            (no_ask as i64, no_size as i64, market.poly.load_no_depth())
                        };
                        let fill = depth_fill_buy(ask, size, depth, limit_cents, contracts);
                        samples.push(ShadowSample {
                            ms: target_ms,
                            row: serde_json::json!({
                                "ms": target_ms,
                                "hedge_venue": "polymarket",
                                "poly_outcome": outcome,
                                "poly_yes_ask": yes_ask,
                                "poly_no_ask": no_ask,
                                "poly_yes_size": yes_size,
                                "poly_no_size": no_size,
                                "depth_5c": depth.depth_5c,
                                "depth_10c": depth.depth_10c,
                                "depth_levels": depth.num_levels,
                                "top_fillable": ask > 0 && ask <= limit_cents && size >= contracts,
                                "fill_source": fill.fill_source,
                                "paper_fill_price_cents": fill.fill_price_cents,
                                "hedge_alive": fill.alive,
                            }),
                            live_score_cents: -fill.fill_price_cents,
                            fill_price_cents: fill.fill_price_cents,
                            alive: fill.alive,
                        });
                    }
                }
            }
            let samples_json: Vec<serde_json::Value> =
                samples.iter().map(|sample| sample.row.clone()).collect();
            let _write_guard = shadow_pnl.write_lock.lock().await;
            let (hedge_venue, hedge_limit_cents, confirm_score_cents) = match hedge_side {
                ShadowHedgeSide::Kalshi {
                    limit_cents,
                    confirm_score_cents,
                    ..
                } => ("kalshi", limit_cents, confirm_score_cents),
                ShadowHedgeSide::Poly {
                    limit_cents,
                    confirm_score_cents,
                    ..
                } => ("polymarket", limit_cents, confirm_score_cents),
            };
            let row = serde_json::json!({
                "ts_ms": crate::types::unix_time_ms(),
                "detected_at_ms": detected_at_ms,
                "market": description.clone(),
                "league": league.clone(),
                "arb_type": arb_type,
                "contracts": contracts,
                "est_profit_cents": est_profit_cents,
                "hedge_venue": hedge_venue,
                "hedge_limit_cents": hedge_limit_cents,
                "hedge_score_at_confirm": confirm_score_cents,
                "maker_kalshi_side": maker_kalshi_side,
                "maker_kalshi_limit_cents": maker_kalshi_limit,
                "maker_kalshi_exec_cents": maker_kalshi_exec,
                "maker_poly_outcome": maker_poly_outcome,
                "maker_poly_limit_cents": maker_poly_limit,
                "maker_poly_exec_cents": maker_poly_exec,
                "samples": samples_json,
            });
            let path = std::env::var("EXEC_SHADOW_FILE")
                .unwrap_or_else(|_| "shadow_trades.jsonl".to_string());
            if let Err(e) = append_shadow_jsonl(&path, row) {
                warn!("[SHADOW] failed to write {}: {}", path, e);
            }

            // === Simulated P&L: score this would-be trade at the realistic hedge
            // latency (EXEC_SHADOW_HEDGE_DELAY_MS, default 300ms ≈ FOK fast-ack). ===
            let pnl_path = std::env::var("EXEC_SHADOW_PNL_FILE")
                .unwrap_or_else(|_| "shadow_pnl.jsonl".to_string());
            let skipped = if count_for_pnl {
                shadow_pnl.skipped.load(Ordering::Relaxed)
            } else {
                shadow_pnl.skipped.fetch_add(1, Ordering::Relaxed) + 1
            };
            let decision_ms: u64 = std::env::var("EXEC_SHADOW_HEDGE_DELAY_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(300);
            let Some(selected_sample) = samples
                .iter()
                .min_by_key(|sample| sample.ms.abs_diff(decision_ms))
            else {
                return;
            };
            let unwind_loss_per: i64 = std::env::var("EXEC_SHADOW_UNWIND_LOSS_CENTS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(6); // Feb-13 session average ≈ 6c/contract
            let extra_slippage: i64 = std::env::var("EXEC_SHADOW_EXTRA_SLIPPAGE_CENTS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(1)
                .max(0);
            let stress_failure_bps: i64 = std::env::var("EXEC_SHADOW_STRESS_FAILURE_BPS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(300)
                .clamp(0, 10_000);

            let latency_pnl: Vec<serde_json::Value> = samples
                .iter()
                .map(|sample| {
                    let latency_key = format!("{}|{}", pnl_key, sample.ms);
                    let modeled_failure = sample.alive
                        && shadow_modeled_failure(&latency_key, detected_at_ms, stress_failure_bps);
                    let (latency_outcome, latency_pnl_cents) = simulate_shadow_outcome(
                        sample.alive,
                        modeled_failure,
                        est_profit_cents as i64,
                        sample.live_score_cents,
                        confirm_score_cents,
                        contracts,
                        unwind_loss_per,
                        extra_slippage,
                    );
                    serde_json::json!({
                        "ms": sample.ms,
                        "outcome": latency_outcome,
                        "pnl_cents": latency_pnl_cents,
                        "modeled_failure": modeled_failure,
                        "fill_price_cents": sample.fill_price_cents,
                        "hedge_alive": sample.alive,
                    })
                })
                .collect();

            // Conservative fill (default on): a hedge only counts as filled if it
            // is alive at the decision latency AND still alive at the latest
            // sample (persistence ≈ proxy for queue position / stale quotes the
            // book snapshot can't see), and the P&L is scored at the WORSE of
            // the two sampled prices. Disable with EXEC_SHADOW_CONSERVATIVE_FILL=0.
            let conservative = env_bool("EXEC_SHADOW_CONSERVATIVE_FILL", true);
            let last_sample = samples.iter().max_by_key(|s| s.ms);
            let (eff_alive, eff_score) = if conservative {
                match last_sample {
                    Some(last) if last.ms > selected_sample.ms => (
                        selected_sample.alive && last.alive,
                        selected_sample.live_score_cents.min(last.live_score_cents),
                    ),
                    _ => (selected_sample.alive, selected_sample.live_score_cents),
                }
            } else {
                (selected_sample.alive, selected_sample.live_score_cents)
            };
            let selected_key = format!("{}|{}", pnl_key, selected_sample.ms);
            let modeled_failure = eff_alive
                && shadow_modeled_failure(&selected_key, detected_at_ms, stress_failure_bps);
            let (outcome, pnl_cents) = simulate_shadow_outcome(
                eff_alive,
                modeled_failure,
                est_profit_cents as i64,
                eff_score,
                confirm_score_cents,
                contracts,
                unwind_loss_per,
                extra_slippage,
            );

            let selected_poly_cost_per_contract = if hedge_venue == "polymarket" {
                selected_sample.fill_price_cents
                    + crate::types::poly_fee_cents(
                        selected_sample.fill_price_cents as u16,
                        poly_fee_bps,
                    ) as i64
            } else {
                confirmed_poly_cost_per_contract
            };
            let selected_kalshi_cost_per_contract = if hedge_venue == "kalshi" {
                let fee =
                    crate::types::kalshi_fee_cents(selected_sample.fill_price_cents as u16) as i64;
                (100 - selected_sample.fill_price_cents).clamp(1, 99) + fee
            } else {
                confirmed_kalshi_cost_per_contract
            };

            if !count_for_pnl {
                let trades = shadow_pnl.trades.load(Ordering::Relaxed);
                let rejected = shadow_pnl.rejected.load(Ordering::Relaxed);
                let filled = shadow_pnl.hedge_filled.load(Ordering::Relaxed);
                let failed = shadow_pnl.hedge_failed.load(Ordering::Relaxed);
                let profit = shadow_pnl.profit_cents.load(Ordering::Relaxed);
                let loss = shadow_pnl.loss_cents.load(Ordering::Relaxed);
                let net = profit - loss;
                let paper_snapshot = shadow_pnl.paper.lock().await.snapshot();
                let pnl_row = serde_json::json!({
                    "ts_ms": crate::types::unix_time_ms(),
                    "market": description,
                    "league": league,
                    "contracts": contracts,
                    "decision_ms": selected_sample.ms,
                    "event": "candidate_deduped",
                    "candidate_seen": true,
                    "candidate_confirmed": true,
                    "paper_counted": false,
                    "counted": false,
                    "skip_reason": "dedupe_cooldown",
                    "dedupe_secs": dedupe_secs,
                    "outcome": "deduped",
                    "pnl_cents": 0,
                    "would_have_outcome": outcome,
                    "would_have_pnl_cents": pnl_cents,
                    "latency_pnl": latency_pnl,
                    "assumptions": {
                        "extra_slippage_cents": extra_slippage,
                        "stress_failure_bps": stress_failure_bps,
                        "unwind_loss_cents_per_contract": unwind_loss_per,
                    },
                    "paper": paper_snapshot,
                    "cumulative": {
                        "trades": trades,
                        "skipped": skipped,
                        "rejected": rejected,
                        "hedge_filled": filled,
                        "hedge_failed": failed,
                        "hedge_fill_rate": if trades > 0 { filled as f64 / trades as f64 } else { 0.0 },
                        "profit_cents": profit,
                        "loss_cents": loss,
                        "net_cents": net,
                    },
                });
                if let Err(e) = append_shadow_jsonl(&pnl_path, pnl_row) {
                    warn!("[SHADOW] failed to write {}: {}", pnl_path, e);
                }
                debug!(
                    "[SHADOW][PNL] deduped {} for {}s cooldown; would_have={} {}{}c",
                    description,
                    dedupe_secs,
                    outcome,
                    if pnl_cents >= 0 { "+" } else { "" },
                    pnl_cents
                );
                return;
            }

            let paper_result = {
                let mut paper = shadow_pnl.paper.lock().await;
                paper.apply(
                    outcome,
                    pnl_cents,
                    contracts,
                    first_venue,
                    selected_poly_cost_per_contract,
                    selected_kalshi_cost_per_contract,
                    live_poly_balance_cents,
                    live_kalshi_balance_cents,
                    &league,
                    crate::types::unix_time_ms(),
                )
            };

            let mut skipped = skipped;
            let rejected = if paper_result.rejected {
                skipped = shadow_pnl.skipped.fetch_add(1, Ordering::Relaxed) + 1;
                shadow_pnl.rejected.fetch_add(1, Ordering::Relaxed) + 1
            } else {
                shadow_pnl.rejected.load(Ordering::Relaxed)
            };

            let trades = if paper_result.rejected {
                shadow_pnl.trades.load(Ordering::Relaxed)
            } else {
                let trades = shadow_pnl.trades.fetch_add(1, Ordering::Relaxed) + 1;
                if paper_result.outcome == "hedge_filled" {
                    shadow_pnl.hedge_filled.fetch_add(1, Ordering::Relaxed);
                } else {
                    shadow_pnl.hedge_failed.fetch_add(1, Ordering::Relaxed);
                }
                if paper_result.pnl_cents >= 0 {
                    shadow_pnl
                        .profit_cents
                        .fetch_add(paper_result.pnl_cents, Ordering::Relaxed);
                } else {
                    shadow_pnl
                        .loss_cents
                        .fetch_add(-paper_result.pnl_cents, Ordering::Relaxed);
                }
                trades
            };
            let filled = shadow_pnl.hedge_filled.load(Ordering::Relaxed);
            let failed = shadow_pnl.hedge_failed.load(Ordering::Relaxed);
            let profit = shadow_pnl.profit_cents.load(Ordering::Relaxed);
            let loss = shadow_pnl.loss_cents.load(Ordering::Relaxed);
            let net = profit - loss;
            let final_outcome = paper_result.outcome.clone();
            let final_pnl_cents = paper_result.pnl_cents;
            let paper_snapshot = paper_result.snapshot.clone();
            let paper_counted = !paper_result.rejected;

            let pnl_row = serde_json::json!({
                "ts_ms": crate::types::unix_time_ms(),
                "market": description,
                "league": league,
                "contracts": contracts,
                "decision_ms": selected_sample.ms,
                "event": if paper_counted { "paper_trade_accepted" } else { "paper_trade_rejected" },
                "candidate_seen": true,
                "candidate_confirmed": true,
                "paper_counted": paper_counted,
                "counted": paper_counted,
                "candidate_counted": true,
                "outcome": final_outcome,
                "pnl_cents": final_pnl_cents,
                "raw_outcome": outcome,
                "raw_pnl_cents": pnl_cents,
                "est_profit_cents_per_contract": est_profit_cents,
                // Tag (don't exclude) suspiciously fat edges so P&L can be sliced
                // with/without them: stale-feed phantoms and genuinely huge edges
                // (roommate's machine has seen 10c+) look identical until the
                // conservative fill test separates them.
                "edge_outlier": (est_profit_cents as i64) >= env_i64("EXEC_SHADOW_EDGE_OUTLIER_CENTS", 12),
                "paper_rejected": paper_result.rejected,
                "paper_reject_reason": paper_result.reason,
                "latency_pnl": latency_pnl,
                "assumptions": {
                    "extra_slippage_cents": extra_slippage,
                    "stress_failure_bps": stress_failure_bps,
                    "unwind_loss_cents_per_contract": unwind_loss_per,
                    "modeled_failure": modeled_failure,
                    "conservative_fill": conservative,
                },
                "paper": paper_snapshot,
                "cumulative": {
                    "trades": trades,
                    "skipped": skipped,
                    "rejected": rejected,
                    "hedge_filled": filled,
                    "hedge_failed": failed,
                    "hedge_fill_rate": if trades > 0 { filled as f64 / trades as f64 } else { 0.0 },
                    "profit_cents": profit,
                    "loss_cents": loss,
                    "net_cents": net,
                },
            });
            if let Err(e) = append_shadow_jsonl(&pnl_path, pnl_row) {
                warn!("[SHADOW] failed to write {}: {}", pnl_path, e);
            }
            info!(
                "[SHADOW][PNL] {} {} ({} contracts) → {}{}c | session: {} trades, {}/{} hedges filled, net {}{}c (${:.2})",
                if paper_counted { "paper ACCEPTED:" } else { "paper REJECTED:" },
                final_outcome,
                contracts,
                if final_pnl_cents >= 0 { "+" } else { "" },
                final_pnl_cents,
                trades,
                filled,
                trades,
                if net >= 0 { "+" } else { "" },
                net,
                net as f64 / 100.0
            );
        });
    }

    async fn should_log_market(
        limiter: &Mutex<HashMap<u16, Instant>>,
        market_id: u16,
        cooldown: Duration,
    ) -> bool {
        let mut map = limiter.lock().await;
        let now = Instant::now();
        let should_log = match map.get(&market_id) {
            Some(prev) => now.duration_since(*prev) >= cooldown,
            None => true,
        };
        if should_log {
            map.insert(market_id, now);
        }
        should_log
    }

    async fn should_log_detail(&self, market_id: u16) -> bool {
        Self::should_log_market(&self.detail_log_limiter, market_id, Duration::from_secs(5)).await
    }

    async fn should_log_snapshot_fail(&self, market_id: u16, reason: &str) -> bool {
        let mut map = self.snapshot_fail_limiter.lock().await;
        let key = (market_id, reason.to_string());
        let now = Instant::now();
        let cooldown = Duration::from_secs(2);
        let should_log = match map.get(&key) {
            Some(prev) => now.duration_since(*prev) >= cooldown,
            None => true,
        };
        if should_log {
            map.insert(key, now);
        }
        should_log
    }

    /// Get reference to analytics for external access (e.g., saving on shutdown)
    pub fn analytics(&self) -> &Arc<crate::preflight_analytics::PreflightAnalytics> {
        &self.analytics
    }

    /// Process an execution request
    #[inline]
    pub async fn process(&self, req: FastExecutionRequest) -> Result<ExecutionResult> {
        let market_id = req.market_id;
        let trade_id = crate::event_log::trade_id(market_id);

        // Deduplication check (512 markets via 8x u64 bitmask)
        if market_id < 512 {
            let slot = (market_id / 64) as usize;
            let bit = market_id % 64;
            let mask = 1u64 << bit;
            let prev = self.in_flight[slot].fetch_or(mask, Ordering::AcqRel);
            if prev & mask != 0 {
                return Ok(ExecutionResult {
                    market_id,
                    success: false,
                    profit_cents: 0,
                    latency_ns: self.clock.now_ns() - req.detected_ns,
                    error: Some("Already in-flight"),
                });
            }
        }

        // Get market pair
        let market = self
            .state
            .get_by_id(market_id)
            .ok_or_else(|| anyhow!("Unknown market_id {}", market_id))?;

        let pair = market
            .pair()
            .ok_or_else(|| anyhow!("No pair for market_id {}", market_id))?;

        if self.live_trade_halt_reached() {
            self.emit_reject_event(
                &trade_id,
                &req,
                &pair,
                0,
                "halt_after_filled_trades_reached",
                "guard",
                Some(serde_json::json!({
                    "completed_attempts": self.filled_trade_limiter.completed(),
                    "halt_after": self.filled_trade_limiter.limit(),
                })),
            );
            self.release_in_flight(market_id);
            return Ok(ExecutionResult {
                market_id,
                success: false,
                profit_cents: 0,
                latency_ns: self.clock.now_ns() - req.detected_ns,
                error: Some("Halt after filled trades reached"),
            });
        }

        if crate::crypto_safety::is_crypto_league(&pair.league) {
            let allow_unknown = std::env::var("EXEC_ALLOW_UNKNOWN_CRYPTO_STRIKE")
                .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                .unwrap_or(false);
            let poly_strike = if pair.poly_strike_self_referential {
                pair.kalshi_strike
            } else {
                pair.poly_strike
            };
            match crate::crypto_safety::strike_safety(
                req.arb_type,
                pair.kalshi_strike,
                poly_strike,
                allow_unknown,
            ) {
                crate::crypto_safety::StrikeSafety::Safe
                | crate::crypto_safety::StrikeSafety::NotCrypto => {}
                crate::crypto_safety::StrikeSafety::Unknown => {
                    self.emit_reject_event(
                        &trade_id,
                        &req,
                        &pair,
                        0,
                        "strike_unknown",
                        "guard",
                        None,
                    );
                    self.release_in_flight(market_id);
                    return Ok(ExecutionResult {
                        market_id,
                        success: false,
                        profit_cents: 0,
                        latency_ns: self.clock.now_ns() - req.detected_ns,
                        error: Some("strike_unknown"),
                    });
                }
                crate::crypto_safety::StrikeSafety::BadDirection => {
                    self.emit_reject_event(
                        &trade_id,
                        &req,
                        &pair,
                        0,
                        "bad_strike_direction",
                        "guard",
                        Some(serde_json::json!({
                            "kalshi_strike": pair.kalshi_strike,
                            "poly_strike": poly_strike,
                        })),
                    );
                    self.release_in_flight(market_id);
                    return Ok(ExecutionResult {
                        market_id,
                        success: false,
                        profit_cents: 0,
                        latency_ns: self.clock.now_ns() - req.detected_ns,
                        error: Some("bad_strike_direction"),
                    });
                }
            }
        }

        // Calculate profit
        let profit_cents = req.profit_cents();
        let min_profit: i16 = min_profit_for_league(&pair.league);
        // ======================================================
        // DISCORD ALERT (fires when an exec-worthy request exists)
        // ======================================================
        let _min_profit = std::env::var("ALERT_MIN_PROFIT_CENTS")
            .ok()
            .and_then(|v| v.parse::<i16>().ok())
            .unwrap_or(1);
        // Calculate requested contracts from current top-of-book sizes.
        // Sizes are stored as top-of-book quantity (contracts/shares), not notional cents.
        let default_ratio: f64 = std::env::var("EXEC_ORDER_SIZE_RATIO")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.20);
        let base_poly_ratio: f64 = std::env::var("EXEC_ORDER_SIZE_RATIO_POLY")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(default_ratio)
            .clamp(0.0, 1.0);
        let base_kalshi_ratio: f64 = std::env::var("EXEC_ORDER_SIZE_RATIO_KALSHI")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(default_ratio)
            .clamp(0.0, 1.0);

        // Adaptive sizing: adjust ratios based on recent fill rate for this market
        let adaptive_sizing_enabled: bool = std::env::var("EXEC_ADAPTIVE_SIZING")
            .map(|v| v == "1" || v.to_lowercase() == "true")
            .unwrap_or(true);

        let (poly_ratio, kalshi_ratio) = if adaptive_sizing_enabled {
            let fill_rate = self
                .analytics
                .market_fill_rate(&pair.description, 500)
                .or_else(|| self.analytics.league_fill_rate(&pair.league, 1000));

            match fill_rate {
                Some((rate, _count)) if rate > 0.80 => {
                    // High fill rate: scale up ratios (max 2.5x base, capped at 1.0)
                    let multiplier = 1.0 + (rate - 0.80) * 7.5; // 0.80→1.0x, 1.0→2.5x
                    (
                        (base_poly_ratio * multiplier).min(1.0),
                        (base_kalshi_ratio * multiplier).min(1.0),
                    )
                }
                Some((rate, _count)) if rate < 0.30 => {
                    // Low fill rate: scale down ratios (min 0.5x base)
                    let multiplier = 0.5 + (rate / 0.30) * 0.5; // 0→0.5x, 0.30→1.0x
                    (
                        (base_poly_ratio * multiplier).max(0.05),
                        (base_kalshi_ratio * multiplier).max(0.05),
                    )
                }
                _ => (base_poly_ratio, base_kalshi_ratio), // Normal range or no data
            }
        } else {
            (base_poly_ratio, base_kalshi_ratio)
        };

        let market_state = &self.state.markets[market_id as usize];
        let (_poly_yes_ask, _poly_no_ask, poly_yes_size, poly_no_size) = market_state.poly.load();
        let (_kalshi_yes_ask, _kalshi_no_ask, kalshi_yes_size, kalshi_no_size) =
            market_state.kalshi.load();

        let poly_size_at_best = match req.arb_type {
            ArbType::PolyYesKalshiNo => poly_yes_size,
            ArbType::KalshiYesPolyNo => poly_no_size,
            ArbType::PolyOnly => poly_yes_size.min(poly_no_size),
            ArbType::KalshiOnly => 0,
        };
        let kalshi_size_at_best = match req.arb_type {
            ArbType::PolyYesKalshiNo => kalshi_yes_size,
            ArbType::KalshiYesPolyNo => kalshi_no_size,
            ArbType::KalshiOnly => kalshi_yes_size.min(kalshi_no_size),
            ArbType::PolyOnly => 0,
        };

        // Hard cap contracts per execution (live safety) — read first so target_from can use it
        let cap: i64 = std::env::var("MAX_CONTRACTS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(10);

        let target_from = |size: u16, ratio: f64| -> i64 {
            if size == 0 {
                return 0;
            }
            if size == u16::MAX {
                // Feed-level saturation: the real book depth exceeds u16::MAX (65535 contracts).
                // We cannot compute a meaningful ratio target. Return cap directly so the
                // MAX_CONTRACTS limit governs, rather than a bogus 13,000-contract "target".
                return cap;
            }
            let target = ((size as f64) * ratio).ceil() as i64;
            target.max(1).min(size as i64)
        };

        let poly_target = target_from(poly_size_at_best, poly_ratio);
        let kalshi_target = target_from(kalshi_size_at_best, kalshi_ratio);

        let mut max_contracts = match req.arb_type {
            ArbType::PolyOnly => poly_target,
            ArbType::KalshiOnly => kalshi_target,
            _ => poly_target.min(kalshi_target),
        };

        // Minimum contracts floor (override conservative ratio sizing)
        let min_contracts: i64 = std::env::var("MIN_CONTRACTS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(1);

        if max_contracts < min_contracts {
            // Use actual book size as ceiling for the floor (avoid buying more than exists).
            // Note: if size == u16::MAX (saturated), book_limit = 65535 which is fine since
            // min_contracts will always be much smaller.
            let book_limit = match req.arb_type {
                ArbType::PolyOnly => poly_size_at_best as i64,
                ArbType::KalshiOnly => kalshi_size_at_best as i64,
                _ => (poly_size_at_best as i64).min(kalshi_size_at_best as i64),
            };
            max_contracts = min_contracts.min(book_limit);
        }

        if max_contracts > cap {
            max_contracts = cap;
        }

        // Balance gate: never size beyond free cash on either venue. Capital locked in
        // open positions and unsettled fills was causing "not enough balance / allowance"
        // rejections mid-trade, which left the already-filled leg naked.
        // Skipped in dry-run/shadow mode: no money moves, and gating would starve the
        // measurement. Disable with EXEC_BALANCE_GATE=0.
        let balance_gate_enabled = std::env::var("EXEC_BALANCE_GATE")
            .map(|v| v != "0" && !v.eq_ignore_ascii_case("false"))
            .unwrap_or(true)
            && !self.dry_run
            && !self.shadow_mode;
        // Worst-case cost per contract in cents for each venue's leg.
        // (yes_price/no_price already map to the venue legs per ArbType; see
        // ArbOpportunity fee math in types.rs.)
        let (poly_cost_per, kalshi_cost_per): (i64, i64) = match req.arb_type {
            ArbType::PolyYesKalshiNo => (req.yes_price as i64, req.no_price as i64),
            ArbType::KalshiYesPolyNo => (req.no_price as i64, req.yes_price as i64),
            ArbType::PolyOnly => (req.yes_price as i64 + req.no_price as i64, 0),
            ArbType::KalshiOnly => (0, req.yes_price as i64 + req.no_price as i64),
        };

        // Polymarket rejects marketable buys under $1.00 notional, so cheap legs
        // (e.g. 10 contracts @ 7c = $0.70) die later at poly_min_notional. Bump
        // size to the minimum that clears $1, above MAX_CONTRACTS if needed, but
        // bounded by book depth and a worst-case per-leg cost cap so total risk
        // stays comparable to MAX_CONTRACTS at mid prices. The balance gate and
        // paper account still apply after this and remain authoritative.
        let min_notional_bump_enabled = env_bool("EXEC_POLY_MIN_NOTIONAL_BUMP", true);
        if min_notional_bump_enabled
            && max_contracts >= 1
            && poly_cost_per > 0
            && matches!(
                req.arb_type,
                ArbType::PolyYesKalshiNo | ArbType::KalshiYesPolyNo
            )
        {
            let min_needed = min_contracts_for_poly_notional(poly_cost_per, 100);
            if max_contracts < min_needed {
                let max_leg_cost_cents =
                    env_i64("EXEC_MIN_NOTIONAL_BUMP_MAX_LEG_COST_CENTS", 1_500).max(0);
                let book_limit = (poly_size_at_best as i64).min(kalshi_size_at_best as i64);
                let worst_leg_cost = min_needed.saturating_mul(poly_cost_per.max(kalshi_cost_per));
                if min_needed <= book_limit && worst_leg_cost <= max_leg_cost_cents {
                    info!(
                        "[EXEC][SIZING] {} | poly leg {}c/ct: bumped {} → {} contracts to clear Polymarket $1 min notional (worst leg cost {}c)",
                        pair.description, poly_cost_per, max_contracts, min_needed, worst_leg_cost
                    );
                    max_contracts = min_needed;
                } else if crate::crypto_safety::is_crypto_league(&pair.league) {
                    self.emit_reject_event(
                        &trade_id,
                        &req,
                        &pair,
                        max_contracts,
                        "poly_min_notional_size_exceeds_cap",
                        "sizing",
                        Some(serde_json::json!({
                            "poly_price_cents": poly_cost_per,
                            "min_contracts_needed": min_needed,
                            "book_limit": book_limit,
                            "worst_leg_cost_cents": worst_leg_cost,
                            "max_leg_cost_cents": max_leg_cost_cents,
                        })),
                    );
                    self.record_shadow_reject(
                        &req,
                        &pair,
                        max_contracts,
                        "poly_min_notional_size_exceeds_cap",
                        "sizing",
                        profit_cents,
                        None,
                    )
                    .await;
                    self.release_in_flight(market_id);
                    return Ok(ExecutionResult {
                        market_id,
                        success: false,
                        profit_cents: 0,
                        latency_ns: self.clock.now_ns() - req.detected_ns,
                        error: Some("poly_min_notional_size_exceeds_cap"),
                    });
                } else {
                    debug!(
                        "[EXEC][SIZING] {} | poly leg {}c/ct needs {} contracts for $1 min notional but book_limit={} and worst leg cost {}c > cap {}c; leaving size at {}",
                        pair.description, poly_cost_per, min_needed, book_limit, worst_leg_cost, max_leg_cost_cents, max_contracts
                    );
                }
            }
        }

        let fmt_balance = |b: i64| -> String {
            if b == i64::MAX {
                "unknown".to_string()
            } else {
                format!("{}c", b)
            }
        };
        if balance_gate_enabled && max_contracts >= 1 {
            let reserve_pct: f64 = std::env::var("EXEC_BALANCE_RESERVE_PCT")
                .ok()
                .and_then(|v| v.parse::<f64>().ok())
                .unwrap_or(0.10)
                .clamp(0.0, 0.90);

            let affordable = |balance_cents: i64, cost_per: i64| -> i64 {
                if cost_per <= 0 {
                    return i64::MAX; // venue unused: no cap
                }
                if balance_cents == i64::MAX {
                    return 0; // live mode fails closed until the balance endpoint succeeds
                }
                ((balance_cents as f64 * (1.0 - reserve_pct)) as i64) / cost_per
            };

            let poly_balance = self.poly_balance_cents.load(Ordering::Relaxed);
            let kalshi_balance = self.kalshi_balance_cents.load(Ordering::Relaxed);
            let balance_limit = affordable(poly_balance, poly_cost_per)
                .min(affordable(kalshi_balance, kalshi_cost_per));

            if balance_limit < max_contracts {
                if balance_limit < 1 {
                    warn!(
                        "[EXEC] Balance gate: skipping {} — free balance can't fund 1 contract (poly={}@{}c/ct, kalshi={}@{}c/ct)",
                        pair.description, fmt_balance(poly_balance), poly_cost_per,
                        fmt_balance(kalshi_balance), kalshi_cost_per
                    );
                    self.release_in_flight(market_id);
                    return Ok(ExecutionResult {
                        market_id,
                        success: false,
                        profit_cents: 0,
                        latency_ns: self.clock.now_ns() - req.detected_ns,
                        error: Some("Insufficient venue balance"),
                    });
                }
                info!(
                    "[EXEC] Balance gate: {} capped {} → {} contracts (poly_balance={}, kalshi_balance={})",
                    pair.description, max_contracts, balance_limit,
                    fmt_balance(poly_balance), fmt_balance(kalshi_balance)
                );
                max_contracts = balance_limit;
            }
        }

        // Diagnostic: log sizing inputs (after all adjustments so ratio_contracts is the real value)
        info!(
            "[EXEC][SIZING] {} | poly_book={} kalshi_book={} | poly_target={} kalshi_target={} | contracts={}",
            pair.description,
            poly_size_at_best, kalshi_size_at_best,
            poly_target, kalshi_target,
            max_contracts
        );

        // Safety: In test mode, cap position size at 10 contracts
        // Note: Polymarket enforces a $1 minimum order value. At 40¢ per contract,
        // a single contract ($0.40) would be rejected. Using 10 contracts ensures
        // we meet the minimum requirement at any reasonable price level.
        if self.test_mode && max_contracts > 10 {
            warn!(
                "[EXEC] ⚠️ TEST_MODE: Position size capped from {} to 10 contracts",
                max_contracts
            );
            max_contracts = 10;
        }

        if max_contracts < 1 {
            // This is expected frequently on thin books; keep it at debug to avoid log spam.
            debug!(
                "[EXEC] Liquidity fail: {:?} | yes_qty={} no_qty={}",
                req.arb_type, req.yes_size, req.no_size
            );
            self.record_shadow_reject(
                &req,
                &pair,
                max_contracts,
                "insufficient_liquidity",
                "sizing",
                profit_cents,
                None,
            )
            .await;
            self.release_in_flight(market_id);
            return Ok(ExecutionResult {
                market_id,
                success: false,
                profit_cents: 0,
                latency_ns: self.clock.now_ns() - req.detected_ns,
                error: Some("Insufficient liquidity"),
            });
        }

        // Auto-blacklist check: skip markets with too many consecutive failures
        let auto_blacklist_enabled: bool = std::env::var("EXEC_AUTO_BLACKLIST_ENABLED")
            .map(|v| v == "1" || v.to_lowercase() == "true")
            .unwrap_or(true);
        if auto_blacklist_enabled {
            if let Some(remaining) = self.failure_tracker.lock().await.is_blacklisted(market_id) {
                debug!(
                    "[EXEC] Market {} blacklisted for {:.0}s more ({} consecutive failures)",
                    pair.description,
                    remaining.as_secs_f64(),
                    self.failure_tracker.lock().await.failure_count(market_id),
                );
                self.record_shadow_reject(
                    &req,
                    &pair,
                    max_contracts,
                    "auto_blacklisted",
                    "guard",
                    profit_cents,
                    None,
                )
                .await;
                self.emit_reject_event(
                    &trade_id,
                    &req,
                    &pair,
                    max_contracts,
                    "auto_blacklisted",
                    "guard",
                    Some(serde_json::json!({
                        "remaining_secs": remaining.as_secs_f64(),
                    })),
                );
                self.release_in_flight(market_id);
                return Ok(ExecutionResult {
                    market_id,
                    success: false,
                    profit_cents: 0,
                    latency_ns: self.clock.now_ns() - req.detected_ns,
                    error: Some("Auto-blacklisted"),
                });
            }
        }

        // Naked Kalshi position guard — skip if we have unhedged contracts on this ticker
        if self
            .naked_kalshi_tickers
            .lock()
            .await
            .contains(pair.kalshi_market_ticker.as_ref())
        {
            warn!(
                "[EXEC] Skipping {} — naked Kalshi position exists for ticker {}",
                pair.description, pair.kalshi_market_ticker
            );
            self.record_shadow_reject(
                &req,
                &pair,
                max_contracts,
                "naked_kalshi_position",
                "guard",
                profit_cents,
                None,
            )
            .await;
            self.release_in_flight(market_id);
            return Ok(ExecutionResult {
                market_id,
                success: false,
                profit_cents: 0,
                latency_ns: self.clock.now_ns() - req.detected_ns,
                error: Some("Naked Kalshi position exists"),
            });
        }

        // Circuit breaker check
        if let Err(_reason) = self
            .circuit_breaker
            .can_execute(&pair.pair_id, max_contracts)
            .await
        {
            self.record_shadow_reject(
                &req,
                &pair,
                max_contracts,
                "circuit_breaker",
                "guard",
                profit_cents,
                None,
            )
            .await;
            self.release_in_flight(market_id);
            return Ok(ExecutionResult {
                market_id,
                success: false,
                profit_cents: 0,
                latency_ns: self.clock.now_ns() - req.detected_ns,
                error: Some("Circuit breaker"),
            });
        }

        let latency_to_exec = self.clock.now_ns() - req.detected_ns;
        debug!(
            "[EXEC] 🎯 {} | {:?} y={}¢ n={}¢ | profit={}¢ | {}x | {}µs",
            pair.description,
            req.arb_type,
            req.yes_price,
            req.no_price,
            profit_cents,
            max_contracts,
            latency_to_exec / 1000
        );

        // === SINGLE WS SNAPSHOT ===
        // Build execution pricing from the latest in-memory WS state.
        let confirmed = match self.build_confirmed_from_state(
            &req,
            market_id,
            max_contracts,
            min_profit,
        ) {
            Ok(c) => c,
            Err(e) => {
                let reason = e.reason;
                let detail = e.detail;
                let is_noisy = matches!(
                    reason,
                    "profit_low" | "poly_min_notional" | "kalshi_liquidity" | "poly_liquidity"
                );
                if self.should_log_snapshot_fail(market_id, reason).await {
                    if is_noisy {
                        debug!(
                            "[EXEC][DEBUG] Snapshot skipped: {} | market={} type={:?} y={}c n={}c qty={}",
                            reason, pair.description, req.arb_type, req.yes_price, req.no_price, max_contracts
                        );
                    } else {
                        warn!("[EXEC] Snapshot build failed (skipping): {}", reason);
                    }
                } else if is_noisy {
                    // Still emit a lightweight debug line when RUST_LOG=debug for UI sanity checks.
                    debug!(
                        "[EXEC][DEBUG] Snapshot skipped: {} | market={} type={:?} y={}c n={}c qty={}",
                        reason, pair.description, req.arb_type, req.yes_price, req.no_price, max_contracts
                    );
                }
                let _failed_count = self
                    .consecutive_failed_confirmations
                    .fetch_add(1, Ordering::SeqCst)
                    + 1;
                self.record_shadow_reject(
                    &req,
                    &pair,
                    max_contracts,
                    reason,
                    "confirmation",
                    profit_cents,
                    detail.clone(),
                )
                .await;
                self.emit_reject_event(
                    &trade_id,
                    &req,
                    &pair,
                    max_contracts,
                    reason,
                    "confirmation",
                    detail,
                );
                self.release_in_flight(market_id);
                return Ok(ExecutionResult {
                    market_id,
                    success: false,
                    profit_cents: 0,
                    latency_ns: latency_to_exec,
                    error: Some("NOT_CONFIRMED"),
                });
            }
        };

        let order_debug = order_debug_enabled();
        let confirm_at_ms = crate::types::unix_time_ms();
        // Discord alert handled after fills.

        // === PREFLIGHT ANALYTICS: Capture orderbook state before execution ===
        let market_state = &self.state.markets[market_id as usize];
        let poly_yes_depth = market_state.poly.load_yes_depth();
        let poly_no_depth = market_state.poly.load_no_depth();
        let kalshi_yes_depth = market_state.kalshi.load_yes_depth();
        let kalshi_no_depth = market_state.kalshi.load_no_depth();
        let (poly_yes_ask, _poly_no_ask, poly_yes_size, poly_no_size) = market_state.poly.load();
        let (poly_yes_bid, _poly_no_bid) = market_state.poly.load_bids();
        let (kalshi_yes_ask, _kalshi_no_ask, kalshi_yes_size, kalshi_no_size) =
            market_state.kalshi.load();
        let (kalshi_yes_bid, _kalshi_no_bid) = market_state.kalshi.load_bids();

        // Calculate timing metrics
        let now_ms = crate::types::unix_time_ms();
        let kalshi_ws_age_ms = market_state.kalshi_update_age_ms(now_ms);
        let poly_ws_age_ms = market_state.poly_update_age_ms(now_ms);
        let ws_age_ms = match (kalshi_ws_age_ms, poly_ws_age_ms) {
            (Some(k), Some(p)) => Some(k.max(p)),
            _ => None,
        };
        let hour_of_day = chrono::Local::now().hour() as u8;

        // FILLRATE_FILTER_EXPERIMENT_BEGIN
        // Centralized, env-tunable execution filters (venue gating, profit threshold,
        // WS staleness, and liquidity ratios). Disable via env vars if needed.
        //
        // Goal: skip trades with very high failure likelihood without changing
        // position sizing. Defaults are mild; override via env if needed.
        let enable_fillrate_filters = std::env::var("EXEC_ENABLE_FILLRATE_FILTERS")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(true);
        let enable_ws_age_filter = std::env::var("EXEC_ENABLE_WS_AGE_FILTER")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        let enable_poly_only = std::env::var("EXEC_ENABLE_POLY_ONLY")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        let enable_kalshi_only = std::env::var("EXEC_ENABLE_KALSHI_ONLY")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        let max_qty_to_poly_size_ratio: f32 = std::env::var("EXEC_MAX_QTY_TO_POLY_SIZE_RATIO")
            .ok()
            .and_then(|v| v.parse::<f32>().ok())
            .unwrap_or(0.25);
        let max_qty_to_kalshi_size_ratio: f32 = std::env::var("EXEC_MAX_QTY_TO_KALSHI_SIZE_RATIO")
            .ok()
            .and_then(|v| v.parse::<f32>().ok())
            .unwrap_or(0.7);
        let max_ws_age_ms: u64 = std::env::var("EXEC_MAX_WS_AGE_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map(|v| v.clamp(500, 30_000))
            .unwrap_or(5_000);
        let min_depth_5c: u16 = std::env::var("EXEC_MIN_DEPTH_5C")
            .ok()
            .and_then(|v| v.parse::<u16>().ok())
            .unwrap_or(0);
        let max_spread_cents: u16 = std::env::var("EXEC_MAX_SPREAD_CENTS")
            .ok()
            .and_then(|v| v.parse::<u16>().ok())
            .unwrap_or(10);
        let failure_cooldown_secs: u64 = std::env::var("EXEC_FAILURE_COOLDOWN_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(30);

        if matches!(req.arb_type, ArbType::PolyOnly) && !enable_poly_only {
            self.record_shadow_reject(
                &req,
                &pair,
                max_contracts,
                "poly_only_disabled",
                "filter",
                profit_cents,
                None,
            )
            .await;
            self.release_in_flight(market_id);
            return Ok(ExecutionResult {
                market_id,
                success: false,
                profit_cents: 0,
                latency_ns: latency_to_exec,
                error: Some("PolyOnly disabled"),
            });
        }
        if matches!(req.arb_type, ArbType::KalshiOnly) && !enable_kalshi_only {
            self.record_shadow_reject(
                &req,
                &pair,
                max_contracts,
                "kalshi_only_disabled",
                "filter",
                profit_cents,
                None,
            )
            .await;
            self.release_in_flight(market_id);
            return Ok(ExecutionResult {
                market_id,
                success: false,
                profit_cents: 0,
                latency_ns: latency_to_exec,
                error: Some("KalshiOnly disabled"),
            });
        }
        if profit_cents < min_profit {
            self.record_shadow_reject(
                &req,
                &pair,
                max_contracts,
                "profit_below_threshold",
                "filter",
                profit_cents,
                None,
            )
            .await;
            self.release_in_flight(market_id);
            return Ok(ExecutionResult {
                market_id,
                success: false,
                profit_cents: 0,
                latency_ns: latency_to_exec,
                error: Some("Profit below threshold"),
            });
        }

        // Use the correct side sizes for the expected execution leg.
        let poly_size_at_best = match req.arb_type {
            ArbType::PolyYesKalshiNo => poly_yes_size,
            ArbType::KalshiYesPolyNo => poly_no_size,
            ArbType::PolyOnly => poly_yes_size,
            ArbType::KalshiOnly => poly_yes_size,
        };
        let kalshi_size_at_best = match confirmed.kalshi_sell_side {
            "yes" => kalshi_no_size, // selling YES uses YES bid size (stored in no_size)
            "no" => kalshi_yes_size, // selling NO uses NO bid size (stored in yes_size)
            _ => 0,
        };

        // Calculate size ratios (how much of available liquidity we're taking).
        let qty_to_poly_size_ratio = if poly_size_at_best > 0 {
            max_contracts as f32 / poly_size_at_best as f32
        } else {
            f32::MAX
        };
        let qty_to_kalshi_size_ratio = if kalshi_size_at_best > 0 {
            max_contracts as f32 / kalshi_size_at_best as f32
        } else {
            f32::MAX
        };

        if enable_fillrate_filters {
            let is_cross_platform = matches!(
                req.arb_type,
                ArbType::PolyYesKalshiNo | ArbType::KalshiYesPolyNo
            );
            let is_poly_first = !crate::config::is_kalshi_first_league(pair.league.as_ref());
            if enable_ws_age_filter {
                if ws_age_ms.is_none() || ws_age_ms.unwrap_or(u64::MAX) > max_ws_age_ms {
                    let log_detail = self.should_log_detail(market_id).await;
                    if log_detail {
                        if order_debug {
                            info!(
                                "[EXEC][FILLRATE] Skip stale ws: ws_age_ms={:?} (kalshi={:?}ms poly={:?}ms) > max={} (pair={}, type={:?})",
                                ws_age_ms, kalshi_ws_age_ms, poly_ws_age_ms, max_ws_age_ms, pair.description, req.arb_type
                            );
                        } else {
                            info!(
                                "[EXEC] Skip filter: {} reason=stale_ws max={}ms",
                                pair.description, max_ws_age_ms
                            );
                        }
                    }
                    self.record_shadow_reject(
                        &req,
                        &pair,
                        max_contracts,
                        "stale_ws",
                        "filter",
                        profit_cents,
                        None,
                    )
                    .await;
                    self.release_in_flight(market_id);
                    return Ok(ExecutionResult {
                        market_id,
                        success: false,
                        profit_cents: 0,
                        latency_ns: latency_to_exec,
                        error: Some("FILLRATE_FILTER_STALE"),
                    });
                }
            }

            if !matches!(req.arb_type, ArbType::KalshiOnly)
                && max_qty_to_poly_size_ratio > 0.0
                && qty_to_poly_size_ratio > max_qty_to_poly_size_ratio
            {
                let log_detail = self.should_log_detail(market_id).await;
                if log_detail {
                    if order_debug {
                        info!(
                            "[EXEC][FILLRATE] Skip thin poly ask: ratio={:.2} > max={:.2} (pair={}, type={:?})",
                            qty_to_poly_size_ratio, max_qty_to_poly_size_ratio, pair.description, req.arb_type
                        );
                    } else {
                        info!(
                            "[EXEC] Skip filter: {} reason=poly_ratio ratio={:.2} max={:.2}",
                            pair.description, qty_to_poly_size_ratio, max_qty_to_poly_size_ratio
                        );
                    }
                }
                self.record_shadow_reject(
                    &req,
                    &pair,
                    max_contracts,
                    "poly_ratio",
                    "filter",
                    profit_cents,
                    None,
                )
                .await;
                self.release_in_flight(market_id);
                return Ok(ExecutionResult {
                    market_id,
                    success: false,
                    profit_cents: 0,
                    latency_ns: latency_to_exec,
                    error: Some("FILLRATE_FILTER_POLY_RATIO"),
                });
            }

            if is_cross_platform
                && is_poly_first
                && max_qty_to_kalshi_size_ratio > 0.0
                && qty_to_kalshi_size_ratio > max_qty_to_kalshi_size_ratio
            {
                let log_detail = self.should_log_detail(market_id).await;
                if log_detail {
                    if order_debug {
                        info!(
                            "[EXEC][FILLRATE] Skip thin kalshi bid: ratio={:.2} > max={:.2} (pair={}, type={:?})",
                            qty_to_kalshi_size_ratio, max_qty_to_kalshi_size_ratio, pair.description, req.arb_type
                        );
                    } else {
                        info!(
                            "[EXEC] Skip filter: {} reason=kalshi_ratio ratio={:.2} max={:.2}",
                            pair.description,
                            qty_to_kalshi_size_ratio,
                            max_qty_to_kalshi_size_ratio
                        );
                    }
                }
                self.record_shadow_reject(
                    &req,
                    &pair,
                    max_contracts,
                    "kalshi_ratio",
                    "filter",
                    profit_cents,
                    None,
                )
                .await;
                self.release_in_flight(market_id);
                return Ok(ExecutionResult {
                    market_id,
                    success: false,
                    profit_cents: 0,
                    latency_ns: latency_to_exec,
                    error: Some("FILLRATE_FILTER_KALSHI_RATIO"),
                });
            }
            // Depth filter: skip trades where relevant book depth within 5c is too thin
            if min_depth_5c > 0 {
                let (poly_depth, kalshi_depth) = match req.arb_type {
                    ArbType::PolyYesKalshiNo => (poly_yes_depth.depth_5c, kalshi_no_depth.depth_5c),
                    ArbType::KalshiYesPolyNo => (poly_no_depth.depth_5c, kalshi_yes_depth.depth_5c),
                    ArbType::PolyOnly => (poly_yes_depth.depth_5c, u16::MAX),
                    ArbType::KalshiOnly => (u16::MAX, kalshi_yes_depth.depth_5c),
                };
                let min_depth = poly_depth.min(kalshi_depth);
                if min_depth < min_depth_5c {
                    let log_detail = self.should_log_detail(market_id).await;
                    if log_detail {
                        if order_debug {
                            info!(
                                "[EXEC][FILLRATE] Skip thin depth: min_depth_5c={} < {} (poly={}, kalshi={}, pair={}, type={:?})",
                                min_depth, min_depth_5c, poly_depth, kalshi_depth, pair.description, req.arb_type
                            );
                        } else {
                            info!(
                                "[EXEC] Skip filter: {} reason=thin_depth depth={} min={}",
                                pair.description, min_depth, min_depth_5c
                            );
                        }
                    }
                    self.record_shadow_reject(
                        &req,
                        &pair,
                        max_contracts,
                        "thin_depth",
                        "filter",
                        profit_cents,
                        None,
                    )
                    .await;
                    self.release_in_flight(market_id);
                    return Ok(ExecutionResult {
                        market_id,
                        success: false,
                        profit_cents: 0,
                        latency_ns: latency_to_exec,
                        error: Some("FILLRATE_FILTER_THIN_DEPTH"),
                    });
                }
            }

            // Spread filter: skip trades where relevant bid-ask spread is too wide
            if max_spread_cents > 0 {
                let (poly_spread, kalshi_spread) = match req.arb_type {
                    ArbType::PolyYesKalshiNo => (poly_yes_depth.spread, kalshi_no_depth.spread),
                    ArbType::KalshiYesPolyNo => (poly_no_depth.spread, kalshi_yes_depth.spread),
                    ArbType::PolyOnly => (poly_yes_depth.spread, 0),
                    ArbType::KalshiOnly => (0, kalshi_yes_depth.spread),
                };
                let worst_spread = poly_spread.max(kalshi_spread);
                if worst_spread > max_spread_cents {
                    let log_detail = self.should_log_detail(market_id).await;
                    if log_detail {
                        if order_debug {
                            info!(
                                "[EXEC][FILLRATE] Skip wide spread: worst_spread={}c > max={}c (poly={}c, kalshi={}c, pair={}, type={:?})",
                                worst_spread, max_spread_cents, poly_spread, kalshi_spread, pair.description, req.arb_type
                            );
                        } else {
                            info!(
                                "[EXEC] Skip filter: {} reason=wide_spread spread={} max={}",
                                pair.description, worst_spread, max_spread_cents
                            );
                        }
                    }
                    self.record_shadow_reject(
                        &req,
                        &pair,
                        max_contracts,
                        "wide_spread",
                        "filter",
                        profit_cents,
                        None,
                    )
                    .await;
                    self.release_in_flight(market_id);
                    return Ok(ExecutionResult {
                        market_id,
                        success: false,
                        profit_cents: 0,
                        latency_ns: latency_to_exec,
                        error: Some("FILLRATE_FILTER_WIDE_SPREAD"),
                    });
                }
                let dynamic_spread_limit = if max_contracts > 40 {
                    6
                } else if max_contracts > 20 {
                    8
                } else {
                    max_spread_cents
                };
                if worst_spread > dynamic_spread_limit {
                    let log_detail = self.should_log_detail(market_id).await;
                    if log_detail {
                        if order_debug {
                            info!(
                                "[EXEC][FILLRATE] Skip dynamic spread: worst_spread={}c > dynamic_max={}c (poly={}c, kalshi={}c, pair={}, type={:?}, contracts={})",
                                worst_spread, dynamic_spread_limit, poly_spread, kalshi_spread, pair.description, req.arb_type, max_contracts
                            );
                        } else {
                            info!(
                                "[EXEC] Skip filter: {} reason=dynamic_wide_spread spread={} dynamic_max={}",
                                pair.description, worst_spread, dynamic_spread_limit
                            );
                        }
                    }
                    self.record_shadow_reject(
                        &req,
                        &pair,
                        max_contracts,
                        "dynamic_wide_spread",
                        "filter",
                        profit_cents,
                        None,
                    )
                    .await;
                    self.release_in_flight(market_id);
                    return Ok(ExecutionResult {
                        market_id,
                        success: false,
                        profit_cents: 0,
                        latency_ns: latency_to_exec,
                        error: Some("FILLRATE_FILTER_DYNAMIC_WIDE_SPREAD"),
                    });
                }
            }
        }
        // FILLRATE_FILTER_EXPERIMENT_END

        let log_detail = self.should_log_detail(market_id).await;
        if log_detail {
            if order_debug {
                if self.verbose_exec_logs {
                    info!(
                        "[EXEC][DETAIL] ✅ REST-confirmed arb: pair={} type={:?} qty={} profit={}¢ | Poly_REST={}¢ (max={}¢) | Kalshi_REST={}¢ k_fee={}¢ k_side={} k_limit={}¢ (best_bid={}¢)",
                        pair.description,
                        req.arb_type,
                        max_contracts,
                        confirmed.confirmed_profit_cents,
                        confirmed.poly_exec_price_cents,
                        confirmed.poly_max_price_cents,
                        confirmed.kalshi_exec_price_cents,
                        confirmed.kalshi_fee_cents,
                        confirmed.kalshi_sell_side,
                        confirmed.kalshi_sell_limit,
                        confirmed.kalshi_best_bid
                    );
                } else {
                    info!(
                        "[EXEC] ✅Confirmed Arb: {} profit={}¢ qty={} (placing orders)",
                        pair.description, confirmed.confirmed_profit_cents, max_contracts
                    );
                }
            } else {
                let poly_side = match req.arb_type {
                    ArbType::PolyYesKalshiNo => "YES",
                    ArbType::KalshiYesPolyNo => "NO",
                    _ => "YES",
                };
                let kalshi_side = confirmed.kalshi_sell_side.to_ascii_uppercase();
                info!(
                    "[EXEC] ✅Confirmed Arb: {} | P({} - {}¢) K({} - {}¢) qty={} (placing orders)",
                    pair.description,
                    poly_side,
                    confirmed.poly_exec_price_cents,
                    kalshi_side,
                    confirmed.kalshi_best_bid,
                    max_contracts
                );
            }
        }

        let preflight_record = PreflightRecord {
            timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            market: pair.description.to_string(),
            market_tag: Some(pair.league.to_uppercase()),
            arb_type: format!("{:?}", req.arb_type),
            qty_requested: max_contracts,
            // ANALYTICS_EPOCH_BREAK_BEGIN
            // Tag records for before/after analysis.
            analytics_epoch: Some("post_filters".to_string()),
            // ANALYTICS_EPOCH_BREAK_END
            // Poly orderbook snapshots
            poly_ask: OrderbookSnapshot {
                best_price: poly_yes_ask as u16,
                size_at_best: poly_yes_size as u16,
                depth_5c: poly_yes_depth.depth_5c as u32,
                depth_10c: poly_yes_depth.depth_10c as u32,
                num_levels: poly_yes_depth.num_levels,
                spread: poly_yes_depth.spread,
            },
            poly_bid: OrderbookSnapshot {
                best_price: poly_yes_bid as u16,
                size_at_best: poly_no_size as u16, // Using no_size as proxy for bid size
                depth_5c: poly_no_depth.depth_5c as u32,
                depth_10c: poly_no_depth.depth_10c as u32,
                num_levels: poly_no_depth.num_levels,
                spread: poly_no_depth.spread,
            },
            // Kalshi orderbook snapshots
            kalshi_ask: OrderbookSnapshot {
                best_price: kalshi_yes_ask as u16,
                size_at_best: kalshi_yes_size as u16,
                depth_5c: kalshi_yes_depth.depth_5c as u32,
                depth_10c: kalshi_yes_depth.depth_10c as u32,
                num_levels: kalshi_yes_depth.num_levels,
                spread: kalshi_yes_depth.spread,
            },
            kalshi_bid: OrderbookSnapshot {
                best_price: kalshi_yes_bid as u16,
                size_at_best: kalshi_no_size as u16, // Using no_size as proxy for bid size
                depth_5c: kalshi_no_depth.depth_5c as u32,
                depth_10c: kalshi_no_depth.depth_10c as u32,
                num_levels: kalshi_no_depth.num_levels,
                spread: kalshi_no_depth.spread,
            },
            expected_profit: confirmed.confirmed_profit_cents,
            poly_exec_price: confirmed.poly_exec_price_cents as u16,
            kalshi_exec_price: confirmed.kalshi_exec_price_cents as u16,
            // Timing metrics
            ws_age_ms: ws_age_ms.and_then(|v| u32::try_from(v).ok()),
            minutes_to_event: None,
            game_time_remaining_secs: None,
            hour_of_day,
            // Price movement - compare detection prices to current prices
            // For PolyYesKalshiNo: we buy poly ask, sell kalshi bid
            // Positive velocity = arb growing (good), negative = shrinking (bad)
            poly_price_1s_ago: Some(req.yes_price), // Detection price
            kalshi_price_1s_ago: Some(req.no_price), // Detection price
            price_velocity: {
                // Calculate how the arb changed from detection to now
                // Original arb = 100 - poly_ask_detect - kalshi_ask_detect (for the side we're trading)
                // Current arb = 100 - poly_ask_now - kalshi_cost_now
                let detect_cost = req.yes_price as i16 + req.no_price as i16;
                let current_cost = confirmed.poly_exec_price_cents as i16
                    + confirmed.kalshi_exec_price_cents as i16;
                detect_cost - current_cost // positive = arb grew, negative = arb shrank
            },
            // Relative sizing
            qty_to_poly_size_ratio,
            qty_to_kalshi_size_ratio,
            // Outcome fields - filled after execution
            poly_filled: 0,
            poly_filled_exact: None,
            kalshi_filled: 0,
            kalshi_filled_exact: None,
            full_fill: false,
            actual_profit: None,
            outcome: TradeOutcome::OrderFailed,
        };

        // === MAKER-LEG ROUTING (DESIGN-MAKER-V1.md) ===
        // Confirmed opportunities in maker leagues rest on Kalshi instead of
        // taking. All detection/sizing/confirmation above is shared with the
        // taker path — deliberately: the measured EV assumed exactly this
        // detection at exactly these prices.
        if let Some(maker) = &self.maker {
            if maker.cfg().enabled
                && maker.cfg().league_enabled(&pair.league)
                && matches!(
                    req.arb_type,
                    ArbType::PolyYesKalshiNo | ArbType::KalshiYesPolyNo
                )
            {
                let rest_side: &'static str = match req.arb_type {
                    ArbType::PolyYesKalshiNo => "no", // we buy Kalshi NO
                    _ => "yes",                       // KalshiYesPolyNo: we buy Kalshi YES
                };
                let poly_token = match req.arb_type {
                    ArbType::PolyYesKalshiNo => pair.poly_yes_token.to_string(),
                    _ => pair.poly_no_token.to_string(),
                };
                // Maker-specific size cap (the ping-run knob). Capping AFTER
                // confirmation can push the hedge under Poly's $1 min notional;
                // when the capped quantity cannot clear it, reject rather than
                // enter a trade whose hedge order is unplaceable.
                let maker_qty = max_contracts.min(maker.cfg().max_contracts);
                if maker_qty * confirmed.poly_exec_price_cents < 100 {
                    self.release_in_flight_delayed(market_id);
                    return Ok(ExecutionResult {
                        market_id,
                        success: false,
                        profit_cents,
                        latency_ns: latency_to_exec,
                        error: Some("MAKER_QTY_UNDER_MIN_NOTIONAL"),
                    });
                }
                // Live maker placements reserve worst-case cost against the
                // cached balances, mirroring the taker path below.
                if maker.live() && balance_gate_enabled {
                    let kalshi_cost = maker_qty * confirmed.kalshi_exec_price_cents;
                    let poly_cost = maker_qty * confirmed.poly_max_price_cents;
                    if self.kalshi_balance_cents.load(Ordering::Relaxed) != i64::MAX {
                        self.kalshi_balance_cents
                            .fetch_sub(kalshi_cost, Ordering::Relaxed);
                    }
                    if self.poly_balance_cents.load(Ordering::Relaxed) != i64::MAX {
                        self.poly_balance_cents
                            .fetch_sub(poly_cost, Ordering::Relaxed);
                    }
                }
                let maker_req = crate::maker::MakerRestRequest {
                    market_id,
                    league: pair.league.to_string(),
                    description: pair.description.to_string(),
                    kalshi_ticker: pair.kalshi_market_ticker.to_string(),
                    rest_side,
                    rest_price_cents: confirmed.kalshi_exec_price_cents,
                    qty: maker_qty,
                    poly_token,
                    poly_detect_cents: confirmed.poly_exec_price_cents,
                    poly_max_price_cents: confirmed.poly_max_price_cents,
                    poly_fee_bps: req.poly_fee_bps,
                    est_edge_cents: confirmed.confirmed_profit_cents as i64,
                    arb_type: req.arb_type,
                    detected_at_ms: req.detected_at_ms,
                };
                let accepted = maker.try_start(maker_req).await;
                self.release_in_flight_delayed(market_id);
                return Ok(ExecutionResult {
                    market_id,
                    success: accepted,
                    profit_cents,
                    latency_ns: latency_to_exec,
                    error: Some(if accepted {
                        "MAKER_REST"
                    } else {
                        "MAKER_REJECTED"
                    }),
                });
            }
        }

        if self.dry_run || self.shadow_mode {
            if self.shadow_mode {
                info!(
                    "[EXEC] 👻 SHADOW - would execute {} contracts; sampling hedge viability",
                    max_contracts
                );
                self.spawn_shadow_sampler(&req, &pair, max_contracts, profit_cents, &confirmed);
            } else {
                info!(
                    "[EXEC] 🏃 DRY RUN - would execute {} contracts",
                    max_contracts
                );
            }
            self.release_in_flight_delayed(market_id);
            return Ok(ExecutionResult {
                market_id,
                success: true,
                profit_cents,
                latency_ns: latency_to_exec,
                error: Some(if self.shadow_mode {
                    "SHADOW_MODE"
                } else {
                    "DRY_RUN"
                }),
            });
        }

        // Execute both legs concurrently
        let order_submit_at_ms = crate::types::unix_time_ms();
        if order_debug || self.verbose_exec_logs {
            let detected_at_ms = req.detected_at_ms;
            let detect_to_confirm_ms = confirm_at_ms.saturating_sub(detected_at_ms);
            let confirm_to_order_ms = order_submit_at_ms.saturating_sub(confirm_at_ms);
            let detect_to_order_ms = order_submit_at_ms.saturating_sub(detected_at_ms);
            info!(
                "[EXEC][TIMING] {} detect_ms={} confirm_ms={} order_ms={} | d->c={}ms c->o={}ms d->o={}ms",
                pair.description,
                detected_at_ms,
                confirm_at_ms,
                order_submit_at_ms,
                detect_to_confirm_ms,
                confirm_to_order_ms,
                detect_to_order_ms
            );
        }

        // Reserve this trade's worst-case cost against the cached balances so trades in
        // the same refresh window can't all spend the same cash. Done here — not at
        // sizing — because most sized opportunities never reach execution, and
        // deducting for all of them drained the cache within seconds (refresh loop
        // trues the values up every EXEC_BALANCE_REFRESH_SECS).
        if balance_gate_enabled {
            let poly_balance = self.poly_balance_cents.load(Ordering::Relaxed);
            let kalshi_balance = self.kalshi_balance_cents.load(Ordering::Relaxed);
            if poly_balance != i64::MAX && poly_cost_per > 0 {
                self.poly_balance_cents
                    .fetch_sub(max_contracts * poly_cost_per, Ordering::Relaxed);
            }
            if kalshi_balance != i64::MAX && kalshi_cost_per > 0 {
                self.kalshi_balance_cents
                    .fetch_sub(max_contracts * kalshi_cost_per, Ordering::Relaxed);
            }
        }

        let result = self
            .execute_both_legs_async(&trade_id, &req, &pair, max_contracts, &confirmed)
            .await;

        // Release in-flight: use longer failure cooldown if hedge failed, normal delay otherwise
        let hedge_failed = match &result {
            Ok((yes_filled, no_filled, ..)) => {
                let matched = (*yes_filled).min(*no_filled);
                matched == 0 && (*yes_filled > 0 || *no_filled > 0) // one leg filled, other didn't
            }
            Err(_) => true,
        };
        if hedge_failed {
            self.release_in_flight_failure(market_id, failure_cooldown_secs);
        } else {
            self.release_in_flight_delayed(market_id);
        }

        match result {
            // Note: For same-platform arbs (PolyOnly/KalshiOnly), these are YES/NO fills, not platform fills
            Ok((
                yes_filled,
                no_filled,
                yes_cost,
                no_cost,
                yes_order_id,
                no_order_id,
                yes_filled_exact,
                no_filled_exact,
            )) => {
                let matched = yes_filled.min(no_filled);
                let fill_diff = (yes_filled - no_filled).abs();
                let full_fill = yes_filled > 0 && no_filled > 0 && fill_diff <= 1;
                let success = matched > 0;
                let actual_profit = matched as i16 * 100 - (yes_cost + no_cost) as i16;
                let outcome_label = if full_fill {
                    "full_fill"
                } else if yes_filled > 0 || no_filled > 0 {
                    "partial_or_unhedged"
                } else {
                    "no_fill"
                };
                if yes_filled > 0 || no_filled > 0 {
                    self.record_completed_live_attempt(&trade_id, outcome_label);
                }
                self.emit_trade_event(
                    &trade_id,
                    &req,
                    &pair,
                    max_contracts,
                    yes_filled,
                    no_filled,
                    yes_cost,
                    no_cost,
                    &yes_order_id,
                    &no_order_id,
                    actual_profit,
                    outcome_label,
                );
                if !order_debug {
                    if full_fill {
                        info!("[EXEC] ✅{} / {} contracts filled", matched, max_contracts);
                    } else if matched == 0 {
                        info!("[EXEC] ❌Order failed (no fills)");
                    }
                }

                // === Automatic exposure management for mismatched fills ===
                if yes_filled != no_filled && (yes_filled > 0 || no_filled > 0) {
                    let excess = (yes_filled - no_filled).abs();

                    let (leg1_name, leg2_name) = match req.arb_type {
                        ArbType::PolyYesKalshiNo => ("P_yes", "K_no"),
                        ArbType::KalshiYesPolyNo => ("K_yes", "P_no"),
                        ArbType::PolyOnly => ("P_yes", "P_no"),
                        ArbType::KalshiOnly => ("K_yes", "K_no"),
                    };
                    warn!(
                        "[EXEC] ⚠️ Fill mismatch: {}={} {}={} (excess={})",
                        leg1_name, yes_filled, leg2_name, no_filled, excess
                    );
                    if !order_debug {
                        let label = |leg: &str| -> String {
                            match leg {
                                "P_yes" => "Poly YES".to_string(),
                                "P_no" => "Poly NO".to_string(),
                                "K_yes" => "Kalshi YES".to_string(),
                                "K_no" => "Kalshi NO".to_string(),
                                _ => leg.to_string(),
                            }
                        };
                        let excess_leg = if yes_filled > no_filled {
                            label(leg1_name)
                        } else {
                            label(leg2_name)
                        };
                        info!(
                            "[EXEC] ❌Order failed: {} contracts unhedged on {}",
                            excess, excess_leg
                        );
                    }

                    let kalshi = self.kalshi.clone();
                    let poly_async = self.poly_async.clone();
                    let circuit_breaker = self.circuit_breaker.clone();
                    let arb_type = req.arb_type;
                    let yes_price = req.yes_price;
                    let no_price = req.no_price;
                    let poly_yes_token = pair.poly_yes_token.clone();
                    let poly_no_token = pair.poly_no_token.clone();
                    let kalshi_ticker = pair.kalshi_market_ticker.clone();
                    // Current best bids (sell prices) for safe auto-close
                    let market_state = &self.state.markets[market_id as usize];
                    let (poly_yes_bid, poly_no_bid) = market_state.poly.load_bids();
                    let (kalshi_yes_bid, kalshi_no_bid) = market_state.kalshi.load_bids();
                    let use_new_close_logic =
                        crate::config::is_kalshi_first_league(pair.league.as_ref())
                            || crate::config::is_simultaneous_league(pair.league.as_ref());

                    let original_cost_per_contract = if yes_filled > no_filled {
                        if yes_filled > 0 {
                            yes_cost / yes_filled
                        } else {
                            0
                        }
                    } else {
                        if no_filled > 0 {
                            no_cost / no_filled
                        } else {
                            0
                        }
                    };

                    tokio::spawn(async move {
                        Self::auto_close_background(
                            kalshi,
                            poly_async,
                            circuit_breaker,
                            arb_type,
                            yes_filled,
                            no_filled,
                            yes_price,
                            no_price,
                            poly_yes_token,
                            poly_no_token,
                            kalshi_ticker,
                            original_cost_per_contract,
                            poly_yes_bid,
                            poly_no_bid,
                            kalshi_yes_bid,
                            kalshi_no_bid,
                            use_new_close_logic,
                        )
                        .await;
                    });
                }

                // Discord alert with comprehensive P&L tracking
                if !self.dry_run && (yes_filled > 0 || no_filled > 0) {
                    let (leg1_name, leg2_name) = match req.arb_type {
                        ArbType::PolyYesKalshiNo => ("Poly YES", "Kalshi NO"),
                        ArbType::KalshiYesPolyNo => ("Kalshi YES", "Poly NO"),
                        ArbType::PolyOnly => ("Poly YES", "Poly NO"),
                        ArbType::KalshiOnly => ("Kalshi YES", "Kalshi NO"),
                    };

                    // Determine position status and calculate accurate P&L
                    let msg = if full_fill {
                        // FULLY HEDGED - guaranteed profit
                        let hedge_ratio =
                            (yes_filled.min(no_filled) as f64) / (yes_filled.max(no_filled) as f64);
                        let status_emoji = if hedge_ratio >= 0.95 { "✅" } else { "⚠️" };

                        format!(
                            "{}FULLY HEDGED POSITION
📊 Market: {}
🎯 Strategy: {:?}

💰 PROFIT LOCKED IN
  Matched: {}/{} contracts ({:.1}% hedge ratio)
  Total cost: {}¢ ({}={} + {}={})
  Max payout: {}¢ (one side wins $1.00)
  Guaranteed profit: {}¢ {}

📋 Fill Details:
  {} filled {} @{:.2}¢ avg (order: {})
  {} filled {} @{:.2}¢ avg (order: {})

Expected vs Actual: {}¢ → {}¢",
                            status_emoji,
                            pair.description,
                            req.arb_type,
                            matched,
                            max_contracts,
                            hedge_ratio * 100.0,
                            yes_cost + no_cost,
                            leg1_name,
                            yes_cost,
                            leg2_name,
                            no_cost,
                            matched * 100,
                            actual_profit,
                            if actual_profit >= min_profit {
                                "✅"
                            } else {
                                "⚠️ BELOW TARGET"
                            },
                            leg1_name,
                            yes_filled,
                            if yes_filled > 0 {
                                yes_cost as f64 / yes_filled as f64
                            } else {
                                0.0
                            },
                            yes_order_id,
                            leg2_name,
                            no_filled,
                            if no_filled > 0 {
                                no_cost as f64 / no_filled as f64
                            } else {
                                0.0
                            },
                            no_order_id,
                            confirmed.confirmed_profit_cents,
                            actual_profit
                        )
                    } else if yes_filled > 0 && no_filled > 0 {
                        let hedge_ratio =
                            (yes_filled.min(no_filled) as f64) / (yes_filled.max(no_filled) as f64);
                        let excess_leg = if yes_filled > no_filled {
                            leg1_name
                        } else {
                            leg2_name
                        };

                        format!(
                            "HEDGE MISMATCH
Market: {}
Strategy: {:?}

PARTIAL HEDGE
  Matched: {}/{} contracts ({:.1}% hedge ratio)
  Excess: {} contracts on {}
  Total cost: {}c ({}={}c + {}={}c)

Fill Details:
  {} filled {} @{}c avg (order: {})
  {} filled {} @{}c avg (order: {})

Expected vs Actual: {}c -> {}c",
                            pair.description,
                            req.arb_type,
                            matched,
                            max_contracts,
                            hedge_ratio * 100.0,
                            fill_diff,
                            excess_leg,
                            yes_cost + no_cost,
                            leg1_name,
                            yes_cost,
                            leg2_name,
                            no_cost,
                            leg1_name,
                            yes_filled,
                            if yes_filled > 0 {
                                yes_cost as f64 / yes_filled as f64
                            } else {
                                0.0
                            },
                            yes_order_id,
                            leg2_name,
                            no_filled,
                            if no_filled > 0 {
                                no_cost as f64 / no_filled as f64
                            } else {
                                0.0
                            },
                            no_order_id,
                            confirmed.confirmed_profit_cents,
                            actual_profit
                        )
                    } else if yes_filled > 0 || no_filled > 0 {
                        // PARTIALLY FILLED - check if adaptive hedging kicked in
                        let filled = yes_filled.max(no_filled);
                        let cost = if yes_filled > no_filled {
                            yes_cost
                        } else {
                            no_cost
                        };
                        let avg_price = if filled > 0 { (cost * 100) / filled } else { 0 };
                        let side = if yes_filled > no_filled {
                            leg1_name
                        } else {
                            leg2_name
                        };
                        let order_id = if yes_filled > no_filled {
                            &yes_order_id
                        } else {
                            &no_order_id
                        };

                        // Check if this triggered adaptive hedging
                        let adaptive_status = if order_id.contains("MONITOR_ACTIVE") {
                            format!("🎯 ADAPTIVE: Holding >75¢ position (monitoring for 5min)")
                        } else if order_id.contains("DUMP_SUCCESS") {
                            format!("🔻 ADAPTIVE: Position dumped at market price")
                        } else if order_id.contains("DUMP_FAILED") {
                            format!("⚠️ ADAPTIVE: Failed to dump, holding unhedged")
                        } else if order_id.contains("DIRECTIONAL_HOLD") {
                            format!("🎯 ADAPTIVE: Holding as directional bet")
                        } else {
                            format!("⏳ Attempting to hedge or dump...")
                        };

                        let max_win = (100 * filled) - cost;
                        let max_loss = cost;

                        format!(
                            "⚠️ UNHEDGED POSITION
📊 Market: {}
🎯 Strategy: {:?}

🔓 POSITION OPENED (SINGLE LEG)
  Filled: {} contracts on {}
  Entry: {:.2}¢ avg (total cost: {}¢)
  Status: {}

💰 RISK/REWARD:
  Max profit: +{}¢ (if {} side wins)
  Max loss: -{}¢ (if {} side loses)
  Breakeven: Position worth {}¢

📋 Fill Details:
  {} filled {} @{:.2}¢ avg (order: {})
  Other leg: FAILED TO FILL

⚡ Next Steps: {}",
                            pair.description,
                            req.arb_type,
                            filled,
                            side,
                            avg_price as f64 / 100.0,
                            cost,
                            if avg_price > 75 {
                                "FAVORED (>75¢)"
                            } else {
                                "UNFAVORED (≤75¢)"
                            },
                            max_win,
                            side,
                            max_loss,
                            side,
                            cost,
                            side,
                            filled,
                            if filled > 0 {
                                cost as f64 / filled as f64
                            } else {
                                0.0
                            },
                            order_id,
                            adaptive_status
                        )
                    } else {
                        // Should not happen but include for completeness
                        format!(
                            "❌ EXECUTION ERROR
📊 Market: {}
Status: Both legs failed to fill
Type: {:?}",
                            pair.description, req.arb_type
                        )
                    };

                    discord_alert(&msg).await;
                }

                if success {
                    // Reset failed confirmation counter on successful execution
                    self.consecutive_failed_confirmations
                        .store(0, Ordering::SeqCst);

                    self.circuit_breaker
                        .record_success(
                            &pair.pair_id,
                            matched,
                            matched,
                            actual_profit as f64 / 100.0,
                        )
                        .await;
                }

                if matched > 0 {
                    let (platform1, side1, platform2, side2) = match req.arb_type {
                        ArbType::PolyYesKalshiNo => ("polymarket", "yes", "kalshi", "no"),
                        ArbType::KalshiYesPolyNo => ("kalshi", "yes", "polymarket", "no"),
                        ArbType::PolyOnly => ("polymarket", "yes", "polymarket", "no"),
                        ArbType::KalshiOnly => ("kalshi", "yes", "kalshi", "no"),
                    };

                    self.position_channel.record_fill(FillRecord::new(
                        &pair.pair_id,
                        &pair.description,
                        platform1,
                        side1,
                        matched as f64,
                        yes_cost as f64 / 100.0 / yes_filled.max(1) as f64,
                        0.0,
                    ));
                    self.position_channel.record_fill(FillRecord::new(
                        &pair.pair_id,
                        &pair.description,
                        platform2,
                        side2,
                        matched as f64,
                        no_cost as f64 / 100.0 / no_filled.max(1) as f64,
                        0.0,
                    ));
                }

                // === PREFLIGHT ANALYTICS: Record outcome ===
                let (poly_filled_final, kalshi_filled_final) = match req.arb_type {
                    ArbType::PolyYesKalshiNo => (yes_filled, no_filled),
                    ArbType::KalshiYesPolyNo => (no_filled, yes_filled),
                    ArbType::PolyOnly | ArbType::KalshiOnly => (yes_filled, no_filled),
                };
                let (poly_filled_exact, kalshi_filled_exact) = match req.arb_type {
                    ArbType::PolyYesKalshiNo => (yes_filled_exact, no_filled_exact),
                    ArbType::KalshiYesPolyNo => (no_filled_exact, yes_filled_exact),
                    ArbType::PolyOnly | ArbType::KalshiOnly => (yes_filled_exact, no_filled_exact),
                };
                let outcome = if full_fill {
                    TradeOutcome::FullFill
                } else if poly_filled_final > 0 && kalshi_filled_final == 0 {
                    TradeOutcome::KalshiFailed
                } else if poly_filled_final > 0
                    && kalshi_filled_final > 0
                    && kalshi_filled_final < poly_filled_final
                {
                    TradeOutcome::PartialKalshi
                } else if kalshi_filled_final > 0 && poly_filled_final == 0 {
                    TradeOutcome::PolyFailed
                } else if kalshi_filled_final > 0
                    && poly_filled_final > 0
                    && poly_filled_final < kalshi_filled_final
                {
                    TradeOutcome::PartialPoly
                } else {
                    TradeOutcome::OrderFailed
                };

                let mut final_record = preflight_record.clone();
                final_record.poly_filled = poly_filled_final;
                final_record.kalshi_filled = kalshi_filled_final;
                final_record.poly_filled_exact = if poly_filled_exact > 0.0 {
                    Some(poly_filled_exact)
                } else {
                    None
                };
                final_record.kalshi_filled_exact = if kalshi_filled_exact > 0.0 {
                    Some(kalshi_filled_exact)
                } else {
                    None
                };
                final_record.full_fill = full_fill;
                final_record.actual_profit = if matched > 0 {
                    Some(actual_profit as i64)
                } else {
                    None
                };
                final_record.outcome = outcome;
                self.analytics.record(final_record);

                // Auto-blacklist: track successes and failures
                if success {
                    self.failure_tracker.lock().await.record_success(market_id);
                } else {
                    let cooldown = self.failure_tracker.lock().await.record_failure(market_id);
                    let fail_count = self.failure_tracker.lock().await.failure_count(market_id);
                    if !cooldown.is_zero() {
                        warn!(
                            "[EXEC] Auto-blacklist: {} blacklisted for {:.0}s ({} consecutive failures)",
                            pair.description, cooldown.as_secs_f64(), fail_count
                        );
                        discord_alert(&format!(
                            "Auto-blacklist: {} blacklisted for {:.0}s ({} failures)",
                            pair.description,
                            cooldown.as_secs_f64(),
                            fail_count
                        ))
                        .await;
                    }
                }

                Ok(ExecutionResult {
                    market_id,
                    success,
                    profit_cents: actual_profit,
                    latency_ns: self.clock.now_ns() - req.detected_ns,
                    error: if success {
                        None
                    } else {
                        Some("Partial/no fill")
                    },
                })
            }
            Err(e) => {
                // Surface the real execution error — previously discarded as `_e`,
                // which left "Execution failed" with no diagnosable cause.
                let err_msg = e.to_string();
                warn!(
                    "[EXEC] ❌ execution error for {} ({:?}): {:#}",
                    pair.description, req.arb_type, e
                );
                // === PREFLIGHT ANALYTICS: Record error outcome ===
                let mut final_record = preflight_record.clone();
                final_record.outcome = TradeOutcome::OrderFailed;
                self.analytics.record(final_record);

                let neutral_error = crate::crypto_safety::is_neutral_reject(&err_msg)
                    || err_msg.contains("below minimum notional")
                    || err_msg.contains("poly_min_notional")
                    || err_msg.contains("strike_unknown")
                    || err_msg.contains("bad_strike_direction");

                self.emit_reject_event(
                    &trade_id,
                    &req,
                    &pair,
                    max_contracts,
                    if neutral_error {
                        "neutral_execution_reject"
                    } else {
                        "execution_error"
                    },
                    "execution",
                    Some(serde_json::json!({ "error": err_msg.clone() })),
                );

                // Auto-blacklist: record only venue/execution errors as failures.
                if !neutral_error {
                    let cooldown = self.failure_tracker.lock().await.record_failure(market_id);
                    if !cooldown.is_zero() {
                        let fail_count = self.failure_tracker.lock().await.failure_count(market_id);
                        warn!(
                            "[EXEC] Auto-blacklist: {} blacklisted for {:.0}s ({} failures, error)",
                            pair.description,
                            cooldown.as_secs_f64(),
                            fail_count
                        );
                    }
                } else {
                    debug!(
                        "[EXEC] Neutral execution reject for {} did not count toward blacklist: {}",
                        pair.description, err_msg
                    );
                }

                if !neutral_error {
                    self.circuit_breaker.record_error().await;
                }
                Ok(ExecutionResult {
                    market_id,
                    success: false,
                    profit_cents: 0,
                    latency_ns: self.clock.now_ns() - req.detected_ns,
                    error: Some("Execution failed"),
                })
            }
        }
    }

    fn build_confirmed_from_state(
        &self,
        req: &FastExecutionRequest,
        market_id: u16,
        contracts: i64,
        exec_min_profit: i16,
    ) -> std::result::Result<ConfirmedOpportunity, SnapshotReject> {
        let market = &self.state.markets[market_id as usize];
        let poly_fee_bps = market
            .pair()
            .map(|p| crate::types::poly_fee_bps_for_pair(&p))
            .unwrap_or(0);

        let (kalshi_yes_bid, kalshi_no_bid) = market.kalshi.load_bids();
        let (_kalshi_yes_ask, _kalshi_no_ask, kalshi_yes_size, kalshi_no_size) =
            market.kalshi.load();

        let (kalshi_sell_side, kalshi_bid, kalshi_size) = match req.arb_type {
            ArbType::PolyYesKalshiNo => ("yes", kalshi_yes_bid, kalshi_yes_size),
            ArbType::KalshiYesPolyNo => ("no", kalshi_no_bid, kalshi_no_size),
            _ => return Err(SnapshotReject::bare("unsupported_arb_type")),
        };

        let min_depth = exec_min_kalshi_depth();
        if kalshi_size < min_depth {
            return Err(SnapshotReject {
                reason: "kalshi_min_depth",
                detail: Some(serde_json::json!({
                    "kalshi_bid_size": kalshi_size,
                    "min_depth_required": min_depth,
                })),
            });
        }
        if kalshi_size < contracts as u16 {
            return Err(SnapshotReject::bare("kalshi_liquidity"));
        }

        let kalshi_exec_price_cents: i64 = (100 - kalshi_bid as i64).clamp(1, 99);
        let kalshi_fee_cents: i64 = crate::types::kalshi_fee_cents(kalshi_bid) as i64;

        let (poly_yes_ask, poly_no_ask, poly_yes_size, poly_no_size) = market.poly.load();
        let (poly_ask, poly_size) = match req.arb_type {
            ArbType::PolyYesKalshiNo => (poly_yes_ask, poly_yes_size),
            ArbType::KalshiYesPolyNo => (poly_no_ask, poly_no_size),
            _ => return Err(SnapshotReject::bare("unsupported_arb_type")),
        };

        if poly_size < contracts as u16 {
            return Err(SnapshotReject::bare("poly_liquidity"));
        }

        let poly_exec_price_cents = poly_ask as i64;
        let poly_notional_cents = contracts * poly_exec_price_cents;
        if poly_notional_cents < 100 {
            return Err(SnapshotReject {
                reason: "poly_min_notional",
                detail: Some(serde_json::json!({
                    "poly_price_cents": poly_exec_price_cents,
                    "contracts": contracts,
                    "poly_notional_cents": poly_notional_cents,
                    "poly_min_notional_cents": 100,
                    "min_contracts_needed": min_contracts_for_poly_notional(poly_exec_price_cents, 100),
                })),
            });
        }

        let poly_fee_cents =
            crate::types::poly_fee_cents(poly_exec_price_cents as u16, poly_fee_bps) as i64;
        let total_cost =
            poly_exec_price_cents + kalshi_exec_price_cents + kalshi_fee_cents + poly_fee_cents;
        let confirmed_profit_cents: i16 = (100 - total_cost) as i16;
        if confirmed_profit_cents < exec_min_profit {
            return Err(SnapshotReject::bare("profit_low"));
        }

        let guaranteed_min_profit_cents = exec_guaranteed_min_profit_cents(exec_min_profit);
        let mut slippage_buffer =
            (confirmed_profit_cents as i64 - guaranteed_min_profit_cents).max(0);
        if let Some(max_slip) = exec_max_poly_slippage_cents() {
            slippage_buffer = slippage_buffer.min(max_slip);
        }
        let poly_max_price_cents = (poly_exec_price_cents + slippage_buffer).clamp(1, 99);

        Ok(ConfirmedOpportunity {
            confirmed_profit_cents,
            poly_exec_price_cents,
            poly_max_price_cents,
            kalshi_exec_price_cents,
            kalshi_fee_cents,
            kalshi_sell_side,
            kalshi_sell_limit: kalshi_bid as i64,
            kalshi_best_bid: kalshi_bid as i64,
        })
    }

    async fn execute_both_legs_async(
        &self,
        trade_id: &str,
        req: &FastExecutionRequest,
        pair: &MarketPair,
        contracts: i64,
        confirmed: &ConfirmedOpportunity,
    ) -> Result<(i64, i64, i64, i64, String, String, f64, f64)> {
        match req.arb_type {
            // === CROSS-PLATFORM: Poly YES + Kalshi NO ===
            ArbType::PolyYesKalshiNo => {
                if crate::config::is_simultaneous_league(pair.league.as_ref()) {
                    // Simultaneous mode: fire both legs at once, split confirmed profit as slippage.
                    let profit_gap = confirmed.confirmed_profit_cents.max(0) as i64;
                    let slippage_half = profit_gap / 2;
                    let poly_price_to_use =
                        (confirmed.poly_exec_price_cents + slippage_half).clamp(1, 99) as u16;
                    let poly_notional = (contracts as f64) * (poly_price_to_use as f64) / 100.0;
                    if poly_notional < 1.0 {
                        return Err(anyhow!(
                "Polymarket order below minimum notional: notional=${:.4}, price_cents={}, qty={}",
                poly_notional, poly_price_to_use, contracts
            ));
                    }
                    let kalshi_cost_limit =
                        (confirmed.kalshi_exec_price_cents + slippage_half).clamp(1, 99);
                    let kalshi_simul_limit = (100 - kalshi_cost_limit).clamp(1, 99);

                    let poly_dry_run = std::env::var("POLY_DRY_RUN")
                        .map(|v| v == "1" || v.to_lowercase() == "true")
                        .unwrap_or(false);
                    let kalshi_dry_run = std::env::var("KALSHI_DRY_RUN")
                        .map(|v| v == "1" || v.to_lowercase() == "true")
                        .unwrap_or(false);

                    let poly_fut = async {
                        let mut poly_fill_for_reconcile: Option<
                            crate::polymarket_clob::PolyFillAsync,
                        > = None;
                        let (poly_filled, poly_cost, poly_order_id, poly_filled_exact) =
                            if poly_dry_run {
                                info!(
                                    "[EXEC][POLY] DRY RUN - would BUY YES @{:.4} x{} (token={})",
                                    cents_to_price(poly_price_to_use),
                                    contracts,
                                    pair.poly_yes_token
                                );
                                let simulated_cost = (poly_price_to_use as i64) * contracts;
                                (
                                    contracts,
                                    simulated_cost,
                                    format!("DRY_RUN_YES_{}", contracts),
                                    contracts as f64,
                                )
                            } else {
                                match self
                                    .poly_async
                                    .buy_fok(
                                        &pair.poly_yes_token,
                                        cents_to_price(poly_price_to_use),
                                        contracts as f64,
                                    )
                                    .await
                                {
                                    Ok(fill) => {
                                        let raw_filled = fill.filled_size;
                                        let hedged_qty = hedge_qty_from_fill(raw_filled);
                                        let order_id = fill.order_id.clone();

                                        let estimated_cost_cents =
                                            (confirmed.poly_exec_price_cents as f64 * raw_filled)
                                                as i64;
                                        let poly_reported_cost_cents =
                                            (fill.fill_cost * 100.0) as i64;

                                        let cost_cents = if fill.fill_cost_is_actual {
                                            poly_reported_cost_cents
                                        } else if (estimated_cost_cents as f64
                                            - poly_reported_cost_cents as f64)
                                            .abs()
                                            / poly_reported_cost_cents as f64
                                            > 0.20
                                        {
                                            estimated_cost_cents.max(poly_reported_cost_cents)
                                        } else {
                                            estimated_cost_cents
                                        };

                                        if fill.fill_cost_is_actual
                                            && estimated_cost_cents != poly_reported_cost_cents
                                        {
                                            info!(
                                "[EXEC][POLY] Actual fill cost reconciled: WS_estimate={}c actual={}c",
                                estimated_cost_cents, poly_reported_cost_cents
                            );
                                        }

                                        if !fill.fill_cost_is_actual
                                            && estimated_cost_cents != poly_reported_cost_cents
                                        {
                                            warn!(
                                "[EXEC][POLY] Cost mismatch: WS_estimate={}c Poly_reported={}c (using {}c)",
                                estimated_cost_cents, poly_reported_cost_cents, cost_cents
                            );
                                        }

                                        if raw_filled > contracts as f64 + 0.001 {
                                            warn!(
                                "[EXEC][POLY] Over-fill detected: requested={} filled={:.6} -> hedging={} (over-fill={:.6} contracts)",
                                contracts, raw_filled, hedged_qty, raw_filled - contracts as f64
                            );
                                        } else {
                                            let hedge_diff = hedged_qty as f64 - raw_filled;
                                            if hedge_diff.abs() > 0.001 {
                                                let label = if hedge_diff > 0.0 {
                                                    "over-hedge"
                                                } else {
                                                    "under-hedge"
                                                };
                                                warn!(
                                    "[EXEC][POLY] Fractional fill: filled={:.6} -> hedging={} ({}={:.6} contracts)",
                                    raw_filled, hedged_qty, label, hedge_diff.abs()
                                );
                                            }
                                        }

                                        poly_fill_for_reconcile = Some(fill);
                                        (hedged_qty, cost_cents, order_id, raw_filled)
                                    }
                                    Err(e) => {
                                        warn!("[EXEC][POLY] order error: {}", e);
                                        (0, 0, String::new(), 0.0)
                                    }
                                }
                            };
                        (
                            poly_filled,
                            poly_cost,
                            poly_order_id,
                            poly_filled_exact,
                            poly_fill_for_reconcile,
                        )
                    };

                    let kalshi_fut = async {
                        if kalshi_dry_run {
                            info!(
                                "[EXEC][KALSHI] DRY RUN - would SELL {} @{}c x{} (ticker={})",
                                confirmed.kalshi_sell_side,
                                kalshi_simul_limit,
                                contracts,
                                pair.kalshi_market_ticker
                            );
                            let simulated_cost = (100 - kalshi_simul_limit) * contracts;
                            (contracts, simulated_cost, format!("DRY_RUN_{}", contracts))
                        } else {
                            match self
                                .kalshi
                                .sell_ioc(
                                    &pair.kalshi_market_ticker,
                                    confirmed.kalshi_sell_side,
                                    kalshi_simul_limit,
                                    contracts,
                                )
                                .await
                            {
                                Ok(resp) => {
                                    info!(
                            "[EXEC][KALSHI] simul response: status={} filled={} remaining={:?} order_id={}",
                            resp.order.status,
                            resp.order.filled_count(),
                            resp.order.remaining_count_val(),
                            resp.order.order_id
                                    );
                                    let filled = resp.order.filled_count();
                                    let cost =
                                        crate::crypto_safety::kalshi_sell_economic_cost_cents(
                                            filled,
                                            resp.order.total_fill_cost_cents(),
                                        );
                                    (filled, cost, resp.order.order_id)
                                }
                                Err(e) => {
                                    warn!("[EXEC][KALSHI] simul order error: {}", e);
                                    (0, 0, String::new())
                                }
                            }
                        }
                    };

                    let (poly_res, kalshi_res) = tokio::join!(poly_fut, kalshi_fut);
                    let (
                        poly_filled,
                        poly_cost,
                        poly_order_id,
                        _poly_filled_exact,
                        poly_fill_for_reconcile,
                    ) = poly_res;
                    let (kalshi_filled, kalshi_cost, kalshi_order_id) = kalshi_res;

                    let (poly_filled, poly_cost, poly_filled_exact) = self
                        .reconcile_poly_for_reporting(
                            poly_fill_for_reconcile,
                            poly_filled,
                            poly_cost,
                        )
                        .await;

                    return Ok((
                        poly_filled,
                        kalshi_filled,
                        poly_cost,
                        kalshi_cost,
                        poly_order_id,
                        kalshi_order_id,
                        poly_filled_exact.unwrap_or(poly_filled as f64),
                        kalshi_filled as f64,
                    ));
                }

                if crate::config::is_kalshi_first_league(pair.league.as_ref()) {
                    // UCL_KALSHI_FIRST_BEGIN
                    // For UCL, place Kalshi first (higher liquidity) and hedge on Poly based on actual Kalshi fill.
                    let poly_max_price_cents = confirmed.poly_max_price_cents.clamp(1, 99) as i64;
                    // Min-notional floor for the eventual Poly hedge, checked BEFORE the Kalshi
                    // leg opens. Polymarket hard-rejects marketable buys under $1.00; with small
                    // sizing a *partial* Kalshi fill on cheap contracts can drop the hedge below
                    // that and force a paid unwind. Raise EXEC_KALSHI_FIRST_MIN_NOTIONAL_CENTS
                    // (default 100 = $1.00) to add headroom for partial fills.
                    let min_notional_cents: i64 =
                        std::env::var("EXEC_KALSHI_FIRST_MIN_NOTIONAL_CENTS")
                            .ok()
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(100)
                            .max(100);
                    let poly_notional = (contracts as f64) * (poly_max_price_cents as f64) / 100.0;
                    if (contracts * poly_max_price_cents) < min_notional_cents {
                        return Err(anyhow!(
                "Polymarket order below minimum notional: notional=${:.4} (floor=${:.2}), price_cents={}, qty={}",
                poly_notional, min_notional_cents as f64 / 100.0, poly_max_price_cents, contracts
            ));
                    }

                    // PRE-CHECK: Re-read Poly book depth before committing Kalshi capital.
                    // The confirmation snapshot may be stale by the time we execute.
                    {
                        let market_state = &self.state.markets[req.market_id as usize];
                        let (_poly_yes_ask, _poly_no_ask, poly_yes_size, _poly_no_size) =
                            market_state.poly.load();
                        let live_poly_size = poly_yes_size as i64;
                        if live_poly_size < contracts {
                            warn!(
                    "[EXEC][KALSHI-FIRST] ❌ Poly YES book too thin: live_size={} < contracts={} → aborting before Kalshi",
                    live_poly_size, contracts
                );
                            return Err(anyhow!("kalshi_first_poly_book_thin"));
                        }
                    }

                    let kalshi_dry_run = std::env::var("KALSHI_DRY_RUN")
                        .map(|v| v == "1" || v.to_lowercase() == "true")
                        .unwrap_or(false);

                    let (kalshi_filled, kalshi_cost, kalshi_order_id) = if kalshi_dry_run {
                        info!(
                            "[EXEC][KALSHI] DRY RUN - would SELL {} @{}c x{} (ticker={})",
                            confirmed.kalshi_sell_side,
                            confirmed.kalshi_sell_limit,
                            contracts,
                            pair.kalshi_market_ticker
                        );
                        let simulated_cost = (100 - confirmed.kalshi_sell_limit) * contracts;
                        (contracts, simulated_cost, format!("DRY_RUN_{}", contracts))
                    } else {
                        match self
                            .kalshi
                            .sell_ioc(
                                &pair.kalshi_market_ticker,
                                confirmed.kalshi_sell_side,
                                confirmed.kalshi_sell_limit,
                                contracts,
                            )
                            .await
                        {
                            Ok(resp) => {
                                info!(
                        "[EXEC][KALSHI] first leg response: status={} filled={} remaining={:?} order_id={}",
                        resp.order.status,
                        resp.order.filled_count(),
                        resp.order.remaining_count_val(),
                        resp.order.order_id
                                );
                                let filled = resp.order.filled_count();
                                let cost = crate::crypto_safety::kalshi_sell_economic_cost_cents(
                                    filled,
                                    resp.order.total_fill_cost_cents(),
                                );
                                (filled, cost, resp.order.order_id)
                            }
                            Err(e) => {
                                warn!("[EXEC][KALSHI] first leg order error: {}", e);
                                (0, 0, String::new())
                            }
                        }
                    };

                    if kalshi_filled <= 0 {
                        return Ok((0, 0, 0, 0, String::new(), kalshi_order_id, 0.0, 0.0));
                    }

                    let min_profit: i16 = min_profit_for_league(&pair.league);

                    let kalshi_cost_per_contract =
                        crate::crypto_safety::avg_cost_ceil(kalshi_cost, kalshi_filled);
                    let poly_price_to_use = crate::crypto_safety::poly_hedge_price_from_kalshi_cost(
                        kalshi_cost_per_contract,
                        min_profit as i64,
                    ) as u16;

                    let poly_notional = (kalshi_filled as f64) * (poly_price_to_use as f64) / 100.0;
                    if poly_notional < 1.0 {
                        warn!(
                "[EXEC][UCL] Poly min notional failed after Kalshi fill: notional=${:.4} < $1.00 (price={}c qty={})",
                poly_notional, poly_price_to_use, kalshi_filled
            );
                        // Immediately sell the contracts we hold to unwind.
                        // "sell YES" = bought NO at (100-sell_limit)c. Unwind = sell NO. And vice versa.
                        let unwind_side: &'static str = if confirmed.kalshi_sell_side == "yes" {
                            "no"
                        } else {
                            "yes"
                        };
                        let entry_cost = (100 - confirmed.kalshi_sell_limit).clamp(1, 99);
                        let unwind_max_slippage: i64 =
                            std::env::var("EXEC_KALSHI_BUYBACK_MAX_SLIPPAGE")
                                .ok()
                                .and_then(|v| v.parse::<i64>().ok())
                                .unwrap_or_else(|| {
                                    warn!(
                                "[EXEC] EXEC_KALSHI_BUYBACK_MAX_SLIPPAGE not set, defaulting to 5c"
                            );
                                    5
                                });
                        let unwind_limit = (entry_cost - unwind_max_slippage).clamp(1, 99);
                        warn!(
                "[EXEC][KALSHI-FIRST] ⚠️ Selling {} {} @{}c to unwind (entry={}c, sell was @{}c)",
                kalshi_filled, unwind_side, unwind_limit, entry_cost, confirmed.kalshi_sell_limit
            );
                        match self
                            .kalshi
                            .sell_ioc(
                                &pair.kalshi_market_ticker,
                                unwind_side,
                                unwind_limit,
                                kalshi_filled,
                            )
                            .await
                        {
                            Ok(resp) => {
                                let bb_filled = resp.order.filled_count();
                                let bb_cost = resp.order.total_fill_cost_cents();
                                let unfilled = kalshi_filled - bb_filled;
                                info!(
                        "[EXEC][KALSHI-FIRST] Unwind result: filled={}/{} @{}c cost={}c",
                        bb_filled, kalshi_filled, unwind_limit, bb_cost
                    );
                                // Realized P&L: an unwound contract pairs the open and close legs
                                // and settles at 100c (same identity as actual_profit). Feeds the
                                // daily-loss breaker, which previously never saw unwind losses.
                                if bb_filled > 0 && kalshi_filled > 0 {
                                    self.circuit_breaker.record_realized_pnl_cents(
                                        crate::crypto_safety::unwind_pnl_cents(
                                            kalshi_cost,
                                            kalshi_filled,
                                            bb_cost,
                                            bb_filled,
                                        ),
                                    );
                                }
                                if unfilled > 0 {
                                    warn!(
                            "[EXEC][KALSHI-FIRST] ⚠️ sell_ioc unwind partial: {}/{} filled, trying sell_market for remaining {}",
                            bb_filled, kalshi_filled, unfilled
                        );
                                    match self
                                        .kalshi
                                        .sell_market(
                                            &pair.kalshi_market_ticker,
                                            unwind_side,
                                            unfilled,
                                        )
                                        .await
                                    {
                                        Ok(mkt_resp) => {
                                            let mkt_filled = mkt_resp.order.filled_count();
                                            let mkt_cost = mkt_resp.order.total_fill_cost_cents();
                                            let still_open = unfilled - mkt_filled;
                                            info!(
                                    "[EXEC][KALSHI-FIRST] Market unwind: {}/{} filled, cost={}c",
                                    mkt_filled, unfilled, mkt_cost
                                );
                                            if mkt_filled > 0 && kalshi_filled > 0 {
                                                self.circuit_breaker.record_realized_pnl_cents(
                                                    crate::crypto_safety::unwind_pnl_cents(
                                                        kalshi_cost,
                                                        kalshi_filled,
                                                        mkt_cost,
                                                        mkt_filled,
                                                    ),
                                                );
                                            }
                                            if still_open > 0 {
                                                warn!(
                                        "[EXEC][KALSHI-FIRST] ⚠️ Unwind STILL incomplete after market order: {} contracts remain naked",
                                        still_open
                                    );
                                                self.naked_kalshi_tickers
                                                    .lock()
                                                    .await
                                                    .insert(pair.kalshi_market_ticker.to_string());
                                            }
                                        }
                                        Err(e) => {
                                            warn!(
                                                "[EXEC][KALSHI-FIRST] Market unwind error: {}",
                                                e
                                            );
                                            self.naked_kalshi_tickers
                                                .lock()
                                                .await
                                                .insert(pair.kalshi_market_ticker.to_string());
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                warn!("[EXEC][KALSHI-FIRST] Unwind sell error: {}", e);
                                self.naked_kalshi_tickers
                                    .lock()
                                    .await
                                    .insert(pair.kalshi_market_ticker.to_string());
                            }
                        }
                        self.record_completed_live_attempt(
                            trade_id,
                            "forced_unwind_poly_min_notional",
                        );
                        return Ok((0, 0, 0, 0, String::new(), kalshi_order_id, 0.0, 0.0));
                    }

                    info!(
                        "[EXEC][UCL] Kalshi-first hedge: filled={} @{}c -> Poly max {}c",
                        kalshi_filled, kalshi_cost_per_contract, poly_price_to_use
                    );

                    let poly_dry_run = std::env::var("POLY_DRY_RUN")
                        .map(|v| v == "1" || v.to_lowercase() == "true")
                        .unwrap_or(false);

                    let mut poly_fill_for_reconcile: Option<crate::polymarket_clob::PolyFillAsync> =
                        None;
                    let (poly_filled, poly_cost, poly_order_id, _poly_filled_exact) =
                        if poly_dry_run {
                            info!(
                                "[EXEC][POLY] DRY RUN - would BUY YES @{:.4} x{} (token={})",
                                cents_to_price(poly_price_to_use),
                                kalshi_filled,
                                pair.poly_yes_token
                            );
                            let simulated_cost = (poly_price_to_use as i64) * kalshi_filled;
                            (
                                kalshi_filled,
                                simulated_cost,
                                format!("DRY_RUN_YES_{}", kalshi_filled),
                                kalshi_filled as f64,
                            )
                        } else {
                            match self
                                .poly_async
                                .buy_fok(
                                    &pair.poly_yes_token,
                                    cents_to_price(poly_price_to_use),
                                    kalshi_filled as f64,
                                )
                                .await
                            {
                                Ok(fill) => {
                                    let raw_filled = fill.filled_size;
                                    let filled_int = raw_filled.floor() as i64;
                                    let order_id = fill.order_id.clone();

                                    let estimated_cost_cents =
                                        (poly_price_to_use as f64 * raw_filled) as i64;
                                    let poly_reported_cost_cents = (fill.fill_cost * 100.0) as i64;

                                    let cost_cents = if fill.fill_cost_is_actual {
                                        poly_reported_cost_cents
                                    } else if (estimated_cost_cents as f64
                                        - poly_reported_cost_cents as f64)
                                        .abs()
                                        / poly_reported_cost_cents.max(1) as f64
                                        > 0.20
                                    {
                                        estimated_cost_cents.max(poly_reported_cost_cents)
                                    } else {
                                        estimated_cost_cents
                                    };

                                    if !fill.fill_cost_is_actual
                                        && estimated_cost_cents != poly_reported_cost_cents
                                    {
                                        warn!(
                            "[EXEC][POLY] Cost mismatch: est={}c reported={}c (using {}c)",
                            estimated_cost_cents, poly_reported_cost_cents, cost_cents
                        );
                                    }

                                    poly_fill_for_reconcile = Some(fill);
                                    (filled_int, cost_cents, order_id, raw_filled)
                                }
                                Err(e) => {
                                    warn!("[EXEC][POLY] order error: {}", e);
                                    (0, 0, String::new(), 0.0)
                                }
                            }
                        };
                    let (
                        poly_filled,
                        poly_cost,
                        poly_order_id,
                        _poly_filled_exact,
                        poly_fill_for_reconcile,
                    ) = if poly_filled <= 0 && !poly_dry_run {
                        warn!(
                    "[EXEC][KALSHI-FIRST] FOK hedge returned 0 fill — retrying with FAK for {} contracts",
                    kalshi_filled
                );
                        match self
                            .poly_async
                            .buy_fak(
                                &pair.poly_yes_token,
                                cents_to_price(poly_price_to_use),
                                kalshi_filled as f64,
                            )
                            .await
                        {
                            Ok(fill) => {
                                let raw_filled = fill.filled_size;
                                let filled_int = raw_filled.floor() as i64;
                                let order_id = fill.order_id.clone();
                                let estimated_cost_cents =
                                    (poly_price_to_use as f64 * raw_filled) as i64;
                                let poly_reported_cost_cents = (fill.fill_cost * 100.0) as i64;
                                let cost_cents = if fill.fill_cost_is_actual {
                                    poly_reported_cost_cents
                                } else {
                                    estimated_cost_cents
                                };
                                info!(
                            "[EXEC][KALSHI-FIRST] FAK retry: filled={} (raw={:.4}) cost={}c",
                            filled_int, raw_filled, cost_cents
                        );
                                let pfr = Some(fill);
                                (filled_int, cost_cents, order_id, raw_filled, pfr)
                            }
                            Err(e) => {
                                warn!("[EXEC][KALSHI-FIRST] FAK retry also failed: {}", e);
                                (0, 0, String::new(), 0.0, None)
                            }
                        }
                    } else {
                        (
                            poly_filled,
                            poly_cost,
                            poly_order_id,
                            _poly_filled_exact,
                            poly_fill_for_reconcile,
                        )
                    };

                    if poly_filled <= 0 {
                        // Poly hedge failed — unwind by selling the contracts we hold.
                        // "sell YES" on Kalshi = bought NO contracts at (100 - sell_limit)c. Unwind = sell NO.
                        // "sell NO" on Kalshi = bought YES contracts at (100 - sell_limit)c. Unwind = sell YES.
                        let unwind_side: &'static str = if confirmed.kalshi_sell_side == "yes" {
                            "no"
                        } else {
                            "yes"
                        };

                        // Read live book to get actual current bid — entry price can be stale if market moved
                        let live_bid = match self
                            .kalshi
                            .get_orderbook_bids(&pair.kalshi_market_ticker)
                            .await
                        {
                            Ok((yes_bid, no_bid)) => {
                                let bid = if unwind_side == "yes" {
                                    yes_bid
                                } else {
                                    no_bid
                                };
                                info!("[EXEC][KALSHI-FIRST] Live book for unwind: yes_bid={}c no_bid={}c, selling {} at bid={}c",
                        yes_bid, no_bid, unwind_side, bid);
                                bid
                            }
                            Err(e) => {
                                warn!(
                                    "[EXEC][KALSHI-FIRST] Failed to read live book for unwind: {}",
                                    e
                                );
                                (100 - confirmed.kalshi_sell_limit).clamp(1, 99)
                            }
                        };

                        // Sell at live bid minus 2c buffer to ensure fill even with slight movement
                        let unwind_limit = (live_bid - 2).clamp(1, 99);
                        warn!(
                "[EXEC][KALSHI-FIRST] ⚠️ Poly hedge failed (0 filled). Selling {} {} @{}c to unwind (live_bid={}c)",
                kalshi_filled, unwind_side, unwind_limit, live_bid
            );
                        match self
                            .kalshi
                            .sell_ioc(
                                &pair.kalshi_market_ticker,
                                unwind_side,
                                unwind_limit,
                                kalshi_filled,
                            )
                            .await
                        {
                            Ok(resp) => {
                                let bb_filled = resp.order.filled_count();
                                let bb_cost = resp.order.total_fill_cost_cents();
                                let unfilled = kalshi_filled - bb_filled;
                                info!(
                        "[EXEC][KALSHI-FIRST] ✅ Unwind sell: {}/{} {} @{}c filled, cost={}c",
                        bb_filled, kalshi_filled, unwind_side, unwind_limit, bb_cost
                    );
                                // Realized P&L: an unwound contract pairs the open and close legs
                                // and settles at 100c (same identity as actual_profit). Feeds the
                                // daily-loss breaker, which previously never saw unwind losses.
                                if bb_filled > 0 && kalshi_filled > 0 {
                                    self.circuit_breaker.record_realized_pnl_cents(
                                        crate::crypto_safety::unwind_pnl_cents(
                                            kalshi_cost,
                                            kalshi_filled,
                                            bb_cost,
                                            bb_filled,
                                        ),
                                    );
                                }
                                if unfilled > 0 {
                                    warn!(
                            "[EXEC][KALSHI-FIRST] ⚠️ sell_ioc unwind partial: {}/{} filled, trying sell_market for remaining {}",
                            bb_filled, kalshi_filled, unfilled
                        );
                                    match self
                                        .kalshi
                                        .sell_market(
                                            &pair.kalshi_market_ticker,
                                            unwind_side,
                                            unfilled,
                                        )
                                        .await
                                    {
                                        Ok(mkt_resp) => {
                                            let mkt_filled = mkt_resp.order.filled_count();
                                            let mkt_cost = mkt_resp.order.total_fill_cost_cents();
                                            let still_open = unfilled - mkt_filled;
                                            info!(
                                    "[EXEC][KALSHI-FIRST] Market unwind: {}/{} filled, cost={}c",
                                    mkt_filled, unfilled, mkt_cost
                                );
                                            if mkt_filled > 0 && kalshi_filled > 0 {
                                                self.circuit_breaker.record_realized_pnl_cents(
                                                    crate::crypto_safety::unwind_pnl_cents(
                                                        kalshi_cost,
                                                        kalshi_filled,
                                                        mkt_cost,
                                                        mkt_filled,
                                                    ),
                                                );
                                            }
                                            if still_open > 0 {
                                                warn!(
                                        "[EXEC][KALSHI-FIRST] ⚠️ Unwind STILL incomplete after market order: {} contracts remain naked",
                                        still_open
                                    );
                                                self.naked_kalshi_tickers
                                                    .lock()
                                                    .await
                                                    .insert(pair.kalshi_market_ticker.to_string());
                                            }
                                        }
                                        Err(e) => {
                                            warn!(
                                                "[EXEC][KALSHI-FIRST] Market unwind error: {}",
                                                e
                                            );
                                            self.naked_kalshi_tickers
                                                .lock()
                                                .await
                                                .insert(pair.kalshi_market_ticker.to_string());
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                warn!("[EXEC][KALSHI-FIRST] Unwind sell error: {}", e);
                                self.naked_kalshi_tickers
                                    .lock()
                                    .await
                                    .insert(pair.kalshi_market_ticker.to_string());
                            }
                        }
                        // Return (0, 0) so auto_close_background doesn't try to close again
                        self.record_completed_live_attempt(trade_id, "forced_unwind_poly_failed");
                        return Ok((0, 0, 0, 0, String::new(), kalshi_order_id, 0.0, 0.0));
                    }

                    let (poly_filled, poly_cost, poly_filled_exact) = self
                        .reconcile_poly_for_reporting(
                            poly_fill_for_reconcile,
                            poly_filled,
                            poly_cost,
                        )
                        .await;

                    let mut kalshi_filled = kalshi_filled;
                    let mut kalshi_cost = kalshi_cost;
                    let mut kalshi_order_id = kalshi_order_id;

                    if poly_filled > kalshi_filled {
                        let extra = poly_filled - kalshi_filled;
                        if order_debug_enabled() {
                            info!(
                    "[EXEC][UCL] Poly overfill detected: poly={} kalshi={} -> selling {} more on Kalshi (market)",
                    poly_filled, kalshi_filled, extra
                );
                        }

                        let (extra_filled, extra_cost, extra_order_id): (i64, i64, String) =
                            if kalshi_dry_run {
                                info!(
                                    "[EXEC][KALSHI] DRY RUN - would SELL_MKT {} x{} (ticker={})",
                                    confirmed.kalshi_sell_side, extra, pair.kalshi_market_ticker
                                );
                                let simulated_cost = kalshi_cost_per_contract * extra;
                                (extra, simulated_cost, format!("DRY_RUN_MKT_{}", extra))
                            } else {
                                match self
                                    .kalshi
                                    .sell_market(
                                        &pair.kalshi_market_ticker,
                                        confirmed.kalshi_sell_side,
                                        extra,
                                    )
                                    .await
                                {
                                    Ok(resp) => {
                                        info!(
                            "[EXEC][KALSHI] market hedge response: status={} filled={} remaining={:?} order_id={}",
                            resp.order.status,
                            resp.order.filled_count(),
                            resp.order.remaining_count_val(),
                            resp.order.order_id
                                        );
                                        let filled = resp.order.filled_count();
                                        let cost =
                                            crate::crypto_safety::kalshi_sell_economic_cost_cents(
                                                filled,
                                                resp.order.total_fill_cost_cents(),
                                            );
                                        (filled, cost, resp.order.order_id)
                                    }
                                    Err(e) => {
                                        warn!("[EXEC][KALSHI] market hedge order error: {}", e);
                                        (0, 0, String::new())
                                    }
                                }
                            };

                        if extra_filled > 0 {
                            kalshi_filled += extra_filled;
                            kalshi_cost += extra_cost;
                            if !extra_order_id.is_empty() {
                                kalshi_order_id = if kalshi_order_id.is_empty() {
                                    extra_order_id
                                } else {
                                    format!("{},{}", kalshi_order_id, extra_order_id)
                                };
                            }
                        }
                    } else if kalshi_filled > poly_filled {
                        let excess = kalshi_filled - poly_filled;
                        let unwind_side: &'static str = if confirmed.kalshi_sell_side == "yes" {
                            "no"
                        } else {
                            "yes"
                        };
                        if order_debug_enabled() {
                            info!(
                    "[EXEC][UCL] Kalshi excess detected: kalshi={} poly={} -> selling {} {} contracts to unwind",
                    kalshi_filled, poly_filled, excess, unwind_side
                );
                        }

                        let (close_filled, _close_cost, close_order_id): (i64, i64, String) =
                            if kalshi_dry_run {
                                info!(
                                    "[EXEC][KALSHI] DRY RUN - would SELL_MKT {} x{} (ticker={})",
                                    unwind_side, excess, pair.kalshi_market_ticker
                                );
                                let simulated_cost = kalshi_cost_per_contract * excess;
                                (
                                    excess,
                                    simulated_cost,
                                    format!("DRY_RUN_MKT_SELL_{}", excess),
                                )
                            } else {
                                // Read live book for current bid instead of using stale entry price
                                let live_bid = match self
                                    .kalshi
                                    .get_orderbook_bids(&pair.kalshi_market_ticker)
                                    .await
                                {
                                    Ok((yb, nb)) => {
                                        let bid = if unwind_side == "yes" { yb } else { nb };
                                        info!("[EXEC][KALSHI] Live book for excess close: bid={}c for {}", bid, unwind_side);
                                        bid
                                    }
                                    Err(e) => {
                                        warn!("[EXEC][KALSHI] Failed to read live book for excess close: {}", e);
                                        kalshi_cost_per_contract.clamp(1, 99)
                                    }
                                };
                                let unwind_limit = (live_bid - 2).clamp(1, 99);
                                match self
                                    .kalshi
                                    .sell_ioc(
                                        &pair.kalshi_market_ticker,
                                        unwind_side,
                                        unwind_limit,
                                        excess,
                                    )
                                    .await
                                {
                                    Ok(resp) => {
                                        let filled = resp.order.filled_count();
                                        let cost = resp.order.total_fill_cost_cents();
                                        (filled, cost, resp.order.order_id)
                                    }
                                    Err(e) => {
                                        warn!("[EXEC][KALSHI] unwind sell error: {}", e);
                                        self.naked_kalshi_tickers
                                            .lock()
                                            .await
                                            .insert(pair.kalshi_market_ticker.to_string());
                                        (0, 0, String::new())
                                    }
                                }
                            };

                        if close_filled < excess {
                            self.naked_kalshi_tickers
                                .lock()
                                .await
                                .insert(pair.kalshi_market_ticker.to_string());
                        }
                        if close_filled > 0 {
                            kalshi_filled -= close_filled;
                            let close_cost_est = kalshi_cost_per_contract * close_filled;
                            kalshi_cost = kalshi_cost.saturating_sub(close_cost_est);
                            if !close_order_id.is_empty() {
                                kalshi_order_id = if kalshi_order_id.is_empty() {
                                    close_order_id
                                } else {
                                    format!("{},{}", kalshi_order_id, close_order_id)
                                };
                            }
                        }
                    }

                    return Ok((
                        poly_filled,
                        kalshi_filled,
                        poly_cost,
                        kalshi_cost,
                        poly_order_id,
                        kalshi_order_id,
                        poly_filled_exact.unwrap_or(poly_filled as f64),
                        kalshi_filled as f64,
                    ));
                    // UCL_KALSHI_FIRST_END
                }

                // Execute Poly first; only hedge on Kalshi if Poly fills.
                // Note: Kalshi WS streams BIDS. To take NO exposure immediately, we SELL YES into the YES bid.

                // Pre-check Poly min notional ($1 by default) to avoid placing a naked Kalshi leg if Poly will reject.
                let poly_max_price_cents = confirmed.poly_max_price_cents.clamp(1, 99) as i64;
                let poly_notional = (contracts as f64) * (poly_max_price_cents as f64) / 100.0;
                if poly_notional < 1.0 {
                    return Err(anyhow!(
            "Polymarket order below minimum notional: notional=${:.4}, price_cents={}, qty={}",
            poly_notional, poly_max_price_cents, contracts
        ));
                }

                // Use the max price calculated in WS confirmation (already includes minimum slippage buffer)
                let poly_price_to_use = confirmed.poly_max_price_cents.clamp(1, 99) as u16;
                let slippage_buffer = (poly_price_to_use as i64) - confirmed.poly_exec_price_cents;

                let min_profit: i16 = min_profit_for_league(&pair.league);

                if order_debug_enabled() {
                    info!(
            "[EXEC] Poly price: confirmed={}¢ → max_allowed={}¢ (slippage_buffer={}¢ for min_profit={}¢)",
            confirmed.poly_exec_price_cents, poly_price_to_use, slippage_buffer, min_profit
        );
                } else {
                    debug!(
            "[EXEC] Poly price: confirmed={}¢ → max_allowed={}¢ (slippage_buffer={}¢ for min_profit={}¢)",
            confirmed.poly_exec_price_cents, poly_price_to_use, slippage_buffer, min_profit
        );
                }

                let _k_limit = confirmed.kalshi_sell_limit;

                // Pre-execution REST verification for YES path
                let rest_verify_enabled = std::env::var("EXEC_REST_VERIFY_KALSHI")
                    .map(|v| v == "1" || v.to_lowercase() == "true")
                    .unwrap_or(true);

                if rest_verify_enabled {
                    match self
                        .kalshi
                        .get_orderbook_bids(&pair.kalshi_market_ticker)
                        .await
                    {
                        Ok((rest_yes_bid, rest_no_bid)) => {
                            let rest_bid = match confirmed.kalshi_sell_side {
                                "yes" => rest_yes_bid,
                                "no" => rest_no_bid,
                                _ => 0,
                            };
                            let ws_bid = confirmed.kalshi_best_bid;
                            let drift = (ws_bid - rest_bid).abs();

                            if rest_bid == 0 {
                                warn!("[EXEC] REST verify ABORT: Kalshi {} REST bid=0c (no orderbook) vs WS={}c — aborting trade", confirmed.kalshi_sell_side, ws_bid);
                                return Ok((0, 0, 0, 0, String::new(), String::new(), 0.0, 0.0));
                            } else if rest_bid < confirmed.kalshi_sell_limit {
                                warn!(
                        "[EXEC] REST verify ABORT: Kalshi {} REST bid={}c < required={}c (WS had {}c, drift={}c) — WS was stale!",
                        confirmed.kalshi_sell_side, rest_bid, confirmed.kalshi_sell_limit, ws_bid, drift
                    );
                                return Ok((0, 0, 0, 0, String::new(), String::new(), 0.0, 0.0));
                            } else if drift > 3 {
                                warn!(
                        "[EXEC] REST verify WARNING: Kalshi {} bid drift={}c (REST={}c vs WS={}c) — proceeding but WS may be lagging",
                        confirmed.kalshi_sell_side, drift, rest_bid, ws_bid
                    );
                            } else if order_debug_enabled() {
                                info!(
                                    "[EXEC] REST verify OK: Kalshi {} REST={}c WS={}c (drift={}c)",
                                    confirmed.kalshi_sell_side, rest_bid, ws_bid, drift
                                );
                            }
                        }
                        Err(e) => {
                            warn!("[EXEC] REST verify skipped (error: {})", e);
                        }
                    }
                }

                // Check if Poly dry run is enabled
                let poly_dry_run = std::env::var("POLY_DRY_RUN")
                    .map(|v| v == "1" || v.to_lowercase() == "true")
                    .unwrap_or(false);

                let mut poly_fill_for_reconcile: Option<crate::polymarket_clob::PolyFillAsync> =
                    None;
                let (poly_filled, poly_cost, poly_order_id, poly_filled_exact_raw) = if poly_dry_run
                {
                    info!(
                        "[EXEC][POLY] 🏃 DRY RUN - would BUY YES @{:.4} x{} (token={})",
                        cents_to_price(poly_price_to_use),
                        contracts,
                        pair.poly_yes_token
                    );
                    // Simulate full fill for dry run
                    let simulated_cost = (poly_price_to_use as i64) * contracts;
                    (
                        contracts,
                        simulated_cost,
                        format!("DRY_RUN_YES_{}", contracts),
                        contracts as f64,
                    )
                } else {
                    match self
                        .poly_async
                        .buy_fok(
                            &pair.poly_yes_token,
                            cents_to_price(poly_price_to_use),
                            contracts as f64,
                        )
                        .await
                    {
                        Ok(fill) => {
                            let raw_filled = fill.filled_size;
                            let hedged_qty = hedge_qty_from_fill(raw_filled);
                            let order_id = fill.order_id.clone();

                            // CRITICAL: Polymarket's fill_cost uses the LIMIT price, not actual fill price.
                            // Use WS execution price as baseline estimate for actual cost.
                            // This assumes fill price ≈ WS snapshot price (usually correct within slippage buffer).
                            let estimated_cost_cents =
                                (confirmed.poly_exec_price_cents as f64 * raw_filled) as i64;
                            let poly_reported_cost_cents = (fill.fill_cost * 100.0) as i64;

                            // If Poly's reported cost differs, use WS estimate (more accurate than Poly's limit-based calc).
                            // Only fall back to Poly's reported cost if WS estimate seems wrong (price moved significantly).
                            let cost_cents = if fill.fill_cost_is_actual {
                                poly_reported_cost_cents
                            } else if (estimated_cost_cents as f64
                                - poly_reported_cost_cents as f64)
                                .abs()
                                / poly_reported_cost_cents as f64
                                > 0.20
                            {
                                // If difference > 20%, price likely moved - use the higher (conservative) value
                                estimated_cost_cents.max(poly_reported_cost_cents)
                            } else {
                                // Otherwise trust WS estimate (more accurate)
                                estimated_cost_cents
                            };

                            if fill.fill_cost_is_actual
                                && estimated_cost_cents != poly_reported_cost_cents
                            {
                                info!(
                        "[EXEC][POLY] Actual fill cost reconciled: WS_estimate={}c actual={}c",
                        estimated_cost_cents, poly_reported_cost_cents
                    );
                            }

                            if !fill.fill_cost_is_actual
                                && estimated_cost_cents != poly_reported_cost_cents
                            {
                                warn!(
                        "[EXEC][POLY] ⚠️  Cost mismatch: WS_estimate={}¢ Poly_reported={}¢ (using {}¢)",
                        estimated_cost_cents, poly_reported_cost_cents, cost_cents
                    );
                            }

                            // Warn if we got a fractional fill or over-fill
                            if raw_filled > contracts as f64 + 0.001 {
                                warn!(
                        "[EXEC][POLY] ⚠️  Over-fill detected: requested={} filled={:.6} → hedging={} (over-fill={:.6} contracts)",
                        contracts, raw_filled, hedged_qty, raw_filled - contracts as f64
                    );
                            } else {
                                let hedge_diff = hedged_qty as f64 - raw_filled;
                                if hedge_diff.abs() > 0.001 {
                                    let label = if hedge_diff > 0.0 {
                                        "over-hedge"
                                    } else {
                                        "under-hedge"
                                    };
                                    warn!(
                            "[EXEC][POLY] ⚠️  Fractional fill: filled={:.6} → hedging={} ({}={:.6} contracts)",
                            raw_filled, hedged_qty, label, hedge_diff.abs()
                        );
                                }
                            }

                            poly_fill_for_reconcile = Some(fill);
                            (hedged_qty, cost_cents, order_id, raw_filled)
                        }
                        Err(e) => {
                            warn!("[EXEC][POLY] order error: {}", e);
                            return Ok((0, 0, 0, 0, String::new(), String::new(), 0.0, 0.0));
                        }
                    }
                };

                if poly_filled <= 0 {
                    return Ok((0, 0, 0, 0, poly_order_id, String::new(), 0.0, 0.0));
                }

                // Hedge the rounded filled quantity (half-up) to avoid systematic over-hedging
                // while still tracking large over-fills.
                let hedge_qty = poly_filled;

                // Calculate Kalshi limit based on Poly max price (limit) to avoid loss if Poly fills at max.
                // For PolyYesKalshiNo: We BUY Poly YES, SELL Kalshi YES
                // Profit formula: kalshi_sell_revenue - poly_buy_cost - kalshi_fee >= 0 (break even on hedge)
                // Rearranging: kalshi_sell_revenue >= poly_buy_cost + kalshi_fee
                // So: kalshi_min_sell_price = (poly_total_cost + fees) / hedge_qty

                // CRITICAL: Use min_profit=0 here because the WS confirmation already allocated
                // profit margin as slippage buffer for Poly. If Poly filled at a higher price
                // (using that slippage buffer), we should NOT demand additional profit on Kalshi.
                // The confirmation guarantees at least 1¢ profit even at max Poly slippage,
                // so just breaking even on the hedge is sufficient.
                //
                // Example: paid 144¢ for 3.6, hedging 4
                // Need: (144 + 4*fee) / 4 = (144 + 8) / 4 = 38¢ per contract

                // Estimate Kalshi fee based on the confirmed bid (approximate)
                let est_kalshi_fee =
                    crate::types::kalshi_fee_cents(confirmed.kalshi_best_bid as u16) as i64;
                let poly_limit_price_cents = poly_price_to_use as i64;
                let poly_fee_per_contract = crate::types::poly_fee_cents(
                    poly_price_to_use,
                    crate::types::poly_fee_bps_for_pair(pair),
                ) as i64;

                // Calculate minimum sell price per contract - just cover max Poly cost + fees, no min_profit
                let total_fees = hedge_qty * est_kalshi_fee;
                let total_poly_fees = hedge_qty * poly_fee_per_contract;
                let total_revenue_needed =
                    poly_limit_price_cents * hedge_qty + total_fees + total_poly_fees;
                let kalshi_dynamic_limit = (total_revenue_needed / hedge_qty).clamp(1, 99);

                if order_debug_enabled() {
                    info!(
            "[EXEC] Kalshi dynamic limit: poly_filled={}@{}¢ (hedge_qty={}) → kalshi_min_sell={}¢ (confirmed_bid={}¢, allows {}¢ slippage)",
            poly_filled, poly_limit_price_cents, hedge_qty,
            kalshi_dynamic_limit, confirmed.kalshi_best_bid,
            (confirmed.kalshi_best_bid - kalshi_dynamic_limit).max(0)
        );
                } else {
                    debug!(
            "[EXEC] Kalshi dynamic limit: poly_filled={}@{}¢ (hedge_qty={}) → kalshi_min_sell={}¢ (confirmed_bid={}¢, allows {}¢ slippage)",
            poly_filled, poly_limit_price_cents, hedge_qty,
            kalshi_dynamic_limit, confirmed.kalshi_best_bid,
            (confirmed.kalshi_best_bid - kalshi_dynamic_limit).max(0)
        );
                }

                // Fix B: Re-read live Kalshi bid at hedge time — Kalshi may have moved during Poly's
                // fill polling window (3–8s). If the bid has dropped below our required limit, abort
                // the hedge now and fall through to the Poly unwind instead of placing a losing order.
                let live_kalshi_bid = {
                    let market_state = &self.state.markets[req.market_id as usize];
                    let (live_yes_bid, live_no_bid) = market_state.kalshi.load_bids();
                    match confirmed.kalshi_sell_side {
                        "yes" => live_yes_bid as i64,
                        "no" => live_no_bid as i64,
                        _ => confirmed.kalshi_best_bid,
                    }
                };
                // Hedge retry: allow retrying at a worse price (small loss) to avoid costly unwind
                let hedge_retry_enabled: bool = std::env::var("EXEC_HEDGE_RETRY_ENABLED")
                    .map(|v| v == "1" || v.to_lowercase() == "true")
                    .unwrap_or(true);
                let hedge_retry_min_profit: i64 = std::env::var("EXEC_HEDGE_RETRY_MIN_PROFIT")
        .ok().and_then(|v| v.parse::<i64>().ok()).unwrap_or_else(|| {
            warn!("[EXEC] EXEC_HEDGE_RETRY_MIN_PROFIT not set, defaulting to -2 (allows loss-taking hedges)");
            -2
        }); // allow up to 2c loss per contract

                // Retry limit = break-even limit relaxed by hedge_retry_min_profit (negative = allow loss)
                let hedge_retry_limit =
                    (kalshi_dynamic_limit + hedge_retry_min_profit).clamp(1, 99);

                let (hedge_aborted, hedge_limit_to_use) = if live_kalshi_bid >= kalshi_dynamic_limit
                {
                    // Original limit is fine — bid still at or above break-even
                    if order_debug_enabled() {
                        info!(
                            "[EXEC] Kalshi live bid OK: live={}¢ >= required={}¢ (detection={}¢)",
                            live_kalshi_bid, kalshi_dynamic_limit, confirmed.kalshi_best_bid
                        );
                    }
                    (false, kalshi_dynamic_limit)
                } else if hedge_retry_enabled && live_kalshi_bid >= hedge_retry_limit {
                    // Bid dropped below break-even but still above retry limit — retry at worse price
                    warn!(
            "[EXEC] ⚠️ Kalshi bid below break-even but within retry range: live={}¢, break_even={}¢, retry_limit={}¢ → retrying hedge at {}¢",
            live_kalshi_bid, kalshi_dynamic_limit, hedge_retry_limit, live_kalshi_bid
        );
                    (false, live_kalshi_bid)
                } else {
                    warn!(
            "[EXEC] ❌ Kalshi bid moved since detection: live={}¢ < retry_limit={}¢ (break_even={}¢, detection={}¢) → skipping hedge, unwinding Poly YES",
            live_kalshi_bid, hedge_retry_limit, kalshi_dynamic_limit, confirmed.kalshi_best_bid
        );
                    (true, kalshi_dynamic_limit)
                };

                // Check if Kalshi dry run is enabled
                let kalshi_dry_run = std::env::var("KALSHI_DRY_RUN")
                    .map(|v| v == "1" || v.to_lowercase() == "true")
                    .unwrap_or(false);

                let (kalshi_filled, kalshi_cost, kalshi_order_id) = if hedge_aborted {
                    (0_i64, 0_i64, String::new())
                } else if kalshi_dry_run {
                    info!(
                        "[EXEC][KALSHI] 🏃 DRY RUN - would SELL {} @{}¢ x{} (ticker={})",
                        confirmed.kalshi_sell_side,
                        hedge_limit_to_use,
                        hedge_qty,
                        pair.kalshi_market_ticker
                    );
                    // Simulate full fill for dry run
                    let simulated_cost = (100 - hedge_limit_to_use) * hedge_qty;
                    (hedge_qty, simulated_cost, format!("DRY_RUN_{}", hedge_qty))
                } else {
                    match self
                        .kalshi
                        .sell_ioc(
                            &pair.kalshi_market_ticker,
                            confirmed.kalshi_sell_side,
                            hedge_limit_to_use,
                            hedge_qty,
                        )
                        .await
                    {
                        Ok(resp) => {
                            info!(
                    "[EXEC][KALSHI] hedge response: status={} filled={} remaining={:?} order_id={}",
                    resp.order.status,
                    resp.order.filled_count(),
                    resp.order.remaining_count_val(),
                    resp.order.order_id
                                    );
                            let filled = resp.order.filled_count();
                            let cost = crate::crypto_safety::kalshi_sell_economic_cost_cents(
                                filled,
                                resp.order.total_fill_cost_cents(),
                            );
                            (filled, cost, resp.order.order_id)
                        }
                        Err(e) => {
                            warn!("[EXEC][KALSHI] hedge order error: {}", e);
                            (0, 0, String::new())
                        }
                    }
                };

                // === SIMPLE RECOVERY: If Kalshi hedge failed, sell on Poly until sold ===
                if poly_filled > 0 && kalshi_filled == 0 {
                    // Wait briefly for Polymarket shares to settle
                    let settle_wait_secs: u64 = std::env::var("EXEC_SETTLE_WAIT_SECS")
                        .ok()
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(2);
                    tokio::time::sleep(Duration::from_secs(settle_wait_secs)).await;

                    // Reconcile fills before auto-sell so we don't try to sell more than we own.
                    let fill_for_reconcile = poly_fill_for_reconcile.clone();
                    let (recon_filled, recon_cost, recon_exact) = self
                        .reconcile_poly_for_reporting(
                            fill_for_reconcile.clone(),
                            poly_filled,
                            poly_cost,
                        )
                        .await;
                    let sell_qty_exact = if poly_filled_exact_raw > 0.0 {
                        quantize_poly_sell_size(poly_filled_exact_raw)
                    } else {
                        recon_exact
                            .map(quantize_poly_sell_size)
                            .unwrap_or(recon_filled as f64)
                    }
                    .max(0.0);

                    let poly_avg_price = if sell_qty_exact > 0.0 {
                        (recon_cost as f64 / sell_qty_exact).round() as i64
                    } else {
                        0
                    };

                    // Check if position moved favorably before panic-selling
                    let pre_unwind_bid = self
                        .poly_async
                        .get_best_bid_price(&pair.poly_yes_token)
                        .await
                        .map(|b| ((b * 100.0).round() as i64).clamp(1, 99))
                        .unwrap_or(0);
                    let favorable = pre_unwind_bid > 0 && pre_unwind_bid >= poly_avg_price;

                    warn!(
            "[EXEC] Kalshi hedge FAILED - selling {} Poly YES contracts (entry: {}c, live_bid: {}c, {})",
            sell_qty_exact, poly_avg_price, pre_unwind_bid,
            if favorable { "FAVORABLE - selling at profit/break-even" } else { "ADVERSE - selling at loss" }
        );
                    if !order_debug_enabled() {
                        info!(
                            "[EXEC] 🔁Entering sell loop (Poly YES): {:.4} contracts",
                            sell_qty_exact
                        );
                    }

                    // Keep trying to sell on Poly until the position is fully closed
                    let mut remaining = quantize_poly_sell_size(sell_qty_exact);
                    let mut total_revenue = 0_i64;
                    let mut attempt = 0_u64;
                    let mut final_order_id = String::new();
                    let sell_timeout_secs: u64 = std::env::var("EXEC_SELL_TIMEOUT_SECS")
                        .ok()
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(300)
                        .max(30)
                        .min(3600);
                    let sell_start = Instant::now();

                    // Price protection with escalation: floor drops over time to ensure position closes
                    let initial_floor_pct: f64 = std::env::var("EXEC_SELL_FLOOR_PCT")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or_else(|| {
                warn!("[EXEC] EXEC_SELL_FLOOR_PCT not set, defaulting to 0.50 (sells at 50%% of entry)");
                0.50
            })
            .clamp(0.10, 0.99);
                    // Escalation thresholds (seconds)
                    let escalate_1_secs: u64 = std::env::var("EXEC_ESCALATE_1_SECS")
                        .ok()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(60);
                    let escalate_2_secs: u64 = std::env::var("EXEC_ESCALATE_2_SECS")
                        .ok()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(120);

                    if order_debug_enabled() {
                        let initial_floor = if poly_avg_price > 0 {
                            ((poly_avg_price as f64) * initial_floor_pct).round() as i64
                        } else {
                            1
                        }
                        .max(1);
                        info!(
                "[EXEC] Sell loop: entry={}c floor={}c ({}%) timeout={}s escalate@{}s/{}s",
                poly_avg_price, initial_floor, (initial_floor_pct * 100.0) as i32,
                sell_timeout_secs, escalate_1_secs, escalate_2_secs
            );
                    }

                    info!("[EXEC] Waiting 3s for Poly on-chain settlement before sell-back...");
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    while remaining > 0.0001 {
                        if sell_start.elapsed() >= Duration::from_secs(sell_timeout_secs) {
                            warn!(
                                "[EXEC] Sell loop timeout after {}s - {:.4} contracts still open",
                                sell_timeout_secs, remaining
                            );
                            break;
                        }
                        attempt += 1;

                        let elapsed_secs = sell_start.elapsed().as_secs();

                        // Escalating floor: starts at initial_floor_pct, drops to 30% after escalate_2, then 10% near timeout
                        let floor_pct = if elapsed_secs >= escalate_2_secs {
                            // Phase 3: aggressive — accept up to 70% loss
                            0.30_f64.min(initial_floor_pct)
                        } else if elapsed_secs >= escalate_1_secs {
                            // Phase 2: moderate — widen floor to 40% of entry
                            0.40_f64.min(initial_floor_pct)
                        } else {
                            initial_floor_pct
                        };
                        let floor_price_cents: i64 = if poly_avg_price > 0 {
                            ((poly_avg_price as f64) * floor_pct).round() as i64
                        } else {
                            1
                        }
                        .max(1);

                        // Log escalation transitions
                        if order_debug_enabled() && attempt % 10 == 0 {
                            info!("[EXEC] Sell attempt {} - {:.4} remaining, floor={}c ({}%), elapsed={}s",
                    attempt, remaining, floor_price_cents, (floor_pct * 100.0) as i32, elapsed_secs);
                        }

                        // Backoff: 500ms for first 20 attempts, then 1s, then 2s
                        let wait_ms = if attempt <= 20 {
                            500
                        } else if attempt <= 50 {
                            1000
                        } else {
                            2000
                        };

                        // Always fetch current market bid - sell at market price
                        let current_bid_price = match self
                            .poly_async
                            .get_best_bid_price(&pair.poly_yes_token)
                            .await
                        {
                            Ok(bid) => bid,
                            Err(e) => {
                                warn!(
                                    "[EXEC] Failed to get best bid on attempt {}: {}",
                                    attempt, e
                                );
                                tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                                continue;
                            }
                        };
                        let price_cents = ((current_bid_price * 100.0).round() as i64).clamp(1, 99);

                        // Price protection: don't dump at massive loss (but floor escalates)
                        if price_cents < floor_price_cents {
                            if order_debug_enabled() && attempt % 20 == 0 {
                                info!(
                        "[EXEC] Market bid {}c below floor {}c - waiting (attempt {})...",
                        price_cents, floor_price_cents, attempt
                    );
                            }
                            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                            continue;
                        }

                        let sell_price = cents_to_price(price_cents as u16);

                        let sell_size = quantize_poly_sell_size(remaining);
                        if sell_size < 0.01 {
                            info!(
                    "[EXEC] Sell loop stopping: remaining {:.6} below 0.01 contract precision",
                    remaining
                );
                            break;
                        }

                        match self
                            .poly_async
                            .sell_fak(&pair.poly_yes_token, sell_price, sell_size)
                            .await
                        {
                            Ok(fill) => {
                                let filled = fill.filled_size;
                                if filled > 0.0 {
                                    let revenue = (fill.fill_cost * 100.0) as i64;
                                    total_revenue += revenue;
                                    remaining = (remaining - filled).max(0.0);
                                    final_order_id = fill.order_id;

                                    if order_debug_enabled() {
                                        info!(
                                "[EXEC] Sold {:.4} contracts @{}c (remaining: {:.4}, total_revenue: {}c)",
                                filled, price_cents, remaining, total_revenue
                            );
                                    }
                                }
                            }
                            Err(e) => {
                                let msg = e.to_string();
                                if msg.contains("not enough balance") || msg.contains("allowance") {
                                    let settle_secs: u64 = std::env::var("POLY_SETTLE_WAIT_SECS")
                                        .ok()
                                        .and_then(|v| v.parse::<u64>().ok())
                                        .unwrap_or(4)
                                        .min(30);
                                    warn!(
                            "[EXEC] Sell order balance error (attempt {}), waiting {}s for settlement...",
                            attempt,
                            settle_secs.max(1)
                        );
                                    tokio::time::sleep(Duration::from_secs(settle_secs.max(1)))
                                        .await;
                                    let (recon_filled_retry, _recon_cost_retry, recon_exact_retry) =
                                        self.reconcile_poly_for_reporting(
                                            fill_for_reconcile.clone(),
                                            recon_filled,
                                            recon_cost,
                                        )
                                        .await;
                                    let retry_qty =
                                        recon_exact_retry.unwrap_or(recon_filled_retry as f64);
                                    let retry_qty = quantize_poly_sell_size(retry_qty);
                                    if retry_qty > 0.0 && retry_qty < remaining {
                                        remaining = retry_qty;
                                        if order_debug_enabled() {
                                            info!(
                                    "[EXEC] Adjusted remaining sell size to {:.4} after balance error",
                                    remaining
                                );
                                        }
                                    }
                                } else {
                                    warn!("[EXEC] Sell order error on attempt {}: {}", attempt, e);
                                }
                            }
                        }

                        if remaining > 0.0001 {
                            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                        }
                    }

                    let sold_contracts = (sell_qty_exact - remaining).max(0.0);
                    if remaining > 0.0001 {
                        if !order_debug_enabled() {
                            info!(
                                "[EXEC] ✅{:.2}/{:.2} contracts sold (partial)",
                                sold_contracts, sell_qty_exact
                            );
                        }
                        info!(
                "[EXEC] Position PARTIALLY CLOSED: sold {:.4} of {:.4} contracts | Exit: {}c | Remaining: {:.4}",
                sold_contracts, sell_qty_exact, total_revenue, remaining
            );

                        let msg = format!(
                            "HEDGE FAILED - PARTIAL CLOSE
Market: {}
Kalshi hedge failed, sold on Poly

Entry: {:.4} contracts @{}c (cost: {}c)
Exit: {}c revenue (sold {:.4} / {:.4} contracts, {} attempts, timeout {}s)
Remaining: {:.4} contracts still open",
                            pair.description,
                            sell_qty_exact,
                            poly_avg_price,
                            recon_cost,
                            total_revenue,
                            sold_contracts,
                            sell_qty_exact,
                            attempt,
                            sell_timeout_secs,
                            remaining
                        );
                        discord_alert(&msg).await;

                        // Record the realized portion (the remaining contracts' outcome is unknown).
                        if sell_qty_exact > 0.0 {
                            let sold_cost =
                                (recon_cost as f64 * (sold_contracts / sell_qty_exact)) as i64;
                            self.circuit_breaker
                                .record_realized_pnl_cents(total_revenue - sold_cost);
                        }

                        // Partial close: return only the remaining unsold contracts so the
                        // excess-close logic doesn't try to re-sell already-sold contracts.
                        let remaining_int = remaining.ceil() as i64;
                        return Ok((
                            remaining_int,
                            0,
                            total_revenue,
                            0,
                            poly_order_id,
                            final_order_id,
                            remaining,
                            0.0,
                        ));
                    }

                    let realized_pnl = total_revenue - recon_cost;
                    // Feed the unwind into the breaker so CB_MAX_DAILY_LOSS sees losses, not just
                    // clean-fill profits. No record_error here: a trip exits the process and must
                    // never fire mid-unwind; the daily-loss check gates the *next* trade instead.
                    self.circuit_breaker.record_realized_pnl_cents(realized_pnl);
                    if !order_debug_enabled() {
                        info!(
                            "[EXEC] ✅{:.2}/{:.2} contracts sold",
                            sell_qty_exact, sell_qty_exact
                        );
                    }
                    info!(
            "[EXEC] Position CLOSED: {:.4} contracts sold | Entry: {}c | Exit: {}c | P&L: {}c ({})",
            sell_qty_exact, recon_cost, total_revenue, realized_pnl,
            if realized_pnl >= 0 { "PROFIT" } else { "LOSS" }
        );

                    // Discord alert
                    let pnl_emoji = if realized_pnl >= 0 { "+" } else { "" };
                    let msg = format!(
                        "HEDGE FAILED - POSITION CLOSED
Market: {}
Kalshi hedge failed, sold on Poly

Entry: {:.4} contracts @{}c (cost: {}c)
Exit: {}c revenue ({} attempts)
P&L: {}{}c",
                        pair.description,
                        sell_qty_exact,
                        poly_avg_price,
                        recon_cost,
                        total_revenue,
                        attempt,
                        pnl_emoji,
                        realized_pnl
                    );
                    discord_alert(&msg).await;

                    // Position fully closed by sell loop — return 0 for both legs so the
                    // excess-close logic doesn't try to sell contracts that no longer exist.
                    return Ok((
                        0,
                        0,
                        0,
                        total_revenue,
                        poly_order_id,
                        final_order_id,
                        0.0,
                        0.0,
                    ));
                }

                let (poly_filled, poly_cost, poly_filled_exact) = self
                    .reconcile_poly_for_reporting(poly_fill_for_reconcile, poly_filled, poly_cost)
                    .await;

                // Return in (YES, NO) order: Poly YES fills, Kalshi "NO-equivalent" fills (SELL YES).
                Ok((
                    poly_filled,
                    kalshi_filled,
                    poly_cost,
                    kalshi_cost,
                    poly_order_id,
                    kalshi_order_id,
                    poly_filled_exact.unwrap_or(poly_filled as f64),
                    kalshi_filled as f64,
                ))
            } // === CROSS-PLATFORM: Kalshi YES + Poly NO ===

            ArbType::KalshiYesPolyNo => {
                if crate::config::is_simultaneous_league(pair.league.as_ref()) {
                    // Simultaneous mode: fire both legs at once, split confirmed profit as slippage.
                    let profit_gap = confirmed.confirmed_profit_cents.max(0) as i64;
                    let slippage_half = profit_gap / 2;
                    let poly_price_to_use =
                        (confirmed.poly_exec_price_cents + slippage_half).clamp(1, 99) as u16;
                    let poly_notional = (contracts as f64) * (poly_price_to_use as f64) / 100.0;
                    if poly_notional < 1.0 {
                        return Err(anyhow!(
                "Polymarket order below minimum notional: notional=${:.4}, price_cents={}, qty={}",
                poly_notional, poly_price_to_use, contracts
            ));
                    }
                    let kalshi_cost_limit =
                        (confirmed.kalshi_exec_price_cents + slippage_half).clamp(1, 99);
                    let kalshi_simul_limit = (100 - kalshi_cost_limit).clamp(1, 99);

                    let poly_dry_run = std::env::var("POLY_DRY_RUN")
                        .map(|v| v == "1" || v.to_lowercase() == "true")
                        .unwrap_or(false);
                    let kalshi_dry_run = std::env::var("KALSHI_DRY_RUN")
                        .map(|v| v == "1" || v.to_lowercase() == "true")
                        .unwrap_or(false);

                    let poly_fut = async {
                        let mut poly_fill_for_reconcile: Option<
                            crate::polymarket_clob::PolyFillAsync,
                        > = None;
                        let (poly_filled, poly_cost, poly_order_id, poly_filled_exact) =
                            if poly_dry_run {
                                info!(
                                    "[EXEC][POLY] DRY RUN - would BUY NO @{:.4} x{} (token={})",
                                    cents_to_price(poly_price_to_use),
                                    contracts,
                                    pair.poly_no_token
                                );
                                let simulated_cost = (poly_price_to_use as i64) * contracts;
                                (
                                    contracts,
                                    simulated_cost,
                                    format!("DRY_RUN_NO_{}", contracts),
                                    contracts as f64,
                                )
                            } else {
                                match self
                                    .poly_async
                                    .buy_fok(
                                        &pair.poly_no_token,
                                        cents_to_price(poly_price_to_use),
                                        contracts as f64,
                                    )
                                    .await
                                {
                                    Ok(fill) => {
                                        let raw_filled = fill.filled_size;
                                        let hedged_qty = hedge_qty_from_fill(raw_filled);
                                        let order_id = fill.order_id.clone();

                                        let estimated_cost_cents =
                                            (confirmed.poly_exec_price_cents as f64 * raw_filled)
                                                as i64;
                                        let poly_reported_cost_cents =
                                            (fill.fill_cost * 100.0) as i64;

                                        let cost_cents = if fill.fill_cost_is_actual {
                                            poly_reported_cost_cents
                                        } else if (estimated_cost_cents as f64
                                            - poly_reported_cost_cents as f64)
                                            .abs()
                                            / poly_reported_cost_cents as f64
                                            > 0.20
                                        {
                                            estimated_cost_cents.max(poly_reported_cost_cents)
                                        } else {
                                            estimated_cost_cents
                                        };

                                        if fill.fill_cost_is_actual
                                            && estimated_cost_cents != poly_reported_cost_cents
                                        {
                                            info!(
                                "[EXEC][POLY] Actual fill cost reconciled: WS_estimate={}c actual={}c",
                                estimated_cost_cents, poly_reported_cost_cents
                            );
                                        }

                                        if !fill.fill_cost_is_actual
                                            && estimated_cost_cents != poly_reported_cost_cents
                                        {
                                            warn!(
                                "[EXEC][POLY] Cost mismatch: WS_estimate={}c Poly_reported={}c (using {}c)",
                                estimated_cost_cents, poly_reported_cost_cents, cost_cents
                            );
                                        }

                                        if raw_filled > contracts as f64 + 0.001 {
                                            warn!(
                                "[EXEC][POLY] Over-fill detected: requested={} filled={:.6} -> hedging={} (over-fill={:.6} contracts)",
                                contracts, raw_filled, hedged_qty, raw_filled - contracts as f64
                            );
                                        } else {
                                            let hedge_diff = hedged_qty as f64 - raw_filled;
                                            if hedge_diff.abs() > 0.001 {
                                                let label = if hedge_diff > 0.0 {
                                                    "over-hedge"
                                                } else {
                                                    "under-hedge"
                                                };
                                                warn!(
                                    "[EXEC][POLY] Fractional fill: filled={:.6} -> hedging={} ({}={:.6} contracts)",
                                    raw_filled, hedged_qty, label, hedge_diff.abs()
                                );
                                            }
                                        }

                                        poly_fill_for_reconcile = Some(fill);
                                        (hedged_qty, cost_cents, order_id, raw_filled)
                                    }
                                    Err(e) => {
                                        warn!("[EXEC][POLY] order error: {}", e);
                                        (0, 0, String::new(), 0.0)
                                    }
                                }
                            };
                        (
                            poly_filled,
                            poly_cost,
                            poly_order_id,
                            poly_filled_exact,
                            poly_fill_for_reconcile,
                        )
                    };

                    let kalshi_fut = async {
                        if kalshi_dry_run {
                            info!(
                                "[EXEC][KALSHI] DRY RUN - would SELL {} @{}c x{} (ticker={})",
                                confirmed.kalshi_sell_side,
                                kalshi_simul_limit,
                                contracts,
                                pair.kalshi_market_ticker
                            );
                            let simulated_cost = (100 - kalshi_simul_limit) * contracts;
                            (contracts, simulated_cost, format!("DRY_RUN_{}", contracts))
                        } else {
                            match self
                                .kalshi
                                .sell_ioc(
                                    &pair.kalshi_market_ticker,
                                    confirmed.kalshi_sell_side,
                                    kalshi_simul_limit,
                                    contracts,
                                )
                                .await
                            {
                                Ok(resp) => {
                                    info!(
                            "[EXEC][KALSHI] simul response: status={} filled={} remaining={:?} order_id={}",
                            resp.order.status,
                            resp.order.filled_count(),
                            resp.order.remaining_count_val(),
                            resp.order.order_id
                                    );
                                    let filled = resp.order.filled_count();
                                    let cost =
                                        crate::crypto_safety::kalshi_sell_economic_cost_cents(
                                            filled,
                                            resp.order.total_fill_cost_cents(),
                                        );
                                    (filled, cost, resp.order.order_id)
                                }
                                Err(e) => {
                                    warn!("[EXEC][KALSHI] simul order error: {}", e);
                                    (0, 0, String::new())
                                }
                            }
                        }
                    };

                    let (poly_res, kalshi_res) = tokio::join!(poly_fut, kalshi_fut);
                    let (
                        poly_filled,
                        poly_cost,
                        poly_order_id,
                        _poly_filled_exact,
                        poly_fill_for_reconcile,
                    ) = poly_res;
                    let (kalshi_filled, kalshi_cost, kalshi_order_id) = kalshi_res;

                    let (poly_filled, poly_cost, poly_filled_exact) = self
                        .reconcile_poly_for_reporting(
                            poly_fill_for_reconcile,
                            poly_filled,
                            poly_cost,
                        )
                        .await;

                    return Ok((
                        kalshi_filled,
                        poly_filled,
                        kalshi_cost,
                        poly_cost,
                        kalshi_order_id,
                        poly_order_id,
                        kalshi_filled as f64,
                        poly_filled_exact.unwrap_or(poly_filled as f64),
                    ));
                }

                if crate::config::is_kalshi_first_league(pair.league.as_ref()) {
                    // UCL_KALSHI_FIRST_BEGIN
                    // For UCL, place Kalshi first (higher liquidity) and hedge on Poly based on actual Kalshi fill.
                    let poly_max_price_cents = confirmed.poly_max_price_cents.clamp(1, 99) as i64;
                    // Min-notional floor for the eventual Poly hedge, checked BEFORE the Kalshi
                    // leg opens. Polymarket hard-rejects marketable buys under $1.00; with small
                    // sizing a *partial* Kalshi fill on cheap contracts can drop the hedge below
                    // that and force a paid unwind. Raise EXEC_KALSHI_FIRST_MIN_NOTIONAL_CENTS
                    // (default 100 = $1.00) to add headroom for partial fills.
                    let min_notional_cents: i64 =
                        std::env::var("EXEC_KALSHI_FIRST_MIN_NOTIONAL_CENTS")
                            .ok()
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(100)
                            .max(100);
                    let poly_notional = (contracts as f64) * (poly_max_price_cents as f64) / 100.0;
                    if (contracts * poly_max_price_cents) < min_notional_cents {
                        return Err(anyhow!(
                "Polymarket order below minimum notional: notional=${:.4} (floor=${:.2}), price_cents={}, qty={}",
                poly_notional, min_notional_cents as f64 / 100.0, poly_max_price_cents, contracts
            ));
                    }

                    // PRE-CHECK: Re-read Poly book depth before committing Kalshi capital.
                    {
                        let market_state = &self.state.markets[req.market_id as usize];
                        let (_poly_yes_ask, _poly_no_ask, _poly_yes_size, poly_no_size) =
                            market_state.poly.load();
                        let live_poly_size = poly_no_size as i64;
                        if live_poly_size < contracts {
                            warn!(
                    "[EXEC][KALSHI-FIRST] ❌ Poly NO book too thin: live_size={} < contracts={} → aborting before Kalshi",
                    live_poly_size, contracts
                );
                            return Err(anyhow!("kalshi_first_poly_book_thin"));
                        }
                    }

                    let kalshi_dry_run = std::env::var("KALSHI_DRY_RUN")
                        .map(|v| v == "1" || v.to_lowercase() == "true")
                        .unwrap_or(false);

                    let (kalshi_filled, kalshi_cost, kalshi_order_id) = if kalshi_dry_run {
                        info!(
                            "[EXEC][KALSHI] DRY RUN - would SELL {} @{}c x{} (ticker={})",
                            confirmed.kalshi_sell_side,
                            confirmed.kalshi_sell_limit,
                            contracts,
                            pair.kalshi_market_ticker
                        );
                        let simulated_cost = (100 - confirmed.kalshi_sell_limit) * contracts;
                        (contracts, simulated_cost, format!("DRY_RUN_{}", contracts))
                    } else {
                        match self
                            .kalshi
                            .sell_ioc(
                                &pair.kalshi_market_ticker,
                                confirmed.kalshi_sell_side,
                                confirmed.kalshi_sell_limit,
                                contracts,
                            )
                            .await
                        {
                            Ok(resp) => {
                                info!(
                        "[EXEC][KALSHI] first leg response: status={} filled={} remaining={:?} order_id={}",
                        resp.order.status,
                        resp.order.filled_count(),
                        resp.order.remaining_count_val(),
                        resp.order.order_id
                    );
                                let filled = resp.order.filled_count();
                                let cost = crate::crypto_safety::kalshi_sell_economic_cost_cents(
                                    filled,
                                    resp.order.total_fill_cost_cents(),
                                );
                                (filled, cost, resp.order.order_id)
                            }
                            Err(e) => {
                                warn!("[EXEC][KALSHI] first leg order error: {}", e);
                                (0, 0, String::new())
                            }
                        }
                    };

                    if kalshi_filled <= 0 {
                        return Ok((0, 0, 0, 0, String::new(), kalshi_order_id, 0.0, 0.0));
                    }

                    let min_profit: i16 = min_profit_for_league(&pair.league);

                    let kalshi_cost_per_contract =
                        crate::crypto_safety::avg_cost_ceil(kalshi_cost, kalshi_filled);
                    let poly_price_to_use = crate::crypto_safety::poly_hedge_price_from_kalshi_cost(
                        kalshi_cost_per_contract,
                        min_profit as i64,
                    ) as u16;

                    let poly_notional = (kalshi_filled as f64) * (poly_price_to_use as f64) / 100.0;
                    if poly_notional < 1.0 {
                        warn!(
                "[EXEC][UCL] Poly min notional failed after Kalshi fill: notional=${:.4} < $1.00 (price={}c qty={})",
                poly_notional, poly_price_to_use, kalshi_filled
            );
                        // Immediately sell the contracts we hold to unwind.
                        // "sell YES" = bought NO at (100-sell_limit)c. Unwind = sell NO. And vice versa.
                        let unwind_side: &'static str = if confirmed.kalshi_sell_side == "yes" {
                            "no"
                        } else {
                            "yes"
                        };
                        let entry_cost = (100 - confirmed.kalshi_sell_limit).clamp(1, 99);
                        let unwind_max_slippage: i64 =
                            std::env::var("EXEC_KALSHI_BUYBACK_MAX_SLIPPAGE")
                                .ok()
                                .and_then(|v| v.parse::<i64>().ok())
                                .unwrap_or_else(|| {
                                    warn!(
                                "[EXEC] EXEC_KALSHI_BUYBACK_MAX_SLIPPAGE not set, defaulting to 5c"
                            );
                                    5
                                });
                        let unwind_limit = (entry_cost - unwind_max_slippage).clamp(1, 99);
                        warn!(
                "[EXEC][KALSHI-FIRST] ⚠️ Selling {} {} @{}c to unwind (entry={}c, sell was @{}c)",
                kalshi_filled, unwind_side, unwind_limit, entry_cost, confirmed.kalshi_sell_limit
            );
                        match self
                            .kalshi
                            .sell_ioc(
                                &pair.kalshi_market_ticker,
                                unwind_side,
                                unwind_limit,
                                kalshi_filled,
                            )
                            .await
                        {
                            Ok(resp) => {
                                let bb_filled = resp.order.filled_count();
                                let bb_cost = resp.order.total_fill_cost_cents();
                                let unfilled = kalshi_filled - bb_filled;
                                info!(
                        "[EXEC][KALSHI-FIRST] Unwind result: filled={}/{} @{}c cost={}c",
                        bb_filled, kalshi_filled, unwind_limit, bb_cost
                    );
                                // Realized P&L: an unwound contract pairs the open and close legs
                                // and settles at 100c (same identity as actual_profit). Feeds the
                                // daily-loss breaker, which previously never saw unwind losses.
                                if bb_filled > 0 && kalshi_filled > 0 {
                                    self.circuit_breaker.record_realized_pnl_cents(
                                        crate::crypto_safety::unwind_pnl_cents(
                                            kalshi_cost,
                                            kalshi_filled,
                                            bb_cost,
                                            bb_filled,
                                        ),
                                    );
                                }
                                if unfilled > 0 {
                                    warn!(
                            "[EXEC][KALSHI-FIRST] ⚠️ sell_ioc unwind partial: {}/{} filled, trying sell_market for remaining {}",
                            bb_filled, kalshi_filled, unfilled
                        );
                                    match self
                                        .kalshi
                                        .sell_market(
                                            &pair.kalshi_market_ticker,
                                            unwind_side,
                                            unfilled,
                                        )
                                        .await
                                    {
                                        Ok(mkt_resp) => {
                                            let mkt_filled = mkt_resp.order.filled_count();
                                            let mkt_cost = mkt_resp.order.total_fill_cost_cents();
                                            let still_open = unfilled - mkt_filled;
                                            info!(
                                    "[EXEC][KALSHI-FIRST] Market unwind: {}/{} filled, cost={}c",
                                    mkt_filled, unfilled, mkt_cost
                                );
                                            if mkt_filled > 0 && kalshi_filled > 0 {
                                                self.circuit_breaker.record_realized_pnl_cents(
                                                    crate::crypto_safety::unwind_pnl_cents(
                                                        kalshi_cost,
                                                        kalshi_filled,
                                                        mkt_cost,
                                                        mkt_filled,
                                                    ),
                                                );
                                            }
                                            if still_open > 0 {
                                                warn!(
                                        "[EXEC][KALSHI-FIRST] ⚠️ Unwind STILL incomplete after market order: {} contracts remain naked",
                                        still_open
                                    );
                                                self.naked_kalshi_tickers
                                                    .lock()
                                                    .await
                                                    .insert(pair.kalshi_market_ticker.to_string());
                                            }
                                        }
                                        Err(e) => {
                                            warn!(
                                                "[EXEC][KALSHI-FIRST] Market unwind error: {}",
                                                e
                                            );
                                            self.naked_kalshi_tickers
                                                .lock()
                                                .await
                                                .insert(pair.kalshi_market_ticker.to_string());
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                warn!("[EXEC][KALSHI-FIRST] Unwind sell error: {}", e);
                                self.naked_kalshi_tickers
                                    .lock()
                                    .await
                                    .insert(pair.kalshi_market_ticker.to_string());
                            }
                        }
                        self.record_completed_live_attempt(
                            trade_id,
                            "forced_unwind_poly_min_notional",
                        );
                        return Ok((0, 0, 0, 0, String::new(), kalshi_order_id, 0.0, 0.0));
                    }

                    info!(
                        "[EXEC][UCL] Kalshi-first hedge: filled={} @{}c -> Poly max {}c",
                        kalshi_filled, kalshi_cost_per_contract, poly_price_to_use
                    );

                    let poly_dry_run = std::env::var("POLY_DRY_RUN")
                        .map(|v| v == "1" || v.to_lowercase() == "true")
                        .unwrap_or(false);

                    let mut poly_fill_for_reconcile: Option<crate::polymarket_clob::PolyFillAsync> =
                        None;
                    let (poly_filled, poly_cost, poly_order_id, _poly_filled_exact) =
                        if poly_dry_run {
                            info!(
                                "[EXEC][POLY] DRY RUN - would BUY NO @{:.4} x{} (token={})",
                                cents_to_price(poly_price_to_use),
                                kalshi_filled,
                                pair.poly_no_token
                            );
                            let simulated_cost = (poly_price_to_use as i64) * kalshi_filled;
                            (
                                kalshi_filled,
                                simulated_cost,
                                format!("DRY_RUN_NO_{}", kalshi_filled),
                                kalshi_filled as f64,
                            )
                        } else {
                            match self
                                .poly_async
                                .buy_fok(
                                    &pair.poly_no_token,
                                    cents_to_price(poly_price_to_use),
                                    kalshi_filled as f64,
                                )
                                .await
                            {
                                Ok(fill) => {
                                    let raw_filled = fill.filled_size;
                                    let filled_int = raw_filled.floor() as i64;
                                    let order_id = fill.order_id.clone();

                                    let estimated_cost_cents =
                                        (poly_price_to_use as f64 * raw_filled) as i64;
                                    let poly_reported_cost_cents = (fill.fill_cost * 100.0) as i64;

                                    let cost_cents = if fill.fill_cost_is_actual {
                                        poly_reported_cost_cents
                                    } else if (estimated_cost_cents as f64
                                        - poly_reported_cost_cents as f64)
                                        .abs()
                                        / poly_reported_cost_cents.max(1) as f64
                                        > 0.20
                                    {
                                        estimated_cost_cents.max(poly_reported_cost_cents)
                                    } else {
                                        estimated_cost_cents
                                    };

                                    if !fill.fill_cost_is_actual
                                        && estimated_cost_cents != poly_reported_cost_cents
                                    {
                                        warn!(
                            "[EXEC][POLY] Cost mismatch: est={}c reported={}c (using {}c)",
                            estimated_cost_cents, poly_reported_cost_cents, cost_cents
                        );
                                    }

                                    poly_fill_for_reconcile = Some(fill);
                                    (filled_int, cost_cents, order_id, raw_filled)
                                }
                                Err(e) => {
                                    warn!("[EXEC][POLY] order error: {}", e);
                                    (0, 0, String::new(), 0.0)
                                }
                            }
                        };
                    let (
                        poly_filled,
                        poly_cost,
                        poly_order_id,
                        _poly_filled_exact,
                        poly_fill_for_reconcile,
                    ) = if poly_filled <= 0 && !poly_dry_run {
                        warn!(
                    "[EXEC][KALSHI-FIRST] FOK hedge returned 0 fill — retrying with FAK for {} contracts",
                    kalshi_filled
                );
                        match self
                            .poly_async
                            .buy_fak(
                                &pair.poly_no_token,
                                cents_to_price(poly_price_to_use),
                                kalshi_filled as f64,
                            )
                            .await
                        {
                            Ok(fill) => {
                                let raw_filled = fill.filled_size;
                                let filled_int = raw_filled.floor() as i64;
                                let order_id = fill.order_id.clone();
                                let estimated_cost_cents =
                                    (poly_price_to_use as f64 * raw_filled) as i64;
                                let poly_reported_cost_cents = (fill.fill_cost * 100.0) as i64;
                                let cost_cents = if fill.fill_cost_is_actual {
                                    poly_reported_cost_cents
                                } else {
                                    estimated_cost_cents
                                };
                                info!(
                            "[EXEC][KALSHI-FIRST] FAK retry: filled={} (raw={:.4}) cost={}c",
                            filled_int, raw_filled, cost_cents
                        );
                                let pfr = Some(fill);
                                (filled_int, cost_cents, order_id, raw_filled, pfr)
                            }
                            Err(e) => {
                                warn!("[EXEC][KALSHI-FIRST] FAK retry also failed: {}", e);
                                (0, 0, String::new(), 0.0, None)
                            }
                        }
                    } else {
                        (
                            poly_filled,
                            poly_cost,
                            poly_order_id,
                            _poly_filled_exact,
                            poly_fill_for_reconcile,
                        )
                    };

                    if poly_filled <= 0 {
                        // Poly hedge failed — unwind by selling the contracts we hold.
                        // "sell YES" on Kalshi = bought NO contracts at (100 - sell_limit)c. Unwind = sell NO.
                        // "sell NO" on Kalshi = bought YES contracts at (100 - sell_limit)c. Unwind = sell YES.
                        let unwind_side: &'static str = if confirmed.kalshi_sell_side == "yes" {
                            "no"
                        } else {
                            "yes"
                        };

                        // Read live book to get actual current bid — entry price can be stale if market moved
                        let live_bid = match self
                            .kalshi
                            .get_orderbook_bids(&pair.kalshi_market_ticker)
                            .await
                        {
                            Ok((yes_bid, no_bid)) => {
                                let bid = if unwind_side == "yes" {
                                    yes_bid
                                } else {
                                    no_bid
                                };
                                info!("[EXEC][KALSHI-FIRST] Live book for unwind: yes_bid={}c no_bid={}c, selling {} at bid={}c",
                        yes_bid, no_bid, unwind_side, bid);
                                bid
                            }
                            Err(e) => {
                                warn!(
                                    "[EXEC][KALSHI-FIRST] Failed to read live book for unwind: {}",
                                    e
                                );
                                (100 - confirmed.kalshi_sell_limit).clamp(1, 99)
                            }
                        };

                        // Sell at live bid minus 2c buffer to ensure fill even with slight movement
                        let unwind_limit = (live_bid - 2).clamp(1, 99);
                        warn!(
                "[EXEC][KALSHI-FIRST] ⚠️ Poly hedge failed (0 filled). Selling {} {} @{}c to unwind (live_bid={}c)",
                kalshi_filled, unwind_side, unwind_limit, live_bid
            );
                        match self
                            .kalshi
                            .sell_ioc(
                                &pair.kalshi_market_ticker,
                                unwind_side,
                                unwind_limit,
                                kalshi_filled,
                            )
                            .await
                        {
                            Ok(resp) => {
                                let bb_filled = resp.order.filled_count();
                                let bb_cost = resp.order.total_fill_cost_cents();
                                let unfilled = kalshi_filled - bb_filled;
                                info!(
                        "[EXEC][KALSHI-FIRST] ✅ Unwind sell: {}/{} {} @{}c filled, cost={}c",
                        bb_filled, kalshi_filled, unwind_side, unwind_limit, bb_cost
                    );
                                // Realized P&L: an unwound contract pairs the open and close legs
                                // and settles at 100c (same identity as actual_profit). Feeds the
                                // daily-loss breaker, which previously never saw unwind losses.
                                if bb_filled > 0 && kalshi_filled > 0 {
                                    self.circuit_breaker.record_realized_pnl_cents(
                                        100 * bb_filled
                                            - kalshi_cost * bb_filled / kalshi_filled
                                            - bb_cost,
                                    );
                                }
                                if unfilled > 0 {
                                    warn!(
                            "[EXEC][KALSHI-FIRST] ⚠️ sell_ioc unwind partial: {}/{} filled, trying sell_market for remaining {}",
                            bb_filled, kalshi_filled, unfilled
                        );
                                    match self
                                        .kalshi
                                        .sell_market(
                                            &pair.kalshi_market_ticker,
                                            unwind_side,
                                            unfilled,
                                        )
                                        .await
                                    {
                                        Ok(mkt_resp) => {
                                            let mkt_filled = mkt_resp.order.filled_count();
                                            let mkt_cost = mkt_resp.order.total_fill_cost_cents();
                                            let still_open = unfilled - mkt_filled;
                                            info!(
                                    "[EXEC][KALSHI-FIRST] Market unwind: {}/{} filled, cost={}c",
                                    mkt_filled, unfilled, mkt_cost
                                );
                                            if mkt_filled > 0 && kalshi_filled > 0 {
                                                self.circuit_breaker.record_realized_pnl_cents(
                                                    100 * mkt_filled
                                                        - kalshi_cost * mkt_filled / kalshi_filled
                                                        - mkt_cost,
                                                );
                                            }
                                            if still_open > 0 {
                                                warn!(
                                        "[EXEC][KALSHI-FIRST] ⚠️ Unwind STILL incomplete after market order: {} contracts remain naked",
                                        still_open
                                    );
                                                self.naked_kalshi_tickers
                                                    .lock()
                                                    .await
                                                    .insert(pair.kalshi_market_ticker.to_string());
                                            }
                                        }
                                        Err(e) => {
                                            warn!(
                                                "[EXEC][KALSHI-FIRST] Market unwind error: {}",
                                                e
                                            );
                                            self.naked_kalshi_tickers
                                                .lock()
                                                .await
                                                .insert(pair.kalshi_market_ticker.to_string());
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                warn!("[EXEC][KALSHI-FIRST] Unwind sell error: {}", e);
                                self.naked_kalshi_tickers
                                    .lock()
                                    .await
                                    .insert(pair.kalshi_market_ticker.to_string());
                            }
                        }
                        // Return (0, 0) so auto_close_background doesn't try to close again
                        self.record_completed_live_attempt(trade_id, "forced_unwind_poly_failed");
                        return Ok((0, 0, 0, 0, String::new(), kalshi_order_id, 0.0, 0.0));
                    }

                    let (poly_filled, poly_cost, poly_filled_exact) = self
                        .reconcile_poly_for_reporting(
                            poly_fill_for_reconcile,
                            poly_filled,
                            poly_cost,
                        )
                        .await;

                    let mut kalshi_filled = kalshi_filled;
                    let mut kalshi_cost = kalshi_cost;
                    let mut kalshi_order_id = kalshi_order_id;

                    if poly_filled > kalshi_filled {
                        let extra = poly_filled - kalshi_filled;
                        if order_debug_enabled() {
                            info!(
                    "[EXEC][UCL] Poly overfill detected: poly={} kalshi={} -> selling {} more on Kalshi (market)",
                    poly_filled, kalshi_filled, extra
                );
                        }

                        let (extra_filled, extra_cost, extra_order_id): (i64, i64, String) =
                            if kalshi_dry_run {
                                info!(
                                    "[EXEC][KALSHI] DRY RUN - would SELL_MKT {} x{} (ticker={})",
                                    confirmed.kalshi_sell_side, extra, pair.kalshi_market_ticker
                                );
                                let simulated_cost = kalshi_cost_per_contract * extra;
                                (extra, simulated_cost, format!("DRY_RUN_MKT_{}", extra))
                            } else {
                                match self
                                    .kalshi
                                    .sell_market(
                                        &pair.kalshi_market_ticker,
                                        confirmed.kalshi_sell_side,
                                        extra,
                                    )
                                    .await
                                {
                                    Ok(resp) => {
                                        info!(
                            "[EXEC][KALSHI] market hedge response: status={} filled={} remaining={:?} order_id={}",
                            resp.order.status,
                            resp.order.filled_count(),
                            resp.order.remaining_count_val(),
                            resp.order.order_id
                                        );
                                        let filled = resp.order.filled_count();
                                        let cost =
                                            crate::crypto_safety::kalshi_sell_economic_cost_cents(
                                                filled,
                                                resp.order.total_fill_cost_cents(),
                                            );
                                        (filled, cost, resp.order.order_id)
                                    }
                                    Err(e) => {
                                        warn!("[EXEC][KALSHI] market hedge order error: {}", e);
                                        (0, 0, String::new())
                                    }
                                }
                            };

                        if extra_filled > 0 {
                            kalshi_filled += extra_filled;
                            kalshi_cost += extra_cost;
                            if !extra_order_id.is_empty() {
                                kalshi_order_id = if kalshi_order_id.is_empty() {
                                    extra_order_id
                                } else {
                                    format!("{},{}", kalshi_order_id, extra_order_id)
                                };
                            }
                        }
                    } else if kalshi_filled > poly_filled {
                        let excess = kalshi_filled - poly_filled;
                        let unwind_side: &'static str = if confirmed.kalshi_sell_side == "yes" {
                            "no"
                        } else {
                            "yes"
                        };
                        if order_debug_enabled() {
                            info!(
                    "[EXEC][UCL] Kalshi excess detected: kalshi={} poly={} -> selling {} {} contracts to unwind",
                    kalshi_filled, poly_filled, excess, unwind_side
                );
                        }

                        let (close_filled, _close_cost, close_order_id): (i64, i64, String) =
                            if kalshi_dry_run {
                                info!(
                                    "[EXEC][KALSHI] DRY RUN - would SELL_MKT {} x{} (ticker={})",
                                    unwind_side, excess, pair.kalshi_market_ticker
                                );
                                let simulated_cost = kalshi_cost_per_contract * excess;
                                (
                                    excess,
                                    simulated_cost,
                                    format!("DRY_RUN_MKT_SELL_{}", excess),
                                )
                            } else {
                                // Read live book for current bid instead of using stale entry price
                                let live_bid = match self
                                    .kalshi
                                    .get_orderbook_bids(&pair.kalshi_market_ticker)
                                    .await
                                {
                                    Ok((yb, nb)) => {
                                        let bid = if unwind_side == "yes" { yb } else { nb };
                                        info!("[EXEC][KALSHI] Live book for excess close: bid={}c for {}", bid, unwind_side);
                                        bid
                                    }
                                    Err(e) => {
                                        warn!("[EXEC][KALSHI] Failed to read live book for excess close: {}", e);
                                        kalshi_cost_per_contract.clamp(1, 99)
                                    }
                                };
                                let unwind_limit = (live_bid - 2).clamp(1, 99);
                                match self
                                    .kalshi
                                    .sell_ioc(
                                        &pair.kalshi_market_ticker,
                                        unwind_side,
                                        unwind_limit,
                                        excess,
                                    )
                                    .await
                                {
                                    Ok(resp) => {
                                        let filled = resp.order.filled_count();
                                        let cost = resp.order.total_fill_cost_cents();
                                        (filled, cost, resp.order.order_id)
                                    }
                                    Err(e) => {
                                        warn!("[EXEC][KALSHI] unwind sell error: {}", e);
                                        self.naked_kalshi_tickers
                                            .lock()
                                            .await
                                            .insert(pair.kalshi_market_ticker.to_string());
                                        (0, 0, String::new())
                                    }
                                }
                            };

                        if close_filled < excess {
                            self.naked_kalshi_tickers
                                .lock()
                                .await
                                .insert(pair.kalshi_market_ticker.to_string());
                        }
                        if close_filled > 0 {
                            kalshi_filled -= close_filled;
                            let close_cost_est = kalshi_cost_per_contract * close_filled;
                            kalshi_cost = kalshi_cost.saturating_sub(close_cost_est);
                            if !close_order_id.is_empty() {
                                kalshi_order_id = if kalshi_order_id.is_empty() {
                                    close_order_id
                                } else {
                                    format!("{},{}", kalshi_order_id, close_order_id)
                                };
                            }
                        }
                    }

                    return Ok((
                        kalshi_filled,
                        poly_filled,
                        kalshi_cost,
                        poly_cost,
                        kalshi_order_id,
                        poly_order_id,
                        kalshi_filled as f64,
                        poly_filled_exact.unwrap_or(poly_filled as f64),
                    ));
                    // UCL_KALSHI_FIRST_END
                }

                // Execute Poly first; only hedge on Kalshi if Poly fills.
                // Note: Kalshi WS streams BIDS. To take YES exposure immediately, we SELL NO into the NO bid.

                // Pre-check Poly min notional ($1 by default) to avoid placing a naked Kalshi leg if Poly will reject.
                let poly_max_price_cents = confirmed.poly_max_price_cents.clamp(1, 99) as i64;
                let poly_notional = (contracts as f64) * (poly_max_price_cents as f64) / 100.0;
                if poly_notional < 1.0 {
                    return Err(anyhow!(
            "Polymarket order below minimum notional: notional=${:.4}, price_cents={}, qty={}",
            poly_notional, poly_max_price_cents, contracts
        ));
                }

                // Use the max price calculated in WS confirmation (already includes minimum slippage buffer)
                let poly_price_to_use = confirmed.poly_max_price_cents.clamp(1, 99) as u16;
                let slippage_buffer = (poly_price_to_use as i64) - confirmed.poly_exec_price_cents;

                let min_profit: i16 = min_profit_for_league(&pair.league);

                if order_debug_enabled() {
                    info!(
            "[EXEC] Poly price: confirmed={}¢ → max_allowed={}¢ (slippage_buffer={}¢ for min_profit={}¢)",
            confirmed.poly_exec_price_cents, poly_price_to_use, slippage_buffer, min_profit
        );
                } else {
                    debug!(
            "[EXEC] Poly price: confirmed={}¢ → max_allowed={}¢ (slippage_buffer={}¢ for min_profit={}¢)",
            confirmed.poly_exec_price_cents, poly_price_to_use, slippage_buffer, min_profit
        );
                }

                let _k_limit = confirmed.kalshi_sell_limit;

                // Pre-execution REST verification: check Kalshi bid via REST API before committing Poly capital.
                // The WS feed can deliver stale bids (especially on thin European soccer markets).
                // This adds ~50-100ms latency but prevents committing to trades based on phantom bids.
                let rest_verify_enabled = std::env::var("EXEC_REST_VERIFY_KALSHI")
                    .map(|v| v == "1" || v.to_lowercase() == "true")
                    .unwrap_or(true);

                if rest_verify_enabled {
                    match self
                        .kalshi
                        .get_orderbook_bids(&pair.kalshi_market_ticker)
                        .await
                    {
                        Ok((rest_yes_bid, rest_no_bid)) => {
                            let rest_bid = match confirmed.kalshi_sell_side {
                                "yes" => rest_yes_bid,
                                "no" => rest_no_bid,
                                _ => 0,
                            };
                            let ws_bid = confirmed.kalshi_best_bid;
                            let drift = (ws_bid - rest_bid).abs();

                            if rest_bid == 0 {
                                warn!("[EXEC] REST verify ABORT: Kalshi {} REST bid=0c (no orderbook) vs WS={}c — aborting trade", confirmed.kalshi_sell_side, ws_bid);
                                return Ok((0, 0, 0, 0, String::new(), String::new(), 0.0, 0.0));
                            } else if rest_bid < confirmed.kalshi_sell_limit {
                                warn!(
                        "[EXEC] REST verify ABORT: Kalshi {} REST bid={}c < required={}c (WS had {}c, drift={}c) — WS was stale!",
                        confirmed.kalshi_sell_side, rest_bid, confirmed.kalshi_sell_limit, ws_bid, drift
                    );
                                return Ok((0, 0, 0, 0, String::new(), String::new(), 0.0, 0.0));
                            } else if drift > 3 {
                                warn!(
                        "[EXEC] REST verify WARNING: Kalshi {} bid drift={}c (REST={}c vs WS={}c) — proceeding but WS may be lagging",
                        confirmed.kalshi_sell_side, drift, rest_bid, ws_bid
                    );
                            } else if order_debug_enabled() {
                                info!(
                                    "[EXEC] REST verify OK: Kalshi {} REST={}c WS={}c (drift={}c)",
                                    confirmed.kalshi_sell_side, rest_bid, ws_bid, drift
                                );
                            }
                        }
                        Err(e) => {
                            // REST failed — proceed with WS data (don't block trading on REST outage)
                            warn!("[EXEC] REST verify skipped (error: {})", e);
                        }
                    }
                }

                // Check if Poly dry run is enabled
                let poly_dry_run = std::env::var("POLY_DRY_RUN")
                    .map(|v| v == "1" || v.to_lowercase() == "true")
                    .unwrap_or(false);

                let mut poly_fill_for_reconcile: Option<crate::polymarket_clob::PolyFillAsync> =
                    None;
                let (poly_filled, poly_cost, poly_order_id, poly_filled_exact_raw) = if poly_dry_run
                {
                    info!(
                        "[EXEC][POLY] 🏃 DRY RUN - would BUY NO @{:.4} x{} (token={})",
                        cents_to_price(poly_price_to_use),
                        contracts,
                        pair.poly_no_token
                    );
                    // Simulate full fill for dry run
                    let simulated_cost = (poly_price_to_use as i64) * contracts;
                    (
                        contracts,
                        simulated_cost,
                        format!("DRY_RUN_NO_{}", contracts),
                        contracts as f64,
                    )
                } else {
                    match self
                        .poly_async
                        .buy_fok(
                            &pair.poly_no_token,
                            cents_to_price(poly_price_to_use),
                            contracts as f64,
                        )
                        .await
                    {
                        Ok(fill) => {
                            let raw_filled = fill.filled_size;
                            let hedged_qty = hedge_qty_from_fill(raw_filled);
                            let order_id = fill.order_id.clone();

                            // CRITICAL: Polymarket's fill_cost uses the LIMIT price, not actual fill price.
                            // Use WS execution price as baseline estimate for actual cost.
                            // This assumes fill price ≈ WS snapshot price (usually correct within slippage buffer).
                            let estimated_cost_cents =
                                (confirmed.poly_exec_price_cents as f64 * raw_filled) as i64;
                            let poly_reported_cost_cents = (fill.fill_cost * 100.0) as i64;

                            // If Poly's reported cost differs, use WS estimate (more accurate than Poly's limit-based calc).
                            // Only fall back to Poly's reported cost if WS estimate seems wrong (price moved significantly).
                            let cost_cents = if fill.fill_cost_is_actual {
                                poly_reported_cost_cents
                            } else if (estimated_cost_cents as f64
                                - poly_reported_cost_cents as f64)
                                .abs()
                                / poly_reported_cost_cents as f64
                                > 0.20
                            {
                                // If difference > 20%, price likely moved - use the higher (conservative) value
                                estimated_cost_cents.max(poly_reported_cost_cents)
                            } else {
                                // Otherwise trust WS estimate (more accurate)
                                estimated_cost_cents
                            };

                            if fill.fill_cost_is_actual
                                && estimated_cost_cents != poly_reported_cost_cents
                            {
                                info!(
                        "[EXEC][POLY] Actual fill cost reconciled: WS_estimate={}c actual={}c",
                        estimated_cost_cents, poly_reported_cost_cents
                    );
                            }

                            if !fill.fill_cost_is_actual
                                && estimated_cost_cents != poly_reported_cost_cents
                            {
                                warn!(
                        "[EXEC][POLY] ⚠️  Cost mismatch: WS_estimate={}¢ Poly_reported={}¢ (using {}¢)",
                        estimated_cost_cents, poly_reported_cost_cents, cost_cents
                    );
                            }

                            // Warn if we got a fractional fill or over-fill
                            if raw_filled > contracts as f64 + 0.001 {
                                warn!(
                        "[EXEC][POLY] ⚠️  Over-fill detected: requested={} filled={:.6} → hedging={} (over-fill={:.6} contracts)",
                        contracts, raw_filled, hedged_qty, raw_filled - contracts as f64
                    );
                            } else {
                                let hedge_diff = hedged_qty as f64 - raw_filled;
                                if hedge_diff.abs() > 0.001 {
                                    let label = if hedge_diff > 0.0 {
                                        "over-hedge"
                                    } else {
                                        "under-hedge"
                                    };
                                    warn!(
                            "[EXEC][POLY] ⚠️  Fractional fill: filled={:.6} → hedging={} ({}={:.6} contracts)",
                            raw_filled, hedged_qty, label, hedge_diff.abs()
                        );
                                }
                            }

                            poly_fill_for_reconcile = Some(fill);
                            (hedged_qty, cost_cents, order_id, raw_filled)
                        }
                        Err(e) => {
                            warn!("[EXEC][POLY] order error: {}", e);
                            return Ok((0, 0, 0, 0, String::new(), String::new(), 0.0, 0.0));
                        }
                    }
                };

                if poly_filled <= 0 {
                    return Ok((0, 0, 0, 0, poly_order_id, String::new(), 0.0, 0.0));
                }

                // Hedge the rounded filled quantity (half-up) to avoid systematic over-hedging
                // while still tracking large over-fills.
                let hedge_qty = poly_filled;

                // Calculate Kalshi limit based on Poly max price (limit) to avoid loss if Poly fills at max.
                // For KalshiYesPolyNo: We BUY Poly NO, SELL Kalshi NO (to take YES exposure)
                // Profit formula: kalshi_sell_revenue - poly_buy_cost - kalshi_fee >= 0 (break even on hedge)
                // Rearranging: kalshi_sell_revenue >= poly_buy_cost + kalshi_fee
                // So: kalshi_min_sell_price = (poly_total_cost + fees) / hedge_qty

                // CRITICAL: Use min_profit=0 here because the WS confirmation already allocated
                // profit margin as slippage buffer for Poly. If Poly filled at a higher price
                // (using that slippage buffer), we should NOT demand additional profit on Kalshi.
                // The confirmation guarantees at least 1¢ profit even at max Poly slippage,
                // so just breaking even on the hedge is sufficient.
                //
                // Example: paid 144¢ for 3.6, hedging 4
                // Need: (144 + 4*fee) / 4 = (144 + 8) / 4 = 38¢ per contract

                // Estimate Kalshi fee based on the confirmed bid (approximate)
                let est_kalshi_fee =
                    crate::types::kalshi_fee_cents(confirmed.kalshi_best_bid as u16) as i64;
                let poly_limit_price_cents = poly_price_to_use as i64;
                let poly_fee_per_contract = crate::types::poly_fee_cents(
                    poly_price_to_use,
                    crate::types::poly_fee_bps_for_pair(pair),
                ) as i64;

                // Calculate minimum sell price per contract - just cover max Poly cost + fees, no min_profit
                let total_fees = hedge_qty * est_kalshi_fee;
                let total_poly_fees = hedge_qty * poly_fee_per_contract;
                let total_revenue_needed =
                    poly_limit_price_cents * hedge_qty + total_fees + total_poly_fees;
                let kalshi_dynamic_limit = (total_revenue_needed / hedge_qty).clamp(1, 99);

                if order_debug_enabled() {
                    info!(
            "[EXEC] Kalshi dynamic limit: poly_filled={}@{}¢ (hedge_qty={}) → kalshi_min_sell={}¢ (confirmed_bid={}¢, allows {}¢ slippage)",
            poly_filled, poly_limit_price_cents, hedge_qty,
            kalshi_dynamic_limit, confirmed.kalshi_best_bid,
            (confirmed.kalshi_best_bid - kalshi_dynamic_limit).max(0)
        );
                } else {
                    debug!(
            "[EXEC] Kalshi dynamic limit: poly_filled={}@{}¢ (hedge_qty={}) → kalshi_min_sell={}¢ (confirmed_bid={}¢, allows {}¢ slippage)",
            poly_filled, poly_limit_price_cents, hedge_qty,
            kalshi_dynamic_limit, confirmed.kalshi_best_bid,
            (confirmed.kalshi_best_bid - kalshi_dynamic_limit).max(0)
        );
                }

                // Fix B: Re-read live Kalshi bid at hedge time — Kalshi may have moved during Poly's
                // fill polling window (3–8s). If the bid has dropped below our required limit, abort
                // the hedge now and fall through to the Poly unwind instead of placing a losing order.
                let live_kalshi_bid = {
                    let market_state = &self.state.markets[req.market_id as usize];
                    let (live_yes_bid, live_no_bid) = market_state.kalshi.load_bids();
                    match confirmed.kalshi_sell_side {
                        "yes" => live_yes_bid as i64,
                        "no" => live_no_bid as i64,
                        _ => confirmed.kalshi_best_bid,
                    }
                };
                // Hedge retry: allow retrying at a worse price (small loss) to avoid costly unwind
                let hedge_retry_enabled: bool = std::env::var("EXEC_HEDGE_RETRY_ENABLED")
                    .map(|v| v == "1" || v.to_lowercase() == "true")
                    .unwrap_or(true);
                let hedge_retry_min_profit: i64 = std::env::var("EXEC_HEDGE_RETRY_MIN_PROFIT")
        .ok().and_then(|v| v.parse::<i64>().ok()).unwrap_or_else(|| {
            warn!("[EXEC] EXEC_HEDGE_RETRY_MIN_PROFIT not set, defaulting to -2 (allows loss-taking hedges)");
            -2
        });

                let hedge_retry_limit =
                    (kalshi_dynamic_limit + hedge_retry_min_profit).clamp(1, 99);

                let (hedge_aborted, hedge_limit_to_use) = if live_kalshi_bid >= kalshi_dynamic_limit
                {
                    if order_debug_enabled() {
                        info!(
                            "[EXEC] Kalshi live bid OK: live={}¢ >= required={}¢ (detection={}¢)",
                            live_kalshi_bid, kalshi_dynamic_limit, confirmed.kalshi_best_bid
                        );
                    }
                    (false, kalshi_dynamic_limit)
                } else if hedge_retry_enabled && live_kalshi_bid >= hedge_retry_limit {
                    warn!(
            "[EXEC] ⚠️ Kalshi bid below break-even but within retry range: live={}¢, break_even={}¢, retry_limit={}¢ → retrying hedge at {}¢",
            live_kalshi_bid, kalshi_dynamic_limit, hedge_retry_limit, live_kalshi_bid
        );
                    (false, live_kalshi_bid)
                } else {
                    warn!(
            "[EXEC] ❌ Kalshi bid moved since detection: live={}¢ < retry_limit={}¢ (break_even={}¢, detection={}¢) → skipping hedge, unwinding Poly NO",
            live_kalshi_bid, hedge_retry_limit, kalshi_dynamic_limit, confirmed.kalshi_best_bid
        );
                    (true, kalshi_dynamic_limit)
                };

                // Check if Kalshi dry run is enabled
                let kalshi_dry_run = std::env::var("KALSHI_DRY_RUN")
                    .map(|v| v == "1" || v.to_lowercase() == "true")
                    .unwrap_or(false);

                let (kalshi_filled, kalshi_cost, kalshi_order_id) = if hedge_aborted {
                    (0_i64, 0_i64, String::new())
                } else if kalshi_dry_run {
                    info!(
                        "[EXEC][KALSHI] 🏃 DRY RUN - would SELL {} @{}¢ x{} (ticker={})",
                        confirmed.kalshi_sell_side,
                        hedge_limit_to_use,
                        hedge_qty,
                        pair.kalshi_market_ticker
                    );
                    // Simulate full fill for dry run
                    let simulated_cost = (100 - hedge_limit_to_use) * hedge_qty;
                    (hedge_qty, simulated_cost, format!("DRY_RUN_{}", hedge_qty))
                } else {
                    match self
                        .kalshi
                        .sell_ioc(
                            &pair.kalshi_market_ticker,
                            confirmed.kalshi_sell_side,
                            hedge_limit_to_use,
                            hedge_qty,
                        )
                        .await
                    {
                        Ok(resp) => {
                            info!(
                    "[EXEC][KALSHI] hedge response: status={} filled={} remaining={:?} order_id={}",
                    resp.order.status,
                    resp.order.filled_count(),
                    resp.order.remaining_count_val(),
                    resp.order.order_id
                            );
                            let filled = resp.order.filled_count();
                            let cost = crate::crypto_safety::kalshi_sell_economic_cost_cents(
                                filled,
                                resp.order.total_fill_cost_cents(),
                            );
                            (filled, cost, resp.order.order_id)
                        }
                        Err(e) => {
                            warn!("[EXEC][KALSHI] hedge order error: {}", e);
                            (0, 0, String::new())
                        }
                    }
                };

                // === SIMPLE RECOVERY: If Kalshi hedge failed, sell on Poly until sold ===
                if poly_filled > 0 && kalshi_filled == 0 {
                    // Wait briefly for Polymarket shares to settle
                    let settle_wait_secs: u64 = std::env::var("EXEC_SETTLE_WAIT_SECS")
                        .ok()
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(2);
                    tokio::time::sleep(Duration::from_secs(settle_wait_secs)).await;

                    // Reconcile fills before auto-sell so we don't try to sell more than we own.
                    let fill_for_reconcile = poly_fill_for_reconcile.clone();
                    let (recon_filled, recon_cost, recon_exact) = self
                        .reconcile_poly_for_reporting(
                            fill_for_reconcile.clone(),
                            poly_filled,
                            poly_cost,
                        )
                        .await;
                    let sell_qty_exact = if poly_filled_exact_raw > 0.0 {
                        quantize_poly_sell_size(poly_filled_exact_raw)
                    } else {
                        recon_exact
                            .map(quantize_poly_sell_size)
                            .unwrap_or(recon_filled as f64)
                    }
                    .max(0.0);

                    let poly_avg_price = if sell_qty_exact > 0.0 {
                        (recon_cost as f64 / sell_qty_exact).round() as i64
                    } else {
                        0
                    };

                    // Check if position moved favorably before panic-selling
                    let pre_unwind_bid = self
                        .poly_async
                        .get_best_bid_price(&pair.poly_no_token)
                        .await
                        .map(|b| ((b * 100.0).round() as i64).clamp(1, 99))
                        .unwrap_or(0);
                    let favorable = pre_unwind_bid > 0 && pre_unwind_bid >= poly_avg_price;

                    warn!(
            "[EXEC] Kalshi hedge FAILED - selling {} Poly NO contracts (entry: {}c, live_bid: {}c, {})",
            sell_qty_exact, poly_avg_price, pre_unwind_bid,
            if favorable { "FAVORABLE - selling at profit/break-even" } else { "ADVERSE - selling at loss" }
        );
                    if !order_debug_enabled() {
                        info!(
                            "[EXEC] 🔁Entering sell loop (Poly NO): {:.4} contracts",
                            sell_qty_exact
                        );
                    }

                    // Keep trying to sell on Poly until the position is fully closed
                    let mut remaining = quantize_poly_sell_size(sell_qty_exact);
                    let mut total_revenue = 0_i64;
                    let mut attempt = 0_u64;
                    let mut final_order_id = String::new();
                    let sell_timeout_secs: u64 = std::env::var("EXEC_SELL_TIMEOUT_SECS")
                        .ok()
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(300)
                        .max(30)
                        .min(3600);
                    let sell_start = Instant::now();

                    // Escalation thresholds for sell loop
                    let escalate_1_secs: u64 = std::env::var("EXEC_ESCALATE_1_SECS")
                        .ok()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(60);
                    let escalate_2_secs: u64 = std::env::var("EXEC_ESCALATE_2_SECS")
                        .ok()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(120);

                    info!("[EXEC] Waiting 3s for Poly on-chain settlement before sell-back...");
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    while remaining > 0.0001 {
                        if sell_start.elapsed() >= Duration::from_secs(sell_timeout_secs) {
                            warn!(
                                "[EXEC] Sell loop timeout after {}s - {:.4} contracts still open",
                                sell_timeout_secs, remaining
                            );
                            break;
                        }
                        attempt += 1;
                        let elapsed_secs = sell_start.elapsed().as_secs();

                        // Log progress with escalation phase
                        if order_debug_enabled() && attempt % 10 == 0 {
                            let phase = if elapsed_secs >= escalate_2_secs {
                                "AGGRESSIVE"
                            } else if elapsed_secs >= escalate_1_secs {
                                "MODERATE"
                            } else {
                                "NORMAL"
                            };
                            info!(
                                "[EXEC] Sell attempt {} - {:.4} remaining, elapsed={}s [{}]",
                                attempt, remaining, elapsed_secs, phase
                            );
                        }

                        // Backoff: 500ms for first 20 attempts, then 1s, then 2s
                        let wait_ms = if attempt <= 20 {
                            500
                        } else if attempt <= 50 {
                            1000
                        } else {
                            2000
                        };

                        // Escalating floor: protects against dumping into a crash, but never caps upside
                        let floor_pct = if elapsed_secs >= escalate_2_secs {
                            0.70 // Phase 3: accept up to 30% loss
                        } else if elapsed_secs >= escalate_1_secs {
                            0.80 // Phase 2: accept up to 20% loss
                        } else {
                            0.90 // Phase 1: normal 10% discount
                        };
                        let floor_cents: i64 = if poly_avg_price > 0 {
                            ((poly_avg_price as f64) * floor_pct).round().max(1.0) as i64
                        } else {
                            1
                        };

                        // Always sell at the live bid — position may have moved in our favor
                        let price_cents: i64 = match self
                            .poly_async
                            .get_best_bid_price(&pair.poly_no_token)
                            .await
                        {
                            Ok(bid) => {
                                let bid_cents = ((bid * 100.0).round() as i64).clamp(1, 99);
                                if bid_cents < floor_cents {
                                    if order_debug_enabled() && attempt % 20 == 0 {
                                        info!(
                                "[EXEC] NO sell: bid {}c below floor {}c - waiting (attempt {})...",
                                bid_cents, floor_cents, attempt
                            );
                                    }
                                    tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                                    continue;
                                }
                                bid_cents
                            }
                            Err(e) => {
                                warn!(
                                    "[EXEC] Failed to get best bid on attempt {}: {}",
                                    attempt, e
                                );
                                tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                                continue;
                            }
                        };

                        let sell_price = cents_to_price(price_cents as u16);

                        let sell_size = quantize_poly_sell_size(remaining);
                        if sell_size < 0.01 {
                            info!(
                    "[EXEC] Sell loop stopping: remaining {:.6} below 0.01 contract precision",
                    remaining
                );
                            break;
                        }

                        match self
                            .poly_async
                            .sell_fak(&pair.poly_no_token, sell_price, sell_size)
                            .await
                        {
                            Ok(fill) => {
                                let filled = fill.filled_size;
                                if filled > 0.0 {
                                    let revenue = (fill.fill_cost * 100.0) as i64;
                                    total_revenue += revenue;
                                    remaining = (remaining - filled).max(0.0);
                                    final_order_id = fill.order_id;

                                    if order_debug_enabled() {
                                        info!(
                                "[EXEC] Sold {:.4} contracts @{}c (remaining: {:.4}, total_revenue: {}c)",
                                filled, price_cents, remaining, total_revenue
                            );
                                    }
                                }
                            }
                            Err(e) => {
                                let msg = e.to_string();
                                if msg.contains("not enough balance") || msg.contains("allowance") {
                                    let settle_secs: u64 = std::env::var("POLY_SETTLE_WAIT_SECS")
                                        .ok()
                                        .and_then(|v| v.parse::<u64>().ok())
                                        .unwrap_or(4)
                                        .min(30);
                                    warn!(
                            "[EXEC] Sell order balance error (attempt {}), waiting {}s for settlement...",
                            attempt,
                            settle_secs.max(1)
                        );
                                    tokio::time::sleep(Duration::from_secs(settle_secs.max(1)))
                                        .await;
                                    let (recon_filled_retry, _recon_cost_retry, recon_exact_retry) =
                                        self.reconcile_poly_for_reporting(
                                            fill_for_reconcile.clone(),
                                            recon_filled,
                                            recon_cost,
                                        )
                                        .await;
                                    let retry_qty =
                                        recon_exact_retry.unwrap_or(recon_filled_retry as f64);
                                    let retry_qty = quantize_poly_sell_size(retry_qty);
                                    if retry_qty > 0.0 && retry_qty < remaining {
                                        remaining = retry_qty;
                                        if order_debug_enabled() {
                                            info!(
                                    "[EXEC] Adjusted remaining sell size to {:.4} after balance error",
                                    remaining
                                );
                                        }
                                    }
                                } else {
                                    warn!("[EXEC] Sell order error on attempt {}: {}", attempt, e);
                                }
                            }
                        }

                        if remaining > 0.0001 {
                            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                        }
                    }

                    let sold_contracts = (sell_qty_exact - remaining).max(0.0);
                    if remaining > 0.0001 {
                        if !order_debug_enabled() {
                            info!(
                                "[EXEC] ✅{:.2}/{:.2} contracts sold (partial)",
                                sold_contracts, sell_qty_exact
                            );
                        }
                        info!(
                "[EXEC] Position PARTIALLY CLOSED: sold {:.4} of {:.4} contracts | Exit: {}c | Remaining: {:.4}",
                sold_contracts, sell_qty_exact, total_revenue, remaining
            );

                        let msg = format!(
                            "HEDGE FAILED - PARTIAL CLOSE
Market: {}
Kalshi hedge failed, sold on Poly

Entry: {:.4} contracts @{}c (cost: {}c)
Exit: {}c revenue (sold {:.4} / {:.4} contracts, {} attempts, timeout {}s)
Remaining: {:.4} contracts still open",
                            pair.description,
                            sell_qty_exact,
                            poly_avg_price,
                            recon_cost,
                            total_revenue,
                            sold_contracts,
                            sell_qty_exact,
                            attempt,
                            sell_timeout_secs,
                            remaining
                        );
                        discord_alert(&msg).await;

                        // Record the realized portion (the remaining contracts' outcome is unknown).
                        if sell_qty_exact > 0.0 {
                            let sold_cost =
                                (recon_cost as f64 * (sold_contracts / sell_qty_exact)) as i64;
                            self.circuit_breaker
                                .record_realized_pnl_cents(total_revenue - sold_cost);
                        }

                        // Partial close: return only the remaining unsold contracts so the
                        // excess-close logic doesn't try to re-sell already-sold contracts.
                        let remaining_int = remaining.ceil() as i64;
                        return Ok((
                            0,
                            remaining_int,
                            0,
                            total_revenue,
                            String::new(),
                            final_order_id,
                            0.0,
                            remaining,
                        ));
                    }

                    let realized_pnl = total_revenue - recon_cost;
                    // Feed the unwind into the breaker so CB_MAX_DAILY_LOSS sees losses, not just
                    // clean-fill profits. No record_error here: a trip exits the process and must
                    // never fire mid-unwind; the daily-loss check gates the *next* trade instead.
                    self.circuit_breaker.record_realized_pnl_cents(realized_pnl);
                    if !order_debug_enabled() {
                        info!(
                            "[EXEC] ✅{:.2}/{:.2} contracts sold",
                            sell_qty_exact, sell_qty_exact
                        );
                    }
                    info!(
            "[EXEC] Position CLOSED: {:.4} contracts sold | Entry: {}c | Exit: {}c | P&L: {}c ({})",
            sell_qty_exact, recon_cost, total_revenue, realized_pnl,
            if realized_pnl >= 0 { "PROFIT" } else { "LOSS" }
        );

                    // Discord alert
                    let pnl_emoji = if realized_pnl >= 0 { "+" } else { "" };
                    let msg = format!(
                        "HEDGE FAILED - POSITION CLOSED
Market: {}
Kalshi hedge failed, sold on Poly

Entry: {:.4} contracts @{}c (cost: {}c)
Exit: {}c revenue ({} attempts)
P&L: {}{}c",
                        pair.description,
                        sell_qty_exact,
                        poly_avg_price,
                        recon_cost,
                        total_revenue,
                        attempt,
                        pnl_emoji,
                        realized_pnl
                    );
                    discord_alert(&msg).await;

                    // Position fully closed by sell loop — return 0 for both legs so the
                    // excess-close logic doesn't try to sell contracts that no longer exist.
                    return Ok((
                        0,
                        0,
                        0,
                        total_revenue,
                        String::new(),
                        final_order_id,
                        0.0,
                        0.0,
                    ));
                }

                let (poly_filled, poly_cost, poly_filled_exact) = self
                    .reconcile_poly_for_reporting(poly_fill_for_reconcile, poly_filled, poly_cost)
                    .await;

                // Return in (YES, NO) order: Kalshi "YES-equivalent" fills (SELL NO), Poly NO fills.
                Ok((
                    kalshi_filled,
                    poly_filled,
                    kalshi_cost,
                    poly_cost,
                    kalshi_order_id,
                    poly_order_id,
                    kalshi_filled as f64,
                    poly_filled_exact.unwrap_or(poly_filled as f64),
                ))
            } // === SAME-PLATFORM: Poly YES + Poly NO ===
            ArbType::PolyOnly => {
                return Err(anyhow!("PolyOnly execution disabled"));
            }

            // === SAME-PLATFORM: Kalshi YES + Kalshi NO ===
            ArbType::KalshiOnly => {
                return Err(anyhow!("KalshiOnly execution disabled"));
            }
        }
    }

    async fn reconcile_poly_for_reporting(
        &self,
        poly_fill: Option<crate::polymarket_clob::PolyFillAsync>,
        poly_filled: i64,
        poly_cost: i64,
    ) -> (i64, i64, Option<f64>) {
        let Some(fill) = poly_fill else {
            return (poly_filled, poly_cost, None);
        };
        let mut exact = if fill.filled_size > 0.0 {
            Some(fill.filled_size)
        } else {
            None
        };

        if let Some(tracker) = &self.poly_user_fills {
            let timeout_ms: u64 = std::env::var("EXEC_RECON_TIMEOUT_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(2000);
            let timeout = Duration::from_millis(timeout_ms);
            let min_size = fill.filled_size.max(0.0);
            if min_size > 0.0 {
                if let Some(snapshot) = tracker
                    .wait_for_fill(&fill.order_id, min_size, timeout)
                    .await
                {
                    let ws_cost_cents = (snapshot.total_cost * 100.0).round() as i64;
                    let ws_filled = snapshot.total_size.floor() as i64;
                    exact = if snapshot.total_size > 0.0 {
                        Some(snapshot.total_size)
                    } else {
                        exact
                    };
                    if ws_cost_cents > 0 && ws_filled > 0 {
                        if ws_cost_cents != poly_cost {
                            info!(
                                "[EXEC][POLY] User WS cost: {}¢ → {}¢ (order_id={})",
                                poly_cost, ws_cost_cents, fill.order_id
                            );
                        }
                        if ws_filled != poly_filled {
                            info!(
                                "[EXEC][POLY] User WS fill size: {} → {} (order_id={})",
                                poly_filled, ws_filled, fill.order_id
                            );
                        }
                        return (ws_filled, ws_cost_cents, exact);
                    }
                }
            }
        }

        let Some(reconciled) = self.poly_async.reconcile_fill_cost(&fill).await else {
            return (poly_filled, poly_cost, exact);
        };

        let reconciled_cost_cents = (reconciled.fill_cost * 100.0) as i64;
        let reconciled_filled = reconciled.filled_size.ceil() as i64;
        if reconciled_cost_cents <= 0 || reconciled_filled <= 0 {
            return (poly_filled, poly_cost, exact);
        }
        exact = if reconciled.filled_size > 0.0 {
            Some(reconciled.filled_size)
        } else {
            exact
        };

        if reconciled_cost_cents != poly_cost {
            info!(
                "[EXEC][POLY] Post-hedge cost reconciled: {}¢ → {}¢ (order_id={})",
                poly_cost, reconciled_cost_cents, fill.order_id
            );
        }

        if reconciled_filled != poly_filled {
            info!(
                "[EXEC][POLY] Post-hedge fill size reconciled: {} → {} (order_id={})",
                poly_filled, reconciled_filled, fill.order_id
            );
        }

        (reconciled_filled, reconciled_cost_cents, exact)
    }

    async fn auto_close_background(
        kalshi: Arc<KalshiApiClient>,
        poly_async: Arc<SharedAsyncClient>,
        circuit_breaker: Arc<CircuitBreaker>,
        arb_type: ArbType,
        yes_filled: i64,
        no_filled: i64,
        yes_price: u16,
        no_price: u16,
        poly_yes_token: Arc<str>,
        poly_no_token: Arc<str>,
        kalshi_ticker: Arc<str>,
        original_cost_per_contract: i64,
        poly_yes_bid: u16,
        poly_no_bid: u16,
        _kalshi_yes_bid: u16,
        _kalshi_no_bid: u16,
        use_new_close_logic: bool,
    ) {
        let excess = (yes_filled - no_filled).abs();
        if excess == 0 {
            return;
        }

        let settle_secs: u64 = std::env::var("POLY_SETTLE_WAIT_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);

        // P&L here is ONLY for the *auto-close* leg vs the price you got on the excess leg.
        // We report it as realized P&L in cents on the closed quantity:
        //   - if excess was a BUY, we auto-close with a SELL: pnl = sell_px - buy_px
        //   - if excess was a SELL, we auto-close with a BUY: pnl = sell_px - buy_px
        let circuit_breaker = &circuit_breaker;
        let log_close_pnl =
            move |platform: &str, closed: i64, gross_cents: i64, close_is_buy: bool| {
                if closed <= 0 {
                    warn!("[EXEC] ⚠️ Failed to close {} excess - 0 filled", platform);
                    return;
                }

                let close_px = gross_cents / closed;
                let open_px = original_cost_per_contract;

                // If we BUY to close, gross_cents is a *cost*; if we SELL to close, it's proceeds.
                // Realized pnl is always (sell_px - buy_px) * qty.
                let realized_pnl = if close_is_buy {
                    // Open was a SELL at open_px; close is BUY at close_px
                    (open_px - close_px) * closed
                } else {
                    // Open was a BUY at open_px; close is SELL at close_px
                    (close_px - open_px) * closed
                };

                // Excess closes are realized P&L too — feed the daily-loss breaker.
                circuit_breaker.record_realized_pnl_cents(realized_pnl);

                if close_is_buy {
                    info!(
                        "[EXEC] ✅ Closed {} {} contracts (BUY @{}¢) spent {}¢ (P&L: {}¢)",
                        closed, platform, close_px, gross_cents, realized_pnl
                    );
                } else {
                    info!(
                        "[EXEC] ✅ Closed {} {} contracts (SELL @{}¢) received {}¢ (P&L: {}¢)",
                        closed, platform, close_px, gross_cents, realized_pnl
                    );
                }
            };

        match arb_type {
            ArbType::PolyOnly => {
                let (token, side, _price) = if yes_filled > no_filled {
                    (&poly_yes_token, "yes", yes_price)
                } else {
                    (&poly_no_token, "no", no_price)
                };
                let bid = if yes_filled > no_filled {
                    poly_yes_bid
                } else {
                    poly_no_bid
                };
                let close_price = match poly_async.get_best_bid_price(token).await {
                    Ok(price) => price,
                    Err(e) => {
                        warn!("[EXEC] Failed to get best bid for auto-close: {}", e);
                        cents_to_price(bid.max(1))
                    }
                };

                info!(
                    "[EXEC] 🔄 Waiting for Poly settlement before auto-close ({} {} contracts)",
                    excess, side
                );
                tokio::time::sleep(Duration::from_secs(settle_secs)).await;

                let sell_result = poly_async.sell_fak(token, close_price, excess as f64).await;
                match sell_result {
                    Ok(fill) => log_close_pnl(
                        "Poly",
                        fill.filled_size as i64,
                        (fill.fill_cost * 100.0) as i64,
                        false,
                    ),
                    Err(e) => warn!("[EXEC] ⚠️ Failed to close Poly excess: {}", e),
                }
            }

            ArbType::KalshiOnly => {
                // KalshiOnly: sell the excess contracts we hold
                let sell_side = if yes_filled > no_filled { "yes" } else { "no" };
                let live_bid = match kalshi.get_orderbook_bids(&kalshi_ticker).await {
                    Ok((yb, nb)) => {
                        let bid = if sell_side == "yes" { yb } else { nb };
                        info!(
                            "[EXEC] Live book for auto-close: bid={}c, selling {} {}",
                            bid, excess, sell_side
                        );
                        bid
                    }
                    Err(e) => {
                        warn!("[EXEC] Failed to read live book for auto-close: {}", e);
                        original_cost_per_contract.clamp(1, 99)
                    }
                };
                let sell_limit = (live_bid - 2).clamp(1, 99);
                match kalshi
                    .sell_ioc(&kalshi_ticker, sell_side, sell_limit, excess)
                    .await
                {
                    Ok(resp) => {
                        let filled = resp.order.filled_count();
                        let proceeds = resp.order.total_fill_cost_cents();
                        log_close_pnl("Kalshi", filled, proceeds, false);
                        if filled < excess {
                            warn!(
                                "[EXEC] ⚠️ Auto-close incomplete: {}/{} filled",
                                filled, excess
                            );
                        }
                    }
                    Err(e) => warn!("[EXEC] ⚠️ Failed to close Kalshi excess: {}", e),
                }
            }

            ArbType::PolyYesKalshiNo => {
                if yes_filled > no_filled {
                    let bid = if yes_filled > no_filled {
                        poly_yes_bid
                    } else {
                        poly_no_bid
                    };
                    let close_price = match poly_async.get_best_bid_price(&poly_yes_token).await {
                        Ok(price) => price,
                        Err(e) => {
                            warn!("[EXEC] Failed to get best bid for auto-close: {}", e);
                            cents_to_price(bid.max(1))
                        }
                    };
                    info!("[EXEC] 🔄 Waiting for Poly settlement before auto-close ({} yes contracts)", excess);
                    tokio::time::sleep(Duration::from_secs(settle_secs)).await;

                    let sell_result = poly_async
                        .sell_fak(&poly_yes_token, close_price, excess as f64)
                        .await;
                    match sell_result {
                        Ok(fill) => log_close_pnl(
                            "Poly",
                            fill.filled_size as i64,
                            (fill.fill_cost * 100.0) as i64,
                            false,
                        ),
                        Err(e) => warn!("[EXEC] ⚠️ Failed to close Poly excess: {}", e),
                    }
                } else {
                    // PolyYesKalshiNo: Kalshi leg was SELL YES = bought NO contracts. Excess = sell NO.
                    let unwind_side = "no";
                    let live_bid = match kalshi.get_orderbook_bids(&kalshi_ticker).await {
                        Ok((_yb, nb)) => {
                            info!(
                                "[EXEC] Live book for auto-close: no_bid={}c, selling {} {}",
                                nb, excess, unwind_side
                            );
                            nb
                        }
                        Err(e) => {
                            warn!("[EXEC] Failed to read live book for auto-close: {}", e);
                            original_cost_per_contract.clamp(1, 99)
                        }
                    };
                    let sell_limit = (live_bid - 2).clamp(1, 99);
                    match kalshi
                        .sell_ioc(&kalshi_ticker, unwind_side, sell_limit, excess)
                        .await
                    {
                        Ok(resp) => {
                            let filled = resp.order.filled_count();
                            let proceeds = resp.order.total_fill_cost_cents();
                            log_close_pnl("Kalshi", filled, proceeds, false);
                            if filled < excess {
                                warn!(
                                    "[EXEC] ⚠️ Auto-close incomplete: {}/{} filled",
                                    filled, excess
                                );
                            }
                        }
                        Err(e) => warn!("[EXEC] ⚠️ Failed to close Kalshi excess: {}", e),
                    }
                }
            }

            ArbType::KalshiYesPolyNo => {
                if yes_filled > no_filled {
                    // KalshiYesPolyNo: Kalshi leg was SELL NO = bought YES contracts. Excess = sell YES.
                    let unwind_side = "yes";
                    let live_bid = match kalshi.get_orderbook_bids(&kalshi_ticker).await {
                        Ok((yb, _nb)) => {
                            info!(
                                "[EXEC] Live book for auto-close: yes_bid={}c, selling {} {}",
                                yb, excess, unwind_side
                            );
                            yb
                        }
                        Err(e) => {
                            warn!("[EXEC] Failed to read live book for auto-close: {}", e);
                            original_cost_per_contract.clamp(1, 99)
                        }
                    };
                    let sell_limit = (live_bid - 2).clamp(1, 99);
                    match kalshi
                        .sell_ioc(&kalshi_ticker, unwind_side, sell_limit, excess)
                        .await
                    {
                        Ok(resp) => {
                            let filled = resp.order.filled_count();
                            let proceeds = resp.order.total_fill_cost_cents();
                            log_close_pnl("Kalshi", filled, proceeds, false);
                            if filled < excess {
                                warn!(
                                    "[EXEC] ⚠️ Auto-close incomplete: {}/{} filled",
                                    filled, excess
                                );
                            }
                        }
                        Err(e) => warn!("[EXEC] ⚠️ Failed to close Kalshi excess: {}", e),
                    }
                } else {
                    let bid = if yes_filled > no_filled {
                        poly_yes_bid
                    } else {
                        poly_no_bid
                    };
                    let close_price = match poly_async.get_best_bid_price(&poly_no_token).await {
                        Ok(price) => price,
                        Err(e) => {
                            warn!("[EXEC] Failed to get best bid for auto-close: {}", e);
                            cents_to_price(bid.max(1))
                        }
                    };
                    info!(
                        "[EXEC] 🔄 Waiting for Poly settlement before auto-close ({} no contracts)",
                        excess
                    );
                    tokio::time::sleep(Duration::from_secs(settle_secs)).await;

                    let sell_result = poly_async
                        .sell_fak(&poly_no_token, close_price, excess as f64)
                        .await;
                    match sell_result {
                        Ok(fill) => log_close_pnl(
                            "Poly",
                            fill.filled_size as i64,
                            (fill.fill_cost * 100.0) as i64,
                            false,
                        ),
                        Err(e) => warn!("[EXEC] ⚠️ Failed to close Poly excess: {}", e),
                    }
                }
            }
        }
    }

    async fn kalshi_buy_back_loop(
        kalshi: Arc<KalshiApiClient>,
        ticker: &str,
        side: &'static str,
        mut remaining: i64,
        entry_price_cents: i64,
        yes_bid: u16,
        no_bid: u16,
    ) -> (i64, i64) {
        let fallback_limit: i64 = std::env::var("EXEC_KALSHI_DUMP_BUY_LIMIT")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(99)
            .clamp(1, 99);
        let mut limit_cents = {
            // Start from entry_price_cents when available.
            // Otherwise use the implied best ask from WS bids:
            // BUY YES: ask ~= 100 - best NO bid
            // BUY NO:  ask ~= 100 - best YES bid
            let ask = if side.eq_ignore_ascii_case("yes") {
                if no_bid > 0 {
                    100 - no_bid as i64
                } else {
                    99
                }
            } else {
                if yes_bid > 0 {
                    100 - yes_bid as i64
                } else {
                    99
                }
            };
            ask.max(1).min(99)
        };
        if entry_price_cents > 0 {
            limit_cents = entry_price_cents.clamp(1, 99);
        } else if limit_cents <= 0 {
            limit_cents = fallback_limit;
        }

        let mut total_filled = 0_i64;
        let mut total_cost = 0_i64;
        let mut attempt = 0_u64;
        let close_timeout_secs: u64 = std::env::var("EXEC_KALSHI_CLOSE_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(60)
            .max(10)
            .min(3600);
        let buyback_max_slippage: i64 = std::env::var("EXEC_KALSHI_BUYBACK_MAX_SLIPPAGE")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or_else(|| {
                warn!("[EXEC] EXEC_KALSHI_BUYBACK_MAX_SLIPPAGE not set, defaulting to 5c");
                5
            });
        let start = Instant::now();

        while remaining > 0 {
            if start.elapsed() >= Duration::from_secs(close_timeout_secs) {
                warn!(
                    "[EXEC] Kalshi close timeout after {}s - {} contracts still open (side={})",
                    close_timeout_secs, remaining, side
                );
                break;
            }
            attempt += 1;

            if order_debug_enabled() && attempt % 5 == 1 {
                info!(
                    "[EXEC][KALSHI] Close attempt {} - BUY {} @{}¢ x{}",
                    attempt, side, limit_cents, remaining
                );
            }

            match kalshi.buy_ioc(ticker, side, limit_cents, remaining).await {
                Ok(resp) => {
                    let filled = resp.order.filled_count();
                    if filled > 0 {
                        let cost = resp.order.total_fill_cost_cents();
                        total_filled += filled;
                        total_cost += cost;
                        remaining = (remaining - filled).max(0);
                    }
                }
                Err(e) => {
                    warn!("[EXEC] Kalshi close error on attempt {}: {}", attempt, e);
                }
            }

            if remaining > 0 {
                // Walk the price UP by 2¢ to increase fill probability.
                // Cap max buy-back price to entry + EXEC_KALSHI_BUYBACK_MAX_SLIPPAGE to prevent catastrophic losses.
                let max_limit = if entry_price_cents > 0 {
                    (entry_price_cents + buyback_max_slippage).min(99)
                } else {
                    99 // No cap if we don't know entry price
                };
                limit_cents = (limit_cents + 2).min(max_limit);
                if limit_cents >= max_limit && attempt > 3 {
                    warn!(
                        "[EXEC] Kalshi buy-back hit max price cap ({}c, entry={}c + {}c slippage) - {} contracts still open",
                        max_limit, entry_price_cents, buyback_max_slippage, remaining
                    );
                    break;
                }
                let wait_ms = if attempt <= 10 {
                    200
                } else if attempt <= 30 {
                    500
                } else {
                    1000
                };
                tokio::time::sleep(Duration::from_millis(wait_ms)).await;
            }
        }

        (total_filled, total_cost)
    }

    #[inline(always)]
    fn release_in_flight(&self, market_id: u16) {
        if market_id < 512 {
            let slot = (market_id / 64) as usize;
            let bit = market_id % 64;
            let mask = !(1u64 << bit);
            self.in_flight[slot].fetch_and(mask, Ordering::Release);
        }
    }

    fn release_in_flight_delayed(&self, market_id: u16) {
        let delay_secs: u64 = std::env::var("EXEC_IN_FLIGHT_DELAY_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(10);
        if market_id < 512 {
            let in_flight = self.in_flight.clone();
            let bit = market_id % 64;
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(delay_secs)).await;
                let mask = !(1u64 << bit);
                in_flight[(market_id / 64) as usize].fetch_and(mask, Ordering::Release);
            });
        }
    }

    /// Release in-flight with a longer cooldown after hedge failures.
    fn release_in_flight_failure(&self, market_id: u16, cooldown_secs: u64) {
        if market_id < 512 {
            let in_flight = self.in_flight.clone();
            let bit = market_id % 64;
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(cooldown_secs)).await;
                let mask = !(1u64 << bit);
                in_flight[(market_id / 64) as usize].fetch_and(mask, Ordering::Release);
            });
        }
    }
}

/// Result of an execution attempt
#[derive(Debug, Clone, Copy)]
pub struct ExecutionResult {
    pub market_id: u16,
    pub success: bool,
    pub profit_cents: i16,
    pub latency_ns: u64,
    pub error: Option<&'static str>,
}

/// Create a new execution request channel with bounded capacity
pub fn create_execution_channel() -> (
    mpsc::Sender<FastExecutionRequest>,
    mpsc::Receiver<FastExecutionRequest>,
) {
    mpsc::channel(256)
}

/// Main execution event loop - processes arbitrage opportunities as they arrive
pub async fn run_execution_loop(
    mut rx: mpsc::Receiver<FastExecutionRequest>,
    engine: Arc<ExecutionEngine>,
    _control_flag: Option<()>,
) {
    info!(
        "[EXEC] Execution engine started (dry_run={})",
        engine.dry_run
    );

    // Rate-limit repetitive per-market warnings (e.g. "Profit below threshold") to avoid log spam
    let warn_cooldown_ms: u64 = std::env::var("EXEC_WARN_COOLDOWN_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(2000);
    let warn_cooldown = std::time::Duration::from_millis(warn_cooldown_ms);
    let warn_limiter: std::sync::Arc<
        tokio::sync::Mutex<std::collections::HashMap<(u16, String), std::time::Instant>>,
    > = std::sync::Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));

    while let Some(req) = rx.recv().await {
        let engine = engine.clone();
        let warn_limiter = warn_limiter.clone();
        let warn_cooldown = warn_cooldown;

        tokio::spawn(async move {
            match engine.process(req).await {
                Ok(result) if result.success && result.error == Some("SHADOW_MODE") => {
                    info!(
                        "[EXEC] 👻 shadow candidate market_id={} theoretical_profit={}¢ latency={}µs; see shadow P&L for counted/rejected result",
                        result.market_id,
                        result.profit_cents,
                        result.latency_ns / 1000
                    );
                }
                Ok(result) if result.success && result.error == Some("DRY_RUN") => {
                    info!(
                        "[EXEC] 🏃 dry-run candidate market_id={} theoretical_profit={}¢ latency={}µs",
                        result.market_id,
                        result.profit_cents,
                        result.latency_ns / 1000
                    );
                }
                Ok(result) if result.success => {
                    info!(
                        "[EXEC] ✅ market_id={} profit={}¢ latency={}µs",
                        result.market_id,
                        result.profit_cents,
                        result.latency_ns / 1000
                    );
                }
                Ok(result) => {
                    if result.error != Some("Already in-flight") {
                        if let Some(err) = result.error {
                            // Suppress repeated warnings for the same market+reason within cooldown
                            let mut map = warn_limiter.lock().await;
                            let key = (result.market_id, err.to_string());
                            let now = std::time::Instant::now();
                            let should_log = match map.get(&key) {
                                Some(t) => now.duration_since(*t) >= warn_cooldown,
                                None => true,
                            };
                            if should_log {
                                map.insert(key, now);
                                let low = err.to_lowercase();
                                let noisy = low.contains("profit below threshold")
                                    || low.contains("poly paused")
                                    || low.contains("disabled")
                                    || low.contains("insufficient liquidity")
                                    || low.contains("fillrate_filter")
                                    || low.contains("cooldown")
                                    || low.contains("partial/no fill")
                                    || low.contains("already in-flight");
                                if noisy {
                                    tracing::debug!(
                                        "[EXEC] ⚠️ market_id={}: {:?}",
                                        result.market_id,
                                        result.error
                                    );
                                } else {
                                    if let Some(err) = result.error {
                                        match err {
                                            "NOT_CONFIRMED" | "CONFIRM_COOLDOWN"
                                            | "STALE_CANDIDATE" | "CONFIRM_FAILED" => {
                                                debug!(
                                                    "[EXEC] market_id={} skipped: {}",
                                                    result.market_id, err
                                                );
                                            }
                                            _ => {
                                                warn!(
                                                    "[EXEC] ⚠️ market_id={}: {:?}",
                                                    result.market_id, result.error
                                                );
                                            }
                                        }
                                    }
                                }
                            }
                        } else {
                            if let Some(err) = result.error {
                                match err {
                                    "NOT_CONFIRMED" | "CONFIRM_COOLDOWN" | "STALE_CANDIDATE"
                                    | "CONFIRM_FAILED" => {
                                        debug!(
                                            "[EXEC] market_id={} skipped: {}",
                                            result.market_id, err
                                        );
                                    }
                                    _ => {
                                        warn!(
                                            "[EXEC] ⚠️ market_id={}: {:?}",
                                            result.market_id, result.error
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    error!("[EXEC] ❌ Error: {}", e);
                }
            }
        });
    }

    info!("[EXEC] Execution engine stopped");
}

#[cfg(test)]
mod sizing_tests {
    use super::*;

    #[test]
    fn hedge_qty_rounds_to_nearest_contract() {
        // Real fills from the Feb 13 logs
        assert_eq!(hedge_qty_from_fill(23.145453), 23);
        assert_eq!(hedge_qty_from_fill(19.716980), 20);
        assert_eq!(hedge_qty_from_fill(50.574707), 51);
        assert_eq!(hedge_qty_from_fill(19.0), 19);
        // Degenerate inputs must never produce a hedge
        assert_eq!(hedge_qty_from_fill(0.4), 0);
        assert_eq!(hedge_qty_from_fill(0.0), 0);
        assert_eq!(hedge_qty_from_fill(-3.0), 0);
        assert_eq!(hedge_qty_from_fill(f64::NAN), 0);
        assert_eq!(hedge_qty_from_fill(f64::INFINITY), 0);
    }

    #[test]
    fn poly_sell_size_floors_to_2dp() {
        assert_eq!(quantize_poly_sell_size(23.145453), 23.14);
        assert_eq!(quantize_poly_sell_size(5.0), 5.0);
        assert_eq!(quantize_poly_sell_size(0.005), 0.0); // too small to sell
        assert_eq!(quantize_poly_sell_size(f64::NAN), 0.0);
        assert_eq!(quantize_poly_sell_size(-1.0), 0.0);
    }

    #[test]
    fn shadow_outcome_hedge_filled_at_confirm_price() {
        // 4c edge × 10 contracts, bid unchanged → +40c
        assert_eq!(
            simulate_shadow_outcome(true, false, 4, 80, 80, 10, 6, 0),
            ("hedge_filled", 40)
        );
    }

    #[test]
    fn shadow_outcome_bid_drift_adjusts_edge() {
        // Bid dropped 2c but still marketable → edge shrinks to 2c × 10 = +20c
        assert_eq!(
            simulate_shadow_outcome(true, false, 4, 78, 80, 10, 6, 0),
            ("hedge_filled", 20)
        );
        // Bid improved 2c → edge grows to 6c × 5 = +30c
        assert_eq!(
            simulate_shadow_outcome(true, false, 4, 82, 80, 5, 6, 0),
            ("hedge_filled", 30)
        );
        // Drift exceeds the edge: filled but at a small loss (mirrors hedge-retry)
        assert_eq!(
            simulate_shadow_outcome(true, false, 3, 76, 80, 10, 6, 0),
            ("hedge_filled", -10)
        );
    }

    #[test]
    fn shadow_outcome_dead_hedge_costs_unwind() {
        // Bid gone → assumed unwind at 6c/contract × 10 = -60c
        assert_eq!(
            simulate_shadow_outcome(false, false, 4, 70, 80, 10, 6, 0),
            ("hedge_failed", -60)
        );
    }

    #[test]
    fn shadow_outcome_extra_slippage_is_charged_per_contract() {
        assert_eq!(
            simulate_shadow_outcome(true, false, 4, 80, 80, 10, 6, 1),
            ("hedge_filled", 30)
        );
    }

    #[test]
    fn shadow_outcome_stress_failure_uses_unwind_loss() {
        assert_eq!(
            simulate_shadow_outcome(true, true, 4, 80, 80, 10, 6, 1),
            ("stress_failed", -60)
        );
    }

    #[test]
    fn shadow_modeled_failure_honors_extreme_bps() {
        assert!(!shadow_modeled_failure("mkt", 123, 0));
        assert!(shadow_modeled_failure("mkt", 123, 10_000));
    }

    #[test]
    fn depth_fill_buy_uses_aggregate_depth_conservatively() {
        let depth = DepthMetrics {
            depth_5c: 10,
            depth_10c: 20,
            num_levels: 4,
            spread: 2,
        };
        let fill = depth_fill_buy(40, 2, depth, 45, 5);
        assert!(fill.alive);
        assert_eq!(fill.fill_price_cents, 45);
        assert_eq!(fill.fill_source, "depth_5c");
        assert!(!depth_fill_buy(40, 2, depth, 44, 5).alive);
    }

    #[test]
    fn depth_fill_sell_uses_aggregate_depth_conservatively() {
        let depth = DepthMetrics {
            depth_5c: 12,
            depth_10c: 20,
            num_levels: 3,
            spread: 2,
        };
        let fill = depth_fill_sell(80, 2, depth, 75, 8);
        assert!(fill.alive);
        assert_eq!(fill.fill_price_cents, 75);
        assert_eq!(fill.fill_source, "depth_5c");
        assert!(!depth_fill_sell(80, 2, depth, 76, 8).alive);
    }

    fn test_paper_account(require_live_preflight: bool) -> PaperAccount {
        PaperAccount {
            enabled: true,
            require_live_preflight,
            poly_cash_cents: 2_000,
            kalshi_cash_cents: 2_000,
            poly_locked_cents: 0,
            kalshi_locked_cents: 0,
            expected_net_cents: 0,
            rejected: 0,
            preflight_failed: 0,
            insufficient_balance: 0,
            hedge_failed: 0,
            hedged: 0,
            open_lots: Vec::new(),
            settled: 0,
            settled_returned_cents: 0,
        }
    }

    #[test]
    fn paper_account_locks_cash_and_rejects_when_bankroll_is_used() {
        let mut paper = test_paper_account(false);
        let first = paper.apply(
            "hedge_filled",
            50,
            20,
            PaperVenue::Kalshi,
            50,
            45,
            i64::MAX,
            i64::MAX,
            "nba",
            1_000,
        );
        assert!(!first.rejected);
        assert_eq!(paper.poly_cash_cents, 1_000);
        assert_eq!(paper.kalshi_cash_cents, 1_100);
        assert_eq!(paper.expected_net_cents, 50);

        let second = paper.apply(
            "hedge_filled",
            50,
            30,
            PaperVenue::Kalshi,
            50,
            45,
            i64::MAX,
            i64::MAX,
            "nba",
            1_000,
        );
        assert!(second.rejected);
        assert_eq!(second.outcome, "paper_insufficient_balance");
        assert_eq!(paper.rejected, 1);
    }

    #[test]
    fn paper_account_live_preflight_rejects_unknown_balance() {
        let mut paper = test_paper_account(true);
        let result = paper.apply(
            "hedge_filled",
            20,
            10,
            PaperVenue::Kalshi,
            50,
            45,
            i64::MAX,
            10_000,
            "nba",
            1_000,
        );
        assert!(result.rejected);
        assert_eq!(result.outcome, "preflight_failed");
        assert_eq!(paper.preflight_failed, 1);
    }

    #[test]
    fn paper_account_rejections_never_mutate_cash_or_pnl() {
        // Preflight rejection: balances and expected P&L untouched.
        let mut paper = test_paper_account(true);
        let result = paper.apply(
            "hedge_filled",
            20,
            10,
            PaperVenue::Kalshi,
            50,
            45,
            i64::MAX,
            10_000,
            "nba",
            1_000,
        );
        assert!(result.rejected);
        assert_eq!(result.pnl_cents, 0);
        assert_eq!(paper.poly_cash_cents, 2_000);
        assert_eq!(paper.kalshi_cash_cents, 2_000);
        assert_eq!(paper.poly_locked_cents, 0);
        assert_eq!(paper.kalshi_locked_cents, 0);
        assert_eq!(paper.expected_net_cents, 0);

        // Insufficient paper bankroll: same invariants.
        let mut paper = test_paper_account(false);
        let result = paper.apply(
            "hedge_filled",
            500,
            100,
            PaperVenue::Kalshi,
            50,
            45,
            i64::MAX,
            i64::MAX,
            "nba",
            1_000,
        );
        assert!(result.rejected);
        assert_eq!(result.pnl_cents, 0);
        assert_eq!(paper.poly_cash_cents, 2_000);
        assert_eq!(paper.kalshi_cash_cents, 2_000);
        assert_eq!(paper.expected_net_cents, 0);
    }

    #[test]
    fn paper_account_settlement_recycles_bankroll() {
        let mut paper = test_paper_account(false);
        // 20 contracts @ 50c poly / 45c kalshi: locks 1000c + 900c
        let r = paper.apply(
            "hedge_filled",
            50,
            20,
            PaperVenue::Kalshi,
            50,
            45,
            i64::MAX,
            i64::MAX,
            "nba",
            1_000,
        );
        assert!(!r.rejected);
        assert_eq!(paper.poly_cash_cents, 1_000);
        assert_eq!(paper.kalshi_cash_cents, 1_100);
        assert_eq!(paper.open_lots.len(), 1);

        // Before settlement time nothing is released.
        paper.settle_due(2_000);
        assert_eq!(paper.open_lots.len(), 1);
        assert_eq!(paper.poly_locked_cents, 1_000);

        // At settlement: locked capital returns, payout surplus (2000c payout
        // - 1900c cost = 100c) splits evenly across venues.
        let due = paper.open_lots[0].settle_at_ms;
        paper.settle_due(due);
        assert_eq!(paper.open_lots.len(), 0);
        assert_eq!(paper.poly_locked_cents, 0);
        assert_eq!(paper.kalshi_locked_cents, 0);
        assert_eq!(paper.poly_cash_cents, 2_050);
        assert_eq!(paper.kalshi_cash_cents, 2_050);
        assert_eq!(paper.settled, 1);
        assert_eq!(paper.settled_returned_cents, 2_000);
    }

    #[test]
    fn paper_settle_secs_crypto_faster_than_sports() {
        assert!(paper_settle_secs_for_league("btc") < paper_settle_secs_for_league("nba"));
        assert!(paper_settle_secs_for_league("eth") <= 900);
    }

    #[test]
    fn min_contracts_for_poly_notional_math() {
        // $1.00 minimum: ceil(100 / price)
        assert_eq!(min_contracts_for_poly_notional(3, 100), 34);
        assert_eq!(min_contracts_for_poly_notional(7, 100), 15);
        assert_eq!(min_contracts_for_poly_notional(10, 100), 10);
        assert_eq!(min_contracts_for_poly_notional(50, 100), 2);
        assert_eq!(min_contracts_for_poly_notional(99, 100), 2);
        assert_eq!(min_contracts_for_poly_notional(100, 100), 1);
        // Degenerate price never divides by zero.
        assert_eq!(min_contracts_for_poly_notional(0, 100), i64::MAX);
    }

    fn temp_jsonl_path(name: &str) -> std::path::PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!("shadow_test_{}_{}.jsonl", name, std::process::id()));
        let _ = std::fs::remove_file(&p);
        p
    }

    #[test]
    fn jsonl_writer_injects_run_metadata() {
        let path = temp_jsonl_path("run_meta");
        append_shadow_jsonl(
            path.to_str().unwrap(),
            serde_json::json!({"outcome": "rejected"}),
        )
        .unwrap();
        let content = std::fs::read_to_string(&path).unwrap();
        let row: serde_json::Value = serde_json::from_str(content.trim()).unwrap();
        assert_eq!(row["run_id"], run_info().run_id.as_str());
        assert_eq!(row["pid"], serde_json::json!(run_info().pid));
        assert_eq!(
            row["proc_start_ms"],
            serde_json::json!(run_info().proc_start_ms)
        );
        assert_eq!(row["outcome"], "rejected");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn jsonl_writer_cannot_interleave_rows() {
        let path = temp_jsonl_path("interleave");
        let path_str = path.to_str().unwrap().to_string();
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let p = path_str.clone();
                std::thread::spawn(move || {
                    for i in 0..50 {
                        append_shadow_jsonl(
                            &p,
                            serde_json::json!({
                                "thread": t,
                                "i": i,
                                "payload": "x".repeat(512),
                            }),
                        )
                        .unwrap();
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let content = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 400);
        for line in lines {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            assert!(row["run_id"].is_string());
        }
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn jsonl_writer_heals_truncated_last_line() {
        let path = temp_jsonl_path("heal");
        // Simulate a writer killed mid-row: partial line, no trailing newline —
        // the exact shape of the 2026-06-11 corruption.
        std::fs::write(&path, "{\"arb_type\":\"PolyYesKalshiNo\",\"").unwrap();
        append_shadow_jsonl(
            path.to_str().unwrap(),
            serde_json::json!({"outcome": "rejected"}),
        )
        .unwrap();
        let content = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 2);
        // The garbage stays isolated on its own line; the new row parses cleanly.
        assert!(serde_json::from_str::<serde_json::Value>(lines[0]).is_err());
        let row: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(row["outcome"], "rejected");
        let _ = std::fs::remove_file(&path);
    }
}
