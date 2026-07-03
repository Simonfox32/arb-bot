//! Maker-leg execution: rest a GTC limit on Kalshi at the detected arb price,
//! hedge on Polymarket the moment it fills (DESIGN-MAKER-V1.md).
//!
//! This module separates PURE lifecycle logic (this file's `RestLifecycle`,
//! heavily unit-tested, no I/O) from the async engine that drives it against
//! real venues. Design invariants encoded here:
//!
//! - A cancel NEVER implies zero fill: fills discovered during/after a cancel
//!   flow through the same batching path as live fills.
//! - Partial fills batch until they clear Polymarket's $1 min notional or a
//!   deadline expires; a too-small remainder is unwound, never left naked.
//! - Edge decay while resting → cancel (the live defense against the
//!   adverse-selection pickoff measured in the joint analyzer).
//! - The lifecycle is Done only when every filled contract is hedged or
//!   unwound — auto-halt and P&L recording key off resolution, not fills
//!   (2026-06-14 0g incident).

use crate::circuit_breaker::CircuitBreaker;
use crate::kalshi::{KalshiApiClient, KalshiFillTracker, KalshiTradeFeed};
use crate::polymarket_clob::SharedAsyncClient;
use crate::types::{poly_fee_cents, ArbType, GlobalState, PriceCents};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tracing::{error, info, warn};

// =============================================================================
// Config
// =============================================================================

#[derive(Debug, Clone)]
pub struct MakerConfig {
    pub enabled: bool,
    pub shadow: bool,
    pub leagues: Vec<String>,
    pub ttl_secs: i64,
    pub max_contracts: i64,
    pub max_concurrent_rests: usize,
    pub max_unhedged_contracts: i64,
    pub edge_floor_cents: i64,
    pub hedge_slippage_cents: i64,
    pub hedge_batch_ms: u64,
    pub small_fill_deadline_ms: u64,
    pub poly_min_notional_cents: i64,
    pub unwind_max_loss_cents: i64,
    pub reconcile_secs: u64,
}

fn env_i64(key: &str, default: i64) -> i64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_bool(key: &str, default: bool) -> bool {
    std::env::var(key)
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(default)
}

impl MakerConfig {
    pub fn from_env() -> Self {
        let leagues = std::env::var("EXEC_MAKER_LEAGUES")
            .unwrap_or_else(|_| "btc,eth,sol,xrp".to_string())
            .split(',')
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
        Self {
            enabled: env_bool("EXEC_MAKER_MODE", false),
            shadow: env_bool("EXEC_MAKER_SHADOW", true),
            leagues,
            ttl_secs: env_i64("EXEC_MAKER_TTL_SECS", 30).max(1),
            max_contracts: env_i64("EXEC_MAKER_MAX_CONTRACTS", 5).max(1),
            max_concurrent_rests: env_i64("EXEC_MAKER_MAX_CONCURRENT_RESTS", 2).max(1) as usize,
            max_unhedged_contracts: env_i64("EXEC_MAKER_MAX_UNHEDGED_CONTRACTS", 6).max(1),
            edge_floor_cents: env_i64("EXEC_MAKER_MIN_EDGE_FLOOR_CENTS", 0),
            hedge_slippage_cents: env_i64("EXEC_MAKER_HEDGE_SLIPPAGE_CENTS", 3).max(0),
            hedge_batch_ms: env_u64("EXEC_MAKER_HEDGE_BATCH_MS", 250),
            small_fill_deadline_ms: env_u64("EXEC_MAKER_SMALL_FILL_DEADLINE_MS", 3000),
            poly_min_notional_cents: env_i64("EXEC_MAKER_POLY_MIN_NOTIONAL_CENTS", 100).max(1),
            unwind_max_loss_cents: env_i64("EXEC_MAKER_UNWIND_MAX_LOSS_CENTS", 8).max(1),
            reconcile_secs: env_u64("EXEC_MAKER_RECONCILE_SECS", 60).max(5),
        }
    }

    pub fn league_enabled(&self, league: &str) -> bool {
        let lg = league.to_ascii_lowercase();
        self.leagues.iter().any(|l| l == &lg || l == "all" || l == "*")
    }
}

// =============================================================================
// Lifecycle (pure logic)
// =============================================================================

/// Phase of one resting arb. A partially-filled rest is simultaneously
/// "resting the remainder" and "hedging the fills" — that concurrency lives in
/// the counters, not in fake exclusive states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Order sent, no ack yet.
    Placing,
    /// Order live on the book (possibly partially filled).
    Active,
    /// Order no longer live (canceled / expired / fully filled); pending
    /// fills still draining through hedge/unwind.
    Resolving,
    /// Every filled contract hedged or unwound. Terminal.
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HedgeDecision {
    /// Nothing actionable (no pending fills, or batching window still open).
    Wait,
    /// Send a hedge order for this many contracts now.
    HedgeNow { qty: i64 },
    /// Pending quantity cannot clear min notional and the deadline passed:
    /// unwind it on Kalshi rather than sit naked.
    UnwindSmall { qty: i64 },
}

/// Outcome summary for a terminal lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    NoFill,
    FullyHedged,
    PartiallyUnwound,
}

/// One resting arb's full accounting. All quantities are contracts.
#[derive(Debug, Clone)]
pub struct RestLifecycle {
    pub phase: Phase,
    /// Requested rest size.
    pub qty: i64,
    /// Cumulative contracts filled on the Kalshi rest (from WS/REST/cancel).
    pub filled: i64,
    /// Contracts successfully hedged on Poly.
    pub hedged: i64,
    /// Contracts unwound (sold back) on Kalshi.
    pub unwound: i64,
    /// Filled contracts handed neither to a hedge nor an unwind yet.
    pub pending: i64,
    /// When the oldest pending fill arrived (batching clock).
    pub pending_since_ms: Option<u64>,
    /// Kalshi rest price (cost per contract for our side, cents).
    pub kalshi_limit_cents: i64,
    /// Poly hedge cost per contract at detection (cents).
    pub poly_detect_cents: i64,
    /// Poly fee bps for this market.
    pub poly_fee_bps: u16,
    /// Detection-time estimated profit per contract (fees included).
    pub est_edge_cents: i64,
    /// Cost attributed to MATCHED hedge shares, cents (reporting/P&L).
    pub hedge_cost_cents: i64,
    /// Realized loss from unwinds, cents, accumulated (reporting).
    pub unwind_loss_cents: i64,
    /// Poly delivers price improvement as EXTRA shares, not change (a BUY is
    /// "spend $X at up to price P"). Excess beyond the matched quantity is
    /// EV-neutral directional dust, unsellable below the $1 min notional —
    /// tracked separately so P&L attribution stays honest.
    pub overage_shares_milli: i64,
    pub overage_cost_cents: i64,
}

impl RestLifecycle {
    pub fn new(
        qty: i64,
        kalshi_limit_cents: i64,
        poly_detect_cents: i64,
        poly_fee_bps: u16,
        est_edge_cents: i64,
    ) -> Self {
        Self {
            phase: Phase::Placing,
            qty,
            filled: 0,
            hedged: 0,
            unwound: 0,
            pending: 0,
            pending_since_ms: None,
            kalshi_limit_cents,
            poly_detect_cents,
            poly_fee_bps,
            est_edge_cents,
            hedge_cost_cents: 0,
            unwind_loss_cents: 0,
            overage_shares_milli: 0,
            overage_cost_cents: 0,
        }
    }

    /// Order acked as resting.
    pub fn on_placed_resting(&mut self) {
        debug_assert_eq!(self.phase, Phase::Placing);
        self.phase = Phase::Active;
    }

    /// Placement rejected/failed before reaching the book. Terminal iff no
    /// fills were reported (a "rejected" ack with fills still goes through
    /// on_fill_total + on_order_closed).
    pub fn on_place_failed(&mut self) {
        if self.filled == 0 {
            self.phase = Phase::Done;
        } else {
            self.phase = Phase::Resolving;
        }
    }

    /// New CUMULATIVE fill total observed (WS tracker, REST poll, placement ack
    /// or cancel response — all sources report cumulative, dedup happens here).
    /// Returns newly-filled contracts.
    pub fn on_fill_total(&mut self, cumulative_filled: i64, now_ms: u64) -> i64 {
        let capped = cumulative_filled.min(self.qty);
        let new = (capped - self.filled).max(0);
        if new > 0 {
            self.filled = capped;
            self.pending += new;
            if self.pending_since_ms.is_none() {
                self.pending_since_ms = Some(now_ms);
            }
        }
        // A full fill means the order is off the book.
        if self.filled >= self.qty && self.phase == Phase::Active {
            self.phase = Phase::Resolving;
        }
        new
    }

    /// The Kalshi order is confirmed no longer live (cancel confirmed, TTL
    /// expiry reconciled, or venue reported terminal status). Final fill total
    /// must already have been passed through on_fill_total.
    pub fn on_order_closed(&mut self) {
        if self.phase == Phase::Placing || self.phase == Phase::Active {
            self.phase = Phase::Resolving;
        }
        self.try_finish();
    }

    /// Projected per-contract edge if we fill at our rest price and hedge at
    /// the CURRENT live Poly cost. Conservative: recomputes the Poly fee at
    /// the live price.
    pub fn projected_edge_cents(&self, live_poly_cost_cents: i64) -> i64 {
        let fee_detect = poly_fee_cents(self.poly_detect_cents as PriceCents, self.poly_fee_bps) as i64;
        let fee_live = poly_fee_cents(
            live_poly_cost_cents.clamp(0, 100) as PriceCents,
            self.poly_fee_bps,
        ) as i64;
        self.est_edge_cents - (live_poly_cost_cents - self.poly_detect_cents)
            - (fee_live - fee_detect)
    }

    /// Should the rest be canceled because the hedge side moved away?
    /// Only meaningful while the order is live.
    pub fn should_cancel_for_edge(&self, live_poly_cost_cents: i64, floor_cents: i64) -> bool {
        self.phase == Phase::Active && self.projected_edge_cents(live_poly_cost_cents) < floor_cents
    }

    /// Batching decision for pending fills. `live_poly_cost_cents` prices the
    /// min-notional check (what the hedge order will actually cost).
    pub fn hedge_decision(
        &self,
        now_ms: u64,
        live_poly_cost_cents: i64,
        cfg: &MakerConfig,
    ) -> HedgeDecision {
        if self.pending <= 0 {
            return HedgeDecision::Wait;
        }
        let since = self.pending_since_ms.unwrap_or(now_ms);
        let age_ms = now_ms.saturating_sub(since);
        let notional = self.pending * live_poly_cost_cents.max(1);

        if notional >= cfg.poly_min_notional_cents {
            // Enough to hedge. Batch briefly to coalesce partial-fill bursts —
            // but only while more fills can actually arrive; once the order is
            // closed or fully filled, waiting is pure naked time.
            let more_fills_possible = self.phase == Phase::Active && self.filled < self.qty;
            if !more_fills_possible || age_ms >= cfg.hedge_batch_ms {
                return HedgeDecision::HedgeNow { qty: self.pending };
            }
            return HedgeDecision::Wait;
        }

        // Below min notional: hold for more fills while the order can still
        // produce them; give up and unwind at the deadline (or immediately if
        // nothing more can ever fill).
        let order_can_still_fill = self.phase == Phase::Active && self.filled < self.qty;
        if !order_can_still_fill || age_ms >= cfg.small_fill_deadline_ms {
            return HedgeDecision::UnwindSmall { qty: self.pending };
        }
        HedgeDecision::Wait
    }

    /// A live Poly hedge resolved with fractional share delivery. Splits the
    /// fill into matched contracts (up to `requested`, at proportional cost)
    /// and overage dust (extra shares from price improvement, tracked but
    /// excluded from P&L attribution so hedge slippage reflects reality).
    pub fn on_hedge_result_shares(
        &mut self,
        requested: i64,
        delivered_shares: f64,
        total_cost_cents: i64,
    ) {
        if delivered_shares <= 1e-9 {
            self.on_hedge_result(requested, 0, 0);
            return;
        }
        // A contract is covered only by a full share.
        let covered = (delivered_shares + 1e-6).floor() as i64;
        let hedged = covered.min(requested);
        let overage = (delivered_shares - hedged as f64).max(0.0);
        let attributed = if delivered_shares > 0.0 {
            ((total_cost_cents as f64) * (hedged as f64) / delivered_shares).round() as i64
        } else {
            0
        };
        self.overage_shares_milli += (overage * 1000.0).round() as i64;
        self.overage_cost_cents += total_cost_cents - attributed;
        self.on_hedge_result(requested, hedged, attributed);
    }

    /// A hedge order resolved: `hedged_qty` of `requested` filled at
    /// `cost_cents` total. The unhedged remainder goes back to pending (the
    /// engine decides retry vs unwind).
    pub fn on_hedge_result(&mut self, requested: i64, hedged_qty: i64, cost_cents: i64) {
        let hedged_qty = hedged_qty.clamp(0, requested);
        self.hedged += hedged_qty;
        self.hedge_cost_cents += cost_cents;
        self.pending -= requested;
        let remainder = requested - hedged_qty;
        if remainder > 0 {
            self.pending += remainder;
            // remainder keeps the old batching clock: it has already waited.
        } else if self.pending <= 0 {
            self.pending_since_ms = None;
        }
        self.try_finish();
    }

    /// An unwind resolved: `unwound_qty` contracts sold back at a realized
    /// loss of `loss_cents` (total).
    pub fn on_unwind_result(&mut self, requested: i64, unwound_qty: i64, loss_cents: i64) {
        let unwound_qty = unwound_qty.clamp(0, requested);
        self.unwound += unwound_qty;
        self.unwind_loss_cents += loss_cents;
        self.pending -= requested;
        let remainder = requested - unwound_qty;
        if remainder > 0 {
            self.pending += remainder;
        } else if self.pending <= 0 {
            self.pending_since_ms = None;
        }
        self.try_finish();
    }

    /// Contracts filled but neither hedged nor unwound (live naked exposure).
    pub fn unhedged(&self) -> i64 {
        (self.filled - self.hedged - self.unwound).max(0)
    }

    pub fn is_terminal(&self) -> bool {
        self.phase == Phase::Done
    }

    /// Resolution: order closed AND every fill dispatched. Keys auto-halt and
    /// P&L recording — never trigger those on fills (0g incident).
    fn try_finish(&mut self) {
        if self.phase == Phase::Resolving && self.unhedged() == 0 && self.pending <= 0 {
            self.phase = Phase::Done;
        }
    }

    pub fn outcome(&self) -> Option<Outcome> {
        if !self.is_terminal() {
            return None;
        }
        Some(if self.filled == 0 {
            Outcome::NoFill
        } else if self.unwound > 0 {
            Outcome::PartiallyUnwound
        } else {
            Outcome::FullyHedged
        })
    }

    /// Realized P&L in cents for the terminal lifecycle: hedged contracts earn
    /// the locked spread (est edge adjusted by actual hedge cost vs detected),
    /// unwound contracts lose their recorded loss.
    pub fn realized_pnl_cents(&self) -> i64 {
        let expected_hedge_cost = self.hedged * self.poly_detect_cents;
        let hedge_slip = self.hedge_cost_cents - expected_hedge_cost;
        self.hedged * self.est_edge_cents - hedge_slip - self.unwind_loss_cents
    }
}

// =============================================================================
// Aggregate exposure gate (pure)
// =============================================================================

#[derive(Debug, Default)]
pub struct MakerExposure {
    pub open_rests: usize,
    pub unhedged_contracts: i64,
    /// Set when the unhedged cap was breached; placement stays halted until
    /// flat (engine clears it in `on_flat`).
    pub halted: bool,
}

impl MakerExposure {
    pub fn can_place(&self, cfg: &MakerConfig) -> bool {
        !self.halted
            && self.open_rests < cfg.max_concurrent_rests
            && self.unhedged_contracts < cfg.max_unhedged_contracts
    }

    pub fn on_rest_opened(&mut self) {
        self.open_rests += 1;
    }

    pub fn on_rest_closed(&mut self) {
        self.open_rests = self.open_rests.saturating_sub(1);
    }

    /// Update the aggregate unhedged count; breaching the cap halts placement.
    pub fn set_unhedged(&mut self, total: i64, cfg: &MakerConfig) {
        self.unhedged_contracts = total;
        if total >= cfg.max_unhedged_contracts {
            self.halted = true;
        }
    }

    pub fn on_flat(&mut self) {
        if self.unhedged_contracts == 0 && self.open_rests == 0 {
            self.halted = false;
        }
    }
}

// =============================================================================
// Engine (async I/O driver)
// =============================================================================

/// Everything the maker path needs from a confirmed opportunity, decoupled
/// from execution.rs internals.
#[derive(Debug, Clone)]
pub struct MakerRestRequest {
    pub market_id: u16,
    pub league: String,
    pub description: String,
    pub kalshi_ticker: String,
    /// Side we BUY on Kalshi ("yes"/"no").
    pub rest_side: &'static str,
    /// Rest limit = cost per contract for our side (= 100 − bid at confirm).
    pub rest_price_cents: i64,
    pub qty: i64,
    /// Polymarket token we BUY as the hedge.
    pub poly_token: String,
    pub poly_detect_cents: i64,
    /// Profit-preserving hedge limit from confirmation (includes buffer).
    pub poly_max_price_cents: i64,
    pub poly_fee_bps: u16,
    pub est_edge_cents: i64,
    pub arb_type: ArbType,
    pub detected_at_ms: u64,
}

pub struct MakerEngine {
    cfg: MakerConfig,
    kalshi: Arc<KalshiApiClient>,
    poly: Arc<SharedAsyncClient>,
    state: Arc<GlobalState>,
    breaker: Arc<CircuitBreaker>,
    fills: Arc<KalshiFillTracker>,
    /// Public trade prints (ghost-fill source; None disables ghost mode).
    trades: Option<Arc<KalshiTradeFeed>>,
    exposure: tokio::sync::Mutex<MakerExposure>,
    unhedged_by_market: tokio::sync::Mutex<std::collections::HashMap<u16, i64>>,
    active_markets: tokio::sync::Mutex<HashSet<u16>>,
    /// Live resting order ids (market_id → order_id) for emergency cancel.
    open_orders: tokio::sync::Mutex<std::collections::HashMap<u16, String>>,
    /// Recent Kalshi fills by ticker (qty, ts_ms) — feeds the ADVISORY
    /// reconcile loop. Retained ~30min (positions persist until settlement).
    recent_fills: tokio::sync::Mutex<std::collections::HashMap<String, (i64, u64)>>,
    resolved_trades: AtomicU64,
    /// Stop placing new rests after this many resolved trades (0 = unlimited).
    /// The ping-run knob: resolution-triggered, NEVER fill-triggered (0g).
    halt_after_trades: u64,
    dry_run: bool,
}

impl MakerEngine {
    pub fn new(
        cfg: MakerConfig,
        kalshi: Arc<KalshiApiClient>,
        poly: Arc<SharedAsyncClient>,
        state: Arc<GlobalState>,
        breaker: Arc<CircuitBreaker>,
        fills: Arc<KalshiFillTracker>,
        trades: Option<Arc<KalshiTradeFeed>>,
        dry_run: bool,
    ) -> Self {
        let halt_after_trades = std::env::var("EXEC_MAKER_HALT_AFTER_TRADES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        Self {
            cfg,
            kalshi,
            poly,
            state,
            breaker,
            fills,
            trades,
            exposure: tokio::sync::Mutex::new(MakerExposure::default()),
            unhedged_by_market: tokio::sync::Mutex::new(std::collections::HashMap::new()),
            active_markets: tokio::sync::Mutex::new(HashSet::new()),
            open_orders: tokio::sync::Mutex::new(std::collections::HashMap::new()),
            recent_fills: tokio::sync::Mutex::new(std::collections::HashMap::new()),
            resolved_trades: AtomicU64::new(0),
            halt_after_trades,
            dry_run,
        }
    }

    pub fn cfg(&self) -> &MakerConfig {
        &self.cfg
    }

    /// Live placement allowed? Shadow flag and DRY_RUN both force ghost mode —
    /// two independent switches must be thrown before real money moves.
    pub fn live(&self) -> bool {
        self.cfg.enabled && !self.cfg.shadow && !self.dry_run
    }

    /// Gate + spawn a lifecycle for a confirmed opportunity. Returns whether
    /// the request was accepted (rejections are cheap and expected).
    pub async fn try_start(self: &Arc<Self>, req: MakerRestRequest) -> bool {
        if self.halt_after_trades > 0
            && self.resolved_trades.load(Ordering::Relaxed) >= self.halt_after_trades
        {
            return false;
        }
        {
            let exposure = self.exposure.lock().await;
            if !exposure.can_place(&self.cfg) {
                return false;
            }
        }
        {
            let mut active = self.active_markets.lock().await;
            if !active.insert(req.market_id) {
                return false; // one rest per market
            }
        }
        if self.live() {
            if let Err(reason) = self.breaker.can_execute(&req.kalshi_ticker, req.qty).await {
                warn!("[MAKER] breaker refused {}: {:?}", req.kalshi_ticker, reason);
                self.active_markets.lock().await.remove(&req.market_id);
                return false;
            }
        }
        self.exposure.lock().await.on_rest_opened();

        let engine = self.clone();
        tokio::spawn(async move {
            let market_id = req.market_id;
            if engine.live() {
                engine.run_live_lifecycle(req).await;
            } else {
                engine.run_ghost_lifecycle(req).await;
            }
            engine.active_markets.lock().await.remove(&market_id);
            let mut exposure = engine.exposure.lock().await;
            exposure.on_rest_closed();
            exposure.on_flat();
        });
        true
    }

    /// Publish one lifecycle's unhedged count and enforce the aggregate cap.
    async fn publish_unhedged(&self, market_id: u16, unhedged: i64) {
        let total = {
            let mut map = self.unhedged_by_market.lock().await;
            if unhedged > 0 {
                map.insert(market_id, unhedged);
            } else {
                map.remove(&market_id);
            }
            map.values().sum::<i64>()
        };
        let mut exposure = self.exposure.lock().await;
        let was_halted = exposure.halted;
        exposure.set_unhedged(total, &self.cfg);
        if exposure.halted && !was_halted {
            error!(
                "[MAKER] 🛑 unhedged cap breached ({} ≥ {}) — placement halted until flat",
                total, self.cfg.max_unhedged_contracts
            );
        }
        if total == 0 {
            exposure.on_flat();
        }
    }

    /// Hedge limit price: hug the live ask (+1¢ cushion for book staleness)
    /// instead of leading with the full worst-case buffer — Poly delivers
    /// price improvement as EXTRA SHARES, so a fat limit systematically
    /// over-buys (~limit/ask−1 in dust). Each failed attempt escalates 2¢
    /// toward the profit-preserving ceiling; with no live quote, use the
    /// ceiling directly.
    fn hedge_limit_cents(&self, req: &MakerRestRequest, live_cost: i64, failures: u32) -> i64 {
        let ceiling = req
            .poly_max_price_cents
            .max(req.poly_detect_cents + self.cfg.hedge_slippage_cents);
        let base = if live_cost > 0 {
            (live_cost + 1 + failures as i64 * 2).min(ceiling)
        } else {
            ceiling
        };
        base.clamp(1, 99)
    }

    /// Live Poly cost (cents) to buy the hedge side right now, from the shared
    /// orderbook state. 0 = no quote.
    fn live_hedge_cost_cents(&self, req: &MakerRestRequest) -> i64 {
        let market = &self.state.markets[req.market_id as usize];
        let (yes_ask, no_ask, _, _) = market.poly.load();
        let ask = match req.arb_type {
            ArbType::PolyYesKalshiNo => yes_ask,
            ArbType::KalshiYesPolyNo => no_ask,
            _ => 0,
        };
        ask as i64
    }

    async fn run_live_lifecycle(self: &Arc<Self>, req: MakerRestRequest) {
        let mut lc = RestLifecycle::new(
            req.qty,
            req.rest_price_cents,
            req.poly_detect_cents,
            req.poly_fee_bps,
            req.est_edge_cents,
        );
        let placed_at_ms = crate::types::unix_time_ms();

        let resp = match self
            .kalshi
            .place_rest_buy(
                &req.kalshi_ticker,
                req.rest_side,
                req.rest_price_cents,
                req.qty,
                self.cfg.ttl_secs,
            )
            .await
        {
            Ok(r) => r,
            Err(e) => {
                warn!("[MAKER] rest placement failed for {}: {}", req.kalshi_ticker, e);
                lc.on_place_failed();
                self.finish(&req, &lc, placed_at_ms).await;
                return;
            }
        };
        let order_id = resp.order.order_id.clone();
        let now = crate::types::unix_time_ms();
        lc.on_fill_total(resp.order.filled_count(), now);
        match resp.order.status.as_str() {
            "resting" | "pending" => lc.on_placed_resting(),
            _ => {
                // executed / canceled straight from the ack.
                lc.on_placed_resting();
                lc.on_order_closed();
            }
        }
        if lc.phase == Phase::Active {
            self.open_orders
                .lock()
                .await
                .insert(req.market_id, order_id.clone());
        }

        let mut hedge_failures = 0u32;
        let mut unwind_failures = 0u32;
        let mut last_rest_poll_ms = now;
        let mut last_recorded_fills = 0i64;
        // Hard wall: TTL + generous grace. The server-side expiration_ts is the
        // real guarantee; this bounds OUR loop if reconciliation keeps erroring.
        let deadline_ms = placed_at_ms + (self.cfg.ttl_secs as u64 + 120) * 1000;

        while !lc.is_terminal() {
            let now_ms = crate::types::unix_time_ms();

            // 1) Drain fill events (WS tracker reports cumulative).
            if let Some(fill_state) = self.fills.snapshot(&order_id).await {
                let new = lc.on_fill_total(fill_state.filled, now_ms);
                if new > 0 {
                    info!(
                        "[MAKER] fill +{} ({}/{}) {} @{}¢",
                        new, lc.filled, lc.qty, req.kalshi_ticker, req.rest_price_cents
                    );
                }
            }
            self.publish_unhedged(req.market_id, lc.unhedged()).await;

            let live_cost = self.live_hedge_cost_cents(&req);

            // 2) Edge-decay cancel (the anti-pickoff defense).
            if lc.phase == Phase::Active
                && live_cost > 0
                && lc.should_cancel_for_edge(live_cost, self.cfg.edge_floor_cents)
            {
                info!(
                    "[MAKER] edge decayed (live poly {}¢ vs detect {}¢) — canceling {}",
                    live_cost, req.poly_detect_cents, req.kalshi_ticker
                );
                match self.kalshi.cancel_order(&order_id).await {
                    Ok(resp) => {
                        lc.on_fill_total(resp.order.filled_count(), now_ms);
                        lc.on_order_closed();
                    }
                    Err(e) => {
                        // Cancel NEVER implies zero fill; neither does a failed
                        // cancel imply the order is gone. Reconcile.
                        warn!("[MAKER] cancel failed ({}), reconciling: {}", order_id, e);
                        if let Ok(cur) = self.kalshi.get_order(&order_id).await {
                            lc.on_fill_total(cur.order.filled_count(), now_ms);
                            if cur.order.status != "resting" && cur.order.status != "pending" {
                                lc.on_order_closed();
                            }
                        }
                    }
                }
            }

            // 3) REST fill poll while resting (~750ms). The WS fill channel is
            //    the fast path but its live message format is unproven — REST
            //    heals dropped/misparsed events within a poll interval instead
            //    of leaving fills undiscovered until TTL. Conservative interval:
            //    polls share the 20 req/s budget with cancels and hedges, and a
            //    429 backoff storm would stall those too.
            if lc.phase == Phase::Active
                && now_ms.saturating_sub(last_rest_poll_ms) >= 750
            {
                last_rest_poll_ms = now_ms;
                if let Ok(cur) = self.kalshi.get_order(&order_id).await {
                    let new = lc.on_fill_total(cur.order.filled_count(), now_ms);
                    if new > 0 {
                        info!(
                            "[MAKER] fill +{} ({}/{}) {} via REST poll (WS missed it)",
                            new, lc.filled, lc.qty, req.kalshi_ticker
                        );
                    }
                    if cur.order.status != "resting" && cur.order.status != "pending" {
                        lc.on_order_closed();
                    }
                }
            }

            // 3b) TTL passed → final reconcile via REST.
            if lc.phase == Phase::Active
                && now_ms > placed_at_ms + (self.cfg.ttl_secs as u64 + 2) * 1000
            {
                if let Ok(cur) = self.kalshi.get_order(&order_id).await {
                    lc.on_fill_total(cur.order.filled_count(), now_ms);
                    if cur.order.status != "resting" && cur.order.status != "pending" {
                        lc.on_order_closed();
                    }
                }
            }

            // Feed the advisory reconcile map with any newly-seen fills.
            if lc.filled > last_recorded_fills {
                let delta = lc.filled - last_recorded_fills;
                last_recorded_fills = lc.filled;
                let mut recent = self.recent_fills.lock().await;
                let entry = recent.entry(req.kalshi_ticker.clone()).or_insert((0, now_ms));
                entry.0 += delta;
                entry.1 = now_ms;
            }

            // 4) Hedge / unwind pending fills.
            let notional_cost = if live_cost > 0 { live_cost } else { req.poly_detect_cents };
            match lc.hedge_decision(now_ms, notional_cost, &self.cfg) {
                HedgeDecision::Wait => {}
                HedgeDecision::HedgeNow { qty } => {
                    if hedge_failures >= 3 {
                        // Hedge venue is not filling us: stop bleeding time, unwind.
                        // Cancel first if the rest is still live — a Kalshi sell
                        // must never race our own resting buy on the same book.
                        if lc.phase == Phase::Active {
                            if let Ok(resp) = self.kalshi.cancel_order(&order_id).await {
                                lc.on_fill_total(resp.order.filled_count(), now_ms);
                                lc.on_order_closed();
                            }
                        }
                        self.unwind(&req, &mut lc, qty, &mut unwind_failures).await;
                    } else {
                        let limit = self.hedge_limit_cents(&req, live_cost, hedge_failures);
                        match self
                            .poly
                            .buy_fak(&req.poly_token, limit as f64 / 100.0, qty as f64)
                            .await
                        {
                            Ok(fill) => {
                                let cost = (fill.fill_cost * 100.0).round() as i64;
                                info!(
                                    "[MAKER] hedge delivered {:.3} shares for {} contracts @≤{}¢ (cost {}¢) {}",
                                    fill.filled_size, qty, limit, cost, req.description
                                );
                                lc.on_hedge_result_shares(qty, fill.filled_size, cost);
                                if ((fill.filled_size + 1e-6).floor() as i64) < qty {
                                    hedge_failures += 1;
                                }
                            }
                            Err(e) => {
                                hedge_failures += 1;
                                warn!("[MAKER] hedge attempt failed ({}): {}", hedge_failures, e);
                                lc.on_hedge_result(qty, 0, 0);
                            }
                        }
                    }
                }
                HedgeDecision::UnwindSmall { qty } => {
                    self.unwind(&req, &mut lc, qty, &mut unwind_failures).await;
                }
            }

            if lc.is_terminal() {
                break;
            }
            if crate::types::unix_time_ms() > deadline_ms {
                // Bounded loop guarantee. Anything still pending is unresolved
                // exposure — alarm loudly; reconciliation owns it from here.
                error!(
                    "[MAKER] ⚠️ lifecycle deadline hit with pending={} unhedged={} on {} — manual/reconcile follow-up required",
                    lc.pending,
                    lc.unhedged(),
                    req.kalshi_ticker
                );
                discord_alert_maker(&format!(
                    "MAKER lifecycle deadline: {} unhedged={} — check account",
                    req.kalshi_ticker,
                    lc.unhedged()
                ))
                .await;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }

        self.open_orders.lock().await.remove(&req.market_id);
        self.fills.forget(&order_id).await;
        self.finish(&req, &lc, placed_at_ms).await;
    }

    /// Circuit-breaker pre-exit hook body: cancel every live rest, best effort.
    /// Filled-unhedged exposure cannot be fixed here (the process is dying) —
    /// alert loudly so a human checks the account.
    pub async fn emergency_cancel_all(&self) {
        let orders: Vec<(u16, String)> = self
            .open_orders
            .lock()
            .await
            .iter()
            .map(|(k, v)| (*k, v.clone()))
            .collect();
        let unhedged: i64 = self.unhedged_by_market.lock().await.values().sum();
        error!(
            "[MAKER] EMERGENCY: canceling {} resting order(s), unhedged={} contracts",
            orders.len(),
            unhedged
        );
        for (_, order_id) in &orders {
            match self.kalshi.cancel_order(order_id).await {
                Ok(resp) => error!(
                    "[MAKER] emergency-canceled {} (filled={})",
                    order_id,
                    resp.order.filled_count()
                ),
                Err(e) => error!("[MAKER] emergency cancel {} FAILED: {}", order_id, e),
            }
        }
        if !orders.is_empty() || unhedged > 0 {
            discord_alert_maker(&format!(
                "BREAKER TRIP mid-maker: canceled {} rests, {} contracts unhedged — CHECK ACCOUNT",
                orders.len(),
                unhedged
            ))
            .await;
        }
    }

    /// ADVISORY reconcile loop: venue positions vs recent engine fills. Alerts
    /// only — an auto-flattener with a modeling bug is worse than none. The
    /// bot legitimately holds positions between hedge and window settlement,
    /// so tolerance = recent recorded fills per ticker (retained 30min).
    pub async fn run_reconcile_loop(self: Arc<Self>) {
        let interval = std::time::Duration::from_secs(self.cfg.reconcile_secs);
        loop {
            tokio::time::sleep(interval).await;
            let now_ms = crate::types::unix_time_ms();
            {
                let mut recent = self.recent_fills.lock().await;
                recent.retain(|_, (_, ts)| now_ms.saturating_sub(*ts) < 30 * 60 * 1000);
            }
            let positions = match self.kalshi.get_market_positions().await {
                Ok(p) => p,
                Err(e) => {
                    warn!("[MAKER][RECONCILE] positions fetch failed: {}", e);
                    continue;
                }
            };
            let recent = self.recent_fills.lock().await;
            for (ticker, pos) in &positions {
                let known = recent.get(ticker).map(|(q, _)| *q).unwrap_or(0);
                if pos.abs() > known {
                    error!(
                        "[MAKER][RECONCILE] ⚠️ venue position {}x {} exceeds recent recorded fills ({}) — investigate",
                        pos, ticker, known
                    );
                    discord_alert_maker(&format!(
                        "RECONCILE: unexpected position {}x {} (recorded {}) — check account",
                        pos, ticker, known
                    ))
                    .await;
                }
            }
        }
    }

    /// Bounded unwind: IOC sell-back at a loss-capped price. Failures return
    /// quantity to pending; after 5 failures record the loss cap as the
    /// realized estimate and alert (position left to settle; reconcile owns it).
    async fn unwind(
        &self,
        req: &MakerRestRequest,
        lc: &mut RestLifecycle,
        qty: i64,
        failures: &mut u32,
    ) {
        let floor = (req.rest_price_cents - self.cfg.unwind_max_loss_cents).clamp(1, 99);
        match self
            .kalshi
            .sell_ioc(&req.kalshi_ticker, req.rest_side, floor, qty)
            .await
        {
            Ok(resp) => {
                let sold = resp.order.filled_count().min(qty);
                let proceeds = resp.order.total_fill_cost_cents();
                // Loss = what we paid minus what the sell-back returned.
                let loss = (sold * req.rest_price_cents - proceeds).max(0);
                if sold > 0 {
                    warn!(
                        "[MAKER] unwound {} of {} on {} (loss {}¢)",
                        sold, qty, req.kalshi_ticker, loss
                    );
                }
                lc.on_unwind_result(qty, sold, loss);
                if sold < qty {
                    *failures += 1;
                }
            }
            Err(e) => {
                *failures += 1;
                warn!("[MAKER] unwind attempt {} failed: {}", failures, e);
                lc.on_unwind_result(qty, 0, 0);
            }
        }
        if *failures >= 5 && lc.pending > 0 {
            // Can't sell it back: record the capped loss as the estimate so the
            // breaker sees it, mark resolved, and hand reality to reconcile.
            let abandoned = lc.pending;
            let est_loss = abandoned * self.cfg.unwind_max_loss_cents;
            error!(
                "[MAKER] ⚠️ abandoning unwind of {} contracts on {} to settlement (est loss {}¢)",
                abandoned, req.kalshi_ticker, est_loss
            );
            discord_alert_maker(&format!(
                "MAKER unwind abandoned: {}x {} left to settle — check account",
                abandoned, req.kalshi_ticker
            ))
            .await;
            lc.on_unwind_result(abandoned, abandoned, est_loss);
        }
    }

    /// Ghost lifecycle (EXEC_MAKER_SHADOW / DRY_RUN): the full state machine
    /// with zero orders. Ghost fills come from PUBLIC trade prints at-or-through
    /// our rest price (the joint analyzer's method, applied live); ghost hedges
    /// sample the LIVE Poly book — top-of-book ask and size — which closes the
    /// prints-vs-quotes gap the offline analysis couldn't.
    async fn run_ghost_lifecycle(self: &Arc<Self>, req: MakerRestRequest) {
        let Some(feed) = self.trades.as_ref() else {
            warn!("[MAKER][GHOST] no trade feed wired — cannot simulate {}", req.kalshi_ticker);
            return;
        };
        let mut rx = feed.subscribe();
        let ticker_hash = crate::types::fxhash_str(&req.kalshi_ticker);

        let mut lc = RestLifecycle::new(
            req.qty,
            req.rest_price_cents,
            req.poly_detect_cents,
            req.poly_fee_bps,
            req.est_edge_cents,
        );
        lc.on_placed_resting();
        let placed_at_ms = crate::types::unix_time_ms();
        info!(
            "[MAKER][GHOST] resting {} {} x{} @{}¢ (edge {}¢, ttl {}s)",
            req.kalshi_ticker, req.rest_side, req.qty, req.rest_price_cents,
            req.est_edge_cents, self.cfg.ttl_secs
        );

        let mut hedge_failures = 0u32;
        let deadline_ms = placed_at_ms + (self.cfg.ttl_secs as u64 + 60) * 1000;

        while !lc.is_terminal() {
            let now_ms = crate::types::unix_time_ms();

            // 1) Ghost fills from public prints. Drain whatever arrived; a
            //    print at a cost at-or-through our rest price fills us (upper
            //    bound: queue priority ignored — S2 showed it barely matters).
            while let Ok(print) = rx.try_recv() {
                if print.ticker_hash != ticker_hash || lc.phase != Phase::Active {
                    continue;
                }
                let cost = if req.rest_side == "no" {
                    100 - print.yes_cents
                } else {
                    print.yes_cents
                };
                if cost <= req.rest_price_cents {
                    let new_total = (lc.filled + print.count).min(req.qty);
                    let new = lc.on_fill_total(new_total, now_ms);
                    if new > 0 {
                        info!(
                            "[MAKER][GHOST] fill +{} ({}/{}) {} via print @{}¢",
                            new, lc.filled, lc.qty, req.kalshi_ticker, cost
                        );
                    }
                }
            }
            self.publish_unhedged(req.market_id, lc.unhedged()).await;

            // 2) Edge decay → ghost cancel (instant, no venue call).
            let live_cost = self.live_hedge_cost_cents(&req);
            if lc.phase == Phase::Active
                && live_cost > 0
                && lc.should_cancel_for_edge(live_cost, self.cfg.edge_floor_cents)
            {
                info!(
                    "[MAKER][GHOST] edge decayed (live poly {}¢) — canceling {}",
                    live_cost, req.kalshi_ticker
                );
                lc.on_order_closed();
            }

            // 3) TTL expiry.
            if lc.phase == Phase::Active
                && now_ms > placed_at_ms + self.cfg.ttl_secs as u64 * 1000
            {
                lc.on_order_closed();
            }

            // 4) Ghost hedge against the live book: fills only if the current
            //    ask is within our limit, and only up to the displayed size.
            let notional_cost = if live_cost > 0 { live_cost } else { req.poly_detect_cents };
            match lc.hedge_decision(now_ms, notional_cost, &self.cfg) {
                HedgeDecision::Wait => {}
                HedgeDecision::HedgeNow { qty } => {
                    let limit = self.hedge_limit_cents(&req, live_cost, hedge_failures);
                    let market = &self.state.markets[req.market_id as usize];
                    let (yes_ask, no_ask, yes_size, no_size) = market.poly.load();
                    let (ask, size) = match req.arb_type {
                        ArbType::PolyYesKalshiNo => (yes_ask as i64, yes_size as i64),
                        _ => (no_ask as i64, no_size as i64),
                    };
                    if ask > 0 && ask <= limit && size > 0 {
                        let hedged = qty.min(size);
                        lc.on_hedge_result(qty, hedged, hedged * ask);
                        info!(
                            "[MAKER][GHOST] hedge {} of {} @{}¢ (limit {}¢) {}",
                            hedged, qty, ask, limit, req.description
                        );
                        if hedged < qty {
                            hedge_failures += 1;
                        }
                    } else {
                        hedge_failures += 1;
                        lc.on_hedge_result(qty, 0, 0);
                    }
                    if hedge_failures >= 3 && lc.pending > 0 {
                        let qty = lc.pending;
                        lc.on_unwind_result(qty, qty, qty * self.cfg.unwind_max_loss_cents);
                        warn!(
                            "[MAKER][GHOST] hedge dead after {} tries — ghost-unwound {} @{}¢/contract",
                            hedge_failures, qty, self.cfg.unwind_max_loss_cents
                        );
                    }
                }
                HedgeDecision::UnwindSmall { qty } => {
                    lc.on_unwind_result(qty, qty, qty * self.cfg.unwind_max_loss_cents);
                }
            }

            if lc.is_terminal() || crate::types::unix_time_ms() > deadline_ms {
                if !lc.is_terminal() {
                    // Ghost bookkeeping must terminate: resolve leftovers as unwound.
                    let qty = lc.pending.max(lc.unhedged());
                    if qty > 0 {
                        lc.on_unwind_result(qty, qty, qty * self.cfg.unwind_max_loss_cents);
                    }
                    lc.on_order_closed();
                }
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }

        self.finish(&req, &lc, placed_at_ms).await;
    }

    /// Terminal bookkeeping: P&L → breaker, JSONL row, resolution counter.
    async fn finish(&self, req: &MakerRestRequest, lc: &RestLifecycle, placed_at_ms: u64) {
        self.publish_unhedged(req.market_id, lc.unhedged()).await;
        let pnl = lc.realized_pnl_cents();
        if lc.filled > 0 {
            self.breaker.record_realized_pnl_cents(pnl);
        }
        let outcome = lc.outcome();
        // Only FILLED lifecycles count toward the halt threshold: a ping run
        // ("halt after N trades") wants N real fills resolved, not N empty
        // TTL expiries — no-fill rests cost nothing and keep cycling.
        let resolved = if lc.filled > 0 {
            self.resolved_trades.fetch_add(1, Ordering::Relaxed) + 1
        } else {
            self.resolved_trades.load(Ordering::Relaxed)
        };
        info!(
            "[MAKER] resolved #{} {:?} {} filled={} hedged={} unwound={} pnl={}¢",
            resolved, outcome, req.description, lc.filled, lc.hedged, lc.unwound, pnl
        );
        if matches!(outcome, Some(Outcome::PartiallyUnwound)) {
            discord_alert_maker(&format!(
                "MAKER trade unwound: {} pnl={}¢",
                req.description, pnl
            ))
            .await;
        }
        let row = serde_json::json!({
            "ts_ms": crate::types::unix_time_ms(),
            "event": "maker_resolved",
            "live": self.live(),
            "market": req.description,
            "league": req.league,
            "kalshi_ticker": req.kalshi_ticker,
            "arb_type": format!("{:?}", req.arb_type),
            "rest_side": req.rest_side,
            "rest_price_cents": req.rest_price_cents,
            "qty": req.qty,
            "filled": lc.filled,
            "hedged": lc.hedged,
            "unwound": lc.unwound,
            "est_edge_cents": req.est_edge_cents,
            "hedge_cost_cents": lc.hedge_cost_cents,
            "unwind_loss_cents": lc.unwind_loss_cents,
            "overage_shares_milli": lc.overage_shares_milli,
            "overage_cost_cents": lc.overage_cost_cents,
            "realized_pnl_cents": pnl,
            "outcome": format!("{:?}", outcome),
            "detected_at_ms": req.detected_at_ms,
            "placed_at_ms": placed_at_ms,
        });
        let path = std::env::var("EXEC_MAKER_TRADES_FILE")
            .unwrap_or_else(|_| "maker_trades.jsonl".to_string());
        if let Err(e) = crate::execution::append_shadow_jsonl(&path, row) {
            warn!("[MAKER] failed to write {}: {}", path, e);
        }
        if self.halt_after_trades > 0 && resolved >= self.halt_after_trades {
            warn!(
                "[MAKER] 🛑 halt_after_trades reached ({}) — no further maker placements",
                self.halt_after_trades
            );
        }
    }

    /// Startup reconciliation: cancel stray resting orders from a previous run.
    /// Called before the engine accepts any placement.
    pub async fn startup_reconcile(&self) {
        match self.kalshi.get_resting_orders().await {
            Ok(orders) if !orders.is_empty() => {
                warn!(
                    "[MAKER] startup: {} stray resting order(s) found — canceling",
                    orders.len()
                );
                for o in orders {
                    match self.kalshi.cancel_order(&o.order_id).await {
                        Ok(resp) => warn!(
                            "[MAKER] startup-canceled {} ({:?}) filled={}",
                            o.order_id,
                            o.ticker,
                            resp.order.filled_count()
                        ),
                        Err(e) => error!("[MAKER] startup cancel {} failed: {}", o.order_id, e),
                    }
                }
                discord_alert_maker("MAKER startup found stray resting orders — check account")
                    .await;
            }
            Ok(_) => info!("[MAKER] startup: no stray resting orders"),
            Err(e) => warn!("[MAKER] startup reconcile failed (continuing): {}", e),
        }
    }
}

async fn discord_alert_maker(message: &str) {
    crate::execution::discord_alert(message).await;
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> MakerConfig {
        MakerConfig {
            enabled: true,
            shadow: true,
            leagues: vec!["eth".into()],
            ttl_secs: 30,
            max_contracts: 5,
            max_concurrent_rests: 2,
            max_unhedged_contracts: 6,
            edge_floor_cents: 0,
            hedge_slippage_cents: 3,
            hedge_batch_ms: 250,
            small_fill_deadline_ms: 3000,
            poly_min_notional_cents: 100,
            unwind_max_loss_cents: 8,
            reconcile_secs: 60,
        }
    }

    /// rest 3 @37c Kalshi, hedge side detected 55c on Poly, est edge 6c.
    fn lc() -> RestLifecycle {
        RestLifecycle::new(3, 37, 55, 0, 6)
    }

    #[test]
    fn happy_path_full_fill_then_hedge() {
        let mut l = lc();
        l.on_placed_resting();
        assert_eq!(l.phase, Phase::Active);

        // Full fill arrives in one WS event → order is off the book.
        assert_eq!(l.on_fill_total(3, 1_000), 3);
        assert_eq!(l.phase, Phase::Resolving);

        // 3 × 55c = 165c ≥ $1 min → hedge immediately (full fill bypasses batch wait).
        match l.hedge_decision(1_010, 55, &cfg()) {
            HedgeDecision::HedgeNow { qty } => assert_eq!(qty, 3),
            other => panic!("expected HedgeNow, got {:?}", other),
        }

        l.on_hedge_result(3, 3, 3 * 55);
        assert!(l.is_terminal());
        assert_eq!(l.outcome(), Some(Outcome::FullyHedged));
        assert_eq!(l.unhedged(), 0);
        // 3 contracts × 6c edge, hedge at detected price → no slip.
        assert_eq!(l.realized_pnl_cents(), 18);
    }

    #[test]
    fn cumulative_fill_reports_dedup() {
        let mut l = lc();
        l.on_placed_resting();
        // WS reports 2, then REST poll re-reports the same 2 (cumulative).
        assert_eq!(l.on_fill_total(2, 1_000), 2);
        assert_eq!(l.on_fill_total(2, 1_100), 0, "same total must not double-count");
        assert_eq!(l.on_fill_total(3, 1_200), 1);
        assert_eq!(l.filled, 3);
        // A source can never push filled past qty.
        assert_eq!(l.on_fill_total(99, 1_300), 0);
        assert_eq!(l.filled, 3);
    }

    #[test]
    fn partial_fill_batches_then_hedges_after_window() {
        let mut l = lc();
        l.on_placed_resting();
        l.on_fill_total(2, 1_000);
        assert_eq!(l.phase, Phase::Active, "partial fill keeps the order live");

        // 2 × 55 = 110c ≥ min notional, but batching window still open.
        assert_eq!(l.hedge_decision(1_100, 55, &cfg()), HedgeDecision::Wait);
        // Window elapsed → hedge the batch.
        assert_eq!(
            l.hedge_decision(1_000 + 251, 55, &cfg()),
            HedgeDecision::HedgeNow { qty: 2 }
        );
    }

    #[test]
    fn small_fill_below_min_notional_waits_then_unwinds() {
        // 1 contract @ 20c poly hedge → 20c notional, can't clear $1.
        let mut l = RestLifecycle::new(5, 78, 20, 0, 4);
        l.on_placed_resting();
        l.on_fill_total(1, 1_000);

        // Order still live: hold for more fills.
        assert_eq!(l.hedge_decision(1_500, 20, &cfg()), HedgeDecision::Wait);
        // Deadline passed with no more fills → unwind the crumb.
        assert_eq!(
            l.hedge_decision(1_000 + 3_001, 20, &cfg()),
            HedgeDecision::UnwindSmall { qty: 1 }
        );

        // If instead the order closes first (cancel/TTL), unwind immediately —
        // nothing more can fill, waiting is pure naked time.
        let mut l2 = RestLifecycle::new(5, 78, 20, 0, 4);
        l2.on_placed_resting();
        l2.on_fill_total(1, 1_000);
        l2.on_order_closed();
        assert_eq!(
            l2.hedge_decision(1_010, 20, &cfg()),
            HedgeDecision::UnwindSmall { qty: 1 }
        );

        l2.on_unwind_result(1, 1, 8);
        assert!(l2.is_terminal());
        assert_eq!(l2.outcome(), Some(Outcome::PartiallyUnwound));
        assert_eq!(l2.realized_pnl_cents(), -8);
    }

    #[test]
    fn cancel_race_fills_still_get_hedged() {
        let mut l = lc();
        l.on_placed_resting();

        // Cancel issued; the cancel response reports 2 fills that raced in.
        l.on_fill_total(2, 1_000);
        l.on_order_closed();
        assert_eq!(l.phase, Phase::Resolving, "closed but fills pending");
        assert!(!l.is_terminal(), "MUST NOT be terminal with unhedged fills");

        // Order closed → min-notional-clearing batch hedges without the wait.
        assert_eq!(
            l.hedge_decision(1_010, 55, &cfg()),
            HedgeDecision::HedgeNow { qty: 2 }
        );
        l.on_hedge_result(2, 2, 2 * 55);
        assert!(l.is_terminal());
        assert_eq!(l.outcome(), Some(Outcome::FullyHedged));
    }

    #[test]
    fn hedge_shortfall_returns_to_pending_then_unwinds() {
        let mut l = lc();
        l.on_placed_resting();
        l.on_fill_total(3, 1_000);

        // FAK hedge takes only 2 of 3 (cost 2×56 = 1c slip/contract).
        l.on_hedge_result(3, 2, 2 * 56);
        assert_eq!(l.hedged, 2);
        assert_eq!(l.pending, 1, "shortfall must return to pending");
        assert_eq!(l.unhedged(), 1);
        assert!(!l.is_terminal());

        // Engine gives up on the remainder → unwind at 8c loss.
        l.on_unwind_result(1, 1, 8);
        assert!(l.is_terminal());
        assert_eq!(l.outcome(), Some(Outcome::PartiallyUnwound));
        // 2 hedged × 6c edge − 2c hedge slip − 8c unwind = 2c.
        assert_eq!(l.realized_pnl_cents(), 2);
    }

    #[test]
    fn edge_decay_cancel_decision() {
        let mut l = lc();
        l.on_placed_resting();

        // Poly hedge still at detection price → projected edge = est edge.
        assert_eq!(l.projected_edge_cents(55), 6);
        assert!(!l.should_cancel_for_edge(55, 0));

        // Hedge cost rose 6c → projected 0, still ≥ floor(0).
        assert!(!l.should_cancel_for_edge(61, 0));
        // 7c rise → projected −1 < floor → cancel.
        assert!(l.should_cancel_for_edge(62, 0));

        // Never "cancel" a non-live order.
        l.on_order_closed();
        assert!(!l.should_cancel_for_edge(99, 0));
    }

    #[test]
    fn projected_edge_recomputes_poly_fee() {
        // 100 bps fee market: fee grows with price → projected edge shrinks
        // faster than the raw price move.
        let l = RestLifecycle::new(3, 37, 50, 100, 6);
        let raw_only = l.est_edge_cents - (60 - 50);
        assert!(
            l.projected_edge_cents(60) <= raw_only,
            "fee recompute must not make the projection more optimistic"
        );
    }

    #[test]
    fn no_fill_expiry_is_clean_terminal() {
        let mut l = lc();
        l.on_placed_resting();
        l.on_order_closed(); // TTL expired, zero fills
        assert!(l.is_terminal());
        assert_eq!(l.outcome(), Some(Outcome::NoFill));
        assert_eq!(l.realized_pnl_cents(), 0);
    }

    #[test]
    fn place_failure_with_race_fill_resolves() {
        let mut l = lc();
        // Ack "failed" but reports 1 fill (venue accepted then errored).
        l.on_fill_total(1, 1_000);
        l.on_place_failed();
        assert_eq!(l.phase, Phase::Resolving);
        assert!(!l.is_terminal());
        l.on_hedge_result(1, 1, 55);
        assert!(l.is_terminal());
    }

    /// Poly over-delivery split: matched contracts get proportional cost,
    /// extra shares become tracked dust that never distorts hedge slippage.
    #[test]
    fn hedge_share_overage_is_split_from_matched_cost() {
        // The real test-trade numbers: asked 2, limit 50¢, ask was 41¢ →
        // $1.00 bought 2.439 shares.
        let mut l = lc();
        l.on_placed_resting();
        l.on_fill_total(2, 1_000);
        l.on_order_closed();
        l.on_hedge_result_shares(2, 2.439, 100);
        assert_eq!(l.hedged, 2);
        assert_eq!(l.hedge_cost_cents, 82, "cost of the 2 matched shares at the real 41¢ avg");
        assert_eq!(l.overage_shares_milli, 439);
        assert_eq!(l.overage_cost_cents, 18);
        assert!(l.is_terminal());
        assert_eq!(l.outcome(), Some(Outcome::FullyHedged));

        // Partial delivery: 1.5 shares of 2 requested → 1 contract covered,
        // half-share dust, 1 contract back to pending.
        let mut p = lc();
        p.on_placed_resting();
        p.on_fill_total(2, 1_000);
        p.on_order_closed();
        p.on_hedge_result_shares(2, 1.5, 60);
        assert_eq!(p.hedged, 1);
        assert_eq!(p.pending, 1, "uncovered contract must return to pending");
        assert_eq!(p.hedge_cost_cents, 40, "1 of 1.5 shares → 2/3 of 60¢");
        assert_eq!(p.overage_shares_milli, 500);
        assert_eq!(p.overage_cost_cents, 20);

        // Zero delivery degrades to the plain failure path.
        let mut z = lc();
        z.on_placed_resting();
        z.on_fill_total(2, 1_000);
        z.on_hedge_result_shares(2, 0.0, 0);
        assert_eq!(z.hedged, 0);
        assert_eq!(z.pending, 2);
    }

    #[test]
    fn exposure_gate_caps_and_halts() {
        let c = cfg();
        let mut e = MakerExposure::default();
        assert!(e.can_place(&c));

        e.on_rest_opened();
        e.on_rest_opened();
        assert!(!e.can_place(&c), "concurrent-rest cap");

        e.on_rest_closed();
        assert!(e.can_place(&c));

        // Unhedged breach halts placement until flat.
        e.set_unhedged(6, &c);
        assert!(e.halted);
        assert!(!e.can_place(&c));
        e.set_unhedged(0, &c);
        e.on_flat(); // still one rest open → stays halted
        assert!(e.halted);
        e.on_rest_closed();
        e.on_flat();
        assert!(!e.halted, "halt clears only when fully flat");
        assert!(e.can_place(&c));
    }
}
