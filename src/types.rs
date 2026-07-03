//! Core type definitions and data structures for the arbitrage trading system.
//!
//! This module provides the foundational types for market state management,
//! orderbook representation, and arbitrage opportunity detection.

use arc_swap::ArcSwapOption;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

// === Market Types ===

/// Market category for a matched trading pair
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MarketType {
    /// Moneyline/outright winner market
    Moneyline,
    /// Point spread market
    Spread,
    /// Total/over-under market
    Total,
    /// Both teams to score market
    Btts,
}

impl std::fmt::Display for MarketType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MarketType::Moneyline => write!(f, "moneyline"),
            MarketType::Spread => write!(f, "spread"),
            MarketType::Total => write!(f, "total"),
            MarketType::Btts => write!(f, "btts"),
        }
    }
}

/// A matched trading pair between Kalshi and Polymarket platforms
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketPair {
    /// Unique identifier for this market pair
    pub pair_id: Arc<str>,
    /// Sports league identifier (e.g., "epl", "nba")
    pub league: Arc<str>,
    /// Type of market (moneyline, spread, total, etc.)
    pub market_type: MarketType,
    /// Human-readable market description
    pub description: Arc<str>,
    /// Kalshi event ticker identifier
    pub kalshi_event_ticker: Arc<str>,
    /// Kalshi market ticker identifier
    pub kalshi_market_ticker: Arc<str>,
    /// Polymarket market slug
    pub poly_slug: Arc<str>,
    /// Polymarket YES outcome token address
    pub poly_yes_token: Arc<str>,
    /// Polymarket NO outcome token address
    pub poly_no_token: Arc<str>,
    /// Polymarket taker fee in basis points (per-market)
    #[serde(default)]
    pub poly_fee_bps: u16,
    /// Line value for spread/total markets (if applicable)
    pub line_value: Option<f64>,
    /// Team suffix for team-specific markets
    pub team_suffix: Option<Arc<str>>,
    /// Crypto strike from Kalshi floor_strike, when available.
    #[serde(default)]
    pub kalshi_strike: Option<f64>,
    /// Crypto strike from Polymarket Gamma price_to_beat, when available.
    #[serde(default)]
    pub poly_strike: Option<f64>,
    /// True when Polymarket wording resolves against the window-open price instead
    /// of exposing a numeric strike.
    #[serde(default)]
    pub poly_strike_self_referential: bool,
}

/// Number of 15m crypto coin router slots (btc/eth/sol/xrp/doge + headroom).
pub const MAX_COIN_ROUTERS: usize = 8;

/// Fast, lock-free routing for one coin's 15m market during hot swaps.
#[derive(Debug)]
pub struct BtcRouter {
    enabled: AtomicBool,
    market_id: AtomicU32,
    kalshi_hash: AtomicU64,
    poly_yes_hash: AtomicU64,
    poly_no_hash: AtomicU64,
}

impl BtcRouter {
    pub fn new() -> Self {
        Self {
            enabled: AtomicBool::new(false),
            market_id: AtomicU32::new(0),
            kalshi_hash: AtomicU64::new(0),
            poly_yes_hash: AtomicU64::new(0),
            poly_no_hash: AtomicU64::new(0),
        }
    }

    pub fn update(
        &self,
        market_id: u16,
        kalshi_ticker: &str,
        poly_yes_token: &str,
        poly_no_token: &str,
    ) {
        self.market_id.store(market_id as u32, Ordering::Release);
        self.kalshi_hash
            .store(fxhash_str(kalshi_ticker), Ordering::Release);
        self.poly_yes_hash
            .store(fxhash_str(poly_yes_token), Ordering::Release);
        self.poly_no_hash
            .store(fxhash_str(poly_no_token), Ordering::Release);
        self.enabled.store(true, Ordering::Release);
    }

    #[inline(always)]
    fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    #[inline(always)]
    pub fn match_kalshi(&self, hash: u64) -> Option<u16> {
        if self.enabled() && self.kalshi_hash.load(Ordering::Acquire) == hash {
            Some(self.market_id.load(Ordering::Acquire) as u16)
        } else {
            None
        }
    }

    #[inline(always)]
    pub fn match_poly_yes(&self, hash: u64) -> Option<u16> {
        if self.enabled() && self.poly_yes_hash.load(Ordering::Acquire) == hash {
            Some(self.market_id.load(Ordering::Acquire) as u16)
        } else {
            None
        }
    }

    #[inline(always)]
    pub fn match_poly_no(&self, hash: u64) -> Option<u16> {
        if self.enabled() && self.poly_no_hash.load(Ordering::Acquire) == hash {
            Some(self.market_id.load(Ordering::Acquire) as u16)
        } else {
            None
        }
    }
}

/// WebSocket reload guard used for hot-swapping subscriptions.
#[derive(Clone)]
pub struct WsReload {
    version: Arc<AtomicU64>,
    expected: u64,
}

impl WsReload {
    pub fn new(version: Arc<AtomicU64>) -> Self {
        let expected = version.load(Ordering::Acquire);
        Self { version, expected }
    }

    #[inline(always)]
    pub fn changed(&self) -> bool {
        self.version.load(Ordering::Acquire) != self.expected
    }
}

/// Price representation in cents (1-99 for $0.01-$0.99), 0 indicates no price available
pub type PriceCents = u16;

/// Size representation in cents (dollar amount × 100), maximum ~$655k per side
pub type SizeCents = u16;

/// Maximum number of concurrently tracked markets
pub const MAX_MARKETS: usize = 1024;

/// Sentinel value indicating no price is currently available
pub const NO_PRICE: PriceCents = 0;

/// Default Polymarket taker fee (basis points) for BTC markets when missing from discovery.
pub const DEFAULT_POLY_FEE_BPS: u16 = 1000;

#[inline(always)]
pub fn poly_fee_bps_for_pair(pair: &MarketPair) -> u16 {
    if pair.league.eq_ignore_ascii_case("btc") {
        if pair.poly_fee_bps == 0 {
            DEFAULT_POLY_FEE_BPS
        } else {
            pair.poly_fee_bps
        }
    } else {
        0
    }
}

/// Pack orderbook state into a single u64 for atomic operations.
/// Bit layout: [yes_ask:16][no_ask:16][yes_size:16][no_size:16]
#[inline(always)]
pub fn pack_orderbook(
    yes_ask: PriceCents,
    no_ask: PriceCents,
    yes_size: SizeCents,
    no_size: SizeCents,
) -> u64 {
    ((yes_ask as u64) << 48)
        | ((no_ask as u64) << 32)
        | ((yes_size as u64) << 16)
        | (no_size as u64)
}

/// Unpack a u64 orderbook representation back into its component values
#[inline(always)]
pub fn unpack_orderbook(packed: u64) -> (PriceCents, PriceCents, SizeCents, SizeCents) {
    let yes_ask = ((packed >> 48) & 0xFFFF) as PriceCents;
    let no_ask = ((packed >> 32) & 0xFFFF) as PriceCents;
    let yes_size = ((packed >> 16) & 0xFFFF) as SizeCents;
    let no_size = (packed & 0xFFFF) as SizeCents;
    (yes_ask, no_ask, yes_size, no_size)
}

/// Pack best-bid prices + sizes into a single u64 for atomic operations.
/// Bit layout: [yes_bid:16][no_bid:16][yes_bid_size:16][no_bid_size:16]
#[inline(always)]
pub fn pack_bids(
    yes_bid: PriceCents,
    no_bid: PriceCents,
    yes_bid_size: SizeCents,
    no_bid_size: SizeCents,
) -> u64 {
    ((yes_bid as u64) << 48)
        | ((no_bid as u64) << 32)
        | ((yes_bid_size as u64) << 16)
        | (no_bid_size as u64)
}

/// Unpack best-bid prices + sizes from a packed u64
#[inline(always)]
pub fn unpack_bids(packed: u64) -> (PriceCents, PriceCents, SizeCents, SizeCents) {
    let yes_bid = ((packed >> 48) & 0xFFFF) as PriceCents;
    let no_bid = ((packed >> 32) & 0xFFFF) as PriceCents;
    let yes_bid_size = ((packed >> 16) & 0xFFFF) as SizeCents;
    let no_bid_size = (packed & 0xFFFF) as SizeCents;
    (yes_bid, no_bid, yes_bid_size, no_bid_size)
}

/// Lock-free orderbook state for a single trading platform.
/// Uses atomic operations for thread-safe, zero-copy price updates.
#[repr(align(64))]
pub struct AtomicOrderbook {
    /// Packed ask + size state: [yes_ask:16][no_ask:16][yes_size:16][no_size:16]
    packed: AtomicU64,
    /// Packed best-bid prices + sizes: [yes_bid:16][no_bid:16][yes_bid_size:16][no_bid_size:16]
    bids: AtomicU64,
    /// Packed depth metrics for YES: [depth_5c:16][depth_10c:16][num_levels:16][spread:16]
    yes_depth: AtomicU64,
    /// Packed depth metrics for NO: [depth_5c:16][depth_10c:16][num_levels:16][spread:16]
    no_depth: AtomicU64,
}

/// Depth metrics for analytics
#[derive(Debug, Clone, Copy, Default)]
pub struct DepthMetrics {
    /// Total size within 5¢ of best price
    pub depth_5c: u16,
    /// Total size within 10¢ of best price
    pub depth_10c: u16,
    /// Number of price levels
    pub num_levels: u16,
    /// Spread (ask - bid) in cents
    pub spread: u16,
}

#[inline]
fn pack_depth(d: DepthMetrics) -> u64 {
    ((d.depth_5c as u64) << 48)
        | ((d.depth_10c as u64) << 32)
        | ((d.num_levels as u64) << 16)
        | (d.spread as u64)
}

#[inline]
fn unpack_depth(packed: u64) -> DepthMetrics {
    DepthMetrics {
        depth_5c: ((packed >> 48) & 0xFFFF) as u16,
        depth_10c: ((packed >> 32) & 0xFFFF) as u16,
        num_levels: ((packed >> 16) & 0xFFFF) as u16,
        spread: (packed & 0xFFFF) as u16,
    }
}

impl AtomicOrderbook {
    pub const fn new() -> Self {
        Self {
            packed: AtomicU64::new(0),
            bids: AtomicU64::new(0),
            yes_depth: AtomicU64::new(0),
            no_depth: AtomicU64::new(0),
        }
    }

    /// Load current state
    #[inline(always)]
    pub fn load(&self) -> (PriceCents, PriceCents, SizeCents, SizeCents) {
        unpack_orderbook(self.packed.load(Ordering::Acquire))
    }

    /// Load current best bids (sell prices)
    #[inline(always)]
    pub fn load_bids(&self) -> (PriceCents, PriceCents) {
        let (yes_bid, no_bid, _, _) = unpack_bids(self.bids.load(Ordering::Acquire));
        (yes_bid, no_bid)
    }

    /// Load current best bids with sizes
    #[inline(always)]
    pub fn load_bids_with_sizes(&self) -> (PriceCents, PriceCents, SizeCents, SizeCents) {
        unpack_bids(self.bids.load(Ordering::Acquire))
    }

    /// Store new ask/size state (buy prices)
    #[inline(always)]
    pub fn store(
        &self,
        yes_ask: PriceCents,
        no_ask: PriceCents,
        yes_size: SizeCents,
        no_size: SizeCents,
    ) {
        self.packed.store(
            pack_orderbook(yes_ask, no_ask, yes_size, no_size),
            Ordering::Release,
        );
    }

    /// Store new best bids (sell prices) and sizes
    #[inline(always)]
    pub fn store_bids(
        &self,
        yes_bid: PriceCents,
        no_bid: PriceCents,
        yes_bid_size: SizeCents,
        no_bid_size: SizeCents,
    ) {
        self.bids.store(
            pack_bids(yes_bid, no_bid, yes_bid_size, no_bid_size),
            Ordering::Release,
        );
    }

    /// Update YES side only
    #[inline(always)]
    pub fn update_yes(&self, yes_ask: PriceCents, yes_size: SizeCents) {
        let mut current = self.packed.load(Ordering::Acquire);
        loop {
            let (_, no_ask, _, no_size) = unpack_orderbook(current);
            let new = pack_orderbook(yes_ask, no_ask, yes_size, no_size);
            match self.packed.compare_exchange_weak(
                current,
                new,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(c) => current = c,
            }
        }
    }

    /// Update NO side only
    #[inline(always)]
    pub fn update_no(&self, no_ask: PriceCents, no_size: SizeCents) {
        let mut current = self.packed.load(Ordering::Acquire);
        loop {
            let (yes_ask, _, yes_size, _) = unpack_orderbook(current);
            let new = pack_orderbook(yes_ask, no_ask, yes_size, no_size);
            match self.packed.compare_exchange_weak(
                current,
                new,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(c) => current = c,
            }
        }
    }

    /// Update YES best-bid only
    #[inline(always)]
    pub fn update_yes_bid(&self, yes_bid: PriceCents, yes_bid_size: SizeCents) {
        let mut current = self.bids.load(Ordering::Acquire);
        loop {
            let (_, no_bid, _, no_bid_size) = unpack_bids(current);
            let new = pack_bids(yes_bid, no_bid, yes_bid_size, no_bid_size);
            match self
                .bids
                .compare_exchange_weak(current, new, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(c) => current = c,
            }
        }
    }

    /// Update NO best-bid only
    #[inline(always)]
    pub fn update_no_bid(&self, no_bid: PriceCents, no_bid_size: SizeCents) {
        let mut current = self.bids.load(Ordering::Acquire);
        loop {
            let (yes_bid, _, yes_bid_size, _) = unpack_bids(current);
            let new = pack_bids(yes_bid, no_bid, yes_bid_size, no_bid_size);
            match self
                .bids
                .compare_exchange_weak(current, new, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(c) => current = c,
            }
        }
    }

    /// Update YES depth metrics
    #[inline(always)]
    pub fn update_yes_depth(&self, depth: DepthMetrics) {
        self.yes_depth.store(pack_depth(depth), Ordering::Release);
    }

    /// Update NO depth metrics
    #[inline(always)]
    pub fn update_no_depth(&self, depth: DepthMetrics) {
        self.no_depth.store(pack_depth(depth), Ordering::Release);
    }

    /// Load YES depth metrics
    #[inline(always)]
    pub fn load_yes_depth(&self) -> DepthMetrics {
        unpack_depth(self.yes_depth.load(Ordering::Acquire))
    }

    /// Load NO depth metrics
    #[inline(always)]
    pub fn load_no_depth(&self) -> DepthMetrics {
        unpack_depth(self.no_depth.load(Ordering::Acquire))
    }
}

impl Default for AtomicOrderbook {
    fn default() -> Self {
        Self::new()
    }
}

/// Complete market state tracking both platforms' orderbooks for a single market
pub struct AtomicMarketState {
    /// Kalshi platform orderbook state
    pub kalshi: AtomicOrderbook,
    /// Polymarket platform orderbook state
    pub poly: AtomicOrderbook,
    /// Last Kalshi WS update time (unix ms)
    kalshi_last_update_ms: AtomicU64,
    /// Last Polymarket WS update time (unix ms)
    poly_last_update_ms: AtomicU64,
    /// Last Polymarket YES token update time (unix ms)
    poly_yes_last_update_ms: AtomicU64,
    /// Last Polymarket NO token update time (unix ms)
    poly_no_last_update_ms: AtomicU64,
    /// Last Polymarket YES update source (1=book, 2=price_change)
    poly_yes_last_source: std::sync::atomic::AtomicU8,
    /// Last Polymarket NO update source (1=book, 2=price_change)
    poly_no_last_source: std::sync::atomic::AtomicU8,
    /// Market pair metadata (swap-safe for hot reloads)
    pair: ArcSwapOption<MarketPair>,
}

impl AtomicMarketState {
    pub fn new() -> Self {
        Self {
            kalshi: AtomicOrderbook::new(),
            poly: AtomicOrderbook::new(),
            kalshi_last_update_ms: AtomicU64::new(0),
            poly_last_update_ms: AtomicU64::new(0),
            poly_yes_last_update_ms: AtomicU64::new(0),
            poly_no_last_update_ms: AtomicU64::new(0),
            poly_yes_last_source: std::sync::atomic::AtomicU8::new(0),
            poly_no_last_source: std::sync::atomic::AtomicU8::new(0),
            pair: ArcSwapOption::from(None),
        }
    }

    #[inline(always)]
    pub fn mark_kalshi_update_ms(&self, now_ms: u64) {
        self.kalshi_last_update_ms.store(now_ms, Ordering::Release);
    }

    #[inline(always)]
    pub fn mark_poly_update_ms(&self, now_ms: u64) {
        self.poly_last_update_ms.store(now_ms, Ordering::Release);
    }

    #[inline(always)]
    pub fn mark_poly_yes_update(&self, now_ms: u64, source: u8) {
        self.poly_yes_last_update_ms
            .store(now_ms, Ordering::Release);
        self.poly_yes_last_source.store(source, Ordering::Release);
    }

    #[inline(always)]
    pub fn mark_poly_no_update(&self, now_ms: u64, source: u8) {
        self.poly_no_last_update_ms.store(now_ms, Ordering::Release);
        self.poly_no_last_source.store(source, Ordering::Release);
    }

    #[inline(always)]
    pub fn pair(&self) -> Option<Arc<MarketPair>> {
        self.pair.load_full()
    }

    #[inline(always)]
    pub fn set_pair(&self, pair: Arc<MarketPair>) {
        self.pair.store(Some(pair));
    }

    #[inline(always)]
    pub fn clear_pair(&self) {
        self.pair.store(None);
    }

    pub fn reset_books(&self) {
        self.kalshi.store(0, 0, 0, 0);
        self.kalshi.store_bids(0, 0, 0, 0);
        self.kalshi.update_yes_depth(DepthMetrics::default());
        self.kalshi.update_no_depth(DepthMetrics::default());

        self.poly.store(0, 0, 0, 0);
        self.poly.store_bids(0, 0, 0, 0);
        self.poly.update_yes_depth(DepthMetrics::default());
        self.poly.update_no_depth(DepthMetrics::default());

        self.kalshi_last_update_ms.store(0, Ordering::Release);
        self.poly_last_update_ms.store(0, Ordering::Release);
        self.poly_yes_last_update_ms.store(0, Ordering::Release);
        self.poly_no_last_update_ms.store(0, Ordering::Release);
        self.poly_yes_last_source.store(0, Ordering::Release);
        self.poly_no_last_source.store(0, Ordering::Release);
    }

    #[inline(always)]
    pub fn kalshi_update_age_ms(&self, now_ms: u64) -> Option<u64> {
        let last = self.kalshi_last_update_ms.load(Ordering::Acquire);
        if last == 0 {
            None
        } else {
            Some(now_ms.saturating_sub(last))
        }
    }

    #[inline(always)]
    pub fn poly_update_age_ms(&self, now_ms: u64) -> Option<u64> {
        let last = self.poly_last_update_ms.load(Ordering::Acquire);
        if last == 0 {
            None
        } else {
            Some(now_ms.saturating_sub(last))
        }
    }

    #[inline(always)]
    pub fn poly_yes_update_age_ms(&self, now_ms: u64) -> Option<u64> {
        let last = self.poly_yes_last_update_ms.load(Ordering::Acquire);
        if last == 0 {
            None
        } else {
            Some(now_ms.saturating_sub(last))
        }
    }

    #[inline(always)]
    pub fn poly_no_update_age_ms(&self, now_ms: u64) -> Option<u64> {
        let last = self.poly_no_last_update_ms.load(Ordering::Acquire);
        if last == 0 {
            None
        } else {
            Some(now_ms.saturating_sub(last))
        }
    }

    #[inline(always)]
    pub fn poly_yes_update_source(&self) -> u8 {
        self.poly_yes_last_source.load(Ordering::Acquire)
    }

    #[inline(always)]
    pub fn poly_no_update_source(&self) -> u8 {
        self.poly_no_last_source.load(Ordering::Acquire)
    }

    #[inline(always)]
    pub fn check_arbs(&self, threshold_cents: PriceCents) -> u8 {
        use wide::{i16x8, CmpLt};

        let (k_yes, k_no, _, _) = self.kalshi.load();
        let (p_yes, p_no, _, _) = self.poly.load();

        if k_yes == NO_PRICE || k_no == NO_PRICE || p_yes == NO_PRICE || p_no == NO_PRICE {
            return 0;
        }

        let poly_fee_bps = self.pair().map(|p| poly_fee_bps_for_pair(&p)).unwrap_or(0);
        let p_yes_fee = poly_fee_cents(p_yes, poly_fee_bps);
        let p_no_fee = poly_fee_cents(p_no, poly_fee_bps);

        let k_yes_fee = KALSHI_FEE_TABLE[k_yes as usize];
        let k_no_fee = KALSHI_FEE_TABLE[k_no as usize];

        let costs = i16x8::new([
            (p_yes + p_yes_fee + k_no + k_no_fee) as i16,
            (k_yes + k_yes_fee + p_no + p_no_fee) as i16,
            (p_yes + p_yes_fee + p_no + p_no_fee) as i16,
            (k_yes + k_yes_fee + k_no + k_no_fee) as i16,
            i16::MAX,
            i16::MAX,
            i16::MAX,
            i16::MAX,
        ]);

        let cmp = costs.cmp_lt(i16x8::splat(threshold_cents as i16));
        let arr = cmp.to_array();

        let mut mask = 0u8;
        if arr[0] != 0 {
            mask |= 1;
        }
        if arr[1] != 0 {
            mask |= 2;
        }
        if arr[2] != 0 {
            mask |= 4;
        }
        if arr[3] != 0 {
            mask |= 8;
        }
        mask
    }
}

/// Precomputed Kalshi trading fee lookup table (101 entries for prices 0-100 cents).
/// Fee formula: ceil(0.07 × P × (1-P)) in cents, where P is price in cents.
static KALSHI_FEE_TABLE: [u16; 101] = {
    let mut table = [0u16; 101];
    let mut p = 1u32;
    while p < 100 {
        // fee = ceil(7 × p × (100-p) / 10000)
        let numerator = 7 * p * (100 - p) + 9999;
        table[p as usize] = (numerator / 10000) as u16;
        p += 1;
    }
    table
};

/// Calculate Kalshi trading fee in cents for a single contract at the given price.
/// For typical prices (10-90 cents), fees are usually 1-2 cents per contract.
#[inline(always)]
pub fn kalshi_fee_cents(price_cents: PriceCents) -> PriceCents {
    if price_cents > 100 {
        return 0;
    }
    KALSHI_FEE_TABLE[price_cents as usize]
}

/// Calculate Polymarket taker fee in cents for a single contract at the given price.
/// Fee is `price * fee_bps / 10_000` rounded up to the nearest cent.
#[inline(always)]
pub fn poly_fee_cents(price_cents: PriceCents, fee_bps: u16) -> PriceCents {
    if price_cents == 0 || fee_bps == 0 {
        return 0;
    }
    let numer = (price_cents as u32).saturating_mul(fee_bps as u32);
    // Ceil division by 10_000
    let fee = (numer + 9_999) / 10_000;
    fee.min(u16::MAX as u32) as PriceCents
}

/// Convert f64 price (0.01-0.99) to PriceCents (1-99)
#[inline(always)]
pub fn price_to_cents(price: f64) -> PriceCents {
    ((price * 100.0).round() as PriceCents).clamp(0, 99)
}

/// Current Unix time in milliseconds.
#[inline(always)]
pub fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Convert PriceCents back to f64
#[inline(always)]
pub fn cents_to_price(cents: PriceCents) -> f64 {
    cents as f64 / 100.0
}

/// Parse price from string "0.XX" format (Polymarket)
/// Returns 0 if parsing fails
#[inline(always)]
pub fn parse_price(s: &str) -> PriceCents {
    let bytes = s.as_bytes();
    // Handle "0.XX" format (4 chars)
    if bytes.len() == 4 && bytes[0] == b'0' && bytes[1] == b'.' {
        let d1 = bytes[2].wrapping_sub(b'0');
        let d2 = bytes[3].wrapping_sub(b'0');
        if d1 < 10 && d2 < 10 {
            return (d1 as u16 * 10 + d2 as u16) as PriceCents;
        }
    }
    // Handle "0.X" format (3 chars) for prices like 0.5
    if bytes.len() == 3 && bytes[0] == b'0' && bytes[1] == b'.' {
        let d = bytes[2].wrapping_sub(b'0');
        if d < 10 {
            return (d as u16 * 10) as PriceCents;
        }
    }
    // Fallback to standard parse
    s.parse::<f64>().map(|p| price_to_cents(p)).unwrap_or(0)
}

/// Arbitrage opportunity type, determining the execution strategy
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArbType {
    /// Cross-platform: Buy Polymarket YES + Buy Kalshi NO
    PolyYesKalshiNo,
    /// Cross-platform: Buy Kalshi YES + Buy Polymarket NO
    KalshiYesPolyNo,
    /// Same-platform: Buy Polymarket YES + Buy Polymarket NO
    PolyOnly,
    /// Same-platform: Buy Kalshi YES + Buy Kalshi NO
    KalshiOnly,
}

/// High-priority execution request for an arbitrage opportunity
#[derive(Debug, Clone, Copy)]
pub struct FastExecutionRequest {
    /// Market identifier (index into GlobalState.markets array)
    pub market_id: u16,
    /// YES outcome ask price in cents
    pub yes_price: PriceCents,
    /// NO outcome ask price in cents
    pub no_price: PriceCents,
    /// YES outcome available size in cents
    pub yes_size: SizeCents,
    /// NO outcome available size in cents
    pub no_size: SizeCents,
    /// Arbitrage type (determines execution strategy)
    pub arb_type: ArbType,
    /// Polymarket taker fee in basis points (per-market)
    pub poly_fee_bps: u16,
    /// Detection timestamp in nanoseconds since local NanoClock start
    pub detected_ns: u64,
    /// Detection timestamp in wall-clock milliseconds since Unix epoch
    pub detected_at_ms: u64,
}

impl FastExecutionRequest {
    #[inline(always)]
    pub fn profit_cents(&self) -> i16 {
        100 - (self.yes_price as i16 + self.no_price as i16 + self.estimated_fee_cents() as i16)
    }

    #[inline(always)]
    pub fn estimated_fee_cents(&self) -> PriceCents {
        let poly_yes_fee = poly_fee_cents(self.yes_price, self.poly_fee_bps);
        let poly_no_fee = poly_fee_cents(self.no_price, self.poly_fee_bps);
        match self.arb_type {
            // Cross-platform: fee on the Kalshi side only
            ArbType::PolyYesKalshiNo => kalshi_fee_cents(self.no_price) + poly_yes_fee,
            ArbType::KalshiYesPolyNo => kalshi_fee_cents(self.yes_price) + poly_no_fee,
            // Poly-only: fees on both legs
            ArbType::PolyOnly => poly_yes_fee + poly_no_fee,
            // Kalshi-only: fees on both sides
            ArbType::KalshiOnly => {
                kalshi_fee_cents(self.yes_price) + kalshi_fee_cents(self.no_price)
            }
        }
    }
}

/// Global market state manager for all tracked markets across both platforms
pub struct GlobalState {
    /// Market states indexed by market_id for O(1) access
    pub markets: Vec<AtomicMarketState>,

    /// Next available market identifier (monotonically increasing)
    next_market_id: u16,

    /// O(1) lookup map: pre-hashed Kalshi ticker → market_id
    pub kalshi_to_id: RwLock<FxHashMap<u64, u16>>,

    /// O(1) lookup map: pre-hashed Polymarket YES token → market_id
    pub poly_yes_to_id: RwLock<FxHashMap<u64, u16>>,

    /// O(1) lookup map: pre-hashed Polymarket NO token → market_id
    pub poly_no_to_id: RwLock<FxHashMap<u64, u16>>,
    /// One hot-swap router per 15m crypto market (slot assigned at startup).
    pub coin_routers: Vec<Arc<BtcRouter>>,
}

impl GlobalState {
    pub fn new() -> Self {
        // Allocate market slots
        let markets: Vec<AtomicMarketState> =
            (0..MAX_MARKETS).map(|_| AtomicMarketState::new()).collect();

        Self {
            markets,
            next_market_id: 0,
            kalshi_to_id: RwLock::new(FxHashMap::default()),
            poly_yes_to_id: RwLock::new(FxHashMap::default()),
            poly_no_to_id: RwLock::new(FxHashMap::default()),
            coin_routers: (0..MAX_COIN_ROUTERS)
                .map(|_| Arc::new(BtcRouter::new()))
                .collect(),
        }
    }

    /// Add a market pair, returns market_id
    pub fn add_pair(&mut self, pair: MarketPair) -> Option<u16> {
        if self.next_market_id as usize >= MAX_MARKETS {
            return None;
        }

        let market_id = self.next_market_id;
        self.next_market_id += 1;

        // Pre-compute hashes
        let kalshi_hash = fxhash_str(&pair.kalshi_market_ticker);
        let poly_yes_hash = fxhash_str(&pair.poly_yes_token);
        let poly_no_hash = fxhash_str(&pair.poly_no_token);

        // Update lookup maps
        {
            let mut map = self.kalshi_to_id.write().unwrap();
            map.insert(kalshi_hash, market_id);
        }
        {
            let mut map = self.poly_yes_to_id.write().unwrap();
            map.insert(poly_yes_hash, market_id);
        }
        {
            let mut map = self.poly_no_to_id.write().unwrap();
            map.insert(poly_no_hash, market_id);
        }

        // Store pair
        self.markets[market_id as usize].set_pair(Arc::new(pair));

        Some(market_id)
    }

    /// Get market_id by Kalshi ticker hash
    #[inline(always)]
    pub fn id_by_kalshi_hash(&self, hash: u64) -> Option<u16> {
        if let Some(id) = self.kalshi_to_id.read().unwrap().get(&hash).copied() {
            return Some(id);
        }
        self.coin_routers.iter().find_map(|r| r.match_kalshi(hash))
    }

    #[inline(always)]
    pub fn lookup_poly_side(&self, hash: u64) -> Option<(u16, bool)> {
        if let Some(&id) = self.poly_yes_to_id.read().unwrap().get(&hash) {
            return Some((id, true));
        }
        if let Some(&id) = self.poly_no_to_id.read().unwrap().get(&hash) {
            return Some((id, false));
        }
        for router in &self.coin_routers {
            if let Some(id) = router.match_poly_yes(hash) {
                return Some((id, true));
            }
            if let Some(id) = router.match_poly_no(hash) {
                return Some((id, false));
            }
        }
        None
    }

    /// Get market by ID
    #[inline(always)]
    pub fn get_by_id(&self, id: u16) -> Option<&AtomicMarketState> {
        if (id as usize) < self.markets.len() {
            Some(&self.markets[id as usize])
        } else {
            None
        }
    }

    pub fn market_count(&self) -> usize {
        self.next_market_id as usize
    }

    /// Reserve an empty market slot (no pair, no lookup-map entries) for a coin
    /// whose 15m window isn't listed yet — e.g. a fresh start in the ~2-min
    /// boundary dead zone. The hot-swap task populates it once the window lists;
    /// routing for the coin goes through `coin_routers`, not the static maps, so
    /// an empty slot is inert until populated.
    pub fn reserve_coin_slot(&mut self) -> Option<u16> {
        if self.next_market_id as usize >= MAX_MARKETS {
            return None;
        }
        let id = self.next_market_id;
        self.next_market_id += 1;
        Some(id)
    }

    pub fn rebuild_indexes(&self) {
        let mut kalshi = self.kalshi_to_id.write().unwrap();
        let mut poly_yes = self.poly_yes_to_id.write().unwrap();
        let mut poly_no = self.poly_no_to_id.write().unwrap();

        kalshi.clear();
        poly_yes.clear();
        poly_no.clear();

        for (idx, market) in self.markets.iter().take(self.market_count()).enumerate() {
            if let Some(pair) = market.pair() {
                kalshi.insert(fxhash_str(&pair.kalshi_market_ticker), idx as u16);
                poly_yes.insert(fxhash_str(&pair.poly_yes_token), idx as u16);
                poly_no.insert(fxhash_str(&pair.poly_no_token), idx as u16);
            }
        }
    }
}

impl Default for GlobalState {
    fn default() -> Self {
        Self::new()
    }
}

/// Fast string hashing function using FxHash for O(1) lookups
#[inline(always)]
pub fn fxhash_str(s: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = rustc_hash::FxHasher::default();
    s.hash(&mut hasher);
    hasher.finish()
}

// =============================================================================
// TESTS
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    // =========================================================================
    // Pack/Unpack Tests - Verify bit manipulation correctness
    // =========================================================================

    #[test]
    fn test_pack_unpack_roundtrip() {
        // Test various values pack and unpack correctly
        let test_cases = vec![
            (50, 50, 1000, 1000),       // Common mid-price
            (1, 99, 100, 100),          // Edge prices
            (99, 1, 65535, 65535),      // Max sizes
            (0, 0, 0, 0),               // All zeros
            (NO_PRICE, NO_PRICE, 0, 0), // No prices
        ];

        for (yes_ask, no_ask, yes_size, no_size) in test_cases {
            let packed = pack_orderbook(yes_ask, no_ask, yes_size, no_size);
            let (y, n, ys, ns) = unpack_orderbook(packed);
            assert_eq!(
                (y, n, ys, ns),
                (yes_ask, no_ask, yes_size, no_size),
                "Roundtrip failed for ({}, {}, {}, {})",
                yes_ask,
                no_ask,
                yes_size,
                no_size
            );
        }
    }

    #[test]
    fn test_pack_bit_layout() {
        // Verify the exact bit layout: [yes_ask:16][no_ask:16][yes_size:16][no_size:16]
        let packed = pack_orderbook(0xABCD, 0x1234, 0x5678, 0x9ABC);

        assert_eq!(
            (packed >> 48) & 0xFFFF,
            0xABCD,
            "yes_ask should be in bits 48-63"
        );
        assert_eq!(
            (packed >> 32) & 0xFFFF,
            0x1234,
            "no_ask should be in bits 32-47"
        );
        assert_eq!(
            (packed >> 16) & 0xFFFF,
            0x5678,
            "yes_size should be in bits 16-31"
        );
        assert_eq!(packed & 0xFFFF, 0x9ABC, "no_size should be in bits 0-15");
    }

    // =========================================================================
    // AtomicOrderbook Tests
    // =========================================================================

    #[test]
    fn test_atomic_orderbook_store_load() {
        let book = AtomicOrderbook::new();

        // Initially all zeros
        let (y, n, ys, ns) = book.load();
        assert_eq!((y, n, ys, ns), (0, 0, 0, 0));

        // Store and load
        book.store(45, 55, 500, 600);
        let (y, n, ys, ns) = book.load();
        assert_eq!((y, n, ys, ns), (45, 55, 500, 600));
    }

    #[test]
    fn test_atomic_orderbook_update_yes() {
        let book = AtomicOrderbook::new();

        // Set initial state
        book.store(40, 60, 100, 200);

        // Update only YES side
        book.update_yes(42, 150);

        let (y, n, ys, ns) = book.load();
        assert_eq!(y, 42, "YES ask should be updated");
        assert_eq!(ys, 150, "YES size should be updated");
        assert_eq!(n, 60, "NO ask should be unchanged");
        assert_eq!(ns, 200, "NO size should be unchanged");
    }

    #[test]
    fn test_atomic_orderbook_update_no() {
        let book = AtomicOrderbook::new();

        // Set initial state
        book.store(40, 60, 100, 200);

        // Update only NO side
        book.update_no(58, 250);

        let (y, n, ys, ns) = book.load();
        assert_eq!(y, 40, "YES ask should be unchanged");
        assert_eq!(ys, 100, "YES size should be unchanged");
        assert_eq!(n, 58, "NO ask should be updated");
        assert_eq!(ns, 250, "NO size should be updated");
    }

    #[test]
    fn test_atomic_orderbook_concurrent_updates() {
        // Verify correctness under concurrent access
        let book = Arc::new(AtomicOrderbook::new());
        book.store(50, 50, 1000, 1000);

        let handles: Vec<_> = (0..4)
            .map(|i| {
                let book = book.clone();
                thread::spawn(move || {
                    for _ in 0..1000 {
                        if i % 2 == 0 {
                            book.update_yes(45 + (i as u16), 500);
                        } else {
                            book.update_no(55 + (i as u16), 500);
                        }
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }

        // State should be consistent (not corrupted)
        let (y, n, ys, ns) = book.load();
        assert!(y > 0 && y < 100, "YES ask should be valid");
        assert!(n > 0 && n < 100, "NO ask should be valid");
        assert_eq!(ys, 500, "YES size should be consistent");
        assert_eq!(ns, 500, "NO size should be consistent");
    }

    // =========================================================================
    // kalshi_fee_cents Tests - Integer fee calculation
    // =========================================================================

    #[test]
    fn test_kalshi_fee_cents_formula() {
        // fee = ceil(7 × P × (100-P) / 10000) cents

        // At 50 cents: ceil(7 * 50 * 50 / 10000) = ceil(1.75) = 2
        assert_eq!(kalshi_fee_cents(50), 2);

        // At 10 cents: ceil(7 * 10 * 90 / 10000) = ceil(0.63) = 1
        assert_eq!(kalshi_fee_cents(10), 1);

        // At 90 cents: ceil(7 * 90 * 10 / 10000) = ceil(0.63) = 1
        assert_eq!(kalshi_fee_cents(90), 1);

        // At 1 cent: ceil(7 * 1 * 99 / 10000) = ceil(0.0693) = 1
        assert_eq!(kalshi_fee_cents(1), 1);

        // At 99 cents: ceil(7 * 99 * 1 / 10000) = ceil(0.0693) = 1
        assert_eq!(kalshi_fee_cents(99), 1);
    }

    #[test]
    fn test_kalshi_fee_cents_edge_cases() {
        // 0 and 100 should have no fee
        assert_eq!(kalshi_fee_cents(0), 0);
        assert_eq!(kalshi_fee_cents(100), 0);

        // Values > 100 should also return 0
        assert_eq!(kalshi_fee_cents(150), 0);
    }

    #[test]
    fn test_kalshi_fee_cents_matches_float_formula() {
        // Verify integer formula matches float formula for all valid prices
        for price_cents in 1..100u16 {
            let p = price_cents as f64 / 100.0;
            let float_fee = (0.07 * p * (1.0 - p) * 100.0).ceil() as u16;
            let int_fee = kalshi_fee_cents(price_cents);

            // Allow 1 cent difference due to rounding differences
            assert!(
                (int_fee as i16 - float_fee as i16).abs() <= 1,
                "Fee mismatch at {}¢: int={}, float={}",
                price_cents,
                int_fee,
                float_fee
            );
        }
    }

    // =========================================================================
    // Price Conversion Tests
    // =========================================================================

    #[test]
    fn test_price_to_cents() {
        assert_eq!(price_to_cents(0.50), 50);
        assert_eq!(price_to_cents(0.01), 1);
        assert_eq!(price_to_cents(0.99), 99);
        assert_eq!(price_to_cents(0.0), 0);
        assert_eq!(price_to_cents(1.0), 99); // Clamped to 99
        assert_eq!(price_to_cents(0.505), 51); // Rounded
        assert_eq!(price_to_cents(0.504), 50); // Rounded
    }

    #[test]
    fn test_cents_to_price() {
        assert!((cents_to_price(50) - 0.50).abs() < 0.001);
        assert!((cents_to_price(1) - 0.01).abs() < 0.001);
        assert!((cents_to_price(99) - 0.99).abs() < 0.001);
        assert!((cents_to_price(0) - 0.0).abs() < 0.001);
    }

    #[test]
    fn test_parse_price() {
        // Standard "0.XX" format
        assert_eq!(parse_price("0.50"), 50);
        assert_eq!(parse_price("0.01"), 1);
        assert_eq!(parse_price("0.99"), 99);

        // "0.X" format
        assert_eq!(parse_price("0.5"), 50);

        // Fallback parsing
        assert_eq!(parse_price("0.505"), 51);

        // Invalid input
        assert_eq!(parse_price("invalid"), 0);
        assert_eq!(parse_price(""), 0);
    }

    // =========================================================================
    // check_arbs Tests
    // =========================================================================

    fn make_market_state(
        kalshi_yes: PriceCents,
        kalshi_no: PriceCents,
        poly_yes: PriceCents,
        poly_no: PriceCents,
    ) -> AtomicMarketState {
        let state = AtomicMarketState::new();
        state.kalshi.store(kalshi_yes, kalshi_no, 1000, 1000);
        state.poly.store(poly_yes, poly_no, 1000, 1000);
        state
    }

    #[test]
    fn test_check_arbs_poly_yes_kalshi_no() {
        // Poly YES 40¢ + Kalshi NO 50¢ = 90¢ raw
        // Kalshi fee on 50¢ = 2¢
        // Effective = 92¢ → ARB (< 100¢ threshold)
        let state = make_market_state(55, 50, 40, 65);

        // threshold_cents is in cents, so 100 = $1.00
        let mask = state.check_arbs(100);

        assert!(
            mask & 1 != 0,
            "Should detect Poly YES + Kalshi NO arb (bit 0)"
        );
    }

    #[test]
    fn test_check_arbs_kalshi_yes_poly_no() {
        // Kalshi YES 40¢ + Poly NO 50¢ = 90¢ raw
        // Kalshi fee on 40¢ = 2¢
        // Effective = 92¢ → ARB
        let state = make_market_state(40, 65, 55, 50);

        let mask = state.check_arbs(100);

        assert!(
            mask & 2 != 0,
            "Should detect Kalshi YES + Poly NO arb (bit 1)"
        );
    }

    #[test]
    fn test_check_arbs_poly_only() {
        // Poly YES 48?? + Poly NO 50?? = 98?? ??? ARB (no fees!)
        let state = make_market_state(60, 60, 48, 50);

        let mask = state.check_arbs(100);

        assert!(mask & 4 != 0, "Should detect Poly-only arb (bit 2)");
    }

    #[test]
    fn test_check_arbs_kalshi_only() {
        // Kalshi YES 44¢ + Kalshi NO 44¢ = 88¢ raw
        // Double fee: 2¢ + 2¢ = 4¢
        // Effective = 92¢ → ARB
        let state = make_market_state(44, 44, 60, 60);

        let mask = state.check_arbs(100);

        assert!(mask & 8 != 0, "Should detect Kalshi-only arb (bit 3)");
    }

    #[test]
    fn test_check_arbs_no_arbs() {
        // All prices efficient - no arbs
        // Cross: 55 + 55 + 2 fee = 112 > 100
        // Cross: 52 + 52 + 2 fee = 106 > 100
        // Poly: 52 + 52 = 104 > 100
        // Kalshi: 55 + 55 + 4 fee = 114 > 100
        let state = make_market_state(55, 55, 52, 52);

        let mask = state.check_arbs(100);

        assert_eq!(mask, 0, "Should detect no arbs in efficient market");
    }

    #[test]
    fn test_check_arbs_missing_prices() {
        // Missing price should return no arbs
        let state = make_market_state(50, NO_PRICE, 50, 50);

        let mask = state.check_arbs(100);

        assert_eq!(mask, 0, "Should return 0 when any price is missing");
    }

    #[test]
    fn test_check_arbs_fees_eliminate_marginal() {
        // Poly YES 49¢ + Kalshi NO 50¢ = 99¢ raw
        // Kalshi fee on 50¢ = 2¢
        // Effective = 101¢ → NO ARB (> 100¢ threshold)
        let state = make_market_state(55, 50, 49, 55);

        let mask = state.check_arbs(100);

        // Bit 0 should NOT be set (Poly YES + Kalshi NO = 101¢ > 100¢)
        assert!(mask & 1 == 0, "Fees should eliminate marginal arb");
    }

    #[test]
    fn test_check_arbs_multiple_arbs() {
        // Scenario where multiple arbs exist
        // Kalshi: YES=40, NO=40 (sum=80+4fee=84)
        // Poly: YES=40, NO=40 (sum=80+8fee=88)
        let state = make_market_state(40, 40, 40, 40);

        let mask = state.check_arbs(100);

        // Should detect all 4 combinations
        assert!(mask & 1 != 0, "Should detect Poly YES + Kalshi NO");
        assert!(mask & 2 != 0, "Should detect Kalshi YES + Poly NO");
        assert!(mask & 4 != 0, "Should detect Poly-only");
        assert!(mask & 8 != 0, "Should detect Kalshi-only");
    }

    // =========================================================================
    // GlobalState Tests
    // =========================================================================

    fn make_test_pair(id: &str) -> MarketPair {
        MarketPair {
            pair_id: id.into(),
            league: "epl".into(),
            market_type: MarketType::Moneyline,
            description: format!("Test Market {}", id).into(),
            kalshi_event_ticker: format!("KXEPLGAME-{}", id).into(),
            kalshi_market_ticker: format!("KXEPLGAME-{}-YES", id).into(),
            poly_slug: format!("test-{}", id).into(),
            poly_yes_token: format!("yes_token_{}", id).into(),
            poly_no_token: format!("no_token_{}", id).into(),
            poly_fee_bps: 0,
            line_value: None,
            team_suffix: None,
            kalshi_strike: None,
            poly_strike: None,
            poly_strike_self_referential: false,
        }
    }

    #[test]
    fn test_global_state_add_pair() {
        let mut state = GlobalState::new();

        let pair = make_test_pair("001");
        let kalshi_ticker = pair.kalshi_market_ticker.clone();
        let poly_yes = pair.poly_yes_token.clone();
        let poly_no = pair.poly_no_token.clone();

        let id = state.add_pair(pair).expect("Should add pair");

        assert_eq!(id, 0, "First market should have id 0");
        assert_eq!(state.market_count(), 1);

        // Verify lookups work
        let kalshi_hash = fxhash_str(&kalshi_ticker);
        let poly_yes_hash = fxhash_str(&poly_yes);
        let poly_no_hash = fxhash_str(&poly_no);

        assert!(state
            .kalshi_to_id
            .read()
            .unwrap()
            .contains_key(&kalshi_hash));
        assert!(state
            .poly_yes_to_id
            .read()
            .unwrap()
            .contains_key(&poly_yes_hash));
        assert!(state
            .poly_no_to_id
            .read()
            .unwrap()
            .contains_key(&poly_no_hash));
    }

    #[test]
    fn test_global_state_lookups() {
        let mut state = GlobalState::new();

        let pair = make_test_pair("002");
        let kalshi_ticker = pair.kalshi_market_ticker.clone();

        let id = state.add_pair(pair).unwrap();

        // Test get_by_id
        let market = state.get_by_id(id).expect("Should find by id");
        assert!(market.pair().is_some());

        // Test id lookup
        assert_eq!(
            state.id_by_kalshi_hash(fxhash_str(&kalshi_ticker)),
            Some(id)
        );
    }

    #[test]
    fn test_global_state_multiple_markets() {
        let mut state = GlobalState::new();

        // Add multiple markets
        for i in 0..10 {
            let pair = make_test_pair(&format!("{:03}", i));
            let id = state.add_pair(pair).unwrap();
            assert_eq!(id, i as u16);
        }

        assert_eq!(state.market_count(), 10);

        // All should be findable
        for i in 0..10 {
            let market = state.get_by_id(i as u16);
            assert!(market.is_some(), "Market {} should exist", i);
        }
    }

    #[test]
    fn test_global_state_update_prices() {
        let mut state = GlobalState::new();

        let pair = make_test_pair("003");
        let id = state.add_pair(pair).unwrap();

        // Update Kalshi prices
        let market = state.get_by_id(id).unwrap();
        market.kalshi.store(45, 55, 500, 600);

        // Update Poly prices
        market.poly.store(44, 56, 700, 800);

        // Verify prices
        let (k_yes, k_no, k_yes_sz, k_no_sz) = market.kalshi.load();
        assert_eq!((k_yes, k_no, k_yes_sz, k_no_sz), (45, 55, 500, 600));

        let (p_yes, p_no, p_yes_sz, p_no_sz) = market.poly.load();
        assert_eq!((p_yes, p_no, p_yes_sz, p_no_sz), (44, 56, 700, 800));
    }

    // =========================================================================
    // FastExecutionRequest Tests
    // =========================================================================

    #[test]
    fn test_execution_request_profit_cents_poly_yes_kalshi_no() {
        // Poly YES 40?? + Kalshi NO 50?? = 90??
        // Kalshi fee on 50?? = 2??
        // Profit = 100 - 90 - 2 = 8??
        let req = FastExecutionRequest {
            market_id: 0,
            yes_price: 40,
            no_price: 50,
            yes_size: 1000,
            no_size: 1000,
            arb_type: ArbType::PolyYesKalshiNo,
            poly_fee_bps: 0,
            detected_ns: 0,
            detected_at_ms: 0,
        };

        assert_eq!(req.profit_cents(), 8);
    }

    #[test]
    fn test_execution_request_profit_cents_kalshi_yes_poly_no() {
        // Kalshi YES 40?? + Poly NO 50?? = 90??
        // Kalshi fee on 40?? = 2??
        // Profit = 100 - 90 - 2 = 8??
        let req = FastExecutionRequest {
            market_id: 0,
            yes_price: 40,
            no_price: 50,
            yes_size: 1000,
            no_size: 1000,
            arb_type: ArbType::KalshiYesPolyNo,
            poly_fee_bps: 0,
            detected_ns: 0,
            detected_at_ms: 0,
        };

        assert_eq!(req.profit_cents(), 8);
    }

    #[test]
    fn test_execution_request_profit_cents_poly_only() {
        // Poly YES 40?? + Poly NO 48?? = 88??
        // No fees on Polymarket
        // Profit = 100 - 88 - 0 = 12??
        let req = FastExecutionRequest {
            market_id: 0,
            yes_price: 40,
            no_price: 48,
            yes_size: 1000,
            no_size: 1000,
            arb_type: ArbType::PolyOnly,
            poly_fee_bps: 0,
            detected_ns: 0,
            detected_at_ms: 0,
        };

        assert_eq!(req.profit_cents(), 12);
        assert_eq!(req.estimated_fee_cents(), 0);
    }

    #[test]
    fn test_execution_request_profit_cents_kalshi_only() {
        // Kalshi YES 40?? + Kalshi NO 44?? = 84??
        // Kalshi fee on both: 2?? + 2?? = 4??
        // Profit = 100 - 84 - 4 = 12??
        let req = FastExecutionRequest {
            market_id: 0,
            yes_price: 40,
            no_price: 44,
            yes_size: 1000,
            no_size: 1000,
            arb_type: ArbType::KalshiOnly,
            poly_fee_bps: 0,
            detected_ns: 0,
            detected_at_ms: 0,
        };

        assert_eq!(req.profit_cents(), 12);
        assert_eq!(
            req.estimated_fee_cents(),
            kalshi_fee_cents(40) + kalshi_fee_cents(44)
        );
    }

    #[test]
    fn test_execution_request_negative_profit() {
        // Prices too high - no profit
        let req = FastExecutionRequest {
            market_id: 0,
            yes_price: 52,
            no_price: 52,
            yes_size: 1000,
            no_size: 1000,
            arb_type: ArbType::PolyYesKalshiNo,
            poly_fee_bps: 0,
            detected_ns: 0,
            detected_at_ms: 0,
        };

        assert!(req.profit_cents() < 0, "Should have negative profit");
    }

    #[test]
    fn test_execution_request_estimated_fee() {
        // PolyYesKalshiNo → fee on Kalshi NO
        let req1 = FastExecutionRequest {
            market_id: 0,
            yes_price: 40,
            no_price: 50,
            yes_size: 1000,
            no_size: 1000,
            arb_type: ArbType::PolyYesKalshiNo,
            poly_fee_bps: 0,
            detected_ns: 0,
            detected_at_ms: 0,
        };
        assert_eq!(req1.estimated_fee_cents(), kalshi_fee_cents(50));

        // KalshiYesPolyNo → fee on Kalshi YES
        let req2 = FastExecutionRequest {
            market_id: 0,
            yes_price: 40,
            no_price: 50,
            yes_size: 1000,
            no_size: 1000,
            arb_type: ArbType::KalshiYesPolyNo,
            poly_fee_bps: 0,
            detected_ns: 0,
            detected_at_ms: 0,
        };
        assert_eq!(req2.estimated_fee_cents(), kalshi_fee_cents(40));

        // PolyOnly → no fees
        let req3 = FastExecutionRequest {
            market_id: 0,
            yes_price: 40,
            no_price: 50,
            yes_size: 1000,
            no_size: 1000,
            arb_type: ArbType::PolyOnly,
            poly_fee_bps: 0,
            detected_ns: 0,
            detected_at_ms: 0,
        };
        assert_eq!(req3.estimated_fee_cents(), 0);

        // KalshiOnly → fees on both sides
        let req4 = FastExecutionRequest {
            market_id: 0,
            yes_price: 40,
            no_price: 50,
            yes_size: 1000,
            no_size: 1000,
            arb_type: ArbType::KalshiOnly,
            poly_fee_bps: 0,
            detected_ns: 0,
            detected_at_ms: 0,
        };
        assert_eq!(
            req4.estimated_fee_cents(),
            kalshi_fee_cents(40) + kalshi_fee_cents(50)
        );
    }

    // =========================================================================
    // fxhash_str Tests
    // =========================================================================

    #[test]
    fn test_fxhash_str_consistency() {
        let s = "KXEPLGAME-25DEC27CFCARS-CFC";

        // Same string should always produce same hash
        let h1 = fxhash_str(s);
        let h2 = fxhash_str(s);
        assert_eq!(h1, h2);

        // Different strings should (almost certainly) produce different hashes
        let h3 = fxhash_str("KXEPLGAME-25DEC27CFCARS-ARS");
        assert_ne!(h1, h3);
    }

    // =========================================================================
    // Integration: Full Arb Detection Flow
    // =========================================================================

    #[test]
    fn test_full_arb_flow() {
        // Simulate the full flow: add market, update prices, detect arb
        let mut state = GlobalState::new();

        // 1. Add market during discovery
        let pair = MarketPair {
            pair_id: "test-arb".into(),
            league: "epl".into(),
            market_type: MarketType::Moneyline,
            description: "Chelsea vs Arsenal".into(),
            kalshi_event_ticker: "KXEPLGAME-25DEC27CFCARS".into(),
            kalshi_market_ticker: "KXEPLGAME-25DEC27CFCARS-CFC".into(),
            poly_slug: "chelsea-vs-arsenal".into(),
            poly_yes_token: "yes_token_cfc".into(),
            poly_no_token: "no_token_cfc".into(),
            poly_fee_bps: 0,
            line_value: None,
            team_suffix: Some("CFC".into()),
            kalshi_strike: None,
            poly_strike: None,
            poly_strike_self_referential: false,
        };

        let poly_yes_token = pair.poly_yes_token.clone();
        let kalshi_ticker = pair.kalshi_market_ticker.clone();

        let market_id = state.add_pair(pair).unwrap();

        // 2. Simulate WebSocket updates setting prices
        // Kalshi update
        let kalshi_hash = fxhash_str(&kalshi_ticker);
        if let Some(id) = state.kalshi_to_id.read().unwrap().get(&kalshi_hash) {
            state.markets[*id as usize].kalshi.store(55, 50, 500, 600);
        }

        // Polymarket update
        let poly_hash = fxhash_str(&poly_yes_token);
        if let Some(id) = state.poly_yes_to_id.read().unwrap().get(&poly_hash) {
            state.markets[*id as usize].poly.store(40, 65, 700, 800);
        }

        // 3. Check for arbs (threshold = 100 cents = $1.00)
        let market = state.get_by_id(market_id).unwrap();
        let arb_mask = market.check_arbs(100);

        // 4. Verify arb detected
        assert!(arb_mask & 1 != 0, "Should detect Poly YES + Kalshi NO arb");

        // 5. Build execution request
        let (p_yes, _, p_yes_sz, _) = market.poly.load();
        let (_, k_no, _, k_no_sz) = market.kalshi.load();

        let req = FastExecutionRequest {
            market_id,
            yes_price: p_yes,
            no_price: k_no,
            yes_size: p_yes_sz,
            no_size: k_no_sz,
            arb_type: ArbType::PolyYesKalshiNo,
            poly_fee_bps: 0,
            detected_ns: 0,
            detected_at_ms: 0,
        };

        assert!(req.profit_cents() > 0, "Should have positive profit");
    }

    #[test]
    fn test_price_update_race_condition() {
        // Simulate concurrent price updates from different WebSocket feeds
        let state = Arc::new(GlobalState::default());

        // Pre-populate with a market
        let market = &state.markets[0];
        market.kalshi.store(50, 50, 1000, 1000);
        market.poly.store(50, 50, 1000, 1000);

        let handles: Vec<_> = (0..4)
            .map(|i| {
                let state = state.clone();
                thread::spawn(move || {
                    for j in 0..1000 {
                        let market = &state.markets[0];
                        if i % 2 == 0 {
                            // Simulate Kalshi updates
                            market
                                .kalshi
                                .update_yes(40 + ((j % 10) as u16), 500 + j as u16);
                        } else {
                            // Simulate Poly updates
                            market
                                .poly
                                .update_no(50 + ((j % 10) as u16), 600 + j as u16);
                        }

                        // Check arbs (should never panic) - threshold = 100 cents
                        let _ = market.check_arbs(100);
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }

        // Final state should be valid
        let market = &state.markets[0];
        let (k_yes, k_no, _, _) = market.kalshi.load();
        let (p_yes, p_no, _, _) = market.poly.load();

        assert!(k_yes > 0 && k_yes < 100);
        assert!(k_no > 0 && k_no < 100);
        assert!(p_yes > 0 && p_yes < 100);
        assert!(p_no > 0 && p_no < 100);
    }
}

// === Kalshi API Types ===

#[derive(Debug, Deserialize)]
pub struct KalshiEventsResponse {
    pub events: Vec<KalshiEvent>,
    #[serde(default, alias = "cursor", alias = "nextCursor")]
    pub next_cursor: Option<String>,
}

impl KalshiEventsResponse {
    pub fn next_cursor(&self) -> Option<&str> {
        self.next_cursor.as_deref()
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct KalshiEvent {
    pub event_ticker: String,
    pub title: String,
    #[serde(
        default,
        alias = "event_start_time",
        alias = "eventStartTime",
        alias = "start_time",
        alias = "startTime"
    )]
    pub event_start_time: Option<serde_json::Value>,
    #[serde(
        default,
        alias = "event_start_time_ts",
        alias = "eventStartTimeTs",
        alias = "start_time_ts",
        alias = "startTimeTs"
    )]
    pub event_start_time_ts: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct KalshiMarketsResponse {
    pub markets: Vec<KalshiMarket>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct KalshiMarket {
    pub ticker: String,
    pub title: String,
    #[serde(default)]
    pub floor_strike: Option<f64>,
}

// === Discovery Result ===

#[derive(Debug, Default)]
pub struct DiscoveryResult {
    pub pairs: Vec<MarketPair>,
    pub kalshi_events_found: usize,
    pub poly_matches: usize,
    pub errors: Vec<String>,
}
