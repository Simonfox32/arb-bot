//! Preflight analytics for trade attempt data collection.
//!
//! Collects orderbook state and trade outcomes to identify patterns
//! that predict fill success.

use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Write};
use std::path::Path;
use std::sync::Mutex;
use tracing::info;

const CACHE_FILE: &str = ".preflight_analytics.json";
const MAX_RECORDS: usize = 10000; // Keep last 10k attempts

/// Preflight orderbook snapshot for a single side (YES or NO)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderbookSnapshot {
    /// Best price (cents, 1-99)
    pub best_price: u16,
    /// Size available at best price
    pub size_at_best: u16,
    /// Total size within 5¢ of best
    pub depth_5c: u32,
    /// Total size within 10¢ of best
    pub depth_10c: u32,
    /// Number of price levels in book
    pub num_levels: u16,
    /// Spread (ask - bid) in cents, 0 if bid unknown
    pub spread: u16,
}

impl Default for OrderbookSnapshot {
    fn default() -> Self {
        Self {
            best_price: 0,
            size_at_best: 0,
            depth_5c: 0,
            depth_10c: 0,
            num_levels: 0,
            spread: 0,
        }
    }
}

/// Complete preflight data for a trade attempt
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreflightRecord {
    /// Unix timestamp (seconds)
    pub timestamp: u64,
    /// Market description
    pub market: String,
    /// Market tag (e.g., "NBA", "NHL", "UCL")
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub market_tag: Option<String>,
    /// Arb type: "PolyYesKalshiNo" or "KalshiYesPolyNo"
    pub arb_type: String,
    /// Contracts requested
    pub qty_requested: i64,

    /// Optional analytics epoch marker (hardcoded).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub analytics_epoch: Option<String>,

    // === Polymarket State ===
    pub poly_ask: OrderbookSnapshot,
    pub poly_bid: OrderbookSnapshot,

    // === Kalshi State ===
    pub kalshi_ask: OrderbookSnapshot,
    pub kalshi_bid: OrderbookSnapshot,

    // === Calculated Metrics ===
    /// Expected profit per contract (cents)
    pub expected_profit: i16,
    /// Poly price used for order
    pub poly_exec_price: u16,
    /// Kalshi price used for order
    pub kalshi_exec_price: u16,

    // === Timing Metrics ===
    /// Max age of WS data used for execution (milliseconds)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ws_age_ms: Option<u32>,
    /// Minutes until event starts (negative = in progress), None if unknown
    #[serde(default)]
    pub minutes_to_event: Option<i32>,
    /// Estimated time left in game (seconds), None if pre-game or unknown
    #[serde(default)]
    pub game_time_remaining_secs: Option<i32>,
    /// Hour of day (0-23) in local time
    #[serde(default)]
    pub hour_of_day: u8,

    // === Price Movement ===
    /// Poly ask price 1 second ago (for velocity calculation)
    #[serde(default)]
    pub poly_price_1s_ago: Option<u16>,
    /// Kalshi bid price 1 second ago
    #[serde(default)]
    pub kalshi_price_1s_ago: Option<u16>,
    /// Price direction: positive = arb growing, negative = arb shrinking
    #[serde(default)]
    pub price_velocity: i16,

    // === Relative Sizing ===
    /// qty_requested / poly_ask.size_at_best (how much of available liquidity we're taking)
    #[serde(default)]
    pub qty_to_poly_size_ratio: f32,
    /// qty_requested / kalshi_bid.size_at_best
    #[serde(default)]
    pub qty_to_kalshi_size_ratio: f32,

    // === Outcome (filled after execution) ===
    /// Poly contracts filled
    pub poly_filled: i64,
    /// Poly contracts filled (exact, fractional)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poly_filled_exact: Option<f64>,
    /// Kalshi contracts filled
    pub kalshi_filled: i64,
    /// Kalshi contracts filled (exact, fractional)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kalshi_filled_exact: Option<f64>,
    /// Did both legs fill completely?
    pub full_fill: bool,
    /// Actual profit realized (cents), None if not hedged
    pub actual_profit: Option<i64>,
    /// Outcome category
    pub outcome: TradeOutcome,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum TradeOutcome {
    /// Both legs filled completely
    FullFill,
    /// Poly filled, Kalshi partially filled
    PartialKalshi,
    /// Poly filled, Kalshi failed (needed adaptive)
    KalshiFailed,
    /// Poly partially filled
    PartialPoly,
    /// Poly failed to fill
    PolyFailed,
    /// Order execution failed (error during API call)
    #[serde(alias = "Unknown")]
    OrderFailed,
}

impl Default for TradeOutcome {
    fn default() -> Self {
        Self::OrderFailed
    }
}

/// Analytics collector - stores preflight data for analysis
pub struct PreflightAnalytics {
    records: Mutex<VecDeque<PreflightRecord>>,
    dirty: Mutex<bool>,
}

impl PreflightAnalytics {
    pub fn new() -> Self {
        Self {
            records: Mutex::new(VecDeque::with_capacity(MAX_RECORDS)),
            dirty: Mutex::new(false),
        }
    }

    /// Load existing data from disk
    pub fn load() -> Self {
        let analytics = Self::new();

        if Path::new(CACHE_FILE).exists() {
            match File::open(CACHE_FILE) {
                Ok(file) => {
                    let reader = BufReader::new(file);
                    match serde_json::from_reader::<_, Vec<PreflightRecord>>(reader) {
                        Ok(loaded) => {
                            let mut records = analytics.records.lock().unwrap();
                            for record in loaded {
                                if records.len() >= MAX_RECORDS {
                                    records.pop_front();
                                }
                                records.push_back(record);
                            }
                            info!("[ANALYTICS] Loaded {} preflight records from cache", records.len());
                        }
                        Err(e) => {
                            tracing::warn!("[ANALYTICS] Failed to parse cache: {}", e);
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!("[ANALYTICS] Failed to open cache: {}", e);
                }
            }
        }

        analytics
    }

    /// Record a new trade attempt
    pub fn record(&self, record: PreflightRecord) {
        let mut records = self.records.lock().unwrap();
        if records.len() >= MAX_RECORDS {
            records.pop_front();
        }
        records.push_back(record);
        drop(records);

        *self.dirty.lock().unwrap() = true;
    }

    /// Save to disk (call periodically or on shutdown)
    pub fn save(&self) {
        let dirty = *self.dirty.lock().unwrap();
        if !dirty {
            return;
        }

        let records = self.records.lock().unwrap();
        match OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(CACHE_FILE)
        {
            Ok(file) => {
                let mut writer = BufWriter::new(file);
                let vec: Vec<_> = records.iter().cloned().collect();
                if let Err(e) = serde_json::to_writer_pretty(&mut writer, &vec) {
                    tracing::warn!("[ANALYTICS] Failed to write cache: {}", e);
                } else if let Err(e) = writer.flush() {
                    tracing::warn!("[ANALYTICS] Failed to flush cache: {}", e);
                } else {
                    drop(records);
                    *self.dirty.lock().unwrap() = false;
                    info!("[ANALYTICS] Saved preflight analytics to disk");
                }
            }
            Err(e) => {
                tracing::warn!("[ANALYTICS] Failed to create cache file: {}", e);
            }
        }
    }

    /// Snapshot most recent records (newest-first), limited by `limit`.
    pub fn snapshot_recent(&self, limit: usize) -> Vec<PreflightRecord> {
        let records = self.records.lock().unwrap();
        records
            .iter()
            .rev()
            .take(limit.max(1))
            .cloned()
            .collect()
    }


    /// Get the fill rate for a specific market (by description substring match).
    /// Returns (fill_rate, sample_count) or None if no data.
    /// Only considers recent records (last `window` entries).
    pub fn market_fill_rate(&self, market_desc: &str, window: usize) -> Option<(f64, usize)> {
        let records = self.records.lock().unwrap();
        let mut total = 0usize;
        let mut fills = 0usize;

        for r in records.iter().rev().take(window) {
            if r.market.contains(market_desc) || market_desc.contains(&r.market) {
                total += 1;
                if r.full_fill {
                    fills += 1;
                }
            }
        }

        if total >= 3 {
            Some((fills as f64 / total as f64, total))
        } else {
            None // Not enough data
        }
    }

    /// Get the fill rate for a market tag (league). Returns (fill_rate, sample_count) or None.
    pub fn league_fill_rate(&self, league_tag: &str, window: usize) -> Option<(f64, usize)> {
        let records = self.records.lock().unwrap();
        let mut total = 0usize;
        let mut fills = 0usize;

        let tag_upper = league_tag.to_uppercase();
        for r in records.iter().rev().take(window) {
            let matches = r.market_tag.as_ref()
                .map(|t| t.to_uppercase() == tag_upper)
                .unwrap_or(false);
            if matches {
                total += 1;
                if r.full_fill {
                    fills += 1;
                }
            }
        }

        if total >= 5 {
            Some((fills as f64 / total as f64, total))
        } else {
            None
        }
    }

    /// Generate summary statistics
    pub fn summary(&self) -> AnalyticsSummary {
        let records = self.records.lock().unwrap();

        let total = records.len();
        let mut full_fills = 0;
        let mut kalshi_failed = 0;
        let mut poly_failed = 0;
        let mut partial = 0;

        // For correlation analysis
        let mut full_fill_records: Vec<&PreflightRecord> = Vec::new();
        let mut poly_failed_records: Vec<&PreflightRecord> = Vec::new();

        for r in records.iter() {
            let poly = r.poly_filled;
            let kalshi = r.kalshi_filled;
            let full_fill = poly > 0 && kalshi > 0 && (poly - kalshi).abs() <= 1;

            if full_fill {
                full_fills += 1;
                full_fill_records.push(r);
            } else if poly > 0 && kalshi > 0 {
                partial += 1;
            } else if poly > 0 && kalshi == 0 {
                kalshi_failed += 1;
            } else {
                poly_failed += 1;
                poly_failed_records.push(r);
            }
        }

        // Calculate averages for successful vs failed trades
        let avg_success = Self::calc_averages(&full_fill_records);
        let avg_failed = Self::calc_averages(&poly_failed_records);

        AnalyticsSummary {
            total_records: total,
            full_fills,
            kalshi_failed,
            poly_failed,
            partial_fills: partial,
            fill_rate: if total > 0 { full_fills as f64 / total as f64 } else { 0.0 },
            avg_successful: avg_success,
            avg_failed: avg_failed,
        }
    }

    fn calc_averages(records: &[&PreflightRecord]) -> AverageMetrics {
        if records.is_empty() {
            return AverageMetrics::default();
        }

        let n = records.len() as f64;
        let mut ws_age_total = 0.0;
        let mut ws_age_count = 0.0;
        let mut metrics = AverageMetrics::default();

        for r in records {
            metrics.poly_size_at_best += r.poly_ask.size_at_best as f64;
            metrics.poly_depth_5c += r.poly_ask.depth_5c as f64;
            metrics.poly_depth_10c += r.poly_ask.depth_10c as f64;
            metrics.poly_num_levels += r.poly_ask.num_levels as f64;
            metrics.poly_spread += r.poly_ask.spread as f64;

            metrics.kalshi_size_at_best += r.kalshi_bid.size_at_best as f64;
            metrics.kalshi_depth_5c += r.kalshi_bid.depth_5c as f64;
            metrics.kalshi_depth_10c += r.kalshi_bid.depth_10c as f64;
            metrics.kalshi_num_levels += r.kalshi_bid.num_levels as f64;
            metrics.kalshi_spread += r.kalshi_bid.spread as f64;

            metrics.expected_profit += r.expected_profit as f64;
            metrics.qty_requested += r.qty_requested as f64;

            // New metrics
            if let Some(ws_age) = r.ws_age_ms {
                if ws_age > 0 {
                    ws_age_total += ws_age as f64;
                    ws_age_count += 1.0;
                }
            }
            metrics.hour_of_day += r.hour_of_day as f64;
            metrics.price_velocity += r.price_velocity as f64;
            metrics.qty_to_poly_size_ratio += r.qty_to_poly_size_ratio as f64;
            metrics.qty_to_kalshi_size_ratio += r.qty_to_kalshi_size_ratio as f64;
        }

        metrics.poly_size_at_best /= n;
        metrics.poly_depth_5c /= n;
        metrics.poly_depth_10c /= n;
        metrics.poly_num_levels /= n;
        metrics.poly_spread /= n;

        metrics.kalshi_size_at_best /= n;
        metrics.kalshi_depth_5c /= n;
        metrics.kalshi_depth_10c /= n;
        metrics.kalshi_num_levels /= n;
        metrics.kalshi_spread /= n;

        metrics.expected_profit /= n;
        metrics.qty_requested /= n;

        // New metrics
        metrics.ws_age_ms = if ws_age_count > 0.0 {
            ws_age_total / ws_age_count
        } else {
            0.0
        };
        metrics.hour_of_day /= n;
        metrics.price_velocity /= n;
        metrics.qty_to_poly_size_ratio /= n;
        metrics.qty_to_kalshi_size_ratio /= n;

        metrics
    }

    /// Print detailed analysis to console
    pub fn print_analysis(&self) {
        let summary = self.summary();

        println!("\n{:=^60}", " PREFLIGHT ANALYTICS ");
        println!("Total records: {}", summary.total_records);
        println!("Full fills: {} ({:.1}%)", summary.full_fills, summary.fill_rate * 100.0);
        println!("Kalshi failed: {}", summary.kalshi_failed);
        println!("Poly failed: {}", summary.poly_failed);
        println!("Partial fills: {}", summary.partial_fills);

        println!("\n{:-^60}", " SUCCESSFUL TRADES (avg) ");
        Self::print_metrics(&summary.avg_successful);

        println!("\n{:-^60}", " FAILED TRADES (avg) ");
        Self::print_metrics(&summary.avg_failed);

        println!("\n{:-^60}", " KEY DIFFERENCES ");
        let s = &summary.avg_successful;
        let f = &summary.avg_failed;

        if s.poly_size_at_best > 0.0 || f.poly_size_at_best > 0.0 {
            let diff = s.poly_size_at_best - f.poly_size_at_best;
            println!("Poly size at best: {:.1} vs {:.1} (diff: {:+.1})",
                s.poly_size_at_best, f.poly_size_at_best, diff);
        }
        if s.poly_depth_5c > 0.0 || f.poly_depth_5c > 0.0 {
            let diff = s.poly_depth_5c - f.poly_depth_5c;
            println!("Poly depth 5¢: {:.1} vs {:.1} (diff: {:+.1})",
                s.poly_depth_5c, f.poly_depth_5c, diff);
        }
        if s.kalshi_size_at_best > 0.0 || f.kalshi_size_at_best > 0.0 {
            let diff = s.kalshi_size_at_best - f.kalshi_size_at_best;
            println!("Kalshi size at best: {:.1} vs {:.1} (diff: {:+.1})",
                s.kalshi_size_at_best, f.kalshi_size_at_best, diff);
        }
        if s.kalshi_depth_5c > 0.0 || f.kalshi_depth_5c > 0.0 {
            let diff = s.kalshi_depth_5c - f.kalshi_depth_5c;
            println!("Kalshi depth 5¢: {:.1} vs {:.1} (diff: {:+.1})",
                s.kalshi_depth_5c, f.kalshi_depth_5c, diff);
        }
        if s.expected_profit > 0.0 || f.expected_profit > 0.0 {
            let diff = s.expected_profit - f.expected_profit;
            println!("Expected profit: {:.1}¢ vs {:.1}¢ (diff: {:+.1}¢)",
                s.expected_profit, f.expected_profit, diff);
        }
        if s.ws_age_ms > 0.0 || f.ws_age_ms > 0.0 {
            let diff = s.ws_age_ms - f.ws_age_ms;
            println!("WS age: {:.0}ms vs {:.0}ms (diff: {:+.0}ms)",
                s.ws_age_ms, f.ws_age_ms, diff);
        }
        if s.price_velocity != 0.0 || f.price_velocity != 0.0 {
            let diff = s.price_velocity - f.price_velocity;
            println!("Price velocity: {:+.1}¢ vs {:+.1}¢ (diff: {:+.1}¢)",
                s.price_velocity, f.price_velocity, diff);
        }
        if s.qty_to_poly_size_ratio > 0.0 || f.qty_to_poly_size_ratio > 0.0 {
            let diff = s.qty_to_poly_size_ratio - f.qty_to_poly_size_ratio;
            println!("Qty/Poly size ratio: {:.2} vs {:.2} (diff: {:+.2})",
                s.qty_to_poly_size_ratio, f.qty_to_poly_size_ratio, diff);
        }

        println!("{:=^60}\n", "");
    }

    fn print_metrics(m: &AverageMetrics) {
        println!("  Poly:");
        println!("    Size at best: {:.1}", m.poly_size_at_best);
        println!("    Depth 5¢: {:.1}", m.poly_depth_5c);
        println!("    Depth 10¢: {:.1}", m.poly_depth_10c);
        println!("    Num levels: {:.1}", m.poly_num_levels);
        println!("    Spread: {:.1}¢", m.poly_spread);
        println!("  Kalshi:");
        println!("    Size at best: {:.1}", m.kalshi_size_at_best);
        println!("    Depth 5¢: {:.1}", m.kalshi_depth_5c);
        println!("    Depth 10¢: {:.1}", m.kalshi_depth_10c);
        println!("    Num levels: {:.1}", m.kalshi_num_levels);
        println!("    Spread: {:.1}¢", m.kalshi_spread);
        println!("  Trade:");
        println!("    Expected profit: {:.1}¢", m.expected_profit);
        println!("    Qty requested: {:.1}", m.qty_requested);
        println!("  Timing/Velocity:");
        println!("    WS age: {:.0}ms", m.ws_age_ms);
        println!("    Hour of day: {:.1}", m.hour_of_day);
        println!("    Price velocity: {:+.1}¢", m.price_velocity);
        println!("    Qty/Poly ratio: {:.2}", m.qty_to_poly_size_ratio);
        println!("    Qty/Kalshi ratio: {:.2}", m.qty_to_kalshi_size_ratio);
    }
}

#[derive(Debug, Default)]
pub struct AnalyticsSummary {
    pub total_records: usize,
    pub full_fills: usize,
    pub kalshi_failed: usize,
    pub poly_failed: usize,
    pub partial_fills: usize,
    pub fill_rate: f64,
    pub avg_successful: AverageMetrics,
    pub avg_failed: AverageMetrics,
}

#[derive(Debug, Default, Clone)]
pub struct AverageMetrics {
    pub poly_size_at_best: f64,
    pub poly_depth_5c: f64,
    pub poly_depth_10c: f64,
    pub poly_num_levels: f64,
    pub poly_spread: f64,

    pub kalshi_size_at_best: f64,
    pub kalshi_depth_5c: f64,
    pub kalshi_depth_10c: f64,
    pub kalshi_num_levels: f64,
    pub kalshi_spread: f64,

    pub expected_profit: f64,
    pub qty_requested: f64,

    // New timing/velocity metrics
    pub ws_age_ms: f64,
    pub hour_of_day: f64,
    pub price_velocity: f64,
    pub qty_to_poly_size_ratio: f64,
    pub qty_to_kalshi_size_ratio: f64,
}

