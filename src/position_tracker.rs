//! Position tracking and P&L calculation system.
//!
//! This module tracks all positions across both platforms, calculates cost basis,
//! and maintains real-time profit and loss calculations.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, RwLock};
use tracing::{info, warn};

const POSITION_FILE: &str = "positions.json";

/// A single position leg on one platform
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PositionLeg {
    /// Number of contracts held
    pub contracts: f64,
    /// Total cost paid (in dollars)
    pub cost_basis: f64,
    /// Average price per contract
    pub avg_price: f64,
}

impl PositionLeg {
    pub fn add(&mut self, contracts: f64, price: f64) {
        let new_cost = contracts * price;
        self.cost_basis += new_cost;
        self.contracts += contracts;
        if self.contracts > 0.0 {
            self.avg_price = self.cost_basis / self.contracts;
        }
    }
}

/// A paired position (arb position spans both platforms)
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ArbPosition {
    /// Market identifier (Kalshi ticker)
    pub market_id: String,
    
    /// Description for logging
    pub description: String,
    
    /// Kalshi YES position
    pub kalshi_yes: PositionLeg,
    
    /// Kalshi NO position  
    pub kalshi_no: PositionLeg,
    
    /// Polymarket YES position
    pub poly_yes: PositionLeg,
    
    /// Polymarket NO position
    pub poly_no: PositionLeg,
    
    /// Total fees paid (Kalshi fees)
    pub total_fees: f64,
    
    /// Timestamp when position was opened
    pub opened_at: String,
    
    /// Status: "open", "closed", "resolved"
    pub status: String,
    
    /// Realized P&L (set when position closes/resolves)
    pub realized_pnl: Option<f64>,
}

impl ArbPosition {
    pub fn new(market_id: &str, description: &str) -> Self {
        Self {
            market_id: market_id.to_string(),
            description: description.to_string(),
            status: "open".to_string(),
            opened_at: chrono::Utc::now().to_rfc3339(),
            ..Default::default()
        }
    }
}

/// Position tracker with persistence
#[derive(Debug, Serialize, Deserialize)]
pub struct PositionTracker {
    /// All positions keyed by market_id
    positions: HashMap<String, ArbPosition>,

    /// Daily realized P&L
    pub daily_realized_pnl: f64,

    /// Daily trading date (for reset)
    pub trading_date: String,

    /// Cumulative all-time P&L
    pub all_time_pnl: f64,
}

/// Data structure for serialization
#[derive(Serialize)]
struct SaveData {
    positions: HashMap<String, ArbPosition>,
    daily_realized_pnl: f64,
    trading_date: String,
    all_time_pnl: f64,
}

impl Default for PositionTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl PositionTracker {
    pub fn new() -> Self {
        Self {
            positions: HashMap::new(),
            daily_realized_pnl: 0.0,
            trading_date: today_string(),
            all_time_pnl: 0.0,
        }
    }
    
    /// Save positions
    pub fn save_async(&self) {
        // Clone data for serialization
        let data = SaveData {
            positions: self.positions.clone(),
            daily_realized_pnl: self.daily_realized_pnl,
            trading_date: self.trading_date.clone(),
            all_time_pnl: self.all_time_pnl,
        };
        // Try to spawn on runtime; if no runtime, save synchronously
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::spawn(async move {
                if let Ok(json) = serde_json::to_string_pretty(&data) {
                    let _ = tokio::fs::write(POSITION_FILE, json).await;
                }
            });
        } else if let Ok(json) = serde_json::to_string_pretty(&data) {
            let _ = std::fs::write(POSITION_FILE, json);
        }
    }
    
    /// Record a fill without saving
    pub fn record_fill_internal(&mut self, fill: &FillRecord) {
        let position = self.positions
            .entry(fill.market_id.clone())
            .or_insert_with(|| ArbPosition::new(&fill.market_id, &fill.description));

        match (fill.platform.as_str(), fill.side.as_str()) {
            ("kalshi", "yes") => position.kalshi_yes.add(fill.contracts, fill.price),
            ("kalshi", "no") => position.kalshi_no.add(fill.contracts, fill.price),
            ("polymarket", "yes") => position.poly_yes.add(fill.contracts, fill.price),
            ("polymarket", "no") => position.poly_no.add(fill.contracts, fill.price),
            _ => warn!("[POSITIONS] Unknown platform/side: {}/{}", fill.platform, fill.side),
        }

        position.total_fees += fill.fees;

        info!("[POSITIONS] Recorded fill: {} {} {} @{:.1}¢ x{:.0} (fees: ${:.4})",
              fill.platform, fill.side, fill.market_id,
              fill.price * 100.0, fill.contracts, fill.fees);
    }
    
}

/// Record of a single fill
#[derive(Debug, Clone)]
pub struct FillRecord {
    pub market_id: String,
    pub description: String,
    pub platform: String,   // "kalshi" or "polymarket"
    pub side: String,       // "yes" or "no"
    pub contracts: f64,
    pub price: f64,
    pub fees: f64,
}

impl FillRecord {
    pub fn new(
        market_id: &str,
        description: &str,
        platform: &str,
        side: &str,
        contracts: f64,
        price: f64,
        fees: f64,
    ) -> Self {
        Self {
            market_id: market_id.to_string(),
            description: description.to_string(),
            platform: platform.to_string(),
            side: side.to_string(),
            contracts,
            price,
            fees,
        }
    }
}

fn today_string() -> String {
    chrono::Utc::now().format("%Y-%m-%d").to_string()
}

#[derive(Clone)]
pub struct PositionChannel {
    tx: mpsc::UnboundedSender<FillRecord>,
}

impl PositionChannel {
    pub fn new(tx: mpsc::UnboundedSender<FillRecord>) -> Self {
        Self { tx }
    }

    #[inline]
    pub fn record_fill(&self, fill: FillRecord) {
        let _ = self.tx.send(fill);
    }
}

pub fn create_position_channel() -> (PositionChannel, mpsc::UnboundedReceiver<FillRecord>) {
    let (tx, rx) = mpsc::unbounded_channel();
    (PositionChannel::new(tx), rx)
}

pub async fn position_writer_loop(
    mut rx: mpsc::UnboundedReceiver<FillRecord>,
    tracker: Arc<RwLock<PositionTracker>>,
) {
    let mut batch = Vec::with_capacity(16);
    let mut interval = tokio::time::interval(Duration::from_millis(100));

    loop {
        tokio::select! {
            biased;

            Some(fill) = rx.recv() => {
                batch.push(fill);
                if batch.len() >= 16 {
                    let mut guard = tracker.write().await;
                    for fill in batch.drain(..) {
                        guard.record_fill_internal(&fill);
                    }
                    guard.save_async();
                }
            }
            _ = interval.tick() => {
                if !batch.is_empty() {
                    let mut guard = tracker.write().await;
                    for fill in batch.drain(..) {
                        guard.record_fill_internal(&fill);
                    }
                    guard.save_async();
                }
            }
        }
    }
}

