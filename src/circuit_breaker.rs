//! Risk management and circuit breaker system.
//!
//! This module provides configurable risk limits, position tracking, and
//! automatic trading halt mechanisms to protect against excessive losses.

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Instant;
use tokio::sync::RwLock;
use tracing::{error, info};

/// Circuit breaker configuration from environment
#[derive(Debug, Clone)]
pub struct CircuitBreakerConfig {
    /// Maximum position size per market (in contracts)
    pub max_position_per_market: i64,

    /// Maximum total position across all markets (in contracts)
    pub max_total_position: i64,

    /// Maximum daily loss (in dollars) before halting
    pub max_daily_loss: f64,

    /// Maximum number of consecutive errors before halting
    pub max_consecutive_errors: u32,

    /// Cooldown period after a trip (seconds)
    pub cooldown_secs: u64,

    /// Whether circuit breakers are enabled
    pub enabled: bool,
}

impl CircuitBreakerConfig {
    pub fn from_env() -> Self {
        Self {
            max_position_per_market: std::env::var("CB_MAX_POSITION_PER_MARKET")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(50000),

            max_total_position: std::env::var("CB_MAX_TOTAL_POSITION")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(100000),

            max_daily_loss: std::env::var("CB_MAX_DAILY_LOSS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(500.0),

            max_consecutive_errors: std::env::var("CB_MAX_CONSECUTIVE_ERRORS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(5),

            cooldown_secs: std::env::var("CB_COOLDOWN_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(300), // 5 minutes default

            enabled: std::env::var("CB_ENABLED")
                .map(|v| v == "1" || v == "true")
                .unwrap_or(true), // Enabled by default for safety
        }
    }
}

/// Reason why circuit breaker was tripped
#[derive(Debug, Clone, PartialEq)]
pub enum TripReason {
    MaxPositionPerMarket {
        market: String,
        position: i64,
        limit: i64,
    },
    MaxTotalPosition {
        position: i64,
        limit: i64,
    },
    MaxDailyLoss {
        loss: f64,
        limit: f64,
    },
    ConsecutiveErrors {
        count: u32,
        limit: u32,
    },
    ManualHalt,
}

impl std::fmt::Display for TripReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TripReason::MaxPositionPerMarket {
                market,
                position,
                limit,
            } => {
                write!(
                    f,
                    "Max position per market: {} has {} contracts (limit: {})",
                    market, position, limit
                )
            }
            TripReason::MaxTotalPosition { position, limit } => {
                write!(
                    f,
                    "Max total position: {} contracts (limit: {})",
                    position, limit
                )
            }
            TripReason::MaxDailyLoss { loss, limit } => {
                write!(f, "Max daily loss: ${:.2} (limit: ${:.2})", loss, limit)
            }
            TripReason::ConsecutiveErrors { count, limit } => {
                write!(f, "Consecutive errors: {} (limit: {})", count, limit)
            }
            TripReason::ManualHalt => {
                write!(f, "Manual halt triggered")
            }
        }
    }
}

/// Position tracking for a single market
#[derive(Debug, Default)]
pub struct MarketPosition {
    pub kalshi_yes: i64,
    pub kalshi_no: i64,
    pub poly_yes: i64,
    pub poly_no: i64,
}

impl MarketPosition {
    pub fn total_contracts(&self) -> i64 {
        self.kalshi_yes + self.kalshi_no + self.poly_yes + self.poly_no
    }
}

/// Async hook run before a trip exits the process. Registered by the maker
/// engine to cancel resting orders — a trip mid-lifecycle must not leave live
/// rests on the book after the bot dies (server-side TTLs are the backstop,
/// but 30s of orphaned rest during exactly a loss event is 30s too many).
pub type PreExitHook = std::sync::Arc<
    dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync,
>;

/// Circuit breaker state
pub struct CircuitBreaker {
    config: CircuitBreakerConfig,

    /// Optional pre-exit cleanup (see PreExitHook).
    pre_exit: std::sync::OnceLock<PreExitHook>,

    /// Whether trading is currently halted
    halted: AtomicBool,

    /// When the circuit breaker was tripped
    tripped_at: RwLock<Option<Instant>>,

    /// Reason for trip
    trip_reason: RwLock<Option<TripReason>>,

    /// Consecutive error count
    consecutive_errors: AtomicI64,

    /// Daily P&L tracking (in cents)
    daily_pnl_cents: AtomicI64,

    /// Positions per market
    positions: RwLock<std::collections::HashMap<String, MarketPosition>>,
}

impl CircuitBreaker {
    pub fn new(config: CircuitBreakerConfig) -> Self {
        info!("[CB] Circuit breaker initialized:");
        info!("[CB]   Enabled: {}", config.enabled);
        info!(
            "[CB]   Max position per market: {} contracts",
            config.max_position_per_market
        );
        info!(
            "[CB]   Max total position: {} contracts",
            config.max_total_position
        );
        info!("[CB]   Max daily loss: ${:.2}", config.max_daily_loss);
        info!(
            "[CB]   Max consecutive errors: {}",
            config.max_consecutive_errors
        );
        info!("[CB]   Cooldown: {}s", config.cooldown_secs);

        Self {
            config,
            pre_exit: std::sync::OnceLock::new(),
            halted: AtomicBool::new(false),
            tripped_at: RwLock::new(None),
            trip_reason: RwLock::new(None),
            consecutive_errors: AtomicI64::new(0),
            daily_pnl_cents: AtomicI64::new(0),
            positions: RwLock::new(std::collections::HashMap::new()),
        }
    }

    /// Check if we can execute a trade for a specific market
    pub async fn can_execute(&self, market_id: &str, contracts: i64) -> Result<(), TripReason> {
        if !self.config.enabled {
            return Ok(());
        }

        if self.halted.load(Ordering::SeqCst) {
            let reason = self.trip_reason.read().await;
            return Err(reason.clone().unwrap_or(TripReason::ManualHalt));
        }

        // Check position limits
        let positions = self.positions.read().await;

        // Per-market limit
        if let Some(pos) = positions.get(market_id) {
            let new_position = pos.total_contracts() + contracts;
            if new_position > self.config.max_position_per_market {
                let reason = TripReason::MaxPositionPerMarket {
                    market: market_id.to_string(),
                    position: new_position,
                    limit: self.config.max_position_per_market,
                };
                drop(positions); // Release read lock before calling trip
                self.trip(reason.clone()).await;
                return Err(reason);
            }
        }

        // Total position limit
        let total: i64 = positions.values().map(|p| p.total_contracts()).sum();
        if total + contracts > self.config.max_total_position {
            let reason = TripReason::MaxTotalPosition {
                position: total + contracts,
                limit: self.config.max_total_position,
            };
            drop(positions); // Release read lock before calling trip
            self.trip(reason.clone()).await;
            return Err(reason);
        }

        // Daily loss limit
        let daily_loss = -self.daily_pnl_cents.load(Ordering::SeqCst) as f64 / 100.0;
        if daily_loss > self.config.max_daily_loss {
            let reason = TripReason::MaxDailyLoss {
                loss: daily_loss,
                limit: self.config.max_daily_loss,
            };
            drop(positions); // Release read lock before calling trip
            self.trip(reason.clone()).await;
            return Err(reason);
        }

        Ok(())
    }

    /// Record a successful execution
    pub async fn record_success(
        &self,
        market_id: &str,
        kalshi_contracts: i64,
        poly_contracts: i64,
        pnl: f64,
    ) {
        // Reset consecutive errors
        self.consecutive_errors.store(0, Ordering::SeqCst);

        // Update P&L
        let pnl_cents = (pnl * 100.0) as i64;
        self.daily_pnl_cents.fetch_add(pnl_cents, Ordering::SeqCst);

        // Update positions
        let mut positions = self.positions.write().await;
        let pos = positions.entry(market_id.to_string()).or_default();
        pos.kalshi_yes += kalshi_contracts;
        pos.poly_no += poly_contracts;
    }

    /// Record realized P&L in cents (negative = loss) from unwinds, auto-closes and
    /// buy-backs. These losses previously bypassed the breaker entirely, so the
    /// daily-loss limit could never trip on the dominant loss source.
    pub fn record_realized_pnl_cents(&self, pnl_cents: i64) {
        self.daily_pnl_cents.fetch_add(pnl_cents, Ordering::SeqCst);
    }

    /// Record an error
    pub async fn record_error(&self) {
        let errors = self.consecutive_errors.fetch_add(1, Ordering::SeqCst) + 1;

        if errors >= self.config.max_consecutive_errors as i64 {
            self.trip(TripReason::ConsecutiveErrors {
                count: errors as u32,
                limit: self.config.max_consecutive_errors,
            })
            .await;
        }
    }

    /// Trip the circuit breaker
    pub async fn trip(&self, reason: TripReason) {
        if !self.config.enabled {
            return;
        }

        error!("ðŸš¨ CIRCUIT BREAKER TRIPPED: {}", reason);
        error!("ðŸ›‘ EXITING BOT - Circuit breaker safety threshold reached");

        self.halted.store(true, Ordering::SeqCst);
        *self.tripped_at.write().await = Some(Instant::now());
        *self.trip_reason.write().await = Some(reason);

        // Best-effort cleanup with a hard ceiling: exit must never hang on it.
        // Registered by the maker engine to cancel resting orders — a trip
        // mid-lifecycle must not leave live rests on the book after the bot
        // dies (server-side TTLs are the backstop, but 30s of orphaned rest
        // during exactly a loss event is 30s too many).
        if let Some(hook) = self.pre_exit.get() {
            error!("[CB] Running pre-exit cleanup (canceling resting orders)...");
            let _ = tokio::time::timeout(std::time::Duration::from_secs(10), hook()).await;
        }

        // Exit the process immediately
        std::process::exit(1);
    }

    /// Register the pre-exit cleanup hook (first registration wins).
    pub fn set_pre_exit_hook(&self, hook: PreExitHook) {
        let _ = self.pre_exit.set(hook);
    }
}

#[cfg(test)]
mod pnl_tests {
    use super::*;

    fn test_config() -> CircuitBreakerConfig {
        CircuitBreakerConfig {
            max_position_per_market: 100,
            max_total_position: 200,
            max_daily_loss: 50.0,
            max_consecutive_errors: 3,
            cooldown_secs: 60,
            enabled: true,
        }
    }

    /// Regression: unwind losses used to bypass the breaker entirely (only
    /// record_success fed daily_pnl_cents), so CB_MAX_DAILY_LOSS could never trip.
    #[tokio::test]
    async fn unwind_losses_accumulate_into_daily_pnl() {
        let cb = CircuitBreaker::new(test_config());
        cb.record_success("mkt", 5, 5, 0.20).await; // +20c clean win
        cb.record_realized_pnl_cents(-210); // failed-hedge unwind
        cb.record_realized_pnl_cents(-288); // another one
        assert_eq!(cb.daily_pnl_cents.load(Ordering::SeqCst), 20 - 210 - 288);
    }

    #[test]
    fn accumulated_losses_cross_the_daily_limit() {
        let cb = CircuitBreaker::new(test_config());
        for _ in 0..18 {
            cb.record_realized_pnl_cents(-288); // 18 × -$2.88 = -$51.84
        }
        let daily_loss = -cb.daily_pnl_cents.load(Ordering::SeqCst) as f64 / 100.0;
        assert!(daily_loss > cb.config.max_daily_loss);
    }
}
