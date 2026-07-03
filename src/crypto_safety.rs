use crate::types::ArbType;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CryptoDecision {
    Execute { contracts: i64 },
    Skip(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StrikeSafety {
    Safe,
    BadDirection,
    Unknown,
    NotCrypto,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolyFillAccounting {
    pub requested_contracts: i64,
    pub filled_contracts: i64,
    pub filled_exact_micros: i64,
    pub cost_cents: i64,
    pub residual_exposure_micros: i64,
    pub overfilled: bool,
}

#[derive(Debug, Default)]
pub struct FilledTradeLimiter {
    limit: u64,
    completed: AtomicU64,
}

impl FilledTradeLimiter {
    pub fn new(limit: u64) -> Self {
        Self {
            limit,
            completed: AtomicU64::new(0),
        }
    }

    pub fn reached(&self) -> bool {
        self.limit > 0 && self.completed.load(Ordering::Relaxed) >= self.limit
    }

    pub fn record_attempt(&self) -> u64 {
        self.completed.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn limit(&self) -> u64 {
        self.limit
    }

    pub fn completed(&self) -> u64 {
        self.completed.load(Ordering::Relaxed)
    }
}

pub fn is_crypto_league(league: &str) -> bool {
    matches!(
        league.to_ascii_lowercase().as_str(),
        "btc" | "eth" | "sol" | "xrp" | "doge"
    )
}

pub fn kalshi_sell_economic_cost_cents(filled: i64, sell_proceeds_cents: i64) -> i64 {
    if filled <= 0 {
        return 0;
    }
    (filled * 100 - sell_proceeds_cents).max(0)
}

pub fn kalshi_sell_economic_cost_from_price(filled: i64, sell_price_cents: i64) -> i64 {
    if filled <= 0 {
        return 0;
    }
    filled * (100 - sell_price_cents).clamp(1, 99)
}

pub fn avg_cost_ceil(total_cost_cents: i64, filled: i64) -> i64 {
    if filled <= 0 {
        return 0;
    }
    (total_cost_cents + filled - 1) / filled
}

pub fn unwind_pnl_cents(
    open_cost_cents: i64,
    open_qty: i64,
    close_proceeds_cents: i64,
    close_qty: i64,
) -> i64 {
    if open_qty <= 0 || close_qty <= 0 {
        return 0;
    }
    let allocated_open = open_cost_cents * close_qty / open_qty;
    close_proceeds_cents - allocated_open
}

pub fn min_contracts_for_notional(price_cents: i64, min_notional_cents: i64) -> i64 {
    if price_cents <= 0 {
        return i64::MAX;
    }
    (min_notional_cents + price_cents - 1) / price_cents
}

pub fn decide_crypto_contracts(
    requested_contracts: i64,
    poly_limit_price_cents: i64,
    min_notional_cents: i64,
    max_contract_cap: i64,
    allow_resize: bool,
) -> CryptoDecision {
    if requested_contracts <= 0 {
        return CryptoDecision::Skip("invalid_contracts");
    }
    let min_needed = min_contracts_for_notional(poly_limit_price_cents, min_notional_cents);
    if requested_contracts >= min_needed {
        return CryptoDecision::Execute {
            contracts: requested_contracts,
        };
    }
    if allow_resize && min_needed <= max_contract_cap {
        return CryptoDecision::Execute {
            contracts: min_needed,
        };
    }
    CryptoDecision::Skip("poly_min_notional_size_exceeds_cap")
}

pub fn poly_hedge_price_from_kalshi_cost(
    kalshi_cost_per_contract: i64,
    min_profit_cents: i64,
) -> i64 {
    (100 - min_profit_cents - kalshi_cost_per_contract).clamp(1, 99)
}

pub fn account_poly_buy_fill(
    requested_contracts: i64,
    filled_size: f64,
    fill_cost_dollars: f64,
) -> PolyFillAccounting {
    let filled_exact_micros = (filled_size * 1_000_000.0).round().max(0.0) as i64;
    let filled_contracts = (filled_size + 0.5).floor().max(0.0) as i64;
    let requested_micros = requested_contracts.max(0) * 1_000_000;
    let cost_cents = (fill_cost_dollars * 100.0).round().max(0.0) as i64;
    PolyFillAccounting {
        requested_contracts,
        filled_contracts,
        filled_exact_micros,
        cost_cents,
        residual_exposure_micros: filled_exact_micros - filled_contracts * 1_000_000,
        overfilled: filled_exact_micros > requested_micros + 1_000,
    }
}

pub fn strike_safety(
    arb_type: ArbType,
    kalshi_strike: Option<f64>,
    poly_strike: Option<f64>,
    allow_unknown: bool,
) -> StrikeSafety {
    let (Some(k), Some(p)) = (kalshi_strike, poly_strike) else {
        return if allow_unknown {
            StrikeSafety::Safe
        } else {
            StrikeSafety::Unknown
        };
    };
    let eps = f64::EPSILON;
    match arb_type {
        ArbType::KalshiYesPolyNo => {
            if k <= p + eps {
                StrikeSafety::Safe
            } else {
                StrikeSafety::BadDirection
            }
        }
        ArbType::PolyYesKalshiNo => {
            if p <= k + eps {
                StrikeSafety::Safe
            } else {
                StrikeSafety::BadDirection
            }
        }
        _ => StrikeSafety::NotCrypto,
    }
}

pub fn is_neutral_reject(reason: &str) -> bool {
    matches!(
        reason,
        "profit_low"
            | "poly_min_notional"
            | "poly_min_notional_size_exceeds_cap"
            | "strike_unknown"
            | "bad_strike_direction"
            | "kalshi_liquidity"
            | "poly_liquidity"
            | "auto_blacklisted"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kalshi_sell_side_cost_uses_opposite_side_economics() {
        assert_eq!(kalshi_sell_economic_cost_from_price(2, 71), 58);
        assert_eq!(kalshi_sell_economic_cost_cents(2, 142), 58);
        assert_eq!(kalshi_sell_economic_cost_from_price(2, 24), 152);
        assert_eq!(kalshi_sell_economic_cost_cents(2, 48), 152);
    }

    #[test]
    fn unwind_pnl_uses_same_side_close_proceeds() {
        assert_eq!(unwind_pnl_cents(58, 2, 48, 2), -10);
        assert_eq!(unwind_pnl_cents(58, 2, 29, 1), 0);
    }

    #[test]
    fn poly_min_notional_decision_resizes_or_skips() {
        assert_eq!(
            decide_crypto_contracts(2, 25, 100, 10, false),
            CryptoDecision::Skip("poly_min_notional_size_exceeds_cap")
        );
        assert_eq!(
            decide_crypto_contracts(2, 25, 100, 10, true),
            CryptoDecision::Execute { contracts: 4 }
        );
        assert_eq!(
            decide_crypto_contracts(4, 25, 100, 10, false),
            CryptoDecision::Execute { contracts: 4 }
        );
        assert_eq!(
            decide_crypto_contracts(2, 67, 100, 10, false),
            CryptoDecision::Execute { contracts: 2 }
        );
        assert_eq!(
            decide_crypto_contracts(2, 13, 100, 4, true),
            CryptoDecision::Skip("poly_min_notional_size_exceeds_cap")
        );
    }

    #[test]
    fn kalshi_first_hedge_price_uses_economic_cost() {
        let cost = avg_cost_ceil(kalshi_sell_economic_cost_from_price(2, 71), 2);
        assert_eq!(cost, 29);
        assert_eq!(poly_hedge_price_from_kalshi_cost(cost, 4), 67);
    }

    #[test]
    fn poly_fill_accounting_catches_overfill() {
        let acct = account_poly_buy_fill(8, 22.666665, 5.439999);
        assert_eq!(acct.requested_contracts, 8);
        assert_eq!(acct.filled_contracts, 23);
        assert_eq!(acct.cost_cents, 544);
        assert!(acct.overfilled);
        assert!(acct.residual_exposure_micros < 0);
    }

    #[test]
    fn strike_safety_allows_only_safe_directions() {
        assert_eq!(
            strike_safety(
                ArbType::KalshiYesPolyNo,
                Some(64970.0),
                Some(65000.0),
                false
            ),
            StrikeSafety::Safe
        );
        assert_eq!(
            strike_safety(
                ArbType::PolyYesKalshiNo,
                Some(65000.0),
                Some(64970.0),
                false
            ),
            StrikeSafety::Safe
        );
        assert_eq!(
            strike_safety(
                ArbType::KalshiYesPolyNo,
                Some(65000.0),
                Some(64970.0),
                false
            ),
            StrikeSafety::BadDirection
        );
        assert_eq!(
            strike_safety(
                ArbType::PolyYesKalshiNo,
                Some(64970.0),
                Some(65000.0),
                false
            ),
            StrikeSafety::BadDirection
        );
        assert_eq!(
            strike_safety(ArbType::PolyYesKalshiNo, Some(64970.0), None, false),
            StrikeSafety::Unknown
        );
    }

    #[test]
    fn trade_limiter_counts_completed_attempts_only_when_called() {
        let limiter = FilledTradeLimiter::new(2);
        assert!(!limiter.reached());
        assert_eq!(limiter.record_attempt(), 1);
        assert!(!limiter.reached());
        assert_eq!(limiter.record_attempt(), 2);
        assert!(limiter.reached());
    }
}
