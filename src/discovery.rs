//! Intelligent market discovery and matching system.
//!
//! This module handles the discovery of matching markets between Kalshi and Polymarket,
//! with support for caching, incremental updates, and parallel processing.

use anyhow::Result;
use chrono::{
    Datelike, Duration as ChronoDuration, FixedOffset, Local, NaiveDate, NaiveDateTime, NaiveTime,
    TimeZone, Timelike, Utc, Weekday,
};
use futures_util::{stream, StreamExt};
use governor::{
    clock::DefaultClock, middleware::NoOpMiddleware, state::NotKeyed, Quota, RateLimiter,
};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Semaphore;
use tracing::{info, warn};

use crate::cache::TeamCache;
use crate::config::{get_league_config, get_league_configs, LeagueConfig};
use crate::kalshi::KalshiApiClient;
use crate::polymarket::GammaClient;
use crate::types::{DiscoveryResult, KalshiEvent, KalshiMarket, MarketPair, MarketType};

/// Max concurrent Gamma API requests
/// Reduced to 1 to avoid Gamma API rate limits and eventual consistency issues
const GAMMA_CONCURRENCY: usize = 1;

/// Kalshi rate limit: 2 requests per second (very conservative - they rate limit aggressively)
/// Must be conservative because discovery runs many leagues/series in parallel
const KALSHI_RATE_LIMIT_PER_SEC: u32 = 2;

/// Max concurrent Kalshi API requests GLOBALLY across all leagues/series
/// This is the hard cap - prevents bursting even when rate limiter has tokens
const KALSHI_GLOBAL_CONCURRENCY: usize = 1;

/// Cache file path
const DISCOVERY_CACHE_PATH: &str = ".discovery_cache.json";

/// Cache TTL in seconds (2 hours - new markets appear every ~2 hours)
const CACHE_TTL_SECS: u64 = 24 * 60 * 60;

const COIN_WINDOW_SECS: i64 = 15 * 60;
// Default strike tolerance: 1bp of the Kalshi strike (≈ the old $1-on-BTC default),
// so it scales from BTC ($100k) down to DOGE ($0.x). BTC_STRIKE_TOLERANCE (absolute $)
// overrides for all coins.
const COIN_STRIKE_TOLERANCE_BPS: f64 = 0.0001;

/// 15-minute up/down crypto markets that hot-swap each window.
/// Poly slug prefix == league code (`{league}-updown-15m-{start_ts}`), verified live
/// 2026-06-11 for all five coins.
pub(crate) struct CoinConfig {
    pub league: &'static str,
    pub kalshi_series: &'static str,
}

pub(crate) const COIN_CONFIGS: &[CoinConfig] = &[
    CoinConfig {
        league: "btc",
        kalshi_series: "KXBTC15M",
    },
    CoinConfig {
        league: "eth",
        kalshi_series: "KXETH15M",
    },
    CoinConfig {
        league: "sol",
        kalshi_series: "KXSOL15M",
    },
    CoinConfig {
        league: "xrp",
        kalshi_series: "KXXRP15M",
    },
    CoinConfig {
        league: "doge",
        kalshi_series: "KXDOGE15M",
    },
];

pub(crate) fn coin_config(league: &str) -> Option<&'static CoinConfig> {
    COIN_CONFIGS
        .iter()
        .find(|c| c.league.eq_ignore_ascii_case(league))
}

/// Task for parallel Gamma lookup
struct GammaLookupTask {
    event: Arc<KalshiEvent>,
    market: KalshiMarket,
    poly_slug: String,
    poly_slug_alt: Option<String>,
    market_type: MarketType,
    league: String,
    kalshi_team1: String,
    kalshi_team2: String,
    market_suffix: Option<String>,
    allow_suffix_flip: bool,
}

/// Type alias for Kalshi rate limiter
type KalshiRateLimiter =
    RateLimiter<NotKeyed, governor::state::InMemoryState, DefaultClock, NoOpMiddleware>;

/// Persistent cache for discovered market pairs
#[derive(Debug, Clone, Serialize, Deserialize)]
struct DiscoveryCache {
    /// Unix timestamp when cache was created
    timestamp_secs: u64,
    /// Cached market pairs
    pairs: Vec<MarketPair>,
    /// Set of known Kalshi market tickers (for incremental updates)
    known_kalshi_tickers: Vec<String>,
}

impl DiscoveryCache {
    fn new(pairs: Vec<MarketPair>) -> Self {
        let known_kalshi_tickers: Vec<String> = pairs
            .iter()
            .map(|p| p.kalshi_market_ticker.to_string())
            .collect();
        Self {
            timestamp_secs: current_unix_secs(),
            pairs,
            known_kalshi_tickers,
        }
    }

    fn refresh_known_tickers(&mut self) {
        self.known_kalshi_tickers = self
            .pairs
            .iter()
            .map(|p| p.kalshi_market_ticker.to_string())
            .collect();
    }

    fn is_expired(&self) -> bool {
        let now = current_unix_secs();
        now.saturating_sub(self.timestamp_secs) > CACHE_TTL_SECS
    }

    fn age_secs(&self) -> u64 {
        current_unix_secs().saturating_sub(self.timestamp_secs)
    }

    fn has_ticker(&self, ticker: &str) -> bool {
        self.known_kalshi_tickers.iter().any(|t| t == ticker)
    }
}

fn current_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Market discovery and matching client for cross-platform market identification
pub struct DiscoveryClient {
    kalshi: Arc<KalshiApiClient>,
    gamma: Arc<GammaClient>,
    pub team_cache: Arc<TeamCache>,
    kalshi_limiter: Arc<KalshiRateLimiter>,
    kalshi_semaphore: Arc<Semaphore>, // Global concurrency limit for Kalshi
    gamma_semaphore: Arc<Semaphore>,
}

impl DiscoveryClient {
    pub fn new(kalshi: KalshiApiClient, team_cache: TeamCache) -> Self {
        // Create token bucket rate limiter for Kalshi
        let quota = Quota::per_second(NonZeroU32::new(KALSHI_RATE_LIMIT_PER_SEC).unwrap());
        let kalshi_limiter = Arc::new(RateLimiter::direct(quota));

        Self {
            kalshi: Arc::new(kalshi),
            gamma: Arc::new(GammaClient::new()),
            team_cache: Arc::new(team_cache),
            kalshi_limiter,
            kalshi_semaphore: Arc::new(Semaphore::new(KALSHI_GLOBAL_CONCURRENCY)),
            gamma_semaphore: Arc::new(Semaphore::new(GAMMA_CONCURRENCY)),
        }
    }

    /// Load cache from disk (async)
    async fn load_cache() -> Option<DiscoveryCache> {
        let data = tokio::fs::read_to_string(DISCOVERY_CACHE_PATH).await.ok()?;
        serde_json::from_str(&data).ok()
    }

    /// Save cache to disk (async)
    async fn save_cache(cache: &DiscoveryCache) -> Result<()> {
        let data = serde_json::to_string_pretty(cache)?;
        tokio::fs::write(DISCOVERY_CACHE_PATH, data).await?;
        Ok(())
    }

    /// Discover all market pairs with caching support
    ///
    /// Strategy:
    /// 1. Try to load cache from disk
    /// 2. If cache exists and is fresh (<2 hours), use it directly
    /// 3. If cache exists but is stale, load it + fetch incremental updates
    /// 4. If no cache, do full discovery
    pub async fn discover_all(&self, leagues: &[&str]) -> DiscoveryResult {
        // Try to load existing cache
        let cached = Self::load_cache().await;

        match cached {
            Some(mut cache) if !cache.is_expired() => {
                // Cache is fresh - use it directly unless a coin 15m window rolled
                if any_coin_enabled(leagues) {
                    let (removed, all_current) =
                        retain_coin_pairs_to_current_windows(leagues, &mut cache.pairs);
                    if removed {
                        cache.refresh_known_tickers();
                    }
                    if !all_current {
                        info!("🔄 Coin 15m window updated, refreshing discovery");
                        return self.discover_incremental(leagues, cache).await;
                    }
                }

                let age_secs = cache.age_secs();
                let filtered = Self::apply_blacklist(cache.pairs);
                info!(
                    "📂 Loaded {} pairs from cache (age: {}s)",
                    filtered.len(),
                    age_secs
                );
                return DiscoveryResult {
                    pairs: filtered,
                    kalshi_events_found: 0, // From cache
                    poly_matches: 0,
                    errors: vec![],
                };
            }
            Some(mut cache) => {
                if any_coin_enabled(leagues) {
                    let (removed, _all_current) =
                        retain_coin_pairs_to_current_windows(leagues, &mut cache.pairs);
                    if removed {
                        cache.refresh_known_tickers();
                    }
                }
                // Cache is stale - do incremental discovery
                info!(
                    "📂 Cache expired (age: {}s), doing incremental refresh...",
                    cache.age_secs()
                );
                return self.discover_incremental(leagues, cache).await;
            }
            None => {
                // No cache - do full discovery
                info!("📂 No cache found, doing full discovery...");
            }
        }

        // Full discovery (no cache)
        let result = self.discover_full(leagues).await;

        // Save to cache
        let filtered_pairs = Self::apply_blacklist(result.pairs.clone());
        if !filtered_pairs.is_empty() {
            let cache = DiscoveryCache::new(filtered_pairs.clone());
            if let Err(e) = Self::save_cache(&cache).await {
                warn!("Failed to save discovery cache: {}", e);
            } else {
                info!("💾 Saved {} pairs to cache", filtered_pairs.len());
            }
        }

        DiscoveryResult {
            pairs: filtered_pairs,
            ..result
        }
    }

    /// Force full discovery (ignores cache)
    pub async fn discover_all_force(&self, leagues: &[&str]) -> DiscoveryResult {
        info!("🔄 Forced full discovery (ignoring cache)...");
        let result = self.discover_full(leagues).await;

        // Save to cache
        let filtered_pairs = Self::apply_blacklist(result.pairs.clone());
        if !filtered_pairs.is_empty() {
            let cache = DiscoveryCache::new(filtered_pairs.clone());
            if let Err(e) = Self::save_cache(&cache).await {
                warn!("Failed to save discovery cache: {}", e);
            } else {
                info!("💾 Saved {} pairs to cache", filtered_pairs.len());
            }
        }

        DiscoveryResult {
            pairs: filtered_pairs,
            ..result
        }
    }

    /// Full discovery without cache
    async fn discover_full(&self, leagues: &[&str]) -> DiscoveryResult {
        let configs: Vec<_> = if leagues.is_empty() {
            get_league_configs()
        } else {
            leagues
                .iter()
                .filter_map(|l| get_league_config(l))
                .collect()
        };

        // Parallel discovery across all leagues
        let league_futures: Vec<_> = configs
            .iter()
            .map(|config| self.discover_league(config, None))
            .collect();

        let league_results = futures_util::future::join_all(league_futures).await;

        // Merge results
        let mut result = DiscoveryResult::default();
        for league_result in league_results {
            result.pairs.extend(league_result.pairs);
            result.poly_matches += league_result.poly_matches;
            result.errors.extend(league_result.errors);
        }
        result.kalshi_events_found = result.pairs.len();

        result
    }

    /// Incremental discovery - merge cached pairs with newly discovered ones
    async fn discover_incremental(
        &self,
        leagues: &[&str],
        mut cache: DiscoveryCache,
    ) -> DiscoveryResult {
        if any_coin_enabled(leagues) {
            let (removed, all_current) =
                retain_coin_pairs_to_current_windows(leagues, &mut cache.pairs);
            if removed {
                cache.refresh_known_tickers();
            }
            if !all_current {
                info!("🔄 Coin 15m window requires refresh");
            }
        }

        let configs: Vec<_> = if leagues.is_empty() {
            get_league_configs()
        } else {
            leagues
                .iter()
                .filter_map(|l| get_league_config(l))
                .collect()
        };

        // Discover with filter for known tickers
        let league_futures: Vec<_> = configs
            .iter()
            .map(|config| self.discover_league(config, Some(&cache)))
            .collect();

        let league_results = futures_util::future::join_all(league_futures).await;

        // Merge cached pairs with newly discovered ones
        let mut all_pairs = cache.pairs;
        let mut new_count = 0;

        for league_result in league_results {
            for pair in league_result.pairs {
                if !all_pairs
                    .iter()
                    .any(|p| *p.kalshi_market_ticker == *pair.kalshi_market_ticker)
                {
                    all_pairs.push(pair);
                    new_count += 1;
                }
            }
        }

        if new_count > 0 {
            info!("🆕 Found {} new market pairs", new_count);
        } else {
            info!(
                "✅ No new markets found, using {} cached pairs",
                all_pairs.len()
            );
        }

        // Apply blacklist before saving/returning
        all_pairs = Self::apply_blacklist(all_pairs);
        if any_coin_enabled(leagues) {
            let (removed, _all_current) =
                retain_coin_pairs_to_current_windows(leagues, &mut all_pairs);
            if removed && crate::config::discovery_logging_enabled() {
                info!("  🔄 Pruned coin pairs to current 15m windows");
            }
        }

        // Update cache (refresh TTL even if no new pairs)
        let new_cache = DiscoveryCache::new(all_pairs.clone());
        if let Err(e) = Self::save_cache(&new_cache).await {
            warn!("Failed to update discovery cache: {}", e);
        } else {
            info!("💾 Updated cache with {} total pairs", all_pairs.len());
        }

        DiscoveryResult {
            pairs: all_pairs,
            kalshi_events_found: new_count,
            poly_matches: new_count,
            errors: vec![],
        }
    }

    fn apply_blacklist(pairs: Vec<MarketPair>) -> Vec<MarketPair> {
        let raw = std::env::var("BLACKLIST_MARKETS").unwrap_or_default();
        let needles: Vec<String> = raw
            .split(',')
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty())
            .collect();

        if needles.is_empty() {
            return pairs;
        }

        pairs
            .into_iter()
            .filter(|p| {
                let desc = p.description.to_lowercase();
                !needles.iter().any(|n| desc.contains(n))
            })
            .collect()
    }

    /// Discover all market types for a single league (PARALLEL)
    /// If cache is provided, only discovers markets not already in cache
    async fn discover_league(
        &self,
        config: &LeagueConfig,
        cache: Option<&DiscoveryCache>,
    ) -> DiscoveryResult {
        info!("🔍 Discovering {} markets...", config.league_code);

        if let Some(coin) = coin_config(config.league_code) {
            return self.discover_coin_15m(coin, cache).await;
        }

        // Discover all available market types
        let market_types = [MarketType::Moneyline, MarketType::Spread, MarketType::Total];

        let mut result = DiscoveryResult::default();
        for market_type in market_types.iter() {
            let series_list = self.get_series_for_type(config, *market_type);
            if series_list.is_empty() {
                continue;
            }
            let futures: Vec<_> = series_list
                .iter()
                .map(|series| self.discover_series(config, series, *market_type, cache))
                .collect();
            let series_results = futures_util::future::join_all(futures).await;

            let mut type_pairs: Vec<MarketPair> = Vec::new();
            for (series, pairs_result) in series_list.iter().zip(series_results.into_iter()) {
                match pairs_result {
                    Ok(pairs) => {
                        type_pairs.extend(pairs);
                    }
                    Err(e) => {
                        result.errors.push(format!(
                            "{} {} {}: {}",
                            config.league_code, market_type, series, e
                        ));
                    }
                }
            }

            let count = type_pairs.len();
            if count > 0 {
                info!(
                    "  ✅ {} {}: {} pairs",
                    config.league_code, market_type, count
                );
            }
            result.poly_matches += count;
            result.pairs.extend(type_pairs);
        }

        result
    }

    async fn discover_coin_15m(
        &self,
        coin: &'static CoinConfig,
        cache: Option<&DiscoveryCache>,
    ) -> DiscoveryResult {
        let league = coin.league;
        let mut result = DiscoveryResult::default();
        let window = current_coin_window(coin);

        if let Some(c) = cache {
            if c.pairs.iter().any(|p| {
                is_coin_pair(p, coin)
                    && p.kalshi_event_ticker
                        .eq_ignore_ascii_case(&window.kalshi_ticker)
            }) {
                if crate::config::discovery_logging_enabled() {
                    info!(
                        "  ⏩ Skipping {} {} (already in cache)",
                        league, window.kalshi_ticker
                    );
                }
                return result;
            }
        }

        if crate::config::discovery_logging_enabled() {
            info!(
                "  🔎 {} 15m window: Poly={} Kalshi={}",
                league, window.poly_slug, window.kalshi_ticker
            );
        }

        // Resolve Kalshi event/market ticker (prefer explicit market ticker from API).
        let mut kalshi_event_ticker = window.kalshi_ticker.clone();
        let mut kalshi_market_ticker = window.kalshi_ticker.clone();
        let mut kalshi_market: Option<KalshiMarket> = None;
        let mut kalshi_ready = false;
        {
            let _permit = self.kalshi_semaphore.acquire().await.ok();
            self.kalshi_limiter.until_ready().await;
        }
        match self.kalshi.get_events(coin.kalshi_series, 50).await {
            Ok(events) => {
                if let Some(event) = events
                    .iter()
                    .find(|e| e.event_ticker.eq_ignore_ascii_case(&window.kalshi_ticker))
                {
                    kalshi_event_ticker = event.event_ticker.clone();
                    {
                        let _permit = self.kalshi_semaphore.acquire().await.ok();
                        self.kalshi_limiter.until_ready().await;
                    }
                    match self.kalshi.get_markets(&kalshi_event_ticker).await {
                        Ok(markets) => {
                            if let Some(m) = markets
                                .iter()
                                .find(|m| m.ticker.eq_ignore_ascii_case(&kalshi_event_ticker))
                            {
                                kalshi_market_ticker = m.ticker.clone();
                                kalshi_market = Some(m.clone());
                                kalshi_ready = true;
                            } else if let Some(m) = markets.get(0) {
                                kalshi_market_ticker = m.ticker.clone();
                                kalshi_market = Some(m.clone());
                                kalshi_ready = true;
                                if crate::config::discovery_logging_enabled() {
                                    info!(
                                        "  ⚠️ {} event {} resolved to market {} (no exact ticker match)",
                                        league, kalshi_event_ticker, kalshi_market_ticker
                                    );
                                }
                            } else {
                                let msg = format!(
                                    "{league}: no markets found for event {}",
                                    kalshi_event_ticker
                                );
                                result.errors.push(msg.clone());
                                if crate::config::discovery_logging_enabled() {
                                    warn!("{}", msg);
                                }
                            }
                        }
                        Err(e) => {
                            let msg = format!(
                                "{league}: Kalshi markets lookup failed for {}: {}",
                                kalshi_event_ticker, e
                            );
                            result.errors.push(msg.clone());
                            if crate::config::discovery_logging_enabled() {
                                warn!("{}", msg);
                            }
                        }
                    }
                } else {
                    let msg = format!("{league}: Kalshi event not found: {}", window.kalshi_ticker);
                    result.errors.push(msg.clone());
                    if crate::config::discovery_logging_enabled() {
                        warn!("{}", msg);
                    }
                }
            }
            Err(e) => {
                let msg = format!("{league}: Kalshi events lookup failed: {}", e);
                result.errors.push(msg.clone());
                if crate::config::discovery_logging_enabled() {
                    warn!("{}", msg);
                }
            }
        }

        if !kalshi_ready {
            return result;
        }

        let _permit = self.gamma_semaphore.acquire().await.ok();
        tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
        match self.gamma.lookup_market(&window.poly_slug).await {
            Ok(Some(info)) => {
                let strike_check_enabled = std::env::var("BTC_STRIKE_CHECK")
                    .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                    .unwrap_or(true);
                let allow_missing = std::env::var("BTC_STRIKE_ALLOW_MISSING")
                    .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                    .unwrap_or(false);
                // Default: 1bp of the Kalshi strike so the tolerance scales from
                // BTC (~$1 at $100k, the old default) down to XRP/DOGE prices.
                let relative_default = kalshi_market
                    .as_ref()
                    .and_then(|m| m.floor_strike)
                    .map(|k| (k.abs() * COIN_STRIKE_TOLERANCE_BPS).max(f64::EPSILON))
                    .unwrap_or(1.0);
                let strike_tol = std::env::var("BTC_STRIKE_TOLERANCE")
                    .ok()
                    .and_then(|v| v.parse::<f64>().ok())
                    .unwrap_or(relative_default)
                    .max(0.0);

                if strike_check_enabled {
                    let kalshi_strike = kalshi_market.as_ref().and_then(|m| m.floor_strike);
                    let poly_strike = info.price_to_beat;
                    match (kalshi_strike, poly_strike) {
                        (Some(k), Some(p)) => {
                            let diff = (k - p).abs();
                            if diff > strike_tol {
                                let msg = format!(
                                    "{league}: strike mismatch (kalshi=${:.4} poly=${:.4} diff=${:.4} > tol=${:.4})",
                                    k, p, diff, strike_tol
                                );
                                result.errors.push(msg.clone());
                                warn!("{}", msg);
                                return result;
                            }
                        }
                        // Polymarket dropped the numeric "price to beat" from 15m
                        // crypto markets in 2026: the market now resolves against its
                        // own window-open price — the same reference Kalshi's strike
                        // pins — so the self-referential wording satisfies the check.
                        (Some(_), None) if info.strike_self_referential => {
                            if crate::config::discovery_logging_enabled() {
                                info!(
                                    "  ✓ {} strike check: Poly market is self-referential (resolves vs window open)",
                                    league
                                );
                            }
                        }
                        _ => {
                            if !allow_missing {
                                let msg = format!(
                                    "{league}: strike missing (kalshi={:?} poly={:?})",
                                    kalshi_strike, poly_strike
                                );
                                result.errors.push(msg.clone());
                                warn!("{}", msg);
                                return result;
                            }
                        }
                    }
                }

                result.pairs.push(MarketPair {
                    pair_id: format!("{}-{}-{}", league, window.poly_slug, window.kalshi_ticker)
                        .into(),
                    league: league.into(),
                    market_type: MarketType::Moneyline,
                    description: format!(
                        "{} 15m Up/Down (ends {})",
                        league.to_uppercase(),
                        window.end_label
                    )
                    .into(),
                    kalshi_event_ticker: kalshi_event_ticker.into(),
                    kalshi_market_ticker: kalshi_market_ticker.into(),
                    poly_slug: window.poly_slug.into(),
                    poly_yes_token: info.yes_token.into(),
                    poly_no_token: info.no_token.into(),
                    poly_fee_bps: info.taker_fee_bps,
                    line_value: None,
                    team_suffix: None,
                    kalshi_strike: kalshi_market.as_ref().and_then(|m| m.floor_strike),
                    poly_strike: info.price_to_beat,
                    poly_strike_self_referential: info.strike_self_referential,
                });
                result.poly_matches = 1;
            }
            Ok(None) => {
                let msg = format!("{league}: Polymarket slug not found: {}", window.poly_slug);
                result.errors.push(msg.clone());
                if crate::config::discovery_logging_enabled() {
                    warn!("{}", msg);
                }
            }
            Err(e) => {
                let msg = format!(
                    "{league}: Gamma lookup failed for {}: {}",
                    window.poly_slug, e
                );
                result.errors.push(msg.clone());
                if crate::config::discovery_logging_enabled() {
                    warn!("{}", msg);
                }
            }
        }

        result
    }

    pub async fn discover_coin_pair(
        &self,
        coin: &'static CoinConfig,
    ) -> Result<Option<MarketPair>> {
        let result = self.discover_coin_15m(coin, None).await;
        if !result.errors.is_empty() && crate::config::discovery_logging_enabled() {
            for err in &result.errors {
                warn!("{}", err);
            }
        }
        Ok(result.pairs.into_iter().next())
    }

    fn get_series_for_type(
        &self,
        config: &LeagueConfig,
        market_type: MarketType,
    ) -> Vec<&'static str> {
        match market_type {
            MarketType::Moneyline => {
                let mut series = Vec::with_capacity(1 + config.kalshi_series_game_extra.len());
                series.push(config.kalshi_series_game);
                series.extend(config.kalshi_series_game_extra.iter().copied());
                series
            }
            MarketType::Spread => {
                let mut series = Vec::new();
                if let Some(s) = config.kalshi_series_spread {
                    series.push(s);
                }
                series
            }
            MarketType::Total => {
                let mut series = Vec::new();
                if let Some(s) = config.kalshi_series_total {
                    series.push(s);
                }
                series
            }
            MarketType::Btts => {
                let mut series = Vec::new();
                if let Some(s) = config.kalshi_series_btts {
                    series.push(s);
                }
                series
            }
        }
    }

    /// Discover markets for a specific series (PARALLEL Kalshi + Gamma lookups)
    /// If cache is provided, skips markets already in cache
    async fn discover_series(
        &self,
        config: &LeagueConfig,
        series: &str,
        market_type: MarketType,
        cache: Option<&DiscoveryCache>,
    ) -> Result<Vec<MarketPair>> {
        // Fetch Kalshi events
        {
            let _permit = self
                .kalshi_semaphore
                .acquire()
                .await
                .map_err(|e| anyhow::anyhow!("semaphore closed: {}", e))?;
            self.kalshi_limiter.until_ready().await;
        }
        let events_limit: u32 = 100;
        let events = self.kalshi.get_events(series, events_limit).await?;
        if crate::config::discovery_logging_enabled() {
            info!(
                "  📥 Kalshi returned {} events for series {}",
                events.len(),
                series
            );
            for event in &events {
                info!("    📍 Event: {} ({})", event.event_ticker, event.title);
            }
        }

        // PHASE 2: Parallel market fetching
        let kalshi = self.kalshi.clone();
        let limiter = self.kalshi_limiter.clone();
        let semaphore = self.kalshi_semaphore.clone();

        let is_nfl_champ_series = is_nfl_championship_series(series);
        // Parse events first, filtering out unparseable ones and events outside the date window
        let days_ahead = crate::config::discovery_days_ahead();
        let mut allowed_dates: HashSet<String> = (0..days_ahead)
            .map(|offset| get_kalshi_date_offset(offset as i64))
            .collect();
        if allowed_dates.is_empty() {
            allowed_dates.insert(get_today_kalshi_date());
        }
        let parsed_events: Vec<_> = events
            .into_iter()
            .filter_map(|event| {
                if let Some(parsed) = parse_kalshi_event_ticker(&event.event_ticker) {
                    // Only include events within the lookahead window
                    if !allowed_dates.contains(&parsed.date) {
                        if crate::config::discovery_logging_enabled() {
                            info!(
                                "  ⏩ Skipping {} (date {} outside lookahead window)",
                                event.event_ticker, parsed.date
                            );
                        }
                        return None;
                    }
                    return Some((Some(parsed), event));
                }

                if is_nfl_champ_series {
                    return Some((None, event));
                }

                warn!("  ⚠️ Could not parse event ticker {}", event.event_ticker);
                None
            })
            .collect();

        // Doubleheaders (e.g. KBO) produce two Kalshi events on the same date with
        // the same teams, but Polymarket slugs carry no time component — pairing
        // either Kalshi event risks trading the WRONG GAME. Drop all duplicates.
        let mut date_team_counts: std::collections::HashMap<(String, String, String), u32> =
            std::collections::HashMap::new();
        for (parsed, _) in &parsed_events {
            if let Some(p) = parsed {
                *date_team_counts
                    .entry((p.date.clone(), p.team1.clone(), p.team2.clone()))
                    .or_insert(0) += 1;
            }
        }
        let parsed_events: Vec<_> = parsed_events
            .into_iter()
            .filter(|(parsed, event)| {
                if let Some(p) = parsed {
                    let dup = date_team_counts
                        .get(&(p.date.clone(), p.team1.clone(), p.team2.clone()))
                        .copied()
                        .unwrap_or(0)
                        > 1;
                    if dup {
                        warn!(
                            "  ⏩ Skipping {} (doubleheader: same date+teams maps to one Poly slug — ambiguous)",
                            event.event_ticker
                        );
                        return false;
                    }
                }
                true
            })
            .collect();

        // Execute market fetches with GLOBAL concurrency limit
        let market_results: Vec<_> = stream::iter(parsed_events)
            .map(|(parsed, event)| {
                let kalshi = kalshi.clone();
                let limiter = limiter.clone();
                let semaphore = semaphore.clone();
                let event_ticker = event.event_ticker.clone();
                async move {
                    let _permit = semaphore.acquire().await.ok();
                    // rate limit
                    limiter.until_ready().await;
                    let markets_result = kalshi.get_markets(&event_ticker).await;
                    (parsed, Arc::new(event), markets_result)
                }
            })
            .buffer_unordered(KALSHI_GLOBAL_CONCURRENCY * 2) // Allow some buffering, semaphore is the real limit
            .collect()
            .await;

        // Collect all (event, market) pairs
        let requires_cache_match = matches!(
            config.poly_prefix,
            "cbb" | "ncaaf" | "wnba" | "kbo" | "fifwc"
        );
        let mut event_markets: Vec<(
            ParsedKalshiTicker,
            Arc<KalshiEvent>,
            KalshiMarket,
            Option<Vec<String>>,
        )> = Vec::with_capacity(market_results.len() * 3);
        for (parsed, event, markets_result) in market_results {
            match markets_result {
                Ok(markets) => {
                    let mut parsed = match parsed {
                        Some(p) => p,
                        None => {
                            if !is_nfl_champ_series {
                                continue;
                            }
                            let date = match kalshi_date_from_event_start(&event) {
                                Some(d) => d,
                                None => {
                                    warn!(
                                        "  ⚠️ No event_start_time for {} - using today",
                                        event.event_ticker
                                    );
                                    get_today_kalshi_date()
                                }
                            };
                            if !allowed_dates.contains(&date) {
                                if crate::config::discovery_logging_enabled() {
                                    info!(
                                        "  ⏩ Skipping {} (date {} outside lookahead window)",
                                        event.event_ticker, date
                                    );
                                }
                                continue;
                            }
                            let mut uniq = HashSet::new();
                            for market in markets.iter() {
                                if let Some(sfx) = extract_team_suffix(&market.ticker) {
                                    if let Some(code) = extract_team_code_from_suffix(&sfx) {
                                        uniq.insert(code);
                                    }
                                }
                            }
                            let mut codes: Vec<String> = uniq.into_iter().collect();
                            codes.sort();
                            if codes.len() != 2 {
                                warn!(
                                    "  ⚠️ Could not derive two team codes for {}",
                                    event.event_ticker
                                );
                                continue;
                            }
                            ParsedKalshiTicker {
                                date,
                                team1: codes[0].clone(),
                                team2: codes[1].clone(),
                            }
                        }
                    };
                    if requires_cache_match {
                        if let Some((alt_team1, alt_team2)) = split_team_codes_with_cache(
                            &self.team_cache,
                            config.poly_prefix,
                            &event.event_ticker,
                        ) {
                            if parsed.team1 != alt_team1 || parsed.team2 != alt_team2 {
                                if crate::config::discovery_logging_enabled() {
                                    info!(
                                        "    🔁 Re-split {} teams: {}+{} -> {}+{}",
                                        event.event_ticker,
                                        parsed.team1,
                                        parsed.team2,
                                        alt_team1,
                                        alt_team2
                                    );
                                }
                                parsed.team1 = alt_team1;
                                parsed.team2 = alt_team2;
                            }
                        }
                    }
                    let ufc_codes =
                        if config.poly_prefix == "ufc" && market_type == MarketType::Moneyline {
                            let mut uniq = HashSet::new();
                            for market in markets.iter() {
                                if let Some(sfx) = extract_team_suffix(&market.ticker) {
                                    uniq.insert(sfx);
                                }
                            }
                            let mut codes: Vec<String> = uniq.into_iter().collect();
                            codes.sort();
                            if codes.len() == 2 {
                                Some(codes)
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                    let allow_moneyline_multi =
                        is_nfl_champ_series && market_type == MarketType::Moneyline;
                    if crate::config::discovery_logging_enabled() {
                        info!(
                            "  📋 Event {}: {} markets",
                            event.event_ticker,
                            markets.len()
                        );
                        for market in markets.iter() {
                            info!("    🎯 Market: {} ({})", market.ticker, market.title);
                        }
                    }
                    for market in markets {
                        // ------------------------------------------------------------
                        // US MONEYLINE DEDUP (critical)
                        // ------------------------------------------------------------
                        // Kalshi represents US winner markets as TWO separate binary markets
                        // per game: one for each team (ticker suffix like -BOS or -DEN).
                        // Polymarket, however, exposes a SINGLE two-outcome market per game.
                        // If we create *two* MarketPairs that both point at the same Polymarket
                        // token pair, one of those pairs will be "inverted" and will look like
                        // a massive fake arbitrage (because you're effectively comparing TeamA
                        // on Poly vs TeamB on Kalshi).
                        //
                        // Fix: for US leagues, only keep ONE Kalshi moneyline market per event.
                        // We choose the market whose suffix matches parsed.team1 (the first team
                        // in the event ticker), and treat YES=team1, NO=team2.
                        if market_type == MarketType::Moneyline
                            && matches!(
                                config.poly_prefix,
                                "nba" | "nfl" | "nhl" | "mlb" | "ncaaf" | "cbb" | "wnba" | "kbo"
                            )
                            && !allow_moneyline_multi
                        {
                            if let Some(sfx) = extract_team_suffix(&market.ticker) {
                                if crate::config::discovery_logging_enabled() {
                                    info!("      🔍 Team suffix: {} | parsed.team1: {} | parsed.team2: {}", sfx, parsed.team1, parsed.team2);
                                }
                                if sfx != parsed.team1 {
                                    if crate::config::discovery_logging_enabled() {
                                        info!("      ⏩ Skipping {} (team2 market, keeping only team1={})", market.ticker, parsed.team1);
                                    }
                                    continue;
                                } else {
                                    if crate::config::discovery_logging_enabled() {
                                        info!("      ✅ Keeping {} (team1 market)", market.ticker);
                                    }
                                }
                            } else {
                                // If there's no suffix, we can't safely align outcomes.
                                if crate::config::discovery_logging_enabled() {
                                    info!(
                                        "      ⏩ Skipping {} (no team suffix found)",
                                        market.ticker
                                    );
                                }
                                continue;
                            }
                        }

                        // US spreads: keep home side only (Kalshi can list both sides)
                        if market_type == MarketType::Spread
                            && matches!(
                                config.poly_prefix,
                                "nba" | "nfl" | "nhl" | "mlb" | "ncaaf" | "cbb"
                            )
                        {
                            let Some(sfx) = extract_team_suffix(&market.ticker) else {
                                if crate::config::discovery_logging_enabled() {
                                    info!(
                                        "      Skipping {} (no team suffix for spread)",
                                        market.ticker
                                    );
                                }
                                continue;
                            };
                            let Some(team_code) = extract_team_code_from_suffix(&sfx) else {
                                if crate::config::discovery_logging_enabled() {
                                    info!(
                                        "      Skipping {} (unparseable spread suffix: {})",
                                        market.ticker, sfx
                                    );
                                }
                                continue;
                            };
                            if team_code != parsed.team2 {
                                if crate::config::discovery_logging_enabled() {
                                    info!(
                                        "      Skipping {} (away spread; keeping home team={})",
                                        market.ticker, parsed.team2
                                    );
                                }
                                continue;
                            }
                        }

                        // Skip if already in cache
                        if let Some(c) = cache {
                            if c.has_ticker(&market.ticker) {
                                if crate::config::discovery_logging_enabled() {
                                    info!("      ⏩ Skipping {} (already in cache)", market.ticker);
                                }
                                continue;
                            }
                        }
                        if crate::config::discovery_logging_enabled() {
                            info!("      ✅ Queued for Polymarket lookup: {}", market.ticker);
                        }
                        event_markets.push((
                            parsed.clone(),
                            event.clone(),
                            market,
                            ufc_codes.clone(),
                        ));
                    }
                }
                Err(e) => {
                    warn!(
                        "  ⚠️ Failed to get markets for {}: {}",
                        event.event_ticker, e
                    );
                }
            }
        }

        // Parallel Gamma lookups with semaphore
        // For leagues that require strict team cache matching (like CBB with many teams),
        // skip markets where either team isn't in the cache

        let lookup_futures: Vec<_> = event_markets
            .into_iter()
            .filter_map(|(mut parsed, event, market, ufc_codes)| {
                // Check if both teams are in the cache (for leagues that require it)
                if requires_cache_match {
                    let mut has_team1 = self
                        .team_cache
                        .has_kalshi_team(config.poly_prefix, &parsed.team1);
                    let mut has_team2 = self
                        .team_cache
                        .has_kalshi_team(config.poly_prefix, &parsed.team2);

                    if !has_team1 || !has_team2 {
                        if let Some((alt_team1, alt_team2)) = split_team_codes_with_cache(
                            &self.team_cache,
                            config.poly_prefix,
                            &event.event_ticker,
                        ) {
                            if crate::config::discovery_logging_enabled() {
                                info!(
                                    "      🔁 Re-split {} teams: {}+{} -> {}+{}",
                                    event.event_ticker,
                                    parsed.team1,
                                    parsed.team2,
                                    alt_team1,
                                    alt_team2
                                );
                            }
                            parsed.team1 = alt_team1;
                            parsed.team2 = alt_team2;
                            has_team1 = self
                                .team_cache
                                .has_kalshi_team(config.poly_prefix, &parsed.team1);
                            has_team2 = self
                                .team_cache
                                .has_kalshi_team(config.poly_prefix, &parsed.team2);
                        }
                    }

                    if !has_team1 || !has_team2 {
                        if crate::config::discovery_logging_enabled() {
                            info!(
                                "      ⏩ Skipping {} (team not in cache: {}={} {}={})",
                                market.ticker, parsed.team1, has_team1, parsed.team2, has_team2
                            );
                        }
                        return None;
                    }
                }

                let allow_suffix_flip = (config.poly_prefix == "ufc"
                    && market_type == MarketType::Moneyline)
                    || (is_nfl_champ_series && market_type == MarketType::Moneyline);
                let (kalshi_team1, kalshi_team2) =
                    if config.poly_prefix == "ufc" && market_type == MarketType::Moneyline {
                        if let Some(codes) = ufc_codes.as_ref() {
                            if codes.len() == 2 {
                                (codes[0].clone(), codes[1].clone())
                            } else {
                                (parsed.team1.clone(), parsed.team2.clone())
                            }
                        } else {
                            (parsed.team1.clone(), parsed.team2.clone())
                        }
                    } else {
                        (parsed.team1.clone(), parsed.team2.clone())
                    };

                let team_override =
                    if config.poly_prefix == "ufc" && market_type == MarketType::Moneyline {
                        Some((kalshi_team1.as_str(), kalshi_team2.as_str()))
                    } else {
                        None
                    };

                let poly_slug = self.build_poly_slug(
                    config.poly_prefix,
                    &parsed,
                    market_type,
                    &market,
                    team_override,
                );
                let poly_slug_alt = if allow_suffix_flip {
                    let alt_slug = self.build_poly_slug(
                        config.poly_prefix,
                        &parsed,
                        market_type,
                        &market,
                        Some((kalshi_team2.as_str(), kalshi_team1.as_str())),
                    );
                    if alt_slug != poly_slug {
                        Some(alt_slug)
                    } else {
                        None
                    }
                } else {
                    None
                };
                if crate::config::discovery_logging_enabled() {
                    info!(
                        "    🔗 Built slug: {} for market: {}",
                        poly_slug, market.ticker
                    );
                    if let Some(alt_slug) = poly_slug_alt.as_ref() {
                        info!(
                            "    🔁 Alt slug: {} for market: {}",
                            alt_slug, market.ticker
                        );
                    }
                }

                let market_suffix = extract_team_suffix(&market.ticker);
                Some(GammaLookupTask {
                    event,
                    market,
                    poly_slug,
                    poly_slug_alt,
                    market_type,
                    league: config.league_code.to_string(),
                    kalshi_team1,
                    kalshi_team2,
                    market_suffix,
                    allow_suffix_flip,
                })
            })
            .collect();

        // Execute lookups in parallel
        let pairs: Vec<MarketPair> = stream::iter(lookup_futures)
            .map(|task| {
                let gamma = self.gamma.clone();
                let semaphore = self.gamma_semaphore.clone();
                async move {
                    let _permit = semaphore.acquire().await.ok()?;
                    // Add delay to avoid rate limits and eventual consistency issues
                    tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
                    let mut slug_used = task.poly_slug.clone();
                    let mut used_alt = false;
                    if crate::config::discovery_logging_enabled() {
                        info!(
                            "    🔍 Trying slug: {} for {}",
                            task.poly_slug, task.market.ticker
                        );
                    }
                    let mut lookup_result = gamma.lookup_market(&task.poly_slug).await;
                    if matches!(lookup_result, Ok(None)) {
                        if let Some(alt_slug) = task.poly_slug_alt.as_ref() {
                            if crate::config::discovery_logging_enabled() {
                                info!(
                                    "    🔁 Trying alt slug: {} for {}",
                                    alt_slug, task.market.ticker
                                );
                            }
                            lookup_result = gamma.lookup_market(alt_slug).await;
                            if matches!(lookup_result, Ok(Some(_))) {
                                slug_used = alt_slug.clone();
                                used_alt = true;
                            }
                        }
                    }
                    match lookup_result {
                        Ok(Some(info)) => {
                            if crate::config::discovery_logging_enabled() {
                                info!(
                                    "      ✅ MATCHED: {} -> yes={} no={} fee_bps={}",
                                    slug_used,
                                    &info.yes_token[..12],
                                    &info.no_token[..12],
                                    info.taker_fee_bps
                                );
                            }
                            let team_suffix = extract_team_suffix(&task.market.ticker);
                            let mut poly_yes_token = info.yes_token;
                            let mut poly_no_token = info.no_token;
                            if task.allow_suffix_flip && task.market_type == MarketType::Moneyline {
                                if let Some(sfx) = task.market_suffix.as_ref() {
                                    let kalshi_team2_for_slug = if used_alt {
                                        &task.kalshi_team1
                                    } else {
                                        &task.kalshi_team2
                                    };
                                    let suffix_code = extract_team_code_from_suffix(sfx)
                                        .unwrap_or_else(|| sfx.to_string());
                                    if sfx == kalshi_team2_for_slug
                                        || suffix_code == *kalshi_team2_for_slug
                                    {
                                        std::mem::swap(&mut poly_yes_token, &mut poly_no_token);
                                    }
                                }
                            }
                            Some(MarketPair {
                                pair_id: format!("{}-{}", slug_used, task.market.ticker).into(),
                                league: task.league.into(),
                                market_type: task.market_type,
                                description: format!(
                                    "{} - {}",
                                    task.event.title, task.market.title
                                )
                                .into(),
                                kalshi_event_ticker: task.event.event_ticker.clone().into(),
                                kalshi_market_ticker: task.market.ticker.into(),
                                poly_slug: slug_used.into(),
                                poly_yes_token: poly_yes_token.into(),
                                poly_no_token: poly_no_token.into(),
                                poly_fee_bps: info.taker_fee_bps,
                                line_value: task.market.floor_strike,
                                team_suffix: team_suffix.map(|s| s.into()),
                                kalshi_strike: None,
                                poly_strike: None,
                                poly_strike_self_referential: false,
                            })
                        }
                        Ok(None) => {
                            if crate::config::discovery_logging_enabled() {
                                info!("      ❌ NOT FOUND on Polymarket: {}", task.poly_slug);
                                if let Some(alt_slug) = task.poly_slug_alt.as_ref() {
                                    info!("      ❌ NOT FOUND on Polymarket (alt): {}", alt_slug);
                                }
                            }
                            None
                        }
                        Err(e) => {
                            if crate::config::discovery_logging_enabled() {
                                warn!("      ⚠️ Gamma lookup failed for {}: {}", task.poly_slug, e);
                            }
                            None
                        }
                    }
                }
            })
            .buffer_unordered(GAMMA_CONCURRENCY)
            .filter_map(|x| async { x })
            .collect()
            .await;

        Ok(pairs)
    }

    /// Build Polymarket slug from Kalshi event data
    fn build_poly_slug(
        &self,
        poly_prefix: &str,
        parsed: &ParsedKalshiTicker,
        market_type: MarketType,
        market: &KalshiMarket,
        team_override: Option<(&str, &str)>,
    ) -> String {
        let (kalshi_team1, kalshi_team2) = match team_override {
            Some((t1, t2)) => (t1, t2),
            None => (parsed.team1.as_str(), parsed.team2.as_str()),
        };

        // Convert Kalshi team codes to Polymarket codes using cache
        let poly_team1 = self
            .team_cache
            .kalshi_to_poly(poly_prefix, kalshi_team1)
            .unwrap();
        let poly_team2 = self
            .team_cache
            .kalshi_to_poly(poly_prefix, kalshi_team2)
            .unwrap();

        tracing::debug!(
            "    📝 Team mapping: {} → {} | {} → {}",
            kalshi_team1,
            poly_team1,
            kalshi_team2,
            poly_team2
        );

        // Convert date from "25DEC27" to "2025-12-27"
        let date_str = kalshi_date_to_iso(&parsed.date);

        // Base slug: league-team1-team2-date
        let base = format!("{}-{}-{}-{}", poly_prefix, poly_team1, poly_team2, date_str);

        match market_type {
            MarketType::Moneyline => {
                // Polymarket US sports moneylines (NBA/NFL/NHL/MLB/CFB) are typically a *single* market per game
                // with two outcomes (team A / team B). In that case, the slug does NOT include an outcome suffix.
                //
                // European soccer moneylines are often modeled as separate yes/no markets per outcome (team/draw),
                // where the slug *does* include an outcome suffix.
                //
                // If we incorrectly append a suffix for US sports, Gamma lookups will miss every moneyline.
                let is_us_moneyline = matches!(
                    poly_prefix,
                    "nba" | "nfl" | "nhl" | "mlb" | "ncaaf" | "cbb" | "ufc" | "wnba" | "kbo"
                );
                if is_us_moneyline {
                    return base;
                }

                if let Some(suffix) = extract_team_suffix(&market.ticker) {
                    let s = suffix.to_lowercase();

                    // US sports moneyline markets sometimes use numeric/opaque suffixes (e.g. "-1", "-2").
                    // In that case, don't treat the suffix as a team identifier.
                    if s.chars().all(|c| c.is_ascii_digit()) || s == "yes" || s == "no" {
                        base
                    } else if s == "tie" {
                        format!("{}-draw", base)
                    } else {
                        let poly_suffix = self
                            .team_cache
                            .kalshi_to_poly(poly_prefix, &suffix)
                            .unwrap_or_else(|| s);
                        format!("{}-{}", base, poly_suffix)
                    }
                } else {
                    base
                }
            }
            MarketType::Spread => {
                let is_us_spread =
                    matches!(poly_prefix, "nba" | "nfl" | "nhl" | "mlb" | "ncaaf" | "cbb");
                if let Some(floor) = market.floor_strike {
                    let floor_str = format!("{:.1}", floor.abs()).replace(".", "pt");
                    if is_us_spread {
                        let mut side: Option<&'static str> = None;
                        if let Some(suffix) = extract_team_suffix(&market.ticker) {
                            if let Some(team_code) = extract_team_code_from_suffix(&suffix) {
                                if team_code == parsed.team2 {
                                    side = Some("home");
                                } else if team_code == parsed.team1 {
                                    side = Some("away");
                                }
                            }
                        }
                        if let Some(side) = side {
                            return format!("{}-spread-{}-{}", base, side, floor_str);
                        }
                    }
                    format!("{}-spread-{}", base, floor_str)
                } else {
                    format!("{}-spread", base)
                }
            }
            MarketType::Total => {
                if let Some(floor) = market.floor_strike {
                    let floor_str = format!("{:.1}", floor).replace(".", "pt");
                    format!("{}-total-{}", base, floor_str)
                } else {
                    format!("{}-total", base)
                }
            }
            MarketType::Btts => {
                format!("{}-btts", base)
            }
        }
    }
}

// === Helpers ===

#[derive(Debug, Clone)]
pub(crate) struct BtcWindow {
    pub start_ts: i64,
    pub poly_slug: String,
    pub kalshi_ticker: String,
    pub end_label: String,
}

fn coin_enabled(leagues: &[&str], coin: &CoinConfig) -> bool {
    leagues.is_empty() || leagues.iter().any(|l| l.eq_ignore_ascii_case(coin.league))
}

fn any_coin_enabled(leagues: &[&str]) -> bool {
    COIN_CONFIGS.iter().any(|c| coin_enabled(leagues, c))
}

fn is_coin_pair(pair: &MarketPair, coin: &CoinConfig) -> bool {
    pair.league.as_ref().eq_ignore_ascii_case(coin.league)
}

/// Prune all enabled coins' pairs to their current 15m windows.
/// Returns (any_removed, every_enabled_coin_has_a_current_pair).
fn retain_coin_pairs_to_current_windows(
    leagues: &[&str],
    pairs: &mut Vec<MarketPair>,
) -> (bool, bool) {
    let mut any_removed = false;
    let mut all_current = true;
    for coin in COIN_CONFIGS {
        if !coin_enabled(leagues, coin) {
            continue;
        }
        let window = current_coin_window(coin);
        let (removed, has_current) = retain_coin_pairs_to_window(pairs, coin, &window);
        any_removed |= removed;
        all_current &= has_current;
    }
    (any_removed, all_current)
}

fn retain_coin_pairs_to_window(
    pairs: &mut Vec<MarketPair>,
    coin: &CoinConfig,
    window: &BtcWindow,
) -> (bool, bool) {
    let before = pairs.len();
    let mut has_current = false;
    pairs.retain(|p| {
        if is_coin_pair(p, coin) {
            let keep = p
                .kalshi_event_ticker
                .eq_ignore_ascii_case(&window.kalshi_ticker);
            if keep {
                has_current = true;
            }
            keep
        } else {
            true
        }
    });
    (pairs.len() != before, has_current)
}

pub(crate) fn current_coin_window(coin: &CoinConfig) -> BtcWindow {
    let now = Utc::now();
    let start_ts = now.timestamp() - (now.timestamp().rem_euclid(COIN_WINDOW_SECS));
    let start = Utc
        .timestamp_opt(start_ts, 0)
        .single()
        .unwrap_or_else(Utc::now);
    coin_window_from_start(coin, start)
}

fn coin_window_from_start(coin: &CoinConfig, start: chrono::DateTime<Utc>) -> BtcWindow {
    let start_ts = start.timestamp();
    let end = start + ChronoDuration::minutes(15);
    let end_label = format_kalshi_btc_end_label(end);
    BtcWindow {
        start_ts,
        poly_slug: format!("{}-updown-15m-{}", coin.league, start_ts),
        kalshi_ticker: format!("{}-{}", coin.kalshi_series, end_label),
        end_label,
    }
}

fn format_kalshi_btc_end_label(end_utc: chrono::DateTime<Utc>) -> String {
    let offset = eastern_offset_for_utc(end_utc);
    let local = end_utc.with_timezone(&offset);
    let year = local.year() % 100;
    let month = match local.month() {
        1 => "JAN",
        2 => "FEB",
        3 => "MAR",
        4 => "APR",
        5 => "MAY",
        6 => "JUN",
        7 => "JUL",
        8 => "AUG",
        9 => "SEP",
        10 => "OCT",
        11 => "NOV",
        12 => "DEC",
        _ => "JAN",
    };
    let day = local.day();
    let hour = local.hour();
    let minute = local.minute();
    format!("{:02}{}{:02}{:02}{:02}", year, month, day, hour, minute)
}

fn eastern_offset_for_utc(dt: chrono::DateTime<Utc>) -> FixedOffset {
    let year = dt.year();
    let dst_start = us_eastern_dst_start_utc(year);
    let dst_end = us_eastern_dst_end_utc(year);
    if dt >= dst_start && dt < dst_end {
        FixedOffset::west_opt(4 * 3600).unwrap()
    } else {
        FixedOffset::west_opt(5 * 3600).unwrap()
    }
}

fn us_eastern_dst_start_utc(year: i32) -> chrono::DateTime<Utc> {
    let date = nth_weekday_of_month(year, 3, Weekday::Sun, 2);
    let local = NaiveDateTime::new(date, NaiveTime::from_hms_opt(2, 0, 0).unwrap());
    let utc_naive = local + ChronoDuration::hours(5);
    Utc.from_utc_datetime(&utc_naive)
}

fn us_eastern_dst_end_utc(year: i32) -> chrono::DateTime<Utc> {
    let date = nth_weekday_of_month(year, 11, Weekday::Sun, 1);
    let local = NaiveDateTime::new(date, NaiveTime::from_hms_opt(2, 0, 0).unwrap());
    let utc_naive = local + ChronoDuration::hours(4);
    Utc.from_utc_datetime(&utc_naive)
}

fn nth_weekday_of_month(year: i32, month: u32, weekday: Weekday, nth: u32) -> NaiveDate {
    let first = NaiveDate::from_ymd_opt(year, month, 1).unwrap();
    let first_weekday = first.weekday().num_days_from_sunday();
    let target_weekday = weekday.num_days_from_sunday();
    let offset = (7 + target_weekday - first_weekday) % 7;
    let day = 1 + offset + 7 * (nth.saturating_sub(1));
    NaiveDate::from_ymd_opt(year, month, day).unwrap()
}

#[derive(Debug, Clone)]
struct ParsedKalshiTicker {
    date: String,  // "25DEC27"
    team1: String, // "CFC"
    team2: String, // "AVL"
}

/// Parse Kalshi event ticker like "KXEPLGAME-25DEC27CFCAVL" or "KXNCAAFGAME-25DEC27M-OHFRES"
fn parse_kalshi_event_ticker(ticker: &str) -> Option<ParsedKalshiTicker> {
    let parts: Vec<&str> = ticker.split('-').collect();
    if parts.len() < 2 {
        return None;
    }

    let series = parts[0];

    // Handle two formats:
    // 1. "KXEPLGAME-25DEC27CFCAVL" - date+teams in parts[1]
    // 2. "KXNCAAFGAME-25DEC27M-OHFRES" - date in parts[1], teams in parts[2]
    let (date, teams_part) = if parts.len() >= 3 && parts[2].len() >= 4 {
        // Format 2: 3-part ticker with separate teams section
        // parts[1] is like "25DEC27M" (date + optional suffix)
        let date_part = parts[1];
        let date = if date_part.len() >= 7 {
            date_part[..7].to_uppercase()
        } else {
            return None;
        };
        (date, parts[2])
    } else {
        // Format 1: 2-part ticker with combined date+teams
        let date_teams = parts[1];
        // Minimum: 7 (date) + 2 + 2 (min team codes) = 11
        if date_teams.len() < 11 {
            return None;
        }
        let date = date_teams[..7].to_uppercase();
        let mut teams = &date_teams[7..];
        // Some series (e.g. KXKBOGAME-26JUN140400SSGSAM) embed a 4-digit start
        // time between the date and the team codes. Team codes never start with
        // a digit, so strip leading digits.
        teams = teams.trim_start_matches(|c: char| c.is_ascii_digit());
        if teams.len() < 4 {
            return None;
        }
        (date, teams)
    };

    // Split team codes - try to find the best split point
    // Team codes range from 2-4 chars (e.g., OM, CFC, FRES)
    let (team1, team2) = split_team_codes_for_series(series, teams_part);

    Some(ParsedKalshiTicker { date, team1, team2 })
}

fn is_nfl_championship_series(series: &str) -> bool {
    let upper = series.to_ascii_uppercase();
    upper.contains("AFCCHAMP") || upper.contains("NFCCHAMP")
}

fn kalshi_date_from_event_start(event: &KalshiEvent) -> Option<String> {
    if let Some(ts) = event.event_start_time_ts {
        if let Some(date) = kalshi_date_from_epoch(ts) {
            return Some(date);
        }
    }
    if let Some(val) = event.event_start_time.as_ref() {
        if let Some(ts) = val.as_i64() {
            if let Some(date) = kalshi_date_from_epoch(ts) {
                return Some(date);
            }
        }
        if let Some(s) = val.as_str() {
            if let Ok(ts) = s.parse::<i64>() {
                if let Some(date) = kalshi_date_from_epoch(ts) {
                    return Some(date);
                }
            }
            if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
                return Some(kalshi_date_from_datetime(dt.with_timezone(&Utc)));
            }
        }
    }
    None
}

fn kalshi_date_from_epoch(ts: i64) -> Option<String> {
    let secs = if ts > 1_000_000_000_000 {
        ts / 1000
    } else {
        ts
    };
    let dt = Utc.timestamp_opt(secs, 0).single()?;
    Some(kalshi_date_from_datetime(dt))
}

fn kalshi_date_from_datetime(dt: chrono::DateTime<Utc>) -> String {
    let year = dt.year() % 100;
    let month = match dt.month() {
        1 => "JAN",
        2 => "FEB",
        3 => "MAR",
        4 => "APR",
        5 => "MAY",
        6 => "JUN",
        7 => "JUL",
        8 => "AUG",
        9 => "SEP",
        10 => "OCT",
        11 => "NOV",
        12 => "DEC",
        _ => "JAN",
    };
    let day = dt.day();
    format!("{:02}{}{:02}", year, month, day)
}

/// Split team codes with league-aware rules.
/// US pro leagues (NBA/NFL/NHL/MLB) use 2-3 letter team codes in tickers.
fn split_team_codes_for_series(series: &str, teams: &str) -> (String, String) {
    let upper_series = series.to_ascii_uppercase();
    let is_us_pro = upper_series.contains("NBA")
        || upper_series.contains("NFL")
        || upper_series.contains("NHL")
        || upper_series.contains("MLB");
    let is_ufc = upper_series.contains("UFC");

    if is_ufc {
        match teams.len() {
            6 => return (teams[..3].to_uppercase(), teams[3..].to_uppercase()),
            7 => {
                let a = teams[..4].to_uppercase();
                let b = teams[4..].to_uppercase();
                let c = teams[..3].to_uppercase();
                let d = teams[3..].to_uppercase();
                let a_has_digit = a.chars().any(|ch| ch.is_ascii_digit());
                let d_has_digit = d.chars().any(|ch| ch.is_ascii_digit());
                if a_has_digit && !d_has_digit {
                    return (a, b);
                }
                if d_has_digit && !a_has_digit {
                    return (c, d);
                }
                return (a, b);
            }
            8 => return (teams[..4].to_uppercase(), teams[4..].to_uppercase()),
            _ => {}
        }
    }

    if is_us_pro {
        // US pro leagues use variable-length codes (2-3 letters per team)
        // Examples: LACNE (LAC+NE), BUFJAC (BUF+JAC), SFPHI (SF+PHI)

        // For 5-character strings, we need to determine if it's 2+3 or 3+2
        if teams.len() == 5 {
            let first_two = teams[..2].to_uppercase();
            let first_three = teams[..3].to_uppercase();
            let last_two = teams[3..].to_uppercase();
            let last_three = teams[2..].to_uppercase();

            // Check if last 2 chars are a known 2-letter code (NE, LA, SF, etc.)
            // This handles LACNE -> LAC + NE
            if is_likely_two_letter_code(&last_two) {
                return (first_three, last_two);
            }

            // Check if first 2 chars are a known 2-letter code
            // This handles SFPHI -> SF + PHI
            if is_likely_two_letter_code(&first_two) && !is_likely_two_letter_code(&last_two) {
                return (first_two, last_three);
            }

            // Default: 3+2 (most common for NFL)
            return (first_three, last_two);
        }

        // For 6-character strings, default to 3+3
        if teams.len() == 6 {
            return (teams[..3].to_uppercase(), teams[3..].to_uppercase());
        }
    }

    split_team_codes(teams)
}

/// Split a combined team string into two team codes
/// Tries multiple split strategies based on string length
fn split_team_codes(teams: &str) -> (String, String) {
    let len = teams.len();

    // For 6 chars, could be 3+3, 2+4, or 4+2
    // For 5 chars, could be 2+3 or 3+2
    // For 4 chars, must be 2+2
    // For 7 chars, could be 3+4 or 4+3
    // For 8 chars, could be 4+4, 3+5, 5+3

    match len {
        4 => (teams[..2].to_uppercase(), teams[2..].to_uppercase()),
        5 => {
            // Prefer 2+3 (common for OM+ASM, OL+PSG)
            (teams[..2].to_uppercase(), teams[2..].to_uppercase())
        }
        6 => {
            // Check if it looks like 2+4 pattern (e.g., OHFRES = OH+FRES)
            // Common 2-letter codes: OM, OL, OH, SF, LA, NY, KC, TB, etc.
            let first_two = &teams[..2].to_uppercase();
            if is_likely_two_letter_code(first_two) {
                (first_two.clone(), teams[2..].to_uppercase())
            } else {
                // Default to 3+3
                (teams[..3].to_uppercase(), teams[3..].to_uppercase())
            }
        }
        7 => {
            // Could be 3+4 or 4+3 - prefer 3+4
            (teams[..3].to_uppercase(), teams[3..].to_uppercase())
        }
        _ if len >= 8 => {
            // 4+4 or longer
            (teams[..4].to_uppercase(), teams[4..].to_uppercase())
        }
        _ => {
            let mid = len / 2;
            (teams[..mid].to_uppercase(), teams[mid..].to_uppercase())
        }
    }
}

/// Attempt a cache-aware split for ambiguous team codes.
/// Returns a split only if both teams exist in the cache.
fn split_team_codes_with_cache(
    team_cache: &TeamCache,
    poly_prefix: &str,
    event_ticker: &str,
) -> Option<(String, String)> {
    let teams = extract_teams_part_from_ticker(event_ticker)?;
    let len = teams.len();

    // Only consider 2-4 char team codes for cache-aware splits.
    for left_len in 2..=4 {
        let right_len = len.saturating_sub(left_len);
        if right_len < 2 || right_len > 4 {
            continue;
        }
        let left = teams[..left_len].to_uppercase();
        let right = teams[left_len..].to_uppercase();
        if team_cache.has_kalshi_team(poly_prefix, &left)
            && team_cache.has_kalshi_team(poly_prefix, &right)
        {
            return Some((left, right));
        }
    }

    None
}

/// Extract the raw team code section from a Kalshi event ticker.
fn extract_teams_part_from_ticker(ticker: &str) -> Option<String> {
    let parts: Vec<&str> = ticker.split('-').collect();
    if parts.len() < 2 {
        return None;
    }

    if parts.len() >= 3 && parts[2].len() >= 4 {
        return Some(parts[2].to_uppercase());
    }

    let date_teams = parts[1];
    if date_teams.len() < 11 {
        return None;
    }
    Some(date_teams[7..].to_uppercase())
}

/// Check if a 2-letter code is a known/likely team abbreviation
fn is_likely_two_letter_code(code: &str) -> bool {
    matches!(
        code,
        // European football (Ligue 1, etc.)
        "OM" | "OL" | "FC" |
        // College / special cases
        "OH" |
        // US Sports 2-letter codes (NFL/NBA)
        "LA" | "SF" | "NY" | "KC" | "TB" | "NO" | "NE" | "GB" |
        // Generic short codes
        "BC" | "SC" | "AC" | "AS" | "US"
    )
}

/// Get today's date in Kalshi format "26JAN15"
fn get_today_kalshi_date() -> String {
    let today = Local::now();
    let year = today.year() % 100; // Get last 2 digits
    let month = match today.month() {
        1 => "JAN",
        2 => "FEB",
        3 => "MAR",
        4 => "APR",
        5 => "MAY",
        6 => "JUN",
        7 => "JUL",
        8 => "AUG",
        9 => "SEP",
        10 => "OCT",
        11 => "NOV",
        12 => "DEC",
        _ => "JAN",
    };
    let day = today.day();
    format!("{:02}{}{:02}", year, month, day)
}

/// Get a date in Kalshi format "26JAN15" offset from today.
fn get_kalshi_date_offset(days_ahead: i64) -> String {
    let target = Local::now() + ChronoDuration::days(days_ahead);
    let year = target.year() % 100;
    let month = match target.month() {
        1 => "JAN",
        2 => "FEB",
        3 => "MAR",
        4 => "APR",
        5 => "MAY",
        6 => "JUN",
        7 => "JUL",
        8 => "AUG",
        9 => "SEP",
        10 => "OCT",
        11 => "NOV",
        12 => "DEC",
        _ => "JAN",
    };
    let day = target.day();
    format!("{:02}{}{:02}", year, month, day)
}

/// Convert Kalshi date "25DEC27" to ISO "2025-12-27"
fn kalshi_date_to_iso(kalshi_date: &str) -> String {
    if kalshi_date.len() != 7 {
        return kalshi_date.to_string();
    }

    let year = format!("20{}", &kalshi_date[..2]);
    let month = match &kalshi_date[2..5].to_uppercase()[..] {
        "JAN" => "01",
        "FEB" => "02",
        "MAR" => "03",
        "APR" => "04",
        "MAY" => "05",
        "JUN" => "06",
        "JUL" => "07",
        "AUG" => "08",
        "SEP" => "09",
        "OCT" => "10",
        "NOV" => "11",
        "DEC" => "12",
        _ => "01",
    };
    let day = &kalshi_date[5..7];

    format!("{}-{}-{}", year, month, day)
}

/// Extract team suffix from market ticker (e.g., "KXEPLGAME-25DEC27CFCAVL-CFC" -> "CFC")
fn extract_team_suffix(ticker: &str) -> Option<String> {
    let mut splits = ticker.splitn(3, '-');
    splits.next()?; // series
    splits.next()?; // event
    splits.next().map(|s| s.to_uppercase())
}

/// Extract leading team code from a Kalshi market suffix (e.g., "BOS10" -> "BOS")
fn extract_team_code_from_suffix(suffix: &str) -> Option<String> {
    let mut code = String::new();
    for ch in suffix.chars() {
        if ch.is_ascii_alphabetic() {
            code.push(ch);
        } else {
            break;
        }
    }
    if code.is_empty() {
        None
    } else {
        Some(code.to_uppercase())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_kalshi_ticker() {
        let parsed = parse_kalshi_event_ticker("KXEPLGAME-25DEC27CFCAVL").unwrap();
        assert_eq!(parsed.date, "25DEC27");
        assert_eq!(parsed.team1, "CFC");
        assert_eq!(parsed.team2, "AVL");
    }

    #[test]
    fn test_kalshi_date_to_iso() {
        assert_eq!(kalshi_date_to_iso("25DEC27"), "2025-12-27");
        assert_eq!(kalshi_date_to_iso("25JAN01"), "2025-01-01");
    }

    #[test]
    fn test_coin_window_format() {
        let start = Utc.with_ymd_and_hms(2026, 1, 30, 23, 15, 0).unwrap();
        let window = coin_window_from_start(coin_config("btc").unwrap(), start);
        assert_eq!(window.poly_slug, "btc-updown-15m-1769814900");
        assert_eq!(window.kalshi_ticker, "KXBTC15M-26JAN301830");

        let window = coin_window_from_start(coin_config("eth").unwrap(), start);
        assert_eq!(window.poly_slug, "eth-updown-15m-1769814900");
        assert_eq!(window.kalshi_ticker, "KXETH15M-26JAN301830");
        assert!(coin_config("nba").is_none());
    }

    #[test]
    fn test_parse_kbo_ticker_strips_embedded_start_time() {
        // KBO tickers embed a 4-digit start time between date and teams
        let parsed = parse_kalshi_event_ticker("KXKBOGAME-26JUN140400SSGSAM").unwrap();
        assert_eq!(parsed.date, "26JUN14");
        assert_eq!(parsed.team1, "SSG");
        assert_eq!(parsed.team2, "SAM");
        // Too few team chars after stripping the time → unparseable, not a panic
        assert!(parse_kalshi_event_ticker("KXKBOGAME-26JUN140400SS").is_none());
    }

    #[test]
    fn test_parse_new_league_tickers() {
        let parsed = parse_kalshi_event_ticker("KXWNBAGAME-26JUN11CHIIND").unwrap();
        assert_eq!(parsed.date, "26JUN11");
        assert_eq!(parsed.team1, "CHI");
        assert_eq!(parsed.team2, "IND");

        let parsed = parse_kalshi_event_ticker("KXWCGAME-26JUN11MEXRSA").unwrap();
        assert_eq!(parsed.date, "26JUN11");
        assert_eq!(parsed.team1, "MEX");
        assert_eq!(parsed.team2, "RSA");
    }
}
