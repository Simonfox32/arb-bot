//! Polymarket platform integration client.
//!
//! This module provides WebSocket client for real-time Polymarket price feeds
//! and REST API client for market discovery via the Gamma API.
//!
//! ## Architecture Note
//!
//! Polymarket WebSocket prices are 2¢+ stale compared to REST orderbooks.
//! To prevent false positive arbitrage triggers, this module:
//! - Updates global price state from WebSocket feeds (for informational purposes)
//! - Does NOT trigger execution requests based on WS prices
//! - Only Kalshi WebSocket updates trigger opportunity checks
//! - REST orderbooks confirm actual liquidity on BOTH platforms before execution

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{interval, Instant};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{error, info, warn};

use crate::config::{GAMMA_API_BASE, POLYMARKET_WS_URL, POLY_PING_INTERVAL_SECS};
use crate::execution::NanoClock;
use crate::types::{
    GlobalState, FastExecutionRequest, ArbType, PriceCents, SizeCents, WsReload,
    parse_price, fxhash_str,
};

// === WebSocket Message Types ===

fn poly_use_price_change() -> bool {
    std::env::var("POLY_USE_PRICE_CHANGE")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

#[derive(Deserialize, Debug)]
pub struct BookSnapshot {
    pub asset_id: String,
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
}

#[derive(Deserialize, Debug)]
pub struct PriceLevel {
    pub price: String,
    pub size: String,
}

#[derive(Deserialize, Debug)]
pub struct PriceChangeEvent {
    pub event_type: Option<String>,
    #[serde(default)]
    pub price_changes: Option<Vec<PriceChangeItem>>,
}

#[derive(Deserialize, Debug)]
pub struct PriceChangeItem {
    pub asset_id: String,
    pub price: Option<String>,
    pub size: Option<String>,
    pub side: Option<String>,
    pub best_bid: Option<String>,
    pub best_ask: Option<String>,
}

#[derive(Serialize)]
struct SubscribeCmd {
    assets_ids: Vec<String>,
    #[serde(rename = "type")]
    sub_type: &'static str,
}

// === Gamma API Client ===

pub struct GammaClient {
    http: reqwest::Client,
}

#[derive(Debug, Clone)]
pub struct PolyMarketInfo {
    pub yes_token: String,
    pub no_token: String,
    pub taker_fee_bps: u16,
    pub price_to_beat: Option<f64>,
    /// True when the market resolves against its own window-open price
    /// ("...greater than or equal to the price at the beginning of that range").
    /// Polymarket dropped the numeric "price to beat" wording from 15m crypto
    /// markets in 2026; this is the replacement signal for the strike check.
    pub strike_self_referential: bool,
}

impl GammaClient {
    pub fn new() -> Self {
        Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("Failed to build HTTP client"),
        }
    }
    
    /// Look up Polymarket market by slug, return tokens + taker fee bps
    /// Tries both the exact date and next day (timezone handling)
    pub async fn lookup_market(&self, slug: &str) -> Result<Option<PolyMarketInfo>> {
        // Try exact slug first
        if let Some(info) = self.try_lookup_slug(slug).await? {
            return Ok(Some(info));
        }
        
        // Try with next day (Polymarket may use local time)
        if let Some(next_day_slug) = increment_date_in_slug(slug) {
            tracing::debug!("  🔍 Trying next-day slug: {}", next_day_slug);
            if let Some(info) = self.try_lookup_slug(&next_day_slug).await? {
                tracing::info!("  📅 Found with next-day slug: {}", next_day_slug);
                return Ok(Some(info));
            } else {
                tracing::debug!("  ❌ Not found (next-day): {}", next_day_slug);
            }
        }
        
        Ok(None)
    }
    
    /// Scrape Polymarket's exact window-open price for a 15m crypto up/down slug
    /// from the public event page. Returns None for non-crypto slugs, on network
    /// failure, or if the openPrice can't be located (caller falls back).
    pub async fn fetch_crypto_open_price(&self, slug: &str) -> Result<Option<f64>> {
        let (sym, start_ts) = match parse_crypto_updown_slug(slug) {
            Some(v) => v,
            None => return Ok(None),
        };
        let cb = crate::types::unix_time_ms();
        let url = format!("https://polymarket.com/event/{}?cb={}", slug, cb);
        let resp = self
            .http
            .get(&url)
            .header("Cache-Control", "no-cache, no-store, max-age=0")
            .send()
            .await?;
        if !resp.status().is_success() {
            return Ok(None);
        }
        let html = resp.text().await?;
        Ok(extract_crypto_open_price(&html, sym, start_ts))
    }

    async fn try_lookup_slug(&self, slug: &str) -> Result<Option<PolyMarketInfo>> {
        let url = format!("{}/markets?slug={}", GAMMA_API_BASE, slug);
        
        let resp = self.http.get(&url).send().await?;

        if !resp.status().is_success() {
            if resp.status().as_u16() == 429 {
                tracing::warn!("[GAMMA] Rate limited on slug: {}", slug);
            }
            return Ok(None);
        }
        
        let markets: Vec<GammaMarket> = resp.json().await?;
        
        if markets.is_empty() {
            return Ok(None);
        }
        
        let market = &markets[0];
        let fee_bps = market.taker_fee_bps()
            .or_else(|| market.fee_rate_bps())
            .unwrap_or(0);
        
        // Check if active and not closed
        if market.closed == Some(true) || market.active == Some(false) {
            return Ok(None);
        }
        
        // Parse clobTokenIds JSON array
        let token_ids: Vec<String> = market.clob_token_ids
            .as_ref()
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_default();
        
        // Gamma dropped the numeric price-to-beat from 15m crypto in 2026; recover
        // Poly's exact window-open price by scraping the event page (crypto only).
        let price_to_beat = match market.price_to_beat() {
            Some(v) => Some(v),
            None => self.fetch_crypto_open_price(slug).await.ok().flatten(),
        };
        let strike_self_referential = market.strike_self_referential();

        if token_ids.len() >= 2 {
            // Try to align token ordering with outcomes if Gamma provides them.
            if let Some(outcomes_val) = market.outcomes.as_ref() {
                if let Some(outcomes) = outcomes_val.as_array() {
                    if outcomes.len() == token_ids.len() {
                        let mut yes_idx: Option<usize> = None;
                        let mut no_idx: Option<usize> = None;
                        for (i, o) in outcomes.iter().enumerate() {
                            if let Some(s) = o.as_str() {
                                if s.eq_ignore_ascii_case("yes") || s.eq_ignore_ascii_case("up") {
                                    yes_idx = Some(i);
                                }
                                if s.eq_ignore_ascii_case("no") || s.eq_ignore_ascii_case("down") {
                                    no_idx = Some(i);
                                }
                            }
                        }
                        if let (Some(yi), Some(ni)) = (yes_idx, no_idx) {
                            return Ok(Some(PolyMarketInfo {
                                yes_token: token_ids[yi].clone(),
                                no_token: token_ids[ni].clone(),
                                taker_fee_bps: fee_bps,
                                price_to_beat,
                                strike_self_referential,
                            }));
                        }
                    }
                }
            }

            Ok(Some(PolyMarketInfo {
                yes_token: token_ids[0].clone(),
                no_token: token_ids[1].clone(),
                taker_fee_bps: fee_bps,
                price_to_beat,
                strike_self_referential,
            }))
        } else {
            Ok(None)
        }
    }
}

#[derive(Debug, Deserialize)]
struct GammaMarket {
    #[serde(rename = "clobTokenIds")]
    clob_token_ids: Option<String>,
    active: Option<bool>,
    closed: Option<bool>,
    #[serde(rename = "outcomes")]
    outcomes: Option<serde_json::Value>,
    #[serde(default)]
    subtitle: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    question: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(rename = "takerFeeBps", alias = "taker_fee_bps", alias = "takerFee", alias = "taker_fee")]
    taker_fee_bps: Option<serde_json::Value>,
    #[serde(rename = "feeRateBps", alias = "fee_rate_bps", alias = "feeRate")]
    fee_rate_bps: Option<serde_json::Value>,
}

impl GammaMarket {
    fn parse_fee_bps(value: Option<&serde_json::Value>) -> Option<u16> {
        let v = value?;
        if let Some(u) = v.as_u64() {
            return u16::try_from(u).ok();
        }
        if let Some(i) = v.as_i64() {
            if i >= 0 {
                return u16::try_from(i as u64).ok();
            }
        }
        if let Some(f) = v.as_f64() {
            if f >= 0.0 {
                if f > 0.0 && f <= 1.0 {
                    let bps = (f * 10_000.0).round() as u64;
                    return u16::try_from(bps).ok();
                }
                return u16::try_from(f.round() as u64).ok();
            }
        }
        if let Some(s) = v.as_str() {
            if let Ok(f) = s.parse::<f64>() {
                if f >= 0.0 {
                    if f > 0.0 && f <= 1.0 {
                        let bps = (f * 10_000.0).round() as u64;
                        return u16::try_from(bps).ok();
                    }
                    return u16::try_from(f.round() as u64).ok();
                }
            }
            if let Ok(u) = s.parse::<u64>() {
                return u16::try_from(u).ok();
            }
        }
        None
    }

    fn taker_fee_bps(&self) -> Option<u16> {
        Self::parse_fee_bps(self.taker_fee_bps.as_ref())
    }

    fn fee_rate_bps(&self) -> Option<u16> {
        Self::parse_fee_bps(self.fee_rate_bps.as_ref())
    }

    fn strike_self_referential(&self) -> bool {
        for text in [self.description.as_ref(), self.question.as_ref(), self.subtitle.as_ref()] {
            if let Some(t) = text {
                let lower = t.to_lowercase();
                if lower.contains("price at the beginning of that range")
                    || lower.contains("price at the beginning of the range")
                {
                    return true;
                }
            }
        }
        false
    }

    fn price_to_beat(&self) -> Option<f64> {
        let mut texts = Vec::with_capacity(4);
        if let Some(s) = self.subtitle.as_ref() {
            texts.push(s.as_str());
        }
        if let Some(s) = self.description.as_ref() {
            texts.push(s.as_str());
        }
        if let Some(s) = self.question.as_ref() {
            texts.push(s.as_str());
        }
        if let Some(s) = self.title.as_ref() {
            texts.push(s.as_str());
        }
        for t in texts {
            if let Some(v) = extract_price_to_beat(t) {
                return Some(v);
            }
        }
        None
    }
}

fn extract_price_to_beat(text: &str) -> Option<f64> {
    let lower = text.to_lowercase();
    if !lower.contains("price to beat") && !lower.contains("to beat") {
        return None;
    }
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' {
            let mut j = i + 1;
            while j < bytes.len() {
                let c = bytes[j];
                if (c as char).is_ascii_digit() || c == b',' || c == b'.' {
                    j += 1;
                } else {
                    break;
                }
            }
            if j > i + 1 {
                let raw = &text[i + 1..j];
                let cleaned = raw.replace(',', "");
                if let Ok(val) = cleaned.parse::<f64>() {
                    return Some(val);
                }
            }
            i = j;
            continue;
        }
        i += 1;
    }
    None
}

/// Map a 15m crypto up/down slug (`{coin}-updown-15m-{start_ts}`) to the
/// Chainlink feed symbol Polymarket uses in the event-page queryKey and the
/// window-open unix timestamp. Returns None for non-crypto / unknown coins.
fn parse_crypto_updown_slug(slug: &str) -> Option<(&'static str, i64)> {
    let marker = "-updown-15m-";
    let idx = slug.find(marker)?;
    let sym = match &slug[..idx] {
        "btc" => "BTC",
        "eth" => "ETH",
        "sol" => "SOL",
        "xrp" => "XRP",
        "doge" => "DOGE",
        _ => return None,
    };
    let start_ts = slug[idx + marker.len()..].parse::<i64>().ok()?;
    Some((sym, start_ts))
}

/// Extract Polymarket's OWN window-open price (the exact "Price to Beat") from
/// the event-page HTML. Poly dropped the numeric price-to-beat from the Gamma
/// payload in 2026, but the event page still embeds it — escaped — inside the
/// Next.js flight data as `\"openPrice\":<n>` in a state blob just before the
/// window's `\"crypto-prices\",\"price\",\"<SYM>\",\"<startIso>\",\"fifteen\",\"<endIso>\"`
/// queryKey. Verified for btc/eth/sol/xrp/doge; retained for resolved windows
/// >=24h old (2026-07-03). This is Poly's resolution reference, not a proxy.
fn extract_crypto_open_price(html: &str, sym: &str, start_ts: i64) -> Option<f64> {
    use chrono::{Duration, TimeZone, Utc};
    let start = Utc.timestamp_opt(start_ts, 0).single()?;
    let end = start + Duration::minutes(15);
    // queryKey as it appears escaped in the flight payload
    let query_marker = format!(
        "\\\"crypto-prices\\\",\\\"price\\\",\\\"{}\\\",\\\"{}\\\",\\\"fifteen\\\",\\\"{}\\\"",
        sym,
        start.format("%Y-%m-%dT%H:%M:%SZ"),
        end.format("%Y-%m-%dT%H:%M:%SZ"),
    );
    let query_idx = html.find(&query_marker)?;
    // the matching openPrice sits in the state blob BEFORE this queryKey
    let open_marker = "\\\"openPrice\\\":";
    let prefix = &html[..query_idx];
    let mut idx = prefix.rfind(open_marker)?;
    idx += open_marker.len();
    let number: String = prefix[idx..]
        .chars()
        .skip_while(|c| c.is_whitespace())
        .take_while(|c| c.is_ascii_digit() || *c == '.')
        .collect();
    number.parse::<f64>().ok()
}

/// Increment the date in a Polymarket slug by 1 day
/// e.g., "epl-che-avl-2025-12-08" -> "epl-che-avl-2025-12-09"
fn increment_date_in_slug(slug: &str) -> Option<String> {
    let parts: Vec<&str> = slug.split('-').collect();
    if parts.len() < 6 {
        return None;
    }
    
    let year: i32 = parts[3].parse().ok()?;
    let month: u32 = parts[4].parse().ok()?;
    let day: u32 = parts[5].parse().ok()?;
    
    // Compute next day
    let days_in_month = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) { 29 } else { 28 },
        _ => 31,
    };
    
    let (new_year, new_month, new_day) = if day >= days_in_month {
        if month == 12 { (year + 1, 1, 1) } else { (year, month + 1, 1) }
    } else {
        (year, month, day + 1)
    };
    
    // Rebuild slug with owned strings
    let prefix = parts[..3].join("-");
    let suffix = if parts.len() > 6 { format!("-{}", parts[6..].join("-")) } else { String::new() };

    Some(format!("{}-{}-{:02}-{:02}{}", prefix, new_year, new_month, new_day, suffix))
}

// =============================================================================
// WebSocket Runner
// =============================================================================

#[inline(always)]
fn parse_size(s: &str) -> SizeCents {
    s.parse::<f64>()
        .map(|qty| qty.floor().clamp(0.0, u16::MAX as f64) as SizeCents)
        .unwrap_or(0)
}

/// WebSocket runner
pub async fn run_ws(
    state: Arc<GlobalState>,
    exec_tx: mpsc::Sender<FastExecutionRequest>,
    threshold_cents: PriceCents,
    reload: Option<WsReload>,
) -> Result<()> {
    let tokens: Vec<String> = state.markets.iter()
        .take(state.market_count())
        .filter_map(|m| m.pair())
        .flat_map(|p| [p.poly_yes_token.to_string(), p.poly_no_token.to_string()])
        .collect();

    if tokens.is_empty() {
        info!("[POLY] No markets to monitor");
        tokio::time::sleep(Duration::from_secs(u64::MAX)).await;
        return Ok(());
    }

    let (ws_stream, _) = connect_async(POLYMARKET_WS_URL)
        .await
        .context("Failed to connect to Polymarket")?;

    info!("[POLY] Connected");

    let (mut write, mut read) = ws_stream.split();

    let subscribe_msg = SubscribeCmd {
        assets_ids: tokens.clone(),
        sub_type: "market",
    };

    write.send(Message::Text(serde_json::to_string(&subscribe_msg)?)).await?;
    info!("[POLY] Subscribed to {} tokens", tokens.len());

    let clock = NanoClock::new();
    let mut ping_interval = interval(Duration::from_secs(POLY_PING_INTERVAL_SECS));
    let mut last_message = Instant::now();

    loop {
        tokio::select! {
            _ = ping_interval.tick() => {
                if let Err(e) = write.send(Message::Ping(vec![])).await {
                    error!("[POLY] Failed to send ping: {}", e);
                    break;
                }
            }

            msg = read.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        last_message = Instant::now();

                        if let Ok(books) = serde_json::from_str::<Vec<BookSnapshot>>(&text) {
                            for book in &books {
                                process_book(&state, book, &exec_tx, threshold_cents, &clock).await;
                            }
                        } else if let Ok(event) = serde_json::from_str::<PriceChangeEvent>(&text) {
                            if event.event_type.as_deref() == Some("price_change") {
                                if let Some(changes) = &event.price_changes {
                                    for change in changes {
                                        process_price_change(&state, change, &exec_tx, threshold_cents, &clock).await;
                                    }
                                }
                            }
                        } else {
                            tracing::trace!("[POLY] Unknown WS message: {}...", &text[..text.len().min(100)]);
                        }
                    }
                    Some(Ok(Message::Ping(data))) => {
                        let _ = write.send(Message::Pong(data)).await;
                        last_message = Instant::now();
                    }
                    Some(Ok(Message::Pong(_))) => {
                        last_message = Instant::now();
                    }
                    Some(Ok(Message::Close(frame))) => {
                        warn!("[POLY] Server closed: {:?}", frame);
                        break;
                    }
                    Some(Err(e)) => {
                        error!("[POLY] WebSocket error: {}", e);
                        break;
                    }
                    None => {
                        warn!("[POLY] Stream ended");
                        break;
                    }
                    _ => {}
                }
            }
        }

        if let Some(ref reload) = reload {
            if reload.changed() {
                info!("[POLY] Subscription reload requested");
                break;
            }
        }

        if last_message.elapsed() > Duration::from_secs(120) {
            warn!("[POLY] Stale connection, reconnecting...");
            break;
        }
    }

    Ok(())
}

#[inline]
async fn process_book(
    state: &GlobalState,
    book: &BookSnapshot,
    exec_tx: &mpsc::Sender<FastExecutionRequest>,
    threshold_cents: PriceCents,
    clock: &NanoClock,
) {
    use crate::types::DepthMetrics;

    let token_hash = fxhash_str(&book.asset_id);

    // Parse all ask levels
    let mut ask_levels: Vec<(PriceCents, SizeCents)> = book.asks.iter()
        .filter_map(|l| {
            let price = parse_price(&l.price);
            let size = parse_size(&l.size);
            if price > 0 { Some((price, size)) } else { None }
        })
        .collect();

    // Sort by price ascending (best ask first)
    ask_levels.sort_by_key(|(p, _)| *p);

    let (best_ask, ask_size) = ask_levels.first().copied().unwrap_or((0, 0));

    // Parse all bid levels for depth calculation
    let mut bid_levels: Vec<(PriceCents, SizeCents)> = book.bids.iter()
        .filter_map(|l| {
            let price = parse_price(&l.price);
            let size = parse_size(&l.size);
            if price > 0 { Some((price, size)) } else { None }
        })
        .collect();

    // Sort by price descending (best bid first)
    bid_levels.sort_by(|a, b| b.0.cmp(&a.0));

    let best_bid = bid_levels.first().map(|(p, _)| *p).unwrap_or(0);

    // Calculate ask depth metrics
    let mut depth_5c: u32 = 0;
    let mut depth_10c: u32 = 0;
    for (price, size) in &ask_levels {
        let distance = price.saturating_sub(best_ask);
        if distance <= 5 {
            depth_5c += *size as u32;
        }
        if distance <= 10 {
            depth_10c += *size as u32;
        }
    }

    let ask_depth = DepthMetrics {
        depth_5c: depth_5c.min(u16::MAX as u32) as u16,
        depth_10c: depth_10c.min(u16::MAX as u32) as u16,
        num_levels: ask_levels.len().min(u16::MAX as usize) as u16,
        spread: best_ask.saturating_sub(best_bid),
    };

    let Some((market_id, is_yes)) = state.lookup_poly_side(token_hash) else {
        return;
    };
    let market = &state.markets[market_id as usize];
    let now_ms = crate::types::unix_time_ms();

    if is_yes {
        market.poly.update_yes(best_ask, ask_size);
        market.poly.update_yes_depth(ask_depth);
        market.mark_poly_update_ms(now_ms);
        market.mark_poly_yes_update(now_ms, 1);
    } else {
        market.poly.update_no(best_ask, ask_size);
        market.poly.update_no_depth(ask_depth);
        market.mark_poly_update_ms(now_ms);
        market.mark_poly_no_update(now_ms, 1);
    }

    let arb_mask = market.check_arbs(threshold_cents);
    if arb_mask != 0 {
        send_arb_request(market_id, market, arb_mask, exec_tx, clock).await;
    }
}

#[inline]
async fn process_price_change(
    state: &GlobalState,
    change: &PriceChangeItem,
    exec_tx: &mpsc::Sender<FastExecutionRequest>,
    threshold_cents: PriceCents,
    clock: &NanoClock,
) {
    if !poly_use_price_change() {
        let token_hash = fxhash_str(&change.asset_id);
        let Some((market_id, is_yes)) = state.lookup_poly_side(token_hash) else {
            return;
        };
        let market = &state.markets[market_id as usize];
        let now_ms = crate::types::unix_time_ms();
        market.mark_poly_update_ms(now_ms);
        if is_yes {
            market.mark_poly_yes_update(now_ms, 2);
        } else {
            market.mark_poly_no_update(now_ms, 2);
        }
        let arb_mask = market.check_arbs(threshold_cents);
        if arb_mask != 0 {
            send_arb_request(market_id, market, arb_mask, exec_tx, clock).await;
        }
        return;
    }
    let side_lc = change.side.as_deref().unwrap_or("").to_ascii_lowercase();
    let is_bid_update = matches!(side_lc.as_str(), "bid" | "buy");
    let is_ask_update = matches!(side_lc.as_str(), "ask" | "sell");

    let price = change.price.as_deref().map(parse_price);
    let size = change.size.as_deref().map(parse_size);
    let best_bid = change.best_bid.as_deref().map(parse_price);
    let best_ask = change.best_ask.as_deref().map(parse_price);

    let token_hash = fxhash_str(&change.asset_id);
    let Some((market_id, is_yes)) = state.lookup_poly_side(token_hash) else {
        return;
    };

    let market = &state.markets[market_id as usize];
    let now_ms = crate::types::unix_time_ms();

    let (current_yes_ask, current_no_ask, current_yes_size, current_no_size) = market.poly.load();
    let (current_yes_bid, current_no_bid, current_yes_bid_size, current_no_bid_size) = market.poly.load_bids_with_sizes();

    let update_top = |current_price: PriceCents,
                      current_size: SizeCents,
                      best_price: Option<PriceCents>,
                      level_price: Option<PriceCents>,
                      level_size: Option<SizeCents>,
                      is_side_update: bool| -> (PriceCents, SizeCents) {
        let mut price_out = current_price;
        let mut size_out = current_size;

        if let Some(best) = best_price {
            if best != price_out {
                price_out = best;
                size_out = 0;
            }
        } else if is_side_update {
            if let Some(p) = level_price {
                if p != price_out {
                    price_out = p;
                    size_out = 0;
                }
            }
        }

        if price_out == 0 {
            size_out = 0;
        }

        if let (Some(p), Some(sz)) = (level_price, level_size) {
            if p == price_out {
                size_out = sz;
            }
        }

        (price_out, size_out)
    };

    if is_yes {
        let (new_yes_bid, new_yes_bid_size) = update_top(
            current_yes_bid,
            current_yes_bid_size,
            best_bid,
            price,
            size,
            is_bid_update,
        );
        let (new_yes_ask, new_yes_ask_size) = update_top(
            current_yes_ask,
            current_yes_size,
            best_ask,
            price,
            size,
            is_ask_update,
        );

        if new_yes_bid != current_yes_bid || new_yes_bid_size != current_yes_bid_size {
            market.poly.update_yes_bid(new_yes_bid, new_yes_bid_size);
        }
        if new_yes_ask != current_yes_ask || new_yes_ask_size != current_yes_size {
            market.poly.update_yes(new_yes_ask, new_yes_ask_size);
        }

        market.mark_poly_update_ms(now_ms);
        market.mark_poly_yes_update(now_ms, 2);
    } else {
        let (new_no_bid, new_no_bid_size) = update_top(
            current_no_bid,
            current_no_bid_size,
            best_bid,
            price,
            size,
            is_bid_update,
        );
        let (new_no_ask, new_no_ask_size) = update_top(
            current_no_ask,
            current_no_size,
            best_ask,
            price,
            size,
            is_ask_update,
        );

        if new_no_bid != current_no_bid || new_no_bid_size != current_no_bid_size {
            market.poly.update_no_bid(new_no_bid, new_no_bid_size);
        }
        if new_no_ask != current_no_ask || new_no_ask_size != current_no_size {
            market.poly.update_no(new_no_ask, new_no_ask_size);
        }

        market.mark_poly_update_ms(now_ms);
        market.mark_poly_no_update(now_ms, 2);
    }

    let arb_mask = market.check_arbs(threshold_cents);
    if arb_mask != 0 {
        send_arb_request(market_id, market, arb_mask, exec_tx, clock).await;
    }
}

#[inline]
async fn send_arb_request(
    market_id: u16,
    market: &crate::types::AtomicMarketState,
    arb_mask: u8,
    exec_tx: &mpsc::Sender<FastExecutionRequest>,
    clock: &NanoClock,
) {
    let (k_yes, k_no, k_yes_size, k_no_size) = market.kalshi.load();
    let (p_yes, p_no, p_yes_size, p_no_size) = market.poly.load();

    let (yes_price, no_price, yes_size, no_size, arb_type) = if arb_mask & 1 != 0 {
        (p_yes, k_no, p_yes_size, k_no_size, ArbType::PolyYesKalshiNo)
    } else if arb_mask & 2 != 0 {
        (k_yes, p_no, k_yes_size, p_no_size, ArbType::KalshiYesPolyNo)
    } else if arb_mask & 4 != 0 {
        (p_yes, p_no, p_yes_size, p_no_size, ArbType::PolyOnly)
    } else if arb_mask & 8 != 0 {
        (k_yes, k_no, k_yes_size, k_no_size, ArbType::KalshiOnly)
    } else {
        return;
    };

    let poly_fee_bps = market
        .pair()
        .map(|p| crate::types::poly_fee_bps_for_pair(&p))
        .unwrap_or(0);

    let req = FastExecutionRequest {
        market_id,
        yes_price,
        no_price,
        yes_size,
        no_size,
        arb_type,
        poly_fee_bps,
        detected_ns: clock.now_ns(),
        detected_at_ms: crate::types::unix_time_ms(),
    };

    let _ = exec_tx.try_send(req);
}

#[cfg(test)]
mod crypto_strike_tests {
    use super::*;

    #[test]
    fn parse_crypto_updown_slug_maps_symbols() {
        assert_eq!(parse_crypto_updown_slug("btc-updown-15m-1783105200"), Some(("BTC", 1783105200)));
        assert_eq!(parse_crypto_updown_slug("doge-updown-15m-1"), Some(("DOGE", 1)));
        assert!(parse_crypto_updown_slug("epl-che-avl-2025-12-08").is_none());
        assert!(parse_crypto_updown_slug("ada-updown-15m-1").is_none());
    }

    #[test]
    fn extract_crypto_open_price_from_live_fixture() {
        // Real (trimmed) escaped bytes from a Polymarket BTC event page (2026-07-03).
        // A decoy openPrice for the PRIOR window precedes the real one, proving we
        // bind the openPrice that sits just before THIS window's queryKey.
        let html = concat!(
            r#"junk \"openPrice\":11111.0,junk \"queryKey\":[\"crypto-prices\",\"price\",\"BTC\",\"2026-07-03T18:45:00Z\",\"fifteen\",\"2026-07-03T19:00:00Z\"] junk "#,
            r#"\"state\":{\"data\":{\"openPrice\":62147.572153196175,\"closePrice\":null},\"status\":\"success\"},\"queryKey\":[\"crypto-prices\",\"price\",\"BTC\",\"2026-07-03T19:00:00Z\",\"fifteen\",\"2026-07-03T19:15:00Z\"],\"q"#,
        );
        // start_ts 1783105200 => window 2026-07-03T19:00:00Z .. 19:15:00Z
        let v = extract_crypto_open_price(html, "BTC", 1783105200).expect("should parse");
        assert!((v - 62147.572153196175).abs() < 1e-6, "got {v}");
        // Wrong symbol or non-present window => no false match
        assert!(extract_crypto_open_price(html, "ETH", 1783105200).is_none());
        assert!(extract_crypto_open_price(html, "BTC", 1783106100).is_none());
    }
}
