//! Kalshi platform integration client.
//!
//! This module provides REST API and WebSocket clients for interacting with
//! the Kalshi prediction market platform, including order execution and
//! real-time price feed management.

use anyhow::{Context, Result};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use futures_util::{SinkExt, StreamExt};
use pkcs1::DecodeRsaPrivateKey;
use rsa::{
    pss::SigningKey,
    sha2::Sha256,
    signature::{RandomizedSigner, SignatureEncoding},
    RsaPrivateKey,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio::time::{interval, Instant};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{http::Request, Message},
};
use tracing::{debug, error, info, warn};

use crate::config::{
    KALSHI_API_BASE, KALSHI_API_DELAY_MS, KALSHI_PING_INTERVAL_SECS, KALSHI_WS_URL,
};
use crate::execution::NanoClock;
use crate::types::{
    fxhash_str, ArbType, FastExecutionRequest, GlobalState, KalshiEvent, KalshiEventsResponse,
    KalshiMarket, KalshiMarketsResponse, PriceCents, SizeCents, WsReload,
};

fn order_debug_enabled() -> bool {
    std::env::var("ORDER_DEBUG")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn encode_query_param(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for b in value.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char);
            }
            _ => {
                let _ = write!(out, "%{:02X}", b);
            }
        }
    }
    out
}

/// Lightweight local bid book to correctly apply Kalshi WS deltas.
///
/// Kalshi streams bids for YES and NO via `orderbook_snapshot` and `orderbook_delta`.
/// Deltas may contain only changed levels, including removals (qty=0). If we only
/// look at the delta payload, we can keep stale best bids (and thus stale derived asks).
#[derive(Default, Clone)]
struct LocalBidBook {
    /// price -> qty
    yes: BTreeMap<i32, i32>,
    no: BTreeMap<i32, i32>,
}

// === Order Types ===

use arrayvec::ArrayString;
use std::borrow::Cow;
use std::fmt::Write;

#[derive(Debug, Clone, Serialize)]
pub struct KalshiOrderRequest<'a> {
    pub ticker: Cow<'a, str>,
    pub action: &'static str,
    pub side: &'static str,
    #[serde(rename = "type")]
    pub order_type: &'static str,
    pub count: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub yes_price: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub no_price: Option<i64>,
    pub client_order_id: Cow<'a, str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expiration_ts: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_in_force: Option<&'static str>,
}

impl<'a> KalshiOrderRequest<'a> {
    /// Create an IOC (immediate-or-cancel) buy order
    pub fn ioc_buy(
        ticker: Cow<'a, str>,
        side: &'static str,
        price_cents: i64,
        count: i64,
        client_order_id: Cow<'a, str>,
    ) -> Self {
        let (yes_price, no_price) = if side == "yes" {
            (Some(price_cents), None)
        } else {
            (None, Some(price_cents))
        };

        Self {
            ticker,
            action: "buy",
            side,
            order_type: "limit",
            count,
            yes_price,
            no_price,
            client_order_id,
            expiration_ts: None,
            time_in_force: Some("immediate_or_cancel"),
        }
    }

    /// Create an IOC (immediate-or-cancel) sell order
    pub fn ioc_sell(
        ticker: Cow<'a, str>,
        side: &'static str,
        price_cents: i64,
        count: i64,
        client_order_id: Cow<'a, str>,
    ) -> Self {
        let (yes_price, no_price) = if side == "yes" {
            (Some(price_cents), None)
        } else {
            (None, Some(price_cents))
        };

        Self {
            ticker,
            action: "sell",
            side,
            order_type: "limit",
            count,
            yes_price,
            no_price,
            client_order_id,
            expiration_ts: None,
            time_in_force: Some("immediate_or_cancel"),
        }
    }

    /// Create a resting (GTC) buy order for maker-leg execution. `expiration_ts`
    /// is REQUIRED by design: the server-side expiry guarantees no resting order
    /// outlives a bot crash, dropped connection, or missed cancel.
    pub fn rest_buy(
        ticker: Cow<'a, str>,
        side: &'static str,
        price_cents: i64,
        count: i64,
        expiration_ts: i64,
        client_order_id: Cow<'a, str>,
    ) -> Self {
        let (yes_price, no_price) = if side == "yes" {
            (Some(price_cents), None)
        } else {
            (None, Some(price_cents))
        };

        Self {
            ticker,
            action: "buy",
            side,
            order_type: "limit",
            count,
            yes_price,
            no_price,
            client_order_id,
            expiration_ts: Some(expiration_ts),
            time_in_force: None,
        }
    }

    /// Create a resting (GTC) sell order with a server-side expiry.
    pub fn rest_sell(
        ticker: Cow<'a, str>,
        side: &'static str,
        price_cents: i64,
        count: i64,
        expiration_ts: i64,
        client_order_id: Cow<'a, str>,
    ) -> Self {
        let (yes_price, no_price) = if side == "yes" {
            (Some(price_cents), None)
        } else {
            (None, Some(price_cents))
        };

        Self {
            ticker,
            action: "sell",
            side,
            order_type: "limit",
            count,
            yes_price,
            no_price,
            client_order_id,
            expiration_ts: Some(expiration_ts),
            time_in_force: None,
        }
    }

    /// Create a market sell order (IOC at worst price since Kalshi requires a price field)
    pub fn market_sell(
        ticker: Cow<'a, str>,
        side: &'static str,
        count: i64,
        client_order_id: Cow<'a, str>,
    ) -> Self {
        // Kalshi rejects order_type="market" with no price. Use IOC at 1c (worst sell price)
        // to simulate a market sell that sweeps all available bids.
        let (yes_price, no_price) = if side == "yes" {
            (Some(1_i64), None)
        } else {
            (None, Some(1_i64))
        };

        Self {
            ticker,
            action: "sell",
            side,
            order_type: "limit",
            count,
            yes_price,
            no_price,
            client_order_id,
            expiration_ts: None,
            time_in_force: Some("immediate_or_cancel"),
        }
    }

    /// Create a market buy order (IOC at worst price since Kalshi requires a price field)
    pub fn market_buy(
        ticker: Cow<'a, str>,
        side: &'static str,
        count: i64,
        client_order_id: Cow<'a, str>,
    ) -> Self {
        // Kalshi rejects order_type="market" with no price. Use IOC at 99c (worst buy price)
        // to simulate a market buy that sweeps all available asks.
        let (yes_price, no_price) = if side == "yes" {
            (Some(99_i64), None)
        } else {
            (None, Some(99_i64))
        };

        Self {
            ticker,
            action: "buy",
            side,
            order_type: "limit",
            count,
            yes_price,
            no_price,
            client_order_id,
            expiration_ts: None,
            time_in_force: Some("immediate_or_cancel"),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct KalshiOrderResponse {
    pub order: KalshiOrderDetails,
}

// =============================================================================
// Order API v2 (2026-07: v1 POST /portfolio/orders returns 410 Gone)
// =============================================================================
// V2 is a single-book model: `bid` = buy YES, `ask` = sell YES, price is the
// YES price as a fixed-point dollar string. NO-side orders are expressed as
// the complementary YES order (buy NO @c == sell YES @100−c). The old
// KalshiOrderRequest remains the internal representation; create_order
// converts at the wire.

/// Map (action, side, side_price_cents) → (v2 book side, YES price cents).
fn v2_book_side_and_yes_cents(
    action: &str,
    side: &str,
    price_cents: i64,
) -> (&'static str, i64) {
    match (action, side) {
        ("buy", "yes") => ("bid", price_cents),
        ("sell", "yes") => ("ask", price_cents),
        ("buy", "no") => ("ask", 100 - price_cents),
        ("sell", "no") => ("bid", 100 - price_cents),
        _ => ("bid", price_cents), // unreachable by construction
    }
}

#[derive(Debug, Serialize)]
pub struct KalshiOrderRequestV2 {
    pub ticker: String,
    /// "bid" (buy YES) or "ask" (sell YES).
    pub side: &'static str,
    /// Fixed-point contracts, e.g. "2.00".
    pub count: String,
    /// Fixed-point YES dollars, e.g. "0.53".
    pub price: String,
    pub time_in_force: &'static str,
    /// On a self-cross: "taker_at_cross" cancels the incoming portion,
    /// "maker" cancels our resting order. Sells use "maker" so a maker-mode
    /// unwind can never be blocked by (or fill against) our own rest.
    pub self_trade_prevention_type: &'static str,
    pub client_order_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expiration_time: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub post_only: Option<bool>,
}

impl KalshiOrderRequestV2 {
    pub fn from_v1(req: &KalshiOrderRequest<'_>) -> Self {
        let side_price = req.yes_price.or(req.no_price).unwrap_or(50);
        let (book_side, yes_cents) =
            v2_book_side_and_yes_cents(req.action, req.side, side_price);
        let yes_cents = yes_cents.clamp(1, 99);
        let (time_in_force, expiration_time) = match req.time_in_force {
            Some("immediate_or_cancel") => ("immediate_or_cancel", None),
            Some("fill_or_kill") => ("fill_or_kill", None),
            // GTC carries the mandatory server-side TTL (expiration_ts).
            _ => ("good_till_canceled", req.expiration_ts),
        };
        Self {
            ticker: req.ticker.to_string(),
            side: book_side,
            count: format!("{}.00", req.count),
            price: format!("0.{:02}", yes_cents),
            time_in_force,
            self_trade_prevention_type: if req.action == "sell" {
                "maker"
            } else {
                "taker_at_cross"
            },
            client_order_id: req.client_order_id.to_string(),
            expiration_time,
            post_only: None,
        }
    }
}

/// V2 create-order response (201): flat shape, fixed-point strings, no status.
#[derive(Debug, Clone, Deserialize)]
pub struct KalshiOrderResponseV2 {
    pub order_id: String,
    #[serde(default)]
    pub client_order_id: Option<String>,
    #[serde(default)]
    pub fill_count: Option<String>,
    #[serde(default)]
    pub remaining_count: Option<String>,
    #[serde(default)]
    pub average_fill_price: Option<String>,
    #[serde(default)]
    pub average_fee_paid: Option<String>,
    #[serde(default)]
    pub ts_ms: Option<i64>,
}

impl KalshiOrderResponseV2 {
    /// Convert to the legacy response shape so every downstream consumer
    /// (fill parsing, hedge triggers, tests) keeps one code path. Status is
    /// synthesized: v2 has none.
    pub fn into_legacy(self) -> KalshiOrderResponse {
        let filled = parse_fp_count(&self.fill_count).unwrap_or(0);
        let remaining = parse_fp_count(&self.remaining_count).unwrap_or(0);
        let status = if remaining > 0 {
            "resting"
        } else if filled > 0 {
            "executed"
        } else {
            "canceled"
        };
        // Notional cost = filled × avg price (fees reported separately by v2).
        let cost_dollars = self.average_fill_price.as_deref().and_then(|p| {
            p.trim()
                .parse::<f64>()
                .ok()
                .map(|px| format!("{:.6}", px * filled as f64))
        });
        KalshiOrderResponse {
            order: KalshiOrderDetails {
                order_id: self.order_id,
                status: status.to_string(),
                ticker: None,
                remaining_count: None,
                initial_count: None,
                fill_count: None,
                taker_fill_count: None,
                maker_fill_count: None,
                place_count: None,
                taker_fill_cost: None,
                maker_fill_cost: None,
                fill_count_fp: self.fill_count,
                initial_count_fp: None,
                remaining_count_fp: self.remaining_count,
                taker_fill_cost_dollars: cost_dollars,
                maker_fill_cost_dollars: None,
            },
        }
    }
}

/// V2 cancel response: carries only how many contracts were removed from the
/// book — NO fill info. Callers needing fills must follow with get_order.
#[derive(Debug, Clone, Deserialize)]
pub struct KalshiCancelResponseV2 {
    pub order_id: String,
    #[serde(default)]
    pub reduced_by: Option<String>,
    #[serde(default)]
    pub ts_ms: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct KalshiOrderDetails {
    pub order_id: String,
    pub status: String, // "resting", "canceled", "executed", "pending"
    /// Present in list-orders responses; used by startup reconciliation to log
    /// which market a stray resting order belongs to.
    #[serde(default)]
    pub ticker: Option<String>,
    // --- Legacy integer fields (pre-2026 fixed-point migration). Kept as a
    //     fallback; current Kalshi REST responses leave these null. ---
    #[serde(default)]
    pub remaining_count: Option<i64>,
    #[serde(default)]
    pub initial_count: Option<i64>,
    #[serde(default)]
    pub fill_count: Option<i64>,
    #[serde(default)]
    pub taker_fill_count: Option<i64>,
    #[serde(default)]
    pub maker_fill_count: Option<i64>,
    #[serde(default)]
    pub place_count: Option<i64>,
    #[serde(default)]
    pub taker_fill_cost: Option<i64>,
    #[serde(default)]
    pub maker_fill_cost: Option<i64>,
    // --- Current Kalshi fixed-point fields: counts as decimal strings ("4.00")
    //     and costs as dollar strings ("2.360000"). The order endpoint moved to
    //     these and dropped the integer fields; reading only the old names made
    //     filled_count() return 0 on executed orders → skipped hedge → NAKED
    //     positions (2026-06-13 incident). ---
    #[serde(default)]
    pub fill_count_fp: Option<String>,
    #[serde(default)]
    pub initial_count_fp: Option<String>,
    #[serde(default)]
    pub remaining_count_fp: Option<String>,
    #[serde(default)]
    pub taker_fill_cost_dollars: Option<String>,
    #[serde(default)]
    pub maker_fill_cost_dollars: Option<String>,
}

fn parse_fp_count(s: &Option<String>) -> Option<i64> {
    s.as_ref()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .map(|f| f.round() as i64)
}

fn parse_dollars_to_cents(s: &Option<String>) -> Option<i64> {
    s.as_ref()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .map(|d| (d * 100.0).round() as i64)
}

impl KalshiOrderDetails {
    /// Total filled contracts (contracts filled, not cost). Prefers the current
    /// fixed-point fields; falls back to legacy integer fields.
    pub fn filled_count(&self) -> i64 {
        // Current fixed-point field (e.g. "4.00").
        if let Some(fc) = parse_fp_count(&self.fill_count_fp) {
            return fc.max(0);
        }
        // initial - remaining (fixed-point).
        if let (Some(init), Some(rem)) =
            (parse_fp_count(&self.initial_count_fp), parse_fp_count(&self.remaining_count_fp))
        {
            return (init - rem).max(0);
        }
        // Legacy integer fields.
        if let Some(fc) = self.fill_count {
            return fc.max(0);
        }
        let explicit = self.taker_fill_count.unwrap_or(0) + self.maker_fill_count.unwrap_or(0);
        if explicit > 0 {
            return explicit.max(0);
        }
        if let (Some(placed), Some(remaining)) = (self.place_count, self.remaining_count) {
            return (placed - remaining).max(0);
        }
        // Executed but no count fields parsed: fall back to fixed-point initial.
        if self.status == "executed" {
            if let Some(init) = parse_fp_count(&self.initial_count_fp) {
                return init.max(0);
            }
            if let Some(init) = self.initial_count {
                return init.max(0);
            }
        }
        0
    }

    /// Remaining (unfilled) contracts, fixed-point preferred.
    pub fn remaining_count_val(&self) -> Option<i64> {
        parse_fp_count(&self.remaining_count_fp).or(self.remaining_count)
    }

    /// Total fill cost in cents (taker + maker). Prefers the current dollar-string
    /// fields; falls back to legacy integer cents.
    pub fn total_fill_cost_cents(&self) -> i64 {
        let dollars = parse_dollars_to_cents(&self.taker_fill_cost_dollars).unwrap_or(0)
            + parse_dollars_to_cents(&self.maker_fill_cost_dollars).unwrap_or(0);
        if dollars > 0 {
            return dollars;
        }
        self.taker_fill_cost.unwrap_or(0) + self.maker_fill_cost.unwrap_or(0)
    }
}

// === Kalshi Auth Config ===

pub struct KalshiConfig {
    pub api_key_id: String,
    pub private_key: RsaPrivateKey,
}

impl KalshiConfig {
    pub fn from_env() -> Result<Self> {
        dotenvy::dotenv().ok();
        let api_key_id = std::env::var("KALSHI_API_KEY_ID").context("KALSHI_API_KEY_ID not set")?;
        // Support both KALSHI_PRIVATE_KEY_PATH and KALSHI_PRIVATE_KEY_FILE for compatibility
        let key_path = std::env::var("KALSHI_PRIVATE_KEY_PATH")
            .or_else(|_| std::env::var("KALSHI_PRIVATE_KEY_FILE"))
            .unwrap_or_else(|_| "kalshi_private_key.txt".to_string());
        let private_key_pem = std::fs::read_to_string(&key_path)
            .with_context(|| format!("Failed to read private key from {}", key_path))?
            .trim()
            .to_owned();
        let private_key = RsaPrivateKey::from_pkcs1_pem(&private_key_pem)
            .context("Failed to parse private key PEM")?;
        Ok(Self {
            api_key_id,
            private_key,
        })
    }

    pub fn sign(&self, message: &str) -> Result<String> {
        tracing::debug!("[KALSHI-DEBUG] Signing message: {}", message);
        let signing_key = SigningKey::<Sha256>::new(self.private_key.clone());
        let signature = signing_key.sign_with_rng(&mut rand::thread_rng(), message.as_bytes());
        let sig_b64 = BASE64.encode(signature.to_bytes());
        tracing::debug!(
            "[KALSHI-DEBUG] Signature (first 50 chars): {}...",
            &sig_b64[..50.min(sig_b64.len())]
        );
        Ok(sig_b64)
    }
}

// === Kalshi REST API Client ===

/// Timeout for order requests (shorter than general API timeout)
const ORDER_TIMEOUT: Duration = Duration::from_secs(5);

use std::sync::atomic::{AtomicU32, Ordering};

/// Global order counter for unique client_order_id generation
static ORDER_COUNTER: AtomicU32 = AtomicU32::new(0);

pub struct KalshiApiClient {
    http: reqwest::Client,
    pub config: KalshiConfig,
}

impl KalshiApiClient {
    pub fn new(config: KalshiConfig) -> Self {
        Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("Failed to build HTTP client"),
            config,
        }
    }

    #[inline]
    fn next_order_id() -> ArrayString<24> {
        let counter = ORDER_COUNTER.fetch_add(1, Ordering::Relaxed);
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let mut buf = ArrayString::<24>::new();
        let _ = write!(&mut buf, "a{}{}", ts, counter);
        buf
    }

    /// Generic authenticated GET request with retry on rate limit
    async fn get<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        let mut retries = 0;
        const MAX_RETRIES: u32 = 5;

        loop {
            let url = format!("{}{}", KALSHI_API_BASE, path);
            let timestamp_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            // Kalshi signature: /trade-api/v2 prefix included, query string
            // EXCLUDED. Private endpoints actually validate this (401
            // INCORRECT_API_KEY_SIGNATURE); public ones never did, which hid
            // the bug until the first authenticated query-string call.
            let sign_path = path.split('?').next().unwrap_or(path);
            let full_path = format!("/trade-api/v2{}", sign_path);
            let signature = self
                .config
                .sign(&format!("{}GET{}", timestamp_ms, full_path))?;

            let resp = self
                .http
                .get(&url)
                .header("KALSHI-ACCESS-KEY", &self.config.api_key_id)
                .header("KALSHI-ACCESS-SIGNATURE", &signature)
                .header("KALSHI-ACCESS-TIMESTAMP", timestamp_ms.to_string())
                .send()
                .await?;

            let status = resp.status();
            debug!("[KALSHI][REST] <- status={}", status);

            // Handle rate limit with exponential backoff
            if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                retries += 1;
                if retries > MAX_RETRIES {
                    anyhow::bail!("Kalshi API rate limited after {} retries", MAX_RETRIES);
                }
                let backoff_ms = 2000 * (1 << retries); // 4s, 8s, 16s, 32s, 64s
                info!(
                    "[KALSHI] Rate limited, backing off {}ms (retry {}/{})",
                    backoff_ms, retries, MAX_RETRIES
                );
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                continue;
            }

            if !status.is_success() {
                let body = resp.text().await.unwrap_or_default();
                anyhow::bail!("Kalshi API error {}: {}", status, body);
            }

            let body_txt = resp.text().await?;
            if order_debug_enabled() {
                debug!("[KALSHI][REST] body={}", body_txt);
            }
            let data: T = serde_json::from_str(&body_txt).map_err(|e| {
                anyhow::anyhow!("Kalshi JSON parse error: {} | body={}", e, body_txt)
            })?;
            tokio::time::sleep(Duration::from_millis(KALSHI_API_DELAY_MS)).await;
            return Ok(data);
        }
    }

    pub async fn get_events(&self, series_ticker: &str, limit: u32) -> Result<Vec<KalshiEvent>> {
        let mut all_events: Vec<KalshiEvent> = Vec::new();
        let mut cursor: Option<String> = None;
        let mut pages = 0usize;
        let max_pages = 100usize;

        loop {
            let mut path = format!(
                "/events?series_ticker={}&limit={}&status=open",
                series_ticker, limit
            );
            if let Some(ref c) = cursor {
                let encoded = encode_query_param(c);
                path.push_str(&format!("&cursor={}", encoded));
            }

            let resp: KalshiEventsResponse = self.get(&path).await?;
            let next_cursor = resp.next_cursor().and_then(|c| {
                if c.is_empty() {
                    None
                } else {
                    Some(c.to_string())
                }
            });
            all_events.extend(resp.events);
            if next_cursor.is_none() {
                break;
            }
            if cursor.as_deref() == next_cursor.as_deref() {
                break;
            }
            cursor = next_cursor;
            pages += 1;
            if pages >= max_pages {
                break;
            }
        }

        Ok(all_events)
    }

    pub async fn get_markets(&self, event_ticker: &str) -> Result<Vec<KalshiMarket>> {
        let path = format!("/markets?event_ticker={}&status=open", event_ticker);
        let resp: KalshiMarketsResponse = self.get(&path).await?;
        Ok(resp.markets)
    }

    /// Generic authenticated POST request
    async fn post<T: serde::de::DeserializeOwned, B: Serialize>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T> {
        let url = format!("{}{}", KALSHI_API_BASE, path);
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        // Kalshi signature uses FULL path including /trade-api/v2 prefix
        let full_path = format!("/trade-api/v2{}", path);
        let msg = format!("{}POST{}", timestamp_ms, full_path);
        let signature = self.config.sign(&msg)?;
        // --- DEBUG: log Kalshi REST request details (do not log secret key) ---
        let body_json =
            serde_json::to_string(body).unwrap_or_else(|_| "<non-serializable>".to_string());
        debug!(
            "[KALSHI][REST] POST {} ts_ms={} full_path={} sig_prefix={} body={}",
            url,
            timestamp_ms,
            full_path,
            &signature.chars().take(12).collect::<String>(),
            body_json
        );

        let resp = self
            .http
            .post(&url)
            .header("KALSHI-ACCESS-KEY", &self.config.api_key_id)
            .header("KALSHI-ACCESS-SIGNATURE", &signature)
            .header("KALSHI-ACCESS-TIMESTAMP", timestamp_ms.to_string())
            .header("Content-Type", "application/json")
            .timeout(ORDER_TIMEOUT)
            .json(body)
            .send()
            .await?;

        let status = resp.status();
        debug!("[KALSHI][REST] <- status={}", status);
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            anyhow::bail!("Kalshi API error {}: {}", status, body);
        }

        let body_txt = resp.text().await?;
        if order_debug_enabled() {
            debug!("[KALSHI][REST] body={}", body_txt);
        }
        let data: T = serde_json::from_str(&body_txt)
            .map_err(|e| anyhow::anyhow!("Kalshi JSON parse error: {} | body={}", e, body_txt))?;
        Ok(data)
    }

    /// Generic authenticated DELETE request (no retry: cancels race with fills,
    /// so the caller must reconcile via get_order on ANY failure, not re-send).
    async fn delete<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        let url = format!("{}{}", KALSHI_API_BASE, path);
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        // Query string excluded from the signed message (see get()).
        let sign_path = path.split('?').next().unwrap_or(path);
        let full_path = format!("/trade-api/v2{}", sign_path);
        let signature = self
            .config
            .sign(&format!("{}DELETE{}", timestamp_ms, full_path))?;

        let resp = self
            .http
            .delete(&url)
            .header("KALSHI-ACCESS-KEY", &self.config.api_key_id)
            .header("KALSHI-ACCESS-SIGNATURE", &signature)
            .header("KALSHI-ACCESS-TIMESTAMP", timestamp_ms.to_string())
            .timeout(ORDER_TIMEOUT)
            .send()
            .await?;

        let status = resp.status();
        debug!("[KALSHI][REST] DELETE <- status={}", status);
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            anyhow::bail!("Kalshi API error {}: {}", status, body);
        }

        let body_txt = resp.text().await?;
        if order_debug_enabled() {
            debug!("[KALSHI][REST] body={}", body_txt);
        }
        serde_json::from_str(&body_txt)
            .map_err(|e| anyhow::anyhow!("Kalshi JSON parse error: {} | body={}", e, body_txt))
    }

    /// Create an order on Kalshi. Since 2026-07 the v1 endpoint returns
    /// 410 Gone; the v1 request is converted to the v2 single-book shape at
    /// the wire and the v2 response converted back, so callers are unchanged.
    pub async fn create_order(
        &self,
        order: &KalshiOrderRequest<'_>,
    ) -> Result<KalshiOrderResponse> {
        let v2 = KalshiOrderRequestV2::from_v1(order);
        let resp: KalshiOrderResponseV2 = self.post("/portfolio/events/orders", &v2).await?;
        Ok(resp.into_legacy())
    }

    /// Place a resting (GTC) limit BUY with a server-side TTL.
    /// Returns the order response — status should be "resting" (or "executed"
    /// if it crossed immediately, which the maker engine treats as a fill).
    pub async fn place_rest_buy(
        &self,
        ticker: &str,
        side: &str,
        price_cents: i64,
        count: i64,
        ttl_secs: i64,
    ) -> Result<KalshiOrderResponse> {
        debug_assert!(price_cents >= 1 && price_cents <= 99, "price must be 1-99");
        debug_assert!(count >= 1 && ttl_secs >= 1);

        let side_static: &'static str = if side == "yes" { "yes" } else { "no" };
        let expiration_ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
            + ttl_secs;
        let order_id = Self::next_order_id();
        let order = KalshiOrderRequest::rest_buy(
            Cow::Borrowed(ticker),
            side_static,
            price_cents,
            count,
            expiration_ts,
            Cow::Borrowed(&order_id),
        );
        info!(
            "[KALSHI] REST buy {} {} @{}¢ x{} ttl={}s",
            side, ticker, price_cents, count, ttl_secs
        );
        let resp = self.create_order(&order).await?;
        info!(
            "[KALSHI] REST result: status={} filled={} order_id={}",
            resp.order.status,
            resp.order.filled_count(),
            resp.order.order_id
        );
        Ok(resp)
    }

    /// Cancel a resting order (v2). The v2 cancel response carries only
    /// `reduced_by` — NO fill info — so this follows up with get_order and
    /// returns the order's final state. A cancel NEVER implies zero fill; if
    /// the follow-up read fails, this errors so the caller reconciles rather
    /// than assuming anything.
    pub async fn cancel_order(&self, order_id: &str) -> Result<KalshiOrderResponse> {
        let path = format!("/portfolio/events/orders/{}", order_id);
        let cancel: KalshiCancelResponseV2 = self.delete(&path).await?;
        debug!(
            "[KALSHI] cancel {} reduced_by={:?}",
            cancel.order_id, cancel.reduced_by
        );
        self.get_order(order_id).await
    }

    /// Fetch a single order's current state (fill reconciliation / cancel races).
    pub async fn get_order(&self, order_id: &str) -> Result<KalshiOrderResponse> {
        let path = format!("/portfolio/orders/{}", order_id);
        self.get(&path).await
    }

    /// List currently resting orders (startup reconciliation: cancel strays).
    pub async fn get_resting_orders(&self) -> Result<Vec<KalshiOrderDetails>> {
        #[derive(Deserialize)]
        struct OrdersResponse {
            #[serde(default)]
            orders: Vec<KalshiOrderDetails>,
        }
        let resp: OrdersResponse = self.get("/portfolio/orders?status=resting").await?;
        Ok(resp.orders)
    }

    /// Current market positions as (ticker, signed contracts). Ground truth
    /// for the advisory reconcile loop — never trust engine state over this.
    pub async fn get_market_positions(&self) -> Result<Vec<(String, i64)>> {
        #[derive(Deserialize)]
        struct MarketPos {
            ticker: String,
            #[serde(default)]
            position: Option<i64>,
            #[serde(default)]
            position_fp: Option<String>,
        }
        #[derive(Deserialize)]
        struct PositionsResponse {
            #[serde(default)]
            market_positions: Vec<MarketPos>,
        }
        let resp: PositionsResponse = self.get("/portfolio/positions").await?;
        Ok(resp
            .market_positions
            .into_iter()
            .map(|p| {
                let pos = p.position.or_else(|| {
                    p.position_fp
                        .as_deref()
                        .and_then(|s| s.trim().parse::<f64>().ok())
                        .map(|f| f.round() as i64)
                });
                (p.ticker, pos.unwrap_or(0))
            })
            .filter(|(_, pos)| *pos != 0)
            .collect())
    }

    /// Create an IOC buy order (convenience method)
    pub async fn buy_ioc(
        &self,
        ticker: &str,
        side: &str, // "yes" or "no"
        price_cents: i64,
        count: i64,
    ) -> Result<KalshiOrderResponse> {
        debug_assert!(!ticker.is_empty(), "ticker must not be empty");
        debug_assert!(price_cents >= 1 && price_cents <= 99, "price must be 1-99");
        debug_assert!(count >= 1, "count must be >= 1");

        let side_static: &'static str = if side == "yes" { "yes" } else { "no" };
        let order_id = Self::next_order_id();
        let order = KalshiOrderRequest::ioc_buy(
            Cow::Borrowed(ticker),
            side_static,
            price_cents,
            count,
            Cow::Borrowed(&order_id),
        );
        if order_debug_enabled() {
            info!(
                "[KALSHI] IOC {} {} @{}¢ x{}",
                side, ticker, price_cents, count
            );
        } else {
            debug!(
                "[KALSHI] IOC {} {} @{}¢ x{}",
                side, ticker, price_cents, count
            );
        }

        let resp = self.create_order(&order).await?;
        if order_debug_enabled() {
            info!(
                "[KALSHI] BUY_IOC result: status={} filled={} remaining={:?} order_id={}",
                resp.order.status,
                resp.order.filled_count(),
                resp.order.remaining_count_val(),
                resp.order.order_id
            );
        } else {
            debug!(
                "[KALSHI] BUY_IOC result: status={} filled={} remaining={:?} order_id={}",
                resp.order.status,
                resp.order.filled_count(),
                resp.order.remaining_count_val(),
                resp.order.order_id
            );
        }
        Ok(resp)
    }

    pub async fn sell_ioc(
        &self,
        ticker: &str,
        side: &str,
        price_cents: i64,
        count: i64,
    ) -> Result<KalshiOrderResponse> {
        debug_assert!(!ticker.is_empty(), "ticker must not be empty");
        debug_assert!(price_cents >= 1 && price_cents <= 99, "price must be 1-99");
        debug_assert!(count >= 1, "count must be >= 1");

        let side_static: &'static str = if side == "yes" { "yes" } else { "no" };
        let order_id = Self::next_order_id();
        let order = KalshiOrderRequest::ioc_sell(
            Cow::Borrowed(ticker),
            side_static,
            price_cents,
            count,
            Cow::Borrowed(&order_id),
        );
        if order_debug_enabled() {
            info!(
                "[KALSHI] SELL_IOC {} {} @{}¢ x{} (order_id={})",
                side, ticker, price_cents, count, order_id
            );
        } else {
            debug!(
                "[KALSHI] SELL_IOC {} {} @{}¢ x{} (order_id={})",
                side, ticker, price_cents, count, order_id
            );
        }

        let resp = self.create_order(&order).await?;
        if order_debug_enabled() {
            info!(
                "[KALSHI] SELL_IOC result: status={} filled={} remaining={:?} order_id={}",
                resp.order.status,
                resp.order.filled_count(),
                resp.order.remaining_count_val(),
                resp.order.order_id
            );
        } else {
            debug!(
                "[KALSHI] SELL_IOC result: status={} filled={} remaining={:?} order_id={}",
                resp.order.status,
                resp.order.filled_count(),
                resp.order.remaining_count_val(),
                resp.order.order_id
            );
        }
        Ok(resp)
    }

    /// Create a market sell order
    pub async fn sell_market(
        &self,
        ticker: &str,
        side: &str, // "yes" or "no"
        count: i64,
    ) -> Result<KalshiOrderResponse> {
        debug_assert!(!ticker.is_empty(), "ticker must not be empty");
        debug_assert!(count >= 1, "count must be >= 1");

        let side_static: &'static str = if side == "yes" { "yes" } else { "no" };
        let order_id = Self::next_order_id();
        let order = KalshiOrderRequest::market_sell(
            Cow::Borrowed(ticker),
            side_static,
            count,
            Cow::Borrowed(&order_id),
        );
        if order_debug_enabled() {
            info!(
                "[KALSHI] SELL_MKT {} x{} (order_id={})",
                side, count, order_id
            );
        } else {
            debug!(
                "[KALSHI] SELL_MKT {} x{} (order_id={})",
                side, count, order_id
            );
        }

        let resp = self.create_order(&order).await?;
        if order_debug_enabled() {
            info!(
                "[KALSHI] SELL_MKT result: status={} filled={} remaining={:?} order_id={}",
                resp.order.status,
                resp.order.filled_count(),
                resp.order.remaining_count_val(),
                resp.order.order_id
            );
        } else {
            debug!(
                "[KALSHI] SELL_MKT result: status={} filled={} remaining={:?} order_id={}",
                resp.order.status,
                resp.order.filled_count(),
                resp.order.remaining_count_val(),
                resp.order.order_id
            );
        }
        Ok(resp)
    }

    /// Create a market buy order
    pub async fn buy_market(
        &self,
        ticker: &str,
        side: &str, // "yes" or "no"
        count: i64,
    ) -> Result<KalshiOrderResponse> {
        debug_assert!(!ticker.is_empty(), "ticker must not be empty");
        debug_assert!(count >= 1, "count must be >= 1");

        let side_static: &'static str = if side == "yes" { "yes" } else { "no" };
        let order_id = Self::next_order_id();
        let order = KalshiOrderRequest::market_buy(
            Cow::Borrowed(ticker),
            side_static,
            count,
            Cow::Borrowed(&order_id),
        );
        if order_debug_enabled() {
            info!(
                "[KALSHI] BUY_MKT {} x{} (order_id={})",
                side, count, order_id
            );
        } else {
            debug!(
                "[KALSHI] BUY_MKT {} x{} (order_id={})",
                side, count, order_id
            );
        }

        let resp = self.create_order(&order).await?;
        if order_debug_enabled() {
            info!(
                "[KALSHI] BUY_MKT result: status={} filled={} remaining={:?} order_id={}",
                resp.order.status,
                resp.order.filled_count(),
                resp.order.remaining_count_val(),
                resp.order.order_id
            );
        } else {
            debug!(
                "[KALSHI] BUY_MKT result: status={} filled={} remaining={:?} order_id={}",
                resp.order.status,
                resp.order.filled_count(),
                resp.order.remaining_count_val(),
                resp.order.order_id
            );
        }
        Ok(resp)
    }
    /// Fetch available account balance in cents from GET /portfolio/balance.
    /// Kalshi reports `balance` in cents (collateral not tied up in resting orders/positions).
    pub async fn get_balance_cents(&self) -> Result<i64> {
        let resp: serde_json::Value = self.get("/portfolio/balance").await?;
        resp.get("balance")
            .and_then(|b| b.as_i64())
            .ok_or_else(|| anyhow::anyhow!("Kalshi balance response missing 'balance': {}", resp))
    }

    /// Fetch orderbook from REST API to verify WS state is current.
    /// Returns (best_yes_bid, best_no_bid) in cents, or (0,0) if unavailable.
    pub async fn get_orderbook_bids(&self, ticker: &str) -> Result<(i64, i64)> {
        let path = format!("/markets/{}/orderbook?depth=1", ticker);
        let resp: serde_json::Value = self.get(&path).await?;
        let best_yes_bid = resp
            .get("orderbook")
            .and_then(|ob| {
                ob.get("yes_dollars_fp")
                    .and_then(|y| y.as_array())
                    .and_then(|arr| arr.last())
                    .and_then(|lvl| lvl.get(0))
                    .and_then(|p| p.as_str())
                    .and_then(parse_dollar_to_cents)
                    .map(i64::from)
                    .or_else(|| {
                        ob.get("yes")
                            .and_then(|y| y.as_array())
                            .and_then(|arr| arr.last())
                            .and_then(|lvl| lvl.get(0))
                            .and_then(|p| p.as_i64())
                    })
            })
            .unwrap_or(0);
        let best_no_bid = resp
            .get("orderbook")
            .and_then(|ob| {
                ob.get("no_dollars_fp")
                    .and_then(|n| n.as_array())
                    .and_then(|arr| arr.last())
                    .and_then(|lvl| lvl.get(0))
                    .and_then(|p| p.as_str())
                    .and_then(parse_dollar_to_cents)
                    .map(i64::from)
                    .or_else(|| {
                        ob.get("no")
                            .and_then(|n| n.as_array())
                            .and_then(|arr| arr.last())
                            .and_then(|lvl| lvl.get(0))
                            .and_then(|p| p.as_i64())
                    })
            })
            .unwrap_or(0);

        Ok((best_yes_bid, best_no_bid))
    }
}

// === WebSocket Message Types ===

#[derive(Deserialize, Debug)]
pub struct KalshiWsMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    pub msg: Option<KalshiWsMsgBody>,
}

#[derive(Deserialize, Debug)]
pub struct KalshiWsMsgBody {
    pub market_ticker: Option<String>,
    // Snapshot fields - arrays of [price_cents, quantity]
    pub yes: Option<Vec<Vec<i64>>>,
    pub no: Option<Vec<Vec<i64>>>,
    // Fixed-point snapshot and array-delta fields - arrays of [price_dollars, quantity_fp]
    pub yes_dollars_fp: Option<Vec<Vec<String>>>,
    pub no_dollars_fp: Option<Vec<Vec<String>>>,
    // Delta fields
    pub price: Option<i64>,
    pub delta: Option<i64>,
    pub price_dollars: Option<String>,
    pub delta_fp: Option<String>,
    pub side: Option<String>,
    // Fill-channel fields (msg_type == "fill"). Both integer and fixed-point
    // shapes accepted — Kalshi migrated REST orders and orderbooks to
    // fixed-point strings, so assume fills can arrive either way.
    pub trade_id: Option<String>,
    pub order_id: Option<String>,
    pub action: Option<String>,
    pub count: Option<i64>,
    pub count_fp: Option<String>,
    pub yes_price: Option<i64>,
    pub no_price: Option<i64>,
    pub yes_price_dollars: Option<String>,
    pub no_price_dollars: Option<String>,
    pub is_taker: Option<bool>,
}

impl KalshiWsMsgBody {
    /// YES price in cents from a trade/fill message (integer or dollar-string).
    pub fn yes_cents(&self) -> Option<i64> {
        if let Some(p) = self.yes_price {
            return Some(p);
        }
        self.yes_price_dollars
            .as_deref()
            .and_then(|s| s.trim().parse::<f64>().ok())
            .map(|d| (d * 100.0).round() as i64)
    }

    /// Filled contracts from a fill message (integer or fixed-point).
    pub fn fill_contracts(&self) -> i64 {
        if let Some(c) = self.count {
            return c.max(0);
        }
        self.count_fp
            .as_deref()
            .and_then(|s| s.trim().parse::<f64>().ok())
            .map(|f| f.round() as i64)
            .unwrap_or(0)
            .max(0)
    }

    /// Fill price in cents for the order's side (integer or dollar-string).
    pub fn fill_price_cents(&self) -> i64 {
        let (int_px, dollar_px) = if self.side.as_deref() == Some("no") {
            (self.no_price, &self.no_price_dollars)
        } else {
            (self.yes_price, &self.yes_price_dollars)
        };
        if let Some(p) = int_px {
            return p;
        }
        dollar_px
            .as_deref()
            .and_then(|s| s.trim().parse::<f64>().ok())
            .map(|d| (d * 100.0).round() as i64)
            .unwrap_or(0)
    }
}

// =============================================================================
// Fill tracker (authenticated `fill` WS channel)
// =============================================================================

/// Cumulative fill state for one order, built from WS fill events.
#[derive(Debug, Clone, Default)]
pub struct KalshiOrderFillState {
    pub filled: i64,
    pub cost_cents: i64,
    pub last_fill_ms: u64,
}

/// Tracks our account's fills pushed over the `fill` WS channel, keyed by
/// order_id. Mirrors `PolyUserFillTracker`. The maker engine awaits fill
/// events here instead of polling REST; REST `get_order` remains the
/// slower fallback/reconciliation path, never the only path.
pub struct KalshiFillTracker {
    fills: tokio::sync::RwLock<std::collections::HashMap<String, KalshiOrderFillState>>,
    /// Trade ids already applied. A WS reconnect may replay fill events;
    /// double-counting would make the maker hedge MORE than it owns
    /// (reverse exposure), so dedup here is a safety property, not an
    /// optimization. Cleared wholesale at a size cap — dedup only matters
    /// within a reconnect window.
    seen_trades: tokio::sync::RwLock<std::collections::HashSet<String>>,
    notify: tokio::sync::Notify,
    fill_events: std::sync::atomic::AtomicU64,
}

impl KalshiFillTracker {
    pub fn new() -> Self {
        Self {
            fills: tokio::sync::RwLock::new(std::collections::HashMap::new()),
            seen_trades: tokio::sync::RwLock::new(std::collections::HashSet::new()),
            notify: tokio::sync::Notify::new(),
            fill_events: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Total fill events seen this connection (health/diagnostics).
    pub fn fill_event_count(&self) -> u64 {
        self.fill_events.load(Ordering::Relaxed)
    }

    pub async fn record_fill(
        &self,
        order_id: &str,
        contracts: i64,
        price_cents: i64,
        trade_id: Option<&str>,
    ) {
        if contracts <= 0 {
            return;
        }
        if let Some(tid) = trade_id {
            let mut seen = self.seen_trades.write().await;
            if seen.len() > 20_000 {
                seen.clear();
            }
            if !seen.insert(tid.to_string()) {
                return; // replayed fill event — already counted
            }
        }
        {
            let mut map = self.fills.write().await;
            let entry = map.entry(order_id.to_string()).or_default();
            entry.filled += contracts;
            entry.cost_cents += contracts * price_cents;
            entry.last_fill_ms = crate::types::unix_time_ms();
        }
        self.fill_events.fetch_add(1, Ordering::Relaxed);
        self.notify.notify_waiters();
    }

    pub async fn snapshot(&self, order_id: &str) -> Option<KalshiOrderFillState> {
        self.fills.read().await.get(order_id).cloned()
    }

    /// Drop an order's state once its lifecycle is terminal (bound memory).
    pub async fn forget(&self, order_id: &str) {
        self.fills.write().await.remove(order_id);
    }

    /// Wait until `order_id` has strictly more than `prev_filled` contracts
    /// filled, or `timeout` elapses. Returns the new state on progress.
    pub async fn wait_for_fill(
        &self,
        order_id: &str,
        prev_filled: i64,
        timeout: Duration,
    ) -> Option<KalshiOrderFillState> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            // Arm the waiter BEFORE checking state so a fill landing between
            // the check and the await cannot be missed.
            let notified = self.notify.notified();
            if let Some(state) = self.snapshot(order_id).await {
                if state.filled > prev_filled {
                    return Some(state);
                }
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(remaining) => return None,
            }
        }
    }
}

impl Default for KalshiFillTracker {
    fn default() -> Self {
        Self::new()
    }
}

// =============================================================================
// Public trade feed (ghost-fill source for maker shadow mode)
// =============================================================================

/// One public trade print, broadcast to maker ghost lifecycles. Matching is by
/// ticker hash so a lifecycle can keep listening after its market's slot rolls.
#[derive(Debug, Clone, Copy)]
pub struct KalshiTradePrint {
    pub ticker_hash: u64,
    pub yes_cents: i64,
    pub count: i64,
    pub ts_ms: u64,
}

pub struct KalshiTradeFeed {
    tx: tokio::sync::broadcast::Sender<KalshiTradePrint>,
}

impl KalshiTradeFeed {
    pub fn new() -> Self {
        // Lagging ghost receivers may drop old prints (broadcast semantics);
        // acceptable — a missed ghost fill is a conservative error.
        let (tx, _) = tokio::sync::broadcast::channel(1024);
        Self { tx }
    }

    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<KalshiTradePrint> {
        self.tx.subscribe()
    }

    pub fn publish(&self, print: KalshiTradePrint) {
        let _ = self.tx.send(print); // no receivers is fine
    }
}

impl Default for KalshiTradeFeed {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Serialize)]
struct SubscribeCmd {
    id: i32,
    cmd: &'static str,
    params: SubscribeParams,
}

#[derive(Serialize)]
struct SubscribeParams {
    channels: Vec<&'static str>,
    market_tickers: Vec<String>,
}

// =============================================================================
// WebSocket Runner
// =============================================================================

/// WebSocket runner
pub async fn run_ws(
    config: &KalshiConfig,
    state: Arc<GlobalState>,
    exec_tx: mpsc::Sender<FastExecutionRequest>,
    threshold_cents: PriceCents,
    reload: Option<WsReload>,
    fill_tracker: Option<Arc<KalshiFillTracker>>,
    trade_feed: Option<Arc<KalshiTradeFeed>>,
) -> Result<()> {
    let tickers: Vec<String> = state
        .markets
        .iter()
        .take(state.market_count())
        .filter_map(|m| m.pair().map(|p| p.kalshi_market_ticker.to_string()))
        .collect();

    if tickers.is_empty() {
        info!("[KALSHI] No markets to monitor");
        tokio::time::sleep(Duration::from_secs(u64::MAX)).await;
        return Ok(());
    }

    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .to_string();

    let signature = config.sign(&format!("{}GET/trade-api/ws/v2", timestamp))?;

    let request = Request::builder()
        .uri(KALSHI_WS_URL)
        .header("KALSHI-ACCESS-KEY", &config.api_key_id)
        .header("KALSHI-ACCESS-SIGNATURE", &signature)
        .header("KALSHI-ACCESS-TIMESTAMP", &timestamp)
        .header("Host", "api.elections.kalshi.com")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header(
            "Sec-WebSocket-Key",
            tokio_tungstenite::tungstenite::handshake::client::generate_key(),
        )
        .body(())?;

    let (ws_stream, _) = connect_async(request)
        .await
        .context("Failed to connect to Kalshi")?;
    info!("[KALSHI] Connected");

    let (mut write, mut read) = ws_stream.split();

    // Subscribe to all tickers. The public `trade` channel rides the same
    // market-scoped subscription when the maker ghost feed wants prints.
    let mut channels = vec!["orderbook_delta"];
    if trade_feed.is_some() {
        channels.push("trade");
    }
    let subscribe_msg = SubscribeCmd {
        id: 1,
        cmd: "subscribe",
        params: SubscribeParams {
            channels,
            market_tickers: tickers.clone(),
        },
    };

    write
        .send(Message::Text(serde_json::to_string(&subscribe_msg)?))
        .await?;
    info!("[KALSHI] Subscribed to {} markets", tickers.len());

    // The `fill` channel is account-level: subscribe separately, no tickers.
    if fill_tracker.is_some() {
        let fill_subscribe = SubscribeCmd {
            id: 2,
            cmd: "subscribe",
            params: SubscribeParams {
                channels: vec!["fill"],
                market_tickers: Vec::new(),
            },
        };
        write
            .send(Message::Text(serde_json::to_string(&fill_subscribe)?))
            .await?;
        info!("[KALSHI] Subscribed to account fill channel");
    }
    debug!(
        "[KALSHI] Market tickers: {:?}",
        &tickers[..tickers.len().min(5)]
    );

    let clock = NanoClock::new();

    let mut books: std::collections::HashMap<u16, LocalBidBook> = std::collections::HashMap::new();
    let mut ping_interval = interval(Duration::from_secs(KALSHI_PING_INTERVAL_SECS));
    let connection_start = Instant::now();
    let mut last_message = Instant::now();

    loop {
        tokio::select! {
            _ = ping_interval.tick() => {
                debug!("[KALSHI] Sending ping (last_msg age: {}s)", last_message.elapsed().as_secs());
                if let Err(e) = write.send(Message::Ping(vec![])).await {
                    error!("[KALSHI] Failed to send ping: {}", e);
                    break;
                }
            }

            msg = read.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        last_message = Instant::now();
                        match serde_json::from_str::<KalshiWsMessage>(&text) {
                            Ok(kalshi_msg) => {
                                // Fills are handled BEFORE market resolution: a fill
                                // for a market no longer in state (window rolled)
                                // must still be recorded, or the maker engine goes
                                // blind on exactly the fills it most needs to hedge.
                                if kalshi_msg.msg_type == "fill" {
                                    if let (Some(tracker), Some(body)) =
                                        (fill_tracker.as_ref(), kalshi_msg.msg.as_ref())
                                    {
                                        if let Some(order_id) = body.order_id.as_deref() {
                                            let contracts = body.fill_contracts();
                                            let price = body.fill_price_cents();
                                            info!(
                                                "[KALSHI][FILL] order={} {}x @{}¢ ticker={:?} taker={:?}",
                                                order_id, contracts, price,
                                                body.market_ticker, body.is_taker
                                            );
                                            tracker
                                                .record_fill(
                                                    order_id,
                                                    contracts,
                                                    price,
                                                    body.trade_id.as_deref(),
                                                )
                                                .await;
                                        }
                                    }
                                    continue;
                                }

                                // Public trade prints → ghost-fill feed. Also handled
                                // before market resolution (rolled windows included).
                                if kalshi_msg.msg_type == "trade" {
                                    if let (Some(feed), Some(body)) =
                                        (trade_feed.as_ref(), kalshi_msg.msg.as_ref())
                                    {
                                        if let (Some(ticker), Some(yes_cents)) =
                                            (body.market_ticker.as_ref(), body.yes_cents())
                                        {
                                            feed.publish(KalshiTradePrint {
                                                ticker_hash: fxhash_str(ticker),
                                                yes_cents,
                                                count: body.fill_contracts().max(1),
                                                ts_ms: crate::types::unix_time_ms(),
                                            });
                                        }
                                    }
                                    continue;
                                }

                                let ticker = kalshi_msg.msg.as_ref()
                                    .and_then(|m| m.market_ticker.as_ref());

                                let Some(ticker) = ticker else { continue };
                                let ticker_hash = fxhash_str(ticker);

                                let Some(market_id) = state.id_by_kalshi_hash(ticker_hash) else { continue };
                                let market = &state.markets[market_id as usize];

                                match kalshi_msg.msg_type.as_str() {
                                    "orderbook_snapshot" => {
                                        if let Some(body) = &kalshi_msg.msg {
                                            let book = books.entry(market_id).or_default();
                                            process_kalshi_snapshot(market, body, book);

                                            let arb_mask = market.check_arbs(threshold_cents);
                                            if arb_mask != 0 {
                                                send_kalshi_arb_request(market_id, market, arb_mask, &exec_tx, &clock).await;
                                            }
                                        }
                                    }
                                    "orderbook_delta" => {
                                        if let Some(body) = &kalshi_msg.msg {
                                            let book = books.entry(market_id).or_default();
                                            process_kalshi_delta(market, body, book);

                                            let arb_mask = market.check_arbs(threshold_cents);
                                            if arb_mask != 0 {
                                                send_kalshi_arb_request(market_id, market, arb_mask, &exec_tx, &clock).await;
                                            }
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            Err(e) => {
                                tracing::trace!("[KALSHI] WS parse error: {} (msg: {}...)", e, &text[..text.len().min(100)]);
                            }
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
                        warn!("[KALSHI] Server closed: {:?}", frame);
                        break;
                    }
                    Some(Err(e)) => {
                        error!("[KALSHI] WebSocket error: {} (uptime: {}s, last_msg: {}s ago)",
                               e, connection_start.elapsed().as_secs(), last_message.elapsed().as_secs());
                        break;
                    }
                    None => {
                        warn!("[KALSHI] Stream ended");
                        break;
                    }
                    _ => {}
                }
            }
        }

        if let Some(ref reload) = reload {
            if reload.changed() {
                info!("[KALSHI] Subscription reload requested");
                break;
            }
        }

        if last_message.elapsed() > Duration::from_secs(20) {
            warn!("[KALSHI] Stale connection, reconnecting...");
            break;
        }
    }

    Ok(())
}

#[inline]
fn parse_dollar_to_cents(s: &str) -> Option<i32> {
    let dollars: f64 = s.parse().ok()?;
    if !dollars.is_finite() {
        return None;
    }

    let cents = (dollars * 100.0).round();
    if cents < i32::MIN as f64 || cents > i32::MAX as f64 {
        return None;
    }

    Some(cents as i32)
}

#[inline]
fn parse_fp_to_int(s: &str) -> Option<i32> {
    let value: f64 = s.parse().ok()?;
    if !value.is_finite() {
        return None;
    }

    let rounded = value.round();
    if rounded < i32::MIN as f64 || rounded > i32::MAX as f64 {
        return None;
    }

    Some(rounded as i32)
}

#[inline]
fn apply_fixed_point_levels(
    side_book: &mut BTreeMap<i32, i32>,
    levels: &[Vec<String>],
    is_snapshot: bool,
) {
    for level in levels {
        if level.len() < 2 {
            continue;
        }

        let Some(price) = parse_dollar_to_cents(&level[0]) else {
            continue;
        };
        let Some(qty) = parse_fp_to_int(&level[1]) else {
            continue;
        };

        if qty > 0 {
            side_book.insert(price, qty);
        } else if !is_snapshot {
            side_book.remove(&price);
        }
    }
}

#[inline]
fn apply_legacy_levels(side_book: &mut BTreeMap<i32, i32>, levels: &[Vec<i64>], is_snapshot: bool) {
    for level in levels {
        if level.len() < 2 {
            continue;
        }

        let price = match i32::try_from(level[0]) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let qty = match i32::try_from(level[1]) {
            Ok(v) => v,
            Err(_) => continue,
        };

        if qty > 0 {
            side_book.insert(price, qty);
        } else if !is_snapshot {
            side_book.remove(&price);
        }
    }
}

/// Process Kalshi orderbook snapshot
#[inline]
fn process_kalshi_snapshot(
    market: &crate::types::AtomicMarketState,
    body: &KalshiWsMsgBody,
    book: &mut LocalBidBook,
) {
    book.yes.clear();
    book.no.clear();

    if let Some(levels) = &body.yes_dollars_fp {
        apply_fixed_point_levels(&mut book.yes, levels, true);
    } else if let Some(levels) = &body.yes {
        apply_legacy_levels(&mut book.yes, levels, true);
    }

    if let Some(levels) = &body.no_dollars_fp {
        apply_fixed_point_levels(&mut book.no, levels, true);
    } else if let Some(levels) = &body.no {
        apply_legacy_levels(&mut book.no, levels, true);
    }

    // Derive asks from best bids.
    let (no_ask, no_size) = book
        .yes
        .iter()
        .next_back()
        .map(|(&price, &qty)| {
            let ask = (100 - price) as PriceCents;
            let size = (qty as i64).clamp(0, u16::MAX as i64) as SizeCents;
            (ask, size)
        })
        .unwrap_or((0, 0));

    let (yes_ask, yes_size) = book
        .no
        .iter()
        .next_back()
        .map(|(&price, &qty)| {
            let ask = (100 - price) as PriceCents;
            let size = (qty as i64).clamp(0, u16::MAX as i64) as SizeCents;
            (ask, size)
        })
        .unwrap_or((0, 0));

    market.kalshi.store(yes_ask, no_ask, yes_size, no_size);

    let (yes_bid, yes_bid_size) = book
        .yes
        .iter()
        .next_back()
        .map(|(&price, &qty)| {
            let size = (qty as i64).clamp(0, u16::MAX as i64) as SizeCents;
            (price as PriceCents, size)
        })
        .unwrap_or((0, 0));
    let (no_bid, no_bid_size) = book
        .no
        .iter()
        .next_back()
        .map(|(&price, &qty)| {
            let size = (qty as i64).clamp(0, u16::MAX as i64) as SizeCents;
            (price as PriceCents, size)
        })
        .unwrap_or((0, 0));
    market
        .kalshi
        .store_bids(yes_bid, no_bid, yes_bid_size, no_bid_size);

    // Calculate depth metrics for YES side (from NO bids since we sell NO to get YES exposure)
    // Best bid for NO = highest price, depth within X cents means lower prices
    let yes_depth = calc_kalshi_depth(&book.no, no_bid as i32, yes_bid as i32);
    market.kalshi.update_yes_depth(yes_depth);

    // Calculate depth metrics for NO side (from YES bids since we sell YES to get NO exposure)
    let no_depth = calc_kalshi_depth(&book.yes, yes_bid as i32, no_bid as i32);
    market.kalshi.update_no_depth(no_depth);

    market.mark_kalshi_update_ms(crate::types::unix_time_ms());
}

/// Calculate depth metrics from a Kalshi bid book
#[inline]
fn calc_kalshi_depth(
    bids: &std::collections::BTreeMap<i32, i32>,
    best_bid: i32,
    opposite_bid: i32,
) -> crate::types::DepthMetrics {
    use crate::types::DepthMetrics;

    if best_bid == 0 || bids.is_empty() {
        return DepthMetrics::default();
    }

    let mut depth_5c: u32 = 0;
    let mut depth_10c: u32 = 0;

    // Kalshi bids are stored by price, we want depth within X cents of best
    for (&price, &qty) in bids.iter().rev() {
        let distance = (best_bid - price).abs();
        if distance <= 5 {
            depth_5c += qty as u32;
        }
        if distance <= 10 {
            depth_10c += qty as u32;
        }
    }

    // Spread = best_ask - best_bid in ask terms
    // For Kalshi: ask = 100 - opposite_bid, bid = best_bid
    // So spread = (100 - opposite_bid) - best_bid... but that doesn't make sense for same side
    // Actually for arb we care about: we BUY at ask (100 - best_bid), SELL at best_bid
    // Spread = ask - bid where bid is what we can sell at
    let spread = if opposite_bid > 0 {
        // Spread between YES ask (100 - no_bid) and YES bid (100 - no_ask)
        // This is complex, just store 0 for now - we mainly care about depth
        0
    } else {
        0
    };

    DepthMetrics {
        depth_5c: depth_5c.min(u16::MAX as u32) as u16,
        depth_10c: depth_10c.min(u16::MAX as u32) as u16,
        num_levels: bids.len().min(u16::MAX as usize) as u16,
        spread,
    }
}

/// Process Kalshi orderbook delta
#[inline]
fn process_kalshi_delta(
    market: &crate::types::AtomicMarketState,
    body: &KalshiWsMsgBody,
    book: &mut LocalBidBook,
) {
    if let Some(levels) = &body.yes_dollars_fp {
        apply_fixed_point_levels(&mut book.yes, levels, false);
    } else if let Some(levels) = &body.yes {
        apply_legacy_levels(&mut book.yes, levels, false);
    }

    if let Some(levels) = &body.no_dollars_fp {
        apply_fixed_point_levels(&mut book.no, levels, false);
    } else if let Some(levels) = &body.no {
        apply_legacy_levels(&mut book.no, levels, false);
    }

    let has_array_payload = body.yes_dollars_fp.is_some()
        || body.no_dollars_fp.is_some()
        || body.yes.is_some()
        || body.no.is_some();

    if !has_array_payload {
        let parsed_new = match (
            body.price_dollars.as_deref(),
            body.delta_fp.as_deref(),
            body.side.as_deref(),
        ) {
            (Some(price), Some(delta), Some(side)) => {
                match (parse_dollar_to_cents(price), parse_fp_to_int(delta)) {
                    (Some(price), Some(delta)) => Some((price, delta, side)),
                    _ => None,
                }
            }
            _ => None,
        };

        let parsed_old = match (body.price, body.delta, body.side.as_deref()) {
            (Some(price), Some(delta), Some(side)) => {
                match (i32::try_from(price), i32::try_from(delta)) {
                    (Ok(price), Ok(delta)) => Some((price, delta, side)),
                    _ => None,
                }
            }
            _ => None,
        };

        let (price_i32, delta_i32, side) = parsed_new.or(parsed_old).unwrap_or((0, 0, ""));

        if price_i32 > 0
            && delta_i32 != 0
            && (side.eq_ignore_ascii_case("yes") || side.eq_ignore_ascii_case("no"))
        {
            let side_book = if side.eq_ignore_ascii_case("yes") {
                &mut book.yes
            } else {
                &mut book.no
            };
            let current = side_book.get(&price_i32).copied().unwrap_or(0);
            let new_qty = current.saturating_add(delta_i32);
            if new_qty > 0 {
                side_book.insert(price_i32, new_qty);
            } else {
                side_book.remove(&price_i32);
            }
        }
    }

    let (no_ask, no_size) = book
        .yes
        .iter()
        .next_back()
        .map(|(&price, &qty)| {
            let ask = (100 - price) as PriceCents;
            let size = (qty as i64).clamp(0, u16::MAX as i64) as SizeCents;
            (ask, size)
        })
        .unwrap_or((0, 0));

    let (yes_ask, yes_size) = book
        .no
        .iter()
        .next_back()
        .map(|(&price, &qty)| {
            let ask = (100 - price) as PriceCents;
            let size = (qty as i64).clamp(0, u16::MAX as i64) as SizeCents;
            (ask, size)
        })
        .unwrap_or((0, 0));

    market.kalshi.store(yes_ask, no_ask, yes_size, no_size);

    let (yes_bid, yes_bid_size) = book
        .yes
        .iter()
        .next_back()
        .map(|(&price, &qty)| {
            let size = (qty as i64).clamp(0, u16::MAX as i64) as SizeCents;
            (price as PriceCents, size)
        })
        .unwrap_or((0, 0));
    let (no_bid, no_bid_size) = book
        .no
        .iter()
        .next_back()
        .map(|(&price, &qty)| {
            let size = (qty as i64).clamp(0, u16::MAX as i64) as SizeCents;
            (price as PriceCents, size)
        })
        .unwrap_or((0, 0));
    market
        .kalshi
        .store_bids(yes_bid, no_bid, yes_bid_size, no_bid_size);

    // Update depth metrics after delta
    let yes_depth = calc_kalshi_depth(&book.no, no_bid as i32, yes_bid as i32);
    market.kalshi.update_yes_depth(yes_depth);

    let no_depth = calc_kalshi_depth(&book.yes, yes_bid as i32, no_bid as i32);
    market.kalshi.update_no_depth(no_depth);

    market.mark_kalshi_update_ms(crate::types::unix_time_ms());
}

#[inline]
async fn send_kalshi_arb_request(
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
mod fill_parse_tests {
    use super::*;

    fn order_json(json: &str) -> KalshiOrderDetails {
        serde_json::from_str::<KalshiOrderResponse>(json).unwrap().order
    }

    /// Regression for the 2026-06-13 naked-position incident: Kalshi moved its
    /// order response to fixed-point string fields (`*_fp`, `*_dollars`). The
    /// struct read only the legacy integer names, so `filled_count()` returned 0
    /// on executed orders → bot skipped the hedge → naked positions.
    #[test]
    fn parses_fixed_point_fill_fields() {
        // The exact shape of the real order from the incident (4-contract fill).
        let o = order_json(
            r#"{"order":{"order_id":"x","status":"executed",
                "fill_count_fp":"4.00","initial_count_fp":"4.00","remaining_count_fp":"0.00",
                "taker_fill_cost_dollars":"2.360000","maker_fill_cost_dollars":"0.000000"}}"#,
        );
        assert_eq!(o.filled_count(), 4, "fixed-point fill must parse, not return 0");
        assert_eq!(o.remaining_count_val(), Some(0));
        assert_eq!(o.total_fill_cost_cents(), 236);
    }

    /// User-reported partial fill: 2.89 of 3 filled. Must register as filled
    /// (≈3, round-nearest so the hedge fully covers the position), never 0.
    #[test]
    fn parses_fractional_partial_fill() {
        let o = order_json(
            r#"{"order":{"order_id":"x","status":"executed",
                "fill_count_fp":"2.89","initial_count_fp":"3.00","remaining_count_fp":"0.00",
                "taker_fill_cost_dollars":"1.700000"}}"#,
        );
        assert_eq!(o.filled_count(), 3);
        assert!(o.filled_count() > 0, "partial fill must never read as zero");
        assert_eq!(o.total_fill_cost_cents(), 170);
    }

    /// Legacy integer fields still work (backward compat / WS-sourced).
    #[test]
    fn legacy_integer_fields_still_parse() {
        let o = order_json(
            r#"{"order":{"order_id":"x","status":"executed",
                "fill_count":5,"taker_fill_cost":300,"maker_fill_cost":0}}"#,
        );
        assert_eq!(o.filled_count(), 5);
        assert_eq!(o.total_fill_cost_cents(), 300);
    }

    /// A genuinely unfilled (canceled, 0 fill) order must read as 0.
    #[test]
    fn canceled_zero_fill_reads_zero() {
        let o = order_json(
            r#"{"order":{"order_id":"x","status":"canceled",
                "fill_count_fp":"0.00","initial_count_fp":"3.00","remaining_count_fp":"0.00"}}"#,
        );
        assert_eq!(o.filled_count(), 0);
    }
}

#[cfg(test)]
mod order_request_tests {
    use super::*;
    use std::borrow::Cow;

    /// Regression: Kalshi rejects orders unless *exactly one* of yes_price/no_price is
    /// set ("exactly one of yes_price, no_price, ... should be provided"). The old
    /// priceless market order hit this on every excess-close attempt (Feb 13 logs).
    #[test]
    fn every_constructor_sets_exactly_one_price_field() {
        for side in ["yes", "no"] {
            let side_static: &'static str = if side == "yes" { "yes" } else { "no" };
            let orders = [
                KalshiOrderRequest::ioc_buy(
                    Cow::Borrowed("T-1"),
                    side_static,
                    42,
                    5,
                    Cow::Borrowed("id"),
                ),
                KalshiOrderRequest::ioc_sell(
                    Cow::Borrowed("T-1"),
                    side_static,
                    42,
                    5,
                    Cow::Borrowed("id"),
                ),
                KalshiOrderRequest::market_sell(
                    Cow::Borrowed("T-1"),
                    side_static,
                    5,
                    Cow::Borrowed("id"),
                ),
                KalshiOrderRequest::market_buy(
                    Cow::Borrowed("T-1"),
                    side_static,
                    5,
                    Cow::Borrowed("id"),
                ),
            ];
            for (i, o) in orders.iter().enumerate() {
                let set = o.yes_price.is_some() as u8 + o.no_price.is_some() as u8;
                assert_eq!(
                    set, 1,
                    "constructor #{} side={} must set exactly one price",
                    i, side
                );
            }
        }
    }

    #[test]
    fn market_orders_are_ioc_limits_at_worst_price() {
        let sell =
            KalshiOrderRequest::market_sell(Cow::Borrowed("T-1"), "yes", 5, Cow::Borrowed("id"));
        assert_eq!(sell.order_type, "limit");
        assert_eq!(sell.time_in_force, Some("immediate_or_cancel"));
        assert_eq!(sell.yes_price, Some(1));

        let buy =
            KalshiOrderRequest::market_buy(Cow::Borrowed("T-1"), "no", 5, Cow::Borrowed("id"));
        assert_eq!(buy.order_type, "limit");
        assert_eq!(buy.time_in_force, Some("immediate_or_cancel"));
        assert_eq!(buy.no_price, Some(99));
    }

    #[test]
    fn serialized_order_omits_unset_price() {
        let req =
            KalshiOrderRequest::ioc_sell(Cow::Borrowed("T-1"), "no", 30, 2, Cow::Borrowed("id"));
        let json = serde_json::to_string(&req).unwrap();
        assert!(json.contains("\"no_price\":30"), "json={}", json);
        assert!(
            !json.contains("yes_price"),
            "unset side must be omitted entirely: {}",
            json
        );
    }

    /// Maker rest orders: GTC (no time_in_force), server-side expiry ALWAYS set,
    /// exactly one price field. The expiration_ts is the crash-safety guarantee —
    /// a rest without it could outlive a dead bot.
    #[test]
    fn rest_orders_are_gtc_with_mandatory_expiry() {
        for side in ["yes", "no"] {
            let side_static: &'static str = if side == "yes" { "yes" } else { "no" };
            let buy = KalshiOrderRequest::rest_buy(
                Cow::Borrowed("KXETH15M-X"),
                side_static,
                37,
                3,
                1_800_000_000,
                Cow::Borrowed("id"),
            );
            let sell = KalshiOrderRequest::rest_sell(
                Cow::Borrowed("KXETH15M-X"),
                side_static,
                63,
                3,
                1_800_000_000,
                Cow::Borrowed("id"),
            );
            for (o, action) in [(&buy, "buy"), (&sell, "sell")] {
                assert_eq!(o.action, action);
                assert_eq!(o.order_type, "limit");
                assert_eq!(o.time_in_force, None, "rest orders must NOT be IOC");
                assert_eq!(
                    o.expiration_ts,
                    Some(1_800_000_000),
                    "rest orders must carry a server-side expiry"
                );
                let set = o.yes_price.is_some() as u8 + o.no_price.is_some() as u8;
                assert_eq!(set, 1, "exactly one price field, side={}", side);
            }
        }
        let json = serde_json::to_string(&KalshiOrderRequest::rest_buy(
            Cow::Borrowed("T"),
            "no",
            37,
            3,
            1_800_000_000,
            Cow::Borrowed("id"),
        ))
        .unwrap();
        assert!(json.contains("\"expiration_ts\":1800000000"), "json={}", json);
        assert!(
            !json.contains("time_in_force"),
            "GTC must omit time_in_force: {}",
            json
        );
    }

    /// WS fill messages: integer shape (documented v2 format).
    #[test]
    fn ws_fill_integer_shape_parses() {
        let msg: KalshiWsMessage = serde_json::from_str(
            r#"{"type":"fill","msg":{"trade_id":"t1","order_id":"ord-1",
                "market_ticker":"KXETH15M-X","is_taker":false,"side":"no",
                "action":"buy","count":3,"yes_price":63,"no_price":37,"ts":1751000000}}"#,
        )
        .unwrap();
        assert_eq!(msg.msg_type, "fill");
        let body = msg.msg.unwrap();
        assert_eq!(body.order_id.as_deref(), Some("ord-1"));
        assert_eq!(body.fill_contracts(), 3);
        assert_eq!(body.fill_price_cents(), 37, "no-side fill must use no_price");
    }

    /// WS fill messages: fixed-point shape (assume Kalshi can migrate fills the
    /// way it migrated orders and orderbooks — parse both, never only one).
    #[test]
    fn ws_fill_fixed_point_shape_parses() {
        let msg: KalshiWsMessage = serde_json::from_str(
            r#"{"type":"fill","msg":{"order_id":"ord-2","market_ticker":"KXBTC15M-Y",
                "side":"yes","action":"buy","count_fp":"2.00",
                "yes_price_dollars":"0.4100","no_price_dollars":"0.5900"}}"#,
        )
        .unwrap();
        let body = msg.msg.unwrap();
        assert_eq!(body.fill_contracts(), 2);
        assert_eq!(body.fill_price_cents(), 41, "yes-side fill must use yes_price");
    }

    /// Public trade prints (ghost-fill source): integer and dollar-string
    /// price shapes both resolve to yes-cents.
    #[test]
    fn ws_trade_price_shapes_parse() {
        let m: KalshiWsMessage = serde_json::from_str(
            r#"{"type":"trade","msg":{"market_ticker":"KXSOL15M-Z","yes_price":42,
                "no_price":58,"count":5,"taker_side":"yes"}}"#,
        )
        .unwrap();
        let b = m.msg.unwrap();
        assert_eq!(b.yes_cents(), Some(42));
        assert_eq!(b.fill_contracts(), 5);

        let m2: KalshiWsMessage = serde_json::from_str(
            r#"{"type":"trade","msg":{"market_ticker":"KXSOL15M-Z",
                "yes_price_dollars":"0.4200","count_fp":"5.00"}}"#,
        )
        .unwrap();
        let b2 = m2.msg.unwrap();
        assert_eq!(b2.yes_cents(), Some(42));
        assert_eq!(b2.fill_contracts(), 5);
    }

    /// Tracker semantics: cumulative fills, wait wakes on progress, times out
    /// without it, and forget() drops state.
    #[tokio::test]
    async fn fill_tracker_accumulates_and_notifies() {
        use std::time::Duration;
        let tracker = std::sync::Arc::new(KalshiFillTracker::new());

        // Timeout path: no fills.
        assert!(tracker
            .wait_for_fill("ord-1", 0, Duration::from_millis(20))
            .await
            .is_none());

        // Fill lands while a waiter is parked.
        let t2 = tracker.clone();
        let waiter = tokio::spawn(async move {
            t2.wait_for_fill("ord-1", 0, Duration::from_secs(2)).await
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        tracker.record_fill("ord-1", 2, 37, Some("t-1")).await;
        let state = waiter.await.unwrap().expect("waiter must see the fill");
        assert_eq!(state.filled, 2);
        assert_eq!(state.cost_cents, 74);

        // Replayed event (same trade_id, e.g. WS reconnect) must NOT double-count:
        // overcounting would make the maker hedge contracts it does not own.
        tracker.record_fill("ord-1", 2, 37, Some("t-1")).await;
        assert_eq!(tracker.snapshot("ord-1").await.unwrap().filled, 2);

        // Cumulative: second partial adds up.
        tracker.record_fill("ord-1", 1, 38, Some("t-2")).await;
        let s = tracker.snapshot("ord-1").await.unwrap();
        assert_eq!(s.filled, 3);
        assert_eq!(s.cost_cents, 74 + 38);

        // No progress past prev_filled=3 → timeout.
        assert!(tracker
            .wait_for_fill("ord-1", 3, Duration::from_millis(20))
            .await
            .is_none());

        tracker.forget("ord-1").await;
        assert!(tracker.snapshot("ord-1").await.is_none());
    }

    /// V2 single-book mapping: buy/sell × yes/no → bid/ask at the YES price.
    /// A sign error here trades the WRONG SIDE of the book with real money.
    #[test]
    fn v2_mapping_covers_all_four_action_side_combos() {
        // (action, side, side_price_cents, expected_book_side, expected_price_str)
        let cases = [
            ("buy", "yes", 53, "bid", "0.53"),
            ("sell", "yes", 53, "ask", "0.53"),
            ("buy", "no", 37, "ask", "0.63"),  // buy NO @37 == sell YES @63
            ("sell", "no", 37, "bid", "0.63"), // sell NO @37 == buy YES @63
        ];
        for (action, side, cents, want_side, want_price) in cases {
            let side_static: &'static str = if side == "yes" { "yes" } else { "no" };
            let v1 = if action == "buy" {
                KalshiOrderRequest::ioc_buy(
                    Cow::Borrowed("T"),
                    side_static,
                    cents,
                    2,
                    Cow::Borrowed("id"),
                )
            } else {
                KalshiOrderRequest::ioc_sell(
                    Cow::Borrowed("T"),
                    side_static,
                    cents,
                    2,
                    Cow::Borrowed("id"),
                )
            };
            let v2 = KalshiOrderRequestV2::from_v1(&v1);
            assert_eq!(v2.side, want_side, "{} {} @{}", action, side, cents);
            assert_eq!(v2.price, want_price, "{} {} @{}", action, side, cents);
            assert_eq!(v2.count, "2.00");
            assert_eq!(v2.time_in_force, "immediate_or_cancel");
            assert!(v2.expiration_time.is_none(), "IOC must not carry expiry");
        }
    }

    /// Rest orders map to GTC + mandatory expiration_time; sells carry
    /// self_trade_prevention_type=maker so unwinds can never be blocked by
    /// our own rest.
    #[test]
    fn v2_rest_is_gtc_with_expiry_and_stp_rules_hold() {
        let rest = KalshiOrderRequest::rest_buy(
            Cow::Borrowed("T"),
            "no",
            37,
            3,
            1_800_000_000,
            Cow::Borrowed("id"),
        );
        let v2 = KalshiOrderRequestV2::from_v1(&rest);
        assert_eq!(v2.time_in_force, "good_till_canceled");
        assert_eq!(v2.expiration_time, Some(1_800_000_000));
        assert_eq!(v2.side, "ask");
        assert_eq!(v2.price, "0.63");
        assert_eq!(v2.self_trade_prevention_type, "taker_at_cross");

        let sell = KalshiOrderRequest::ioc_sell(
            Cow::Borrowed("T"),
            "no",
            29,
            1,
            Cow::Borrowed("id"),
        );
        assert_eq!(
            KalshiOrderRequestV2::from_v1(&sell).self_trade_prevention_type,
            "maker"
        );
        let json = serde_json::to_string(&v2).unwrap();
        assert!(json.contains("\"count\":\"3.00\""), "count must be a string: {}", json);
        assert!(json.contains("\"price\":\"0.63\""), "price must be a string: {}", json);
        assert!(json.contains("self_trade_prevention_type"), "{}", json);
    }

    /// V2 responses have no status field — it is synthesized from the counts.
    /// The 2026-06-13 lesson in v2 form: fill_count must parse, never read 0.
    #[test]
    fn v2_response_synthesizes_status_and_parses_fills() {
        let resting: KalshiOrderResponseV2 = serde_json::from_str(
            r#"{"order_id":"o1","fill_count":"0.00","remaining_count":"3.00","ts_ms":1}"#,
        )
        .unwrap();
        let r = resting.into_legacy();
        assert_eq!(r.order.status, "resting");
        assert_eq!(r.order.filled_count(), 0);
        assert_eq!(r.order.remaining_count_val(), Some(3));

        let executed: KalshiOrderResponseV2 = serde_json::from_str(
            r#"{"order_id":"o2","fill_count":"2.00","remaining_count":"0.00",
                "average_fill_price":"0.530000","average_fee_paid":"0.010000","ts_ms":1}"#,
        )
        .unwrap();
        let e = executed.into_legacy();
        assert_eq!(e.order.status, "executed");
        assert_eq!(e.order.filled_count(), 2, "v2 fills must parse, never 0");
        assert_eq!(e.order.total_fill_cost_cents(), 106, "2 × 53¢ notional");

        let canceled: KalshiOrderResponseV2 = serde_json::from_str(
            r#"{"order_id":"o3","fill_count":"0.00","remaining_count":"0.00","ts_ms":1}"#,
        )
        .unwrap();
        assert_eq!(canceled.into_legacy().order.status, "canceled");
    }

    /// A cancel response can carry fills that landed before the cancel (the
    /// cancel/fill race). It must parse through the same fixed-point path as
    /// placement responses — a cancel NEVER implies zero fill.
    #[test]
    fn cancel_response_partial_fill_parses_nonzero() {
        let resp: KalshiOrderResponse = serde_json::from_str(
            r#"{"order":{"order_id":"x","status":"canceled","ticker":"KXETH15M-Y",
                "fill_count_fp":"2.00","initial_count_fp":"5.00","remaining_count_fp":"0.00",
                "maker_fill_cost_dollars":"0.740000"}}"#,
        )
        .unwrap();
        assert_eq!(resp.order.filled_count(), 2, "cancel-race fills must be seen");
        assert_eq!(resp.order.total_fill_cost_cents(), 74);
        assert_eq!(resp.order.ticker.as_deref(), Some("KXETH15M-Y"));
    }
}
