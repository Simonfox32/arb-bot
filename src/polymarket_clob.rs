//! Polymarket CLOB (Central Limit Order Book) order execution client.
//!
//! This module provides high-performance order execution for the Polymarket CLOB,
//! including pre-computed authentication credentials and optimized request handling.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::polymarket_user_ws::PolyUserFillTracker;
use anyhow::{anyhow, Result};
use base64::engine::general_purpose::URL_SAFE;
use base64::Engine;
use ethers::signers::{LocalWallet, Signer};
use ethers::types::transaction::eip712::{Eip712, TypedData};
use ethers::types::H256;
use ethers::types::U256;
use hmac::{Hmac, Mac};
use reqwest::header::{HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Sha256;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tracing::{debug, info, warn};

const USER_AGENT: &str = "py_clob_client";
const MSG_TO_SIGN: &str = "This message attests that I control the given wallet";
const ZERO_ADDRESS: &str = "0x0000000000000000000000000000000000000000";
const BYTES32_ZERO: &str = "0x0000000000000000000000000000000000000000000000000000000000000000";

// Allow tuning eventual-consistency polling without recompiling.
const POLY_GET_ORDER_MAX_ATTEMPTS_DEFAULT: u32 = 24;
const POLY_GET_ORDER_BASE_DELAY_MS_DEFAULT: u64 = 200;
const POLY_GET_TRADE_MAX_ATTEMPTS_DEFAULT: u32 = 12;
const POLY_GET_TRADE_BASE_DELAY_MS_DEFAULT: u64 = 200;

fn order_debug_enabled() -> bool {
    std::env::var("ORDER_DEBUG")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

/// FOK orders are atomic: a POST response with status "matched" means the order
/// filled completely at the requested size. When enabled, skip REST fill polling
/// (1–5s of eventual consistency) and return immediately so the cross-platform
/// hedge can fire while the opportunity still exists. Cost starts as the
/// worst-case limit estimate and is corrected by the user-WS fill tracker /
/// reconcile_poly_for_reporting. Kill switch: EXEC_POLY_FOK_FAST_ACK=0.
fn fok_fast_ack_enabled() -> bool {
    static CACHED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *CACHED.get_or_init(|| {
        std::env::var("EXEC_POLY_FOK_FAST_ACK")
            .map(|v| v != "0" && !v.eq_ignore_ascii_case("false"))
            .unwrap_or(true)
    })
}

/// When enabled, BUY FOK orders use floor-quantized USDC (slightly less budget)
/// instead of ceil-quantized (slightly more budget). Reduces over-fill headroom
/// by at most $0.01 per order. Default: disabled (current behavior preserved).
fn poly_usdc_floor_enabled() -> bool {
    static CACHED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *CACHED.get_or_init(|| {
        std::env::var("EXEC_POLY_USDC_FLOOR")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
    })
}

/// Polymarket signature type depends on the wallet that funds/signs the order:
/// EOA=0, Polymarket proxy=1, Gnosis Safe=2, deposit wallet=3.
fn poly_signature_type() -> i32 {
    static CACHED: std::sync::OnceLock<i32> = std::sync::OnceLock::new();
    *CACHED.get_or_init(|| {
        match std::env::var("POLY_SIGNATURE_TYPE")
            .ok()
            .and_then(|v| v.parse::<i32>().ok())
        {
            Some(v @ 0..=3) => v,
            Some(v) => {
                warn!(
                    "[POLY][CONFIG] invalid POLY_SIGNATURE_TYPE={} (expected 0..3); defaulting to 1",
                    v
                );
                1
            }
            None => 1,
        }
    })
}

#[derive(Debug, Deserialize)]
struct PolyPostOrderResponse {
    /// Polymarket often returns 200 OK even when the order is rejected; use this flag.
    pub success: Option<bool>,
    #[serde(rename = "errorMsg")]
    pub error_msg: Option<String>,
    pub status: Option<String>,
    // Field name has varied in examples; accept common aliases.
    #[serde(rename = "orderID", alias = "orderId", alias = "order_id")]
    pub order_id: Option<String>,
    #[serde(rename = "takingAmount", alias = "taking_amount")]
    pub taking_amount: Option<String>,
    #[serde(rename = "makingAmount", alias = "making_amount")]
    pub making_amount: Option<String>,
}

fn post_matched_fill_from_amounts(
    side: &str,
    requested_size: f64,
    limit_price: f64,
    taking_amount: Option<&str>,
    making_amount: Option<&str>,
) -> (f64, f64, bool) {
    let taking = taking_amount.and_then(|v| v.parse::<f64>().ok());
    let making = making_amount.and_then(|v| v.parse::<f64>().ok());
    if side.eq_ignore_ascii_case("BUY") {
        match (taking, making) {
            (Some(shares), Some(cost)) if shares > 0.0 && cost >= 0.0 => (shares, cost, true),
            _ => (requested_size, requested_size * limit_price, false),
        }
    } else {
        match (making, taking) {
            (Some(shares), Some(proceeds)) if shares > 0.0 && proceeds >= 0.0 => {
                (shares, proceeds, true)
            }
            _ => (requested_size, requested_size * limit_price, false),
        }
    }
}

// ============================================================================
// PRE-COMPUTED EIP712 CONSTANTS
// ============================================================================

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiCreds {
    #[serde(rename = "apiKey")]
    pub api_key: String,
    #[serde(rename = "secret")]
    pub api_secret: String,
    #[serde(rename = "passphrase")]
    pub api_passphrase: String,
}

// ============================================================================
// PREPARED CREDENTIALS
// ============================================================================

#[derive(Clone)]
pub struct PreparedCreds {
    pub api_key: String,
    api_secret: String,
    api_passphrase: String,
    hmac_template: HmacSha256,
    api_key_header: HeaderValue,
    passphrase_header: HeaderValue,
}

impl PreparedCreds {
    pub fn from_api_creds(creds: &ApiCreds) -> Result<Self> {
        let decoded_secret = URL_SAFE.decode(&creds.api_secret)?;
        let hmac_template = HmacSha256::new_from_slice(&decoded_secret)
            .map_err(|e| anyhow!("Invalid HMAC key: {}", e))?;

        let api_key_header = HeaderValue::from_str(&creds.api_key)
            .map_err(|e| anyhow!("Invalid API key for header: {}", e))?;
        let passphrase_header = HeaderValue::from_str(&creds.api_passphrase)
            .map_err(|e| anyhow!("Invalid passphrase for header: {}", e))?;

        Ok(Self {
            api_key: creds.api_key.clone(),
            api_secret: creds.api_secret.clone(),
            api_passphrase: creds.api_passphrase.clone(),
            hmac_template,
            api_key_header,
            passphrase_header,
        })
    }

    /// Sign message using prewarmed HMAC
    #[inline]
    pub fn sign(&self, message: &[u8]) -> Vec<u8> {
        let mut mac = self.hmac_template.clone();
        mac.update(message);
        mac.finalize().into_bytes().to_vec()
    }

    /// Sign and return base64 (for L2 headers)
    #[inline]
    pub fn sign_b64(&self, message: &[u8]) -> String {
        URL_SAFE.encode(self.sign(message))
    }

    /// Get cached API key header
    #[inline]
    pub fn api_key_header(&self) -> HeaderValue {
        self.api_key_header.clone()
    }

    /// Get cached passphrase header
    #[inline]
    pub fn passphrase_header(&self) -> HeaderValue {
        self.passphrase_header.clone()
    }

    pub fn api_secret(&self) -> &str {
        &self.api_secret
    }

    pub fn api_passphrase(&self) -> &str {
        &self.api_passphrase
    }
}

fn add_default_headers(headers: &mut HeaderMap) {
    headers.insert("User-Agent", HeaderValue::from_static(USER_AGENT));
    headers.insert("Accept", HeaderValue::from_static("*/*"));
    headers.insert("Connection", HeaderValue::from_static("keep-alive"));
    headers.insert("Content-Type", HeaderValue::from_static("application/json"));
}

#[inline(always)]
fn current_unix_ts() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn clob_auth_digest(chain_id: u64, address_str: &str, timestamp: u64, nonce: u64) -> Result<H256> {
    let typed_json = json!({
        "types": {
            "EIP712Domain": [
                {"name": "name", "type": "string"},
                {"name": "version", "type": "string"},
                {"name": "chainId", "type": "uint256"}
            ],
            "ClobAuth": [
                {"name": "address", "type": "address"},
                {"name": "timestamp", "type": "string"},
                {"name": "nonce", "type": "uint256"},
                {"name": "message", "type": "string"}
            ]
        },
        "primaryType": "ClobAuth",
        "domain": { "name": "ClobAuthDomain", "version": "1", "chainId": chain_id },
        "message": { "address": address_str, "timestamp": timestamp.to_string(), "nonce": nonce, "message": MSG_TO_SIGN }
    });
    let typed: TypedData = serde_json::from_value(typed_json)?;
    Ok(typed.encode_eip712()?.into())
}

/// Order data for EIP712 signing (references to avoid clones in hot path).
/// CLOB v2 struct: no taker/nonce/feeRateBps; adds timestamp/metadata/builder.
struct OrderData<'a> {
    maker: &'a str,
    token_id: &'a str,
    maker_amount: &'a str,
    taker_amount: &'a str,
    side: i32,
    signer: &'a str,
    signature_type: i32,
    salt: u128,
    timestamp: &'a str,
    metadata: &'a str,
    builder: &'a str,
}

#[derive(Debug, Clone, Serialize)]
pub struct OrderStruct {
    pub salt: u128,
    pub maker: String,
    pub signer: String,
    #[serde(rename = "tokenId")]
    pub token_id: String,
    #[serde(rename = "makerAmount")]
    pub maker_amount: String,
    #[serde(rename = "takerAmount")]
    pub taker_amount: String,
    pub expiration: String,
    pub side: i32,
    #[serde(rename = "signatureType")]
    pub signature_type: i32,
    pub timestamp: String,
    pub metadata: String,
    pub builder: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SignedOrder {
    pub order: OrderStruct,
    pub signature: String,
}

impl SignedOrder {
    pub fn post_body(&self, owner: &str, order_type: &str) -> String {
        // CLOB v2 POST shape: drops taker/nonce/feeRateBps; adds timestamp/
        // metadata/builder and top-level deferExec/postOnly. salt + signatureType
        // are JSON numbers; everything else string. Matches order_to_json_v2.
        let side_str = if self.order.side == 0 { "BUY" } else { "SELL" };
        let mut buf = String::with_capacity(640);
        buf.push_str(r#"{"order":{"salt":"#);
        buf.push_str(&self.order.salt.to_string());
        buf.push_str(r#","maker":""#);
        buf.push_str(&self.order.maker);
        buf.push_str(r#"","signer":""#);
        buf.push_str(&self.order.signer);
        buf.push_str(r#"","tokenId":""#);
        buf.push_str(&self.order.token_id);
        buf.push_str(r#"","makerAmount":""#);
        buf.push_str(&self.order.maker_amount);
        buf.push_str(r#"","takerAmount":""#);
        buf.push_str(&self.order.taker_amount);
        buf.push_str(r#"","side":""#);
        buf.push_str(side_str);
        buf.push_str(r#"","expiration":""#);
        buf.push_str(&self.order.expiration);
        buf.push_str(r#"","signatureType":"#);
        buf.push_str(&self.order.signature_type.to_string());
        buf.push_str(r#","timestamp":""#);
        buf.push_str(&self.order.timestamp);
        buf.push_str(r#"","metadata":""#);
        buf.push_str(&self.order.metadata);
        buf.push_str(r#"","builder":""#);
        buf.push_str(&self.order.builder);
        buf.push_str(r#"","signature":""#);
        buf.push_str(&self.signature);
        buf.push_str(r#""},"owner":""#);
        buf.push_str(owner);
        buf.push_str(r#"","orderType":""#);
        buf.push_str(order_type);
        buf.push_str(r#"","deferExec":false,"postOnly":false}"#);
        buf
    }
}

#[inline(always)]
fn generate_seed() -> u128 {
    (SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos()
        % u128::from(u32::MAX)) as u128
}

// ============================================================================
// ORDER CALCULATIONS
// ============================================================================

/// Convert f64 price (0.0-1.0) to basis points (0-10000)
/// e.g., 0.65 -> 6500
#[inline(always)]
pub fn price_to_bps(price: f64) -> u64 {
    ((price * 10000.0).round() as i64).max(0) as u64
}

// Polymarket uses 6-decimal base units on-chain (USDC has 6 decimals; CTF shares are also 6).
// For *marketable* (FOK) orders, the API additionally enforces:
//   - makerAmount (USDC): max 2 decimals  => amount_in_micro must be a multiple of 10_000
//   - takerAmount (shares): max 4 decimals => amount_in_micro must be a multiple of 100
const POLY_USDC_SCALE: u128 = 1_000_000;
const POLY_SHARE_SCALE: u128 = 1_000_000;
const POLY_USDC_QUANT: u128 = 10_000; // 0.01 USDC in micro
const POLY_SHARE_QUANT_4DP: u128 = 100; // 0.0001 shares in micro
const POLY_SHARE_QUANT_2DP: u128 = 10_000; // 0.01 shares in micro

#[inline(always)]
fn ceil_div_u128(n: u128, d: u128) -> u128 {
    if d == 0 {
        return 0;
    }
    (n + (d - 1)) / d
}

#[inline(always)]
fn quantize_floor(amount: u128, quantum: u128) -> u128 {
    if quantum == 0 {
        return amount;
    }
    (amount / quantum) * quantum
}

#[inline(always)]
fn quantize_ceil(amount: u128, quantum: u128) -> u128 {
    if quantum == 0 {
        return amount;
    }
    ceil_div_u128(amount, quantum) * quantum
}

/// Convert f64 share size into Polymarket share base units (1e6), quantized to 4dp.
///
/// Returns a *micro-share* integer that is always a multiple of 100.
///
/// Example: 12.34567 shares -> 12_345_700 micro-shares (rounded to 4dp => 12.3457)
#[inline(always)]
pub fn size_to_share_micro_4dp_ceil(size: f64) -> u64 {
    let raw = ((size * POLY_SHARE_SCALE as f64).ceil() as i128).max(0) as u128;
    quantize_ceil(raw, POLY_SHARE_QUANT_4DP) as u64
}

/// Convert f64 share size into Polymarket share base units (1e6), quantized to 2dp.
///
/// Returns a *micro-share* integer that is always a multiple of 10_000.
///
/// Example: 12.34567 shares -> 12_340_000 micro-shares (floored to 2dp => 12.34)
#[inline(always)]
pub fn size_to_share_micro_2dp_floor(size: f64) -> u64 {
    let raw = ((size * POLY_SHARE_SCALE as f64).floor() as i128).max(0) as u128;
    quantize_floor(raw, POLY_SHARE_QUANT_2DP) as u64
}

/// BUY order calculation (FOK/marketable)
///
/// Input:
/// - taker size in micro-shares (1e6), quantized to 4dp (multiple of 100)
/// - price in bps (1e4)
///
/// Output (side=0, maker_amount, taker_amount):
/// - maker_amount: micro-USDC (1e6), quantized to 2dp (multiple of 10_000)
/// - taker_amount: micro-shares (1e6), quantized to 4dp (multiple of 100)
#[inline(always)]
pub fn get_order_amounts_buy(taker_share_micro: u64, price_bps: u64) -> (i32, u128, u128) {
    let taker = taker_share_micro as u128;

    // notional_micro_usdc_raw = ceil( shares * price * 1e6 )
    // shares = taker / 1e6, price = price_bps / 1e4
    // => notional_micro_usdc_raw = ceil( taker * price_bps / 1e4 )
    let numer = taker.saturating_mul(price_bps as u128);
    let raw = ceil_div_u128(numer, 10_000u128);

    // Enforce 2dp USDC for marketable orders.
    let maker = if poly_usdc_floor_enabled() {
        quantize_floor(raw, POLY_USDC_QUANT)
    } else {
        quantize_ceil(raw, POLY_USDC_QUANT)
    };
    (0, maker, taker)
}

/// SELL order calculation (FOK/marketable)
///
/// Input:
/// - maker size in micro-shares (1e6), quantized to 4dp (multiple of 100)
/// - price in bps (1e4)
///
/// Output (side=1, maker_amount, taker_amount):
/// - maker_amount: micro-shares (1e6), quantized to 4dp (multiple of 100)
/// - taker_amount: micro-USDC (1e6), quantized to 2dp (multiple of 10_000)
#[inline(always)]
pub fn get_order_amounts_sell(maker_share_micro: u64, price_bps: u64) -> (i32, u128, u128) {
    let maker = maker_share_micro as u128;

    // notional_micro_usdc_raw = floor( taker * price_bps / 1e4 )
    let numer = maker.saturating_mul(price_bps as u128);
    let raw = numer / 10_000u128;

    // Enforce 2dp USDC for marketable orders.
    let taker = quantize_floor(raw, POLY_USDC_QUANT);
    (1, maker, taker)
}

/// Validate price is within allowed range for tick=0.01
#[inline(always)]
pub fn price_valid(price_bps: u64) -> bool {
    // For tick=0.01: price must be >= 0.01 (100 bps) and <= 0.99 (9900 bps)
    price_bps >= 100 && price_bps <= 9900
}

fn normalize_price(price: f64) -> f64 {
    if price <= 0.0 {
        return price;
    }
    if price > 1.0 && price <= 100.0 {
        return price / 100.0;
    }
    if price > 100.0 && price <= 10_000.0 {
        return price / 10_000.0;
    }
    price
}

fn normalize_size(size: f64) -> f64 {
    if size <= 0.0 {
        return size;
    }
    if size > POLY_SHARE_SCALE as f64 {
        return size / (POLY_SHARE_SCALE as f64);
    }
    size
}

fn value_to_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

fn value_to_u128(value: &Value) -> Option<u128> {
    match value {
        Value::Number(n) => n.as_u64().map(|v| v as u128),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() || !trimmed.chars().all(|c| c.is_ascii_digit()) {
                return None;
            }
            trimmed.parse::<u128>().ok()
        }
        _ => None,
    }
}

fn parse_f64_keys(value: &Value, keys: &[&str]) -> Option<f64> {
    let map = value.as_object()?;
    for key in keys {
        if let Some(val) = map.get(*key) {
            if let Some(parsed) = value_to_f64(val) {
                return Some(parsed);
            }
        }
    }
    None
}

fn parse_u128_keys(value: &Value, keys: &[&str]) -> Option<u128> {
    let map = value.as_object()?;
    for key in keys {
        if let Some(val) = map.get(*key) {
            if let Some(parsed) = value_to_u128(val) {
                return Some(parsed);
            }
        }
    }
    None
}

fn extract_trade_id(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        Value::Object(map) => {
            for key in ["id", "trade_id", "tradeId"] {
                if let Some(val) = map.get(key) {
                    if let Some(parsed) = value_to_u128(val) {
                        return Some(parsed.to_string());
                    }
                    if let Some(parsed) = val.as_str() {
                        if !parsed.trim().is_empty() {
                            return Some(parsed.trim().to_string());
                        }
                    }
                }
            }
            None
        }
        _ => None,
    }
}

fn extract_trade_price_size(value: &Value) -> Option<(f64, f64)> {
    match value {
        Value::Array(items) => {
            for item in items {
                if let Some(result) = extract_trade_price_size(item) {
                    return Some(result);
                }
            }
            None
        }
        Value::Object(map) => {
            if let Some(nested) = map.get("trade").or_else(|| map.get("data")) {
                if let Some(result) = extract_trade_price_size(nested) {
                    return Some(result);
                }
            }

            let price_keys = [
                "price",
                "fill_price",
                "match_price",
                "avg_price",
                "price_cents",
                "priceCents",
                "price_bps",
                "priceBps",
            ];
            let size_keys = [
                "size",
                "quantity",
                "amount",
                "fill_size",
                "filled_size",
                "size_matched",
                "matched_size",
            ];
            if let (Some(price_raw), Some(size_raw)) = (
                parse_f64_keys(value, &price_keys),
                parse_f64_keys(value, &size_keys),
            ) {
                let price = normalize_price(price_raw);
                let size = normalize_size(size_raw);
                if price > 0.0 && price <= 1.0 && size > 0.0 {
                    return Some((price, size));
                }
            }

            let maker_amount = parse_u128_keys(value, &["maker_amount", "makerAmount"]);
            let taker_amount = parse_u128_keys(value, &["taker_amount", "takerAmount"]);
            if let (Some(maker_amt), Some(taker_amt)) = (maker_amount, taker_amount) {
                if maker_amt > 0 && taker_amt > 0 {
                    let maker_f = maker_amt as f64;
                    let taker_f = taker_amt as f64;
                    let price_if_maker_shares = taker_f / maker_f;
                    let price_if_taker_shares = maker_f / taker_f;
                    if (0.0..=1.0).contains(&price_if_maker_shares) {
                        let size = maker_f / (POLY_SHARE_SCALE as f64);
                        if size > 0.0 {
                            return Some((price_if_maker_shares, size));
                        }
                    }
                    if (0.0..=1.0).contains(&price_if_taker_shares) {
                        let size = taker_f / (POLY_SHARE_SCALE as f64);
                        if size > 0.0 {
                            return Some((price_if_taker_shares, size));
                        }
                    }
                }
            }
            None
        }
        _ => None,
    }
}

fn order_typed_data(chain_id: u64, exchange: &str, data: &OrderData<'_>) -> Result<TypedData> {
    let typed_json = json!({
        "types": {
            "EIP712Domain": [
                {"name": "name", "type": "string"},
                {"name": "version", "type": "string"},
                {"name": "chainId", "type": "uint256"},
                {"name": "verifyingContract", "type": "address"}
            ],
            "Order": [
                {"name":"salt","type":"uint256"},
                {"name":"maker","type":"address"},
                {"name":"signer","type":"address"},
                {"name":"tokenId","type":"uint256"},
                {"name":"makerAmount","type":"uint256"},
                {"name":"takerAmount","type":"uint256"},
                {"name":"side","type":"uint8"},
                {"name":"signatureType","type":"uint8"},
                {"name":"timestamp","type":"uint256"},
                {"name":"metadata","type":"bytes32"},
                {"name":"builder","type":"bytes32"}
            ]
        },
        "primaryType": "Order",
        // CLOB v2: domain version "2", v2 exchange contract, and the reduced
        // order struct (no taker/expiration/nonce/feeRateBps; adds timestamp/
        // metadata/builder). For signatureType 0/1/2 this is signed with a plain
        // EIP-712 wallet signature (only type 3 / POLY_1271 uses the Solady wrapper).
        "domain": { "name": "Polymarket CTF Exchange", "version": "2", "chainId": chain_id, "verifyingContract": exchange },
        "message": {
            "salt": U256::from(data.salt),
            "maker": data.maker,
            "signer": data.signer,
            "tokenId": U256::from_dec_str(data.token_id)?,
            "makerAmount": U256::from_dec_str(data.maker_amount)?,
            "takerAmount": U256::from_dec_str(data.taker_amount)?,
            "side": data.side,
            "signatureType": data.signature_type,
            "timestamp": U256::from_dec_str(data.timestamp)?,
            "metadata": data.metadata,
            "builder": data.builder,
        }
    });
    Ok(serde_json::from_value(typed_json)?)
}

// CLOB v2 exchange contracts (the 2026 migration). v2 orders are EIP-712-signed
// against these with domain version "2"; the old v1 contracts/version produce the
// server's "invalid order version" rejection. Source: py-clob-client-v2 config.py.
fn get_exchange_address(chain_id: u64, neg_risk: bool) -> Result<String> {
    match (chain_id, neg_risk) {
        (137, true) => Ok("0xe2222d279d744050d28e00520010520000310F59".into()), // neg_risk_exchange_v2
        (137, false) => Ok("0xE111180000d2663C0091e4f400237545B87B996B".into()), // exchange_v2
        _ => Err(anyhow!("unsupported chain")),
    }
}

// ============================================================================
// ORDER TYPES FOR FOK/FAK
// ============================================================================

/// Order type for Polymarket
#[derive(Debug, Clone, Copy)]
pub enum PolyOrderType {
    /// Fill Or Kill - must be fully filled immediately or canceled
    FOK,
    /// Fill And Kill - fill what you can immediately, cancel the rest
    FAK,
}

impl PolyOrderType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::FOK => "FOK",
            Self::FAK => "FAK",
        }
    }
}

// ============================================================================
// GET ORDER RESPONSE
// ============================================================================

/// Response from GET /data/order/{order_id}
#[derive(Debug, Clone, Deserialize)]
pub struct PolymarketOrderResponse {
    pub status: String,
    pub price: String,
    pub size_matched: String,
    #[serde(default)]
    pub associate_trades: Vec<serde_json::Value>,
}

#[derive(Debug, Clone)]
struct PolyTradeSummary {
    total_size: f64,
    total_cost: f64,
}

// ============================================================================
// ORDERBOOK RESPONSE
// ============================================================================

#[derive(Debug, Clone, Deserialize)]
pub struct PolyOrderLevel {
    pub price: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PolyOrderbook {
    #[serde(default)]
    pub bids: Vec<PolyOrderLevel>,
}

// ============================================================================
// ASYNC CLIENT
// ============================================================================

/// Async Polymarket client for execution
pub struct PolymarketAsyncClient {
    host: String,
    chain_id: u64,
    http: reqwest::Client, // Async client with connection pooling
    wallet: Arc<LocalWallet>,
    funder: String,
    wallet_address_str: String,
    address_header: HeaderValue,
}

impl PolymarketAsyncClient {
    pub fn new(host: &str, chain_id: u64, private_key: &str, funder: &str) -> Result<Self> {
        let wallet = private_key.parse::<LocalWallet>()?.with_chain_id(chain_id);
        let wallet_address_str = format!("{:?}", wallet.address());
        let address_header = HeaderValue::from_str(&wallet_address_str)
            .map_err(|e| anyhow!("Invalid wallet address for header: {}", e))?;

        // Build async client with connection pooling and keepalive
        let http = reqwest::Client::builder()
            .pool_max_idle_per_host(10)
            .pool_idle_timeout(std::time::Duration::from_secs(90))
            .tcp_keepalive(std::time::Duration::from_secs(30))
            .tcp_nodelay(true)
            .timeout(std::time::Duration::from_secs(10))
            .build()?;

        Ok(Self {
            host: host.trim_end_matches('/').to_string(),
            chain_id,
            http,
            wallet: Arc::new(wallet),
            funder: funder.to_string(),
            wallet_address_str,
            address_header,
        })
    }

    /// Build L1 headers for authentication (derive-api-key)
    /// wallet.sign_hash() is CPU-bound (~1ms), safe to call in async context
    fn build_l1_headers(&self, nonce: u64) -> Result<HeaderMap> {
        let timestamp = current_unix_ts();
        let digest = clob_auth_digest(self.chain_id, &self.wallet_address_str, timestamp, nonce)?;
        let sig = self.wallet.sign_hash(digest)?;
        let mut headers = HeaderMap::new();
        headers.insert("POLY_ADDRESS", self.address_header.clone());
        headers.insert(
            "POLY_SIGNATURE",
            HeaderValue::from_str(&format!("0x{}", sig))?,
        );
        headers.insert(
            "POLY_TIMESTAMP",
            HeaderValue::from_str(&timestamp.to_string())?,
        );
        headers.insert("POLY_NONCE", HeaderValue::from_str(&nonce.to_string())?);
        add_default_headers(&mut headers);
        Ok(headers)
    }

    /// Derive API credentials from L1 wallet signature
    pub async fn derive_api_key(&self, nonce: u64) -> Result<ApiCreds> {
        let url = format!("{}/auth/derive-api-key", self.host);
        let headers = self.build_l1_headers(nonce)?;
        let resp = self.http.get(&url).headers(headers).send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!("derive-api-key failed: {} {}", status, body));
        }
        Ok(resp.json().await?)
    }

    /// Build L2 headers for authenticated requests
    fn build_l2_headers(
        &self,
        method: &str,
        path: &str,
        body: Option<&str>,
        creds: &PreparedCreds,
    ) -> Result<HeaderMap> {
        let timestamp = current_unix_ts();
        let mut message = format!("{}{}{}", timestamp, method, path);
        if let Some(b) = body {
            message.push_str(b);
        }

        let sig_b64 = creds.sign_b64(message.as_bytes());

        let mut headers = HeaderMap::with_capacity(9);
        headers.insert("POLY_ADDRESS", self.address_header.clone());
        headers.insert("POLY_SIGNATURE", HeaderValue::from_str(&sig_b64)?);
        headers.insert(
            "POLY_TIMESTAMP",
            HeaderValue::from_str(&timestamp.to_string())?,
        );
        headers.insert("POLY_API_KEY", creds.api_key_header());
        headers.insert("POLY_PASSPHRASE", creds.passphrase_header());
        add_default_headers(&mut headers);
        Ok(headers)
    }

    /// Post order
    pub async fn post_order_async(
        &self,
        body: String,
        creds: &PreparedCreds,
    ) -> Result<reqwest::Response> {
        let path = "/order";
        let url = format!("{}{}", self.host, path);
        let headers = self.build_l2_headers("POST", path, Some(&body), creds)?;

        let resp = self
            .http
            .post(&url)
            .headers(headers)
            .body(body)
            .send()
            .await?;

        // Keep REST polling noise at debug level
        debug!("[POLY][REST] <- status={}", resp.status());

        Ok(resp)
    }

    /// Get order by ID
    pub async fn get_order_async(
        &self,
        order_id: &str,
        creds: &PreparedCreds,
    ) -> Result<PolymarketOrderResponse> {
        let path = format!("/data/order/{}", order_id);
        let url = format!("{}{}", self.host, path);
        let headers = self.build_l2_headers("GET", &path, None, creds)?;

        let resp = self.http.get(&url).headers(headers).send().await?;

        // Keep REST polling noise at debug level
        debug!("[POLY][REST] <- status={}", resp.status());

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!("get_order failed {}: {}", status, body));
        }

        // Polymarket sometimes returns `null` (or an empty body) briefly after placing an order.
        // Don't try to deserialize that into the response struct.
        let body = resp.text().await.unwrap_or_default();
        if order_debug_enabled() {
            debug!("[POLY][GET_ORDER_BODY] {}", body);
        }
        let trimmed = body.trim();
        if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("null") {
            return Err(anyhow!("get_order returned empty/null body"));
        }

        Ok(serde_json::from_str::<PolymarketOrderResponse>(trimmed)
            .map_err(|e| anyhow!("get_order decode failed: {} | body={}", e, trimmed))?)
    }

    /// Fetch available USDC collateral in cents from GET /balance-allowance.
    /// `POLY_SIGNATURE_TYPE` must match the funded wallet type.
    /// Response `balance` is a string in micro-USDC (1e6 = $1).
    /// NOTE: the L2 signature covers the bare endpoint path only — query params go
    /// in the URL but NOT in the signed message (matches py-clob-client; signing
    /// the full query string gets 401 "Unauthorized/Invalid api key").
    pub async fn get_collateral_balance_cents_async(&self, creds: &PreparedCreds) -> Result<i64> {
        let path = "/balance-allowance";
        let url = format!(
            "{}{}?asset_type=COLLATERAL&signature_type={}",
            self.host,
            path,
            poly_signature_type()
        );
        let headers = self.build_l2_headers("GET", path, None, creds)?;

        let resp = self.http.get(&url).headers(headers).send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!("get_balance_allowance failed {}: {}", status, body));
        }

        let body = resp.text().await.unwrap_or_default();
        let v: Value = serde_json::from_str(body.trim())
            .map_err(|e| anyhow!("get_balance_allowance decode failed: {} | body={}", e, body))?;
        let micro: i64 = v
            .get("balance")
            .and_then(|b| b.as_str())
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or_else(|| anyhow!("get_balance_allowance missing 'balance': {}", body))?;
        Ok(micro / 10_000) // micro-USDC → cents
    }

    pub async fn get_trade_value_async(
        &self,
        trade_id: &str,
        creds: &PreparedCreds,
    ) -> Result<Value> {
        let paths = [
            format!("/data/trade/{}", trade_id),
            format!("/data/trades/{}", trade_id),
        ];
        let mut last_err: Option<anyhow::Error> = None;
        for path in paths {
            let url = format!("{}{}", self.host, path);
            let headers = self.build_l2_headers("GET", &path, None, creds)?;

            let resp = self.http.get(&url).headers(headers).send().await?;

            // Keep REST polling noise at debug level
            debug!("[POLY][REST] <- status={}", resp.status());

            if !resp.status().is_success() {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                last_err = Some(anyhow!("get_trade failed {}: {}", status, body));
                continue;
            }

            let body = resp.text().await.unwrap_or_default();
            if order_debug_enabled() {
                debug!("[POLY][GET_TRADE_BODY] {}", body);
            }
            let trimmed = body.trim();
            if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("null") {
                last_err = Some(anyhow!("get_trade returned empty/null body"));
                continue;
            }

            return Ok(serde_json::from_str::<Value>(trimmed)
                .map_err(|e| anyhow!("get_trade decode failed: {} | body={}", e, trimmed))?);
        }

        Err(last_err.unwrap_or_else(|| anyhow!("get_trade failed for trade_id={}", trade_id)))
    }

    /// Check neg_risk for token - with caching
    pub async fn check_neg_risk(&self, token_id: &str) -> Result<bool> {
        let url = format!("{}/neg-risk?token_id={}", self.host, token_id);
        let resp = self
            .http
            .get(&url)
            .header("User-Agent", USER_AGENT)
            .send()
            .await?;

        if order_debug_enabled() {
            info!("[POLY][REST] <- status={}", resp.status());
        } else {
            debug!("[POLY][REST] <- status={}", resp.status());
        }

        let val: serde_json::Value = resp.json().await?;
        Ok(val["neg_risk"].as_bool().unwrap_or(false))
    }

    /// Get orderbook for a token
    pub async fn get_orderbook(&self, token_id: &str) -> Result<PolyOrderbook> {
        let url = format!("{}/book?token_id={}", self.host, token_id);
        let resp = self
            .http
            .get(&url)
            .header("User-Agent", USER_AGENT)
            .send()
            .await?;

        debug!("[POLY][BOOK] <- status={}", resp.status());

        let book: PolyOrderbook = resp.json().await?;
        Ok(book)
    }
}

/// Shared async client wrapper for use in execution engine
pub struct SharedAsyncClient {
    inner: Arc<PolymarketAsyncClient>,
    creds: PreparedCreds,
    chain_id: u64,
    /// Pre-cached neg_risk lookups
    neg_risk_cache: std::sync::RwLock<HashMap<String, bool>>,
    /// Pre-cached taker fee bps by token_id
    fee_rate_cache: std::sync::RwLock<HashMap<String, u16>>,
    /// Serialize Poly order submissions to prevent burst rejections from rate limiting.
    /// Polymarket silently drops concurrent FOK orders from the same account.
    order_semaphore: tokio::sync::Semaphore,
    /// Optional WS-based fill tracker for detecting fills faster than REST polling.
    fill_tracker: Option<Arc<PolyUserFillTracker>>,
}

impl SharedAsyncClient {
    pub fn new(client: PolymarketAsyncClient, creds: PreparedCreds, chain_id: u64) -> Self {
        Self {
            inner: Arc::new(client),
            creds,
            chain_id,
            neg_risk_cache: std::sync::RwLock::new(HashMap::new()),
            fee_rate_cache: std::sync::RwLock::new(HashMap::new()),
            order_semaphore: tokio::sync::Semaphore::new(1),
            fill_tracker: None,
        }
    }

    /// Set the WS fill tracker so the polling loop can detect fills faster.
    pub fn set_fill_tracker(&mut self, tracker: Arc<PolyUserFillTracker>) {
        self.fill_tracker = Some(tracker);
    }

    /// Load neg_risk cache from JSON file (output of build_sports_cache.py)
    pub fn load_cache(&self, path: &str) -> Result<usize> {
        let data = std::fs::read_to_string(path)?;
        let map: HashMap<String, bool> = serde_json::from_str(&data)?;
        let count = map.len();
        let mut cache = self.neg_risk_cache.write().unwrap();
        *cache = map;
        Ok(count)
    }

    /// Cache taker fee bps for a token (used when building signed orders).
    pub fn cache_fee_rate(&self, token_id: &str, fee_bps: u16) {
        if token_id.is_empty() {
            return;
        }
        let mut cache = self.fee_rate_cache.write().unwrap();
        cache.insert(token_id.to_string(), fee_bps);
    }

    /// Lookup cached taker fee bps for a token (defaults to 0 if unknown).
    pub fn fee_rate_bps(&self, token_id: &str) -> u16 {
        let cache = self.fee_rate_cache.read().unwrap();
        cache.get(token_id).copied().unwrap_or(0)
    }

    /// Get orderbook for a token
    pub async fn get_orderbook(&self, token_id: &str) -> Result<PolyOrderbook> {
        self.inner.get_orderbook(token_id).await
    }

    /// Available USDC collateral in cents (free balance, not locked in orders).
    pub async fn get_collateral_balance_cents(&self) -> Result<i64> {
        self.inner
            .get_collateral_balance_cents_async(&self.creds)
            .await
    }

    /// Get the current best bid price for a token (in dollars)
    pub async fn get_best_bid_price(&self, token_id: &str) -> Result<f64> {
        let orderbook = self.get_orderbook(token_id).await?;

        if orderbook.bids.is_empty() {
            return Err(anyhow!("No bids available for token {}", token_id));
        }

        let mut best_bid_price: Option<f64> = None;
        for level in &orderbook.bids {
            let price = level
                .price
                .parse::<f64>()
                .map_err(|e| anyhow!("Failed to parse bid price '{}': {}", level.price, e))?;
            best_bid_price = Some(best_bid_price.map_or(price, |best| best.max(price)));
        }

        best_bid_price.ok_or_else(|| anyhow!("No valid bids available for token {}", token_id))
    }

    /// Execute FOK buy order -
    pub async fn buy_fok(&self, token_id: &str, price: f64, size: f64) -> Result<PolyFillAsync> {
        debug_assert!(!token_id.is_empty(), "token_id must not be empty");
        debug_assert!(price > 0.0 && price < 1.0, "price must be 0 < p < 1");
        debug_assert!(size > 0.0, "size must be > 0");
        if order_debug_enabled() {
            info!(
                "[POLY] buy_fok request: token={} price={:.6} size={:.6}",
                token_id, price, size
            );
        } else {
            debug!(
                "[POLY] buy_fok request: token={} price={:.6} size={:.6}",
                token_id, price, size
            );
        }

        // Polymarket rejects marketable BUYs below $1.00 notional.
        // Enforce it in *the same units* the API checks: micro-USDC (1e6) with 2dp precision.
        let price_bps = price_to_bps(price);
        let taker_share_micro = size_to_share_micro_4dp_ceil(size);
        let (_side, maker_micro, _taker) = get_order_amounts_buy(taker_share_micro, price_bps);

        if maker_micro < POLY_USDC_SCALE {
            let notional_usdc = (maker_micro as f64) / (POLY_USDC_SCALE as f64);
            warn!(
            "[POLY] buy_fok rejected: below min notional: token={} price={:.4} size={:.4} maker_micro={} (<{}) notional=${:.4}",
            token_id, price, size, maker_micro, POLY_USDC_SCALE, notional_usdc
        );
            return Err(anyhow!(
            "Polymarket order below minimum notional: maker_micro={} (<{}), price={:.4}, size={:.4}, token={}",
            maker_micro, POLY_USDC_SCALE, price, size, token_id
        ));
        }

        // Convert back to f64 shares for the rest of the pipeline.
        let adj_size = (taker_share_micro as f64) / (POLY_SHARE_SCALE as f64);
        self.execute_order(token_id, price, adj_size, "BUY", PolyOrderType::FOK)
            .await
    }

    /// Execute FAK buy order -
    pub async fn buy_fak(&self, token_id: &str, price: f64, size: f64) -> Result<PolyFillAsync> {
        debug_assert!(!token_id.is_empty(), "token_id must not be empty");
        debug_assert!(price > 0.0 && price < 1.0, "price must be 0 < p < 1");
        debug_assert!(size > 0.0, "size must be > 0");
        if order_debug_enabled() {
            info!(
                "[POLY] buy_fak request: token={} price={:.6} size={:.6}",
                token_id, price, size
            );
        } else {
            debug!(
                "[POLY] buy_fak request: token={} price={:.6} size={:.6}",
                token_id, price, size
            );
        }

        // Polymarket rejects marketable BUYs below $1.00 notional.
        // Enforce it in *the same units* the API checks: micro-USDC (1e6) with 2dp precision.
        let price_bps = price_to_bps(price);
        let taker_share_micro = size_to_share_micro_4dp_ceil(size);
        let (_side, maker_micro, _taker) = get_order_amounts_buy(taker_share_micro, price_bps);

        if maker_micro < POLY_USDC_SCALE {
            let notional_usdc = (maker_micro as f64) / (POLY_USDC_SCALE as f64);
            warn!(
                "[POLY] buy_fak rejected: below min notional: token={} price={:.4} size={:.4} maker_micro={} (<{}) notional=${:.4}",
                token_id, price, size, maker_micro, POLY_USDC_SCALE, notional_usdc
            );
            return Err(anyhow!(
                "Polymarket order below minimum notional: maker_micro={} (<{}), price={:.4}, size={:.4}, token={}",
                maker_micro, POLY_USDC_SCALE, price, size, token_id
            ));
        }

        // Convert back to f64 shares for the rest of the pipeline.
        let adj_size = (taker_share_micro as f64) / (POLY_SHARE_SCALE as f64);
        self.execute_order(token_id, price, adj_size, "BUY", PolyOrderType::FAK)
            .await
    }

    /// Execute FOK buy order for an exact share size.
    ///
    /// Unlike `buy_fok`, this will **never** bump size to satisfy Polymarket's
    /// minimum marketable BUY notional. If the requested size at the given
    /// price would be rejected (< $1.00 notional in the API's micro-USDC units),
    /// this returns an error.
    pub async fn buy_fok_exact(
        &self,
        token_id: &str,
        price: f64,
        size: f64,
    ) -> Result<PolyFillAsync> {
        debug_assert!(!token_id.is_empty(), "token_id must not be empty");
        debug_assert!(price > 0.0 && price < 1.0, "price must be 0 < p < 1");
        debug_assert!(size > 0.0, "size must be > 0");

        let price_bps = price_to_bps(price);
        let taker_share_micro = size_to_share_micro_4dp_ceil(size);
        let (_side, maker_micro, _taker) = get_order_amounts_buy(taker_share_micro, price_bps);

        if maker_micro < POLY_USDC_SCALE {
            return Err(anyhow!(
                "Polymarket marketable BUY below $1.00 notional for exact size: size={:.4} price={:.4} maker_micro={} (<1e6). Increase TEST_TRADE_CONTRACTS or use a higher limit price.",
                size,
                price,
                maker_micro
            ));
        }

        // Quantize up to allowed share precision for BUY.
        let adj_size = (taker_share_micro as f64) / (POLY_SHARE_SCALE as f64);
        self.execute_order(token_id, price, adj_size, "BUY", PolyOrderType::FOK)
            .await
    }

    /// Execute FOK sell order -
    pub async fn sell_fok(&self, token_id: &str, price: f64, size: f64) -> Result<PolyFillAsync> {
        debug_assert!(!token_id.is_empty(), "token_id must not be empty");
        debug_assert!(price > 0.0 && price < 1.0, "price must be 0 < p < 1");
        debug_assert!(size > 0.0, "size must be > 0");
        // Enforce 2dp share precision for marketable sells (in micro units).
        let share_micro = size_to_share_micro_2dp_floor(size);
        if share_micro == 0 {
            return Err(anyhow!(
                "Polymarket sell size too small after 2dp quantization: size={:.6}",
                size
            ));
        }
        let adj_size = (share_micro as f64) / (POLY_SHARE_SCALE as f64);
        self.execute_order(token_id, price, adj_size, "SELL", PolyOrderType::FOK)
            .await
    }

    /// Execute FAK sell order -
    pub async fn sell_fak(&self, token_id: &str, price: f64, size: f64) -> Result<PolyFillAsync> {
        debug_assert!(!token_id.is_empty(), "token_id must not be empty");
        debug_assert!(price > 0.0 && price < 1.0, "price must be 0 < p < 1");
        debug_assert!(size > 0.0, "size must be > 0");
        // Enforce 2dp share precision for marketable sells (in micro units).
        let share_micro = size_to_share_micro_2dp_floor(size);
        if share_micro == 0 {
            return Err(anyhow!(
                "Polymarket sell size too small after 2dp quantization: size={:.6}",
                size
            ));
        }
        let adj_size = (share_micro as f64) / (POLY_SHARE_SCALE as f64);
        self.execute_order(token_id, price, adj_size, "SELL", PolyOrderType::FAK)
            .await
    }

    async fn execute_order(
        &self,
        token_id: &str,
        price: f64,
        size: f64,
        side: &str,
        order_type: PolyOrderType,
    ) -> Result<PolyFillAsync> {
        // Serialize order submissions to prevent Polymarket from silently dropping
        // concurrent FOK orders from the same account (rate limiting).
        let _permit = self
            .order_semaphore
            .acquire()
            .await
            .map_err(|_| anyhow!("order semaphore closed"))?;

        // Check neg_risk cache first
        let neg_risk = {
            let cache = self.neg_risk_cache.read().unwrap();
            cache.get(token_id).copied()
        };

        let neg_risk = match neg_risk {
            Some(nr) => nr,
            None => {
                let nr = self.inner.check_neg_risk(token_id).await?;
                let mut cache = self.neg_risk_cache.write().unwrap();
                cache.insert(token_id.to_string(), nr);
                nr
            }
        };

        let fee_rate_bps = self.fee_rate_bps(token_id);
        // Build signed order
        let signed =
            self.build_signed_order(token_id, price, size, side, neg_risk, fee_rate_bps)?;
        // Owner must be the API key (not wallet address or funder!)
        let body = signed.post_body(&self.creds.api_key, order_type.as_str());

        // Post order
        // NOTE: Polymarket can return HTTP 200 with `success=false` for rejected orders.
        let resp = self.inner.post_order_async(body, &self.creds).await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!("Polymarket order failed {}: {}", status, body));
        }

        // Polymarket occasionally responds with an empty body / `null` even on 2xx.
        // Parse defensively and include the raw body for debugging.
        let post_body = resp.text().await.unwrap_or_default();
        let post_trimmed = post_body.trim();
        if post_trimmed.is_empty() || post_trimmed.eq_ignore_ascii_case("null") {
            return Err(anyhow!(
                "Polymarket order post returned empty/null body (token={}, side={}, price={:.6}, size={:.6})",
                token_id,
                side,
                price,
                size
            ));
        }

        // Best-effort structured decode, but keep the raw body visible either way.
        let parsed: PolyPostOrderResponse = serde_json::from_str(post_trimmed).map_err(|e| {
            anyhow!(
                "Polymarket order post decode failed: {} | body={}",
                e,
                post_trimmed
            )
        })?;

        // Log the response at info level for order tracking
        if order_debug_enabled() {
            info!("[POLY][POST_BODY] {}", post_trimmed);
            info!(
                "[POLY][POST] token={} side={} price={:.6} size={:.6} -> success={:?} status={:?} order_id={:?} error={:?}",
                token_id,
                side,
                price,
                size,
                parsed.success,
                parsed.status,
                parsed.order_id,
                parsed.error_msg
            );
        } else {
            debug!(
                "[POLY][POST] token={} side={} price={:.6} size={:.6} -> success={:?} status={:?} order_id={:?} error={:?}",
                token_id,
                side,
                price,
                size,
                parsed.success,
                parsed.status,
                parsed.order_id,
                parsed.error_msg
            );
        }

        if let Some(false) = parsed.success {
            return Err(anyhow!(
                "Polymarket order rejected (success=false): status={:?} error={:?} | body={}",
                parsed.status,
                parsed.error_msg,
                post_trimmed
            ));
        }
        if let Some(msg) = parsed.error_msg.as_ref() {
            if !msg.trim().is_empty() {
                return Err(anyhow!(
                    "Polymarket order rejected (errorMsg): status={:?} error={:?} | body={}",
                    parsed.status,
                    parsed.error_msg,
                    post_trimmed
                ));
            }
        }

        let order_id = parsed.order_id.clone().ok_or_else(|| {
            anyhow!(
                "Polymarket order post missing order id | body={}",
                post_trimmed
            )
        })?;

        // FOK fast-ack: status "matched" on an atomic FOK means a complete fill at the
        // requested size — don't burn 1-5s polling get_order before hedging. "delayed"
        // and other statuses still go through the polling/WS path below because the
        // fill is not guaranteed for them.
        if matches!(order_type, PolyOrderType::FOK)
            && parsed
                .status
                .as_deref()
                .map(|s| s.eq_ignore_ascii_case("matched"))
                .unwrap_or(false)
            && fok_fast_ack_enabled()
        {
            let (filled_size, fill_cost, fill_cost_is_actual) = post_matched_fill_from_amounts(
                side,
                size,
                price,
                parsed.taking_amount.as_deref(),
                parsed.making_amount.as_deref(),
            );
            if filled_size > size + 0.001 {
                warn!(
                    "[POLY][ORDER] FOK fast-ack overfill from POST amounts: requested={:.6} filled={:.6} cost=${:.6} order_id={}",
                    size, filled_size, fill_cost, order_id
                );
            }
            info!(
                "[POLY][ORDER] FOK fast-ack: POST status=matched → filled={:.4} cost=${:.4} actual_amounts={} order_id={}",
                filled_size, fill_cost, fill_cost_is_actual, order_id
            );
            return Ok(PolyFillAsync {
                order_id,
                filled_size,
                fill_cost,
                fill_cost_is_actual,
                associate_trades: vec![],
            });
        }

        // Query fill status (eventual consistency: retry with backoff if the API returns null/empty)
        // IMPORTANT: After posting an order, Polymarket may:
        // 1. Accept it → get_order returns the order status (after eventual consistency delay)
        // 2. Reject it immediately → order never exists, get_order returns 404/empty forever
        // We must detect case #2 early to avoid wasting 60s polling a non-existent order.
        let mut order_info: Option<PolymarketOrderResponse> = None;
        let max_attempts: u32 = std::env::var("POLY_GET_ORDER_MAX_ATTEMPTS")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(POLY_GET_ORDER_MAX_ATTEMPTS_DEFAULT)
            .max(1)
            .min(120);
        let base_delay_ms: u64 = std::env::var("POLY_GET_ORDER_BASE_DELAY_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(POLY_GET_ORDER_BASE_DELAY_MS_DEFAULT)
            .max(25)
            .min(5_000);

        // If the order doesn't appear after 20 attempts (~12 seconds with exponential backoff),
        // it was likely rejected immediately. Stop polling and return 0 fill.
        const PERMANENT_FAILURE_THRESHOLD: u32 = 8;

        let post_status = parsed.status.clone().unwrap_or_default();
        let poll_deadline = tokio::time::Instant::now() + Duration::from_secs(30);

        for attempt in 0..max_attempts {
            if tokio::time::Instant::now() >= poll_deadline {
                warn!(
                    "[POLY][ORDER] Hard timeout (30s) reached at attempt {} — using last known state",
                    attempt
                );
                break;
            }
            match self.inner.get_order_async(&order_id, &self.creds).await {
                Ok(info) => {
                    if matches!(order_type, PolyOrderType::FAK) {
                        order_info = Some(info);
                        break;
                    }

                    let status_lc = info.status.to_ascii_lowercase();
                    let filled_size: f64 = info.size_matched.parse().unwrap_or(0.0);
                    let post_delayed = post_status.eq_ignore_ascii_case("delayed");
                    let get_delayed = status_lc == "delayed";
                    let matched = status_lc == "matched";
                    let has_fill = filled_size > 0.0;

                    // If we already see a non-zero fill, treat it as final even if POST said "delayed".
                    // This avoids waiting out the full backoff window and missing hedges.
                    let should_wait = (!has_fill && (post_delayed || get_delayed || matched))
                        && (attempt + 1) < max_attempts;

                    if should_wait {
                        // Check WS tracker before sleeping — it may already have the fill
                        if let Some(ref tracker) = self.fill_tracker {
                            if let Some(snap) = tracker.snapshot(&order_id).await {
                                info!(
                                    "[POLY][GET_ORDER] WS tracker detected fill during delayed polling: size={:.4} cost={:.4} order_id={}",
                                    snap.total_size, snap.total_cost, order_id
                                );
                                order_info = Some(PolymarketOrderResponse {
                                    status: "MATCHED".to_string(),
                                    size_matched: format!("{:.6}", snap.total_size),
                                    price: format!(
                                        "{:.6}",
                                        if snap.total_size > 0.0 {
                                            snap.total_cost / snap.total_size
                                        } else {
                                            0.0
                                        }
                                    ),
                                    associate_trades: vec![],
                                });
                                break;
                            }
                        }

                        order_info = Some(info.clone());
                        let delay_ms = base_delay_ms.saturating_mul((attempt + 1) as u64);
                        if order_debug_enabled() && attempt % 3 == 0 {
                            info!(
                                "[POLY][GET_ORDER] waiting for delayed fill: status={} filled={:.4} attempt={}/{} (sleep {}ms) order_id={}",
                                info.status,
                                filled_size,
                                attempt + 1,
                                max_attempts,
                                delay_ms,
                                order_id
                            );
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                        continue;
                    }

                    order_info = Some(info);
                    break;
                }
                Err(e) => {
                    let msg = e.to_string();
                    // Common transient case right after posting.
                    let transient = msg.contains("empty/null body")
                        || msg.contains("decode failed")
                        || msg.contains("404")
                        || msg.contains("not found")
                        || msg.contains("No such");

                    // If we've retried many times and still getting empty responses, the order
                    // was likely rejected/cancelled immediately and will never appear.
                    if transient && attempt + 1 >= PERMANENT_FAILURE_THRESHOLD {
                        // Last chance: check WS tracker before giving up
                        if let Some(ref tracker) = self.fill_tracker {
                            if let Some(snap) = tracker.snapshot(&order_id).await {
                                info!(
                                    "[POLY][GET_ORDER] WS tracker rescued fill at permanent-failure threshold: size={:.4} cost={:.4} order_id={}",
                                    snap.total_size, snap.total_cost, order_id
                                );
                                return Ok(PolyFillAsync {
                                    order_id,
                                    filled_size: snap.total_size,
                                    fill_cost: snap.total_cost,
                                    fill_cost_is_actual: true,
                                    associate_trades: vec![],
                                });
                            }
                        }

                        let elapsed_secs = ((attempt + 1) as u64 * base_delay_ms) / 1000;
                        warn!(
                            "[POLY][GET_ORDER] order not found after {} attempts (~{}s) - likely rejected: order_id={}",
                            attempt + 1,
                            elapsed_secs,
                            order_id
                        );
                        return Err(e);
                    }

                    if transient && attempt + 1 < max_attempts {
                        // Check WS tracker before sleeping — may already have fill data
                        if let Some(ref tracker) = self.fill_tracker {
                            if let Some(snap) = tracker.snapshot(&order_id).await {
                                info!(
                                    "[POLY][GET_ORDER] WS tracker has fill while REST failing: size={:.4} cost={:.4} order_id={}",
                                    snap.total_size, snap.total_cost, order_id
                                );
                                return Ok(PolyFillAsync {
                                    order_id,
                                    filled_size: snap.total_size,
                                    fill_cost: snap.total_cost,
                                    fill_cost_is_actual: true,
                                    associate_trades: vec![],
                                });
                            }
                        }

                        let delay_ms = if msg.contains("empty/null body") && attempt < 3 {
                            1_500
                        } else {
                            base_delay_ms.saturating_mul((attempt + 1) as u64)
                        };
                        let delay_ms = delay_ms.min(2000);
                        debug!(
                            "[POLY][GET_ORDER] transient (attempt {}/{}): {} (sleep {}ms)",
                            attempt + 1,
                            max_attempts,
                            msg,
                            delay_ms
                        );
                        tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                        continue;
                    }
                    return Err(e);
                }
            }
        }
        // Final fallback: if REST never returned a usable response, check WS tracker
        if order_info.is_none() {
            info!(
                "[POLY][ORDER] REST polling exhausted after {} attempts — checking WS fill tracker",
                max_attempts
            );
            if let Some(ref tracker) = self.fill_tracker {
                if let Some(snap) = tracker.snapshot(&order_id).await {
                    info!(
                        "[POLY][ORDER] WS fill tracker recovered: filled={} contracts",
                        snap.total_size
                    );
                    return Ok(PolyFillAsync {
                        order_id,
                        filled_size: snap.total_size,
                        fill_cost: snap.total_cost,
                        fill_cost_is_actual: true,
                        associate_trades: vec![],
                    });
                }
            }
        }

        let order_info =
            order_info.ok_or_else(|| anyhow!("get_order never returned a usable response"))?;
        let filled_size: f64 = order_info.size_matched.parse().unwrap_or(0.0);
        let order_price: f64 = order_info.price.parse().unwrap_or(price);
        let fill_cost: f64 = filled_size * order_price;
        let fill_cost_is_actual = false;
        let associate_trades = order_info.associate_trades.clone();

        if filled_size > 0.0 {
            let fractional_warning = if filled_size.fract() > 0.001 {
                format!(" ⚠️ FRACTIONAL")
            } else {
                String::new()
            };
            info!(
                "[POLY][FILL] ✅ {} {}: status={}, filled={:.6}/{:.2} @{:.4} (cost=${:.2}){}",
                side,
                order_id,
                order_info.status,
                filled_size,
                size,
                order_price,
                fill_cost,
                fractional_warning
            );
        } else {
            warn!(
                "[POLY][FILL] ❌ {} {}: status={}, filled={:.2}/{:.2} - NO FILL",
                side, order_id, order_info.status, filled_size, size
            );
        }

        Ok(PolyFillAsync {
            order_id,
            filled_size,
            fill_cost,
            fill_cost_is_actual,
            associate_trades,
        })
    }

    pub async fn reconcile_fill_cost(&self, fill: &PolyFillAsync) -> Option<PolyFillAsync> {
        let reconcile_trades = std::env::var("POLY_RECONCILE_TRADES")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(true);
        if !reconcile_trades || fill.filled_size <= 0.0 {
            return None;
        }

        let summary = self.reconcile_order_trades(&fill.associate_trades).await?;
        if summary.total_size <= 0.0 || fill.filled_size <= 0.0 {
            return None;
        }

        let size_ratio = summary.total_size / fill.filled_size;
        if size_ratio > 1000.0 || size_ratio < 0.001 {
            warn!(
                "[POLY][FILL] trade size ratio suspicious: order_size={:.6} trade_size={:.6} (order_id={})",
                fill.filled_size,
                summary.total_size,
                fill.order_id
            );
            return None;
        }

        if (summary.total_size - fill.filled_size).abs() > 0.01 {
            warn!(
                "[POLY][FILL] trade size mismatch: order_size={:.6} trade_size={:.6} (order_id={})",
                fill.filled_size, summary.total_size, fill.order_id
            );
        }

        let mut updated = fill.clone();
        updated.filled_size = summary.total_size;
        updated.fill_cost = summary.total_cost;
        updated.fill_cost_is_actual = true;
        Some(updated)
    }

    async fn get_trade_value_with_retry(
        &self,
        trade_id: &str,
        max_attempts: u32,
        base_delay_ms: u64,
    ) -> Option<Value> {
        for attempt in 0..max_attempts {
            match self
                .inner
                .get_trade_value_async(trade_id, &self.creds)
                .await
            {
                Ok(value) => return Some(value),
                Err(e) => {
                    let msg = e.to_string();
                    let transient = msg.contains("empty/null body")
                        || msg.contains("decode failed")
                        || msg.contains("404")
                        || msg.contains("not found")
                        || msg.contains("No such");
                    if transient && attempt + 1 < max_attempts {
                        let delay_ms = base_delay_ms.saturating_mul((attempt + 1) as u64);
                        debug!(
                            "[POLY][GET_TRADE] transient (attempt {}/{}): {} (sleep {}ms)",
                            attempt + 1,
                            max_attempts,
                            msg,
                            delay_ms
                        );
                        tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                        continue;
                    }
                    warn!(
                        "[POLY][GET_TRADE] failed: trade_id={} error={}",
                        trade_id, msg
                    );
                    return None;
                }
            }
        }
        None
    }

    async fn reconcile_order_trades(&self, trade_refs: &[Value]) -> Option<PolyTradeSummary> {
        if trade_refs.is_empty() {
            return None;
        }

        let mut total_size = 0.0;
        let mut total_cost = 0.0;
        let mut trades_used = 0usize;
        let mut trade_ids: Vec<String> = Vec::new();
        let mut seen_ids: HashSet<String> = HashSet::new();

        for trade in trade_refs {
            if let Some((price, size)) = extract_trade_price_size(trade) {
                if price > 0.0 && size > 0.0 {
                    total_size += size;
                    total_cost += price * size;
                    trades_used += 1;
                    continue;
                }
            }
            if let Some(trade_id) = extract_trade_id(trade) {
                if seen_ids.insert(trade_id.clone()) {
                    trade_ids.push(trade_id);
                }
            }
        }

        if !trade_ids.is_empty() {
            let max_attempts: u32 = std::env::var("POLY_GET_TRADE_MAX_ATTEMPTS")
                .ok()
                .and_then(|v| v.parse::<u32>().ok())
                .unwrap_or(POLY_GET_TRADE_MAX_ATTEMPTS_DEFAULT)
                .max(1)
                .min(120);
            let base_delay_ms: u64 = std::env::var("POLY_GET_TRADE_BASE_DELAY_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(POLY_GET_TRADE_BASE_DELAY_MS_DEFAULT)
                .max(25)
                .min(5_000);

            for trade_id in trade_ids {
                if let Some(trade_value) = self
                    .get_trade_value_with_retry(&trade_id, max_attempts, base_delay_ms)
                    .await
                {
                    if let Some((price, size)) = extract_trade_price_size(&trade_value) {
                        if price > 0.0 && size > 0.0 {
                            total_size += size;
                            total_cost += price * size;
                            trades_used += 1;
                        }
                    }
                }
            }
        }

        if trades_used == 0 || total_size <= 0.0 {
            return None;
        }

        Some(PolyTradeSummary {
            total_size,
            total_cost,
        })
    }

    /// Build a signed order
    fn build_signed_order(
        &self,
        token_id: &str,
        price: f64,
        size: f64,
        side: &str,
        neg_risk: bool,
        fee_rate_bps: u16,
    ) -> Result<SignedOrder> {
        let price_bps = price_to_bps(price);
        // FOK market orders have stricter decimal precision requirements than
        // limit orders. Polymarket expects base units (1e6), but enforces:
        // - BUY shares: 4dp => micro-shares must be multiple of 100
        // - SELL shares: 2dp => micro-shares must be multiple of 10_000
        // - USDC: 2dp  => micro-USDC must be multiple of 10_000
        // Use quantized micro-share sizing.
        let size_share_micro = if side.eq_ignore_ascii_case("SELL") {
            // SELL maker amount supports max 2dp; floor to avoid over-selling.
            size_to_share_micro_2dp_floor(size)
        } else {
            // For BUY, round up so we don't under-request due to quantization.
            size_to_share_micro_4dp_ceil(size)
        };

        if !price_valid(price_bps) {
            return Err(anyhow!(
                "price {} ({}bps) outside allowed range",
                price,
                price_bps
            ));
        }

        let (side_code, maker_amt, taker_amt) = if side.eq_ignore_ascii_case("BUY") {
            get_order_amounts_buy(size_share_micro, price_bps)
        } else if side.eq_ignore_ascii_case("SELL") {
            get_order_amounts_sell(size_share_micro, price_bps)
        } else {
            return Err(anyhow!("side must be BUY or SELL"));
        };

        debug!(
            "[POLY][BUILD] token={} side={} price={:.6} ({}bps) size={:.6} share_micro={} maker_amt={} taker_amt={} neg_risk={} fee_bps={}",
            token_id,
            side,
            price,
            price_bps,
            size,
            size_share_micro,
            maker_amt,
            taker_amt,
            neg_risk,
            fee_rate_bps
        );

        let _ = fee_rate_bps; // v2 dropped feeRateBps from the order struct
        let salt = generate_seed();
        let maker_amount_str = maker_amt.to_string();
        let taker_amount_str = taker_amt.to_string();
        let signature_type = poly_signature_type();
        // v2: order timestamp in milliseconds; metadata/builder default to zero bytes32.
        let timestamp_str = (SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis())
        .to_string();

        // Use references for EIP712 signing
        let data = OrderData {
            maker: &self.inner.funder,
            token_id,
            maker_amount: &maker_amount_str,
            taker_amount: &taker_amount_str,
            side: side_code,
            signer: &self.inner.wallet_address_str,
            signature_type,
            salt,
            timestamp: &timestamp_str,
            metadata: BYTES32_ZERO,
            builder: BYTES32_ZERO,
        };
        let exchange = get_exchange_address(self.chain_id, neg_risk)?;
        let typed = order_typed_data(self.chain_id, &exchange, &data)?;
        let digest = typed.encode_eip712()?;

        let sig = self.inner.wallet.sign_hash(H256::from(digest))?;

        // Only allocate strings once for the final OrderStruct (serialization needs owned)
        Ok(SignedOrder {
            order: OrderStruct {
                salt,
                maker: self.inner.funder.clone(),
                signer: self.inner.wallet_address_str.clone(),
                token_id: token_id.to_string(),
                maker_amount: maker_amount_str,
                taker_amount: taker_amount_str,
                expiration: "0".to_string(),
                side: side_code,
                signature_type,
                timestamp: timestamp_str,
                metadata: BYTES32_ZERO.to_string(),
                builder: BYTES32_ZERO.to_string(),
            },
            signature: format!("0x{}", sig),
        })
    }
}

/// Async fill result
#[derive(Debug, Clone)]
pub struct PolyFillAsync {
    pub order_id: String,
    pub filled_size: f64,
    pub fill_cost: f64,
    /// True when fill_cost is reconciled from trades (not the order limit price).
    pub fill_cost_is_actual: bool,
    pub associate_trades: Vec<serde_json::Value>,
}

#[cfg(test)]
mod v2_signing_tests {
    use super::*;

    /// Locks the CLOB v2 EIP-712 order signing to the reference produced by
    /// eth_account (the library py-clob-client-v2 uses). Same fixed inputs +
    /// throwaway hardhat key #0 → identical digest and signature. If the struct,
    /// domain version, exchange address, or bytes32 encoding drifts, this fails.
    /// Reference computed 2026-06-14; see commit message.
    #[test]
    fn v2_order_digest_and_signature_match_eth_account() {
        // hardhat test key #0 — address 0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266
        const KEY: &str = "ac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
        let data = OrderData {
            maker: "0x91B5470e1d5efd25c4041a1DB361D837dfe94a34",
            token_id:
                "71321045679252212594626385532706912750332728571942532289631379312455583992563",
            maker_amount: "1000000",
            taker_amount: "2000000",
            side: 0,
            signer: "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266",
            signature_type: 1,
            salt: 12345,
            timestamp: "1718000000000",
            metadata: BYTES32_ZERO,
            builder: BYTES32_ZERO,
        };
        let typed =
            order_typed_data(137, "0xE111180000d2663C0091e4f400237545B87B996B", &data).unwrap();
        let digest = typed.encode_eip712().unwrap();
        assert_eq!(
            format!("0x{}", hex::encode(digest)),
            "0x4dd900326858abcf737b886850676c3dd1b935f2ed12a8929b6b79c244ed4850",
            "v2 EIP-712 digest must match eth_account reference"
        );
        let wallet = KEY.parse::<LocalWallet>().unwrap().with_chain_id(137u64);
        let sig = wallet.sign_hash(H256::from(digest)).unwrap();
        assert_eq!(
            format!("0x{}", sig),
            "0x353c1e40ead8e35280c8e38d78bc07400ecaf96aef06d894cf36520bebca043562c28c02865d7607d5235338d9a2fe03c5d22e6dce754ab7f710d079b3ea2f401b",
            "v2 order signature must match eth_account reference"
        );
    }
}

#[cfg(test)]
mod order_math_tests {
    use super::*;

    #[test]
    fn price_to_bps_rounds_to_tick() {
        assert_eq!(price_to_bps(0.55), 5500);
        assert_eq!(price_to_bps(0.01), 100);
        assert_eq!(price_to_bps(0.99), 9900);
    }

    #[test]
    fn share_quantization_4dp_ceil_and_2dp_floor() {
        // Doc examples: 12.34567 → 12.3457 (4dp ceil) / 12.34 (2dp floor)
        assert_eq!(size_to_share_micro_4dp_ceil(12.34567), 12_345_700);
        assert_eq!(size_to_share_micro_2dp_floor(12.34567), 12_340_000);
        // Fractional fill from the Feb 13 logs: selling back 23.145453 shares
        assert_eq!(size_to_share_micro_2dp_floor(23.145453), 23_140_000);
        // Whole sizes are unchanged
        assert_eq!(size_to_share_micro_4dp_ceil(19.0), 19_000_000);
        assert_eq!(size_to_share_micro_2dp_floor(19.0), 19_000_000);
        // Negative/zero never panic and never go below zero
        assert_eq!(size_to_share_micro_4dp_ceil(-1.0), 0);
        assert_eq!(size_to_share_micro_2dp_floor(0.0), 0);
    }

    #[test]
    fn buy_amounts_meet_api_quantization_rules() {
        // 19 shares @ 55c: exact notional, no rounding needed
        let (side, maker, taker) = get_order_amounts_buy(19_000_000, 5500);
        assert_eq!(side, 0);
        assert_eq!(taker, 19_000_000);
        assert_eq!(maker, 10_450_000); // $10.45
                                       // makerAmount must always be a multiple of 10_000 (2dp USDC)
        assert_eq!(maker % 10_000, 0);

        // 3 shares @ 33.3c: notional 99.9c rounds *up* to $1.00 (ceil keeps FOK marketable)
        let (_, maker, _) = get_order_amounts_buy(3_000_000, 3330);
        assert_eq!(maker, 1_000_000);
    }

    #[test]
    fn post_matched_buy_amounts_capture_real_overfill() {
        let (filled, cost, actual) =
            post_matched_fill_from_amounts("BUY", 8.0, 0.68, Some("22.666665"), Some("5.439999"));
        assert!(actual);
        assert!((filled - 22.666665).abs() < 0.000001);
        assert!((cost - 5.439999).abs() < 0.000001);
    }

    #[test]
    fn sell_amounts_floor_usdc() {
        // 5.5 shares @ 62c → $3.41 exactly, floored to 2dp
        let (side, maker, taker) = get_order_amounts_sell(5_500_000, 6200);
        assert_eq!(side, 1);
        assert_eq!(maker, 5_500_000);
        assert_eq!(taker, 3_410_000);
        assert_eq!(taker % 10_000, 0);
    }

    #[test]
    fn price_valid_enforces_tick_bounds() {
        assert!(!price_valid(99)); // below 1c
        assert!(price_valid(100));
        assert!(price_valid(9900));
        assert!(!price_valid(9901)); // above 99c
    }
}
