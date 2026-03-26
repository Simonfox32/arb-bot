//! Polymarket user-channel WebSocket listener for order/trade updates.

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::time::{interval, timeout, Duration, Instant};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, http::HeaderValue, Message},
};
use tracing::{debug, error, info, warn};

use crate::config::{POLYMARKET_USER_WS_URL, POLY_PING_INTERVAL_SECS, WS_RECONNECT_DELAY_SECS};
use crate::polymarket_clob::PreparedCreds;

#[derive(Debug, Clone)]
pub struct OrderFillSnapshot {
    pub total_size: f64,
    pub total_cost: f64,
}

#[derive(Debug, Default)]
struct OrderFillAgg {
    total_size: f64,
    total_cost: f64,
    last_update: u64,
    trade_ids: HashSet<String>,
}

#[derive(Debug, Default)]
pub struct PolyUserFillTracker {
    fills: Mutex<HashMap<String, OrderFillAgg>>,
    trade_count: std::sync::atomic::AtomicU64,
}

impl PolyUserFillTracker {
    pub fn new() -> Self {
        Self {
            fills: Mutex::new(HashMap::new()),
            trade_count: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub fn trade_count(&self) -> u64 {
        self.trade_count.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn reset_trade_count(&self) {
        self.trade_count
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }

    pub async fn record_trade_for_order(
        &self,
        order_id: &str,
        trade_id: &str,
        size: f64,
        price: f64,
        ts: u64,
    ) {
        if order_id.is_empty() || trade_id.is_empty() || size <= 0.0 || price <= 0.0 {
            return;
        }
        let mut map = self.fills.lock().await;
        let entry = map.entry(order_id.to_string()).or_default();
        if !entry.trade_ids.insert(trade_id.to_string()) {
            return;
        }
        self.trade_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        entry.total_size += size;
        entry.total_cost += size * price;
        entry.last_update = ts;
    }

    pub async fn snapshot(&self, order_id: &str) -> Option<OrderFillSnapshot> {
        let map = self.fills.lock().await;
        let entry = map.get(order_id)?;
        if entry.total_size <= 0.0 || entry.total_cost <= 0.0 {
            return None;
        }
        Some(OrderFillSnapshot {
            total_size: entry.total_size,
            total_cost: entry.total_cost,
        })
    }

    pub async fn wait_for_fill(
        &self,
        order_id: &str,
        min_size: f64,
        timeout: Duration,
    ) -> Option<OrderFillSnapshot> {
        let start = Instant::now();
        loop {
            if let Some(snapshot) = self.snapshot(order_id).await {
                if snapshot.total_size + 0.0001 >= min_size {
                    return Some(snapshot);
                }
                if start.elapsed() >= timeout {
                    return Some(snapshot);
                }
            }
            if start.elapsed() >= timeout {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

#[derive(Debug, Deserialize)]
struct TradeMessage {
    #[serde(default)]
    id: String,
    #[serde(default)]
    price: String,
    #[serde(default)]
    size: String,
    #[serde(default)]
    timestamp: String,
    #[serde(default)]
    taker_order_id: String,
    #[serde(default)]
    maker_orders: Vec<MakerOrder>,
}

#[derive(Debug, Deserialize)]
struct MakerOrder {
    #[serde(default)]
    order_id: String,
    #[serde(default)]
    matched_amount: String,
    #[serde(default)]
    price: String,
}

#[derive(serde::Serialize)]
struct UserAuth<'a> {
    #[serde(rename = "apiKey")]
    api_key: &'a str,
    secret: &'a str,
    passphrase: &'a str,
}

#[derive(serde::Serialize)]
struct UserSubscribeMessage<'a> {
    #[serde(rename = "type")]
    msg_type: &'a str,
    markets: Vec<String>,
    auth: UserAuth<'a>,
}

pub async fn run_user_ws(creds: PreparedCreds, tracker: Arc<PolyUserFillTracker>) {
    let mut backoff_secs = WS_RECONNECT_DELAY_SECS.max(1);
    let max_backoff_secs = 60u64;
    loop {
        match run_user_ws_once(creds.clone(), tracker.clone()).await {
            Ok(()) => {
                backoff_secs = WS_RECONNECT_DELAY_SECS.max(1);
                tokio::time::sleep(Duration::from_secs(WS_RECONNECT_DELAY_SECS.max(2))).await;
                info!("[POLY][USER] Reconnecting after normal disconnect...");
            }
            Err(e) => {
                warn!("[POLY][USER] WS error: {:#}", e);
                tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                backoff_secs = (backoff_secs * 2).min(max_backoff_secs);
            }
        }
    }
}

async fn run_user_ws_once(creds: PreparedCreds, tracker: Arc<PolyUserFillTracker>) -> Result<()> {
    let request = build_ws_request()?;
    let (ws_stream, _) = connect_async(request)
        .await
        .context("Failed to connect to Polymarket user WS")?;

    info!("[POLY][USER] Connected");
    let (mut write, mut read) = ws_stream.split();

    let auth = UserAuth {
        api_key: creds.api_key.as_str(),
        secret: creds.api_secret(),
        passphrase: creds.api_passphrase(),
    };
    let markets = user_ws_markets();
    if markets.is_empty() {
        info!("[POLY][USER] Subscribing to ALL user trades (no market filter)");
    } else {
        info!(
            "[POLY][USER] Subscribing to {} specific markets",
            markets.len()
        );
    }
    let subscribe = UserSubscribeMessage {
        msg_type: "user",
        markets,
        auth,
    };
    write
        .send(Message::Text(serde_json::to_string(&subscribe)?))
        .await?;

    let connection_start = Instant::now();
    tracker.reset_trade_count();
    let mut last_message;
    let mut last_health_log = connection_start;
    match timeout(Duration::from_secs(10), read.next()).await {
        Ok(Some(Ok(Message::Text(text)))) => {
            last_message = Instant::now();
            handle_user_message(&text, &tracker).await;
        }
        Ok(Some(Ok(Message::Ping(data)))) => {
            let _ = write.send(Message::Pong(data)).await;
            last_message = Instant::now();
        }
        Ok(Some(Ok(Message::Pong(_)))) => {
            last_message = Instant::now();
        }
        Ok(Some(Ok(Message::Close(frame)))) => {
            warn!("[POLY][USER] Server closed: {:?}", frame);
            return Ok(());
        }
        Ok(Some(Err(e))) => return Err(e.into()),
        Ok(None) => return Ok(()),
        Ok(Some(Ok(_))) => {
            last_message = Instant::now();
        }
        Err(_) => {
            error!("[POLY][USER] No subscription acknowledgment/message within 10s, reconnecting");
            return Ok(());
        }
    }

    let mut ping_interval = interval(Duration::from_secs(POLY_PING_INTERVAL_SECS));

    loop {
        tokio::select! {
            _ = ping_interval.tick() => {
                if let Err(e) = write.send(Message::Text("PING".to_string())).await {
                    return Err(e.into());
                }
            }
            msg = read.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        last_message = Instant::now();
                        handle_user_message(&text, &tracker).await;
                    }
                    Some(Ok(Message::Ping(data))) => {
                        let _ = write.send(Message::Pong(data)).await;
                        last_message = Instant::now();
                    }
                    Some(Ok(Message::Pong(_))) => {
                        last_message = Instant::now();
                    }
                    Some(Ok(Message::Close(frame))) => {
                        warn!("[POLY][USER] Server closed: {:?}", frame);
                        break;
                    }
                    Some(Err(e)) => return Err(e.into()),
                    None => break,
                    _ => {}
                }
            }
        }

        if last_message.elapsed() > Duration::from_secs(120) {
            warn!("[POLY][USER] Stale connection, reconnecting...");
            break;
        }

        if last_health_log.elapsed() > Duration::from_secs(300) {
            let count = tracker.trade_count();
            if count == 0 {
                let elapsed_secs = connection_start.elapsed().as_secs();
                if connection_start.elapsed() > Duration::from_secs(600) {
                    error!(
                        "[POLY][USER] WS health: 0 trades after {}s — forcing reconnect",
                        elapsed_secs
                    );
                    break;
                }
                warn!(
                    "[POLY][USER] WS health: 0 trades received — subscription may not be working"
                );
            } else {
                info!("[POLY][USER] WS health: {} trades received", count);
            }
            last_health_log = Instant::now();
        }
    }

    Ok(())
}

async fn handle_user_message(text: &str, tracker: &Arc<PolyUserFillTracker>) {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(text) else {
        debug!("[POLY][USER] Non-JSON message");
        return;
    };

    let event_type = value
        .get("event_type")
        .and_then(|v| v.as_str())
        .unwrap_or("");

    match event_type {
        "trade" => {
            if let Ok(msg) = serde_json::from_value::<TradeMessage>(value) {
                handle_trade_message(msg, tracker).await;
            }
        }
        "order" => {}
        _ => {
            if !event_type.is_empty() {
                debug!("[POLY][USER] Unhandled event type: {}", event_type);
            }
        }
    }
}

async fn handle_trade_message(msg: TradeMessage, tracker: &Arc<PolyUserFillTracker>) {
    let trade_id = msg.id.trim().to_string();
    let ts = msg.timestamp.parse::<u64>().unwrap_or(0);

    info!(
        "[POLY][USER] WS trade: id={} taker_order={} size={} price={} makers={}",
        trade_id,
        msg.taker_order_id.trim(),
        msg.size,
        msg.price,
        msg.maker_orders.len()
    );

    let mut maker_order_ids: HashSet<String> = HashSet::new();
    for maker in msg.maker_orders {
        let order_id = maker.order_id.trim().to_string();
        if order_id.is_empty() {
            continue;
        }
        maker_order_ids.insert(order_id.clone());
        if let (Some(size), Some(price)) =
            (parse_f64(&maker.matched_amount), parse_f64(&maker.price))
        {
            tracker
                .record_trade_for_order(&order_id, &trade_id, size, price, ts)
                .await;
        }
    }

    let taker_order_id = msg.taker_order_id.trim();
    if !taker_order_id.is_empty() && !maker_order_ids.contains(taker_order_id) {
        if let (Some(size), Some(price)) = (parse_f64(&msg.size), parse_f64(&msg.price)) {
            tracker
                .record_trade_for_order(taker_order_id, &trade_id, size, price, ts)
                .await;
        }
    }
}

fn parse_f64(s: &str) -> Option<f64> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return None;
    }
    trimmed.parse::<f64>().ok()
}

fn build_ws_request() -> Result<tokio_tungstenite::tungstenite::handshake::client::Request> {
    let url = user_ws_url()?;
    let origin = "https://polymarket.com";

    let mut req = url.into_client_request()?;
    {
        let headers = req.headers_mut();
        headers.insert("Origin", HeaderValue::from_str(&origin)?);
    }
    Ok(req)
}

fn user_ws_url() -> Result<String> {
    let trimmed = POLYMARKET_USER_WS_URL.trim_end_matches('/');
    if trimmed.contains("/ws/") {
        return Ok(trimmed.to_string());
    }
    if trimmed.ends_with("/ws") {
        return Ok(format!("{}/user", trimmed));
    }
    Ok(format!("{}/ws/user", trimmed))
}

fn user_ws_markets() -> Vec<String> {
    std::env::var("POLY_USER_WS_MARKETS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(|v| v.trim())
                .filter(|v| !v.is_empty())
                .map(|v| v.to_string())
                .collect()
        })
        .unwrap_or_default()
}
