use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::{
    Json,
    Router,
    extract::State,
    extract::Path,
    response::Html,
    routing::get,
};
use serde::Serialize;
use tracing::{error, info};

use crate::polymarket_clob::SharedAsyncClient;
use crate::preflight_analytics::{PreflightAnalytics, PreflightRecord, TradeOutcome};
use crate::types::{GlobalState, kalshi_fee_cents, unix_time_ms};
use crate::config::{KALSHI_API_BASE};

const POLY_CLOB_PING_URL: &str = "https://clob.polymarket.com/";
const LATENCY_UNKNOWN: u64 = u64::MAX;

#[derive(Clone)]
struct UiState {
    state: Arc<GlobalState>,
    analytics: Arc<PreflightAnalytics>,
    poly: Arc<SharedAsyncClient>,
    latency: Arc<LatencyState>,
}

#[derive(Default)]
struct LatencyState {
    kalshi_ms: AtomicU64,
    poly_ms: AtomicU64,
    last_checked_ms: AtomicU64,
}

impl LatencyState {
    fn new() -> Self {
        Self {
            kalshi_ms: AtomicU64::new(LATENCY_UNKNOWN),
            poly_ms: AtomicU64::new(LATENCY_UNKNOWN),
            last_checked_ms: AtomicU64::new(0),
        }
    }

    fn snapshot(&self) -> (Option<u64>, Option<u64>, Option<u64>) {
        let kalshi = self.kalshi_ms.load(Ordering::Relaxed);
        let poly = self.poly_ms.load(Ordering::Relaxed);
        let checked = self.last_checked_ms.load(Ordering::Relaxed);
        let kalshi_opt = if kalshi == LATENCY_UNKNOWN { None } else { Some(kalshi) };
        let poly_opt = if poly == LATENCY_UNKNOWN { None } else { Some(poly) };
        let checked_opt = if checked == 0 { None } else { Some(checked) };
        (kalshi_opt, poly_opt, checked_opt)
    }
}

#[derive(Serialize)]
struct MarketStatus {
    market_id: u16,
    description: String,
    league: String,
    kalshi_age_ms: Option<u64>,
    poly_age_ms: Option<u64>,
    expected_profit_cents: Option<i16>,
    kalshi_yes: u16,
    kalshi_no: u16,
    kalshi_yes_size: u16,
    kalshi_no_size: u16,
    poly_yes: u16,
    poly_no: u16,
    poly_yes_size: u16,
    poly_no_size: u16,
    kalshi_yes_bid: u16,
    kalshi_no_bid: u16,
    kalshi_yes_bid_size: u16,
    kalshi_no_bid_size: u16,
    poly_yes_bid: u16,
    poly_no_bid: u16,
    poly_yes_bid_size: u16,
    poly_no_bid_size: u16,
    kalshi_yes_depth_5c: u16,
    kalshi_yes_depth_10c: u16,
    kalshi_yes_levels: u16,
    kalshi_yes_spread: u16,
    kalshi_no_depth_5c: u16,
    kalshi_no_depth_10c: u16,
    kalshi_no_levels: u16,
    kalshi_no_spread: u16,
    poly_yes_depth_5c: u16,
    poly_yes_depth_10c: u16,
    poly_yes_levels: u16,
    poly_yes_spread: u16,
    poly_no_depth_5c: u16,
    poly_no_depth_10c: u16,
    poly_no_levels: u16,
    poly_no_spread: u16,
    poly_yes_age_ms: Option<u64>,
    poly_no_age_ms: Option<u64>,
    poly_yes_source: u8,
    poly_no_source: u8,
}

#[derive(Serialize)]
struct AttemptSummary {
    timestamp: u64,
    market: String,
    market_tag: Option<String>,
    arb_type: String,
    qty_requested: i64,
    expected_profit: i16,
    poly_exec_price: u16,
    kalshi_exec_price: u16,
    poly_filled: i64,
    kalshi_filled: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    poly_filled_exact: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    kalshi_filled_exact: Option<f64>,
    full_fill: bool,
    actual_profit: Option<i64>,
    outcome: TradeOutcome,
}

#[derive(Serialize)]
struct UiPayload {
    now_ms: u64,
    markets: Vec<MarketStatus>,
    confirmed_arbs: Vec<AttemptSummary>,
    attempted_trades: Vec<AttemptSummary>,
    kalshi_latency_ms: Option<u64>,
    poly_latency_ms: Option<u64>,
    latency_checked_ms: Option<u64>,
}

#[derive(Serialize)]
struct RestPrices {
    yes_bid: Option<u16>,
    no_bid: Option<u16>,
}

pub async fn run_ui_server(
    state: Arc<GlobalState>,
    analytics: Arc<PreflightAnalytics>,
    poly: Arc<SharedAsyncClient>,
) {
    let port: u16 = std::env::var("UI_PORT")
        .ok()
        .and_then(|v| v.parse::<u16>().ok())
        .unwrap_or(8787);
    let addr = SocketAddr::from(([127, 0, 0, 1], port));

    let latency = Arc::new(LatencyState::new());
    let ui_state = Arc::new(UiState {
        state,
        analytics,
        poly,
        latency: latency.clone(),
    });

    tokio::spawn(run_latency_probe(latency));

    let app = Router::new()
        .route("/ui", get(ui_page))
        .route("/api/state", get(api_state))
        .route("/api/market/:id/rest", get(api_rest_prices))
        .with_state(ui_state);

    info!("[UI] Dashboard available at http://{}/ui", addr);
    if let Err(e) = axum::serve(tokio::net::TcpListener::bind(addr).await.unwrap(), app).await {
        error!("[UI] Server error: {}", e);
    }
}

async fn ui_page() -> Html<&'static str> {
    Html(UI_HTML)
}

async fn api_state(State(ui): State<Arc<UiState>>) -> Json<UiPayload> {
    let now_ms = unix_time_ms();
    let (kalshi_latency_ms, poly_latency_ms, latency_checked_ms) = ui.latency.snapshot();

    let mut markets = Vec::new();
    for (idx, market) in ui.state.markets.iter().take(ui.state.market_count()).enumerate() {
        let pair = match market.pair() {
            Some(pair) => pair,
            None => continue,
        };
        let (kalshi_yes, kalshi_no, kalshi_yes_size, kalshi_no_size) = market.kalshi.load();
        let (poly_yes, poly_no, poly_yes_size, poly_no_size) = market.poly.load();
        let (kalshi_yes_bid, kalshi_no_bid, kalshi_yes_bid_size, kalshi_no_bid_size) =
            market.kalshi.load_bids_with_sizes();
        let (poly_yes_bid, poly_no_bid, poly_yes_bid_size, poly_no_bid_size) =
            market.poly.load_bids_with_sizes();
        let kalshi_yes_depth = market.kalshi.load_yes_depth();
        let kalshi_no_depth = market.kalshi.load_no_depth();
        let poly_yes_depth = market.poly.load_yes_depth();
        let poly_no_depth = market.poly.load_no_depth();
        let expected_profit_cents = compute_expected_profit_cents(market);
        markets.push(MarketStatus {
            market_id: idx as u16,
            description: pair.description.to_string(),
            league: pair.league.to_string(),
            kalshi_age_ms: market.kalshi_update_age_ms(now_ms),
            poly_age_ms: market.poly_update_age_ms(now_ms),
            expected_profit_cents,
            kalshi_yes,
            kalshi_no,
            kalshi_yes_size,
            kalshi_no_size,
            poly_yes,
            poly_no,
            poly_yes_size,
            poly_no_size,
            kalshi_yes_bid,
            kalshi_no_bid,
            kalshi_yes_bid_size,
            kalshi_no_bid_size,
            poly_yes_bid,
            poly_no_bid,
            poly_yes_bid_size,
            poly_no_bid_size,
            kalshi_yes_depth_5c: kalshi_yes_depth.depth_5c,
            kalshi_yes_depth_10c: kalshi_yes_depth.depth_10c,
            kalshi_yes_levels: kalshi_yes_depth.num_levels,
            kalshi_yes_spread: kalshi_yes_depth.spread,
            kalshi_no_depth_5c: kalshi_no_depth.depth_5c,
            kalshi_no_depth_10c: kalshi_no_depth.depth_10c,
            kalshi_no_levels: kalshi_no_depth.num_levels,
            kalshi_no_spread: kalshi_no_depth.spread,
            poly_yes_depth_5c: poly_yes_depth.depth_5c,
            poly_yes_depth_10c: poly_yes_depth.depth_10c,
            poly_yes_levels: poly_yes_depth.num_levels,
            poly_yes_spread: poly_yes_depth.spread,
            poly_no_depth_5c: poly_no_depth.depth_5c,
            poly_no_depth_10c: poly_no_depth.depth_10c,
            poly_no_levels: poly_no_depth.num_levels,
            poly_no_spread: poly_no_depth.spread,
            poly_yes_age_ms: market.poly_yes_update_age_ms(now_ms),
            poly_no_age_ms: market.poly_no_update_age_ms(now_ms),
            poly_yes_source: market.poly_yes_update_source(),
            poly_no_source: market.poly_no_update_source(),
        });
    }

    let attempted = ui.analytics.snapshot_recent(200);
    let attempted_trades: Vec<AttemptSummary> = attempted.iter().map(to_summary).collect();
    let confirmed_arbs: Vec<AttemptSummary> = attempted
        .iter()
        .filter(|r| r.outcome != TradeOutcome::OrderFailed)
        .take(50)
        .map(to_summary)
        .collect();

    Json(UiPayload {
        now_ms,
        markets,
        confirmed_arbs,
        attempted_trades,
        kalshi_latency_ms,
        poly_latency_ms,
        latency_checked_ms,
    })
}

async fn run_latency_probe(latency: Arc<LatencyState>) {
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            error!("[UI] Failed to build latency probe client: {}", e);
            return;
        }
    };

    let mut interval = tokio::time::interval(Duration::from_secs(60));
    loop {
        let now_ms = unix_time_ms();

        let kalshi_ms = probe_latency(&client, KALSHI_API_BASE).await;
        let poly_ms = probe_latency(&client, POLY_CLOB_PING_URL).await;

        latency.kalshi_ms.store(kalshi_ms.unwrap_or(LATENCY_UNKNOWN), Ordering::Relaxed);
        latency.poly_ms.store(poly_ms.unwrap_or(LATENCY_UNKNOWN), Ordering::Relaxed);
        latency.last_checked_ms.store(now_ms, Ordering::Relaxed);

        interval.tick().await;
    }
}

async fn probe_latency(client: &reqwest::Client, url: &str) -> Option<u64> {
    let start = Instant::now();
    let resp = client.get(url).send().await;
    match resp {
        Ok(_r) => Some(start.elapsed().as_millis() as u64),
        Err(_e) => None,
    }
}

async fn api_rest_prices(
    State(ui): State<Arc<UiState>>,
    Path(id): Path<u16>,
) -> Json<RestPrices> {
    let market = match ui.state.get_by_id(id) {
        Some(m) => m,
        None => {
            return Json(RestPrices { yes_bid: None, no_bid: None });
        }
    };
    let pair = match market.pair() {
        Some(p) => p,
        None => {
            return Json(RestPrices { yes_bid: None, no_bid: None });
        }
    };

    let yes = ui.poly.get_orderbook(&pair.poly_yes_token).await.ok();
    let no = ui.poly.get_orderbook(&pair.poly_no_token).await.ok();

    let yes_bid = yes
        .as_ref()
        .map(|b| best_bid_cents(b.bids.as_slice()))
        .unwrap_or(None);
    let no_bid = no
        .as_ref()
        .map(|b| best_bid_cents(b.bids.as_slice()))
        .unwrap_or(None);

    Json(RestPrices { yes_bid, no_bid })
}

fn best_bid_cents(levels: &[crate::polymarket_clob::PolyOrderLevel]) -> Option<u16> {
    let mut best: Option<u16> = None;
    for level in levels {
        let price = level.price.parse::<f64>().ok()?;
        let cents = (price * 100.0).round() as u16;
        best = Some(match best { Some(b) => b.max(cents), None => cents });
    }
    best
}

fn to_summary(r: &PreflightRecord) -> AttemptSummary {
    AttemptSummary {
        timestamp: r.timestamp,
        market: r.market.clone(),
        market_tag: r.market_tag.clone(),
        arb_type: r.arb_type.clone(),
        qty_requested: r.qty_requested,
        expected_profit: r.expected_profit,
        poly_exec_price: r.poly_exec_price,
        kalshi_exec_price: r.kalshi_exec_price,
        poly_filled: r.poly_filled,
        kalshi_filled: r.kalshi_filled,
        poly_filled_exact: r.poly_filled_exact,
        kalshi_filled_exact: r.kalshi_filled_exact,
        full_fill: r.full_fill,
        actual_profit: r.actual_profit,
        outcome: r.outcome,
    }
}

fn compute_expected_profit_cents(market: &crate::types::AtomicMarketState) -> Option<i16> {
    let (k_yes, k_no, _, _) = market.kalshi.load();
    let (p_yes, p_no, _, _) = market.poly.load();
    if k_yes == 0 || k_no == 0 || p_yes == 0 || p_no == 0 {
        return None;
    }

    let poly_fee_bps = market
        .pair()
        .map(|p| crate::types::poly_fee_bps_for_pair(&p))
        .unwrap_or(0);
    let poly_fee_yes = crate::types::poly_fee_cents(p_yes, poly_fee_bps);
    let poly_fee_no = crate::types::poly_fee_cents(p_no, poly_fee_bps);

    let fee_yes = kalshi_fee_cents(k_yes);
    let fee_no = kalshi_fee_cents(k_no);

    // PolyYesKalshiNo: buy Poly YES + buy Kalshi NO (sell Kalshi YES)
    let cost_yes = p_yes as i16 + (100 - k_yes) as i16 + fee_yes as i16 + poly_fee_yes as i16;
    // KalshiYesPolyNo: buy Poly NO + buy Kalshi YES (sell Kalshi NO)
    let cost_no = p_no as i16 + (100 - k_no) as i16 + fee_no as i16 + poly_fee_no as i16;

    let profit_yes = 100 - cost_yes;
    let profit_no = 100 - cost_no;

    Some(profit_yes.max(profit_no))
}

const UI_HTML: &str = r#"<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Arb Monitor</title>
    <style>
      :root {
        --bg: #0c0f14;
        --panel: #151a23;
        --panel-2: #111620;
        --text: #e6edf3;
        --muted: #93a4b5;
        --accent: #66f1c1;
        --warn: #ffcc66;
        --bad: #ff6b6b;
        --ok: #4cd1a5;
      }
      * { box-sizing: border-box; }
      body {
        margin: 0;
        font-family: "IBM Plex Mono", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
        background: radial-gradient(1200px 600px at 20% -10%, #1a2130 0%, #0c0f14 55%);
        color: var(--text);
      }
      header {
        padding: 16px 20px;
        display: flex;
        align-items: baseline;
        gap: 12px;
        border-bottom: 1px solid #232a36;
      }
      header .status-block {
        display: flex;
        flex-direction: column;
        gap: 2px;
      }
      header h1 {
        margin: 0;
        font-size: 18px;
        letter-spacing: 0.08em;
        text-transform: uppercase;
      }
      header .status {
        color: var(--muted);
        font-size: 12px;
      }
      main {
        display: grid;
        grid-template-columns: 1.1fr 0.9fr;
        gap: 14px;
        padding: 16px;
      }
      section {
        background: var(--panel);
        border: 1px solid #222a36;
        border-radius: 12px;
        padding: 12px;
        min-height: 200px;
      }
      section h2 {
        margin: 0 0 10px 0;
        font-size: 13px;
        letter-spacing: 0.12em;
        text-transform: uppercase;
        color: var(--muted);
      }
      table {
        width: 100%;
        border-collapse: collapse;
        font-size: 12px;
      }
      th, td {
        padding: 6px 8px;
        border-bottom: 1px solid #1f2733;
        text-align: left;
        vertical-align: top;
      }
      th {
        color: #9fb2c5;
        font-weight: 600;
        font-size: 11px;
        text-transform: uppercase;
        letter-spacing: 0.08em;
      }
      tr:nth-child(even) td {
        background: var(--panel-2);
      }
      .toggle {
        background: #1e2633;
        border: 1px solid #2a3442;
        color: var(--text);
        padding: 4px 8px;
        border-radius: 8px;
        font-size: 11px;
        cursor: pointer;
      }
      .detail-row {
        display: none;
      }
      .detail-row.open {
        display: table-row;
      }
      .detail-grid {
        display: grid;
        grid-template-columns: repeat(2, minmax(140px, 1fr));
        gap: 6px 18px;
        padding: 6px 2px;
        color: var(--muted);
      }
      .detail-title {
        grid-column: 1 / -1;
        color: var(--text);
        font-size: 11px;
        text-transform: uppercase;
        letter-spacing: 0.08em;
      }
      .pill {
        display: inline-block;
        padding: 2px 8px;
        border-radius: 999px;
        font-size: 11px;
        background: #232b38;
        color: var(--muted);
      }
      .ok { color: var(--ok); }
      .bad { color: var(--bad); }
      .warn { color: var(--warn); }
      .split {
        display: grid;
        grid-template-rows: 1fr 1fr;
        gap: 14px;
      }
      .legend {
        display: flex;
        gap: 10px;
        font-size: 11px;
        color: var(--muted);
        margin-bottom: 6px;
      }
      .mono { font-variant-numeric: tabular-nums; }
      @media (max-width: 1000px) {
        main { grid-template-columns: 1fr; }
      }
    </style>
  </head>
  <body>
    <header>
      <h1>Arbitrage Monitor</h1>
      <div class="status-block">
        <span class="status" id="last-update">--</span>
        <span class="status" id="latency">Latency: --</span>
      </div>
    </header>
    <main>
      <section>
        <h2>Markets</h2>
        <div class="legend">
          <span class="pill">Kalshi last msg</span>
          <span class="pill">Poly last msg</span>
        </div>
        <table>
          <thead>
            <tr>
              <th>Market</th>
              <th>League</th>
              <th>Kalshi</th>
              <th>Poly</th>
              <th>Exp</th>
              <th></th>
            </tr>
          </thead>
          <tbody id="market-rows"></tbody>
        </table>
      </section>

      <div class="split">
        <section>
          <h2>Confirmed Arbs</h2>
          <table>
            <thead>
              <tr>
                <th>Time</th>
                <th>Market</th>
                <th>Type</th>
                <th>Qty</th>
                <th>Conf</th>
                <th>Outcome</th>
              </tr>
            </thead>
            <tbody id="confirmed-rows"></tbody>
          </table>
        </section>

        <section>
          <h2>Attempted Trades</h2>
          <table>
            <thead>
              <tr>
                <th>Time</th>
                <th>Market</th>
                <th>Type</th>
                <th>Fill</th>
                <th>Outcome</th>
              </tr>
            </thead>
            <tbody id="attempt-rows"></tbody>
          </table>
        </section>
      </div>
    </main>

    <script>
      const fmtAge = (ms) => {
        if (ms === null || ms === undefined) return "--";
        if (ms < 1000) return "<1s";
        return (ms / 1000).toFixed(1) + "s";
      };
      const fmtTime = (ts) => {
        const d = new Date(ts * 1000);
        return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
      };
      const fmtTimeMs = (ms) => {
        const d = new Date(ms);
        return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
      };
      const fmtLatency = (v) => (v === null || v === undefined) ? "--" : `${v}ms`;
      const fmtPx = (v) => (v && v > 0) ? (v + "c") : "--";
      const fmtSz = (v) => (v && v > 0) ? v : "--";
      const fmtPxSz = (p, s) => (p && p > 0) ? `${p}c x${fmtSz(s)}` : "--";
      const fmtDepth = (d5, d10, levels, spread) => {
        if (!levels || levels <= 0) return "--";
        return `5c:${d5} 10c:${d10} lvls:${levels} spr:${spread}c`;
      };
      const fmtFill = (v, exact) => {
        if (exact !== null && exact !== undefined && exact > 0) {
          return exact.toFixed(2);
        }
        return (v === null || v === undefined) ? "--" : v;
      };
      const outcomeClass = (o) => {
        if (o === "FullFill") return "ok";
        if (o === "OrderFailed") return "bad";
        if (o.includes("Partial")) return "warn";
        if (o.includes("Failed")) return "bad";
        return "";
      };

      const openRows = new Set();
      const restCache = new Map();

      async function refresh() {
        const res = await fetch("/api/state");
        const data = await res.json();

        document.getElementById("last-update").textContent =
          "Last update " + new Date().toLocaleTimeString();
        const latencyParts = [
          "K " + fmtLatency(data.kalshi_latency_ms),
          "P " + fmtLatency(data.poly_latency_ms),
        ];
        let latencyText = "Latency " + latencyParts.join(" | ");
        if (data.latency_checked_ms) {
          latencyText += " (checked " + fmtTimeMs(data.latency_checked_ms) + ")";
        }
        document.getElementById("latency").textContent = latencyText;


        const markets = data.markets.map((m, i) => `
          <tr class="market-row" data-row="${i}">
            <td>${m.description}</td>
            <td><span class="pill">${m.league}</span></td>
            <td class="mono">${fmtAge(m.kalshi_age_ms)}</td>
            <td class="mono">${fmtAge(m.poly_age_ms)}</td>
            <td class="mono">${m.expected_profit_cents === null ? "--" : m.expected_profit_cents + "c"}</td>
            <td><button class="toggle" data-row="${i}">details</button></td>
          </tr>
          <tr class="detail-row" id="detail-${i}" data-market="${m.market_id}">
            <td colspan="6">
              <div class="detail-grid mono">
                <div class="detail-title">WS Top Prices</div>
                <div><strong>Kalshi YES:</strong> ${m.kalshi_yes}c</div>
                <div><strong>Kalshi NO:</strong> ${m.kalshi_no}c</div>
                <div><strong>Poly YES:</strong> ${m.poly_yes}c</div>
                <div><strong>Poly NO:</strong> ${m.poly_no}c</div>
                <div><strong>Poly YES age:</strong> ${fmtAge(m.poly_yes_age_ms)} (${m.poly_yes_source === 1 ? "book" : m.poly_yes_source === 2 ? "delta" : "?"})</div>
                <div><strong>Poly NO age:</strong> ${fmtAge(m.poly_no_age_ms)} (${m.poly_no_source === 1 ? "book" : m.poly_no_source === 2 ? "delta" : "?"})</div>
                <div class="detail-title">WS Orderbook Snapshot</div>
                <div><strong>Kalshi YES ask:</strong> ${fmtPxSz(m.kalshi_yes, m.kalshi_yes_size)}</div>
                <div><strong>Kalshi YES bid:</strong> ${fmtPxSz(m.kalshi_yes_bid, m.kalshi_yes_bid_size)}</div>
                <div><strong>Kalshi NO ask:</strong> ${fmtPxSz(m.kalshi_no, m.kalshi_no_size)}</div>
                <div><strong>Kalshi NO bid:</strong> ${fmtPxSz(m.kalshi_no_bid, m.kalshi_no_bid_size)}</div>
                <div><strong>Poly YES ask:</strong> ${fmtPxSz(m.poly_yes, m.poly_yes_size)}</div>
                <div><strong>Poly YES bid:</strong> ${fmtPxSz(m.poly_yes_bid, m.poly_yes_bid_size)}</div>
                <div><strong>Poly NO ask:</strong> ${fmtPxSz(m.poly_no, m.poly_no_size)}</div>
                <div><strong>Poly NO bid:</strong> ${fmtPxSz(m.poly_no_bid, m.poly_no_bid_size)}</div>
                <div><strong>Kalshi YES depth:</strong> ${fmtDepth(m.kalshi_yes_depth_5c, m.kalshi_yes_depth_10c, m.kalshi_yes_levels, m.kalshi_yes_spread)}</div>
                <div><strong>Kalshi NO depth:</strong> ${fmtDepth(m.kalshi_no_depth_5c, m.kalshi_no_depth_10c, m.kalshi_no_levels, m.kalshi_no_spread)}</div>
                <div><strong>Poly YES depth:</strong> ${fmtDepth(m.poly_yes_depth_5c, m.poly_yes_depth_10c, m.poly_yes_levels, m.poly_yes_spread)}</div>
                <div><strong>Poly NO depth:</strong> ${fmtDepth(m.poly_no_depth_5c, m.poly_no_depth_10c, m.poly_no_levels, m.poly_no_spread)}</div>
                <div class="detail-title">REST Top Bids</div>
                <div><strong>Poly YES Bid:</strong> <span id="rest-yes-bid-${i}">--</span></div>
                <div><strong>Poly NO Bid:</strong> <span id="rest-no-bid-${i}">--</span></div>
              </div>
            </td>
          </tr>
        `).join("");
        document.getElementById("market-rows").innerHTML = markets || "<tr><td colspan='6'>No markets</td></tr>";

        document.querySelectorAll(".toggle").forEach(btn => {
          btn.onclick = async () => {
            const row = btn.getAttribute("data-row");
            const detail = document.getElementById(`detail-${row}`);
            if (!detail) return;
            detail.classList.toggle("open");
            const marketId = data.markets[row].market_id;
            if (detail.classList.contains("open")) {
              openRows.add(marketId);
            } else {
              openRows.delete(marketId);
              return;
            }

            if (restCache.has(marketId)) {
              const rest = restCache.get(marketId);
              const fmt = (v) => (v === null || v === undefined) ? "--" : v + "c";
              document.getElementById(`rest-yes-bid-${row}`).textContent = fmt(rest.yes_bid);
              document.getElementById(`rest-no-bid-${row}`).textContent = fmt(rest.no_bid);
              return;
            }
            try {
              const res = await fetch(`/api/market/${marketId}/rest`);
              const rest = await res.json();
              restCache.set(marketId, rest);
              const fmt = (v) => (v === null || v === undefined) ? "--" : v + "c";
              document.getElementById(`rest-yes-bid-${row}`).textContent = fmt(rest.yes_bid);
              document.getElementById(`rest-no-bid-${row}`).textContent = fmt(rest.no_bid);
            } catch (e) {
              document.getElementById(`rest-yes-bid-${row}`).textContent = "err";
              document.getElementById(`rest-no-bid-${row}`).textContent = "err";
            }
          };
        });

        // Re-open any rows that were open before refresh
        data.markets.forEach((m, i) => {
          if (!openRows.has(m.market_id)) return;
          const detail = document.getElementById(`detail-${i}`);
          if (!detail) return;
          detail.classList.add("open");
          if (restCache.has(m.market_id)) {
            const rest = restCache.get(m.market_id);
            const fmt = (v) => (v === null || v === undefined) ? "--" : v + "c";
            document.getElementById(`rest-yes-bid-${i}`).textContent = fmt(rest.yes_bid);
            document.getElementById(`rest-no-bid-${i}`).textContent = fmt(rest.no_bid);
          }
        });

        const confirmed = data.confirmed_arbs.map(r => `
          <tr>
            <td class="mono">${fmtTime(r.timestamp)}</td>
            <td>${r.market}</td>
            <td>${r.arb_type}</td>
            <td class="mono">${r.qty_requested}</td>
            <td class="mono">${r.expected_profit}c</td>
            <td class="${outcomeClass(r.outcome)}">${r.outcome}</td>
          </tr>
        `).join("");
        document.getElementById("confirmed-rows").innerHTML = confirmed || "<tr><td colspan='6'>No confirmed arbs</td></tr>";

        const attempts = data.attempted_trades.map(r => `
          <tr>
            <td class="mono">${fmtTime(r.timestamp)}</td>
            <td>${r.market}</td>
            <td>${r.arb_type}</td>
            <td class="mono">${fmtFill(r.poly_filled, r.poly_filled_exact)}/${fmtFill(r.kalshi_filled, r.kalshi_filled_exact)}</td>
            <td class="${outcomeClass(r.outcome)}">${r.outcome}${r.full_fill ? " OK" : ""}</td>
          </tr>
        `).join("");
        document.getElementById("attempt-rows").innerHTML = attempts || "<tr><td colspan='5'>No attempts</td></tr>";
      }

      refresh();
      setInterval(refresh, 1000);
    </script>
  </body>
</html>
"#;
