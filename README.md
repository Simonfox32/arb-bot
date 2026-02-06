# Prediction Market Arbitrage Bot (Kalshi <-> Polymarket)

This bot monitors Kalshi and Polymarket orderbooks in real time, detects cross-platform pricing gaps, and attempts to execute hedged arbitrage trades. It is designed to be low-latency, event-driven, and configurable via `.env`.

This repo focuses on **cross-platform** arbs. Same-platform arbs are detected by the price logic but execution is disabled by default.

---

## How It Works

1. **Discovery**
   - Builds a list of matched Kalshi/Polymarket markets from cached mappings and slug conventions.
   - Writes caches like `.discovery_cache.json` and `kalshi_team_cache.json` for faster restarts.

2. **Live Orderbook Feeds**
   - Maintains atomic, lock-free orderbooks for both platforms.
   - WebSocket updates drive opportunity checks per market (event-driven, not sequential polling).

3. **Opportunity Detection**
   - For each update, checks if the best ask prices + fees imply profit.
   - If a candidate exists, it queues an execution request.

4. **Execution Confirmation**
   - Confirms against live WS top-of-book data (price, liquidity, min notional).
   - Applies optional fill-rate filters and staleness checks.

5. **Order Placement**
   - Default flow is **Poly-first**, configurable by league via `EXEC_KALSHI_FIRST_LEAGUES`.
   - Uses IOC/FAK orders and hedges based on actual fills.
   - If mismatched fills happen, auto-close logic attempts to reduce exposure.

6. **Analytics and Logging**
   - Records preflight analytics to `.preflight_analytics.json`.
   - Optional Discord alerts report trade outcomes.

---

## Quick Start

### 1) Install Rust

Install Rust (stable):

```bash
rustup toolchain install stable
rustup default stable
```

### 2) Configure `.env`

This project uses `dotenvx`, so `.env` is loaded automatically on startup.

Required:
- `KALSHI_API_KEY_ID`
- `KALSHI_PRIVATE_KEY_PATH`
- `POLY_PRIVATE_KEY`
- `POLY_FUNDER`

Example (do not commit secrets):

```bash
KALSHI_API_KEY_ID=...
KALSHI_PRIVATE_KEY_PATH=C:\path\to\kalshi.pem
POLY_PRIVATE_KEY=0x...
POLY_FUNDER=0x...
```

### 3) Run

```bash
dotenvx run -- cargo run --release
```

---

## Key Settings (Common)

### Execution

| Variable | Purpose | Typical Values |
| --- | --- | --- |
| `DRY_RUN` | Disable live orders | `1` or `0` |
| `MIN_PROFIT_CENTS` | Minimum per-contract edge | `5`-`10` |
| `MAX_CONTRACTS` | Hard cap per trade | `25`-`100` |
| `EXEC_KALSHI_FIRST_LEAGUES` | Kalshi-first ordering by league | `ucl,mls` or `all` |

### Dynamic Sizing

These ratios apply to **current top-of-book size**:

| Variable | Description | Example |
| --- | --- | --- |
| `EXEC_ORDER_SIZE_RATIO` | Default ratio | `0.2` |
| `EXEC_ORDER_SIZE_RATIO_POLY` | Poly side ratio override | `0.2` |
| `EXEC_ORDER_SIZE_RATIO_KALSHI` | Kalshi side ratio override | `0.3` |

The actual request size is: `min(MAX_CONTRACTS, poly_target, kalshi_target)`.

### Fill-Rate Filters

| Variable | Description | Example |
| --- | --- | --- |
| `EXEC_ENABLE_FILLRATE_FILTERS` | Enable ratio/staleness filters | `1` |
| `EXEC_MAX_QTY_TO_POLY_SIZE_RATIO` | Skip if request too large vs Poly size | `0.25` |
| `EXEC_MAX_QTY_TO_KALSHI_SIZE_RATIO` | Skip if request too large vs Kalshi size | `0.7` |
| `EXEC_ENABLE_WS_AGE_FILTER` | Skip if WS data is stale | `true` or `false` |
| `EXEC_MAX_WS_AGE_MS` | Staleness cutoff | `10000` |

### Logging

| Variable | Description | Example |
| --- | --- | --- |
| `RUST_LOG` | Log level | `info`, `debug` |
| `EXEC_VERBOSE_ARB_LOGS` | Verbose execution logs | `1` |
| `ORDER_DEBUG` | Full order debug logging | `0` or `1` |

### Circuit Breaker

| Variable | Description | Example |
| --- | --- | --- |
| `CB_ENABLED` | Enable safety limits | `1` |
| `CB_MAX_DAILY_LOSS` | Daily loss limit | `50` |
| `CB_MAX_TOTAL_POSITION` | Total open contracts | `700` |

---

## Test Modes

- `TEST_ARB=1` injects a synthetic opportunity.
- `TEST_TRADE=1` places a tiny real hedged trade using live prices.

See `src/main.rs` for the full test flags.

---

## Project Layout

```
src/
  main.rs               # Entry point + WS orchestration
  execution.rs          # Execution engine + hedging logic
  discovery.rs          # Market discovery
  kalshi.rs             # Kalshi WS + REST client
  polymarket.rs         # Polymarket WS client
  polymarket_clob.rs    # Polymarket order execution
  types.rs              # Core types + orderbook state
  circuit_breaker.rs    # Risk limits
  preflight_analytics.rs
```

---

## Notes and Risk

- This system **does not guarantee fills**; partial fills and unhedged exposure can occur.
- Cross-platform latency and book volatility can impact results.
- Test on small sizes before live deployment.

