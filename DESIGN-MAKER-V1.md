# DESIGN — Maker-Leg Execution v1 (Phase 1)

Status: DRAFT for review, 2026-07-01. No code written yet.
Basis: joint maker-arb analysis of 2,385 crypto arbs (Jun 14–18 shadow data),
sensitivity-tested in `scripts/maker_sensitivity.py` (results 2026-07-01):
**rest-Kalshi/hedge-Poly EV +3.1–3.5c/arb/contract under realistic assumptions;
rest-Poly is dead; DOGE is cut.**

## 1. Goal & scope

Replace the non-viable taker-taker execution with maker-taker for crypto 15m
markets only: **rest a GTC limit order on Kalshi at the detected arb price;
when it fills, immediately take the Polymarket hedge.**

- Leagues: `btc,eth,sol,xrp` (DOGE excluded: −3c EV, 58% naked rate).
- Sports stay on the existing taker path (unmeasured for maker; do not touch).
- Detection is UNCHANGED. The measurement assumed "rest at the detected price
  at the detection moment" — Phase 1 must mirror that exactly, or the EV
  numbers no longer apply to what we built.

## 2. New API surface required

### Kalshi (kalshi.rs)
1. **Resting limit orders**: new constructors `rest_buy` / `rest_sell` on
   `KalshiOrderRequest` — same shape as `ioc_buy`/`ioc_sell` but
   `time_in_force: None` (rests) and **`expiration_ts: Some(now + TTL)`**.
   The server-side expiry is a load-bearing safety feature: no resting order
   can outlive a bot crash, SSH drop, or missed cancel.
2. **Cancel**: `DELETE /portfolio/orders/{order_id}` → `cancel_order()`.
   Response includes the order's final fill state — must be parsed with the
   same `*_fp`/`*_dollars` fixed-point logic as `KalshiOrderDetails`
   (regression-tested; do NOT re-introduce the filled=0 bug).
3. **Order status**: `GET /portfolio/orders/{order_id}` → `get_order()` for
   reconciliation (cancel/fill races, startup recovery).
4. **Fill events**: subscribe the existing authenticated WS to the `fill`
   channel alongside `orderbook_delta`. New `KalshiFillTracker` (mirror of
   `PolyUserFillTracker`): map `order_id → cumulative fills (count, price)`,
   with a `notify` per order so the maker engine can await fills. REST
   `get_order` polling is the fallback if the WS is degraded (poll every
   500ms while any rest is open; WS is the fast path, not the only path).

### Polymarket
Nothing new. Hedge uses existing `buy_fak` (partial-fill tolerant) with the
existing fast-ack; unwind-side uses existing sells. The `postOnly` v2 flag is
NOT needed (rest-Poly config is dead).

## 3. Core component: `src/maker.rs` — MakerEngine

New module; `execution.rs` gets only a routing hook: in `process()`, if
`EXEC_MAKER_MODE=1` and the league is in `EXEC_MAKER_LEAGUES`, hand the
confirmed opportunity to the MakerEngine instead of the taker path.
(Confirmation/sizing/balance-gate/breaker checks run first, unchanged.)

### Rest placement
For the detected arb, rest the Kalshi leg at the detected exec price:
- `PolyYesKalshiNo` → BUY NO,  limit = `100 − kalshi_yes_bid` (= detection's
  `kalshi_exec_price_cents`)
- `KalshiYesPolyNo` → BUY YES, limit = `kalshi_exec_price_cents`
Exactly one of yes_price/no_price set (existing regression applies).
Size: existing sizing output, additionally capped by
`EXEC_MAKER_MAX_CONTRACTS`. Kalshi locks `limit × qty` cents while resting —
deduct from the balance-gate's free balance like any order.

### Order lifecycle (state machine)
```
PLACING → RESTING → { FILLED(q) → HEDGING → HEDGED       (terminal, success)
                                          → UNWINDING → UNWOUND (terminal, loss-capped)
                    | CANCELING → CANCELED (terminal, fill-race checked)
                    | EXPIRED   (server TTL; final fills reconciled) }
```
Rules:
- **TTL**: every rest carries `expiration_ts = now + EXEC_MAKER_TTL_SECS`
  (default 30 — the measurement window where fills are meaningful).
- **Cancel on edge decay**: while RESTING, re-check the Poly hedge side on
  every Poly book update for this market; if projected realized edge <
  `EXEC_MAKER_MIN_EDGE_FLOOR_CENTS` (default 0), cancel. This is the live
  defense against the adverse-selection pickoff the analyzer measured.
- **Cancel/fill race**: cancel response and a WS fill can cross. Truth =
  `get_order` after cancel; any filled quantity found goes through HEDGING
  like a normal fill. Never assume a cancel means zero fill.
- **Window rollover**: on 15m hot-swap, cancel all rests for the old window
  unconditionally before the router slot updates.

### Fill → hedge
On fill event for q contracts:
- Hedge = Poly BUY (yes for PolyYesKalshiNo, no for KalshiYesPolyNo) via
  `buy_fak`, limit = detected poly price + `EXEC_MAKER_HEDGE_SLIPPAGE_CENTS`
  (default: whatever keeps realized ≥ `EXEC_HEDGE_RETRY_MIN_PROFIT`, reuse
  −2c semantics). FAK not FOK: take available depth, loop the remainder
  (bounded retries), unwind the residual.
- **Partial-fill batching vs Poly $1 min notional**: partial fills coalesce
  in a `EXEC_MAKER_HEDGE_BATCH_MS` buffer (default 250ms). If the batched
  notional < $1 (Poly rejects), hold until either more fills arrive or
  `EXEC_MAKER_SMALL_FILL_DEADLINE_MS` (default 3000) expires → then unwind
  the small piece on Kalshi rather than sit naked. Sizing mitigation: only
  place rests where `limit_price × min_plausible_fill ≥ ~$1` on the hedge
  side, so this path is rare.
- Hedge failure after retries → existing unwind machinery (Kalshi sell-back
  with `EXEC_KALSHI_BUYBACK_MAX_SLIPPAGE` cap), P&L recorded via
  `record_realized_pnl_cents` (breaker sees losses; never `record_error`
  mid-unwind).

### Concurrency & exposure caps
- `EXEC_MAKER_MAX_CONCURRENT_RESTS` (default 2), one rest max per market.
- `EXEC_MAKER_MAX_UNHEDGED_CONTRACTS` (default 6): sum of filled-not-hedged
  across all rests; breach → cancel all rests, finish hedging/unwinding,
  halt maker placement until flat.
- Existing Poly order `Semaphore(1)` serializes hedges (unchanged).

## 4. Safety (lessons encoded)
1. **Auto-halt fires on trade RESOLUTION, not on fill** (2026-06-14 0g
   incident: halting on fill stranded a naked leg mid-hedge).
2. **Startup reconciliation**: on boot, `GET /portfolio/orders?status=resting`
   → cancel any stray rests; `GET /portfolio/positions` → alarm + Discord on
   any unexplained position. Exchange account is ground truth, never logs.
3. **Positions reconcile loop** every `EXEC_MAKER_RECONCILE_SECS` (default 60)
   while maker mode active: venue positions vs engine belief; divergence →
   halt placement + alarm.
4. Circuit breaker: naked-unwind losses and hedge slippage feed daily P&L;
   `CB_ENABLED=1` mandatory for any live maker run (it is currently 0 in
   both .envs — flip it).
5. Fee check (open item): confirm Kalshi maker fee schedule for KX*15M
   series. Detection edges assume taker fees; maker fees are usually ≤ taker
   but must be VERIFIED, not assumed, before live.

## 5. Validation ladder (no step skipped)
1. **Unit tests**: state transitions; cancel/fill race (cancel returns
   partial fill); TTL expiry with late fill reconcile; batching math around
   $1 min notional; fixed-point fill parsing on cancel responses; window
   rollover cancels. Target: existing 72 tests keep passing + ~15 new.
2. **Maker shadow mode** (`EXEC_MAKER_SHADOW=1`): full lifecycle with ghost
   rests — no orders; fills simulated from the public trade feed exactly like
   the analyzer (print ≤ rest price ⇒ ghost fill), hedge sampled from the
   live Poly book (better than prints — this closes the prints-vs-quotes
   gap). Log per-rest rows to `maker_shadow.jsonl`; compare a few days
   against `maker_sensitivity.py` S1/S2 predictions.
3. **Live pings**: 1-contract rests, BTC/ETH only, `CB_MAX_DAILY_LOSS=2`,
   both accounts watched in real time. ~20 fills. Compare realized edge vs
   shadow prediction per fill.
4. **Funded test**: only after ping realized-edge ≈ shadow-predicted edge.

## 6. Config (all new, all with safe defaults)
```
EXEC_MAKER_MODE=0                      # master switch, off by default
EXEC_MAKER_LEAGUES=btc,eth,sol,xrp
EXEC_MAKER_SHADOW=1                    # ghost rests until explicitly disabled
EXEC_MAKER_TTL_SECS=30
EXEC_MAKER_MAX_CONTRACTS=5
EXEC_MAKER_MAX_CONCURRENT_RESTS=2
EXEC_MAKER_MAX_UNHEDGED_CONTRACTS=6
EXEC_MAKER_MIN_EDGE_FLOOR_CENTS=0      # cancel rest below this projected edge
EXEC_MAKER_HEDGE_SLIPPAGE_CENTS=3
EXEC_MAKER_HEDGE_BATCH_MS=250
EXEC_MAKER_SMALL_FILL_DEADLINE_MS=3000
EXEC_MAKER_RECONCILE_SECS=60
```

## 7. Build order (each step compiles + tests green before the next)
1. kalshi.rs: `rest_buy`/`rest_sell` + `cancel_order` + `get_order` (+tests)
2. kalshi.rs WS: `fill` channel + `KalshiFillTracker` (+parse tests)
3. maker.rs: state machine, no I/O (pure logic, heavily tested)
4. maker.rs: wire real placement/cancel/hedge/unwind + routing hook in
   execution.rs + balance-gate integration
5. Maker shadow mode + jsonl logging (reuse `append_shadow_jsonl`)
6. EC2 shadow deploy → compare vs sensitivity predictions → ping plan

## 8. Open questions (answered before step 4 goes live, not before building)
- Kalshi maker fee for KX*15M (affects edge floor; check fee schedule/API).
- Kalshi `fill` WS channel latency (measure during shadow; REST polling is
  the fallback either way).
- XRP in or out for pings (EV +1.9c is thin; include in shadow, decide on
  ping data).
```
