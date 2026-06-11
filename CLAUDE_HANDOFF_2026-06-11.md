# Claude Handoff: Shadow/Paper P&L Problem

Date: 2026-06-11
Repo: `/Users/simonfox/ec2/Prediction-Market-Arbitrage-Bot-master`

## Summary

The current `shadow_pnl_hardened.jsonl` does **not** show paper trades making money. It shows the opposite: the paper ledger accepted zero trades.

Parsed result from `shadow_pnl_hardened.jsonl`:

- Valid JSON rows: `166581`
- Invalid/corrupted JSON rows: `1`
- Accepted paper trades: `0`
- Outcomes:
  - `rejected`: `166212`
  - `deduped`: `284`
  - `preflight_failed`: `85`
- Top skip reasons:
  - `kalshi_min_depth`: `98360`
  - `poly_min_notional`: `22778`
  - `insufficient_liquidity`: `15903`
  - `profit_low`: `15507`
  - `unsupported arb_type for snapshot`: `13455`
  - `dedupe_cooldown`: `284`
  - `stale_ws`: `197`
  - `profit_below_threshold`: `7`
  - `poly_liquidity`: `5`
- Paper preflight rejects:
  - `live_balance_or_allowance_unavailable`: `85`

The paper balance staying at:

```json
{"poly_cash_cents":2000,"kalshi_cash_cents":2000,"expected_net_cents":0}
```

is consistent with `trades:0`. The ledger never accepted a simulated trade, so no cash or P&L should mutate.

## Apparent Problem In The JSON

There is one malformed JSONL row at line `18135`:

```text
{"arb_type":"PolyYesKalshiNo","{"arb_type":"PolyYesKalshiNo","contracts":10,...
```

The row directly before it had cumulative counters around:

```json
"rejected":18112,"skipped":18134,"trades":0
```

Then the corrupted row contains a second row whose counters restart at:

```json
"rejected":1,"skipped":1,"trades":0
```

That strongly suggests a restart/session boundary where two writers overlapped on the same file.

## Best Guess: Why The Corruption Happened

Most likely cause: **two bot processes wrote to `shadow_pnl_hardened.jsonl` at the same time**.

Reasoning:

- The bad line is not just invalid JSON; it is two JSON objects smashed into one line.
- The second embedded object has counters reset to `1`, which looks like a new bot process/session started.
- The in-process `shadow_pnl.write_lock` only serializes writes inside one `ExecutionEngine`.
- It does not protect against:
  - old bot still shutting down while new bot starts,
  - two terminals running the bot,
  - cargo/run restarts overlapping,
  - another process writing the same file.

Secondary possible cause: not all P&L write paths share the same lock. Current code appears to use `shadow_pnl.write_lock` for reject and sampler P&L writes, but this should still be audited. A single writer task/channel would be cleaner than several `OpenOptions::append` calls.

## Why The User Saw "Confirmed" But No P&L

There were two different meanings of "confirmed":

1. Snapshot-confirmed arb: prices looked executable at that instant.
2. Paper-ledger accepted trade: passed min notional, balance/preflight, dedupe, latency/depth model, and mutated paper balances.

The terminal log previously printed success-like wording after spawning a shadow sampler, before the sampler's final P&L decision. That made it look like a successful paper trade even when `shadow_pnl_hardened.jsonl` later recorded:

```json
"outcome":"rejected","skip_reason":"poly_min_notional","trades":0,"pnl_cents":0
```

This was a logging clarity bug, not proof that the paper ledger bought without updating balance.

## Concrete JSON Interpretation

Current rows like this:

```json
"outcome":"rejected",
"skip_reason":"poly_min_notional",
"trades":0,
"pnl_cents":0,
"paper":{"poly_cash_cents":2000,"kalshi_cash_cents":2000}
```

mean:

- the opportunity was seen,
- it failed the Polymarket minimum notional rule,
- no paper trade occurred,
- no profit/loss should be counted,
- cash should remain at `$20/$20`.

With `MAX_CONTRACTS=10`, many cheap Poly legs cannot meet Polymarket's `$1.00` minimum order notional. Example: `10 contracts @ 3c = $0.30`, which should be rejected.

## Changes Made Yesterday / This Session

### `src/execution.rs`

Added shadow/paper infrastructure:

- `ShadowPnl` session ledger with:
  - `trades`
  - `skipped`
  - `rejected`
  - `hedge_filled`
  - `hedge_failed`
  - `profit_cents`
  - `loss_cents`
  - `paper`
  - `write_lock`
- `PaperAccount` with fake per-venue bankroll:
  - `EXEC_PAPER_ACCOUNT_ENABLED`
  - `EXEC_PAPER_REQUIRE_LIVE_PREFLIGHT`
  - `EXEC_PAPER_POLY_BALANCE_CENTS`
  - `EXEC_PAPER_KALSHI_BALANCE_CENTS`
- Paper account behavior:
  - locks cash when a hedged paper trade is accepted,
  - rejects if paper bankroll is insufficient,
  - rejects if live preflight is required and live balance/allowance is unknown or insufficient,
  - records paper preflight and insufficient-balance counters.

Added shadow P&L output:

- `EXEC_SHADOW_PNL_FILE`
- `EXEC_SHADOW_HEDGE_DELAY_MS`
- `EXEC_SHADOW_UNWIND_LOSS_CENTS`
- `EXEC_SHADOW_EXTRA_SLIPPAGE_CENTS`
- `EXEC_SHADOW_STRESS_FAILURE_BPS`
- `EXEC_SHADOW_PNL_DEDUPE_SECS`

Added fields to P&L rows:

- `paper`
- `paper_rejected`
- `paper_reject_reason`
- `raw_outcome`
- `raw_pnl_cents`
- `latency_pnl`
- `candidate_counted`
- `counted`
- cumulative `rejected`

Added reject rows for skipped attempts:

- insufficient liquidity
- unsupported arb type
- min depth
- min notional
- stale websocket
- thin depth
- wide spread
- profit below threshold
- dedupe cooldown
- live preflight failure

Added shadow latency/depth model:

- samples hedge viability at `300ms`, `1500ms`, and `3500ms`
- models fill price from top-of-book plus aggregate `depth_5c` / `depth_10c`
- applies extra slippage and deterministic stress failure

Added/updated tests:

- depth-aware buy fill
- depth-aware sell fill
- paper account cash locking and rejection
- paper preflight rejection

Today, two clarity fixes were added:

- `counted` now means "accepted by paper ledger"; `candidate_counted` means "passed raw P&L dedupe".
- shadow/dry-run terminal logs no longer print as successful profit; they now say "shadow candidate ... see shadow P&L for counted/rejected result".

### `src/main.rs`

Added startup and periodic balance refresh:

- `engine.refresh_balances().await` before the execution loop.
- background balance refresh using `EXEC_BALANCE_REFRESH_SECS`.

This feeds the balance gate and paper live-preflight logic.

### `src/polymarket_clob.rs`

Added/changed:

- Polymarket collateral balance fetch via `/balance-allowance`.
- `POLY_SIGNATURE_TYPE` support.
- FOK fast-ack path: if POST returns status `matched`, treat FOK as filled immediately and let user websocket/reconciliation true it up later.
- stricter Polymarket minimum notional / quantization checks.
- order math tests for bps, share quantization, buy/sell amounts, and tick bounds.

### `src/kalshi.rs`

Added/changed:

- Kalshi balance fetch from `/portfolio/balance`.
- formatting/logging cleanups around REST calls and IOC/market order helpers.

### `src/circuit_breaker.rs`

Added:

- `record_realized_pnl_cents`
- tests that failed-hedge unwind losses accumulate into daily P&L.

Purpose: losses from unwind/close/buyback paths should count toward daily-loss circuit breaker limits.

### `.env`

Relevant non-secret env changes:

```env
EXEC_POLY_FOK_FAST_ACK=1
EXEC_BALANCE_GATE=1
EXEC_BALANCE_RESERVE_PCT=0.10
EXEC_BALANCE_REFRESH_SECS=30
EXEC_SHADOW_MODE=1
EXEC_KALSHI_FIRST_MIN_NOTIONAL_CENTS=250
EXEC_SHADOW_FILE=/Users/simonfox/ec2/Prediction-Market-Arbitrage-Bot-master/shadow_trades_hardened.jsonl
EXEC_SHADOW_PNL_FILE=/Users/simonfox/ec2/Prediction-Market-Arbitrage-Bot-master/shadow_pnl_hardened.jsonl
EXEC_SHADOW_HEDGE_DELAY_MS=1500
EXEC_SHADOW_UNWIND_LOSS_CENTS=8
EXEC_SHADOW_EXTRA_SLIPPAGE_CENTS=1
EXEC_SHADOW_STRESS_FAILURE_BPS=300
EXEC_SHADOW_PNL_DEDUPE_SECS=60
EXEC_PAPER_ACCOUNT_ENABLED=1
EXEC_PAPER_POLY_BALANCE_CENTS=2000
EXEC_PAPER_KALSHI_BALANCE_CENTS=2000
EXEC_PAPER_REQUIRE_LIVE_PREFLIGHT=1
```

## Recommended Fixes For Claude

1. Add a `run_id` to every shadow P&L and shadow trade row.

This will make restart boundaries obvious:

```json
"run_id":"2026-06-11T...-pid12345"
```

2. Add PID/process-start metadata to the first row of each log file.

3. Prevent concurrent process writers.

Options:

- Create a lock file such as `shadow_pnl_hardened.jsonl.lock`.
- Use `fs2::FileExt::try_lock_exclusive` or equivalent.
- If lock acquisition fails, abort startup with a clear error.

4. Replace scattered `OpenOptions::append` writes with a single writer task.

All shadow P&L events should go through one channel:

```text
execution tasks -> mpsc channel -> single pnl writer task
```

This makes in-process interleaving impossible and gives one place to flush/fsync.

5. Make P&L rows explicit about reject class.

Suggested fields:

```json
"candidate_seen": true,
"candidate_confirmed": true,
"paper_counted": false,
"reject_stage": "confirmation",
"reject_reason": "poly_min_notional",
"poly_notional_cents": 30,
"poly_min_notional_cents": 100
```

6. Fix the Polymarket minimum-notional UX.

When rejecting `poly_min_notional`, log exact details:

- poly price
- contracts
- computed notional
- required minimum
- minimum contracts needed at that price

7. Decide whether `MAX_CONTRACTS=10` is useful for paper mode.

With cheap outcomes, 10 contracts often cannot satisfy the `$1.00` Polymarket minimum. If testing a `$20/$20` account, sizing should probably be:

- small enough not to risk too much,
- but large enough that the Poly leg is at least `$1`.

For example, at 3c the minimum Poly contracts is `ceil(100 / 3) = 34` contracts.

8. Keep `EXEC_PAPER_REQUIRE_LIVE_PREFLIGHT=1` for live-readiness, but understand what it means.

If Polymarket balance/allowance fetch is failing, paper trades will be rejected as:

```json
"paper_reject_reason":"live_balance_or_allowance_unavailable"
```

For strategy-only exploration, temporarily set it to `0`; for live-readiness, keep it `1`.

## Verification Already Run

Before this handoff:

- `cargo check` passed after the latest logging fixes.
- Prior full test run after the paper/depth changes passed: `cargo test --release`, `58 passed`.

## Bottom Line

The immediate bug visible in the JSON is not "paper P&L failed to update after purchases." The file shows **no accepted paper purchases**.

The real issues are:

1. One corrupted JSONL row, probably from overlapping bot processes writing the same file.
2. Misleading terminal wording that made shadow candidates look like successful trades.
3. Massive rejection volume, especially `kalshi_min_depth` and `poly_min_notional`.
4. `MAX_CONTRACTS=10` is too small for many cheap Polymarket legs to meet the `$1.00` minimum notional.
5. Live preflight rejected 85 candidates because balance/allowance was unavailable.

