# Market Expansion Progress — started 2026-06-11

Handoff document. Updated after every milestone so any session cutoff loses minutes, not hours.
Context: bot covered 17 leagues, most dormant in June. Expanding to in-season overlapping markets
found via API research (see conversation/CLAUDE.md). Shadow pipeline was hardened 2026-06-11
(run_id, atomic JSONL writer, single-instance lock, event taxonomy) — use it to validate every new league.

## Plan

### Tier 1 — team-based, fits existing LeagueConfig pattern
- [ ] World Cup 2026 (`KXWCGAME` ↔ Polymarket fifa-world-cup) — starts this week, highest priority
- [ ] WNBA (`KXWNBAGAME` ↔ Poly wnba tag, 53 active events)
- [ ] KBO Korean baseball (`KXKBOGAME` ↔ Poly kbo tag, 43 active events)
- MLB: already configured, in season — no work needed

### Tier 2 — player/name-based, reuse UFC matching path
- [ ] Tennis ATP (`KXATPMATCH`) + WTA (`KXWTAMATCH`)
- [ ] Table tennis ITTF (`KXITTFMENMATCH`/`KXITTFWOMENMATCH` ↔ Poly WTT — NOT KXTTELITEGAME, different circuit)
- [ ] Cricket (`KXT20MATCH`, `KXCRICKETT20IMATCH`, ODI variants)
- [ ] Esports (`KXCS2GAME`, `KXLOLGAME`, `KXDOTA2GAME`, `KXVALORANTGAME`)
- [ ] Boxing (`KXBOXINGFIGHT`)

### Tier 3 — crypto 15-min expansion (reuse BTC hot-swap)
- [ ] Verify Polymarket window size per coin (sampled ETH events looked like 5-MIN windows, Kalshi is 15M — windows must match exactly)
- [ ] If 15m matches: add ETH (`KXETH15M`), SOL (`KXSOL15M`), XRP (`KXXRP15M`); others (DOGE/ADA/BCH/BNB/HYPE/NEAR/TON/ZEC) optional
- [ ] Generalize main.rs BTC hot-swap (currently single-market `btc_router`) to multiple coins

## Validation protocol per league
1. `cargo check` + `cargo test --release` green
2. `FORCE_DISCOVERY=1` shadow run: confirm pairs discovered (count in logs), spot-check pairing correctness
   (WRONG-PAIR MATCH = most dangerous failure: bot would trade the wrong market)
3. Commit at each green checkpoint

## Done so far
- (2026-06-11) Research complete: Kalshi 2,181 sports series / 267 game-level; Polymarket tag overlap verified
  (fifa-world-cup 100+, wnba 53, kbo 43, tennis 100+, table-tennis 32 WTT, cricket 100+, esports 100+, boxing 3).
  Kalshi 15M crypto series: BTC, ETH, SOL, XRP, DOGE, ADA, BCH, BNB, HYPE, NEAR, TON, ZEC.
- (2026-06-11, earlier session) Shadow/paper P&L hardening: see CLAUDE.md Known Issues 2026-06-11 entries.
- (2026-06-11, overnight tooling branch) Added `scripts/validate_fills.py`, a read-only validator for
  `paper_trade_accepted` crypto rows in `shadow_pnl_hardened.jsonl`. It reconstructs the 15m coin window
  using the same slug/ticker convention as `discovery.rs` (`{coin}-updown-15m-{start_ts}`,
  `KX{COIN}15M-{end_label}`), fetches Gamma condition/token metadata, fetches public Polymarket
  trade prints, and writes per-row validation to `/tmp/fill_validation.csv`. It tolerates truncated JSONL
  rows while the bot is running and rate-limits public API calls. Verified against the active live file:
  9 accepted crypto paper rows, 7 `VALIDATED`, 2 `WEAK`, 0 `NO_PRINTS`, 0 API errors. Weak rows were
  DOGE and XRP examples where public prints existed in the ±30s window but not within ±1c of the modeled
  1500ms fill. This is measurement only; it does not prove the strategy is profitable.

## Discovery mechanics (derived 2026-06-11, needed to add any league)
- Pairing = deterministic Polymarket slug construction + Gamma lookup: `{poly_prefix}-{poly_team1}-{poly_team2}-{YYYY-MM-DD}` (`build_poly_slug`, discovery.rs:1100). A failed lookup is a safe miss (logged NOT FOUND).
- Team codes: Kalshi event ticker (e.g. `KXWNBAGAME-26JUN11LVPDX`) parsed by `parse_kalshi_event_ticker` (discovery.rs:1315), split heuristically; `kalshi_team_cache.json` maps `"league:poly_code" -> "KALSHI_CODE"` (forward), with reverse lookup + lowercase fallback when unmapped.
- `requires_cache_match` (discovery.rs:725, currently `cbb|ncaaf`): league skips events whose teams aren't cached AND uses cache-aware re-splitting — the safe mode for new leagues.
- US-style moneyline (single 2-outcome Poly market/game): league must be in TWO match lists — dedup list (discovery.rs:823, keep team1 Kalshi market only) and `is_us_moneyline` (discovery.rs:1134, no slug suffix).
- Soccer-style (3-way w/ draw): per-outcome markets both venues; suffix logic exists (`-TIE`→`-draw`, team suffix via cache).

## Verified slug/ticker facts (from live APIs 2026-06-11)
- WNBA: Kalshi `KXWNBAGAME-26JUN11LVPDX` ↔ Poly `wnba-las-por-2026-06-11` (1 market/event = US-style). Code diffs: LV→las, NY→nyl, PDX→por; rest mostly identical. "KXWNBAGAME".contains("NBA") → is_us_pro splitting already applies.
- KBO: Kalshi `KXKBOGAME-26JUN140400SSGSAM` ↔ Poly `kbo-ssg-sam-2026-06-14` (US-style). ⚠️ ticker embeds 4-digit TIME after date — parser must strip it. ⚠️ doubleheaders → two Kalshi events, one Poly slug → must skip dup (date,teams) events or risk wrong-game pairing.
- World Cup: Kalshi `KXWCGAME-26JUN11MEXRSA` markets `-MEX/-RSA/-TIE` ↔ Poly event `fifwc-mex-rsa-2026-06-11` markets `...-mex/-rsa/-draw` → EXACTLY the Euro-soccer pattern, poly_prefix `fifwc`. FIFA 3-letter codes both sides, mostly identical lowercased. ⚠️ found one Poly title/code mismatch (`fifwc-ger-kor` titled Germany vs Curaçao) → derive ALL mappings empirically by title matching, never guess.
- Tier 3 crypto: Kalshi 15M series exist for ETH/SOL/XRP/DOGE/ADA/BCH/BNB/HYPE/NEAR/TON/ZEC. Poly "Ethereum Up or Down" events sampled were 5-MINUTE windows — must verify a 15m Poly series exists per coin (BTC pairing works today, so check how its windows look via discover_btc_pair/current_btc_window).

## Status (2026-06-11, late session)
**Tier 1 COMPLETE & VERIFIED** (commits c27643d hardening, 415e1c0 expansion, 18fe5b5 verification):
- Live FORCE_DISCOVERY run matched 26 pairs: 6 WNBA, 8 KBO, 4 WC games × 3 outcomes (-draw suffix works); 0 NOT FOUND
- Parser tests added (KBO embedded-time strip; new league tickers) — 65 tests green
- Cache complete: WC 48/48 teams (usa/bih/civ patched), WNBA 15/15 (min/la provisional — verify when Kalshi opens those events), KBO 10/10
- Git protected: 3 commits made (first since March)

**Tier 3 IMPLEMENTED (multi-coin 15m hot-swap), pending test+verify:**
- Verified live: Poly has `{coin}-updown-15m-{ts}` for btc/eth/sol/xrp/doge; Kalshi KX{COIN}15M for all five
- discovery.rs: `CoinConfig` table + `coin_config()`; `discover_coin_15m/pair`, `current_coin_window`, per-coin cache retention; strike tolerance now defaults to 1bp of strike (scales XRP/DOGE; BTC_STRIKE_TOLERANCE env still absolute override)
- config.rs: eth/sol/xrp/doge LeagueConfigs
- types.rs: `GlobalState.btc_router` → `coin_routers: Vec<Arc<BtcRouter>>` (8 slots, linear scan in hash-lookup fallback)
- main.rs: `init_coin_routers()` assigns slots; one `run_coin_hot_swap` task per discovered coin market
- ⬜ NEXT: cargo test; live check ENABLED_LEAGUES=btc,eth,sol,xrp,doge discovers 5 pairs + hot-swaps at window boundary; commit

**Tier 2 RESEARCHED, implementation deferred** — findings (verified live 2026-06-11):
- Poly slug prefixes: tennis `atp-/wta-/itf-{surname7}-{surname7}-{date}`; table tennis `wttmen-/wttwom-` (Kalshi: KXITTFMENMATCH/KXITTFWOMENMATCH); cricket `crint-` (internationals, 3-letter country codes) + per-league `cricpsl-/crict20blast-/...`; esports `lol-/cs2-/dota2-`; boxing irregular slugs, ~3 events.
- Why deferred, per sport:
  - **Tennis/TT**: Poly codes are 7-char-truncated surnames, players change daily — static team cache doesn't work; needs a new "direct event matching" discovery path (query gamma by tag+date, fuzzy-match Kalshi event titles). Wrong-pair hazard if rushed.
  - **Esports**: Poly events have 10–17 markets each (match winner + map winners + handicaps); `GammaClient::lookup_market` takes `markets[0]` blindly → would pair Kalshi match-winner against an arbitrary Poly sub-market. Needs market-within-event selection (e.g. find the match-winner market) before it's safe. Kalshi ticker time-strip already handled. Also: Kalshi CS2 open events are tier-3 teams (thin books).
  - **Cricket**: Kalshi `KXT20MATCH` is a franchise-league catch-all; Poly uses one prefix PER league (crint/cricpsl/...) — doesn't fit one-poly_prefix-per-league LeagueConfig. KXCRICKETT20IMATCH (internationals) currently has zero open events.
  - **Boxing**: 3 Poly events, no date-slug pattern — not worth automation.
- Script note: Kalshi esports titles use " vs. " (with period) — scripts/seed_team_mappings.py splits on " vs " and must normalize before seeding these.

## 🚨 2026-06-13 FIRST REAL-MONEY PING — surfaced a critical naked-position bug (bot STOPPED)
Timeline of the real-money ping calibration and what it taught us:
1. **Boundary startup bug** (below) blocked the first attempts (0 pairs in the dead zone). Fixed (c6fe7f6) + verified.
2. **Execution failed instantly, error discarded** — `Err(_e)` swallowed the cause. Fixed: now logs the real error.
3. **Real error #1 = config mismatch:** `EXEC_KALSHI_FIRST_MIN_NOTIONAL_CENTS=250` ($2.50) vs the min-notional bump's $1.00 target → 2-contract (~$1.32) orders rejected pre-placement. Lowered to 100 in `.env.ping` to unblock small trades (accepts a ~$0.65 partial-fill naked risk at ping size).
4. **Then real orders placed** — 10 Kalshi SELL_IOC first-leg orders. Bot logged `filled=0` on all (6 canceled, 4 `executed`).
5. **🚨 THE BUG (user caught it, not the logs):** those `status=executed` orders ACTUALLY FILLED. Kalshi balance moved **$61.73 → $71.25 (+$9.52)** and positions were open on Kalshi with nothing on Poly. The bot misparsed fills as 0 → never hedged → **naked directional positions** that auto-settled at the 15m window expiry. Won +$9.52 by luck.
6. **Resolved safely:** positions settled at window expiry; verified flat (0 open, $71.25) via `/tmp/positions.py`. Bot stopped + disabled.

**Lessons (the important ones):**
- The bot CANNOT read its own Kalshi fills correctly → it silently takes naked positions. **This is the #1 fix before any live trading.** See CLAUDE.md "DO-NOT-RUN-LIVE BLOCKER".
- Shadow mode's "90% fill rate" measured the Poly hedge (2nd leg) and assumed the Kalshi 1st leg fills. The real 1st-leg fill behavior was never validated until real money — and the validation revealed a parser bug, not the fill rate.
- Never trust the bot's logs over the exchange account for fills/positions. The user's Kalshi account view was correct; my "no money moved" read of the logs was wrong.
- SSH to EC2 is flaky; use systemd, not nohup. `pgrep` self-matches its own command line.
- The circuit breaker and naked-ticker guard did NOT catch this (parser misreport makes both blind). Net real P&L for the night: +$9.52, entirely luck on unhedged bets.

## ✅ BUG FIXED 2026-06-13 (commit c6fe7f6, deployed to EC2)
Fix shipped: `assign_coin_slots` spawns a hot-swap task for every ENABLED coin (reserving an empty slot via `GlobalState::reserve_coin_slot` for any not discovered at boot), and `run_coin_hot_swap` now does an initial-populate of the current window immediately (retrying through the ~2-min listing lag) instead of waiting for the next boundary. Validated: happy path unchanged (3 coins → 3 tasks → populated), 67 tests pass, and the initial-populate also self-corrects a window roll between discovery and task start. **Ping calibration is now unblocked** — a fresh boot at any time recovers.

## (historical) BUG found 2026-06-13 (blocked ping calibration)
**Fresh start in the ~2-min window-boundary dead zone → bot stuck inert.** When the bot starts right after a crypto 15m boundary (old markets expired, Kalshi hasn't listed the new window's event yet — observed ~2 min listing lag), discovery returns 0 coin pairs. Because `init_coin_routers`/hot-swap tasks are only spawned for coins discovered AT STARTUP (main.rs), the bot never recovers — it sits with 0 markets forever. The long-running shadow bot never hits this (started mid-window; its hot-swap tasks handle every later roll). 
- **Symptom:** "Matched market pairs: 0", "Kalshi event not found: KX{COIN}15M-...".
- **Fix options:** (a) spawn hot-swap tasks for ALL configured coins even if startup discovery finds 0 (let the retry loop populate them); or (b) retry initial coin discovery for N minutes before giving up; or (c) operationally, only start fresh instances mid-window (minutes 3-12 of 15).
- **Impact:** 2026-06-13 ping calibration could not run — kept launching into the dead zone. NO money moved (zero orders ever placed; audited). Shadow bot restored and healthy (207 pairs).

## Ping calibration status (2026-06-13): STAGED, not yet run
- `~/arb-bot/.env.ping` on EC2: scoped real-money config (btc/eth/sol only, MIN_PROFIT_CENTS=8 fat-only, MAX_CONTRACTS=1, CB_ENABLED=1 CB_MAX_DAILY_LOSS=2, paper off). Inert until launched.
- Venues funded: Poly $7.40, Kalshi $61.73 (live-read confirmed).
- Blocked by the boundary bug above + flaky SSH to the box. Retry: launch mid-window after the bug fix, watch live, ~15-20 fat-edge pings, compare actual fill rate vs shadow's ~90% prediction.

## 🟢 MAKER-FILL MEASUREMENT (2026-06-14, shadow, scripts/analyze_maker_fills.py) — maker-leg VALIDATED
129 crypto arbs, "if we RESTED at the arb price, how soon would a counterparty hit it?" (time from detection; upper bound, ignores queue priority):
- **POLY hedge leg as maker: 77% fill ≤30s, 89% ≤60s, 98% anytime, median 3s.** (vs taker FOK ~0%.)
- **KALSHI first leg as maker: 37% ≤30s, 46% ≤60s, 72% anytime, median 16s.** (vs taker IOC ~0-20%.) Per-coin varies: SOL 61%/XRP 50%/DOGE 44%/ETH 35% ≤30s; BTC worst (6% ≤30s, fills cluster at settlement).
- **Verdict: the fills ARE there if you REST instead of chase.** Resting beats taking by a wide margin, especially on Poly. This validates the maker-leg redesign.
- Caveats: (a) upper bound — ignores queue priority, real rates lower but the ~0%→77% gap survives a big haircut; (b) "anytime" fills include late settlement prints (useless) — that's why ≤30s is the metric that matters.
- **Open design question before building**: which leg is the maker? Poly is the stronger maker leg (77%), but you make ONE leg and TAKE the other as hedge — need to confirm the taker hedge is fillable AT THE MOMENT the maker leg fills (joint analysis). Likely design: rest the harder leg, hedge the easier one the instant it fills.

## Roadmap (revised 2026-06-14)
0. ✅ DONE (a9c7647): **Kalshi fill parser fixed** — reads fixed-point `*_fp`/`*_dollars` fields; was returning 0 on filled orders → naked positions. 4 regression tests incl. the real 2.89-partial-fill case; 71 tests pass; deployed to EC2. Reconciled the incident: 4 executed orders that night (13 contracts, $6.41, all naked SOL/ETH NO), settled +$9.52 by luck, now flat.
0b. ✅ DONE (2026-06-14, watched live ping, cost 12¢): fill-parser fix VERIFIED in production — Kalshi `status=executed filled=2` read correctly, bot attempted hedge, and when the hedge failed it UNWOUND the Kalshi leg (no naked position). Balance 71.25→71.13, 0 open. The dangerous naked-position bug is confirmed fixed.
0c. ✅ DONE (0dd801c): **Polymarket CLOB v2 order-signing migration** — fixes "invalid order version". Polymarket migrated CLOB to v2 (~Apr 2026; py-clob-client archived → py-clob-client-v2). Changed in polymarket_clob.rs: EIP-712 domain version "1"→"2"; new v2 exchange contracts (exchange_v2 0xE111…996B, neg_risk_v2 0xe222…0F59); order struct drops taker/expiration/nonce/feeRateBps and adds timestamp(uint256 ms)/metadata(bytes32=0)/builder(bytes32=0); new POST body shape (+deferExec/postOnly). Our POLY_PROXY=1 signs with plain EIP-712 (Solady/1271 wrapper only needed for sigtype 3). **VERIFIED offline**: digest+signature byte-identical to eth_account reference (regression test). 72 tests pass; deployed to EC2.
0d. ⏳ PARTIAL (2026-06-14 live ping, account stayed flat $71.13, no money moved): launched the v2 build live (1-contract intent, CB 3 errors/$1 loss). Findings:
   - ✅ Fill parser fix holding: `status=canceled filled=0` now ACCURATE (verified vs account: 0 fills, balance unchanged) — the Kalshi IOC orders genuinely did not fill (adverse selection), not a parse error.
   - 🆕 **Breaker vs min-notional-bump conflict**: to clear Poly's $1 min on CHEAP contracts (7-20c) the bump sizes orders to 9-15 contracts, exceeding CB_MAX_TOTAL_POSITION=4 → breaker trips pre-trade. (NOT stale state/accumulation — my positions.json theory was wrong; breaker starts empty, only record_success on matched>0 adds. The "5"/"15" were bump sizes.) Fix options: raise position cap and rely on CB_MAX_DAILY_LOSS=$1 as the real guard, OR cap post-bump contracts / skip cheap-side arbs (only trade price≥~50c so 2 contracts clears $1).
   - ⛔ **Poly v2 signing STILL UNPROVEN LIVE**: the qty=3 ETH/BTC arbs (within cap) placed Kalshi orders that canceled 0-fill, so the hedge never fired → Polymarket never saw a v2 order this run. Offline-verified (byte-exact vs eth_account) but no live ACCEPT yet.
   - 🔑 **Strategic crux surfaced**: Kalshi first-leg IOC fills are INTERMITTENT (filled 2 nights ago, didn't tonight). The arb shows at the bid but the bid often isn't there on contact (~46ms from Ireland). This is the core taker-taker viability question, independent of all the bugs.
0e. ✅ Poly v2 signing CONFIRMED LIVE (2026-06-14 16:39): a Kalshi leg filled 3 contracts; the Poly hedge POST returned `status=200 OK` (NOT "invalid order version"). The v2 migration is proven end-to-end server-side.
0f. 🆕 **But the Poly FOK hedge returned 0 fill** — order accepted, no marketable match at the limit (thin-book/adverse-selection, now on the Poly side too). Bot started a FAK retry.
0g. ⚠️ **Auto-halt design flaw**: the "stop on first fill" watcher fired ON the Kalshi fill and froze the bot mid-hedge-retry, before its hedge/unwind logic completed → left a NAKED 3-contract ETH position ($1.62 exposure). Lesson: auto-halt must fire AFTER a trade fully resolves (hedged or unwound), not at the fill. Position left to settle at the 15m window expiry (16:45 UTC).
0h. 🔑 **CORE FINDING — taker-taker fill problem is on BOTH legs.** Kalshi IOC first-leg cancels most of the time (adverse selection); when it does fill, the Poly FOK hedge can also 0-fill. Even with every bug fixed (parser, v2 signing, breaker), the strategy can't reliably get both legs filled as a taker. This is the central viability question and points toward a maker-leg redesign (rest the first order, don't take) — likely what the roommate does. **Bot SHUT DOWN + disabled. Account ~flat (~$71, one ~$1.62 directional settlement).**
1. Re-run the 1-contract ping AFTER the parser fix, watching the Kalshi account directly, to get the TRUE first-leg fill rate (the number shadow mode never measured).
2. Only then revisit whether the taker-taker edge is real on the actual (parser-correct) fill rate.
--- prior roadmap (still valid, lower priority) ---
1. Analyze overnight run (deduped + conservative fill + $50/$50 + edge_outlier tags): per-league fill rates vs ~58% breakeven; do >=12c edges survive conservative fill?
2. Fill validation vs real trade prints (Poly + Kalshi public prints) — turns the fill model into measurement. Crypto/Polymarket side implemented in `scripts/validate_fills.py`; extend to Kalshi/sports after overnight data review if needed.
3. Ping-trade calibration: ~$5 on Poly, fire ~20-30 real 1-contract FOKs where shadow predicts fills, compare predicted vs actual
4. ✅ DONE 2026-06-12: EC2 eu-west-1 (Ireland, NOT us-east — Poly geo-history + account predates US relaunch; see CLAUDE.md Deployment). ubuntu@54.75.2.211, arb-bot.service, logrotate. Measured: Poly CLOB 44ms from box vs 165ms from laptop (~120ms gained on the hedge leg). Solves laptop-sleep data gaps.
5. Kalshi depth-aware execution sizing (kalshi_min_depth = #1 reject; sampler already proves depth data exists)
6. Measured unwind cost from 3500ms book samples (replace assumed 8c constant)
7. Maker-leg variant (rest maker on first leg, taker hedge on fill) — biggest ceiling, biggest build; ask roommate if this is his approach

## Still to do / open questions
- Git: months of work UNCOMMITTED (March WIP + June 10 fixes + June 11 hardening). Commit at checkpoints.
- Polymarket slug patterns per new league unverified (need actual game-event slugs: wc/wnba/kbo prefixes).
- Soccer draw handling: World Cup group games can draw — confirm existing Euro-soccer 3-way handling applies to KXWCGAME.
- Liquidity reality check: expect thin books (kalshi_min_depth rejects) on KBO/TT — measure via shadow before judging.
- Tier 2 name-matching needs careful verification (transliterated names differ across venues).
