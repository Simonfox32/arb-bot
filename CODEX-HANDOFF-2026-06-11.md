# Codex Handoff — 2026-06-11

> **SUPERSEDED (later same session):** the "Stopped exactly here" items were completed — 4 commits made (c27643d, 415e1c0, 18fe5b5, af3f37b), Tier 1 verified live (26 pairs), Tier 3 implemented & verified (5 coins hot-swapping), Tier 2 researched & deferred with rationale. Current state: EXPANSION-PROGRESS.md. Remaining: overnight shadow run + Tier 2 mechanisms + allowance auto-approval + secrets rotation.

Repo: `/Users/simonfox/ec2/Prediction-Market-Arbitrage-Bot-master` (Rust; Kalshi↔Polymarket arbitrage bot).
Read `~/ec2/CLAUDE.md` first (project conventions, known issues), then `EXPANSION-PROGRESS.md` (live plan/state for the market-expansion work). This file is the session handoff: what was done today, exactly where work stopped, and what to do next.

⚠️ SECRETS: `.env` contains `POLY_PRIVATE_KEY` (Ethereum wallet key) and `use.txt` is a Kalshi RSA private key. Never print, log, or commit them (both are gitignored).

## Build / test / run
```bash
cargo check --release
cargo test --release          # 63 tests, all passing as of last full run (before discovery.rs edits — see "Stopped exactly here")
./target/release/prediction-market-arbitrage   # .env now loads correctly when run directly (see dotenvy fix below)
```
`.env` is currently in SHADOW mode (`EXEC_SHADOW_MODE=1` → zero orders placed) with a $20/$20 paper account. `DRY_RUN=0` is intentional (shadow gates orders, not DRY_RUN).

## Part 1 — Done earlier today: shadow/paper P&L hardening (COMPLETE, verified)
Full detail in CLAUDE.md "Known Issues" (2026-06-11 entries). Summary:
1. **JSONL corruption root-caused & fixed**: rows were Display-streamed in many small write() syscalls; a kill mid-row left a truncated line and the next run appended onto it (corrupted line 18135). All shadow writes now go through `append_shadow_jsonl()` (execution.rs): single-buffer write_all + exclusive flock on the data file + heal of a missing trailing newline. Historical file repaired in place (backup `shadow_pnl_hardened.jsonl.bak-2026-06-11`); file is 100% parseable.
2. **Single-writer guard**: main.rs takes an exclusive flock on `<EXEC_SHADOW_PNL_FILE>.lock` at BOOT; a second instance exits ~1s in with a clear error (verified live). Do NOT acquire this lock twice in one process (flock conflicts between handles in the same process).
3. **Row provenance**: every shadow trade/P&L row now carries `run_id`/`pid`/`proc_start_ms` (injected by the writer). `cumulative` counters are per-run; segment by `run_id`.
4. **Event taxonomy** in P&L rows: `candidate_rejected` (with `reject_stage`/`reject_reason`/`reject_detail`), `candidate_deduped`, `paper_trade_rejected`, `paper_trade_accepted`. ONLY `paper_trade_accepted` mutates paper balances/P&L. Money query: `jq 'select(.event=="paper_trade_accepted")' shadow_pnl_hardened.jsonl`.
5. **`poly_min_notional` & `kalshi_min_depth` rejects carry exact math** in `reject_detail` (price, contracts, computed/required notional, min_contracts_needed; depth seen/required).
6. **Min-notional sizing bump**: `EXEC_POLY_MIN_NOTIONAL_BUMP=1` lifts contracts above MAX_CONTRACTS to `ceil(100/price)` so cheap Poly legs clear the $1.00 minimum, capped by book depth and `EXEC_MIN_NOTIONAL_BUMP_MAX_LEG_COST_CENTS=1500`. Balance gate/paper account still apply afterward. Helper: `min_contracts_for_poly_notional()`.
7. **dotenvy .env half-loading bug (CRITICAL find)**: unquoted spaces in a value (old `BLACKLIST_MARKETS=Miami at Chicago, ...`) abort parsing at that line and everything below silently falls back to code defaults; apostrophes in inline comments open quotes that can SILENTLY swallow all lines to the next apostrophe while still parsing "Ok". Fixed: value quoted, apostrophes removed, and main.rs now EXITS FATALLY on a .env parse error. Rule: quote values with spaces; never use apostrophes in .env comments.
8. New tests (5): writer no-interleave under 8 threads, writer heals truncated last line, run metadata injected, paper rejections never mutate cash/P&L, min-notional math. Suite was 63/63 green after these.
9. Killed an orphaned smoke-test bot instance (PID 34928). NOTE: file mtimes are local (UTC-7); bot log timestamps are UTC — don't confuse them when forensically comparing.

## Part 2 — Market expansion (IN PROGRESS — this is where work stopped)

### Research (complete, all verified against live APIs 2026-06-11)
- Bot covered 17 leagues, most dormant in June. Kalshi has 2,181 sports series (267 game-level); big live overlap with Polymarket.
- Tier 1 (team-based, fits existing `LeagueConfig`): **World Cup 2026** (started this week!), **WNBA**, **KBO**; MLB already configured & in season.
- Tier 2 (player/name-based, reuse the UFC matching path in discovery.rs): tennis `KXATPMATCH`/`KXWTAMATCH`, table tennis `KXITTFMENMATCH`/`KXITTFWOMENMATCH` (↔ Poly WTT; NOT `KXTTELITEGAME` — different circuit), cricket `KXT20MATCH` etc., esports `KXCS2GAME`/`KXLOLGAME`/`KXDOTA2GAME`/`KXVALORANTGAME`, boxing `KXBOXINGFIGHT`.
- Tier 3 (crypto, reuse BTC hot-swap): Kalshi 15M series exist for ETH/SOL/XRP/DOGE/ADA/BCH/BNB/HYPE/NEAR/TON/ZEC. ⚠️ Sampled Poly "Ethereum Up or Down" events were 5-MINUTE windows; window size must match Kalshi's 15m exactly — inspect how the working BTC pairing builds windows (`discovery.rs::current_btc_window`, `discover_btc_pair`; main.rs `run_btc_hot_swap`) and verify per coin before adding.

### Key discovery-engine facts (derived; see EXPANSION-PROGRESS.md for file:line)
- Pairing = deterministic Poly slug `{poly_prefix}-{team1}-{team2}-{YYYY-MM-DD}` built in `build_poly_slug` (discovery.rs ~1100) + Gamma lookup. Failed lookup = safe miss.
- `kalshi_team_cache.json` format: `{"forward": {"league:poly_code": "kalshi_code_lowercase"}}`. Lowercase fallback when unmapped. `requires_cache_match` leagues (now `cbb|ncaaf|wnba|kbo|fifwc`) skip events with uncached teams + use cache-aware re-splitting — the safe mode.
- US-style moneyline (one 2-outcome Poly market/game) needs the league in TWO lists: dedup keep-team1 (discovery.rs ~823) and `is_us_moneyline` (no slug suffix, ~1134). Soccer-style 3-way (WC) uses per-outcome suffixes; existing code maps Kalshi `-TIE` → Poly `-draw`.
- Verified patterns: `wnba-las-por-2026-06-11` (US-style) | `kbo-ssg-sam-2026-06-14` (US-style; Kalshi ticker embeds a 4-digit start time: `KXKBOGAME-26JUN140400SSGSAM`) | WC: Kalshi `KXWCGAME-26JUN11MEXRSA` markets `-MEX/-RSA/-TIE` ↔ Poly event `fifwc-mex-rsa-2026-06-11` markets `-mex/-rsa/-draw`.
- ⚠️ WRONG-PAIR DANGER (worst failure mode: bot trades the wrong market): Poly codes are not guessable — verified `fifwc-ger-kor` is Germany vs **Curaçao** (`kor`=Curaçao→Kalshi CUW) while `kr`=Korea Republic→Kalshi KOR. ALWAYS derive mappings empirically via `scripts/seed_team_mappings.py`.

### Changes already made for Tier 1 (compile-checked, NOT yet tested/verified)
1. `src/config.rs`: added LeagueConfigs `wnba` (prefix wnba), `kbo` (prefix kbo), `wc` (prefix `fifwc`) — all moneyline-only.
2. `src/discovery.rs`:
   - `parse_kalshi_event_ticker`: strips leading digits (embedded start time) from the teams part; rejects if <4 chars remain.
   - Doubleheader guard in `discover_series`: two same-date same-teams events in a series are BOTH dropped (one Poly slug can't disambiguate; KBO doubleheaders).
   - `requires_cache_match` += `wnba|kbo|fifwc`; moneyline dedup list += `wnba|kbo`; `is_us_moneyline` += `wnba|kbo`.
3. `kalshi_team_cache.json`: seeded +67 mappings (12 WNBA incl. `las→lv`,`nyl→ny`,`por→pdx`,`gsv→gs`; 10 KBO incl. `kt→ktw`,`nc→ncd`; 45 WC incl. `kor→cuw`,`kr→kor`,`che→sui`,`alg→dza`,`hrv→cro`,`nld→ned`,`prt→por`,`ury→uru`,`hai→hti`,`cdr→cod`,`cvi→cpv`,`irn→iri`). Derivation: 0 conflicts, 60/72 WC events matched (rest likely name-mismatch or missing Poly event — fine, safe misses).
4. `scripts/seed_team_mappings.py`: the (idempotent) derivation script — re-run as WC knockouts pair up / new teams appear. Gamma 403s default python UA; script sends `User-Agent: curl/8.4.0`.

### Stopped exactly here
Team cache seeding finished and verified (0 conflicts). The immediate next steps were NOT yet done:
1. `cargo test --release` after the discovery.rs edits (only `cargo check` was run) — add unit tests: KBO time-strip parse (`KXKBOGAME-26JUN140400SSGSAM` → date 26JUN14, teams SSG/SAM), doubleheader guard, and ideally a WC slug build (`fifwc` + `-TIE`→`-draw` suffix path).
2. Discovery verification run (DO THIS BEFORE TRUSTING ANYTHING): `ENABLED_LEAGUES=wnba,kbo,wc` + `FORCE_DISCOVERY=1`, shadow mode on; confirm `✅ MATCHED` log lines; SPOT-CHECK pairs (Kalshi ticker teams == Poly slug teams, YES/NO orientation for the kept team1 market). `DISCOVERY_DAYS_AHEAD=2` limits to ~June 11–13 games: expect ~6 WNBA, a few KBO, several WC.
3. Overnight shadow run during live games; judge via `paper_trade_accepted` rows per league.
4. Tier 2: research Poly slug patterns for tennis/TT/cricket/esports/boxing (use seed script's `derive()` with the right tag/prefix), reuse UFC name path (`ufc_codes`, `allow_suffix_flip` in discovery.rs).
5. Tier 3: verify Poly 15m windows per coin; if matched, generalize main.rs `btc_router`/`run_btc_hot_swap` (currently single-market) to multiple coins.
6. **GIT: NOTHING IS COMMITTED — months of work (March WIP + June 10 fixes + June 11 hardening + this expansion) sits uncommitted.** Recommend 3 commits: (a) March WIP execution fixes, (b) June-10/11 shadow-paper hardening + dotenvy fix, (c) market expansion. User has approved committing at green checkpoints.
7. Open from before: Polymarket allowance auto-approval not implemented; secrets rotation recommended; EC2 instance down (user-confirmed, ignore).

### Gotchas for the next agent
- Never put apostrophes in `.env` comments; quote values with spaces (dotenvy silently swallows config otherwise — main.rs only catches the unterminated case).
- Only ONE bot instance can run in shadow mode (boot-time flock); kill strays (`ps aux | grep prediction-market`) before runs.
- Discovery takes ~40–100s before the engine constructs; don't judge a smoke run in 10s.
- `EXEC_MIN_KALSHI_DEPTH` default 5 — the #1 reject reason historically; thin new leagues (KBO, WNBA) will mostly feed `kalshi_min_depth` rejects. That's data, not a bug.
- Do not assume the strategy is profitable; zero accepted paper trades so far. The hardened shadow pipeline is the judge.
