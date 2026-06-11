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

## Currently working on
Tier 1 implementation — steps 1–3 DONE (2026-06-11, compile-checked, NOT verified):
1. ✅ config.rs: wnba/kbo (US-style moneyline) + wc (poly_prefix fifwc, soccer-style) LeagueConfigs added
2. ✅ discovery.rs: parser strips embedded 4-digit time; doubleheader dup-guard; wnba/kbo in both US-moneyline lists; wnba/kbo/fifwc in requires_cache_match
3. ✅ kalshi_team_cache.json seeded +67 mappings via scripts/seed_team_mappings.py (0 conflicts; note fifwc kor→cuw / kr→kor trap)
4. ⬜ NEXT: cargo test (suite not run since discovery.rs edits) + new parser tests; FORCE_DISCOVERY shadow verification (ENABLED_LEAGUES=wnba,kbo,wc), spot-check pair correctness; commit

**Session stopped here 2026-06-11 — full handoff in CODEX-HANDOFF-2026-06-11.md**

## Still to do / open questions
- Git: months of work UNCOMMITTED (March WIP + June 10 fixes + June 11 hardening). Commit at checkpoints.
- Polymarket slug patterns per new league unverified (need actual game-event slugs: wc/wnba/kbo prefixes).
- Soccer draw handling: World Cup group games can draw — confirm existing Euro-soccer 3-way handling applies to KXWCGAME.
- Liquidity reality check: expect thin books (kalshi_min_depth rejects) on KBO/TT — measure via shadow before judging.
- Tier 2 name-matching needs careful verification (transliterated names differ across venues).
