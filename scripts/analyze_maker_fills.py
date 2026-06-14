#!/usr/bin/env python3
"""
JOINT maker-arb viability test (shadow / no money).

For each detected crypto arb, simulate the full maker trade against public trade
prints and answer: does it COMPLETE PROFITABLY?

Two configs per arb:
  - maker_poly:   rest the Poly leg; when a counterparty prints through it, take
                  the Kalshi hedge.
  - maker_kalshi: rest the Kalshi leg; when hit, take the Poly hedge.

Key metric (captures the adverse-selection risk in fast markets):
    realized_edge = detection_edge - adverse_move
where adverse_move = how much the HEDGE leg's cost rose between detection and the
moment the maker leg filled. In fast markets the maker fills BECAUSE the price is
running, so the hedge has moved away -> adverse_move large -> realized_edge < 0.

Cost convention (unambiguous "cents to acquire the leg"):
  Kalshi cost = yes_price          if arb_type == KalshiYesPolyNo (we buy Kalshi YES)
              = 100 - yes_price     if arb_type == PolyYesKalshiNo  (we buy Kalshi NO)
  Poly cost   = price on poly_outcome

Maker fill = a print on the maker leg at a cost <= our rest cost (a counterparty
crossing our resting order). Upper bound: ignores queue priority.

Usage:
    python3 scripts/analyze_maker_fills.py shadow_trades_hardened.jsonl [run_id_substr]

Requires rows with maker_kalshi_exec_cents / maker_poly_exec_cents (logged after
the both-leg logging change). Read-only, public endpoints, no secrets.
"""
from __future__ import annotations

import json
import re
import sys
import time
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import median
from typing import Any

try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None

CRYPTO = {"btc", "eth", "sol", "xrp", "doge"}
COIN_SERIES = {"btc": "KXBTC15M", "eth": "KXETH15M", "sol": "KXSOL15M",
               "xrp": "KXXRP15M", "doge": "KXDOGE15M"}
UA = "curl/8.4.0"
RATE = 0.20
HEDGE_WIN_S = 10          # seconds after maker fill to find a hedge print
_last = [0.0]
MONTHS = {"JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
          "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12}


def get_json(url: str) -> Any:
    wait = RATE - (time.monotonic() - _last[0])
    if wait > 0:
        time.sleep(wait)
    req = urllib.request.Request(url, headers={"User-Agent": UA, "accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            body = r.read().decode("utf-8", "replace")
    finally:
        _last[0] = time.monotonic()
    return json.loads(body)


def end_label_to_utc(label: str) -> datetime:
    yr = 2000 + int(label[0:2]); mo = MONTHS[label[2:5]]; day = int(label[5:7])
    hh = int(label[7:9]); mm = int(label[9:11])
    if ZoneInfo is not None:
        return datetime(yr, mo, day, hh, mm, tzinfo=ZoneInfo("America/New_York")).astimezone(timezone.utc)
    return datetime(yr, mo, day, hh, mm, tzinfo=timezone.utc) + timedelta(hours=4)


def window_for(row: dict) -> dict | None:
    league = str(row.get("league") or "").lower()
    if league not in CRYPTO:
        return None
    m = re.search(r"\(ends\s+([0-9]{2}[A-Z]{3}[0-9]{6})\)", str(row.get("market") or ""))
    if not m:
        return None
    label = m.group(1)
    end = end_label_to_utc(label)
    start = end - timedelta(minutes=15)
    return {
        "league": league,
        "end_ms": int(end.timestamp() * 1000),
        "start_ms": int(start.timestamp() * 1000),
        "kalshi_ticker": f"{COIN_SERIES[league]}-{label}-{label[-2:]}",
        "poly_slug": f"{league}-updown-15m-{int(start.timestamp())}",
    }


def kalshi_trades(ticker: str) -> list[dict]:
    out, cursor = [], None
    for _ in range(6):
        q = {"ticker": ticker, "limit": 1000}
        if cursor:
            q["cursor"] = cursor
        try:
            d = get_json("https://api.elections.kalshi.com/trade-api/v2/markets/trades?" + urllib.parse.urlencode(q))
        except Exception:
            break
        out.extend(d.get("trades", []))
        cursor = d.get("cursor")
        if not cursor:
            break
    # normalize: (ts_ms, yes_cents)
    norm = []
    for t in out:
        try:
            ts = int(datetime.fromisoformat(t["created_time"].replace("Z", "+00:00")).timestamp() * 1000)
            yc = int(round(float(t["yes_price_dollars"]) * 100))
        except Exception:
            continue
        norm.append((ts, yc))
    return norm


def poly_condition(slug: str) -> str | None:
    try:
        d = get_json("https://gamma-api.polymarket.com/events?" + urllib.parse.urlencode({"slug": slug}))
    except Exception:
        return None
    if isinstance(d, list) and d:
        mk = d[0].get("markets") or []
        if mk and isinstance(mk[0], dict):
            return mk[0].get("conditionId")
    return None


def poly_trades(condition_id: str) -> list[dict]:
    out = []
    for off in range(0, 2000, 500):
        try:
            d = get_json("https://data-api.polymarket.com/trades?" + urllib.parse.urlencode(
                {"market": condition_id, "limit": 500, "offset": off}))
        except Exception:
            break
        if not isinstance(d, list) or not d:
            break
        out.extend(d)
        if len(d) < 500:
            break
    # normalize to (ts_ms, outcome_lower, price_cents)
    norm = []
    for t in out:
        ts = t.get("timestamp")
        try:
            ts = int(float(ts) * 1000) if float(ts) < 1e12 else int(float(ts))
            pc = int(round(float(t["price"]) * 100))
        except (TypeError, ValueError, KeyError):
            continue
        norm.append((ts, str(t.get("outcome") or "").lower(), pc))
    return norm


def poly_cost_series(ptrades, outcome):
    """(ts, cost_to_buy_outcome) for each Poly print."""
    out = []
    for ts, o, pc in ptrades:
        if o == outcome:
            out.append((ts, pc))
        elif o in ("up", "down", "yes", "no"):
            out.append((ts, 100 - pc))  # complement
    return out


def kalshi_cost_series(ktrades, arb_type):
    """(ts, cost_to_acquire_kalshi_leg)."""
    out = []
    for ts, yc in ktrades:
        cost = yc if arb_type == "KalshiYesPolyNo" else (100 - yc)
        out.append((ts, cost))
    return out


def first_fill(series, rest_cost, t0, t_end):
    """First (ts) where a print cost <= rest_cost in [t0, t_end]."""
    best = None
    for ts, cost in series:
        if ts < t0 or ts > t_end:
            continue
        if cost <= rest_cost and (best is None or ts < best):
            best = ts
    return best


def hedge_cost_near(series, t_fill, win_ms):
    """Cheapest hedge cost printed in [t_fill, t_fill+win] (best takeable hedge)."""
    best = None
    for ts, cost in series:
        if t_fill <= ts <= t_fill + win_ms:
            if best is None or cost < best:
                best = cost
    return best


def main() -> int:
    if len(sys.argv) < 2:
        print("usage: analyze_maker_fills.py <shadow_trades.jsonl> [run_id_substr]", file=sys.stderr)
        return 2
    path = Path(sys.argv[1])
    run_filter = sys.argv[2] if len(sys.argv) > 2 else None

    seen: dict[tuple, dict] = {}
    skipped_no_fields = 0
    with path.open(encoding="utf-8", errors="replace") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if run_filter and run_filter not in str(row.get("run_id", "")):
                continue
            w = window_for(row)
            if not w:
                continue
            if row.get("maker_kalshi_exec_cents") is None or row.get("maker_poly_exec_cents") is None:
                skipped_no_fields += 1
                continue
            key = (w["kalshi_ticker"], row.get("arb_type"))
            if key in seen:
                continue
            row["_w"] = w
            seen[key] = row

    arbs = list(seen.values())
    print(f"crypto arbs analyzed: {len(arbs)}  (skipped {skipped_no_fields} pre-both-leg-logging rows)")
    if not arbs:
        print("No rows with both-leg prices. Re-run shadow with the both-leg logging build.")
        return 0

    cond_cache: dict[str, str | None] = {}
    ktrade_cache: dict[str, list] = {}
    ptrade_cache: dict[str, list] = {}

    # stats per (config, league)
    def newstat():
        return {"n": 0, "maker_fill": 0, "completed": 0, "profitable": 0,
                "adverse": [], "edges": []}
    stats = defaultdict(newstat)

    for a in arbs:
        w = a["_w"]; lg = w["league"]
        arb_type = a.get("arb_type")
        detect = int(a.get("detected_at_ms") or w["start_ms"])
        edge = int(a.get("est_profit_cents") or 0)
        k_exec = int(a["maker_kalshi_exec_cents"])
        p_exec = int(a["maker_poly_exec_cents"])
        p_out = str(a.get("maker_poly_outcome") or "no").lower()

        cid = cond_cache.setdefault(w["poly_slug"], poly_condition(w["poly_slug"]))
        pt = ptrade_cache.setdefault(cid, poly_trades(cid)) if cid else []
        kt = ktrade_cache.setdefault(w["kalshi_ticker"], kalshi_trades(w["kalshi_ticker"]))
        pcost = poly_cost_series(pt, p_out)
        kcost = kalshi_cost_series(kt, arb_type)

        # config maker_poly: rest Poly at p_exec; hedge = take Kalshi
        for cfg, maker_series, maker_cost, hedge_series, hedge_exec in (
            ("maker_poly", pcost, p_exec, kcost, k_exec),
            ("maker_kalshi", kcost, k_exec, pcost, p_exec),
        ):
            st = stats[(cfg, lg)]
            st["n"] += 1
            t_fill = first_fill(maker_series, maker_cost, detect, w["end_ms"])
            if t_fill is None:
                continue
            st["maker_fill"] += 1
            hc = hedge_cost_near(hedge_series, t_fill, HEDGE_WIN_S * 1000)
            if hc is None:
                continue  # maker filled but no hedge print to take -> naked
            st["completed"] += 1
            adverse = hc - hedge_exec
            realized = edge - adverse
            st["adverse"].append(adverse)
            st["edges"].append(realized)
            if realized > 0:
                st["profitable"] += 1

    def pct(a, b):
        return f"{(100*a//b) if b else 0}%"

    for cfg in ("maker_poly", "maker_kalshi"):
        print(f"\n=== {cfg} (rest {cfg.split('_')[1]}, hedge other) — JOINT viability ===")
        print(f"{'coin':<6} {'arbs':>5} {'maker_fill':>10} {'completed':>10} {'profitable':>11} {'med_adv':>8} {'med_edge':>9}")
        print("-" * 64)
        agg = {"n": 0, "maker_fill": 0, "completed": 0, "profitable": 0, "adverse": [], "edges": []}
        for lg in sorted(CRYPTO):
            st = stats.get((cfg, lg))
            if not st or st["n"] == 0:
                continue
            for k in ("n", "maker_fill", "completed", "profitable"):
                agg[k] += st[k]
            agg["adverse"] += st["adverse"]; agg["edges"] += st["edges"]
            ma = f"{median(st['adverse']):.0f}c" if st["adverse"] else "-"
            me = f"{median(st['edges']):+.0f}c" if st["edges"] else "-"
            print(f"{lg:<6} {st['n']:>5} {pct(st['maker_fill'],st['n']):>10} {pct(st['completed'],st['n']):>10} {pct(st['profitable'],st['n']):>11} {ma:>8} {me:>9}")
        print("-" * 64)
        ma = f"{median(agg['adverse']):.0f}c" if agg["adverse"] else "-"
        me = f"{median(agg['edges']):+.0f}c" if agg["edges"] else "-"
        print(f"{'ALL':<6} {agg['n']:>5} {pct(agg['maker_fill'],agg['n']):>10} {pct(agg['completed'],agg['n']):>10} {pct(agg['profitable'],agg['n']):>11} {ma:>8} {me:>9}")

    print()
    print("maker_fill = resting order hit. completed = maker filled AND a hedge print")
    print("was takeable within %ds. profitable = realized_edge>0 (detect_edge minus how" % HEDGE_WIN_S)
    print("much the hedge moved against us by fill = ADVERSE SELECTION). med_adv = median")
    print("adverse move (high = fast-market pickoff). med_edge = median realized edge.")
    print("Upper bound: ignores queue priority. profitable% is the viability number.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
