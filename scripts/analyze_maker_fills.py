#!/usr/bin/env python3
"""
Maker-fill measurement (shadow / no money).

Question: in the 15-minute crypto markets, if we had RESTED a maker limit order
at the arb price instead of TAKING (FOK/IOC, which mostly miss), would a
counterparty have hit it before the window closed — and at what realized edge?

A resting maker BUY at price P fills only when a taker SELLS into it: a trade
prints at price <= P on that outcome. (First-cut proxy: ignores queue priority,
so this is an UPPER BOUND on maker fill rate.) We measure this against public
trade prints from Kalshi (/markets/trades) and Polymarket (data-api /trades).

For each detected crypto arb in a shadow run we evaluate BOTH legs as the
maker leg:
  - Poly hedge leg: rest BUY at the hedge limit on the hedge outcome.
  - Kalshi first leg: rest the Kalshi order at its limit instead of IOC.

Usage:
    python3 scripts/analyze_maker_fills.py shadow_trades_hardened.jsonl [run_id_substr]

Read-only. No orders. No secrets (both trade endpoints are public).
"""
from __future__ import annotations

import json
import re
import sys
import time
import urllib.parse
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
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
    # fallback: assume EDT (-4); fine for summer dates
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
        # MARKET ticker = event ticker + "-" + end-minute (e.g. ...1645-45). The
        # bare event ticker returns no trades.
        "kalshi_ticker": f"{COIN_SERIES[league]}-{label}-{label[-2:]}",
        "poly_slug": f"{league}-updown-15m-{int(start.timestamp())}",
    }


# ---- trade-print fetchers (public) ----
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
    return out


def poly_condition(slug: str) -> str | None:
    try:
        d = get_json("https://gamma-api.polymarket.com/events?" + urllib.parse.urlencode({"slug": slug}))
    except Exception:
        return None
    if not isinstance(d, list) or not d:
        return None
    mkts = d[0].get("markets") or []
    if mkts and isinstance(mkts[0], dict):
        return mkts[0].get("conditionId")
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
    return out


def to_cents(v) -> int | None:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return int(round(f * 100)) if f <= 1.0 else int(round(f))


# ---- maker-fill test: return SECONDS from detection to first qualifying print
#      (i.e. how soon a resting maker BUY at `limit` would have been hit), or None ----
def kalshi_fill_secs(trades, outcome, limit_cents, detect_ms, end_ms):
    best = None
    for t in trades:
        try:
            ts = int(datetime.fromisoformat(t["created_time"].replace("Z", "+00:00")).timestamp() * 1000)
        except Exception:
            continue
        if ts < detect_ms or ts > end_ms:
            continue
        price = to_cents(t.get(f"{outcome}_price_dollars"))
        if price is None or price > limit_cents:
            continue
        secs = (ts - detect_ms) / 1000.0
        if best is None or secs < best:
            best = secs
    return best


def poly_fill_secs(trades, outcome, limit_cents, detect_ms, end_ms):
    best = None
    for t in trades:
        ts = t.get("timestamp")
        try:
            ts = int(float(ts) * 1000) if float(ts) < 1e12 else int(float(ts))
        except (TypeError, ValueError):
            continue
        if ts < detect_ms or ts > end_ms:
            continue
        price = to_cents(t.get("price"))
        if price is None:
            continue
        o = str(t.get("outcome") or "").lower()
        eff = price if o == outcome else (100 - price if o in ("up", "down", "yes", "no") else price)
        if eff > limit_cents:
            continue
        secs = (ts - detect_ms) / 1000.0
        if best is None or secs < best:
            best = secs
    return best


def main() -> int:
    if len(sys.argv) < 2:
        print("usage: analyze_maker_fills.py <shadow_trades.jsonl> [run_id_substr]", file=sys.stderr)
        return 2
    path = Path(sys.argv[1])
    run_filter = sys.argv[2] if len(sys.argv) > 2 else None

    # collect one detection per (window, arb_type) — the first sighting
    seen: dict[tuple, dict] = {}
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
            key = (w["kalshi_ticker"], row.get("arb_type"))
            if key in seen:
                continue
            # hedge outcome + limit (Poly side) from the row / first sample
            samples = row.get("samples") or []
            s0 = samples[0] if samples else {}
            row["_w"] = w
            row["_poly_outcome"] = str(s0.get("poly_outcome") or "").lower()
            row["_hedge_limit"] = row.get("hedge_limit_cents")
            seen[key] = row

    arbs = list(seen.values())
    print(f"crypto arbs analyzed: {len(arbs)} (one per window+type)")
    if not arbs:
        return 0

    cond_cache: dict[str, str | None] = {}
    ktrade_cache: dict[str, list] = {}
    ptrade_cache: dict[str, list] = {}

    # per leg: count fills within 30s / 60s / anytime-in-window of detection
    def newstat():
        return {"n": 0, "le30": 0, "le60": 0, "anytime": 0, "secs": []}
    poly = defaultdict(newstat)
    kal = defaultdict(newstat)

    for a in arbs:
        w = a["_w"]; lg = w["league"]; detect = int(a.get("detected_at_ms") or w["start_ms"])

        # Poly hedge leg as maker (rest BUY at hedge limit on hedge outcome)
        outcome = a["_poly_outcome"] or "no"
        limit = a["_hedge_limit"]
        poly[lg]["n"] += 1
        if limit:
            cid = cond_cache.setdefault(w["poly_slug"], poly_condition(w["poly_slug"]))
            if cid:
                pt = ptrade_cache.setdefault(cid, poly_trades(cid))
                s = poly_fill_secs(pt, outcome, int(limit), detect, w["end_ms"])
                if s is not None:
                    poly[lg]["anytime"] += 1
                    poly[lg]["secs"].append(s)
                    if s <= 30:
                        poly[lg]["le30"] += 1
                    if s <= 60:
                        poly[lg]["le60"] += 1

        # Kalshi first leg as maker (rest BUY at the confirmed Kalshi bid)
        kside = "yes" if a.get("arb_type") == "KalshiYesPolyNo" else "no"
        klimit = a.get("hedge_score_at_confirm")
        klimit = abs(int(klimit)) if klimit is not None else None
        kal[lg]["n"] += 1
        if klimit:
            kt = ktrade_cache.setdefault(w["kalshi_ticker"], kalshi_trades(w["kalshi_ticker"]))
            s = kalshi_fill_secs(kt, kside, klimit, detect, w["end_ms"])
            if s is not None:
                kal[lg]["anytime"] += 1
                kal[lg]["secs"].append(s)
                if s <= 30:
                    kal[lg]["le30"] += 1
                if s <= 60:
                    kal[lg]["le60"] += 1

    def med(xs):
        return f"{sorted(xs)[len(xs)//2]:.0f}s" if xs else "-"

    def row(label, s):
        n = max(s["n"], 1)
        p30 = f"{100 * s['le30'] // n}%"
        p60 = f"{100 * s['le60'] // n}%"
        pany = f"{100 * s['anytime'] // n}%"
        print(f"{label:<6} {s['n']:>5} {p30:>8} {p60:>8} {pany:>9} {med(s['secs']):>8}")

    def report(title, stat):
        print(f"\n=== {title} maker-leg fill (rest at arb price; time from detection) ===")
        print(f"{'coin':<6} {'arbs':>5} {'<=30s':>8} {'<=60s':>8} {'anytime':>9} {'median':>8}")
        print("-" * 48)
        T = newstat()
        for lg in sorted(stat):
            s = stat[lg]
            for k in ("n", "le30", "le60", "anytime"):
                T[k] += s[k]
            T["secs"] += s["secs"]
            row(lg, s)
        print("-" * 48)
        row("TOTAL", T)

    report("POLY hedge", poly)
    report("KALSHI first", kal)
    print()
    print("KEY: <=30s/<=60s = a counterparty traded through our resting price within")
    print("that many seconds of detection (a PROMPT, useful maker fill). 'anytime' =")
    print("ever filled before window close (incl. late settlement prints = useless).")
    print("Upper bound: ignores queue priority. If <=30s is low but anytime is high,")
    print("fills cluster at settlement and the maker leg does NOT capture the edge.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
