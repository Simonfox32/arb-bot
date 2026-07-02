#!/usr/bin/env python3
"""
Sensitivity pass on the joint maker-arb viability results (shadow / no money).

Same detection data and print-replay as analyze_maker_fills.py, but:
  - fetched prints are CACHED TO DISK (append-only jsonl) so re-analysis is free
  - persistent HTTPS connections (no per-call TLS handshake)
  - scores 4 scenarios per config instead of 1:
      S0 base    : fill if a print trades AT our rest price; hedge = cheapest
                   print within 10s  (replicates analyze_maker_fills.py)
      S1 real    : fill AT price; hedge = FIRST print after fill (you hedge
                   immediately at the next available print, not the best one)
      S2 queue   : fill only if a print trades THROUGH our price (>=1c better —
                   proxy for being behind the queue at our level); hedge = first
      S3 pessim  : fill THROUGH; hedge = WORST print within 10s
  - reports per-arb EV in cents/contract, charging every naked fill (maker
    filled, no hedge print within 10s) the configured unwind cost.

EV per arb = [ sum(realized_edge over completed) - UNWIND * naked ] / n_arbs
where realized_edge = est_profit_cents - (hedge_print_cost - hedge_exec_at_detect).

Usage:
    python3 scripts/maker_sensitivity.py <shadow_trades.jsonl> [--limit N]

Read-only, public endpoints, no secrets.
"""
from __future__ import annotations

import http.client
import json
import re
import sys
import time
import urllib.parse
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import mean, median

try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None

CRYPTO = {"btc", "eth", "sol", "xrp", "doge"}
COIN_SERIES = {"btc": "KXBTC15M", "eth": "KXETH15M", "sol": "KXSOL15M",
               "xrp": "KXXRP15M", "doge": "KXDOGE15M"}
MONTHS = {"JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
          "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12}
HEDGE_WIN_MS = 10_000
UNWIND_CENTS = 8          # matches EXEC_SHADOW_UNWIND_LOSS_CENTS default
RATE = 0.10               # min seconds between calls per host
CACHE_PATH = Path("maker_prints_cache.jsonl")

SCENARIOS = [
    # (name, fill_mode, hedge_mode)
    ("S0 base (at/cheapest)", "at", "cheapest"),
    ("S1 real (at/first)", "at", "first"),
    ("S2 queue (through/first)", "through", "first"),
    ("S3 pessim (through/worst)", "through", "worst"),
]


class Host:
    """One persistent HTTPS connection per host, rate-limited, retry-once."""

    def __init__(self, host: str):
        self.host = host
        self.conn: http.client.HTTPSConnection | None = None
        self.last = 0.0

    def get(self, path: str):
        wait = RATE - (time.monotonic() - self.last)
        if wait > 0:
            time.sleep(wait)
        last_err: Exception | None = None
        for attempt in (0, 1):
            try:
                if self.conn is None:
                    self.conn = http.client.HTTPSConnection(self.host, timeout=20)
                self.conn.request("GET", path, headers={
                    "User-Agent": "curl/8.4.0", "Accept": "application/json"})
                r = self.conn.getresponse()
                body = r.read()
                self.last = time.monotonic()
                if r.status >= 400:
                    raise RuntimeError(f"HTTP {r.status} {self.host}{path[:80]}")
                return json.loads(body)
            except Exception as e:
                last_err = e
                try:
                    if self.conn:
                        self.conn.close()
                except Exception:
                    pass
                self.conn = None
                self.last = time.monotonic()
        raise last_err  # type: ignore[misc]


KALSHI = Host("api.elections.kalshi.com")
GAMMA = Host("gamma-api.polymarket.com")
PDATA = Host("data-api.polymarket.com")


def end_label_to_utc(label: str) -> datetime:
    yr = 2000 + int(label[0:2]); mo = MONTHS[label[2:5]]; day = int(label[5:7])
    hh = int(label[7:9]); mm = int(label[9:11])
    if ZoneInfo is not None:
        return datetime(yr, mo, day, hh, mm,
                        tzinfo=ZoneInfo("America/New_York")).astimezone(timezone.utc)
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


# ---------------- disk-cached fetch layer ----------------

def load_cache() -> dict:
    cache = {"k": {}, "cond": {}, "p": {}}
    if not CACHE_PATH.exists():
        return cache
    with CACHE_PATH.open(encoding="utf-8", errors="replace") as fh:
        for line in fh:
            try:
                rec = json.loads(line)
                cache[rec["t"]][rec["key"]] = rec["v"]
            except Exception:
                continue  # truncated last line from a crash — safe to ignore
    return cache


def cache_append(t: str, key: str, v) -> None:
    with CACHE_PATH.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"t": t, "key": key, "v": v}, separators=(",", ":")) + "\n")


def kalshi_trades(cache: dict, ticker: str) -> list:
    if ticker in cache["k"]:
        return cache["k"][ticker]
    out, cursor = [], None
    for _ in range(6):
        q = {"ticker": ticker, "limit": 1000}
        if cursor:
            q["cursor"] = cursor
        try:
            d = KALSHI.get("/trade-api/v2/markets/trades?" + urllib.parse.urlencode(q))
        except Exception:
            break
        out.extend(d.get("trades", []))
        cursor = d.get("cursor")
        if not cursor:
            break
    norm = []
    for t in out:
        try:
            ts = int(datetime.fromisoformat(
                t["created_time"].replace("Z", "+00:00")).timestamp() * 1000)
            yc = int(round(float(t["yes_price_dollars"]) * 100))
        except Exception:
            continue
        norm.append((ts, yc))
    cache["k"][ticker] = norm
    cache_append("k", ticker, norm)
    return norm


def poly_condition(cache: dict, slug: str) -> str | None:
    if slug in cache["cond"]:
        return cache["cond"][slug]
    cid = None
    try:
        d = GAMMA.get("/events?" + urllib.parse.urlencode({"slug": slug}))
        if isinstance(d, list) and d:
            mk = d[0].get("markets") or []
            if mk and isinstance(mk[0], dict):
                cid = mk[0].get("conditionId")
    except Exception:
        pass
    cache["cond"][slug] = cid
    cache_append("cond", slug, cid)
    return cid


def poly_trades(cache: dict, cid: str) -> list:
    if cid in cache["p"]:
        return cache["p"][cid]
    out = []
    for off in range(0, 2000, 500):
        try:
            d = PDATA.get("/trades?" + urllib.parse.urlencode(
                {"market": cid, "limit": 500, "offset": off}))
        except Exception:
            break
        if not isinstance(d, list) or not d:
            break
        out.extend(d)
        if len(d) < 500:
            break
    norm = []
    for t in out:
        ts = t.get("timestamp")
        try:
            ts = int(float(ts) * 1000) if float(ts) < 1e12 else int(float(ts))
            pc = int(round(float(t["price"]) * 100))
        except (TypeError, ValueError, KeyError):
            continue
        norm.append((ts, str(t.get("outcome") or "").lower(), pc))
    cache["p"][cid] = norm
    cache_append("p", cid, norm)
    return norm


# ---------------- scoring ----------------

def poly_cost_series(ptrades, outcome):
    out = []
    for ts, o, pc in ptrades:
        if o == outcome:
            out.append((ts, pc))
        elif o in ("up", "down", "yes", "no"):
            out.append((ts, 100 - pc))
    return out


def kalshi_cost_series(ktrades, arb_type):
    return [(ts, yc if arb_type == "KalshiYesPolyNo" else 100 - yc)
            for ts, yc in ktrades]


def first_fill(series, rest_cost, t0, t_end, mode):
    thresh = rest_cost if mode == "at" else rest_cost - 1
    best = None
    for ts, cost in series:
        if t0 <= ts <= t_end and cost <= thresh and (best is None or ts < best):
            best = ts
    return best


def hedge_cost(series, t_fill, mode):
    window = [(ts, c) for ts, c in series if t_fill <= ts <= t_fill + HEDGE_WIN_MS]
    if not window:
        return None
    if mode == "cheapest":
        return min(c for _, c in window)
    if mode == "worst":
        return max(c for _, c in window)
    return min(window)[1]  # "first": earliest ts wins the tuple min


def main() -> int:
    if len(sys.argv) < 2:
        print("usage: maker_sensitivity.py <shadow_trades.jsonl> [--limit N]", file=sys.stderr)
        return 2
    path = Path(sys.argv[1])
    limit = None
    if "--limit" in sys.argv:
        limit = int(sys.argv[sys.argv.index("--limit") + 1])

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
            w = window_for(row)
            if not w:
                continue
            if row.get("maker_kalshi_exec_cents") is None or row.get("maker_poly_exec_cents") is None:
                continue
            key = (w["kalshi_ticker"], row.get("arb_type"))
            if key in seen:
                continue
            row["_w"] = w
            seen[key] = row

    arbs = list(seen.values())
    if limit:
        arbs = arbs[:limit]
    print(f"arbs: {len(arbs)}  (cache: {CACHE_PATH})", flush=True)

    cache = load_cache()
    print(f"cache preloaded: {len(cache['k'])} kalshi, {len(cache['cond'])} cond, "
          f"{len(cache['p'])} poly", flush=True)

    # stats[(config, scenario, league)]
    def newstat():
        return {"n": 0, "fill": 0, "completed": 0, "profitable": 0, "naked": 0,
                "realized": []}
    stats = defaultdict(newstat)

    t_start = time.monotonic()
    for i, a in enumerate(arbs):
        if i and i % 200 == 0:
            el = time.monotonic() - t_start
            print(f"  ... {i}/{len(arbs)} ({el:.0f}s elapsed)", flush=True)
        w = a["_w"]; lg = w["league"]
        arb_type = a.get("arb_type")
        detect = int(a.get("detected_at_ms") or w["start_ms"])
        edge = int(a.get("est_profit_cents") or 0)
        k_exec = int(a["maker_kalshi_exec_cents"])
        p_exec = int(a["maker_poly_exec_cents"])
        p_out = str(a.get("maker_poly_outcome") or "no").lower()

        cid = poly_condition(cache, w["poly_slug"])
        pt = poly_trades(cache, cid) if cid else []
        kt = kalshi_trades(cache, w["kalshi_ticker"])
        pcost = poly_cost_series(pt, p_out)
        kcost = kalshi_cost_series(kt, arb_type)

        for cfg, maker_series, maker_cost, hedge_series, hedge_exec in (
            ("maker_poly", pcost, p_exec, kcost, k_exec),
            ("maker_kalshi", kcost, k_exec, pcost, p_exec),
        ):
            for sname, fmode, hmode in SCENARIOS:
                st = stats[(cfg, sname, lg)]
                st["n"] += 1
                t_fill = first_fill(maker_series, maker_cost, detect, w["end_ms"], fmode)
                if t_fill is None:
                    continue
                st["fill"] += 1
                hc = hedge_cost(hedge_series, t_fill, hmode)
                if hc is None:
                    st["naked"] += 1
                    continue
                st["completed"] += 1
                realized = edge - (hc - hedge_exec)
                st["realized"].append(realized)
                if realized > 0:
                    st["profitable"] += 1

    def pct(a, b):
        return f"{(100 * a // b) if b else 0}%"

    for cfg in ("maker_kalshi", "maker_poly"):
        print(f"\n################ {cfg} ################")
        for sname, _, _ in SCENARIOS:
            print(f"\n--- {sname} ---")
            print(f"{'coin':<6} {'arbs':>5} {'fill':>6} {'compl':>6} {'naked':>6} "
                  f"{'prof':>5} {'med_edge':>8} {'mean_edge':>9} {'EV/arb':>7}")
            agg = newstat()
            for lg in sorted(CRYPTO):
                st = stats.get((cfg, sname, lg))
                if not st or st["n"] == 0:
                    continue
                for k in ("n", "fill", "completed", "profitable", "naked"):
                    agg[k] += st[k]
                agg["realized"] += st["realized"]
                ev = (sum(st["realized"]) - UNWIND_CENTS * st["naked"]) / st["n"]
                me = f"{median(st['realized']):+.0f}c" if st["realized"] else "-"
                mn = f"{mean(st['realized']):+.1f}c" if st["realized"] else "-"
                print(f"{lg:<6} {st['n']:>5} {pct(st['fill'], st['n']):>6} "
                      f"{pct(st['completed'], st['n']):>6} {pct(st['naked'], st['n']):>6} "
                      f"{pct(st['profitable'], st['n']):>5} {me:>8} {mn:>9} {ev:>+6.1f}c")
            if agg["n"]:
                ev = (sum(agg["realized"]) - UNWIND_CENTS * agg["naked"]) / agg["n"]
                me = f"{median(agg['realized']):+.0f}c" if agg["realized"] else "-"
                mn = f"{mean(agg['realized']):+.1f}c" if agg["realized"] else "-"
                print(f"{'ALL':<6} {agg['n']:>5} {pct(agg['fill'], agg['n']):>6} "
                      f"{pct(agg['completed'], agg['n']):>6} {pct(agg['naked'], agg['n']):>6} "
                      f"{pct(agg['profitable'], agg['n']):>5} {me:>8} {mn:>9} {ev:>+6.1f}c")

    print(f"""
fill  = maker rest hit ('at': print <= rest; 'through': print < rest = queue proxy)
compl = filled AND a hedge print existed within {HEDGE_WIN_MS // 1000}s
naked = filled, NO hedge print within {HEDGE_WIN_MS // 1000}s -> charged {UNWIND_CENTS}c unwind in EV
prof  = realized_edge > 0, as % of ALL arbs (unfilled rests cost ~0, they just cancel)
EV/arb = (sum realized - {UNWIND_CENTS}c*naked) / all arbs, cents per contract:
         THE viability number. Positive EV means profitable even with <50% 'prof'.
hedge print used: S0 cheapest in window (optimistic) / S1,S2 first print after
fill (realistic immediate taker) / S3 worst print (pessimistic).""")
    return 0


if __name__ == "__main__":
    main()
