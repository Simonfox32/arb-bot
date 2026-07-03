#!/usr/bin/env python3
"""
Crypto shadow ROI audit — does the STRIKE-GATED strategy clear the Chainlink
Data Streams subscription cost ($150-500/mo)?

Why this script exists
----------------------
Crypto 15m arbs can lose BOTH legs when the two venues resolve against different
reference prices (Polymarket = its own window-open price; Kalshi = a discrete
strike). The safe strategy only takes the payoff-dominant direction:

    PolyYesKalshiNo  is safe only if  poly_strike <= kalshi_strike
    KalshiYesPolyNo  is safe only if  kalshi_strike <= poly_strike

Buying the Chainlink feed is what lets us know poly_strike reliably and run that
gate live. Before paying, we want: would the SAFE subset alone net >= the
subscription cost?

The bot's shadow P&L only models HEDGE-FILL risk (can I get the second leg?),
NOT strike risk (do both legs actually pay off at settlement). A strike-mismatched
trade fills fine and is scored as a WIN by the shadow scorer, then double-loses at
resolution. So the raw shadow net is optimistic for exactly the risk the API
removes. This script re-scores using a FREE spot-price proxy for poly_strike.

    !! The free proxy is for ESTIMATION ONLY. Its error can be comparable to the
    !! strike divergence we are measuring (especially XRP/DOGE). It is NOT a
    !! live-safety substitute for the Chainlink resolution source. Results here
    !! are a decision aid for "is the paid feed worth buying", nothing more.

Two headline numbers
--------------------
  post-API net/month   = net P&L of only the strike-SAFE accepted trades
                         (what we would actually earn with the gate). THIS is
                         what must clear the subscription.
  current net/month    = net incl. modeled double-losses on the mismatched
                         trades we take TODAY (shows what the API is worth vs now).

Usage
-----
    python3 scripts/crypto_shadow_roi_audit.py \
        --pnl    /home/ubuntu/logs/crypto_shadow_pnl.jsonl \
        --trades /home/ubuntu/logs/crypto_shadow_trades.jsonl \
        --subscription-low 150 --subscription-high 500

Read-only. Tolerates a live writer (skips truncated JSONL lines). Network is used
only to fetch the spot proxy; results are cached to --proxy-cache so re-runs are
instant. Pass --offline to skip the network and get the funnel without strikes.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from statistics import mean, median
from typing import Any, Iterable, Optional


CRYPTO = {"btc", "eth", "sol", "xrp", "doge"}
MS_PER_DAY = 86_400_000
AVG_DAYS_PER_MONTH = 30.4375
WINDOW_SECS = 900  # 15m crypto windows

BINANCE_SYMBOL = {
    "btc": "BTCUSDT", "eth": "ETHUSDT", "sol": "SOLUSDT",
    "xrp": "XRPUSDT", "doge": "DOGEUSDT",
}
COINBASE_SYMBOL = {
    "btc": "BTC-USD", "eth": "ETH-USD", "sol": "SOL-USD",
    "xrp": "XRP-USD", "doge": "DOGE-USD",
}

SLUG_START_RE = re.compile(r"-15m-(\d{9,13})\b")


# --------------------------------------------------------------------------- #
# parsing helpers
# --------------------------------------------------------------------------- #
def intish(value: Any, default: int = 0) -> int:
    try:
        if value is None or (isinstance(value, float) and math.isnan(value)):
            return default
        return int(round(float(value)))
    except (TypeError, ValueError):
        return default


def floatish(value: Any) -> Optional[float]:
    try:
        if value is None:
            return None
        out = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(out) or math.isinf(out):
        return None
    return out


def load_jsonl(path: Optional[Path]) -> tuple[list[dict[str, Any]], int]:
    if path is None or not path.exists():
        return [], 0
    rows: list[dict[str, Any]] = []
    bad = 0
    with path.open("r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                bad += 1
                continue
            if isinstance(row, dict):
                rows.append(row)
            else:
                bad += 1
    return rows, bad


def league_of(row: dict[str, Any]) -> str:
    return str(row.get("league") or "").lower()


def is_crypto(row: dict[str, Any]) -> bool:
    return league_of(row) in CRYPTO


def window_start_ms(row: dict[str, Any]) -> Optional[int]:
    """Poly window-open time = the resolution reference instant."""
    slug = str(row.get("poly_slug") or "")
    m = SLUG_START_RE.search(slug)
    if not m:
        return None
    raw = int(m.group(1))
    # slugs use unix seconds; tolerate ms just in case
    return raw if raw > 10_000_000_000 else raw * 1000


def ts_of(row: dict[str, Any]) -> int:
    return intish(row.get("ts_ms") or row.get("decision_ms") or row.get("detected_at_ms"), 0)


# --------------------------------------------------------------------------- #
# spot proxy (free) for poly_strike / settlement
# --------------------------------------------------------------------------- #
class ProxyFetcher:
    """Fetch window-open and window-close spot for a coin/window. Cached to disk.

    Returns (open, close). `open` proxies poly_strike; `close` proxies the
    settlement price used to detect an actual double-loss. Network failures are
    swallowed and reported as misses so the audit still runs.
    """

    def __init__(self, source: str, cache_path: Optional[Path], offline: bool):
        self.source = source
        self.cache_path = cache_path
        self.offline = offline
        self.cache: dict[str, dict[str, float]] = {}
        self.hits = 0
        self.fetched = 0
        self.misses = 0
        if cache_path and cache_path.exists():
            try:
                self.cache = json.loads(cache_path.read_text())
            except (json.JSONDecodeError, OSError):
                self.cache = {}

    def save(self) -> None:
        if self.cache_path is None:
            return
        try:
            self.cache_path.write_text(json.dumps(self.cache))
        except OSError:
            pass

    def get(self, coin: str, start_ms: int) -> Optional[tuple[float, float]]:
        if self.source == "none":
            return None
        key = f"{self.source}:{coin}:{start_ms}"
        cached = self.cache.get(key)
        if cached is not None:
            self.hits += 1
            o, c = cached.get("open"), cached.get("close")
            return (o, c) if o is not None and c is not None else None
        if self.offline:
            self.misses += 1
            return None
        result = self._fetch(coin, start_ms)
        if result is None:
            self.misses += 1
            return None
        self.fetched += 1
        self.cache[key] = {"open": result[0], "close": result[1]}
        return result

    def _fetch(self, coin: str, start_ms: int) -> Optional[tuple[float, float]]:
        end_ms = start_ms + WINDOW_SECS * 1000
        order = ["binance", "coinbase"] if self.source == "auto" else [self.source]
        for src in order:
            try:
                if src == "binance":
                    r = self._binance(coin, start_ms, end_ms)
                elif src == "coinbase":
                    r = self._coinbase(coin, start_ms, end_ms)
                else:
                    r = None
                if r is not None:
                    return r
            except (urllib.error.URLError, urllib.error.HTTPError, OSError,
                    ValueError, json.JSONDecodeError):
                continue
        return None

    @staticmethod
    def _http_json(url: str) -> Any:
        req = urllib.request.Request(url, headers={"User-Agent": "roi-audit/1.0"})
        with urllib.request.urlopen(req, timeout=12) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def _binance(self, coin: str, start_ms: int, end_ms: int) -> Optional[tuple[float, float]]:
        sym = BINANCE_SYMBOL.get(coin)
        if not sym:
            return None
        url = (f"https://api.binance.com/api/v3/klines?symbol={sym}"
               f"&interval=1m&startTime={start_ms}&endTime={end_ms}&limit=16")
        data = self._http_json(url)
        if not data:
            return None
        open_price = float(data[0][1])   # open of first minute in window
        close_price = float(data[-1][4])  # close of last minute in window
        return open_price, close_price

    def _coinbase(self, coin: str, start_ms: int, end_ms: int) -> Optional[tuple[float, float]]:
        sym = COINBASE_SYMBOL.get(coin)
        if not sym:
            return None
        start_s, end_s = start_ms // 1000, end_ms // 1000
        url = (f"https://api.exchange.coinbase.com/products/{sym}/candles"
               f"?granularity=60&start={start_s}&end={end_s}")
        data = self._http_json(url)
        if not data:
            return None
        # coinbase rows: [time, low, high, open, close, volume], newest first
        rows = sorted(data, key=lambda r: r[0])
        open_price = float(rows[0][3])
        close_price = float(rows[-1][4])
        return open_price, close_price


class PolyStrikeFetcher:
    """Scrape Polymarket's OWN window-open price (the exact resolution 'Price to
    Beat') from the public event page HTML. This is authoritative, not a proxy —
    it is the number Poly displays and resolves the up/down market against, so it
    removes the free-spot-proxy error entirely.

    The value lives escaped inside the Next.js flight payload as
      ...\\"crypto-prices\\",\\"price\\",\\"BTC\\",\\"<startIso>\\",\\"fifteen\\",\\"<endIso>\\"...
    with the matching \\"openPrice\\":<num> in a state blob just before that
    queryKey. Verified present for btc/eth/sol/xrp/doge and retained for
    already-resolved windows >=24h old (2026-07-03). Cached to disk so re-runs are
    free and old windows that later drop off the site stay available.
    """

    SYM = {"btc": "BTC", "eth": "ETH", "sol": "SOL", "xrp": "XRP", "doge": "DOGE"}

    def __init__(self, cache_path: Optional[Path], offline: bool, enabled: bool = True):
        self.enabled = enabled
        self.offline = offline
        self.cache_path = cache_path
        self.cache: dict[str, Optional[float]] = {}
        self.hits = 0
        self.fetched = 0
        self.misses = 0
        if cache_path and cache_path.exists():
            try:
                self.cache = json.loads(cache_path.read_text())
            except (json.JSONDecodeError, OSError):
                self.cache = {}

    def save(self) -> None:
        if self.cache_path is None:
            return
        try:
            self.cache_path.write_text(json.dumps(self.cache))
        except OSError:
            pass

    @staticmethod
    def _iso(start_ms: int) -> str:
        # UTC, seconds precision — matches the queryKey format on the page
        secs = start_ms // 1000
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(secs))

    def get(self, coin: str, start_ms: int) -> Optional[float]:
        if not self.enabled:
            return None
        sym = self.SYM.get(coin)
        if not sym:
            return None
        key = f"poly:{coin}:{start_ms}"
        if key in self.cache:
            self.hits += 1
            return self.cache[key]
        if self.offline:
            self.misses += 1
            return None
        val = self._scrape(coin, sym, start_ms)
        # cache misses too (None) so we don't refetch a dead/old page every run
        self.cache[key] = val
        if val is None:
            self.misses += 1
        else:
            self.fetched += 1
        return val

    def _scrape(self, coin: str, sym: str, start_ms: int) -> Optional[float]:
        slug = f"{coin}-updown-15m-{start_ms // 1000}"
        url = f"https://polymarket.com/event/{slug}?cb={int(time.time() * 1000)}"
        try:
            req = urllib.request.Request(
                url, headers={"User-Agent": "Mozilla/5.0", "Cache-Control": "no-cache"})
            with urllib.request.urlopen(req, timeout=15) as resp:
                if resp.status != 200:
                    return None
                html = resp.read().decode("utf-8", "replace")
        except (urllib.error.URLError, urllib.error.HTTPError, OSError):
            return None
        start_iso = self._iso(start_ms)
        end_iso = self._iso(start_ms + WINDOW_SECS * 1000)
        qk = (r'\"crypto-prices\",\"price\",\"%s\",\"%s\",\"fifteen\",\"%s\"'
              % (sym, start_iso, end_iso))
        qi = html.find(qk)
        if qi < 0:
            return None
        # the openPrice for this window sits in the state blob BEFORE its queryKey
        last = None
        for m in re.finditer(r'\\"openPrice\\":\s*([0-9.]+)', html[:qi]):
            last = m.group(1)
        if last is None:
            return None
        try:
            return float(last)
        except ValueError:
            return None


# --------------------------------------------------------------------------- #
# strike safety classification
# --------------------------------------------------------------------------- #
SAFE, UNSAFE, AMBIGUOUS, UNKNOWN = "safe", "unsafe", "ambiguous", "unknown"


def classify(arb_type: Optional[str], kalshi_strike: Optional[float],
             poly_strike: Optional[float], tol_bps: float) -> str:
    """Direction safety given a (proxy) poly_strike and the exact kalshi_strike.

    `ambiguous` = the two strikes are within tolerance, i.e. the free proxy
    cannot tell them apart. The live gate rejects these (can't confirm safe),
    so for the post-API strategy they are NOT taken.
    """
    if kalshi_strike is None or poly_strike is None or not arb_type:
        return UNKNOWN
    tol = abs(kalshi_strike) * tol_bps / 10_000.0
    diff = poly_strike - kalshi_strike
    if abs(diff) <= tol:
        return AMBIGUOUS
    if arb_type == "PolyYesKalshiNo":
        return SAFE if poly_strike < kalshi_strike else UNSAFE
    if arb_type == "KalshiYesPolyNo":
        return SAFE if kalshi_strike < poly_strike else UNSAFE
    return UNKNOWN


def is_double_loss(arb_type: str, kalshi_strike: float, poly_strike: float,
                   settle: float) -> bool:
    """Did BOTH legs lose at settlement? Only possible in the unsafe direction
    when the final price lands strictly inside the strike gap."""
    lo, hi = min(kalshi_strike, poly_strike), max(kalshi_strike, poly_strike)
    if not (lo < settle <= hi):
        return False
    if arb_type == "PolyYesKalshiNo":
        return poly_strike > kalshi_strike  # unsafe direction
    if arb_type == "KalshiYesPolyNo":
        return kalshi_strike > poly_strike
    return False


# --------------------------------------------------------------------------- #
# stats containers
# --------------------------------------------------------------------------- #
@dataclass
class CoinStats:
    trade_rows: int = 0
    accepted: int = 0
    accepted_contracts: int = 0
    paper_rejected: int = 0
    paper_rejected_balance: int = 0
    deduped: int = 0
    pretrade_rejected: int = 0
    contracts: int = 0
    shadow_pnl_cents: int = 0
    quoted_edges: list[float] = field(default_factory=list)
    reject_reasons: Counter[str] = field(default_factory=Counter)
    # strike-aware (accepted trades only)
    cls_counts: Counter[str] = field(default_factory=Counter)
    diff_bps: list[float] = field(default_factory=list)
    post_api_net_cents: int = 0        # net over SAFE accepted trades
    current_net_cents: int = 0         # net incl. modeled double-losses
    double_loss_trades: int = 0
    double_loss_cents: int = 0
    proxy_covered: int = 0             # accepted trades we could price (any source)
    poly_strike_exact: int = 0        # of those, priced by EXACT Poly openPrice


def build_arb_type_index(trade_rows: list[dict[str, Any]]) -> dict[str, list[tuple[int, str]]]:
    """poly_slug -> [(ts_ms, arb_type)], sorted. Used to recover arb_type for
    accepted P&L rows (which carry arb_type=null)."""
    idx: dict[str, list[tuple[int, str]]] = defaultdict(list)
    for row in trade_rows:
        slug = str(row.get("poly_slug") or "")
        at = row.get("arb_type")
        if slug and at:
            idx[slug].append((ts_of(row), str(at)))
    for slug in idx:
        idx[slug].sort()
    return idx


def nearest_arb_type(idx: dict[str, list[tuple[int, str]]], slug: str,
                     ts: int) -> Optional[str]:
    entries = idx.get(slug)
    if not entries:
        return None
    best, best_d = None, None
    for ets, at in entries:
        d = abs(ets - ts)
        if best_d is None or d < best_d:
            best, best_d = at, d
    return best


# --------------------------------------------------------------------------- #
# core
# --------------------------------------------------------------------------- #
def summarize(pnl_rows: list[dict[str, Any]], trade_rows: list[dict[str, Any]],
              proxy: ProxyFetcher, poly: PolyStrikeFetcher, tol_bps: float,
              extra_fee_cents: int) -> dict[str, CoinStats]:
    by_coin: dict[str, CoinStats] = defaultdict(CoinStats)
    arb_idx = build_arb_type_index(trade_rows)

    for row in trade_rows:
        if not is_crypto(row):
            continue
        s = by_coin[league_of(row)]
        s.trade_rows += 1
        s.contracts += max(intish(row.get("contracts"), 0), 0)
        edge = floatish(row.get("est_profit_cents"))
        if edge is not None:
            s.quoted_edges.append(edge)

    for row in pnl_rows:
        if not is_crypto(row):
            continue
        coin = league_of(row)
        s = by_coin[coin]
        event = str(row.get("event") or "")
        reason = str(row.get("reject_reason") or row.get("skip_reason")
                     or row.get("paper_reject_reason") or "")
        count = max(1, intish(row.get("count"), 1))

        if event == "candidate_deduped":
            s.deduped += 1
            continue
        if event == "paper_trade_rejected":
            s.paper_rejected += 1
            if re.search(r"balance|bankroll|capital|fund", reason, re.I):
                s.paper_rejected_balance += 1
            s.reject_reasons[reason or "paper_rejected"] += 1
            continue
        if event == "candidate_rejected":
            s.pretrade_rejected += 1
            s.reject_reasons[reason or "candidate_rejected"] += 1
            continue
        if event == "candidate_rejects_summary":
            s.pretrade_rejected += count
            s.reject_reasons[reason or "candidate_rejects_summary"] += count
            continue
        if event != "paper_trade_accepted":
            continue

        # ---- accepted trade: apply fee knob, then strike re-scoring ----------
        s.accepted += 1
        contracts = max(intish(row.get("contracts"), 0), 0)
        s.accepted_contracts += contracts
        shadow_pnl = intish(row.get("pnl_cents"), 0) - extra_fee_cents * contracts
        s.shadow_pnl_cents += shadow_pnl
        edge_pc = floatish(row.get("est_profit_cents_per_contract"))
        if edge_pc is not None:
            s.quoted_edges.append(edge_pc)

        kalshi_strike = floatish(row.get("kalshi_strike"))
        slug = str(row.get("poly_slug") or "")
        start_ms = window_start_ms(row)
        arb_type = row.get("arb_type") or nearest_arb_type(arb_idx, slug, ts_of(row))

        poly_strike = settle = None
        spot_open = None
        if start_ms is not None:
            # exact Poly openPrice for the strike; spot only for settlement (and
            # as a fallback strike if the Poly page has aged off / failed).
            poly_strike = poly.get(coin, start_ms)
            pr = proxy.get(coin, start_ms)
            if pr is not None:
                spot_open, settle = pr
            if poly_strike is not None:
                s.poly_strike_exact += 1
            elif spot_open is not None:
                poly_strike = spot_open  # degraded: proxy strike

        verdict = classify(arb_type, kalshi_strike, poly_strike, tol_bps)
        s.cls_counts[verdict] += 1
        if poly_strike is not None and kalshi_strike:
            s.proxy_covered += 1
            s.diff_bps.append((poly_strike - kalshi_strike) / abs(kalshi_strike) * 10_000.0)

        # post-API strategy: take ONLY confirmed-safe trades
        if verdict == SAFE:
            s.post_api_net_cents += shadow_pnl

        # current strategy (no gate): take everything; override double-losses
        current_pnl = shadow_pnl
        if (verdict == UNSAFE and settle is not None and poly_strike is not None
                and kalshi_strike and arb_type
                and is_double_loss(arb_type, kalshi_strike, poly_strike, settle)):
            premium_pc = 100 - (edge_pc if edge_pc is not None else 0)
            current_pnl = -int(round(premium_pc)) * contracts
            s.double_loss_trades += 1
            s.double_loss_cents += (shadow_pnl - current_pnl)  # extra loss vs shadow
        s.current_net_cents += current_pnl

    return by_coin


def period_days(*row_sets: Iterable[dict[str, Any]]) -> float:
    all_ts: list[int] = []
    for rows in row_sets:
        for row in rows:
            if is_crypto(row):
                t = ts_of(row)
                if t > 0:
                    all_ts.append(t)
    if len(all_ts) < 2:
        return 0.0
    return max(0.0, (max(all_ts) - min(all_ts)) / MS_PER_DAY)


# --------------------------------------------------------------------------- #
# reporting
# --------------------------------------------------------------------------- #
def fmt_money(cents: float) -> str:
    sign = "-" if cents < 0 else ""
    return f"{sign}${abs(cents) / 100:,.2f}"


def fmt_num(value: Optional[float], suffix: str = "") -> str:
    return "-" if value is None else f"{value:.1f}{suffix}"


def emit(stats: dict[str, CoinStats], days: float, sub_low: float, sub_high: float,
         tol_bps: float, proxy: ProxyFetcher, poly: "PolyStrikeFetcher",
         extra_fee: int, bad_json: int) -> None:
    def perday(cents: int) -> float:
        return cents / days if days > 0 else 0.0
    def permonth(cents: int) -> float:
        return perday(cents) * AVG_DAYS_PER_MONTH

    print("Crypto Shadow ROI Audit  —  is the Chainlink feed worth buying?")
    print("=" * 84)
    if days > 0:
        print(f"Observation window: {days:.2f} days   (projections = per-day rate x 30.44)")
    else:
        print("Observation window: insufficient timestamps; per-day projections disabled")
    print(f"Subscription bar: {fmt_money(sub_low * 100)} - {fmt_money(sub_high * 100)} / month")
    print(f"Proxy: {proxy.source}  tol={tol_bps:.1f}bps  extra_fee={extra_fee}c/ct")
    if days and days < 1.0:
        print("!! WARNING: <1 day of data. NOT decision-grade. Let it bake 24-72h.")
    print()

    # ---- funnel table ----
    hdr = (f"{'coin':<5}{'cand':>6}{'acc':>5}{'ct':>5}{'avg_e':>7}"
           f"{'safe':>6}{'unsf':>6}{'amb':>5}{'unk':>5}{'shadow$':>10}"
           f"{'postAPI$':>10}{'now$':>9}{'2xLoss':>7}")
    print(hdr)
    print("-" * len(hdr))
    tot = CoinStats()
    for coin in sorted(CRYPTO):
        s = stats.get(coin, CoinStats())
        cand = s.trade_rows or (s.accepted + s.paper_rejected + s.deduped + s.pretrade_rejected)
        avg_e = mean(s.quoted_edges) if s.quoted_edges else None
        print(f"{coin:<5}{cand:>6}{s.accepted:>5}{s.accepted_contracts:>5}"
              f"{fmt_num(avg_e):>7}"
              f"{s.cls_counts.get(SAFE, 0):>6}{s.cls_counts.get(UNSAFE, 0):>6}"
              f"{s.cls_counts.get(AMBIGUOUS, 0):>5}{s.cls_counts.get(UNKNOWN, 0):>5}"
              f"{fmt_money(s.shadow_pnl_cents):>10}{fmt_money(s.post_api_net_cents):>10}"
              f"{fmt_money(s.current_net_cents):>9}{s.double_loss_trades:>7}")
        for f_ in ("accepted", "accepted_contracts", "shadow_pnl_cents",
                   "post_api_net_cents", "current_net_cents", "double_loss_trades",
                   "proxy_covered", "poly_strike_exact"):
            setattr(tot, f_, getattr(tot, f_) + getattr(s, f_))
        for k, v in s.cls_counts.items():
            tot.cls_counts[k] += v
        tot.diff_bps.extend(s.diff_bps)
    print("-" * len(hdr))
    print(f"{'ALL':<5}{'':>6}{tot.accepted:>5}{tot.accepted_contracts:>5}{'':>7}"
          f"{tot.cls_counts.get(SAFE, 0):>6}{tot.cls_counts.get(UNSAFE, 0):>6}"
          f"{tot.cls_counts.get(AMBIGUOUS, 0):>5}{tot.cls_counts.get(UNKNOWN, 0):>5}"
          f"{fmt_money(tot.shadow_pnl_cents):>10}{fmt_money(tot.post_api_net_cents):>10}"
          f"{fmt_money(tot.current_net_cents):>9}{tot.double_loss_trades:>7}")
    print()

    # ---- strike divergence ----
    exact = tot.poly_strike_exact
    proxy_only = tot.proxy_covered - exact
    src_label = ("EXACT Poly openPrice" if exact and not proxy_only
                 else "mixed (exact Poly openPrice + spot-proxy fallback)"
                 if exact else "spot proxy only")
    print(f"Strike divergence (strike source: {src_label})")
    print("-" * 84)
    if tot.proxy_covered == 0:
        print("No accepted trades could be priced "
              f"({'offline' if proxy.offline and poly.offline else 'fetch misses / no poly_slug'}). "
              "Strike nets above are UNKNOWN-gated (post-API shown as $0).")
    else:
        med = median([abs(d) for d in tot.diff_bps]) if tot.diff_bps else None
        print(f"accepted trades priced: {tot.proxy_covered}/{tot.accepted}   "
              f"(exact Poly openPrice: {exact}, spot-proxy fallback: {proxy_only})")
        print(f"median |poly-kalshi|:   {fmt_num(med, ' bps')}")
        print(f"directionally safe:     {tot.cls_counts.get(SAFE,0)}   "
              f"unsafe: {tot.cls_counts.get(UNSAFE,0)}   "
              f"ambiguous(<tol): {tot.cls_counts.get(AMBIGUOUS,0)}   "
              f"unpriced: {tot.cls_counts.get(UNKNOWN,0)}")
        if exact and not proxy_only:
            print("   strike = Polymarket's own resolution price; classification is "
                  "exact (no proxy error). Chainlink not required for gating.")
        elif proxy_only:
            print("!! some trades fell back to the spot proxy, whose error can rival "
                  "the divergence (esp. XRP/DOGE); treat those as estimates.")
    print()

    # ---- verdict ----
    print("Verdict")
    print("-" * 84)
    if days <= 0:
        print("No time span — cannot project monthly P&L.")
    else:
        post_m = permonth(tot.post_api_net_cents)
        now_m = permonth(tot.current_net_cents)
        shadow_m = permonth(tot.shadow_pnl_cents)
        print(f"Raw shadow net/mo (hedge-risk only, NOT strike-aware): {fmt_money(shadow_m)}")
        print(f"Current net/mo incl. modeled double-losses (no gate):  {fmt_money(now_m)}")
        print(f"POST-API net/mo (strike-SAFE trades only):             {fmt_money(post_m)}")
        print()
        print(f"  vs subscription low  {fmt_money(sub_low*100)}: "
              f"{'CLEARS' if post_m >= sub_low*100 else 'short'} "
              f"({fmt_money(post_m - sub_low*100)})")
        print(f"  vs subscription high {fmt_money(sub_high*100)}: "
              f"{'CLEARS' if post_m >= sub_high*100 else 'short'} "
              f"({fmt_money(post_m - sub_high*100)})")
        print()
        if tot.proxy_covered == 0:
            v = "INCONCLUSIVE — no strike proxy; re-run online to classify safe trades."
        elif post_m >= sub_high * 100:
            v = "BUY looks justified — safe subset clears the top of the cost range."
        elif post_m >= sub_low * 100:
            v = "MARGINAL — clears the low end only; sensitive to fills/fees. Get more data."
        else:
            v = "NOT worth it yet — safe subset does not clear even the low end."
        print(f"  => {v}")
    print()

    # ---- capital regime ----
    print("Capital regime")
    print("-" * 84)
    bal_rej = sum(s.paper_rejected_balance for s in stats.values())
    all_rej = sum(s.paper_rejected for s in stats.values())
    acc = sum(s.accepted for s in stats.values())
    if bal_rej and (bal_rej >= 0.15 * max(acc, 1)):
        print(f"BANKROLL-CONSTRAINED: {bal_rej} paper trades rejected for balance "
              f"(vs {acc} accepted). Post-API net UNDERSTATES what a larger bankroll earns.")
    else:
        print(f"Opportunity-constrained: only {bal_rej}/{all_rej} paper rejects were "
              f"balance-related. More funding would not add much throughput.")
    print()

    # ---- reject reasons + proxy stats ----
    print("Top reject reasons")
    print("-" * 84)
    allr: Counter[str] = Counter()
    for s in stats.values():
        allr.update(s.reject_reasons)
    if allr:
        for reason, c in allr.most_common(10):
            print(f"{reason:<52}{c:>8}")
    else:
        print("(none)")
    print()
    print(f"Poly openPrice scrape: cache_hits={poly.hits} fetched={poly.fetched} "
          f"misses={poly.misses}")
    print(f"Spot proxy (settlement): cache_hits={proxy.hits} fetched={proxy.fetched} "
          f"misses={proxy.misses}")
    if bad_json:
        print(f"Skipped malformed/truncated JSONL lines: {bad_json}")


# --------------------------------------------------------------------------- #
def main() -> int:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--pnl", type=Path, default=Path("shadow_pnl.jsonl"))
    p.add_argument("--trades", type=Path, default=None)
    p.add_argument("--subscription-low", type=float, default=150.0,
                   help="low end of monthly subscription cost ($)")
    p.add_argument("--subscription-high", type=float, default=500.0,
                   help="high end of monthly subscription cost ($)")
    p.add_argument("--subscription-cost", type=float, default=None,
                   help="back-compat: sets both low and high to this value")
    p.add_argument("--proxy-source", choices=["auto", "binance", "coinbase", "none"],
                   default="auto", help="free spot source for SETTLEMENT price (and "
                                        "fallback strike if Poly scrape fails)")
    p.add_argument("--no-poly-strike", action="store_true",
                   help="disable scraping Poly's exact openPrice; use spot proxy only")
    p.add_argument("--proxy-cache", type=Path, default=None,
                   help="JSON cache path (default: alongside --pnl)")
    p.add_argument("--proxy-tolerance-bps", type=float, default=2.0,
                   help="strikes within this many bps are 'ambiguous' (proxy can't tell)")
    p.add_argument("--extra-fee-cents-per-contract", type=int, default=0,
                   help="subtract assumed round-trip fee/contract if edges are gross")
    p.add_argument("--offline", action="store_true",
                   help="use only cached proxy prices; no network")
    args = p.parse_args()

    if args.subscription_cost is not None:
        args.subscription_low = args.subscription_high = args.subscription_cost

    pnl_rows, pnl_bad = load_jsonl(args.pnl)
    trades_path = args.trades
    if trades_path is None and args.pnl.name:
        cands = []
        if "pnl" in args.pnl.name:
            cands.append(args.pnl.with_name(args.pnl.name.replace("pnl", "trades", 1)))
        cands.append(args.pnl.with_name("shadow_trades.jsonl"))
        cands.append(args.pnl.with_name("shadow_trades_hardened.jsonl"))
        trades_path = next((c for c in cands if c.exists()), None)
    trade_rows, trade_bad = load_jsonl(trades_path)

    cache_path = args.proxy_cache
    if cache_path is None:
        cache_path = args.pnl.with_name("proxy_prices_cache.json")
    proxy = ProxyFetcher(args.proxy_source, cache_path, args.offline)
    poly_cache = args.pnl.with_name("poly_strike_cache.json")
    poly = PolyStrikeFetcher(poly_cache, args.offline, enabled=not args.no_poly_strike)

    days = period_days(pnl_rows, trade_rows)
    stats = summarize(pnl_rows, trade_rows, proxy, poly, args.proxy_tolerance_bps,
                      args.extra_fee_cents_per_contract)
    proxy.save()
    poly.save()
    emit(stats, days, args.subscription_low, args.subscription_high,
         args.proxy_tolerance_bps, proxy, poly, args.extra_fee_cents_per_contract,
         pnl_bad + trade_bad)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
