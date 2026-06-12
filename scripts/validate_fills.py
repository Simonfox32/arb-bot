#!/usr/bin/env python3
"""
README

Validate shadow-mode paper fills against public Polymarket trade prints.

Usage:
    python3 scripts/validate_fills.py shadow_pnl_hardened.jsonl

The script is read-only with respect to the repo. It writes per-row results to:
    /tmp/fill_validation.csv

It is safe to run while the bot is appending to the JSONL file: invalid/truncated
lines are skipped and reported. Crypto 15m markets are validated first because
their hedge venue is Polymarket in the current kalshi-first execution setup.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover - Python 3.9+ on supported dev machines.
    ZoneInfo = None


CRYPTO_LEAGUES = {"btc", "eth", "sol", "xrp", "doge"}
COIN_SERIES = {
    "btc": "KXBTC15M",
    "eth": "KXETH15M",
    "sol": "KXSOL15M",
    "xrp": "KXXRP15M",
    "doge": "KXDOGE15M",
}
OUTPUT_CSV = Path("/tmp/fill_validation.csv")
USER_AGENT = "curl/8.4.0"
RATE_LIMIT_SECS = 0.20
VALIDATION_WINDOW_SECS = 30
PRICE_TOLERANCE_CENTS = 1


@dataclass(frozen=True)
class Instrument:
    league: str
    end_label: str
    window_start_ts: int
    poly_slug: str
    kalshi_ticker: str


@dataclass
class AcceptedRow:
    source_line: int
    row: dict[str, Any]
    instrument: Instrument
    modeled_fill_cents: int | None
    target_outcome: str | None
    target_token_id: str | None = None
    condition_id: str | None = None


class RateLimitedHttp:
    def __init__(self, min_interval: float = RATE_LIMIT_SECS) -> None:
        self.min_interval = min_interval
        self.last_call = 0.0

    def get_json(self, url: str) -> Any:
        now = time.monotonic()
        wait = self.min_interval - (now - self.last_call)
        if wait > 0:
            time.sleep(wait)
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                body = resp.read().decode("utf-8", errors="replace")
        finally:
            self.last_call = time.monotonic()
        return json.loads(body)


def load_jsonl(path: Path) -> tuple[list[tuple[int, dict[str, Any]]], int]:
    rows: list[tuple[int, dict[str, Any]]] = []
    bad = 0
    with path.open("r", encoding="utf-8", errors="replace") as fh:
        for line_no, line in enumerate(fh, 1):
            text = line.strip()
            if not text:
                continue
            try:
                value = json.loads(text)
            except json.JSONDecodeError:
                bad += 1
                continue
            if isinstance(value, dict):
                rows.append((line_no, value))
            else:
                bad += 1
    return rows, bad


def extract_end_label(market: str) -> str | None:
    match = re.search(r"\(ends\s+([0-9]{2}[A-Z]{3}[0-9]{6})\)", market)
    return match.group(1) if match else None


def instrument_from_row(row: dict[str, Any]) -> Instrument | None:
    league = str(row.get("league") or "").lower()
    if league not in CRYPTO_LEAGUES:
        return None
    end_label = extract_end_label(str(row.get("market") or ""))
    if not end_label:
        return None

    end_utc = end_label_to_utc(end_label)
    start_utc = end_utc - timedelta(minutes=15)
    start_ts = int(start_utc.timestamp())
    return Instrument(
        league=league,
        end_label=end_label,
        window_start_ts=start_ts,
        poly_slug=f"{league}-updown-15m-{start_ts}",
        kalshi_ticker=f"{COIN_SERIES[league]}-{end_label}",
    )


def end_label_to_utc(end_label: str) -> datetime:
    month = {
        "JAN": 1,
        "FEB": 2,
        "MAR": 3,
        "APR": 4,
        "MAY": 5,
        "JUN": 6,
        "JUL": 7,
        "AUG": 8,
        "SEP": 9,
        "OCT": 10,
        "NOV": 11,
        "DEC": 12,
    }[end_label[2:5]]
    year = 2000 + int(end_label[0:2])
    day = int(end_label[5:7])
    hour = int(end_label[7:9])
    minute = int(end_label[9:11])
    if ZoneInfo is not None:
        eastern = ZoneInfo("America/New_York")
        local = datetime(year, month, day, hour, minute, tzinfo=eastern)
        return local.astimezone(timezone.utc)

    # Fallback mirrors discovery.rs for modern US/Eastern DST boundaries.
    naive_utc = datetime(year, month, day, hour, minute, tzinfo=timezone.utc)
    offset_hours = -4 if is_us_eastern_dst_local(year, month, day, hour) else -5
    return naive_utc - timedelta(hours=offset_hours)


def is_us_eastern_dst_local(year: int, month: int, day: int, hour: int) -> bool:
    # Conservative fallback for environments without zoneinfo. Good for the
    # overnight validation dates, but zoneinfo is preferred whenever available.
    if month < 3 or month > 11:
        return False
    if 4 <= month <= 10:
        return True
    if month == 3:
        second_sunday = nth_weekday_of_month(year, 3, 6, 2)
        return (day, hour) >= (second_sunday, 2)
    first_sunday = nth_weekday_of_month(year, 11, 6, 1)
    return (day, hour) < (first_sunday, 2)


def nth_weekday_of_month(year: int, month: int, weekday: int, nth: int) -> int:
    first = datetime(year, month, 1)
    delta = (weekday - first.weekday()) % 7
    return 1 + delta + (nth - 1) * 7


def selected_fill_cents(row: dict[str, Any], decision_ms: int = 1500) -> int | None:
    latency = row.get("latency_pnl")
    if not isinstance(latency, list):
        return None
    selected = None
    for sample in latency:
        if not isinstance(sample, dict):
            continue
        if sample.get("ms") == decision_ms:
            selected = sample
            break
    if selected is None:
        selected = min(
            (sample for sample in latency if isinstance(sample, dict) and isinstance(sample.get("ms"), int)),
            key=lambda sample: abs(sample["ms"] - decision_ms),
            default=None,
        )
    if not selected:
        return None
    value = selected.get("fill_price_cents")
    try:
        return int(round(float(value)))
    except (TypeError, ValueError):
        return None


def companion_shadow_trades_path(pnl_path: Path) -> Path | None:
    name = pnl_path.name
    candidates = []
    if "pnl" in name:
        candidates.append(pnl_path.with_name(name.replace("pnl", "trades", 1)))
    candidates.append(pnl_path.with_name("shadow_trades_hardened.jsonl"))
    candidates.append(pnl_path.with_name("shadow_trades.jsonl"))
    for candidate in candidates:
        if candidate.exists() and candidate.is_file():
            return candidate
    return None


def load_shadow_trade_index(path: Path | None) -> dict[tuple[str, str], list[tuple[int, dict[str, Any]]]]:
    if path is None:
        return {}
    rows, _bad = load_jsonl(path)
    index: dict[tuple[str, str], list[tuple[int, dict[str, Any]]]] = defaultdict(list)
    for _line_no, row in rows:
        run_id = str(row.get("run_id") or "")
        market = str(row.get("market") or "")
        try:
            ts_ms = int(row.get("ts_ms"))
        except (TypeError, ValueError):
            continue
        if run_id and market:
            index[(run_id, market)].append((ts_ms, row))
    for values in index.values():
        values.sort(key=lambda item: item[0])
    return index


def target_from_shadow_trade(row: dict[str, Any], trade_index: dict[tuple[str, str], list[tuple[int, dict[str, Any]]]]) -> str | None:
    run_id = str(row.get("run_id") or "")
    market = str(row.get("market") or "")
    try:
        ts_ms = int(row.get("ts_ms"))
    except (TypeError, ValueError):
        return None
    candidates = trade_index.get((run_id, market), [])
    nearest = min(candidates, key=lambda item: abs(item[0] - ts_ms), default=None)
    if nearest is None or abs(nearest[0] - ts_ms) > 5_000:
        return None
    trade = nearest[1]
    if not trade:
        return None
    samples = trade.get("samples")
    if not isinstance(samples, list):
        return None
    selected = next((s for s in samples if isinstance(s, dict) and s.get("ms") == 1500), None)
    if selected is None:
        selected = next((s for s in samples if isinstance(s, dict)), None)
    if not selected:
        return None
    outcome = str(selected.get("poly_outcome") or "").lower()
    if outcome == "yes":
        return "Up"
    if outcome == "no":
        return "Down"
    return None


def accepted_rows(pnl_path: Path) -> tuple[list[AcceptedRow], int]:
    rows, bad = load_jsonl(pnl_path)
    trades_path = companion_shadow_trades_path(pnl_path)
    trade_index = load_shadow_trade_index(trades_path)
    accepted: list[AcceptedRow] = []
    for line_no, row in rows:
        if row.get("event") != "paper_trade_accepted":
            continue
        inst = instrument_from_row(row)
        if inst is None:
            continue
        fill_cents = selected_fill_cents(row, int(row.get("decision_ms") or 1500))
        accepted.append(
            AcceptedRow(
                source_line=line_no,
                row=row,
                instrument=inst,
                modeled_fill_cents=fill_cents,
                target_outcome=target_from_shadow_trade(row, trade_index),
            )
        )
    return accepted, bad


def fetch_gamma_event(http: RateLimitedHttp, slug: str) -> tuple[dict[str, Any] | None, str | None]:
    query = urllib.parse.urlencode({"slug": slug})
    url = f"https://gamma-api.polymarket.com/events?{query}"
    try:
        payload = http.get_json(url)
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, json.JSONDecodeError) as exc:
        return None, f"gamma_error:{exc}"
    if not isinstance(payload, list) or not payload:
        return None, "gamma_not_found"
    event = payload[0]
    return event if isinstance(event, dict) else None, None


def parse_json_array_field(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, list) else []
        except json.JSONDecodeError:
            return []
    return []


def enrich_instrument(row: AcceptedRow, event: dict[str, Any]) -> None:
    markets = event.get("markets")
    if not isinstance(markets, list) or not markets:
        return
    market = markets[0]
    if not isinstance(market, dict):
        return
    condition = market.get("conditionId")
    if condition:
        row.condition_id = str(condition)

    outcomes = [str(x) for x in parse_json_array_field(market.get("outcomes"))]
    tokens = [str(x) for x in parse_json_array_field(market.get("clobTokenIds"))]
    if row.target_outcome and outcomes and tokens and len(outcomes) == len(tokens):
        for outcome, token in zip(outcomes, tokens):
            if outcome.lower() == row.target_outcome.lower():
                row.target_token_id = token
                return


def fetch_polymarket_trades(http: RateLimitedHttp, condition_id: str) -> tuple[list[dict[str, Any]], str | None]:
    all_trades: list[dict[str, Any]] = []
    for offset in range(0, 1500, 500):
        params = urllib.parse.urlencode({"market": condition_id, "limit": 500, "offset": offset})
        url = f"https://data-api.polymarket.com/trades?{params}"
        try:
            payload = http.get_json(url)
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, json.JSONDecodeError) as exc:
            return all_trades, f"trades_error:{exc}"
        if not isinstance(payload, list):
            return all_trades, "trades_bad_shape"
        batch = [item for item in payload if isinstance(item, dict)]
        all_trades.extend(batch)
        if len(batch) < 500:
            break
    return all_trades, None


def trade_prices_for_target(trade: dict[str, Any], target_outcome: str | None) -> list[int]:
    try:
        price = float(trade.get("price"))
    except (TypeError, ValueError):
        return []
    if not (0.0 <= price <= 1.0):
        return []
    cents = int(round(price * 100))
    if target_outcome:
        outcome = str(trade.get("outcome") or "")
        if outcome.lower() == target_outcome.lower():
            return [cents]
        if outcome.lower() in {"up", "down"} and target_outcome.lower() in {"up", "down"}:
            return [100 - cents]
    # If target outcome is unknown, either side can validate the condition-level
    # fill because complementary outcome prices imply each other.
    return sorted({cents, 100 - cents})


def trade_size(trade: dict[str, Any]) -> float:
    try:
        return max(float(trade.get("size") or 0.0), 0.0)
    except (TypeError, ValueError):
        return 0.0


def classify_row(row: AcceptedRow, trades: list[dict[str, Any]]) -> dict[str, Any]:
    ts_sec = int(row.row.get("ts_ms", 0)) // 1000
    start = ts_sec - VALIDATION_WINDOW_SECS
    end = ts_sec + VALIDATION_WINDOW_SECS
    modeled = row.modeled_fill_cents
    try:
        contracts = float(row.row.get("contracts") or 0)
    except (TypeError, ValueError):
        contracts = 0.0
    window_trades = []
    closest_price = None
    closest_delta = None
    # A price match alone proves the market touched our price, not that our
    # whole order could fill there. Sum the printed size at/inside tolerance:
    # only when it covers our contract count is the modeled fill demonstrably
    # executable at the traded size.
    printed_size_at_price = 0.0

    for trade in trades:
        try:
            t = int(float(trade.get("timestamp")))
        except (TypeError, ValueError):
            continue
        if t < start or t > end:
            continue
        prices = trade_prices_for_target(trade, row.target_outcome)
        if not prices:
            continue
        window_trades.append(trade)
        if modeled is None:
            continue
        best_trade_delta = None
        for price in prices:
            delta = abs(price - modeled)
            if closest_delta is None or delta < closest_delta:
                closest_delta = delta
                closest_price = price
            if best_trade_delta is None or delta < best_trade_delta:
                best_trade_delta = delta
        if best_trade_delta is not None and best_trade_delta <= PRICE_TOLERANCE_CENTS:
            printed_size_at_price += trade_size(trade)

    if modeled is None:
        classification = "BAD_ROW"
    elif not window_trades:
        classification = "NO_PRINTS"
    elif closest_delta is not None and closest_delta <= PRICE_TOLERANCE_CENTS:
        if contracts > 0 and printed_size_at_price >= contracts:
            classification = "VALIDATED_SIZE"
        else:
            classification = "VALIDATED_PRICE"
    else:
        classification = "WEAK"

    return {
        "classification": classification,
        "prints_in_window": len(window_trades),
        "closest_print_cents": closest_price,
        "closest_delta_cents": closest_delta,
        "printed_size_at_price": round(printed_size_at_price, 2),
    }


def fmt_pct(part: int, total: int) -> str:
    if total <= 0:
        return "0.0%"
    return f"{part / total * 100:.1f}%"


def print_table(results: list[dict[str, Any]], parse_errors: int) -> None:
    by_league: dict[str, Counter[str]] = defaultdict(Counter)
    for result in results:
        by_league[result["league"]][result["classification"]] += 1
    print(f"Rows written: {OUTPUT_CSV}")
    print(f"Skipped invalid/truncated JSONL lines: {parse_errors}")
    print()
    print(
        f"{'league':<8} {'total':>5} {'size_ok':>8} {'price_ok':>9} {'weak':>7} "
        f"{'no_prints':>10} {'errors':>8} {'size_rate':>10}"
    )
    print("-" * 72)
    for league in sorted(by_league):
        counter = by_league[league]
        total = sum(counter.values())
        errors = counter["API_ERROR"] + counter["BAD_ROW"]
        print(
            f"{league:<8} {total:>5} "
            f"{counter['VALIDATED_SIZE']:>8} "
            f"{counter['VALIDATED_PRICE']:>9} "
            f"{counter['WEAK']:>7} "
            f"{counter['NO_PRINTS']:>10} "
            f"{errors:>8} "
            f"{fmt_pct(counter['VALIDATED_SIZE'], total):>10}"
        )
    if not by_league:
        print("(no accepted crypto paper trades found)")


def validate(pnl_path: Path) -> tuple[list[dict[str, Any]], int]:
    accepted, parse_errors = accepted_rows(pnl_path)
    http = RateLimitedHttp()
    gamma_cache: dict[str, tuple[dict[str, Any] | None, str | None]] = {}
    trades_cache: dict[str, tuple[list[dict[str, Any]], str | None]] = {}
    results: list[dict[str, Any]] = []

    for item in accepted:
        slug = item.instrument.poly_slug
        if slug not in gamma_cache:
            gamma_cache[slug] = fetch_gamma_event(http, slug)
        event, gamma_error = gamma_cache[slug]

        error = gamma_error
        trades: list[dict[str, Any]] = []
        if event:
            enrich_instrument(item, event)
            if item.condition_id:
                if item.condition_id not in trades_cache:
                    trades_cache[item.condition_id] = fetch_polymarket_trades(http, item.condition_id)
                trades, trade_error = trades_cache[item.condition_id]
                error = trade_error
            else:
                error = "missing_condition_id"

        if error:
            classification = {
                "classification": "API_ERROR",
                "prints_in_window": 0,
                "closest_print_cents": None,
                "closest_delta_cents": None,
                "printed_size_at_price": None,
            }
        else:
            classification = classify_row(item, trades)

        row = {
            "source_line": item.source_line,
            "run_id": item.row.get("run_id"),
            "pid": item.row.get("pid"),
            "league": item.instrument.league,
            "market": item.row.get("market"),
            "ts_ms": item.row.get("ts_ms"),
            "window_start_ts": item.instrument.window_start_ts,
            "poly_slug": item.instrument.poly_slug,
            "condition_id": item.condition_id,
            "target_outcome": item.target_outcome,
            "target_token_id": item.target_token_id,
            "kalshi_ticker": item.instrument.kalshi_ticker,
            "contracts": item.row.get("contracts"),
            "paper_outcome": item.row.get("outcome"),
            "pnl_cents": item.row.get("pnl_cents"),
            "modeled_fill_cents": item.modeled_fill_cents,
            "classification": classification["classification"],
            "prints_in_window": classification["prints_in_window"],
            "closest_print_cents": classification["closest_print_cents"],
            "closest_delta_cents": classification["closest_delta_cents"],
            "printed_size_at_price": classification["printed_size_at_price"],
            "error": error,
        }
        results.append(row)
    return results, parse_errors


def write_csv(results: list[dict[str, Any]]) -> None:
    fields = [
        "source_line",
        "run_id",
        "pid",
        "league",
        "market",
        "ts_ms",
        "window_start_ts",
        "poly_slug",
        "condition_id",
        "target_outcome",
        "target_token_id",
        "kalshi_ticker",
        "contracts",
        "paper_outcome",
        "pnl_cents",
        "modeled_fill_cents",
        "classification",
        "prints_in_window",
        "closest_print_cents",
        "closest_delta_cents",
        "printed_size_at_price",
        "error",
    ]
    with OUTPUT_CSV.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        writer.writerows(results)


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate shadow paper fills against public trade prints.")
    parser.add_argument("pnl_jsonl", type=Path, help="Path to shadow_pnl_hardened.jsonl")
    args = parser.parse_args(list(argv) if argv is not None else None)

    if not args.pnl_jsonl.exists():
        print(f"error: {args.pnl_jsonl} does not exist", file=sys.stderr)
        return 2

    results, parse_errors = validate(args.pnl_jsonl)
    write_csv(results)
    print_table(results, parse_errors)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
