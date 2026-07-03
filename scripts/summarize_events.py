#!/usr/bin/env python3
import argparse
import collections
import glob
import json
import os


def rows(pattern):
    for path in sorted(glob.glob(pattern)):
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    row = json.loads(line)
                except json.JSONDecodeError:
                    continue
                row["_path"] = path
                yield row


def cents(v):
    try:
        return int(v or 0)
    except (TypeError, ValueError):
        return 0


def main():
    parser = argparse.ArgumentParser(description="Summarize bot JSONL event logs")
    parser.add_argument("--dir", default="logs/events", help="event log directory")
    parser.add_argument("--date", default="*", help="YYYY-MM-DD or *")
    args = parser.parse_args()

    event_dir = args.dir
    date = args.date
    trade_rows = list(rows(os.path.join(event_dir, f"trade_events-{date}.jsonl")))
    reject_rows = list(rows(os.path.join(event_dir, f"reject_events-{date}.jsonl")))
    risk_rows = list(rows(os.path.join(event_dir, f"risk_events-{date}.jsonl")))

    completed = [r for r in trade_rows if cents(r.get("matched_contracts")) > 0]
    unhedged = [
        r
        for r in trade_rows
        if cents(r.get("yes_filled")) != cents(r.get("no_filled"))
        and (cents(r.get("yes_filled")) > 0 or cents(r.get("no_filled")) > 0)
    ]
    forced_unwinds = [r for r in risk_rows if str(r.get("reason", "")).startswith("forced_unwind")]
    pnl = sum(cents(r.get("realized_profit_cents")) for r in completed)
    reject_counts = collections.Counter(str(r.get("reason", "unknown")) for r in reject_rows)

    print(f"events_dir={event_dir} date={date}")
    print(f"completed_trades={len(completed)}")
    print(f"unhedged_or_mismatched={len(unhedged)}")
    print(f"forced_unwinds={len(forced_unwinds)}")
    print(f"estimated_realized_pnl_cents={pnl}")
    print("reject_counts:")
    for reason, count in reject_counts.most_common():
        print(f"  {reason}: {count}")


if __name__ == "__main__":
    main()
