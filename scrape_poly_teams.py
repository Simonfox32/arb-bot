#!/usr/bin/env python3
"""Scrape actual team codes from Polymarket by fetching all CBB markets."""
import json
import urllib.request
import re
from collections import defaultdict

GAMMA_API_BASE = "https://gamma-api.polymarket.com"

def fetch_markets_by_tag(tag="basketball-ncaa", limit=1000, offset=0):
    """Fetch markets filtered by tag."""
    # First, get the tag ID
    url = f"{GAMMA_API_BASE}/tags"
    req = urllib.request.Request(url)
    req.add_header('User-Agent', 'Mozilla/5.0')

    try:
        with urllib.request.urlopen(req, timeout=10) as response:
            tags = json.loads(response.read())

        # Find CBB tag
        cbb_tag = None
        for t in tags:
            if 'basketball' in t.get('slug', '').lower() or 'cbb' in t.get('slug', '').lower():
                print(f"Found tag: {t.get('slug')} - {t.get('label')}")
                cbb_tag = t.get('slug')

        print(f"\n[*] Fetching markets with tag filter...")
        # Try fetching with different strategies
        strategies = [
            f"{GAMMA_API_BASE}/markets?limit={limit}&offset={offset}",
        ]

        for strategy_url in strategies:
            print(f"  Trying: {strategy_url}")
            req = urllib.request.Request(strategy_url)
            req.add_header('User-Agent', 'Mozilla/5.0')

            with urllib.request.urlopen(req, timeout=10) as response:
                markets = json.loads(response.read())

            # Filter for CBB
            cbb_markets = [m for m in markets if m.get('slug', '').startswith('cbb-')]
            if cbb_markets:
                print(f"  [OK] Found {len(cbb_markets)} CBB markets")
                return cbb_markets

        return []

    except Exception as e:
        print(f"[ERROR] {e}")
        return []

def extract_team_from_slug(slug):
    """Extract team codes from slug like cbb-webst-ncol-2026-01-10."""
    # Pattern: cbb-TEAM1-TEAM2-YYYY-MM-DD
    pattern = r'^cbb-([a-z0-9]+)-([a-z0-9]+)-\d{4}-\d{2}-\d{2}(?:-.*)?$'
    match = re.match(pattern, slug)
    if match:
        return (match.group(1), match.group(2))
    return None

def main():
    print("[*] Scraping Polymarket CBB team codes...")

    # Fetch markets in batches
    all_markets = []
    for offset in range(0, 3000, 500):
        print(f"\n[*] Fetching batch {offset//500 + 1} (offset={offset})...")
        markets = fetch_markets_by_tag(limit=500, offset=offset)
        if not markets:
            print(f"  No more markets found")
            break
        all_markets.extend(markets)

    if not all_markets:
        print("\n[ERROR] No CBB markets found!")
        print("\n[TIP] Try manually browsing to:")
        print("  https://gamma-api.polymarket.com/markets?limit=100")
        print("  Look for any CBB slugs and note the pattern")
        return

    print(f"\n[OK] Total CBB markets found: {len(all_markets)}")

    # Extract team codes
    team_codes = set()
    team_to_slugs = defaultdict(list)

    for market in all_markets:
        slug = market.get('slug', '')
        if not slug.startswith('cbb-'):
            continue

        teams = extract_team_from_slug(slug)
        if teams:
            t1, t2 = teams
            team_codes.add(t1)
            team_codes.add(t2)
            team_to_slugs[t1].append(slug)
            team_to_slugs[t2].append(slug)

    print(f"\n[OK] Extracted {len(team_codes)} unique team codes\n")

    # Show all team codes with examples
    print("Team codes found (with example slugs):")
    for team in sorted(team_codes):
        example = team_to_slugs[team][0] if team_to_slugs[team] else ""
        print(f"  {team:15} - {example}")

    # Save to file
    output = {
        'team_codes': sorted(list(team_codes)),
        'examples': {team: slugs[:3] for team, slugs in team_to_slugs.items()},
        'total_markets': len(all_markets),
    }

    with open('polymarket_team_codes.json', 'w') as f:
        json.dump(output, f, indent=2)

    print(f"\n[OK] Saved to polymarket_team_codes.json")
    print(f"\n[NEXT STEPS]")
    print(f"  1. Review the team codes in polymarket_team_codes.json")
    print(f"  2. Map them to Kalshi codes in update_cbb_cache.py")
    print(f"  3. Run update_cbb_cache.py to update the cache")

if __name__ == '__main__':
    main()
