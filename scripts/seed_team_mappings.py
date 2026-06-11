#!/usr/bin/env python3
"""Seed kalshi_team_cache.json by empirically matching Kalshi events to Polymarket
game events (date + title token matching) and deriving team-code mappings.

Run from the repo root. Idempotent: only adds missing keys, prints any conflicts
or disagreements with existing entries instead of overwriting them.

Why empirical instead of hand-written: Polymarket codes are not guessable —
verified example: poly "fifwc-ger-kor" is Germany vs CURACAO (kor=Curacao,
Kalshi CUW) while poly "kr" is Korea Republic (Kalshi KOR). A wrong mapping
means the bot trades the WRONG MARKET.

Re-run as tournaments progress (new WC knockout pairings, WNBA expansion teams).
"""
import json, re, urllib.request, unicodedata
from collections import defaultdict

def get(url):
    req = urllib.request.Request(url, headers={'accept': 'application/json',
                                               'User-Agent': 'curl/8.4.0'})  # gamma 403s python-urllib UA
    return json.load(urllib.request.urlopen(req, timeout=30))

def norm(s):
    s = unicodedata.normalize('NFKD', s).encode('ascii', 'ignore').decode()
    return re.sub(r'[^a-z0-9 ]', '', s.lower()).strip()

def kalshi_events(series, n=200):
    out = []
    d = get(f"https://api.elections.kalshi.com/trade-api/v2/events?series_ticker={series}&status=open&limit={n}")
    for e in d.get('events', []):
        t = e['event_ticker'].split('-')
        if len(t) < 2:
            continue
        dt = t[1][:7]
        teams = re.sub(r'^\d+', '', t[1][7:])  # strip embedded 4-digit start time (KBO)
        title = e.get('title', '')
        if ' vs ' not in title:
            continue
        n1, n2 = [norm(x) for x in title.split(' vs ', 1)]
        out.append((dt, teams, n1, n2, e['event_ticker']))
    return out

MON = {'JAN':'01','FEB':'02','MAR':'03','APR':'04','MAY':'05','JUN':'06',
       'JUL':'07','AUG':'08','SEP':'09','OCT':'10','NOV':'11','DEC':'12'}

def kdate_to_iso(d):  # 26JUN11 -> 2026-06-11
    return f"20{d[:2]}-{MON[d[2:5]]}-{d[5:7]}"

def poly_events(tag, prefix):
    out = []
    for offset in (0, 100, 200):
        try:
            d = get(f"https://gamma-api.polymarket.com/events?tag_slug={tag}&closed=false&limit=100&offset={offset}")
        except Exception:
            break
        if not d:
            break
        for e in d:
            slug = e.get('slug', '')
            m = re.match(rf'^{prefix}-([a-z0-9]+)-([a-z0-9]+)-(\d{{4}}-\d{{2}}-\d{{2}})$', slug)
            if not m:
                continue
            title = e.get('title', '')
            sep = ' vs. ' if ' vs. ' in title else ' vs '
            if sep not in title:
                continue
            n1, n2 = [norm(x) for x in title.split(sep, 1)]
            out.append((m.group(3), m.group(1), m.group(2), n1, n2, slug))
    return out

def name_match(kn, pn):
    if pn.startswith(kn) or kn.startswith(pn):
        return True
    kt, pt = set(kn.split()), set(pn.split())
    return len(kt & pt) >= 1 and (len(kt & pt) >= len(kt) / 2)

def split_score(code, name):
    c = code.lower(); words = name.split()
    if name.replace(' ', '').startswith(c):
        return 2
    initials = ''.join(w[0] for w in words)
    if initials.startswith(c) or c.startswith(initials):
        return 1
    if words and words[0].startswith(c[:2]):
        return 1
    return 0

def derive(league_key, series, tag, prefix, fixed_split=None):
    kev = kalshi_events(series)
    pev = poly_events(tag, prefix)
    pidx = defaultdict(list)
    for (iso, c1, c2, n1, n2, slug) in pev:
        pidx[iso].append((c1, c2, n1, n2, slug))
    votes = defaultdict(lambda: defaultdict(int))
    matched = 0
    for (kd, teams, kn1, kn2, kt) in kev:
        iso = kdate_to_iso(kd)
        for (c1, c2, pn1, pn2, slug) in pidx.get(iso, []):
            if not (name_match(kn1, pn1) and name_match(kn2, pn2)):
                continue
            best = None
            splits = [fixed_split] if fixed_split else range(2, 5)
            for L in splits:
                if L >= len(teams):
                    continue
                a, b = teams[:L], teams[L:]
                if not (2 <= len(b) <= 4):
                    continue
                s = split_score(a, kn1) + split_score(b, kn2)
                if best is None or s > best[0]:
                    best = (s, a, b)
            if not best or best[0] == 0:
                continue
            _, a, b = best
            votes[f"{league_key}:{c1}"][a.lower()] += 1
            votes[f"{league_key}:{c2}"][b.lower()] += 1
            matched += 1
    result = {}
    conflicts = []
    for key, counts in votes.items():
        top = sorted(counts.items(), key=lambda x: -x[1])
        if len(top) > 1 and top[1][1] > 0:
            conflicts.append((key, dict(counts)))
        result[key] = top[0][0]
    print(f"{league_key}: {len(kev)} kalshi events, {len(pev)} poly games, "
          f"{matched} matches, {len(result)} mappings, {len(conflicts)} conflicts")
    for c in conflicts:
        print("  CONFLICT:", c)
    return result

if __name__ == '__main__':
    mappings = {}
    mappings.update(derive("wnba", "KXWNBAGAME", "wnba", "wnba"))
    mappings.update(derive("kbo", "KXKBOGAME", "kbo", "kbo"))
    mappings.update(derive("fifwc", "KXWCGAME", "fifa-world-cup", "fifwc", fixed_split=3))
    # Tier 2 candidates (uncomment + verify slug prefix first):
    # mappings.update(derive("atp", "KXATPMATCH", "tennis", "atp"))

    cache = json.load(open('kalshi_team_cache.json'))
    before = len(cache['forward'])
    new = 0
    for k, v in sorted(mappings.items()):
        if k not in cache['forward']:
            cache['forward'][k] = v; new += 1
        elif cache['forward'][k] != v:
            print("  EXISTING-DIFFERS (NOT overwritten):", k, cache['forward'][k], '->', v)
    json.dump(cache, open('kalshi_team_cache.json', 'w'), indent=2)
    print(f"cache: {before} -> {before + new} entries (+{new})")
