#!/usr/bin/env python3
"""
GitHub Realtime: the fastest layer of the radar. Runs continuously next to github_radar.py
(which stays the hourly completeness layer) and shares its database, scoring and Discord output.

Three loops:

1. SEARCH POLLER (minutes after a repo becomes findable)
   GitHub's Search API indexes new repositories and their READMEs within minutes. Every cycle
   the daemon searches the last few minutes of:
     - created:>=T   new repositories
     - pushed:>=T    repositories that just changed, including OLD ones waking up (Proxima case)
   matching any term of a broad vocabulary in name, description, topics or README.

2. PEOPLE POLLER
   Polls the public activity of watched people/orgs (contributors of known chains, authors of
   earlier HIGH alerts, your manual WATCHLIST). Any new repo, push, tag or release by them is a
   HIGH alert, regardless of names or descriptions.

3. WATCHLIST BUILDER (daily)
   Adds the top contributors of every chain in CHAIN_UPSTREAMS and the owners of every HIGH alert
   to the watch_people table.

Rate limits (GitHub, per token): Search API 30 requests/minute, core API 5000/hour. The daemon
stays under both and leaves core-API room for the hourly job (see REALTIME_CORE_PER_HOUR).
"""

import os
import sys
import time
from datetime import datetime, timedelta, timezone

from concurrent.futures import ThreadPoolExecutor

import requests

import github_radar as R

# --------------------------------------------------------------------------------------------
SEARCH_WINDOW_MIN = int(os.environ.get("SEARCH_WINDOW_MIN", "15"))       # overlap keeps gaps impossible
SEARCH_PER_MIN = int(os.environ.get("SEARCH_PER_MIN", "25"))             # stay under 30/min
PEOPLE_INTERVAL_MIN = int(os.environ.get("PEOPLE_INTERVAL_MIN", "10"))
REALTIME_CORE_PER_HOUR = int(os.environ.get("REALTIME_CORE_PER_HOUR", "2500"))
CONTRIBUTORS_PER_CHAIN = int(os.environ.get("CONTRIBUTORS_PER_CHAIN", "100"))

# Terms searched in name, description, topics and README. Broad on purpose (recall first).
SEARCH_TERMS = [
    "blockchain", "cryptocurrency", "consensus", "ledger", "mainnet", "testnet", "devnet", "genesis",
    "utxo", "tokenomics", "validator", "sequencer", "miner", "mining", "\"proof of work\"",
    "\"proof-of-work\"", "\"proof of stake\"", "\"useful work\"", "hashrate", "stratum", "randomx",
    "\"double spend\"", "nullifier", "ecash", "stablecoin", "defi", "web3", "dex", "airdrop",
    "\"smart contract\"", "rollup", "zk-snark", "zk-stark", "zkvm", "\"zero knowledge\"",
    "\"post-quantum\"", "ml-dsa", "dilithium", "sphincs", "bitcoin", "ethereum", "monero", "kaspa",
    "solana", "substrate", "cosmos-sdk", "evm", "\"layer 1\"", "\"layer 2\"", "dag", "bft",
    "\"distributed ledger\"", "\"block reward\"", "halving", "premine", "\"fair launch\"", "wallet",
    "coin", "token", "crypto", "depin", "\"decentralized compute\"", "\"decentralized inference\"",
    "区块链", "挖矿", "主网", "блокчейн", "майнинг", "블록체인",
]

_last_search_at = 0.0
_core_calls = 0
_core_hour = None


def _search_pause():
    """Pace Search API calls to SEARCH_PER_MIN."""
    global _last_search_at
    gap = 60.0 / SEARCH_PER_MIN
    wait = _last_search_at + gap - time.time()
    if wait > 0:
        time.sleep(wait)
    _last_search_at = time.time()


def _core_budget_ok():
    global _core_calls, _core_hour
    hour = datetime.now(timezone.utc).strftime("%Y%m%d%H")
    if hour != _core_hour:
        _core_hour, _core_calls = hour, 0
    if _core_calls >= REALTIME_CORE_PER_HOUR:
        return False
    _core_calls += 1
    return True


def gh_get(url, params=None, search=False):
    if search:
        _search_pause()
    elif not _core_budget_ok():
        return None
    for attempt in range(3):
        try:
            r = R._gh.get(url, params=params, timeout=30)
        except requests.RequestException:
            time.sleep(5)
            continue
        if r.status_code in (403, 429):                   # rate limited: wait for the reset
            reset = int(r.headers.get("X-RateLimit-Reset", time.time() + 60))
            time.sleep(min(max(reset - time.time(), 5), 120))
            continue
        return r if r.status_code == 200 else None
    return None


# --------------------------------------------------------------------------------------------
# 1. Search poller
# --------------------------------------------------------------------------------------------
def handle_repo(con, item, kind, readme=None):
    """Score one search result and alert if it has any signal (it already matched a term)."""
    repo = item.get("full_name", "")
    if not repo:
        return None
    is_new = kind == "SEARCH NEW"
    description = item.get("description") or ""
    c = {"repo": repo, "owner": repo.split("/")[0].lower(), "kind": kind,
         "url": item.get("html_url") or f"https://github.com/{repo}",
         "event_time": item.get("created_at" if is_new else "pushed_at", ""),
         "description": description, "assets": [],
         "is_org": (item.get("owner") or {}).get("type") == "Organization",
         "text": R._clean_name(repo) + " " + description + " " + " ".join(item.get("topics") or [])}

    # Search matched README text we haven't seen: fetch it so the score reflects the content
    if readme is None:
        readme = R.fetch_readme(repo)
    readme = readme or ""
    c["text"] += " " + readme
    score, hits = R.evaluate(c, con)
    score = max(score, R.ALL_THRESHOLD)                    # matched a search term: always at least ALL
    hits.append("search-match")
    c["created_at"] = (item.get("created_at") or "")[:10]
    if not is_new:
        try:
            created = datetime.fromisoformat(item["created_at"].replace("Z", "+00:00"))
            age_days = (datetime.now(timezone.utc) - created).days
            if age_days > 365:
                hits.append(f"old repo ({age_days // 365}y) active now")
        except (KeyError, ValueError, TypeError):
            pass
    if not c["description"] and readme:
        c["description"] = next((l.strip("# ").strip() for l in readme.splitlines() if l.strip()), "")[:350]
    c.update(score=score, signals=hits, tier=R.tier_of(score, hits) or "ALL")

    con.execute("INSERT OR IGNORE INTO all_repos VALUES (?,?,?,?,?,?,?)",
                (repo, "NEW REPO" if is_new else "ACTIVE", int(c["is_org"]), description[:500],
                 c["event_time"], score, ",".join(hits)))
    return c if R.record_alert(con, c) else None


def _fmt(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def search_window(term, window, since, until, depth=0):
    """Yield all items for one term in [since, until]. Splits the time range when a query would
    exceed the Search API's 1000-result cap, so no result is silently dropped."""
    q = f"{term} in:name,description,topics,readme {window}:{_fmt(since)}..{_fmt(until)} fork:true"
    r = gh_get("https://api.github.com/search/repositories",
               params={"q": q, "sort": "updated", "order": "desc", "per_page": 100, "page": 1}, search=True)
    if not r:
        return
    data = r.json()
    total = data.get("total_count", 0)
    if total > 1000 and (until - since) > timedelta(minutes=1) and depth < 8:
        mid = since + (until - since) / 2
        yield from search_window(term, window, since, mid, depth + 1)
        yield from search_window(term, window, mid, until, depth + 1)
        return
    if total > 1000:
        print(f"warning: '{term}' {window} still {total} results in a 1-minute window; some may be missed")
    yield from data.get("items", [])
    for page in range(2, min(10, (total + 99) // 100) + 1):
        r = gh_get("https://api.github.com/search/repositories",
                   params={"q": q, "sort": "updated", "order": "desc", "per_page": 100, "page": page}, search=True)
        if not r:
            break
        yield from r.json().get("items", [])


def search_cycle(con, since, until):
    """One pass over all terms for both windows between since and until."""
    found = []
    now_iso = datetime.now(timezone.utc).isoformat()
    cutoff = datetime.now(timezone.utc) - timedelta(days=R.EXISTING_RECHECK_DAYS)
    for window in ("created", "pushed"):
        kind = "SEARCH NEW" if window == "created" else "SEARCH ACTIVE"
        for term in SEARCH_TERMS:
            todo = []
            for item in search_window(term, window, since, until):
                repo = item.get("full_name", "")
                if not repo:
                    continue
                if window == "pushed":
                    # old repos: at most one alert per repo per EXISTING_RECHECK_DAYS
                    row = con.execute("SELECT last_checked FROM existing_checked WHERE repo=?", (repo,)).fetchone()
                    if row and datetime.fromisoformat(row[0]) > cutoff:
                        continue
                    con.execute("INSERT OR REPLACE INTO existing_checked VALUES (?,?)", (repo, now_iso))
                elif con.execute("SELECT 1 FROM alerts WHERE repo=? LIMIT 1", (repo,)).fetchone():
                    continue
                todo.append(item)
            # fetch READMEs in parallel, then score
            with ThreadPoolExecutor(max_workers=R.RECHECK_WORKERS) as pool:
                readmes = list(pool.map(lambda it: R.fetch_readme(it["full_name"]), todo))
            for item, readme in zip(todo, readmes):
                c = handle_repo(con, item, kind, readme)
                if c:
                    found.append(c)
            con.commit()
    return found


# --------------------------------------------------------------------------------------------
# 2. People poller
# --------------------------------------------------------------------------------------------
_last_event_id = {}


def people_cycle(con):
    people = {w for w in R.WATCHLIST} | {row[0] for row in con.execute("SELECT login FROM watch_people")}
    found = []
    for login in sorted(people):
        r = gh_get(f"https://api.github.com/users/{login}/events/public", params={"per_page": 30})
        if not r:
            continue
        events = r.json()
        last = _last_event_id.get(login)
        _last_event_id[login] = events[0]["id"] if events else last
        if last is None:                                   # first look: remember position only
            continue
        for ev in events:
            if ev.get("id") == last:
                break
            c = R.extract(ev)
            if not c:
                continue
            score, hits = R.evaluate(c, con)
            if "WATCHLIST" not in hits:                    # event in someone else's repo: still report
                score += 100
                hits.append(f"watched person: {login}")
            c.update(score=score, signals=hits, tier="HIGH")
            if R.record_alert(con, c):
                found.append(c)
    con.commit()
    return found


# --------------------------------------------------------------------------------------------
# 3. Watchlist builder
# --------------------------------------------------------------------------------------------
def build_watchlist(con):
    now = datetime.now(timezone.utc).isoformat()
    added = 0
    for upstream in sorted(R.CHAIN_UPSTREAMS):
        r = gh_get(f"https://api.github.com/repos/{upstream}/contributors",
                   params={"per_page": CONTRIBUTORS_PER_CHAIN})
        if not r:
            continue
        for person in r.json():
            login = (person.get("login") or "").lower()
            if login and not login.endswith("[bot]") and person.get("type") == "User":
                cur = con.execute("INSERT OR IGNORE INTO watch_people VALUES (?,?,?)",
                                  (login, f"contributor of {upstream}", now))
                added += cur.rowcount
    for (repo,) in con.execute("SELECT DISTINCT repo FROM alerts WHERE tier='HIGH'").fetchall():
        owner = repo.split("/")[0].lower()
        cur = con.execute("INSERT OR IGNORE INTO watch_people VALUES (?,?,?)", (owner, f"owner of {repo}", now))
        added += cur.rowcount
    con.commit()
    total = con.execute("SELECT COUNT(*) FROM watch_people").fetchone()[0]
    print(f"watchlist: +{added}, total {total} people/orgs")


# --------------------------------------------------------------------------------------------
def main():
    if not R.GITHUB_TOKEN:
        sys.exit("GITHUB_TOKEN is required for the realtime daemon.")
    con = R.db_connect()
    last_people = 0.0
    last_build = None
    prev_start = None
    while True:
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if last_build != today:
            build_watchlist(con)
            last_build = today

        # Window = from the start of the previous cycle (minus a margin) to now, so consecutive
        # cycles always overlap, whatever a cycle takes. First cycle looks SEARCH_WINDOW_MIN back.
        cycle_start = datetime.now(timezone.utc)
        since = (prev_start - timedelta(minutes=5)) if prev_start else cycle_start - timedelta(minutes=SEARCH_WINDOW_MIN)
        found = search_cycle(con, since, cycle_start)
        R.send(found)
        prev_start = cycle_start
        took = (datetime.now(timezone.utc) - cycle_start).total_seconds()
        print(f"{datetime.now(timezone.utc):%H:%M} search cycle {since:%H:%M}-{cycle_start:%H:%M}: {len(found)} alerts in {took:.0f}s")

        if time.time() - last_people >= PEOPLE_INTERVAL_MIN * 60:
            found = people_cycle(con)
            R.send(found)
            last_people = time.time()
            print(f"{datetime.now(timezone.utc):%H:%M} people cycle: {len(found)} alerts")

        if "--once" in sys.argv:
            break


if __name__ == "__main__":
    main()
