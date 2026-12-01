# GitHub Radar v2 (recall-first)

Goal: **be alerted at the earliest moment a digital-economy project became findable on GitHub,
and never miss one.** Noise is acceptable and can be filtered later; a missed project is not.
Clicking an alert title in Discord opens the project.

## Two programs, three layers

| Layer | Program | Delay | What it does |
|---|---|---|---|
| **Fastest** | `github_realtime.py` (runs continuously) | **minutes** | GitHub Search API over the last minutes: new repos **and old repos that just changed**, matching a broad vocabulary in name, description, topics or **README**; plus constant polling of watched people |
| **Content** | `github_radar.py` (hourly) | ~1-2 h | When an empty repo gets its first push, its README is checked immediately (no 24h wait) |
| **Completeness** | `github_radar.py` (hourly) | ~1-2 h | Every public GitHub event from GH Archive: forks, tags, releases, commits, everything |

**Watched people** are built automatically every day: top contributors of ~60 known chains and
the owner of every HIGH alert. Anything they do on GitHub is a HIGH alert. (On Proxima's first
day, the author was a former IOTA researcher; this is the earliest signal of all.)

Both programs share the same database and never post the same repo twice for the same event.

### Why not a true real-time stream?
GitHub offers no public stream of all events. Its public events API returns only a small
sample. The Search API (indexed within minutes) plus GH Archive (complete, ~1-2h) is the
fastest complete combination available to anyone.

## What it watches

It reads **every public GitHub event** from GH Archive (one file per hour):

| Trigger | Catches |
|---|---|
| **NEW REPO** / **MADE PUBLIC** | New projects, and private repos opened at launch |
| **RELEASE** / **TAG** | Any repo shipping a version, including tags without a formal release |
| **CHAIN FORK** | Forks of ~60 known chains (Bitcoin, Monero, Kaspa, Ethereum, Cosmos...) |
| **COMMITS** | Commit messages like "add genesis block", "mainnet params" |
| **README re-checks** | Every new repo again after 24h and after 7 days (projects often start empty) |
| **ACTIVE AGAIN** | **Old repos that wake up** (Proxima case): any push/tag/release with even a weak signal triggers a README check; the bot also measures the gap between the last two commits and flags `REVIVED after N days` |
| **Daily sweep** | GitHub Search API over yesterday's new repos, catching anything GH Archive dropped |

Every new/public repo is stored in the database (`all_repos`), so you can re-scan history
with improved rules: `python3 github_radar.py --rescan`.

The vocabulary covers blockchain terms, the universal elements of any digital economy
(transfers, double-spend protection, ecash, settlement, stablecoins...), mining and PoW
algorithms, ZK and post-quantum cryptography, compute economies, and words in Chinese,
Japanese, Korean, Russian, Ukrainian, Spanish, Portuguese, Turkish, Vietnamese and Indonesian.

## Two tiers

- **HIGH** (red): strong evidence. Score ≥ `HIGH_THRESHOLD` with a strong signal or two medium ones.
- **ALL** (grey): any signal at all. Expect a lot of noise here; that's intentional.

Use two Discord channels so noise never buries the important alerts:
`DISCORD_WEBHOOK_HIGH` and `DISCORD_WEBHOOK_ALL`. With only one webhook, both tiers go there.
Set `SEND_ALL_TIER=0` to keep the ALL tier only in the database.

## Setup

### Run entirely on GitHub (no other host needed)

This repo ships two GitHub Actions workflows that run the whole bot on GitHub's own machines — nothing to install or host anywhere else:

| Workflow | Schedule | Program |
|---|---|---|
| `.github/workflows/github_realtime.yml` | every 5 minutes | one `github_realtime.py --once` search cycle |
| `.github/workflows/github_radar.yml` | hourly | one full `github_radar.py` pass |

The bot's memory (`github_radar.db`) is stored on the `github-radar-state` branch automatically, so it never alerts the same project twice.

1. Push this folder to a GitHub repository.
2. Add repo secrets (*Settings → Secrets and variables → Actions*):
   - `DISCORD_WEBHOOK_HIGH` — webhook of your `#radar-high` channel
   - `DISCORD_WEBHOOK_ALL` — webhook of your `#radar-all` channel
   - `GH_SEARCH_TOKEN` — fine-grained PAT, public repos read-only (strongly recommended: the built-in Actions token is heavily rate-limited)
3. *Actions → GitHub Radar realtime → Run workflow* once to start immediately; afterwards both schedules run by themselves.

Notes: GitHub can delay scheduled runs by a few minutes; the realtime cycle's `SEARCH_WINDOW_MIN=30` overlap covers that, so no project is missed. Both workflows share one concurrency group, so they queue instead of touching the database at the same time. The `dashboard.py` web UI is optional — run it anywhere you like (`DASHBOARD_PORT=8080 python3 dashboard.py`); it only reads the database.

### Manual / VPS setup (alternative)



1. Python 3.10+, then `pip install -r requirements.txt`
2. Create two Discord channels (e.g. `#radar-high`, `#radar-all`), and a webhook in each:
   channel → *Edit Channel* → *Integrations* → *Webhooks* → *New Webhook* → *Copy Webhook URL*
3. **GitHub token (strongly recommended):** GitHub → *Settings* → *Developer settings* →
   *Personal access tokens* → *Fine-grained*, public repos read-only. Without it the daily
   sweep, structure checks and revival detection are disabled or very limited.
4. Test: `DRY_RUN=1 GITHUB_TOKEN=... python3 github_radar.py`
5. Hourly job, cron (`crontab -e`):
   ```cron
   15 * * * * cd /path/to/github_radar && DISCORD_WEBHOOK_HIGH="https://discord.com/api/webhooks/..." DISCORD_WEBHOOK_ALL="https://discord.com/api/webhooks/..." GITHUB_TOKEN="github_pat_..." /usr/bin/python3 github_radar.py >> radar.log 2>&1
   ```

6. **Realtime daemon** (needs `GITHUB_TOKEN`), as a systemd service so it restarts on failure.
   Create `/etc/systemd/system/github-realtime.service`:
   ```ini
   [Unit]
   Description=GitHub Radar realtime
   After=network-online.target

   [Service]
   WorkingDirectory=/path/to/github_radar
   Environment=DISCORD_WEBHOOK_HIGH=https://discord.com/api/webhooks/...
   Environment=DISCORD_WEBHOOK_ALL=https://discord.com/api/webhooks/...
   Environment=GITHUB_TOKEN=github_pat_...
   ExecStart=/usr/bin/python3 github_realtime.py
   Restart=always
   RestartSec=30

   [Install]
   WantedBy=multi-user.target
   ```
   then `sudo systemctl daemon-reload && sudo systemctl enable --now github-realtime`
   and follow it with `journalctl -u github-realtime -f`.
   Quick test of one cycle: `DRY_RUN=1 GITHUB_TOKEN=... python3 github_realtime.py --once`

## Dashboard (shareable web page)

`dashboard.py` shows everything the radar found as a web page. Discord becomes optional: leave
the webhook variables empty and use only the page.

- Anyone with the link can browse findings (or set a view password to restrict it)
- Only you, signed in as admin, can label findings **Valid / Watch / Noise**; noise is hidden by default
- Click a finding to open it on GitHub
- Filters (strong only, event type, labels), search, sort by score, a 24-hour activity strip,
  "Every new repo" tab with all stored repos, new findings since your last visit highlighted
- Refreshes itself every minute; works on phones; light and dark mode

Run it on the same server as the radar (standard library only):
```bash
DASHBOARD_ADMIN_PASSWORD="choose-a-strong-password" python3 dashboard.py
```
Then open `http://SERVER_IP:8080`. As a systemd service, copy the realtime unit above,
change `ExecStart` to `/usr/bin/python3 dashboard.py` and add
`Environment=DASHBOARD_ADMIN_PASSWORD=...`.

| Variable | Default | Meaning |
|---|---|---|
| `DASHBOARD_ADMIN_PASSWORD` | – | Your password for labeling (without it, labeling is off) |
| `DASHBOARD_VIEW_PASSWORD` | – | Empty = public link; set it to require a password for viewers |
| `DASHBOARD_PORT` | 8080 | Port |
| `DASHBOARD_TITLE` | Repo radar | Page title |

### Sharing it with others for free

The page runs on your own server, so sharing costs nothing extra. Two free ways to give people
a proper `https://` link:

1. **Cloudflare Tunnel** (free, no open ports, works even from a home computer):
   install `cloudflared`, then `cloudflared tunnel --url http://localhost:8080` prints a public
   `https://...trycloudflare.com` link. For a permanent link with your own domain, create a named
   tunnel in the free Cloudflare dashboard.
2. **Caddy** (free HTTPS on your VPS, needs a domain pointing to the server):
   `caddy reverse-proxy --from radar.yourdomain.com --to localhost:8080`

Without either, `http://SERVER_IP:8080` works too, but without HTTPS (passwords are then sent
unencrypted), so use one of the two above if you set passwords.

## Realtime settings

| Variable | Default | Meaning |
|---|---|---|
| `SEARCH_PER_MIN` | 25 | Search API calls per minute (GitHub limit is 30) |
| `SEARCH_WINDOW_MIN` | 15 | Look-back of the very first cycle; later cycles always overlap the previous one |
| `PEOPLE_INTERVAL_MIN` | 10 | How often watched people are polled |
| `REALTIME_CORE_PER_HOUR` | 2500 | Core-API budget of the daemon (leave room for the hourly job; total limit 5000/h per token) |
| `CONTRIBUTORS_PER_CHAIN` | 100 | Contributors added per known chain |

The Search API returns at most 1000 results per query; the daemon automatically splits a time
window into smaller pieces whenever a query would exceed that, so nothing is cut off. A search
cycle over all terms takes several minutes; the next cycle always starts its window before the
previous one began, so there are no gaps.

## Hourly settings

| Variable | Default | Meaning |
|---|---|---|
| `HIGH_THRESHOLD` | 6 | Score for the HIGH tier |
| `ALL_THRESHOLD` | 1 | Score for the ALL tier (1 = any signal) |
| `SEND_ALL_TIER` | 1 | 0 = don't post ALL tier to Discord |
| `STORE_ALL_REPOS` | 1 | Store every new repo for later re-scans |
| `RECHECK_ALL_NEW` | 1 | Re-check even zero-signal new repos with their README |
| `RECHECK_FIRST_HOURS` / `RECHECK_SECOND_DAYS` | 24 / 7 | When README re-checks happen |
| `RECHECK_PER_RUN` / `RECHECK_WORKERS` | 15000 / 24 | README fetch capacity per run |
| `EXISTING_RECHECK_DAYS` | 30 | Min gap between README checks of the same old repo |
| `DORMANT_DAYS` | 90 | Commit gap that counts as "revived" |
| `API_CALLS_PER_RUN` | 3000 | GitHub API budget per run (limit 5000/hour) |
| `MAX_CATCHUP_HOURS` | 48 | Catch-up window after downtime |
| `SKIP_MISSING_AFTER_HOURS` | 12 | Skip hours GH Archive never published (sweep covers them) |
| `DRY_RUN` | 0 | 1 = print instead of posting |

Edit `WATCHLIST` (people/orgs always reported) and `CHAIN_UPSTREAMS` (chains whose forks
are reported) at the top of `github_radar.py`.

## Known limits

- Only GitHub. Projects hosted elsewhere need the other bots.
- A repo with **no text at all** (generic name, no description, no README, no meaningful
  commits, unknown author) can't be recognized by anyone until it gets content; the bot checks
  it again the moment its first content arrives, and after 24h and 7 days.
- Both programs share one token's limits (5000 core calls/hour). If logs show rate-limit waits,
  lower `REALTIME_CORE_PER_HOUR` or `API_CALLS_PER_RUN`.
- Private repos, and repos deleted within the hour, are invisible.
- **README backlog:** with `RECHECK_ALL_NEW=1` the bot queues every new repo. If the log shows
  a growing `backlog`, raise `RECHECK_PER_RUN`/`RECHECK_WORKERS` or move the bot to a stronger
  server; repos with signals and org repos are always checked first.
- GitHub may change what GH Archive event payloads contain (e.g. commit messages in pushes).
  If commit messages disappear, README checks and the daily sweep still cover new repos.
- The database grows by roughly tens of MB per day with `STORE_ALL_REPOS=1`.

## Auditing a miss

```bash
sqlite3 github_radar.db "SELECT * FROM all_repos WHERE repo LIKE '%name%';"
sqlite3 github_radar.db "SELECT * FROM alerts WHERE repo LIKE '%name%';"
```
- In `all_repos` with score 0 → it had no signal anywhere: add a word to `SIGNALS` or the
  owner to `WATCHLIST`, then run `--rescan`.
- Not in `all_repos` → it's an old repo (check `alerts` for ACTIVE AGAIN) or it was never on GitHub.

Local test file: `python3 github_radar.py --file sample.json.gz`
