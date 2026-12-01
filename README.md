# Web4 Radar

**Like [GitHub Radar](https://github.com/teihamza415-dev/my-github-discord), but aimed at the
generation AFTER blockchain: web4, deterministic state machines, ledgerless ledger-like systems.**

Goal: **be alerted at the earliest moment a post-blockchain "web4" project became findable on
GitHub** — whole new concepts that are ledger-based without being blockchains: deterministic
state machines (e.g. [DSM](https://www.deterministicstatemachine.org/)), ledgerless and
blockchain-free systems, sovereign identity, formally verified protocols, agent economies.
Noise is acceptable; a missed project is not. Clicking an alert title opens the project.

## What makes it find web4 projects

Everything from the proven radar engine (GH Archive hourly sweep + Search API every 5 minutes +
watchlist of known builders), **plus a web4 vocabulary** the old bot does not have:

| Signal group | Weight | Catches |
|---|---|---|
| `web4-core` | +4 | web4 / web 4.0, deterministic state machine, **ledgerless**, blockchain-free, "no global consensus", consensusless |
| `state-machine-core` | +3 | replicated state machines, guarded command/constraint models, FSM/statecharts, deterministic execution |
| `novel-ledger` | +3 | mutual credit, zero-sum transfers, relationship-local state, offline payments, CRDTs, event sourcing, gasless / validatorless / no mempool |
| `formal-proof` | +3 | TLA+, Lean 4, Coq, Isabelle, model checking, machine-checked proofs, inductive invariants |
| `sovereign-identity` | +2 | self-sovereign identity, DIDs, verifiable credentials, edge verification, agent economies, x402 / L402, M2M micropayments, mesh/Bluetooth payments |

Verified against the motivating case: scoring the README of
[deterministicstatemachine/dsm](https://github.com/deterministicstatemachine/dsm) with this
vocabulary yields **score 36** (HIGH tier needs 6), caught by `web4-core` ("Deterministic State
Machine", "no global consensus"), `state-machine-core`, `novel-ledger` ("Tripwire", "offline
payment") and `formal-proof` ("TLA+") — in ADDITION to the classic signals it shares
(post-quantum crypto, sparse Merkle trees, double-spend, hash chains).

Forks of web4 upstreams (`deterministicstatemachine/dsm`, `holochain`, `automerge`, `orbitdb`,
`actyx`) are instant alerts, and `deterministicstatemachine` is on the daily-built watchlist.

## Two programs, two workflows — runs 100% on GitHub

| Workflow | Schedule | Program |
|---|---|---|
| `.github/workflows/github_realtime.yml` | every 5 minutes | one `web4_radar.py --once` search cycle (Search API, watched people) |
| `.github/workflows/github_radar.yml` | hourly | full `web4_radar.py` pass (GH Archive, re-checks, revivals) |

The bot's memory (`web4_radar.db`) is kept on the `web4-radar-state` branch automatically, so
it never alerts the same project twice.

## Setup

1. Push this folder to a **public** GitHub repository (public = Actions minutes are unlimited).
2. Add repo secrets (*Settings → Secrets and variables → Actions*):
   - `DISCORD_WEBHOOK_HIGH` — webhook of your `#web4-high` channel
   - `DISCORD_WEBHOOK_ALL` — webhook of your `#web4-all` channel
   - `GH_SEARCH_TOKEN` — fine-grained PAT, public repos read-only (strongly recommended)
3. *Actions → Web4 Radar realtime → Run workflow* once to start immediately.
4. Optional: run the labeling UI anywhere Python runs — `pip install -r requirements.txt && DASHBOARD_ADMIN_PASSWORD=... python3 dashboard.py` (reads `web4_radar.db`; fetch the latest copy from the `web4-radar-state` branch).

Every repo ever seen is stored in the database, so you can re-scan history with improved rules:
`python3 web4_radar.py --rescan`.
