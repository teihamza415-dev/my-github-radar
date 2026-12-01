#!/usr/bin/env python3
"""
Web4 Radar v2 - recall-first discovery of post-blockchain / ledger-like digital economies on GitHub
(deterministic state machines, ledgerless systems, sovereign identity, formal-verified protocols).

Design principle: NEVER MISS A PROJECT. Noise is acceptable (it can be filtered later),
a missed project is not. So the bot:

  * reads EVERY public GitHub event from GH Archive (one file per hour), not keyword searches
  * reacts to: new repos, repos made public, releases, tags, forks of known chains, and
    commit messages (pushes)
  * stores EVERY new/public repo in the database, so history can be re-scanned later with
    better rules (python github_radar.py --rescan)
  * re-checks new repos with their README after 24h and again after 7 days
  * runs a daily safety-net sweep through the GitHub Search API, because GH Archive can drop
    events
  * posts to Discord in two tiers: HIGH (strong evidence) and ALL (any signal at all)

Universal elements of every digital economy (from the backtest over 29 projects of every
type: PoW, PoS, DAG, hashgraph, block-lattice, ecash, agent-centric, DSM, DeFi, L2...):
a transferable unit of value, transfer rules, and double-spend protection. Their vocabulary
is part of the signal set below, in addition to blockchain-specific terms.
"""

import gzip
import io
import json
import os
import re
import sqlite3
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import requests

# ============================================================================================
# Configuration (environment variables)
# ============================================================================================
DISCORD_WEBHOOK_HIGH = os.environ.get("DISCORD_WEBHOOK_HIGH") or os.environ.get("DISCORD_WEBHOOK_URL", "")
DISCORD_WEBHOOK_ALL = os.environ.get("DISCORD_WEBHOOK_ALL", "")   # if empty, ALL-tier goes to HIGH webhook
GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "")
DB_PATH = os.environ.get("RADAR_DB", "web4_radar.db")

HIGH_THRESHOLD = int(os.environ.get("HIGH_THRESHOLD", "6"))   # strong evidence
ALL_THRESHOLD = int(os.environ.get("ALL_THRESHOLD", "1"))     # any signal at all -> reported
SEND_ALL_TIER = os.environ.get("SEND_ALL_TIER", "1") == "1"   # set 0 to keep ALL-tier only in the DB
STORE_ALL_REPOS = os.environ.get("STORE_ALL_REPOS", "1") == "1"

RECHECK_FIRST_HOURS = int(os.environ.get("RECHECK_FIRST_HOURS", "24"))
RECHECK_SECOND_DAYS = int(os.environ.get("RECHECK_SECOND_DAYS", "7"))
RECHECK_PER_RUN = int(os.environ.get("RECHECK_PER_RUN", "15000"))
RECHECK_WORKERS = int(os.environ.get("RECHECK_WORKERS", "24"))
RECHECK_ALL_NEW = os.environ.get("RECHECK_ALL_NEW", "1") == "1"   # re-check even zero-signal repos (capacity permitting)

IMMEDIATE_CHECKS_PER_RUN = int(os.environ.get("IMMEDIATE_CHECKS_PER_RUN", "20000"))  # first-content checks per hour
EXISTING_RECHECK_DAYS = int(os.environ.get("EXISTING_RECHECK_DAYS", "30"))   # min gap between README checks of an old repo
DORMANT_DAYS = int(os.environ.get("DORMANT_DAYS", "90"))                     # gap that counts as "revived"
API_CALLS_PER_RUN = int(os.environ.get("API_CALLS_PER_RUN", "3000"))         # GitHub API budget per run (limit is 5000/h)

MAX_CATCHUP_HOURS = int(os.environ.get("MAX_CATCHUP_HOURS", "48"))
SKIP_MISSING_AFTER_HOURS = int(os.environ.get("SKIP_MISSING_AFTER_HOURS", "12"))
DRY_RUN = os.environ.get("DRY_RUN", "0") == "1"

GHARCHIVE_URL = "https://data.gharchive.org/{date}-{hour}.json.gz"

# Accounts whose every event is reported in the HIGH tier. Add people with a track record.
WATCHLIST = {w.lower() for w in {
    "lunfardo314", "qubic", "nazar-pc", "hellas-ai", "discretecoin", "blocknetprivacy", "zad112",
    "zpalmtree", "monero-oxide", "kaspanet", "commonwarexyz", "deterministicstatemachine",
    "neptune-crypto", "triton-vm", "QubitorNetwork", "Mercatura-Core", "DendraNetwork", "automerge", "activitypods", "spruceid",
}}

# Upstream chains: a fork of any of these is reported (many new coins start as forks).
CHAIN_UPSTREAMS = {u.lower() for u in {
    "bitcoin/bitcoin", "litecoin-project/litecoin", "dogecoin/dogecoin", "monero-project/monero",
    "kaspanet/rusty-kaspa", "kaspanet/kaspad", "zcash/zcash", "ethereum/go-ethereum",
    "etclabscore/core-geth", "paradigmxyz/reth", "cosmos/cosmos-sdk", "cometbft/cometbft",
    "paritytech/polkadot-sdk", "paritytech/substrate", "RavenProject/Ravencoin", "dashpay/dash",
    "firoorg/firo", "MimbleWimbleCoin/mwc-node", "mimblewimble/grin", "nanocurrency/nano-node",
    "turtlecoin/turtlecoin", "bytecoin-org/bytecoin", "seredat/karbowanec", "Karbovanets/karbo",
    "opentensor/subtensor", "nervosnetwork/ckb", "Chia-Network/chia-blockchain", "algorand/go-algorand",
    "solana-labs/solana", "anza-xyz/agave", "aptos-labs/aptos-core", "MystenLabs/sui",
    "ElementsProject/elements", "BTCGPU/BTCGPU", "Bitcoin-ABC/bitcoin-abc", "bitcoin-sv/bitcoin-sv",
    "decred/dcrd", "btcsuite/btcd", "LayerTwo-Labs/bip300301_enforcer", "qubic/core",
    "neptune-crypto/neptune-core", "cashubtc/nutshell", "fedimint/fedimint", "holochain/holochain",
    "iotaledger/iota", "hashgraph/hedera-services", "stellar/stellar-core", "XRPLF/rippled",
    "vechain/thor", "tronprotocol/java-tron", "EOSIO/eos", "AntelopeIO/leap", "tezos/tezos",
    "input-output-hk/cardano-node", "IntersectMBO/cardano-node", "filecoin-project/lotus",
    "ArweaveTeam/arweave", "zcash/librustzcash", "ZcashFoundation/zebra", "lightningnetwork/lnd", "deterministicstatemachine/dsm", "holochain/holochain",
    "automerge/automerge", "orbitdb/orbitdb", "lightninglabs/lightning-loop", "actyx/actyx",
}}

# ============================================================================================
# Signal vocabulary. Recall first: generous patterns, generous weights.
# ============================================================================================
SIGNALS = [
    # --- launch stages (incl. unconventional wording) ---
    (3, "launch-stage", r"\b(mainnet|main-net|testnet|test-net|devnet|incentivi[sz]ed|pre-?launch|genesis\s+(block|state|config)|take[\s-]?[0-9]\b|chain\s+reset|network\s+reset|ledger\s+(erased|reset)|relaunch|hard[\s-]?fork|soft[\s-]?fork|airdrop|tge\b|token\s+generation)"),
    # --- ledger / consensus / network types ---
    (3, "ledger-core", r"\b(blockchain|block-?chain|distributed\s+ledger|dlt\b|layer[\s-]?[123]\b|\bl[123]\b|consensus|utxo|blockdag|block-?dag|block-?lattice|hashgraph|dag[\s-]?based|\bdag\b|sequencer|full[\s-]?node|light[\s-]?client|bft\b|byzantine|nakamoto|ghostdag|tendermint|rollup|state\s+channel|payment\s+channel|sidechain|side-chain|parachain|shard(ing)?)"),
    # --- universal digital-economy elements (from the backtest) ---
    (2, "economy-core", r"\b(double[\s-]?spend\w*|nullifier|key[\s-]?image|spent\s+(outputs?|set|secrets?|proofs?)|ecash|e-cash|chaumian|blind(ed)?\s+signatures?|bearer\s+(token|asset|transfer)|mint\s+(quote|keyset)|keyset|settlement|ledger|unit\s+of\s+account|digital\s+(asset|currency|money|cash|economy)|stablecoin|stable-coin|cbdc)"),
    (1, "economy-weak", r"\b(transfer|balance|spend|redeem|issuance|issuer|treasury|escrow|liquidity|amm\b|dex\b|swap|vault|collateral|oracle|bridge|staking|stake|slashing|delegat\w+|dao\b|governance|nft\b|wallet|payment|credit|reputation|reward)"),
    # --- money / incentives ---
    (3, "incentives", r"\b(cryptocurrency|crypto-?currency|crypto\b|coin\b|coins\b|cash\b|tokenomics|native\s+(token|coin|asset)|token\s+(supply|holders|economics|distribution|sale|launch)|max(imum)?\s+supply|block\s+reward|block\s+subsidy|halving|emission|premine|pre-mine|fair\s+launch|tail\s+emission|web3|defi\b|de-fi|depin\b)"),
    # --- mining / work ---
    (3, "mining", r"\b(proof[\s-]?of[\s-]?\w+|pouw|\bpow\b|\bpos\b|\bpoa\b|\bpot\b|miner|mining|stratum|mining\s+pool|hashrate|hash\s+rate|asic|gpu\s+mining|cpu\s+mining|useful\s+work|computors?)"),
    # --- known PoW algorithms and families ---
    (3, "pow-algorithm", r"\b(randomx|argon2(id)?|kheavyhash|heavyhash|equihash|cuckoo(cycle)?|ethash|etchash|kawpow|progpow|yespower|yescrypt|scrypt|sha-?256d|x11|x16r|cryptonight|verushash|autolykos|octopus|firopow|ghostrider|matmul|qhash|blake3\s*pow|tensor\s*(pow|hash))"),
    # --- cryptography that usually means a new chain or asset system ---
    (2, "pq-crypto", r"\b(post[\s-]?quantum|quantum[\s-]?(resistant|safe|secure|proof)|ml-?dsa|ml-?kem|dilithium|kyber|falcon|sphincs\+?|slh-?dsa|lattice[\s-]?based|xmss|lamport|winternitz)"),
    (2, "zk-crypto", r"\b(zk-?stark|zk-?snark|zkvm|zk-?vm|\bstark\b|\bsnark\b|plonk|halo2|groth16|bulletproofs?|ring\s+signatures?|clsag|fcmp\+*|stealth\s+address|zero[\s-]?knowledge|\bzkp?\b|vdf|verifiable\s+(delay|random)|\bvrf\b|mpc\b|threshold\s+signatures?|frost\b|musig)"),
    (1, "crypto-primitive", r"\b(secp256k1|ed25519|schnorr|ecdsa|\bbls\b|merkle|patricia|sparse\s+merkle|state\s+root|hash[\s-]?chain|commitment|poseidon|keccak|blake2|blake3)"),
    # --- chain frameworks / known codebases ---
    (2, "chain-framework", r"\b(bitcoin|monero|kaspa|litecoin|dogecoin|cryptonote|ethereum|\bevm\b|solidity|substrate|polkadot|cosmos[\s-]?sdk|cometbft|reth|geth|core-?geth|solana|avalanche|zcash|ravencoin|bittensor|subtensor|commonware|cardano|algorand|stellar|ripple|xrpl|tezos|near\b|aptos|sui\b|move\s+language|cairo|starknet|optimism|arbitrum|base\s+chain|lightning|taproot|ordinals|runes|nostr|holochain|iota|hedera|nano\b|qubic|mimblewimble)"),
    # --- typical artifacts ---
    (2, "artifacts", r"\b(block\s+explorer|explorer|daemon|rpc\s+node|chainparams|genesis|faucet|whitepaper|white\s+paper|litepaper|smart\s+contracts?|virtual\s+machine|\bvm\b|node\s+operator|validator|seed\s+nodes?|bootstrap\s+nodes?|chain[\s_-]?id|network\s+id)"),
    # --- AI / compute economies ---
    (2, "compute-economy", r"\b(decentrali[sz]ed\s+(compute|inference|ai|gpu|storage|cloud|network)|gpu\s+marketplace|compute\s+marketplace|verifiable\s+(inference|compute|ai)|proof\s+of\s+(inference|compute|storage|space|training))"),
    # --- WEB4: post-blockchain ledger-like systems (deterministic state machines, ledgerless
    #     ledgers, novel coordination primitives) ---
    (4, "web4-core", r"\b(web4|web\s*4\.0|deterministic\s+state\s+machine|deterministic\s+state\s+coordination|ledgerless|ledger\s*[-]?less|blockchain\s*[-]?(free|less)|without\s+(a\s+)?blockchain|no\s+global\s+consensus|consensusless|leaderless\s+replication|global\s+ledger\s+[-a-z]*\s*(not\s+|no\s+)?(needed|required|exists))"),
    (3, "state-machine-core", r"\b(state\s+machine\s+replication|replicated\s+state\s+machine|deterministic\s+(execution|state|transition\w*|replication|protocol|system)|guarded\s+(command|constraint|model|linear)|state\s+transition\s+(system|function|property|rule)|mealy\s+machine|moore\s+machine|statechart|finite\s+state\s+machine|\bfsm\b|formal\s+state\s+model|adjacency\s+(graph|chain|check))"),
    (3, "novel-ledger", r"\b(mutual\s+credit|mutual\s+settlement|zero\s*[-]?sum\s+(transfer|balance|payment)|relationship\s*[-]?(local|specific)|local\s*[-]?first|offline\s+(payment|transaction|settlement|transfer)|bearer\s+(payment|note)|hash\s+chain\s+ledger|append\s*[-]?only\s+log|event\s+sourcing|double\s*[-]?spend\s+(prevention|protection|refused|blocked)\s+as\s+a\s+state|tripwire|conflict\s*[-]?(free|resolution)|\bcrdt\b|conflict[-]free\s+replicated|causal\s+(ordering|consistency)|partial\s+order|no\s+mempool|no\s+gas|gasless|validatorless|sequencerless|no\s+validators|without\s+validators|no\s+miners)"),
    (3, "formal-proof", r"\b(\btla\+?\b|\blean\s*4\b|\blean\b\s+(proof|theorem|kernel)|\bcoq\b|\bisabelle\b|\bagda\b|model\s+checking|theorem\s+prover|machine[-]checked|formally\s+verified|formal\s+(verification|specification|model|invariant)|inductive\s+invariant|kernel[-]checked|falsification\s+(suite|test)|\bsmt\b|proof\s+automation)"),
    (2, "sovereign-identity", r"\b(self\s*[-]?sovereign|sovereign\s+(identity|finance|state)|decentrali[sz]ed\s+identity|\bdid\b|verifiable\s+credentials?|edge\s+(verification|validated|validation)|peer\s*[-]?to\s*[-]?peer\s+verification|device\s*[-]?local|per\s*[-]?device|zero\s+knowledge\s+free|agent\s+(economy|payment|to\s+agent)|machine\s*[-]?to\s*[-]?machine|\bm2m\b|micropayments?|agentic\s+web|autonomous\s+agents?|x402|l402|payment\s+required\s+protocol|mesh\s+(network|payment)|bluetooth\s+(payment|pay))"),
    # --- non-English vocabulary (Chinese, Japanese, Korean, Russian, Ukrainian, Spanish,
    #     Portuguese, Turkish, Vietnamese, Indonesian) ---
    (6, "multilingual", r"(区块链|區塊鏈|挖矿|挖礦|矿池|礦池|主网|主網|测试网|測試網|代币|代幣|钱包|錢包|共识|共識|公链|公鏈|加密货币|加密貨幣|创世|創世|ブロックチェーン|マイニング|メインネット|テストネット|暗号資産|仮想通貨|ウォレット|블록체인|채굴|메인넷|테스트넷|암호화폐|지갑|토큰|блокчейн|майнинг|майнер|майнінг|криптовалют|токен|кошел[её]к|гаманець|мейннет|тестнет|консенсус|cadena\s+de\s+bloques|criptomoneda|minería|billetera|cadeia\s+de\s+blocos|criptomoeda|mineração|carteira|kripto\s*para|madencilik|cüzdan|tiền\s+điện\s+tử|đào\s+coin|ví\s+điện\s+tử|uang\s+kripto|penambangan|dompet\s+kripto)"),
]

ASSET_PATTERNS = re.compile(
    r"(node|daemon|miner|wallet|validator|[a-z0-9]+d[-_.](linux|win|mac|darwin)|[-_]qt[-_.]|"
    r"cli[-_.](linux|win)|\.apk$|(linux|windows|win64|darwin|macos)[-_.]?(x86_64|amd64|arm64|aarch64))",
    re.IGNORECASE,
)

# Negative signals only LOWER the score; they never block (recall first).
NEGATIVE = [
    (-2, "anti-bot-pow", r"\b(anti-?bot|captcha|hashcash|bot\s+protection|ddos\s+protection|anti-?spam|rate[\s-]?limit\w*)"),
    (-1, "list-or-learning", r"\b(awesome-|awesome\s+list|tutorial|course|homework|assignment|bootcamp|practice|exercise|my\s+first|todo\s+app|leetcode|portfolio\s+website)"),
    (-2, "mirror", r"\b(mirror\s+of|chromium|linux\s+kernel|android\s+source|aosp)"),
]

STRONG = {"launch-stage", "ledger-core", "incentives", "mining", "pow-algorithm", "multilingual", "WATCHLIST", "chain-fork", "web4-core", "state-machine-core", "novel-ledger", "formal-proof"}
MEDIUM = {"economy-core", "pq-crypto", "zk-crypto", "chain-framework", "artifacts", "compute-economy", "sovereign-identity"}

STRUCTURE_FILES = re.compile(
    r"^(genesis.*|chainparams.*|cryptonoteconfig\.h|consensus|ledger|p2p|miner|mining|wallet|node|"
    r"chain|blockchain|validator|sequencer|pow|explorer|stratum|contracts|programs|pallets|x|"
    r"mint|keyset|tokenomics.*|whitepaper.*)$",
    re.IGNORECASE,
)
STRUCTURE_DEPS = re.compile(
    r"(libp2p|cometbft|tendermint|cosmos-sdk|substrate|frame-support|sp-runtime|reth|alloy|ethers|"
    r"web3|viem|anchor-lang|solana-program|curve25519-dalek|ed25519-dalek|k256|secp256k1|bulletproofs|"
    r"arkworks|ark-ff|halo2|plonky|winterfell|risc0|sp1|randomx|argon2|liboqs|pqcrypto|commonware|"
    r"go-ethereum|btcd|monero|bitcoin|openzeppelin|hardhat|foundry|cashu|fedimint|lightning|ldk)",
    re.IGNORECASE,
)

COMPILED = [(w, n, re.compile(p, re.IGNORECASE)) for w, n, p in SIGNALS]
COMPILED_NEG = [(w, n, re.compile(p, re.IGNORECASE)) for w, n, p in NEGATIVE]


# ============================================================================================
# Database
# ============================================================================================
def db_connect():
    con = sqlite3.connect(DB_PATH)
    con.executescript(
        """
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS processed_hours (hour TEXT PRIMARY KEY, processed_at TEXT, status TEXT);
        CREATE TABLE IF NOT EXISTS alerts (
            key TEXT PRIMARY KEY, repo TEXT, kind TEXT, tier TEXT, score INTEGER, signals TEXT,
            url TEXT, description TEXT, event_time TEXT, sent_at TEXT, valid INTEGER);
        CREATE TABLE IF NOT EXISTS all_repos (
            repo TEXT PRIMARY KEY, kind TEXT, is_org INTEGER, description TEXT, event_time TEXT,
            score INTEGER, signals TEXT);
        CREATE TABLE IF NOT EXISTS recheck (
            repo TEXT PRIMARY KEY, kind TEXT, description TEXT, event_time TEXT, priority INTEGER,
            due_at TEXT, stage INTEGER DEFAULT 0, done INTEGER DEFAULT 0);
        CREATE TABLE IF NOT EXISTS chain_forks (repo TEXT PRIMARY KEY, upstream TEXT, event_time TEXT);
        CREATE TABLE IF NOT EXISTS sweeps (day TEXT PRIMARY KEY, done_at TEXT);
        CREATE TABLE IF NOT EXISTS existing_checked (repo TEXT PRIMARY KEY, last_checked TEXT);
        CREATE TABLE IF NOT EXISTS content_checked (repo TEXT PRIMARY KEY, checked_at TEXT);
        CREATE TABLE IF NOT EXISTS watch_people (login TEXT PRIMARY KEY, reason TEXT, added_at TEXT);
        CREATE INDEX IF NOT EXISTS idx_recheck_due ON recheck(done, due_at, priority);
        """
    )
    return con


# ============================================================================================
# Scoring
# ============================================================================================
def score_text(text):
    score, hits = 0, []
    for w, name, rx in COMPILED:
        if rx.search(text):
            score += w
            hits.append(name)
    for w, name, rx in COMPILED_NEG:
        if rx.search(text):
            score += w
            hits.append(name)
    return score, hits


def tier_of(score, hits):
    """HIGH needs score >= HIGH_THRESHOLD and either a strong signal or two medium ones."""
    strong = bool(STRONG.intersection(hits)) or len(MEDIUM.intersection(hits)) >= 2
    if score >= HIGH_THRESHOLD and strong:
        return "HIGH"
    if score >= ALL_THRESHOLD:
        return "ALL"
    return None


def evaluate(c, con=None):
    score, hits = score_text(c["text"])
    if any(ASSET_PATTERNS.search(a) for a in c.get("assets", [])):
        score += 2
        hits.append("binary-assets")
    tag = c.get("tag", "")
    if tag and re.search(r"(^v?1\.0(\.0)?\b|mainnet|genesis|take|launch|testnet|beta)", tag, re.I):
        score += 1
        hits.append("milestone-tag")
    if c["owner"] in WATCHLIST or (con is not None and
            con.execute("SELECT 1 FROM watch_people WHERE login=?", (c["owner"],)).fetchone()):
        score += 100
        hits.append("WATCHLIST")
    if c.get("upstream"):
        score += 4
        hits.append("chain-fork")
    if "chain-fork" not in hits and con is not None and \
            con.execute("SELECT 1 FROM chain_forks WHERE repo=?", (c["repo"],)).fetchone():
        score += 4
        hits.append("chain-fork")
    return score, hits


# ============================================================================================
# Event extraction
# ============================================================================================
def _clean_name(repo):
    return repo.replace("-", " ").replace("_", " ").replace("/", " ").replace(".", " ")


def extract(event):
    etype = event.get("type")
    p = event.get("payload") or {}
    repo = (event.get("repo") or {}).get("name", "")
    if not repo:
        return None
    c = {
        "repo": repo, "owner": repo.split("/")[0].lower(), "url": f"https://github.com/{repo}",
        "event_time": event.get("created_at", ""), "description": "", "assets": [],
        "is_org": bool(event.get("org")), "text": _clean_name(repo),
    }
    if etype == "CreateEvent":
        ref_type = p.get("ref_type")
        if ref_type == "repository":
            c["kind"] = "NEW REPO"
            c["description"] = p.get("description") or ""
        elif ref_type == "tag":
            c["kind"] = f"TAG {p.get('ref') or ''}".strip()
            c["tag"] = p.get("ref") or ""
            c["description"] = p.get("description") or ""
        else:
            return None
    elif etype == "PublicEvent":
        c["kind"] = "MADE PUBLIC"
    elif etype == "ReleaseEvent" and p.get("action") in ("published", "released", "created"):
        rel = p.get("release") or {}
        c["tag"] = rel.get("tag_name") or ""
        c["kind"] = f"RELEASE {c['tag']}".strip()
        c["url"] = rel.get("html_url") or c["url"]
        c["description"] = (rel.get("name") or "") + " " + (rel.get("body") or "")[:3000]
        c["assets"] = [a.get("name", "") for a in rel.get("assets") or []]
    elif etype == "ForkEvent":
        forkee = p.get("forkee") or {}
        new_repo = forkee.get("full_name") or ""
        if repo.lower() not in CHAIN_UPSTREAMS or not new_repo:
            return None
        c.update({"repo": new_repo, "owner": new_repo.split("/")[0].lower(),
                  "url": f"https://github.com/{new_repo}", "kind": "CHAIN FORK", "upstream": repo,
                  "description": f"Fork of {repo}", "text": _clean_name(new_repo) + f" fork of {repo}"})
        return c
    elif etype == "PushEvent":
        msgs = [cm.get("message", "") for cm in (p.get("commits") or [])][:20]
        if not msgs:
            return None
        c["kind"] = "COMMITS"
        c["description"] = " | ".join(m.splitlines()[0] for m in msgs if m)[:1500]
        c["text"] += " " + " ".join(msgs)[:6000]
        return c
    else:
        return None
    c["text"] += " " + c["description"] + " " + " ".join(c["assets"])
    return c


# ============================================================================================
# GitHub helpers
# ============================================================================================
_gh = requests.Session()
_gh.headers["Accept"] = "application/vnd.github+json"
if GITHUB_TOKEN:
    _gh.headers["Authorization"] = f"Bearer {GITHUB_TOKEN}"

README_NAMES = ("README.md", "readme.md", "README.MD", "Readme.md", "README", "README.rst",
                "README.txt", "README_EN.md", "README.zh-CN.md", "README_CN.md")


def fetch_readme(repo):
    """README via raw.githubusercontent.com (no API quota). Returns text, '' (none) or None (error)."""
    for name in README_NAMES:
        for attempt in range(3):
            try:
                r = requests.get(f"https://raw.githubusercontent.com/{repo}/HEAD/{name}", timeout=15)
            except requests.RequestException:
                return None
            if r.status_code == 429:
                time.sleep(5 * (attempt + 1))
                continue
            break
        if r.status_code == 200:
            return r.text[:10000]
        if r.status_code != 404:
            return None
    return ""


def structure_check(repo):
    """Root listing + dependency manifests (needs GITHUB_TOKEN). Returns (extra, hits)."""
    if not GITHUB_TOKEN:
        return 0, []
    extra, hits = 0, []
    try:
        r = _gh.get(f"https://api.github.com/repos/{repo}/contents/", timeout=15)
        if r.status_code != 200:
            return 0, []
        names = [i.get("name", "") for i in r.json() if isinstance(i, dict)]
        found = [n for n in names if STRUCTURE_FILES.match(n)]
        if found:
            extra += 2
            hits.append("structure:" + ",".join(found[:4]))
        for manifest in ("Cargo.toml", "go.mod", "package.json", "CMakeLists.txt", "pyproject.toml",
                         "foundry.toml", "hardhat.config.js", "hardhat.config.ts", "Anchor.toml", "Move.toml"):
            if manifest in names:
                m = requests.get(f"https://raw.githubusercontent.com/{repo}/HEAD/{manifest}", timeout=15)
                if m.status_code == 200 and STRUCTURE_DEPS.search(m.text):
                    extra += 3
                    hits.append(f"deps:{manifest}")
                    break
    except requests.RequestException:
        pass
    return extra, hits


_api_calls = 0


def _api_get(url, **kw):
    global _api_calls
    budget = API_CALLS_PER_RUN if GITHUB_TOKEN else 40     # anonymous API allows 60 calls/hour
    if _api_calls >= budget:
        return None
    _api_calls += 1
    try:
        r = _gh.get(url, timeout=15, **kw)
    except requests.RequestException:
        return None
    return r if r.status_code == 200 else None


def repo_history(repo):
    """Repo age and dormancy: (created_at, gap_days between the two newest commits) or (None, None)."""
    meta = _api_get(f"https://api.github.com/repos/{repo}")
    created = meta.json().get("created_at") if meta else None
    commits = _api_get(f"https://api.github.com/repos/{repo}/commits", params={"per_page": 2})
    gap = None
    if commits:
        try:
            dates = [datetime.fromisoformat(cm["commit"]["committer"]["date"].replace("Z", "+00:00"))
                     for cm in commits.json()[:2]]
            if len(dates) == 2:
                gap = (dates[0] - dates[1]).days
        except (KeyError, ValueError, TypeError):
            pass
    return created, gap


def add_history(c, con):
    """For existing (not newly created) repos: add age, and a bonus if the repo just woke up."""
    if con.execute("SELECT 1 FROM all_repos WHERE repo=?", (c["repo"],)).fetchone():
        return                                            # created while the bot was running: not "old"
    created, gap = repo_history(c["repo"])
    if created:
        c["created_at"] = created[:10]
    if gap is not None and gap >= DORMANT_DAYS:
        c["score"] += 3
        c["signals"].append(f"REVIVED after {gap} days")


def queue_existing(con, c):
    """Old repo showed some activity with a signal: schedule a README check (max once per N days)."""
    if con.execute("SELECT 1 FROM all_repos WHERE repo=?", (c["repo"],)).fetchone():
        return
    row = con.execute("SELECT last_checked FROM existing_checked WHERE repo=?", (c["repo"],)).fetchone()
    now = datetime.now(timezone.utc)
    if row and datetime.fromisoformat(row[0]) > now - timedelta(days=EXISTING_RECHECK_DAYS):
        return
    con.execute("INSERT OR REPLACE INTO existing_checked VALUES (?,?)", (c["repo"], now.isoformat()))
    con.execute("INSERT OR REPLACE INTO recheck (repo, kind, description, event_time, priority, due_at, stage, done) "
                "VALUES (?,?,?,?,?,?,1,0)",
                (c["repo"], "ACTIVE AGAIN", (c.get("description") or "")[:1000], c.get("event_time", ""), 0, now.isoformat()))


# ============================================================================================
# Discord
# ============================================================================================
COLORS = {"HIGH": 0xE74C3C, "ALL": 0x95A5A6}


def build_embed(c):
    desc = (c.get("description") or "").strip().replace("\r", "")
    if len(desc) > 350:
        desc = desc[:347] + "..."
    return {
        "title": f"[{c['tier']}] {c['repo']}  ·  {c['kind']}"[:256],
        "url": c["url"],
        "description": desc or "_no description_",
        "color": COLORS[c["tier"]],
        "fields": [
            {"name": "Score", "value": str(c["score"]), "inline": True},
            {"name": "Signals", "value": ", ".join(c["signals"])[:1000] or "-", "inline": True},
        ] + ([{"name": "Repo created", "value": c["created_at"], "inline": True}] if c.get("created_at") else []),
        "timestamp": c.get("event_time") or None,
    }


def _post(webhook, embeds, username):
    for attempt in range(6):
        try:
            r = requests.post(webhook, json={"username": username, "embeds": embeds}, timeout=20)
        except requests.RequestException:
            time.sleep(3)
            continue
        if r.status_code == 429:
            try:
                wait = float(r.json().get("retry_after", 2))
            except ValueError:
                wait = 2
            time.sleep(wait + 0.5)
            continue
        if r.status_code >= 400:
            print(f"discord error {r.status_code}: {r.text[:200]}")
        return
    print("discord: gave up after retries")


def send(cands):
    for tier, webhook, name in (("HIGH", DISCORD_WEBHOOK_HIGH, "Web4 Radar · HIGH"),
                                ("ALL", DISCORD_WEBHOOK_ALL or DISCORD_WEBHOOK_HIGH, "Web4 Radar · ALL")):
        batch = [c for c in cands if c["tier"] == tier]
        if tier == "ALL" and not SEND_ALL_TIER:
            continue
        batch.sort(key=lambda c: -c["score"])
        for i in range(0, len(batch), 10):
            chunk = batch[i:i + 10]
            if DRY_RUN or not webhook:
                for c in chunk:
                    age = f"  created {c['created_at']}" if c.get("created_at") else ""
                    print(f"[{tier:4}] {c['kind'][:22]:<22} score={c['score']:<4} {c['url']}  ({', '.join(c['signals'])}){age}")
                continue
            _post(webhook, [build_embed(c) for c in chunk], name)
            time.sleep(1.2)


def record_alert(con, c):
    key = f"{c['repo']}|{c['kind']}"
    if con.execute("SELECT 1 FROM alerts WHERE key=?", (key,)).fetchone():
        return False
    # Don't repeat a repo that already had a HIGH alert, unless this is a new event type that
    # matters on its own (a release, a tag, a revival).
    k = c["kind"]
    if not (k.startswith("RELEASE") or k.startswith("TAG") or "REVIVED" in ",".join(c.get("signals", []))) and \
            con.execute("SELECT 1 FROM alerts WHERE repo=? AND tier='HIGH'", (c["repo"],)).fetchone():
        return False
    con.execute("INSERT INTO alerts VALUES (?,?,?,?,?,?,?,?,?,?,NULL)",
                (key, c["repo"], c["kind"], c["tier"], c["score"], ",".join(c["signals"]), c["url"],
                 (c.get("description") or "")[:1000], c.get("event_time", ""),
                 datetime.now(timezone.utc).isoformat()))
    return True


# ============================================================================================
# Hour processing
# ============================================================================================
def iter_events(hour_dt, local_file=None):
    if local_file:
        fh = gzip.open(local_file, "rt", encoding="utf-8", errors="replace")
    else:
        url = GHARCHIVE_URL.format(date=hour_dt.strftime("%Y-%m-%d"), hour=hour_dt.hour)
        resp = requests.get(url, stream=True, timeout=180)
        if resp.status_code == 404:
            raise FileNotFoundError(url)
        resp.raise_for_status()
        fh = io.TextIOWrapper(gzip.GzipFile(fileobj=resp.raw), encoding="utf-8", errors="replace")
    with fh:
        for line in fh:
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue


def queue_recheck(con, c, score):
    try:
        t = datetime.fromisoformat(c["event_time"].replace("Z", "+00:00"))
    except (ValueError, AttributeError):
        t = datetime.now(timezone.utc)
    priority = 0 if (score > 0 or c["owner"] in WATCHLIST) else (1 if c["is_org"] else 2)
    con.execute("INSERT OR IGNORE INTO recheck (repo, kind, description, event_time, priority, due_at) "
                "VALUES (?,?,?,?,?,?)",
                (c["repo"], c["kind"], (c.get("description") or "")[:1000], c["event_time"], priority,
                 (t + timedelta(hours=RECHECK_FIRST_HOURS)).isoformat()))


def process_hour(con, hour_dt, local_file=None):
    found, seen, commit_seen = [], set(), set()
    first_content = []          # young repos that received a push this hour -> check content now
    counts = {"events": 0, "new_repos": 0}
    for event in iter_events(hour_dt, local_file):
        counts["events"] += 1
        c = extract(event)
        if not c:
            continue
        kind = c["kind"]
        if kind == "COMMITS" and c["repo"] not in commit_seen and len(first_content) < IMMEDIATE_CHECKS_PER_RUN:
            row = con.execute("SELECT score FROM all_repos WHERE repo=?", (c["repo"],)).fetchone()
            if row is not None and row[0] < HIGH_THRESHOLD and \
                    not con.execute("SELECT 1 FROM content_checked WHERE repo=?", (c["repo"],)).fetchone():
                first_content.append(c["repo"])
        if kind == "COMMITS":                       # one commit-based alert per repo per hour
            if c["repo"] in commit_seen:
                continue
        key = f"{c['repo']}|{kind}"
        if key in seen:
            continue

        if kind == "CHAIN FORK":
            con.execute("INSERT OR IGNORE INTO chain_forks VALUES (?,?,?)", (c["repo"], c["upstream"], c["event_time"]))

        score, hits = evaluate(c, con)      # structure checks happen at recheck (repos start empty)
        c["score"], c["signals"] = score, hits

        if kind in ("NEW REPO", "MADE PUBLIC"):
            counts["new_repos"] += 1
            if STORE_ALL_REPOS:
                con.execute("INSERT OR IGNORE INTO all_repos VALUES (?,?,?,?,?,?,?)",
                            (c["repo"], kind, int(c["is_org"]), (c["description"] or "")[:500], c["event_time"],
                             score, ",".join(hits)))
            if score > 0 or c["is_org"] or RECHECK_ALL_NEW:
                queue_recheck(con, c, score)

        # Old repos waking up (Proxima case): any signal on a push, tag or release of an existing
        # repo schedules a README check, even if the event itself is too weak to report.
        if kind == "COMMITS" or kind.startswith("TAG") or kind.startswith("RELEASE"):
            if score >= 1 or "milestone-tag" in hits:
                queue_existing(con, c)

        # Tags are very frequent: report only milestone-like tags or tags with signals
        if kind.startswith("TAG") and score < 2 and "milestone-tag" not in hits and "WATCHLIST" not in hits:
            continue

        # Commits: noisy by nature; weak ones only trigger the README check above
        if kind == "COMMITS" and score < 3 and "WATCHLIST" not in hits:
            continue

        if kind == "COMMITS" or kind.startswith("TAG") or kind.startswith("RELEASE"):
            add_history(c, con)
            score, hits = c["score"], c["signals"]
        tier = tier_of(score, hits)
        if not tier:
            continue
        c["tier"] = tier
        seen.add(key)
        if kind == "COMMITS":
            commit_seen.add(c["repo"])
        if record_alert(con, c):
            found.append(c)

    # Repos created empty earlier that just received content (or were created and pushed in the
    # same hour): check their README now instead of waiting for the 24h re-check.
    if first_content:
        found += content_check_now(con, list(dict.fromkeys(first_content)))
    send(found)
    con.execute("INSERT OR REPLACE INTO processed_hours VALUES (?,?,?)",
                (hour_dt.strftime("%Y-%m-%d-%H"), datetime.now(timezone.utc).isoformat(), "ok"))
    con.commit()
    high = sum(1 for c in found if c["tier"] == "HIGH")
    print(f"{hour_dt:%Y-%m-%d %H}:00 UTC  events={counts['events']}  new_repos={counts['new_repos']}  "
          f"alerts HIGH={high} ALL={len(found) - high}")


def content_check_now(con, repos):
    """Fetch README right away for repos that just received content; returns alert candidates."""
    now = datetime.now(timezone.utc).isoformat()
    with ThreadPoolExecutor(max_workers=RECHECK_WORKERS) as pool:
        readmes = list(pool.map(fetch_readme, repos))
    out = []
    for repo, readme in zip(repos, readmes):
        if readme is None:
            continue
        if readme:                                  # only mark as checked once there is content
            con.execute("INSERT OR REPLACE INTO content_checked VALUES (?,?)", (repo, now))
        row = con.execute("SELECT kind, description, event_time FROM all_repos WHERE repo=?", (repo,)).fetchone()
        kind, description, event_time = row if row else ("NEW REPO", "", "")
        c = {"repo": repo, "owner": repo.split("/")[0].lower(), "kind": f"{kind} (first content)",
             "url": f"https://github.com/{repo}", "event_time": event_time, "assets": [],
             "description": description or "", "is_org": False,
             "text": _clean_name(repo) + " " + (description or "") + " " + readme}
        score, hits = evaluate(c, con)
        if readme and 1 <= score < HIGH_THRESHOLD:
            extra, more = structure_check(repo)
            score += extra
            hits += more
        tier = tier_of(score, hits)
        con.execute("UPDATE all_repos SET score=MAX(score, ?), signals=? WHERE repo=?", (score, ",".join(hits), repo))
        if tier:
            if not c["description"] and readme:
                c["description"] = next((l.strip("# ").strip() for l in readme.splitlines() if l.strip()), "")[:350]
            c.update(score=score, signals=hits, tier=tier)
            if record_alert(con, c):
                out.append(c)
    return out


# ============================================================================================
# README re-checks (24h, then 7 days)
# ============================================================================================
def recheck_due(con):
    now = datetime.now(timezone.utc).isoformat()
    rows = con.execute(
        "SELECT repo, kind, description, event_time, stage FROM recheck "
        "WHERE done=0 AND due_at<=? ORDER BY priority, due_at LIMIT ?", (now, RECHECK_PER_RUN)).fetchall()
    if not rows:
        return
    with ThreadPoolExecutor(max_workers=RECHECK_WORKERS) as pool:
        readmes = list(pool.map(lambda r: fetch_readme(r[0]), rows))

    found = []
    for (repo, kind, description, event_time, stage), readme in zip(rows, readmes):
        if readme is None:
            continue                                   # transient error: retry next run
        c = {"repo": repo, "owner": repo.split("/")[0].lower(), "kind": f"{kind} (README)",
             "url": f"https://github.com/{repo}", "event_time": event_time, "assets": [],
             "description": description or "", "is_org": False,
             "text": _clean_name(repo) + " " + (description or "") + " " + (readme or "")}
        score, hits = evaluate(c, con)
        if 1 <= score < HIGH_THRESHOLD:
            extra, more = structure_check(repo)
            score += extra
            hits += more
        c["score"], c["signals"] = score, hits
        if kind == "ACTIVE AGAIN" and score >= 1:
            add_history(c, con)
            score, hits = c["score"], c["signals"]
        tier = tier_of(score, hits)

        if tier:
            if not c["description"] and readme:
                c["description"] = next((l.strip("# ").strip() for l in readme.splitlines() if l.strip()), "")[:350]
            c["tier"] = tier
            if record_alert(con, c):
                found.append(c)

        # Second look after RECHECK_SECOND_DAYS for repos that are still empty or weak
        if stage == 0 and (readme == "" or tier != "HIGH"):
            due = (datetime.now(timezone.utc) + timedelta(days=RECHECK_SECOND_DAYS)).isoformat()
            con.execute("UPDATE recheck SET stage=1, due_at=?, kind=? WHERE repo=?", (due, kind, repo))
        else:
            con.execute("UPDATE recheck SET done=1 WHERE repo=?", (repo,))
        con.execute("UPDATE all_repos SET score=MAX(score, ?), signals=? WHERE repo=?", (score, ",".join(hits), repo))

    send(found)
    con.commit()
    backlog = con.execute("SELECT COUNT(*) FROM recheck WHERE done=0 AND due_at<=?", (now,)).fetchone()[0]
    print(f"recheck: {len(rows)} re-scored, alerts={len(found)}, backlog={backlog}")


# ============================================================================================
# Daily safety net: GitHub Search API sweep of yesterday's new repos
# ============================================================================================
SWEEP_QUERIES = [
    "blockchain", "cryptocurrency", "crypto", "consensus", "ledger", "mainnet", "testnet", "devnet",
    "token", "tokenomics", "wallet", "miner", "mining", "proof-of-work", "proof of stake", "validator",
    "defi", "web3", "dex", "stablecoin", "ecash", "zk", "zero-knowledge", "post-quantum", "smart contract",
    "rollup", "bitcoin", "ethereum", "solana", "substrate", "cosmos", "evm", "airdrop", "node",
    "topic:blockchain", "topic:cryptocurrency", "topic:web3", "topic:defi", "topic:crypto", "topic:bitcoin",
    "topic:ethereum", "topic:solana", "topic:mining", "topic:consensus", "topic:zero-knowledge",
]


def daily_sweep(con):
    if not GITHUB_TOKEN:
        return
    day = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
    if con.execute("SELECT 1 FROM sweeps WHERE day=?", (day,)).fetchone():
        return
    found, checked = [], 0
    for q in SWEEP_QUERIES:
        for page in range(1, 11):                      # Search API returns at most 1000 results
            try:
                r = _gh.get("https://api.github.com/search/repositories",
                            params={"q": f"{q} created:{day}", "per_page": 100, "page": page}, timeout=30)
            except requests.RequestException:
                break
            if r.status_code == 403:                   # secondary rate limit: wait and retry once
                time.sleep(60)
                continue
            if r.status_code != 200:
                break
            items = r.json().get("items", [])
            for it in items:
                repo = it.get("full_name", "")
                checked += 1
                if con.execute("SELECT 1 FROM all_repos WHERE repo=?", (repo,)).fetchone():
                    continue                           # GH Archive already saw it
                c = {"repo": repo, "owner": repo.split("/")[0].lower(), "kind": "SWEEP (missed by archive)",
                     "url": it.get("html_url", f"https://github.com/{repo}"),
                     "event_time": it.get("created_at", ""), "description": it.get("description") or "",
                     "assets": [], "is_org": (it.get("owner") or {}).get("type") == "Organization",
                     "text": _clean_name(repo) + " " + (it.get("description") or "") + " " + " ".join(it.get("topics") or [])}
                score, hits = evaluate(c, con)
                score = max(score, ALL_THRESHOLD)          # it matched a crypto search term: always report
                c["score"], c["signals"], c["tier"] = score, hits + ["search-sweep"], tier_of(score, hits) or "ALL"
                con.execute("INSERT OR IGNORE INTO all_repos VALUES (?,?,?,?,?,?,?)",
                            (repo, "SWEEP", int(c["is_org"]), c["description"][:500], c["event_time"], score, ",".join(c["signals"])))
                queue_recheck(con, c, score)
                if record_alert(con, c):
                    found.append(c)
            if len(items) < 100:
                break
            time.sleep(2.1)                            # Search API: 30 requests/minute
        time.sleep(2.1)
    send(found)
    con.execute("INSERT OR REPLACE INTO sweeps VALUES (?,?)", (day, datetime.now(timezone.utc).isoformat()))
    con.commit()
    print(f"sweep {day}: checked={checked}, missed-by-archive alerts={len(found)}")


# ============================================================================================
# Re-scan history with the current rules (after improving the vocabulary)
# ============================================================================================
def rescan(con):
    rows = con.execute("SELECT repo, kind, is_org, description, event_time FROM all_repos").fetchall()
    found = []
    for repo, kind, is_org, description, event_time in rows:
        c = {"repo": repo, "owner": repo.split("/")[0].lower(), "kind": f"{kind} (rescan)",
             "url": f"https://github.com/{repo}", "event_time": event_time, "assets": [],
             "description": description or "", "is_org": bool(is_org),
             "text": _clean_name(repo) + " " + (description or "")}
        score, hits = evaluate(c, con)
        tier = tier_of(score, hits)
        if tier and not con.execute("SELECT 1 FROM alerts WHERE repo=? LIMIT 1", (repo,)).fetchone():
            c["score"], c["signals"], c["tier"] = score, hits, tier
            if record_alert(con, c):
                found.append(c)
    send(found)
    con.commit()
    print(f"rescan: {len(rows)} stored repos, new alerts={len(found)}")


# ============================================================================================
# Main
# ============================================================================================
def latest_hour():
    return datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0) - timedelta(hours=2)


def pending_hours(con):
    latest = latest_hour()
    out = []
    for i in range(MAX_CATCHUP_HOURS, -1, -1):
        h = latest - timedelta(hours=i)
        if not con.execute("SELECT 1 FROM processed_hours WHERE hour=?", (h.strftime("%Y-%m-%d-%H"),)).fetchone():
            out.append(h)
    return out


def main():
    con = db_connect()
    args = sys.argv[1:]
    if len(args) == 2 and args[0] == "--file":
        process_hour(con, datetime.now(timezone.utc), local_file=args[1])
        recheck_due(con)
        return
    if args == ["--rescan"]:
        rescan(con)
        return

    if not con.execute("SELECT 1 FROM processed_hours LIMIT 1").fetchone():
        latest = latest_hour()                         # first run: skip old backlog
        for i in range(MAX_CATCHUP_HOURS, 0, -1):
            h = latest - timedelta(hours=i)
            con.execute("INSERT OR IGNORE INTO processed_hours VALUES (?,?,?)",
                        (h.strftime("%Y-%m-%d-%H"), datetime.now(timezone.utc).isoformat(), "skipped-first-run"))
        con.commit()

    for h in pending_hours(con):
        try:
            process_hour(con, h)
        except FileNotFoundError:
            age = (latest_hour() - h).total_seconds() / 3600
            if age >= SKIP_MISSING_AFTER_HOURS:        # GH Archive never published this hour
                con.execute("INSERT OR REPLACE INTO processed_hours VALUES (?,?,?)",
                            (h.strftime("%Y-%m-%d-%H"), datetime.now(timezone.utc).isoformat(), "missing-in-archive"))
                con.commit()
                print(f"{h:%Y-%m-%d %H}:00 UTC missing in GH Archive, skipped (the daily sweep covers it)")
                continue
            print(f"{h:%Y-%m-%d %H}:00 UTC not published yet, retry next run")
            break
        except requests.RequestException as e:
            print(f"{h:%Y-%m-%d %H}:00 UTC download failed ({e}), retry next run")
            break
    recheck_due(con)
    daily_sweep(con)


if __name__ == "__main__":
    main()
