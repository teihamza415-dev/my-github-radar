#!/usr/bin/env python3
"""
Repo Radar dashboard: a shareable web page for the GitHub Radar database.

* Anyone with the link can browse findings (optionally behind a view password).
* Only the admin (you) can label findings: valid / watch / noise. Noise is hidden by default.
* Click a finding to open it on GitHub.

Standard library only. Runs next to github_radar.py / github_realtime.py and reads the same
SQLite database.

    DASHBOARD_ADMIN_PASSWORD=... python3 dashboard.py
    open http://SERVER_IP:8080
"""

import hashlib
import hmac
import json
import os
import secrets
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from http import cookies
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

DB_PATH = os.environ.get("RADAR_DB", "github_radar.db")
HOST = os.environ.get("DASHBOARD_HOST", "0.0.0.0")
PORT = int(os.environ.get("DASHBOARD_PORT", "8080"))
ADMIN_PASSWORD = os.environ.get("DASHBOARD_ADMIN_PASSWORD", "")
VIEW_PASSWORD = os.environ.get("DASHBOARD_VIEW_PASSWORD", "")      # empty = public link
TITLE = os.environ.get("DASHBOARD_TITLE", "Repo radar")
SESSION_DAYS = 30

KINDS = {
    "new": ("NEW REPO", "MADE PUBLIC", "SEARCH NEW", "SWEEP"),
    "release": ("RELEASE",),
    "tag": ("TAG",),
    "fork": ("CHAIN FORK",),
    "commits": ("COMMITS",),
    "active": ("ACTIVE AGAIN", "SEARCH ACTIVE"),
}
LABELS = ("valid", "watch", "noise")


# --------------------------------------------------------------------------------------------
# Database
# --------------------------------------------------------------------------------------------
def db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA busy_timeout=30000")
    return con


def init_db():
    con = db()
    con.executescript(
        """
        CREATE TABLE IF NOT EXISTS labels (repo TEXT PRIMARY KEY, label TEXT, note TEXT, updated_at TEXT);
        CREATE TABLE IF NOT EXISTS dashboard_settings (k TEXT PRIMARY KEY, v TEXT);
        CREATE TABLE IF NOT EXISTS alerts (
            key TEXT PRIMARY KEY, repo TEXT, kind TEXT, tier TEXT, score INTEGER, signals TEXT,
            url TEXT, description TEXT, event_time TEXT, sent_at TEXT, valid INTEGER);
        CREATE TABLE IF NOT EXISTS all_repos (
            repo TEXT PRIMARY KEY, kind TEXT, is_org INTEGER, description TEXT, event_time TEXT,
            score INTEGER, signals TEXT);
        CREATE INDEX IF NOT EXISTS idx_alerts_sent ON alerts(sent_at);
        """
    )
    row = con.execute("SELECT v FROM dashboard_settings WHERE k='secret'").fetchone()
    if not row:
        con.execute("INSERT INTO dashboard_settings VALUES ('secret', ?)", (secrets.token_hex(32),))
        con.commit()
        row = con.execute("SELECT v FROM dashboard_settings WHERE k='secret'").fetchone()
    con.close()
    return row[0].encode()


SECRET = b""


# --------------------------------------------------------------------------------------------
# Sessions (HMAC-signed cookie, no server-side state)
# --------------------------------------------------------------------------------------------
def make_token(role):
    exp = int(time.time()) + SESSION_DAYS * 86400
    payload = f"{role}:{exp}"
    sig = hmac.new(SECRET, payload.encode(), hashlib.sha256).hexdigest()
    return f"{payload}:{sig}"


def read_token(token):
    try:
        role, exp, sig = token.split(":")
    except (ValueError, AttributeError):
        return None
    good = hmac.new(SECRET, f"{role}:{exp}".encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sig, good) or int(exp) < time.time():
        return None
    return role if role in ("admin", "viewer") else None


_login_attempts = {}


def login_allowed(ip):
    now = time.time()
    recent = [t for t in _login_attempts.get(ip, []) if now - t < 600]
    _login_attempts[ip] = recent
    return len(recent) < 10


# --------------------------------------------------------------------------------------------
# Queries
# --------------------------------------------------------------------------------------------
def query_alerts(params):
    where, args = [], []
    tier = params.get("tier", "")
    if tier in ("HIGH", "ALL"):
        where.append("a.tier=?")
        args.append(tier)
    kind = params.get("kind", "")
    if kind in KINDS:
        where.append("(" + " OR ".join("a.kind LIKE ?" for _ in KINDS[kind]) + ")")
        args += [k + "%" for k in KINDS[kind]]
    q = params.get("q", "").strip()
    if q:
        where.append("(a.repo LIKE ? OR a.description LIKE ? OR a.signals LIKE ?)")
        args += [f"%{q}%"] * 3
    label = params.get("label", "")
    if label in LABELS:
        where.append("l.label=?")
        args.append(label)
    elif label == "unlabeled":
        where.append("l.label IS NULL")
    elif params.get("hide_noise", "1") == "1":
        where.append("(l.label IS NULL OR l.label!='noise')")
    if params.get("revived") == "1":
        where.append("a.signals LIKE '%REVIVED%' OR a.signals LIKE '%old repo%'")
    days = _int(params.get("days"), 0)
    if days > 0:
        where.append("a.sent_at>=?")
        args.append((datetime.now(timezone.utc) - timedelta(days=days)).isoformat())
    sql = ("SELECT a.key, a.repo, a.kind, a.tier, a.score, a.signals, a.url, a.description, "
           "a.event_time, a.sent_at, l.label, l.note FROM alerts a LEFT JOIN labels l ON l.repo=a.repo")
    if where:
        sql += " WHERE " + " AND ".join(where)
    sort = "a.score DESC, a.sent_at DESC" if params.get("sort") == "score" else "a.sent_at DESC"
    sql += f" ORDER BY {sort} LIMIT ? OFFSET ?"
    args += [min(_int(params.get("limit"), 100), 500), max(_int(params.get("offset"), 0), 0)]
    con = db()
    rows = [dict(r) for r in con.execute(sql, args)]
    con.close()
    return rows


def query_repos(params):
    where, args = [], []
    q = params.get("q", "").strip()
    if q:
        where.append("(r.repo LIKE ? OR r.description LIKE ? OR r.signals LIKE ?)")
        args += [f"%{q}%"] * 3
    min_score = _int(params.get("min_score"), 0)
    if min_score:
        where.append("r.score>=?")
        args.append(min_score)
    days = _int(params.get("days"), 0)
    if days > 0:
        where.append("r.event_time>=?")
        args.append((datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S"))
    sql = ("SELECT r.repo, r.kind, r.description, r.event_time, r.score, r.signals, l.label "
           "FROM all_repos r LEFT JOIN labels l ON l.repo=r.repo")
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY r.event_time DESC LIMIT ? OFFSET ?"
    args += [min(_int(params.get("limit"), 100), 500), max(_int(params.get("offset"), 0), 0)]
    con = db()
    rows = [dict(r) for r in con.execute(sql, args)]
    con.close()
    return rows


def query_stats():
    con = db()
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start = now - timedelta(hours=23)
    hours = [{"hour": (start + timedelta(hours=i)).strftime("%Y-%m-%dT%H"), "HIGH": 0, "ALL": 0} for i in range(24)]
    index = {h["hour"]: h for h in hours}
    for r in con.execute("SELECT substr(sent_at,1,13) AS h, tier, COUNT(*) AS n FROM alerts "
                         "WHERE sent_at>=? GROUP BY h, tier", (start.isoformat(),)):
        if r["h"] in index and r["tier"] in ("HIGH", "ALL"):
            index[r["h"]][r["tier"]] = r["n"]
    day_ago = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
    out = {
        "hours": hours,
        "high_24h": con.execute("SELECT COUNT(*) FROM alerts WHERE tier='HIGH' AND sent_at>=?", (day_ago,)).fetchone()[0],
        "all_24h": con.execute("SELECT COUNT(*) FROM alerts WHERE tier='ALL' AND sent_at>=?", (day_ago,)).fetchone()[0],
        "total_alerts": con.execute("SELECT COUNT(*) FROM alerts").fetchone()[0],
        "total_repos": con.execute("SELECT COUNT(*) FROM all_repos").fetchone()[0],
        "last_alert": (con.execute("SELECT MAX(sent_at) FROM alerts").fetchone()[0] or ""),
        "labels": {r[0]: r[1] for r in con.execute("SELECT label, COUNT(*) FROM labels GROUP BY label")},
    }
    con.close()
    return out


def set_label(repo, label, note):
    con = db()
    if label == "clear":
        con.execute("DELETE FROM labels WHERE repo=?", (repo,))
    else:
        con.execute("INSERT INTO labels VALUES (?,?,?,?) ON CONFLICT(repo) DO UPDATE SET "
                    "label=excluded.label, note=excluded.note, updated_at=excluded.updated_at",
                    (repo, label, note[:500], datetime.now(timezone.utc).isoformat()))
    con.commit()
    con.close()


def _int(v, default):
    try:
        return int(v)
    except (TypeError, ValueError):
        return default


# --------------------------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------------------------
SECURITY_HEADERS = {
    "Content-Security-Policy": "default-src 'self'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; "
                               "font-src https://fonts.gstatic.com; script-src 'self' 'unsafe-inline'; "
                               "connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
}


class Handler(BaseHTTPRequestHandler):
    server_version = "RepoRadar"

    def log_message(self, fmt, *args):
        pass

    # helpers ----------------------------------------------------------------------------------
    def role(self):
        jar = cookies.SimpleCookie(self.headers.get("Cookie", ""))
        role = read_token(jar["rr"].value) if "rr" in jar else None
        if role:
            return role
        return "viewer" if not VIEW_PASSWORD else None

    def send(self, code, body, ctype="application/json", extra=None):
        data = body if isinstance(body, bytes) else body.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype + "; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        for k, v in {**SECURITY_HEADERS, **(extra or {})}.items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def json(self, obj, code=200):
        self.send(code, json.dumps(obj, ensure_ascii=False))

    def redirect(self, where, cookie=None):
        self.send_response(303)
        self.send_header("Location", where)
        if cookie is not None:
            self.send_header("Set-Cookie", cookie)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def body(self):
        n = min(int(self.headers.get("Content-Length", "0") or 0), 20000)
        return self.rfile.read(n).decode("utf-8", "replace")

    # routes -----------------------------------------------------------------------------------
    def do_GET(self):
        url = urlparse(self.path)
        params = {k: v[0] for k, v in parse_qs(url.query).items()}
        if url.path == "/login":
            return self.send(200, LOGIN_HTML.replace("{{TITLE}}", _esc(TITLE)).replace("{{ERROR}}", ""), "text/html")
        if url.path == "/logout":
            return self.redirect("/", "rr=; Path=/; Max-Age=0; HttpOnly; SameSite=Strict")
        role = self.role()
        if not role:
            if url.path.startswith("/api/"):
                return self.json({"error": "login required"}, 401)
            return self.redirect("/login")
        if url.path == "/":
            return self.send(200, PAGE_HTML.replace("{{TITLE}}", _esc(TITLE)), "text/html")
        if url.path == "/api/me":
            return self.json({"role": role, "can_login": bool(ADMIN_PASSWORD)})
        if url.path == "/api/alerts":
            return self.json(query_alerts(params))
        if url.path == "/api/repos":
            return self.json(query_repos(params))
        if url.path == "/api/stats":
            return self.json(query_stats())
        self.send(404, "not found", "text/plain")

    def do_POST(self):
        url = urlparse(self.path)
        if url.path == "/login":
            ip = self.client_address[0]
            if not login_allowed(ip):
                return self.send(429, LOGIN_HTML.replace("{{TITLE}}", _esc(TITLE))
                                 .replace("{{ERROR}}", "Too many attempts. Try again in 10 minutes."), "text/html")
            pw = parse_qs(self.body()).get("password", [""])[0]
            role = None
            if ADMIN_PASSWORD and hmac.compare_digest(pw, ADMIN_PASSWORD):
                role = "admin"
            elif VIEW_PASSWORD and hmac.compare_digest(pw, VIEW_PASSWORD):
                role = "viewer"
            if not role:
                _login_attempts.setdefault(ip, []).append(time.time())
                return self.send(401, LOGIN_HTML.replace("{{TITLE}}", _esc(TITLE))
                                 .replace("{{ERROR}}", "Wrong password."), "text/html")
            cookie = f"rr={make_token(role)}; Path=/; Max-Age={SESSION_DAYS * 86400}; HttpOnly; SameSite=Strict"
            return self.redirect("/", cookie)
        if url.path == "/api/label":
            if self.role() != "admin":
                return self.json({"error": "admin only"}, 403)
            if self.headers.get("X-Requested-With") != "radar":
                return self.json({"error": "bad request"}, 400)
            try:
                data = json.loads(self.body())
            except json.JSONDecodeError:
                return self.json({"error": "bad json"}, 400)
            repo, label = str(data.get("repo", ""))[:200], data.get("label")
            if not repo or label not in LABELS + ("clear",):
                return self.json({"error": "bad label"}, 400)
            set_label(repo, label, str(data.get("note", "")))
            return self.json({"ok": True})
        self.send(404, "not found", "text/plain")


def _esc(s):
    return (s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;"))


# --------------------------------------------------------------------------------------------
# Pages
# --------------------------------------------------------------------------------------------
FONTS = ('<link rel="preconnect" href="https://fonts.googleapis.com">'
         '<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>'
         '<link href="https://fonts.googleapis.com/css2?family=Schibsted+Grotesk:wght@400;500;700&'
         'family=IBM+Plex+Mono:wght@500&display=swap" rel="stylesheet">')

BASE_CSS = """
:root{color-scheme:light;--paper:#EEF1F4;--surface:#FFFFFF;--ink:#1C2433;--muted:#5B6677;--rule:#D7DDE5;
--high:#B4235A;--high-soft:#F8E3EB;--revived:#6B4FBB;--revived-soft:#ECE6FA;--link:#1F5FBF;--all:#8A94A6;--ok:#1E7A4F;--track:#DFE4EB;
--sans:"Schibsted Grotesk",ui-sans-serif,system-ui,-apple-system,"Segoe UI",sans-serif;
--mono:"IBM Plex Mono",ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
@media (prefers-color-scheme:dark){:root{color-scheme:dark;--paper:#161B24;--surface:#1E2430;--ink:#E6EAF0;--muted:#9AA5B5;
--rule:#2E3644;--high:#F0739F;--high-soft:#3A2030;--revived:#A891F0;--revived-soft:#2C2645;--link:#7FB0FF;--all:#7D8799;--ok:#5CC79A;--track:#262D39}}
*{box-sizing:border-box}html,body{margin:0;background:var(--paper);color:var(--ink);font-family:var(--sans);font-size:15px;line-height:1.45}
a{color:var(--link)}:focus-visible{outline:2px solid var(--link);outline-offset:2px}
@media (prefers-reduced-motion:reduce){*{transition:none!important;animation:none!important}}
"""

LOGIN_HTML = """<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>{{TITLE}}</title>""" + FONTS + """
<style>""" + BASE_CSS + """
main{max-width:360px;margin:18vh auto 0;padding:0 20px}
h1{font-size:28px;margin:0 0 6px;letter-spacing:-.01em}p{color:var(--muted);margin:0 0 20px}
input{width:100%;font:inherit;padding:10px 12px;border:1px solid var(--rule);border-radius:8px;background:var(--surface);color:var(--ink)}
button{margin-top:12px;width:100%;font:inherit;font-weight:500;padding:10px;border:0;border-radius:8px;background:var(--ink);color:var(--paper);cursor:pointer}
.err{color:var(--high);margin-top:12px;min-height:1.4em}
</style></head><body><main>
<h1>{{TITLE}}</h1><p>Enter the password to continue.</p>
<form method="post" action="/login"><input type="password" name="password" autocomplete="current-password" autofocus aria-label="Password">
<button type="submit">Sign in</button></form><div class="err">{{ERROR}}</div>
</main></body></html>"""

PAGE_HTML = """<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>{{TITLE}}</title>""" + FONTS + """
<style>""" + BASE_CSS + """
header{position:sticky;top:0;z-index:5;background:var(--paper);border-bottom:1px solid var(--rule)}
.wrap{max-width:1180px;margin:0 auto;padding:0 20px}
.top{display:flex;align-items:baseline;gap:16px;flex-wrap:wrap;padding:16px 0 10px}
h1{font-size:24px;margin:0;letter-spacing:-.015em;font-weight:700}
.summary{color:var(--muted);font-size:14px}.summary b{color:var(--ink);font-weight:500}.summary .h{color:var(--high)}
.who{margin-left:auto;font-size:14px;color:var(--muted)}.who a{margin-left:8px}
/* 24h activity strip: the one bold element */
.strip{display:grid;grid-template-columns:repeat(24,1fr);gap:3px;height:44px;align-items:end;padding:4px 0 2px}
.bar{position:relative;display:flex;flex-direction:column-reverse;height:100%;border-radius:2px;background:var(--track);overflow:visible}
.bar i{display:block;width:100%}.bar .a{background:var(--all);opacity:.45}.bar .hi{background:var(--high)}
.bar:hover::after{content:attr(data-tip);position:absolute;bottom:48px;left:50%;transform:translateX(-50%);white-space:nowrap;
background:var(--ink);color:var(--paper);font-size:12px;padding:3px 7px;border-radius:4px}
.axis{display:flex;justify-content:space-between;font-size:12px;color:var(--muted);padding-bottom:10px}
.controls{display:flex;gap:8px;flex-wrap:wrap;align-items:center;padding:0 0 12px}
.search{flex:1 1 260px;font:inherit;padding:8px 12px;border:1px solid var(--rule);border-radius:8px;background:var(--surface);color:var(--ink)}
.seg{display:inline-flex;border:1px solid var(--rule);border-radius:8px;overflow:hidden;background:var(--surface)}
.seg button{font:inherit;font-size:14px;border:0;background:transparent;color:var(--muted);padding:7px 11px;cursor:pointer}
.seg button[aria-pressed=true]{background:var(--ink);color:var(--paper)}
select{font:inherit;font-size:14px;padding:7px 8px;border:1px solid var(--rule);border-radius:8px;background:var(--surface);color:var(--ink)}
.tabs{display:flex;gap:20px;font-size:15px}.tabs button{font:inherit;background:none;border:0;padding:8px 0;color:var(--muted);cursor:pointer;border-bottom:2px solid transparent}
.tabs button[aria-selected=true]{color:var(--ink);border-bottom-color:var(--ink);font-weight:500}
main{padding:6px 0 60px}
ol.feed{list-style:none;margin:0;padding:0}
.row{display:grid;grid-template-columns:72px 1fr auto;gap:4px 16px;padding:12px 10px;border-bottom:1px solid var(--rule);cursor:pointer;border-left:3px solid transparent}
.row:hover{background:var(--surface)}.row.high{border-left-color:var(--high)}.row.fresh{background:var(--high-soft)}
.row.labeled-noise{opacity:.5}
.when{grid-row:span 3;color:var(--muted);font-size:13px;padding-top:2px}
.title{display:flex;gap:10px;align-items:baseline;flex-wrap:wrap;min-width:0}
.repo{font-family:var(--mono);font-weight:500;font-size:14.5px;color:var(--ink);text-decoration:none;word-break:break-all}
.row:hover .repo{color:var(--link);text-decoration:underline}
.kind{font-size:13px;color:var(--muted)}
.pill{font-size:12px;padding:1px 7px;border-radius:999px;background:var(--high-soft);color:var(--high);font-weight:500}
.pill.rev{background:var(--revived-soft);color:var(--revived)}
.pill.lab-valid{background:transparent;color:var(--ok);border:1px solid var(--ok)}
.pill.lab-watch{background:transparent;color:var(--link);border:1px solid var(--link)}
.pill.lab-noise{background:transparent;color:var(--muted);border:1px solid var(--rule)}
.desc{grid-column:2;color:var(--ink);font-size:14px;max-width:78ch;overflow:hidden;text-overflow:ellipsis;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical}
.sig{grid-column:2;font-size:12.5px;color:var(--muted)}
.score{grid-row:span 3;text-align:right;font-variant-numeric:tabular-nums;font-size:13px;color:var(--muted);min-width:70px}
.score b{display:block;font-size:18px;color:var(--ink);font-weight:500}
.actions{grid-column:2;display:flex;gap:6px;margin-top:4px}
.actions button{font:inherit;font-size:12.5px;padding:3px 9px;border:1px solid var(--rule);border-radius:6px;background:var(--surface);color:var(--muted);cursor:pointer}
.actions button:hover{color:var(--ink);border-color:var(--muted)}
.empty{padding:60px 10px;color:var(--muted);max-width:60ch}
.more[hidden]{display:none}.more{display:block;margin:20px auto;font:inherit;padding:9px 18px;border:1px solid var(--rule);border-radius:8px;background:var(--surface);color:var(--ink);cursor:pointer}
@media (max-width:640px){header{position:static}.row{grid-template-columns:1fr auto}.when{grid-row:auto;grid-column:1/-1;order:-1}.desc,.sig,.actions{grid-column:1/-1}.score{grid-row:span 1}}
</style></head><body>
<header><div class="wrap">
  <div class="top"><h1>{{TITLE}}</h1><span class="summary" id="summary">Loading…</span><span class="who" id="who"></span></div>
  <div class="strip" id="strip" aria-label="Findings per hour over the last 24 hours"></div>
  <div class="axis"><span>24 h ago</span><span>now</span></div>
  <div class="controls">
    <input class="search" id="q" type="search" placeholder="Search repos, descriptions, signals" aria-label="Search">
    <div class="seg" role="group" aria-label="Strength">
      <button data-tier="" aria-pressed="true">All</button><button data-tier="HIGH" aria-pressed="false">Strong only</button>
    </div>
    <select id="kind" aria-label="Event type">
      <option value="">Every event</option><option value="new">New repos</option><option value="active">Old repos active again</option>
      <option value="release">Releases</option><option value="tag">Tags</option><option value="fork">Chain forks</option><option value="commits">Commits</option>
    </select>
    <select id="label" aria-label="Your labels">
      <option value="">Hide noise</option><option value="any">Show noise too</option><option value="unlabeled">Not reviewed</option>
      <option value="valid">Valid</option><option value="watch">Watching</option><option value="noise">Noise only</option>
    </select>
    <select id="sort" aria-label="Sort"><option value="">Newest first</option><option value="score">Highest score first</option></select>
  </div>
  <nav class="tabs" role="tablist">
    <button role="tab" id="tab-alerts" aria-selected="true">Findings</button>
    <button role="tab" id="tab-repos" aria-selected="false">Every new repo</button>
  </nav>
</div></header>
<main class="wrap"><ol class="feed" id="feed"></ol><button class="more" id="more" hidden>Load more</button></main>
<script>
const S={tab:"alerts",tier:"",kind:"",label:"",sort:"",q:"",offset:0,role:"viewer",canLogin:false};
const lastSeen=localStorage.getItem("rr_last_seen")||"";
const $=id=>document.getElementById(id);
const ago=iso=>{if(!iso)return"";const s=(Date.now()-new Date(iso).getTime())/1000;
 if(s<90)return"just now";if(s<3600)return Math.round(s/60)+" min ago";if(s<86400)return Math.round(s/3600)+" h ago";return Math.round(s/86400)+" d ago"};
function el(tag,cls,text){const e=document.createElement(tag);if(cls)e.className=cls;if(text!=null)e.textContent=text;return e}
async function api(path){const r=await fetch(path,{credentials:"same-origin"});if(r.status===401){location.href="/login";throw 0}return r.json()}

async function loadStats(){
 const s=await api("/api/stats");
 const sum=$("summary");sum.textContent="";
 const add=(t,c)=>{const b=el("b",c,t);sum.append(b)};
 add(String(s.high_24h),"h");sum.append(" strong and ");add(String(s.all_24h));sum.append(" other findings in 24 h, ");
 add(s.total_repos.toLocaleString());sum.append(" repos tracked");
 const strip=$("strip");strip.textContent="";
 const max=Math.max(1,...s.hours.map(h=>h.HIGH+h.ALL));
 for(const h of s.hours){const b=el("div","bar");const hr=h.hour.slice(11)+":00 UTC";
  b.dataset.tip=hr+": "+h.HIGH+" strong, "+h.ALL+" other";
  const a=el("i","a");a.style.height=(h.ALL/max*100)+"%";const hi=el("i","hi");hi.style.height=(h.HIGH/max*100)+"%";
  b.append(hi,a);strip.append(b)}
}

function params(){const p=new URLSearchParams({limit:100,offset:S.offset});
 if(S.q)p.set("q",S.q);
 if(S.tab==="alerts"){if(S.tier)p.set("tier",S.tier);if(S.kind)p.set("kind",S.kind);if(S.sort)p.set("sort",S.sort);
  if(S.label==="any")p.set("hide_noise","0");else if(S.label)p.set("label",S.label)}
 else if(S.tier==="HIGH")p.set("min_score","6");
 return p}

const KIND_NAMES=[["SWEEP (missed by archive)","New repo (found by daily check)"],["NEW REPO","New repo"],["MADE PUBLIC","Made public"],
 ["SEARCH NEW","New repo (search)"],["SEARCH ACTIVE","Old repo, changed now"],["ACTIVE AGAIN","Old repo active again"],
 ["CHAIN FORK","Fork of a known chain"],["COMMITS","Commits"],["RELEASE","Release"],["TAG","Tag"]];
function kindName(k){k=k||"";for(const [code,name] of KIND_NAMES){if(k.startsWith(code)){let rest=k.slice(code.length);
 rest=rest.replace("(README)","(README checked)").replace("(first content)","(first content)").replace("(rescan)","(re-scan)");return name+rest}}return k}
function labelPill(label){return label?el("span","pill lab-"+label,label==="watch"?"watching":label):null}

function alertRow(a){
 const li=el("li","row"+(a.tier==="HIGH"?" high":"")+(a.label==="noise"?" labeled-noise":"")+(lastSeen&&a.sent_at>lastSeen?" fresh":""));
 li.tabIndex=0;li.setAttribute("role","link");
 const open=()=>window.open(a.url||("https://github.com/"+a.repo),"_blank","noopener");
 li.addEventListener("click",e=>{if(!e.target.closest(".actions"))open()});
 li.addEventListener("keydown",e=>{if(e.key==="Enter")open()});
 li.append(el("div","when",ago(a.sent_at)));
 const t=el("div","title");const r=el("a","repo",a.repo);r.href=a.url||("https://github.com/"+a.repo);r.target="_blank";r.rel="noopener";
 r.addEventListener("click",e=>e.stopPropagation());
 t.append(r,el("span","kind",kindName(a.kind)));
 if(a.tier==="HIGH")t.append(el("span","pill","strong"));
 if(/REVIVED|old repo/.test(a.signals||""))t.append(el("span","pill rev","woke up"));
 if(/WATCHLIST|watched person/.test(a.signals||""))t.append(el("span","pill rev","watched person"));
 const lp=labelPill(a.label);if(lp)t.append(lp);
 li.append(t);
 const sc=el("div","score");sc.append(el("b",null,String(a.score>=100?a.score-100:a.score)),"score");li.append(sc);
 li.append(el("div","desc",a.description||"No description"));
 li.append(el("div","sig",(a.signals||"").split(",").filter(Boolean).join(", ")));
 if(S.role==="admin"){const act=el("div","actions");
  for(const [lab,txt] of [["valid","Valid"],["watch","Watch"],["noise","Noise"],["clear","Clear"]]){
   const b=el("button",null,txt);b.addEventListener("click",async e=>{e.stopPropagation();
    await fetch("/api/label",{method:"POST",credentials:"same-origin",headers:{"Content-Type":"application/json","X-Requested-With":"radar"},body:JSON.stringify({repo:a.repo,label:lab})});
    a.label=lab==="clear"?null:lab;li.replaceWith(alertRow(a))});act.append(b)}
  li.append(act)}
 return li}

function repoRow(r){
 const a={repo:r.repo,kind:r.kind,tier:r.score>=6?"HIGH":"",score:r.score,signals:r.signals,description:r.description,sent_at:r.event_time,label:r.label,url:"https://github.com/"+r.repo};
 const li=alertRow(a);li.classList.remove("fresh");return li}

async function load(reset){
 if(reset){S.offset=0;$("feed").textContent=""}
 const rows=await api((S.tab==="alerts"?"/api/alerts?":"/api/repos?")+params());
 const feed=$("feed");
 if(reset&&!rows.length){const e=el("li","empty",S.q||S.kind||S.tier||S.label?"Nothing matches these filters. Clear the search or choose fewer filters.":"No findings yet. They appear here as soon as the radar reports them.");feed.append(e)}
 for(const r of rows)feed.append(S.tab==="alerts"?alertRow(r):repoRow(r));
 $("more").hidden=rows.length<100;S.offset+=rows.length}

async function init(){
 const me=await api("/api/me");S.role=me.role;S.canLogin=me.can_login;
 const who=$("who");
 if(S.role==="admin"){who.append("Signed in as admin");const a=el("a",null,"Sign out");a.href="/logout";who.append(a)}
 else if(S.canLogin){const a=el("a",null,"Sign in to label");a.href="/login";who.append(a)}
 document.querySelectorAll(".seg button").forEach(b=>b.addEventListener("click",()=>{
  document.querySelectorAll(".seg button").forEach(x=>x.setAttribute("aria-pressed",x===b));S.tier=b.dataset.tier;load(true)}));
 for(const id of ["kind","label","sort"])$(id).addEventListener("change",e=>{S[id]=e.target.value;load(true)});
 let t;$("q").addEventListener("input",e=>{clearTimeout(t);t=setTimeout(()=>{S.q=e.target.value.trim();load(true)},300)});
 for(const [id,tab] of [["tab-alerts","alerts"],["tab-repos","repos"]])$(id).addEventListener("click",()=>{
  S.tab=tab;$("tab-alerts").setAttribute("aria-selected",tab==="alerts");$("tab-repos").setAttribute("aria-selected",tab==="repos");
  for(const id of ["kind","label","sort"])$(id).disabled=tab!=="alerts";load(true)});
 $("more").addEventListener("click",()=>load(false));
 await Promise.all([loadStats(),load(true)]);
 localStorage.setItem("rr_last_seen",new Date().toISOString());
 setInterval(()=>{loadStats();if(S.offset<=100&&!S.q)load(true)},60000);
}
init();
</script></body></html>"""


def main():
    global SECRET
    SECRET = init_db()
    srv = ThreadingHTTPServer((HOST, PORT), Handler)
    mode = "password-protected" if VIEW_PASSWORD else "public (anyone with the link can view)"
    admin = "admin labeling enabled" if ADMIN_PASSWORD else "no admin password set: labeling disabled"
    print(f"Repo radar dashboard on http://{HOST}:{PORT}  ({mode}; {admin})")
    srv.serve_forever()


if __name__ == "__main__":
    main()
