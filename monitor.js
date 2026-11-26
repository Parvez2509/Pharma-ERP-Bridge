#!/usr/bin/env node
/**
 * Local Bridge Monitor - live terminal dashboard.
 * Put next to server.js / uiCache.js / local_data.db and run: monitor.bat
 *
 * Reads (read-only): local_data.db, ui_cache/, bridge HTTP (/api/health, /api/ping,
 * /api/ui-progress) and pings Supabase. No token or server change needed.
 *
 * Flags: --port=5000  --interval=2  --once  --all  --ascii  --nocolor
 * Keys : q = quit, r = refresh now
 * --once exit code: 0 healthy, 1 warnings, 2 critical
 */
"use strict";

const fs = require("fs");
const path = require("path");
const readline = require("readline");

const ROOT = __dirname;
try {
  const d = require("dotenv");
  d.config({ path: path.join(ROOT, ".env"), quiet: true });
  d.config({ path: path.join(ROOT, "..", ".env.local"), quiet: true });
  d.config({ path: path.join(ROOT, "..", ".env"), quiet: true });
} catch { /* dotenv optional */ }

const args = Object.fromEntries(
  process.argv.slice(2).map((a) => {
    const [k, v] = a.replace(/^--/, "").split("=");
    return [k, v === undefined ? true : v];
  })
);
const PORT = Number(args.port || process.env.PORT || process.env.LOCAL_BRIDGE_PORT || 5000);
const INTERVAL = Math.max(1, Number(args.interval || 2)) * 1000;
const ONCE = Boolean(args.once);
const ALL_TABLES = Boolean(args.all);
const ASCII = Boolean(args.ascii);
const SIMPLE =
  Boolean(args.simple) ||
  (process.platform === "win32" &&
    !process.env.WT_SESSION &&
    !process.env.ConEmuANSI &&
    !process.env.TERM_PROGRAM);
const NOCOLOR = Boolean(process.env.NO_COLOR || args.nocolor);

if (typeof fetch !== "function") {
  console.error("Node 18+ required (built-in fetch).");
  process.exit(1);
}
let sqlite3;
try {
  sqlite3 = require("sqlite3");
} catch {
  console.error("Module 'sqlite3' not found. Put monitor.js inside the local-db-bridge folder (next to node_modules).");
  process.exit(1);
}

const SUPABASE_URL = (process.env.NEXT_PUBLIC_SUPABASE_URL || process.env.SUPABASE_URL || "").replace(/\/$/, "");
const SUPABASE_ANON = process.env.NEXT_PUBLIC_SUPABASE_ANON_KEY || process.env.SUPABASE_ANON_KEY || "";
const ENV_APP_ORIGIN = (
  process.env.APP_ORIGIN ||
  process.env.NEXT_PUBLIC_APP_ORIGIN ||
  process.env.NEXT_PUBLIC_SITE_URL ||
  ""
).trim();
const ENV_BRIDGE_CODE = String(
  process.env.BRIDGE_BUSINESS_CODE || process.env.NEXT_PUBLIC_BRIDGE_BUSINESS_CODE || ""
).trim();
const DB_PATH = path.join(ROOT, "local_data.db");

let UI_DIR = path.join(ROOT, "ui_cache");
let UI_ROUTES = [];
let UI_DYN = [];
try {
  const u = require("./uiCache");
  UI_DIR = u.UI_CACHE_DIR || UI_DIR;
  UI_ROUTES = u.UI_ROUTES || [];
  UI_DYN = u.UI_DYNAMIC_ROUTES || [];
} catch { /* routes unknown: skip coverage */ }

/* ------------------------------ formatting ------------------------------ */
const paint = (code) => (s) => (NOCOLOR ? String(s) : `\x1b[${code}m${s}\x1b[0m`);
const red = paint(31), grn = paint(32), yel = paint(33), cyn = paint(36), dim = paint(90), bold = paint(1);
const FILL = ASCII ? "#" : "█";
const EMPTY = ASCII ? "." : "░";
const DOT = ASCII ? "*" : "●";

function bar(pct, w = 28, tone) {
  pct = Math.max(0, Math.min(100, Math.round(pct)));
  const f = Math.round((w * pct) / 100);
  const col = tone || (pct >= 100 ? grn : pct >= 60 ? yel : red);
  return col(FILL.repeat(f)) + dim(EMPTY.repeat(w - f)) + " " + String(pct).padStart(3) + "%";
}
// never show 100% while something is still outstanding
const pctOf = (a, b) => (b <= 0 ? 100 : a >= b ? 100 : Math.min(99, Math.floor((a * 100) / b)));
const label = (s) => dim(String(s).padEnd(18));
const ago = (ms) => {
  if (ms == null || Number.isNaN(ms)) return "never";
  const s = Math.max(0, Math.round(ms / 1000));
  if (s < 60) return `${s}s`;
  if (s < 3600) return `${Math.floor(s / 60)}m ${String(s % 60).padStart(2, "0")}s`;
  return `${Math.floor(s / 3600)}h ${String(Math.floor((s % 3600) / 60)).padStart(2, "0")}m`;
};
const bytes = (n) => (n > 1e9 ? (n / 1e9).toFixed(2) + " GB" : n > 1e6 ? (n / 1e6).toFixed(1) + " MB" : Math.round(n / 1e3) + " KB");
const since = (iso) => (iso ? Date.now() - Date.parse(iso) : null);
const clock = () => new Date().toTimeString().slice(0, 8);
const short = (s, n = 70) => (s && s.length > n ? s.slice(0, n - 1) + "…" : s || "");

function jwtExp(token) {
  try {
    const p = JSON.parse(Buffer.from(String(token).split(".")[1].replace(/-/g, "+").replace(/_/g, "/"), "base64").toString("utf8"));
    return p.exp ? p.exp * 1000 : null;
  } catch { return null; }
}

/* -------------------------------- state --------------------------------- */
const state = {
  db: null, tick: 0, hasSync: new Map(), rowCounts: new Map(),
  ui: null, uiAt: 0, cloud: null, cloudAt: 0, events: [], prev: null,
};
function pushEvent(kind, msg) {
  state.events.push({ t: clock(), kind, msg });
  if (state.events.length > 60) state.events.shift();
}

/* ------------------------------- database ------------------------------- */
function openDb() {
  return new Promise((resolve) => {
    if (!fs.existsSync(DB_PATH)) return resolve(null);
    const d = new sqlite3.Database(DB_PATH, sqlite3.OPEN_READONLY, (e) => {
      if (e) return resolve(null);
      try { d.configure("busyTimeout", 3000); } catch { /* ignore */ }
      resolve(d);
    });
  });
}
const q = (sql, params = []) =>
  new Promise((res) => {
    if (!state.db) return res(null);
    state.db.all(sql, params, (e, rows) => res(e ? null : rows));
  });

async function collectDb() {
  if (!state.db) state.db = await openDb();
  if (!state.db) return { ok: false };
  const out = { ok: true };
  const tabs = await q("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name");
  if (!tabs) { state.db = null; return { ok: false }; }

  const SYS = new Set(["_bridge_meta", "_rpc_outbox", "_local_auth"]);
  const refreshTotals = state.tick % 5 === 0;
  out.tables = [];
  for (const { name } of tabs) {
    if (SYS.has(name)) continue;
    if (!state.hasSync.has(name)) {
      const cols = await q(`PRAGMA table_info("${name}")`);
      state.hasSync.set(name, Boolean(cols && cols.some((c) => c.name === "is_synced")));
    }
    let dirty = 0, oldest = null;
    if (state.hasSync.get(name)) {
      const r = await q(`SELECT COUNT(*) c, MIN(local_updated_at) o FROM "${name}" WHERE is_synced = 0`);
      if (r && r[0]) { dirty = r[0].c; oldest = r[0].o; }
    }
    if (refreshTotals || !state.rowCounts.has(name)) {
      const r = await q(`SELECT COUNT(*) c FROM "${name}"`);
      state.rowCounts.set(name, r && r[0] ? r[0].c : 0);
    }
    out.tables.push({ name, rows: state.rowCounts.get(name), dirty, oldest });
  }

  out.meta = {};
  for (const r of (await q("SELECT key, value FROM _bridge_meta WHERE key NOT LIKE 'delete:%'")) || []) out.meta[r.key] = r.value;
  const del = await q("SELECT COUNT(*) c FROM _bridge_meta WHERE key LIKE 'delete:%'");
  out.tombstones = del && del[0] ? del[0].c : 0;

  const ob = { pending: 0, done: 0, failing: 0, oldest: null, lastErr: null, byFn: [], tokenExp: null, lastSent: null };
  for (const r of (await q("SELECT status s, COUNT(*) c FROM _rpc_outbox GROUP BY status")) || []) {
    if (r.s === 0) ob.pending = r.c; else ob.done += r.c;
  }
  if (ob.pending > 0) {
    const a = await q("SELECT MIN(created_at) o FROM _rpc_outbox WHERE status = 0");
    ob.oldest = a && a[0] ? a[0].o : null;
    const f = await q("SELECT COUNT(*) c FROM _rpc_outbox WHERE status = 0 AND error IS NOT NULL");
    ob.failing = f && f[0] ? f[0].c : 0;
    const e = await q("SELECT fn, error FROM _rpc_outbox WHERE status = 0 AND error IS NOT NULL ORDER BY created_at DESC LIMIT 1");
    ob.lastErr = e && e[0] ? e[0] : null;
    ob.byFn = (await q("SELECT fn, COUNT(*) c FROM _rpc_outbox WHERE status = 0 GROUP BY fn ORDER BY c DESC LIMIT 4")) || [];
    const t = await q("SELECT access_token t FROM _rpc_outbox WHERE status = 0 ORDER BY created_at LIMIT 1");
    ob.tokenExp = t && t[0] ? jwtExp(t[0].t) : null;
  }
  const ls = await q("SELECT MAX(synced_at) m FROM _rpc_outbox WHERE status = 1");
  ob.lastSent = ls && ls[0] ? ls[0].m : null;
  out.outbox = ob;

  // Offline-numbered docs whose RPC already succeeded but local row is still dirty => will be pushed again (duplicate)
  let dup = 0;
  for (const [tbl, col] of [["sales_invoices", "invoice_no"], ["purchase_invoices", "invoice_no"], ["sales_returns", "return_no"], ["purchase_returns", "return_no"]]) {
    const r = await q(
      `SELECT COUNT(*) c FROM "${tbl}" s WHERE s.is_synced = 0 AND s."${col}" LIKE 'OFF-%' ` +
      `AND EXISTS (SELECT 1 FROM _rpc_outbox o WHERE o.status = 1 AND json_extract(o.body, '$.p_local_id') = s.id)`
    );
    if (r && r[0]) dup += r[0].c;
  }
  out.possibleDuplicates = dup;

  const au = await q("SELECT COUNT(*) c FROM _local_auth");
  out.savedLogins = au && au[0] ? au[0].c : 0;

  const size = (f) => { try { return fs.statSync(f).size; } catch { return 0; } };
  out.dbSize = size(DB_PATH);
  out.walSize = size(DB_PATH + "-wal");
  return out;
}

/* -------------------------------- UI cache ------------------------------- */
function collectUi() {
  const o = { exists: false };
  if (!fs.existsSync(UI_DIR)) return o;
  o.exists = true;
  const files = new Map();
  const htmls = [];
  let total = 0, nextFiles = 0;
  (function walk(d) {
    let ents;
    try { ents = fs.readdirSync(d, { withFileTypes: true }); } catch { return; }
    for (const e of ents) {
      const f = path.join(d, e.name);
      if (e.isDirectory()) { walk(f); continue; }
      let s;
      try { s = fs.statSync(f); } catch { continue; }
      const rel = path.relative(UI_DIR, f).split(path.sep).join("/");
      files.set(rel, s.size);
      total += s.size;
      if (rel.startsWith("_next/")) nextFiles += 1;
      if (rel.endsWith(".html")) htmls.push(f);
    }
  })(UI_DIR);

  const has = (p) => {
    if (p === "/" || p === "") return files.has("index.html");
    const rel = p.replace(/^\/+/, "");
    return files.has(rel) || files.has(rel + ".html") || files.has(rel + "/index.html");
  };
  o.files = files.size;
  o.bytes = total;
  o.nextFiles = nextFiles;
  o.routesTotal = UI_ROUTES.length;
  o.routesMissing = UI_ROUTES.filter((r) => !has(r));
  const dyn = UI_DYN.map((p) => p.replace(/:[A-Za-z_]+/g, "__id__"));
  o.dynTotal = dyn.length;
  o.dynHave = dyn.filter(has).length;

  const refs = new Set();
  const res = [/(?:src|href)=["'](\/_next\/[^"']+)["']/gi, /["'](\/_next\/static\/[^"'\s\\]+)\\?["']/gi];
  for (const f of htmls.slice(0, 300)) {
    let t;
    try { t = fs.readFileSync(f, "utf8"); } catch { continue; }
    for (const re of res) {
      re.lastIndex = 0;
      let m;
      while ((m = re.exec(t))) {
        const p = m[1].split("#")[0].split("?")[0];
        if (!p.startsWith("/_next/image")) refs.add(p);
      }
    }
  }
  o.refTotal = refs.size;
  o.refMissing = [...refs].filter((p) => !files.has(p.slice(1)));

  const shell = ["login.html", "login/index.html", "dashboard.html", "dashboard/index.html", "index.html"].some((f) => files.has(f));
  o.usable = shell && nextFiles >= 3;
  o.staging = fs.existsSync(path.join(ROOT, "ui_cache_staging"));
  o.prev = fs.existsSync(path.join(ROOT, "ui_cache_prev"));
  return o;
}

/* --------------------------- bridge + cloud probes ----------------------- */
async function getJson(p) {
  const t = Date.now();
  try {
    const r = await fetch(`http://127.0.0.1:${PORT}${p}`, { signal: AbortSignal.timeout(2500) });
    const data = await r.json().catch(() => null);
    return { ok: r.ok, ms: Date.now() - t, data };
  } catch (e) {
    return { ok: false, ms: Date.now() - t, err: e.message };
  }
}
async function collectBridge() {
  const [health, ping, ui, ready] = await Promise.all([
    getJson("/api/health"),
    getJson("/api/ping"),
    getJson("/api/ui-progress"),
    getJson("/api/readiness"),
  ]);
  return {
    up: health.ok || ping.ok,
    ms: health.ms,
    ping: ping.data || {},
    prog: ui.data || null,
    readiness: ready.ok ? ready.data || null : null,
  };
}
async function collectCloud() {
  if (!SUPABASE_URL) return { ok: null };
  const t = Date.now();
  try {
    await fetch(SUPABASE_URL + "/rest/v1/", {
      method: "HEAD",
      headers: { apikey: SUPABASE_ANON, Authorization: `Bearer ${SUPABASE_ANON}` },
      signal: AbortSignal.timeout(4000),
    });
    return { ok: true, ms: Date.now() - t };
  } catch (e) {
    return { ok: false, ms: Date.now() - t, err: e.message };
  }
}

/* ------------------------------ analysis -------------------------------- */
function analyse(S) {
  const issues = [];
  const add = (lvl, msg) => issues.push({ lvl, msg });
  const { db, ui, b, cloud } = S;

  if (!b.up) add("crit", `Bridge not responding on port ${PORT} (data still readable from disk)`);
  if (cloud.ok === false) add("warn", "Cloud (Supabase) unreachable - bridge is in offline mode");
  if (!db.ok) { add("crit", "local_data.db not found or unreadable"); }
  else {
    const dirtyTotal = db.tables.reduce((a, t) => a + t.dirty, 0);
    const oldestDirty = db.tables.map((t) => t.oldest).filter(Boolean).sort()[0];
    const online = b.up && cloud.ok !== false;
    if (oldestDirty && online && since(oldestDirty) > 5 * 60 * 1000)
      add("warn", `${dirtyTotal} row(s) waiting to upload for ${ago(since(oldestDirty))} while online - sync may be stuck`);

    const ob = db.outbox;
    if (ob.pending > 0 && ob.tokenExp && ob.tokenExp < Date.now())
      add("crit", `Queued actions use an EXPIRED login token (${ago(Date.now() - ob.tokenExp)} ago) - they cannot sync until re-queued`);
    if (ob.failing > 0)
      add("crit", `${ob.failing} queued action(s) failing: ${short((ob.lastErr && ob.lastErr.error) || "unknown error", 60)}`);
    else if (ob.pending > 0 && online && since(ob.oldest) > 10 * 60 * 1000)
      add("warn", `Offline queue has ${ob.pending} item(s), oldest ${ago(since(ob.oldest))} - not draining`);
    if (db.possibleDuplicates > 0)
      add("crit", `${db.possibleDuplicates} document(s) already sent via RPC but still marked unsynced - will be pushed AGAIN (duplicates)`);

    const pullAge = since(db.meta.last_pull_at);
    const autoPullOn =
      db.meta.auto_pull_enabled === "1" || db.meta.auto_pull_enabled === "true";
    // Phase 0: only expect frequent pulls when Settings auto-pull is ON.
    if (
      autoPullOn &&
      b.up &&
      cloud.ok !== false &&
      (pullAge == null || pullAge > 6 * 60 * 1000)
    )
      add("warn", `Last data pull ${pullAge == null ? "never" : ago(pullAge) + " ago"} (auto-pull on — expected every ~2 min)`);
    if (db.tombstones > 0)
      add("warn", `${db.tombstones} local delete(s) are never sent to the cloud and may reappear after next pull`);
    const scopeCfg = ENV_BRIDGE_CODE || db.meta.bridge_business_code;
    if (b.up && scopeCfg && !db.meta.active_business_id)
      add("warn", `BRIDGE_BUSINESS_CODE is ${scopeCfg} but active business not set — connect internet and restart bridge`);
  }

  if (!ui.exists || !ui.usable) add("crit", "UI cache missing/unusable - offline screens will not load");
  else {
    if (ui.refMissing.length > 0) add("warn", `UI cache incomplete: ${ui.refMissing.length} referenced asset(s) missing`);
    if (ui.routesMissing.length > 0) add("warn", `${ui.routesMissing.length} UI route(s) not cached`);
    if (ui.prev) add("warn", "ui_cache_prev exists - a previous cache swap was interrupted");
  }
  const lvl = issues.some((i) => i.lvl === "crit") ? 2 : issues.length ? 1 : 0;
  return { issues, lvl };
}

function diffEvents(S) {
  const { db, b, cloud } = S;
  const snap = {
    bridge: b.up, cloud: cloud.ok,
    dirty: db.ok ? db.tables.reduce((a, t) => a + t.dirty, 0) : null,
    pend: db.ok ? db.outbox.pending : null, fail: db.ok ? db.outbox.failing : null,
    sent: db.ok ? db.outbox.done : null,
    pull: db.ok ? db.meta.last_pull_at : null, uiAt: db.ok ? db.meta.ui_cache_synced_at : null,
    ui: b.prog && b.prog.running ? b.prog.phase : "idle", uiOk: b.prog ? b.prog.ok : null,
  };
  const p = state.prev;
  if (!p) { pushEvent("info", "Monitor started"); }
  else {
    if (p.bridge !== snap.bridge) pushEvent(snap.bridge ? "ok" : "bad", snap.bridge ? "Bridge came online" : "Bridge went offline");
    if (p.cloud !== snap.cloud && snap.cloud != null) pushEvent(snap.cloud ? "ok" : "warn", snap.cloud ? "Cloud reachable again" : "Cloud became unreachable");
    if (p.dirty != null && snap.dirty != null && p.dirty !== snap.dirty)
      pushEvent(snap.dirty < p.dirty ? "ok" : "info", `Rows pending upload ${p.dirty} -> ${snap.dirty}`);
    if (p.sent != null && snap.sent != null && snap.sent > p.sent) pushEvent("ok", `${snap.sent - p.sent} queued action(s) sent to cloud`);
    if (p.pend != null && snap.pend != null && snap.pend > p.pend) pushEvent("info", `${snap.pend - p.pend} action(s) added to offline queue`);
    if (p.fail != null && snap.fail != null && snap.fail > p.fail) pushEvent("bad", "A queued action failed to sync");
    if (p.pull && snap.pull && p.pull !== snap.pull) pushEvent("info", "Data pull from cloud completed");
    if (p.ui !== snap.ui) pushEvent("info", snap.ui === "idle" ? (snap.uiOk === false ? "UI sync FAILED" : "UI sync finished") : `UI sync: ${snap.ui}`);
  }
  state.prev = snap;
}

/* ------------------------------- rendering ------------------------------- */
function render(S, verdict) {
  const { db, ui, b, cloud } = S;
  const W = Math.min(process.stdout.columns || 80, 96);
  const rule = dim((ASCII ? "-" : "─").repeat(Math.max(20, W - 2)));
  const L = [];
  const head = (t) => { L.push(""); L.push(bold(cyn(t))); L.push(rule); };

  L.push(bold(cyn("LOCAL BRIDGE MONITOR")) + dim(`   ${clock()}   port ${PORT}   refresh ${INTERVAL / 1000}s`));
  L.push(rule);
  const status = verdict.lvl === 2 ? red(bold("CRITICAL")) : verdict.lvl === 1 ? yel(bold("ATTENTION")) : grn(bold("ALL GOOD"));
  L.push(label("Overall") + status);
  for (const i of verdict.issues) L.push("  " + (i.lvl === "crit" ? red((ASCII ? "x " : "✖ ") + i.msg) : yel((ASCII ? "! " : "▲ ") + i.msg)));

  /* data sync */
  head("DATA SYNC");
  if (!db.ok) L.push(red("  local_data.db not readable"));
  else {
    const totalRows = db.tables.reduce((a, t) => a + t.rows, 0);
    const dirty = db.tables.reduce((a, t) => a + t.dirty, 0);
    const ob = db.outbox;
    L.push(label("Rows in sync") + bar(pctOf(totalRows - dirty, totalRows)) + dim(`  ${dirty} pending upload / ${totalRows} rows`));
    const sentPct = pctOf(ob.done, ob.done + ob.pending);
    L.push(label("Offline queue") + bar(sentPct) + dim(`  ${ob.pending} pending · `) + (ob.failing ? red(`${ob.failing} failing`) : dim("0 failing")) + dim(` · ${ob.done} sent`));
    const pullAge = since(db.meta.last_pull_at);
    const fresh = pullAge == null ? 0 : Math.max(0, 100 - Math.round((pullAge / 360000) * 100));
    const tone = pullAge == null || pullAge > 360000 ? red : pullAge > 150000 ? yel : grn;
    L.push(label("Last data pull") + bar(fresh, 28, tone) + dim(`  ${pullAge == null ? "never" : ago(pullAge) + " ago"} (cron: 2m)`));
    const oldest = db.tables.map((t) => t.oldest).filter(Boolean).sort()[0];
    L.push(label("Oldest unsynced") + (oldest ? yel(ago(since(oldest))) : grn("none")));
    L.push(label("Last queue send") + (ob.lastSent ? ago(since(ob.lastSent)) + " ago" : dim("never")));
    if (db.tombstones) L.push(label("Unsent deletes") + yel(String(db.tombstones)));
    const pend = db.tables.filter((t) => t.dirty > 0).sort((a, c) => c.dirty - a.dirty).slice(0, 6);
    if (pend.length) {
      L.push(dim("  pending by table:"));
      const mx = pend[0].dirty;
      for (const t of pend) L.push("   " + t.name.padEnd(22) + bar(Math.max(4, (t.dirty * 100) / mx), 18, yel) + dim(`  ${t.dirty}`));
    }
    if (ob.byFn.length) L.push(dim("  queued: ") + ob.byFn.map((f) => `${f.fn} x${f.c}`).join(dim(" · ")));
    if (ob.lastErr) L.push(red("  last error: ") + short(`${ob.lastErr.fn}: ${ob.lastErr.error}`, W - 16));
  }

  /* UI cache */
  head("UI CACHE");
  const pr = b.prog;
  if (pr && pr.running) {
    const at = pr.assetsDone + pr.assetsQueued;
    L.push(label("Syncing now") + bar(pr.percent, 28, cyn) + dim(`  ${pr.phase} · pages ${pr.pagesDone}/${pr.pagesTotal} · assets ${pr.assetsDone}/${at}`));
  } else if (pr && pr.phase === "failed") L.push(label("Last sync") + red("FAILED: " + short(pr.error, 60)));
  else L.push(label("Sync") + dim("idle") + dim(db.ok && db.meta.ui_cache_synced_at ? `  last ok ${ago(since(db.meta.ui_cache_synced_at))} ago` : "  never synced"));
  if (!ui.exists) L.push(red("  ui_cache folder missing"));
  else {
    const rOk = ui.routesTotal - ui.routesMissing.length;
    L.push(label("Routes cached") + bar(pctOf(rOk, ui.routesTotal)) + dim(`  ${rOk}/${ui.routesTotal}`));
    const aOk = ui.refTotal - ui.refMissing.length;
    L.push(label("Asset integrity") + bar(pctOf(aOk, ui.refTotal)) + dim(`  ${aOk}/${ui.refTotal} referenced files present`));
    L.push(label("Dyn. templates") + dim(`${ui.dynHave}/${ui.dynTotal} (optional)`));
    L.push(label("Size") + dim(`${ui.files} files · ${bytes(ui.bytes)} · ${ui.nextFiles} in _next`));
    if (ui.refMissing.length) L.push(red("  missing: ") + short(ui.refMissing.slice(0, 3).join(", "), W - 14));
    if (ui.routesMissing.length) L.push(yel("  routes not cached: ") + short(ui.routesMissing.slice(0, 5).join(", "), W - 24));
    if (ui.staging) L.push(dim("  staging folder present (sync running or interrupted)"));
  }

  /* bridge */
  head("BRIDGE");
  L.push(label("Process") + (b.up ? grn(`${DOT} online`) + dim(`  ${b.ms}ms`) : red(`${DOT} OFFLINE`)));
  L.push(label("Cloud") + (cloud.ok === null ? dim("no SUPABASE_URL in .env") : cloud.ok ? grn(`${DOT} reachable`) + dim(`  ${cloud.ms}ms`) : red(`${DOT} unreachable`)));
  if (b.ping && b.ping.tables != null) L.push(label("Tables managed") + String(b.ping.tables));
  const appOrigin =
    (b.ping && b.ping.appOrigin) ||
    (b.readiness && b.readiness.appOriginSet && ENV_APP_ORIGIN) ||
    ENV_APP_ORIGIN ||
    "";
  L.push(label("APP_ORIGIN") + (appOrigin ? dim(short(appOrigin, 52)) : red("not set in .env")));
  const codeCfg =
    (b.readiness && b.readiness.bridgeBusinessCodeConfigured) ||
    ENV_BRIDGE_CODE ||
    (db.ok && db.meta.bridge_business_code) ||
    "";
  const codeResolved =
    (b.readiness && b.readiness.bridgeBusinessCodeResolved) ||
    (db.ok && db.meta.bridge_business_code) ||
    "";
  const scopeReady = b.readiness ? b.readiness.businessScopeReady : Boolean(db.ok && db.meta.active_business_id);
  if (codeCfg || ENV_BRIDGE_CODE) {
    L.push(
      label("Pharmacy code") +
        (codeResolved
          ? grn(String(codeResolved))
          : yel(String(codeCfg || ENV_BRIDGE_CODE) + " (waiting for cloud)"))
    );
  } else if (b.up) L.push(label("Pharmacy code") + yel("not set — set BRIDGE_BUSINESS_CODE in .env"));
  if (b.readiness && codeCfg && !scopeReady)
    L.push("  " + yel((ASCII ? "! " : "▲ ") + "Business scope not ready — stay online and restart bridge"));
  if (db.ok) {
    L.push(label("Offline logins") + String(db.savedLogins));
    L.push(label("Database") + dim(`${bytes(db.dbSize)}  (WAL ${bytes(db.walSize)})`));
    if (db.meta.active_business_id) L.push(label("Active business") + dim(short(db.meta.active_business_id, 36)));
    if (db.meta.last_boot) L.push(label("Last boot") + dim(`${ago(since(db.meta.last_boot))} ago`));
  }

  /* tables */
  if (db.ok) {
    head("TABLES" + (ALL_TABLES ? "" : "  (top 8, --all for every table)"));
    const list = [...db.tables].sort((a, c) => c.rows - a.rows);
    const shown = ALL_TABLES ? list : list.slice(0, 8);
    const mx = Math.max(1, ...shown.map((t) => t.rows));
    for (const t of shown)
      L.push("  " + t.name.padEnd(22) + bar((t.rows * 100) / mx, 20, cyn) + dim(` ${String(t.rows).padStart(7)} rows`) + (t.dirty ? yel(`  ${t.dirty} pending`) : ""));
  }

  /* activity */
  head("ACTIVITY");
  const ev = state.events.slice(-8);
  if (!ev.length) L.push(dim("  (no events yet)"));
  for (const e of ev) {
    const col = e.kind === "ok" ? grn : e.kind === "bad" ? red : e.kind === "warn" ? yel : (s) => s;
    L.push("  " + dim(e.t) + "  " + col(e.msg));
  }
  L.push("");
  L.push(dim("q quit · r refresh now"));
  return L;
}

/* --------------------------------- loop ---------------------------------- */
async function collect(force) {
  state.tick += 1;
  const now = Date.now();
  if (force || !state.ui || now - state.uiAt > 8000) { state.ui = collectUi(); state.uiAt = now; }
  if (force || !state.cloud || now - state.cloudAt > 8000) { state.cloud = await collectCloud(); state.cloudAt = now; }
  const [db, b] = await Promise.all([collectDb(), collectBridge()]);
  return { db, ui: state.ui, b, cloud: state.cloud };
}

let busy = false;
async function frame(force) {
  if (busy) return 0;
  busy = true;
  try {
    const S = await collect(force);
    if (!S.db.ok) S.db = { ok: false };
    diffEvents(S.db.ok ? S : { ...S, db: { ok: false } });
    const verdict = analyse(S);
    const lines = render(S, verdict);
    if (ONCE) process.stdout.write(lines.join("\n") + "\n");
    else if (SIMPLE || ASCII) {
      process.stdout.write(lines.join("\n") + "\n" + dim("--- " + clock() + " ---") + "\n\n");
    } else process.stdout.write("\x1b[H" + lines.map((l) => l + "\x1b[K").join("\n") + "\n\x1b[J");
    return verdict.lvl;
  } catch (e) {
    if (!ONCE) process.stdout.write("\x1b[H\x1b[Jmonitor error: " + e.message + "\n");
    else console.error("monitor error:", e.message);
    return 2;
  } finally {
    busy = false;
  }
}

function quit(code = 0) {
  if (!ONCE) process.stdout.write("\x1b[?25h\n");
  process.exit(code);
}

(async () => {
  if (ONCE) {
    const lvl = await frame(true);
    process.exit(lvl);
  }
  if (!SIMPLE && !ASCII) process.stdout.write("\x1b[2J\x1b[?25l");
  else process.stdout.write("\n");
  process.on("SIGINT", () => quit(0));
  process.on("exit", () => {
    if (!SIMPLE && !ASCII) process.stdout.write("\x1b[?25h");
  });
  if (process.stdin.isTTY) {
    try {
      readline.emitKeypressEvents(process.stdin);
      if (process.stdin.setRawMode) process.stdin.setRawMode(true);
      process.stdin.on("keypress", (_s, key) => {
        if (!key) return;
        if (key.name === "q" || (key.ctrl && key.name === "c")) quit(0);
        if (key.name === "r") frame(true);
      });
    } catch (e) {
      pushEvent("warn", "Keyboard shortcuts unavailable — close window to exit");
      console.error(dim("Tip: run monitor.bat from Command Prompt if q/r keys do not work."));
    }
  } else {
    pushEvent("info", "Not a TTY — close window to exit");
  }
  const loop = async () => {
    await frame(false);
    setTimeout(loop, INTERVAL);
  };
  loop();
})();
