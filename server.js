/**
 * Pharma ERP — Local DB Bridge
 * Local-first SQLite + RAM cache for Windows desktops.
 * Mobile / no-EXE clients continue to use Supabase directly from the PWA.
 */

"use strict";

const { performance } = require("node:perf_hooks");
const path = require("path");
const fs = require("fs");
const crypto = require("crypto");
const net = require("net");
const express = require("express");
const cors = require("cors");
const cron = require("node-cron");
const sqlite3 = require("sqlite3").verbose();
const { createClient } = require("@supabase/supabase-js");
const ws = require("ws");
const http = require("http");
const https = require("https");
const {
  countStockReconciliationLocal,
  listStockReconciliationLocal,
  updateStockReconciliationRateLocal,
} = require("./stockReconciliationLocal");
const { resolvePurchaseLedgerStockRate } = require("./purchaseStockRate");
const { repairPurchaseLedgerRates } = require("./repairPurchaseLedgerRates");
const {
  repairStockLedgerTransactionDates,
} = require("./repairStockLedgerTransactionDates");
const {
  ensureUiCacheDir,
  normalizeAppOrigin,
  syncUiCache,
  getSyncProgress,
  resolveUiFile,
  createUiCacheMiddleware,
  hasUsableUiCache,
  hasHardcoreUiCache,
  getUiCacheReadiness,
} = require("./uiCache");
const {
  getOfflineCoverage,
  canOpenOffline,
  recommendPrefetchPlan,
  runStewardPrefetch,
  STEWARD_PACKS,
} = require("./uiCacheSteward");
const {
  ensureAuthTable,
  saveLocalAuth,
  unlockLocalAuth,
  clearLocalAuth,
  listLocalAuthEmails,
} = require("./authStore");
const {
  readGateEmailFromRequest,
  appendGateSetCookie,
  appendGateClearCookie,
} = require("./bridgeGateSession");
const {
  getCounterLane,
  setCounterLane,
  isCounterLocalLane,
  ensureCounterSessionToken,
  verifyCounterBearer,
} = require("./counterLane");
const {
  laneAllowsTablePull,
  skipScheduledSyncCycle,
  skipBackgroundCloudSync,
} = require("./cloudSync");

function makeSupabaseClient(url, key, options = {}) {
  return createClient(url, key, {
    auth: { persistSession: false, autoRefreshToken: false },
    realtime: { transport: ws },
    ...options,
  });
}

// Load env from local-db-bridge/.env, then parent .env.local / .env
require("dotenv").config({ path: path.join(__dirname, ".env") });
require("dotenv").config({
  path: path.join(__dirname, "..", ".env.local"),
});
require("dotenv").config({ path: path.join(__dirname, "..", ".env") });

const PORT = Number(process.env.PORT || process.env.LOCAL_BRIDGE_PORT || 5000);
const SUPABASE_URL = (
  process.env.NEXT_PUBLIC_SUPABASE_URL ||
  process.env.SUPABASE_URL ||
  ""
).replace(/\/$/, "");
const SUPABASE_ANON_KEY =
  process.env.NEXT_PUBLIC_SUPABASE_ANON_KEY || process.env.SUPABASE_ANON_KEY || "";
const SUPABASE_SERVICE_KEY =
  process.env.SUPABASE_SERVICE_ROLE_KEY || SUPABASE_ANON_KEY;
const APP_ORIGIN = normalizeAppOrigin(
  process.env.APP_ORIGIN ||
    process.env.NEXT_PUBLIC_APP_ORIGIN ||
    process.env.NEXT_PUBLIC_SITE_URL ||
    ""
);

/** Billing PC: set e.g. B01 — bridge scopes all pulls to this pharmacy from first boot. */
function getConfiguredBridgeBusinessCode() {
  const raw =
    process.env.BRIDGE_BUSINESS_CODE ||
    process.env.NEXT_PUBLIC_BRIDGE_BUSINESS_CODE ||
    "";
  return String(raw).trim();
}

function bridgeBusinessScopeRequiredFromEnv() {
  return getConfiguredBridgeBusinessCode().length > 0;
}

if (!SUPABASE_URL || !SUPABASE_ANON_KEY) {
  console.error(
    "[LocalBridge] Missing NEXT_PUBLIC_SUPABASE_URL or NEXT_PUBLIC_SUPABASE_ANON_KEY"
  );
  process.exit(1);
}

const DB_PATH = path.join(__dirname, "local_data.db");
const SCHEMA_CACHE_PATH = path.join(__dirname, "schema_cache.json");
const META_TABLE = "_bridge_meta";
const RPC_OUTBOX = "_rpc_outbox";
/** Phase 3: document command log (source of sync intents; cloud RPCs are adapters). */
const DOC_EVENTS = "_doc_events";
/** Phase 4/5: bump when event-log / sync contract changes (client + Fix sync gate). */
const BRIDGE_SYNC_SCHEMA_VERSION = 5;
/** Stable per SQLite file — generated once at first bootstrap, stored in _bridge_meta. */
const BRIDGE_DB_ID_META_KEY = "bridge_db_id";
/** Phase 5 conflict policy: block | cloud_wins | local_wins */
const SYNC_CONFLICT_POLICIES = new Set(["block", "cloud_wins", "local_wins"]);
/** Phase 4: per-document drain fence (blocks pull snapshot + parallel push for same id). */
const documentSyncFences = new Set();
const SYSTEM_TABLES = new Set([
  META_TABLE,
  RPC_OUTBOX,
  DOC_EVENTS,
  "sqlite_sequence",
]);
let supabaseReachable = true;
let lastPingAt = 0;
/** After WAN failure, avoid hammering Supabase on every RPC (Wi‑Fi up, no internet). */
let offlinePingBackoffUntil = 0;
/** Dev: log per-request phase breakdown (see BRIDGE_REQUEST_TIMING). */
const BRIDGE_REQUEST_TIMING = process.env.BRIDGE_REQUEST_TIMING === "1";
const BRIDGE_REQUEST_TIMING_MIN_MS = Number(
  process.env.BRIDGE_REQUEST_TIMING_MIN_MS ?? 50
);
/** Online smoothness: coalesce background outbox/event drains after local-first replies. */
let backgroundDocumentSyncInFlight = false;
let backgroundDocumentSyncAgain = false;
let backgroundDocumentSyncPartyBody = null;

/** @type {import('sqlite3').Database} */
let db;
/** @type {Map<string, object[]>} */
const ramCache = new Map();
/** @type {Map<string, Set<string>>} */
const tableColumns = new Map();
/** @type {string[]} */
let managedTables = [];

/** HTTP listens before SQLite bootstrap finishes (slow PCs at Windows logon). */
const bridgeBoot = {
  phase: "starting",
  error: null,
  startedAt: new Date().toISOString(),
};

const adminSupabase = makeSupabaseClient(SUPABASE_URL, SUPABASE_SERVICE_KEY);

function dbRun(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.run(sql, params, function onRun(err) {
      if (err) reject(err);
      else resolve(this);
    });
  });
}

function dbAll(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.all(sql, params, (err, rows) => {
      if (err) reject(err);
      else resolve(rows || []);
    });
  });
}

function dbGet(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.get(sql, params, (err, row) => {
      if (err) reject(err);
      else resolve(row);
    });
  });
}

function quoteIdent(name) {
  return `"${String(name).replace(/"/g, '""')}"`;
}

function sqliteType(openapiType, format) {
  if (format === "uuid") return "TEXT";
  if (openapiType === "integer") return "INTEGER";
  if (openapiType === "number") return "REAL";
  if (openapiType === "boolean") return "INTEGER";
  return "TEXT";
}

async function fetchOpenApiSchema() {
  const url = `${SUPABASE_URL}/rest/v1/`;
  try {
    const res = await fetch(url, {
      headers: {
        apikey: SUPABASE_SERVICE_KEY,
        Authorization: `Bearer ${SUPABASE_SERVICE_KEY}`,
        Accept: "application/openapi+json",
      },
    });
    if (!res.ok) {
      throw new Error(`OpenAPI fetch failed: HTTP ${res.status}`);
    }
    const data = await res.json();
    fs.writeFileSync(SCHEMA_CACHE_PATH, JSON.stringify(data, null, 2));
    supabaseReachable = true;
    return data;
  } catch (err) {
    console.warn(`[LocalBridge] Could not fetch remote OpenAPI schema: ${err.message}`);
    supabaseReachable = false;
    
    if (fs.existsSync(SCHEMA_CACHE_PATH)) {
      console.log("[LocalBridge] Offline mode: Loading cached OpenAPI schema from disk…");
      const cached = fs.readFileSync(SCHEMA_CACHE_PATH, "utf-8");
      return JSON.parse(cached);
    }
    
    throw new Error(
      "Cannot connect to Supabase and no cached schema found on disk. Connect online once to initialize."
    );
  }
}

function parseSchemaTables(openapi) {
  const tables = new Map();
  const definitions = openapi.definitions || openapi.components?.schemas || {};

  for (const [defName, def] of Object.entries(definitions)) {
    if (!def || typeof def !== "object") continue;
    if (defName.includes(".") || defName.startsWith("rpc_")) continue;
    const props = def.properties;
    if (!props || typeof props !== "object") continue;

    const cols = [];
    for (const [colName, colDef] of Object.entries(props)) {
      if (!colDef || typeof colDef !== "object") continue;
      const t = colDef.type || (colDef.format === "uuid" ? "string" : "string");
      cols.push({
        name: colName,
        type: sqliteType(t, colDef.format),
      });
    }
    if (cols.length === 0) continue;

    const tableName = defName.replace(/Response$|Row$/, "");
    if (!/^[a-z][a-z0-9_]*$/i.test(tableName)) continue;
    if (!tables.has(tableName) || tables.get(tableName).length < cols.length) {
      tables.set(tableName, cols);
    }
  }

  const paths = openapi.paths || {};
  for (const p of Object.keys(paths)) {
    const m = p.match(/^\/([a-z][a-z0-9_]*)$/i);
    if (!m) continue;
    const tableName = m[1];
    if (!tables.has(tableName)) {
      tables.set(tableName, [{ name: "id", type: "TEXT" }]);
    }
  }

  return tables;
}

async function ensureMetaTable() {
  await dbRun(
    `CREATE TABLE IF NOT EXISTS ${quoteIdent(META_TABLE)} (
      key TEXT PRIMARY KEY,
      value TEXT
    )`
  );
}

const ITEM_BATCH_RATES_TABLE = "item_batch_rates";

async function ensureItemBatchRatesTable() {
  if (await tableExists(ITEM_BATCH_RATES_TABLE)) {
    const finalCols = await dbAll(
      `PRAGMA table_info(${quoteIdent(ITEM_BATCH_RATES_TABLE)})`
    );
    tableColumns.set(
      ITEM_BATCH_RATES_TABLE,
      new Set(finalCols.map((r) => r.name))
    );
    return;
  }
  const cols = [
    { name: "id", type: "TEXT" },
    { name: "business_id", type: "TEXT" },
    { name: "item_id", type: "TEXT" },
    { name: "batch_no", type: "TEXT" },
    { name: "expiry_date", type: "TEXT" },
    { name: "office_rate", type: "REAL" },
    { name: "mrp", type: "REAL" },
    { name: "updated_at", type: "TEXT" },
  ];
  await createLocalTable(ITEM_BATCH_RATES_TABLE, cols);
  await dbRun(
    `CREATE UNIQUE INDEX IF NOT EXISTS item_batch_rates_batch_uidx
     ON ${quoteIdent(ITEM_BATCH_RATES_TABLE)}
     (business_id, item_id, batch_no, expiry_date)`
  );
  if (!managedTables.includes(ITEM_BATCH_RATES_TABLE)) {
    managedTables.push(ITEM_BATCH_RATES_TABLE);
    managedTables.sort();
  }
}

async function upsertItemBatchRateOverlay(
  businessId,
  itemId,
  batchNo,
  officeRate,
  mrp,
  expiry
) {
  if (!businessId) throw new Error("business_id required");
  if (!(officeRate > 0)) throw new Error("Office rate must be > 0");
  await ensureItemBatchRatesTable();
  const trimBatch = String(batchNo ?? "").trim();
  const exp = String(expiry ?? "").slice(0, 10);
  const existing = await dbGet(
    `SELECT * FROM ${quoteIdent(ITEM_BATCH_RATES_TABLE)}
     WHERE ${quoteIdent("business_id")} = ?
       AND ${quoteIdent("item_id")} = ?
       AND trim(${quoteIdent("batch_no")}) = ?
       AND substr(${quoteIdent("expiry_date")}, 1, 10) = ?`,
    [businessId, itemId, trimBatch, exp]
  );
  const id = existing?.id || crypto.randomUUID();
  const nextMrp =
    mrp != null && Number.isFinite(mrp)
      ? mrp
      : existing?.mrp != null
        ? existing.mrp
        : null;
  await upsertLocalRow(
    ITEM_BATCH_RATES_TABLE,
    {
      id,
      business_id: businessId,
      item_id: itemId,
      batch_no: trimBatch,
      expiry_date: exp,
      office_rate: officeRate,
      mrp: nextMrp,
      updated_at: new Date().toISOString(),
    },
    { synced: false }
  );
  await loadTableIntoRam(ITEM_BATCH_RATES_TABLE);
}

async function listDistinctBatchesWithBalance(itemId, businessId) {
  if (!(await tableExists("stock_ledger"))) return [];
  const params = [itemId];
  let sql = `SELECT ${quoteIdent("batch_no")} AS batch_no,
    substr(${quoteIdent("expiry_date")}, 1, 10) AS expiry_date,
    SUM(${quoteIdent("qty_in")} - ${quoteIdent("qty_out")}) AS balance
    FROM ${quoteIdent("stock_ledger")}
    WHERE ${quoteIdent("item_id")} = ?`;
  if (businessId && tableHasColumn("stock_ledger", "business_id")) {
    sql += ` AND ${quoteIdent("business_id")} = ?`;
    params.push(businessId);
  }
  sql += ` GROUP BY ${quoteIdent("batch_no")}, substr(${quoteIdent("expiry_date")}, 1, 10)
    HAVING ABS(SUM(${quoteIdent("qty_in")} - ${quoteIdent("qty_out")})) > 0.0001`;
  return dbAll(sql, params);
}

function overlayRowForBatch(overlays, batchNo, expiry) {
  const trimBatch = String(batchNo ?? "").trim();
  const exp = String(expiry ?? "").slice(0, 10);
  return (overlays || []).find(
    (o) =>
      String(o.batch_no ?? "").trim() === trimBatch &&
      String(o.expiry_date ?? "").slice(0, 10) === exp
  );
}

/** Fast batch picker: SQL balances + rate overlays (no full ledger scan). */
async function queryAvailableBatchesForItem(businessId, itemId) {
  if (!itemId) return [];
  const balances = await listDistinctBatchesWithBalance(itemId, businessId);
  let itemOffice = null;
  let itemMrp = null;
  if (await tableExists("items")) {
    const item = await dbGet(
      `SELECT ${quoteIdent("office_rate")}, ${quoteIdent("mrp")} FROM ${quoteIdent("items")} WHERE ${quoteIdent("id")} = ?`,
      [itemId]
    );
    if (item) {
      itemOffice =
        item.office_rate != null ? Number(item.office_rate) : null;
      itemMrp = item.mrp != null ? Number(item.mrp) : null;
    }
  }
  let overlays = [];
  if (
    businessId &&
    (await tableExists(ITEM_BATCH_RATES_TABLE))
  ) {
    overlays = await dbAll(
      `SELECT * FROM ${quoteIdent(ITEM_BATCH_RATES_TABLE)}
       WHERE ${quoteIdent("item_id")} = ? AND ${quoteIdent("business_id")} = ?`,
      [itemId, businessId]
    );
  }
  const out = balances.map((b) => {
    const ov = overlayRowForBatch(overlays, b.batch_no, b.expiry_date);
    const office =
      ov?.office_rate != null && Number(ov.office_rate) > 0
        ? Number(ov.office_rate)
        : itemOffice;
    const mrp =
      ov?.mrp != null && Number(ov.mrp) > 0 ? Number(ov.mrp) : itemMrp;
    return {
      batch_no: b.batch_no,
      expiry_date: b.expiry_date ?? "",
      balance: Number(b.balance ?? 0),
      avg_cost: null,
      avg_mrp: mrp != null && mrp > 0 ? mrp : null,
      office_rate: office != null && office > 0 ? office : null,
    };
  });
  out.sort(
    (a, b) =>
      new Date(a.expiry_date).getTime() - new Date(b.expiry_date).getTime()
  );
  return out;
}

async function createLocalTable(tableName, columns) {
  const colDefs = columns.map(
    (c) => `${quoteIdent(c.name)} ${c.type}`
  );
  if (!columns.some((c) => c.name === "is_synced")) {
    colDefs.push(`${quoteIdent("is_synced")} INTEGER DEFAULT 1`);
  }
  if (!columns.some((c) => c.name === "local_updated_at")) {
    colDefs.push(`${quoteIdent("local_updated_at")} TEXT`);
  }
  if (!columns.some((c) => c.name === "doc_revision")) {
    colDefs.push(`${quoteIdent("doc_revision")} INTEGER DEFAULT 0`);
  }
  if (!columns.some((c) => c.name === "last_acked_revision")) {
    colDefs.push(`${quoteIdent("last_acked_revision")} INTEGER DEFAULT 0`);
  }

  const pk = columns.find((c) => c.name === "id")
    ? `, PRIMARY KEY (${quoteIdent("id")})`
    : "";

  await dbRun(
    `CREATE TABLE IF NOT EXISTS ${quoteIdent(tableName)} (${colDefs.join(", ")}${pk})`
  );

  const existing = await dbAll(`PRAGMA table_info(${quoteIdent(tableName)})`);
  const existingNames = new Set(existing.map((r) => r.name));
  for (const c of columns) {
    if (!existingNames.has(c.name)) {
      await dbRun(
        `ALTER TABLE ${quoteIdent(tableName)} ADD COLUMN ${quoteIdent(c.name)} ${c.type}`
      );
    }
  }
  if (!existingNames.has("is_synced")) {
    await dbRun(
      `ALTER TABLE ${quoteIdent(tableName)} ADD COLUMN ${quoteIdent("is_synced")} INTEGER DEFAULT 1`
    );
  }
  if (!existingNames.has("local_updated_at")) {
    await dbRun(
      `ALTER TABLE ${quoteIdent(tableName)} ADD COLUMN ${quoteIdent("local_updated_at")} TEXT`
    );
  }
  if (!existingNames.has("doc_revision")) {
    await dbRun(
      `ALTER TABLE ${quoteIdent(tableName)} ADD COLUMN ${quoteIdent("doc_revision")} INTEGER DEFAULT 0`
    );
  }
  if (!existingNames.has("last_acked_revision")) {
    await dbRun(
      `ALTER TABLE ${quoteIdent(tableName)} ADD COLUMN ${quoteIdent("last_acked_revision")} INTEGER DEFAULT 0`
    );
  }

  const finalCols = await dbAll(`PRAGMA table_info(${quoteIdent(tableName)})`);
  tableColumns.set(
    tableName,
    new Set(finalCols.map((r) => r.name))
  );
}

async function tableRowCount(tableName) {
  const row = await dbGet(
    `SELECT COUNT(*) AS c FROM ${quoteIdent(tableName)}`
  );
  return Number(row?.c || 0);
}

async function hydrateTable(tableName, businessId) {
  return rehydrateTableFromSupabase(tableName, {
    initialOnly: true,
    businessId: businessId ?? undefined,
  });
}

const CHILD_TABLE_BY_PARENT = {
  sales_items: { fk: "invoice_id", parent: "sales_invoices" },
  purchase_items: { fk: "invoice_id", parent: "purchase_invoices" },
  sales_return_items: { fk: "return_id", parent: "sales_returns" },
  purchase_return_items: { fk: "return_id", parent: "purchase_returns" },
  payment_allocations: { fk: "payment_id", parent: "payments" },
};

/** Parent tables before line-item / allocation tables (alphabetical order breaks bootstrap). */
function orderManagedTablesForBootstrap(tableNames) {
  const childTables = new Set(Object.keys(CHILD_TABLE_BY_PARENT));
  const parents = tableNames.filter((n) => !childTables.has(n)).sort();
  const children = tableNames.filter((n) => childTables.has(n)).sort();
  return [...parents, ...children];
}

async function tableExists(tableName) {
  const row = await dbGet(
    `SELECT 1 AS x FROM sqlite_master WHERE type = 'table' AND name = ?`,
    [tableName]
  );
  return Boolean(row);
}

/**
 * Schema/knowledge check — never use ramCache alone as "table has no data".
 * stock_ledger is managed but deliberately kept out of RAM.
 */
function isLocalManagedTable(tableName) {
  if (!tableName || SYSTEM_TABLES.has(tableName)) return false;
  return (
    tableColumns.has(tableName) ||
    managedTables.includes(tableName) ||
    ramCache.has(tableName)
  );
}

/**
 * Ensure a table is in RAM for fast GET/list. stock_ledger never stays in RAM —
 * returns true if the SQLite table exists so callers use SQL helpers instead.
 */
async function ensureTableInRam(tableName) {
  if (!tableName) return false;
  if (tableName === "stock_ledger") {
    return isLocalManagedTable(tableName) || (await tableExists(tableName));
  }
  if (ramCache.has(tableName)) return true;
  if (!(await tableExists(tableName))) return false;
  await loadTableIntoRam(tableName);
  return ramCache.has(tableName);
}

/** After SQLite mutation: refresh RAM, or invalidate for stock_ledger. */
async function refreshTableRam(tableName) {
  if (!tableName) return;
  if (tableName === "stock_ledger") {
    invalidateStockLedgerRam();
    return;
  }
  if (await tableExists(tableName)) {
    await loadTableIntoRam(tableName);
  }
}

function tableHasColumn(tableName, column) {
  return tableColumns.get(tableName)?.has(column) ?? false;
}

function stripBridgeOnlyRpcParams(fn, body) {
  if (!body || typeof body !== "object") return body;
  const out = { ...body };
  if (fn !== "save_item") {
    delete out.p_local_id;
  }
  delete out.p_bridge_revision;
  if (!RPC_RESERVED_SEQUENCE_FNS.has(fn)) {
    delete out.p_reserved_sequence;
  }
  if (fn === "save_sales_return" || fn === "save_purchase_return") {
    if (!out.custom_return_no && out.custom_invoice_no) {
      out.custom_return_no = out.custom_invoice_no;
    }
    delete out.custom_invoice_no;
  }
  return out;
}

/** Phase 2: local-only revision for document headers (not sent to Supabase). */
const DOC_REVISION_HEADER_TABLES = new Set([
  "sales_invoices",
  "purchase_invoices",
  "sales_returns",
  "purchase_returns",
  "items",
]);

async function ensureDocRevisionColumns() {
  for (const tableName of DOC_REVISION_HEADER_TABLES) {
    if (!(await tableExists(tableName))) continue;
    const existing = await dbAll(`PRAGMA table_info(${quoteIdent(tableName)})`);
    const names = new Set(existing.map((r) => r.name));
    if (!names.has("doc_revision")) {
      await dbRun(
        `ALTER TABLE ${quoteIdent(tableName)} ADD COLUMN ${quoteIdent("doc_revision")} INTEGER DEFAULT 0`
      );
    }
    if (!names.has("last_acked_revision")) {
      await dbRun(
        `ALTER TABLE ${quoteIdent(tableName)} ADD COLUMN ${quoteIdent("last_acked_revision")} INTEGER DEFAULT 0`
      );
    }
    const cols = tableColumns.get(tableName);
    if (cols) {
      cols.add("doc_revision");
      cols.add("last_acked_revision");
    } else {
      const finalCols = await dbAll(`PRAGMA table_info(${quoteIdent(tableName)})`);
      tableColumns.set(tableName, new Set(finalCols.map((r) => r.name)));
    }
  }
}

async function setLastAckedRevision(tableName, documentId, revision) {
  if (!tableName || !documentId || !(await tableExists(tableName))) return;
  if (!tableHasColumn(tableName, "last_acked_revision")) return;
  const rev = Number(revision) || 0;
  await dbRun(
    `UPDATE ${quoteIdent(tableName)} SET ${quoteIdent("last_acked_revision")} = ? WHERE ${quoteIdent("id")} = ?`,
    [rev, documentId]
  );
  await loadTableIntoRam(tableName);
}

function isDocumentSyncFenced(documentId) {
  return Boolean(documentId && documentSyncFences.has(documentId));
}

async function getDocumentRevision(tableName, documentId) {
  if (!tableName || !documentId || !(await tableExists(tableName))) return 0;
  if (!tableHasColumn(tableName, "doc_revision")) return 0;
  const row = await dbGet(
    `SELECT ${quoteIdent("doc_revision")} AS r FROM ${quoteIdent(tableName)} WHERE ${quoteIdent("id")} = ?`,
    [documentId]
  );
  const n = Number(row?.r ?? 0);
  return Number.isFinite(n) ? n : 0;
}

async function nextDocumentRevision(tableName, documentId) {
  return (await getDocumentRevision(tableName, documentId)) + 1;
}

/** Stamp outbox body + return revision to persist on header row. */
async function stampBridgeRevisionOnBody(fn, body, tableName, documentId, mode) {
  if (!body || typeof body !== "object" || !tableName || !documentId) return 1;
  const rev =
    mode === "create" ? 1 : await nextDocumentRevision(tableName, documentId);
  body.p_bridge_revision = rev;
  return rev;
}

/** Phase 2: skip outbox save/edit if a newer local revision already exists. */
async function isOutboxRowSupersededByRevision(fn, body) {
  if (!outboxFnIsRevivableDocumentSave(fn)) return false;
  const stamped = Number(body?.p_bridge_revision);
  if (!Number.isFinite(stamped) || stamped <= 0) return false;
  const table = documentTableForSaveRpc(fn);
  const id = documentIdForOutboxCoalesce(fn, body);
  if (!table || !id) return false;
  const current = await getDocumentRevision(table, id);
  return current > stamped;
}

async function resolveCloudInvoiceIdForPayment(invoiceType, localInvoiceId) {
  if (!localInvoiceId || !adminSupabase) return null;
  const table = invoiceType === "purchase" ? "purchase_invoices" : "sales_invoices";
  const local = await dbGet(
    `SELECT invoice_no, business_id FROM ${quoteIdent(table)} WHERE ${quoteIdent("id")} = ?`,
    [localInvoiceId]
  );
  if (!local?.invoice_no) return null;
  let q = adminSupabase
    .from(table)
    .select("id")
    .eq("invoice_no", local.invoice_no);
  if (local.business_id) {
    q = q.eq("business_id", local.business_id);
  }
  const { data, error } = await q.maybeSingle();
  if (error || !data?.id) return null;
  if (data.id === localInvoiceId) return localInvoiceId;
  return data.id;
}

const DOCUMENT_NUMBER_COLUMN = {
  sales_invoices: "invoice_no",
  purchase_invoices: "invoice_no",
  sales_returns: "return_no",
  purchase_returns: "return_no",
};

const DOCUMENT_ALLOC_INVOICE_TYPE = {
  sales_invoices: "sales",
  purchase_invoices: "purchase",
};

const DOCUMENT_CHILD_TABLES = {
  sales_invoices: [{ table: "sales_items", fk: "invoice_id" }],
  purchase_invoices: [{ table: "purchase_items", fk: "invoice_id" }],
  sales_returns: [{ table: "sales_return_items", fk: "return_id" }],
  purchase_returns: [{ table: "purchase_return_items", fk: "return_id" }],
};

/** Document/stock rows must sync via RPC outbox — not blind PostgREST upsert. */
const SYNC_DIRTY_SKIP_TABLES = new Set([
  "sales_invoices",
  "purchase_invoices",
  "sales_returns",
  "purchase_returns",
  "sales_items",
  "purchase_items",
  "sales_return_items",
  "purchase_return_items",
  "stock_ledger",
  "payments",
  "payment_allocations",
  "items",
  "unit_conversions",
]);

const RPC_RESERVED_SEQUENCE_FNS = new Set([
  "save_sales_invoice",
  "save_purchase_invoice",
]);

/** PC Mode: local preview first, then cloud — keeps navigation id in SQLite (online saves). */
const DOCUMENT_LOCAL_FIRST_ONLINE_RPC = new Set([
  "save_sales_invoice",
  "save_purchase_invoice",
  "save_sales_return",
  "save_purchase_return",
  "edit_sales_invoice",
  "edit_purchase_invoice",
  "edit_sales_return",
  "edit_purchase_return",
  "void_sales_invoice",
  "void_purchase_invoice",
  "void_sales_return",
  "void_purchase_return",
  "save_item",
  "update_item",
]);

async function resolveCloudReturnDocumentId(headerTable, localId) {
  if (!localId || !adminSupabase) return null;
  const numCol = DOCUMENT_NUMBER_COLUMN[headerTable];
  if (!numCol) return null;
  const local = await dbGet(
    `SELECT ${quoteIdent(numCol)} AS doc_no, business_id FROM ${quoteIdent(headerTable)} WHERE ${quoteIdent("id")} = ?`,
    [localId]
  );
  if (!local?.doc_no) return null;
  let q = adminSupabase
    .from(headerTable)
    .select("id")
    .eq(numCol, local.doc_no);
  if (local.business_id) {
    q = q.eq("business_id", local.business_id);
  }
  const { data, error } = await q.maybeSingle();
  if (error || !data?.id) return null;
  return data.id === localId ? localId : data.id;
}

/** Supabase row for this doc number (edit must stay edit_*). Not the same as is_synced. */
async function localDocumentHeaderExistsOnCloud(headerTable, documentId) {
  if (!documentId || !adminSupabase) return false;
  const invoiceType = DOCUMENT_ALLOC_INVOICE_TYPE[headerTable];
  if (invoiceType) {
    const cloudId = await resolveCloudInvoiceIdForPayment(
      invoiceType,
      documentId
    );
    return Boolean(cloudId);
  }
  if (DOCUMENT_NUMBER_COLUMN[headerTable]) {
    const cloudId = await resolveCloudReturnDocumentId(headerTable, documentId);
    return Boolean(cloudId);
  }
  return false;
}

async function purgeLocalDocumentHeader(headerTable, documentId) {
  if (!documentId || !(await tableExists(headerTable))) return;
  const allocType = DOCUMENT_ALLOC_INVOICE_TYPE[headerTable];
  for (const child of DOCUMENT_CHILD_TABLES[headerTable] || []) {
    if (!(await tableExists(child.table))) continue;
    await dbRun(
      `DELETE FROM ${quoteIdent(child.table)} WHERE ${quoteIdent(child.fk)} = ?`,
      [documentId]
    );
    await refreshTableRam(child.table);
  }
  if (allocType && (await tableExists("payment_allocations"))) {
    const allocs = await dbAll(
      `SELECT payment_id FROM ${quoteIdent("payment_allocations")}
       WHERE ${quoteIdent("invoice_id")} = ? AND invoice_type = ?`,
      [documentId, allocType]
    );
    for (const row of allocs) {
      const paymentId = row.payment_id;
      await dbRun(
        `DELETE FROM ${quoteIdent("payment_allocations")}
         WHERE ${quoteIdent("invoice_id")} = ? AND invoice_type = ?`,
        [documentId, allocType]
      );
      if (paymentId && (await tableExists("payments"))) {
        const left = await dbGet(
          `SELECT COUNT(*) AS c FROM ${quoteIdent("payment_allocations")} WHERE payment_id = ?`,
          [paymentId]
        );
        if (Number(left?.c || 0) === 0) {
          await dbRun(
            `DELETE FROM ${quoteIdent("payments")} WHERE ${quoteIdent("id")} = ?`,
            [paymentId]
          );
        }
      }
    }
    await refreshTableRam("payment_allocations");
    await refreshTableRam("payments");
  }
  if (await tableExists("stock_ledger")) {
    await dbRun(
      `DELETE FROM ${quoteIdent("stock_ledger")} WHERE ${quoteIdent("reference_id")} = ?`,
      [documentId]
    );
    await refreshTableRam("stock_ledger");
  }
  await dbRun(
    `DELETE FROM ${quoteIdent(headerTable)} WHERE ${quoteIdent("id")} = ?`,
    [documentId]
  );
  await refreshTableRam(headerTable);
}

async function dedupeLocalDocumentsByNumber(headerTable, keepId, businessId) {
  const numCol = DOCUMENT_NUMBER_COLUMN[headerTable];
  if (!numCol || !keepId) return;
  const keep = await dbGet(
    `SELECT ${quoteIdent(numCol)} AS doc_no, business_id FROM ${quoteIdent(headerTable)} WHERE id = ?`,
    [keepId]
  );
  if (!keep?.doc_no) return;
  const bid = businessId ?? keep.business_id ?? null;
  const dupes = await dbAll(
    `SELECT id FROM ${quoteIdent(headerTable)}
     WHERE ${quoteIdent(numCol)} = ? AND ${quoteIdent("id")} != ?`,
    [keep.doc_no, keepId]
  );
  for (const row of dupes) {
    if (!row?.id) continue;
    if (bid) {
      const hdr = await dbGet(
        `SELECT business_id FROM ${quoteIdent(headerTable)} WHERE id = ?`,
        [row.id]
      );
      if (
        hdr?.business_id != null &&
        hdr.business_id !== bid &&
        hdr.business_id !== ""
      ) {
        continue;
      }
    }
    await purgeLocalDocumentHeader(headerTable, row.id);
  }
}

async function localDocumentHeaderExists(headerTable, id) {
  if (!id || !headerTable || !(await tableExists(headerTable))) return false;
  const row = await dbGet(
    `SELECT ${quoteIdent("id")} AS id FROM ${quoteIdent(headerTable)} WHERE ${quoteIdent("id")} = ?`,
    [id]
  );
  return Boolean(row?.id);
}

/** When cloud hydrate misses, repoint the local preview to the cloud id (PC Mode navigation). */
async function repointLocalDocumentToCloudId(headerTable, localId, cloudId, cloudData) {
  if (!localId || !cloudId || localId === cloudId) return;
  if (!(await localDocumentHeaderExists(headerTable, localId))) return;
  if (await localDocumentHeaderExists(headerTable, cloudId)) {
    await purgeLocalDocumentHeader(headerTable, localId);
    return;
  }
  const numCol = DOCUMENT_NUMBER_COLUMN[headerTable];
  const raw = await dbGet(
    `SELECT * FROM ${quoteIdent(headerTable)} WHERE ${quoteIdent("id")} = ?`,
    [localId]
  );
  if (!raw) return;
  const shadow = parseRowJson(raw);
  const docNo =
    (numCol && cloudData && cloudData[numCol]) ||
    (numCol && shadow[numCol]) ||
    null;
  const merged = { ...shadow, id: cloudId };
  if (numCol && docNo) merged[numCol] = docNo;
  if (cloudData?.status) merged.status = cloudData.status;
  if (cloudData?.payment_status) merged.payment_status = cloudData.payment_status;
  await upsertLocalRow(headerTable, merged, { synced: true });

  for (const child of DOCUMENT_CHILD_TABLES[headerTable] || []) {
    if (!(await tableExists(child.table))) continue;
    await dbRun(
      `UPDATE ${quoteIdent(child.table)} SET ${quoteIdent(child.fk)} = ? WHERE ${quoteIdent(child.fk)} = ?`,
      [cloudId, localId]
    );
    await refreshTableRam(child.table);
  }
  if (await tableExists("stock_ledger")) {
    await dbRun(
      `UPDATE ${quoteIdent("stock_ledger")}
       SET ${quoteIdent("reference_id")} = ?,
           ${quoteIdent("reference_no")} = COALESCE(?, ${quoteIdent("reference_no")})
       WHERE ${quoteIdent("reference_id")} = ?`,
      [cloudId, docNo, localId]
    );
    await refreshTableRam("stock_ledger");
  }
  await dbRun(
    `DELETE FROM ${quoteIdent(headerTable)} WHERE ${quoteIdent("id")} = ?`,
    [localId]
  );
  await refreshTableRam(headerTable);
  console.log(
    `[LocalBridge] Repointed local ${headerTable} ${localId} → cloud ${cloudId}`
  );
}

async function resolveNavigationDocumentId(table, body, cloudData, localPreview) {
  const cloudId =
    cloudData && typeof cloudData === "object" ? cloudData.id : cloudData;
  const localId =
    body?.p_local_id || body?.p_return_id || body?.p_invoice_id || localPreview?.id;
  if (cloudId && (await localDocumentHeaderExists(table, cloudId))) {
    return cloudId;
  }
  if (localId && (await localDocumentHeaderExists(table, localId))) {
    return localId;
  }
  return cloudId || localId || null;
}

async function buildClientDocumentRpcPayload(fn, body, cloudData, localPreview) {
  const table = documentTableForSaveRpc(fn);
  const out =
    cloudData && typeof cloudData === "object"
      ? { ...cloudData }
      : { id: cloudData };
  if (!table) return out;
  const navId = await resolveNavigationDocumentId(
    table,
    body,
    cloudData,
    localPreview
  );
  if (navId) out.id = navId;
  if (localPreview?.invoice_no && !out.invoice_no) {
    out.invoice_no = localPreview.invoice_no;
  }
  if (localPreview?.return_no && !out.return_no) {
    out.return_no = localPreview.return_no;
  }
  return out;
}

async function reconcileAfterCloudDocumentSave(fn, body, cloudData) {
  const table = documentTableForSaveRpc(fn);
  if (!table || !cloudData || typeof cloudData !== "object") return;
  const cloudId = cloudData.id;
  if (!cloudId) return;
  const localId = body?.p_local_id || body?.p_return_id;
  const businessId =
    body?.p_target_business_id ||
    body?.invoice_data?.business_id ||
    body?.return_data?.business_id ||
    (await getActiveBusinessId());

  const cloudLocal = await localDocumentHeaderExists(table, cloudId);

  if (localId && localId !== cloudId) {
    if (cloudLocal) {
      if (await localDocumentHeaderExists(table, localId)) {
        await purgeLocalDocumentHeader(table, localId);
        console.log(
          `[LocalBridge] Removed local shadow ${table} ${localId} → cloud ${cloudId}`
        );
      }
    } else if (await localDocumentHeaderExists(table, localId)) {
      await repointLocalDocumentToCloudId(table, localId, cloudId, cloudData);
    }
  }

  if (await localDocumentHeaderExists(table, cloudId)) {
    await dedupeLocalDocumentsByNumber(table, cloudId, businessId);
  }
}

/** Legacy invalid local numbers (pre–sequence-only PC Mode). Never valid on cloud. */
const OFF_PLACEHOLDER_DOC_NO_RE = /^OFF-(SI|PI|SR|PR)-/i;

async function purgeOffPlaceholderOutboxRows() {
  const rows = await dbAll(
    `SELECT id, body FROM ${quoteIdent(RPC_OUTBOX)} WHERE status = 0`
  );
  for (const row of rows) {
    if (OFF_PLACEHOLDER_DOC_NO_RE.test(String(row.body || ""))) {
      await dbRun(`DELETE FROM ${quoteIdent(RPC_OUTBOX)} WHERE id = ?`, [
        row.id,
      ]);
    }
  }
}

/**
 * Remove OFF-SI / OFF-PI / OFF-SR / OFF-PR placeholder docs from local SQLite only.
 * Deletes line items + stock_ledger for that reference (restores batch balances).
 */
async function purgeOffPlaceholderDocuments(businessId) {
  if (!businessId) return;
  let removed = 0;
  for (const table of Object.keys(DOCUMENT_NUMBER_COLUMN)) {
    if (!(await tableExists(table))) continue;
    const numCol = DOCUMENT_NUMBER_COLUMN[table];
    const rows = await dbAll(
      `SELECT id, ${quoteIdent(numCol)} AS doc_no FROM ${quoteIdent(table)}
       WHERE business_id = ? OR business_id IS NULL OR business_id = ''`,
      [businessId]
    );
    for (const row of rows) {
      if (!row?.doc_no || !OFF_PLACEHOLDER_DOC_NO_RE.test(row.doc_no)) continue;
      await purgeLocalDocumentHeader(table, row.id);
      removed += 1;
      console.log(
        `[LocalBridge] Purged legacy OFF placeholder ${table} ${row.doc_no}`
      );
    }
  }
  await purgeOffPlaceholderOutboxRows();
  if (removed > 0) {
    console.log(
      `[LocalBridge] Removed ${removed} OFF-* placeholder document(s); stock ledger rows for those refs cleared`
    );
  }
}

async function runLocalDocumentRepairs(businessId) {
  if (!businessId) return;
  await repairDuplicateDocumentHeaders(businessId);
  await purgeOffPlaceholderDocuments(businessId);
}

async function repairDuplicateDocumentHeaders(businessId) {
  if (!businessId) return;
  await pingSupabase();
  if (!supabaseReachable) return;
  for (const table of Object.keys(DOCUMENT_NUMBER_COLUMN)) {
    if (!(await tableExists(table))) continue;
    const numCol = DOCUMENT_NUMBER_COLUMN[table];
    const rows = await dbAll(
      `SELECT id, ${quoteIdent(numCol)} AS doc_no FROM ${quoteIdent(table)}
       WHERE business_id = ? OR business_id IS NULL OR business_id = ''`,
      [businessId]
    );
    const byNo = new Map();
    for (const row of rows) {
      if (!row?.doc_no) continue;
      if (!byNo.has(row.doc_no)) byNo.set(row.doc_no, []);
      byNo.get(row.doc_no).push(row.id);
    }
    for (const [docNo, ids] of byNo) {
      if (ids.length < 2) continue;
      let canonical = ids[0];
      if (adminSupabase) {
        const { data: cloudRow } = await adminSupabase
          .from(table)
          .select("id")
          .eq(numCol, docNo)
          .eq("business_id", businessId)
          .maybeSingle();
        if (cloudRow?.id) canonical = cloudRow.id;
      }
      for (const id of ids) {
        if (id !== canonical) {
          await purgeLocalDocumentHeader(table, id);
        }
      }
      if (!ids.includes(canonical)) {
        await rehydrateTableFromSupabase(table, { businessId });
      }
      console.log(
        `[LocalBridge] Deduped ${table} ${docNo}: kept ${canonical}, removed ${ids.length - 1} shadow(s)`
      );
    }
  }
}

const VOID_RPC_HEADER_TABLE = {
  void_sales_invoice: "sales_invoices",
  void_purchase_invoice: "purchase_invoices",
  void_sales_return: "sales_returns",
  void_purchase_return: "purchase_returns",
};

/** Permanent delete RPCs — mirror cloud removal in local SQLite (idempotent). */
const LOCAL_HARD_DELETE_RPC = {
  delete_sales_invoice: {
    header: "sales_invoices",
    children: [
      { table: "sales_items", fk: "invoice_id" },
      { table: "payment_allocations", fk: "invoice_id" },
    ],
    ledger: true,
  },
  delete_purchase_invoice: {
    header: "purchase_invoices",
    children: [
      { table: "purchase_items", fk: "invoice_id" },
      { table: "payment_allocations", fk: "invoice_id" },
    ],
    ledger: true,
  },
  delete_sales_return: {
    header: "sales_returns",
    children: [{ table: "sales_return_items", fk: "return_id" }],
    ledger: true,
  },
  delete_purchase_return: {
    header: "purchase_returns",
    children: [{ table: "purchase_return_items", fk: "return_id" }],
    ledger: true,
  },
  delete_item: {
    header: "items",
    children: [],
    ledger: false,
    /** Cloud delete_item removes all ledger rows for this item_id. */
    stockLedgerByItemId: true,
  },
};

async function purgeLocalHardDeleteDocument(fn, id) {
  if (!id || typeof id !== "string") return null;
  const spec = LOCAL_HARD_DELETE_RPC[fn];
  if (!spec) return null;
  for (const child of spec.children) {
    if (!(await tableExists(child.table))) continue;
    await dbRun(
      `DELETE FROM ${quoteIdent(child.table)} WHERE ${quoteIdent(child.fk)} = ?`,
      [id]
    );
    await refreshTableRam(child.table);
  }
  if (spec.ledger && (await tableExists("stock_ledger"))) {
    await dbRun(
      `DELETE FROM ${quoteIdent("stock_ledger")} WHERE ${quoteIdent("reference_id")} = ?`,
      [id]
    );
    await refreshTableRam("stock_ledger");
  }
  if (spec.stockLedgerByItemId && (await tableExists("stock_ledger"))) {
    await dbRun(
      `DELETE FROM ${quoteIdent("stock_ledger")} WHERE ${quoteIdent("item_id")} = ?`,
      [id]
    );
    await refreshTableRam("stock_ledger");
  }
  if (await tableExists(spec.header)) {
    await dbRun(
      `DELETE FROM ${quoteIdent(spec.header)} WHERE ${quoteIdent("id")} = ?`,
      [id]
    );
    await refreshTableRam(spec.header);
  }
  return { id };
}

/** Cloud already removed the row (or id never existed there) — drop matching local ghost. */
function isCloudHardDeleteNotFoundError(fn, message) {
  if (!LOCAL_HARD_DELETE_RPC[fn]) return false;
  const m = String(message || "").toLowerCase();
  if (fn === "delete_sales_invoice") return m.includes("sales invoice not found");
  if (fn === "delete_purchase_invoice") {
    return m.includes("purchase invoice not found");
  }
  if (fn === "delete_sales_return") return m.includes("sales return not found");
  if (fn === "delete_purchase_return") {
    return m.includes("purchase return not found");
  }
  if (fn === "delete_item") return m.includes("item not found");
  return false;
}

async function purgeLocalHardDeleteIfCloudNotFound(fn, body, errorMessage) {
  if (!isCloudHardDeleteNotFoundError(fn, errorMessage)) return false;
  const localId =
    typeof body?.p_id === "string" && body.p_id.trim()
      ? body.p_id.trim()
      : null;
  if (!localId) return false;
  await purgeLocalHardDeleteDocument(fn, localId);
  console.log(
    `[LocalBridge] Cloud ${fn} not found — purged local ghost ${localId}`
  );
  return true;
}

const STOCK_DOCUMENT_MOVEMENT_TYPES = new Set([
  "purchase",
  "sales",
  "purchase_return",
  "sales_return",
]);

function stockLedgerReversalAlreadyExists(original, adjustments) {
  const wantIn = Number(original.qty_out ?? 0);
  const wantOut = Number(original.qty_in ?? 0);
  return adjustments.some((adj) => {
    if (adj.item_id !== original.item_id) return false;
    if (String(adj.batch_no ?? "") !== String(original.batch_no ?? "")) {
      return false;
    }
    const adjExp = String(adj.expiry_date ?? "").slice(0, 10);
    const origExp = String(original.expiry_date ?? "").slice(0, 10);
    if (adjExp !== origExp) return false;
    if (Math.abs(Number(adj.qty_in ?? 0) - wantIn) > 0.0001) return false;
    if (Math.abs(Number(adj.qty_out ?? 0) - wantOut) > 0.0001) return false;
    const adjRate = Number(adj.rate ?? 0);
    const origRate = Number(original.rate ?? 0);
    return Math.abs(adjRate - origRate) <= 0.0001;
  });
}

async function loadStockLedgerRowsForReference(referenceId) {
  const rows = await dbAll(
    `SELECT * FROM ${quoteIdent("stock_ledger")} WHERE ${quoteIdent("reference_id")} = ?`,
    [referenceId]
  );
  return (rows || []).map(parseRowJson);
}

async function isLocalDocumentSynced(headerTable, documentId) {
  if (!documentId || !(await tableExists(headerTable))) return true;
  const row = await dbGet(
    `SELECT ${quoteIdent("is_synced")} AS s FROM ${quoteIdent(headerTable)} WHERE ${quoteIdent("id")} = ?`,
    [documentId]
  );
  if (!row) return true;
  return Number(row.s ?? 1) === 1;
}

/** Mirror invoice_payment_edit_is_locked (phase 49). */
async function localInvoicePaymentEditIsLocked(invoiceType, invoiceId, businessId) {
  if (!(await tableExists("payment_allocations"))) return false;
  let sql = `SELECT DISTINCT payment_id FROM ${quoteIdent("payment_allocations")}
    WHERE invoice_type = ? AND ${quoteIdent("invoice_id")} = ?`;
  const params = [invoiceType, invoiceId];
  if (businessId && tableHasColumn("payment_allocations", "business_id")) {
    sql += ` AND (${quoteIdent("business_id")} IS NULL OR ${quoteIdent("business_id")} = '' OR ${quoteIdent("business_id")} = ?)`;
    params.push(businessId);
  }
  const rows = await dbAll(sql, params);
  const paymentIds = rows.map((r) => r.payment_id).filter(Boolean);
  if (paymentIds.length === 0) return false;
  if (paymentIds.length > 1) return true;
  const paymentId = paymentIds[0];
  const others = await dbAll(
    `SELECT invoice_id, invoice_type FROM ${quoteIdent("payment_allocations")} WHERE payment_id = ?`,
    [paymentId]
  );
  return others.some(
    (o) => o.invoice_id !== invoiceId || o.invoice_type !== invoiceType
  );
}

async function localBatchBalance(itemId, batchNo, businessId) {
  if (!(await tableExists("stock_ledger"))) return 0;
  const rows = await dbAll(
    `SELECT qty_in, qty_out, business_id FROM ${quoteIdent("stock_ledger")}
     WHERE item_id = ? AND batch_no = ?`,
    [itemId, batchNo]
  );
  let balance = 0;
  for (const row of rows) {
    if (
      businessId &&
      row.business_id != null &&
      row.business_id !== "" &&
      row.business_id !== businessId
    ) {
      continue;
    }
    balance += Number(row.qty_in ?? 0) - Number(row.qty_out ?? 0);
  }
  return balance;
}

async function localSalesOutQtyForInvoiceBatch(
  invoiceId,
  itemId,
  batchNo,
  businessId
) {
  const rows = await dbAll(
    `SELECT qty_out, business_id FROM ${quoteIdent("stock_ledger")}
     WHERE reference_id = ? AND transaction_type = 'sales'
       AND item_id = ? AND batch_no = ?`,
    [invoiceId, itemId, batchNo]
  );
  let out = 0;
  for (const row of rows) {
    if (
      businessId &&
      row.business_id != null &&
      row.business_id !== "" &&
      row.business_id !== businessId
    ) {
      continue;
    }
    out += Number(row.qty_out ?? 0);
  }
  return out;
}

async function assertLocalSalesEditGuards(invoiceId, lineItems, businessId) {
  if (await localInvoicePaymentEditIsLocked("sales", invoiceId, businessId)) {
    throw new Error(
      "Cannot edit — this invoice has payments linked from the Payments screen"
    );
  }
  const lines = Array.isArray(lineItems) ? lineItems : [];
  if (!lines.length) {
    throw new Error("At least one line item is required");
  }

  const returnedRows = await dbAll(
    `SELECT sri.item_id, sri.batch_no, SUM(sri.base_qty) AS returned
     FROM ${quoteIdent("sales_return_items")} sri
     INNER JOIN ${quoteIdent("sales_returns")} sr ON sr.id = sri.return_id
     WHERE sr.original_invoice_id = ?
       AND COALESCE(sr.status, 'active') != 'voided'
     GROUP BY sri.item_id, sri.batch_no`,
    [invoiceId]
  );
  const returnedMap = new Map(
    returnedRows.map((r) => [
      `${r.item_id}|${r.batch_no}`,
      Number(r.returned ?? 0),
    ])
  );

  for (const [key, returnedQty] of returnedMap) {
    const sep = key.indexOf("|");
    const itemId = key.slice(0, sep);
    const batchNo = key.slice(sep + 1);
    const newBase = lines
      .filter(
        (l) =>
          String(l.item_id) === String(itemId) &&
          String(l.batch_no) === String(batchNo)
      )
      .reduce((s, l) => s + Number(l.base_qty ?? l.sale_qty ?? 0), 0);
    if (newBase + 0.0001 < returnedQty) {
      throw new Error(
        `Cannot reduce batch ${batchNo} below ${returnedQty} — units already returned against this invoice.`
      );
    }
  }

  for (const line of lines) {
    const itemId = line.item_id;
    const batchNo = line.batch_no || "NA";
    const baseQty = Number(line.base_qty ?? line.sale_qty ?? 0);
    if (!(baseQty > 0)) continue;
    let available = await localBatchBalance(itemId, batchNo, businessId);
    available += await localSalesOutQtyForInvoiceBatch(
      invoiceId,
      itemId,
      batchNo,
      businessId
    );
    if (available + 0.0001 < baseQty) {
      throw new Error(
        `Insufficient stock for batch ${batchNo} (need ${baseQty}, available ${available.toFixed(2)})`
      );
    }
  }
}

async function assertLocalPurchaseEditGuards(invoiceId, lineItems, businessId) {
  if (await localInvoicePaymentEditIsLocked("purchase", invoiceId, businessId)) {
    throw new Error(
      "Cannot edit — this invoice has payments linked from the Payments screen"
    );
  }
  const lines = Array.isArray(lineItems) ? lineItems : [];
  if (!lines.length) {
    throw new Error("At least one line item is required");
  }

  const oldRows = await dbAll(
    `SELECT item_id, batch_no,
            SUM(qty + COALESCE(free_qty, 0)) AS stock_in
     FROM ${quoteIdent("purchase_items")}
     WHERE invoice_id = ?
     GROUP BY item_id, batch_no`,
    [invoiceId]
  );
  const oldMap = new Map(
    oldRows.map((r) => [
      `${r.item_id}|${r.batch_no}`,
      Number(r.stock_in ?? 0),
    ])
  );
  const newMap = new Map();
  for (const line of lines) {
    const key = `${line.item_id}|${line.batch_no}`;
    const qty =
      Number(line.qty ?? 0) + Number(line.free_qty ?? 0);
    newMap.set(key, (newMap.get(key) ?? 0) + qty);
  }
  const keys = new Set([...oldMap.keys(), ...newMap.keys()]);
  for (const key of keys) {
    const oldIn = oldMap.get(key) ?? 0;
    const newIn = newMap.get(key) ?? 0;
    if (newIn < oldIn) {
      const sep = key.indexOf("|");
      const itemId = key.slice(0, sep);
      const batchNo = key.slice(sep + 1);
      const balance = await localBatchBalance(itemId, batchNo, businessId);
      if (balance - (oldIn - newIn) < -0.0001) {
        throw new Error(
          `Cannot reduce batch ${batchNo} — stock from this purchase has already been sold.`
        );
      }
    }
  }

  const returnedRows = await dbAll(
    `SELECT pri.item_id, pri.batch_no, SUM(pri.qty) AS returned
     FROM ${quoteIdent("purchase_return_items")} pri
     INNER JOIN ${quoteIdent("purchase_returns")} pr ON pr.id = pri.return_id
     WHERE pr.original_invoice_id = ?
       AND COALESCE(pr.status, 'active') != 'voided'
     GROUP BY pri.item_id, pri.batch_no`,
    [invoiceId]
  );
  for (const row of returnedRows) {
    const newQty = lines
      .filter(
        (l) =>
          String(l.item_id) === String(row.item_id) &&
          String(l.batch_no) === String(row.batch_no)
      )
      .reduce((s, l) => s + Number(l.qty ?? 0), 0);
    const returnedQty = Number(row.returned ?? 0);
    if (newQty + 0.0001 < returnedQty) {
      throw new Error(
        `Cannot reduce batch ${row.batch_no} below ${returnedQty} — units already returned against this invoice.`
      );
    }
  }
}

async function deleteLocalDocumentLinesAndStock(
  invoiceId,
  lineTable,
  fkColumn,
  ledgerType
) {
  if (await tableExists(lineTable)) {
    await dbRun(
      `DELETE FROM ${quoteIdent(lineTable)} WHERE ${quoteIdent(fkColumn)} = ?`,
      [invoiceId]
    );
    await refreshTableRam(lineTable);
  }
  if (ledgerType && (await tableExists("stock_ledger"))) {
    await dbRun(
      `DELETE FROM ${quoteIdent("stock_ledger")}
       WHERE ${quoteIdent("reference_id")} = ? AND ${quoteIdent("transaction_type")} = ?`,
      [invoiceId, ledgerType]
    );
    invalidateStockLedgerRam();
  }
}

/** Local-only headers use save_* on cloud; rows already in Supabase must use edit_*. */
async function resolveCloudRpcFromOutbox(fn, body) {
  if (fn === "edit_sales_invoice" && body?.p_invoice_id) {
    const onCloud = await localDocumentHeaderExistsOnCloud(
      "sales_invoices",
      body.p_invoice_id
    );
    if (!onCloud) {
      const { p_invoice_id, ...rest } = body;
      return {
        fn: "save_sales_invoice",
        body: { ...rest, p_local_id: p_invoice_id },
      };
    }
  }
  if (fn === "edit_purchase_invoice" && body?.p_invoice_id) {
    const onCloud = await localDocumentHeaderExistsOnCloud(
      "purchase_invoices",
      body.p_invoice_id
    );
    if (!onCloud) {
      const { p_invoice_id, ...rest } = body;
      return {
        fn: "save_purchase_invoice",
        body: { ...rest, p_local_id: p_invoice_id },
      };
    }
  }
  if (fn === "edit_sales_return" && body?.p_return_id) {
    const onCloud = await localDocumentHeaderExistsOnCloud(
      "sales_returns",
      body.p_return_id
    );
    if (!onCloud) {
      const { p_return_id, ...rest } = body;
      return {
        fn: "save_sales_return",
        body: { ...rest, p_local_id: p_return_id },
      };
    }
  }
  if (fn === "edit_purchase_return" && body?.p_return_id) {
    const onCloud = await localDocumentHeaderExistsOnCloud(
      "purchase_returns",
      body.p_return_id
    );
    if (!onCloud) {
      const { p_return_id, ...rest } = body;
      return {
        fn: "save_purchase_return",
        body: { ...rest, p_local_id: p_return_id },
      };
    }
  }
  if (fn === "update_item" && body?.p_item_id) {
    const synced = await isLocalDocumentSynced("items", body.p_item_id);
    if (!synced) {
      const { p_item_id, ...rest } = body;
      return {
        fn: "save_item",
        body: { ...rest, p_local_id: p_item_id },
      };
    }
  }
  return { fn, body };
}

/** Mirror Supabase reverse_stock_for_document — same batch/expiry, swap qty in/out. */
async function reverseStockForDocumentLocally(referenceId, businessId) {
  if (!referenceId) {
    return { reversed: 0, skipped: 0 };
  }
  const ledger = await loadStockLedgerRowsForReference(referenceId);
  const originals = ledger.filter((row) =>
    STOCK_DOCUMENT_MOVEMENT_TYPES.has(row.transaction_type)
  );
  const adjustments = ledger.filter(
    (row) => row.transaction_type === "adjustment"
  );
  const today = new Date().toISOString().slice(0, 10);
  let reversed = 0;
  let skipped = 0;
  for (const sl of originals) {
    if (stockLedgerReversalAlreadyExists(sl, adjustments)) {
      skipped += 1;
      continue;
    }
    await upsertLocalRow(
      "stock_ledger",
      {
        id: crypto.randomUUID(),
        business_id: businessId || sl.business_id,
        transaction_date: today,
        transaction_type: "adjustment",
        reference_id: referenceId,
        item_id: sl.item_id,
        batch_no: sl.batch_no,
        expiry_date: sl.expiry_date,
        qty_in: Number(sl.qty_out ?? 0),
        qty_out: Number(sl.qty_in ?? 0),
        rate: sl.rate ?? null,
        mrp: sl.mrp ?? null,
        office_rate: sl.office_rate ?? null,
        reference_no: sl.reference_no ?? null,
      },
      { synced: false }
    );
    reversed += 1;
    adjustments.push({
      item_id: sl.item_id,
      batch_no: sl.batch_no,
      expiry_date: sl.expiry_date,
      qty_in: Number(sl.qty_out ?? 0),
      qty_out: Number(sl.qty_in ?? 0),
      rate: sl.rate ?? null,
    });
  }
  if (reversed > 0) {
    invalidateStockLedgerRam();
  }
  return { reversed, skipped };
}

/** Mirror phase49 sync_embedded_invoice_payment for PC Mode local edit. */
async function syncEmbeddedInvoicePaymentLocally(
  invoiceType,
  invoiceId,
  businessId,
  newTotal
) {
  const total = Number(newTotal);
  if (!(total >= 0) || !(await tableExists("payment_allocations"))) return;

  const row = await dbGet(
    `SELECT pa.payment_id, pa.allocated_amount, p.amount
     FROM ${quoteIdent("payment_allocations")} pa
     INNER JOIN ${quoteIdent("payments")} p ON p.id = pa.payment_id
     WHERE pa.invoice_type = ? AND pa.invoice_id = ?
     ORDER BY pa.id
     LIMIT 1`,
    [invoiceType, invoiceId]
  );
  if (!row?.payment_id) return;

  const paymentId = row.payment_id;
  const allAllocs = await dbAll(
    `SELECT invoice_id, invoice_type FROM ${quoteIdent("payment_allocations")} WHERE payment_id = ?`,
    [paymentId]
  );
  const otherAllocs = allAllocs.filter(
    (a) =>
      a.invoice_type !== invoiceType || String(a.invoice_id) !== String(invoiceId)
  );
  if (otherAllocs.length > 0) return;

  const paymentAmount = Number(row.amount ?? 0);
  const allocAmount = Number(row.allocated_amount ?? 0);
  if (
    allAllocs.length !== 1 ||
    Math.abs(paymentAmount - allocAmount) > 0.0001
  ) {
    return;
  }

  const paymentRow = await dbGet(
    `SELECT * FROM ${quoteIdent("payments")} WHERE ${quoteIdent("id")} = ?`,
    [paymentId]
  );
  if (!paymentRow) return;

  await upsertLocalRow(
    "payments",
    { ...parseRowJson(paymentRow), amount: total },
    { synced: false }
  );
  const allocRows = await dbAll(
    `SELECT * FROM ${quoteIdent("payment_allocations")}
     WHERE payment_id = ? AND invoice_type = ? AND invoice_id = ?`,
    [paymentId, invoiceType, invoiceId]
  );
  for (const alloc of allocRows) {
    await upsertLocalRow(
      "payment_allocations",
      { ...parseRowJson(alloc), allocated_amount: total },
      { synced: false }
    );
  }
  await loadTableIntoRam("payments");
  await loadTableIntoRam("payment_allocations");

  if (invoiceType === "sales") {
    await recalcSalesInvoicePaymentStatusLocally(invoiceId);
  } else if (invoiceType === "purchase") {
    await recalcPurchaseInvoicePaymentStatusLocally(invoiceId);
  }
}

async function recalcSalesInvoicePaymentStatusLocally(invoiceId) {
  if (!invoiceId || !(await tableExists("sales_invoices"))) return;
  const inv = await dbGet(
    `SELECT * FROM ${quoteIdent("sales_invoices")} WHERE ${quoteIdent("id")} = ?`,
    [invoiceId]
  );
  if (!inv) return;
  const allocRow = await dbGet(
    `SELECT COALESCE(SUM(allocated_amount), 0) AS s FROM ${quoteIdent("payment_allocations")}
     WHERE invoice_id = ? AND invoice_type = 'sales'`,
    [invoiceId]
  );
  const allocated = Number(allocRow?.s ?? 0);
  const total = Number(inv.total_amount ?? 0);
  let payment_status = "unpaid";
  if (allocated + 0.0001 >= total) payment_status = "paid";
  else if (allocated > 0) payment_status = "partial";
  await upsertLocalRow(
    "sales_invoices",
    { ...parseRowJson(inv), payment_status },
    { synced: false }
  );
  await loadTableIntoRam("sales_invoices");
}

/** Mirror cloud void_sales_invoice payment cleanup (allocations + orphan payments). */
async function reversePaymentsForVoidedSalesInvoice(invoiceId) {
  if (!invoiceId || !(await tableExists("payment_allocations"))) {
    return { removedAllocations: 0 };
  }
  const allocs = await dbAll(
    `SELECT id, payment_id FROM ${quoteIdent("payment_allocations")}
     WHERE invoice_id = ? AND invoice_type = 'sales'`,
    [invoiceId]
  );
  if (!allocs.length) return { removedAllocations: 0 };

  const touchedPayments = new Set();
  for (const alloc of allocs) {
    await dbRun(
      `DELETE FROM ${quoteIdent("payment_allocations")} WHERE ${quoteIdent("id")} = ?`,
      [alloc.id]
    );
    if (alloc.payment_id) touchedPayments.add(alloc.payment_id);
  }

  for (const paymentId of touchedPayments) {
    const remaining = await dbAll(
      `SELECT allocated_amount FROM ${quoteIdent("payment_allocations")} WHERE payment_id = ?`,
      [paymentId]
    );
    if (!(await tableExists("payments"))) continue;
    if (!remaining.length) {
      await dbRun(
        `DELETE FROM ${quoteIdent("payments")} WHERE ${quoteIdent("id")} = ?`,
        [paymentId]
      );
    } else {
      const total = remaining.reduce(
        (sum, row) => sum + Number(row.allocated_amount ?? 0),
        0
      );
      await dbRun(
        `UPDATE ${quoteIdent("payments")} SET amount = ? WHERE ${quoteIdent("id")} = ?`,
        [total, paymentId]
      );
    }
  }

  await refreshTableRam("payment_allocations");
  await refreshTableRam("payments");
  await recalcSalesInvoicePaymentStatusLocally(invoiceId);
  return { removedAllocations: allocs.length };
}

async function reconcilePaymentsAfterSalesVoidFromCloud(invoiceId) {
  if (!invoiceId || !adminSupabase || !(await tableExists("payment_allocations"))) {
    return;
  }
  const localAllocs = await dbAll(
    `SELECT payment_id FROM ${quoteIdent("payment_allocations")}
     WHERE invoice_id = ? AND invoice_type = 'sales'`,
    [invoiceId]
  );
  const paymentIds = new Set(
    localAllocs.map((row) => row.payment_id).filter(Boolean)
  );

  await dbRun(
    `DELETE FROM ${quoteIdent("payment_allocations")}
     WHERE invoice_id = ? AND invoice_type = 'sales'`,
    [invoiceId]
  );

  const { data: cloudAllocs, error: allocErr } = await adminSupabase
    .from("payment_allocations")
    .select("*")
    .eq("invoice_id", invoiceId)
    .eq("invoice_type", "sales");
  if (allocErr) {
    console.warn(
      "[LocalBridge] reconcilePaymentsAfterSalesVoidFromCloud allocs",
      allocErr.message
    );
  } else {
    for (const row of cloudAllocs || []) {
      if (row.payment_id) paymentIds.add(row.payment_id);
      await upsertLocalRow("payment_allocations", row, { synced: true });
    }
  }

  for (const paymentId of paymentIds) {
    const { data: payAllocs, error: payAllocErr } = await adminSupabase
      .from("payment_allocations")
      .select("*")
      .eq("payment_id", paymentId);
    if (payAllocErr) continue;

    await dbRun(
      `DELETE FROM ${quoteIdent("payment_allocations")} WHERE payment_id = ?`,
      [paymentId]
    );
    for (const row of payAllocs || []) {
      await upsertLocalRow("payment_allocations", row, { synced: true });
    }

    if (!(await tableExists("payments"))) continue;
    const { data: payment, error: payErr } = await adminSupabase
      .from("payments")
      .select("*")
      .eq("id", paymentId)
      .maybeSingle();
    if (payErr) continue;
    if (payment) {
      await upsertLocalRow("payments", payment, { synced: true });
    } else {
      await dbRun(
        `DELETE FROM ${quoteIdent("payments")} WHERE ${quoteIdent("id")} = ?`,
        [paymentId]
      );
    }
  }

  await refreshTableRam("payment_allocations");
  await refreshTableRam("payments");
  await recalcSalesInvoicePaymentStatusLocally(invoiceId);
}

async function recalcPurchaseInvoicePaymentStatusLocally(invoiceId) {
  if (!invoiceId || !(await tableExists("purchase_invoices"))) return;
  const inv = await dbGet(
    `SELECT * FROM ${quoteIdent("purchase_invoices")} WHERE ${quoteIdent("id")} = ?`,
    [invoiceId]
  );
  if (!inv) return;
  const allocRow = await dbGet(
    `SELECT COALESCE(SUM(allocated_amount), 0) AS s FROM ${quoteIdent("payment_allocations")}
     WHERE invoice_id = ? AND invoice_type = 'purchase'`,
    [invoiceId]
  );
  const allocated = Number(allocRow?.s ?? 0);
  const total = Number(inv.total_amount ?? 0);
  let payment_status = "unpaid";
  if (allocated + 0.0001 >= total) payment_status = "paid";
  else if (allocated > 0) payment_status = "partial";
  await upsertLocalRow(
    "purchase_invoices",
    { ...parseRowJson(inv), payment_status },
    { synced: false }
  );
  await loadTableIntoRam("purchase_invoices");
}

/** Mirror cloud void_purchase_invoice payment cleanup (allocations + orphan payments). */
async function reversePaymentsForVoidedPurchaseInvoice(invoiceId) {
  if (!invoiceId || !(await tableExists("payment_allocations"))) {
    return { removedAllocations: 0 };
  }
  const allocs = await dbAll(
    `SELECT id, payment_id FROM ${quoteIdent("payment_allocations")}
     WHERE invoice_id = ? AND invoice_type = 'purchase'`,
    [invoiceId]
  );
  if (!allocs.length) return { removedAllocations: 0 };

  const touchedPayments = new Set();
  for (const alloc of allocs) {
    await dbRun(
      `DELETE FROM ${quoteIdent("payment_allocations")} WHERE ${quoteIdent("id")} = ?`,
      [alloc.id]
    );
    if (alloc.payment_id) touchedPayments.add(alloc.payment_id);
  }

  for (const paymentId of touchedPayments) {
    const remaining = await dbAll(
      `SELECT allocated_amount FROM ${quoteIdent("payment_allocations")} WHERE payment_id = ?`,
      [paymentId]
    );
    if (!(await tableExists("payments"))) continue;
    if (!remaining.length) {
      await dbRun(
        `DELETE FROM ${quoteIdent("payments")} WHERE ${quoteIdent("id")} = ?`,
        [paymentId]
      );
    } else {
      const total = remaining.reduce(
        (sum, row) => sum + Number(row.allocated_amount ?? 0),
        0
      );
      await dbRun(
        `UPDATE ${quoteIdent("payments")} SET amount = ? WHERE ${quoteIdent("id")} = ?`,
        [total, paymentId]
      );
    }
  }

  await refreshTableRam("payment_allocations");
  await refreshTableRam("payments");
  await recalcPurchaseInvoicePaymentStatusLocally(invoiceId);
  return { removedAllocations: allocs.length };
}

async function reconcilePaymentsAfterPurchaseVoidFromCloud(invoiceId) {
  if (!invoiceId || !adminSupabase || !(await tableExists("payment_allocations"))) {
    return;
  }
  const localAllocs = await dbAll(
    `SELECT payment_id FROM ${quoteIdent("payment_allocations")}
     WHERE invoice_id = ? AND invoice_type = 'purchase'`,
    [invoiceId]
  );
  const paymentIds = new Set(
    localAllocs.map((row) => row.payment_id).filter(Boolean)
  );

  await dbRun(
    `DELETE FROM ${quoteIdent("payment_allocations")}
     WHERE invoice_id = ? AND invoice_type = 'purchase'`,
    [invoiceId]
  );

  const { data: cloudAllocs, error: allocErr } = await adminSupabase
    .from("payment_allocations")
    .select("*")
    .eq("invoice_id", invoiceId)
    .eq("invoice_type", "purchase");
  if (allocErr) {
    console.warn(
      "[LocalBridge] reconcilePaymentsAfterPurchaseVoidFromCloud allocs",
      allocErr.message
    );
  } else {
    for (const row of cloudAllocs || []) {
      if (row.payment_id) paymentIds.add(row.payment_id);
      await upsertLocalRow("payment_allocations", row, { synced: true });
    }
  }

  for (const paymentId of paymentIds) {
    const { data: payAllocs, error: payAllocErr } = await adminSupabase
      .from("payment_allocations")
      .select("*")
      .eq("payment_id", paymentId);
    if (payAllocErr) continue;

    await dbRun(
      `DELETE FROM ${quoteIdent("payment_allocations")} WHERE payment_id = ?`,
      [paymentId]
    );
    for (const row of payAllocs || []) {
      await upsertLocalRow("payment_allocations", row, { synced: true });
    }

    if (!(await tableExists("payments"))) continue;
    const { data: payment, error: payErr } = await adminSupabase
      .from("payments")
      .select("*")
      .eq("id", paymentId)
      .maybeSingle();
    if (payErr) continue;
    if (payment) {
      await upsertLocalRow("payments", payment, { synced: true });
    } else {
      await dbRun(
        `DELETE FROM ${quoteIdent("payments")} WHERE ${quoteIdent("id")} = ?`,
        [paymentId]
      );
    }
  }

  await refreshTableRam("payment_allocations");
  await refreshTableRam("payments");
  await recalcPurchaseInvoicePaymentStatusLocally(invoiceId);
}

async function applyDocumentVoidLocally(fn, body, referenceId) {
  const id =
    referenceId ||
    (typeof body?.p_id === "string" && body.p_id.trim() ? body.p_id.trim() : null);
  if (!id) return null;
  const table = VOID_RPC_HEADER_TABLE[fn];
  if (!table) return null;

  const scoped =
    typeof body?.p_target_business_id === "string" &&
    body.p_target_business_id.trim()
      ? body.p_target_business_id.trim()
      : null;
  const businessId = scoped || (await getActiveBusinessId()) || null;

  const existing = await dbGet(
    `SELECT * FROM ${quoteIdent(table)} WHERE ${quoteIdent("id")} = ?`,
    [id]
  );
  if (existing) {
    await upsertLocalRow(
      table,
      {
        ...parseRowJson(existing),
        status: "voided",
        voided_at: new Date().toISOString(),
      },
      { synced: false }
    );
    await loadTableIntoRam(table);
  }

  if (fn === "void_sales_invoice") {
    await reversePaymentsForVoidedSalesInvoice(id);
  }
  if (fn === "void_purchase_invoice") {
    await reversePaymentsForVoidedPurchaseInvoice(id);
  }

  await reverseStockForDocumentLocally(
    id,
    businessId || existing?.business_id || null
  );

  await refreshTableRam("stock_ledger");

  if (existing && table) {
    const onCloud = await localDocumentHeaderExistsOnCloud(table, id);
    if (!onCloud) {
      await finalizeLocalOnlyDocument(id, table);
    }
  }

  return { id };
}

/** After cloud void, replace local ledger rows for this document with cloud truth (avoids duplicate reversals). */
async function reconcileStockLedgerForDocumentFromCloud(referenceId) {
  if (!referenceId || !adminSupabase) {
    return;
  }
  const { data: rows, error } = await adminSupabase
    .from("stock_ledger")
    .select("*")
    .eq("reference_id", referenceId);
  if (error) {
    console.warn(
      "[LocalBridge] reconcileStockLedgerForDocumentFromCloud",
      error.message
    );
    return;
  }
  await dbRun(
    `DELETE FROM ${quoteIdent("stock_ledger")} WHERE ${quoteIdent("reference_id")} = ?`,
    [referenceId]
  );
  for (const row of rows || []) {
    await upsertLocalRow("stock_ledger", row, { synced: true });
  }
  await refreshTableRam("stock_ledger");
}

async function completeCloudDocumentSync(fn, body, cloudData) {
  if (LOCAL_HARD_DELETE_RPC[fn] && body?.p_id) {
    await purgeLocalHardDeleteDocument(fn, body.p_id);
    return;
  }
  // Quick save→edit: never let a stale cloud ack overwrite a newer local revision.
  if (await isOutboxRowSupersededByRevision(fn, body)) {
    console.warn(
      "[LocalBridge] skip hydrate — newer local doc_revision than cloud ack",
      fn,
      body?.p_bridge_revision
    );
    return;
  }
  try {
    await hydrateAfterRpc(fn, cloudData, body);
  } catch (hydrateErr) {
    console.warn(
      "[LocalBridge] hydrateAfterRpc failed in completeCloudDocumentSync — recovering",
      hydrateErr
    );
    await recoverAfterCloudHydrateFailure(fn, body, cloudData);
  }
  if (await isOutboxRowSupersededByRevision(fn, body)) {
    console.warn(
      "[LocalBridge] abort post-hydrate reconcile — newer local revision",
      fn
    );
    return;
  }
  await reconcileAfterCloudDocumentSave(fn, body, cloudData);
  const saveTable = documentTableForSaveRpc(fn);
  if (saveTable && cloudData && typeof cloudData === "object" && cloudData.id) {
    await dedupeLocalDocumentsByNumber(
      saveTable,
      cloudData.id,
      (await getActiveBusinessId()) ||
        body?.p_target_business_id ||
        body?.invoice_data?.business_id ||
        body?.return_data?.business_id ||
        null
    );
    // Children already replaced inside hydrateAfterRpc — no second Phase 1 snapshot.
  }
  const voidTable = VOID_RPC_HEADER_TABLE[fn];
  if (voidTable && cloudData && typeof cloudData === "object" && cloudData.id) {
    await dedupeLocalDocumentsByNumber(
      voidTable,
      cloudData.id,
      (await getActiveBusinessId()) || body?.p_target_business_id || null
    );
    await applyDocumentVoidLocally(fn, body, cloudData.id);
    await reconcileStockLedgerForDocumentFromCloud(cloudData.id);
    if (fn === "void_sales_invoice") {
      await reconcilePaymentsAfterSalesVoidFromCloud(cloudData.id);
    }
    if (fn === "void_purchase_invoice") {
      await reconcilePaymentsAfterPurchaseVoidFromCloud(cloudData.id);
    }
    await dbRun(
      `UPDATE ${quoteIdent(voidTable)} SET ${quoteIdent("is_synced")} = 1 WHERE ${quoteIdent("id")} = ?`,
      [cloudData.id]
    );
    await loadTableIntoRam(voidTable);
  }
}

async function prepareCloudRpcBody(fn, body) {
  const out = stripBridgeOnlyRpcParams(fn, body);
  if (fn === "save_payment" && Array.isArray(out.allocations)) {
    const allocations = [];
    for (const alloc of out.allocations) {
      const next = { ...alloc };
      const type = next.invoice_type;
      const localId = next.invoice_id;
      if (
        (type === "sales" || type === "purchase") &&
        typeof localId === "string" &&
        localId
      ) {
        const cloudId = await resolveCloudInvoiceIdForPayment(type, localId);
        if (cloudId) next.invoice_id = cloudId;
      }
      allocations.push(next);
    }
    out.allocations = allocations;
  }
  if (fn === "edit_sales_invoice" && out.p_invoice_id) {
    const cloudId = await resolveCloudInvoiceIdForPayment(
      "sales",
      out.p_invoice_id
    );
    if (cloudId) out.p_invoice_id = cloudId;
  }
  if (fn === "edit_purchase_invoice" && out.p_invoice_id) {
    const cloudId = await resolveCloudInvoiceIdForPayment(
      "purchase",
      out.p_invoice_id
    );
    if (cloudId) out.p_invoice_id = cloudId;
  }
  if (fn === "edit_sales_return" && out.p_return_id) {
    const cloudId = await resolveCloudReturnDocumentId(
      "sales_returns",
      out.p_return_id
    );
    if (cloudId) out.p_return_id = cloudId;
  }
  if (fn === "edit_purchase_return" && out.p_return_id) {
    const cloudId = await resolveCloudReturnDocumentId(
      "purchase_returns",
      out.p_return_id
    );
    if (cloudId) out.p_return_id = cloudId;
  }
  if (
    (fn === "save_sales_return" || fn === "edit_sales_return") &&
    out.return_data &&
    typeof out.return_data === "object"
  ) {
    const orig = out.return_data.original_invoice_id;
    if (typeof orig === "string" && orig) {
      const cloudId = await resolveCloudInvoiceIdForPayment("sales", orig);
      if (cloudId) {
        out.return_data = { ...out.return_data, original_invoice_id: cloudId };
      }
    }
  }
  if (
    (fn === "save_purchase_return" || fn === "edit_purchase_return") &&
    out.return_data &&
    typeof out.return_data === "object"
  ) {
    const orig = out.return_data.original_invoice_id;
    if (typeof orig === "string" && orig) {
      const cloudId = await resolveCloudInvoiceIdForPayment("purchase", orig);
      if (cloudId) {
        out.return_data = { ...out.return_data, original_invoice_id: cloudId };
      }
    }
  }
  if (out.p_id && typeof out.p_id === "string") {
    if (fn === "void_sales_invoice" || fn === "delete_sales_invoice") {
      const cloudId = await resolveCloudInvoiceIdForPayment("sales", out.p_id);
      if (cloudId) out.p_id = cloudId;
    } else if (
      fn === "void_purchase_invoice" ||
      fn === "delete_purchase_invoice"
    ) {
      const cloudId = await resolveCloudInvoiceIdForPayment(
        "purchase",
        out.p_id
      );
      if (cloudId) out.p_id = cloudId;
    } else if (fn === "void_sales_return" || fn === "delete_sales_return") {
      const cloudId = await resolveCloudReturnDocumentId(
        "sales_returns",
        out.p_id
      );
      if (cloudId) out.p_id = cloudId;
    } else if (
      fn === "void_purchase_return" ||
      fn === "delete_purchase_return"
    ) {
      const cloudId = await resolveCloudReturnDocumentId(
        "purchase_returns",
        out.p_id
      );
      if (cloudId) out.p_id = cloudId;
    }
  }
  return out;
}

async function getMetaValue(key) {
  const row = await dbGet(
    `SELECT value FROM ${quoteIdent(META_TABLE)} WHERE key = ?`,
    [key]
  );
  return row?.value ?? null;
}

/** Scheduled / sync-now / boot cloud pull. Default off — push-only until Settings enables it. */
async function isAutoPullEnabled() {
  const v = await getMetaValue("auto_pull_enabled");
  return v === "1" || v === "true";
}

async function setAutoPullEnabled(enabled) {
  await setMetaValue("auto_pull_enabled", enabled ? "1" : "0");
}

/** Phase 5: multi-PC edit conflict handling. Default block. */
async function getSyncConflictPolicy() {
  const v = String((await getMetaValue("sync_conflict_policy")) || "block")
    .trim()
    .toLowerCase();
  return SYNC_CONFLICT_POLICIES.has(v) ? v : "block";
}

async function setSyncConflictPolicy(policy) {
  const v = String(policy || "block").trim().toLowerCase();
  if (!SYNC_CONFLICT_POLICIES.has(v)) {
    throw new Error("syncConflictPolicy must be block, cloud_wins, or local_wins");
  }
  await setMetaValue("sync_conflict_policy", v);
}

/** Phase 0/5: persist defaults so status/UI never treat “missing” as unknown. */
async function ensureAutoPullDefault() {
  const v = await getMetaValue("auto_pull_enabled");
  if (v === null || v === undefined || String(v).trim() === "") {
    await setAutoPullEnabled(false);
    console.log(
      "[LocalBridge] Phase 0: auto-pull defaulted to OFF (scheduled sync = push only)"
    );
  }
  const policy = await getMetaValue("sync_conflict_policy");
  if (policy === null || policy === undefined || String(policy).trim() === "") {
    await setSyncConflictPolicy("block");
    console.log(
      "[LocalBridge] Phase 5: sync conflict policy defaulted to block"
    );
  }
}

async function setMetaValue(key, value) {
  await dbRun(
    `INSERT INTO ${quoteIdent(META_TABLE)} (key, value) VALUES (?, ?)
     ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
    [key, String(value)]
  );
}

function isBridgeDbId(value) {
  return (
    typeof value === "string" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(
      value
    )
  );
}

/** One UUID per local_data.db — never derived from path, mtime, or hostname. */
async function ensureBridgeDbId() {
  const existing = await getMetaValue(BRIDGE_DB_ID_META_KEY);
  if (isBridgeDbId(existing)) return existing;
  const next = crypto.randomUUID();
  await setMetaValue(BRIDGE_DB_ID_META_KEY, next);
  console.log(`[LocalBridge] Assigned bridge db id ${next}`);
  return next;
}

async function getBridgeDbId() {
  const v = await getMetaValue(BRIDGE_DB_ID_META_KEY);
  return isBridgeDbId(v) ? v : null;
}

const BRIDGE_DB_ID_HEADER = "X-Bridge-Db-Id";

async function setActiveBusinessId(businessId) {
  if (!businessId) return;
  await setMetaValue("active_business_id", String(businessId));
}

function proxyToAppOrigin(req, res) {
  if (!APP_ORIGIN) {
    res.status(503).json({ error: "APP_ORIGIN not configured" });
    return;
  }
  const target = new URL(req.originalUrl || req.url, APP_ORIGIN);
  const lib = target.protocol === "https:" ? https : http;
  const headers = { ...req.headers, host: target.host };
  delete headers["content-length"];

  const proxyReq = lib.request(
    {
      protocol: target.protocol,
      hostname: target.hostname,
      port: target.port || (target.protocol === "https:" ? 443 : 80),
      path: target.pathname + target.search,
      method: req.method,
      headers,
      timeout: 60000,
    },
    (proxyRes) => {
      res.status(proxyRes.statusCode || 502);
      for (const [k, v] of Object.entries(proxyRes.headers)) {
        if (v != null) res.setHeader(k, v);
      }
      proxyRes.pipe(res);
    }
  );
  proxyReq.on("error", (err) => {
    console.error("[LocalBridge] APP_ORIGIN proxy error", err.message);
    if (!res.headersSent) {
      res.status(502).json({ error: "Cloud app unreachable" });
    }
  });
  proxyReq.on("timeout", () => {
    proxyReq.destroy();
    if (!res.headersSent) {
      res.status(504).json({ error: "Cloud app timeout" });
    }
  });

  if (req.method === "GET" || req.method === "HEAD") {
    proxyReq.end();
  } else {
    req.pipe(proxyReq);
  }
}

let uiSyncInFlight = null;
let lastUiSyncAt = 0;

const unlockAttempts = new Map();
function allowUnlockAttempt(req) {
  const email = String(req.body?.email || "")
    .trim()
    .toLowerCase();
  const key = email || req.ip || "unknown";
  const now = Date.now();
  const entry = unlockAttempts.get(key) || { count: 0, resetAt: now + 60_000 };
  if (now > entry.resetAt) {
    entry.count = 0;
    entry.resetAt = now + 60_000;
  }
  entry.count += 1;
  unlockAttempts.set(key, entry);
  return entry.count <= 10;
}

const cloudRepairProgress = {
  active: false,
  phase: "",
  label: "",
  percent: 0,
  updatedAt: null,
};

function setCloudRepairProgress(patch) {
  Object.assign(cloudRepairProgress, patch, {
    updatedAt: new Date().toISOString(),
  });
}

function clearCloudRepairProgress() {
  setCloudRepairProgress({
    active: false,
    phase: "",
    label: "",
    percent: 0,
  });
}

/** Push-only (.bat / explicit sync-push): progress for console UI. */
const cloudPushProgress = {
  active: false,
  phase: "",
  label: "",
  percent: 0,
  done: 0,
  total: 0,
  pendingRpc: 0,
  error: null,
  updatedAt: null,
};

let pushOutboxProgressTotal = 0;
let pushOutboxProgressDone = 0;

function setCloudPushProgress(patch) {
  Object.assign(cloudPushProgress, patch, {
    updatedAt: new Date().toISOString(),
  });
}

function clearCloudPushProgress() {
  pushOutboxProgressTotal = 0;
  pushOutboxProgressDone = 0;
  setCloudPushProgress({
    active: false,
    phase: "",
    label: "",
    percent: 0,
    done: 0,
    total: 0,
    pendingRpc: 0,
    error: null,
  });
}

async function beginPushOutboxProgress() {
  if (!cloudPushProgress.active) return;
  const pendingRpc = await dbGet(
    `SELECT COUNT(*) AS c FROM ${quoteIdent(RPC_OUTBOX)} WHERE status = 0`
  );
  const docEvents = await countPendingDocumentEvents();
  pushOutboxProgressTotal =
    Number(pendingRpc?.c || 0) + Number(docEvents || 0);
  pushOutboxProgressDone = 0;
  setCloudPushProgress({
    phase: "outbox",
    total: pushOutboxProgressTotal,
    done: 0,
    percent: 12,
    label:
      pushOutboxProgressTotal > 0
        ? `Queue: ${pushOutboxProgressTotal} change(s) to send`
        : "Checking queue…",
    pendingRpc: await countPendingRpcOutbox(),
  });
}

function bumpPushOutboxProgress(detail) {
  if (!cloudPushProgress.active) return;
  pushOutboxProgressDone += 1;
  const total = Math.max(pushOutboxProgressTotal, pushOutboxProgressDone, 1);
  const pct = Math.min(
    90,
    12 + Math.floor((pushOutboxProgressDone / total) * 78)
  );
  setCloudPushProgress({
    done: pushOutboxProgressDone,
    total,
    percent: pct,
    label: detail || `Sending ${pushOutboxProgressDone} of ${total}…`,
    pendingRpc: null,
  });
}

/** Same as app deriveOfflineAuthKey (email lower + password). */
function deriveOfflineAuthKey(email, password) {
  const normalized = String(email || "").trim().toLowerCase();
  return crypto
    .createHash("sha256")
    .update(`${normalized}:${password}`, "utf8")
    .digest("hex");
}

function fetchJsonFromAppOrigin(pathname, timeoutMs = 12_000) {
  return new Promise((resolve) => {
    if (!APP_ORIGIN) {
      resolve(null);
      return;
    }
    let url;
    try {
      url = new URL(pathname, APP_ORIGIN);
    } catch {
      resolve(null);
      return;
    }
    const lib = url.protocol === "https:" ? https : http;
    const req = lib.get(url, { timeout: timeoutMs }, (res) => {
      if (res.statusCode && res.statusCode >= 400) {
        res.resume();
        resolve(null);
        return;
      }
      let body = "";
      res.on("data", (chunk) => {
        body += chunk;
      });
      res.on("end", () => {
        try {
          resolve(JSON.parse(body));
        } catch {
          resolve(null);
        }
      });
    });
    req.on("error", () => resolve(null));
    req.on("timeout", () => {
      req.destroy();
      resolve(null);
    });
  });
}

async function fetchRemoteUiDeployId() {
  const body = await fetchJsonFromAppOrigin("/api/ui-build");
  if (!body || body.buildId == null) return null;
  const id = String(body.buildId).trim();
  return id || null;
}

async function runUiCacheSync(reason) {
  if (!APP_ORIGIN) {
    return { ok: false, error: "APP_ORIGIN not set" };
  }
  if (uiSyncInFlight) return uiSyncInFlight;
  uiSyncInFlight = (async () => {
    try {
      console.log(`[LocalBridge] UI cache sync starting (${reason})…`);
      const result = await syncUiCache({
        appOrigin: APP_ORIGIN,
        setMeta: setMetaValue,
      });
      lastUiSyncAt = Date.now();
      if (result?.ok) {
        const deployId = await fetchRemoteUiDeployId();
        if (deployId) {
          await setMetaValue("ui_cache_deploy_id", deployId);
        }
      }
      return result;
    } finally {
      uiSyncInFlight = null;
    }
  })();
  return uiSyncInFlight;
}

async function getActiveBusinessId() {
  return await getMetaValue("active_business_id");
}

async function lookupBusinessIdByCode(code) {
  const trimmed = String(code || "").trim();
  if (!trimmed || !adminSupabase) return null;
  const upper = trimmed.toUpperCase();
  const { data: exact, error: exactErr } = await adminSupabase
    .from("businesses")
    .select("id, code")
    .eq("code", upper)
    .maybeSingle();
  if (!exactErr && exact?.id) return exact;
  const { data: rows, error } = await adminSupabase
    .from("businesses")
    .select("id, code")
    .ilike("code", trimmed);
  if (error || !rows?.length) return null;
  const match =
    rows.find((r) => String(r.code || "").toUpperCase() === upper) || rows[0];
  return match?.id ? match : null;
}

/**
 * When BRIDGE_BUSINESS_CODE is in .env, resolve to UUID and set active_business_id.
 * Returns { ok, businessId?, code?, error? }.
 */
async function applyBridgeBusinessScopeFromEnv() {
  const configured = getConfiguredBridgeBusinessCode();
  if (!configured) {
    return { ok: true, businessId: await getActiveBusinessId(), source: "none" };
  }
  await pingSupabase();
  if (!supabaseReachable) {
    return { ok: false, error: "cloud_unreachable", code: configured };
  }
  const row = await lookupBusinessIdByCode(configured);
  if (!row?.id) {
    console.error(
      `[LocalBridge] BRIDGE_BUSINESS_CODE "${configured}" not found in cloud businesses table`
    );
    return { ok: false, error: "code_not_found", code: configured };
  }
  await setActiveBusinessId(row.id);
  await purgeLocalDataOutsideBusiness(row.id);
  await setMetaValue("bridge_business_code", String(row.code || configured));
  console.log(
    `[LocalBridge] PC scoped to business ${row.code} (${row.id}) from .env`
  );
  return {
    ok: true,
    businessId: row.id,
    code: row.code,
    source: "env",
  };
}

/** Business id for pulls: explicit arg → meta → .env code lookup. */
async function resolveBridgePullBusinessId(explicitId) {
  if (explicitId) return explicitId;
  const active = await getActiveBusinessId();
  if (active) return active;
  if (!bridgeBusinessScopeRequiredFromEnv()) return null;
  const applied = await applyBridgeBusinessScopeFromEnv();
  return applied.ok && applied.businessId ? applied.businessId : null;
}

async function purgeLocalDataOutsideBusiness(businessId) {
  if (!businessId) return;
  for (const tableName of managedTables) {
    if (SYSTEM_TABLES.has(tableName)) continue;
    if (!tableHasColumn(tableName, "business_id")) continue;
    await dbRun(
      `DELETE FROM ${quoteIdent(tableName)}
       WHERE ${quoteIdent("business_id")} IS NOT NULL AND ${quoteIdent("business_id")} != ?`,
      [businessId]
    );
  }
  for (const [childTable, { fk, parent }] of Object.entries(
    CHILD_TABLE_BY_PARENT
  )) {
    if (!(await tableExists(childTable))) continue;
    const parentIds = await dbAll(
      `SELECT ${quoteIdent("id")} AS id FROM ${quoteIdent(parent)}`
    );
    const allowed = new Set(parentIds.map((r) => r.id));
    const rows = await dbAll(`SELECT ${quoteIdent("id")}, ${quoteIdent(fk)} AS fk FROM ${quoteIdent(childTable)}`);
    for (const row of rows) {
      if (!allowed.has(row.fk)) {
        await dbRun(
          `DELETE FROM ${quoteIdent(childTable)} WHERE ${quoteIdent("id")} = ?`,
          [row.id]
        );
      }
    }
    await loadTableIntoRam(childTable);
  }
}

async function getLocalParentIds(parentTable, businessId) {
  if (!(await tableExists(parentTable))) return [];
  if (!businessId || !tableHasColumn(parentTable, "business_id")) {
    const rows = await dbAll(
      `SELECT ${quoteIdent("id")} AS id FROM ${quoteIdent(parentTable)}`
    );
    return rows.map((r) => r.id);
  }
  const rows = await dbAll(
    `SELECT ${quoteIdent("id")} AS id FROM ${quoteIdent(parentTable)}
     WHERE ${quoteIdent("business_id")} = ?`,
    [businessId]
  );
  return rows.map((r) => r.id);
}

function rowDocumentIdForPullMerge(tableName, row) {
  if (!row) return null;
  if (DOCUMENT_NUMBER_COLUMN[tableName]) return row.id ?? null;
  if (tableName === "sales_items" || tableName === "purchase_items") {
    return row.invoice_id ?? null;
  }
  if (tableName === "sales_return_items" || tableName === "purchase_return_items") {
    return row.return_id ?? null;
  }
  if (tableName === "stock_ledger") return row.reference_id ?? null;
  return null;
}

async function getPendingOutboxDocumentIds() {
  const ids = new Set();
  const pending = await dbAll(
    `SELECT body FROM ${quoteIdent(RPC_OUTBOX)} WHERE status = 0`
  );
  for (const row of pending) {
    try {
      const body = JSON.parse(row.body || "{}");
      for (const v of [
        body.p_local_id,
        body.p_invoice_id,
        body.p_return_id,
        body.p_item_id,
        body.p_id,
        body.invoice_data?.id,
        body.return_data?.id,
        body.item_data?.id,
      ]) {
        if (typeof v === "string" && v.trim()) ids.add(v.trim());
      }
    } catch {
      // ignore
    }
  }
  if (await tableExists(DOC_EVENTS)) {
    const events = await dbAll(
      `SELECT document_id FROM ${quoteIdent(DOC_EVENTS)} WHERE status = 0`
    );
    for (const row of events) {
      if (typeof row.document_id === "string" && row.document_id.trim()) {
        ids.add(row.document_id.trim());
      }
    }
  }
  return ids;
}

async function mergeCloudRows(tableName, rows) {
  let merged = 0;
  const pendingDocIds = await getPendingOutboxDocumentIds();
  for (const row of rows) {
    if (!row?.id) continue;
    const local = await dbGet(
      `SELECT ${quoteIdent("is_synced")} AS s FROM ${quoteIdent(tableName)} WHERE ${quoteIdent("id")} = ?`,
      [row.id]
    );
    if (local && Number(local.s) === 0) continue;
    const docId = rowDocumentIdForPullMerge(tableName, row);
    if (docId && pendingDocIds.has(docId)) continue;
    await upsertLocalRow(tableName, row, { synced: true });
    if (DOCUMENT_NUMBER_COLUMN[tableName]) {
      await dedupeLocalDocumentsByNumber(
        tableName,
        row.id,
        row.business_id ?? null
      );
    }
    merged += 1;
  }
  return merged;
}

/** Phase 1/4: skip snapshot pull while dirty, queued, or sync-fenced. */
async function shouldSkipDocumentChildSnapshot(documentId, parentTable) {
  if (!documentId) return true;
  if (isDocumentSyncFenced(documentId)) return true;
  const pendingDocIds = await getPendingOutboxDocumentIds();
  if (pendingDocIds.has(documentId)) return true;
  if (parentTable && (await tableExists(parentTable))) {
    const local = await dbGet(
      `SELECT ${quoteIdent("is_synced")} AS s FROM ${quoteIdent(parentTable)} WHERE ${quoteIdent("id")} = ?`,
      [documentId]
    );
    if (local && Number(local.s) === 0) return true;
  }
  return false;
}

/**
 * Phase 1: document line tables — delete-by-parent then write cloud set
 * (never upsert-by-line-id, which stacks edit generations).
 */
async function rehydrateDocumentChildTableBySnapshot(tableName, childCfg, businessId) {
  let parentIds = await getLocalParentIds(childCfg.parent, businessId);
  if (
    parentIds.length === 0 &&
    businessId &&
    tableHasColumn(childCfg.parent, "business_id")
  ) {
    const { data: cloudParents } = await adminSupabase
      .from(childCfg.parent)
      .select("id")
      .eq("business_id", businessId);
    parentIds = (cloudParents || []).map((r) => r.id);
  }
  if (parentIds.length === 0) {
    await loadTableIntoRam(tableName);
    return 0;
  }
  let total = 0;
  for (const parentId of parentIds) {
    if (await shouldSkipDocumentChildSnapshot(parentId, childCfg.parent)) {
      continue;
    }
    const before = await dbGet(
      `SELECT COUNT(*) AS c FROM ${quoteIdent(tableName)} WHERE ${quoteIdent(childCfg.fk)} = ?`,
      [parentId]
    );
    await replaceLocalTableFromCloud(parentId, tableName, childCfg.fk);
    const after = await dbGet(
      `SELECT COUNT(*) AS c FROM ${quoteIdent(tableName)} WHERE ${quoteIdent(childCfg.fk)} = ?`,
      [parentId]
    );
    total += Number(after?.c ?? 0);
    const removed = Number(before?.c ?? 0) - Number(after?.c ?? 0);
    if (removed > 0) {
      console.log(
        `[LocalBridge] Phase 1 snapshot ${tableName} for ${parentId}: replaced (${Number(before?.c ?? 0)} → ${Number(after?.c ?? 0)})`
      );
    }
  }
  await loadTableIntoRam(tableName);
  return total;
}

/** Phase 1: stock_ledger for each document — replace by reference_id from cloud. */
async function rehydrateStockLedgerByDocumentSnapshots(businessId) {
  if (!(await tableExists("stock_ledger"))) return 0;
  let docs = 0;
  for (const headerTable of Object.keys(DOCUMENT_CHILD_TABLES)) {
    const ids = await listDocumentIdsForBusiness(headerTable, businessId);
    for (const documentId of ids) {
      if (await shouldSkipDocumentChildSnapshot(documentId, headerTable)) {
        continue;
      }
      await replaceLocalTableFromCloud(
        documentId,
        "stock_ledger",
        "reference_id"
      );
      docs += 1;
    }
  }
  // Still merge non-document movements (e.g. adjustments) by row id.
  let from = 0;
  const pageSize = 1000;
  let extra = 0;
  for (;;) {
    let query = adminSupabase
      .from("stock_ledger")
      .select("*")
      .eq("transaction_type", "adjustment");
    if (businessId && tableHasColumn("stock_ledger", "business_id")) {
      query = query.eq("business_id", businessId);
    }
    const { data, error } = await query.range(from, from + pageSize - 1);
    if (error) {
      console.warn(
        "[LocalBridge] Rehydrate stock_ledger adjustments:",
        error.message
      );
      break;
    }
    if (!data || data.length === 0) break;
    extra += await mergeCloudRows("stock_ledger", data);
    if (data.length < pageSize) break;
    from += pageSize;
  }
  invalidateStockLedgerRam();
  if (extra > 0) {
    console.log(
      `[LocalBridge] Phase 1 stock_ledger adjustments merged: ${extra}`
    );
  }
  return docs;
}

async function rehydrateTableFromSupabase(tableName, opts = {}) {
  if (!supabaseReachable) return 0;
  const { initialOnly = false, businessId: scopeBusinessId } = opts;
  const businessId = scopeBusinessId ?? (await getActiveBusinessId());

  const count = await tableRowCount(tableName);
  if (initialOnly && count > 0) {
    console.log(`[LocalBridge] ${tableName}: already has ${count} rows — skip initial hydrate`);
    return 0;
  }

  const childCfg = CHILD_TABLE_BY_PARENT[tableName];
  console.log(
    `[LocalBridge] Rehydrating ${tableName} from Supabase…` +
      (businessId ? ` (business ${businessId})` : "")
  );

  let total = 0;
  const pageSize = 1000;

  // Phase 1: document/payment children — snapshot replace by parent (not line-id merge).
  if (childCfg && businessId) {
    total = await rehydrateDocumentChildTableBySnapshot(
      tableName,
      childCfg,
      businessId
    );
    console.log(
      `[LocalBridge] Rehydrated ${tableName}: ${total} cloud row(s) via parent snapshot`
    );
    return total;
  }

  // Phase 1: stock_ledger — per-document snapshot (avoids stacked edit generations).
  if (tableName === "stock_ledger" && businessId) {
    total = await rehydrateStockLedgerByDocumentSnapshots(businessId);
    console.log(
      `[LocalBridge] Rehydrated stock_ledger: ${total} document snapshot(s)`
    );
    return total;
  }

  let from = 0;
  for (;;) {
    let query = adminSupabase.from(tableName).select("*");
    if (businessId && tableHasColumn(tableName, "business_id")) {
      query = query.eq("business_id", businessId);
    }
    const { data, error } = await query.range(from, from + pageSize - 1);
    if (error) {
      console.warn(`[LocalBridge] Rehydrate ${tableName}: ${error.message}`);
      supabaseReachable = false;
      break;
    }
    if (!data || data.length === 0) break;
    supabaseReachable = true;
    total += await mergeCloudRows(tableName, data);
    if (data.length < pageSize) break;
    from += pageSize;
  }

  console.log(`[LocalBridge] Rehydrated ${tableName}: ${total} cloud row(s) merged`);
  return total;
}

async function pullAllTablesFromSupabase(businessId) {
  if (!supabaseReachable) return;
  const scopeId = await resolveBridgePullBusinessId(businessId ?? null);
  if (bridgeBusinessScopeRequiredFromEnv() && !scopeId) {
    console.warn(
      "[LocalBridge] Data pull skipped — set BRIDGE_BUSINESS_CODE and stay online to resolve business"
    );
    return;
  }
  if (scopeId) {
    await setActiveBusinessId(scopeId);
    await purgeLocalDataOutsideBusiness(scopeId);
  }
  for (const tableName of managedTables) {
    if (SYSTEM_TABLES.has(tableName)) continue;
    if (!(await tableExists(tableName))) continue;
    if (CHILD_TABLE_BY_PARENT[tableName]) continue;
    await rehydrateTableFromSupabase(tableName, { businessId: scopeId });
    await refreshTableRam(tableName);
  }
  for (const tableName of Object.keys(CHILD_TABLE_BY_PARENT)) {
    if (!(await tableExists(tableName))) continue;
    await rehydrateTableFromSupabase(tableName, { businessId: scopeId });
    await refreshTableRam(tableName);
  }
  const pulledAt = new Date().toISOString();
  await dbRun(
    `INSERT INTO ${quoteIdent(META_TABLE)} (key, value) VALUES (?, ?)
     ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
    ["last_pull_at", pulledAt]
  );
  await setMetaValue("last_doc_pull_at", pulledAt);
  await runLocalDocumentRepairs(scopeId || (await getActiveBusinessId()));
}

/**
 * Phase 5: pull = document snapshots (headers + replace children), not line-id merge.
 * incremental: headers with updated_at > last_doc_pull_at when that filter works.
 */
async function pullDocumentSnapshotsFromCloud(businessId, { full = false } = {}) {
  if (!supabaseReachable || !adminSupabase) return { ok: false, docs: 0 };
  const scopeId = await resolveBridgePullBusinessId(businessId ?? null);
  if (bridgeBusinessScopeRequiredFromEnv() && !scopeId) {
    console.warn(
      "[LocalBridge] Phase 5 snapshot pull skipped — business scope required"
    );
    return { ok: false, docs: 0 };
  }
  if (scopeId) await setActiveBusinessId(scopeId);

  const masterTables = [
    "parties",
    "items",
    "units",
    "unit_conversions",
    "company_settings",
  ];
  for (const tableName of masterTables) {
    if (!(await tableExists(tableName))) continue;
    if (!managedTables.includes(tableName) && !tableColumns.has(tableName)) {
      continue;
    }
    await rehydrateTableFromSupabase(tableName, { businessId: scopeId });
    await refreshTableRam(tableName);
  }

  const since = full ? null : await getMetaValue("last_doc_pull_at");
  let docs = 0;
  const pendingDocIds = await getPendingOutboxDocumentIds();

  for (const headerTable of Object.keys(DOCUMENT_CHILD_TABLES)) {
    if (!(await tableExists(headerTable))) continue;

    let data = null;
    let error = null;
    if (!full && since) {
      let q = adminSupabase
        .from(headerTable)
        .select("*")
        .gt("updated_at", since);
      if (scopeId) q = q.eq("business_id", scopeId);
      const filtered = await q.limit(5000);
      data = filtered.data;
      error = filtered.error;
      if (error) {
        // updated_at missing or filter unsupported — full header snapshot for this table.
        let q2 = adminSupabase.from(headerTable).select("*");
        if (scopeId) q2 = q2.eq("business_id", scopeId);
        const fallback = await q2.limit(5000);
        data = fallback.data;
        error = fallback.error;
      }
    } else {
      let q = adminSupabase.from(headerTable).select("*");
      if (scopeId) q = q.eq("business_id", scopeId);
      const all = await q.limit(5000);
      data = all.data;
      error = all.error;
    }

    if (error) {
      console.warn(`[LocalBridge] Phase 5 pull ${headerTable}:`, error.message);
      continue;
    }
    for (const row of data || []) {
      if (!row?.id) continue;
      if (pendingDocIds.has(row.id) || isDocumentSyncFenced(row.id)) continue;
      await upsertLocalRow(headerTable, row, { synced: true });
      await hydrateDocumentChildrenFromCloud(headerTable, row.id);
      docs += 1;
    }
    await loadTableIntoRam(headerTable);
  }

  const pulledAt = new Date().toISOString();
  await setMetaValue("last_pull_at", pulledAt);
  await setMetaValue("last_doc_pull_at", pulledAt);
  console.log(
    `[LocalBridge] Phase 5 snapshot pull: ${docs} document(s) (${full ? "full" : "incremental"})`
  );
  return { ok: true, docs, full: Boolean(full) };
}

async function getLastAckedEventAt(documentId) {
  if (!documentId || !(await tableExists(DOC_EVENTS))) return null;
  const row = await dbGet(
    `SELECT acked_at FROM ${quoteIdent(DOC_EVENTS)}
     WHERE ${quoteIdent("document_id")} = ? AND status = 1 AND acked_at IS NOT NULL
     ORDER BY revision DESC, acked_at DESC LIMIT 1`,
    [documentId]
  );
  return row?.acked_at || null;
}

/**
 * Phase 5: another device changed cloud after our last ack.
 * Returns conflict info or null.
 */
async function detectRemoteDocumentConflict(fn, documentTable, documentId) {
  if (!adminSupabase || !documentTable || !documentId) return null;
  if (
    typeof fn !== "string" ||
    (!fn.startsWith("edit_") && !fn.startsWith("void_"))
  ) {
    return null;
  }
  const { data, error } = await adminSupabase
    .from(documentTable)
    .select("id, updated_at, status")
    .eq("id", documentId)
    .maybeSingle();
  if (error || !data) return null;
  const lastAckedAt = await getLastAckedEventAt(documentId);
  if (!lastAckedAt) return null;
  const cloudUpdated = data.updated_at;
  if (!cloudUpdated) return null;
  const cloudMs = Date.parse(String(cloudUpdated));
  const ackedMs = Date.parse(String(lastAckedAt));
  if (!Number.isFinite(cloudMs) || !Number.isFinite(ackedMs)) return null;
  // 3s skew for clock / RPC latency
  if (cloudMs <= ackedMs + 3000) return null;
  return {
    documentId,
    documentTable,
    cloudUpdated,
    lastAckedAt,
    cloudStatus: data.status || null,
  };
}

async function resolveDocumentPushConflict(fn, row, conflict) {
  const policy = await getSyncConflictPolicy();
  if (policy === "local_wins") {
    return { action: "push" };
  }
  if (policy === "cloud_wins") {
    await dbRun(
      `UPDATE ${quoteIdent(DOC_EVENTS)} SET status = 2, error = ? WHERE id = ?`,
      [
        `conflict cloud_wins: cloud updated ${conflict.cloudUpdated} after ack ${conflict.lastAckedAt}`,
        row.id,
      ]
    );
    if (conflict.documentTable && conflict.documentId) {
      try {
        const cloudRows = await pullCloudRowsByEq(
          conflict.documentTable,
          "id",
          conflict.documentId
        );
        if (cloudRows?.length) {
          await upsertLocalRow(conflict.documentTable, cloudRows[0], {
            synced: true,
          });
          await hydrateDocumentChildrenFromCloud(
            conflict.documentTable,
            conflict.documentId
          );
        }
      } catch (err) {
        console.warn(
          "[LocalBridge] Phase 5 cloud_wins hydrate",
          err instanceof Error ? err.message : err
        );
      }
    }
    return { action: "cloud_wins" };
  }
  // block (default)
  await dbRun(
    `UPDATE ${quoteIdent(DOC_EVENTS)} SET error = ? WHERE id = ?`,
    [
      `conflict: cloud changed since last sync (${conflict.cloudUpdated}). Fix sync or choose cloud/local wins in Settings.`,
      row.id,
    ]
  );
  return { action: "block" };
}

async function ensureRpcOutboxTable() {
  await dbRun(
    `CREATE TABLE IF NOT EXISTS ${quoteIdent(RPC_OUTBOX)} (
      id TEXT PRIMARY KEY,
      fn TEXT NOT NULL,
      body TEXT NOT NULL,
      access_token TEXT NOT NULL,
      status INTEGER DEFAULT 0,
      error TEXT,
      created_at TEXT NOT NULL,
      synced_at TEXT
    )`
  );
  tableColumns.set(
    RPC_OUTBOX,
    new Set(["id", "fn", "body", "access_token", "status", "error", "created_at", "synced_at"])
  );
}

/**
 * Phase 3 event log — sync commands, not child tables.
 * status: 0 pending, 1 acked, 2 superseded
 */
async function ensureDocEventsTable() {
  await dbRun(
    `CREATE TABLE IF NOT EXISTS ${quoteIdent(DOC_EVENTS)} (
      id TEXT PRIMARY KEY,
      event_type TEXT NOT NULL,
      document_table TEXT,
      document_id TEXT NOT NULL,
      revision INTEGER NOT NULL DEFAULT 1,
      fn TEXT NOT NULL,
      body TEXT NOT NULL,
      access_token TEXT,
      status INTEGER DEFAULT 0,
      error TEXT,
      created_at TEXT NOT NULL,
      acked_at TEXT
    )`
  );
  await dbRun(
    `CREATE INDEX IF NOT EXISTS idx_doc_events_pending
     ON ${quoteIdent(DOC_EVENTS)} (status, created_at)`
  );
  await dbRun(
    `CREATE INDEX IF NOT EXISTS idx_doc_events_doc
     ON ${quoteIdent(DOC_EVENTS)} (document_id, status)`
  );
  tableColumns.set(
    DOC_EVENTS,
    new Set([
      "id",
      "event_type",
      "document_table",
      "document_id",
      "revision",
      "fn",
      "body",
      "access_token",
      "status",
      "error",
      "created_at",
      "acked_at",
    ])
  );
}

function eventTypeForDocumentRpc(fn) {
  const map = {
    save_sales_invoice: "SaleCreated",
    edit_sales_invoice: "SaleEdited",
    void_sales_invoice: "SaleVoided",
    delete_sales_invoice: "SaleDeleted",
    save_purchase_invoice: "PurchaseCreated",
    edit_purchase_invoice: "PurchaseEdited",
    void_purchase_invoice: "PurchaseVoided",
    delete_purchase_invoice: "PurchaseDeleted",
    save_sales_return: "SalesReturnCreated",
    edit_sales_return: "SalesReturnEdited",
    void_sales_return: "SalesReturnVoided",
    delete_sales_return: "SalesReturnDeleted",
    save_purchase_return: "PurchaseReturnCreated",
    edit_purchase_return: "PurchaseReturnEdited",
    void_purchase_return: "PurchaseReturnVoided",
    delete_purchase_return: "PurchaseReturnDeleted",
    save_item: "ItemCreated",
    update_item: "ItemUpdated",
    delete_item: "ItemDeleted",
  };
  return map[fn] || null;
}

function isDocumentEventRpc(fn) {
  return Boolean(eventTypeForDocumentRpc(fn));
}

/** Supersede pending document events (and legacy outbox rows) for one document. */
async function supersedePendingDocumentEvents(documentId, reason = "superseded") {
  if (!documentId || !(await tableExists(DOC_EVENTS))) return 0;
  const pending = await dbAll(
    `SELECT id, event_type FROM ${quoteIdent(DOC_EVENTS)} WHERE status = 0 AND ${quoteIdent("document_id")} = ?`,
    [documentId]
  );
  let n = 0;
  for (const row of pending) {
    // Void supersedes everything; save/edit supersede prior save/edit only.
    await dbRun(
      `UPDATE ${quoteIdent(DOC_EVENTS)} SET status = 2, error = ? WHERE id = ?`,
      [reason, row.id]
    );
    n += 1;
  }
  return n;
}

async function appendDocumentEvent(fn, body, accessToken, { acked = false } = {}) {
  await ensureDocEventsTable();
  const payload = body && typeof body === "object" ? { ...body } : {};
  const eventType = eventTypeForDocumentRpc(fn);
  if (!eventType) {
    throw new Error(`No event type for RPC ${fn}`);
  }
  const documentTable = documentTableForSaveRpc(fn) || VOID_RPC_HEADER_TABLE[fn] || null;
  const documentId = documentIdForOutboxCoalesce(fn, payload);
  if (!documentId) {
    throw new Error(`Document event ${eventType} missing document id`);
  }
  if (
    outboxFnIsRevivableDocumentSave(fn) &&
    payload.p_bridge_revision == null &&
    documentTable
  ) {
    payload.p_bridge_revision =
      (await getDocumentRevision(documentTable, documentId)) || 1;
  }
  // Phase 4: stable id on create payloads (cloud adapter keeps same id).
  if (typeof fn === "string" && fn.startsWith("save_") && !payload.p_local_id) {
    payload.p_local_id = documentId;
  }
  const revision = Number(payload.p_bridge_revision) || 1;

  // Coalesce: drop older pending intents for this document (Phase 1+3).
  await supersedePendingDocumentEvents(
    documentId,
    `superseded by ${eventType} rev ${revision}`
  );
  await cancelPendingOutboxForDocument(documentId);

  const id = crypto.randomUUID();
  const now = new Date().toISOString();
  await dbRun(
    `INSERT INTO ${quoteIdent(DOC_EVENTS)}
     (id, event_type, document_table, document_id, revision, fn, body, access_token, status, error, created_at, acked_at)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)`,
    [
      id,
      eventType,
      documentTable,
      documentId,
      revision,
      fn,
      JSON.stringify(payload),
      accessToken || null,
      acked ? 1 : 0,
      now,
      acked ? now : null,
    ]
  );
  if (acked && documentTable) {
    await setLastAckedRevision(documentTable, documentId, revision);
  }
  return id;
}

/** Online cloud RPC succeeded — record acked diary entry (no pending drain). */
async function recordAckedDocumentEvent(fn, body, accessToken) {
  if (!isDocumentEventRpc(fn)) return null;
  try {
    return await appendDocumentEvent(fn, body, accessToken, { acked: true });
  } catch (err) {
    console.warn(
      "[LocalBridge] Phase 3 recordAckedDocumentEvent",
      err instanceof Error ? err.message : err
    );
    return null;
  }
}

async function ackDocumentEvent(eventId, eventRow = null) {
  if (!eventId) return;
  await dbRun(
    `UPDATE ${quoteIdent(DOC_EVENTS)} SET status = 1, acked_at = ?, error = NULL WHERE id = ?`,
    [new Date().toISOString(), eventId]
  );
  const row =
    eventRow ||
    (await dbGet(`SELECT * FROM ${quoteIdent(DOC_EVENTS)} WHERE id = ?`, [
      eventId,
    ]));
  if (row?.document_id && row?.document_table) {
    await setLastAckedRevision(
      row.document_table,
      row.document_id,
      row.revision
    );
  }
}

async function assertBridgeSyncSchemaGate() {
  const expected = BRIDGE_SYNC_SCHEMA_VERSION;
  const raw = await getMetaValue("bridge_sync_schema_version");
  const current = Number(raw || 0);
  // Newer DB schema than this binary — refuse rather than corrupt the log.
  if (current > expected) {
    throw new Error(
      `Bridge too old for sync schema ${current} (this build supports ${expected}). Update Local Bridge.`
    );
  }
  if (current < expected) {
    await setMetaValue("bridge_sync_schema_version", String(expected));
  }
  return expected;
}

/** Phase 4: pending queue for UI — one row per document (latest pending event). */
async function listPendingDocumentQueue(limit = 20) {
  if (!(await tableExists(DOC_EVENTS))) return [];
  const pending = await dbAll(
    `SELECT * FROM ${quoteIdent(DOC_EVENTS)} WHERE status = 0 ORDER BY created_at DESC LIMIT 200`
  );
  const byDoc = new Map();
  for (const row of pending) {
    const docId = row.document_id;
    if (!docId || byDoc.has(docId)) continue;
    let docNo = null;
    const table = row.document_table;
    if (table && DOCUMENT_NUMBER_COLUMN[table] && (await tableExists(table))) {
      const numCol = DOCUMENT_NUMBER_COLUMN[table];
      const hdr = await dbGet(
        `SELECT ${quoteIdent(numCol)} AS doc_no FROM ${quoteIdent(table)} WHERE ${quoteIdent("id")} = ?`,
        [docId]
      );
      docNo = hdr?.doc_no ?? null;
    }
    byDoc.set(docId, {
      documentId: docId,
      documentTable: table || null,
      documentNo: docNo,
      eventType: row.event_type,
      revision: Number(row.revision || 0),
      fn: row.fn,
      error: row.error || null,
      createdAt: row.created_at,
      fenced: isDocumentSyncFenced(docId),
      label: docNo
        ? `${docNo} · ${row.event_type} rev ${row.revision}`
        : `${row.event_type} rev ${row.revision}`,
    });
    if (byDoc.size >= limit) break;
  }
  return Array.from(byDoc.values());
}

/**
 * Phase 4: rebuild local projection from latest event (acked or pending).
 * Prefer latest revision; then optionally hydrate children from cloud if online.
 */
async function rebuildDocumentProjectionFromEvents(documentId) {
  if (!documentId) throw new Error("documentId is required");
  if (!(await tableExists(DOC_EVENTS))) {
    throw new Error("Document event log not ready");
  }
  const latest = await dbGet(
    `SELECT * FROM ${quoteIdent(DOC_EVENTS)}
     WHERE ${quoteIdent("document_id")} = ? AND status IN (0, 1)
     ORDER BY revision DESC, created_at DESC LIMIT 1`,
    [documentId]
  );
  if (!latest) {
    throw new Error("No events found for this document");
  }
  const body = JSON.parse(latest.body || "{}");
  const localData = await applyQueuedRpcLocally(latest.fn, body);
  let hydrated = false;
  const table = latest.document_table;
  if (table && DOCUMENT_CHILD_TABLES[table]) {
    await pingSupabase();
    if (supabaseReachable) {
      try {
        await hydrateDocumentChildrenFromCloud(table, documentId);
        hydrated = true;
      } catch (err) {
        console.warn(
          "[LocalBridge] Phase 4 rebuild cloud hydrate",
          err instanceof Error ? err.message : err
        );
      }
    }
  }
  return {
    ok: true,
    documentId,
    eventType: latest.event_type,
    revision: Number(latest.revision || 0),
    fn: latest.fn,
    localData,
    hydratedFromCloud: hydrated,
  };
}

/**
 * After a cloud write succeeds, if local already moved to a newer revision
 * (quick save→edit), do not ack/hydrate the stale result.
 */
async function markDocumentEventSupersededAfterCloudIfNeeded(row, fn, body) {
  if (!(await isOutboxRowSupersededByRevision(fn, body))) return false;
  await dbRun(
    `UPDATE ${quoteIdent(DOC_EVENTS)} SET status = 2, error = ? WHERE id = ?`,
    ["superseded after cloud write — newer local doc_revision", row.id]
  );
  console.warn(
    "[LocalBridge] cloud write ok but skipped hydrate/ack — newer local revision",
    fn,
    body?.p_bridge_revision
  );
  return true;
}

/**
 * Phase 3/4 drain: apply pending document events via existing cloud RPC adapters.
 */
async function syncDocumentEvents() {
  await pingSupabase();
  if (!supabaseReachable) return;
  if (!(await tableExists(DOC_EVENTS))) return;

  try {
    await assertBridgeSyncSchemaGate();
  } catch (err) {
    console.warn(
      "[LocalBridge] Phase 4 sync schema gate",
      err instanceof Error ? err.message : err
    );
    return;
  }

  await refreshDocEventAccessTokens();

  const MAX_ROUNDS = 40;
  for (let round = 0; round < MAX_ROUNDS; round++) {
    const pending = await dbAll(
      `SELECT * FROM ${quoteIdent(DOC_EVENTS)} WHERE status = 0 ORDER BY created_at LIMIT 25`
    );
    if (!pending.length) break;

    for (const row of pending) {
      if (row.document_id && documentSyncFences.has(row.document_id)) {
        continue;
      }
      if (row.document_id) documentSyncFences.add(row.document_id);
      try {
        const body = JSON.parse(row.body || "{}");
        if (await isOutboxRowSupersededByRevision(row.fn, body)) {
          await dbRun(
            `UPDATE ${quoteIdent(DOC_EVENTS)} SET status = 2, error = ? WHERE id = ?`,
            ["superseded by newer local doc_revision", row.id]
          );
          continue;
        }
        let token = await resolveFreshAccessToken(row.access_token);
        if (!token) {
          await dbRun(
            `UPDATE ${quoteIdent(DOC_EVENTS)} SET error = ? WHERE id = ?`,
            [
              "JWT expired — sign in once while online to refresh the queue",
              row.id,
            ]
          );
          continue;
        }
        if (token !== row.access_token) {
          await dbRun(
            `UPDATE ${quoteIdent(DOC_EVENTS)} SET access_token = ?, error = NULL WHERE id = ?`,
            [token, row.id]
          );
        }
        const userClient = makeSupabaseClient(SUPABASE_URL, SUPABASE_ANON_KEY, {
          global: { headers: { Authorization: `Bearer ${token}` } },
        });
        // Phase 5: multi-PC conflict check before edit/void push.
        const conflict = await detectRemoteDocumentConflict(
          row.fn,
          row.document_table,
          row.document_id
        );
        if (conflict) {
          const resolvedConflict = await resolveDocumentPushConflict(
            row.fn,
            row,
            conflict
          );
          if (resolvedConflict.action !== "push") {
            console.warn(
              `[LocalBridge] Phase 5 conflict ${resolvedConflict.action} for ${row.document_id}`
            );
            continue;
          }
        }
        // Local-only void: never hit cloud (same as former online short-circuit).
        const voidHeaderTable = VOID_RPC_HEADER_TABLE[row.fn];
        if (voidHeaderTable && row.document_id) {
          const onCloud = await localDocumentHeaderExistsOnCloud(
            voidHeaderTable,
            row.document_id
          );
          if (!onCloud) {
            await finalizeLocalOnlyDocument(row.document_id, voidHeaderTable);
            await ackDocumentEvent(row.id, row);
            continue;
          }
        }
        const resolved = await resolveCloudRpcFromOutbox(row.fn, body);
        const rpcBody = await prepareCloudRpcBody(resolved.fn, resolved.body);
        const { data, error } = await userClient.rpc(resolved.fn, rpcBody);
        if (error) {
          const msg = String(error.message || "");
          if (/jwt|expired|token/i.test(msg)) {
            token = await resolveFreshAccessToken(null);
            if (token) {
              const retryClient = makeSupabaseClient(
                SUPABASE_URL,
                SUPABASE_ANON_KEY,
                { global: { headers: { Authorization: `Bearer ${token}` } } }
              );
              const retryResolved = await resolveCloudRpcFromOutbox(
                row.fn,
                body
              );
              const retryBody = await prepareCloudRpcBody(
                retryResolved.fn,
                retryResolved.body
              );
              const retry = await retryClient.rpc(
                retryResolved.fn,
                retryBody
              );
              if (!retry.error) {
                if (
                  await markDocumentEventSupersededAfterCloudIfNeeded(
                    row,
                    retryResolved.fn,
                    retryResolved.body
                  )
                ) {
                  supabaseReachable = true;
                  continue;
                }
                await ackDocumentEvent(row.id, row);
                await markLocalDocumentSynced(
                  retryResolved.fn,
                  retryResolved.body
                );
                await completeCloudSyncAfterRpc(
                  retryResolved.fn,
                  retryResolved.body,
                  retry.data
                );
                supabaseReachable = true;
                continue;
              }
              if (
                await purgeLocalHardDeleteIfCloudNotFound(
                  row.fn,
                  body,
                  retry.error.message
                )
              ) {
                await ackDocumentEvent(row.id, row);
                supabaseReachable = true;
                continue;
              }
            }
          }
          if (await purgeLocalHardDeleteIfCloudNotFound(row.fn, body, msg)) {
            await ackDocumentEvent(row.id, row);
            supabaseReachable = true;
            continue;
          }
          await dbRun(
            `UPDATE ${quoteIdent(DOC_EVENTS)} SET error = ? WHERE id = ?`,
            [error.message, row.id]
          );
          continue;
        }
        if (
          await markDocumentEventSupersededAfterCloudIfNeeded(
            row,
            resolved.fn,
            resolved.body
          )
        ) {
          supabaseReachable = true;
          continue;
        }
        await ackDocumentEvent(row.id, row);
        await markLocalDocumentSynced(resolved.fn, resolved.body);
        await completeCloudSyncAfterRpc(resolved.fn, resolved.body, data);
        supabaseReachable = true;
      } catch (err) {
        supabaseReachable = false;
        console.warn("[LocalBridge] Phase 3 document event sync error", err);
      } finally {
        if (row.document_id) documentSyncFences.delete(row.document_id);
      }
    }
  }
}

async function refreshDocEventAccessTokens() {
  if (!(await tableExists(DOC_EVENTS))) return;
  const pending = await dbAll(
    `SELECT id, access_token FROM ${quoteIdent(DOC_EVENTS)} WHERE status = 0`
  );
  for (const row of pending) {
    const fresh = await resolveFreshAccessToken(row.access_token);
    if (fresh && fresh !== row.access_token) {
      await dbRun(
        `UPDATE ${quoteIdent(DOC_EVENTS)} SET access_token = ?, error = NULL WHERE id = ?`,
        [fresh, row.id]
      );
    }
  }
}

async function countPendingDocumentEvents() {
  if (!(await tableExists(DOC_EVENTS))) return 0;
  const row = await dbGet(
    `SELECT COUNT(*) AS c FROM ${quoteIdent(DOC_EVENTS)} WHERE status = 0`
  );
  return Number(row?.c || 0);
}

function decodeJwtPayload(token) {
  try {
    const parts = String(token).split(".");
    if (parts.length < 2) return null;
    const b64 = parts[1].replace(/-/g, "+").replace(/_/g, "/");
    const json = Buffer.from(b64, "base64").toString("utf8");
    return JSON.parse(json);
  } catch {
    return null;
  }
}

function isJwtNotExpired(token) {
  const payload = decodeJwtPayload(token);
  if (!payload?.exp) return false;
  return payload.exp * 1000 > Date.now() + 30_000;
}

/** Phase 1: document id used to coalesce outbox save/edit/void for one bill. */
function documentIdForOutboxCoalesce(fn, body) {
  if (!body || typeof body !== "object") return null;
  const candidates = [
    body.p_invoice_id,
    body.p_return_id,
    body.p_local_id,
    body.p_item_id,
    body.p_id,
    body.invoice_data?.id,
    body.return_data?.id,
    body.item_data?.id,
  ];
  for (const v of candidates) {
    if (typeof v === "string" && v.trim()) return v.trim();
  }
  return null;
}

/**
 * Phase 1–3: document save/edit/void → event log; other RPCs → classic outbox.
 */
const LOCAL_READ_RPC_NO_QUEUE = new Set([
  "get_stock_reconciliation",
  "get_stock_reconciliation_count",
  "get_stock_reconciliation_batch_summary",
  "get_stock_reconciliation_batch_summary_count",
]);

/** Staff bridge: stock reconciliation always reads/writes SQLite (never cloud RPC). Vercel unchanged. */
const STOCK_RECONCILIATION_BRIDGE_LOCAL_RPC = new Set([
  "get_stock_reconciliation",
  "get_stock_reconciliation_count",
  "get_stock_reconciliation_batch_summary",
  "get_stock_reconciliation_batch_summary_count",
  "update_stock_reconciliation_ledger_rate",
  "import_commit_direct_load_p_rates",
  "adjust_stock_reconciliation_batch_qty",
  "adjust_stock_reconciliation_batch_qty_bulk",
]);

async function queueRpc(fn, body, accessToken) {
  if (LOCAL_READ_RPC_NO_QUEUE.has(fn)) {
    return null;
  }
  if (isDocumentEventRpc(fn)) {
    return appendDocumentEvent(fn, body, accessToken, { acked: false });
  }
  const payload = body && typeof body === "object" ? { ...body } : {};
  const id = crypto.randomUUID();
  await dbRun(
    `INSERT INTO ${quoteIdent(RPC_OUTBOX)}
     (id, fn, body, access_token, status, created_at) VALUES (?, ?, ?, ?, 0, ?)`,
    [id, fn, JSON.stringify(payload), accessToken, new Date().toISOString()]
  );
  return id;
}

function outboxBodyReferencesDocumentId(fn, body, documentId) {
  if (!documentId || !body || typeof body !== "object") return false;
  const candidates = [
    body.p_local_id,
    body.p_invoice_id,
    body.p_return_id,
    body.p_item_id,
    body.p_id,
    body.invoice_data?.id,
    body.return_data?.id,
    body.item_data?.id,
  ];
  if (candidates.some((v) => typeof v === "string" && v === documentId)) {
    return true;
  }
  return false;
}

function outboxFnIsRevivableDocumentSave(fn) {
  return (
    typeof fn === "string" &&
    (fn.startsWith("save_") || fn.startsWith("edit_"))
  );
}

/** Drop queued RPCs/events for a local-only doc so a later save cannot revive it on cloud. */
async function cancelPendingOutboxForDocument(documentId) {
  if (!documentId) return 0;
  let removed = 0;
  if (await tableExists(DOC_EVENTS)) {
    removed += await supersedePendingDocumentEvents(
      documentId,
      "cancelled for local-only document"
    );
  }
  const pending = await dbAll(
    `SELECT id, fn, body FROM ${quoteIdent(RPC_OUTBOX)} WHERE status = 0`
  );
  for (const row of pending) {
    try {
      const body = JSON.parse(row.body || "{}");
      if (!outboxFnIsRevivableDocumentSave(row.fn)) continue;
      if (!outboxBodyReferencesDocumentId(row.fn, body, documentId)) continue;
      await dbRun(`DELETE FROM ${quoteIdent(RPC_OUTBOX)} WHERE id = ?`, [
        row.id,
      ]);
      removed += 1;
    } catch {
      // ignore malformed outbox rows
    }
  }
  if (removed > 0) {
    console.log(
      `[LocalBridge] Cancelled ${removed} outbox/event row(s) for local document ${documentId}`
    );
  }
  return removed;
}

/** Local-only void/delete: drop queued save/edit so cloud cannot revive the doc. */
async function finalizeLocalOnlyDocument(documentId, headerTable) {
  if (!documentId || !headerTable) return;
  await cancelPendingOutboxForDocument(documentId);
  if (!(await tableExists(headerTable))) return;
  await dbRun(
    `UPDATE ${quoteIdent(headerTable)} SET ${quoteIdent("is_synced")} = 1 WHERE ${quoteIdent("id")} = ?`,
    [documentId]
  );
  await loadTableIntoRam(headerTable);
}

function documentRpcTouchesStockLedger(fn) {
  if (VOID_RPC_HEADER_TABLE[fn]) return true;
  return Boolean(documentTableForSaveRpc(fn));
}

function cloudDocumentIdFromRpcResult(fn, body, cloudData) {
  const cloudId =
    cloudData && typeof cloudData === "object"
      ? cloudData.id
      : typeof cloudData === "string"
        ? cloudData
        : null;
  return (
    cloudId ||
    body?.p_local_id ||
    body?.p_invoice_id ||
    body?.p_return_id ||
    body?.p_id ||
    null
  );
}

/** Cloud RPC succeeded but hydrate failed — realign ids, dedupe, stock from Supabase. */
async function recoverAfterCloudHydrateFailure(fn, body, cloudData) {
  const cloudId = cloudDocumentIdFromRpcResult(fn, body, cloudData);
  if (!cloudId) return;
  const businessId =
    body?.p_target_business_id ||
    body?.invoice_data?.business_id ||
    body?.return_data?.business_id ||
    (await getActiveBusinessId());

  await reconcileAfterCloudDocumentSave(fn, body, cloudData);

  const headerTable = documentTableForSaveRpc(fn);
  if (headerTable && DOCUMENT_NUMBER_COLUMN[headerTable]) {
    await dedupeLocalDocumentsByNumber(headerTable, cloudId, businessId);
    try {
      const rows = await pullCloudRowsByEq(headerTable, "id", cloudId);
      if (rows?.length) {
        for (const row of rows) {
          await upsertLocalRow(headerTable, row, { synced: true });
        }
        await loadTableIntoRam(headerTable);
      }
    } catch (err) {
      console.warn("[LocalBridge] recover header pull", err);
    }
    try {
      await hydrateDocumentChildrenFromCloud(headerTable, cloudId);
    } catch (err) {
      console.warn(
        "[LocalBridge] recover children hydrate failed — ledger from cloud",
        err
      );
      if (documentRpcTouchesStockLedger(fn)) {
        await reconcileStockLedgerForDocumentFromCloud(cloudId);
      }
    }
  } else if (documentRpcTouchesStockLedger(fn)) {
    await reconcileStockLedgerForDocumentFromCloud(cloudId);
  }

  await markLocalDocumentSynced(fn, body);
}

async function applyUnitConversionLocally(
  conversion,
  businessId,
  { synced = true } = {}
) {
  if (!conversion?.primary_unit_id || !conversion?.alt_unit_id) return;
  const factor = Number(conversion.conversion_factor ?? 0);
  if (!(factor > 0)) return;
  const id = conversion.id || crypto.randomUUID();
  await upsertLocalRow(
    "unit_conversions",
    {
      id,
      business_id: businessId,
      primary_unit_id: conversion.primary_unit_id,
      alt_unit_id: conversion.alt_unit_id,
      conversion_factor: factor,
      is_active: true,
    },
    { synced }
  );
  await loadTableIntoRam("unit_conversions");
}

async function completeCloudItemSync(fn, body, cloudData) {
  const id =
    (cloudData && typeof cloudData === "object" && cloudData.id) ||
    body?.p_item_id ||
    body?.p_local_id ||
    body?.item_data?.id ||
    null;
  if (!id) return;
  const rows = await pullCloudRowsByEq("items", "id", id);
  if (rows?.length) {
    for (const row of rows) {
      await upsertLocalRow("items", row, { synced: true });
    }
    await loadTableIntoRam("items");
  } else {
    await dbRun(
      `UPDATE ${quoteIdent("items")} SET ${quoteIdent("is_synced")} = 1 WHERE ${quoteIdent("id")} = ?`,
      [id]
    );
    await loadTableIntoRam("items");
  }
  if (body?.p_unit_conversion && typeof body.p_unit_conversion === "object") {
    await applyUnitConversionLocally(
      body.p_unit_conversion,
      (await getActiveBusinessId()) || body?.p_target_business_id || null,
      { synced: true }
    );
  }
  await markLocalDocumentSynced(fn, body);
}

async function completeCloudSyncAfterRpc(fn, body, cloudData) {
  if (fn === "save_item" || fn === "update_item") {
    await completeCloudItemSync(fn, body, cloudData);
    return;
  }
  await completeCloudDocumentSync(fn, body, cloudData);
}

function documentTableForSaveRpc(fn) {
  if (fn === "save_sales_invoice" || fn === "edit_sales_invoice") {
    return "sales_invoices";
  }
  if (fn === "save_purchase_invoice" || fn === "edit_purchase_invoice") {
    return "purchase_invoices";
  }
  if (fn === "save_sales_return" || fn === "edit_sales_return") {
    return "sales_returns";
  }
  if (fn === "save_purchase_return" || fn === "edit_purchase_return") {
    return "purchase_returns";
  }
  if (fn === "save_item" || fn === "update_item") {
    return "items";
  }
  return null;
}

async function markLocalDocumentSynced(fn, body) {
  const table = documentTableForSaveRpc(fn);
  const id =
    body?.p_invoice_id ||
    body?.p_return_id ||
    body?.p_item_id ||
    body?.p_local_id ||
    body?.p_id ||
    body?.invoice_data?.id ||
    body?.return_data?.id ||
    body?.item_data?.id;
  if (!table || !id) return;
  await dbRun(
    `UPDATE ${quoteIdent(table)} SET ${quoteIdent("is_synced")} = 1 WHERE ${quoteIdent("id")} = ?`,
    [id]
  );
  await loadTableIntoRam(table);
}

async function resolveFreshAccessToken(storedToken) {
  if (storedToken && isJwtNotExpired(storedToken)) return storedToken;
  const sub = storedToken ? decodeJwtPayload(storedToken)?.sub : null;
  const vault = await getVaultSessionForSub(sub);
  const fresh = vault?.session?.access_token;
  if (fresh && isJwtNotExpired(fresh)) return fresh;
  if (vault) {
    const refreshed = await refreshVaultAccessToken(vault);
    if (refreshed) return refreshed;
  }
  return null;
}

async function refreshOutboxAccessTokens() {
  const pending = await dbAll(
    `SELECT id, access_token FROM ${quoteIdent(RPC_OUTBOX)} WHERE status = 0`
  );
  for (const row of pending) {
    const fresh = await resolveFreshAccessToken(row.access_token);
    if (fresh && fresh !== row.access_token) {
      await dbRun(
        `UPDATE ${quoteIdent(RPC_OUTBOX)} SET access_token = ?, error = NULL WHERE id = ?`,
        [fresh, row.id]
      );
    }
  }
}

async function repairDocumentsAlreadySentViaOutbox() {
  const rows = await dbAll(
    `SELECT fn, body FROM ${quoteIdent(RPC_OUTBOX)} WHERE status = 1 ORDER BY synced_at DESC LIMIT 300`
  );
  for (const row of rows) {
    try {
      const body = JSON.parse(row.body || "{}");
      const table = documentTableForSaveRpc(row.fn);
      if (!table) continue;
      const id =
        (typeof body?.p_invoice_id === "string" && body.p_invoice_id.trim()) ||
        (typeof body?.p_return_id === "string" && body.p_return_id.trim()) ||
        (typeof body?.p_item_id === "string" && body.p_item_id.trim()) ||
        (typeof body?.p_local_id === "string" && body.p_local_id.trim()) ||
        (typeof body?.p_id === "string" && body.p_id.trim()) ||
        (typeof body?.item_data?.id === "string" && body.item_data.id.trim()) ||
        null;
      if (!id) continue;
      if (!(await localDocumentHeaderExists(table, id))) continue;
      await markLocalDocumentSynced(row.fn, body);
    } catch {
      // ignore bad rows
    }
  }
}

/** Mirror of Postgres format_document_number for offline PC Mode. */
function formatDocumentNumberLocal(template, prefix, financialYear, sequence) {
  let result =
    template && String(template).trim()
      ? String(template).trim()
      : "{PREFIX}-{FY}-{SEQ:4}";
  result = result.split("{PREFIX}").join(prefix ?? "");
  result = result.split("{FY}").join(financialYear ?? "");
  const year = String(new Date().getFullYear());
  const yearShort = year.slice(-2);
  result = result.split("{YYYY}").join(year);
  result = result.split("{YY}").join(yearShort);
  let match = result.match(/\{SEQ:(\d+)\}/);
  while (match) {
    const width = Math.min(Math.max(Number(match[1]), 1), 12);
    const padded = String(sequence).padStart(width, "0");
    result = result.replace(/\{SEQ:\d+\}/, padded);
    match = result.match(/\{SEQ:(\d+)\}/);
  }
  result = result.split("{SEQ}").join(String(sequence).padStart(4, "0"));
  return result;
}

/**
 * Allocate next document number from local invoice_sequences (offline).
 * Returns null if sequence row is missing.
 */
async function allocateLocalDocumentNoWithRefresh(seqType, businessId) {
  let allocated = await allocateLocalDocumentNo(seqType, businessId);
  if (allocated) return allocated;
  await pingSupabase();
  if (supabaseReachable) {
    await rehydrateTableFromSupabase("invoice_sequences", { businessId });
    allocated = await allocateLocalDocumentNo(seqType, businessId);
  }
  return allocated;
}

function sequenceNotReadyError(seqType) {
  const label =
    seqType === "sales"
      ? "Sales invoice"
      : seqType === "purchase"
        ? "Purchase invoice"
        : seqType === "sales_return"
          ? "Sales return"
          : seqType === "purchase_return"
            ? "Purchase return"
            : "Document";
  return new Error(
    `${label} numbering is not loaded on this PC. Stay online until Local Bridge finishes sync (invoice sequences), then try again.`
  );
}

async function allocateLocalDocumentNo(seqType, businessId) {
  if (!(await ensureTableInRam("invoice_sequences"))) {
    return null;
  }
  const rows = ramCache.get("invoice_sequences") || [];
  const rec = rows.find(
    (r) =>
      r.id === seqType &&
      (!businessId || r.business_id == null || r.business_id === businessId)
  );
  if (!rec) return null;
  const next = Number(rec.current_number || 0) + 1;
  const invoice_no = formatDocumentNumberLocal(
    rec.number_format,
    rec.prefix,
    rec.financial_year,
    next
  );
  await upsertLocalRow(
    "invoice_sequences",
    { ...rec, current_number: next },
    { synced: false }
  );
  await loadTableIntoRam("invoice_sequences");
  return { invoice_no, sequence: next };
}

async function resolveOfflineDocumentNo(body, seqType, businessId, id) {
  const customReturn =
    typeof body?.custom_return_no === "string" && body.custom_return_no.trim();
  if (customReturn) {
    return customReturn.trim();
  }
  if (
    typeof body?.custom_invoice_no === "string" &&
    body.custom_invoice_no.trim()
  ) {
    const no = body.custom_invoice_no.trim();
    if (/^OFF-(SI|PI|SR|PR)-/i.test(no)) {
      throw sequenceNotReadyError(seqType);
    }
    return no;
  }
  const allocated = await allocateLocalDocumentNoWithRefresh(seqType, businessId);
  const invoice_no = allocated?.invoice_no ?? null;
  if (!invoice_no) {
    throw sequenceNotReadyError(seqType);
  }
  // Stamp so RPC outbox syncs the same number to cloud.
  if (body && typeof body === "object") {
    const customKey =
      seqType === "sales_return" || seqType === "purchase_return"
        ? "custom_return_no"
        : "custom_invoice_no";
    body[customKey] = invoice_no;
    if (customKey === "custom_return_no") {
      delete body.custom_invoice_no;
    }
    if (allocated?.sequence != null && (seqType === "sales" || seqType === "purchase")) {
      body.p_reserved_sequence = allocated.sequence;
    } else if (allocated?.sequence != null) {
      body.p_reserved_sequence = allocated.sequence;
    } else {
      delete body.p_reserved_sequence;
    }
  }
  return invoice_no;
}

async function upsertLines(table, fkColumn, parentId, lines, businessId = null) {
  for (const line of lines) {
    const row = {
      ...line,
      id: line.id || crypto.randomUUID(),
      [fkColumn]: parentId,
    };
    if (
      businessId &&
      tableHasColumn(table, "business_id") &&
      (row.business_id == null || row.business_id === "")
    ) {
      row.business_id = businessId;
    }
    await upsertLocalRow(table, row, { synced: false });
  }
  await loadTableIntoRam(table);
}

async function applyQueuedRpcLocally(fn, body) {
  // p_target_business_id is often explicitly null — fall back to active business.
  const scoped =
    typeof body?.p_target_business_id === "string" &&
    body.p_target_business_id.trim()
      ? body.p_target_business_id.trim()
      : null;
  const businessId = scoped || (await getActiveBusinessId()) || null;

  if (fn === "save_sales_invoice" && body?.invoice_data) {
    const id = body.p_local_id || crypto.randomUUID();
    const inv = body.invoice_data;
    const invoice_no = await resolveOfflineDocumentNo(
      body,
      "sales",
      businessId,
      id
    );
    const totalAmount = Number(inv.total_amount ?? 0);
    const payAmount = Number(body.payment?.amount ?? 0);
    const hasPayment = body.payment != null && payAmount > 0;
    let payment_status = "unpaid";
    if (hasPayment) {
      payment_status =
        payAmount + 0.0001 >= totalAmount ? "paid" : "partial";
    }
    const docRevision = await stampBridgeRevisionOnBody(
      fn,
      body,
      "sales_invoices",
      id,
      "create"
    );
    await upsertLocalRow(
      "sales_invoices",
      {
        id,
        business_id: businessId,
        invoice_no,
        invoice_date: inv.invoice_date,
        customer_id: inv.customer_id,
        consignee_id: inv.consignee_id,
        counter_party_id: inv.counter_party_id,
        subtotal: inv.subtotal,
        total_discount: inv.total_discount,
        taxable_amount: inv.taxable_amount,
        cgst_amount: inv.cgst_amount,
        sgst_amount: inv.sgst_amount,
        igst_amount: inv.igst_amount,
        total_amount: inv.total_amount,
        notes: inv.notes,
        status: "active",
        payment_status,
        doc_revision: docRevision,
      },
      { synced: false }
    );
    const salesLines = Array.isArray(body.line_items) ? body.line_items : [];
    await upsertLines("sales_items", "invoice_id", id, salesLines, businessId);
    // Offline stock out so batches/balances update immediately
    for (const line of salesLines) {
      const baseQty = Number(line.base_qty ?? line.sale_qty ?? line.qty ?? 0);
      if (!(baseQty > 0) || !line.item_id) continue;
      await upsertLocalRow(
        "stock_ledger",
        {
          id: crypto.randomUUID(),
          business_id: businessId,
          item_id: line.item_id,
          batch_no: line.batch_no || "NA",
          expiry_date: line.expiry_date || null,
          transaction_date: inv.invoice_date,
          transaction_type: "sales",
          qty_in: 0,
          qty_out: baseQty,
          rate: line.rate ?? line.cost_at_sale ?? null,
          mrp: line.mrp ?? null,
          reference_id: id,
          reference_no: invoice_no,
        },
        { synced: false }
      );
    }
    // Mirror cloud: create receipt + allocation for cash/bank at save time
    if (hasPayment && inv.customer_id) {
      const paymentId = crypto.randomUUID();
      await upsertLocalRow(
        "payments",
        {
          id: paymentId,
          business_id: businessId,
          payment_date: inv.invoice_date,
          party_id: inv.customer_id,
          type: "received",
          amount: payAmount,
          mode: body.payment.mode || "cash",
          reference_no: body.payment.reference_no || null,
          notes: null,
        },
        { synced: false }
      );
      await upsertLocalRow(
        "payment_allocations",
        {
          id: crypto.randomUUID(),
          business_id: businessId,
          payment_id: paymentId,
          invoice_type: "sales",
          invoice_id: id,
          allocated_amount: payAmount,
        },
        { synced: false }
      );
      await loadTableIntoRam("payments");
      await loadTableIntoRam("payment_allocations");
    }
    await loadTableIntoRam("sales_invoices");
    await loadTableIntoRam("stock_ledger");
    return { id, invoice_no };
  }

  if (fn === "save_purchase_invoice" && body?.invoice_data) {
    const id = body.p_local_id || crypto.randomUUID();
    const inv = body.invoice_data;
    const invoice_no = await resolveOfflineDocumentNo(
      body,
      "purchase",
      businessId,
      id
    );
    const docRevision = await stampBridgeRevisionOnBody(
      fn,
      body,
      "purchase_invoices",
      id,
      "create"
    );
    await upsertLocalRow(
      "purchase_invoices",
      {
        id,
        business_id: businessId,
        invoice_no,
        invoice_date: inv.invoice_date,
        supplier_id: inv.supplier_id,
        supplier_invoice_no: inv.supplier_invoice_no ?? null,
        subtotal: inv.subtotal,
        total_discount: inv.total_discount,
        taxable_amount: inv.taxable_amount,
        cgst_amount: inv.cgst_amount,
        sgst_amount: inv.sgst_amount,
        igst_amount: inv.igst_amount,
        total_amount: inv.total_amount,
        notes: inv.notes,
        status: "active",
        payment_status: (() => {
          const totalAmount = Number(inv.total_amount ?? 0);
          const payAmount = Number(body.payment?.amount ?? 0);
          if (!(body.payment != null && payAmount > 0)) return "unpaid";
          return payAmount + 0.0001 >= totalAmount ? "paid" : "partial";
        })(),
        doc_revision: docRevision,
      },
      { synced: false }
    );
    const purchaseLines = Array.isArray(body.line_items) ? body.line_items : [];
    await upsertLines(
      "purchase_items",
      "invoice_id",
      id,
      purchaseLines,
      businessId
    );
    for (const line of purchaseLines) {
      const qty =
        Number(line.qty ?? 0) + Number(line.free_qty ?? 0);
      if (!(qty > 0) || !line.item_id) continue;
      await upsertLocalRow(
        "stock_ledger",
        {
          id: crypto.randomUUID(),
          business_id: businessId,
          item_id: line.item_id,
          batch_no: line.batch_no || "NA",
          expiry_date: line.expiry_date || null,
          transaction_date: inv.invoice_date,
          transaction_type: "purchase",
          qty_in: qty,
          qty_out: 0,
          rate: resolvePurchaseLedgerStockRate(line),
          mrp: line.mrp ?? null,
          reference_id: id,
          reference_no: invoice_no,
        },
        { synced: false }
      );
    }
    const payAmount = Number(body.payment?.amount ?? 0);
    const hasPayment = body.payment != null && payAmount > 0;
    if (hasPayment && inv.supplier_id) {
      const paymentId = crypto.randomUUID();
      await upsertLocalRow(
        "payments",
        {
          id: paymentId,
          business_id: businessId,
          payment_date: inv.invoice_date,
          party_id: inv.supplier_id,
          type: "paid",
          amount: payAmount,
          mode: body.payment.mode || "cash",
          reference_no: body.payment.reference_no || null,
          notes: null,
        },
        { synced: false }
      );
      await upsertLocalRow(
        "payment_allocations",
        {
          id: crypto.randomUUID(),
          business_id: businessId,
          payment_id: paymentId,
          invoice_type: "purchase",
          invoice_id: id,
          allocated_amount: payAmount,
        },
        { synced: false }
      );
      await loadTableIntoRam("payments");
      await loadTableIntoRam("payment_allocations");
    }
    await loadTableIntoRam("purchase_invoices");
    await loadTableIntoRam("stock_ledger");
    return { id, invoice_no };
  }

  if (fn === "edit_sales_invoice" && body?.p_invoice_id && body?.invoice_data) {
    const invoiceId = body.p_invoice_id;
    const inv = body.invoice_data;
    const existing = await dbGet(
      `SELECT invoice_no, payment_status FROM ${quoteIdent("sales_invoices")} WHERE ${quoteIdent("id")} = ?`,
      [invoiceId]
    );
    if (!existing?.invoice_no) {
      throw new Error("Sales invoice not found");
    }
    const salesLines = Array.isArray(body.line_items) ? body.line_items : [];
    await assertLocalSalesEditGuards(invoiceId, salesLines, businessId);
    await deleteLocalDocumentLinesAndStock(
      invoiceId,
      "sales_items",
      "invoice_id",
      "sales"
    );
    const docRevision = await stampBridgeRevisionOnBody(
      fn,
      body,
      "sales_invoices",
      invoiceId,
      "edit"
    );
    await upsertLocalRow(
      "sales_invoices",
      {
        id: invoiceId,
        business_id: businessId,
        invoice_no: existing.invoice_no,
        invoice_date: inv.invoice_date,
        customer_id: inv.customer_id,
        consignee_id: inv.consignee_id,
        counter_party_id: inv.counter_party_id,
        subtotal: inv.subtotal,
        total_discount: inv.total_discount,
        taxable_amount: inv.taxable_amount,
        cgst_amount: inv.cgst_amount,
        sgst_amount: inv.sgst_amount,
        igst_amount: inv.igst_amount,
        total_amount: inv.total_amount,
        notes: inv.notes,
        status: "active",
        payment_status: existing.payment_status ?? "unpaid",
        doc_revision: docRevision,
      },
      { synced: false }
    );
    await upsertLines("sales_items", "invoice_id", invoiceId, salesLines, businessId);
    for (const line of salesLines) {
      const baseQty = Number(line.base_qty ?? line.sale_qty ?? 0);
      if (!(baseQty > 0) || !line.item_id) continue;
      await upsertLocalRow(
        "stock_ledger",
        {
          id: crypto.randomUUID(),
          business_id: businessId,
          item_id: line.item_id,
          batch_no: line.batch_no || "NA",
          expiry_date: line.expiry_date || null,
          transaction_date: inv.invoice_date,
          transaction_type: "sales",
          qty_in: 0,
          qty_out: baseQty,
          rate: line.rate ?? line.cost_at_sale ?? null,
          mrp: line.mrp ?? null,
          reference_id: invoiceId,
          reference_no: existing.invoice_no,
        },
        { synced: false }
      );
    }
    await syncEmbeddedInvoicePaymentLocally(
      "sales",
      invoiceId,
      businessId,
      Number(inv.total_amount ?? 0)
    );
    await loadTableIntoRam("sales_invoices");
    await loadTableIntoRam("stock_ledger");
    return { id: invoiceId, invoice_no: existing.invoice_no };
  }

  if (fn === "edit_purchase_invoice" && body?.p_invoice_id && body?.invoice_data) {
    const invoiceId = body.p_invoice_id;
    const inv = body.invoice_data;
    const existing = await dbGet(
      `SELECT invoice_no, payment_status FROM ${quoteIdent("purchase_invoices")} WHERE ${quoteIdent("id")} = ?`,
      [invoiceId]
    );
    if (!existing?.invoice_no) {
      throw new Error("Purchase invoice not found");
    }
    const purchaseLines = Array.isArray(body.line_items) ? body.line_items : [];
    await assertLocalPurchaseEditGuards(invoiceId, purchaseLines, businessId);
    await deleteLocalDocumentLinesAndStock(
      invoiceId,
      "purchase_items",
      "invoice_id",
      "purchase"
    );
    const docRevision = await stampBridgeRevisionOnBody(
      fn,
      body,
      "purchase_invoices",
      invoiceId,
      "edit"
    );
    await upsertLocalRow(
      "purchase_invoices",
      {
        id: invoiceId,
        business_id: businessId,
        invoice_no: existing.invoice_no,
        invoice_date: inv.invoice_date,
        supplier_id: inv.supplier_id,
        supplier_invoice_no: inv.supplier_invoice_no ?? null,
        subtotal: inv.subtotal,
        total_discount: inv.total_discount,
        taxable_amount: inv.taxable_amount,
        cgst_amount: inv.cgst_amount,
        sgst_amount: inv.sgst_amount,
        igst_amount: inv.igst_amount,
        total_amount: inv.total_amount,
        notes: inv.notes,
        status: "active",
        payment_status: existing.payment_status ?? "unpaid",
        doc_revision: docRevision,
      },
      { synced: false }
    );
    await upsertLines(
      "purchase_items",
      "invoice_id",
      invoiceId,
      purchaseLines,
      businessId
    );
    for (const line of purchaseLines) {
      const qty = Number(line.qty ?? 0) + Number(line.free_qty ?? 0);
      if (!(qty > 0) || !line.item_id) continue;
      await upsertLocalRow(
        "stock_ledger",
        {
          id: crypto.randomUUID(),
          business_id: businessId,
          item_id: line.item_id,
          batch_no: line.batch_no || "NA",
          expiry_date: line.expiry_date || null,
          transaction_date: inv.invoice_date,
          transaction_type: "purchase",
          qty_in: qty,
          qty_out: 0,
          rate: resolvePurchaseLedgerStockRate(line),
          mrp: line.mrp ?? null,
          reference_id: invoiceId,
          reference_no: existing.invoice_no,
        },
        { synced: false }
      );
    }
    await syncEmbeddedInvoicePaymentLocally(
      "purchase",
      invoiceId,
      businessId,
      Number(inv.total_amount ?? 0)
    );
    await loadTableIntoRam("purchase_invoices");
    await loadTableIntoRam("stock_ledger");
    return { id: invoiceId, invoice_no: existing.invoice_no };
  }

  if (fn === "save_sales_return" && body?.return_data) {
    const id = body.p_local_id || crypto.randomUUID();
    const ret = body.return_data;
    const return_no = await resolveOfflineDocumentNo(
      body,
      "sales_return",
      businessId,
      id
    );
    const docRevision = await stampBridgeRevisionOnBody(
      fn,
      body,
      "sales_returns",
      id,
      "create"
    );
    await upsertLocalRow(
      "sales_returns",
      {
        id,
        business_id: businessId,
        return_no,
        return_date: ret.return_date,
        customer_id: ret.customer_id,
        counter_party_id: ret.counter_party_id ?? null,
        original_invoice_id: ret.original_invoice_id,
        total_amount: ret.total_amount,
        reason: ret.reason,
        status: "active",
        doc_revision: docRevision,
      },
      { synced: false }
    );
    const salesReturnLines = Array.isArray(body.line_items)
      ? body.line_items
      : [];
    await upsertLines(
      "sales_return_items",
      "return_id",
      id,
      salesReturnLines,
      businessId
    );
    // Sales return puts stock back in
    for (const line of salesReturnLines) {
      const baseQty = Number(line.base_qty ?? line.sale_qty ?? line.qty ?? 0);
      if (!(baseQty > 0) || !line.item_id) continue;
      await upsertLocalRow(
        "stock_ledger",
        {
          id: crypto.randomUUID(),
          business_id: businessId,
          item_id: line.item_id,
          batch_no: line.batch_no || "NA",
          expiry_date: line.expiry_date || null,
          transaction_date: ret.return_date,
          transaction_type: "sales_return",
          qty_in: baseQty,
          qty_out: 0,
          rate: line.cost_at_sale ?? line.rate ?? null,
          mrp: line.mrp ?? null,
          reference_id: id,
          reference_no: return_no,
        },
        { synced: false }
      );
    }
    await loadTableIntoRam("sales_returns");
    await loadTableIntoRam("stock_ledger");
    return { id, return_no };
  }

  if (fn === "save_purchase_return" && body?.return_data) {
    const id = body.p_local_id || crypto.randomUUID();
    const ret = body.return_data;
    const return_no = await resolveOfflineDocumentNo(
      body,
      "purchase_return",
      businessId,
      id
    );
    const docRevision = await stampBridgeRevisionOnBody(
      fn,
      body,
      "purchase_returns",
      id,
      "create"
    );
    await upsertLocalRow(
      "purchase_returns",
      {
        id,
        business_id: businessId,
        return_no,
        return_date: ret.return_date,
        supplier_id: ret.supplier_id,
        original_invoice_id: ret.original_invoice_id,
        total_amount: ret.total_amount,
        reason: ret.reason,
        status: "active",
        doc_revision: docRevision,
      },
      { synced: false }
    );
    const purchaseReturnLines = Array.isArray(body.line_items)
      ? body.line_items
      : [];
    await upsertLines(
      "purchase_return_items",
      "return_id",
      id,
      purchaseReturnLines,
      businessId
    );
    // Purchase return removes stock
    for (const line of purchaseReturnLines) {
      const qty = Number(line.qty ?? line.base_qty ?? 0);
      if (!(qty > 0) || !line.item_id) continue;
      await upsertLocalRow(
        "stock_ledger",
        {
          id: crypto.randomUUID(),
          business_id: businessId,
          item_id: line.item_id,
          batch_no: line.batch_no || "NA",
          expiry_date: line.expiry_date || null,
          transaction_date: ret.return_date,
          transaction_type: "purchase_return",
          qty_in: 0,
          qty_out: qty,
          rate: line.rate ?? null,
          mrp: line.mrp ?? null,
          reference_id: id,
          reference_no: return_no,
        },
        { synced: false }
      );
    }
    await loadTableIntoRam("purchase_returns");
    await loadTableIntoRam("stock_ledger");
    return { id, return_no };
  }

  if (fn === "edit_sales_return" && body?.p_return_id && body?.return_data) {
    const returnId = body.p_return_id;
    const ret = body.return_data;
    const existing = await dbGet(
      `SELECT return_no, status FROM ${quoteIdent("sales_returns")} WHERE ${quoteIdent("id")} = ?`,
      [returnId]
    );
    if (!existing?.return_no) {
      throw new Error("Sales return not found");
    }
    if (String(existing.status || "active") === "voided") {
      throw new Error("Cannot edit a voided sales return");
    }
    const salesReturnLines = Array.isArray(body.line_items)
      ? body.line_items
      : [];
    await deleteLocalDocumentLinesAndStock(
      returnId,
      "sales_return_items",
      "return_id",
      "sales_return"
    );
    const docRevision = await stampBridgeRevisionOnBody(
      fn,
      body,
      "sales_returns",
      returnId,
      "edit"
    );
    await upsertLocalRow(
      "sales_returns",
      {
        id: returnId,
        business_id: businessId,
        return_no: existing.return_no,
        return_date: ret.return_date,
        customer_id: ret.customer_id,
        counter_party_id: ret.counter_party_id ?? null,
        original_invoice_id: ret.original_invoice_id,
        total_amount: ret.total_amount,
        reason: ret.reason,
        status: "active",
        doc_revision: docRevision,
      },
      { synced: false }
    );
    await upsertLines(
      "sales_return_items",
      "return_id",
      returnId,
      salesReturnLines,
      businessId
    );
    for (const line of salesReturnLines) {
      const baseQty = Number(line.base_qty ?? line.sale_qty ?? line.qty ?? 0);
      if (!(baseQty > 0) || !line.item_id) continue;
      await upsertLocalRow(
        "stock_ledger",
        {
          id: crypto.randomUUID(),
          business_id: businessId,
          item_id: line.item_id,
          batch_no: line.batch_no || "NA",
          expiry_date: line.expiry_date || null,
          transaction_date: ret.return_date,
          transaction_type: "sales_return",
          qty_in: baseQty,
          qty_out: 0,
          rate: line.cost_at_sale ?? line.rate ?? null,
          mrp: line.mrp ?? null,
          reference_id: returnId,
          reference_no: existing.return_no,
        },
        { synced: false }
      );
    }
    await loadTableIntoRam("sales_returns");
    await refreshTableRam("stock_ledger");
    return { id: returnId, return_no: existing.return_no };
  }

  if (fn === "edit_purchase_return" && body?.p_return_id && body?.return_data) {
    const returnId = body.p_return_id;
    const ret = body.return_data;
    const existing = await dbGet(
      `SELECT return_no, status FROM ${quoteIdent("purchase_returns")} WHERE ${quoteIdent("id")} = ?`,
      [returnId]
    );
    if (!existing?.return_no) {
      throw new Error("Purchase return not found");
    }
    if (String(existing.status || "active") === "voided") {
      throw new Error("Cannot edit a voided purchase return");
    }
    const purchaseReturnLines = Array.isArray(body.line_items)
      ? body.line_items
      : [];
    await deleteLocalDocumentLinesAndStock(
      returnId,
      "purchase_return_items",
      "return_id",
      "purchase_return"
    );
    const docRevision = await stampBridgeRevisionOnBody(
      fn,
      body,
      "purchase_returns",
      returnId,
      "edit"
    );
    await upsertLocalRow(
      "purchase_returns",
      {
        id: returnId,
        business_id: businessId,
        return_no: existing.return_no,
        return_date: ret.return_date,
        supplier_id: ret.supplier_id,
        original_invoice_id: ret.original_invoice_id,
        total_amount: ret.total_amount,
        reason: ret.reason,
        status: "active",
        doc_revision: docRevision,
      },
      { synced: false }
    );
    await upsertLines(
      "purchase_return_items",
      "return_id",
      returnId,
      purchaseReturnLines,
      businessId
    );
    for (const line of purchaseReturnLines) {
      const qty = Number(line.qty ?? line.base_qty ?? 0);
      if (!(qty > 0) || !line.item_id) continue;
      await upsertLocalRow(
        "stock_ledger",
        {
          id: crypto.randomUUID(),
          business_id: businessId,
          item_id: line.item_id,
          batch_no: line.batch_no || "NA",
          expiry_date: line.expiry_date || null,
          transaction_date: ret.return_date,
          transaction_type: "purchase_return",
          qty_in: 0,
          qty_out: qty,
          rate: line.rate ?? null,
          mrp: line.mrp ?? null,
          reference_id: returnId,
          reference_no: existing.return_no,
        },
        { synced: false }
      );
    }
    await loadTableIntoRam("purchase_returns");
    await refreshTableRam("stock_ledger");
    return { id: returnId, return_no: existing.return_no };
  }

  if (fn === "save_payment" && body?.payment_data) {
    const id = body.p_local_id || crypto.randomUUID();
    const p = body.payment_data;
    await upsertLocalRow(
      "payments",
      {
        id,
        business_id: businessId,
        payment_date: p.payment_date,
        party_id: p.party_id,
        type: p.type,
        amount: p.amount,
        mode: p.mode,
        reference_no: p.reference_no,
        notes: p.notes,
      },
      { synced: false }
    );
    const allocations = Array.isArray(body.allocations) ? body.allocations : [];
    for (const alloc of allocations) {
      await upsertLocalRow(
        "payment_allocations",
        {
          id: alloc.id || crypto.randomUUID(),
          payment_id: id,
          invoice_type: alloc.invoice_type,
          invoice_id: alloc.invoice_id,
          allocated_amount: alloc.allocated_amount,
        },
        { synced: false }
      );
    }
    await loadTableIntoRam("payments");
    await loadTableIntoRam("payment_allocations");
    return { id };
  }

  if (fn === "save_account_payment" && body?.payment_data) {
    const id = body.p_local_id || crypto.randomUUID();
    const p = body.payment_data;
    await upsertLocalRow(
      "payments",
      {
        id,
        business_id: businessId,
        payment_date: p.payment_date,
        party_id: p.party_id,
        type: p.type,
        amount: p.amount,
        mode: p.mode,
        reference_no: p.reference_no,
        notes: p.notes ?? null,
      },
      { synced: false }
    );
    await loadTableIntoRam("payments");
    return { payment_id: id, allocations: [], credit_created: 0 };
  }

  if (fn.startsWith("void_") && body?.p_id && VOID_RPC_HEADER_TABLE[fn]) {
    return applyDocumentVoidLocally(fn, body);
  }

  // -- delete_payment --------------------------------------------------------
  if (fn === "delete_payment" && body?.p_id) {
    const id = body.p_id;
    await dbRun(
      `DELETE FROM ${quoteIdent("payments")} WHERE ${quoteIdent("id")} = ?`,
      [id]
    );
    await dbRun(
      `DELETE FROM ${quoteIdent("payment_allocations")} WHERE ${quoteIdent("payment_id")} = ?`,
      [id]
    );
    await loadTableIntoRam("payments");
    await loadTableIntoRam("payment_allocations");
    return { id };
  }

  if (LOCAL_HARD_DELETE_RPC[fn] && body?.p_id) {
    return purgeLocalHardDeleteDocument(fn, body.p_id);
  }

  // -- save_expense / update_expense -----------------------------------------
  if ((fn === "save_expense" || fn === "update_expense") && body?.expense_data) {
    const id = body.p_local_id || body.expense_data?.id || crypto.randomUUID();
    await upsertLocalRow(
      "expenses",
      { id, business_id: businessId, ...body.expense_data },
      { synced: false }
    );
    await loadTableIntoRam("expenses");
    return { id };
  }

  // -- save_party / update_party ---------------------------------------------
  if ((fn === "save_party" || fn === "update_party") && body?.party_data) {
    const id = body.p_local_id || body.party_data?.id || crypto.randomUUID();
    await upsertLocalRow(
      "parties",
      { id, business_id: businessId, ...body.party_data },
      { synced: false }
    );
    await loadTableIntoRam("parties");
    return { id };
  }

  // -- save_item / update_item -----------------------------------------------
  if ((fn === "save_item" || fn === "update_item") && body?.item_data) {
    const id =
      body.p_item_id ||
      body.p_local_id ||
      body.item_data?.id ||
      crypto.randomUUID();
    const docRevision = await stampBridgeRevisionOnBody(
      fn,
      body,
      "items",
      id,
      fn === "save_item" ? "create" : "edit"
    );
    await upsertLocalRow(
      "items",
      {
        id,
        business_id: businessId,
        ...body.item_data,
        doc_revision: docRevision,
      },
      { synced: false }
    );
    await loadTableIntoRam("items");
    if (body.p_unit_conversion && typeof body.p_unit_conversion === "object") {
      await applyUnitConversionLocally(body.p_unit_conversion, businessId, {
        synced: false,
      });
    }
    return { id, name: body.item_data?.name ?? null };
  }

  // -- update_item_batch_office_rates (phase 83 overlay; no ledger rewrite) ----
  if (fn === "update_item_batch_office_rates" && body?.p_item_id) {
    const itemId = body.p_item_id;
    const batchNo = String(body.p_batch_no ?? "").trim();
    const expiry = String(body.p_expiry_date ?? "").slice(0, 10);
    const officeRate = Number(body.p_office_rate ?? 0);
    const mrp = body.p_mrp != null ? Number(body.p_mrp) : null;

    await upsertItemBatchRateOverlay(
      businessId,
      itemId,
      batchNo,
      officeRate,
      mrp,
      expiry
    );
    return { ok: true };
  }

  // -- sync_item_direct_stock_rates (phase 83 overlay per active batch) --------
  if (fn === "sync_item_direct_stock_rates" && body?.p_item_id) {
    const itemId = body.p_item_id;
    const officeRate =
      body.p_office_rate != null ? Number(body.p_office_rate) : null;
    const mrp = body.p_mrp != null ? Number(body.p_mrp) : null;
    if (officeRate == null || !(officeRate > 0)) {
      return { ok: true, updated: 0 };
    }
    const batches = await listDistinctBatchesWithBalance(itemId, businessId);
    let updated = 0;
    for (const b of batches) {
      await upsertItemBatchRateOverlay(
        businessId,
        itemId,
        b.batch_no,
        officeRate,
        mrp,
        b.expiry_date
      );
      updated += 1;
    }
    return { ok: true, updated };
  }

  // -- update_company_settings -----------------------------------------------
  if (fn === "update_company_settings" && body?.settings_data) {
    const id = body.settings_data?.id || body.p_id || null;
    if (id) {
      await upsertLocalRow(
        "company_settings",
        { id, business_id: businessId, ...body.settings_data },
        { synced: false }
      );
      await loadTableIntoRam("company_settings");
      return { id };
    }
  }

  // -- Generic fallback for any save_* / update_* / create_* / delete_* ------
  const genericMatch = fn.match(/^(save|update|create|delete)_([a-z][a-z0-9_]*)$/);
  if (genericMatch) {
    const action = genericMatch[1];
    const stem = genericMatch[2];
    let tableName = null;
    for (const candidate of [stem, `${stem}s`]) {
      if (isLocalManagedTable(candidate) || (await tableExists(candidate))) {
        tableName = candidate;
        break;
      }
    }
    if (tableName) {
      const blockedGenericDoc =
        SYNC_DIRTY_SKIP_TABLES.has(tableName) ||
        Boolean(DOCUMENT_NUMBER_COLUMN[tableName]);
      if (!blockedGenericDoc && action === "delete" && body?.p_id) {
        await dbRun(
          `DELETE FROM ${quoteIdent(tableName)} WHERE ${quoteIdent("id")} = ?`,
          [body.p_id]
        );
        await loadTableIntoRam(tableName);
        return { id: body.p_id };
      }
      if (!blockedGenericDoc) {
        const dataPayload = Object.values(body || {}).find(
          (v) => v && typeof v === "object" && !Array.isArray(v)
        );
        if (dataPayload) {
          const id =
            body.p_local_id || body.p_id || dataPayload.id || crypto.randomUUID();
          await upsertLocalRow(
            tableName,
            { id, business_id: businessId, ...dataPayload },
            { synced: false }
          );
          await loadTableIntoRam(tableName);
          return { id };
        }
      }
    }
  }

  // -- next_direct_load_batch_number -----------------------------------------
  if (fn === "next_direct_load_batch_number") {
    const allocated = await allocateLocalDocumentNo(
      "direct_load_batch",
      businessId
    );
    if (!allocated?.invoice_no) {
      throw new Error("Direct load batch sequence not found — sync once online");
    }
    return allocated.invoice_no;
  }

  // -- get_item_direct_load_batches ------------------------------------------
  if (fn === "get_item_direct_load_batches" && body?.p_item_id) {
    const itemId = body.p_item_id;
    const ledger = ramCache.get("stock_ledger") || [];
    const map = new Map();
    for (const row of ledger) {
      if (row.item_id !== itemId) continue;
      if (row.transaction_type !== "adjustment") continue;
      if (row.reference_id !== itemId) continue;
      if (
        businessId &&
        row.business_id != null &&
        row.business_id !== businessId
      ) {
        continue;
      }
      const key = `${row.batch_no}|${row.expiry_date || ""}`;
      const prev = map.get(key) || {
        batch_no: row.batch_no,
        expiry_date: row.expiry_date,
        balance: 0,
        rate: null,
        mrp: null,
      };
      prev.balance += Number(row.qty_in || 0) - Number(row.qty_out || 0);
      if (Number(row.qty_in || 0) > 0 && row.rate != null) prev.rate = row.rate;
      else if (prev.rate == null && row.rate != null) prev.rate = row.rate;
      if (row.mrp != null) prev.mrp = row.mrp;
      map.set(key, prev);
    }
    return Array.from(map.values())
      .filter((r) => Math.abs(r.balance) > 0.0001)
      .sort((a, b) =>
        String(a.expiry_date || "").localeCompare(String(b.expiry_date || ""))
      );
  }

  // -- save_item_direct_load_batches (offline reconcile) ---------------------
  if (
    fn === "save_item_direct_load_batches" &&
    body?.p_item_id &&
    Array.isArray(body.p_batches)
  ) {
    const itemId = body.p_item_id;
    const items = ramCache.get("items") || [];
    const item = items.find((r) => r.id === itemId);
    const officeRate = Number(item?.office_rate ?? 0);
    const itemMrp = item?.mrp != null ? Number(item.mrp) : null;
    if (!(officeRate > 0)) {
      throw new Error(
        "Office rate must be set on the item before editing direct-load stock"
      );
    }

    // Current direct-load balances by batch|expiry
    const current = new Map();
    for (const row of ramCache.get("stock_ledger") || []) {
      if (row.item_id !== itemId || row.transaction_type !== "adjustment")
        continue;
      if (row.reference_id !== itemId) continue;
      const key = `${row.batch_no}|${String(row.expiry_date || "").slice(0, 10)}`;
      current.set(
        key,
        (current.get(key) || 0) +
          Number(row.qty_in || 0) -
          Number(row.qty_out || 0)
      );
    }

    const keepKeys = new Set();
    for (const raw of body.p_batches) {
      let batchNo = String(raw.batch_no || "").trim();
      const expiry = String(raw.expiry_date || "").trim().slice(0, 10);
      const qty = Number(raw.quantity ?? 0);
      const isNew = Boolean(raw.is_new);
      if (!(qty >= 0)) throw new Error("Batch quantity cannot be negative");
      if (!expiry) throw new Error("Expiry date is required for each batch");

      if (isNew || !batchNo || batchNo === "null" || batchNo === "undefined") {
        const allocated = await allocateLocalDocumentNo(
          "direct_load_batch",
          businessId
        );
        batchNo = allocated?.invoice_no || `DL-${Date.now()}`;
      }

      const key = `${batchNo}|${expiry}`;
      keepKeys.add(key);
      const prev = current.get(key) || 0;
      const delta = qty - prev;
      if (Math.abs(delta) < 0.0001) continue;
      await upsertLocalRow(
        "stock_ledger",
        {
          id: crypto.randomUUID(),
          business_id: businessId,
          item_id: itemId,
          batch_no: batchNo,
          expiry_date: expiry,
          transaction_date: new Date().toISOString().slice(0, 10),
          transaction_type: "adjustment",
          reference_id: itemId,
          qty_in: delta > 0 ? delta : 0,
          qty_out: delta < 0 ? -delta : 0,
          rate: officeRate,
          mrp: itemMrp,
        },
        { synced: false }
      );
    }

    // Zero out removed batches
    for (const key of Array.from(current.keys())) {
      const bal = current.get(key) || 0;
      if (keepKeys.has(key) || Math.abs(bal) < 0.0001) continue;
      const parts = key.split("|");
      const batchNo = parts[0];
      const expiry = parts[1] || null;
      await upsertLocalRow(
        "stock_ledger",
        {
          id: crypto.randomUUID(),
          business_id: businessId,
          item_id: itemId,
          batch_no: batchNo,
          expiry_date: expiry,
          transaction_date: new Date().toISOString().slice(0, 10),
          transaction_type: "adjustment",
          reference_id: itemId,
          qty_in: bal < 0 ? -bal : 0,
          qty_out: bal > 0 ? bal : 0,
          rate: officeRate,
          mrp: itemMrp,
        },
        { synced: false }
      );
    }

    await loadTableIntoRam("stock_ledger");
    // Return balances compatible with ItemStockSourceBalance
    const rows = ramCache.get("stock_ledger") || [];
    let purchase = 0;
    let direct = 0;
    for (const r of rows) {
      if (r.item_id !== itemId) continue;
      if (
        businessId &&
        r.business_id != null &&
        r.business_id !== businessId
      ) {
        continue;
      }
      if (r.transaction_type === "purchase") purchase += Number(r.qty_in || 0);
      else if (r.transaction_type === "purchase_return")
        purchase -= Number(r.qty_out || 0);
      else if (
        r.transaction_type === "adjustment" &&
        r.reference_id === itemId
      ) {
        direct += Number(r.qty_in || 0) - Number(r.qty_out || 0);
      } else if (r.transaction_type === "sales") {
        let out = Number(r.qty_out || 0);
        const fromDirect = Math.min(out, Math.max(direct, 0));
        direct -= fromDirect;
        out -= fromDirect;
        purchase -= out;
      } else if (r.transaction_type === "sales_return") {
        purchase += Number(r.qty_in || 0);
      }
    }
    const purchase_balance = Math.max(purchase, 0);
    const direct_balance = Math.max(direct, 0);
    return {
      purchase_balance,
      direct_balance,
      total_balance: purchase_balance + direct_balance,
    };
  }

  // -- Stock reconciliation (offline / local lane) ----------------------------
  const reconDeps = () => ({
    dbAll,
    dbGet,
    dbRun,
    quoteIdent,
    upsertLocalRow,
  });

  if (fn === "get_stock_reconciliation_count") {
    return await countStockReconciliationLocal(body, businessId, reconDeps());
  }

  if (fn === "get_stock_reconciliation") {
    return await listStockReconciliationLocal(body, businessId, reconDeps());
  }

  if (fn === "update_stock_reconciliation_ledger_rate") {
    await updateStockReconciliationRateLocal(body, businessId, reconDeps());
    return null;
  }

  if (fn === "get_stock_reconciliation_batch_summary_count") {
    const {
      countStockReconciliationBatchSummaryLocal,
    } = require("./stockReconciliationLocal");
    return await countStockReconciliationBatchSummaryLocal(
      body,
      businessId,
      reconDeps()
    );
  }

  if (fn === "get_stock_reconciliation_batch_summary") {
    const {
      listStockReconciliationBatchSummaryLocal,
    } = require("./stockReconciliationLocal");
    return await listStockReconciliationBatchSummaryLocal(
      body,
      businessId,
      reconDeps()
    );
  }

  if (fn === "adjust_stock_reconciliation_batch_qty") {
    const {
      adjustStockReconciliationBatchQtyLocal,
    } = require("./stockReconciliationLocal");
    return await adjustStockReconciliationBatchQtyLocal(
      body,
      businessId,
      reconDeps()
    );
  }

  if (fn === "adjust_stock_reconciliation_batch_qty_bulk") {
    const {
      adjustStockReconciliationBatchQtyBulkLocal,
    } = require("./stockReconciliationLocal");
    return await adjustStockReconciliationBatchQtyBulkLocal(
      body,
      businessId,
      reconDeps()
    );
  }

  if (fn === "import_commit_direct_load_p_rates") {
    const { importCommitDirectLoadPRatesLocal } = require("./stockReconciliationLocal");
    return await importCommitDirectLoadPRatesLocal(body, businessId, reconDeps());
  }

  // -- No local handler available --------------------------------------------
  return { _noLocalHandler: true };
}

async function pullCloudRowsByEq(table, column, value) {
  if (!adminSupabase) return null;
  const { data: rows, error } = await adminSupabase
    .from(table)
    .select("*")
    .eq(column, value);
  if (error) {
    console.warn(
      `[LocalBridge] hydrate pull ${table} where ${column}=`,
      error.message
    );
    return null;
  }
  return rows ?? [];
}

/** Replace local child rows with cloud snapshot (fixes duplicate lines after edit_*). */
async function replaceLocalTableFromCloud(eqValue, table, eqColumn) {
  if (!eqValue || !(await tableExists(table))) return;
  const cloudRows = await pullCloudRowsByEq(table, eqColumn, eqValue);
  if (cloudRows === null) return;

  await dbRun(
    `DELETE FROM ${quoteIdent(table)} WHERE ${quoteIdent(eqColumn)} = ?`,
    [eqValue]
  );
  for (const row of cloudRows) {
    await upsertLocalRow(table, row, { synced: true });
  }
  if (table === "stock_ledger") {
    invalidateStockLedgerRam();
  } else {
    await loadTableIntoRam(table);
  }
}

async function hydrateDocumentChildrenFromCloud(headerTable, documentId) {
  for (const child of DOCUMENT_CHILD_TABLES[headerTable] || []) {
    await replaceLocalTableFromCloud(documentId, child.table, child.fk);
  }
  await replaceLocalTableFromCloud(
    documentId,
    "stock_ledger",
    "reference_id"
  );
}

async function deleteOrphanRowsNotInParent(childTable, fkColumn, parentTable, businessId) {
  if (!(await tableExists(childTable)) || !(await tableExists(parentTable))) {
    return 0;
  }
  let sql = `DELETE FROM ${quoteIdent(childTable)}
    WHERE ${quoteIdent(fkColumn)} NOT IN (SELECT ${quoteIdent("id")} FROM ${quoteIdent(parentTable)})`;
  const params = [];
  if (businessId && tableHasColumn(childTable, "business_id")) {
    sql += ` AND (${quoteIdent("business_id")} IS NULL OR ${quoteIdent("business_id")} = '' OR ${quoteIdent("business_id")} = ?)`;
    params.push(businessId);
  }
  const result = await dbRun(sql, params);
  return Number(result?.changes ?? 0);
}

async function deleteOrphanPaymentAllocations(businessId) {
  if (!(await tableExists("payment_allocations"))) return { sales: 0, purchase: 0 };
  let sales = 0;
  let purchase = 0;
  if (await tableExists("sales_invoices")) {
    let sql = `DELETE FROM ${quoteIdent("payment_allocations")}
      WHERE invoice_type = 'sales'
        AND ${quoteIdent("invoice_id")} NOT IN (SELECT ${quoteIdent("id")} FROM ${quoteIdent("sales_invoices")})`;
    const params = [];
    if (businessId && tableHasColumn("payment_allocations", "business_id")) {
      sql += ` AND (${quoteIdent("business_id")} IS NULL OR ${quoteIdent("business_id")} = '' OR ${quoteIdent("business_id")} = ?)`;
      params.push(businessId);
    }
    sales = Number((await dbRun(sql, params))?.changes ?? 0);
  }
  if (await tableExists("purchase_invoices")) {
    let sql = `DELETE FROM ${quoteIdent("payment_allocations")}
      WHERE invoice_type = 'purchase'
        AND ${quoteIdent("invoice_id")} NOT IN (SELECT ${quoteIdent("id")} FROM ${quoteIdent("purchase_invoices")})`;
    const params = [];
    if (businessId && tableHasColumn("payment_allocations", "business_id")) {
      sql += ` AND (${quoteIdent("business_id")} IS NULL OR ${quoteIdent("business_id")} = '' OR ${quoteIdent("business_id")} = ?)`;
      params.push(businessId);
    }
    purchase = Number((await dbRun(sql, params))?.changes ?? 0);
  }
  return { sales, purchase };
}

async function deleteOrphanStockLedgerRows(businessId) {
  if (!(await tableExists("stock_ledger"))) return { document: 0, adjustment: 0 };
  let document = 0;
  let adjustment = 0;

  const docTypes = ["sales", "purchase", "sales_return", "purchase_return"];
  const headerTables = [
    "sales_invoices",
    "purchase_invoices",
    "sales_returns",
    "purchase_returns",
  ];
  const existingHeaders = [];
  for (const t of headerTables) {
    if (await tableExists(t)) existingHeaders.push(t);
  }
  if (existingHeaders.length) {
    const union = existingHeaders
      .map((t) => `SELECT ${quoteIdent("id")} AS id FROM ${quoteIdent(t)}`)
      .join(" UNION ");
    let sql = `DELETE FROM ${quoteIdent("stock_ledger")}
      WHERE ${quoteIdent("transaction_type")} IN (${docTypes.map(() => "?").join(",")})
        AND ${quoteIdent("reference_id")} NOT IN (${union})`;
    const params = [...docTypes];
    if (businessId && tableHasColumn("stock_ledger", "business_id")) {
      sql += ` AND (${quoteIdent("business_id")} IS NULL OR ${quoteIdent("business_id")} = '' OR ${quoteIdent("business_id")} = ?)`;
      params.push(businessId);
    }
    document = Number((await dbRun(sql, params))?.changes ?? 0);
  }

  if (await tableExists("items")) {
    let sql = `DELETE FROM ${quoteIdent("stock_ledger")}
      WHERE ${quoteIdent("transaction_type")} = 'adjustment'
        AND ${quoteIdent("reference_id")} NOT IN (SELECT ${quoteIdent("id")} FROM ${quoteIdent("items")})`;
    const params = [];
    if (businessId && tableHasColumn("stock_ledger", "business_id")) {
      sql += ` AND (${quoteIdent("business_id")} IS NULL OR ${quoteIdent("business_id")} = '' OR ${quoteIdent("business_id")} = ?)`;
      params.push(businessId);
    }
    adjustment = Number((await dbRun(sql, params))?.changes ?? 0);
  }

  return { document, adjustment };
}

async function listDocumentIdsForBusiness(headerTable, businessId) {
  if (!(await tableExists(headerTable))) return [];
  let sql = `SELECT ${quoteIdent("id")} AS id FROM ${quoteIdent(headerTable)} WHERE 1=1`;
  const params = [];
  if (businessId && tableHasColumn(headerTable, "business_id")) {
    sql += ` AND (${quoteIdent("business_id")} IS NULL OR ${quoteIdent("business_id")} = '' OR ${quoteIdent("business_id")} = ?)`;
    params.push(businessId);
  }
  const rows = await dbAll(sql, params);
  return rows.map((r) => r.id).filter(Boolean);
}

/** Re-align line items + ledger for each cloud-backed document (fixes stacked duplicate lines). */
async function reconcileAllDocumentChildrenFromCloud(businessId) {
  const counts = {
    sales_invoices: 0,
    purchase_invoices: 0,
    sales_returns: 0,
    purchase_returns: 0,
    skippedLocalOnly: 0,
    pullErrors: 0,
  };
  if (!adminSupabase) return counts;
  await pingSupabase();
  if (!supabaseReachable) return counts;

  for (const headerTable of Object.keys(DOCUMENT_CHILD_TABLES)) {
    const ids = await listDocumentIdsForBusiness(headerTable, businessId);
    for (const documentId of ids) {
      const cloudHeader = await pullCloudRowsByEq(headerTable, "id", documentId);
      if (cloudHeader === null) {
        counts.pullErrors += 1;
        continue;
      }
      if (!cloudHeader.length) {
        counts.skippedLocalOnly += 1;
        continue;
      }
      await hydrateDocumentChildrenFromCloud(headerTable, documentId);
      counts[headerTable] += 1;
    }
  }
  return counts;
}

/**
 * One-shot hygiene for messy SQLite: orphans, duplicate headers, OFF placeholders,
 * and (when online) replace document lines/stock from cloud.
 */
async function runThoroughLocalDataRepair(options = {}) {
  const businessId =
    options.businessId ||
    (await resolveBridgePullBusinessId(null)) ||
    (await getActiveBusinessId());
  const reconcileFromCloud = options.reconcileFromCloud !== false;

  const removed = {
    sales_items_orphan: 0,
    purchase_items_orphan: 0,
    sales_return_items_orphan: 0,
    purchase_return_items_orphan: 0,
    payment_allocations_orphan: 0,
    stock_ledger_document_orphan: 0,
    stock_ledger_adjustment_orphan: 0,
  };

  await runLocalDocumentRepairs(businessId);

  removed.sales_items_orphan = await deleteOrphanRowsNotInParent(
    "sales_items",
    "invoice_id",
    "sales_invoices",
    businessId
  );
  removed.purchase_items_orphan = await deleteOrphanRowsNotInParent(
    "purchase_items",
    "invoice_id",
    "purchase_invoices",
    businessId
  );
  removed.sales_return_items_orphan = await deleteOrphanRowsNotInParent(
    "sales_return_items",
    "return_id",
    "sales_returns",
    businessId
  );
  removed.purchase_return_items_orphan = await deleteOrphanRowsNotInParent(
    "purchase_return_items",
    "return_id",
    "purchase_returns",
    businessId
  );

  const alloc = await deleteOrphanPaymentAllocations(businessId);
  removed.payment_allocations_orphan = alloc.sales + alloc.purchase;

  const ledger = await deleteOrphanStockLedgerRows(businessId);
  removed.stock_ledger_document_orphan = ledger.document;
  removed.stock_ledger_adjustment_orphan = ledger.adjustment;

  let reconciled = null;
  if (reconcileFromCloud) {
    reconciled = await reconcileAllDocumentChildrenFromCloud(businessId);
  }

  await pingSupabase();
  return {
    ok: true,
    businessId: businessId || null,
    supabaseReachable,
    removed,
    reconciled,
    note: reconcileFromCloud && !supabaseReachable
      ? "Cloud offline — orphan rows removed; document lines were NOT replaced from cloud."
      : null,
  };
}

async function hydrateAfterRpc(fn, data, body) {
  const id =
    (data && typeof data === "object" && data.id) ||
    (typeof data === "string" ? data : null) ||
    body?.p_local_id ||
    body?.p_invoice_id ||
    body?.p_return_id ||
    body?.p_id ||
    null;
  if (!id) return;

  const pullHeader = async (table) => {
    const rows = await pullCloudRowsByEq(table, "id", id);
    if (!rows?.length) return;
    for (const row of rows) {
      await upsertLocalRow(table, row, { synced: true });
    }
    await loadTableIntoRam(table);
  };

  if (fn.startsWith("void_") && VOID_RPC_HEADER_TABLE[fn]) {
    await pullHeader(VOID_RPC_HEADER_TABLE[fn]);
    return;
  }
  if (fn.startsWith("delete_")) {
    return;
  }

  if (fn === "save_sales_invoice" || fn === "edit_sales_invoice") {
    await pullHeader("sales_invoices");
    await hydrateDocumentChildrenFromCloud("sales_invoices", id);
  } else if (fn === "save_purchase_invoice" || fn === "edit_purchase_invoice") {
    await pullHeader("purchase_invoices");
    await hydrateDocumentChildrenFromCloud("purchase_invoices", id);
  } else if (fn === "save_sales_return" || fn === "edit_sales_return") {
    await pullHeader("sales_returns");
    await hydrateDocumentChildrenFromCloud("sales_returns", id);
  } else if (fn === "save_purchase_return" || fn === "edit_purchase_return") {
    await pullHeader("purchase_returns");
    await hydrateDocumentChildrenFromCloud("purchase_returns", id);
  } else if (fn.includes("sales_invoice")) {
    await pullHeader("sales_invoices");
    await hydrateDocumentChildrenFromCloud("sales_invoices", id);
  } else if (fn.includes("purchase_invoice")) {
    await pullHeader("purchase_invoices");
    await hydrateDocumentChildrenFromCloud("purchase_invoices", id);
  } else if (fn.includes("sales_return")) {
    await pullHeader("sales_returns");
    await hydrateDocumentChildrenFromCloud("sales_returns", id);
  } else if (fn.includes("purchase_return")) {
    await pullHeader("purchase_returns");
    await hydrateDocumentChildrenFromCloud("purchase_returns", id);
  } else if (fn === "save_payment" || fn === "delete_payment") {
    const pullEq = async (table, column = "id") => {
      const rows = await pullCloudRowsByEq(table, column, id);
      if (!rows?.length) return;
      for (const row of rows) {
        await upsertLocalRow(table, row, { synced: true });
      }
      await loadTableIntoRam(table);
    };
    await pullEq("payments");
    await pullEq("payment_allocations", "payment_id");
  }
}

let syncCycleInFlight = false;

async function runBridgeSyncCycle(trigger = "manual", options = {}) {
  if (bridgeBoot.phase !== "ready") {
    return { ok: false, skipped: true, reason: "boot_not_ready" };
  }
  if (syncCycleInFlight) {
    return { ok: false, skipped: true, reason: "in_flight" };
  }
  const forcePull = Boolean(options.forcePull);
  const forceRepair = Boolean(options.forceRepair);
  const lane = await getCounterLane(getMetaValue);
  if (skipScheduledSyncCycle(lane, trigger, { forcePull: forcePull || forceRepair })) {
    return { ok: true, skipped: true, reason: "counter_local_lane" };
  }
  syncCycleInFlight = true;
  const startedAt = new Date().toISOString();
  try {
    await pingSupabase();
    let pulled = false;
    if (supabaseReachable) {
      await syncRpcOutbox();
      await syncDirtyRows();
      const allowPull =
        laneAllowsTablePull(lane, { forcePull, forceRepair }) &&
        (forcePull || (await isAutoPullEnabled()));
      if (allowPull) {
        const pullId = await resolveBridgePullBusinessId(null);
        if (!bridgeBusinessScopeRequiredFromEnv() || pullId) {
          // Phase 5: Fix sync / force = full table pull; scheduled auto-pull = snapshot pull.
          if (forcePull) {
            await pullAllTablesFromSupabase(pullId);
          } else {
            await pullDocumentSnapshotsFromCloud(pullId, { full: false });
          }
          pulled = true;
        }
      }
      if (APP_ORIGIN && Date.now() - lastUiSyncAt > 5 * 60 * 1000) {
        void runUiCacheSync(`sync-${trigger}`).catch(() => undefined);
      }
    }
    // Wi‑Fi without WAN: skip outbox + dirty push (no network work until ping succeeds).
    await dbRun(
      `INSERT INTO ${quoteIdent(META_TABLE)} (key, value) VALUES (?, ?)
       ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
      ["last_sync_cycle_at", startedAt]
    );
    return {
      ok: true,
      supabaseReachable,
      trigger,
      startedAt,
      pulled,
      autoPullEnabled: await isAutoPullEnabled(),
    };
  } finally {
    syncCycleInFlight = false;
  }
}

async function syncRpcOutbox() {
  await pingSupabase();
  if (!supabaseReachable) return;

  await beginPushOutboxProgress();

  // Phase 3: document command log first (cloud RPCs are adapters).
  await syncDocumentEvents();

  await repairDocumentsAlreadySentViaOutbox();
  await refreshOutboxAccessTokens();

  const MAX_OUTBOX_ROUNDS = 40;
  for (let round = 0; round < MAX_OUTBOX_ROUNDS; round++) {
    const pending = await dbAll(
      `SELECT * FROM ${quoteIdent(RPC_OUTBOX)} WHERE status = 0 ORDER BY created_at LIMIT 25`
    );
    if (!pending.length) break;

    for (const row of pending) {
    bumpPushOutboxProgress(
      row.fn ? `Sending ${String(row.fn).replace(/_/g, " ")}…` : undefined
    );
    try {
      const body = JSON.parse(row.body);
      // Phase 2: drop stale save/edit superseded by a newer local revision.
      if (await isOutboxRowSupersededByRevision(row.fn, body)) {
        await dbRun(
          `UPDATE ${quoteIdent(RPC_OUTBOX)} SET status = 1, synced_at = ?, error = ? WHERE id = ?`,
          [
            new Date().toISOString(),
            "superseded by newer local doc_revision",
            row.id,
          ]
        );
        console.log(
          `[LocalBridge] Phase 2 skipped stale outbox ${row.fn} (${body?.p_bridge_revision})`
        );
        continue;
      }
      let token = await resolveFreshAccessToken(row.access_token);
      if (!token) {
        await dbRun(
          `UPDATE ${quoteIdent(RPC_OUTBOX)} SET error = ? WHERE id = ?`,
          ["JWT expired — sign in once while online to refresh the queue", row.id]
        );
        continue;
      }
      if (token !== row.access_token) {
        await dbRun(
          `UPDATE ${quoteIdent(RPC_OUTBOX)} SET access_token = ?, error = NULL WHERE id = ?`,
          [token, row.id]
        );
      }
      const userClient = makeSupabaseClient(SUPABASE_URL, SUPABASE_ANON_KEY, {
        global: {
          headers: { Authorization: `Bearer ${token}` },
        },
      });
      const resolved = await resolveCloudRpcFromOutbox(row.fn, body);
      const rpcBody = await prepareCloudRpcBody(resolved.fn, resolved.body);
      const { data, error } = await userClient.rpc(resolved.fn, rpcBody);
      if (error) {
        const msg = String(error.message || "");
        if (/jwt|expired|token/i.test(msg)) {
          token = await resolveFreshAccessToken(null);
          if (token) {
            const retryClient = makeSupabaseClient(SUPABASE_URL, SUPABASE_ANON_KEY, {
              global: { headers: { Authorization: `Bearer ${token}` } },
            });
            const retryResolved = await resolveCloudRpcFromOutbox(row.fn, body);
            const retryBody = await prepareCloudRpcBody(
              retryResolved.fn,
              retryResolved.body
            );
            const retry = await retryClient.rpc(retryResolved.fn, retryBody);
            if (!retry.error) {
              if (await isOutboxRowSupersededByRevision(retryResolved.fn, retryResolved.body)) {
                await dbRun(
                  `UPDATE ${quoteIdent(RPC_OUTBOX)} SET status = 1, synced_at = ?, access_token = ?, error = ? WHERE id = ?`,
                  [
                    new Date().toISOString(),
                    token,
                    "superseded after cloud write — newer local doc_revision",
                    row.id,
                  ]
                );
                supabaseReachable = true;
                continue;
              }
              await dbRun(
                `UPDATE ${quoteIdent(RPC_OUTBOX)} SET status = 1, synced_at = ?, access_token = ?, error = NULL WHERE id = ?`,
                [new Date().toISOString(), token, row.id]
              );
              await markLocalDocumentSynced(retryResolved.fn, retryResolved.body);
              await completeCloudSyncAfterRpc(
                retryResolved.fn,
                retryResolved.body,
                retry.data
              );
              supabaseReachable = true;
              continue;
            }
            if (
              await purgeLocalHardDeleteIfCloudNotFound(
                row.fn,
                body,
                retry.error.message
              )
            ) {
              await dbRun(
                `UPDATE ${quoteIdent(RPC_OUTBOX)} SET status = 1, synced_at = ?, access_token = ?, error = NULL WHERE id = ?`,
                [new Date().toISOString(), token, row.id]
              );
              supabaseReachable = true;
              continue;
            }
          }
        }
        if (await purgeLocalHardDeleteIfCloudNotFound(row.fn, body, msg)) {
          await dbRun(
            `UPDATE ${quoteIdent(RPC_OUTBOX)} SET status = 1, synced_at = ?, error = NULL WHERE id = ?`,
            [new Date().toISOString(), row.id]
          );
          supabaseReachable = true;
          continue;
        }
        await dbRun(
          `UPDATE ${quoteIdent(RPC_OUTBOX)} SET error = ? WHERE id = ?`,
          [error.message, row.id]
        );
        continue;
      }
      if (await isOutboxRowSupersededByRevision(resolved.fn, resolved.body)) {
        await dbRun(
          `UPDATE ${quoteIdent(RPC_OUTBOX)} SET status = 1, synced_at = ?, error = ? WHERE id = ?`,
          [
            new Date().toISOString(),
            "superseded after cloud write — newer local doc_revision",
            row.id,
          ]
        );
        supabaseReachable = true;
        continue;
      }
      await dbRun(
        `UPDATE ${quoteIdent(RPC_OUTBOX)} SET status = 1, synced_at = ?, error = NULL WHERE id = ?`,
        [new Date().toISOString(), row.id]
      );
      await markLocalDocumentSynced(resolved.fn, resolved.body);
      await completeCloudSyncAfterRpc(resolved.fn, resolved.body, data);
      supabaseReachable = true;
    } catch (err) {
      supabaseReachable = false;
      console.warn("[LocalBridge] RPC outbox sync error", err);
    }
    }
  }
}

async function countPendingRpcOutbox() {
  const pendingRpc = await dbGet(
    `SELECT COUNT(*) AS c FROM ${quoteIdent(RPC_OUTBOX)} WHERE status = 0`
  );
  return (
    Number(pendingRpc?.c || 0) + (await countPendingDocumentEvents())
  );
}

/**
 * Online smoothness: queue is durable; cloud RPC + hydrate run off the request path.
 * Coalesces overlapping kicks so rapid save→edit shares one drain.
 */
async function kickBackgroundDocumentSync(reason, partyBody = null) {
  const lane = await getCounterLane(getMetaValue);
  if (skipBackgroundCloudSync(lane)) {
    return;
  }
  if (partyBody && typeof partyBody === "object") {
    backgroundDocumentSyncPartyBody = partyBody;
  }
  if (backgroundDocumentSyncInFlight) {
    backgroundDocumentSyncAgain = true;
    return;
  }
  backgroundDocumentSyncInFlight = true;
  void (async () => {
    try {
      do {
        backgroundDocumentSyncAgain = false;
        const party = backgroundDocumentSyncPartyBody;
        backgroundDocumentSyncPartyBody = null;
        try {
          if (party) {
            await pushLocalPartyIdsToCloud(collectPartyIdsFromRpcBody(party));
          }
          await pingSupabase();
          if (supabaseReachable) {
            await syncRpcOutbox();
          }
        } catch (err) {
          console.warn(
            "[LocalBridge] background document sync failed",
            reason,
            err
          );
        }
      } while (backgroundDocumentSyncAgain);
    } finally {
      backgroundDocumentSyncInFlight = false;
    }
  })();
}

/** Queue RPC then drain outbox when online (void/save/edit split-brain). */
async function queueDocumentRpcAndTrySync(fn, body, accessToken) {
  await queueRpc(fn, body, accessToken);
  const lane = await getCounterLane(getMetaValue);
  if (skipBackgroundCloudSync(lane)) return;
  void kickBackgroundDocumentSync("queueDocumentRpcAndTrySync", body);
}

/** Push only: RPC outbox + dirty master rows → Supabase (no cloud pull). */
async function runBridgeSyncPush(trigger = "push", options = {}) {
  const trackProgress = options.trackProgress === true;
  if (bridgeBoot.phase !== "ready") {
    return { ok: false, skipped: true, reason: "boot_not_ready" };
  }
  if (syncCycleInFlight) {
    return { ok: false, skipped: true, reason: "in_flight" };
  }
  syncCycleInFlight = true;
  const startedAt = new Date().toISOString();
  if (trackProgress) {
    setCloudPushProgress({
      active: true,
      phase: "connect",
      percent: 8,
      label: "Connecting to cloud…",
      pendingRpc: await countPendingRpcOutbox(),
    });
  }
  try {
    await pingSupabase();
    if (!supabaseReachable) {
      if (trackProgress) {
        setCloudPushProgress({
          active: false,
          phase: "failed",
          percent: 100,
          error: "Internet or cloud unreachable",
          label: "Push failed",
        });
      }
      return { ok: false, supabaseReachable: false, trigger, startedAt };
    }
    await syncRpcOutbox();
    await syncDirtyRows();
    const policy = await getMetaValue("sync_conflict_policy");
    if (policy) {
      console.info(
        "[LocalBridge] sync-push complete",
        trigger,
        "conflict_policy=",
        policy
      );
    }
    const pendingRpc = await countPendingRpcOutbox();
    if (trackProgress) {
      setCloudPushProgress({
        active: false,
        phase: "done",
        percent: 100,
        label:
          pendingRpc > 0
            ? `Finished — ${pendingRpc} item(s) still queued`
            : "Push complete",
        pendingRpc,
        error: null,
      });
    }
    return {
      ok: true,
      supabaseReachable: true,
      trigger,
      startedAt,
      conflictPolicy: policy || "block",
      pendingRpc,
    };
  } catch (err) {
    if (trackProgress) {
      setCloudPushProgress({
        active: false,
        phase: "failed",
        percent: 100,
        error: err instanceof Error ? err.message : "Push failed",
        label: "Push failed",
      });
    }
    throw err;
  } finally {
    syncCycleInFlight = false;
  }
}

let pushToCloudJobInFlight = false;

async function pingSupabase() {
  const now = Date.now();
  if (now < offlinePingBackoffUntil) return false;
  // Reuse cached state for 15 s when online — avoids hanging on TCP timeouts every RPC call
  if (now - lastPingAt < 15_000) return supabaseReachable;
  try {
    await fetch(`${SUPABASE_URL}/rest/v1/`, {
      method: "HEAD",
      headers: {
        apikey: SUPABASE_ANON_KEY,
        Authorization: `Bearer ${SUPABASE_ANON_KEY}`,
      },
      signal: AbortSignal.timeout(2_500),
    });
    supabaseReachable = true;
    offlinePingBackoffUntil = 0;
  } catch {
    supabaseReachable = false;
    offlinePingBackoffUntil = now + 30_000;
  }
  lastPingAt = now;
  return supabaseReachable;
}

async function upsertLocalRow(tableName, row, { synced }) {
  const cols = tableColumns.get(tableName);
  if (!cols) throw new Error(`Unknown table: ${tableName}`);

  const payload = { ...row };
  payload.is_synced = synced ? 1 : 0;
  payload.local_updated_at = new Date().toISOString();

  const keys = Object.keys(payload).filter((k) => cols.has(k));
  if (keys.length === 0) throw new Error("No matching columns for save");

  const placeholders = keys.map(() => "?").join(", ");
  const updates = keys
    .filter((k) => k !== "id")
    .map((k) => `${quoteIdent(k)} = excluded.${quoteIdent(k)}`)
    .join(", ");

  const sql = `
    INSERT INTO ${quoteIdent(tableName)} (${keys.map(quoteIdent).join(", ")})
    VALUES (${placeholders})
    ON CONFLICT(${quoteIdent("id")}) DO UPDATE SET ${updates}
  `;

  const values = keys.map((k) => {
    const v = payload[k];
    if (v === null || v === undefined) return null;
    if (typeof v === "object") return JSON.stringify(v);
    if (typeof v === "boolean") return v ? 1 : 0;
    return v;
  });

  await dbRun(sql, values);
  if (row?.id && tableName !== "stock_ledger") {
    // Keep RAM in sync after SQLite write — load table if cold, then merge row.
    if (!ramCache.has(tableName)) {
      await ensureTableInRam(tableName);
    } else {
      const fresh = await dbGet(
        `SELECT * FROM ${quoteIdent(tableName)} WHERE ${quoteIdent("id")} = ?`,
        [row.id]
      );
      if (fresh) mergeRamRow(tableName, fresh);
    }
  } else if (tableName === "stock_ledger") {
    invalidateStockLedgerRam();
  }
}

/** stock_ledger is large — invalidate RAM instead of full reload after writes. */
function invalidateStockLedgerRam() {
  ramCache.delete("stock_ledger");
}

function mergeRamRow(tableName, row) {
  if (!ramCache.has(tableName) || !row?.id) return;
  const parsed = parseRowJson({ ...row });
  const cache = ramCache.get(tableName) || [];
  const idx = cache.findIndex((r) => r.id === row.id);
  if (idx >= 0) cache[idx] = parsed;
  else cache.push(parsed);
  ramCache.set(tableName, cache);
}

function removeRamRowsById(tableName, ids) {
  if (!ramCache.has(tableName) || !ids?.length) return;
  const drop = new Set(ids);
  const cache = (ramCache.get(tableName) || []).filter((r) => !drop.has(r.id));
  ramCache.set(tableName, cache);
}

async function loadTableIntoRam(tableName) {
  if (tableName === "stock_ledger") {
    invalidateStockLedgerRam();
    return 0;
  }
  const rows = await dbAll(`SELECT * FROM ${quoteIdent(tableName)}`);
  const parsed = rows.map(parseRowJson);
  ramCache.set(tableName, parsed);
  return parsed.length;
}

async function queryStockItemBalanceMap(businessId) {
  const params = [];
  let where = "";
  if (businessId) {
    where = `WHERE (${quoteIdent("business_id")} = ? OR ${quoteIdent("business_id")} IS NULL)`;
    params.push(businessId);
  }
  const rows = await dbAll(
    `SELECT ${quoteIdent("item_id")} AS item_id,
            SUM(COALESCE(${quoteIdent("qty_in")}, 0) - COALESCE(${quoteIdent("qty_out")}, 0)) AS balance
     FROM ${quoteIdent("stock_ledger")}
     ${where}
     GROUP BY ${quoteIdent("item_id")}`,
    params
  );
  const map = {};
  for (const r of rows || []) {
    if (!r?.item_id) continue;
    map[r.item_id] = Number(r.balance || 0);
  }
  return map;
}

async function queryStockLedgerRows(businessId, itemId) {
  const clauses = [];
  const params = [];
  if (businessId) {
    clauses.push(
      `(${quoteIdent("business_id")} = ? OR ${quoteIdent("business_id")} IS NULL)`
    );
    params.push(businessId);
  }
  if (itemId) {
    clauses.push(`${quoteIdent("item_id")} = ?`);
    params.push(itemId);
  }
  const where = clauses.length ? `WHERE ${clauses.join(" AND ")}` : "";
  const rows = await dbAll(
    `SELECT * FROM ${quoteIdent("stock_ledger")} ${where} ORDER BY ${quoteIdent("transaction_date")} DESC`,
    params
  );
  return (rows || []).map(parseRowJson).map(stripBridgeFields);
}

function parseRowJson(row) {
  const out = { ...row };
  for (const [k, v] of Object.entries(out)) {
    if (typeof v === "string" && (v.startsWith("{") || v.startsWith("["))) {
      try {
        out[k] = JSON.parse(v);
      } catch {
        // keep string
      }
    }
  }
  return out;
}

function stripBridgeFields(row) {
  const {
    is_synced,
    local_updated_at,
    doc_revision,
    last_acked_revision,
    ...rest
  } = row;
  return rest;
}

async function bootstrapSchemaAndData() {
  await ensureMetaTable();
  await ensureBridgeDbId();
  await ensureItemBatchRatesTable();
  await ensureRpcOutboxTable();
  await ensureDocEventsTable();
  await ensureAuthTable(dbRun);
  await pingSupabase();
  await applyBridgeBusinessScopeFromEnv();
  const bootstrapScopeId = await getActiveBusinessId();
  if (bridgeBusinessScopeRequiredFromEnv()) {
    if (bootstrapScopeId) {
      console.log(
        `[LocalBridge] Initial hydrate scoped to business ${await getMetaValue("bridge_business_code") || bootstrapScopeId}`
      );
    } else {
      console.warn(
        "[LocalBridge] BRIDGE_BUSINESS_CODE is set — skipping unscoped hydrate until cloud resolves code (stay online)"
      );
    }
  }
  console.log("[LocalBridge] Fetching Supabase OpenAPI schema…");
  const openapi = await fetchOpenApiSchema();
  const schemaTables = parseSchemaTables(openapi);

  const fallbackTables = [
    "profiles",
    "businesses",
    "company_settings",
    "parties",
    "items",
    "units",
    "unit_conversions",
    "sales_invoices",
    "sales_items",
    "purchase_invoices",
    "purchase_items",
    "payments",
    "payment_allocations",
    "expenses",
    "stock_ledger",
    "sales_returns",
    "sales_return_items",
    "purchase_returns",
    "purchase_return_items",
    "item_batch_rates",
  ];

  for (const name of fallbackTables) {
    if (!schemaTables.has(name)) {
      schemaTables.set(name, [{ name: "id", type: "TEXT" }]);
    }
  }

  managedTables = orderManagedTablesForBootstrap(
    Array.from(schemaTables.keys())
  );
  console.log(`[LocalBridge] Managing ${managedTables.length} tables`);

  for (const tableName of managedTables) {
    let cols = schemaTables.get(tableName);
    if (cols.length <= 1 && supabaseReachable) {
      try {
        const { data } = await adminSupabase.from(tableName).select("*").limit(1);
        if (data && data[0]) {
          cols = Object.keys(data[0]).map((name) => {
            const v = data[0][name];
            let type = "TEXT";
            if (typeof v === "number")
              type = Number.isInteger(v) ? "INTEGER" : "REAL";
            if (typeof v === "boolean") type = "INTEGER";
            return { name, type };
          });
        }
      } catch (err) {
        console.warn(`[LocalBridge] Skip live sample for ${tableName}: offline or error`);
      }
    }
    await createLocalTable(tableName, cols);
    if (bridgeBusinessScopeRequiredFromEnv() && !bootstrapScopeId) {
      await loadTableIntoRam(tableName);
    } else if (!bridgeBusinessScopeRequiredFromEnv() && !bootstrapScopeId) {
      await hydrateTable(tableName, null);
      await loadTableIntoRam(tableName);
    } else {
      await hydrateTable(tableName, bootstrapScopeId);
      await loadTableIntoRam(tableName);
    }
    const n = ramCache.get(tableName)?.length ?? 0;
    console.log(`[LocalBridge] RAM cache ${tableName}: ${n} rows`);
  }

  await ensureDocRevisionColumns();
  await setMetaValue(
    "bridge_sync_schema_version",
    String(BRIDGE_SYNC_SCHEMA_VERSION)
  );

  await dbRun(
    `INSERT INTO ${quoteIdent(META_TABLE)} (key, value) VALUES (?, ?)
     ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
    ["last_boot", new Date().toISOString()]
  );
}

/**
 * Offline vault fallback: decrypt and return the locally stored session for a
 * given JWT subject (user id). Uses the same AES-256-GCM vault key as authStore.
 */
async function decryptVaultAuthRow(row, vaultKey) {
  const decipher = crypto.createDecipheriv(
    "aes-256-gcm",
    vaultKey,
    Buffer.from(row.session_iv, "base64")
  );
  decipher.setAuthTag(Buffer.from(row.session_tag, "base64"));
  const dec = Buffer.concat([
    decipher.update(Buffer.from(row.session_cipher, "base64")),
    decipher.final(),
  ]);
  const session = JSON.parse(dec.toString("utf8"));
  if (!session?.access_token) return null;
  return {
    session,
    email: row.email,
    offline_auth_key: row.offline_auth_key,
  };
}

async function getVaultSessionByEmail(email) {
  const normalized = String(email || "").trim().toLowerCase();
  if (!normalized) return null;
  try {
    const keyHex = await getMetaValue("auth_vault_key");
    if (!keyHex || !/^[0-9a-f]{64}$/i.test(keyHex)) return null;
    const vaultKey = Buffer.from(keyHex, "hex");
    const row = await dbGet(
      `SELECT * FROM ${quoteIdent("_local_auth")} WHERE ${quoteIdent("email")} = ?`,
      [normalized]
    );
    if (!row) return null;
    return decryptVaultAuthRow(row, vaultKey);
  } catch {
    return null;
  }
}

async function getVaultSessionForSub(sub) {
  try {
    const keyHex = await getMetaValue("auth_vault_key");
    if (!keyHex || !/^[0-9a-f]{64}$/i.test(keyHex)) return null;
    const vaultKey = Buffer.from(keyHex, "hex");

    const rows = await dbAll(`SELECT * FROM "_local_auth" ORDER BY updated_at DESC`);
    for (const row of rows) {
      let userJson = null;
      try { userJson = JSON.parse(row.user_json || "null"); } catch { }
      const rowSub = userJson?.id || userJson?.sub || null;
      if (sub && rowSub && rowSub !== sub) continue;

      const result = await decryptVaultAuthRow(row, vaultKey);
      if (result) return result;
    }
  } catch {
    // vault unavailable or decryption failed — fall through
  }
  return null;
}

function isStaffBridgeRequest(req) {
  return String(req?.headers?.["x-pharma-staff-origin"] || "").trim() === "1";
}

async function staffLocalVaultRelax(req) {
  if (isStaffBridgeRequest(req)) return true;
  const lane = await getCounterLane(getMetaValue);
  return isCounterLocalLane(lane);
}

async function vaultResultToAuthUser(vaultResult, payloadSub, relaxExpired) {
  let access = vaultResult.session.access_token;
  if (!isJwtNotExpired(access)) {
    const refreshed = await refreshVaultAccessToken(vaultResult);
    if (refreshed) access = refreshed;
  }
  if (
    access &&
    (isJwtNotExpired(access) || !supabaseReachable || relaxExpired)
  ) {
    return {
      ok: true,
      user: {
        id: vaultResult.session?.user?.id || payloadSub || "offline-user",
        email: vaultResult.email,
      },
      token: access,
    };
  }
  return null;
}

async function refreshVaultAccessToken(vaultResult) {
  if (!vaultResult?.session?.refresh_token || !vaultResult.offline_auth_key) {
    return null;
  }
  await pingSupabase();
  if (!supabaseReachable) return null;
  try {
    const client = makeSupabaseClient(SUPABASE_URL, SUPABASE_ANON_KEY);
    const { data, error } = await client.auth.refreshSession({
      refresh_token: vaultResult.session.refresh_token,
    });
    if (error || !data.session?.access_token) return null;
    const authDb = {
      dbRun,
      dbGet,
      dbAll,
      getMeta: getMetaValue,
      setMeta: setMetaValue,
    };
    await saveLocalAuth(authDb, {
      email: vaultResult.email,
      offline_auth_key: vaultResult.offline_auth_key,
      session: {
        access_token: data.session.access_token,
        refresh_token: data.session.refresh_token,
        expires_at: data.session.expires_at ?? null,
        user: data.session.user,
      },
    });
    return data.session.access_token;
  } catch {
    return null;
  }
}

async function timedPingSupabase(authTiming) {
  const t0 = performance.now();
  const reachable = await pingSupabase();
  if (authTiming) {
    authTiming.pingSupabaseMs =
      (authTiming.pingSupabaseMs || 0) + Math.round(performance.now() - t0);
  }
  return reachable;
}

async function verifyJwt(authHeader, relaxExpired, authTiming) {
  const token = authHeader && authHeader.startsWith("Bearer ") ? authHeader.slice(7).trim() : "";
  const payload = token ? decodeJwtPayload(token) : null;

  if (token && isJwtNotExpired(token)) {
  // Staff counter (127.0.0.1): trust local JWT — no WAN ping/getUser on each read.
  if (relaxExpired) {
    if (authTiming) authTiming.path = "jwt-staff-local";
    return {
      ok: true,
      user: { id: payload?.sub, email: payload?.email },
      token,
    };
  }
    await timedPingSupabase(authTiming);
    if (supabaseReachable) {
      const userClient = makeSupabaseClient(SUPABASE_URL, SUPABASE_ANON_KEY, {
        global: { headers: { Authorization: `Bearer ${token}` } },
      });
      const tGu = performance.now();
      const { data, error } = await userClient.auth.getUser(token);
      if (authTiming) {
        authTiming.getUserMs =
          (authTiming.getUserMs || 0) + Math.round(performance.now() - tGu);
      }
      if (!error && data?.user) {
        if (authTiming) authTiming.path = "jwt-getUser";
        return { ok: true, user: data.user, token };
      }
    }
    if (authTiming) authTiming.path = "jwt-decode-fallback";
    return {
      ok: true,
      user: { id: payload?.sub, email: payload?.email },
      token,
    };
  }

  if (relaxExpired) {
    const vaultResult = await getVaultSessionForSub(payload?.sub || null);
    if (vaultResult) {
      const fromVault = await vaultResultToAuthUser(
        vaultResult,
        payload?.sub || null,
        true
      );
      if (fromVault) return fromVault;
    }
    if (token && payload?.sub) {
      return {
        ok: true,
        user: { id: payload.sub, email: payload?.email },
        token,
      };
    }
  }

  // If not reachable or offline, fall back to the local stored vault session if available.
  await timedPingSupabase(authTiming);
  if (!supabaseReachable || !token || !isJwtNotExpired(token)) {
    const tVault = performance.now();
    const vaultResult = await getVaultSessionForSub(payload?.sub || null);
    if (authTiming) {
      authTiming.vaultMs =
        (authTiming.vaultMs || 0) + Math.round(performance.now() - tVault);
    }
    if (vaultResult) {
      const fromVault = await vaultResultToAuthUser(
        vaultResult,
        payload?.sub || null,
        relaxExpired
      );
      if (fromVault) {
        if (authTiming) authTiming.path = "vault-fallback";
        return fromVault;
      }
    }
  }

  return { ok: false, status: 401, error: "Invalid or expired JWT" };
}

async function verifyAuth(req, authTiming) {
  const tCounter = performance.now();
  if (await verifyCounterBearer(getMetaValue, req.headers.authorization)) {
    if (authTiming) {
      authTiming.counterVerifyMs = Math.round(performance.now() - tCounter);
      authTiming.path = "counter-bearer";
    }
    const token =
      req.headers.authorization && req.headers.authorization.startsWith("Bearer ")
        ? req.headers.authorization.slice(7).trim()
        : "";
    return {
      ok: true,
      user: { id: "counter-local", email: "counter@local" },
      token,
      counterSession: true,
    };
  }
  const gateEmail = await readGateEmailFromRequest(
    req,
    getMetaValue,
    setMetaValue
  );
  const relaxStaff = await staffLocalVaultRelax(req);
  if (gateEmail) {
    if (!relaxStaff) {
      await timedPingSupabase(authTiming);
    }
    const tGate = performance.now();
    const vaultResult = await getVaultSessionByEmail(gateEmail);
    if (authTiming) {
      authTiming.gateVaultMs = Math.round(performance.now() - tGate);
    }
    if (vaultResult) {
      const fromGate = await vaultResultToAuthUser(vaultResult, null, relaxStaff);
      if (fromGate) {
        if (authTiming) authTiming.path = "gate-email";
        return fromGate;
      }
    }
  }
  return verifyJwt(req.headers.authorization, relaxStaff, authTiming);
}

function authMiddleware(req, res, next) {
  const authT0 = BRIDGE_REQUEST_TIMING ? performance.now() : 0;
  const authTiming = BRIDGE_REQUEST_TIMING && req._bridgeTiming ? req._bridgeTiming.auth : null;
  verifyAuth(req, authTiming)
    .then((result) => {
      if (BRIDGE_REQUEST_TIMING && req._bridgeTiming) {
        req._bridgeTiming.authMs = Math.round(performance.now() - authT0);
      }
      if (!result.ok) {
        return res.status(result.status).json({ error: result.error });
      }
      req.user = result.user;
      req.accessToken = result.token;
      next();
    })
    .catch((err) => {
      console.error("[LocalBridge] auth error", err);
      res.status(500).json({ error: "Auth verification failed" });
    });
}

/** Push specific local party rows to cloud before invoice RPCs that validate them. */
async function pushLocalPartyIdsToCloud(partyIds) {
  const ids = Array.from(
    new Set((partyIds || []).filter((id) => typeof id === "string" && id.trim()))
  );
  if (!ids.length || !supabaseReachable) return;
  for (const id of ids) {
    const row = await dbGet(
      `SELECT * FROM ${quoteIdent("parties")} WHERE ${quoteIdent("id")} = ?`,
      [id]
    );
    if (!row) continue;
    const payload = stripBridgeFields(parseRowJson(row));
    const { error } = await adminSupabase.from("parties").upsert(payload);
    if (error) {
      console.warn(`[LocalBridge] push party ${id}:`, error.message);
      throw new Error(
        `Could not sync customer details to cloud: ${error.message}`
      );
    }
    await dbRun(
      `UPDATE ${quoteIdent("parties")} SET ${quoteIdent("is_synced")} = 1 WHERE ${quoteIdent("id")} = ?`,
      [id]
    );
  }
  await loadTableIntoRam("parties");
}

function collectPartyIdsFromRpcBody(body) {
  const ids = [];
  const bags = [body?.invoice_data, body?.return_data, body?.payment_data].filter(
    Boolean
  );
  for (const bag of bags) {
    for (const key of [
      "customer_id",
      "consignee_id",
      "counter_party_id",
      "supplier_id",
      "party_id",
    ]) {
      if (bag[key]) ids.push(bag[key]);
    }
  }
  return ids;
}

async function syncDirtyRows() {
  if (!supabaseReachable) return;
  if (cloudPushProgress.active) {
    setCloudPushProgress({
      phase: "masters",
      percent: 92,
      label: "Pushing master / stock changes…",
    });
  }
  const businessId = await getActiveBusinessId();
  let syncedTotal = 0;
  for (const tableName of managedTables) {
    if (SYSTEM_TABLES.has(tableName)) continue;
    if (SYNC_DIRTY_SKIP_TABLES.has(tableName)) continue;
    let dirty = await dbAll(
      `SELECT * FROM ${quoteIdent(tableName)} WHERE ${quoteIdent("is_synced")} = 0`
    );
    if (businessId && tableHasColumn(tableName, "business_id")) {
      // Include null business_id (older offline writes) so they still sync.
      dirty = dirty.filter(
        (r) => r.business_id == null || r.business_id === businessId
      );
    }
    if (!dirty.length) continue;

    const batch = dirty.map((r) => stripBridgeFields(parseRowJson(r)));
    for (let i = 0; i < batch.length; i += 100) {
      const chunk = batch.slice(i, i + 100);
      const { error } = await adminSupabase.from(tableName).upsert(chunk);
      if (error) {
        console.warn(
          `[LocalBridge] Sync ${tableName} failed: ${error.message}`
        );
        continue;
      }
      const ids = chunk.map((r) => r.id).filter(Boolean);
      if (ids.length) {
        const placeholders = ids.map(() => "?").join(",");
        await dbRun(
          `UPDATE ${quoteIdent(tableName)} SET ${quoteIdent("is_synced")} = 1
           WHERE ${quoteIdent("id")} IN (${placeholders})`,
          ids
        );
      }
      syncedTotal += chunk.length;
    }
    await loadTableIntoRam(tableName);
  }
  if (syncedTotal > 0) {
    console.log(`[LocalBridge] Synced ${syncedTotal} row(s) to Supabase`);
  }
}

async function purgeLocalPreviewAfterFailedCloudSave(fn, body, localData) {
  if (fn === "save_item" || fn === "update_item") return;
  const table = documentTableForSaveRpc(fn);
  const id =
    (localData && typeof localData === "object" && localData.id) ||
    body?.p_local_id ||
    body?.p_return_id ||
    body?.p_invoice_id;
  if (!table || !id) return;
  try {
    await purgeLocalDocumentHeader(table, id);
    console.log(
      `[LocalBridge] Purged local preview ${table} ${id} after cloud RPC rejected`
    );
  } catch (err) {
    console.warn("[LocalBridge] purge local preview after cloud reject", err);
  }
}

/**
 * Online document save/edit/void: apply locally, return immediately, push cloud
 * in the background (same durable event log as offline). UI stays smooth;
 * ConnectionStatus shows queued → clear when drain finishes.
 */
async function runDocumentLocalFirstWhenOnline(
  fn,
  body,
  req,
  userClient,
  runLocalRpc,
  res,
  isConnectivityError
) {
  void userClient;
  void isConnectivityError;

  let localData;
  try {
    localData = await applyQueuedRpcLocally(fn, body);
  } catch (localErr) {
    return res.status(400).json({
      error:
        localErr instanceof Error ? localErr.message : "Local apply failed",
    });
  }
  if (localData?._noLocalHandler) {
    return runLocalRpc();
  }

  try {
    await queueRpc(fn, body, req.accessToken);
  } catch (queueErr) {
    console.warn("[LocalBridge] online local-first queue failed", queueErr);
    return res.status(500).json({
      error:
        queueErr instanceof Error
          ? queueErr.message
          : "Could not queue cloud sync",
    });
  }

  kickBackgroundDocumentSync("online-local-first", body);

  const clientData = await buildClientDocumentRpcPayload(
    fn,
    body,
    localData,
    localData
  );
  return res.json({
    data: clientData,
    queued: true,
    cloudPending: true,
  });
}

function createApp() {
  const app = express();
  app.use(
    cors({
      origin: true,
      credentials: true,
      allowedHeaders: ["Content-Type", "Authorization", "apikey"],
    })
  );
  app.use(express.json({ limit: "10mb" }));

  if (BRIDGE_REQUEST_TIMING) {
    app.use((req, res, next) => {
      const timing = {
        start: performance.now(),
        preMs: 0,
        authMs: 0,
        handlerMs: 0,
        serializeMs: 0,
        dbMs: 0,
        auth: {},
        handlerStart: null,
      };
      req._bridgeTiming = timing;
      const preEnd = performance.now();
      const origJson = res.json.bind(res);
      res.json = function bridgeTimedJson(body) {
        if (!timing.handlerStart) {
          timing.handlerStart = performance.now();
        }
        const serT0 = performance.now();
        const out = origJson(body);
        timing.serializeMs = Math.round(performance.now() - serT0);
        return out;
      };
      res.on("finish", () => {
        const end = performance.now();
        const totalMs = Math.round(end - timing.start);
        if (timing.handlerStart) {
          timing.handlerMs = Math.max(
            0,
            Math.round(
              end - timing.start - timing.authMs - timing.serializeMs
            )
          );
          timing.preMs = Math.max(
            0,
            Math.round(timing.handlerStart - timing.start - timing.authMs)
          );
        } else {
          timing.preMs = Math.max(0, Math.round(end - timing.start - timing.authMs));
        }
        const profilePaths =
          /\/api\/(profiles|company_settings|items|units|item_batch_rates|stock\/(ledger-rows|available-batches))/.test(
            req.path || ""
          );
        if (
          totalMs > BRIDGE_REQUEST_TIMING_MIN_MS ||
          (BRIDGE_REQUEST_TIMING && profilePaths)
        ) {
          console.log(
            "[bridge-timing]",
            req.method,
            req.path,
            JSON.stringify({
              totalMs,
              preMs: timing.preMs,
              authMs: timing.authMs,
              handlerMs: timing.handlerMs,
              serializeMs: timing.serializeMs,
              dbMs: timing.dbMs || 0,
              supabaseReachable,
              auth: timing.auth,
            })
          );
        }
      });
      timing.preMs = Math.round(preEnd - timing.start);
      next();
    });
  }

  app.use(async (_req, res, next) => {
    if (bridgeBoot.phase === "ready") {
      try {
        const dbId = await getBridgeDbId();
        if (dbId) res.setHeader(BRIDGE_DB_ID_HEADER, dbId);
      } catch {
        // ignore — response proceeds without header
      }
    }
    next();
  });

  app.use((req, res, next) => {
    if (bridgeBoot.phase === "ready") return next();
    const p = req.path || "";
    if (
      p === "/api/ping" ||
      p === "/api/health" ||
      p === "/api/cloud-status" ||
      p === "/api/ui-progress" ||
      p === "/api/ui-coverage" ||
      p.startsWith("/api/ui-steward/") ||
      p === "/api/readiness"
    ) {
      return next();
    }
    if (!p.startsWith("/api/")) return next();
    if (bridgeBoot.phase === "failed") {
      return res.status(503).json({
        error:
          bridgeBoot.error ||
          "Local Bridge startup failed — restart the bridge or contact support.",
        bootPhase: "failed",
      });
    }
    return res.status(503).json({
      error:
        "Local Bridge is still starting. Wait a moment and try again.",
      bootPhase: "starting",
    });
  });

  /** Public: Wi‑Fi-up / WAN-down detection for the browser (no JWT). */
  app.get("/api/cloud-status", async (_req, res) => {
    try {
      const lane = await getCounterLane(getMetaValue);
      const forcedOffline = isCounterLocalLane(lane);
      if (forcedOffline) {
        return res.json({
          supabaseReachable: false,
          counterLane: lane,
          forcedOffline: true,
          checkedAt: new Date().toISOString(),
        });
      }
      await pingSupabase();
      res.json({
        supabaseReachable,
        counterLane: lane,
        forcedOffline: false,
        checkedAt: new Date().toISOString(),
      });
    } catch {
      res.json({
        supabaseReachable: false,
        counterLane: "local",
        forcedOffline: true,
        checkedAt: new Date().toISOString(),
      });
    }
  });

  async function buildLaneSummary() {
    const lane = await getCounterLane(getMetaValue);
    const forcedOffline = isCounterLocalLane(lane);
    let cloudUp = false;
    if (!forcedOffline) {
      await pingSupabase();
      cloudUp = supabaseReachable;
    }
    return {
      lane,
      forcedOffline,
      pendingRpc: await countPendingRpcOutbox(),
      supabaseReachable: forcedOffline ? false : cloudUp,
      checkedAt: new Date().toISOString(),
    };
  }

  /** Staff UI: lane + queue (local lane skips Supabase ping on bridge). */
  app.get("/api/lane-summary", async (_req, res) => {
    try {
      res.json(await buildLaneSummary());
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Could not read lane summary",
      });
    }
  });

  app.get("/api/counter-lane", async (_req, res) => {
    try {
      const summary = await buildLaneSummary();
      res.json({
        lane: summary.lane,
        forcedOffline: summary.forcedOffline,
        pendingRpc: summary.pendingRpc,
        supabaseReachable: summary.supabaseReachable,
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Could not read counter lane",
      });
    }
  });

  // Lane toggle is localhost-only (bridge binds 127.0.0.1) — no JWT required so staff
  // can switch local/push after vault unlock without a fresh Supabase token.
  app.post("/api/counter-lane", async (req, res) => {
    try {
      const lane = await setCounterLane(setMetaValue, req.body?.lane);
      res.json({
        lane,
        forcedOffline: isCounterLocalLane(lane),
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Could not set counter lane",
      });
    }
  });

  if (BRIDGE_REQUEST_TIMING) {
    app.get("/api/bench/trivial-public", (_req, res) => {
      res.json({ ok: true, bench: "no-db-no-auth" });
    });
    app.get("/api/bench/trivial", authMiddleware, (_req, res) => {
      res.json({ ok: true, bench: "no-db-with-auth" });
    });
  }

  app.get("/api/ping", async (_req, res) => {
    let uiOk = false;
    let uiCacheSyncedAt = null;
    if (bridgeBoot.phase === "ready") {
      try {
        uiOk = getUiCacheReadiness().ready;
        uiCacheSyncedAt = await getMetaValue("ui_cache_synced_at");
      } catch {
        // _bridge_meta not created yet
      }
    }
    res.json({
      status: "online",
      bootPhase: bridgeBoot.phase,
      bootError: bridgeBoot.error,
      tables: managedTables.length,
      db: path.basename(DB_PATH),
      appOrigin: APP_ORIGIN || null,
      uiCacheOk: uiOk,
      uiCacheSyncedAt,
      syncSchemaVersion: BRIDGE_SYNC_SCHEMA_VERSION,
      localAppUrl: `http://127.0.0.1:${PORT}/login`,
    });
  });

  app.get("/api/health", (_req, res) => {
    res.json({
      ok: bridgeBoot.phase !== "failed",
      status: "online",
      port: PORT,
      bootPhase: bridgeBoot.phase,
      bootError: bridgeBoot.error,
    });
  });

  /** Public readiness for installers (no secrets). */
  app.get("/api/readiness", async (_req, res) => {
    if (bridgeBoot.phase !== "ready") {
      return res.json({
        bridge: true,
        bootPhase: bridgeBoot.phase,
        bootError: bridgeBoot.error,
        appOriginSet: Boolean(APP_ORIGIN),
        uiCacheOk: hasUsableUiCache(),
        lastPullAt: null,
        lastSyncCycleAt: null,
        uiCacheSyncedAt: null,
        bridgeBusinessCodeConfigured: getConfiguredBridgeBusinessCode() || null,
        bridgeBusinessCodeResolved: null,
        activeBusinessId: null,
        businessScopeReady: false,
      });
    }
    const lastPull = await getMetaValue("last_pull_at");
    const configuredCode = getConfiguredBridgeBusinessCode();
    const activeBusinessId = await getActiveBusinessId();
    res.json({
      bridge: true,
      bootPhase: bridgeBoot.phase,
      bootError: bridgeBoot.error,
      appOriginSet: Boolean(APP_ORIGIN),
      uiCacheOk: hasUsableUiCache(),
      lastPullAt: lastPull ?? null,
      lastSyncCycleAt: (await getMetaValue("last_sync_cycle_at")) ?? null,
      uiCacheSyncedAt: (await getMetaValue("ui_cache_synced_at")) ?? null,
      bridgeBusinessCodeConfigured: configuredCode || null,
      bridgeBusinessCodeResolved:
        (await getMetaValue("bridge_business_code")) || null,
      activeBusinessId,
      businessScopeReady: Boolean(
        activeBusinessId ||
          (!configuredCode && !bridgeBusinessScopeRequiredFromEnv())
      ),
    });
  });

  // Public (no secrets): lets the installer / a loader page show first-time download progress
  app.get("/api/ui-progress", (_req, res) => {
    const readiness = getUiCacheReadiness();
    const coverage = getOfflineCoverage();
    res.json({
      ...getSyncProgress(),
      ready: readiness.ready,
      hardcore: readiness.hardcore,
      usable: readiness.usable,
      integrityErrors: readiness.ready ? [] : readiness.errors,
      appOriginSet: Boolean(APP_ORIGIN),
      coveragePercent: coverage.totals.percentReady,
      criticalPackComplete: coverage.packs.critical?.complete ?? false,
    });
  });

  /** Route-level offline coverage (no secrets). */
  app.get("/api/ui-coverage", (_req, res) => {
    try {
      res.json({
        ok: true,
        appOrigin: APP_ORIGIN || null,
        ...getOfflineCoverage(),
        prefetchPlan: recommendPrefetchPlan(),
        packsAvailable: Object.keys(STEWARD_PACKS),
      });
    } catch (err) {
      res.status(500).json({
        ok: false,
        error: err instanceof Error ? err.message : "Coverage failed",
      });
    }
  });

  /** Preflight before client navigation — avoids white-screen offline opens. */
  app.get("/api/ui-steward/can-open", (req, res) => {
    const path =
      typeof req.query?.path === "string" ? req.query.path : "/dashboard";
    const result = canOpenOffline(path);
    res.json(result);
  });

  /**
   * Incremental UI download into ui_cache (requires APP_ORIGIN + reachable cloud).
   * Body: { path } | { pack: "critical"|"billing"|... } | { routes: [...] } | { allMissing: true }
   */
  app.post("/api/ui-prefetch", async (req, res) => {
    try {
      if (!APP_ORIGIN) {
        return res.status(400).json({
          ok: false,
          error: "APP_ORIGIN not set in bridge .env",
        });
      }
      await pingSupabase();
      if (!supabaseReachable) {
        return res.status(503).json({
          ok: false,
          error: "Cloud unreachable — connect to download UI updates",
        });
      }
      const result = await runStewardPrefetch(APP_ORIGIN, req.body || {});
      res.json(result);
    } catch (err) {
      res.status(500).json({
        ok: false,
        error: err instanceof Error ? err.message : "Prefetch failed",
      });
    }
  });

  const authDb = {
    dbRun,
    dbGet,
    dbAll,
    getMeta: getMetaValue,
    setMeta: setMetaValue,
  };

  app.post("/api/auth/cache", authMiddleware, async (req, res) => {
    try {
      const result = await saveLocalAuth(authDb, req.body || {});
      const counterSessionToken = await ensureCounterSessionToken(
        getMetaValue,
        setMetaValue
      );
      res.json({ ...result, counterSessionToken });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : "Could not save local login",
      });
    }
  });

  app.post("/api/auth/unlock", async (req, res) => {
    try {
      if (!allowUnlockAttempt(req)) {
        return res.status(429).json({
          error: "Too many unlock attempts. Wait a minute and try again.",
        });
      }
      const email = String(req.body?.email || "");
      const offline_auth_key = String(req.body?.offline_auth_key || "");
      const unlocked = await unlockLocalAuth(authDb, email, offline_auth_key);
      if (!unlocked) {
        return res.status(401).json({ error: "Invalid email or password" });
      }
      await appendGateSetCookie(
        res,
        getMetaValue,
        setMetaValue,
        unlocked.email
      );
      const counterSessionToken = await ensureCounterSessionToken(
        getMetaValue,
        setMetaValue
      );
      res.json({
        ok: true,
        email: unlocked.email,
        session: unlocked.session,
        counterSessionToken,
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Unlock failed",
      });
    }
  });

  app.delete("/api/auth/cache", authMiddleware, async (req, res) => {
    try {
      const email = req.body?.email || req.query?.email || null;
      res.json(await clearLocalAuth(authDb, email));
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Clear failed",
      });
    }
  });

  app.post("/api/auth/logout", async (_req, res) => {
    appendGateClearCookie(res);
    res.json({ ok: true });
  });

  /**
   * Localhost repair: cloud sign-in → fresh vault → refresh outbox JWTs → sync push/pull.
   * Used by Fix Cloud Sync.bat on billing PCs (not exposed beyond 127.0.0.1).
   */
  app.get("/api/auth/repair-progress", (_req, res) => {
    res.json({ ...cloudRepairProgress });
  });

  app.post("/api/auth/repair-login", async (req, res) => {
    clearCloudRepairProgress();
    try {
      setCloudRepairProgress({
        active: true,
        phase: "start",
        label: "Starting cloud repair…",
        percent: 5,
      });
      if (!allowUnlockAttempt(req)) {
        return res.status(429).json({
          error: "Too many attempts. Wait a minute and try again.",
        });
      }
      const email = String(req.body?.email || "").trim();
      const password = String(req.body?.password || "");
      if (!email || !password) {
        return res.status(400).json({ error: "email and password are required" });
      }
      setCloudRepairProgress({
        active: true,
        phase: "ping",
        label: "Checking cloud connection…",
        percent: 12,
      });
      await pingSupabase();
      if (!supabaseReachable) {
        return res.status(503).json({
          error: "Internet required — connect WAN, then run this again.",
        });
      }
      setCloudRepairProgress({
        active: true,
        phase: "signin",
        label: "Signing in securely…",
        percent: 28,
      });
      const client = makeSupabaseClient(SUPABASE_URL, SUPABASE_ANON_KEY);
      const { data, error } = await client.auth.signInWithPassword({
        email,
        password,
      });
      if (error || !data.session?.access_token) {
        return res.status(401).json({
          error: error?.message || "Invalid email or password",
        });
      }
      const normalizedEmail = email.trim().toLowerCase();
      const offline_auth_key = deriveOfflineAuthKey(email, password);
      setCloudRepairProgress({
        active: true,
        phase: "vault",
        label: "Updating this PC’s secure vault…",
        percent: 45,
      });
      await saveLocalAuth(authDb, {
        email: normalizedEmail,
        offline_auth_key,
        session: {
          access_token: data.session.access_token,
          refresh_token: data.session.refresh_token,
          expires_at: data.session.expires_at ?? null,
          user: data.session.user,
        },
      });
      await appendGateSetCookie(
        res,
        getMetaValue,
        setMetaValue,
        normalizedEmail
      );
      const freshToken = data.session.access_token;
      setCloudRepairProgress({
        active: true,
        phase: "outbox",
        label: "Refreshing queued actions…",
        percent: 58,
      });
      await dbRun(
        `UPDATE ${quoteIdent(RPC_OUTBOX)} SET access_token = ?, error = NULL WHERE status = 0`,
        [freshToken]
      );
      if (await tableExists(DOC_EVENTS)) {
        await dbRun(
          `UPDATE ${quoteIdent(DOC_EVENTS)} SET access_token = ?, error = NULL WHERE status = 0`,
          [freshToken]
        );
      }
      await refreshOutboxAccessTokens();
      await refreshDocEventAccessTokens();
      setCloudRepairProgress({
        active: true,
        phase: "sync",
        label: "Syncing with cloud (push & pull)…",
        percent: 72,
      });
      let sync = { ok: false };
      try {
        // Fix sync always pull+push — ignores Settings auto-pull toggle.
        sync = await runBridgeSyncCycle("repair-login", { forcePull: true });
      } catch (syncErr) {
        console.warn("[LocalBridge] repair-login sync:", syncErr);
      }
      setCloudRepairProgress({
        active: true,
        phase: "finalize",
        label: "Finishing…",
        percent: 96,
      });
      setCloudRepairProgress({
        active: false,
        phase: "done",
        label: "Complete",
        percent: 100,
      });
      res.json({
        ok: true,
        email: normalizedEmail,
        vaultUpdated: true,
        pendingRpc: await countPendingRpcOutbox(),
        sync,
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Repair login failed",
      });
    } finally {
      if (cloudRepairProgress.active) {
        clearCloudRepairProgress();
      }
    }
  });

  /** Push-only job progress (Push to Cloud.bat — no cloud pull). */
  app.get("/api/push-progress", async (_req, res) => {
    res.json({
      ...cloudPushProgress,
      jobInFlight: pushToCloudJobInFlight || syncCycleInFlight,
      pendingRpc: await countPendingRpcOutbox(),
    });
  });

  /**
   * Localhost push-only: sign-in → vault → refresh outbox JWTs → drain queue (no pull).
   * Independent of counter local lane; starts async push — poll GET /api/push-progress.
   */
  app.post("/api/auth/push-to-cloud", async (req, res) => {
    clearCloudPushProgress();
    try {
      if (pushToCloudJobInFlight || syncCycleInFlight) {
        return res.status(409).json({
          error: "Push or sync already running on this PC",
        });
      }
      if (!allowUnlockAttempt(req)) {
        return res.status(429).json({
          error: "Too many attempts. Wait a minute and try again.",
        });
      }
      const email = String(req.body?.email || "").trim();
      const password = String(req.body?.password || "");
      if (!email || !password) {
        return res.status(400).json({ error: "email and password are required" });
      }
      setCloudPushProgress({
        active: true,
        phase: "ping",
        label: "Checking internet…",
        percent: 5,
      });
      await pingSupabase();
      if (!supabaseReachable) {
        clearCloudPushProgress();
        return res.status(503).json({
          error: "Internet required — connect WAN, then run this again.",
        });
      }
      setCloudPushProgress({
        active: true,
        phase: "signin",
        label: "Signing in…",
        percent: 18,
      });
      const client = makeSupabaseClient(SUPABASE_URL, SUPABASE_ANON_KEY);
      const { data, error } = await client.auth.signInWithPassword({
        email,
        password,
      });
      if (error || !data.session?.access_token) {
        clearCloudPushProgress();
        return res.status(401).json({
          error: error?.message || "Invalid email or password",
        });
      }
      const normalizedEmail = email.trim().toLowerCase();
      const offline_auth_key = deriveOfflineAuthKey(email, password);
      setCloudPushProgress({
        active: true,
        phase: "vault",
        label: "Updating secure vault…",
        percent: 32,
      });
      await saveLocalAuth(authDb, {
        email: normalizedEmail,
        offline_auth_key,
        session: {
          access_token: data.session.access_token,
          refresh_token: data.session.refresh_token,
          expires_at: data.session.expires_at ?? null,
          user: data.session.user,
        },
      });
      await appendGateSetCookie(
        res,
        getMetaValue,
        setMetaValue,
        normalizedEmail
      );
      const freshToken = data.session.access_token;
      setCloudPushProgress({
        active: true,
        phase: "outbox",
        label: "Refreshing queued actions…",
        percent: 42,
      });
      await dbRun(
        `UPDATE ${quoteIdent(RPC_OUTBOX)} SET access_token = ?, error = NULL WHERE status = 0`,
        [freshToken]
      );
      if (await tableExists(DOC_EVENTS)) {
        await dbRun(
          `UPDATE ${quoteIdent(DOC_EVENTS)} SET access_token = ?, error = NULL WHERE status = 0`,
          [freshToken]
        );
      }
      await refreshOutboxAccessTokens();
      await refreshDocEventAccessTokens();
      const pendingBefore = await countPendingRpcOutbox();
      const counterSessionToken = await ensureCounterSessionToken(
        getMetaValue,
        setMetaValue
      );
      pushToCloudJobInFlight = true;
      setCloudPushProgress({
        active: true,
        phase: "queue",
        label: "Starting push…",
        percent: 48,
        pendingRpc: pendingBefore,
        total: pendingBefore,
        done: 0,
      });
      res.json({
        ok: true,
        started: true,
        pushOnly: true,
        email: normalizedEmail,
        pendingRpc: pendingBefore,
        counterSessionToken,
      });
      void (async () => {
        try {
          await runBridgeSyncPush("push-bat", { trackProgress: true });
        } catch (pushErr) {
          console.warn("[LocalBridge] push-to-cloud:", pushErr);
          if (cloudPushProgress.active) {
            setCloudPushProgress({
              active: false,
              phase: "failed",
              percent: 100,
              error:
                pushErr instanceof Error ? pushErr.message : "Push failed",
              label: "Push failed",
            });
          }
        } finally {
          pushToCloudJobInFlight = false;
        }
      })();
    } catch (err) {
      clearCloudPushProgress();
      pushToCloudJobInFlight = false;
      res.status(500).json({
        error: err instanceof Error ? err.message : "Push to cloud failed",
      });
    }
  });

  app.get("/api/auth/status", async (_req, res) => {
    try {
      const emails = await listLocalAuthEmails(authDb);
      res.json({
        savedLogins: emails.length,
        emails: emails.map((r) => r.email),
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Status failed",
      });
    }
  });

  app.post("/api/ui-sync", authMiddleware, async (_req, res) => {
    try {
      await pingSupabase();
      if (!APP_ORIGIN) {
        return res.status(400).json({
          error:
            "APP_ORIGIN missing in Local Bridge .env (your cloud ERP URL, e.g. https://….vercel.app)",
        });
      }
      if (!supabaseReachable) {
        return res
          .status(503)
          .json({ error: "Cloud unreachable — cannot refresh UI cache" });
      }
      const result = await runUiCacheSync("api");
      res.json(result);
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "UI sync failed",
      });
    }
  });

  /**
   * Localhost-only (server binds 127.0.0.1): pull latest UI from APP_ORIGIN (Vercel)
   * after GitHub deploys. Used by Open Pharma ERP (async) — no JWT.
   */
  app.post("/api/ui-refresh", async (req, res) => {
    try {
      if (!APP_ORIGIN) {
        return res.status(400).json({
          ok: false,
          error: "APP_ORIGIN not set",
        });
      }
      const staleRefresh =
        req.query?.stale === "1" ||
        req.body?.stale === true ||
        req.body?.reason === "stale";
      if (!staleRefresh) {
        await pingSupabase();
        if (!supabaseReachable) {
          return res.status(503).json({
            ok: false,
            error: "Cloud unreachable — keeping existing UI cache",
          });
        }
      } else {
        const remoteDeployId = await fetchRemoteUiDeployId();
        if (!remoteDeployId) {
          return res.status(503).json({
            ok: false,
            error: "Cloud app unreachable — cannot refresh UI cache",
          });
        }
      }
      const force =
        staleRefresh ||
        req.query?.force === "1" ||
        req.body?.force === true;
      // Avoid hammering Vercel; still allow forced refresh from Install Autostart.
      if (!force && Date.now() - lastUiSyncAt < 60_000 && lastUiSyncAt > 0) {
        return res.json({
          ok: true,
          skipped: true,
          reason: "synced_recently",
          lastUiSyncAt: new Date(lastUiSyncAt).toISOString(),
        });
      }
      // Do not block the bat file for a long crawl — start sync and return.
      void runUiCacheSync(force ? "ui-refresh-force" : "ui-refresh").catch(
        (err) =>
          console.warn(
            "[LocalBridge] ui-refresh failed",
            err instanceof Error ? err.message : err
          )
      );
      res.json({ ok: true, started: true, appOrigin: APP_ORIGIN });
    } catch (err) {
      res.status(500).json({
        ok: false,
        error: err instanceof Error ? err.message : "UI refresh failed",
      });
    }
  });

  /**
   * Install Autostart first-run: await full UI download from Vercel, then pull
   * local SQLite tables from Supabase. Blocking — progress via /api/ui-progress.
   */
  app.post("/api/setup-sync", async (_req, res) => {
    try {
      if (!APP_ORIGIN) {
        return res.status(400).json({
          ok: false,
          error:
            "APP_ORIGIN not set — add your Vercel URL to .env (e.g. https://….vercel.app)",
        });
      }
      await pingSupabase();
      if (!supabaseReachable) {
        return res.status(503).json({
          ok: false,
          error: "Cloud unreachable — connect to the internet and try again",
        });
      }

      console.log(
        "[LocalBridge] setup-sync: HARDCORE UI pull from APP_ORIGIN (all shells + chunks)…"
      );
      let ui = await runUiCacheSync("setup-sync");
      // Second pass if settings/purchase shells still missing (transient CDN/auth flakes).
      try {
        const {
          hasHardcoreUiCache,
          missingRequiredShells,
        } = require("./uiCache");
        const missing =
          typeof missingRequiredShells === "function"
            ? missingRequiredShells()
            : [];
        if (
          missing.length > 0 ||
          (typeof hasHardcoreUiCache === "function" && !hasHardcoreUiCache())
        ) {
          console.warn(
            "[LocalBridge] setup-sync: hardcore gaps — retrying full UI pull…",
            missing.join(", ") || "thin asset set"
          );
          ui = await runUiCacheSync("setup-sync-retry");
        }
      } catch (retryErr) {
        console.warn(
          "[LocalBridge] setup-sync retry check:",
          retryErr instanceof Error ? retryErr.message : retryErr
        );
      }

      let data = { pulled: false, businessId: null };
      try {
        const bid = await resolveBridgePullBusinessId(null);
        console.log(
          "[LocalBridge] setup-sync: pulling tables…",
          bid ? `business ${bid}` : "(all / no active business yet)"
        );
        await pullAllTablesFromSupabase(bid);
        data = { pulled: true, businessId: bid || null };
      } catch (pullErr) {
        console.warn(
          "[LocalBridge] setup-sync data pull:",
          pullErr instanceof Error ? pullErr.message : pullErr
        );
        data = {
          pulled: false,
          error:
            pullErr instanceof Error ? pullErr.message : "Data pull failed",
        };
      }

      await setMetaValue("initial_setup_at", new Date().toISOString());
      if (ui && ui.ok) {
        await setMetaValue("ui_cache_ok", "1");
      }

      const ok = Boolean(ui && ui.ok !== false);
      res.status(ok ? 200 : 500).json({
        ok,
        ui,
        data,
        initialSetupAt: await getMetaValue("initial_setup_at"),
      });
    } catch (err) {
      res.status(500).json({
        ok: false,
        error: err instanceof Error ? err.message : "Setup sync failed",
      });
    }
  });

  /** Quick data-only pull (after UI is ready). Localhost, no JWT. */
  app.post("/api/data-refresh", async (_req, res) => {
    try {
      await pingSupabase();
      if (!supabaseReachable) {
        return res.status(503).json({
          ok: false,
          error: "Cloud unreachable",
        });
      }
      const bid = await resolveBridgePullBusinessId(null);
      await pullAllTablesFromSupabase(bid);
      res.json({
        ok: true,
        businessId: bid || (await getActiveBusinessId()),
        lastPullAt: await getMetaValue("last_pull_at"),
      });
    } catch (err) {
      res.status(500).json({
        ok: false,
        error: err instanceof Error ? err.message : "Data refresh failed",
      });
    }
  });

  /**
   * Hygiene pass on local SQLite: orphan lines/ledger/allocations, dedupe headers,
   * OFF placeholders; when online, replace each cloud-backed document's lines + stock.
   * Body: { "confirm": "REPAIR" }. Localhost / PC bridge only.
   */
  app.post("/api/repair-local-data", async (req, res) => {
    if (req.body?.confirm !== "REPAIR") {
      return res.status(400).json({
        ok: false,
        error: 'Required body: { "confirm": "REPAIR" }',
      });
    }
    try {
      const businessId = await resolveBridgePullBusinessId(
        req.body?.businessId ?? null
      );
      const report = await runThoroughLocalDataRepair({
        businessId,
        reconcileFromCloud: req.body?.reconcileFromCloud !== false,
      });
      res.json(report);
    } catch (err) {
      res.status(500).json({
        ok: false,
        error: err instanceof Error ? err.message : "Local data repair failed",
      });
    }
  });

  /** One-time: fix purchase stock_ledger.rate from purchase_items (counter historical rows). */
  app.post("/api/repair/purchase-ledger-rates", async (req, res) => {
    if (req.body?.confirm !== "REPAIR_PURCHASE_RATES") {
      return res.status(400).json({
        ok: false,
        error: 'Required body: { "confirm": "REPAIR_PURCHASE_RATES" }',
      });
    }
    try {
      const report = await repairPurchaseLedgerRates({
        dbAll,
        quoteIdent,
        upsertLocalRow,
        invalidateStockLedgerRam,
      });
      res.json(report);
    } catch (err) {
      res.status(500).json({
        ok: false,
        error:
          err instanceof Error ? err.message : "Purchase ledger rate repair failed",
      });
    }
  });

  /** One-time: fix stock_ledger.transaction_date not in YYYY-MM-DD (batch qty edits on counter). */
  app.post("/api/repair/stock-ledger-dates", async (req, res) => {
    if (req.body?.confirm !== "REPAIR_STOCK_LEDGER_DATES") {
      return res.status(400).json({
        ok: false,
        error: 'Required body: { "confirm": "REPAIR_STOCK_LEDGER_DATES" }',
      });
    }
    try {
      const report = await repairStockLedgerTransactionDates({
        dbAll,
        quoteIdent,
        upsertLocalRow,
        invalidateStockLedgerRam,
      });
      res.json(report);
    } catch (err) {
      res.status(500).json({
        ok: false,
        error:
          err instanceof Error
            ? err.message
            : "Stock ledger date repair failed",
      });
    }
  });

  app.get("/api/ui-status", authMiddleware, async (_req, res) => {
    res.json({
      appOrigin: APP_ORIGIN || null,
      ok: (await getMetaValue("ui_cache_ok")) === "1",
      syncedAt: await getMetaValue("ui_cache_synced_at"),
      stats: await getMetaValue("ui_cache_stats"),
      cachedDeployId: await getMetaValue("ui_cache_deploy_id"),
      cachedBuildId: await getMetaValue("ui_cache_build_id"),
      localAppUrl: `http://127.0.0.1:${PORT}/login`,
    });
  });

  app.get("/api/ui-staleness", async (_req, res) => {
    try {
      const cachedDeployId = await getMetaValue("ui_cache_deploy_id");
      const cachedBuildId = await getMetaValue("ui_cache_build_id");
      const remoteDeployId = await fetchRemoteUiDeployId();
      let stale = false;
      if (remoteDeployId) {
        stale = !cachedDeployId || cachedDeployId !== remoteDeployId;
      }
      res.json({
        appOrigin: APP_ORIGIN || null,
        stale,
        cachedDeployId,
        remoteDeployId,
        cachedBuildId,
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "UI staleness check failed",
      });
    }
  });

  app.use("/api/admin", (req, res) => {
    if (!supabaseReachable || !APP_ORIGIN) {
      return res.status(503).json({
        error: "Admin APIs need internet (cloud app). Try again online.",
      });
    }
    return proxyToAppOrigin(req, res);
  });

  /**
   * Offline / PC Mode network print: browser builds the PDF locally and posts
   * raw bytes here. Bridge writes to the LAN printer (port 9100) — no Vercel.
   */
  app.post("/api/print/raw", authMiddleware, async (req, res) => {
    try {
      const pdfBase64 = String(req.body?.pdfBase64 || "");
      const host = String(req.body?.host || "").trim();
      const portRaw = Number(req.body?.port);
      const port =
        Number.isFinite(portRaw) && portRaw > 0 ? Math.round(portRaw) : 9100;
      if (!pdfBase64) {
        return res.status(400).json({ error: "pdfBase64 is required" });
      }
      if (!host) {
        return res.status(400).json({ error: "Printer host/IP is required" });
      }
      const pdf = Buffer.from(pdfBase64, "base64");
      if (!pdf.length) {
        return res.status(400).json({ error: "Empty PDF payload" });
      }

      await new Promise((resolve, reject) => {
        const socket = net.createConnection({ host, port }, () => {
          socket.write(pdf, (err) => {
            if (err) {
              socket.destroy();
              reject(err);
              return;
            }
            socket.end();
          });
        });
        socket.setTimeout(12_000);
        socket.on("timeout", () => {
          socket.destroy();
          reject(
            new Error(
              `Printer at ${host}:${port} did not respond in time. Check IP and WiFi.`
            )
          );
        });
        socket.on("error", (err) => {
          reject(
            new Error(
              `Could not reach printer at ${host}:${port}: ${err.message}`
            )
          );
        });
        socket.on("close", () => resolve());
      });

      res.json({ success: true, message: "Sent to printer" });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Print failed",
      });
    }
  });

  app.use("/api/print", (req, res) => {
    if (!supabaseReachable || !APP_ORIGIN) {
      return res.status(503).json({
        error:
          "Cloud print API needs internet. Offline print uses local PDF + /api/print/raw or PharmaPrintAgent.",
      });
    }
    return proxyToAppOrigin(req, res);
  });

  app.post("/api/rpc/:fn", authMiddleware, async (req, res) => {
    const fn = req.params.fn;
    if (!/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(fn)) {
      return res.status(400).json({ error: "Invalid RPC name" });
    }
    const body = req.body || {};

    const isConnectivityError = (message) => {
      const m = String(message || "").toLowerCase();
      return (
        m.includes("fetch") ||
        m.includes("network") ||
        m.includes("timeout") ||
        m.includes("timed out") ||
        m.includes("econnrefused") ||
        m.includes("enotfound") ||
        m.includes("econnreset") ||
        m.includes("socket") ||
        m.includes("unavailable") ||
        m.includes("failed to fetch") ||
        m.includes("load failed") ||
        m.includes("502") ||
        m.includes("503") ||
        m.includes("504")
      );
    };

    const runLocalRpc = async () => {
      // Apply first so document numbers are stamped onto body before outbox.
      const localData = await applyQueuedRpcLocally(fn, body);
      const queued = Boolean(await queueRpc(fn, body, req.accessToken));
      if (localData?._noLocalHandler) {
        return res.status(202).json({
          data: null,
          queued,
          warning: "Queued for sync -- no offline preview available",
        });
      }
      return res.json({
        data: localData,
        queued,
      });
    };

    try {
      if (STOCK_RECONCILIATION_BRIDGE_LOCAL_RPC.has(fn)) {
        return await runLocalRpc();
      }

      const lane = await getCounterLane(getMetaValue);
      if (isCounterLocalLane(lane)) {
        return await runLocalRpc();
      }
      await pingSupabase();
      if (supabaseReachable) {
        try {
          const userClient = makeSupabaseClient(SUPABASE_URL, SUPABASE_ANON_KEY, {
            global: {
              headers: { Authorization: `Bearer ${req.accessToken}` },
            },
          });
          if (DOCUMENT_LOCAL_FIRST_ONLINE_RPC.has(fn)) {
            return await runDocumentLocalFirstWhenOnline(
              fn,
              body,
              req,
              userClient,
              runLocalRpc,
              res,
              isConnectivityError
            );
          }
          // Quick-sale optional customer is saved locally first — push to cloud
          // before RPCs that validate counter_party_id / customer_id.
          if (
            fn.includes("sales") ||
            fn.includes("purchase") ||
            fn === "save_payment" ||
            fn === "save_account_payment"
          ) {
            await pushLocalPartyIdsToCloud(collectPartyIdsFromRpcBody(body));
          }
          const rpcBody = await prepareCloudRpcBody(fn, body);
          const { data, error } = await userClient.rpc(fn, rpcBody);
          if (!error) {
            try {
              await markLocalDocumentSynced(fn, body);
              await completeCloudSyncAfterRpc(fn, body, data);
            } catch (hydrateErr) {
              console.warn(
                "[LocalBridge] hydrateAfterRpc failed — recovering from cloud",
                hydrateErr
              );
              const previewBody = {
                ...body,
                p_local_id:
                  (data && typeof data === "object" && data.id) ||
                  body.p_local_id,
                custom_invoice_no:
                  (data && typeof data === "object" && data.invoice_no) ||
                  body.custom_invoice_no,
                custom_return_no:
                  (data && typeof data === "object" && data.return_no) ||
                  body.custom_return_no,
              };
              try {
                await recoverAfterCloudHydrateFailure(fn, previewBody, data);
              } catch (recoverErr) {
                console.warn(
                  "[LocalBridge] cloud recover failed — local preview fallback",
                  recoverErr
                );
                try {
                  await applyQueuedRpcLocally(fn, previewBody);
                  await reconcileAfterCloudDocumentSave(fn, previewBody, data);
                } catch (localErr) {
                  console.warn(
                    "[LocalBridge] local preview after hydrate fail",
                    localErr
                  );
                }
              }
            }
            return res.json({ data });
          }
          if (await purgeLocalHardDeleteIfCloudNotFound(fn, body, error.message)) {
            return res.json({
              data: {
                id: body.p_id,
                deleted: true,
                purgedLocalGhost: true,
              },
            });
          }
          if (!isConnectivityError(error.message)) {
            return res.status(400).json({ error: error.message });
          }
          console.warn(
            "[LocalBridge] cloud RPC connectivity error — local fallback",
            error.message
          );
          supabaseReachable = false;
          lastPingAt = 0;
        } catch (cloudErr) {
          console.warn(
            "[LocalBridge] cloud RPC threw — local fallback",
            cloudErr
          );
          supabaseReachable = false;
          lastPingAt = 0;
        }
      }

      return await runLocalRpc();
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "RPC failed",
      });
    }
  });

  app.get("/api/stock/item-balances", authMiddleware, async (req, res) => {
    try {
      const qBid = req.query.businessId;
      const businessId =
        typeof qBid === "string" && qBid.trim()
          ? qBid.trim()
          : await getActiveBusinessId();
      const map = await queryStockItemBalanceMap(businessId);
      res.json(map);
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Stock balance query failed",
      });
    }
  });

  app.get("/api/stock/available-batches", authMiddleware, async (req, res) => {
    try {
      const qBid = req.query.businessId;
      const qItem = req.query.itemId;
      const businessId =
        typeof qBid === "string" && qBid.trim()
          ? qBid.trim()
          : await getActiveBusinessId();
      const itemId =
        typeof qItem === "string" && qItem.trim() ? qItem.trim() : null;
      if (!itemId) {
        return res.status(400).json({ error: "itemId is required" });
      }
      const dbT0 = BRIDGE_REQUEST_TIMING ? performance.now() : 0;
      const rows = await queryAvailableBatchesForItem(businessId, itemId);
      if (BRIDGE_REQUEST_TIMING && req._bridgeTiming) {
        req._bridgeTiming.dbMs = Math.round(performance.now() - dbT0);
      }
      res.json(rows);
    } catch (err) {
      res.status(500).json({
        error:
          err instanceof Error ? err.message : "Available batches query failed",
      });
    }
  });

  app.get("/api/stock/ledger-rows", authMiddleware, async (req, res) => {
    try {
      const qBid = req.query.businessId;
      const qItem = req.query.itemId;
      const businessId =
        typeof qBid === "string" && qBid.trim()
          ? qBid.trim()
          : await getActiveBusinessId();
      const itemId =
        typeof qItem === "string" && qItem.trim() ? qItem.trim() : null;
      const dbT0 = BRIDGE_REQUEST_TIMING ? performance.now() : 0;
      const rows = await queryStockLedgerRows(businessId, itemId);
      if (BRIDGE_REQUEST_TIMING && req._bridgeTiming) {
        req._bridgeTiming.dbMs = Math.round(performance.now() - dbT0);
      }
      res.json(rows);
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Stock ledger query failed",
      });
    }
  });

  app.get("/api/sync-status", authMiddleware, async (_req, res) => {
    await pingSupabase();
    const meta = await dbGet(
      `SELECT value FROM ${quoteIdent(META_TABLE)} WHERE key = ?`,
      ["last_pull_at"]
    );
    const queuePreview = await listPendingDocumentQueue(5);
    res.json({
      supabaseReachable,
      activeBusinessId: await getActiveBusinessId(),
      lastPullAt: meta?.value ?? null,
      lastSyncCycleAt: await getMetaValue("last_sync_cycle_at"),
      pendingRpc: await countPendingRpcOutbox(),
      pendingDocumentEvents: await countPendingDocumentEvents(),
      queuePreview,
      syncSchemaVersion: BRIDGE_SYNC_SCHEMA_VERSION,
      uiCacheOk: (await getMetaValue("ui_cache_ok")) === "1",
      uiCacheSyncedAt: await getMetaValue("ui_cache_synced_at"),
      autoPullEnabled: await isAutoPullEnabled(),
      syncConflictPolicy: await getSyncConflictPolicy(),
      lastDocPullAt: await getMetaValue("last_doc_pull_at"),
      localAppUrl: `http://127.0.0.1:${PORT}/login`,
    });
  });

  /** Phase 4: pending document events for queue UI. */
  app.get("/api/sync-queue", authMiddleware, async (_req, res) => {
    try {
      res.json({
        pendingRpc: await countPendingRpcOutbox(),
        pendingDocumentEvents: await countPendingDocumentEvents(),
        queue: await listPendingDocumentQueue(50),
        syncSchemaVersion: BRIDGE_SYNC_SCHEMA_VERSION,
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Could not read sync queue",
      });
    }
  });

  /** Phase 4: rebuild one document projection from event log. */
  app.post("/api/doc-events/rebuild", authMiddleware, async (req, res) => {
    try {
      const documentId =
        typeof req.body?.documentId === "string"
          ? req.body.documentId.trim()
          : "";
      if (!documentId) {
        return res.status(400).json({ error: "documentId is required" });
      }
      const result = await rebuildDocumentProjectionFromEvents(documentId);
      res.json(result);
    } catch (err) {
      res.status(400).json({
        error:
          err instanceof Error
            ? err.message
            : "Could not rebuild document from events",
      });
    }
  });

  /** Staff PC Settings: scheduled pull + Phase 5 conflict policy. */
  app.get("/api/sync-settings", authMiddleware, async (_req, res) => {
    try {
      res.json({
        autoPullEnabled: await isAutoPullEnabled(),
        syncConflictPolicy: await getSyncConflictPolicy(),
        syncSchemaVersion: BRIDGE_SYNC_SCHEMA_VERSION,
        lastDocPullAt: await getMetaValue("last_doc_pull_at"),
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Could not read sync settings",
      });
    }
  });

  app.post("/api/sync-settings", authMiddleware, async (req, res) => {
    try {
      if (typeof req.body?.autoPullEnabled === "boolean") {
        await setAutoPullEnabled(req.body.autoPullEnabled);
      }
      if (req.body?.syncConflictPolicy != null) {
        await setSyncConflictPolicy(req.body.syncConflictPolicy);
      }
      if (
        typeof req.body?.autoPullEnabled !== "boolean" &&
        req.body?.syncConflictPolicy == null
      ) {
        return res.status(400).json({
          error:
            "Provide autoPullEnabled (boolean) and/or syncConflictPolicy (block|cloud_wins|local_wins)",
        });
      }
      res.json({
        ok: true,
        autoPullEnabled: await isAutoPullEnabled(),
        syncConflictPolicy: await getSyncConflictPolicy(),
        syncSchemaVersion: BRIDGE_SYNC_SCHEMA_VERSION,
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Could not save sync settings",
      });
    }
  });

  app.post("/api/sync-now", authMiddleware, async (req, res) => {
    try {
      const businessId =
        typeof req.body?.businessId === "string" ? req.body.businessId : null;
      if (businessId) await setActiveBusinessId(businessId);
      // forcePull: first-time bootstrap / explicit refresh — ignores Settings toggle.
      const forcePull = req.body?.forcePull === true;
      const forceRepair = req.body?.forceRepair === true;
      const lane = await getCounterLane(getMetaValue);
      if (!laneAllowsTablePull(lane, { forcePull, forceRepair })) {
        const result = await runBridgeSyncPush("api-push-local-lane");
        return res.json({
          ok: result.ok,
          pushOnly: true,
          counterLane: lane,
          ...result,
        });
      }
      const result = await runBridgeSyncCycle("api", { forcePull, forceRepair });
      if (result.skipped) {
        return res.status(409).json({
          error: "Sync already running on this PC",
          ...result,
        });
      }
      const meta = await dbGet(
        `SELECT value FROM ${quoteIdent(META_TABLE)} WHERE key = ?`,
        ["last_pull_at"]
      );
      res.json({
        ok: true,
        ...result,
        activeBusinessId: await getActiveBusinessId(),
        lastPullAt: meta?.value ?? null,
        pendingRpc: await countPendingRpcOutbox(),
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Sync failed",
      });
    }
  });

  /** Push queued RPCs + dirty rows to Supabase only (browser/host link — no full pull). */
  app.post("/api/sync-push", authMiddleware, async (req, res) => {
    try {
      const businessId =
        typeof req.body?.businessId === "string" ? req.body.businessId : null;
      if (businessId) await setActiveBusinessId(businessId);
      const result = await runBridgeSyncPush("api-push");
      if (result.skipped) {
        return res.status(409).json({
          error: "Sync already running on this PC",
          ...result,
        });
      }
      res.json({
        ok: result.ok,
        ...result,
        activeBusinessId: await getActiveBusinessId(),
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Push failed",
      });
    }
  });

  app.post("/api/pull", authMiddleware, async (req, res) => {
    const table = typeof req.body?.table === "string" ? req.body.table : null;
    const businessId =
      typeof req.body?.businessId === "string" ? req.body.businessId : null;
    try {
      await pingSupabase();
      if (!supabaseReachable) {
        return res.status(503).json({ error: "Supabase unreachable" });
      }
      if (businessId) await setActiveBusinessId(businessId);
      if (table) {
        if (!isLocalManagedTable(table) && !(await tableExists(table))) {
          return res.status(404).json({ error: `Unknown table: ${table}` });
        }
        await rehydrateTableFromSupabase(table, { businessId });
        await refreshTableRam(table);
        void runUiCacheSync("after-table-pull").catch(() => undefined);
        return res.json({ ok: true, tables: 1, businessId });
      }
      await pullAllTablesFromSupabase(businessId);
      void runUiCacheSync("after-pull").catch(() => undefined);
      res.json({
        ok: true,
        tables: managedTables.length,
        businessId: businessId ?? (await getActiveBusinessId()),
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Pull failed",
      });
    }
  });

  app.get("/api/:table", authMiddleware, async (req, res) => {
    const table = req.params.table;
    if (table === "stock_ledger") {
      return res.status(400).json({
        error:
          "Use GET /api/stock/item-balances or /api/stock/ledger-rows?itemId=… instead of full stock_ledger",
      });
    }
    if (!isLocalManagedTable(table) && !(await tableExists(table))) {
      return res.status(404).json({ error: `Unknown table: ${table}` });
    }
    try {
      const dbT0 = BRIDGE_REQUEST_TIMING ? performance.now() : 0;
      await ensureTableInRam(table);
      let rows = ramCache.get(table) || [];
      const businessId = await getActiveBusinessId();
      if (businessId && tableHasColumn(table, "business_id")) {
        // Include null business_id: older offline writes omitted it on child rows.
        rows = rows.filter(
          (r) => r.business_id == null || r.business_id === businessId
        );
      }
      if (BRIDGE_REQUEST_TIMING && req._bridgeTiming) {
        req._bridgeTiming.dbMs = Math.round(performance.now() - dbT0);
      }
      res.json(rows.map(stripBridgeFields));
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : "Read failed",
      });
    }
  });

  app.post("/api/:table/save", authMiddleware, async (req, res) => {
    const table = req.params.table;
    if (!isLocalManagedTable(table) && !(await tableExists(table))) {
      return res.status(404).json({ error: `Unknown table: ${table}` });
    }
    const body = req.body;
    if (!body || typeof body !== "object") {
      return res.status(400).json({ error: "Expected JSON body" });
    }
    const rows = Array.isArray(body) ? body : [body];
    try {
      for (const row of rows) {
        if (!row.id) {
          return res.status(400).json({ error: "Each row requires an id" });
        }
        const mirrorFromCloud = SYNC_DIRTY_SKIP_TABLES.has(table);
        await upsertLocalRow(table, row, { synced: mirrorFromCloud });
      }
      if (table === "stock_ledger") {
        await refreshTableRam(table);
      } else {
        await loadTableIntoRam(table);
      }
      res.json({ ok: true, saved: rows.length });
    } catch (err) {
      console.error("[LocalBridge] save error", err);
      res.status(500).json({
        error: err instanceof Error ? err.message : "Save failed",
      });
    }
  });

  app.post("/api/:table/delete", authMiddleware, async (req, res) => {
    const table = req.params.table;
    if (!isLocalManagedTable(table) && !(await tableExists(table))) {
      return res.status(404).json({ error: `Unknown table: ${table}` });
    }
    const ids = Array.isArray(req.body?.ids) ? req.body.ids : [];
    if (!ids.length) {
      return res.status(400).json({ error: "Expected { ids: string[] }" });
    }
    try {
      const placeholders = ids.map(() => "?").join(",");
      await dbRun(
        `DELETE FROM ${quoteIdent(table)} WHERE ${quoteIdent("id")} IN (${placeholders})`,
        ids
      );
      await dbRun(
        `INSERT INTO ${quoteIdent(META_TABLE)} (key, value) VALUES (?, ?)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
        [
          `delete:${table}:${Date.now()}`,
          JSON.stringify({ table, ids, at: new Date().toISOString() }),
        ]
      );
      await loadTableIntoRam(table);
      res.json({ ok: true, deleted: ids.length });
    } catch (err) {
      console.error("[LocalBridge] delete error", err);
      res.status(500).json({
        error: err instanceof Error ? err.message : "Delete failed",
      });
    }
  });

// Serve permanent ERP UI store (HTML/JS/CSS) — no dashboard HTML fallback.
app.use(createUiCacheMiddleware());

  return app;
}

async function runBridgeStartupTasks() {
  await bootstrapSchemaAndData();
  await ensureAutoPullDefault();
  await pingSupabase();
  await applyBridgeBusinessScopeFromEnv();
  const bootBusinessId = await getActiveBusinessId();
  if (bootBusinessId) {
    await runLocalDocumentRepairs(bootBusinessId);
    // Phase 0: boot full pull only when Settings auto-pull is ON.
    if (supabaseReachable && (await isAutoPullEnabled())) {
      await pullAllTablesFromSupabase(bootBusinessId);
    } else if (supabaseReachable) {
      console.log(
        "[LocalBridge] Boot pull skipped — auto-pull is OFF (push-only). Use Fix sync or Settings to pull."
      );
    }
  } else if (bridgeBusinessScopeRequiredFromEnv()) {
    console.warn(
      "[LocalBridge] BRIDGE_BUSINESS_CODE is set — connect internet and restart to download this pharmacy only"
    );
  }

  const uiReadiness = getUiCacheReadiness();
  if (uiReadiness.ready) {
    await setMetaValue("ui_cache_ok", "1");
    console.log(
      "[LocalBridge] Permanent UI store verified (ui_cache/) — local link works offline"
    );
  } else if (uiReadiness.usable) {
    await setMetaValue("ui_cache_ok", "0");
    console.warn(
      "[LocalBridge] UI store incomplete — run wait-for-bridge.ps1 -FullSetup while online:"
    );
    for (const line of uiReadiness.errors.slice(0, 4)) {
      console.warn(`[LocalBridge]   · ${line}`);
    }
  } else {
    console.warn(
      "[LocalBridge] UI store empty — one online sync required, then it stays forever"
    );
  }
}

async function main() {
  console.log("=================================================");
  console.log("  Pharma ERP — Local DB Bridge");
  console.log("=================================================");

  ensureUiCacheDir();
  if (!APP_ORIGIN) {
    console.warn(
      "[LocalBridge] APP_ORIGIN not set — UI will not download for offline local link. Add APP_ORIGIN=https://your-app.vercel.app to .env"
    );
  } else {
    console.log(`[LocalBridge] APP_ORIGIN=${APP_ORIGIN}`);
  }

  db = new sqlite3.Database(DB_PATH);
  await dbRun("PRAGMA journal_mode = WAL");
  await dbRun("PRAGMA synchronous = NORMAL");

  const app = createApp();
  const server = app.listen(PORT, "127.0.0.1", () => {
    console.log(`[LocalBridge] Listening on http://127.0.0.1:${PORT}`);
    console.log(
      `[LocalBridge] Local app link: http://127.0.0.1:${PORT}/login`
    );
    console.log(
      "[LocalBridge] Boot phase: starting — SQLite hydrate continues in background"
    );
  });
  server.on("error", (err) => {
    if (err && err.code === "EADDRINUSE") {
      console.error(
        `[LocalBridge] Port ${PORT} already in use — another instance is running. Exiting.`
      );
      process.exit(0);
    }
    console.error("[LocalBridge] Listen error:", err);
    process.exit(1);
  });

  void (async () => {
    try {
      await runBridgeStartupTasks();
      await ensureCounterSessionToken(getMetaValue, setMetaValue);
      const lane = await getCounterLane(getMetaValue);
      if (lane === "local") {
        console.log("[LocalBridge] Counter lane: local (RPC skips cloud-first)");
      }
      bridgeBoot.phase = "ready";
      bridgeBoot.error = null;
      console.log("[LocalBridge] Boot phase: ready");
    } catch (err) {
      bridgeBoot.phase = "failed";
      bridgeBoot.error =
        err instanceof Error ? err.message : "Bridge startup failed";
      console.error("[LocalBridge] Boot phase: failed", err);
    }
  })();

  void (async () => {
    while (bridgeBoot.phase === "starting") {
      await new Promise((resolve) => setTimeout(resolve, 400));
    }
    if (bridgeBoot.phase !== "ready") return;
    try {
      if (!APP_ORIGIN) {
        console.warn("[LocalBridge] Skipping boot UI sync — APP_ORIGIN not set");
        return;
      }
      const online = await pingSupabase();
      if (!online) {
        console.warn(
          "[LocalBridge] Skipping boot UI sync — cloud unreachable; will retry on cron"
        );
        return;
      }
      const result = await runUiCacheSync("boot");
      if (result && result.ok === false) {
        console.warn(
          "[LocalBridge] Boot UI sync failed:",
          result.error || "unknown"
        );
      }
    } catch (err) {
      console.warn(
        "[LocalBridge] Boot UI sync error:",
        err instanceof Error ? err.message : err
      );
    }
  })();

  cron.schedule("*/2 * * * *", async () => {
    try {
      await runBridgeSyncCycle("cron");
    } catch (err) {
      console.error("[LocalBridge] cron sync error", err);
    }
  });
  console.log(
    "[LocalBridge] Sync cron: every 2 minutes (push; pull only if Settings auto-pull is on)"
  );
  console.log(
    "[LocalBridge] UI cache refresh: boot / Open Pharma ERP / every ~5 min online"
  );
}

main().catch((err) => {
  console.error("[LocalBridge] Fatal:", err);
  process.exit(1);
});