"use strict";

const crypto = require("crypto");

const {
  normalizeDate,
  toLocalISODate,
} = require("./ledgerDateUtils");

const DEFAULT_LIMIT = 500;
const MAX_LIMIT = 1000;

const BATCH_SOURCE_LABELS = {
  purchase: "Purchase",
  opening: "Opening stock upload",
  direct_load: "Direct load (DL)",
  stock_edit: "Stock edit",
  other: "Other",
};

function lineKey(invoiceId, itemId, batchNo, expiryDate) {
  return `${invoiceId}|${itemId}|${String(batchNo ?? "")}|${normalizeDate(expiryDate)}`;
}

function qtyInRoute(row) {
  const qtyIn = Number(row.qty_in ?? 0);
  if (qtyIn <= 0.0001) return null;
  const type = row.transaction_type;
  if (type === "purchase") return "Purchase";
  if (type === "sales_return") return "Sales return";
  if (type === "adjustment" && row.reference_id === row.item_id) {
    const batch = String(row.batch_no ?? "");
    if (batch === "PANEL-ADJ") return "Stock edit";
    if (/^DL-/i.test(batch)) return "Direct upload";
    return "Opening / adjustment";
  }
  if (type === "adjustment") return "Adjustment";
  if (type) {
    return type
      .replace(/_/g, " ")
      .replace(/\b\w/g, (c) => c.toUpperCase());
  }
  return null;
}

function qtyOutRoute(row) {
  const qtyOut = Number(row.qty_out ?? 0);
  if (qtyOut <= 0.0001) return null;
  const type = row.transaction_type;
  if (type === "sales") return "Sales";
  if (type === "purchase_return") return "Purchase return";
  if (type === "adjustment" && row.reference_id === row.item_id) {
    return "Stock edit / adjustment";
  }
  if (type === "adjustment") return "Adjustment";
  if (type) {
    return type
      .replace(/_/g, " ")
      .replace(/\b\w/g, (c) => c.toUpperCase());
  }
  return null;
}

function classifyBatchSource(row) {
  const type = row.transaction_type;
  if (type === "purchase") return "purchase";
  if (type === "adjustment" && row.reference_id === row.item_id) {
    const batch = String(row.batch_no ?? "");
    if (batch === "PANEL-ADJ") return "stock_edit";
    if (/^DL-/i.test(batch)) return "direct_load";
    return "opening";
  }
  return "other";
}

function batchKey(itemId, batchNo, expiryDate) {
  return `${itemId}|${batchNo}|${normalizeDate(expiryDate)}`;
}

function referencePath(type, referenceId) {
  if (!referenceId) return null;
  switch (type) {
    case "purchase":
      return `/purchase/${referenceId}`;
    case "sales":
      return `/sales/${referenceId}`;
    case "purchase_return":
      return `/purchase/returns/${referenceId}/print`;
    case "sales_return":
      return `/sales/returns/${referenceId}/print`;
    default:
      return null;
  }
}

/**
 * @param {object} filters
 * @param {string|null} businessId
 * @param {{ dbAll: Function, quoteIdent: Function }} deps
 */
async function loadLookups(businessId, deps) {
  const { dbAll, quoteIdent } = deps;
  const items = await dbAll(
    `SELECT i.id, i.name, i.company, i.pack, u.name AS unit_name
     FROM ${quoteIdent("items")} i
     LEFT JOIN ${quoteIdent("units")} u ON u.id = i.primary_unit_id
     WHERE (? IS NULL OR i.business_id = ?)`,
    [businessId, businessId]
  );
  const itemById = new Map(items.map((r) => [r.id, r]));

  const purchaseInvoices = await dbAll(
    `SELECT id, invoice_no FROM ${quoteIdent("purchase_invoices")}
     WHERE (? IS NULL OR business_id = ?)`,
    [businessId, businessId]
  );
  const piById = new Map(
    purchaseInvoices.map((r) => [r.id, r.invoice_no])
  );

  const salesInvoices = await dbAll(
    `SELECT id, invoice_no FROM ${quoteIdent("sales_invoices")}
     WHERE (? IS NULL OR business_id = ?)`,
    [businessId, businessId]
  );
  const siById = new Map(salesInvoices.map((r) => [r.id, r.invoice_no]));

  const purchaseReturns = await dbAll(
    `SELECT id, return_no FROM ${quoteIdent("purchase_returns")}
     WHERE (? IS NULL OR business_id = ?)`,
    [businessId, businessId]
  );
  const prById = new Map(purchaseReturns.map((r) => [r.id, r.return_no]));

  const salesReturns = await dbAll(
    `SELECT id, return_no FROM ${quoteIdent("sales_returns")}
     WHERE (? IS NULL OR business_id = ?)`,
    [businessId, businessId]
  );
  const srById = new Map(salesReturns.map((r) => [r.id, r.return_no]));

  const salesItems = await dbAll(
    `SELECT invoice_id, item_id, batch_no, expiry_date, rate
     FROM ${quoteIdent("sales_items")} si
     WHERE EXISTS (
       SELECT 1 FROM ${quoteIdent("sales_invoices")} inv
       WHERE inv.id = si.invoice_id
         AND (? IS NULL OR inv.business_id = ?)
     )`,
    [businessId, businessId]
  );
  const salRateByKey = new Map();
  for (const r of salesItems) {
    salRateByKey.set(
      lineKey(r.invoice_id, r.item_id, r.batch_no, r.expiry_date),
      Number(r.rate ?? 0)
    );
  }

  return {
    itemById,
    piById,
    siById,
    prById,
    srById,
    salRateByKey,
  };
}

function buildWhere(filters, businessId) {
  const clauses = [];
  const params = [];
  if (businessId) {
    clauses.push("sl.business_id = ?");
    params.push(businessId);
  }
  const from = filters.p_from ? normalizeDate(filters.p_from) : null;
  const to = filters.p_to ? normalizeDate(filters.p_to) : null;
  if (from) {
    clauses.push("sl.transaction_date >= ?");
    params.push(from);
  }
  if (to) {
    clauses.push("sl.transaction_date <= ?");
    params.push(to);
  }
  const itemIds = filters.p_item_ids;
  if (Array.isArray(itemIds) && itemIds.length > 0) {
    clauses.push(
      `sl.item_id IN (${itemIds.map(() => "?").join(",")})`
    );
    params.push(...itemIds);
  }
  const batchNo = String(filters.p_batch_no ?? "").trim();
  if (batchNo) {
    clauses.push("lower(trim(sl.batch_no)) = lower(?)");
    params.push(batchNo);
  }
  const editableOnly =
    filters.p_editable_only === true ||
    filters.p_editable_only === "true" ||
    filters.p_editable_only === 1;
  if (editableOnly) {
    clauses.push(
      "sl.transaction_type = 'adjustment' AND sl.reference_id = sl.item_id"
    );
  }
  const where = clauses.length ? `WHERE ${clauses.join(" AND ")}` : "";
  return { where, params };
}

function mapLedgerRow(sl, lookups) {
  const item = lookups.itemById.get(sl.item_id) || {};
  const qtyIn = Number(sl.qty_in ?? 0);
  const qtyOut = Number(sl.qty_out ?? 0);
  const type = sl.transaction_type;

  let pRate = null;
  if (type === "purchase") {
    const rate = Number(sl.rate ?? 0);
    if (rate > 0) pRate = rate;
  } else if (
    type === "adjustment" &&
    sl.reference_id === sl.item_id &&
    sl.rate != null &&
    Number(sl.rate) > 0
  ) {
    pRate = Number(sl.rate);
  }

  let salesRate = null;
  if (type === "sales" && sl.reference_id) {
    const key = lineKey(
      sl.reference_id,
      sl.item_id,
      sl.batch_no,
      sl.expiry_date
    );
    const rate = lookups.salRateByKey.get(key);
    if (rate != null && rate > 0) salesRate = rate;
  }

  let referenceNo = null;
  if (type === "purchase") referenceNo = lookups.piById.get(sl.reference_id) ?? null;
  else if (type === "sales") referenceNo = lookups.siById.get(sl.reference_id) ?? null;
  else if (type === "purchase_return") referenceNo = lookups.prById.get(sl.reference_id) ?? null;
  else if (type === "sales_return") referenceNo = lookups.srById.get(sl.reference_id) ?? null;

  const movementQty =
    qtyIn > 0.0001 ? qtyIn : qtyOut > 0.0001 ? qtyOut : 0;

  return {
    ledger_id: sl.id,
    item_id: sl.item_id,
    transaction_date: normalizeDate(sl.transaction_date),
    item_name: item.name ?? "",
    company: item.company ?? null,
    unit_name: item.unit_name ?? null,
    batch_no: sl.batch_no,
    expiry_date: normalizeDate(sl.expiry_date),
    movement_qty: movementQty,
    qty_in: qtyIn > 0.0001 ? qtyIn : null,
    qty_in_route: qtyInRoute(sl),
    p_rate: pRate,
    p_rate_editable:
      type === "adjustment" && sl.reference_id === sl.item_id,
    qty_out: qtyOut > 0.0001 ? qtyOut : null,
    qty_out_route: qtyOutRoute(sl),
    sales_rate_ex_tax: salesRate,
    reference_no: referenceNo,
    reference_path: referencePath(type, sl.reference_id),
  };
}

/**
 * @param {object} filters
 * @param {string|null} businessId
 * @param {{ dbAll: Function, quoteIdent: Function }} deps
 */
async function countStockReconciliationLocal(filters, businessId, deps) {
  const { dbAll, quoteIdent } = deps;
  const { where, params } = buildWhere(filters, businessId);
  const row = await dbAll(
    `SELECT COUNT(*) AS c FROM ${quoteIdent("stock_ledger")} sl ${where}`,
    params
  );
  return Number(row[0]?.c ?? 0);
}

/**
 * @param {object} filters
 * @param {string|null} businessId
 * @param {{ dbAll: Function, quoteIdent: Function }} deps
 */
async function listStockReconciliationLocal(filters, businessId, deps) {
  const { dbAll, quoteIdent } = deps;
  const limit = Math.max(
    1,
    Math.min(MAX_LIMIT, Number(filters.p_limit ?? DEFAULT_LIMIT) || DEFAULT_LIMIT)
  );
  const offset = Math.max(0, Number(filters.p_offset ?? 0) || 0);
  const { where, params } = buildWhere(filters, businessId);
  const ledger = await dbAll(
    `SELECT sl.*
     FROM ${quoteIdent("stock_ledger")} sl
     ${where}
     ORDER BY sl.transaction_date ASC, sl.created_at ASC, sl.id ASC
     LIMIT ? OFFSET ?`,
    [...params, limit, offset]
  );
  const lookups = await loadLookups(businessId, deps);
  return ledger.map((sl) => mapLedgerRow(sl, lookups));
}

/**
 * @param {object} body
 * @param {string|null} businessId
 * @param {{ dbGet: Function, dbAll: Function, quoteIdent: Function, upsertLocalRow: Function }} deps
 */
async function updateStockReconciliationRateLocal(body, businessId, deps) {
  const { dbGet, dbAll, quoteIdent, upsertLocalRow } = deps;
  const ledgerId = body.p_ledger_id;
  const rate = Number(body.p_rate ?? 0);
  const applyBatch = Boolean(body.p_apply_to_batch);
  if (!(rate > 0)) throw new Error("P.rate must be > 0");

  const row = await dbGet(
    `SELECT * FROM ${quoteIdent("stock_ledger")} WHERE id = ?`,
    [ledgerId]
  );
  if (!row) throw new Error("Ledger row not found");
  if (businessId && row.business_id != null && row.business_id !== businessId) {
    throw new Error("Ledger row not found");
  }
  if (
    row.transaction_type !== "adjustment" ||
    row.reference_id !== row.item_id
  ) {
    throw new Error("P.rate can only be set on direct-load / adjustment rows");
  }

  const targets = applyBatch
    ? await dbAll(
        `SELECT * FROM ${quoteIdent("stock_ledger")}
         WHERE item_id = ?
           AND batch_no = ?
           AND expiry_date = ?
           AND transaction_type = 'adjustment'
           AND reference_id = item_id
           AND (? IS NULL OR business_id = ?)`,
        [
          row.item_id,
          row.batch_no,
          row.expiry_date,
          businessId,
          businessId,
        ]
      )
    : [row];

  for (const target of targets) {
    await upsertLocalRow(
      "stock_ledger",
      { ...target, rate },
      { synced: false }
    );
  }
}

/**
 * Bulk P.rate upload for direct-load batches (item + batch + expiry).
 */
async function importCommitDirectLoadPRatesLocal(body, businessId, deps) {
  const { dbAll, quoteIdent, upsertLocalRow } = deps;
  const rows = Array.isArray(body.p_rows) ? body.p_rows : [];
  const errors = [];
  let success = 0;
  let failed = 0;
  let rowNum = 0;

  const items = await dbAll(
    `SELECT id, name FROM ${quoteIdent("items")} WHERE (? IS NULL OR business_id = ?)`,
    [businessId, businessId]
  );
  const itemByName = new Map();
  for (const it of items) {
    const key = String(it.name ?? "")
      .trim()
      .toLowerCase();
    if (key) itemByName.set(key, it.id);
  }

  for (const raw of rows) {
    rowNum += 1;
    const itemName = String(raw?.item_name ?? "").trim();
    const batchNo = String(raw?.batch_no ?? "").trim();
    const expiry = normalizeDate(raw?.expiry_date);
    const rate = Number(raw?.p_rate ?? 0);
    const key =
      itemName && batchNo ? `${itemName} / ${batchNo}` : `row ${rowNum}`;

    if (!itemName) {
      failed += 1;
      errors.push({ key: `row ${rowNum}`, message: "item_name is required" });
      continue;
    }
    if (!batchNo) {
      failed += 1;
      errors.push({ key: itemName, message: "batch_no is required" });
      continue;
    }
    if (!expiry) {
      failed += 1;
      errors.push({ key, message: "expiry_date is invalid" });
      continue;
    }
    if (!(rate > 0)) {
      failed += 1;
      errors.push({ key, message: "p_rate must be > 0" });
      continue;
    }

    const itemId = itemByName.get(itemName.toLowerCase());
    if (!itemId) {
      failed += 1;
      errors.push({ key: itemName, message: "item not found" });
      continue;
    }

    const targets = await dbAll(
      `SELECT * FROM ${quoteIdent("stock_ledger")}
       WHERE item_id = ?
         AND batch_no = ?
         AND expiry_date = ?
         AND transaction_type = 'adjustment'
         AND reference_id = item_id
         AND (? IS NULL OR business_id = ?)`,
      [itemId, batchNo, expiry, businessId, businessId]
    );

    if (!targets.length) {
      failed += 1;
      errors.push({
        key,
        message: "no direct-load adjustment ledger for this batch/expiry",
      });
      continue;
    }

    for (const target of targets) {
      await upsertLocalRow(
        "stock_ledger",
        { ...target, rate },
        { synced: false }
      );
    }
    success += 1;
  }

  return { success, failed, errors };
}

function parseBatchSourcesFilter(raw) {
  if (!Array.isArray(raw) || raw.length === 0) return null;
  return raw.map((s) => String(s).trim()).filter(Boolean);
}

function parsePacksFilter(raw) {
  if (!Array.isArray(raw) || raw.length === 0) return null;
  return raw.map((s) => String(s).trim()).filter(Boolean);
}

/**
 * @param {object} filters
 * @param {string|null} businessId
 * @param {{ dbAll: Function, quoteIdent: Function }} deps
 */
function greatestIsoDate(a, b) {
  if (!a) return b;
  if (!b) return a;
  return a >= b ? a : b;
}

async function buildBatchGroups(filters, businessId, deps) {
  const { dbAll, quoteIdent } = deps;
  const to = filters.p_to ? normalizeDate(filters.p_to) : null;
  const from = filters.p_from ? normalizeDate(filters.p_from) : null;
  const today = toLocalISODate(new Date());
  const balanceTo = to ? greatestIsoDate(to, today) : null;
  const clauses = [];
  const params = [];
  if (businessId) {
    clauses.push("sl.business_id = ?");
    params.push(businessId);
  }
  if (balanceTo) {
    clauses.push("sl.transaction_date <= ?");
    params.push(balanceTo);
  }
  const batchNo = String(filters.p_batch_no ?? "").trim();
  if (batchNo) {
    clauses.push("lower(trim(sl.batch_no)) = lower(?)");
    params.push(batchNo);
  }
  const itemIds = filters.p_item_ids;
  if (Array.isArray(itemIds) && itemIds.length > 0) {
    clauses.push(
      `sl.item_id IN (${itemIds.map(() => "?").join(",")})`
    );
    params.push(...itemIds);
  }
  const where = clauses.length ? `WHERE ${clauses.join(" AND ")}` : "";
  const ledger = await dbAll(
    `SELECT sl.* FROM ${quoteIdent("stock_ledger")} sl ${where}
     ORDER BY sl.transaction_date ASC, sl.created_at ASC, sl.id ASC`,
    params
  );
  const lookups = await loadLookups(businessId, deps);
  const groups = new Map();

  for (const sl of ledger) {
    const key = batchKey(sl.item_id, sl.batch_no, sl.expiry_date);
    let g = groups.get(key);
    if (!g) {
      const item = lookups.itemById.get(sl.item_id) || {};
      g = {
        item_id: sl.item_id,
        batch_no: sl.batch_no,
        expiry_date: normalizeDate(sl.expiry_date),
        current_qty: 0,
        item_name: item.name ?? "",
        company: item.company ?? null,
        unit_name: item.unit_name ?? null,
        pack_size: item.pack ? String(item.pack).trim() || null : null,
        intro: null,
        intro_rate: null,
        last: null,
      };
      groups.set(key, g);
    }
    const qtyIn = Number(sl.qty_in ?? 0);
    const qtyOut = Number(sl.qty_out ?? 0);
    g.current_qty += qtyIn - qtyOut;
    if (qtyIn > 0.0001 && !g.intro) {
      g.intro = classifyBatchSource(sl);
      g.intro_rate = sl.rate != null ? Number(sl.rate) : null;
      g.initial_qty = qtyIn;
    }
    const txnDate = normalizeDate(sl.transaction_date);
    const inRange = !from || txnDate >= from;
    if (inRange) {
      const lastDate = g.last?.transaction_date ?? "";
      if (
        !g.last ||
        txnDate > lastDate ||
        (txnDate === lastDate &&
          String(sl.created_at ?? "") >= String(g.last.created_at ?? ""))
      ) {
        const direction =
          qtyIn > 0.0001 ? "in" : qtyOut > 0.0001 ? "out" : null;
        const movementQty =
          qtyIn > 0.0001 ? qtyIn : qtyOut > 0.0001 ? qtyOut : 0;
        g.last = {
          transaction_date: txnDate,
          movement_qty: movementQty,
          direction,
          movement_route:
            direction === "in" ? qtyInRoute(sl) : qtyOutRoute(sl),
          created_at: sl.created_at,
        };
      }
    }
  }

  for (const g of groups.values()) {
    if (!g.intro && g.initial_qty == null) {
      g.intro = "other";
      g.initial_qty = 0;
    } else if (g.initial_qty == null) {
      g.initial_qty = 0;
    }
    g.batch_source = g.intro || "other";
    g.batch_source_label =
      BATCH_SOURCE_LABELS[g.batch_source] ?? BATCH_SOURCE_LABELS.other;
    g.qty_editable =
      g.batch_source === "opening" || g.batch_source === "direct_load";
    const packKey = g.pack_size || "__none__";
    g.pack_key = packKey;
  }

  const batchSources = parseBatchSourcesFilter(filters.p_batch_sources);
  const packs = parsePacksFilter(filters.p_packs);
  const nonzeroOnly =
    filters.p_nonzero_only !== false &&
    filters.p_nonzero_only !== "false" &&
    filters.p_nonzero_only !== 0;

  let rows = [...groups.values()].filter((g) => {
    if (nonzeroOnly && Math.abs(g.current_qty) <= 0.0001) return false;
    if (batchSources && !batchSources.includes(g.batch_source)) return false;
    if (packs && !packs.includes(g.pack_key)) return false;
    return true;
  });

  rows.sort((a, b) => {
    const n = String(a.item_name).localeCompare(String(b.item_name));
    if (n !== 0) return n;
    const bb = String(a.batch_no).localeCompare(String(b.batch_no));
    if (bb !== 0) return bb;
    return String(a.expiry_date).localeCompare(String(b.expiry_date));
  });

  return rows;
}

async function countStockReconciliationBatchSummaryLocal(
  filters,
  businessId,
  deps
) {
  const rows = await buildBatchGroups(filters, businessId, deps);
  return rows.length;
}

async function listStockReconciliationBatchSummaryLocal(
  filters,
  businessId,
  deps
) {
  const rows = await buildBatchGroups(filters, businessId, deps);
  const limit = Math.max(
    1,
    Math.min(MAX_LIMIT, Number(filters.p_limit ?? DEFAULT_LIMIT) || DEFAULT_LIMIT)
  );
  const offset = Math.max(0, Number(filters.p_offset ?? 0) || 0);
  return rows.slice(offset, offset + limit).map((g) => ({
    row_key: batchKey(g.item_id, g.batch_no, g.expiry_date),
    item_id: g.item_id,
    item_name: g.item_name,
    company: g.company,
    unit_name: g.unit_name,
    pack_size: g.pack_size,
    batch_no: g.batch_no,
    expiry_date: g.expiry_date,
    batch_source: g.batch_source,
    batch_source_label: g.batch_source_label,
    initial_qty: g.initial_qty ?? 0,
    current_qty: g.current_qty,
    qty_editable: g.qty_editable,
    last_movement_date: g.last?.transaction_date ?? null,
    last_movement_qty: g.last?.movement_qty ?? null,
    last_movement_unit: g.unit_name,
    last_movement_direction: g.last?.direction ?? null,
    last_movement_route: g.last?.movement_route ?? null,
  }));
}

async function computeBatchCurrentQty(deps, businessId, itemId, batchNo, expiry) {
  const { dbAll, quoteIdent } = deps;
  const row = await dbAll(
    `SELECT coalesce(sum(coalesce(qty_in,0)-coalesce(qty_out,0)),0) AS q
     FROM ${quoteIdent("stock_ledger")}
     WHERE item_id = ?
       AND batch_no = ?
       AND expiry_date = ?
       AND (? IS NULL OR business_id = ?)`,
    [itemId, batchNo, expiry, businessId, businessId]
  );
  return Number(row[0]?.q ?? 0);
}

async function getBatchIntroSourceAndRate(
  deps,
  businessId,
  itemId,
  batchNo,
  expiry
) {
  const { dbAll, quoteIdent } = deps;
  const rows = await dbAll(
    `SELECT *
     FROM ${quoteIdent("stock_ledger")}
     WHERE item_id = ?
       AND batch_no = ?
       AND expiry_date = ?
       AND coalesce(qty_in, 0) > 0
       AND (? IS NULL OR business_id = ?)
     ORDER BY transaction_date ASC, created_at ASC, id ASC
     LIMIT 1`,
    [itemId, batchNo, expiry, businessId, businessId]
  );
  const sl = rows[0];
  if (!sl) return { source: "other", rate: null };
  return {
    source: classifyBatchSource(sl),
    rate: sl.rate != null ? Number(sl.rate) : null,
  };
}

async function adjustStockReconciliationBatchQtyLocal(body, businessId, deps) {
  const { upsertLocalRow } = deps;
  const itemId = body.p_item_id;
  const batchNo = String(body.p_batch_no ?? "").trim();
  const expiry = normalizeDate(body.p_expiry_date);
  const newQty = Number(body.p_new_qty);
  if (!itemId || !batchNo || !expiry) {
    throw new Error("item_id, batch_no, and expiry_date are required");
  }
  if (!Number.isFinite(newQty) || newQty < 0) {
    throw new Error("new_qty must be >= 0");
  }

  const { source, rate } = await getBatchIntroSourceAndRate(
    deps,
    businessId,
    itemId,
    batchNo,
    expiry
  );
  if (source !== "opening" && source !== "direct_load") {
    throw new Error("Qty can only be adjusted on opening or direct-load batches");
  }

  const current = await computeBatchCurrentQty(
    deps,
    businessId,
    itemId,
    batchNo,
    expiry
  );
  const delta = newQty - current;
  if (Math.abs(delta) <= 0.0001) return { ledger_id: null };

  const row = {
    id: crypto.randomUUID(),
    transaction_date: toLocalISODate(new Date()),
    transaction_type: "adjustment",
    reference_id: itemId,
    item_id: itemId,
    batch_no: batchNo,
    expiry_date: expiry,
    qty_in: delta > 0 ? delta : 0,
    qty_out: delta < 0 ? Math.abs(delta) : 0,
    rate: rate && rate > 0 ? rate : null,
    business_id: businessId,
  };
  await upsertLocalRow("stock_ledger", row, { synced: false });
  return { ledger_id: row.id };
}

async function adjustStockReconciliationBatchQtyBulkLocal(
  body,
  businessId,
  deps
) {
  const rows = Array.isArray(body.p_rows) ? body.p_rows : [];
  const errors = [];
  let success = 0;
  let failed = 0;
  let rowNum = 0;
  for (const raw of rows) {
    rowNum += 1;
    const key =
      String(raw?.batch_no ?? raw?.item_id ?? "") || `row ${rowNum}`;
    try {
      await adjustStockReconciliationBatchQtyLocal(
        {
          p_item_id: raw.item_id ?? raw.p_item_id,
          p_batch_no: raw.batch_no ?? raw.p_batch_no,
          p_expiry_date: raw.expiry_date ?? raw.p_expiry_date,
          p_new_qty: raw.new_qty ?? raw.p_new_qty,
        },
        businessId,
        deps
      );
      success += 1;
    } catch (err) {
      failed += 1;
      errors.push({
        key,
        message: err instanceof Error ? err.message : String(err),
      });
    }
  }
  return { success, failed, errors };
}

module.exports = {
  countStockReconciliationLocal,
  listStockReconciliationLocal,
  countStockReconciliationBatchSummaryLocal,
  listStockReconciliationBatchSummaryLocal,
  updateStockReconciliationRateLocal,
  importCommitDirectLoadPRatesLocal,
  adjustStockReconciliationBatchQtyLocal,
  adjustStockReconciliationBatchQtyBulkLocal,
  DEFAULT_LIMIT,
};