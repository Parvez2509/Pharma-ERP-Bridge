"use strict";

const { isIsoDateString, toLocalISODate } = require("./ledgerDateUtils");

/**
 * Fix stock_ledger.transaction_date values that are not YYYY-MM-DD (e.g. "Fri Nov 2").
 * Uses created_at (local calendar) when possible, else today.
 * @param {{ dbAll: Function, quoteIdent: Function, upsertLocalRow: Function, invalidateStockLedgerRam?: Function }} deps
 */
async function repairStockLedgerTransactionDates(deps) {
  const { dbAll, quoteIdent, upsertLocalRow, invalidateStockLedgerRam } = deps;
  const rows = await dbAll(
    `SELECT * FROM ${quoteIdent("stock_ledger")}`
  );
  const today = toLocalISODate(new Date());
  let updated = 0;
  let unchanged = 0;
  const samples = [];

  for (const row of rows) {
    const td = String(row.transaction_date ?? "").trim();
    if (isIsoDateString(td)) {
      unchanged += 1;
      continue;
    }
    let next = "";
    if (row.created_at) {
      const fromCreated = toLocalISODate(new Date(row.created_at));
      if (isIsoDateString(fromCreated)) next = fromCreated;
    }
    if (!next) next = today;

    if (samples.length < 8) {
      samples.push({ id: row.id, from: td || "(empty)", to: next });
    }

    const ledger = { ...row, transaction_date: next };
    await upsertLocalRow("stock_ledger", ledger, { synced: false });
    updated += 1;
  }

  if (typeof invalidateStockLedgerRam === "function") {
    invalidateStockLedgerRam();
  }

  return {
    ok: true,
    scanned: rows.length,
    updated,
    unchanged,
    samples,
  };
}

module.exports = { repairStockLedgerTransactionDates };