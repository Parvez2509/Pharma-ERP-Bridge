"use strict";

const { resolvePurchaseLedgerStockRate } = require("./purchaseStockRate");

/**
 * One-time fix: purchase stock_ledger.rate from purchase_items (taxable / (qty+free)).
 * @param {{ dbAll: Function, quoteIdent: Function, upsertLocalRow: Function, invalidateStockLedgerRam?: Function }} deps
 */
async function repairPurchaseLedgerRates(deps) {
  const { dbAll, quoteIdent, upsertLocalRow, invalidateStockLedgerRam } = deps;
  const rows = await dbAll(
    `SELECT sl.*,
            pi.qty AS pi_qty,
            pi.free_qty AS pi_free_qty,
            pi.taxable_amount AS pi_taxable_amount,
            pi.effective_cost AS pi_effective_cost,
            pi.rate AS pi_line_rate,
            pi.discount_pct AS pi_discount_pct
     FROM ${quoteIdent("stock_ledger")} sl
     INNER JOIN ${quoteIdent("purchase_items")} pi
       ON pi.invoice_id = sl.reference_id
      AND pi.item_id = sl.item_id
      AND pi.batch_no = sl.batch_no
      AND pi.expiry_date = sl.expiry_date
     WHERE sl.transaction_type = 'purchase'`
  );

  let updated = 0;
  let skipped = 0;
  let unchanged = 0;

  for (const row of rows) {
    const next = resolvePurchaseLedgerStockRate({
      qty: row.pi_qty,
      free_qty: row.pi_free_qty,
      taxable_amount: row.pi_taxable_amount,
      effective_cost: row.pi_effective_cost,
      rate: row.pi_line_rate,
      discount_pct: row.pi_discount_pct,
    });
    if (!(next > 0)) {
      skipped += 1;
      continue;
    }
    const old = Number(row.rate ?? 0);
    if (Math.abs(old - next) < 0.0001) {
      unchanged += 1;
      continue;
    }

    const ledger = { ...row };
    for (const key of Object.keys(ledger)) {
      if (key.startsWith("pi_")) delete ledger[key];
    }
    ledger.rate = next;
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
    skipped,
  };
}

module.exports = { repairPurchaseLedgerRates };