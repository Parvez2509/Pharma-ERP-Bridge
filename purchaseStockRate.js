/** @param {number} taxableAmount @param {number} qty @param {number} [freeQty] */
function purchaseStockInUnitRate(taxableAmount, qty, freeQty = 0) {
  const inQty = Number(qty) + Number(freeQty || 0);
  const taxable = Number(taxableAmount);
  if (!(inQty > 0.0001) || !Number.isFinite(taxable)) return 0;
  return taxable / inQty;
}

/** Match Supabase save_purchase_invoice: taxable/(qty+free), else effective_cost. */
function resolvePurchaseLedgerStockRate(line) {
  const qty = Number(line?.qty ?? 0);
  const free = Number(line?.free_qty ?? 0);
  let ledgerRate = purchaseStockInUnitRate(line?.taxable_amount, qty, free);
  if (!(ledgerRate > 0)) {
    ledgerRate = Number(line?.effective_cost ?? 0);
  }
  if (!(ledgerRate > 0) && qty > 0) {
    const unit = Number(line?.rate ?? 0);
    const disc = Number(line?.discount_pct ?? 0);
    if (unit > 0) {
      const inQty = qty + free;
      if (inQty > 0.0001) {
        ledgerRate = (qty * unit * (1 - disc / 100)) / inQty;
      }
    }
  }
  return ledgerRate > 0 ? ledgerRate : null;
}

module.exports = { purchaseStockInUnitRate, resolvePurchaseLedgerStockRate };