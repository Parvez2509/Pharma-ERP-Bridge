# Maintainer only: rebuild bridge-audit-manifest.json from this folder (SHA256).
# Run from repo after bridge file changes, then commit the manifest.
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

. (Join-Path $PSScriptRoot "bridge-public-config.ps1")

$skip = @(
  "bridge-audit-manifest.json",
  "update-bridge-audit-manifest.ps1",
  "publish-bridge-to-public.ps1",
  "local_data.db",
  "local_data.db-shm",
  "local_data.db-wal"
)

$commit = "?"
try {
  Push-Location (Split-Path $PSScriptRoot -Parent)
  $commit = (git rev-parse --short HEAD 2>$null).Trim()
  Pop-Location
} catch {
  Pop-Location -ErrorAction SilentlyContinue
}

$repoRoot = Split-Path $PSScriptRoot -Parent
$relPaths = @()
try {
  Push-Location $repoRoot
  $relPaths = @(
    git ls-files "local-db-bridge/" 2>$null |
      ForEach-Object { $_ -replace '^local-db-bridge/', '' }
  )
  Pop-Location
} catch {
  Pop-Location -ErrorAction SilentlyContinue
}

$files = @()
if ($relPaths.Count -gt 0) {
  foreach ($rel in ($relPaths | Sort-Object)) {
    if ($skip -contains $rel) { continue }
    $full = Join-Path $PSScriptRoot $rel
    if (-not (Test-Path -LiteralPath $full)) { continue }
    $h = Get-BridgeDistributionSha256 $full
    $files += @{ path = $rel; sha256 = $h }
  }
} else {
  Get-ChildItem -File | Sort-Object Name | ForEach-Object {
    if ($skip -contains $_.Name) { return }
    $h = Get-BridgeDistributionSha256 $_.FullName
    $files += @{ path = $_.Name; sha256 = $h }
  }
}

$manifest = [ordered]@{
  repo = $BridgePublicRepo
  branch = $BridgePublicBranch
  sourceRepo = $BridgeSourceRepo
  commit = $commit
  generated = (Get-Date).ToString("yyyy-MM-dd")
  manifestUrl = "$BridgePublicRawBase/bridge-audit-manifest.json"
  rawUrlBase = $BridgePublicRawBase
  notes =
    "Audit/sync download from public bridge repo; sourceRepo is private app commit for maintainers."
  supabasePhasesRecommended = @(
    "75_stock_reconciliation_editable_p_rate_display.sql",
    "76_stock_reconciliation_purchase_ledger_rate.sql",
    "77 (repair purchase rates — one-time if needed)",
    "78_stock_reconciliation_editable_filter.sql",
    "79_import_direct_load_p_rates.sql",
    "80_stock_reconciliation_batch_summary.sql",
    "81_batch_summary_live_qty.sql",
    "83_item_batch_rates_overlay.sql"
  )
  vercelNote = "Deploy GitHub main — APP_ORIGIN in .env must match production URL."
  files = $files
}

$out = Join-Path $PSScriptRoot "bridge-audit-manifest.json"
Write-BridgeManifestFile $out $manifest
Write-Host "Wrote $out ($($files.Count) files, commit $commit)"