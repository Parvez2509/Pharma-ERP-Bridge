# repair-local-data.ps1 — Clean orphan / duplicate local invoice lines, stock ledger, allocations.
# Requires Local Bridge running. Stay ONLINE for full line realignment from Supabase.
# Exit: 0 OK | 1 bridge down | 2 repair failed | 3 user cancelled

param([int]$Port = 5000)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

$envFile = Join-Path $PSScriptRoot ".env"
if (Test-Path -LiteralPath $envFile) {
  $m = Select-String -Path $envFile -Pattern '^\s*(?:LOCAL_BRIDGE_PORT|PORT)\s*=\s*(\d+)' | Select-Object -First 1
  if ($m) { $Port = [int]$m.Matches[0].Groups[1].Value }
}

function Test-BridgeUp {
  try {
    $p = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/api/ping" -TimeoutSec 4
    return $null -ne $p
  } catch {
    return $false
  }
}

if (-not (Test-BridgeUp)) {
  Write-Host "Local Bridge is not running. Starting it..."
  $vbs = Join-Path $PSScriptRoot "start-silent.vbs"
  if (-not (Test-Path -LiteralPath $vbs)) {
    Write-Host "ERROR: start-silent.vbs not found in this folder."
    exit 1
  }
  Start-Process -FilePath "wscript.exe" -ArgumentList $vbs -WindowStyle Hidden
  $deadline = (Get-Date).AddSeconds(45)
  while ((Get-Date) -lt $deadline) {
    Start-Sleep -Seconds 2
    if (Test-BridgeUp) { break }
  }
  if (-not (Test-BridgeUp)) {
    Write-Host "ERROR: Bridge did not start on port $Port"
    exit 1
  }
}

Write-Host ""
Write-Host "Repair Local Data — cleans messy SQLite on this PC:"
Write-Host "  - Orphan invoice/return lines (no parent bill)"
Write-Host "  - Orphan stock ledger and payment links"
Write-Host "  - Duplicate invoice headers (same invoice no)"
Write-Host "  - Legacy OFF-* placeholder docs"
Write-Host "  - When ONLINE: realigns each cloud bill's lines + stock from Supabase"
Write-Host ""
Write-Host "Does NOT replace Fix Cloud Sync (login/vault) or Fix Local UI (screen chunks)."
Write-Host ""
Write-Host "WARNING: Unsynced local-only invoices (not on cloud yet) keep local lines;"
Write-Host "         cloud-backed bills get lines replaced from Supabase."
Write-Host ""

$answer = Read-Host "Type REPAIR to continue"
if ($answer -ne "REPAIR") {
  Write-Host "Cancelled."
  exit 3
}

$body = '{"confirm":"REPAIR"}' 

try {
  Write-Host ""
  Write-Host "Running repair (may take a few minutes)..."
  $result = Invoke-RestMethod -Method Post `
    -Uri "http://127.0.0.1:$Port/api/repair-local-data" `
    -Body $body `
    -ContentType "application/json; charset=utf-8" `
    -TimeoutSec 600

  Write-Host ""
  Write-Host "OK — business: $($result.businessId)"
  Write-Host "Cloud reachable: $($result.supabaseReachable)"
  if ($result.note) {
    Write-Host "Note: $($result.note)"
  }
  Write-Host ""
  Write-Host "Removed orphan rows:"
  $result.removed.PSObject.Properties | ForEach-Object {
    if ([int]$_.Value -gt 0) {
      Write-Host ("  {0}: {1}" -f $_.Name, $_.Value)
    }
  }
  if ($result.reconciled) {
    Write-Host ""
    Write-Host "Realigned from cloud (documents processed):"
    Write-Host ("  sales invoices: {0}" -f $result.reconciled.sales_invoices)
    Write-Host ("  purchase invoices: {0}" -f $result.reconciled.purchase_invoices)
    Write-Host ("  sales returns: {0}" -f $result.reconciled.sales_returns)
    Write-Host ("  purchase returns: {0}" -f $result.reconciled.purchase_returns)
    if ($result.reconciled.skippedLocalOnly -gt 0) {
      Write-Host ("  skipped (local-only, not on cloud): {0}" -f $result.reconciled.skippedLocalOnly)
    }
    if ($result.reconciled.pullErrors -gt 0) {
      Write-Host ("  cloud pull errors: {0}" -f $result.reconciled.pullErrors)
    }
  }
  Write-Host ""
  Write-Host "Re-open invoices in Pharma ERP and check line counts / stock."
  exit 0
} catch {
  Write-Host ""
  Write-Host "ERROR: Repair failed."
  if ($_.ErrorDetails.Message) {
    Write-Host $_.ErrorDetails.Message
  } else {
    Write-Host $_.Exception.Message
  }
  exit 2
}
