# One-time: fix stock_ledger.transaction_date not in YYYY-MM-DD (batch qty edits on counter).
# Requires Local DB Bridge running (default http://127.0.0.1:5000).
param([int]$Port = 5000)

$uri = "http://127.0.0.1:$Port/api/repair/stock-ledger-dates"
$body = @{ confirm = "REPAIR_STOCK_LEDGER_DATES" } | ConvertTo-Json

Write-Host "Posting to $uri ..."
Write-Host "Make sure Local DB Bridge is running first." -ForegroundColor Yellow

try {
  $res = Invoke-RestMethod -Method Post -Uri $uri -ContentType "application/json" -Body $body
  Write-Host ""
  Write-Host "Done:" -ForegroundColor Green
  $res | ConvertTo-Json -Depth 5 | Write-Host
} catch {
  Write-Host ""
  Write-Host "Repair failed:" -ForegroundColor Red
  if ($_.ErrorDetails.Message) {
    Write-Host $_.ErrorDetails.Message
  } else {
    Write-Host $_.Exception.Message
  }
  Write-Host ""
  Write-Host "Common causes: bridge not running, wrong port (try -Port 5000), or old server.js without /api/repair/stock-ledger-dates"
}