# repair-cloud-sync.ps1 - fresh cloud session into vault + outbox JWT refresh + sync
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
Write-Host "Fix Cloud Sync - signs in to Supabase, refreshes the PC vault,"
Write-Host "updates queued actions, and runs push/pull (stay online)."
Write-Host ""

$email = Read-Host "ERP email"
$sec = Read-Host "Password" -AsSecureString
$ptr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($sec)
try {
  $password = [Runtime.InteropServices.Marshal]::PtrToStringAuto($ptr)
} finally {
  [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr) | Out-Null
}

if ([string]::IsNullOrWhiteSpace($email) -or [string]::IsNullOrWhiteSpace($password)) {
  Write-Host "ERROR: Email and password are required."
  exit 1
}

$body = @{ email = $email.Trim(); password = $password } | ConvertTo-Json -Compress

try {
  Write-Host "Repairing vault and syncing (may take 1-2 minutes)..."
  $result = Invoke-RestMethod -Method Post `
    -Uri "http://127.0.0.1:$Port/api/auth/repair-login" `
    -Body $body `
    -ContentType "application/json; charset=utf-8" `
    -TimeoutSec 600
  Write-Host ""
  Write-Host "OK - vault updated for $($result.email)."
  Write-Host "Queued RPCs still pending: $($result.pendingRpc)"
  if ($result.sync.ok) {
    Write-Host "Sync cycle completed."
  } else {
    Write-Host "Sync cycle: $($result.sync | ConvertTo-Json -Compress)"
  }
  Write-Host ""
  Write-Host "You can open Pharma ERP and use Unlock as usual."
  exit 0
} catch {
  $msg = $_.Exception.Message
  if ($_.ErrorDetails.Message) {
    try {
      $j = $_.ErrorDetails.Message | ConvertFrom-Json
      if ($j.error) { $msg = $j.error }
    } catch {
      $msg = $_.ErrorDetails.Message
    }
  }
  Write-Host ""
  Write-Host "FAILED: $msg"
  exit 1
}
