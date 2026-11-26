# push-cloud-sync.ps1 — Push queued changes to Supabase only (no cloud pull).
# Refreshes vault + outbox JWTs, then drains queue. For counter PCs with toggle local-only.
# Exit: 0 OK | 1 bridge down | 2 push failed | 3 APP_ORIGIN missing (unused) | 4 not started | 5 timeout

param(
  [int]$Port = 5000,
  [int]$TimeoutSec = 1200
)

$ErrorActionPreference = "SilentlyContinue"
Set-Location $PSScriptRoot

$envFile = Join-Path $PSScriptRoot ".env"
if (Test-Path -LiteralPath $envFile) {
  $m = Select-String -Path $envFile -Pattern '^\s*(?:LOCAL_BRIDGE_PORT|PORT)\s*=\s*(\d+)' | Select-Object -First 1
  if ($m) { $Port = [int]$m.Matches[0].Groups[1].Value }
}

$barWidth = 30
$lineWidth = 78
try { $lineWidth = [Math]::Max(40, [Console]::WindowWidth - 2) } catch { }

function Get-Json([string]$path) {
  try {
    return Invoke-RestMethod -Uri ("http://127.0.0.1:{0}{1}" -f $Port, $path) -TimeoutSec 12
  } catch {
    return $null
  }
}

function Test-BridgeUp {
  return $null -ne (Get-Json "/api/ping")
}

function Show-Bar([int]$pct, [string]$text) {
  if ($pct -lt 0) { $pct = 0 }
  if ($pct -gt 100) { $pct = 100 }
  $filled = [int][Math]::Floor($barWidth * $pct / 100)
  $bar = ("#" * $filled) + ("-" * ($barWidth - $filled))
  $line = ("  [{0}] {1,3}%  {2}" -f $bar, $pct, $text)
  if ($line.Length -gt $lineWidth) { $line = $line.Substring(0, $lineWidth) }
  [Console]::Write("`r" + $line.PadRight($lineWidth))
}

function Clear-Bar {
  [Console]::Write("`r" + (" " * $lineWidth) + "`r")
}

function Wait-PushFinish {
  param([int]$MaxSec = 1200)

  $seenActive = $false
  $start = Get-Date
  $last = 0

  while (((Get-Date) - $start).TotalSeconds -lt $MaxSec) {
    $p = Get-Json "/api/push-progress"
    if ($p) {
      if ($p.active -eq $true -or $p.jobInFlight -eq $true) {
        $seenActive = $true
      }
      if ($p.phase -eq "failed") {
        Clear-Bar
        $err = if ($p.error) { $p.error } else { "Push failed" }
        Write-Host "  FAILED: $err"
        return 2
      }
      if ($seenActive -and $p.active -eq $false -and $p.phase -eq "done") {
        $doneLabel = if ($p.label) { $p.label } else { "Push complete" }
        Show-Bar 100 $doneLabel
        Start-Sleep -Milliseconds 400
        Clear-Bar
        if ($p.pendingRpc -gt 0) {
          Write-Host ("  Note: {0} item(s) still in queue (errors or conflicts)." -f $p.pendingRpc)
        }
        return 0
      }
      $pct = [Math]::Max($last, [int]$p.percent)
      $last = $pct
      $label = if ($p.label) { $p.label } else { "Pushing to cloud…" }
      Show-Bar $pct $label
    } elseif ($seenActive) {
      Clear-Bar
      Write-Host "  Lost contact with bridge during push."
      return 2
    }
    Start-Sleep -Milliseconds 500
  }

  Clear-Bar
  Write-Host "  Timed out — check queue in the app or run again."
  return 5
}

Write-Host ""
Write-Host "Push to Cloud — sends pending changes only (no full pull)."
Write-Host "Stay online. Toggle can stay Local only in the app."
Write-Host ""

if (-not (Test-BridgeUp)) {
  Write-Host "Starting Local Bridge..."
  $vbs = Join-Path $PSScriptRoot "start-silent.vbs"
  if (-not (Test-Path -LiteralPath $vbs)) {
    Write-Host "ERROR: start-silent.vbs not found. Run Start Local Bridge.bat first."
    exit 1
  }
  Start-Process -FilePath "wscript.exe" -ArgumentList $vbs -WindowStyle Hidden
  $deadline = (Get-Date).AddSeconds(60)
  while ((Get-Date) -lt $deadline) {
    Start-Sleep -Seconds 2
    if (Test-BridgeUp) { break }
  }
  if (-not (Test-BridgeUp)) {
    Write-Host "ERROR: Bridge did not start on port $Port"
    exit 1
  }
}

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
  $result = Invoke-RestMethod -Method Post `
    -Uri "http://127.0.0.1:$Port/api/auth/push-to-cloud" `
    -Body $body `
    -ContentType "application/json; charset=utf-8" `
    -TimeoutSec 120
  if (-not $result.started) {
    Write-Host "ERROR: Push did not start."
    exit 4
  }
  Write-Host ("Vault updated for {0}. Queue before push: {1}" -f $result.email, $result.pendingRpc)
  Write-Host ""
  $code = Wait-PushFinish -MaxSec $TimeoutSec
  if ($code -eq 0) {
    Write-Host "OK — push finished."
    exit 0
  }
  exit $code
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
  Clear-Bar
  Write-Host ""
  Write-Host "FAILED: $msg"
  exit 2
}