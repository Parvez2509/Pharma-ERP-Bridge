# fix-local-ui.ps1 — Re-download app screens + lazy chunks into ui_cache/ (chunk load errors).
# Fixes "Loading chunk … failed" on http://127.0.0.1:5000 — NOT for Supabase data sync.
# Requires: internet, APP_ORIGIN in .env, Local Bridge running or startable.
#
# Exit: 0 OK | 1 bridge down | 2 UI sync failed | 3 APP_ORIGIN missing | 4 sync never started | 5 timeout

param(
  [int]$Port = 5000,
  [int]$TimeoutSec = 900,
  [switch]$NoBrowser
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
    return Invoke-RestMethod -Uri ("http://127.0.0.1:{0}{1}" -f $Port, $path) -TimeoutSec 8
  } catch {
    return $null
  }
}

function Test-BridgeUp {
  return $null -ne (Get-Json "/api/health")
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

function Wait-UiSyncFinish {
  param([int]$MaxSec = 900)

  $seenRunning = $false
  $start = Get-Date
  $idleSince = Get-Date
  $last = 0

  while (((Get-Date) - $start).TotalSeconds -lt $MaxSec) {
    $p = Get-Json "/api/ui-progress"
    if ($p) {
      if ($p.appOriginSet -eq $false) {
        Clear-Bar
        Write-Host "  APP_ORIGIN is not set in .env."
        Write-Host "  Add: APP_ORIGIN=https://your-app.vercel.app"
        return 3
      }

      if ($p.running) {
        $seenRunning = $true
        $idleSince = Get-Date
      }

      if ($p.phase -eq "failed") {
        Clear-Bar
        Write-Host ("  UI download failed: " + $p.error)
        return 2
      }

      if ($seenRunning -and (-not $p.running)) {
        if ($p.ok -eq $false) {
          Clear-Bar
          Write-Host ("  UI download failed: " + $p.error)
          return 2
        }
        Show-Bar 100 "UI download complete"
        Start-Sleep -Milliseconds 400
        Clear-Bar
        return 0
      }

      if (-not $seenRunning -and (((Get-Date) - $idleSince).TotalSeconds -gt 60)) {
        if ($p.ready -eq $true -and $p.hardcore -eq $true) {
          Clear-Bar
          Write-Host "  App files already complete — running gap fill..."
          return 0
        }
        if ($p.ready -eq $true) {
          Clear-Bar
          Write-Host "  Partial cache present — continuing gap fill..."
          return 0
        }
        Clear-Bar
        Write-Host "  Download did not start. Check internet and APP_ORIGIN."
        return 4
      }

      switch ($p.phase) {
        "pages" { $text = ("Screens {0}/{1}" -f $p.pagesDone, $p.pagesTotal) }
        "assets" { $text = ("App files {0} done" -f $p.assetsDone) }
        "deep-scan" { $text = "Scanning lazy chunks..." }
        "integrity" { $text = "Verifying offline cache..." }
        "finalizing" { $text = "Finishing..." }
        "starting" { $text = "Starting from cloud..." }
        default { $text = "Downloading UI from cloud..." }
      }
      $pct = [Math]::Max($last, [int]$p.percent)
      $last = $pct
      Show-Bar $pct $text
    }
    Start-Sleep -Milliseconds 600
  }

  Clear-Bar
  Write-Host "  Timed out — leave bridge running and try again in a few minutes."
  return 5
}

function Start-FullUiRefresh {
  try {
    Invoke-RestMethod -Method Post `
      -Uri ("http://127.0.0.1:{0}/api/ui-refresh?force=1" -f $Port) `
      -TimeoutSec 15 | Out-Null
    return $true
  } catch {
    $msg = $_.Exception.Message
    if ($msg -match "503") {
      Write-Host "  Cloud check failed (bridge requires internet + reachable Supabase ping)."
      Write-Host "  Fix Wi‑Fi, then run this again."
    } else {
      Write-Host ("  Could not start UI refresh: " + $msg)
    }
    return $false
  }
}

function Invoke-StewardGapFill {
  try {
    $body = '{"allMissing":true}'
    $r = Invoke-RestMethod -Method Post `
      -Uri ("http://127.0.0.1:{0}/api/ui-prefetch" -f $Port) `
      -Body $body `
      -ContentType "application/json; charset=utf-8" `
      -TimeoutSec 600
    if ($r.ok -eq $true) {
      Write-Host "  Gap fill: extra routes/chunks downloaded."
    } elseif ($r.stillMissingShells -and $r.stillMissingShells.Count -gt 0) {
      Write-Host ("  Gap fill: some routes still missing ({0}) — retry while online." -f $r.stillMissingShells.Count)
    }
    return $true
  } catch {
    # Steward API not on this bridge build — full sync alone is enough
    return $false
  }
}

Write-Host ""
Write-Host "Fix Local UI — repairs blank screens and ""Loading chunk failed"" errors."
Write-Host "This re-downloads app screens and JavaScript into ui_cache/ (not business data)."
Write-Host "Stay online until finished."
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
    Write-Host "ERROR: Bridge did not start. Use Start Local Bridge.bat to see errors."
    exit 1
  }
}

$p0 = Get-Json "/api/ui-progress"
if ($p0 -and $p0.appOriginSet -eq $false) {
  Write-Host "ERROR: Set APP_ORIGIN in .env to your Vercel ERP URL."
  exit 3
}

Write-Host "Step 1/2: Full UI refresh from cloud (includes lazy chunks)..."
if (-not (Start-FullUiRefresh)) {
  exit 2
}

$code = Wait-UiSyncFinish -MaxSec $TimeoutSec
if ($code -ne 0) {
  exit $code
}

Write-Host "Step 2/2: Filling any remaining missing screens..."
Invoke-StewardGapFill | Out-Null

$final = Get-Json "/api/ui-progress"
Clear-Bar
Write-Host ""
if ($final -and $final.ready -eq $true) {
  Write-Host "OK — Local UI cache is ready."
  if ($final.hardcore -ne $true) {
    Write-Host "Note: integrity reported issues — if a page still breaks, run this again while online."
  }
} else {
  Write-Host "UI sync finished — if errors persist, run Fix Local UI again while online."
}

Write-Host ""
Write-Host "In the browser: close Pharma ERP tabs, reopen Desktop shortcut,"
Write-Host "then press Ctrl+Shift+R once on the broken page."
Write-Host ""

if (-not $NoBrowser) {
  Start-Process ("http://127.0.0.1:{0}/login" -f $Port)
}

exit 0
