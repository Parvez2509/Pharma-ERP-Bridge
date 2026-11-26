# wait-for-bridge.ps1
# Shows a progress bar while the Local Bridge starts and downloads the app UI.
#
# -Quiet          daily open: silent when already ready
# -RefreshUi      kick off background UI pull from Vercel (Open Pharma ERP)
# -FullSetup      Install Autostart: wait for a thorough UI + data sync now,
#                 then normal cron frequency applies afterward
#
# Exit codes: 0 ready | 1 bridge did not start | 2 download failed
#             3 APP_ORIGIN missing | 4 download never started | 5 timed out

param(
  [int]$Port = 5000,
  [int]$TimeoutSec = 900,
  [switch]$Quiet,
  [switch]$RefreshUi,
  [switch]$FullSetup
)

$ErrorActionPreference = 'SilentlyContinue'

$envFile = Join-Path $PSScriptRoot '.env'
if (Test-Path -LiteralPath $envFile) {
  $m = Select-String -Path $envFile -Pattern '^\s*(?:LOCAL_BRIDGE_PORT|PORT)\s*=\s*(\d+)' | Select-Object -First 1
  if ($m) { $Port = [int]$m.Matches[0].Groups[1].Value }
}

$barWidth = 30
$lineWidth = 78
try { $lineWidth = [Math]::Max(40, [Console]::WindowWidth - 2) } catch { }

function Get-Json([string]$path) {
  try {
    return Invoke-RestMethod -Uri ("http://127.0.0.1:{0}{1}" -f $Port, $path) -TimeoutSec 3
  } catch {
    return $null
  }
}

function Start-UiRefresh([bool]$force) {
  try {
    $q = if ($force) { '?force=1' } else { '' }
    Invoke-RestMethod -Method Post -Uri ("http://127.0.0.1:{0}/api/ui-refresh{1}" -f $Port, $q) -TimeoutSec 8 | Out-Null
    return $true
  } catch {
    return $false
  }
}

function Show-Bar([int]$pct, [string]$text) {
  if ($pct -lt 0) { $pct = 0 }
  if ($pct -gt 100) { $pct = 100 }
  $filled = [int][Math]::Floor($barWidth * $pct / 100)
  $bar = ('#' * $filled) + ('-' * ($barWidth - $filled))
  $line = ("  [{0}] {1,3}%  {2}" -f $bar, $pct, $text)
  if ($line.Length -gt $lineWidth) { $line = $line.Substring(0, $lineWidth) }
  [Console]::Write("`r" + $line.PadRight($lineWidth))
}

function Clear-Bar {
  [Console]::Write("`r" + (' ' * $lineWidth) + "`r")
}

function Wait-UiSyncFinish {
  param([int]$MaxSec = 900)

  $seenRunning = $false
  $start = Get-Date
  $idleSince = Get-Date
  $last = 0

  while (((Get-Date) - $start).TotalSeconds -lt $MaxSec) {
    $p = Get-Json '/api/ui-progress'
    if ($p) {
      if ($p.appOriginSet -eq $false) {
        Clear-Bar
        Write-Host '  APP_ORIGIN is not set in .env, so the app cannot be downloaded.'
        Write-Host '  Add: APP_ORIGIN=https://your-app.vercel.app   then run this again.'
        return 3
      }

      if ($p.running) {
        $seenRunning = $true
        $idleSince = Get-Date
      }

      if ($p.phase -eq 'failed') {
        Clear-Bar
        Write-Host ('  Download failed: ' + $p.error)
        Write-Host '  Check the internet and APP_ORIGIN in .env, then run this again.'
        return 2
      }

      if ($seenRunning -and (-not $p.running)) {
        if ($p.ok -eq $false -or $p.phase -eq 'failed') {
          Clear-Bar
          Write-Host ('  Download failed: ' + $p.error)
          return 2
        }
        Show-Bar 100 'UI download complete'
        Start-Sleep -Milliseconds 500
        Clear-Bar
        return 0
      }

      # Sync never started (cloud down?) after kick-off
      if (-not $seenRunning -and (((Get-Date) - $idleSince).TotalSeconds -gt 45)) {
        if ($p.ready) {
          Clear-Bar
          Write-Host '  Using existing app files (cloud sync did not start).'
          return 0
        }
        Clear-Bar
        Write-Host '  The download has not started. The cloud may be unreachable.'
        Write-Host '  Check the internet connection and APP_ORIGIN in .env.'
        return 4
      }

      switch ($p.phase) {
        'pages'      { $text = ('Downloading screens ({0}/{1})' -f $p.pagesDone, $p.pagesTotal) }
        'assets'     { $text = ('Downloading app files ({0} done)' -f $p.assetsDone) }
        'finalizing' { $text = 'Finishing UI install...' }
        'starting'   { $text = 'Starting full update from cloud...' }
        default      { $text = 'Connecting to Vercel / cloud...' }
      }
      $pct = [Math]::Max($last, [int]$p.percent)
      $last = $pct
      Show-Bar $pct $text
    }
    Start-Sleep -Milliseconds 600
  }

  Clear-Bar
  Write-Host '  Still not finished after a long wait. Leave the bridge running and'
  Write-Host '  check again in a few minutes.'
  return 5
}

Write-Host ''

# 1) Wait for the bridge process to answer
$deadline = (Get-Date).AddSeconds(90)
$up = $false
while ((Get-Date) -lt $deadline) {
  if (Get-Json '/api/health') { $up = $true; break }
  Show-Bar 0 'Starting local bridge...'
  Start-Sleep -Milliseconds 500
}
if (-not $up) {
  Clear-Bar
  Write-Host '  The bridge did not start within 90 seconds.'
  Write-Host '  Try "Start Local Bridge.bat" to see the error message.'
  exit 1
}

# Clear the "Starting local bridge..." spinner so it does not sit above the
# real download bar looking stuck at 0%.
Clear-Bar

# ---------------------------------------------------------------------------
# Install Autostart: thorough sync NOW (UI + data), then cron takes over
# ---------------------------------------------------------------------------
if ($FullSetup) {
  Write-Host '  Install setup: pulling all updates from cloud (Vercel + data)...'
  Write-Host '  Keep the internet on until this finishes (one-time thorough sync).'
  Write-Host ''

  # Prefer blocking setup-sync in a background job so we can still show UI progress
  $job = Start-Job -ScriptBlock {
    param($p)
    try {
      Invoke-RestMethod -Method Post -Uri ("http://127.0.0.1:{0}/api/setup-sync" -f $p) -TimeoutSec 900
    } catch {
      @{ ok = $false; error = $_.Exception.Message }
    }
  } -ArgumentList $Port

  $uiCode = Wait-UiSyncFinish -MaxSec $TimeoutSec
  if ($uiCode -ne 0) {
    Stop-Job $job -ErrorAction SilentlyContinue
    Remove-Job $job -Force -ErrorAction SilentlyContinue
    exit $uiCode
  }

  Show-Bar 95 'Syncing business data...'
  $setupResult = Wait-Job $job -Timeout $TimeoutSec | Out-Null
  $payload = Receive-Job $job
  Remove-Job $job -Force -ErrorAction SilentlyContinue

  Clear-Bar
  if ($payload -and $payload.ok -eq $false -and $payload.error) {
    Write-Host ('  Setup warning: ' + $payload.error)
    Write-Host '  UI may still be usable — sign in when online to finish data sync.'
  } else {
    Write-Host '  Thorough sync complete — app is ready for offline use.'
    if ($payload.data -and $payload.data.pulled) {
      Write-Host '  Business data pulled. Later updates sync every few minutes when online.'
    } else {
      Write-Host '  Sign in once online so business data can finish syncing.'
    }
  }
  Write-Host ''
  exit 0
}

# ---------------------------------------------------------------------------
# Open Pharma ERP: optional background refresh, or first-time wait
# ---------------------------------------------------------------------------
if ($RefreshUi) {
  $started = Start-UiRefresh -force $true
  if (-not $Quiet -and $started) {
    Write-Host '  Checking for app updates from cloud (Vercel)...'
  }
}

$p = Get-Json '/api/ui-progress'
if ($p -and $p.ready) {
  if (-not $Quiet) {
    Clear-Bar
    Write-Host '  App files are ready - opening.'
    if ($RefreshUi) {
      Write-Host '  Latest screens download in the background when online.'
    }
  }
  exit 0
}
if ($p -and (-not $p.appOriginSet)) {
  Clear-Bar
  Write-Host '  APP_ORIGIN is not set in .env, so the app cannot be downloaded.'
  Write-Host '  Add: APP_ORIGIN=https://your-app.vercel.app   then run this again.'
  exit 3
}

Write-Host '  First-time setup: downloading the app for offline use.'
Write-Host '  Please keep the internet on and wait for 100%...'
Write-Host ''

if (-not $RefreshUi) {
  Start-UiRefresh -force $true | Out-Null
}

$code = Wait-UiSyncFinish -MaxSec $TimeoutSec
if ($code -eq 0) {
  Write-Host '  Download complete - the app is ready.'
}
exit $code
