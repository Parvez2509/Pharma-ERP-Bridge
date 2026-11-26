# sync-bridge-files.ps1 — Download MISSING/OUTDATED manifest files from GitHub; optional npm install.
# Does NOT touch .env, local_data.db, ui_cache (not in manifest).
#
# Usage:
#   .\sync-bridge-files.ps1 -Online              # preview only
#   .\sync-bridge-files.ps1 -Online -Apply       # replace files + npm install if package*.json changed
#   .\sync-bridge-files.ps1 -Online -Apply -SkipNpmInstall

param(
  [switch]$Online,
  [switch]$Apply,
  [switch]$SkipNpmInstall,
  [switch]$Quiet
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

try {
  [Net.ServicePointManager]::SecurityProtocol =
    [Net.SecurityProtocolType]::Tls12 -bor [Net.SecurityProtocolType]::Tls11
} catch { }

. (Join-Path $PSScriptRoot "bridge-public-config.ps1")

$localManifest = Join-Path $PSScriptRoot "bridge-audit-manifest.json"
$defaultUrl = "$BridgePublicRawBase/bridge-audit-manifest.json"

$npmTriggerFiles = @("package.json", "package-lock.json")

function Write-Line([string]$text) {
  if (-not $Quiet) { Write-Host $text }
}

function Get-BridgePort {
  $port = 5000
  $envFile = Join-Path $PSScriptRoot ".env"
  if (Test-Path -LiteralPath $envFile) {
    $m = Select-String -Path $envFile -Pattern '^\s*(?:LOCAL_BRIDGE_PORT|PORT)\s*=\s*(\d+)' | Select-Object -First 1
    if ($m) { $port = [int]$m.Matches[0].Groups[1].Value }
  }
  return $port
}

function Test-BridgeRunning {
  $port = Get-BridgePort
  try {
    $null = Invoke-RestMethod -Uri "http://127.0.0.1:$port/api/health" -UseBasicParsing -TimeoutSec 4
    return $true
  } catch {
    return $false
  }
}

function Get-RawBaseUrl($manifest) {
  if ($manifest.rawUrlBase) {
    return [string]$manifest.rawUrlBase.TrimEnd("/")
  }
  $repo = if ($manifest.repo) { [string]$manifest.repo } else { $BridgePublicRepo }
  $branch = if ($manifest.branch) { [string]$manifest.branch } else { $BridgePublicBranch }
  return "https://raw.githubusercontent.com/$repo/$branch"
}

function Get-RawFileUrl([string]$base, [string]$rel) {
  $enc = ($rel -split '[\\/]').ForEach({ [Uri]::EscapeDataString($_) }) -join '/'
  return "$base/$enc"
}

# --- manifest (Online required for sync sources unless local manifest + GitHub raw) ---
$manifest = $null
if (-not $Online) {
  Write-Line "Use -Online to fetch the latest manifest and file URLs from GitHub."
  exit 2
}

$url = $defaultUrl
if (Test-Path -LiteralPath $localManifest) {
  try {
    $probe = Get-Content -LiteralPath $localManifest -Raw | ConvertFrom-Json
    if ($probe.manifestUrl) { $url = [string]$probe.manifestUrl }
  } catch { }
}
Write-Line "Fetching manifest: $url"
try {
  $manifest = Invoke-RestMethod -Uri $url -UseBasicParsing -TimeoutSec 30
} catch {
  Write-Line "Could not download manifest — $($_.Exception.Message)"
  if (Test-Path -LiteralPath $localManifest) {
    Write-Line "Using local bridge-audit-manifest.json (download file updates still need internet)."
    $manifest = Get-Content -LiteralPath $localManifest -Raw | ConvertFrom-Json
  } else {
    exit 2
  }
}

if (-not $manifest -or -not $manifest.files) {
  Write-Line "Invalid manifest."
  exit 2
}

$commit = if ($manifest.commit) { $manifest.commit } else { "?" }
$rawBase = Get-RawBaseUrl $manifest
Write-Line ""
Write-Line "Pharma ERP Local Bridge — sync from GitHub"
Write-Line "Source: $($manifest.repo) / $($manifest.branch) @ $commit"
Write-Line "Folder: $PSScriptRoot"
if (-not $Apply) {
  Write-Line "Mode: preview (add -Apply to replace files)"
}
Write-Line ""

$toFix = @()
foreach ($entry in $manifest.files) {
  $rel = [string]$entry.path
  $want = ([string]$entry.sha256).ToLower()
  $full = Join-Path $PSScriptRoot $rel
  $needs = $true
  if (Test-Path -LiteralPath $full) {
    $have = (Get-FileHash -Algorithm SHA256 -LiteralPath $full).Hash.ToLower()
    if ($have -eq $want) { $needs = $false }
  }
  if ($needs) {
    $toFix += [pscustomobject]@{ path = $rel; sha256 = $want; full = $full }
  }
}

if ($toFix.Count -eq 0) {
  Write-Line "All $($manifest.files.Count) tracked files already match the manifest."
  exit 0
}

Write-Line "Will update $($toFix.Count) file(s):"
foreach ($f in $toFix) {
  Write-Line "  $($f.path)"
}

if (-not $Apply) {
  Write-Line ""
  Write-Line "No files changed. Re-run with -Apply to download from GitHub."
  $npmWould = @($toFix.path | Where-Object { $npmTriggerFiles -contains $_ })
  if ($npmWould.Count -gt 0 -and -not $SkipNpmInstall) {
    Write-Line "After -Apply, npm install would run (package.json / package-lock.json updated)."
  }
  exit 0
}

if (Test-BridgeRunning) {
  Write-Line ""
  Write-Line "WARN: Local Bridge appears to be running — stop it first (Stop Local Bridge.bat), then sync again."
  exit 1
}

$failed = 0
$updated = @()
foreach ($f in $toFix) {
  $rel = $f.path
  $fileUrl = Get-RawFileUrl $rawBase $rel
  $dest = $f.full
  $parent = Split-Path $dest -Parent
  if ($parent -and -not (Test-Path -LiteralPath $parent)) {
    New-Item -ItemType Directory -Force -Path $parent | Out-Null
  }
  $tmp = "$dest.download"
  try {
    Write-Line "  Download  $rel"
    Invoke-WebRequest -Uri $fileUrl -OutFile $tmp -UseBasicParsing -TimeoutSec 120
    $got = (Get-FileHash -Algorithm SHA256 -LiteralPath $tmp).Hash.ToLower()
    if ($got -ne $f.sha256) {
      Remove-Item -LiteralPath $tmp -Force -ErrorAction SilentlyContinue
      Write-Line "  FAIL      $rel (hash mismatch after download)"
      $failed++
      continue
    }
    if (Test-Path -LiteralPath $dest) {
      Remove-Item -LiteralPath $dest -Force
    }
    Move-Item -LiteralPath $tmp -Destination $dest -Force
    $updated += $rel
    Write-Line "  OK        $rel"
  } catch {
    Remove-Item -LiteralPath $tmp -Force -ErrorAction SilentlyContinue
    Write-Line "  FAIL      $rel ($($_.Exception.Message))"
    $failed++
  }
}

# Refresh local manifest copy to match GitHub
try {
  $manifestJson = Invoke-RestMethod -Uri $url -UseBasicParsing -TimeoutSec 30
  ($manifestJson | ConvertTo-Json -Depth 6) | Set-Content -LiteralPath $localManifest -Encoding utf8
  Write-Line "  OK        bridge-audit-manifest.json (local copy updated)"
} catch {
  Write-Line "  WARN      Could not refresh local bridge-audit-manifest.json"
}

$runNpm = $false
if (-not $SkipNpmInstall) {
  foreach ($rel in $updated) {
    if ($npmTriggerFiles -contains $rel) { $runNpm = $true; break }
  }
}

Write-Line ""
if ($failed -gt 0) {
  Write-Line "Some downloads failed ($failed). Fix network/GitHub access and run again."
  exit 1
}

if ($runNpm) {
  Write-Line "package.json or package-lock.json changed — running npm install..."
  & npm install
  if ($LASTEXITCODE -ne 0) {
    Write-Line "npm install failed (exit $LASTEXITCODE)."
    exit 1
  }
  Write-Line "npm install completed."
} else {
  Write-Line "No package*.json changes — skipped npm install."
}

Write-Line ""
Write-Line "Done. Restart Local Bridge if it was stopped for this update."
Write-Line "Data files (.env, local_data.db, ui_cache) were not modified."
exit 0