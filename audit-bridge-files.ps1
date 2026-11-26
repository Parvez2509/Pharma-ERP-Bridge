# audit-bridge-files.ps1 — Read-only: bridge files vs GitHub manifest + presence + live API checks.
# Exit: 0 files match (live issues are warnings unless -StrictLive) | 1 file drift | 2 manifest error
#
# Usage:
#   .\audit-bridge-files.ps1
#   .\audit-bridge-files.ps1 -Online
#   .\audit-bridge-files.ps1 -Online -StrictLive
#   .\audit-bridge-files.ps1 -Online -Quiet

param(
  [switch]$Online,
  [switch]$StrictLive,
  [switch]$Quiet
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

. (Join-Path $PSScriptRoot "bridge-public-config.ps1")

$localManifest = Join-Path $PSScriptRoot "bridge-audit-manifest.json"
$defaultUrl = "$BridgePublicRawBase/bridge-audit-manifest.json"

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

function Invoke-BridgeJson([int]$port, [string]$path) {
  try {
    $uri = "http://127.0.0.1:{0}{1}" -f $port, $path
    return Invoke-RestMethod -Uri $uri -UseBasicParsing -TimeoutSec 8
  } catch {
    return $null
  }
}

# --- manifest ---
$manifest = $null
if ($Online) {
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
    Write-Line "Could not download manifest — using local copy."
    if (Test-Path -LiteralPath $localManifest) {
      $manifest = Get-Content -LiteralPath $localManifest -Raw | ConvertFrom-Json
    }
  }
} elseif (Test-Path -LiteralPath $localManifest) {
  $manifest = Get-Content -LiteralPath $localManifest -Raw | ConvertFrom-Json
} else {
  Write-Line "Missing bridge-audit-manifest.json — run with -Online or copy manifest from GitHub."
  exit 2
}

if (-not $manifest -or -not $manifest.files) {
  Write-Line "Invalid manifest."
  exit 2
}

$commit = if ($manifest.commit) { $manifest.commit } else { "?" }
$generated = if ($manifest.generated) { $manifest.generated } else { "?" }
Write-Line ""
Write-Line "Pharma ERP Local Bridge — audit (read-only)"
Write-Line "GitHub: $($manifest.repo) / $($manifest.branch) @ $commit (manifest $generated)"
Write-Line "Folder: $PSScriptRoot"
Write-Line ""

# --- file hashes ---
Write-Line "== File hashes (published bridge bundle) =="
$ok = 0
$bad = 0
$missing = 0

foreach ($entry in $manifest.files) {
  $rel = [string]$entry.path
  $want = ([string]$entry.sha256).ToLower()
  $full = Join-Path $PSScriptRoot $rel
  if (-not (Test-Path -LiteralPath $full)) {
    $missing++
    Write-Line "  MISSING   $rel"
    continue
  }
  $have = (Get-FileHash -Algorithm SHA256 -LiteralPath $full).Hash.ToLower()
  if ($have -eq $want) {
    $ok++
    Write-Line "  OK        $rel"
  } else {
    $bad++
    Write-Line "  OUTDATED  $rel"
  }
}

Write-Line ""
Write-Line "Files: $ok OK, $bad outdated, $missing missing (of $($manifest.files.Count) tracked)"

# --- local presence (not hashed) ---
Write-Line ""
Write-Line "== Local runtime (presence only — not in hash manifest) =="

$presenceWarn = 0
function Report-Presence([string]$label, [bool]$present, [string]$hint) {
  if ($present) {
    Write-Line "  OK        $label"
  } else {
    $script:presenceWarn++
    Write-Line "  WARN      $label — $hint"
  }
}

Report-Presence ".env" (Test-Path (Join-Path $PSScriptRoot ".env")) "copy from IT or run First-Time PC Setup"
Report-Presence "local_data.db" (Test-Path (Join-Path $PSScriptRoot "local_data.db")) "normal on a new PC until first pull/setup"
Report-Presence "node_modules/" (Test-Path (Join-Path $PSScriptRoot "node_modules")) "run npm install in this folder"
Report-Presence "ui_cache/" (Test-Path (Join-Path $PSScriptRoot "ui_cache")) "run Fix Local UI when bridge is up"

$nodeExe = $null
foreach ($c in @("node.exe", (Join-Path $PSScriptRoot "node.exe"))) {
  if ($c -eq "node.exe") {
    if (Get-Command node -ErrorAction SilentlyContinue) { $nodeExe = "PATH"; break }
  } elseif (Test-Path -LiteralPath $c) {
    $nodeExe = $c
    break
  }
}
if ($nodeExe) {
  Write-Line "  OK        Node ($nodeExe)"
} else {
  $presenceWarn++
  Write-Line "  WARN      node.exe — install Node or use portable bridge zip with node"
}

# --- cloud checklist (informational) ---
Write-Line ""
Write-Line "== Cloud / Supabase checklist (manual — audit cannot verify SQL) =="
if ($manifest.vercelNote) {
  Write-Line "  $($manifest.vercelNote)"
}
$phases = $manifest.supabasePhasesRecommended
if ($phases) {
  foreach ($p in $phases) {
    Write-Line "  - Supabase: $p"
  }
} else {
  Write-Line "  - Run latest stock-recon phases (75–79) on Supabase when IT ships them."
}

# --- live HTTP ---
Write-Line ""
Write-Line "== Live bridge API (http://127.0.0.1) =="
$port = Get-BridgePort
$liveWarn = 0
$liveFail = 0

$ping = Invoke-BridgeJson $port "/api/ping"
if (-not $ping) {
  $liveWarn++
  Write-Line "  WARN      Bridge not responding on port $port — start Local Bridge, then re-run."
} else {
  Write-Line "  OK        GET /api/ping (boot: $($ping.bootPhase), tables: $($ping.tables))"
  if (-not $ping.appOrigin) {
    $liveWarn++
    Write-Line "  WARN      APP_ORIGIN not set in .env"
  } elseif ($ping.appOrigin) {
    Write-Line "  OK        appOrigin $($ping.appOrigin)"
  }
  if ($ping.bootPhase -eq "ready" -and -not $ping.uiCacheOk) {
    $liveWarn++
    Write-Line "  WARN      ui_cache not ready — run Fix Local UI.bat"
  }

  $ready = Invoke-BridgeJson $port "/api/readiness"
  if ($ready) {
    $scope = if ($ready.businessScopeReady) { "OK" } else { "WARN" }
    if (-not $ready.businessScopeReady) { $liveWarn++ }
    Write-Line "  $($scope.PadRight(8)) GET /api/readiness (scope ready: $($ready.businessScopeReady), uiCacheOk: $($ready.uiCacheOk))"
    if (-not $ready.appOriginSet) { $liveWarn++; Write-Line "  WARN      readiness: appOriginSet=false" }
  }

  $ui = Invoke-BridgeJson $port "/api/ui-progress"
  if ($ui) {
    $uiFlag = if ($ui.ready) { "OK" } else { "WARN" }
    if (-not $ui.ready) { $liveWarn++ }
    Write-Line "  $($uiFlag.PadRight(8)) GET /api/ui-progress (ready=$($ui.ready), coverage=$($ui.coveragePercent)%)"
    if ($ui.integrityErrors -and $ui.integrityErrors.Count -gt 0) {
      $liveWarn++
      Write-Line "  WARN      ui integrity: $($ui.integrityErrors.Count) issue(s)"
    }
  }

  $cov = Invoke-BridgeJson $port "/api/ui-coverage"
  if ($cov -and $cov.ok) {
    $pct = $cov.totals.percentReady
    $crit = $cov.packs.critical.complete
    $covFlag = if ($crit) { "OK" } else { "WARN" }
    if (-not $crit) { $liveWarn++ }
    Write-Line "  $($covFlag.PadRight(8)) GET /api/ui-coverage (routes $($pct)%, critical pack: $crit)"
  }
}

Write-Line ""
if ($bad -gt 0 -or $missing -gt 0) {
  Write-Line "File drift detected — run Update Bridge Files.bat or sync-bridge-files.ps1 -Online -Apply (keeps .env, local_data.db, ui_cache)."
  exit 1
}

if ($StrictLive -and ($liveWarn -gt 0 -or $liveFail -gt 0)) {
  Write-Line "StrictLive: fix warnings above (bridge running, ui_cache, scope)."
  exit 1
}

if ($presenceWarn -gt 0 -or $liveWarn -gt 0) {
  Write-Line "Tracked files match GitHub; see WARN lines for local/runtime fixes."
} else {
  Write-Line "Tracked files match GitHub; local presence and live checks look good."
}
exit 0