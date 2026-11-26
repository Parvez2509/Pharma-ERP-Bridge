# Builds dist/PharmaLocalBridge — portable offline bridge (Node + server + deps).
# Run from repo:  powershell -ExecutionPolicy Bypass -File build-portable.ps1

$ErrorActionPreference = "Stop"
$Root = $PSScriptRoot
$Out = Join-Path $Root "dist\PharmaLocalBridge"
$NodeVer = "22.14.0"
$NodeZip = "node-v$NodeVer-win-x64.zip"
$NodeUrl = "https://nodejs.org/dist/v$NodeVer/$NodeZip"
$CacheZip = Join-Path $Root "dist\$NodeZip"

Write-Host "==> Pharma ERP Local Bridge (portable)" -ForegroundColor Cyan

if (-not (Test-Path (Join-Path $Root "node_modules"))) {
  Write-Host "==> npm install in local-db-bridge..."
  Push-Location $Root
  npm install
  Pop-Location
}

if (-not (Test-Path $CacheZip)) {
  Write-Host "==> Downloading Node.js $NodeVer..."
  New-Item -ItemType Directory -Force -Path (Split-Path $CacheZip) | Out-Null
  Invoke-WebRequest -Uri $NodeUrl -OutFile $CacheZip -UseBasicParsing
}

Write-Host "==> Preparing $Out"
if (Test-Path $Out) {
  Write-Host "==> Stopping Local Bridge if running (unlocks sqlite3)..."
  Get-CimInstance Win32_Process -Filter "Name = 'node.exe' OR Name = 'LocalBridge.exe'" -ErrorAction SilentlyContinue |
    Where-Object {
      $cmd = $_.CommandLine
      $cmd -and ($cmd -match "server\.js" -or $cmd -match "PharmaLocalBridge" -or $cmd -match "local-db-bridge")
    } |
    ForEach-Object {
      Write-Host "    Stopping PID $($_.ProcessId)"
      Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue
    }
  Start-Sleep -Seconds 2

  try {
    Remove-Item -Recurse -Force $Out -ErrorAction Stop
  } catch {
    $backup = Join-Path $Root "dist\PharmaLocalBridge_backup_$(Get-Date -Format 'yyyyMMdd_HHmmss')"
    Write-Host "==> Could not delete (file in use). Renaming to:" -ForegroundColor Yellow
    Write-Host "    $backup"
    Rename-Item -Path $Out -NewName (Split-Path $backup -Leaf) -Force
  }
}
New-Item -ItemType Directory -Force -Path $Out | Out-Null

Expand-Archive -Path $CacheZip -DestinationPath (Join-Path $Root "dist\_node_extract") -Force
$ExtractedNode = Join-Path $Root "dist\_node_extract\node-v$NodeVer-win-x64\node.exe"
if (-not (Test-Path $ExtractedNode)) {
  throw "node.exe not found after extract"
}

Copy-Item $ExtractedNode (Join-Path $Out "node.exe")
Copy-Item $ExtractedNode (Join-Path $Out "LocalBridge.exe")

$CopyItems = @(
  "server.js",
  "uiCache.js",
  "uiCacheSteward.js",
  "authStore.js",
  "package.json",
  "package-lock.json",
  ".env.example",
  "README.md",
  "INSTALL.txt",
  "start-silent.vbs",
  "Install Autostart.bat",
  "Uninstall Autostart.bat",
  "Stop Local Bridge.bat",
  "Open Pharma ERP.bat",
  "Start Local Bridge.bat",
  "wait-for-bridge.ps1",
  "fix-local-ui.ps1",
  "Fix Local UI.bat",
  "Fix Cloud Sync.bat",
  "Push to Cloud.bat",
  "push-cloud-sync.ps1",
  "repair-cloud-sync.ps1",
  "repair-local-data.ps1",
  "Repair Local Data.bat",
  "First-Time PC Setup.bat",
  "Audit Bridge Files.bat",
  "audit-bridge-files.ps1",
  "Update Bridge Files.bat",
  "sync-bridge-files.ps1",
  "bridge-audit-manifest.json",
  "schema_cache.json"
)
foreach ($item in $CopyItems) {
  $src = Join-Path $Root $item
  if (Test-Path $src) { Copy-Item $src $Out }
}

Write-Host "==> Copying node_modules (this may take a moment)..."
Copy-Item (Join-Path $Root "node_modules") (Join-Path $Out "node_modules") -Recurse

if (Test-Path (Join-Path $Root ".env")) {
  Copy-Item (Join-Path $Root ".env") $Out
} elseif (Test-Path (Join-Path $Root "..\.env.local")) {
  Copy-Item (Join-Path $Root "..\.env.local") (Join-Path $Out ".env")
}

Remove-Item -Recurse -Force (Join-Path $Root "dist\_node_extract") -ErrorAction SilentlyContinue

Write-Host ""
Write-Host "Done. Portable bridge:" -ForegroundColor Green
Write-Host "  $Out"
Write-Host "Zip this folder and copy to client PCs."
