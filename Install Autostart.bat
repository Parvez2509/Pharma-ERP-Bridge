@echo off
setlocal
cd /d "%~dp0"

if not exist "start-silent.vbs" (
  echo start-silent.vbs is missing from this folder.
  pause
  exit /b 1
)

if not exist ".env" (
  if exist ".env.example" copy /Y ".env.example" ".env" >nul
  echo.
  echo Configure .env with:
  echo   - NEXT_PUBLIC_SUPABASE_URL
  echo   - NEXT_PUBLIC_SUPABASE_ANON_KEY
  echo   - APP_ORIGIN  ^(your cloud ERP URL, e.g. https://xxx.vercel.app^)
  echo Then run this again.
  pause
  exit /b 1
)

findstr /I /C:"APP_ORIGIN=" ".env" >nul
if errorlevel 1 (
  echo.
  echo WARNING: APP_ORIGIN is not in .env
  echo Without it, the offline local app UI cannot download.
  echo Add: APP_ORIGIN=https://your-app.vercel.app
  echo.
)

set "STARTUP=%APPDATA%\Microsoft\Windows\Start Menu\Programs\Startup"
set "LINK=%STARTUP%\PharmaLocalBridge.lnk"
set "TARGET=%~dp0start-silent.vbs"
set "WORKDIR=%~dp0"

:: Trim trailing backslash for PowerShell path safety
if "%WORKDIR:~-1%"=="\" set "WORKDIR=%WORKDIR:~0,-1%"

powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "$link = [System.IO.Path]::GetFullPath('%LINK%'); $target = [System.IO.Path]::GetFullPath('%TARGET%'); $workdir = [System.IO.Path]::GetFullPath('%WORKDIR%'); $ws = New-Object -ComObject WScript.Shell; $s = $ws.CreateShortcut($link); $s.TargetPath = $target; $s.WorkingDirectory = $workdir; $s.WindowStyle = 7; $s.Description = 'Pharma ERP Local Bridge (silent)'; $s.Save()"

if errorlevel 1 (
  echo Failed to create Startup shortcut.
  pause
  exit /b 1
)

:: Desktop shortcut — OneDrive-aware via GetFolderPath('Desktop')
set "APP_TARGET=%~dp0Open Pharma ERP.bat"
if exist "Open Pharma ERP.bat" (
  powershell -NoProfile -ExecutionPolicy Bypass -Command ^
    "$ErrorActionPreference='Stop'; $desktop = [Environment]::GetFolderPath('Desktop'); if ([string]::IsNullOrWhiteSpace($desktop) -or -not (Test-Path -LiteralPath $desktop)) { $desktop = Join-Path $env:USERPROFILE 'OneDrive\Desktop' }; if (-not (Test-Path -LiteralPath $desktop)) { $desktop = Join-Path $env:USERPROFILE 'Desktop' }; if (-not (Test-Path -LiteralPath $desktop)) { New-Item -ItemType Directory -Force -Path $desktop | Out-Null }; $link = Join-Path $desktop 'Pharma ERP.lnk'; $target = [System.IO.Path]::GetFullPath('%APP_TARGET%'); $workdir = [System.IO.Path]::GetFullPath('%WORKDIR%'); $ws = New-Object -ComObject WScript.Shell; $s = $ws.CreateShortcut($link); $s.TargetPath = $target; $s.WorkingDirectory = $workdir; $s.WindowStyle = 1; $s.Description = 'Open Pharma ERP via Local Bridge'; $s.Save(); Write-Host ('Desktop shortcut: ' + $link)"
  if errorlevel 1 (
    echo.
    echo WARNING: Could not create Desktop shortcut.
    echo You can still open: "%~dp0Open Pharma ERP.bat"
    echo.
  )
)

echo.
echo Autostart installed.
echo The Local Bridge will start silently when this Windows user logs in.
echo.
echo Starting bridge now in the background...
wscript.exe "%~dp0start-silent.vbs"

if exist "%~dp0wait-for-bridge.ps1" (
  rem First install: wait for full UI + data pull from Vercel/Supabase, then cron takes over
  powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0wait-for-bridge.ps1" -FullSetup
) else (
  timeout /t 4 /nobreak >nul
  powershell -NoProfile -ExecutionPolicy Bypass -Command ^
    "try { Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:5000/api/setup-sync' -TimeoutSec 900 | Out-Null } catch {}"
)
echo.
echo Daily use: double-click "Pharma ERP" on the Desktop
echo    ^(or run "Open Pharma ERP.bat" in this folder^)
echo    opens http://127.0.0.1:5000 — works offline after this first sync
echo.
echo After this install sync, updates continue automatically when online:
echo   data every ~2 minutes, UI every ~5 minutes ^(also when you open Pharma ERP^).
echo.
echo Stay online until the progress above finishes, then sign in once.
echo To remove autostart later, run "Uninstall Autostart.bat".
echo.
pause