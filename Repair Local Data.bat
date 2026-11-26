@echo off
setlocal
cd /d "%~dp0"
title Pharma ERP — Repair Local Data
echo.
echo Cleans orphan / duplicate invoice lines and stock on this PC (local SQLite).
echo Stay ONLINE for full realignment from Supabase.
echo This is NOT Fix Cloud Sync or Fix Local UI.
echo.
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0repair-local-data.ps1"
set ERR=%ERRORLEVEL%
echo.
if %ERR% NEQ 0 (
  echo Finished with warning or error code %ERR%.
) else (
  echo Done.
)
pause
exit /b %ERR%
