@echo off
setlocal
cd /d "%~dp0"
title Pharma ERP — Fix Local UI
echo.
echo Fixes "Loading chunk failed" and blank screens on the local app link.
echo Requires internet and APP_ORIGIN in .env — does NOT fix Supabase data sync.
echo.
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0fix-local-ui.ps1"
set ERR=%ERRORLEVEL%
echo.
if %ERR% NEQ 0 (
  echo Finished with warning or error code %ERR%.
) else (
  echo Done.
)
pause
exit /b %ERR%
