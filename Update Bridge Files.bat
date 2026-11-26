@echo off
setlocal
cd /d "%~dp0"
title Pharma ERP — Update bridge files from GitHub
echo.
echo Downloads OUTDATED/MISSING bridge files from public GitHub (Pharma-ERP-Bridge).
echo Does NOT change .env, local_data.db, or ui_cache.
echo Stop Local Bridge first ^(Stop Local Bridge.bat^).
echo.
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0sync-bridge-files.ps1" -Online -Apply %*
set "RC=%ERRORLEVEL%"
echo.
if "%RC%"=="0" (
  echo Update finished. Start Local Bridge when ready.
) else if "%RC%"=="1" (
  echo Update failed or bridge still running — see messages above.
) else (
  echo Could not run sync — check internet connection.
)
echo.
pause
exit /b %RC%