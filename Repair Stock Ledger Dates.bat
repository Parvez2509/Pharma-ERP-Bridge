@echo off
setlocal
cd /d "%~dp0"
title Pharma ERP — Repair Stock Ledger Dates
echo.
echo One-time fix: stock_ledger.transaction_date must be YYYY-MM-DD.
echo Fixes batch qty corrections that saved as broken dates (e.g. Fri Nov ...).
echo Start Local DB Bridge first, then run this.
echo.
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0repair-stock-ledger-dates.ps1"
set ERR=%ERRORLEVEL%
echo.
if %ERR% NEQ 0 (
  echo Finished with warning or error code %ERR%.
) else (
  echo Done. Re-check Stock Reconciliation movement view; use Push to Cloud if needed.
)
pause
exit /b %ERR%