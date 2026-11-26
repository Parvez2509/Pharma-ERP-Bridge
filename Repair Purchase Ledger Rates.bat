@echo off
setlocal
cd /d "%~dp0"
title Pharma ERP — Repair Purchase Ledger Rates
echo.
echo One-time fix: recalc stock_ledger.rate on PURCHASE rows from purchase_items.
echo Uses taxable / (qty + free) — same as cloud. Start Local DB Bridge first.
echo.
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0repair-purchase-ledger-rates.ps1"
set ERR=%ERRORLEVEL%
echo.
if %ERR% NEQ 0 (
  echo Finished with warning or error code %ERR%.
) else (
  echo Done. Use Push to Cloud if you sync rates to Supabase.
)
pause
exit /b %ERR%