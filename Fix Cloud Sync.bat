@echo off
setlocal
cd /d "%~dp0"
title Pharma ERP — Fix Cloud Sync
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0repair-cloud-sync.ps1"
echo.
pause
