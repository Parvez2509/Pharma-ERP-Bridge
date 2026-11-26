@echo off
setlocal
cd /d "%~dp0"
title Pharma ERP — Push to Cloud (changes only)
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0push-cloud-sync.ps1"
echo.
pause