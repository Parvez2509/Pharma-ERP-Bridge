@echo off
setlocal
cd /d "%~dp0"
title Pharma ERP — Counter one-time cloud pull
echo Counter staff: run this ONCE on a new PC, after wipe, or when masters are missing.
echo Normal daily billing should stay on "Local only (fast)" — no routine pull.
echo.
call "%~dp0Fix Cloud Sync.bat"