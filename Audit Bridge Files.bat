@echo off
setlocal
cd /d "%~dp0"
title Pharma ERP — Audit bridge files (read-only)
echo.
echo Compares this folder to GitHub manifest — does not change anything.
echo.
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0audit-bridge-files.ps1" -Online %*
set "RC=%ERRORLEVEL%"
echo.
if "%RC%"=="0" (
  echo Audit finished — see OK/WARN lines above ^(files, presence, live API^).
) else if "%RC%"=="1" (
  echo Some tracked files are missing or outdated — update from your IT zip or GitHub.
) else (
  echo Audit could not run — check internet or copy bridge-audit-manifest.json here.
)
echo.
pause
exit /b %RC%