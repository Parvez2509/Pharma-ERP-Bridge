@echo off
setlocal
chcp 65001 >nul
title Local Bridge Monitor
cd /d "%~dp0"

rem Use node.exe sitting in this folder if present, else the one on PATH
set "NODE=node"
if exist "%~dp0node.exe" set "NODE=%~dp0node.exe"

"%NODE%" -v >nul 2>nul
if errorlevel 1 (
  echo Node.js not found. Put node.exe in this folder or add Node to PATH.
  pause
  exit /b 1
)
if not exist "%~dp0monitor.js" (
  echo monitor.js must be in the same folder as monitor.bat.
  pause
  exit /b 1
)

"%NODE%" -e "require('sqlite3')" >nul 2>nul
if errorlevel 1 (
  echo sqlite3 module failed to load.
  echo Run from the full Pharma ERP bridge folder ^(with node_modules^), not a partial copy.
  echo If this PC was cloned from another PC, run: npm install
  pause
  exit /b 1
)

rem Classic cmd.exe does not redraw ANSI dashboards well — use readable scroll mode
set "MONITOR_OPTS="
if not defined WT_SESSION if not defined ConEmuANSI set "MONITOR_OPTS=--ascii --simple"

rem Options: --port=5000  --interval=2  --all  --once  --nocolor
"%NODE%" "%~dp0monitor.js" %MONITOR_OPTS% %*
set RC=%errorlevel%
if not "%RC%"=="0" (
  echo.
  echo Exit code %RC% ^(0=OK, 1=warnings, 2=critical^). Start Local Bridge first if it shows OFFLINE.
  pause
)
exit /b %RC%
