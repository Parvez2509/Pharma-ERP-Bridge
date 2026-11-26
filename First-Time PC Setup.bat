@echo off
setlocal
cd /d "%~dp0"
echo Pharma ERP — first-time PC setup (online required)
echo.
echo This runs Install Autostart, waits for UI + data download, then opens the local app.
echo.
call "%~dp0Install Autostart.bat"
