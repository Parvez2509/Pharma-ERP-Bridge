@echo off
setlocal
set "LINK=%APPDATA%\Microsoft\Windows\Start Menu\Programs\Startup\PharmaLocalBridge.lnk"

if exist "%LINK%" (
  del /F /Q "%LINK%"
  echo Removed Windows Startup shortcut.
) else (
  echo No Startup shortcut found ^(already removed^).
)

echo.
echo Note: this does not stop a bridge that is already running.
echo To stop it, run "Stop Local Bridge.bat" or end LocalBridge.exe in Task Manager.
echo.
pause
