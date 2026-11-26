@echo off
cd /d "%~dp0"
if not exist ".env" (
  if exist ".env.example" copy /Y ".env.example" ".env" >nul
  echo Configure .env with Supabase keys, then run this again.
  pause
  exit /b 1
)
echo Starting Pharma ERP Local Bridge on http://127.0.0.1:5000
echo (For silent background + login autostart, use "Install Autostart.bat")
"%~dp0LocalBridge.exe" "%~dp0server.js"
pause
