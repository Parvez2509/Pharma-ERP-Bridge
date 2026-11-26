@echo off
setlocal
cd /d "%~dp0"

if not exist ".env" (
  if exist ".env.example" copy /Y ".env.example" ".env" >nul
  echo Configure .env first ^(Supabase keys + APP_ORIGIN^), then run Install Autostart.bat
  pause
  exit /b 1
)

set "WAIT_ARGS=-Quiet"

REM Start Local Bridge silently if port 5000 is not already listening
powershell -NoProfile -WindowStyle Hidden -ExecutionPolicy Bypass -Command ^
  "try { $c = New-Object Net.Sockets.TcpClient('127.0.0.1', 5000); $c.Close(); exit 0 } catch { exit 1 }"
if errorlevel 1 (
  if exist "start-silent.vbs" (
    wscript.exe "%~dp0start-silent.vbs"
    set "BRIDGE_STARTED=1"
    set "WAIT_ARGS="
  ) else (
    echo Local Bridge is not running. Start it with Install Autostart.bat or Start Local Bridge.bat
    pause
    exit /b 1
  )
)

REM Wait until ready; also pull latest UI from Vercel (APP_ORIGIN) when online.
if exist "%~dp0wait-for-bridge.ps1" (
  powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0wait-for-bridge.ps1" %WAIT_ARGS% -RefreshUi
  if errorlevel 1 (
    echo.
    echo The app is not ready yet - see the message above.
    pause
    exit /b 1
  )
) else (
  if "%BRIDGE_STARTED%"=="1" timeout /t 3 /nobreak >nul
  powershell -NoProfile -WindowStyle Hidden -ExecutionPolicy Bypass -Command ^
    "try { Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:5000/api/ui-refresh?force=1' -TimeoutSec 5 | Out-Null } catch {}"
}

REM Open login — signed-out users stay on login; signed-in users continue in-app.
REM Avoids landing on /dashboard when that page is hidden for the user.
start "" "http://127.0.0.1:5000/login"
exit /b 0
