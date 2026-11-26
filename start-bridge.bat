@echo off
cd /d "%~dp0"
if not exist ".env" (
  if exist "..\.env.local" copy /Y "..\.env.local" ".env" >nul
)
if not exist "node_modules" call npm install
node server.js
pause
