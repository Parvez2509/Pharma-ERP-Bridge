@echo off
setlocal
echo Stopping Pharma Local Bridge on this PC...

powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "$stopped = 0; Get-CimInstance Win32_Process -Filter \"Name = 'node.exe' OR Name = 'LocalBridge.exe'\" -ErrorAction SilentlyContinue | Where-Object { $_.CommandLine -and ($_.CommandLine -match 'server\.js' -or $_.CommandLine -match 'PharmaLocalBridge' -or $_.CommandLine -match 'local-db-bridge') } | ForEach-Object { Write-Host ('  Stopping PID ' + $_.ProcessId); Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue; $stopped++ }; if ($stopped -eq 0) { Write-Host '  No Local Bridge process found.' } else { Write-Host ('  Stopped ' + $stopped + ' process(es).') }"

echo.
pause
