@echo off
REM Re-enables and starts ALL channels' background tasks.
powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "Get-ScheduledTask -TaskName 'VOD-*' | ForEach-Object { try { Enable-ScheduledTask -TaskName $_.TaskName | Out-Null; Start-ScheduledTask -TaskName $_.TaskName; Write-Host ('RUNNING: ' + $_.TaskName) -ForegroundColor Green } catch { Write-Host ('Could not start: ' + $_.TaskName + ' - ' + $_.Exception.Message) -ForegroundColor Red } }"
echo.
echo All tasks resumed.
pause
