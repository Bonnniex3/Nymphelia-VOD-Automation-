@echo off
REM Stops all three NympheliaVOD background tasks. Will NOT auto-restart until
REM you either run resume.bat or log out and back in.
powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "Get-ScheduledTask -TaskName 'NympheliaVOD-*' | ForEach-Object { try { Stop-ScheduledTask -TaskName $_.TaskName -ErrorAction Stop; Disable-ScheduledTask -TaskName $_.TaskName | Out-Null; Write-Host ('PAUSED: ' + $_.TaskName) -ForegroundColor Yellow } catch { Write-Host ('Could not stop: ' + $_.TaskName + ' - ' + $_.Exception.Message) -ForegroundColor Red } }"
echo.
echo All tasks paused. Run resume.bat to start them again.
pause
