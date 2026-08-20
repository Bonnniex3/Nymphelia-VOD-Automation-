@echo off
REM Stops ALL channels' background tasks. Will NOT auto-restart until you
REM either run resume.bat or log out and back in.
powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "Get-ScheduledTask -TaskName 'VOD-*' | ForEach-Object { try { Stop-ScheduledTask -TaskName $_.TaskName -ErrorAction Stop; Disable-ScheduledTask -TaskName $_.TaskName | Out-Null; Write-Host ('PAUSED: ' + $_.TaskName) -ForegroundColor Yellow } catch { Write-Host ('Could not stop: ' + $_.TaskName + ' - ' + $_.Exception.Message) -ForegroundColor Red } }"
echo.
echo All tasks paused. Run resume.bat to start them again.
pause
