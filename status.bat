@echo off
REM Quick status check.
powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "Get-ScheduledTask -TaskName 'NympheliaVOD-*' | Select-Object TaskName,State | Format-Table -AutoSize;" ^
  "Write-Host '';" ^
  "Write-Host 'Pending review:' -ForegroundColor Cyan;" ^
  "$cfg = Get-Content '%~dp0config.json' -Raw | ConvertFrom-Json;" ^
  "Get-ChildItem (Join-Path $cfg.paths.pending '*.mp4') -ErrorAction SilentlyContinue | Select-Object Name,LastWriteTime,@{N='SizeGB';E={[math]::Round($_.Length/1GB,2)}} | Format-Table -AutoSize;" ^
  "Write-Host 'In-flight (uploading):' -ForegroundColor Cyan;" ^
  "Get-ChildItem (Join-Path $cfg.paths.approved '*.mp4') -ErrorAction SilentlyContinue | Select-Object Name,LastWriteTime,@{N='SizeGB';E={[math]::Round($_.Length/1GB,2)}} | Format-Table -AutoSize"
pause
