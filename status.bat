@echo off
REM Quick status check across all channels.
powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "Get-ScheduledTask -TaskName 'VOD-*' -ErrorAction SilentlyContinue | Select-Object TaskName,State | Sort-Object TaskName | Format-Table -AutoSize;" ^
  "$cfg = Get-Content '%~dp0config.json' -Raw | ConvertFrom-Json;" ^
  "foreach ($p in $cfg.channels.PSObject.Properties) {" ^
  "  $ch = $p.Value;" ^
  "  Write-Host '';" ^
  "  Write-Host ('=== ' + $p.Name + ' ===') -ForegroundColor Cyan;" ^
  "  if (-not $ch.autoApprove) {" ^
  "    Write-Host 'Pending review:' -ForegroundColor Yellow;" ^
  "    Get-ChildItem (Join-Path $ch.paths.pending '*.mp4') -ErrorAction SilentlyContinue | Select-Object Name,LastWriteTime,@{N='SizeGB';E={[math]::Round($_.Length/1GB,2)}} | Format-Table -AutoSize;" ^
  "  }" ^
  "  Write-Host 'In-flight (uploading):' -ForegroundColor Yellow;" ^
  "  Get-ChildItem (Join-Path $ch.paths.approved '*.mp4') -Recurse -ErrorAction SilentlyContinue | Select-Object Name,LastWriteTime,@{N='SizeGB';E={[math]::Round($_.Length/1GB,2)}} | Format-Table -AutoSize;" ^
  "}"
pause
