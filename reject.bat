@echo off
REM Moves the OLDEST file in pending\ to rejected\.
powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "$cfg = Get-Content '%~dp0config.json' -Raw | ConvertFrom-Json;" ^
  "$f = Get-ChildItem (Join-Path $cfg.paths.pending '*.mp4') -ErrorAction SilentlyContinue | Sort-Object LastWriteTime | Select-Object -First 1;" ^
  "if (-not $f) { Write-Host 'Nothing pending.'; exit 0 };" ^
  "Move-Item -LiteralPath $f.FullName -Destination $cfg.paths.rejected -Force;" ^
  "Write-Host ('REJECTED: ' + $f.Name)"
pause
