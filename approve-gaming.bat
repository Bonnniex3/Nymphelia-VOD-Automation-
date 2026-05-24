@echo off
REM One-click: send the OLDEST pending file to the gaming collection.
powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "$cfg = Get-Content '%~dp0config.json' -Raw | ConvertFrom-Json;" ^
  "$f = Get-ChildItem (Join-Path $cfg.paths.pending '*.mp4') -ErrorAction SilentlyContinue | Sort-Object LastWriteTime | Select-Object -First 1;" ^
  "if (-not $f) { Write-Host 'Nothing pending.' -ForegroundColor Yellow; exit 0 };" ^
  "$dest = Join-Path (Join-Path $cfg.paths.approved 'gaming') $f.Name;" ^
  "Move-Item -LiteralPath $f.FullName -Destination $dest -Force;" ^
  "Write-Host ('APPROVED -> gaming: ' + $f.Name) -ForegroundColor Green"
pause
