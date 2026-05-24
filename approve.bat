@echo off
REM Interactive approval: pick a pending file, pick a collection, ship it.
powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "$cfg = Get-Content '%~dp0config.json' -Raw | ConvertFrom-Json;" ^
  "$files = @(Get-ChildItem (Join-Path $cfg.paths.pending '*.mp4') -ErrorAction SilentlyContinue | Sort-Object LastWriteTime);" ^
  "if ($files.Count -eq 0) { Write-Host 'Nothing pending.' -ForegroundColor Yellow; exit 0 };" ^
  "Write-Host '';" ^
  "Write-Host 'Pending files:' -ForegroundColor Cyan;" ^
  "for ($i=0; $i -lt $files.Count; $i++) { Write-Host ('  [' + ($i+1) + '] ' + $files[$i].Name) };" ^
  "Write-Host '';" ^
  "$pick = Read-Host 'Pick a number (Enter for 1)';" ^
  "if ([string]::IsNullOrWhiteSpace($pick)) { $pick = 1 };" ^
  "$pick = [int]$pick;" ^
  "if ($pick -lt 1 -or $pick -gt $files.Count) { Write-Host 'Invalid pick.' -ForegroundColor Red; exit 1 };" ^
  "$file = $files[$pick - 1];" ^
  "Write-Host '';" ^
  "Write-Host 'Collections:' -ForegroundColor Cyan;" ^
  "$cols = @($cfg.collections.PSObject.Properties.Name);" ^
  "for ($i=0; $i -lt $cols.Count; $i++) { Write-Host ('  [' + ($i+1) + '] ' + $cols[$i] + '  ->  ' + $cfg.collections.($cols[$i])) };" ^
  "$pickC = Read-Host 'Collection number';" ^
  "$pickC = [int]$pickC;" ^
  "if ($pickC -lt 1 -or $pickC -gt $cols.Count) { Write-Host 'Invalid collection.' -ForegroundColor Red; exit 1 };" ^
  "$col = $cols[$pickC - 1];" ^
  "$dest = Join-Path (Join-Path $cfg.paths.approved $col) $file.Name;" ^
  "Move-Item -LiteralPath $file.FullName -Destination $dest -Force;" ^
  "Write-Host ('APPROVED to ' + $col + ': ' + $file.Name) -ForegroundColor Green"
pause
