# Removes the scheduled tasks for every channel. Does NOT delete config or
# recordings.
$patterns = @('VOD-*', 'NympheliaVOD-*')   # current + legacy naming
$found = $false
foreach ($p in $patterns) {
    Get-ScheduledTask -TaskName $p -ErrorAction SilentlyContinue | ForEach-Object {
        $found = $true
        $n = $_.TaskName
        try { Stop-ScheduledTask       -TaskName $n -ErrorAction SilentlyContinue } catch {}
        try { Unregister-ScheduledTask -TaskName $n -Confirm:$false -ErrorAction Stop
              Write-Host "Removed: $n" -ForegroundColor Green
        } catch {
              Write-Host "Could not remove: $n - $($_.Exception.Message)" -ForegroundColor Yellow
        }
    }
}
if (-not $found) { Write-Host "No VOD automation tasks found." -ForegroundColor Yellow }
