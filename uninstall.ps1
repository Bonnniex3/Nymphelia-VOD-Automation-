# Removes the scheduled tasks. Does NOT delete config or recordings.
$names = @(
    'NympheliaVOD-Recorder',
    'NympheliaVOD-IntakeWatcher',
    'NympheliaVOD-UploadWatcher'
)
foreach ($n in $names) {
    try { Stop-ScheduledTask        -TaskName $n -ErrorAction SilentlyContinue } catch {}
    try { Unregister-ScheduledTask  -TaskName $n -Confirm:$false -ErrorAction Stop
          Write-Host "Removed: $n" -ForegroundColor Green
    } catch {
          Write-Host "Not found: $n" -ForegroundColor Yellow
    }
}
