# One-time setup: registers the three background scripts as Windows Scheduled
# Tasks that run at user logon. Uses Register-ScheduledTask (modern API) so it
# works without admin for current-user tasks.
#
#     powershell -ExecutionPolicy Bypass -File .\install.ps1

. "$PSScriptRoot\lib\common.ps1"

$cfg = Get-Config
Ensure-Folders -Config $cfg

$tasks = @(
    @{ Name = 'NympheliaVOD-Recorder';       Script = 'recorder.ps1' }
    @{ Name = 'NympheliaVOD-IntakeWatcher';  Script = 'intake-watcher.ps1' }
    @{ Name = 'NympheliaVOD-UploadWatcher';  Script = 'upload-watcher.ps1' }
)

$user = "$env:USERDOMAIN\$env:USERNAME"

foreach ($t in $tasks) {
    $scriptPath = Join-Path $PSScriptRoot $t.Script
    Write-Host "Registering: $($t.Name) -> $scriptPath"

    # Best-effort cleanup of any previous version
    Unregister-ScheduledTask -TaskName $t.Name -Confirm:$false -ErrorAction SilentlyContinue

    $action = New-ScheduledTaskAction `
        -Execute 'powershell.exe' `
        -Argument "-NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File `"$scriptPath`""

    $trigger = New-ScheduledTaskTrigger -AtLogOn -User $user

    $settings = New-ScheduledTaskSettingsSet `
        -AllowStartIfOnBatteries `
        -DontStopIfGoingOnBatteries `
        -StartWhenAvailable `
        -RestartCount 5 `
        -RestartInterval (New-TimeSpan -Minutes 1) `
        -ExecutionTimeLimit ([TimeSpan]::Zero)

    $principal = New-ScheduledTaskPrincipal `
        -UserId $user `
        -LogonType Interactive `
        -RunLevel Limited

    try {
        Register-ScheduledTask `
            -TaskName $t.Name `
            -Action $action `
            -Trigger $trigger `
            -Settings $settings `
            -Principal $principal `
            -Force | Out-Null
        Write-Host "  registered" -ForegroundColor Green
    } catch {
        Write-Host "  FAILED: $($_.Exception.Message)" -ForegroundColor Red
        continue
    }

    try {
        Start-ScheduledTask -TaskName $t.Name
        Write-Host "  started" -ForegroundColor Green
    } catch {
        Write-Host "  could not start now: $($_.Exception.Message)" -ForegroundColor Yellow
    }
}

Write-Host ""
Write-Host "Done. Background tasks installed."
Write-Host ""
Write-Host "Folders:"
$cfg.paths.PSObject.Properties | ForEach-Object { Write-Host "  $($_.Name.PadRight(9)) $($_.Value)" }
Write-Host ""
Write-Host "Workflow:"
Write-Host "  1. Streamlink records to incoming\ when Nymphelia goes live."
Write-Host "  2. When the recording ends, file moves to pending\ and Explorer opens."
Write-Host "  3. Drag file from pending\ to approved\  (or run approve.bat)."
Write-Host "     - To skip a leak, drag to rejected\  (or run reject.bat)."
Write-Host "  4. upload-watcher uploads to IA, waits for it to surface, then"
Write-Host "     fires the Vercel deploy hook. File ends up in archived\."
Write-Host ""
Write-Host "Logs:   $($PSScriptRoot)\logs\"
Write-Host "Status: Get-ScheduledTask -TaskName 'NympheliaVOD-*' | Select TaskName,State"
