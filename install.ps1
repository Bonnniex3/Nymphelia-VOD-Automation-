# One-time setup: registers the background scripts as Windows Scheduled Tasks
# that run at user logon. Uses Register-ScheduledTask (modern API) so it works
# without admin for current-user tasks.
#
# Per channel in config.json it registers either:
#   - the normal pipeline  (Recorder / IntakeWatcher / UploadWatcher), or
#   - just a ChatLinkWatcher, if the channel has  "externalUpload": true
#     (recording + uploading are handled elsewhere; we only link chat).
#
#     powershell -ExecutionPolicy Bypass -File .\install.ps1
#     powershell -ExecutionPolicy Bypass -File .\install.ps1 -Channel minorikyun
#
# Re-run any time you add a channel or edit a script; it re-registers cleanly.
# Pass -Channel <key> to reinstall just that channel's tasks and leave every
# other channel's running tasks (e.g. a live recorder) untouched.

param([string] $Channel)

. "$PSScriptRoot\lib\common.ps1"

$raw = Get-Content (Join-Path $PSScriptRoot 'config.json') -Raw | ConvertFrom-Json

# Channels to install. New-style config has a 'channels' map; fall back to a
# single unnamed channel for a legacy flat config.
if ($raw.channels) {
    $allKeys = @($raw.channels.PSObject.Properties.Name)
} else {
    $allKeys = @('')   # legacy: Get-Config ignores the empty channel
}

$scoped = [bool]$Channel
if ($scoped) {
    if ($allKeys -notcontains $Channel) {
        throw "Channel '$Channel' not found under 'channels' in config.json"
    }
    $channelKeys = @($Channel)
    Write-Host "Scoped install: only channel '$Channel' (other channels left running)." -ForegroundColor Cyan
} else {
    $channelKeys = $allKeys
}

# The stages (scheduled tasks) a given channel gets.
function Get-StagesFor {
    param($ChannelObj)
    if ([bool]$ChannelObj.externalUpload) {
        # Recording + uploading handled externally; only keep chat linked.
        return @(
            @{ Suffix = 'ChatLinkWatcher'; Script = 'chat-link-watcher.ps1' }
        )
    }
    if ([bool]$ChannelObj.syncFromTwitch) {
        # Not live-recorded: a sync watcher pulls saved Twitch VODs into incoming\
        # instead of a recorder; intake + upload then run as normal.
        return @(
            @{ Suffix = 'VodSync';        Script = 'vod-sync-watcher.ps1' }
            @{ Suffix = 'IntakeWatcher';  Script = 'intake-watcher.ps1' }
            @{ Suffix = 'UploadWatcher';  Script = 'upload-watcher.ps1' }
        )
    }
    return @(
        @{ Suffix = 'Recorder';       Script = 'recorder.ps1' }
        @{ Suffix = 'IntakeWatcher';  Script = 'intake-watcher.ps1' }
        @{ Suffix = 'UploadWatcher';  Script = 'upload-watcher.ps1' }
    )
}

$user = "$env:USERDOMAIN\$env:USERNAME"

# --- Clean slate ---------------------------------------------------------
# Stop the tasks we're about to touch so their process trees exit. Scoped
# installs only touch the one channel's tasks so other channels keep running.
$stopPatterns = if ($scoped) { @("VOD-$Channel-*") } else { @('VOD-*','NympheliaVOD-*') }
Get-ScheduledTask -TaskName $stopPatterns -ErrorAction SilentlyContinue |
    ForEach-Object { try { Stop-ScheduledTask -TaskName $_.TaskName -ErrorAction SilentlyContinue } catch {} }

# Unregistering a task does NOT reliably kill an instance that is already
# running, so also terminate any lingering watcher processes by command line.
# Without this, each re-run leaves the previous generation orphaned and we end
# up with duplicate recorders/uploaders fighting over the same files. A scoped
# install narrows this to processes whose command line names this channel so a
# live recorder on another channel is never killed.
$watcherRe = 'recorder\.ps1|intake-watcher\.ps1|upload-watcher\.ps1|chat-link-watcher\.ps1|vod-sync-watcher\.ps1|run-hidden\.vbs'
Get-CimInstance Win32_Process -Filter "Name='powershell.exe' OR Name='wscript.exe'" -ErrorAction SilentlyContinue |
    Where-Object {
        $_.CommandLine -and $_.CommandLine -match $watcherRe -and
        (-not $scoped -or $_.CommandLine -match ('\b' + [regex]::Escape($Channel) + '\b'))
    } |
    ForEach-Object {
        Write-Host "Stopping stale watcher PID $($_.ProcessId)" -ForegroundColor DarkGray
        try { Stop-Process -Id $_.ProcessId -Force -ErrorAction Stop } catch {}
    }
# Their streamlink children may be orphaned; clear them (recorders respawn them).
# For a scoped install, only kill streamlink instances recording THIS channel.
if ($scoped) {
    $handle = if ($Channel) { [string]$raw.channels.$Channel.channel } else { '' }
    if ($handle) {
        Get-CimInstance Win32_Process -Filter "Name='streamlink.exe'" -ErrorAction SilentlyContinue |
            Where-Object { $_.CommandLine -and $_.CommandLine -match ('/' + [regex]::Escape($handle) + '\b') } |
            ForEach-Object { try { Stop-Process -Id $_.ProcessId -Force -ErrorAction Stop } catch {} }
    }
} else {
    Get-Process streamlink -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
    # Clean up tasks from the old single-channel naming scheme so we don't end up
    # running two recorders for the same channel.
    Get-ScheduledTask -TaskName 'NympheliaVOD-*' -ErrorAction SilentlyContinue | ForEach-Object {
        Write-Host "Removing legacy task: $($_.TaskName)" -ForegroundColor DarkGray
        Unregister-ScheduledTask -TaskName $_.TaskName -Confirm:$false -ErrorAction SilentlyContinue
    }
}

foreach ($chKey in $channelKeys) {
    $prefix = if ($chKey) { "VOD-$chKey" } else { 'VOD' }
    $chObj  = if ($chKey) { $raw.channels.$chKey } else { $raw }
    $stages = Get-StagesFor -ChannelObj $chObj

    Write-Host ""
    Write-Host "=== Channel: $(if ($chKey) { $chKey } else { '(default)' }) ===" -ForegroundColor Cyan

    # Remove every existing task for this channel first, so stages that no longer
    # apply (e.g. a Recorder after switching to externalUpload) are cleaned out
    # rather than left behind, stopped.
    Get-ScheduledTask -TaskName "$prefix-*" -ErrorAction SilentlyContinue | ForEach-Object {
        Unregister-ScheduledTask -TaskName $_.TaskName -Confirm:$false -ErrorAction SilentlyContinue
    }

    # Make sure this channel's folders + collection subfolders exist up front.
    Ensure-Folders -Config (Get-Config -Channel $chKey)

    foreach ($s in $stages) {
        $taskName   = "$prefix-$($s.Suffix)"
        $scriptPath = Join-Path $PSScriptRoot $s.Script
        Write-Host "Registering: $taskName -> $($s.Script)"

        # Launch via a hidden VBScript wrapper so no console window ever appears
        # - not even a brief flash. wscript has no window of its own and starts
        # PowerShell hidden; it waits, so the task stays Running and remains
        # controllable by Stop/Start-ScheduledTask (pause.bat / resume.bat).
        $vbs     = Join-Path $PSScriptRoot 'run-hidden.vbs'
        $argLine = "`"$vbs`" `"$scriptPath`""
        if ($chKey) { $argLine += " $chKey" }

        $action = New-ScheduledTaskAction -Execute 'wscript.exe' -Argument $argLine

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
                -TaskName $taskName `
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
            Start-ScheduledTask -TaskName $taskName
            Write-Host "  started" -ForegroundColor Green
        } catch {
            Write-Host "  could not start now: $($_.Exception.Message)" -ForegroundColor Yellow
        }
    }
}

Write-Host ""
Write-Host "Done. Background tasks installed for: $($channelKeys -join ', ')"
Write-Host ""
Write-Host "Workflow:"
Write-Host "  - Live channels: streamlink records to that channel's incoming\ folder."
Write-Host "  - Sync channels (syncFromTwitch): the vod-sync watcher pulls saved Twitch"
Write-Host "    VODs the site is missing into incoming\ instead of recording live."
Write-Host "  - Manual-review channels: file lands in pending\, Explorer opens;"
Write-Host "    approve into approved\<collection>\."
Write-Host "  - autoApprove channels: file goes straight to approved\ and uploads."
Write-Host "  - upload-watcher uploads to IA, fires the Vercel hook, archives locally."
Write-Host "  - externalUpload channels: no record/upload here; the chat-link watcher"
Write-Host "    scans IA for VODs uploaded elsewhere and links their chat."
Write-Host ""
Write-Host "Logs:   $($PSScriptRoot)\logs\   (channel shown in each line)"
Write-Host "Status: Get-ScheduledTask -TaskName 'VOD-*' | Select TaskName,State"
