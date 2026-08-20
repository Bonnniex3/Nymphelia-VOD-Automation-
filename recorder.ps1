# Stage 1: Records Twitch streams via streamlink.
# Streamlink polls Twitch internally (--retry-streams), so this script is mostly
# a watchdog that restarts streamlink if it ever exits.
#
#   -Channel <key>  which channel block in config.json to record.
#                   Defaults to config.defaultChannel.

param([string] $Channel)

. "$PSScriptRoot\lib\common.ps1"

$cfg = Get-Config -Channel $Channel
Set-LogContext -Channel $cfg.channelKey

# Only one recorder per channel - a duplicate would run a second streamlink
# writing to the same file. Keep $instanceLock referenced for the whole run.
$instanceLock = Enter-SingleInstance -Name "$($cfg.channelKey)-recorder"
if (-not $instanceLock) {
    Write-Log "Another recorder for '$($cfg.channelKey)' is already running; this instance exits." -Tag 'recorder' -Level WARN
    exit
}

Ensure-Folders -Config $cfg

$channelUrl = "twitch.tv/$($cfg.channel)"
$outTemplate = Join-Path $cfg.paths.incoming $cfg.streamlink.outputTemplate

Write-Log "Recorder starting for $channelUrl" -Tag 'recorder'
Write-Log "Output template: $outTemplate"     -Tag 'recorder'

while ($true) {
    $args = @()
    $args += $cfg.streamlink.extraArgs
    $args += @('--output', $outTemplate, $channelUrl, $cfg.streamlink.quality)

    $exe = $cfg.streamlink.exe
    Write-Log "Launching: $exe $($args -join ' ')" -Tag 'recorder'
    try {
        & $exe @args
        $exit = $LASTEXITCODE
        Write-Log "streamlink exited (code $exit)" -Tag 'recorder'
    } catch {
        Write-Log "streamlink threw: $($_.Exception.Message). Is '$exe' on PATH or set 'streamlink.exe' to a full path in config.json?" -Tag 'recorder' -Level ERROR
    }

    Start-Sleep -Seconds 30
}
