# Stage 1: Records Twitch streams via streamlink.
# Streamlink polls Twitch internally (--retry-streams), so this script is mostly
# a watchdog that restarts streamlink if it ever exits.

. "$PSScriptRoot\lib\common.ps1"

$cfg = Get-Config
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
