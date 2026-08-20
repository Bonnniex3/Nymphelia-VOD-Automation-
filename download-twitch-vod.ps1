# Manually download a past Twitch VOD via streamlink. The file lands in
# incoming\ and flows through the normal pipeline (intake -> pending ->
# approved -> upload -> deploy).
#
# Run via the .bat wrapper or directly.
#
#   -Channel <key>  which channel's incoming\ folder to drop into (and whose
#                   name goes in the filename). Defaults to config.defaultChannel.

param([string] $Channel)

. "$PSScriptRoot\lib\common.ps1"
$cfg = Get-Config -Channel $Channel

Write-Host ""
Write-Host "===== Manual Twitch VOD downloader =====" -ForegroundColor Cyan
Write-Host ""

$input = Read-Host "Twitch VOD URL or just the ID (e.g. 2234567890)"
if ([string]::IsNullOrWhiteSpace($input)) {
    Write-Host "No input provided. Cancelled." -ForegroundColor Yellow
    return
}

# Accept either a full URL or just an ID
if ($input -match '^\d+$') {
    $url = "https://www.twitch.tv/videos/$input"
} elseif ($input -match 'twitch\.tv') {
    $url = $input
} else {
    Write-Host "Doesn't look like a Twitch VOD URL or ID." -ForegroundColor Red
    return
}

Write-Host ""
Write-Host "URL: $url"
Write-Host ""

# Date override (used for the [M-D-YY] prefix that fetch-vods.js parses)
$today = Get-Date -Format 'M-d-yy'
$date  = Read-Host "Date for filename, M-D-YY format (Enter for today: $today)"
if ([string]::IsNullOrWhiteSpace($date)) { $date = $today }

if ($date -notmatch '^\d{1,2}-\d{1,2}-\d{2}$') {
    Write-Host "Date '$date' isn't in M-D-YY format. Cancelled." -ForegroundColor Red
    return
}

# Build the output path. {title} is left literal so streamlink fills it in.
$template = Join-Path $cfg.paths.incoming "[$date] $($cfg.channel) - {title}.mp4"

Write-Host ""
Write-Host "Output template: $template" -ForegroundColor Gray
Write-Host "Starting download (streamlink will show progress below)..." -ForegroundColor Cyan
Write-Host ""

$exe  = $cfg.streamlink.exe
$args = @('--twitch-disable-ads', '--output', $template, $url, $cfg.streamlink.quality)

& $exe @args
$rc = $LASTEXITCODE

Write-Host ""
if ($rc -eq 0) {
    Write-Host "Download complete." -ForegroundColor Green

    # ---- Chat replay (gated on chatReplay; no-op for other channels) ----
    if ($cfg.chatReplay) {
        $twitchId = if ($url -match '/videos/(\d+)') { $matches[1] } else { $null }
        $newFile  = Get-ChildItem -LiteralPath $cfg.paths.incoming -Filter '*.mp4' -File -ErrorAction SilentlyContinue |
                    Where-Object { $_.Name.StartsWith("[$date] ") } |
                    Sort-Object LastWriteTime -Descending | Select-Object -First 1
        if ($twitchId -and $newFile) {
            $stem = [System.IO.Path]::GetFileNameWithoutExtension($newFile.Name)
            Write-Host ""
            Write-Host "Ingesting chat for VOD $twitchId ..." -ForegroundColor Cyan
            Invoke-ChatIngest -Config $cfg -TwitchId $twitchId   # chat now; link created at upload
            Save-PendingLink -Stem $stem -TwitchId $twitchId
            Write-Host "Chat stored; it'll link automatically when this VOD uploads." -ForegroundColor Green
        }
    }

    Write-Host ""
    Write-Host "The intake watcher will detect it within ~30 seconds. Review channels"
    Write-Host "move it to pending\ (approve via approve*.bat or drag into approved\);"
    Write-Host "autoApprove channels upload it automatically."
} else {
    Write-Host "streamlink exited with code $rc." -ForegroundColor Red
    Write-Host "Common causes: VOD is sub-only, VOD has been deleted, network issue."
}
