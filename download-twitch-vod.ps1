# Manually download a past Twitch VOD via streamlink. The file lands in
# incoming\ and flows through the normal pipeline (intake -> pending ->
# approved -> upload -> deploy).
#
# Run via the .bat wrapper or directly.

. "$PSScriptRoot\lib\common.ps1"
$cfg = Get-Config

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
$template = Join-Path $cfg.paths.incoming "[$date] nymphelia - {title}.mp4"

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
    Write-Host ""
    Write-Host "The intake watcher will detect it within ~30 seconds and move it"
    Write-Host "to pending\. Then approve via approve-asmr.bat / approve-gaming.bat"
    Write-Host "or by dragging into approved\<collection>\."
} else {
    Write-Host "streamlink exited with code $rc." -ForegroundColor Red
    Write-Host "Common causes: VOD is sub-only, VOD has been deleted, network issue."
}
