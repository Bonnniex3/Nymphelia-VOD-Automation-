# Bulk download past Twitch VODs as proper MP4s, ready to upload to IA.
# Uses streamlink + ffmpeg remux (same pipeline as the live recorder).
#
# Input modes:
#   1. Interactive   - run with no args, prompts for entries one at a time
#   2. From file     - run with -InputFile path\to\list.txt
#
# File format (one entry per line):
#   URL_OR_ID                      <- date defaults to today
#   URL_OR_ID | M-D-YY             <- explicit override
#
# Examples:
#   https://www.twitch.tv/videos/2234567890 | 5-12-26
#   2234567890 | 5-13-26
#   2234567890                      <- uses today's date
#   # comments lines starting with # are ignored
#
# Output:
#   C:\Users\bonni\Videos\archive\[M-D-YY] nymphelia - <stream title>.mp4
#
# Filenames match the same pattern fetch-vods.js parses, so if you ever
# drop these into C:\vods\pending\ they'll flow through the normal pipeline.

param(
    [string] $InputFile,
    [string] $Channel
)

. "$PSScriptRoot\lib\common.ps1"
$cfg = Get-Config -Channel $Channel

$OUTPUT_DIR = "C:\Users\bonni\Videos\archive"
$CHANNEL    = $cfg.channel   # e.g. "nymphelia" / "Minorikyun"

if (-not (Test-Path -LiteralPath $OUTPUT_DIR)) {
    New-Item -ItemType Directory -Path $OUTPUT_DIR -Force | Out-Null
    Write-Host "Created output folder: $OUTPUT_DIR" -ForegroundColor Gray
}

function Read-Entries {
    param([string] $File)
    $entries = @()

    if ($File) {
        if (-not (Test-Path -LiteralPath $File)) {
            Write-Host "Input file not found: $File" -ForegroundColor Red
            return @()
        }
        foreach ($line in (Get-Content -LiteralPath $File)) {
            $line = $line.Trim()
            if (-not $line -or $line.StartsWith('#')) { continue }
            $parts = $line.Split('|', 2)
            $url   = $parts[0].Trim()
            $date  = if ($parts.Count -ge 2) { $parts[1].Trim() } else { '' }
            $entries += [PSCustomObject]@{ url = $url; date = $date }
        }
    } else {
        Write-Host ""
        Write-Host "Interactive mode. Enter one VOD at a time."           -ForegroundColor Cyan
        Write-Host "Empty input (or 'q') starts the download queue."     -ForegroundColor Gray
        Write-Host ""
        while ($true) {
            $url = Read-Host "VOD URL or ID (Enter to finish)"
            if (-not $url -or $url -eq 'q') { break }
            $date = Read-Host "Date M-D-YY (Enter for today)"
            if (-not $date) { $date = Get-Date -Format 'M-d-yy' }
            $entries += [PSCustomObject]@{ url = $url; date = $date }
        }
    }
    return $entries
}

function Resolve-Url {
    param([string] $entry)
    if ($entry -match '^\d+$') {
        return "https://www.twitch.tv/videos/$entry"
    }
    if ($entry -match 'twitch\.tv') {
        return $entry
    }
    return $null
}

function Sanitize-Date {
    param([string] $date)
    if ($date -match '^\d{1,2}-\d{1,2}-\d{2}$') { return $date }
    if ($date -match '^(\d{4})-(\d{2})-(\d{2})$') {
        return ('{0}-{1}-{2}' -f [int]$matches[2], [int]$matches[3], ($matches[1].Substring(2)))
    }
    return $null
}

# ---------- main ----------

$entries = Read-Entries -File $InputFile
if ($entries.Count -eq 0) {
    Write-Host "No entries. Exiting." -ForegroundColor Yellow
    return
}

Write-Host ""
Write-Host "Will process $($entries.Count) VOD(s) -> $OUTPUT_DIR" -ForegroundColor Cyan
Write-Host ""

$ok = 0; $fail = 0
$idx = 0
foreach ($e in $entries) {
    $idx++
    $url = Resolve-Url -entry $e.url
    if (-not $url) {
        Write-Host "[$idx/$($entries.Count)] SKIP (unrecognized): $($e.url)" -ForegroundColor Yellow
        $fail++
        continue
    }
    $date = if ($e.date) { Sanitize-Date $e.date } else { Get-Date -Format 'M-d-yy' }
    if (-not $date) {
        Write-Host "[$idx/$($entries.Count)] SKIP (bad date '$($e.date)'): $url" -ForegroundColor Yellow
        $fail++
        continue
    }

    Write-Host ""
    Write-Host "[$idx/$($entries.Count)] === $url   [$date] ===" -ForegroundColor Cyan

    # Snapshot existing .ts files so we can identify the new one streamlink writes
    $beforeTs = @{}
    Get-ChildItem -LiteralPath $OUTPUT_DIR -Filter '*.ts' -File -ErrorAction SilentlyContinue |
        ForEach-Object { $beforeTs[$_.FullName] = $true }

    $tsTemplate = Join-Path $OUTPUT_DIR "[$date] $CHANNEL - {title}.ts"
    $slArgs = @(
        '--twitch-disable-ads'
        '--output', $tsTemplate
        $url
        'best'
    )

    Write-Host "Downloading..." -ForegroundColor Gray
    & $cfg.streamlink.exe @slArgs
    if ($LASTEXITCODE -ne 0) {
        Write-Host "streamlink exited $LASTEXITCODE. Skipping." -ForegroundColor Red
        $fail++
        continue
    }

    # Find the .ts streamlink just created
    $ts = Get-ChildItem -LiteralPath $OUTPUT_DIR -Filter '*.ts' -File |
          Where-Object { -not $beforeTs.ContainsKey($_.FullName) } |
          Sort-Object LastWriteTime -Descending |
          Select-Object -First 1

    if (-not $ts) {
        Write-Host "Could not find new .ts file in $OUTPUT_DIR. Skipping remux." -ForegroundColor Red
        $fail++
        continue
    }

    Write-Host "Remuxing $($ts.Name) -> .mp4..." -ForegroundColor Gray
    $mp4Path = Join-Path $OUTPUT_DIR ([System.IO.Path]::GetFileNameWithoutExtension($ts.Name) + '.mp4')
    $okRemux = Invoke-Remux -InputPath $ts.FullName -OutputPath $mp4Path -FfmpegExe $cfg.ffmpegExe
    if (-not $okRemux) {
        Write-Host "Remux failed. .ts kept at $($ts.FullName)" -ForegroundColor Red
        $fail++
        continue
    }
    try { Remove-Item -LiteralPath $ts.FullName -Force } catch {}
    Write-Host "DONE -> $mp4Path" -ForegroundColor Green
    $ok++

    # ---- Chat replay (gated on chatReplay; no-op for other channels) ----
    if ($cfg.chatReplay) {
        $twitchId = if ($url -match '/videos/(\d+)') { $matches[1] } else { $null }
        if ($twitchId) {
            $stem = [System.IO.Path]::GetFileNameWithoutExtension($mp4Path)
            Write-Host "  ingesting chat for VOD $twitchId ..." -ForegroundColor Gray
            Invoke-ChatIngest -Config $cfg -TwitchId $twitchId   # chat now; link created at upload
            Save-PendingLink -Stem $stem -TwitchId $twitchId
        }
    }
}

Write-Host ""
Write-Host "===================="                  -ForegroundColor Cyan
Write-Host "Finished. OK: $ok    Failed: $fail"    -ForegroundColor Cyan
Write-Host "===================="                  -ForegroundColor Cyan
