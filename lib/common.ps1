# Shared helpers: config loading, logging, paths.
# Dot-source from each script:  . "$PSScriptRoot\lib\common.ps1"

# Windows PowerShell 5.1 sometimes negotiates a broken TLS 1.3 handshake in
# scheduled-task context ("Se ha terminado la conexión: Error inesperado de
# envío" from Invoke-RestMethod). Force TLS 1.2 - every API we talk to
# (Twitch GQL, archive.org, Vercel, Supabase) supports it.
try { [Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12 } catch { }

# $PSCommandPath inside this dot-sourced file is always lib\common.ps1,
# regardless of who sourced us. So Root is its parent's parent.
$script:Root       = Split-Path -Parent (Split-Path -Parent $PSCommandPath)
$script:ConfigPath = Join-Path $script:Root 'config.json'
$script:LogDir     = Join-Path $script:Root 'logs'

if (-not (Test-Path $script:LogDir)) {
    New-Item -ItemType Directory -Path $script:LogDir -Force | Out-Null
}

# Which channel this process is running for. Set once at startup via
# Set-LogContext so every log line is tagged with the channel - both channels
# share one daily log file, so this is how you tell their lines apart.
$script:LogChannel = $null
function Set-LogContext {
    param([string] $Channel)
    $script:LogChannel = $Channel
}

function Enter-SingleInstance {
    <#
    Machine-wide single-instance guard. Returns the acquired Mutex if this is
    the only instance for $Name, or $null if another process already holds it.

    The caller MUST keep the returned object referenced for the life of the
    process (assign it to a script variable) so it isn't garbage-collected and
    the lock isn't released early. The OS releases it automatically when the
    process exits - even if it's force-killed - so a crashed watcher never
    blocks its replacement.
    #>
    param([Parameter(Mandatory)] [string] $Name)
    $mutex = New-Object System.Threading.Mutex($false, "Global\VOD-$Name")
    try {
        $acquired = $mutex.WaitOne(0)
    } catch [System.Threading.AbandonedMutexException] {
        # Previous owner died without releasing; WaitOne still transfers
        # ownership to us, so we hold the lock now.
        $acquired = $true
    }
    if (-not $acquired) { return $null }
    return $mutex
}

function Get-Config {
    <#
    Returns a flattened, single-channel view of config.json for the requested
    channel: the channel's own block with the shared top-level settings
    (streamlink exe/quality/args, ffmpeg, poll timings, etc.) grafted on, so
    callers see the same shape the old single-channel config had.

    -Channel <key>  which entry under config.channels to load.
                    Omitted -> config.defaultChannel.

    An old-style flat config (no 'channels' key) is returned as-is for
    backward compatibility.
    #>
    param([string] $Channel)

    $raw = Get-Content $script:ConfigPath -Raw | ConvertFrom-Json

    if (-not $raw.channels) { return $raw }   # legacy flat config

    if ([string]::IsNullOrWhiteSpace($Channel)) { $Channel = $raw.defaultChannel }
    $ch = $raw.channels.$Channel
    if (-not $ch) {
        throw "Channel '$Channel' not found under 'channels' in config.json"
    }

    # streamlink = shared exe/quality/extraArgs + this channel's outputTemplate
    $streamlink = [PSCustomObject]@{
        exe            = $raw.streamlink.exe
        quality        = $raw.streamlink.quality
        extraArgs      = $raw.streamlink.extraArgs
        outputTemplate = $ch.outputTemplate
    }

    # Graft shared settings onto the channel block (channel wins on conflicts).
    $shared = @{
        streamlink             = $streamlink
        ffmpegExe              = $raw.ffmpegExe
        fileStableSeconds      = $raw.fileStableSeconds
        iaPollIntervalSeconds  = $raw.iaPollIntervalSeconds
        iaPollMaxMinutes       = $raw.iaPollMaxMinutes
        waitForThumbnail       = $raw.waitForThumbnail
        delayedRedeployMinutes = $raw.delayedRedeployMinutes
        channelKey             = $Channel
    }
    foreach ($k in $shared.Keys) {
        $ch | Add-Member -NotePropertyName $k -NotePropertyValue $shared[$k] -Force
    }
    return $ch
}

function Write-Log {
    param(
        [Parameter(Mandatory)] [string] $Message,
        [string] $Tag = 'main',
        [ValidateSet('INFO','WARN','ERROR')] [string] $Level = 'INFO'
    )
    $stamp = Get-Date -Format 'yyyy-MM-dd HH:mm:ss'
    $chan  = if ($script:LogChannel) { "[$($script:LogChannel)] " } else { '' }
    $line  = "[$stamp] [$Level] [$Tag] $chan$Message"
    $file  = Join-Path $script:LogDir ("{0:yyyy-MM-dd}.log" -f (Get-Date))
    # Every watcher across every channel (3 tasks each) shares this one daily
    # log file - with two channels streaming at once that's 6+ concurrent
    # writers, plus their remux jobs. If one process is mid-write when another
    # tries to append, we retry with a little random jitter (to de-sync
    # colliding writers) instead of erroring out.
    for ($i = 0; $i -lt 12; $i++) {
        try {
            Add-Content -LiteralPath $file -Value $line -Encoding utf8 -ErrorAction Stop
            break
        } catch {
            Start-Sleep -Milliseconds (30 * ($i + 1) + (Get-Random -Maximum 40))
        }
    }
    Write-Host $line
}

function Ensure-Folders {
    param([Parameter(Mandatory)] $Config)
    foreach ($p in $Config.paths.PSObject.Properties.Value) {
        if (-not (Test-Path $p)) {
            New-Item -ItemType Directory -Path $p -Force | Out-Null
            Write-Log "Created folder: $p" -Tag 'setup'
        }
    }
    # One subfolder under approved\ per collection key
    if ($Config.collections) {
        foreach ($name in $Config.collections.PSObject.Properties.Name) {
            $sub = Join-Path $Config.paths.approved $name
            if (-not (Test-Path $sub)) {
                New-Item -ItemType Directory -Path $sub -Force | Out-Null
                Write-Log "Created collection folder: $sub" -Tag 'setup'
            }
        }
    }
}

function Get-CollectionsMap {
    param([Parameter(Mandatory)] $Config)
    $map = @{}
    if ($Config.collections) {
        $Config.collections.PSObject.Properties | ForEach-Object {
            $map[$_.Name.ToLower()] = $_.Value
        }
    }
    return $map
}

function Resolve-ItemId {
    param(
        [Parameter(Mandatory)] [string] $FileName,
        [Parameter(Mandatory)] $Config
    )
    $lower = $FileName.ToLower()
    foreach ($rule in $Config.itemRouting) {
        foreach ($kw in $rule.keywords) {
            if ($lower.Contains($kw.ToLower())) { return $rule.itemId }
        }
    }
    return $Config.defaultItemId
}

function Notify-Pending {
    param(
        [Parameter(Mandatory)] [string] $FileName,
        [Parameter(Mandatory)] $Config
    )
    if (-not $Config.notifyOnPending) { return }
    try {
        # Open the pending folder so the file is visible immediately
        Start-Process explorer.exe $Config.paths.pending
    } catch { }
    if ($Config.playSound) {
        try { [System.Media.SystemSounds]::Asterisk.Play() } catch { }
    }
    Write-Log "PENDING REVIEW -> $FileName" -Tag 'notify'
}

function Invoke-Remux {
    <#
    Remux a Twitch HLS recording (MPEG-TS bytes in a .ts file) into a proper
    MP4 container without re-encoding. Fast (~30-60s for 12 GB) and lossless.

    -c copy        : stream copy, no re-encode
    -map 0         : preserve all streams (video + audio + any data tracks)
    -bsf:a aac_adtstoasc : converts AAC ADTS frames (TS form) to MP4 form
    -movflags +faststart : moov atom at start so players + thumbnailers + IA work

    Writes to OutputPath.tmp first, then renames on success — so a partial
    file is never visible at OutputPath.
    #>
    param(
        [Parameter(Mandatory)] [string] $InputPath,
        [Parameter(Mandatory)] [string] $OutputPath,
        [Parameter(Mandatory)] [string] $FfmpegExe
    )
    $temp = "$OutputPath.tmp"
    if (Test-Path -LiteralPath $temp) {
        Remove-Item -LiteralPath $temp -Force -ErrorAction SilentlyContinue
    }

    # -f mp4 is required because the temp filename ends in .tmp, which
    # ffmpeg can't infer a container format from.
    & $FfmpegExe -y -hide_banner -loglevel error `
        -i $InputPath `
        -c copy -map 0 -bsf:a aac_adtstoasc -movflags +faststart `
        -f mp4 $temp 2>&1 | Out-String | ForEach-Object { if ($_) { Write-Log $_.Trim() -Tag 'remux' -Level WARN } }

    if ($LASTEXITCODE -ne 0) {
        if (Test-Path -LiteralPath $temp) {
            Remove-Item -LiteralPath $temp -Force -ErrorAction SilentlyContinue
        }
        return $false
    }

    # Atomic finalize
    Move-Item -LiteralPath $temp -Destination $OutputPath -Force
    return $true
}

function Wait-FileStable {
    param(
        [Parameter(Mandatory)] [string] $Path,
        [int] $StableSeconds = 30
    )
    # -LiteralPath everywhere so brackets in filenames aren't treated as wildcards
    if (-not (Test-Path -LiteralPath $Path)) { return $false }
    $lastSize = -1
    $stableSince = $null
    while ($true) {
        if (-not (Test-Path -LiteralPath $Path)) { return $false }
        try { $size = (Get-Item -LiteralPath $Path).Length } catch { Start-Sleep 2; continue }
        if ($size -ne $lastSize) {
            $lastSize    = $size
            $stableSince = Get-Date
        } elseif (((Get-Date) - $stableSince).TotalSeconds -ge $StableSeconds) {
            return $true
        }
        Start-Sleep -Seconds 5
    }
}

# ---------------------------------------------------------------------------
# Chat replay (opt-in per channel)
#
# Everything below is a strict no-op for channels without `chatReplay: true`
# in config.json, so channels like nymphelia are completely unaffected.
# ---------------------------------------------------------------------------

$script:PendingLinksPath = Join-Path $script:Root 'chat-pending-links.json'

function Get-NodeExe {
    param($Config)
    if ($Config.nodeExe) { return $Config.nodeExe }
    return 'node'
}

# stem -> twitch VOD id, written by the backfill downloaders so the upload
# watcher can create the archive->twitch link once the file reaches IA.
function Read-PendingLinks {
    if (-not (Test-Path -LiteralPath $script:PendingLinksPath)) { return @{} }
    try {
        $raw = Get-Content -LiteralPath $script:PendingLinksPath -Raw -ErrorAction Stop | ConvertFrom-Json
        $h = @{}
        $raw.PSObject.Properties | ForEach-Object { $h[$_.Name] = [string]$_.Value }
        return $h
    } catch { return @{} }
}

function Save-PendingLink {
    param([Parameter(Mandatory)] [string] $Stem, [Parameter(Mandatory)] [string] $TwitchId)
    $h = Read-PendingLinks
    $h[$Stem] = $TwitchId
    ([PSCustomObject]$h | ConvertTo-Json) | Set-Content -LiteralPath $script:PendingLinksPath -Encoding utf8
}

function Remove-PendingLink {
    param([Parameter(Mandatory)] [string] $Stem)
    $h = Read-PendingLinks
    if ($h.ContainsKey($Stem)) {
        $h.Remove($Stem) | Out-Null
        ([PSCustomObject]$h | ConvertTo-Json) | Set-Content -LiteralPath $script:PendingLinksPath -Encoding utf8
    }
}

# archive_vod_id -> status, used by chat-link-watcher.ps1 (externalUpload
# channels) to remember which VODs it has already linked and which ones keep
# failing to resolve (so it stops retrying expired Twitch VODs forever).
# Status is 'linked', 'gaveup', or an integer failed-attempt count.
$script:LinkedStatePath = Join-Path $script:Root 'chat-linked.json'

function Read-LinkedState {
    if (-not (Test-Path -LiteralPath $script:LinkedStatePath)) { return @{} }
    try {
        $raw = Get-Content -LiteralPath $script:LinkedStatePath -Raw -ErrorAction Stop | ConvertFrom-Json
        $h = @{}
        $raw.PSObject.Properties | ForEach-Object { $h[$_.Name] = $_.Value }
        return $h
    } catch { return @{} }
}

function Save-LinkedState {
    param([Parameter(Mandatory)] $State)
    ([PSCustomObject]$State | ConvertTo-Json -Depth 5) | Set-Content -LiteralPath $script:LinkedStatePath -Encoding utf8
}

# ---------------------------------------------------------------------------
# VOD sync state (for syncFromTwitch channels; used by vod-sync-watcher.ps1)
#
# twitch_vod_id -> status, so a Twitch VOD is downloaded at most once even
# before it reaches Archive.org. Status is 'downloaded' (fetched, in-flight
# through intake/upload) or 'archived' (already present on IA / synced before).
# Same shape/round-trip as Read-LinkedState above, just a different file.
# ---------------------------------------------------------------------------
$script:SyncStatePath = Join-Path $script:Root 'synced-vods.json'

function Read-SyncState {
    if (-not (Test-Path -LiteralPath $script:SyncStatePath)) { return @{} }
    try {
        $raw = Get-Content -LiteralPath $script:SyncStatePath -Raw -ErrorAction Stop | ConvertFrom-Json
        $h = @{}
        $raw.PSObject.Properties | ForEach-Object { $h[$_.Name] = $_.Value }
        return $h
    } catch { return @{} }
}

function Save-SyncState {
    param([Parameter(Mandatory)] $State)
    ([PSCustomObject]$State | ConvertTo-Json -Depth 5) | Set-Content -LiteralPath $script:SyncStatePath -Encoding utf8
}

function Invoke-ChatIngest {
    <#
    Runs lib/ingest-chat.js for a chatReplay-enabled channel. No-op otherwise.
    Non-fatal: logs failures and returns so a chat problem never blocks a VOD.

    -ArchiveId  "<itemId>/<filename>" (the site vod.id) — optional at download time
    -TwitchId   Twitch VOD id — optional (ingest-chat resolves it from the filename)
    #>
    param($Config, [string] $ArchiveId, [string] $TwitchId)
    if (-not $Config.chatReplay) { return }
    $node   = Get-NodeExe -Config $Config
    $script = Join-Path $script:Root 'lib\ingest-chat.js'
    $a = @($script, '--channel', $Config.channelKey)
    if ($ArchiveId) { $a += @('--archive-id', $ArchiveId) }
    if ($TwitchId)  { $a += @('--twitch-id',  $TwitchId) }
    try {
        & $node @a 2>&1 | ForEach-Object { if ($_) { Write-Log ($_.ToString().Trim()) -Tag 'chat' } }
        if ($LASTEXITCODE -ne 0) {
            Write-Log "ingest-chat exited $LASTEXITCODE (archive='$ArchiveId' twitch='$TwitchId')" -Tag 'chat' -Level WARN
        }
    } catch {
        Write-Log "ingest-chat error: $($_.Exception.Message)" -Tag 'chat' -Level WARN
    }
}
