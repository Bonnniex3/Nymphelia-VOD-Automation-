# Chat-link watcher (for externalUpload channels).
#
# Recording + uploading for this channel are done by someone else now, so this
# PC no longer runs the Recorder/Intake/Upload pipeline for it. Instead this
# watcher keeps chat replay working: it scans the channel's Internet Archive
# item(s) for VODs the other person uploaded and, for any not yet linked, runs
# lib/ingest-chat.js to download that VOD's Twitch chat into Supabase and upsert
# the archive -> twitch  vod_links row. When it links at least one new VOD it
# fires the Vercel deploy hook so the site rebuilds and shows the chat.
#
# It is idempotent and self-healing:
#   - already-linked VODs are read straight from Supabase (vod_links) each pass,
#     so history is never re-processed and no deploy is fired for them;
#   - VODs whose Twitch source has expired (can't be resolved) are retried a few
#     times then marked 'gaveup' in chat-linked.json so they stop being retried.
#
#   -Channel <key>  which channel block in config.json to sync.
#                   Defaults to config.defaultChannel.
#   -Once           run a single sync pass and exit (used by sync-chat.bat).
#                   Without it, loops forever like the other watchers.

param([string] $Channel, [switch] $Once)

. "$PSScriptRoot\lib\common.ps1"

$cfg = Get-Config -Channel $Channel
Set-LogContext -Channel $cfg.channelKey

# Only meaningful for chat-replay channels. If the flag isn't set there's
# nothing to link, so exit rather than spin.
if (-not $cfg.chatReplay) {
    Write-Log "chatReplay not enabled for '$($cfg.channelKey)'; chat-link watcher exiting." -Tag 'chatlink' -Level WARN
    exit
}

# Only one chat-link watcher per channel (skip the lock for a manual -Once run
# so you can force a sync while the background watcher is running).
if (-not $Once) {
    $instanceLock = Enter-SingleInstance -Name "$($cfg.channelKey)-chatlink"
    if (-not $instanceLock) {
        Write-Log "Another chat-link watcher for '$($cfg.channelKey)' is already running; this instance exits." -Tag 'chatlink' -Level WARN
        exit
    }
}

$script:MaxAttempts = 8   # give up on a VOD after this many failed ingests

function Get-CollectionItemIds {
    # The IA item ids to scan: every collections value plus defaultItemId, deduped.
    param($Config)
    $ids = New-Object System.Collections.Generic.List[string]
    if ($Config.collections) {
        foreach ($v in $Config.collections.PSObject.Properties.Value) {
            if ($v -and -not $ids.Contains([string]$v)) { $ids.Add([string]$v) }
        }
    }
    if ($Config.defaultItemId -and -not $ids.Contains([string]$Config.defaultItemId)) {
        $ids.Add([string]$Config.defaultItemId)
    }
    return $ids
}

function Get-ArchiveVideoFiles {
    # Original (not IA-derivative) video files in an IA item.
    param([string] $ItemId)
    $meta = Invoke-RestMethod -Uri "https://archive.org/metadata/$ItemId" -TimeoutSec 60
    $out = @()
    if ($meta.files) {
        foreach ($f in $meta.files) {
            if ($f.source -ne 'original') { continue }
            if ($f.name -match '\.(mp4|mkv|webm)$') { $out += $f.name }
        }
    }
    return $out
}

function Get-LinkedArchiveIds {
    # archive_vod_ids already present in Supabase vod_links (authoritative set of
    # what's linked). Returns a hashtable used as a set. Empty on any error.
    param($Config)
    $set = @{}
    $supa = $Config.supabase
    if (-not $supa -or -not $supa.url -or -not $supa.serviceKey) { return $set }
    $uri = ($supa.url.TrimEnd('/')) + '/rest/v1/vod_links?select=archive_vod_id'
    try {
        $headers = @{ apikey = $supa.serviceKey; Authorization = "Bearer $($supa.serviceKey)" }
        # A non-browser User-Agent is required: PowerShell's default UA starts
        # with "Mozilla/..." and Supabase then refuses the secret key as
        # "browser" use. ingest-chat.js (Node fetch) isn't affected.
        $rows = Invoke-RestMethod -Uri $uri -Headers $headers -TimeoutSec 30 -UserAgent 'vod-automation'
        foreach ($r in $rows) { if ($r.archive_vod_id) { $set[[string]$r.archive_vod_id] = $true } }
    } catch {
        Write-Log "Could not read vod_links from Supabase: $($_.Exception.Message)" -Tag 'chatlink' -Level WARN
    }
    return $set
}

function Invoke-IngestLink {
    # Runs lib/ingest-chat.js for one archive VOD. Returns its exit code.
    param($Config, [string] $ArchiveId)
    $node   = Get-NodeExe -Config $Config
    $script = Join-Path $PSScriptRoot 'lib\ingest-chat.js'
    $a = @($script, '--channel', $Config.channelKey, '--archive-id', $ArchiveId)
    & $node @a 2>&1 | ForEach-Object { if ($_) { Write-Log ($_.ToString().Trim()) -Tag 'chatlink' } }
    return $LASTEXITCODE
}

function Trigger-Vercel {
    param([string] $Url, [string] $Reason)
    if (-not $Url) { return }
    try {
        Invoke-RestMethod -Uri $Url -Method Post -TimeoutSec 30 | Out-Null
        Write-Log "Vercel hook fired ($Reason)" -Tag 'chatlink'
    } catch {
        Write-Log "Vercel hook failed: $($_.Exception.Message)" -Tag 'chatlink' -Level ERROR
    }
}

function Invoke-SyncPass {
    param($Config)
    $state      = Read-LinkedState
    $dbLinked   = Get-LinkedArchiveIds -Config $Config
    $itemIds    = Get-CollectionItemIds -Config $Config
    $newlyLinked = 0
    $stateDirty  = $false

    foreach ($itemId in $itemIds) {
        $files = @()
        try {
            $files = Get-ArchiveVideoFiles -ItemId $itemId
        } catch {
            Write-Log "metadata fetch failed for ${itemId}: $($_.Exception.Message)" -Tag 'chatlink' -Level WARN
            continue
        }

        foreach ($name in $files) {
            $archiveId = "$itemId/$name"

            # Already linked in the DB -> cache locally and skip (no ingest, no deploy).
            if ($dbLinked.ContainsKey($archiveId)) {
                if ([string]$state[$archiveId] -ne 'linked') { $state[$archiveId] = 'linked'; $stateDirty = $true }
                continue
            }

            $status = [string]$state[$archiveId]
            if ($status -eq 'linked' -or $status -eq 'gaveup') { continue }
            $attempts = 0; [void][int]::TryParse($status, [ref]$attempts)

            Write-Log "Linking chat for $name" -Tag 'chatlink'
            $rc = Invoke-IngestLink -Config $Config -ArchiveId $archiveId
            if ($rc -eq 0) {
                $state[$archiveId] = 'linked'; $stateDirty = $true; $newlyLinked++
                Write-Log "Linked: $archiveId" -Tag 'chatlink'
            } else {
                $attempts++
                if ($attempts -ge $script:MaxAttempts) {
                    $state[$archiveId] = 'gaveup'
                    Write-Log "Giving up on $archiveId after $attempts attempts (Twitch VOD likely expired or no title/date match)." -Tag 'chatlink' -Level WARN
                } else {
                    $state[$archiveId] = $attempts
                    Write-Log "Ingest failed for $archiveId (attempt $attempts/$($script:MaxAttempts)); will retry next pass." -Tag 'chatlink' -Level WARN
                }
                $stateDirty = $true
            }
        }
    }

    if ($stateDirty) { Save-LinkedState -State $state }
    if ($newlyLinked -gt 0) {
        Write-Log "$newlyLinked new VOD(s) linked; triggering site rebuild." -Tag 'chatlink'
        Trigger-Vercel -Url $Config.vercelDeployHook -Reason "chat-link:$newlyLinked"
    }
    return $newlyLinked
}

$interval = if ($cfg.chatSyncIntervalMinutes) { [int]$cfg.chatSyncIntervalMinutes } else { 30 }
$scan     = (Get-CollectionItemIds -Config $cfg) -join ', '

if ($Once) {
    Write-Log "Chat-link one-shot sync for '$($cfg.channelKey)'; scanning: $scan" -Tag 'chatlink'
    Invoke-SyncPass -Config $cfg | Out-Null
    Write-Log "Chat-link one-shot sync done." -Tag 'chatlink'
    exit
}

Write-Log "Chat-link watcher starting for '$($cfg.channelKey)' (every $interval min); scanning: $scan" -Tag 'chatlink'

while ($true) {
    try {
        $cfg = Get-Config -Channel $Channel   # re-read each pass so config edits take effect
        Invoke-SyncPass -Config $cfg | Out-Null
    } catch {
        Write-Log "Chat-link loop error: $($_.Exception.Message)" -Tag 'chatlink' -Level ERROR
    }
    $interval = if ($cfg.chatSyncIntervalMinutes) { [int]$cfg.chatSyncIntervalMinutes } else { 30 }
    Start-Sleep -Seconds ($interval * 60)
}
