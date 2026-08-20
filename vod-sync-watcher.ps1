# Stage 1 (sync variant): the source stage for channels with "syncFromTwitch": true.
#
# Instead of live-recording, this periodically enumerates the channel's saved
# Twitch VODs, compares them against what's already on the site (its Archive.org
# item(s) + the local pipeline folders), and downloads the ones we're missing
# into incoming\. From there the normal intake-watcher (remux -> auto-approve)
# and upload-watcher (ia upload -> Vercel hook) carry each VOD to its item with
# no further changes.
#
# Dedupe is by Twitch VOD id in synced-vods.json (a VOD is fetched at most once),
# backstopped by matching already-archived filenames to their Twitch VOD by
# title + date (+ duration) so VODs archived before this feature aren't re-pulled.
#
#   -Channel <key>  which channel block in config.json to sync.
#                   Defaults to config.defaultChannel.
#   -Once           run a single sync pass and exit (used by sync-vods.bat).
#   -DryRun         list what WOULD be downloaded, change nothing (no download,
#                   no state writes). Great for a safe first run.

param([string] $Channel, [switch] $Once, [switch] $DryRun)

. "$PSScriptRoot\lib\common.ps1"

$cfg = Get-Config -Channel $Channel
Set-LogContext -Channel $cfg.channelKey

# Only meaningful for sync channels. If the flag isn't set there's nothing to do.
if (-not $cfg.syncFromTwitch) {
    Write-Log "syncFromTwitch not enabled for '$($cfg.channelKey)'; vod-sync watcher exiting." -Tag 'sync' -Level WARN
    exit
}

# One background sync watcher per channel (skip the lock for a manual -Once run so
# you can force a sync while the background watcher is running).
if (-not $Once) {
    $instanceLock = Enter-SingleInstance -Name "$($cfg.channelKey)-sync"
    if (-not $instanceLock) {
        Write-Log "Another vod-sync watcher for '$($cfg.channelKey)' is already running; this instance exits." -Tag 'sync' -Level WARN
        exit
    }
}

$TWITCH_GQL         = 'https://gql.twitch.tv/gql'
$TWITCH_CLIENT_ID   = 'kimne78kx3ncx6brgo4mv6wki5h1ko'   # public web client id (same as lib/ingest-chat.js)
$script:MaxAttempts = 5    # give up on a VOD after this many failed downloads
$MinAgeMinutes      = 30   # don't grab a VOD younger than this (likely still live / finalizing)

# ---------------------------------------------------------------------------
# Twitch GQL
# ---------------------------------------------------------------------------
function Invoke-Gql {
    param([Parameter(Mandatory)] $Body)
    $json = $Body | ConvertTo-Json -Depth 8 -Compress
    return Invoke-RestMethod -Uri $TWITCH_GQL -Method Post `
        -Headers @{ 'Client-ID' = $TWITCH_CLIENT_ID } `
        -ContentType 'application/json' -Body $json -TimeoutSec 30
}

function Get-TwitchArchiveVods {
    # The channel's saved broadcasts, newest-kept-first from Twitch. Each ->
    # { id, title, publishedUtc (DateTime, UTC), lengthSeconds }.
    param([Parameter(Mandatory)] [string] $Login)
    $query = 'query($login:String!){user(login:$login){videos(first:100,type:ARCHIVE,sort:TIME){edges{node{id title publishedAt lengthSeconds}}}}}'
    $resp  = Invoke-Gql @{ query = $query; variables = @{ login = $Login } }
    $out   = New-Object System.Collections.Generic.List[object]
    $edges = $resp.data.user.videos.edges
    if ($edges) {
        foreach ($e in $edges) {
            $n = $e.node
            if (-not $n.id) { continue }
            $pub = [datetime]::Parse($n.publishedAt, [Globalization.CultureInfo]::InvariantCulture, [Globalization.DateTimeStyles]::RoundtripKind)
            $out.Add([PSCustomObject]@{
                id            = [string]$n.id
                title         = [string]$n.title
                publishedUtc  = $pub.ToUniversalTime()
                lengthSeconds = [double]($n.lengthSeconds)
            })
        }
    }
    return $out
}

function Test-ChannelLive {
    param([Parameter(Mandatory)] [string] $Login)
    try {
        $resp = Invoke-Gql @{ query = 'query($login:String!){user(login:$login){stream{id}}}'; variables = @{ login = $Login } }
        return [bool]($resp.data.user.stream -and $resp.data.user.stream.id)
    } catch { return $false }
}

# ---------------------------------------------------------------------------
# What we already have (Archive.org item files + local pipeline folders)
# ---------------------------------------------------------------------------
function ConvertTo-Seconds {
    # IA 'length' comes as "12650.24" seconds or "3:30:50" - normalise to seconds.
    param([string] $Value)
    if (-not $Value) { return $null }
    if ($Value -match '^\d+(\.\d+)?$')            { return [double]$Value }
    if ($Value -match '^(\d+):(\d{2}):(\d{2})')   { return [int]$matches[1]*3600 + [int]$matches[2]*60 + [int]$matches[3] }
    if ($Value -match '^(\d+):(\d{2})')           { return [int]$matches[1]*60 + [int]$matches[2] }
    return $null
}

function Get-ArchiveVideoFiles {
    # Original (not IA-derivative) video files in an IA item -> list of { name, len }.
    # Returns $null (NOT an empty list) if the metadata can't be read after retries,
    # so the caller can tell "item is genuinely empty" apart from "IA unreachable"
    # and refuse to re-download VODs it simply couldn't verify (archive.org's
    # metadata endpoint 503s intermittently).
    param([Parameter(Mandatory)] [string] $ItemId)
    for ($attempt = 1; $attempt -le 3; $attempt++) {
        try {
            $meta = Invoke-RestMethod -Uri "https://archive.org/metadata/$ItemId" -TimeoutSec 60
            $out  = New-Object System.Collections.Generic.List[object]
            if ($meta.files) {
                foreach ($f in $meta.files) {
                    if ($f.source -ne 'original') { continue }
                    if ($f.name -match '\.(mp4|mkv|webm|ts)$') {
                        $out.Add([PSCustomObject]@{ name = [string]$f.name; len = (ConvertTo-Seconds ([string]$f.length)) })
                    }
                }
            }
            # ',' keeps an EMPTY list from collapsing to $null on return -
            # $null is reserved for "metadata unreachable", and a brand-new
            # (legitimately empty) item must not be mistaken for that.
            return ,$out
        } catch {
            Write-Log "metadata fetch failed for ${ItemId} (attempt $attempt/3): $($_.Exception.Message)" -Tag 'sync' -Level WARN
            if ($attempt -lt 3) { Start-Sleep -Seconds (3 * $attempt) }
        }
    }
    return $null
}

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

# ---------------------------------------------------------------------------
# Title/date matching (ported from lib/ingest-chat.js resolveTwitchId/titleScore)
# ---------------------------------------------------------------------------
$script:Boilerplate = @{}
foreach ($w in @('socials','discord','merch', ([string]$cfg.channel).ToLower())) { $script:Boilerplate[$w] = $true }

function Get-Tokens {
    param([string] $Text)
    if (-not $Text) { return @() }
    $parts = ($Text.ToLower() -replace '[^a-z0-9]+',' ').Trim() -split '\s+'
    return @($parts | Where-Object { $_.Length -gt 1 -and -not $script:Boilerplate.ContainsKey($_) })
}

function Get-TitleScore {
    # Jaccard overlap of the distinct, de-boilerplated tokens of two titles.
    param([string] $A, [string] $B)
    $ta = @(Get-Tokens $A); $tb = @(Get-Tokens $B)
    if ($ta.Count -eq 0 -or $tb.Count -eq 0) { return 0 }
    $setB = @{}; foreach ($x in $tb) { $setB[$x] = $true }
    $union = @{}; foreach ($x in $ta) { $union[$x] = $true }; foreach ($x in $tb) { $union[$x] = $true }
    $seen = @{}; $inter = 0
    foreach ($x in $ta) { if (-not $seen.ContainsKey($x)) { $seen[$x] = $true; if ($setB.ContainsKey($x)) { $inter++ } } }
    return $inter / $union.Count
}

function Parse-VodFilename {
    # "[MM-dd-yy] channel - title.mp4" -> { date (local, midnight), title }.
    param([string] $Name)
    $m = [regex]::Match($Name, '^\[(\d{1,2})-(\d{1,2})-(\d{2,4})\]\s*(.*?)(?:\.(mp4|mkv|webm|ts))?$', 'IgnoreCase')
    if (-not $m.Success) { return $null }
    $mo = [int]$m.Groups[1].Value; $d = [int]$m.Groups[2].Value; $y = [int]$m.Groups[3].Value
    if ($y -lt 100) { $y += 2000 }
    try { $date = (Get-Date -Year $y -Month $mo -Day $d -Hour 0 -Minute 0 -Second 0).Date }
    catch { return $null }
    return [PSCustomObject]@{ date = $date; title = $m.Groups[4].Value }
}

function Find-BestVod {
    # Best Twitch VOD an existing archived/local file corresponds to, or $null.
    # title overlap >= 0.5 and within +/-2 days; tie-break by date then duration.
    param($Vods, [string] $Title, [datetime] $LocalDate, $LenSecs)
    $best = $null
    foreach ($v in $Vods) {
        $score = Get-TitleScore $v.title $Title
        if ($score -lt 0.5) { continue }
        $days = [math]::Abs(($v.publishedUtc.ToLocalTime().Date - $LocalDate).TotalDays)
        if ($days -gt 2) { continue }
        $lenCost = 0.0
        if ($LenSecs -and $v.lengthSeconds) { $lenCost = [math]::Abs([double]$LenSecs - $v.lengthSeconds) }
        if ((-not $best) -or
            ($score -gt $best.score) -or
            ($score -eq $best.score -and $days -lt $best.days) -or
            ($score -eq $best.score -and $days -eq $best.days -and $lenCost -lt $best.lenCost)) {
            $best = @{ id = $v.id; score = $score; days = $days; lenCost = $lenCost }
        }
    }
    return $best
}

# ---------------------------------------------------------------------------
# One sync pass
# ---------------------------------------------------------------------------
function Invoke-SyncPass {
    param($Config)
    $login = ([string]$Config.channel).ToLower()
    Write-Log "Sync pass for '$login'$(if ($DryRun) { ' (dry-run)' })..." -Tag 'sync'

    $vods = @(Get-TwitchArchiveVods -Login $login)
    if ($vods.Count -eq 0) {
        Write-Log "No Twitch VODs returned (channel has none saved, or the fetch failed)." -Tag 'sync' -Level WARN
        return 0
    }
    $vods = @($vods | Sort-Object publishedUtc)   # oldest first

    # Drop the in-progress broadcast (if live) and anything too fresh to have finalised.
    # The newest VOD is only treated as in-progress if it's young (<24h) - when the
    # channel is live but its newest listed VOD is old, that VOD is a completed
    # broadcast (Twitch hasn't listed the current one yet) and must stay eligible.
    $live      = Test-ChannelLive -Login $login
    $newest    = $vods | Select-Object -Last 1
    $nowUtc    = (Get-Date).ToUniversalTime()
    $cutoff    = $nowUtc.AddMinutes(-$MinAgeMinutes)
    $newestHot = $live -and $newest -and $newest.publishedUtc -gt $nowUtc.AddHours(-24)
    $eligible  = New-Object System.Collections.Generic.List[object]
    foreach ($v in $vods) {
        if ($newestHot -and $v.id -eq $newest.id) {
            Write-Log "Skipping newest VOD $($v.id) - channel is live (in-progress broadcast)." -Tag 'sync'; continue
        }
        if ($v.publishedUtc -gt $cutoff) {
            Write-Log "Skipping VOD $($v.id) - younger than $MinAgeMinutes min." -Tag 'sync'; continue
        }
        $eligible.Add($v)
    }

    # Build the set of VODs we already have, in two tiers:
    #   - IA originals        -> permanent: persisted as 'archived' in state
    #   - local pipeline files -> transient: skipped this pass but NOT persisted,
    #     so a file that later fails/get removed (bad remux etc.) frees its VOD
    #     to be re-downloaded instead of being blocked by stale state forever.
    $existingIA    = New-Object System.Collections.Generic.List[object]
    $existingLocal = New-Object System.Collections.Generic.List[object]
    $metaFailed    = $false
    foreach ($item in (Get-CollectionItemIds -Config $Config)) {
        $files = Get-ArchiveVideoFiles -ItemId $item
        if ($null -eq $files) { $metaFailed = $true; continue }
        foreach ($f in $files) {
            $p = Parse-VodFilename $f.name
            if ($p) { $existingIA.Add([PSCustomObject]@{ title = $p.title; date = $p.date; len = $f.len }) }
        }
    }
    foreach ($dir in @($Config.paths.incoming, $Config.paths.pending, $Config.paths.approved, $Config.paths.archived)) {
        if (-not (Test-Path -LiteralPath $dir)) { continue }
        Get-ChildItem -LiteralPath $dir -File -Recurse -ErrorAction SilentlyContinue |
            Where-Object { $_.Extension -in '.ts', '.mp4' } |
            ForEach-Object {
                $p = Parse-VodFilename $_.Name
                if ($p) { $existingLocal.Add([PSCustomObject]@{ title = $p.title; date = $p.date; len = $null }) }
            }
    }

    # Each existing file claims the Twitch VOD it corresponds to.
    $claimedIA = @{}; $claimedLocal = @{}
    foreach ($e in $existingIA) {
        $b = Find-BestVod -Vods $eligible -Title $e.title -LocalDate $e.date -LenSecs $e.len
        if ($b) { $claimedIA[$b.id] = $true }
    }
    foreach ($e in $existingLocal) {
        $b = Find-BestVod -Vods $eligible -Title $e.title -LocalDate $e.date -LenSecs $e.len
        if ($b) { $claimedLocal[$b.id] = $true }
    }

    $state      = Read-SyncState
    $dirty      = $false
    $candidates = New-Object System.Collections.Generic.List[object]
    foreach ($v in $eligible) {
        $st = [string]$state[$v.id]
        if ($st -eq 'downloaded' -or $st -eq 'archived' -or $st -eq 'gaveup') { continue }
        if ($claimedIA.ContainsKey($v.id)) {
            if ($st -ne 'archived') { $state[$v.id] = 'archived'; $dirty = $true }
            continue
        }
        if ($claimedLocal.ContainsKey($v.id)) { continue }   # in-flight locally; don't persist
        $candidates.Add($v)
    }

    if ($candidates.Count -eq 0) {
        Write-Log "Up to date - nothing new ($($eligible.Count) eligible Twitch VOD(s) checked)." -Tag 'sync'
        if ($dirty -and -not $DryRun) { Save-SyncState -State $state }
        return 0
    }

    # If we couldn't read Archive.org, the "missing" set is untrustworthy (already
    # archived VODs look missing). Never download in that state - we'd upload dupes.
    if ($metaFailed) {
        if (-not $DryRun) {
            Write-Log "Archive.org metadata was unreadable this pass - can't confirm what's already archived; skipping downloads to avoid duplicate uploads. Will retry next pass." -Tag 'sync' -Level WARN
            if ($dirty) { Save-SyncState -State $state }
            return 0
        }
        Write-Log "WARNING: Archive.org metadata unreadable - the dry-run list below is UNRELIABLE (already-archived VODs will look missing)." -Tag 'sync' -Level WARN
    }

    $max   = if ($Config.syncMaxPerPass) { [int]$Config.syncMaxPerPass } else { 5 }
    $toGet = @($candidates | Select-Object -First $max)
    Write-Log "$($candidates.Count) VOD(s) missing; taking $($toGet.Count) this pass (oldest first, cap $max)." -Tag 'sync'

    foreach ($v in $toGet) {
        $prefix = $v.publishedUtc.ToLocalTime().ToString('MM-dd-yy')
        if ($DryRun) {
            Write-Log "[dry-run] would download VOD $($v.id)  [$prefix] $($v.title)" -Tag 'sync'
            continue
        }
        $template = Join-Path $Config.paths.incoming ("[$prefix] $($Config.channel) - {title}.ts")
        $url      = "https://www.twitch.tv/videos/$($v.id)"
        Write-Log "Downloading VOD $($v.id)  [$prefix] -> $url" -Tag 'sync'
        $slArgs = @('--twitch-disable-ads', '--output', $template, $url, $Config.streamlink.quality)
        try {
            & $Config.streamlink.exe @slArgs
            $rc = $LASTEXITCODE
        } catch {
            Write-Log "streamlink threw for $($v.id): $($_.Exception.Message). Is streamlink.exe set correctly in config.json?" -Tag 'sync' -Level ERROR
            $rc = -1
        }
        if ($rc -eq 0) {
            $state[$v.id] = 'downloaded'; $dirty = $true
            Write-Log "Downloaded VOD $($v.id); intake will remux + auto-approve to $($Config.defaultItemId)." -Tag 'sync'
        } else {
            $attempts = 0; [void][int]::TryParse([string]$state[$v.id], [ref]$attempts)
            $attempts++
            if ($attempts -ge $script:MaxAttempts) {
                $state[$v.id] = 'gaveup'
                Write-Log "Giving up on VOD $($v.id) after $attempts attempts (sub-only, deleted, or network)." -Tag 'sync' -Level WARN
            } else {
                $state[$v.id] = $attempts
                Write-Log "Download failed (exit $rc) for VOD $($v.id) (attempt $attempts/$($script:MaxAttempts)); retry next pass." -Tag 'sync' -Level WARN
            }
            $dirty = $true
        }
    }

    if ($dirty -and -not $DryRun) { Save-SyncState -State $state }
    return $toGet.Count
}

# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
Ensure-Folders -Config $cfg

if ($Once) {
    Write-Log "vod-sync one-shot for '$($cfg.channelKey)'." -Tag 'sync'
    Invoke-SyncPass -Config $cfg | Out-Null
    Write-Log "vod-sync one-shot done." -Tag 'sync'
    exit
}

$interval = if ($cfg.syncIntervalMinutes) { [int]$cfg.syncIntervalMinutes } else { 360 }
Write-Log "vod-sync watcher starting for '$($cfg.channelKey)' (every $interval min)." -Tag 'sync'

while ($true) {
    try {
        $cfg = Get-Config -Channel $Channel   # re-read each pass so config edits take effect
        Invoke-SyncPass -Config $cfg | Out-Null
    } catch {
        Write-Log "Sync loop error: $($_.Exception.Message)" -Tag 'sync' -Level ERROR
    }
    $interval = if ($cfg.syncIntervalMinutes) { [int]$cfg.syncIntervalMinutes } else { 360 }
    Start-Sleep -Seconds ($interval * 60)
}
