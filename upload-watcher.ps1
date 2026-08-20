# Stage 4: Watches the approved folder. For each file:
#   1. Pick the IA item ID from the parent subfolder name (asmr/gaming/...).
#      Files dropped directly in approved\ fall back to keyword routing.
#   2. ia upload (with retries)
#   3. Poll archive.org/metadata until file appears
#   4. POST to Vercel deploy hook  (immediate)
#   5. Move file to archived/
#   6. Queue a delayed redeploy flag for ~1 hour later so IA's
#      auto-generated thumbnail gets picked up on the second build.
#
# Each loop iteration also checks the redeploy-queue and fires a single
# coalesced deploy for any flags whose due-time has passed.
#
#   -Channel <key>  which channel block in config.json to watch.
#                   Defaults to config.defaultChannel.

param([string] $Channel)

. "$PSScriptRoot\lib\common.ps1"

$cfg = Get-Config -Channel $Channel
Set-LogContext -Channel $cfg.channelKey

# Only one upload watcher per channel - a duplicate would try to ia-upload the
# same file at the same time (the exact bug that stranded a VOD in approved\).
$instanceLock = Enter-SingleInstance -Name "$($cfg.channelKey)-upload"
if (-not $instanceLock) {
    Write-Log "Another upload watcher for '$($cfg.channelKey)' is already running; this instance exits." -Tag 'upload' -Level WARN
    exit
}

Ensure-Folders -Config $cfg

Write-Log "Upload watcher starting on $($cfg.paths.approved)" -Tag 'upload'

function Invoke-IaUpload {
    param([string] $ItemId, [string] $FilePath)
    Write-Log "ia upload $ItemId  ($([System.IO.Path]::GetFileName($FilePath)))" -Tag 'upload'
    # Capture ia's own output so a failure logs the actual S3 error, not just an
    # exit code. Written to a temp file (bounded) then the tail is logged on error.
    $iaLog = Join-Path $env:TEMP ("ia-upload-{0}.out" -f $PID)
    & ia upload $ItemId $FilePath --retries=10 *> $iaLog
    $code = $LASTEXITCODE
    if ($code -ne 0) {
        $tail = @(Get-Content -LiteralPath $iaLog -Tail 10 -ErrorAction SilentlyContinue | Where-Object { $_ -and $_.Trim() })
        if ($tail.Count -eq 0) { $tail = @('(ia produced no output)') }
        foreach ($line in $tail) { Write-Log "ia: $($line.Trim())" -Tag 'upload' -Level WARN }
    }
    Remove-Item -LiteralPath $iaLog -Force -ErrorAction SilentlyContinue
    return $code
}

function Wait-IaFileVisible {
    param(
        [string] $ItemId,
        [string] $FileName,
        [int]    $IntervalSeconds,
        [int]    $MaxMinutes,
        [bool]   $RequireThumbnail
    )
    $deadline = (Get-Date).AddMinutes($MaxMinutes)
    $url      = "https://archive.org/metadata/$ItemId"
    $stem     = [System.IO.Path]::GetFileNameWithoutExtension($FileName)
    $consecErrors = 0
    $maxConsecErrors = 5   # ~2.5 min of solid failures -> stop blocking
    while ((Get-Date) -lt $deadline) {
        try {
            $meta = Invoke-RestMethod -Uri $url -TimeoutSec 30
            $consecErrors = 0
            $found      = $false
            $thumbFound = $false
            if ($meta.files) {
                foreach ($file in $meta.files) {
                    if ($file.name -ceq $FileName) { $found = $true }
                    if ($file.format -eq 'Thumbnail' -and $file.name.Contains($stem)) {
                        $thumbFound = $true
                    }
                }
            }
            if ($found -and (-not $RequireThumbnail -or $thumbFound)) { return $true }
        } catch {
            $consecErrors++
            Write-Log "metadata poll error ($consecErrors/$maxConsecErrors): $($_.Exception.Message)" -Tag 'upload' -Level WARN
            if ($consecErrors -ge $maxConsecErrors) {
                Write-Log "Bailing out of metadata poll - IA endpoint appears unreachable. Delayed redeploy will catch this." -Tag 'upload' -Level WARN
                return $false
            }
        }
        Start-Sleep -Seconds $IntervalSeconds
    }
    return $false
}

function Trigger-Vercel {
    param([string] $Url, [string] $Reason = 'manual')
    try {
        $resp = Invoke-RestMethod -Uri $Url -Method Post -TimeoutSec 30
        Write-Log "Vercel hook fired ($Reason): $($resp | ConvertTo-Json -Compress)" -Tag 'upload'
        return $true
    } catch {
        Write-Log "Vercel hook failed: $($_.Exception.Message)" -Tag 'upload' -Level ERROR
        return $false
    }
}

function Queue-DelayedRedeploy {
    param($Config, [string] $Reason)
    $minutes = [int]$Config.delayedRedeployMinutes
    if ($minutes -le 0) { return }
    $dueAt = ([DateTimeOffset]::Now.AddMinutes($minutes)).ToUnixTimeSeconds()
    $flag  = Join-Path $Config.paths.redeployQueue "redeploy-$dueAt.flag"
    $body  = @"
queuedAt: $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')
dueAt:    $((Get-Date).AddMinutes($minutes).ToString('yyyy-MM-dd HH:mm:ss'))
reason:   $Reason
"@
    Set-Content -Path $flag -Value $body -Encoding utf8
    Write-Log "Queued delayed redeploy in $minutes min ($Reason)" -Tag 'upload'
}

function Process-RedeployQueue {
    param($Config)
    if (-not (Test-Path $Config.paths.redeployQueue)) { return }
    $now = [DateTimeOffset]::Now.ToUnixTimeSeconds()
    $due = @(Get-ChildItem $Config.paths.redeployQueue -Filter '*.flag' -ErrorAction SilentlyContinue | Where-Object {
        $m = [regex]::Match($_.Name, '^redeploy-(\d+)\.flag$')
        $m.Success -and ([long]$m.Groups[1].Value) -le $now
    })
    if ($due.Count -eq 0) { return }
    Write-Log "Delayed redeploy due ($($due.Count) flag(s) coalesced into one deploy)" -Tag 'upload'
    Trigger-Vercel -Url $Config.vercelDeployHook -Reason 'delayed' | Out-Null
    foreach ($f in $due) {
        try { Remove-Item $f.FullName -Force } catch { }
    }
}

function Resolve-ItemIdForFile {
    param([System.IO.FileInfo] $File, $Config)
    # Prefer parent subfolder name if it matches a configured collection
    $parent = (Split-Path -Parent $File.FullName | Split-Path -Leaf).ToLower()
    $map    = Get-CollectionsMap -Config $Config
    if ($map.ContainsKey($parent)) { return @{ id = $map[$parent]; via = "folder/$parent" } }
    # Otherwise fall back to filename keyword routing
    $id = Resolve-ItemId -FileName $File.Name -Config $Config
    return @{ id = $id; via = 'keyword/filename' }
}

# In-memory set so we don't re-process a file while the upload is running
$inflight = @{}

while ($true) {
    try {
        $cfg = Get-Config -Channel $Channel  # re-read each pass so config edits take effect

        # Pick up anything in approved\ OR its subfolders
        $files = Get-ChildItem -Path $cfg.paths.approved -Filter '*.mp4' -File -Recurse -ErrorAction SilentlyContinue

        foreach ($f in $files) {
            if ($inflight.ContainsKey($f.FullName)) { continue }
            $inflight[$f.FullName] = $true

            $route  = Resolve-ItemIdForFile -File $f -Config $cfg
            $itemId = $route.id
            $name   = $f.Name
            Write-Log "Processing $name -> $itemId  (via $($route.via))" -Tag 'upload'

            $rc = Invoke-IaUpload -ItemId $itemId -FilePath $f.FullName
            if ($rc -ne 0) {
                Write-Log "Upload failed (exit $rc) for $name. Will retry next cycle." -Tag 'upload' -Level ERROR
                $inflight.Remove($f.FullName) | Out-Null
                continue
            }
            Write-Log "Upload OK: $name" -Tag 'upload'

            $visible = Wait-IaFileVisible `
                -ItemId  $itemId `
                -FileName $name `
                -IntervalSeconds $cfg.iaPollIntervalSeconds `
                -MaxMinutes $cfg.iaPollMaxMinutes `
                -RequireThumbnail $cfg.waitForThumbnail
            if (-not $visible) {
                Write-Log "Timed out waiting for IA to surface $name. Triggering deploy anyway." -Tag 'upload' -Level WARN
            } else {
                Write-Log "IA confirms $name is live" -Tag 'upload'
            }

            # ---- Chat replay (gated on chatReplay; strict no-op for other channels) ----
            if ($cfg.chatReplay) {
                $archiveId = "$itemId/$name"
                $stem      = [System.IO.Path]::GetFileNameWithoutExtension($name)
                $links     = Read-PendingLinks
                $twitchId  = if ($links.ContainsKey($stem)) { $links[$stem] } else { $null }
                Write-Log "Ingesting chat for $name" -Tag 'chat'
                Invoke-ChatIngest -Config $cfg -ArchiveId $archiveId -TwitchId $twitchId
                if ($twitchId) { Remove-PendingLink -Stem $stem }
            }

            Trigger-Vercel -Url $cfg.vercelDeployHook -Reason "post-upload:$name" | Out-Null

            # Schedule the delayed redeploy so the IA-derived thumbnail
            # gets baked into vods.json on the next build
            Queue-DelayedRedeploy -Config $cfg -Reason "thumb-catchup:$name"

            # deleteAfterUpload channels don't keep a local copy - but only delete
            # when IA actually confirmed the file; an unconfirmed upload falls back
            # to archived\ so the only copy is never destroyed on a maybe.
            if ([bool]$cfg.deleteAfterUpload -and $visible) {
                try {
                    Remove-Item -LiteralPath $f.FullName -Force
                    Write-Log "Deleted local copy (IA-confirmed): $name" -Tag 'upload'
                } catch {
                    Write-Log "Delete failed: $($_.Exception.Message)" -Tag 'upload' -Level ERROR
                }
            } else {
                if ([bool]$cfg.deleteAfterUpload) {
                    Write-Log "deleteAfterUpload set but IA never confirmed $name - keeping it in archived\ for safety." -Tag 'upload' -Level WARN
                }
                $dest = Join-Path $cfg.paths.archived $name
                try {
                    # -LiteralPath so brackets in filename aren't treated as wildcards
                    Move-Item -LiteralPath $f.FullName -Destination $dest -Force
                    Write-Log "Archived locally: $name" -Tag 'upload'
                } catch {
                    Write-Log "Archive move failed: $($_.Exception.Message)" -Tag 'upload' -Level ERROR
                }
            }

            $inflight.Remove($f.FullName) | Out-Null
        }

        # Even when there's no work in approved\, still service the queue
        Process-RedeployQueue -Config $cfg

    } catch {
        Write-Log "Upload loop error: $($_.Exception.Message)" -Tag 'upload' -Level ERROR
    }

    Start-Sleep -Seconds 15
}
