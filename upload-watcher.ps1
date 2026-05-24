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

. "$PSScriptRoot\lib\common.ps1"

$cfg = Get-Config
Ensure-Folders -Config $cfg

Write-Log "Upload watcher starting on $($cfg.paths.approved)" -Tag 'upload'

function Invoke-IaUpload {
    param([string] $ItemId, [string] $FilePath)
    Write-Log "ia upload $ItemId  ($([System.IO.Path]::GetFileName($FilePath)))" -Tag 'upload'
    & ia upload $ItemId $FilePath --retries=10
    return $LASTEXITCODE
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
        $cfg = Get-Config  # re-read each pass so config edits take effect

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

            Trigger-Vercel -Url $cfg.vercelDeployHook -Reason "post-upload:$name" | Out-Null

            # Schedule the delayed redeploy so the IA-derived thumbnail
            # gets baked into vods.json on the next build
            Queue-DelayedRedeploy -Config $cfg -Reason "thumb-catchup:$name"

            $dest = Join-Path $cfg.paths.archived $name
            try {
                # -LiteralPath so brackets in filename aren't treated as wildcards
                Move-Item -LiteralPath $f.FullName -Destination $dest -Force
                Write-Log "Archived locally: $name" -Tag 'upload'
            } catch {
                Write-Log "Archive move failed: $($_.Exception.Message)" -Tag 'upload' -Level ERROR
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
