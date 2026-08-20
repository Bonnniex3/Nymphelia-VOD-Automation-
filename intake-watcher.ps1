# Stage 2: Watches the incoming folder.
#
# Two file types are handled:
#   .ts  - what streamlink writes for Twitch HLS streams. We remux to .mp4
#          (stream-copy, no re-encode) so IA's deriver works and Windows can
#          generate thumbnails. The source .ts is deleted on success.
#   .mp4 - a manually-dropped file (or a legacy recording). Moved as-is to
#          pending\ without remuxing.
#
# In both cases the final .mp4 ends up in pending\ for the human approval step,
# UNLESS the channel is autoApprove - then it skips pending\ and drops the .mp4
# straight into approved\ so it uploads with no review.
#
#   -Channel <key>  which channel block in config.json to watch.
#                   Defaults to config.defaultChannel.

param([string] $Channel)

. "$PSScriptRoot\lib\common.ps1"

$cfg = Get-Config -Channel $Channel
Set-LogContext -Channel $cfg.channelKey

# Only one intake watcher per channel - a duplicate would double-remux files.
$instanceLock = Enter-SingleInstance -Name "$($cfg.channelKey)-intake"
if (-not $instanceLock) {
    Write-Log "Another intake watcher for '$($cfg.channelKey)' is already running; this instance exits." -Tag 'intake' -Level WARN
    exit
}

Ensure-Folders -Config $cfg

$autoApprove = [bool]$cfg.autoApprove
$gate = if ($autoApprove) { 'auto-approve (no review)' } else { 'manual review' }
Write-Log "Intake watcher starting on $($cfg.paths.incoming)  [$gate]" -Tag 'intake'

# Track files we're already processing so we don't double-handle
$inflight = @{}

while ($true) {
    try {
        $files = @(Get-ChildItem -Path $cfg.paths.incoming -File -ErrorAction SilentlyContinue |
                   Where-Object { $_.Extension -in '.ts', '.mp4' })

        foreach ($f in $files) {
            if ($inflight.ContainsKey($f.FullName)) { continue }
            $inflight[$f.FullName] = $true

            Start-Job -ScriptBlock {
                param($scriptRoot, $filePath, $channel, $autoApprove, $pendingPath, $approvedPath, $stableSeconds, $ffmpegExe)
                . "$scriptRoot\lib\common.ps1"
                Set-LogContext -Channel $channel

                # autoApprove channels skip pending\ and go straight to approved\;
                # from there the upload watcher routes on defaultItemId.
                if ($autoApprove) { $destDir = $approvedPath; $stage = 'approved' }
                else              { $destDir = $pendingPath;  $stage = 'pending'  }

                $name = Split-Path $filePath -Leaf
                $ext  = [System.IO.Path]::GetExtension($filePath).ToLower()
                Write-Log "Watching for stability: $name" -Tag 'intake'

                $ok = Wait-FileStable -Path $filePath -StableSeconds $stableSeconds
                if (-not $ok) {
                    Write-Log "File disappeared before stable: $filePath" -Tag 'intake' -Level WARN
                    return
                }

                # Produce the final .mp4 path to move. For .ts we remux first;
                # for .mp4 we move the file as-is.
                if ($ext -eq '.ts') {
                    $base   = [System.IO.Path]::GetFileNameWithoutExtension($filePath)
                    $folder = Split-Path -Parent $filePath
                    $mp4    = Join-Path $folder "$base.mp4"

                    Write-Log "Remuxing .ts -> .mp4: $name" -Tag 'intake'
                    $start  = Get-Date
                    $okRemux = Invoke-Remux -InputPath $filePath -OutputPath $mp4 -FfmpegExe $ffmpegExe
                    if (-not $okRemux) {
                        Write-Log "Remux FAILED: $name (.ts kept for inspection)" -Tag 'intake' -Level ERROR
                        return
                    }
                    $secs = [math]::Round(((Get-Date) - $start).TotalSeconds, 1)
                    Write-Log "Remux OK in ${secs}s: $name" -Tag 'intake'

                    # Source .ts no longer needed
                    try { Remove-Item -LiteralPath $filePath -Force } catch {
                        Write-Log "Could not delete source .ts: $($_.Exception.Message)" -Tag 'intake' -Level WARN
                    }
                    $moveSrc = $mp4
                }
                else {
                    # Already .mp4 - move as-is
                    $moveSrc = $filePath
                }

                $finalName = [System.IO.Path]::GetFileName($moveSrc)
                $dest      = Join-Path $destDir $finalName
                try {
                    Move-Item -LiteralPath $moveSrc -Destination $dest -Force
                    Write-Log "Moved to ${stage}: $finalName" -Tag 'intake'
                    if ($autoApprove) {
                        Write-Log "Auto-approved (no review): $finalName" -Tag 'intake'
                    } else {
                        Notify-Pending -FileName $finalName -Config (Get-Config -Channel $channel)
                    }
                } catch {
                    Write-Log "Move failed: $($_.Exception.Message)" -Tag 'intake' -Level ERROR
                }
            } -ArgumentList $PSScriptRoot, $f.FullName, $cfg.channelKey, $autoApprove, $cfg.paths.pending, $cfg.paths.approved, $cfg.fileStableSeconds, $cfg.ffmpegExe | Out-Null
        }

        # Reap finished jobs
        Get-Job | Where-Object { $_.State -in 'Completed','Failed','Stopped' } | ForEach-Object {
            Receive-Job $_ -ErrorAction SilentlyContinue | Out-Null
            Remove-Job $_ -Force
        }

        # Drop entries from inflight whose files are gone from incoming
        $stillThere = @($files | ForEach-Object { $_.FullName })
        foreach ($k in @($inflight.Keys)) {
            if ($stillThere -notcontains $k) { $inflight.Remove($k) | Out-Null }
        }

    } catch {
        Write-Log "Intake loop error: $($_.Exception.Message)" -Tag 'intake' -Level ERROR
    }

    Start-Sleep -Seconds 10
}
