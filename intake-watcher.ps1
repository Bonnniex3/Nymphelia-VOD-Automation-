# Stage 2: Watches the incoming folder.
#
# Two file types are handled:
#   .ts  - what streamlink writes for Twitch HLS streams. We remux to .mp4
#          (stream-copy, no re-encode) so IA's deriver works and Windows can
#          generate thumbnails. The source .ts is deleted on success.
#   .mp4 - a manually-dropped file (or a legacy recording). Moved as-is to
#          pending\ without remuxing.
#
# In both cases the final .mp4 ends up in pending\ for the human approval step.

. "$PSScriptRoot\lib\common.ps1"

$cfg = Get-Config
Ensure-Folders -Config $cfg

Write-Log "Intake watcher starting on $($cfg.paths.incoming)" -Tag 'intake'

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
                param($scriptRoot, $filePath, $pendingPath, $stableSeconds, $ffmpegExe)
                . "$scriptRoot\lib\common.ps1"

                $name = Split-Path $filePath -Leaf
                $ext  = [System.IO.Path]::GetExtension($filePath).ToLower()
                Write-Log "Watching for stability: $name" -Tag 'intake'

                $ok = Wait-FileStable -Path $filePath -StableSeconds $stableSeconds
                if (-not $ok) {
                    Write-Log "File disappeared before stable: $filePath" -Tag 'intake' -Level WARN
                    return
                }

                if ($ext -eq '.ts') {
                    # Remux to .mp4 in the same folder, then move to pending.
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

                    # Move the new .mp4 to pending
                    $cfg = Get-Config
                    $dest = Join-Path $pendingPath ([System.IO.Path]::GetFileName($mp4))
                    try {
                        Move-Item -LiteralPath $mp4 -Destination $dest -Force
                        Write-Log "Moved to pending: $([System.IO.Path]::GetFileName($mp4))" -Tag 'intake'
                        Notify-Pending -FileName ([System.IO.Path]::GetFileName($mp4)) -Config $cfg
                    } catch {
                        Write-Log "Move failed: $($_.Exception.Message)" -Tag 'intake' -Level ERROR
                    }
                }
                else {
                    # Already .mp4 - just move as-is
                    $cfg = Get-Config
                    $dest = Join-Path $pendingPath $name
                    try {
                        Move-Item -LiteralPath $filePath -Destination $dest -Force
                        Write-Log "Moved to pending: $name" -Tag 'intake'
                        Notify-Pending -FileName $name -Config $cfg
                    } catch {
                        Write-Log "Move failed: $($_.Exception.Message)" -Tag 'intake' -Level ERROR
                    }
                }
            } -ArgumentList $PSScriptRoot, $f.FullName, $cfg.paths.pending, $cfg.fileStableSeconds, $cfg.ffmpegExe | Out-Null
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
