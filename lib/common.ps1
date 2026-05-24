# Shared helpers: config loading, logging, paths.
# Dot-source from each script:  . "$PSScriptRoot\lib\common.ps1"

# $PSCommandPath inside this dot-sourced file is always lib\common.ps1,
# regardless of who sourced us. So Root is its parent's parent.
$script:Root       = Split-Path -Parent (Split-Path -Parent $PSCommandPath)
$script:ConfigPath = Join-Path $script:Root 'config.json'
$script:LogDir     = Join-Path $script:Root 'logs'

if (-not (Test-Path $script:LogDir)) {
    New-Item -ItemType Directory -Path $script:LogDir -Force | Out-Null
}

function Get-Config {
    Get-Content $script:ConfigPath -Raw | ConvertFrom-Json
}

function Write-Log {
    param(
        [Parameter(Mandatory)] [string] $Message,
        [string] $Tag = 'main',
        [ValidateSet('INFO','WARN','ERROR')] [string] $Level = 'INFO'
    )
    $stamp = Get-Date -Format 'yyyy-MM-dd HH:mm:ss'
    $line  = "[$stamp] [$Level] [$Tag] $Message"
    $file  = Join-Path $script:LogDir ("{0:yyyy-MM-dd}.log" -f (Get-Date))
    # Three watcher processes share this log file. If one is mid-write when
    # another tries to open it, we retry briefly instead of erroring out.
    for ($i = 0; $i -lt 6; $i++) {
        try {
            Add-Content -LiteralPath $file -Value $line -Encoding utf8 -ErrorAction Stop
            break
        } catch {
            Start-Sleep -Milliseconds (40 * ($i + 1))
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
