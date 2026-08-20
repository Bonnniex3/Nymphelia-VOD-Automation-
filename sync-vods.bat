@echo off
REM Force a VOD-sync pass now for a syncFromTwitch channel (default: nymphelia)
REM instead of waiting for the background watcher. It compares the channel's saved
REM Twitch VODs against what's already on the site and downloads any that are
REM missing; intake + upload then carry them to the collection automatically.
REM
REM   sync-vods.bat                 -> sync nymphelia now
REM   sync-vods.bat <channel>       -> sync that channel now
REM   sync-vods.bat <channel> dry   -> DRY RUN: list what it WOULD download, fetch nothing
setlocal
set "CH=%~1"
if "%CH%"=="" set "CH=nymphelia"
set "DRY="
if /I "%~2"=="dry"    set "DRY=-DryRun"
if /I "%~2"=="dryrun" set "DRY=-DryRun"
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0vod-sync-watcher.ps1" -Channel %CH% -Once %DRY%
echo.
pause
