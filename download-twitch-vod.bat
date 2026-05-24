@echo off
REM Wrapper so you can double-click. Runs the .ps1 with proper exec policy.
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0download-twitch-vod.ps1"
echo.
pause
