@echo off
REM Bulk-download past Twitch VODs as proper MP4s.
REM Drag a .txt file onto this .bat OR run without arguments for interactive mode.
if "%~1"=="" (
    powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0batch-download.ps1"
) else (
    powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0batch-download.ps1" -InputFile "%~1"
)
echo.
pause
