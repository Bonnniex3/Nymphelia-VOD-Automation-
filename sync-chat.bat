@echo off
REM Manual one-shot chat-link sync for an externalUpload channel: scans the
REM channel's Internet Archive item(s) for VODs uploaded elsewhere and links any
REM that aren't linked yet (downloads their Twitch chat into Supabase). Safe to
REM run any time - the background watcher does this automatically every ~30 min;
REM this just forces a pass now. Pass a channel key as the first argument;
REM defaults to minorikyun.
setlocal
set "CH=%~1"
if "%CH%"=="" set "CH=minorikyun"
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0chat-link-watcher.ps1" -Channel %CH% -Once
echo.
pause
