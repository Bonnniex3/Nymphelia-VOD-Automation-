' Launches a PowerShell watcher script completely hidden - no console window,
' not even a brief flash on start or at logon. Task Scheduler runs this via
' wscript.exe (which has no window of its own); it starts PowerShell with
' window style 0 (hidden) and waits, so the task stays in the "Running" state
' and Stop/Start-ScheduledTask (pause.bat / resume.bat) keep working.
'
' Usage (from the scheduled task action):
'   wscript.exe "run-hidden.vbs" "C:\path\to\script.ps1" [channelKey]
'
'   arg 0 = full path to the .ps1 to run
'   arg 1 = (optional) channel key, passed through as  -Channel <key>
Option Explicit

Dim shell, args, psScript, channel, cmd
Set shell = CreateObject("WScript.Shell")
Set args  = WScript.Arguments

If args.Count < 1 Then
    WScript.Quit 1
End If

psScript = args(0)
cmd = "powershell.exe -NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File """ & psScript & """"

If args.Count >= 2 Then
    channel = args(1)
    If Len(channel) > 0 Then
        cmd = cmd & " -Channel " & channel
    End If
End If

' 0 = hidden window; True = wait for PowerShell to exit (keeps this wscript
' alive as the task's process, so the task shows as Running and can be stopped).
shell.Run cmd, 0, True
