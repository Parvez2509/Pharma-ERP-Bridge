' Pharma ERP Local Bridge — silent background start (no console window).
' Safe to run multiple times: exits quietly if port 5000 is already in use.

Option Explicit

Dim shell, fso, folder, exe, bridgeExe, serverJs, checkCmd, exitCode

Set shell = CreateObject("WScript.Shell")
Set fso = CreateObject("Scripting.FileSystemObject")
folder = fso.GetParentFolderName(WScript.ScriptFullName)

bridgeExe = folder & "\LocalBridge.exe"
If Not fso.FileExists(bridgeExe) Then bridgeExe = folder & "\node.exe"
serverJs = folder & "\server.js"

If Not fso.FileExists(bridgeExe) Then
  MsgBox "LocalBridge.exe / node.exe not found in:" & vbCrLf & folder, vbCritical, "Pharma Local Bridge"
  WScript.Quit 1
End If

If Not fso.FileExists(serverJs) Then
  MsgBox "server.js not found in:" & vbCrLf & folder, vbCritical, "Pharma Local Bridge"
  WScript.Quit 1
End If

If Not fso.FileExists(folder & "\.env") Then
  MsgBox "Missing .env — copy .env.example to .env and set Supabase keys.", vbExclamation, "Pharma Local Bridge"
  WScript.Quit 1
End If

' Already listening? Do nothing.
checkCmd = "powershell -NoProfile -WindowStyle Hidden -Command ""try { $c = New-Object Net.Sockets.TcpClient('127.0.0.1', 5000); $c.Close(); exit 0 } catch { exit 1 }"""
exitCode = shell.Run(checkCmd, 0, True)
If exitCode = 0 Then WScript.Quit 0

shell.CurrentDirectory = folder
' WindowStyle 0 = hidden (no black console)
shell.Run """" & bridgeExe & """ """ & serverJs & """", 0, False
WScript.Quit 0
