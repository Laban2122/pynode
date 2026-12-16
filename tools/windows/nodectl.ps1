# Control the pynode / wallet_server boot tasks (see install_autostart.ps1).
#   .\nodectl.ps1 status
#   .\nodectl.ps1 start   [pynode|wallet_server|all]
#   .\nodectl.ps1 stop    [pynode|wallet_server|all]
#   .\nodectl.ps1 restart [pynode|wallet_server|all]
# stop/restart ask for admin (UAC): the tasks run in a background session, and
# Stop-ScheduledTask alone only ends the PyInstaller launcher, not the real
# server process, so the leftovers are killed by name.

param(
    [ValidateSet("status", "start", "stop", "restart")][string]$Cmd = "status",
    [ValidateSet("pynode", "wallet_server", "all")][string]$Target = "all"
)

$order = @("pynode", "wallet_server")   # start order: wallet_server needs pynode's RPC
$ports = @{ pynode = 8888; wallet_server = 5000 }
$names = @(if ($Target -eq "all") { $order } else { $Target }) |
    Where-Object { Get-ScheduledTask -TaskName $_ -ErrorAction SilentlyContinue }
if (-not $names) { Write-Error "No matching scheduled task (run install_autostart.ps1 first)"; exit 1 }

function Test-Admin {
    ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole(
        [Security.Principal.WindowsBuiltInRole]::Administrator)
}

function Start-Nodes {
    foreach ($n in $order) {
        if ($names -contains $n) { Start-ScheduledTask -TaskName $n; Start-Sleep 10 }
    }
}

if ($Cmd -in "stop", "restart") {
    if (-not (Test-Admin)) {
        Start-Process powershell -Verb RunAs -Wait -ArgumentList `
            "-NoProfile -ExecutionPolicy Bypass -File `"$PSCommandPath`" $Cmd $Target"
    } else {
        foreach ($n in $names) {
            Stop-ScheduledTask -TaskName $n -ErrorAction SilentlyContinue
            taskkill /F /T /IM "$n.exe" 2>&1 | Out-Null
        }
        Start-Sleep 3
        if ($Cmd -eq "restart") { Start-Nodes }
        return
    }
}
elseif ($Cmd -eq "start") {
    Start-Nodes
}

foreach ($n in $names) {
    [pscustomobject]@{
        Name      = $n
        Task      = (Get-ScheduledTask -TaskName $n).State
        Port      = $ports[$n]
        Listening = [bool](Get-NetTCPConnection -LocalPort $ports[$n] -State Listen -ErrorAction SilentlyContinue)
    }
}
