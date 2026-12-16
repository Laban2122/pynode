# Registers pynode (and wallet_server, if present) to start at boot, hidden,
# as the current user. Copy this script into your runtime folder (next to
# pynode.exe and config.json) and run it from an elevated PowerShell, or pass
# -Dir. Re-running replaces the existing tasks.
#
#   - S4U logon: runs whether or not you are logged in, no stored password, no window.
#   - wallet_server (optional, separate project) starts 2 minutes after boot so
#     pynode and the network are up first (it detects its pairing IP at startup).
#   - Restarted up to 3 times if it crashes; no run-time limit.
#
# Control the tasks with nodectl.ps1. Remove them with:
#   Unregister-ScheduledTask pynode, wallet_server -Confirm:$false

#   -WalletIp <ip>: start wallet_server with --ip <ip>, so it never auto-detects
#     at boot. Use the address your phone connects to (e.g. a Tailscale IP); its
#     TLS certificate then stays the same and the phone keeps trusting it.

param(
    [string]$Dir      = $PSScriptRoot,
    [string]$User     = "$env:USERDOMAIN\$env:USERNAME",
    [string]$WalletIp = ""
)

if (-not (Test-Path (Join-Path $Dir "pynode.exe"))) {
    Write-Error "pynode.exe not found in $Dir (pass -Dir <runtime folder>)"
    exit 1
}

$principal = New-ScheduledTaskPrincipal -UserId $User -LogonType S4U -RunLevel Limited
$settings  = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable `
    -MultipleInstances IgnoreNew -Priority 5

$tasks = @(
    @{ Name = "pynode";        Exe = "pynode.exe";        Delay = "PT0S"; Args = "" },
    @{ Name = "wallet_server"; Exe = "wallet_server.exe"; Delay = "PT2M";
       Args = $(if ($WalletIp) { "--ip $WalletIp" } else { "" }) }
)
foreach ($t in $tasks) {
    $exe = Join-Path $Dir $t.Exe
    if (-not (Test-Path $exe)) { Write-Host "Skipped $($t.Name): $($t.Exe) not in $Dir"; continue }
    $actionArgs = @{ Execute = $exe; WorkingDirectory = $Dir }
    if ($t.Args) { $actionArgs.Argument = $t.Args }
    $action  = New-ScheduledTaskAction @actionArgs
    $trigger = New-ScheduledTaskTrigger -AtStartup
    $trigger.Delay = $t.Delay
    Register-ScheduledTask -TaskName $t.Name -Action $action -Trigger $trigger `
        -Principal $principal -Settings $settings -Force | Out-Null
    Write-Host "Registered task: $($t.Name) $($t.Args)"
}
