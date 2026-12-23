[CmdletBinding()]
param([int]$ApiPort = 8000, [int]$FrontendPort = 5173, [int]$SeaweedS3Port = 18333)

$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$runRoot = Join-Path $root 'data/demo/run'

if (-not ('DemoConsoleSignal' -as [type])) {
    Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class DemoConsoleSignal {
    [DllImport("kernel32.dll", SetLastError=true)] public static extern bool FreeConsole();
    [DllImport("kernel32.dll", SetLastError=true)] public static extern bool AttachConsole(uint processId);
    [DllImport("kernel32.dll", SetLastError=true)] public static extern uint GetConsoleProcessList(uint[] processList, uint processCount);
    [DllImport("kernel32.dll", SetLastError=true)] public static extern bool GenerateConsoleCtrlEvent(uint eventCode, uint processGroupId);
    [DllImport("kernel32.dll", SetLastError=true)] public static extern bool SetConsoleCtrlHandler(IntPtr handler, bool add);
}
'@
}

function Get-Descendants([int]$ParentId) {
    $all = @(Get-CimInstance Win32_Process -ErrorAction SilentlyContinue)
    $found = [System.Collections.Generic.HashSet[int]]::new()
    [void]$found.Add($ParentId)
    do {
        $changed = $false
        foreach ($item in $all) {
            if ($found.Contains([int]$item.ParentProcessId) -and $found.Add([int]$item.ProcessId)) { $changed = $true }
        }
    } while ($changed)
    return @($found)
}

function Stop-Tracked([string]$Name, [string]$ExpectedFragment, [int[]]$Ports) {
    $marker = Join-Path $runRoot "$Name.pid"
    if (-not (Test-Path -LiteralPath $marker)) { return }
    $id = 0
    if (-not [int]::TryParse((Get-Content -Raw -LiteralPath $marker), [ref]$id)) { throw "Invalid $Name PID marker; preserved for manual review." }
    $proc = Get-CimInstance Win32_Process -Filter "ProcessId=$id" -ErrorAction SilentlyContinue
    if (-not $proc) { Remove-Item -LiteralPath $marker -Force; return }
    if (-not $proc.CommandLine -or $proc.CommandLine -notlike "*$ExpectedFragment*") {
        throw "Tracked $Name PID no longer matches its expected command. No process was stopped; marker preserved."
    }

    [void][DemoConsoleSignal]::FreeConsole()
    if (-not [DemoConsoleSignal]::AttachConsole([uint32]$id)) { throw "Could not attach to the tracked $Name console; process and marker preserved." }
    try {
        $members = [uint32[]]::new(128)
        $count = [DemoConsoleSignal]::GetConsoleProcessList($members, [uint32]$members.Length)
        $consoleIds = @($members | Select-Object -First ([Math]::Min([int]$count, $members.Length)) | ForEach-Object { [int]$_ })
        $ownedIds = @(Get-Descendants $id) + @($PID)
        $unexpected = @($consoleIds | Where-Object { $_ -notin $ownedIds })
        if ($unexpected.Count) { throw "The $Name console contains unrelated processes. No signal was sent; marker preserved." }
        [void][DemoConsoleSignal]::SetConsoleCtrlHandler([IntPtr]::Zero, $true)
        if (-not [DemoConsoleSignal]::GenerateConsoleCtrlEvent(0, 0)) { throw "Could not request graceful $Name shutdown; marker preserved." }
    } finally {
        [void][DemoConsoleSignal]::FreeConsole()
        [void][DemoConsoleSignal]::SetConsoleCtrlHandler([IntPtr]::Zero, $false)
    }

    $until = [DateTime]::UtcNow.AddSeconds(60)
    do {
        $remaining = @(Get-Descendants $id | Where-Object { Get-Process -Id $_ -ErrorAction SilentlyContinue })
        $listeners = @($Ports | ForEach-Object { Get-NetTCPConnection -State Listen -LocalPort $_ -ErrorAction SilentlyContinue })
        if (-not $remaining.Count -and -not $listeners.Count) { Remove-Item -LiteralPath $marker -Force; Write-Host "Stopped $Name gracefully."; return }
        Start-Sleep -Seconds 1
    } while ([DateTime]::UtcNow -lt $until)
    throw "$Name shutdown did not complete within 60 seconds. The PID marker and data were preserved; no force-kill was issued."
}

# Stop application consumers first so the provider worker closes its database handles.
Stop-Tracked 'frontend' 'npm' @($FrontendPort)
Stop-Tracked 'backend' 'uvicorn' @($ApiPort)
Stop-Tracked 'seaweedfs' 'weed.exe' @(19333,18080,18888,$SeaweedS3Port)
Write-Host 'Demo services stopped. Persistent demo data and private logs were retained under data/demo.'
