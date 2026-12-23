[CmdletBinding()]
param([int]$ApiPort = 8000, [int]$FrontendPort = 5173, [int]$SeaweedS3Port = 18333)

$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$canonicalWorktree = 'F:\mark\strands\.worktrees\integration-latest'
if ($root.TrimEnd('\') -ne $canonicalWorktree) {
    throw "Stop-EmailAgentDemo.ps1 must run from the canonical integration/latest worktree ($canonicalWorktree), not $root."
}
$repoRootCandidate = Split-Path (Split-Path $root -Parent) -Parent
$python = @(
    (Join-Path $root '.venv/Scripts/python.exe'),
    (Join-Path $repoRootCandidate '.venv/Scripts/python.exe')
) | Where-Object { Test-Path -LiteralPath $_ -PathType Leaf } | Select-Object -First 1
if (-not $python) { $python = Join-Path $root '.venv/Scripts/python.exe' }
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

function Stop-Tracked([string]$Name, [string]$ExpectedFragment, [int[]]$Ports, [switch]$StatelessTerminate) {
    $marker = Join-Path $runRoot "$Name.pid"
    if (-not (Test-Path -LiteralPath $marker)) { return }
    $id = 0
    if (-not [int]::TryParse((Get-Content -Raw -LiteralPath $marker), [ref]$id)) { throw "Invalid $Name PID marker; preserved for manual review." }
    $proc = Get-CimInstance Win32_Process -Filter "ProcessId=$id" -ErrorAction SilentlyContinue
    if (-not $proc) { Remove-Item -LiteralPath $marker -Force; return }
    if (-not $proc.CommandLine -or $proc.CommandLine -notlike "*$ExpectedFragment*") {
        throw "Tracked $Name PID no longer matches its expected command. No process was stopped; marker preserved."
    }

    if ($StatelessTerminate) {
        foreach ($descId in (Get-Descendants $id)) {
            Stop-Process -Id $descId -Force -ErrorAction SilentlyContinue
        }
    } else {
        $ownedCsv = (Get-Descendants $id) -join ','
        $pySignal = @"
import ctypes, os, sys, time
k = ctypes.windll.kernel32
target = int(sys.argv[1])
owned = {int(x) for x in sys.argv[2].split(',') if x} | {os.getpid()}
k.FreeConsole()
if not k.AttachConsole(target):
    sys.exit(2)
buf = (ctypes.c_uint32 * 128)()
count = k.GetConsoleProcessList(buf, 128)
members = {buf[i] for i in range(min(count, 128))}
if members - owned:
    sys.exit(3)
k.SetConsoleCtrlHandler(None, True)
if not k.GenerateConsoleCtrlEvent(0, 0):
    sys.exit(4)
time.sleep(0.3)
"@
        & $python -c $pySignal "$id" "$ownedCsv"
        if ($LASTEXITCODE -eq 2) { throw "Could not attach to the tracked $Name console; process and marker preserved." }
        if ($LASTEXITCODE -eq 3) { throw "The $Name console contains unrelated processes. No signal was sent; marker preserved." }
        if ($LASTEXITCODE -eq 4) { throw "Could not request graceful $Name shutdown; marker preserved." }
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
Stop-Tracked 'frontend' 'vite.js' @($FrontendPort) -StatelessTerminate
Stop-Tracked 'backend' 'uvicorn' @($ApiPort)
Stop-Tracked 'seaweedfs' 'weed.exe' @(19333,18080,18888,$SeaweedS3Port)
Write-Host 'Demo services stopped. Persistent demo data and private logs were retained under data/demo.'
