[CmdletBinding()]
param([string[]]$Service = @('seaweedfs','qdrant'), [string]$ConfigPath = (Join-Path $PSScriptRoot 'config.json'))
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$cfg = Get-Content -Raw -LiteralPath $ConfigPath | ConvertFrom-Json
$run = Join-Path $root '.tools/native/run'
foreach ($name in $Service) {
    if ($name -notin @('seaweedfs','qdrant','neo4j')) { throw "Unknown managed service: $name" }
    $file = Join-Path $run "$name.pid"
    if (-not (Test-Path -LiteralPath $file)) { continue }
    $id = [int](Get-Content -Raw -LiteralPath $file)
    $proc = Get-Process -Id $id -ErrorAction SilentlyContinue
    if ($proc) {
        $expected = if ($name -eq 'seaweedfs') { 'weed' } elseif ($name -eq 'neo4j') { 'cmd' } else { 'qdrant' }
        if ($proc.ProcessName -ne $expected) {
            Write-Warning "Tracked PID $id has been reused; leaving the unrelated process untouched and clearing the stale marker."
            Remove-Item -LiteralPath $file -Force
            continue
        }
        if ($name -eq 'neo4j') {
            if (-not ('NativeConsoleSignal' -as [type])) {
                Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class NativeConsoleSignal {
    [DllImport("kernel32.dll", SetLastError=true)] public static extern bool FreeConsole();
    [DllImport("kernel32.dll", SetLastError=true)] public static extern bool AttachConsole(uint processId);
    [DllImport("kernel32.dll", SetLastError=true)] public static extern uint GetConsoleProcessList(uint[] processList, uint processCount);
    [DllImport("kernel32.dll", SetLastError=true)] public static extern bool GenerateConsoleCtrlEvent(uint eventCode, uint processGroupId);
    [DllImport("kernel32.dll", SetLastError=true)] public static extern bool SetConsoleCtrlHandler(IntPtr handler, bool add);
    [DllImport("user32.dll", SetLastError=true)] public static extern bool PostMessage(IntPtr hwnd, uint msg, IntPtr wParam, IntPtr lParam);
}
'@
            }
            [void][NativeConsoleSignal]::FreeConsole()
            if (-not [NativeConsoleSignal]::AttachConsole([uint32]$id)) { throw "Could not attach to Neo4j console PID $id; leaving Neo4j running." }
            try {
                [void][NativeConsoleSignal]::SetConsoleCtrlHandler([IntPtr]::Zero, $true)
                if (-not [NativeConsoleSignal]::GenerateConsoleCtrlEvent(0, 0)) { throw "Could not send Ctrl+C to Neo4j console PID $id; leaving Neo4j running." }
            } finally {
                [void][NativeConsoleSignal]::FreeConsole()
                [void][NativeConsoleSignal]::SetConsoleCtrlHandler([IntPtr]::Zero, $false)
            }
            $stopped = $false
            for ($attempt = 0; $attempt -lt 30; $attempt++) {
                $proc.Refresh()
                $listener = @(Get-NetTCPConnection -State Listen -LocalPort ([int]$cfg.neo4j.bolt) -ErrorAction SilentlyContinue)
                if ($proc.HasExited -and -not $listener.Count) { $stopped = $true; break }
                Start-Sleep -Seconds 1
            }
            if (-not $stopped) {
                $proc.Refresh()
                $listener = @(Get-NetTCPConnection -State Listen -LocalPort ([int]$cfg.neo4j.bolt) -ErrorAction SilentlyContinue)
                if (-not $listener.Count -and -not $proc.HasExited -and $proc.MainWindowHandle -ne [IntPtr]::Zero) {
                    # Ctrl+C already stopped Bolt. Close the remaining console wrapper gracefully.
                    [void][NativeConsoleSignal]::PostMessage($proc.MainWindowHandle, 0x0010, [IntPtr]::Zero, [IntPtr]::Zero)
                    for ($attempt = 0; $attempt -lt 30; $attempt++) {
                        $proc.Refresh()
                        $listener = @(Get-NetTCPConnection -State Listen -LocalPort ([int]$cfg.neo4j.bolt) -ErrorAction SilentlyContinue)
                        if ($proc.HasExited -and -not $listener.Count) { $stopped = $true; break }
                        Start-Sleep -Seconds 1
                    }
                }
            }
            if (-not $stopped) { throw "Neo4j did not finish its console shutdown within 30 seconds; preserving PID marker $id." }
            Remove-Item -LiteralPath $file -Force
            continue
        }
        if (-not ('NativeConsoleSignal' -as [type])) {
            Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class NativeConsoleSignal {
    [DllImport("kernel32.dll", SetLastError=true)] public static extern bool FreeConsole();
    [DllImport("kernel32.dll", SetLastError=true)] public static extern bool AttachConsole(uint processId);
    [DllImport("kernel32.dll", SetLastError=true)] public static extern uint GetConsoleProcessList(uint[] processList, uint processCount);
    [DllImport("kernel32.dll", SetLastError=true)] public static extern bool GenerateConsoleCtrlEvent(uint eventCode, uint processGroupId);
    [DllImport("kernel32.dll", SetLastError=true)] public static extern bool SetConsoleCtrlHandler(IntPtr handler, bool add);
}
'@
        }
        $ports = if ($name -eq 'qdrant') { @([int]$cfg.qdrant.http,[int]$cfg.qdrant.grpc) } else { @([int]$cfg.seaweedfs.master,[int]$cfg.seaweedfs.volume,[int]$cfg.seaweedfs.filer,[int]$cfg.seaweedfs.s3) }
        [void][NativeConsoleSignal]::FreeConsole()
        if (-not [NativeConsoleSignal]::AttachConsole([uint32]$id)) { throw "Could not attach to $name console PID $id; leaving the service running." }
        try {
            $consolePids = [uint32[]]::new(64)
            $consoleCount = [NativeConsoleSignal]::GetConsoleProcessList($consolePids, [uint32]$consolePids.Length)
            $members = @($consolePids | Select-Object -First ([Math]::Min([int]$consoleCount, $consolePids.Length)))
            $unexpected = @($members | Where-Object { $_ -ne [uint32]$id -and $_ -ne [uint32]$PID })
            if ($unexpected.Count) { throw "The $name console is shared with unexpected PIDs ($($unexpected -join ', ')); leaving the service running." }
            [void][NativeConsoleSignal]::SetConsoleCtrlHandler([IntPtr]::Zero, $true)
            if (-not [NativeConsoleSignal]::GenerateConsoleCtrlEvent(0, 0)) { throw "Could not send Ctrl+C to $name PID $id; leaving the service running." }
        } finally {
            [void][NativeConsoleSignal]::FreeConsole()
            [void][NativeConsoleSignal]::SetConsoleCtrlHandler([IntPtr]::Zero, $false)
        }
        $stopped = $false
        for ($attempt = 0; $attempt -lt 60; $attempt++) {
            $proc.Refresh()
            $listeners = @($ports | ForEach-Object { Get-NetTCPConnection -State Listen -LocalPort $_ -ErrorAction SilentlyContinue })
            if ($proc.HasExited -and -not $listeners.Count) { $stopped = $true; break }
            Start-Sleep -Seconds 1
        }
        if (-not $stopped) { throw "$name did not finish graceful Ctrl+C shutdown within 60 seconds; preserving PID marker $id." }
        Remove-Item -LiteralPath $file -Force
    }
    Remove-Item -LiteralPath $file -Force
}
Write-Output 'Stopped tracked native service launcher processes. Persistent data was retained.'
