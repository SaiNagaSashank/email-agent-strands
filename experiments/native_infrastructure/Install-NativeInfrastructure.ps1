[CmdletBinding()]
param([switch]$Force)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$tools = Join-Path $root '.tools/native'
$downloads = Join-Path $tools 'downloads'
New-Item -ItemType Directory -Force -Path $downloads, $tools | Out-Null

function Get-Archive([string]$Name, [string]$Uri, [string]$Destination) {
    if ((Test-Path -LiteralPath $Destination) -and -not $Force) { return }
    $tmp = "$Destination.partial"
    Remove-Item -LiteralPath $tmp -Force -ErrorAction SilentlyContinue
    Invoke-WebRequest -Uri $Uri -OutFile $tmp
    if ((Get-Item -LiteralPath $tmp).Length -lt 1024) { throw "$Name archive download is unexpectedly small" }
    Move-Item -LiteralPath $tmp -Destination $Destination -Force
}
function Expand-Safe([string]$Archive, [string]$Destination) {
    $full = [IO.Path]::GetFullPath($Destination)
    if ((Test-Path -LiteralPath $full) -and -not $Force) { return }
    if (Test-Path -LiteralPath $full) { Remove-Item -LiteralPath $full -Recurse -Force }
    New-Item -ItemType Directory -Force -Path $full | Out-Null
    Expand-Archive -LiteralPath $Archive -DestinationPath $full -Force
}

$qZip = Join-Path $downloads 'qdrant-v1.20.4-windows.zip'
Get-Archive 'Qdrant' 'https://github.com/qdrant/qdrant/releases/download/v1.20.4/qdrant-x86_64-pc-windows-msvc.zip' $qZip
$qHash = (Get-FileHash -LiteralPath $qZip -Algorithm SHA256).Hash
if ($qHash -ne 'ED34C8209086A91829E1315BB8771611ADA1EA6AC92D5A3D81630DAD3E33D0A0') { throw "Qdrant archive hash mismatch: $qHash" }
Expand-Safe $qZip (Join-Path $tools 'qdrant')

$nZip = Join-Path $downloads 'neo4j-community-2026.11.0-windows.zip'
Get-Archive 'Neo4j Community 2026.11.0' 'https://dist.neo4j.org/neo4j-community-2026.11.0-windows.zip' $nZip
Expand-Safe $nZip (Join-Path $tools 'neo4j')

$sZip = Join-Path $downloads 'seaweedfs-4.57-windows.zip'
Get-Archive 'SeaweedFS 4.57' 'https://github.com/seaweedfs/seaweedfs/releases/download/4.57/windows_amd64.zip' $sZip
Expand-Safe $sZip (Join-Path $tools 'seaweedfs')

$executables = Get-ChildItem -LiteralPath $tools -Recurse -File | Where-Object Name -in @('qdrant.exe','neo4j.bat','weed.exe')
if (-not ($executables.Name -contains 'qdrant.exe')) { throw 'qdrant.exe not found in extracted archive' }
if (-not ($executables.Name -contains 'neo4j.bat')) { throw 'neo4j.bat not found in extracted archive' }
if (-not ($executables.Name -contains 'weed.exe')) { throw 'weed.exe not found in extracted archive' }
$executables | Select-Object Name,FullName,@{n='Version';e={ if ($_.Name -eq 'weed.exe') { (& $_.FullName version 2>&1 | Select-Object -First 1) } elseif ($_.Name -eq 'qdrant.exe') { (& $_.FullName --version 2>&1 | Select-Object -First 1) } else { '2026.11.0 Community' } }} | Format-Table -AutoSize
