[CmdletBinding()]
param([string]$ConfigPath = (Join-Path $PSScriptRoot 'config.json'), [string]$Destination = '')
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$cfg = Get-Content -Raw -LiteralPath $ConfigPath | ConvertFrom-Json
$pidDir = Join-Path $root '.tools/native/run'
if (Test-Path (Join-Path $pidDir 'seaweedfs.pid')) { throw 'Stop SeaweedFS before backup. Keep Qdrant running for its snapshot API.' }
$neoPidFile = Join-Path $pidDir 'neo4j.pid'
if (Test-Path $neoPidFile) {
    $neoProc = Get-Process -Id ([int](Get-Content -Raw $neoPidFile)) -ErrorAction SilentlyContinue
    if ($neoProc) { throw 'Stop Neo4j cleanly with Ctrl+C in its console window before backup.' }
    Remove-Item -LiteralPath $neoPidFile -Force
}
$preflight = [Net.Sockets.TcpClient]::new()
try { $preflight.Connect('127.0.0.1',[int]$cfg.seaweedfs.s3); throw 'SeaweedFS S3 still accepts connections; stop it before backup.' }
catch [System.Net.Sockets.SocketException] { }
finally { $preflight.Dispose() }
$preflight = [Net.Sockets.TcpClient]::new()
try { $preflight.Connect('127.0.0.1',[int]$cfg.neo4j.bolt); throw 'Neo4j Bolt still accepts connections; stop Neo4j before backup.' }
catch [System.Net.Sockets.SocketException] { }
finally { $preflight.Dispose() }
if (-not $Destination) { $Destination = Join-Path $root ('backups/native-' + (Get-Date -Format 'yyyyMMdd-HHmmss')) }
$dest = [IO.Path]::GetFullPath($Destination); New-Item -ItemType Directory -Force -Path $dest | Out-Null
$neo = Get-ChildItem (Join-Path $root '.tools/native/neo4j') -Filter neo4j-admin.bat -Recurse | Select-Object -First 1
if (-not $neo) { throw 'Install native Neo4j first.' }
$env:NEO4J_HOME = Split-Path (Split-Path $neo.FullName -Parent) -Parent
$env:NEO4J_CONF = Join-Path $env:NEO4J_HOME 'conf'
& $neo.FullName database dump neo4j --to-path $dest
if ($LASTEXITCODE -ne 0) { throw 'Neo4j supported database dump failed; backup incomplete.' }
# Qdrant snapshots are created through its documented REST API; store the downloaded snapshot files.
# Do not create or mutate a collection as part of backup. Snapshot every existing collection explicitly.
$collections = (Invoke-RestMethod -Uri "http://127.0.0.1:$($cfg.qdrant.http)/collections").result.collections
foreach ($c in $collections) {
    $snap = Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:$($cfg.qdrant.http)/collections/$($c.name)/snapshots"
    $file = Join-Path $dest ("qdrant-$($c.name)-$($snap.result.name)")
    Invoke-WebRequest -Uri "http://127.0.0.1:$($cfg.qdrant.http)/collections/$($c.name)/snapshots/$($snap.result.name)" -OutFile $file
}
# SeaweedFS data is backed up only after a clean stop so filer metadata and volume files are consistent.
$sw = Join-Path $root $cfg.seaweedfs.data
if (Test-Path -LiteralPath $sw) { Copy-Item -LiteralPath $sw -Destination (Join-Path $dest 'seaweedfs') -Recurse }
Get-ChildItem -LiteralPath $dest -File -Recurse | Get-FileHash -Algorithm SHA256 | Export-Csv -NoTypeInformation -LiteralPath (Join-Path $dest 'sha256.csv')
Write-Output "Backup created at $dest. Existing historical Docker volumes were not read or modified."
