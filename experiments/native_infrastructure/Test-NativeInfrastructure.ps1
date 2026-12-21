[CmdletBinding()]
param([string]$ConfigPath = (Join-Path $PSScriptRoot 'config.json'), [switch]$HealthOnly)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$cfg = Get-Content -Raw -LiteralPath $ConfigPath | ConvertFrom-Json
function Probe([string]$name,[string]$url) {
    $uri = [Uri]$url; $tcp = [Net.Sockets.TcpClient]::new()
    try { $tcp.ReceiveTimeout=2500; $tcp.SendTimeout=2500; $tcp.Connect($uri.Host,$uri.Port); [pscustomobject]@{Service=$name;Status='LIVE VERIFIED';Endpoint=$url;Http='TCP reachable'} }
    catch { [pscustomobject]@{Service=$name;Status='BLOCKED';Endpoint=$url;Http=$null;Reason=$_.Exception.GetType().Name} }
    finally { $tcp.Dispose() }
}
$rows = @(
    (Probe 'Qdrant' "http://127.0.0.1:$($cfg.qdrant.http)/healthz"),
    (Probe 'Neo4j HTTP' "http://127.0.0.1:$($cfg.neo4j.http)/"),
    (Probe 'SeaweedFS S3' "http://127.0.0.1:$($cfg.seaweedfs.s3)/")
)
$rows | Format-Table -AutoSize
if ($HealthOnly) { return }
$venvPython = Join-Path $root '.venv/Scripts/python.exe'
if (-not (Test-Path -LiteralPath $venvPython)) { Write-Output 'Python integrations: BLOCKED (dedicated .venv missing)'; return }
$s3Config = Join-Path $root '.tools/native/seaweedfs-s3.json'
if (Test-Path -LiteralPath $s3Config) {
    $s3 = Get-Content -Raw -LiteralPath $s3Config | ConvertFrom-Json
    $env:AWS_ACCESS_KEY_ID = $s3.identities[0].credentials[0].accessKey
    $env:AWS_SECRET_ACCESS_KEY = $s3.identities[0].credentials[0].secretKey
}
& $venvPython (Join-Path $PSScriptRoot 'verify_integrations.py') --config $ConfigPath
exit $LASTEXITCODE
