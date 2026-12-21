[CmdletBinding()]
param([string]$ConfigPath = (Join-Path $PSScriptRoot 'config.json'))
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$cfg = Get-Content -Raw -LiteralPath $ConfigPath | ConvertFrom-Json
$native = Join-Path $root '.tools/native'
$run = Join-Path $native 'run'
New-Item -ItemType Directory -Force -Path $run | Out-Null
function Resolve-RepoPath([string]$p) { [IO.Path]::GetFullPath((Join-Path $root $p)) }
function New-RandomToken([int]$bytes) { $buffer = [byte[]]::new($bytes); $generator = [Security.Cryptography.RandomNumberGenerator]::Create(); try { $generator.GetBytes($buffer) } finally { $generator.Dispose() }; [Convert]::ToBase64String($buffer) }
function Assert-FreePort([int]$port) {
    $listeners = @(Get-NetTCPConnection -State Listen -LocalPort $port -ErrorAction SilentlyContinue)
    if (-not $listeners.Count) { return }
    $name = if ($port -in @([int]$cfg.qdrant.http,[int]$cfg.qdrant.grpc)) { 'qdrant' } elseif ($port -in @([int]$cfg.neo4j.bolt,[int]$cfg.neo4j.http)) { 'neo4j' } else { 'seaweedfs' }
    $pidFile = Join-Path $run "$name.pid"
    if (Test-Path -LiteralPath $pidFile) {
        $tracked = [int](Get-Content -Raw -LiteralPath $pidFile); $trackedProcess = Get-Process -Id $tracked -ErrorAction SilentlyContinue
        $owners = @($listeners | ForEach-Object { [int]$_.OwningProcess })
        if ($name -eq 'neo4j' -and $trackedProcess -and $trackedProcess.ProcessName -eq 'cmd') {
            $children = @(Get-CimInstance Win32_Process -Filter "ParentProcessId=$tracked" -ErrorAction SilentlyContinue | Select-Object -ExpandProperty ProcessId)
            if (@($owners | Where-Object { $_ -in $children }).Count -eq $owners.Count) { return }
        } elseif ($trackedProcess -and $trackedProcess.ProcessName -eq $name -and @($owners | Where-Object { $_ -eq $tracked }).Count -eq $owners.Count) { return }
    }
    throw "Port $port is already occupied by an untracked process; no service was started."
}
function Start-Tracked([string]$name,[string]$exe,[string[]]$arguments,[string]$working) {
    $pidFile = Join-Path $run "$name.pid"
    if (Test-Path -LiteralPath $pidFile) {
        $old = [int](Get-Content -Raw $pidFile)
        $oldProcess = Get-Process -Id $old -ErrorAction SilentlyContinue
        $expected = if ($name -eq 'seaweedfs') { 'weed' } elseif ($name -eq 'neo4j') { 'cmd' } else { $name }
        if ($oldProcess -and $oldProcess.ProcessName -eq $expected) { return }
        Remove-Item -LiteralPath $pidFile -Force
    }
    $out = Join-Path $run "$name.out.log"; $err = Join-Path $run "$name.err.log"
    if ($name -eq 'neo4j') {
        $p = Start-Process -FilePath $exe -ArgumentList $arguments -WorkingDirectory $working -PassThru -WindowStyle Normal
    } else {
        $p = Start-Process -FilePath $exe -ArgumentList $arguments -WorkingDirectory $working -PassThru -WindowStyle Hidden -RedirectStandardOutput $out -RedirectStandardError $err
    }
    Set-Content -LiteralPath $pidFile -Value $p.Id -NoNewline
}
@($cfg.qdrant.http,$cfg.qdrant.grpc,$cfg.neo4j.bolt,$cfg.neo4j.http,$cfg.seaweedfs.master,$cfg.seaweedfs.volume,$cfg.seaweedfs.filer,$cfg.seaweedfs.s3) | Sort-Object -Unique | ForEach-Object { Assert-FreePort ([int]$_) }
$qExe = (Get-ChildItem (Join-Path $native 'qdrant') -Filter qdrant.exe -Recurse | Select-Object -First 1).FullName
$nBat = (Get-ChildItem (Join-Path $native 'neo4j') -Filter neo4j.bat -Recurse | Select-Object -First 1).FullName
$nAdmin = (Get-ChildItem (Join-Path $native 'neo4j') -Filter neo4j-admin.bat -Recurse | Select-Object -First 1).FullName
$wExe = (Get-ChildItem (Join-Path $native 'seaweedfs') -Filter weed.exe -Recurse | Select-Object -First 1).FullName
if (-not $qExe -or -not $nBat -or -not $nAdmin -or -not $wExe) { throw 'Run Install-NativeInfrastructure.ps1 first.' }
$qData = Resolve-RepoPath $cfg.qdrant.storage; New-Item -ItemType Directory -Force -Path $qData | Out-Null
$qConf = Join-Path $native 'qdrant.yaml'
@("log_level: INFO", "storage:", "  storage_path: '$($qData.Replace('\','/'))'", "service:", "  host: 127.0.0.1", "  http_port: $($cfg.qdrant.http)", "  grpc_port: $($cfg.qdrant.grpc)") | Set-Content -LiteralPath $qConf
Start-Tracked 'qdrant' $qExe @('--config-path',$qConf,'--uri',"http://127.0.0.1:$($cfg.qdrant.http)") $native

$nHome = (Get-ChildItem (Join-Path $native 'neo4j') -Directory | Where-Object { Test-Path (Join-Path $_.FullName 'bin/neo4j.bat') } | Select-Object -First 1).FullName
$nConf = Join-Path $nHome 'conf/neo4j.conf'
$apocSource = Get-ChildItem (Join-Path $nHome 'labs') -Filter 'apoc-*-core.jar' -File | Select-Object -First 1
if (-not $apocSource) { throw 'The Neo4j-matched APOC Core jar was not found under labs; Cognee graph operations require APOC.' }
$pluginDir = Join-Path $nHome 'plugins'
New-Item -ItemType Directory -Force -Path $pluginDir | Out-Null
$apocTarget = Join-Path $pluginDir $apocSource.Name
if (-not (Test-Path -LiteralPath $apocTarget)) { Copy-Item -LiteralPath $apocSource.FullName -Destination $apocTarget }
$nLines = @(Get-Content -LiteralPath $nConf)
$markerIndex = [Array]::IndexOf($nLines, '# email-agent native configuration')
if ($markerIndex -ge 0) { $nLines = @($nLines | Select-Object -First $markerIndex) }
$nativeSettings = [ordered]@{
    'server.default_listen_address'='127.0.0.1'
    'server.bolt.enabled'='true'
    'server.bolt.listen_address'="127.0.0.1:$($cfg.neo4j.bolt)"
    'server.http.enabled'='true'
    'server.http.listen_address'="127.0.0.1:$($cfg.neo4j.http)"
    'server.directories.data'=((Resolve-RepoPath 'data/native/neo4j-data').Replace('\','/'))
    'server.directories.logs'=((Resolve-RepoPath 'data/native/neo4j-logs').Replace('\','/'))
    'server.directories.run'=((Resolve-RepoPath 'data/native/neo4j-run').Replace('\','/'))
    'dbms.security.procedures.allowlist'='apoc.coll.toSet,apoc.create.addLabels,apoc.merge.relationship'
}
foreach ($key in $nativeSettings.Keys) {
    $pattern = '^\s*#?\s*' + [regex]::Escape($key) + '=.*$'
    $updated = $false
    for ($i=0; $i -lt $nLines.Count; $i++) { if ($nLines[$i] -match $pattern) { $nLines[$i] = "$key=$($nativeSettings[$key])"; $updated = $true; break } }
    if (-not $updated) { $nLines += "$key=$($nativeSettings[$key])" }
}
$nLines += '# email-agent native configuration'
Set-Content -LiteralPath $nConf -Value $nLines
$nPassPath = Join-Path $native 'neo4j-test-password.txt'
if (-not (Test-Path -LiteralPath $nPassPath)) {
    $secret = New-RandomToken 24
    Set-Content -LiteralPath $nPassPath -Value $secret -NoNewline
}
$nPass = Get-Content -Raw -LiteralPath $nPassPath
$env:NEO4J_HOME = $nHome
$env:NEO4J_CONF = Join-Path $nHome 'conf'
$initArgs = @('/c', ('call "{0}" dbms set-initial-password "{1}" >nul 2>nul' -f $nAdmin,$nPass))
$init = Start-Process -FilePath 'cmd.exe' -ArgumentList $initArgs -WorkingDirectory $nHome -PassThru -Wait -WindowStyle Hidden
if ($init.ExitCode -ne 0) { Write-Warning 'Neo4j initial password command declined the change; it may already be initialized. Existing native data was preserved.' }
Start-Tracked 'neo4j' 'cmd.exe' @('/c',('call "{0}" console' -f $nBat)) $nHome

$sData = Resolve-RepoPath $cfg.seaweedfs.data
New-Item -ItemType Directory -Force -Path $sData | Out-Null
$s3Config = Join-Path $native 'seaweedfs-s3.json'
if (-not (Test-Path -LiteralPath $s3Config)) {
    $ak = (New-RandomToken 12).Replace('=','').Replace('+','A').Replace('/','B')
    $sk = (New-RandomToken 30).Replace('=','').Replace('+','A').Replace('/','B')
    @{ identities = @(@{ name='local-test'; credentials=@(@{ accessKey=$ak; secretKey=$sk }); actions=@('Read','Write','List','Tagging') }) } | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $s3Config
}
$sCfg = Get-Content -Raw -LiteralPath $s3Config | ConvertFrom-Json
$env:AWS_ACCESS_KEY_ID = $sCfg.identities[0].credentials[0].accessKey
$env:AWS_SECRET_ACCESS_KEY = $sCfg.identities[0].credentials[0].secretKey
$sArgs = @('mini',"-dir=$sData",'-ip=127.0.0.1','-ip.bind=127.0.0.1',"-master.port=$($cfg.seaweedfs.master)","-volume.port=$($cfg.seaweedfs.volume)","-filer.port=$($cfg.seaweedfs.filer)",'-s3',"-s3.port=$($cfg.seaweedfs.s3)","-s3.config=$s3Config")
$oldDebug = $env:debug
try { Remove-Item Env:debug -ErrorAction SilentlyContinue; Start-Tracked 'seaweedfs' $wExe $sArgs $native }
finally { if ($null -ne $oldDebug) { $env:debug = $oldDebug } }
Start-Sleep -Seconds 2
for ($attempt=0; $attempt -lt 60; $attempt++) {
    $ready = $true
    foreach ($port in @([int]$cfg.qdrant.http,[int]$cfg.qdrant.grpc,[int]$cfg.neo4j.bolt,[int]$cfg.neo4j.http,[int]$cfg.seaweedfs.master,[int]$cfg.seaweedfs.volume,[int]$cfg.seaweedfs.filer,[int]$cfg.seaweedfs.s3)) {
        $client = [Net.Sockets.TcpClient]::new()
        try { $client.Connect('127.0.0.1',$port) } catch { $ready = $false } finally { $client.Dispose() }
    }
    if ($ready) { break }
    Start-Sleep -Seconds 2
}
if (-not $ready) { throw 'Timed out waiting for all native service endpoints to accept loopback connections. See .tools/native/run/*.log.' }
& (Join-Path $PSScriptRoot 'Test-NativeInfrastructure.ps1') -ConfigPath $ConfigPath -HealthOnly
