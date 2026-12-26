[CmdletBinding()]
param(
    [string]$SeaweedExe = $env:SEAWEEDFS_WEED_EXE,
    [int]$ApiPort = 8000,
    [int]$FrontendPort = 5173,
    [int]$SeaweedS3Port = 18333
)

$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$canonicalWorktree = 'F:\mark\strands\.worktrees\integration-latest'
if ($root.TrimEnd('\') -ne $canonicalWorktree) {
    throw "Start-EmailAgentDemo.ps1 must run from the canonical integration/latest worktree ($canonicalWorktree), not $root."
}
$currentBranch = (& git -C $root rev-parse --abbrev-ref HEAD 2>$null).Trim()
if ($currentBranch -ne 'integration/latest') {
    throw "Canonical launcher requires branch 'integration/latest' (found '$currentBranch')."
}
$repoRootCandidate = Split-Path (Split-Path $root -Parent) -Parent
$python = @(
    (Join-Path $root '.venv/Scripts/python.exe'),
    (Join-Path $repoRootCandidate '.venv/Scripts/python.exe')
) | Where-Object { Test-Path -LiteralPath $_ -PathType Leaf } | Select-Object -First 1
if (-not $python) { $python = Join-Path $root '.venv/Scripts/python.exe' }
$runRoot = Join-Path $root 'data/demo/run'
$logRoot = Join-Path $root 'data/demo/logs'
$privateRoot = Join-Path $root 'data/demo/private'
$seaweedData = Join-Path $root 'data/demo/seaweedfs'
$bucket = 'strands-gmail-demo'

function Write-DemoStatus([string]$Message) {
    Write-Host ("[{0}] {1}" -f (Get-Date -Format 'yyyy-MM-dd HH:mm:ss'), $Message)
}

function Test-Listening([int]$Port) {
    return @(Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction SilentlyContinue).Count -gt 0
}

function Get-ProcessInfo([int]$Id) {
    return Get-CimInstance Win32_Process -Filter "ProcessId=$Id" -ErrorAction SilentlyContinue
}

function Test-Tracked([string]$Name, [string]$ExpectedPathFragment) {
    $marker = Join-Path $runRoot "$Name.pid"
    if (-not (Test-Path -LiteralPath $marker)) { return $false }
    $id = 0
    if (-not [int]::TryParse((Get-Content -Raw -LiteralPath $marker), [ref]$id)) { return $false }
    $info = Get-ProcessInfo $id
    if ($null -eq $info -or -not $info.CommandLine) { return $false }
    if ($info.CommandLine -notlike "*$ExpectedPathFragment*") { return $false }
    if ($Name -eq 'frontend' -and $info.CommandLine -notlike "*$canonicalWorktree*") { return $false }
    return $true
}

function Assert-PortAvailable([int]$Port, [string]$Name, [string]$ExpectedPathFragment) {
    if (-not (Test-Listening $Port)) { return }
    if (Test-Tracked $Name $ExpectedPathFragment) { return }
    throw "Port $Port is occupied by an untracked process. Stop it or choose another demo port; no process was changed."
}

function Start-Tracked([string]$Name, [string]$Executable, [string[]]$Arguments, [string]$WorkingDirectory, [string]$ExpectedPathFragment) {
    $marker = Join-Path $runRoot "$Name.pid"
    if (Test-Tracked $Name $ExpectedPathFragment) { Write-DemoStatus "$Name is already running under this demo launcher."; return }
    if (Test-Path -LiteralPath $marker) { Remove-Item -LiteralPath $marker -Force }
    $outLog = Join-Path $logRoot "$Name.out.log"
    $errLog = Join-Path $logRoot "$Name.err.log"
    $spawnScript = @'
import json, subprocess, sys
cfg = json.loads(sys.stdin.read())
si = subprocess.STARTUPINFO()
si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
si.wShowWindow = 0
flags = subprocess.CREATE_NEW_CONSOLE
with open(cfg['out'], 'ab') as out_f, open(cfg['err'], 'ab') as err_f:
    p = subprocess.Popen(
        [cfg['exe'], *cfg['args']],
        cwd=cfg['cwd'],
        stdin=subprocess.DEVNULL,
        stdout=out_f,
        stderr=err_f,
        startupinfo=si,
        creationflags=flags,
        close_fds=True,
    )
print(p.pid)
'@
    $spawnCfg = @{ exe = $Executable; args = $Arguments; cwd = $WorkingDirectory; out = $outLog; err = $errLog } | ConvertTo-Json -Compress
    $spawnPid = ($spawnCfg | & $python -c $spawnScript).Trim()
    if ($LASTEXITCODE -ne 0 -or -not $spawnPid) { throw "Failed to start $Name." }
    Set-Content -LiteralPath $marker -Value $spawnPid -NoNewline -Encoding ascii
    Write-DemoStatus "Started $Name (PID $spawnPid); private logs: $logRoot"
}

function Wait-Http([string]$Uri, [int]$TimeoutSeconds, [string]$Name) {
    $until = [DateTime]::UtcNow.AddSeconds($TimeoutSeconds)
    while ([DateTime]::UtcNow -lt $until) {
        try {
            $response = Invoke-WebRequest -UseBasicParsing -Uri $Uri -TimeoutSec 3
            if ($response.StatusCode -ge 200 -and $response.StatusCode -lt 300) { return $response }
        } catch { Start-Sleep -Milliseconds 500 }
    }
    throw "$Name did not become healthy within $TimeoutSeconds seconds. Review the private log files under $logRoot."
}

function Wait-Port([int]$Port, [int]$TimeoutSeconds, [string]$Name) {
    $until = [DateTime]::UtcNow.AddSeconds($TimeoutSeconds)
    while ([DateTime]::UtcNow -lt $until) {
        if (Test-Listening $Port) { return }
        Start-Sleep -Milliseconds 500
    }
    throw "$Name port $Port did not become available. Review the private log files under $logRoot."
}

if (-not (Test-Path -LiteralPath $python -PathType Leaf)) { throw 'Python 3.11 environment is missing. Create .venv and install the native-live extra before starting the demo.' }
if (-not (Get-Command npm.cmd -ErrorAction SilentlyContinue)) { throw 'npm.cmd is unavailable. Install Node.js and the frontend dependencies before starting the demo.' }
if (-not $SeaweedExe) {
    $candidates = @(
        (Join-Path $root '.tools/native/seaweedfs/weed.exe'),
        'F:/mark/strands/.worktrees/feature-native-email-infrastructure/.tools/native/seaweedfs/weed.exe'
    )
    $SeaweedExe = $candidates | Where-Object { Test-Path -LiteralPath $_ -PathType Leaf } | Select-Object -First 1
}
if (-not $SeaweedExe -or -not (Test-Path -LiteralPath $SeaweedExe -PathType Leaf)) {
    throw 'Native weed.exe was not found. Set SEAWEEDFS_WEED_EXE to the verified executable path; Docker is not used.'
}

New-Item -ItemType Directory -Force -Path $runRoot,$logRoot,$privateRoot,$seaweedData | Out-Null
$env:PYTHONPATH = Join-Path $root 'src'
$env:ALLOW_LIVE_LLM_FOR_GMAIL = 'false'
$env:SEAWEEDFS_S3_BUCKET = $bucket
$env:DATABASE_URL = 'sqlite:///./data/demo/app.sqlite3'
$env:COGNEE_DATA_ROOT = './data/demo/cognee'
$env:MEM0_QDRANT_PATH = './data/demo/mem0-qdrant'
$env:INGESTION_LEDGER_PATH = './data/demo/ingestion-ledger.sqlite3'
$env:MEM0_COLLECTION = 'email_memories_demo'

$settingsCheck = @'
import json
from app.config import get_settings
s = get_settings()
checks = {
    "python": __import__("sys").version_info[:2] >= (3, 11),
    "gmail_oauth_configured": s.gmail_oauth_configured if hasattr(s, "gmail_oauth_configured") else bool(s.gmail_client_id and s.gmail_client_secret and s.gmail_client_secret.get_secret_value().strip()),
    "app_secret_configured": bool(s.app_secret_key and s.app_secret_key.get_secret_value().strip()),
    "agent_live": s.agent_provider_mode == "live",
    "memory_live": s.memory_provider_mode == "live",
    "seaweed_live": s.object_storage_mode == "live" and s.object_storage_provider == "seaweedfs",
    "single_worker": s.uvicorn_workers == 1,
    "gmail_ai_override_off": not s.allow_live_llm_for_gmail,
    "s3_credentials_configured": bool(s.seaweedfs_access_key and s.seaweedfs_secret_key and s.seaweedfs_access_key.get_secret_value().strip() and s.seaweedfs_secret_key.get_secret_value().strip()),
    "s3_endpoint": s.seaweedfs_s3_endpoint,
}
print(json.dumps(checks))
'@
$rawCheck = $settingsCheck | & $python -
if ($LASTEXITCODE -ne 0) { throw 'Application configuration could not be loaded. No credentials were printed or changed.' }
$cfg = $rawCheck | ConvertFrom-Json
$required = @('python','gmail_oauth_configured','app_secret_configured','agent_live','memory_live','seaweed_live','single_worker','gmail_ai_override_off','s3_credentials_configured')
$missing = @($required | Where-Object { -not [bool]$cfg.$_ })
if ($missing.Count) { throw "Demo configuration is incomplete: $($missing -join ', '). Update the existing local .env manually; this script never writes credentials." }
if ($cfg.s3_endpoint -ne "http://127.0.0.1:$SeaweedS3Port") { throw "SEAWEEDFS_S3_ENDPOINT must be http://127.0.0.1:$SeaweedS3Port for this launcher." }

& $python -m pip check | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Python dependency check failed. Repair the .venv before starting the demo.' }
Push-Location (Join-Path $root 'frontend')
try { & npm.cmd ls --depth=0 | Out-Null; if ($LASTEXITCODE -ne 0) { throw 'Frontend dependencies are incomplete. Run npm.cmd install in frontend.' } }
finally { Pop-Location }

foreach ($port in @(19333,18080,18888,$SeaweedS3Port)) { Assert-PortAvailable $port 'seaweedfs' 'weed.exe' }
Assert-PortAvailable $ApiPort 'backend' 'uvicorn'
Assert-PortAvailable $FrontendPort 'frontend' 'vite.js'

# Build a private S3 identity file from validated local settings. The credentials
# are never printed and the file is restricted to the current Windows account.
$s3Writer = @'
import json, os
from pathlib import Path
from app.config import get_settings
s = get_settings()
path = Path(os.environ["DEMO_S3_CONFIG_PATH"])
path.parent.mkdir(parents=True, exist_ok=True)
data = {"identities": [{"name": "local-demo", "credentials": [{"accessKey": s.seaweedfs_access_key.get_secret_value(), "secretKey": s.seaweedfs_secret_key.get_secret_value()}], "actions": ["Read", "Write", "List", "Tagging", "Admin"]}]}
path.write_text(json.dumps(data, separators=(",", ":")), encoding="utf-8")
'@
$env:DEMO_S3_CONFIG_PATH = Join-Path $privateRoot 'seaweedfs-s3.json'
$currentIdentity = [Security.Principal.WindowsIdentity]::GetCurrent().Name
& icacls.exe $privateRoot /inheritance:r /grant:r "$currentIdentity`:(OI)(CI)F" /C | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Could not restrict permissions on private demo configuration.' }
if (Test-Path -LiteralPath $env:DEMO_S3_CONFIG_PATH) {
    & icacls.exe $env:DEMO_S3_CONFIG_PATH /reset /C | Out-Null
}
$s3Writer | & $python -
if ($LASTEXITCODE -ne 0) { throw 'Could not prepare the private SeaweedFS configuration.' }

if (-not (Test-Tracked 'seaweedfs' 'weed.exe')) {
    $weedArgs = @('mini',"-dir=$seaweedData",'-ip=127.0.0.1','-ip.bind=127.0.0.1','-master.port=19333','-volume.port=18080','-filer.port=18888','-s3',"-s3.port=$SeaweedS3Port","-s3.config=$($env:DEMO_S3_CONFIG_PATH)")
    $oldDebug = $env:DEBUG
    try {
        Remove-Item Env:DEBUG -ErrorAction SilentlyContinue
        Start-Tracked 'seaweedfs' $SeaweedExe $weedArgs $root 'weed.exe'
    } finally {
        if ($null -ne $oldDebug) { $env:DEBUG = $oldDebug }
    }
}
foreach ($port in @(19333,18080,18888,$SeaweedS3Port)) { Wait-Port $port 60 'SeaweedFS' }

$backendArgs = @('-m','uvicorn','app.api.main:create_app','--factory','--host','127.0.0.1','--port',"$ApiPort",'--workers','1','--no-access-log')
Start-Tracked 'backend' $python $backendArgs $root 'uvicorn'
$health = (Wait-Http "http://127.0.0.1:$ApiPort/health" 90 'FastAPI liveness').Content | ConvertFrom-Json
$expectedCommit = (& git -C $root rev-parse --short=12 HEAD).Trim()
if ($health.commit_sha -ne $expectedCommit) {
    throw "The running backend reports $($health.commit_sha), but this worktree is at $expectedCommit. Restart the tracked services before using this deployment."
}

$node = (Get-Command node.exe).Source
    $viteBin = Join-Path $root 'frontend/node_modules/vite/bin/vite.js'
    $frontArgs = @($viteBin,'--host','127.0.0.1','--port',"$FrontendPort",'--strictPort')
    Start-Tracked 'frontend' $node $frontArgs (Join-Path $root 'frontend') 'vite.js'
Wait-Http "http://127.0.0.1:$FrontendPort/" 60 'React frontend' | Out-Null

try {
    $providerStatus = Invoke-RestMethod -Uri "http://127.0.0.1:$ApiPort/api/v1/providers/status" -TimeoutSec 5
    if (-not $providerStatus.agent.ready -or -not $providerStatus.memory.cognee.ready -or -not $providerStatus.memory.mem0.ready -or -not $providerStatus.object_storage.ready) {
        Write-Warning 'One or more live providers are still starting or need attention. The inbox and recovery screens are available. Check Settings & Health.'
    }
} catch {
    Write-Warning 'Provider status has not responded. Check Settings & Health.'
}
Write-DemoStatus "Application available: http://127.0.0.1:$FrontendPort (API http://127.0.0.1:$ApiPort). Gmail AI override remains OFF; per-user consent also starts false."
Write-DemoStatus "Persistent demo SeaweedFS data: $seaweedData. Private logs/config are under data/demo and are ignored by Git."
