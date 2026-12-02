[CmdletBinding()]
param(
    [switch]$UseClaude,
    [string]$Dsn = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Test-TcpPort {
    param([string]$HostName, [int]$Port, [int]$TimeoutMs = 500)
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $ar = $client.BeginConnect($HostName, $Port, $null, $null)
        if (-not $ar.AsyncWaitHandle.WaitOne($TimeoutMs, $false)) {
            return $false
        }
        $client.EndConnect($ar)
        return $true
    } catch {
        return $false
    } finally {
        $client.Dispose()
    }
}

function Get-FreeLoopbackPort {
    $listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, 0)
    try {
        $listener.Start()
        return $listener.LocalEndpoint.Port
    } finally {
        $listener.Stop()
    }
}

function New-MeshProjectID {
    $alphabet = "0123456789abcdefghjkmnpqrstvwxyz"
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try {
        $bytes = New-Object byte[] 26
        $rng.GetBytes($bytes)
        $chars = for ($i = 0; $i -lt 26; $i++) { $alphabet[$bytes[$i] % 32] }
        return "prj_" + (-join $chars)
    } finally {
        $rng.Dispose()
    }
}

function Invoke-MeshCtlJson {
    param([string]$Exe, [string]$Server, [string]$Token, [string[]]$SubArgs)
    $allArgs = @("--server", $Server, "--token", $Token, "--json") + $SubArgs
    $out = & $Exe @allArgs 2>&1
    if ($LASTEXITCODE -ne 0) {
        throw "meshctl $($SubArgs -join ' ') failed (exit $LASTEXITCODE): $out"
    }
    return ($out -join "`n") | ConvertFrom-Json
}

$repoRoot = Split-Path -Parent $PSScriptRoot
$runRoot = Join-Path ([System.IO.Path]::GetTempPath()) ("mesh-demo-" + [guid]::NewGuid().ToString("N").Substring(0, 8))
$binDir = Join-Path $runRoot ".demo-bin"
$reposDir = Join-Path $runRoot "repos"
$agentDir = Join-Path $runRoot "agent"
$null = New-Item -ItemType Directory -Force -Path $binDir, $reposDir, $agentDir

$meshdProc = $null
$agentProc = $null

try {
    Write-Host "==> Building meshd, meshagent, meshctl into $binDir ..."
    $meshdExe = Join-Path $binDir "meshd.exe"
    $agentExe = Join-Path $binDir "meshagent.exe"
    $ctlExe = Join-Path $binDir "meshctl.exe"

    Push-Location $repoRoot
    try {
        & go build -o $meshdExe ./cmd/meshd
        if ($LASTEXITCODE -ne 0) { throw "go build ./cmd/meshd failed" }
        & go build -o $agentExe ./cmd/meshagent
        if ($LASTEXITCODE -ne 0) { throw "go build ./cmd/meshagent failed" }
        & go build -o $ctlExe ./cmd/meshctl
        if ($LASTEXITCODE -ne 0) { throw "go build ./cmd/meshctl failed" }
    } finally {
        Pop-Location
    }

    $useInMemory = $false
    $modeLabel = ""
    if ([string]::IsNullOrWhiteSpace($Dsn)) {
        if (Test-TcpPort -HostName "127.0.0.1" -Port 15432) {
            $Dsn = "postgres://mesh:mesh@127.0.0.1:15432/mesh_e2e?sslmode=disable"
            $modeLabel = "Postgres (mesh-pg-dev 127.0.0.1:15432/mesh_e2e)"
        } else {
            $useInMemory = $true
            $modeLabel = "In-Memory (-inmemory, mesh-pg-dev not reachable on 15432)"
        }
    } else {
        $modeLabel = "Postgres (custom -Dsn)"
    }
    Write-Host "==> Storage mode: $modeLabel"

    $port = Get-FreeLoopbackPort
    $addr = "127.0.0.1:$port"
    $baseURL = "http://$addr"
    $adminToken = "adm_demo_mvp_token"

    $meshdArgs = @("-addr", $addr, "-repos", $reposDir, "-admin-token", $adminToken)
    if ($useInMemory) {
        $meshdArgs += "-inmemory"
    } else {
        $meshdArgs += @("-dsn", $Dsn)
    }

    Write-Host "==> Starting meshd on $baseURL ..."
    $meshdOut = Join-Path $runRoot "meshd.out.log"
    $meshdErr = Join-Path $runRoot "meshd.err.log"
    $meshdProc = Start-Process -FilePath $meshdExe -ArgumentList $meshdArgs -RedirectStandardOutput $meshdOut -RedirectStandardError $meshdErr -PassThru -NoNewWindow

    $healthReady = $false
    $deadline = (Get-Date).AddSeconds(20)
    while ((Get-Date) -lt $deadline) {
        if ($meshdProc.HasExited) {
            $errText = if (Test-Path $meshdErr) { Get-Content $meshdErr -Raw } else { "" }
            throw "meshd exited early ($($meshdProc.ExitCode)): $errText"
        }
        try {
            $hz = Invoke-RestMethod -Uri "$baseURL/healthz" -TimeoutSec 2
            if ($hz.ok) {
                $healthReady = $true
                break
            }
        } catch {
            Start-Sleep -Milliseconds 150
        }
    }
    if (-not $healthReady) {
        throw "meshd /healthz did not become ready within 20s"
    }

    $alice = Invoke-MeshCtlJson -Exe $ctlExe -Server $baseURL -Token $adminToken -SubArgs @("user", "create", "--name", "alice", "--role", "member")
    $bind = Invoke-MeshCtlJson -Exe $ctlExe -Server $baseURL -Token $adminToken -SubArgs @("user", "bind-code", "--user", $alice.id)
    $reg = Invoke-MeshCtlJson -Exe $ctlExe -Server $baseURL -Token $adminToken -SubArgs @("machine", "register", "--name", "demo-win", "--owner", $alice.id)

    $providerName = if ($UseClaude) { "claude" } else { "script" }
    Write-Host "==> Starting meshagent (machine=$($reg.machine.id), provider=$providerName) ..."
    $agentOut = Join-Path $runRoot "agent.out.log"
    $agentErr = Join-Path $runRoot "agent.err.log"
    $agentArgs = @(
        "-cloud", "ws://$addr/v1/machine/connect",
        "-token", $reg.token,
        "-workdir", $agentDir,
        "-provider", $providerName
    )
    $agentProc = Start-Process -FilePath $agentExe -ArgumentList $agentArgs -RedirectStandardOutput $agentOut -RedirectStandardError $agentErr -PassThru -NoNewWindow

    $online = $false
    $onlineDeadline = (Get-Date).AddSeconds(15)
    while ((Get-Date) -lt $onlineDeadline) {
        $ml = Invoke-MeshCtlJson -Exe $ctlExe -Server $baseURL -Token $adminToken -SubArgs @("machine", "list")
        if ($ml.machines | Where-Object { $_.id -eq $reg.machine.id -and $_.online }) {
            $online = $true
            break
        }
        Start-Sleep -Milliseconds 150
    }
    if (-not $online) {
        throw "demo-win did not come online within 15s"
    }

    $projectID = New-MeshProjectID
    if ($UseClaude) {
        $prompt = "Create demo/hello.go with a Hello World Go main function and snapshot the workspace."
    } else {
        $promptObj = @{
            steps = @(
                @{
                    type = "mcp"
                    tool = "console_exec"
                    arguments = @{
                        command = '(if not exist "demo" mkdir "demo") && (echo package main)> "demo\hello.go"'
                    }
                }
            )
            summary = "demo-win created demo/hello.go"
        }
        $prompt = $promptObj | ConvertTo-Json -Depth 6 -Compress
    }

    Write-Host "==> Submitting coding task to project $projectID ..."
    $task = Invoke-MeshCtlJson -Exe $ctlExe -Server $baseURL -Token $adminToken -SubArgs @(
        "task", "submit",
        "--user", $alice.id,
        "--project", $projectID,
        "--machine", $reg.machine.id,
        "--prompt", $prompt
    )

    $status = Invoke-MeshCtlJson -Exe $ctlExe -Server $baseURL -Token $adminToken -SubArgs @(
        "task", "status",
        "--task", $task.id,
        "--wait", "30"
    )
    if ($status.task.state -ne "succeeded") {
        throw "Task $($task.id) finished in unexpected state '$($status.task.state)'"
    }

    $changeset = $status.task.head_changeset
    if ([string]::IsNullOrWhiteSpace($changeset)) {
        throw "Task $($task.id) succeeded without head_changeset"
    }

    $tagName = "mvp-v1"
    $null = Invoke-MeshCtlJson -Exe $ctlExe -Server $baseURL -Token $adminToken -SubArgs @(
        "milestone", "tag",
        "--project", $projectID,
        "--changeset", $changeset,
        "--name", $tagName
    )
    $null = Invoke-MeshCtlJson -Exe $ctlExe -Server $baseURL -Token $adminToken -SubArgs @(
        "milestone", "promote",
        "--project", $projectID,
        "--changeset", $changeset,
        "--target", "main",
        "--by", $alice.id
    )

    Write-Host ""
    Write-Host "============================================================"
    Write-Host "  Machine Mesh MVP Demo Summary"
    Write-Host "============================================================"
    Write-Host "  Mode       : $modeLabel"
    Write-Host "  Provider   : $providerName"
    Write-Host "  Endpoint   : $baseURL"
    Write-Host "  User       : $($alice.name) ($($alice.id)) bind_code=$($bind.code)"
    Write-Host "  Machine    : $($reg.machine.name) ($($reg.machine.id))"
    Write-Host "  Project    : $projectID"
    Write-Host "  Task       : $($task.id) -> $($status.task.state) (events=$($status.events.Count))"
    Write-Host "  Changeset  : $changeset"
    Write-Host "  Milestone  : $tagName -> promoted to refs/heads/main"
    Write-Host "============================================================"
} finally {
    if ($null -ne $agentProc -and -not $agentProc.HasExited) {
        Stop-Process -Id $agentProc.Id -Force -ErrorAction SilentlyContinue
        Wait-Process -Id $agentProc.Id -Timeout 5 -ErrorAction SilentlyContinue
    }
    if ($null -ne $meshdProc -and -not $meshdProc.HasExited) {
        Stop-Process -Id $meshdProc.Id -Force -ErrorAction SilentlyContinue
        Wait-Process -Id $meshdProc.Id -Timeout 5 -ErrorAction SilentlyContinue
    }
    if (Test-Path $runRoot) {
        Remove-Item -Path $runRoot -Recurse -Force -ErrorAction SilentlyContinue
    }
}
