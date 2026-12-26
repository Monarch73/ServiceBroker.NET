#requires -Version 7.0
[CmdletBinding()]
param(
    [int]$MessageCount = 5000,
    [int]$WarmupCount = 500,
    [int]$PayloadBytes = 1024,
    [int]$Concurrency = 8,
    [switch]$SkipMultiReplica,
    [string]$OutputJsonPath = "",
    [switch]$KeepStack
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$repoRoot = Split-Path -Parent $PSScriptRoot
$composeFile = Join-Path $PSScriptRoot 'docker-compose.benchmark.yml'
$projectName = 'servicebroker-bench'

if (-not (Test-Path -LiteralPath $composeFile -PathType Leaf)) {
    throw "Benchmark Compose file not found: $composeFile"
}

$serviceHttpPort = if (Test-Path Env:BENCH_SERVICE_HTTP_PORT) { $env:BENCH_SERVICE_HTTP_PORT } else { '15000' }
$service2HttpPort = if (Test-Path Env:BENCH_SERVICE2_HTTP_PORT) { $env:BENCH_SERVICE2_HTTP_PORT } else { '15002' }
$testBenchHttpPort = if (Test-Path Env:BENCH_TESTBENCH_HTTP_PORT) { $env:BENCH_TESTBENCH_HTTP_PORT } else { '15100' }

$generatedPassword = $false
if ([string]::IsNullOrWhiteSpace($env:MSSQL_SA_PASSWORD)) {
    $bytes = [byte[]]::new(12)
    [System.Security.Cryptography.RandomNumberGenerator]::Fill($bytes)
    $hex = [Convert]::ToHexString($bytes).ToLowerInvariant()
    $env:MSSQL_SA_PASSWORD = "Bench!Pass${hex}Aa1"
    $generatedPassword = $true
}

if ([string]::IsNullOrWhiteSpace($OutputJsonPath)) {
    $timestamp = Get-Date -Format 'yyyyMMdd-HHmmss'
    $OutputJsonPath = Join-Path ([System.IO.Path]::GetTempPath()) "servicebroker-bench-${timestamp}.json"
}

function Wait-HttpOk {
    param(
        [Parameter(Mandatory)]
        [string]$Url,
        [int]$TimeoutSeconds = 120
    )

    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    $lastError = ""
    while ((Get-Date) -lt $deadline) {
        try {
            $response = Invoke-WebRequest -Uri $Url -Method Get -TimeoutSec 5 -SkipHttpErrorCheck
            if ([int]$response.StatusCode -eq 200) {
                return
            }

            $lastError = "HTTP $([int]$response.StatusCode)"
        }
        catch {
            $lastError = $_.Exception.Message
        }

        Start-Sleep -Seconds 2
    }

    throw "Timed out waiting for $Url to return HTTP 200 after ${TimeoutSeconds}s. Last error: $lastError"
}

function Resolve-ComposeCommand {
    & docker compose version *> $null
    if ($LASTEXITCODE -eq 0) {
        return @{ Executable = 'docker'; PrefixArgs = @('compose') }
    }

    $standalone = Get-Command docker-compose -ErrorAction SilentlyContinue
    if ($null -ne $standalone) {
        return @{ Executable = $standalone.Source; PrefixArgs = @() }
    }

    throw 'Neither "docker compose" (Compose plugin) nor standalone "docker-compose" was found on PATH.'
}

function Invoke-Compose {
    param(
        [Parameter(Mandatory)]
        [hashtable]$ComposeCmd,
        [Parameter(Mandatory)]
        [string[]]$ComposeArgs
    )

    $allArgs = @($ComposeCmd.PrefixArgs) + $ComposeArgs
    & $ComposeCmd.Executable @allArgs
}

function Get-ServiceStats {
    param(
        [Parameter(Mandatory)]
        [hashtable]$ComposeCmd,
        [Parameter(Mandatory)]
        [string[]]$ComposeBaseArgs,
        [Parameter(Mandatory)]
        [string[]]$Services
    )

    $entries = [System.Collections.Generic.List[object]]::new()
    foreach ($svc in $Services) {
        $containerId = (Invoke-Compose -ComposeCmd $ComposeCmd -ComposeArgs ($ComposeBaseArgs + @('ps', '-q', $svc)) 2>$null | Select-Object -First 1)
        if ([string]::IsNullOrWhiteSpace($containerId)) {
            continue
        }

        $line = (& docker stats --no-stream --format '{{.Name}}|{{.MemUsage}}|{{.CPUPerc}}' $containerId.Trim() 2>$null | Select-Object -First 1)
        if ([string]::IsNullOrWhiteSpace($line)) {
            continue
        }

        $parts = $line.Split('|', 3)
        if ($parts.Length -eq 3) {
            $entries.Add([ordered]@{
                service = $svc
                container = $parts[0].Trim()
                memUsage = $parts[1].Trim()
                cpuPercent = $parts[2].Trim()
            })
        }
    }

    return @($entries.ToArray())
}

function Get-HostMetadata {
    param(
        [Parameter(Mandatory)]
        [hashtable]$ComposeCmd,
        [Parameter(Mandatory)]
        [string[]]$ComposeBaseArgs
    )

    $osDescription = [System.Runtime.InteropServices.RuntimeInformation]::OSDescription
    $logicalCores = [Environment]::ProcessorCount
    $cpuName = 'Unknown'
    $totalRamGb = $null

    try {
        if ($IsWindows) {
            $proc = Get-CimInstance -ClassName Win32_Processor -ErrorAction Stop | Select-Object -First 1
            if ($null -ne $proc -and -not [string]::IsNullOrWhiteSpace($proc.Name)) {
                $cpuName = $proc.Name.Trim()
            }

            $cs = Get-CimInstance -ClassName Win32_ComputerSystem -ErrorAction Stop
            if ($null -ne $cs -and $cs.TotalPhysicalMemory -gt 0) {
                $totalRamGb = [Math]::Round(($cs.TotalPhysicalMemory / 1GB), 2)
            }
        }
        elseif ($IsLinux) {
            if (Test-Path -LiteralPath '/proc/cpuinfo') {
                $modelLine = Get-Content -LiteralPath '/proc/cpuinfo' | Where-Object { $_ -like 'model name*' } | Select-Object -First 1
                if (-not [string]::IsNullOrWhiteSpace($modelLine)) {
                    $cpuName = ($modelLine -split ':', 2)[1].Trim()
                }
            }

            if (Test-Path -LiteralPath '/proc/meminfo') {
                $memLine = Get-Content -LiteralPath '/proc/meminfo' | Where-Object { $_ -like 'MemTotal:*' } | Select-Object -First 1
                if (-not [string]::IsNullOrWhiteSpace($memLine) -and $memLine -match '(\d+)') {
                    $totalRamGb = [Math]::Round(([double]$Matches[1] / 1048576.0), 2)
                }
            }
        }
        elseif ($IsMacOS) {
            $macCpu = (& sysctl -n machdep.cpu.brand_string 2>$null | Select-Object -First 1)
            if (-not [string]::IsNullOrWhiteSpace($macCpu)) {
                $cpuName = $macCpu.Trim()
            }

            $macMem = (& sysctl -n hw.memsize 2>$null | Select-Object -First 1)
            if (-not [string]::IsNullOrWhiteSpace($macMem)) {
                $totalRamGb = [Math]::Round(([double]$macMem.Trim() / 1GB), 2)
            }
        }
    }
    catch {
        # Keep fallback metadata values when host probes are unavailable.
    }

    if ($null -eq $totalRamGb) {
        $gcMem = [GC]::GetGCMemoryInfo().TotalAvailableMemoryBytes
        if ($gcMem -gt 0) {
            $totalRamGb = [Math]::Round(($gcMem / 1GB), 2)
        }
    }

    $dockerVersion = 'Unknown'
    try {
        $dv = (& docker version --format '{{.Server.Version}}' 2>$null | Select-Object -First 1)
        if (-not [string]::IsNullOrWhiteSpace($dv)) {
            $dockerVersion = $dv.Trim()
        }
    }
    catch {
        # Ignore probe failure.
    }

    $dotnetVersion = 'Unknown'
    try {
        $dnv = (& dotnet --version 2>$null | Select-Object -First 1)
        if (-not [string]::IsNullOrWhiteSpace($dnv)) {
            $dotnetVersion = $dnv.Trim()
        }
    }
    catch {
        # Ignore probe failure.
    }

    $sqlVersion = 'Unknown'
    try {
        $sqlOutput = Invoke-Compose -ComposeCmd $ComposeCmd -ComposeArgs ($ComposeBaseArgs + @('exec', '-T', 'mssql', '/opt/mssql-tools18/bin/sqlcmd', '-S', 'localhost', '-U', 'sa', '-P', $env:MSSQL_SA_PASSWORD, '-C', '-h', '-1', '-W', '-Q', 'SET NOCOUNT ON; SELECT @@VERSION;')) 2>$null
        if ($LASTEXITCODE -eq 0 -and $null -ne $sqlOutput) {
            $joined = (@($sqlOutput) | Where-Object { -not [string]::IsNullOrWhiteSpace($_) }) -join ' '
            $normalized = [regex]::Replace($joined.Trim(), '\s+', ' ')
            if (-not [string]::IsNullOrWhiteSpace($normalized)) {
                $sqlVersion = $normalized
            }
        }
    }
    catch {
        # Ignore probe failure.
    }

    return [ordered]@{
        os = $osDescription
        cpu = $cpuName
        logicalCores = $logicalCores
        totalRamGb = $totalRamGb
        dockerServerVersion = $dockerVersion
        dotnetVersion = $dotnetVersion
        sqlServerVersion = $sqlVersion
    }
}

$composeCmd = Resolve-ComposeCommand
$composeBaseArgs = @('-p', $projectName, '-f', $composeFile)
$upArgs = if ($SkipMultiReplica) {
    $composeBaseArgs + @('up', '--build', '-d')
}
else {
    $composeBaseArgs + @('--profile', 'multi-replica', 'up', '--build', '-d')
}

$scenarios = [System.Collections.Generic.List[hashtable]]::new()
$scenarios.Add(@{
    name = "Single-Node Send (Batch=1, Conc=$Concurrency, ${PayloadBytes}B)"
    services = @('servicebroker-service')
    request = [ordered]@{
        endpointName = 'bench-send-b1'
        messageCount = $MessageCount
        warmupCount = $WarmupCount
        payloadBytes = $PayloadBytes
        producerConcurrency = $Concurrency
        consumerConcurrency = $Concurrency
        sendBatchSize = 1
        receiveBatchSize = 1
        mode = 'send'
        partitionKeyCount = 0
        timeoutSeconds = 240
    }
})
$scenarios.Add(@{
    name = "Single-Node Batched Send (Batch=10, Conc=$Concurrency, ${PayloadBytes}B)"
    services = @('servicebroker-service')
    request = [ordered]@{
        endpointName = 'bench-send-b10'
        messageCount = $MessageCount
        warmupCount = $WarmupCount
        payloadBytes = $PayloadBytes
        producerConcurrency = $Concurrency
        consumerConcurrency = $Concurrency
        sendBatchSize = 10
        receiveBatchSize = 10
        mode = 'send'
        partitionKeyCount = 0
        timeoutSeconds = 240
    }
})
$scenarios.Add(@{
    name = "Single-Node Partitioned Send (Batch=1, Conc=$Concurrency, 16 Keys, ${PayloadBytes}B)"
    services = @('servicebroker-service')
    request = [ordered]@{
        endpointName = 'bench-send-part16'
        messageCount = $MessageCount
        warmupCount = $WarmupCount
        payloadBytes = $PayloadBytes
        producerConcurrency = $Concurrency
        consumerConcurrency = $Concurrency
        sendBatchSize = 1
        receiveBatchSize = 1
        mode = 'send'
        partitionKeyCount = 16
        timeoutSeconds = 240
    }
})

if (-not $SkipMultiReplica) {
    $scenarios.Add(@{
        name = "Multi-Replica (2x Service) Send (Batch=1, Conc=$Concurrency, ${PayloadBytes}B)"
        services = @('servicebroker-service', 'servicebroker-service-2')
        request = [ordered]@{
            endpointName = 'bench-send-2x'
            messageCount = $MessageCount
            warmupCount = $WarmupCount
            payloadBytes = $PayloadBytes
            producerConcurrency = $Concurrency
            consumerConcurrency = $Concurrency
            sendBatchSize = 1
            receiveBatchSize = 1
            mode = 'send'
            partitionKeyCount = 0
            timeoutSeconds = 240
            serviceGrpcUrls = @(
                'http://servicebroker-service:5001',
                'http://servicebroker-service-2:5001'
            )
        }
    })
}

$startedAtUtc = [DateTimeOffset]::UtcNow
$results = [System.Collections.Generic.List[object]]::new()

try {
    Write-Host "Starting isolated benchmark stack '$projectName' from $repoRoot ..."
    Invoke-Compose -ComposeCmd $composeCmd -ComposeArgs $upArgs
    if ($LASTEXITCODE -ne 0) {
        throw "docker compose up failed with exit code $LASTEXITCODE."
    }

    Write-Host 'Waiting for service readiness and TestBench liveness...'
    Wait-HttpOk -Url "http://127.0.0.1:${serviceHttpPort}/health/ready" -TimeoutSeconds 120
    if (-not $SkipMultiReplica) {
        Wait-HttpOk -Url "http://127.0.0.1:${service2HttpPort}/health/ready" -TimeoutSeconds 120
    }
    Wait-HttpOk -Url "http://127.0.0.1:${testBenchHttpPort}/health/live" -TimeoutSeconds 120

    $benchmarkUrl = "http://127.0.0.1:${testBenchHttpPort}/api/testbench/benchmark/run"

    foreach ($scenario in $scenarios) {
        Write-Host "Running scenario: $($scenario.name)"
        $bodyJson = $scenario.request | ConvertTo-Json -Depth 5
        $response = Invoke-RestMethod `
            -Method Post `
            -Uri $benchmarkUrl `
            -ContentType 'application/json' `
            -Body $bodyJson `
            -TimeoutSec 300

        $containerStats = Get-ServiceStats -ComposeCmd $composeCmd -ComposeBaseArgs $composeBaseArgs -Services $scenario.services

        $results.Add([ordered]@{
            scenario = $scenario.name
            metrics = $response
            containerStats = $containerStats
        })
    }

    $metadata = Get-HostMetadata -ComposeCmd $composeCmd -ComposeBaseArgs $composeBaseArgs
    $completedAtUtc = [DateTimeOffset]::UtcNow

    $report = [ordered]@{
        startedAtUtc = $startedAtUtc.ToString('o')
        completedAtUtc = $completedAtUtc.ToString('o')
        parameters = [ordered]@{
            messageCount = $MessageCount
            warmupCount = $WarmupCount
            payloadBytes = $PayloadBytes
            concurrency = $Concurrency
            skipMultiReplica = [bool]$SkipMultiReplica
        }
        host = $metadata
        results = @($results.ToArray())
    }

    $outputDir = Split-Path -Parent $OutputJsonPath
    if (-not [string]::IsNullOrWhiteSpace($outputDir) -and -not (Test-Path -LiteralPath $outputDir)) {
        New-Item -ItemType Directory -Path $outputDir -Force | Out-Null
    }

    $reportJson = $report | ConvertTo-Json -Depth 8
    [System.IO.File]::WriteAllText($OutputJsonPath, $reportJson + "`n", [System.Text.UTF8Encoding]::new($false))

    Write-Host ''
    Write-Host '## Benchmark Summary'
    Write-Host ''
    Write-Host '| Scenario | Throughput (msg/s) | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | Service Mem | Service CPU |'
    Write-Host '| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |'
    foreach ($entry in $results) {
        $m = $entry.metrics
        $lat = $m.latency
        $memSummary = (@($entry.containerStats) | ForEach-Object { "$($_.service): $($_.memUsage)" }) -join '; '
        $cpuSummary = (@($entry.containerStats) | ForEach-Object { "$($_.service): $($_.cpuPercent)" }) -join '; '
        if ([string]::IsNullOrWhiteSpace($memSummary)) { $memSummary = 'n/a' }
        if ([string]::IsNullOrWhiteSpace($cpuSummary)) { $cpuSummary = 'n/a' }

        $line = '| {0} | {1:N2} | {2:N2} | {3:N2} | {4:N2} | {5:N2} | {6} | {7} |' -f `
            $entry.scenario,
            [double]$m.messagesPerSecond,
            [double]$lat.p50Ms,
            [double]$lat.p95Ms,
            [double]$lat.p99Ms,
            [double]$lat.maxMs,
            $memSummary,
            $cpuSummary
        Write-Host $line
    }

    Write-Host ''
    Write-Host '## Environment'
    Write-Host "- OS: $($metadata.os)"
    Write-Host "- CPU: $($metadata.cpu) ($($metadata.logicalCores) logical cores)"
    Write-Host "- RAM: $($metadata.totalRamGb) GB"
    Write-Host "- Docker Server: $($metadata.dockerServerVersion)"
    Write-Host "- .NET SDK: $($metadata.dotnetVersion)"
    Write-Host "- SQL Server: $($metadata.sqlServerVersion)"
    Write-Host "- JSON Report: $OutputJsonPath"
}
finally {
    if (-not $KeepStack) {
        Write-Host "Tearing down benchmark stack '$projectName'..."
        Invoke-Compose -ComposeCmd $composeCmd -ComposeArgs ($composeBaseArgs + @('--profile', 'multi-replica', 'down', '-v', '--remove-orphans'))
    }
    else {
        Write-Host "Keeping benchmark stack '$projectName' running (-KeepStack specified)."
    }

    if ($generatedPassword) {
        Remove-Item Env:MSSQL_SA_PASSWORD -ErrorAction SilentlyContinue
    }
}
