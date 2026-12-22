#Requires -Version 7.3
[CmdletBinding()]
param(
    [ValidatePattern('^[A-Za-z0-9_.-]+$')][string] $Tag = '7.4-alpine',
    [string] $Filter,
    [switch] $Cluster,
    [switch] $Permissions,
    [switch] $ScriptCache,
    [switch] $Benchmark,
    [switch] $NoBuild
)

$ErrorActionPreference = 'Stop'
$previousPort = $env:DELAYQ_TEST_REDIS_PORT
$previousPassword = $env:DELAYQ_TEST_ACL_PASSWORD
$previousMode = $env:DELAYQ_TEST_MODE
$previousNonce = $env:DELAYQ_TEST_NONCE
$previousArtifacts = $env:VSTEST_ARTIFACTS_BASE_DIRECTORY
$serverOptions = @('--save', '', '--appendonly', 'no')
if ([int]$Cluster.IsPresent + [int]$Permissions.IsPresent + [int]$Benchmark.IsPresent + [int]$ScriptCache.IsPresent -gt 1) {
    throw 'Select one of -Cluster, -Permissions, -ScriptCache or -Benchmark.'
}
$mode = 'Ordinary'
if ($Cluster) {
    if ($Filter) { throw 'Cluster mode runs the hash-tagged queue scenario only.' }
    $Filter = 'FullyQualifiedName~HashTaggedQueue'
    $serverOptions += @('--cluster-enabled', 'yes', '--cluster-announce-ip', '127.0.0.1')
}
elseif ($Permissions) {
    if ($Filter) { throw 'Permissions mode runs the restricted-user scenarios only.' }
    $mode = 'Permissions'
    $Filter = 'Category=RestrictedRedis'
}
elseif ($ScriptCache) {
    if ($Filter) { throw 'ScriptCache mode runs the cache recovery check only.' }
    $mode = 'ScriptCache'
    $Filter = 'Category=ScriptCache'
}
elseif ($Benchmark) {
    if ($Filter) { throw 'Benchmark mode runs the throughput check only.' }
    $mode = 'Benchmark'
    $Filter = 'Category=Throughput'
}
else {
    $ordinary = 'Category!=RestrictedRedis&Category!=Throughput&Category!=ScriptCache'
    $Filter = if ($Filter) { "($Filter)&$ordinary" } else { $ordinary }
}
$project = Join-Path $PSScriptRoot 'DelayQ.Tests/DelayQ.Tests.csproj'
$frameworks = dotnet msbuild $project -nologo -getProperty:TargetFrameworks
if ($LASTEXITCODE -ne 0 -or !$frameworks) { throw 'Could not determine the test target frameworks.' }
$container = docker run --detach --rm --label delayq.integration=true `
    --publish 127.0.0.1::6379 --tmpfs /data "redis:$Tag" redis-server @serverOptions
if ($LASTEXITCODE -ne 0 -or $container -notmatch '^[a-f0-9]{64}$') { throw 'Failed to start the Redis test container.' }
try {
    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        $pong = docker exec $container redis-cli ping 2>$null
        if ($LASTEXITCODE -eq 0 -and $pong -eq 'PONG') { break }
        Start-Sleep -Milliseconds 250
    }
    if ($pong -ne 'PONG') { throw 'Redis did not become ready.' }

    $endpoint = docker port $container 6379/tcp
    if ($endpoint -notmatch '^127\.0\.0\.1:(\d+)$') { throw 'Expected a private loopback port.' }
    $env:DELAYQ_TEST_REDIS_PORT = $Matches[1]
    $env:DELAYQ_TEST_MODE = $mode
    if ($ScriptCache) {
        # The test must prove it is talking to this container before clearing its Lua cache.
        $env:DELAYQ_TEST_NONCE = [Guid]::NewGuid().ToString('N')
        $result = docker exec $container redis-cli SET delayq:disposable $env:DELAYQ_TEST_NONCE EX 300
        if ($result -ne 'OK') { throw 'Failed to mark the disposable test server.' }
    }
    if ($Permissions) {
        # Only create this user inside the disposable container. It can ACK, but cannot XDEL.
        $env:DELAYQ_TEST_ACL_PASSWORD = [Guid]::NewGuid().ToString('N')
        $grants = @('~rdq:test-*', '+@connection', '+info', '+eval', '+evalsha', '+script|load', '+exists',
            '+zadd', '+zscore', '+zrem', '+zcard', '+zrange', '+zrangebyscore', '+hget', '+hset', '+hdel', '+hexists',
            '+xrange', '+xreadgroup', '+xclaim', '+xack', '+xgroup', '+xinfo', '+xadd', '+xpending')
        $result = docker exec $container redis-cli ACL SETUSER delayq-test on ">$env:DELAYQ_TEST_ACL_PASSWORD" @grants
        if ($result -ne 'OK') { throw "Use Redis 7+ for this permission check: $result" }
        $result = docker exec $container redis-cli ACL SETUSER delayq-eval on ">$env:DELAYQ_TEST_ACL_PASSWORD" @grants +xdel -evalsha -script
        if ($result -ne 'OK') { throw "Failed to create the EVAL-only user: $result" }
    }
    if ($Cluster) {
        # Exercise real cluster slot enforcement without touching any external cluster.
        $result = docker exec $container redis-cli CONFIG SET cluster-announce-port $env:DELAYQ_TEST_REDIS_PORT
        if ($result -ne 'OK') { throw "Could not configure cluster port: $result" }
        $result = docker exec $container redis-cli CLUSTER ADDSLOTSRANGE 0 16383
        if ($result -ne 'OK') { throw "Use Redis 7+ for this cluster check: $result" }
        for ($attempt = 0; $attempt -lt 40; $attempt++) {
            $ready = docker exec $container redis-cli CLUSTER INFO | Select-String '^cluster_state:ok'
            if ($ready) { break }
            Start-Sleep -Milliseconds 250
        }
        if (-not $ready) { throw 'Cluster was not ready.' }
    }
    Write-Host "Testing redis:$Tag on $endpoint"
    $results = Join-Path $PSScriptRoot "DelayQ.Tests/obj/test-results/$container"
    # Recent SDKs require a writable base for private test-session files even in headless environments.
    if (!$previousArtifacts) {
        $null = New-Item -ItemType Directory -Path $results
        $env:VSTEST_ARTIFACTS_BASE_DIRECTORY = $results
    }
    $testArgs = @('test', $project, '-c', 'Release', '--nologo',
        '--logger', 'trx;LogFilePrefix=DelayQ', '--results-directory', $results)
    if ($NoBuild) { $testArgs += '--no-build' }
    if ($ScriptCache) { $testArgs += '-p:TestTfmsInParallel=false' }
    if ($Benchmark) {
        # One runtime at a time, with no unrelated tests competing for the Redis instance.
        $frameworks = $frameworks.Split(';')[-1]
        $testArgs += @('--framework', $frameworks)
    }
    if ($Filter) { $testArgs += @('--filter', $Filter) }
    dotnet @testArgs -- RunConfiguration.TreatNoTestsAsError=true
    if ($LASTEXITCODE -ne 0) { throw 'DelayQ tests failed.' }
    # A renamed filter, skipped fixture or missing target must not turn into a green build.
    foreach ($framework in $frameworks.Split(';')) {
        $report = @(Get-ChildItem -LiteralPath $results -Filter "DelayQ_${framework}_*.trx" -File)
        if ($report.Count -ne 1) { throw "Expected one test report for $framework." }
        $run = ([xml](Get-Content -LiteralPath $report[0].FullName -Raw)).TestRun
        $counts = $run.ResultSummary.Counters
        if ([int]$counts.passed -le 0 -or [int]$counts.passed -ne [int]$counts.total) {
            throw "Expected all selected tests to run and pass on $framework."
        }
        if ($Benchmark) {
            foreach ($case in $run.Results.UnitTestResult) { Write-Host $case.Output.StdOut }
        }
    }
}
finally {
    $env:DELAYQ_TEST_REDIS_PORT = $previousPort
    $env:DELAYQ_TEST_ACL_PASSWORD = $previousPassword
    $env:DELAYQ_TEST_MODE = $previousMode
    $env:DELAYQ_TEST_NONCE = $previousNonce
    $env:VSTEST_ARTIFACTS_BASE_DIRECTORY = $previousArtifacts
    docker stop --time 3 $container | Out-Null
    if ($LASTEXITCODE -ne 0) { Write-Warning "Failed to stop test container $container" }
}
