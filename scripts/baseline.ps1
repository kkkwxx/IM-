param(
    [ValidatePattern('^(idle|direct|group)(,(idle|direct|group))*$')]
    [string]$Plan = 'idle,direct,group',
    [ValidatePattern('^\d+(,\d+)*$')]
    [string]$Idle = '500,1000,2000,5000',
    [ValidatePattern('^\d+(,\d+)*$')]
    [string]$Direct = '5,10,20,30,50',
    [ValidatePattern('^\d+(,\d+)*$')]
    [string]$Groups = '8,50,100,500',
    [ValidatePattern('^\d+(,\d+)*$')]
    [string]$GroupRates = '1',
    [ValidateRange(1, 500)]
    [int]$GroupSenders = 1,
    [ValidateRange(2, 20000)]
    [int]$Connections = 500,
    [ValidatePattern('^(?:\d+(?:\.\d+)?(?:ns|us|ms|s|m|h))+$')]
    [string]$Warmup = '60s',
    [ValidatePattern('^(?:\d+(?:\.\d+)?(?:ns|us|ms|s|m|h))+$')]
    [string]$Window = '5m',
    [ValidateRange(1, 20)]
    [int]$PeakRepeats = 3
)

$ErrorActionPreference = 'Stop'
$root = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$id = (Get-Date -Format 'yyyyMMdd-HHmmss') + '-' + [guid]::NewGuid().ToString('N').Substring(0, 6)
$output = New-Item -ItemType Directory -Path (Join-Path $root "bin/im-baseline/$id")
$private = New-Item -ItemType Directory -Path (Join-Path ([IO.Path]::GetTempPath()) "im-baseline-$id")
$utf8 = [System.Text.UTF8Encoding]::new($false)
$schema = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot 'schema.sql')).Path
$containers = @()
$processes = @()
$saved = @{
    MYSQL_ROOT_PASSWORD = [Environment]::GetEnvironmentVariable('MYSQL_ROOT_PASSWORD', 'Process')
    MYSQL_PASSWORD = [Environment]::GetEnvironmentVariable('MYSQL_PASSWORD', 'Process')
}

function Invoke-LabDocker {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker '$($args[0])' failed (exit $LASTEXITCODE)." }
}

function Get-LoopbackAddress {
    $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
    try {
        $listener.Start()
        return $listener.LocalEndpoint.ToString()
    }
    finally { $listener.Stop() }
}

function Wait-LabListener($address, $process) {
    $endpoint = $address.Split(':')
    $deadline = [DateTime]::UtcNow.AddSeconds(12)
    do {
        if ($process.HasExited) { throw "Service PID $($process.Id) exited before listening at $address." }
        $socket = [Net.Sockets.TcpClient]::new()
        try {
            $socket.Connect($endpoint[0], [int]$endpoint[1])
            return
        }
        catch [Net.Sockets.SocketException] { Start-Sleep -Milliseconds 100 }
        finally { $socket.Dispose() }
    } while ([DateTime]::UtcNow -lt $deadline)
    throw "Service listener at $address did not become ready."
}

function Start-LabProcess($program, $name, $arguments) {
    $stdout = if ($name -eq 'imload') { 'results.jsonl' } else { "$name.log" }
    $process = Start-Process -FilePath (Join-Path $output.FullName "$program.exe") -ArgumentList $arguments -PassThru -WindowStyle Hidden -WorkingDirectory $root -RedirectStandardOutput (Join-Path $output.FullName $stdout) -RedirectStandardError (Join-Path $output.FullName "$name.err")
    $null = $process.Handle
    return $process
}

Write-Output "Baseline output: $($output.FullName)"
Push-Location -LiteralPath $root
try {
    foreach ($program in 'logic', 'gateway', 'imload') {
        & go build -o (Join-Path $output.FullName "$program.exe") "./cmd/$program"
        if ($LASTEXITCODE -ne 0) { throw "Build $program failed (exit $LASTEXITCODE)." }
    }
    $env:MYSQL_ROOT_PASSWORD = [guid]::NewGuid().ToString('N')
    $env:MYSQL_PASSWORD = [guid]::NewGuid().ToString('N')
    $mysqlArgs = @(
        'run', '--detach', '--name', "im-baseline-mysql-$id", '--publish', '127.0.0.1::3306',
        '--env', 'MYSQL_ROOT_PASSWORD', '--env', 'MYSQL_PASSWORD', '--env', 'MYSQL_USER=baseline',
        '--env', 'MYSQL_DATABASE=im_baseline', '--health-cmd', 'mysqladmin ping --protocol=tcp -h 127.0.0.1 --silent',
        '--health-interval', '1s', '--health-timeout', '2s', '--health-retries', '60',
        '--mount', "type=bind,source=$schema,target=/docker-entrypoint-initdb.d/schema.sql,readonly", 'mysql:8.0'
    )
    $mysql = Invoke-LabDocker @mysqlArgs
    $containers += $mysql
    $redis = Invoke-LabDocker run --detach --name "im-baseline-redis-$id" --publish '127.0.0.1::6379' redis:7-alpine redis-server --appendonly yes
    $containers += $redis
    $deadline = [DateTime]::UtcNow.AddSeconds(75)
    do {
        $health = Invoke-LabDocker inspect --format '{{.State.Health.Status}}' $mysql
        if ($health -eq 'healthy') { break }
        if ($health -eq 'unhealthy' -or [DateTime]::UtcNow -ge $deadline) { throw "Disposable MySQL did not become ready ($health)." }
        Start-Sleep -Milliseconds 500
    } while ($true)
    $mysqlAddr = Invoke-LabDocker port $mysql 3306/tcp
    $redisAddr = Invoke-LabDocker port $redis 6379/tcp
    $listen = @()
    while ($listen.Count -lt 4) {
        $addr = Get-LoopbackAddress
        if ($addr -notin $listen) { $listen += $addr }
    }
    $cfg = @{
        jwt_secret = [guid]::NewGuid().ToString('N')
        logic = @{ grpc_addr = $listen[0]; http_addr = $listen[1]; redis_addr = $redisAddr; mysql_dsn = "baseline:$($env:MYSQL_PASSWORD)@tcp($mysqlAddr)/im_baseline?parseTime=true&interpolateParams=true" }
        gateway = @{ ws_addr = $listen[2]; addr = "baseline-a-$id"; logic_grpc_addr = $listen[0]; redis_addr = $redisAddr }
    }
    $configA = Join-Path $private.FullName 'a.json'
    $configB = Join-Path $private.FullName 'b.json'
    [IO.File]::WriteAllText($configA, ($cfg | ConvertTo-Json -Depth 5), $utf8)
    $cfg.gateway.ws_addr = $listen[3]
    $cfg.gateway.addr = "baseline-b-$id"
    [IO.File]::WriteAllText($configB, ($cfg | ConvertTo-Json -Depth 5), $utf8)

    $logic = Start-LabProcess 'logic' 'logic' ('-config "{0}"' -f $configA)
    $processes += $logic
    Wait-LabListener $listen[0] $logic
    $a = Start-LabProcess 'gateway' 'gateway-a' ('-config "{0}"' -f $configA)
    $processes += $a
    $b = Start-LabProcess 'gateway' 'gateway-b' ('-config "{0}"' -f $configB)
    $processes += $b
    Wait-LabListener $listen[2] $a
    Wait-LabListener $listen[3] $b

    $base = @{
        commit = (git rev-parse HEAD)
        gateway_sha256 = (Get-FileHash -LiteralPath (Join-Path $output.FullName 'gateway.exe')).Hash
        logic_sha256 = (Get-FileHash -LiteralPath (Join-Path $output.FullName 'logic.exe')).Hash
        imload_sha256 = (Get-FileHash -LiteralPath (Join-Path $output.FullName 'imload.exe')).Hash
        mysql_image = (Invoke-LabDocker image inspect mysql:8.0 --format '{{.Id}}')
        redis_image = (Invoke-LabDocker image inspect redis:7-alpine --format '{{.Id}}')
        docker = (Invoke-LabDocker info --format '{{.ServerVersion}} {{.NCPU}} {{.MemTotal}}')
        go = (go version)
        host_logical_processors = [Environment]::ProcessorCount
        stage_trace = ($env:IM_STAGE_TRACE -eq '1')
        go_mem_limit = $env:GOMEMLIMIT
        same_host = $true
        tls = $false
        plan = $Plan
        idle = $Idle
        direct = $Direct
        groups = $Groups
        group_rates = $GroupRates
        group_senders = $GroupSenders
        dual_connections = $Connections
        warmup = $Warmup
        window = $Window
        peak_repeats = $PeakRepeats
    }
    [IO.File]::WriteAllText((Join-Path $output.FullName 'environment.json'), ($base | ConvertTo-Json), $utf8)
    $arguments = '-config "{0}" -gateway-b {1} -gateway-b-id {2} -plan {3} -idle {4} -direct {5} -groups {6} -connections {7} -warmup {8} -window {9} -peak-repeats {10}' -f $configA, $listen[3], $cfg.gateway.addr, $Plan, $Idle, $Direct, $Groups, $Connections, $Warmup, $Window, $PeakRepeats
    $arguments += " -group-rates $GroupRates -group-senders $GroupSenders"
    $load = Start-LabProcess 'imload' 'imload' $arguments
    $processes += $load
    $monitored = [ordered]@{ logic = $logic; gateway_a = $a; gateway_b = $b; imload = $load }
    $processSamples = Join-Path $output.FullName 'process.csv'
    $dockerSamples = Join-Path $output.FullName 'containers.jsonl'
    [IO.File]::WriteAllText($processSamples, "utc,process,cpu_seconds,rss_bytes,threads`n", $utf8)
    while (-not $load.HasExited) {
        $stamp = [DateTime]::UtcNow.ToString('o')
        foreach ($name in $monitored.Keys) {
            $p = $monitored[$name]
            $p.Refresh()
            if (-not $p.HasExited) {
                $cpu = $p.TotalProcessorTime.TotalSeconds.ToString([Globalization.CultureInfo]::InvariantCulture)
                [IO.File]::AppendAllText($processSamples, "$stamp,$name,$cpu,$($p.WorkingSet64),$($p.Threads.Count)`n", $utf8)
            }
        }
        $stats = docker stats --no-stream --format '{{json .}}' $mysql $redis
        if ($LASTEXITCODE -eq 0) {
            foreach ($record in $stats) {
                $entry = @{ utc = $stamp; stats = ($record | ConvertFrom-Json) } | ConvertTo-Json -Depth 5 -Compress
                [IO.File]::AppendAllText($dockerSamples, "$entry`n", $utf8)
            }
        }
        $load.WaitForExit(5000) | Out-Null
    }
    $load.WaitForExit()
    if ($load.ExitCode -ne 0) {
        Get-Content -LiteralPath (Join-Path $output.FullName 'imload.err') -Tail 12
        throw "imload failed (exit $($load.ExitCode)). Partial results are in $($output.FullName)."
    }
    Write-Output "Baseline complete: $($output.FullName)"
}
finally {
    try {
        foreach ($p in $processes) {
            if (-not $p.HasExited) { $p.Kill(); $p.WaitForExit(5000) | Out-Null }
        }
        if ($containers.Count -gt 0) { Invoke-LabDocker rm --force --volumes @containers | Out-Null }
    }
    finally {
        foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name, $saved[$name], 'Process') }
        foreach ($file in 'a.json', 'b.json') {
            $path = Join-Path $private.FullName $file
            if (Test-Path -LiteralPath $path) { Remove-Item -LiteralPath $path }
        }
        Remove-Item -LiteralPath $private.FullName
        Pop-Location
    }
}
