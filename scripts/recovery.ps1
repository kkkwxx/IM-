param(
    [ValidateRange(1, 20)]
    [int]$Count = 1,
    [switch]$Integration
)

$ErrorActionPreference = 'Stop'
$runId = [guid]::NewGuid().ToString('N').Substring(0, 12)
$schema = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot 'schema.sql')).Path
$savedEnv = @{}
$envNames = @('MYSQL_ROOT_PASSWORD', 'MYSQL_PASSWORD', 'IM_RECOVERY_MYSQL_DSN', 'IM_RECOVERY_REDIS_ADDR', 'IM_TEST_MYSQL_DSN', 'IM_TEST_REDIS_ADDR')
foreach ($name in $envNames) {
    $savedEnv[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
}

function Invoke-RecoveryDocker {
    & docker @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker failed while running '$($args[0])' (exit $LASTEXITCODE)."
    }
}

$containers = @()
Push-Location -LiteralPath (Join-Path $PSScriptRoot '..')
try {
    $env:MYSQL_ROOT_PASSWORD = [guid]::NewGuid().ToString('N')
    $env:MYSQL_PASSWORD = [guid]::NewGuid().ToString('N')
    $mysqlArgs = @(
        'run', '--detach', '--name', "im-recovery-mysql-$runId",
        '--publish', '127.0.0.1::3306', '--env', 'MYSQL_ROOT_PASSWORD', '--env', 'MYSQL_PASSWORD',
        '--env', 'MYSQL_USER=recovery', '--env', 'MYSQL_DATABASE=im_recovery',
        '--health-cmd', 'mysqladmin ping --protocol=tcp -h 127.0.0.1 --silent',
        '--health-interval', '1s', '--health-timeout', '2s', '--health-retries', '60',
        '--mount', "type=bind,source=$schema,target=/docker-entrypoint-initdb.d/schema.sql,readonly", 'mysql:8.0'
    )
    $mysql = Invoke-RecoveryDocker @mysqlArgs
    $containers += $mysql
    $redis = Invoke-RecoveryDocker run --detach --name "im-recovery-redis-$runId" --publish '127.0.0.1::6379' redis:7-alpine
    $containers += $redis

    $deadline = [DateTime]::UtcNow.AddSeconds(75)
    do {
        $health = Invoke-RecoveryDocker inspect --format '{{.State.Health.Status}}' $mysql
        if ($health -eq 'healthy') { break }
        if ($health -eq 'unhealthy' -or [DateTime]::UtcNow -ge $deadline) {
            throw "Disposable MySQL did not become ready (status $health)."
        }
        Start-Sleep -Milliseconds 500
    } while ($true)

    $mysqlAddr = Invoke-RecoveryDocker port $mysql 3306/tcp
    $env:IM_RECOVERY_MYSQL_DSN = "recovery:$($env:MYSQL_PASSWORD)@tcp($mysqlAddr)/im_recovery?parseTime=true&interpolateParams=true"
    $env:IM_RECOVERY_REDIS_ADDR = Invoke-RecoveryDocker port $redis 6379/tcp
    if ($Integration) {
        $env:IM_TEST_MYSQL_DSN = $env:IM_RECOVERY_MYSQL_DSN
        $env:IM_TEST_REDIS_ADDR = $env:IM_RECOVERY_REDIS_ADDR
        & go test -race -count=1 ./internal/... ./cmd/imload ./cmd/imcli ./cmd/gateway
        if ($LASTEXITCODE -ne 0) { throw "Integration tests failed (exit $LASTEXITCODE)." }
    }
    & go test -v "-count=$Count" -timeout=10m ./cmd/logic -run '^TestDualGatewayRecovery$'
    if ($LASTEXITCODE -ne 0) {
        throw "Dual Gateway recovery experiment failed (exit $LASTEXITCODE)."
    }
}
finally {
    try {
        if ($containers.Count -gt 0) {
            Invoke-RecoveryDocker rm --force --volumes @containers | Out-Null
        }
    }
    finally {
        foreach ($name in $envNames) {
            [Environment]::SetEnvironmentVariable($name, $savedEnv[$name], 'Process')
        }
        Pop-Location
    }
}
