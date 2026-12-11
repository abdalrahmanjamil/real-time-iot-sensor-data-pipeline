[CmdletBinding()]
param(
    [string]$DataRoot
)

$ErrorActionPreference = "Stop"
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$airflowDir = Join-Path $projectRoot "airflow"
$envPath = Join-Path $airflowDir ".env"
$airflowCompose = Join-Path $airflowDir "docker-compose.yaml"
$kafkaCompose = Join-Path $projectRoot "infra\kafka\compose.yaml"
$supersetCompose = Join-Path $projectRoot "superset\docker-compose-image-tag.yml"
$supersetOverride = Join-Path $projectRoot "infra\superset\compose.override.yaml"
$datasetRelativePath = "OnboardEU\Y617_3285050.h5"

function Find-Executable {
    param([string]$Name, [string[]]$FallbackPaths)

    $command = Get-Command $Name -ErrorAction SilentlyContinue
    if ($command) { return $command.Source }
    foreach ($candidate in $FallbackPaths) {
        if ($candidate -and (Test-Path -LiteralPath $candidate -PathType Leaf)) {
            return $candidate
        }
    }
    return $null
}

function Get-EnvValue {
    param([string]$Key)
    foreach ($line in $script:envLines) {
        if ($line -match ("^" + [regex]::Escape($Key) + "=(.*)$")) {
            return $Matches[1]
        }
    }
    return ""
}

function Set-EnvValue {
    param([string]$Key, [string]$Value)
    $pattern = "^" + [regex]::Escape($Key) + "="
    for ($index = 0; $index -lt $script:envLines.Count; $index++) {
        if ($script:envLines[$index] -match $pattern) {
            $script:envLines[$index] = "$Key=$Value"
            return
        }
    }
    $script:envLines.Add("$Key=$Value")
}

function New-HexSecret {
    $bytes = New-Object byte[] 32
    $random = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try { $random.GetBytes($bytes) } finally { $random.Dispose() }
    return ([System.BitConverter]::ToString($bytes).Replace("-", "").ToLowerInvariant())
}

function New-FernetKey {
    $bytes = New-Object byte[] 32
    $random = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try { $random.GetBytes($bytes) } finally { $random.Dispose() }
    return [Convert]::ToBase64String($bytes).Replace("+", "-").Replace("/", "_")
}

function Invoke-Compose {
    param([string[]]$Arguments)
    & $script:dockerPath compose @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose failed (exit code $LASTEXITCODE). See the output above."
    }
}

function Wait-ForDocker {
    $deadline = (Get-Date).AddMinutes(5)
    while ((Get-Date) -lt $deadline) {
        & $script:dockerPath info *> $null
        if ($LASTEXITCODE -eq 0) { return }
        Start-Sleep -Seconds 5
    }
    throw "Docker Engine did not become ready. Start Docker Desktop and rerun this script."
}

function Wait-ForComposeHealth {
    param(
        [string[]]$ComposeArguments,
        [string]$Service,
        [string]$Label,
        [int]$TimeoutMinutes = 8
    )

    $deadline = (Get-Date).AddMinutes($TimeoutMinutes)
    while ((Get-Date) -lt $deadline) {
        $id = (& $script:dockerPath compose @ComposeArguments ps -q $Service 2>$null | Select-Object -First 1).Trim()
        if ($id) {
            $health = (& $script:dockerPath inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' $id 2>$null).Trim()
            if ($health -eq "healthy" -or $health -eq "running") { return }
            if ($health -eq "exited" -or $health -eq "unhealthy") {
                & $script:dockerPath compose @ComposeArguments logs --tail 80 $Service
                throw "$Label did not start successfully."
            }
        }
        Start-Sleep -Seconds 5
    }
    & $script:dockerPath compose @ComposeArguments logs --tail 80 $Service
    throw "$Label did not become ready within $TimeoutMinutes minutes."
}

Write-Host "Preparing this checkout: $projectRoot" -ForegroundColor Cyan

$dockerPath = Find-Executable -Name "docker" -FallbackPaths @(
    (Join-Path $env:LOCALAPPDATA "Programs\DockerDesktop\resources\bin\docker.exe"),
    (Join-Path $env:ProgramFiles "Docker\Docker\resources\bin\docker.exe")
)
if (-not $dockerPath) {
    throw "Docker CLI is missing. Install Docker Desktop, enable its Linux engine, then rerun this script."
}

$gitPath = Find-Executable -Name "git" -FallbackPaths @(
    (Join-Path $env:ProgramFiles "Git\cmd\git.exe"),
    (Join-Path $env:LOCALAPPDATA "Programs\Git\cmd\git.exe")
)
if (-not $gitPath) {
    throw "Git is missing. Install Git for Windows, then rerun this script."
}

if (-not (Test-Path -LiteralPath $envPath)) {
    Copy-Item -LiteralPath (Join-Path $airflowDir ".env.example") -Destination $envPath
}
$script:envLines = [System.Collections.Generic.List[string]]::new()
foreach ($line in (Get-Content -LiteralPath $envPath)) { $script:envLines.Add($line) }

$currentDataRoot = Get-EnvValue "IOT_DATA_HOST_DIR"
if (-not $DataRoot) { $DataRoot = $currentDataRoot }
if (-not $DataRoot -or -not (Test-Path -LiteralPath (Join-Path $DataRoot $datasetRelativePath) -PathType Leaf)) {
    $defaultDataRoot = "D:\IOT Sensor"
    if (Test-Path -LiteralPath (Join-Path $defaultDataRoot $datasetRelativePath) -PathType Leaf) {
        $DataRoot = $defaultDataRoot
    } else {
        $DataRoot = Read-Host "Enter the folder that contains OnboardEU\Y617_3285050.h5"
    }
}
if (-not (Test-Path -LiteralPath (Join-Path $DataRoot $datasetRelativePath) -PathType Leaf)) {
    throw "Dataset not found. Copy Y617_3285050.h5 into an OnboardEU folder, then rerun with -DataRoot pointing to its parent folder."
}

$fernetKey = Get-EnvValue "FERNET_KEY"
if (-not $fernetKey -or $fernetKey -like "REPLACE_*") {
    Set-EnvValue "FERNET_KEY" (New-FernetKey)
}
$jwtSecret = Get-EnvValue "AIRFLOW__API_AUTH__JWT_SECRET"
if (-not $jwtSecret -or $jwtSecret -like "REPLACE_*") {
    Set-EnvValue "AIRFLOW__API_AUTH__JWT_SECRET" (New-HexSecret)
}
Set-EnvValue "AIRFLOW_UID" "50000"
Set-EnvValue "_PIP_ADDITIONAL_REQUIREMENTS" ""
Set-EnvValue "IOT_PROJECT_ROOT" ($projectRoot -replace "\\", "/")
Set-EnvValue "IOT_DATA_HOST_DIR" ((Resolve-Path -LiteralPath $DataRoot).Path -replace "\\", "/")
[System.IO.File]::WriteAllLines($envPath, [string[]]$script:envLines, [System.Text.UTF8Encoding]::new($false))

if (-not (Test-Path -LiteralPath $supersetCompose -PathType Leaf)) {
    if (Test-Path -LiteralPath (Join-Path $projectRoot "superset")) {
        throw "A superset folder already exists but is incomplete. Rename that folder, then rerun this script."
    }
    Write-Host "Downloading the Superset 6.0.0 Compose files..." -ForegroundColor Cyan
    Push-Location $projectRoot
    try {
        & $gitPath clone --depth 1 --branch 6.0.0 https://github.com/apache/superset.git superset
        if ($LASTEXITCODE -ne 0) { throw "Could not download the Superset Compose files." }
    } finally {
        Pop-Location
    }
}

if (-not (Test-Path -LiteralPath $supersetOverride -PathType Leaf)) {
    throw "Project files are incomplete: $supersetOverride is missing. Pull the latest project files and rerun."
}

& $dockerPath info *> $null
if ($LASTEXITCODE -ne 0) {
    $desktopCandidates = @(
        (Join-Path $env:ProgramFiles "Docker\Docker\Docker Desktop.exe"),
        (Join-Path $env:LOCALAPPDATA "Programs\DockerDesktop\Docker Desktop.exe")
    )
    $desktopPath = $desktopCandidates | Where-Object { Test-Path -LiteralPath $_ -PathType Leaf } | Select-Object -First 1
    if ($desktopPath) {
        Start-Process -FilePath $desktopPath -WindowStyle Hidden
    } else {
        throw "Docker Desktop is not running and its app could not be found. Open Docker Desktop, then rerun this script."
    }
}
Wait-ForDocker

$airflowArgs = @("--project-directory", $airflowDir, "--project-name", "airflow", "--env-file", $envPath, "-f", $airflowCompose)
$kafkaArgs = @("--project-directory", $projectRoot, "--project-name", "iot-kafka", "--env-file", $envPath, "-f", $kafkaCompose)
$supersetArgs = @("--project-directory", (Join-Path $projectRoot "superset"), "--project-name", "superset", "--env-file", $envPath, "-f", $supersetCompose, "-f", $supersetOverride)

Write-Host "Building and initializing Airflow..." -ForegroundColor Cyan
Invoke-Compose ($airflowArgs + @("up", "--build", "airflow-init"))

Write-Host "Starting Kafka and the Spark streaming pipeline..." -ForegroundColor Cyan
Invoke-Compose ($kafkaArgs + @("up", "-d"))
$sparkDeadline = (Get-Date).AddMinutes(12)
while ((Get-Date) -lt $sparkDeadline) {
    $sparkStatus = (& $dockerPath inspect --format '{{.State.Status}}' iot-spark-stream 2>$null).Trim()
    if ($sparkStatus -eq "exited" -or $sparkStatus -eq "dead") {
        & $dockerPath logs --tail 100 iot-spark-stream
        throw "Spark streaming did not start. See the Spark output above."
    }
    $sparkLog = (& $dockerPath logs --tail 200 iot-spark-stream 2>$null | Out-String)
    if ($sparkLog.Contains("Spark native pipeline is running.")) { break }
    Start-Sleep -Seconds 5
}
if (-not $sparkLog.Contains("Spark native pipeline is running.")) {
    & $dockerPath logs --tail 100 iot-spark-stream
    throw "Spark did not become ready within 12 minutes. Check the network and Docker logs above."
}

Write-Host "Starting Airflow..." -ForegroundColor Cyan
Invoke-Compose ($airflowArgs + @("up", "-d"))
Wait-ForComposeHealth -ComposeArguments $airflowArgs -Service "airflow-apiserver" -Label "Airflow" -TimeoutMinutes 8

Write-Host "Starting Superset with DuckDB support..." -ForegroundColor Cyan
Invoke-Compose ($supersetArgs + @("up", "-d", "--build"))
Wait-ForComposeHealth -ComposeArguments $supersetArgs -Service "superset" -Label "Superset" -TimeoutMinutes 12

Write-Host ""
Write-Host "Project services are ready." -ForegroundColor Green
Write-Host "Airflow:  http://localhost:8080  (local development login: airflow / airflow)"
Write-Host "Superset: http://localhost:8088"
Write-Host "Trigger iot_hdf5_to_kafka in Airflow when you want to replay the full journey."
Write-Host "Import exports/superset/iot_railway_track_monitoring.zip once in Superset to restore the dashboard."
