$ErrorActionPreference = "Stop"
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$envPath = Join-Path $projectRoot "airflow\.env"
$airflowCompose = Join-Path $projectRoot "airflow\docker-compose.yaml"
$kafkaCompose = Join-Path $projectRoot "infra\kafka\compose.yaml"
$supersetCompose = Join-Path $projectRoot "superset\docker-compose-image-tag.yml"
$supersetOverride = Join-Path $projectRoot "infra\superset\compose.override.yaml"

$docker = Get-Command docker -ErrorAction SilentlyContinue
if ($docker) {
    $dockerPath = $docker.Source
} else {
    $fallback = Join-Path $env:LOCALAPPDATA "Programs\DockerDesktop\resources\bin\docker.exe"
    if (Test-Path -LiteralPath $fallback -PathType Leaf) { $dockerPath = $fallback }
}
if (-not $dockerPath) { throw "Docker CLI is missing." }

if (Test-Path -LiteralPath $supersetCompose) {
    & $dockerPath compose --project-directory (Join-Path $projectRoot "superset") --project-name superset --env-file $envPath -f $supersetCompose -f $supersetOverride stop
    if ($LASTEXITCODE -ne 0) { throw "Could not stop Superset." }
}
& $dockerPath compose --project-directory $projectRoot --project-name iot-kafka --env-file $envPath -f $kafkaCompose stop
if ($LASTEXITCODE -ne 0) { throw "Could not stop Kafka and Spark." }
& $dockerPath compose --project-directory (Join-Path $projectRoot "airflow") --project-name airflow --env-file $envPath -f $airflowCompose stop
if ($LASTEXITCODE -ne 0) { throw "Could not stop Airflow." }

Write-Host "Project containers are stopped. Data and database volumes are preserved." -ForegroundColor Green
