$ErrorActionPreference = "Stop"

$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
Set-Location -LiteralPath $projectRoot

$env:MINIO_ACCESS_KEY =
    [Environment]::GetEnvironmentVariable("MINIO_ACCESS_KEY", "User")
$env:MINIO_SECRET_KEY =
    [Environment]::GetEnvironmentVariable("MINIO_SECRET_KEY", "User")

if (-not $env:MINIO_ACCESS_KEY -or -not $env:MINIO_SECRET_KEY) {
    throw "MinIO bilgileri Windows kullanıcı ortamında bulunamadı."
}

& docker compose up -d minio
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}

$minioReady = $false
for ($attempt = 0; $attempt -lt 30; $attempt++) {
    if (Test-NetConnection localhost -Port 9000 -InformationLevel Quiet -WarningAction SilentlyContinue) {
        $minioReady = $true
        break
    }
    Start-Sleep -Seconds 2
}

if (-not $minioReady) {
    throw "MinIO 60 saniye içinde hazır olmadı."
}

$python = Join-Path $projectRoot ".venv\Scripts\python.exe"
$loader = Join-Path $projectRoot "src\ingestion\minio_to_bigquery.py"
$dbt = Join-Path $projectRoot ".venv\Scripts\dbt.exe"
$dbtProject = Join-Path $projectRoot "sentinel_finflow_dbt"
$logFile = Join-Path $env:TEMP "sentinel_minio_bigquery.log"

& $python $loader *> $logFile
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}

$env:DBT_ENGINE_MANAGE_STATE = "0"

$dbtArgs = @(
    "build"
    "--project-dir"
    $dbtProject
    "--select"
    "stg_transactions"
    "stg_fraud_alerts"
    "clean_transactions"
    "suspicious_transactions"
)

& $dbt @dbtArgs *>> $logFile
exit $LASTEXITCODE