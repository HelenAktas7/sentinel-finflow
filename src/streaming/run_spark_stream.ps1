$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
Push-Location $projectRoot

try {
    $sparkArgs = @(
        "--master",
        "spark://spark:7077",
        "--packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4",
        "/opt/spark/app/fraud_detector.py"
    )

    docker compose exec spark /opt/spark/bin/spark-submit @sparkArgs

    if ($LASTEXITCODE -ne 0) {
        throw "Spark uygulaması hata koduyla kapandı: $LASTEXITCODE"
    }
}
finally {
    Pop-Location
}