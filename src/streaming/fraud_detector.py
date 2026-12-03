from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    collect_set,
    count,
    current_timestamp,
    dayofmonth,
    from_json,
    month,
    size,
    struct,
    to_json,
    when,
    window,
    year,
)
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
INPUT_TOPIC = "transactions.raw"
ALERT_TOPIC = "fraud.alerts"
CHECKPOINT_ROOT = "/opt/spark/checkpoints"


def create_spark_session():
    print("[*] PySpark oturumu başlatılıyor (Kafka connector yükleniyor)...")
    return (
        SparkSession.builder
        .appName("Sentinel-RealTime-FraudDetector")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,"
            "org.apache.hadoop:hadoop-aws:3.3.4",
        )
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "sentinel")
        .config("spark.hadoop.fs.s3a.secret.key", "sentinel123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    transaction_schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("card_id", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("merchant_name", StringType(), True),
        StructField("merchant_category", StringType(), True),
        StructField("location_city", StringType(), True),
        StructField("location_country", StringType(), True),
        StructField("status", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("fraud_tag", StringType(), True),
    ])

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    transactions = (
        raw_stream
        .selectExpr("CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), transaction_schema).alias("data"))
        .select("data.*")
        .withColumn("event_time", col("timestamp").cast(TimestampType()))
        .filter(col("event_time").isNotNull() & col("card_id").isNotNull())
        .withWatermark("event_time", "5 minutes")
    )
    # İşlemleri önce ham (raw/bronze) katmanda sakla.
    # Fraud alarmları ayrı akışlarda üretildiği için burada tüm işlemleri koruyoruz.
    lake_transactions = (
        transactions
        .withColumn("year", year(col("event_time")))
        .withColumn("month", month(col("event_time")))
        .withColumn("day", dayofmonth(col("event_time")))
    )

    lake_query = (
        lake_transactions.writeStream
        .format("parquet")
        .option("path", "s3a://financial-lake/transactions")
        .option(
            "checkpointLocation",
            f"{CHECKPOINT_ROOT}/minio_parquet",
        )
        .partitionBy("year", "month", "day")
        .outputMode("append")
        .start()
    )
    # Tek işlemden anlaşılabilen kurallar: yüksek tutar ve yabancı ülke.
    direct_alerts = (
        transactions
        .withColumn(
            "fraud_reason",
            when(col("amount") >= 50000.0, "HIGH_AMOUNT_SPIKE")
            .when(col("location_country") != "TR", "FOREIGN_COUNTRY")
            .otherwise(None),
        )
        .filter(col("fraud_reason").isNotNull())
        .withColumn("detected_at", current_timestamp())
    )

    direct_alert_payload = direct_alerts.select(
        col("card_id").alias("key"),
        to_json(struct(
            col("transaction_id"),
            col("card_id"),
            col("amount"),
            col("currency"),
            col("merchant_name"),
            col("merchant_category"),
            col("location_city"),
            col("location_country"),
            col("fraud_reason"),
            col("timestamp").alias("transaction_time"),
            col("detected_at"),
        )).alias("value"),
    )

    direct_kafka_query = (
        direct_alert_payload.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", ALERT_TOPIC)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/direct_alerts")
        .outputMode("append")
        .start()
    )

    # Gerçek velocity hesabı: her kart için 10 saniyelik,
    # 1 saniyede bir kayan pencerede 3'ten fazla işlem.
    velocity_counts = (
        transactions
        .groupBy(
            window(col("event_time"), "10 seconds", "1 second"),
            col("card_id"),
        )
        .agg(count("*").alias("transaction_count"))
        .filter(col("transaction_count") > 3)
    )

    def publish_velocity_alerts(batch_df, batch_id):
        alerts = batch_df.select(
            col("card_id").alias("key"),
            to_json(struct(
                col("card_id"),
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col("transaction_count"),
                when(
                    col("transaction_count") > 3,
                    "VELOCITY_LIMIT_EXCEEDED",
                ).alias("fraud_reason"),
                current_timestamp().alias("detected_at"),
            )).alias("value"),
        )

        alerts.show(truncate=False)

        (
            alerts.write
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("topic", ALERT_TOPIC)
            .save()
        )

    velocity_query = (
        velocity_counts.writeStream
        .outputMode("update")
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/velocity_alerts")
        .foreachBatch(publish_velocity_alerts)
        .start()
    )
    # Aynı kart 5 dakika içinde birden fazla şehirde görünürse alarm üret.
    travel_counts = (
        transactions
        .filter(col("location_city").isNotNull())
        .groupBy(
            window(col("event_time"), "5 minutes", "1 minute"),
            col("card_id"),
        )
        .agg(
            collect_set("location_city").alias("cities"),
            collect_set("location_country").alias("countries"),
        )
        .filter(size(col("cities")) > 1)
    )

    def publish_travel_alerts(batch_df, batch_id):
        alerts = batch_df.select(
            col("card_id").alias("key"),
            to_json(struct(
                col("card_id"),
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col("cities"),
                col("countries"),
                when(
                    size(col("cities")) > 1,
                    "IMPOSSIBLE_TRAVEL",
                ).alias("fraud_reason"),
                current_timestamp().alias("detected_at"),
            )).alias("value"),
        )

        alerts.show(truncate=False)

        (
            alerts.write
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("topic", ALERT_TOPIC)
            .save()
        )

    travel_query = (
        travel_counts.writeStream
        .outputMode("update")
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/travel_alerts")
        .foreachBatch(publish_travel_alerts)
        .start()
    )
    alert_kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", ALERT_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    alert_archive = alert_kafka_stream.select(
        col("key").cast("string").alias("kafka_key"),
        col("value").cast("string").alias("alert_json"),
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
    )

    alert_archive_query = (
        alert_archive.writeStream
        .format("parquet")
        .option("path", "s3a://financial-lake/fraud_alerts")
        .option(
            "checkpointLocation",
            "/opt/spark/checkpoints/fraud_alerts",
        )
        .outputMode("append")
        .start()
    )
    print(f"[*] Kafka akışı dinleniyor: {INPUT_TOPIC}")
    print(f"[*] Alarmlar Kafka konusuna yazılacak: {ALERT_TOPIC}")
    print("[*] Velocity kuralı: kart başına 10 saniyede 3'ten fazla işlem.")
    active_queries = [
        lake_query,
        direct_kafka_query,
        velocity_query,
        travel_query,
        alert_archive_query,
    ]
    print(f"[*] Aktif streaming sorgu sayısı: {len(active_queries)}")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()