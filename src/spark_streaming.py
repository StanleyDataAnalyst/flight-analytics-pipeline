"""Kafka -> Delta Lake medallion pipeline (Spark Structured Streaming).

bronze      raw Kafka records, untouched (replayable source of truth)
silver      parsed, validated, de-duplicated events
quarantine  records that failed validation, kept with the raw payload for debugging
"""
import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

SPARK_VERSION = "3.5.1"
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "flights")
LAKE = os.getenv("LAKE_PATH", "/data")
TRIGGER = os.getenv("TRIGGER_INTERVAL", "5 seconds")

TABLES = {name: f"{LAKE}/tables/{name}" for name in ("bronze", "silver", "quarantine")}
CHECKPOINTS = {name: f"{LAKE}/checkpoints/{name}" for name in TABLES}

SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("flight_id", StringType()),
    StructField("airline", StringType()),
    StructField("origin", StringType()),
    StructField("destination", StringType()),
    StructField("scheduled_departure", LongType()),
    StructField("actual_departure", LongType()),
    StructField("status", StringType()),
    StructField("delay_minutes", IntegerType()),
    StructField("gate", StringType()),
])


def build_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("flight-analytics-pipeline")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.jars.ivy", os.getenv("IVY_DIR", "/ivy"))
    )
    # Adds the Delta jars; the Kafka connector is fetched from Maven on first start (cached in /ivy).
    return configure_spark_with_delta_pip(
        builder,
        extra_packages=[f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}"],
    ).getOrCreate()


def is_valid():
    """Data-quality rules. NULL results count as invalid."""
    rule = (
        F.col("event_id").isNotNull()
        & F.col("flight_id").isNotNull()
        & F.col("airline").isNotNull()
        & F.col("origin").isNotNull()
        & F.col("destination").isNotNull()
        & F.col("delay_minutes").between(0, 1440)
    )
    return F.coalesce(rule, F.lit(False))


def start_delta_sink(df, name):
    return (
        df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINTS[name])
        .trigger(processingTime=TRIGGER)
        .queryName(name)
        .start(TABLES[name])
    )


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Bronze: store exactly what Kafka delivered.
    bronze = raw.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("ingest_ts"),
    )

    parsed = bronze.withColumn("d", F.from_json("value", SCHEMA)).select("value", "ingest_ts", "d.*")

    silver = (
        parsed.filter(is_valid())
        .drop("value")
        .withColumn("scheduled_departure_ts", F.col("scheduled_departure").cast("timestamp"))
        .withColumn("actual_departure_ts", F.col("actual_departure").cast("timestamp"))
        .withColumn("is_delayed", F.col("status") == "Delayed")
        .withColumn("processed_at", F.current_timestamp())
        .withWatermark("ingest_ts", "10 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])  # Kafka is at-least-once: drop replays
    )

    quarantine = (
        parsed.filter(~is_valid())
        .select("value", "ingest_ts", F.current_timestamp().alias("quarantined_at"))
    )

    queries = [
        start_delta_sink(bronze, "bronze"),
        start_delta_sink(silver, "silver"),
        start_delta_sink(quarantine, "quarantine"),
    ]
    print("Streaming started:", [q.name for q in queries], flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
