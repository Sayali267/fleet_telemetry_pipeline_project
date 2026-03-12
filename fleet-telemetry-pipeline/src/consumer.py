"""
Fleet Telemetry PySpark Streaming Consumer
Reads from Kafka, transforms, and writes to S3 as partitioned Parquet.
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, avg, window, to_timestamp, date_format
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, BooleanType
)

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC = "telemetry.raw"
S3_OUTPUT_PATH = os.getenv("S3_OUTPUT_PATH", "s3a://fleet-telemetry-data/processed/")
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "s3a://fleet-telemetry-data/checkpoints/")

TELEMETRY_SCHEMA = StructType([
    StructField("vehicle_id",      StringType(),  True),
    StructField("timestamp",       StringType(),  True),
    StructField("speed_mph",       DoubleType(),  True),
    StructField("battery_pct",     DoubleType(),  True),
    StructField("lat",             DoubleType(),  True),
    StructField("lon",             DoubleType(),  True),
    StructField("odometer_miles",  DoubleType(),  True),
    StructField("motor_temp_f",    DoubleType(),  True),
    StructField("charging",        BooleanType(), True),
    StructField("fault_code",      StringType(),  True),
])


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("FleetTelemetryConsumer")
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_PATH)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
        .getOrCreate()
    )


def read_from_kafka(spark: SparkSession):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_and_transform(raw_df):
    parsed = (
        raw_df
        .select(from_json(col("value").cast("string"), TELEMETRY_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_time", to_timestamp(col("timestamp")))
        .filter(col("vehicle_id").isNotNull())
        .filter(col("speed_mph").between(0, 200))
        .filter(col("battery_pct").between(0, 100))
    )

    # 5-minute rolling averages per vehicle
    enriched = (
        parsed
        .withWatermark("event_time", "10 minutes")
        .groupBy(
            window(col("event_time"), "5 minutes"),
            col("vehicle_id")
        )
        .agg(
            avg("speed_mph").alias("avg_speed_mph"),
            avg("battery_pct").alias("avg_battery_pct"),
            avg("motor_temp_f").alias("avg_motor_temp_f"),
        )
        .withColumn("date", date_format(col("window.start"), "yyyy-MM-dd"))
        .withColumn("hour", date_format(col("window.start"), "HH"))
    )

    return enriched


def write_to_s3(df, output_path: str):
    return (
        df.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", output_path)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .partitionBy("vehicle_id", "date", "hour")
        .trigger(processingTime="30 seconds")
        .start()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    raw_df = read_from_kafka(spark)
    transformed_df = parse_and_transform(raw_df)
    query = write_to_s3(transformed_df, S3_OUTPUT_PATH)

    print(f"Streaming query started. Writing to {S3_OUTPUT_PATH}")
    query.awaitTermination()


if __name__ == "__main__":
    main()
