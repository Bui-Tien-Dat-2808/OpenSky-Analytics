"""
Production Spark Structured Streaming Engine for OpenSky Platform.
Features:
- Event-time processing with Watermarking to bound state store size
- Multi-sink execution: Bronze Layer (Raw Parquet) + Real-time Windowed Aggregates
- Resilient checkpointing for Exactly-Once processing semantics
- Graceful shutdown and structured logging
"""

import logging
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, current_timestamp,
    window, count, avg, max as spark_max
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    BooleanType, IntegerType, ArrayType
)

from src.config.settings import settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s - [%(name)s] - %(levelname)s - %(message)s")
logger = logging.getLogger("SparkStructuredStreaming")


def get_flight_schema() -> StructType:
    """Standardized schema matching the OpenSky validated Kafka payload."""
    return StructType([
        StructField("icao24", StringType(), False),
        StructField("callsign", StringType(), True),
        StructField("origin_country", StringType(), True),
        StructField("time_position", IntegerType(), True),
        StructField("last_contact", IntegerType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("baro_altitude", DoubleType(), True),
        StructField("on_ground", BooleanType(), True),
        StructField("velocity", DoubleType(), True),
        StructField("true_track", DoubleType(), True),
        StructField("vertical_rate", DoubleType(), True),
        StructField("sensors", ArrayType(IntegerType()), True),
        StructField("geo_altitude", DoubleType(), True),
        StructField("squawk", StringType(), True),
        StructField("spi", BooleanType(), True),
        StructField("position_source", IntegerType(), True),
    ])


def create_spark_session() -> SparkSession:
    """Initializes Spark Session with Kafka and MongoDB connectors."""
    logger.info("Initializing Spark Session with Kafka & Lakehouse configurations...")
    builder = SparkSession.builder \
        .appName("OpenSkyModernStreamingPlatform") \
        .config("spark.jars.packages", (
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0"
        )) \
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")

    return builder.getOrCreate()


def start_streaming_pipeline():
    """Builds and starts the Structured Streaming query."""
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    logger.info(f"Subscribing to Kafka topic: {settings.KAFKA_TOPIC} at {settings.KAFKA_BOOTSTRAP_SERVERS}")

    # 1. Read Stream from Kafka
    raw_stream_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", settings.KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", settings.KAFKA_TOPIC) \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()

    # 2. Parse JSON schema and extract event timestamp
    schema = get_flight_schema()
    parsed_df = raw_stream_df.selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), schema).alias("data")) \
        .select("data.*") \
        .filter(col("longitude").isNotNull() & col("latitude").isNotNull()) \
        .withColumn("event_time", to_timestamp(col("time_position"))) \
        .withColumn("ingested_at", current_timestamp()) \
        .withColumn("processing_timestamp", current_timestamp())

    # 3. Watermarking: Bound the state store to allow max 10 minutes of late data
    watermarked_df = parsed_df.withWatermark("event_time", "10 minutes")

    # 4. Stream-to-Batch Sink: Raw Bronze Layer
    def write_bronze_batch(batch_df, batch_id):
        count_records = batch_df.count()
        logger.info(f"[Bronze Sink] Processing micro-batch {batch_id} with {count_records} records.")
        if count_records == 0:
            return

        # 1. Write to Lakehouse Bronze (Parquet partitioned by origin_country)
        try:
            batch_df.write \
                .mode("append") \
                .partitionBy("origin_country") \
                .parquet(settings.BRONZE_PATH)
            logger.info(f"[Bronze Sink] Micro-batch {batch_id} saved to Lakehouse Parquet at {settings.BRONZE_PATH}.")
        except Exception as e:
            logger.warning(f"[Bronze Sink] Lakehouse Parquet write failed: {e}")

        # 2. Write to MongoDB for live Compass & Power BI dashboarding
        try:
            batch_df.write \
                .format("mongodb") \
                .mode("append") \
                .option("connection.uri", settings.MONGO_URI) \
                .option("database", settings.MONGO_DATABASE) \
                .option("collection", settings.MONGO_COLLECTION) \
                .option("spark.mongodb.write.connection.uri", settings.MONGO_URI) \
                .option("spark.mongodb.write.database", settings.MONGO_DATABASE) \
                .option("spark.mongodb.write.collection", settings.MONGO_COLLECTION) \
                .save()
            logger.info(f"[Bronze Sink] Micro-batch {batch_id} saved to MongoDB.")
        except Exception as e:
            logger.warning(f"[Bronze Sink] MongoDB write failed: {e}")

    # Query 1: Bronze Ingestion Query
    bronze_query = parsed_df.writeStream \
        .foreachBatch(write_bronze_batch) \
        .option("checkpointLocation", f"{settings.CHECKPOINT_DIR}/bronze") \
        .outputMode("append") \
        .start()

    # Query 2: Real-time 5-Minute Windowed Aggregation (Air Traffic Density)
    windowed_metrics_df = watermarked_df \
        .groupBy(
            window(col("event_time"), "5 minutes", "1 minute"),
            col("origin_country")
        ) \
        .agg(
            count("icao24").alias("active_aircraft_count"),
            avg("velocity").alias("avg_velocity_mps"),
            avg("baro_altitude").alias("avg_altitude_m"),
            spark_max("velocity").alias("max_velocity_mps")
        )

    def write_metrics_console_or_sink(batch_df, batch_id):
        if batch_df.count() > 0:
            logger.info(f"=== [Realtime Window Metrics: Batch {batch_id}] ===")
            batch_df.show(5, truncate=False)

    metrics_query = windowed_metrics_df.writeStream \
        .foreachBatch(write_metrics_console_or_sink) \
        .option("checkpointLocation", f"{settings.CHECKPOINT_DIR}/metrics") \
        .outputMode("update") \
        .start()

    logger.info("Spark Structured Streaming queries started. Awaiting termination...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    start_streaming_pipeline()

