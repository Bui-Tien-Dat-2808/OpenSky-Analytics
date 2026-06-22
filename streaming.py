import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    BooleanType, IntegerType, ArrayType
)

# Configure standard logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("SparkStreamingJob")

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "flight-positions"
MONGO_URI = "mongodb://mongodb:27017"
MONGO_DATABASE = "flight_analytics"
MONGO_COLLECTION = "realtime_positions"

def create_spark_session():
    """Initializes and returns a Spark Session with Kafka and MongoDB connectors."""
    logger.info("Creating Spark Session...")
    return SparkSession.builder \
        .appName("RealtimeFlightAnalyticsPipeline") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0") \
        .getOrCreate()

def get_flight_schema():
    """Defines the exact schema matching the flattened JSON from the producer."""
    return StructType([
        StructField("icao24", StringType(), True),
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
        StructField("position_source", IntegerType(), True)
    ])

def start_streaming():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    logger.info("Spark Session created successfully.")
    
    # 1. Read Stream from Kafka
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()
        
    # 2. Parse JSON and transform
    flight_schema = get_flight_schema()
    parsed_df = kafka_df.selectExpr("CAST(value AS STRING) as json_string") \
        .select(from_json(col("json_string"), flight_schema).alias("data")) \
        .select("data.*")
        
    # 3. Filter null coordinates and append processing timestamp
    cleaned_df = parsed_df.filter(col("longitude").isNotNull() & col("latitude").isNotNull()) \
        .withColumn("processing_timestamp", current_timestamp())

    def write_batch_to_mongodb(batch_df, batch_id):
        record_count = batch_df.count()
        logger.info(f"Processing batch {batch_id} with {record_count} records.")
        if record_count == 0:
            return

        batch_df.write \
            .format("mongodb") \
            .mode("append") \
            .option("spark.mongodb.connection.uri", MONGO_URI) \
            .option("spark.mongodb.database", MONGO_DATABASE) \
            .option("spark.mongodb.collection", MONGO_COLLECTION) \
            .save()

        logger.info(f"Batch {batch_id} written to MongoDB successfully.")

    # 4. Write Stream to MongoDB via foreachBatch for clearer batch-level control
    query = cleaned_df.writeStream \
        .foreachBatch(write_batch_to_mongodb) \
        .option("checkpointLocation", "/opt/workspace/checkpoints/flight_positions_v3") \
        .outputMode("append") \
        .start()
        
    logger.info("Streaming job started successfully. Waiting for termination...")
    query.awaitTermination()

if __name__ == "__main__":
    start_streaming()
