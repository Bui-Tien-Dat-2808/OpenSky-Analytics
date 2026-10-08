"""
Centralized Configuration and Settings for OpenSky Modern Data Platform.
Uses pydantic-settings or standard os.getenv with type defaults.
"""

import os
from typing import Optional
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass


class Settings:
    # --- OpenSky API Configuration ---
    OPENSKY_CLIENT_ID: Optional[str] = os.getenv("OPENSKY_CLIENT_ID")
    OPENSKY_CLIENT_SECRET: Optional[str] = os.getenv("OPENSKY_CLIENT_SECRET")
    OPENSKY_API_URL: str = os.getenv(
        "OPENSKY_API_URL", "https://opensky-network.org/api/states/all"
    )
    OPENSKY_AUTH_URL: str = os.getenv(
        "OPENSKY_AUTH_URL",
        "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token",
    )
    POLL_INTERVAL_SECONDS: int = int(os.getenv("POLL_INTERVAL_SECONDS", "60"))
    MAX_RETRIES: int = int(os.getenv("MAX_RETRIES", "5"))
    BASE_BACKOFF_SECONDS: int = int(os.getenv("BASE_BACKOFF_SECONDS", "30"))

    # --- Kafka Configuration ---
    KAFKA_BOOTSTRAP_SERVERS: str = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
    )
    KAFKA_TOPIC: str = os.getenv("KAFKA_TOPIC", "flight-positions")
    KAFKA_PARTITIONS: int = int(os.getenv("KAFKA_PARTITIONS", "3"))
    KAFKA_REPLICATION_FACTOR: int = int(os.getenv("KAFKA_REPLICATION_FACTOR", "1"))

    # --- Lakehouse Layer Configuration ---
    LAKEHOUSE_BASE_DIR: str = os.getenv(
        "LAKEHOUSE_BASE_DIR", "/opt/workspace/lakehouse"
    )
    BRONZE_PATH: str = os.getenv(
        "BRONZE_PATH", f"{LAKEHOUSE_BASE_DIR}/bronze"
    )
    SILVER_PATH: str = os.getenv(
        "SILVER_PATH", f"{LAKEHOUSE_BASE_DIR}/silver"
    )
    GOLD_PATH: str = os.getenv(
        "GOLD_PATH", f"{LAKEHOUSE_BASE_DIR}/gold"
    )

    # --- Spark Streaming & Checkpoints ---
    SPARK_MASTER: str = os.getenv(
        "SPARK_MASTER", "spark://spark-master:7077"
    )
    CHECKPOINT_DIR: str = os.getenv(
        "CHECKPOINT_DIR", "/opt/workspace/checkpoints/flight_positions_lakehouse"
    )

    # --- MongoDB (Optional / Fallback) ---
    MONGO_URI: str = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
    MONGO_DATABASE: str = os.getenv("MONGO_DATABASE", "flight_analytics")
    MONGO_COLLECTION: str = os.getenv("MONGO_COLLECTION", "realtime_positions")


settings = Settings()

