"""
High-Throughput Asynchronous Kafka Producer for OpenSky Network.
Features:
- Partition keying by icao24 (preserves aircraft event ordering)
- Non-blocking asynchronous sends with on_success / on_error callbacks
- Batching (linger_ms, batch_size) & gzip compression
- Pydantic schema validation at ingestion point
- Robust exponential backoff for OpenSky Rate Limiting (HTTP 429)
"""

import json
import logging
import os
import signal
import sys
import time
import argparse
from typing import Optional, Tuple, Dict, Any

import requests
from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

from src.config.settings import settings
from src.ingestion.models import FlightRecord, IngestionBatchSummary

# Logging configuration
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - [%(name)s] - %(levelname)s - %(message)s"
)
logger = logging.getLogger("AsyncOpenSkyProducer")


class OpenSkyClient:
    """Manages authentication and data extraction from OpenSky Network."""

    def __init__(self, client_id: Optional[str] = None, client_secret: Optional[str] = None):
        self.client_id = client_id or settings.OPENSKY_CLIENT_ID
        self.client_secret = client_secret or settings.OPENSKY_CLIENT_SECRET
        self.token: Optional[str] = None
        self.token_expiry: float = 0

    def get_token(self) -> Optional[str]:
        """Fetches or refreshes OAuth2 token if credentials are provided."""
        if not self.client_id or not self.client_secret:
            logger.warning("No OpenSky credentials configured. Falling back to anonymous access.")
            return None

        # Return cached token if still valid
        if self.token and time.time() < self.token_expiry - 60:
            return self.token

        payload = {
            "grant_type": "client_credentials",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
        }
        try:
            logger.info("Requesting OAuth2 access token from OpenSky auth server...")
            resp = requests.post(settings.OPENSKY_AUTH_URL, data=payload, timeout=15)
            resp.raise_for_status()
            data = resp.json()
            self.token = data.get("access_token")
            expires_in = data.get("expires_in", 1800)
            self.token_expiry = time.time() + expires_in
            logger.info("OAuth2 token retrieved successfully.")
            return self.token
        except Exception as e:
            logger.error(f"Failed to authenticate with OpenSky: {e}")
            raise

    def fetch_states(self) -> Dict[str, Any]:
        """Fetches all live state vectors with exponential backoff on HTTP 429."""
        headers = {}
        token = self.get_token()
        if token:
            headers["Authorization"] = f"Bearer {token}"

        for attempt in range(settings.MAX_RETRIES):
            try:
                logger.info(f"Fetching OpenSky state vectors (Attempt {attempt + 1}/{settings.MAX_RETRIES})...")
                resp = requests.get(settings.OPENSKY_API_URL, headers=headers, timeout=20)

                if resp.status_code == 429:
                    retry_after = resp.headers.get("Retry-After")
                    sleep_time = int(retry_after) if retry_after and retry_after.isdigit() else settings.BASE_BACKOFF_SECONDS * (attempt + 1)
                    logger.warning(f"Rate limited (HTTP 429). Sleeping for {sleep_time} seconds...")
                    time.sleep(sleep_time)
                    continue

                resp.raise_for_status()
                return resp.json()
            except requests.exceptions.RequestException as e:
                logger.error(f"Request error: {e}")
                sleep_time = settings.BASE_BACKOFF_SECONDS * (attempt + 1)
                time.sleep(sleep_time)

        raise RuntimeError("Exceeded maximum retries fetching OpenSky data.")


class HighThroughputProducer:
    """Enterprise Kafka Producer with async delivery callbacks and partition keying."""

    def __init__(self):
        self.successful_sends = 0
        self.failed_sends = 0
        self.producer = self._create_producer()

    def _create_producer(self) -> KafkaProducer:
        logger.info(f"Connecting to Kafka cluster at {settings.KAFKA_BOOTSTRAP_SERVERS}...")
        return KafkaProducer(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            acks=1,
            linger_ms=50,                  # Batch events up to 50ms for high throughput
            batch_size=32768,              # 32KB buffer batch size
            compression_type="gzip",       # Gzip compression for network bandwidth savings
            retries=5,
            max_in_flight_requests_per_connection=5,
            key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

    def _on_success(self, record_metadata):
        self.successful_sends += 1

    def _on_error(self, exc):
        self.failed_sends += 1
        logger.error(f"Kafka async send failed: {exc}")

    def publish_snapshot(self, states_data: Dict[str, Any]) -> IngestionBatchSummary:
        raw_states = states_data.get("states") or []
        snapshot_time = states_data.get("time") or int(time.time())

        valid_count = 0
        invalid_count = 0
        dropped_no_coords = 0
        self.successful_sends = 0
        self.failed_sends = 0

        logger.info(f"Processing snapshot at {snapshot_time} containing {len(raw_states)} raw states...")

        for state in raw_states:
            try:
                # 1. Schema & Data Contract Validation via Pydantic
                record = FlightRecord.from_api_state(state)
                valid_count += 1

                # Discard aircraft without valid coordinates at the boundary
                if record.latitude is None or record.longitude is None:
                    dropped_no_coords += 1
                    continue

                # 2. Key by icao24 to guarantee in-order delivery per aircraft
                key = record.icao24
                value = record.model_dump()

                # 3. Asynchronous non-blocking send with callbacks
                self.producer.send(
                    settings.KAFKA_TOPIC,
                    key=key,
                    value=value
                ).add_callback(self._on_success).add_errback(self._on_error)

            except Exception as e:
                invalid_count += 1
                logger.debug(f"Invalid record dropped: {e}")

        # Flush batched messages to broker
        self.producer.flush(timeout=30)

        summary = IngestionBatchSummary(
            snapshot_timestamp=snapshot_time,
            raw_states_count=len(raw_states),
            valid_records_count=valid_count,
            invalid_records_count=invalid_count,
            published_count=self.successful_sends,
            dropped_no_coords_count=dropped_no_coords,
        )

        logger.info(
            f"Batch Published: {summary.published_count} messages sent successfully "
            f"(Valid: {valid_count}, No-coords: {dropped_no_coords}, Corrupt: {invalid_count}, Failed: {self.failed_sends})"
        )
        return summary

    def close(self):
        logger.info("Closing Kafka producer...")
        self.producer.close()


def ensure_kafka_topic():
    """Idempotently ensures Kafka topic is partitioned appropriately."""
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            request_timeout_ms=10000,
        )
        topic = NewTopic(
            name=settings.KAFKA_TOPIC,
            num_partitions=settings.KAFKA_PARTITIONS,
            replication_factor=settings.KAFKA_REPLICATION_FACTOR,
        )
        admin.create_topics([topic])
        logger.info(f"Created topic '{settings.KAFKA_TOPIC}' with {settings.KAFKA_PARTITIONS} partitions.")
        admin.close()
    except TopicAlreadyExistsError:
        logger.info(f"Topic '{settings.KAFKA_TOPIC}' already exists.")
    except Exception as e:
        logger.warning(f"Topic creation check: {e}")


def run_pipeline(loop: bool = False, poll_interval: int = 60):
    """Main execution orchestrator."""
    ensure_kafka_topic()
    client = OpenSkyClient()
    producer = HighThroughputProducer()

    stop_requested = False

    def handle_signal(sig, frame):
        nonlocal stop_requested
        logger.info("Received termination signal. Shutting down gracefully...")
        stop_requested = True

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    try:
        while not stop_requested:
            try:
                states_data = client.fetch_states()
                producer.publish_snapshot(states_data)
            except Exception as e:
                logger.error(f"Error in extraction cycle: {e}")

            if not loop:
                break

            logger.info(f"Sleeping for {poll_interval}s until next poll cycle...")
            for _ in range(poll_interval):
                if stop_requested:
                    break
                time.sleep(1)
    finally:
        producer.close()
        logger.info("Pipeline terminated safely.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="OpenSky High-Throughput Kafka Producer")
    parser.add_argument("--loop", action="store_true", help="Run in continuous polling loop")
    parser.add_argument(
        "--poll-interval-seconds",
        type=int,
        default=settings.POLL_INTERVAL_SECONDS,
        help="Polling interval in seconds (default: 60)"
    )
    args = parser.parse_args()
    run_pipeline(loop=args.loop, poll_interval=args.poll_interval_seconds)

