import json
import time
import logging
import requests
import os
import sys
import argparse
from dotenv import load_dotenv
from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

# Configure standard logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("OpenSkyKafkaProducer")

API_URL = "https://opensky-network.org/api/states/all"
KAFKA_TOPIC = "flight-positions"
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"

MAX_RETRIES = 5
BASE_BACKOFF_SECONDS = 30
KAFKA_CONNECT_RETRIES = 12
KAFKA_CONNECT_BACKOFF_SECONDS = 5
KAFKA_TOPIC_PARTITIONS = 1
KAFKA_TOPIC_REPLICATION_FACTOR = 1
DEFAULT_POLL_INTERVAL_SECONDS = 60


def ensure_topic_exists():
    """Creates the Kafka topic before publishing, but never fails the pipeline."""
    admin_client = None
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            client_id="opensky-topic-manager",
            request_timeout_ms=10000,
            api_version_auto_timeout_ms=10000,
        )
        topic = NewTopic(
            name=KAFKA_TOPIC,
            num_partitions=KAFKA_TOPIC_PARTITIONS,
            replication_factor=KAFKA_TOPIC_REPLICATION_FACTOR,
        )
        admin_client.create_topics(new_topics=[topic], validate_only=False)
        logger.info(f"Kafka topic '{KAFKA_TOPIC}' created successfully.")
    except TopicAlreadyExistsError:
        logger.info(f"Kafka topic '{KAFKA_TOPIC}' already exists.")
    except Exception as e:
        logger.warning(f"Could not create topic '{KAFKA_TOPIC}': {e}. Continuing anyway.")
    finally:
        if admin_client:
            admin_client.close()

def get_oauth2_token(client_id, client_secret):
    """Exchanges OAuth2 client credentials for a Bearer Access Token."""
    token_url = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"
    payload = {
        'grant_type': 'client_credentials',
        'client_id': client_id,
        'client_secret': client_secret
    }
    try:
        logger.info("Requesting OAuth2 access token from OpenSky auth server...")
        response = requests.post(token_url, data=payload, timeout=15)
        response.raise_for_status()
        token = response.json().get("access_token")
        logger.info("OAuth2 token retrieved successfully.")
        return token
    except Exception as e:
        logger.error(f"Failed to retrieve OAuth2 token: {e}")
        raise

def fetch_opensky_data(token):
    """Fetches real-time state vectors from OpenSky API using OAuth2 token with exponential backoff."""
    headers = {
        "Authorization": f"Bearer {token}"
    }
    
    for attempt in range(MAX_RETRIES):
        try:
            logger.info(f"Fetching data from OpenSky API (Attempt {attempt + 1})...")
            # Gá»­i kÃ¨m headers chá»©a Bearer Token, bá» tham sá»‘ auth cÅ©
            response = requests.get(API_URL, headers=headers, timeout=15)
            
            # Handle HTTP 429 Too Many Requests using exponential backoff
            if response.status_code == 429:
                retry_after = response.headers.get("Retry-After")
                if retry_after and retry_after.isdigit():
                    sleep_time = int(retry_after)
                else:
                    sleep_time = BASE_BACKOFF_SECONDS * (attempt + 1)
                logger.warning(f"Rate limit exceeded (HTTP 429). Sleeping for {sleep_time} seconds...")
                time.sleep(sleep_time)
                continue
                
            response.raise_for_status()
            payload = response.json()
            states = payload.get("states") or []
            logger.info(
                f"OpenSky API response received successfully. "
                f"message_time={payload.get('time')}, states_count={len(states)}"
            )
            return payload
            
        except requests.exceptions.RequestException as e:
            logger.error(f"HTTP Request failed: {e}")
            sleep_time = BASE_BACKOFF_SECONDS * (attempt + 1)
            logger.info(f"Retrying in {sleep_time} seconds...")
            time.sleep(sleep_time)
            
    raise RuntimeError("Exceeded maximum retries for fetching API data.")

def load_opensky_credentials():
    """Loads OpenSky credentials from environment variables or credentials.json."""
    client_id = os.getenv("OPENSKY_CLIENT_ID")
    client_secret = os.getenv("OPENSKY_CLIENT_SECRET")

    if client_id and client_secret:
        return client_id, client_secret

    credentials_path = os.path.join(os.path.dirname(__file__), "credentials.json")
    if os.path.exists(credentials_path):
        with open(credentials_path, "r", encoding="utf-8") as f:
            payload = json.load(f)
        client_id = payload.get("clientId")
        client_secret = payload.get("clientSecret")
        if client_id and client_secret:
            logger.info("Loaded OpenSky credentials from credentials.json.")
            return client_id, client_secret

    return None, None

def flatten_and_publish(data, producer):
    """Flattens the nested OpenSky arrays into dictionaries and publishes to Kafka."""
    if not data or "states" not in data or data["states"] is None:
        logger.warning("No state vectors found in the API response.")
        return
        
    states = data["states"]
    published_count = 0
    
    for state in states:
        # Map OpenSky array fields to a structured dictionary
        flight_record = {
            "icao24": state[0],
            "callsign": str(state[1]).strip() if state[1] else None,
            "origin_country": state[2],
            "time_position": state[3],
            "last_contact": state[4],
            "longitude": state[5],
            "latitude": state[6],
            "baro_altitude": state[7],
            "on_ground": state[8],
            "velocity": state[9],
            "true_track": state[10],
            "vertical_rate": state[11],
            "sensors": state[12],
            "geo_altitude": state[13],
            "squawk": state[14],
            "spi": state[15],
            "position_source": state[16]
        }
        
        try:
            message_bytes = json.dumps(flight_record).encode("utf-8")
            future = producer.send(KAFKA_TOPIC, value=message_bytes)
            future.get(timeout=30)
            published_count += 1
        except Exception as e:
            logger.error(f"Failed to publish record to Kafka: {e}")
            
    producer.flush()
    logger.info(f"Successfully published {published_count} flight records to Kafka topic '{KAFKA_TOPIC}'.")
    if published_count == 0:
        raise RuntimeError("No flight records were published to Kafka.")

def create_kafka_producer():
    """Connects to Kafka with retries and returns a ready producer."""
    for attempt in range(KAFKA_CONNECT_RETRIES):
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                retries=10,
                request_timeout_ms=30000,
                api_version_auto_timeout_ms=30000,
                reconnect_backoff_ms=1000,
                max_block_ms=60000,
            )
        except Exception as e:
            sleep_time = KAFKA_CONNECT_BACKOFF_SECONDS * (attempt + 1)
            logger.warning(
                f"Kafka broker not available yet (Attempt {attempt + 1}/{KAFKA_CONNECT_RETRIES}): {e}. "
                f"Sleeping for {sleep_time} seconds..."
            )
            time.sleep(sleep_time)

    raise RuntimeError("Could not connect to Kafka after multiple retries.")


def parse_args():
    parser = argparse.ArgumentParser(description="OpenSky Kafka producer")
    parser.add_argument(
        "--loop",
        action="store_true",
        help="Continuously poll OpenSky and publish new snapshots.",
    )
    parser.add_argument(
        "--poll-interval-seconds",
        type=int,
        default=DEFAULT_POLL_INTERVAL_SECONDS,
        help="Polling interval used when --loop is enabled.",
    )
    return parser.parse_args()


def run_once(producer, client_id, client_secret):
    """Fetches and publishes one snapshot."""
    oauth_token = get_oauth2_token(client_id, client_secret)
    raw_data = fetch_opensky_data(oauth_token)
    if not raw_data.get("states"):
        raise RuntimeError("OpenSky API returned no flight states.")
    flatten_and_publish(raw_data, producer)


def run_continuous(producer, client_id, client_secret, poll_interval_seconds):
    """Keeps polling OpenSky so Spark can consume fresh data continuously."""
    logger.info(
        f"Starting continuous polling loop with interval={poll_interval_seconds} seconds."
    )
    while True:
        try:
            run_once(producer, client_id, client_secret)
        except Exception as exc:
            logger.warning(f"Polling cycle skipped: {exc}")
        logger.info(f"Sleeping for {poll_interval_seconds} seconds before next poll.")
        time.sleep(poll_interval_seconds)


def main():
    logger.info("Initializing Kafka Producer application...")
    args = parse_args()

    # Load environment variables from .env file
    load_dotenv()
    client_id, client_secret = load_opensky_credentials()

    if not client_id or not client_secret:
        logger.error(
            "Missing OpenSky credentials. Set OPENSKY_CLIENT_ID and OPENSKY_CLIENT_SECRET "
            "or provide credentials.json with clientId/clientSecret."
        )
        sys.exit(1)

    try:
        ensure_topic_exists()
        producer = create_kafka_producer()
    except Exception as exc:
        logger.error(str(exc))
        sys.exit(1)

    try:
        if args.loop:
            run_continuous(producer, client_id, client_secret, args.poll_interval_seconds)
        else:
            run_once(producer, client_id, client_secret)
    finally:
        producer.close()
        logger.info("Kafka Producer application terminated safely.")

if __name__ == "__main__":
    main()
