"""
OpenSky Kafka Producer Entrypoint.
Delegates to the modern src.ingestion.producer module.
"""

import argparse
from src.config.settings import settings
from src.ingestion.producer import run_pipeline


def main():
    parser = argparse.ArgumentParser(description="OpenSky Kafka Producer CLI")
    parser.add_argument("--loop", action="store_true", help="Run in continuous polling loop")
    parser.add_argument(
        "--poll-interval-seconds",
        type=int,
        default=settings.POLL_INTERVAL_SECONDS,
        help="Polling interval in seconds (default: 60)"
    )
    args = parser.parse_args()
    run_pipeline(loop=args.loop, poll_interval=args.poll_interval_seconds)


if __name__ == "__main__":
    main()
