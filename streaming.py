"""
Spark Structured Streaming Entrypoint.
Delegates to the production src.streaming.flight_stream_job module.
"""

from src.streaming.flight_stream_job import start_streaming_pipeline


def main():
    start_streaming_pipeline()


if __name__ == "__main__":
    main()
