"""
Main Airflow DAG Entrypoint for OpenSky Platform.
Exposes the production lakehouse batch DAG and monitoring DAG.
"""

from dags.flight_analytics_batch_dag import dag as flight_analytics_batch_pipeline
from dags.flight_stream_monitor_dag import dag as flight_stream_monitor_pipeline

__all__ = ["flight_analytics_batch_pipeline", "flight_stream_monitor_pipeline"]
