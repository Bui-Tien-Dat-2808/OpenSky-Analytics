from datetime import timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

default_args = {
    "owner": "data_engineer",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="flight_analytics_pipeline",
    default_args=default_args,
    description="Starts Spark streaming to consume OpenSky Kafka data and write it to MongoDB",
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["opensky", "spark", "mongodb"],
) as dag:
    start_streaming_job = BashOperator(
        task_id="start_streaming_job",
        bash_command=(
            "spark-submit --master spark://spark-master:7077 "
            "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 "
            "/opt/workspace/streaming.py"
        ),
    )
