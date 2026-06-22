# OpenSky Analytics

An end-to-end aircraft data pipeline that collects near real-time data from OpenSky, publishes it to Kafka, processes it with Spark Streaming, and stores it in MongoDB for dashboarding in Power BI.

## Goals

- Collect aircraft snapshots from the OpenSky API
- Publish data continuously to Kafka
- Read Kafka events with Spark Streaming and write them to MongoDB
- Use the processed data for reporting and dashboards


## Tech Stack

![Python](https://img.shields.io/badge/Python-3.11-blue?style=for-the-badge&logo=python)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-2.8.1-017CEE?style=for-the-badge&logo=Apache%20Airflow)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-3.x-231F20?style=for-the-badge&logo=apachekafka)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-3.x-E25A1C?style=for-the-badge&logo=apachespark)
![MongoDB](https://img.shields.io/badge/MongoDB-8.x-47A248?style=for-the-badge&logo=mongodb)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker)
![Trino](https://img.shields.io/badge/Trino-SQL-3C3C3C?style=for-the-badge&logo=trino)
![Power BI](https://img.shields.io/badge/Power_BI-Dashboard-F2C811?style=for-the-badge&logo=powerbi)


## Architecture

![Architecture](./assets/architecture.png)


## Project Structure

```text
├── docker
│   ├── Dockerfile
│   ├── Dockerfile.spark
│   ├── docker-compose.yml
│   └── trino_catalog_mongo.properties
├── .env.example
├── .gitignore
├── airflow_dag.py
├── producer.py
├── requirements.txt
└── streaming.py
```

## Key Components

- `docker/Dockerfile`: image for Airflow and the Python runtime
- `docker/Dockerfile.spark`: image for Spark
- `docker/docker-compose.yml`: full stack orchestration
- `airflow_dag.py`: DAG that launches the Spark streaming job
- `producer.py`: continuously polls OpenSky and publishes to Kafka
- `streaming.py`: Spark Structured Streaming job that reads from Kafka and writes to MongoDB
- `requirements.txt`: Python dependencies
- `.env.example`: environment variable template


## Prerequisites

- Docker Desktop
- Docker Compose
- Python 3.11 if you want to run parts locally outside Docker

## Configuration

Create a `.env` file from `.env.example` and fill in the OpenSky credentials:

```env
OPENSKY_CLIENT_ID=your_client_id
OPENSKY_CLIENT_SECRET=your_client_secret
```

> `producer.py` will first read from `.env`; if those variables are missing, it falls back to `credentials.json`.

## Running the Project

### 1. Start the full stack

From the `docker/` directory:

```bash
docker compose up -d
```

Or from the project root:

```bash
docker compose -f docker/docker-compose.yml up -d
```

### 2. Start Airflow

Open the Airflow webserver using the port configured in Docker Compose.

### 3. Run the background producer

The `kafka-producer` service continuously polls OpenSky and pushes snapshots into Kafka.

### 4. Trigger the DAG

In Airflow, trigger the `flight_analytics_pipeline` DAG to launch the Spark streaming job.

## Data Validation

### Kafka

Check the `flight-positions` topic:

```bash
docker exec -it <kafka_container_name> kafka-console-consumer --bootstrap-server kafka:9092 --topic flight-positions --from-beginning --max-messages 5
```

### MongoDB

```bash
docker exec -it <mongodb_container_name> mongosh
```

In `mongosh`:

```javascript
use flight_analytics
show collections
db.realtime_positions.countDocuments()
db.realtime_positions.find().limit(5).pretty()
```

### MongoDB Compass

- Host: `localhost`
- Port: `27018`
- Connection string: `mongodb://localhost:27018`

## Services in Docker

- Zookeeper
- Kafka
- MongoDB
- Trino
- Spark Master
- Spark Worker
- PostgreSQL for Airflow
- Airflow Webserver
- Airflow Scheduler
- Kafka Producer

## Dashboard

![Dashboard](./assets/dashboard.png)


## Notes

- `producer.py` runs in continuous polling mode so Spark can consume fresh data as soon as OpenSky provides a new snapshot.
- `streaming.py` is the Spark Streaming job that reads from Kafka and writes to MongoDB.
- `flight_analytics_pipeline` currently starts the Spark streaming job through Airflow.
- Runtime data such as checkpoints and logs should not be committed to Git.

## Future Improvements

- Add data quality checks before writing records to Kafka and MongoDB
- Introduce schema validation for incoming OpenSky payloads
- Add monitoring and alerting for Kafka, Spark, and MongoDB
- Store historical aggregates in a separate analytics collection for faster reporting
- Add retry and dead-letter handling for failed Kafka messages
- Optimize Spark processing with windowed aggregations for live flight trends
- Add automated deployment scripts for a one-command environment setup
