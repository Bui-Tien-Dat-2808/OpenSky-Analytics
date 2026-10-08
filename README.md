# OpenSky Analytics — Modern Streaming Lakehouse Platform

[![CI Pipeline](https://github.com/Bui-Tien-Dat-2808/OpenSky-Analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/Bui-Tien-Dat-2808/OpenSky-Analytics/actions)
![Python 3.11](https://img.shields.io/badge/Python-3.11-3776AB?style=flat-square&logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-3.x-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-3.5-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-2.8-017CEE?style=flat-square&logo=apacheairflow&logoColor=white)
![Lakehouse Parquet](https://img.shields.io/badge/Lakehouse-Parquet_Partitioned-C72C48?style=flat-square&logo=apacheparquet&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-Realtime_Serving-47A248?style=flat-square&logo=mongodb&logoColor=white)
![Trino](https://img.shields.io/badge/Trino-Distributed_SQL-DD00A1?style=flat-square&logo=trino&logoColor=white)
![Pydantic](https://img.shields.io/badge/Pydantic-Data_Contract-E92063?style=flat-square&logo=pydantic&logoColor=white)
![Pytest](https://img.shields.io/badge/Pytest-Automated_Testing-0A9EDC?style=flat-square&logo=pytest&logoColor=white)

---

## 1. Executive Summary

**OpenSky Analytics** is an enterprise-grade **Modern Streaming Lakehouse & Data Platform** designed to ingest, validate, process, and analyze global commercial flight telemetry in near real-time from the OpenSky Network API.

Engineered following the **Medallion Architecture (Bronze → Silver → Gold)** and cloud-native modern data stack standards, the platform features:
- **Asynchronous Ingestion & Data Contracts**: Schema-enforced poller validating ~6,600+ aircraft states per batch with Pydantic and publishing to partitioned Apache Kafka topics in under 1.2 seconds.
- **Spark Structured Streaming (Dual-Sink)**: Event-time stream processing with 10-minute watermarking writing concurrently to an **Optimized Parquet Lakehouse** (historical analytical storage) and **MongoDB** (low-latency operational serving).
- **Automated Data Quality Gate**: Automated validation framework scoring completeness, coordinate validity, uniqueness, and ingestion freshness SLA with deterministic Airflow failure gates.
- **Production Airflow Orchestration**: Batch orchestration coordinating Silver deduplication, kinematic feature engineering, and Gold analytical data marts.
- **Distributed SQL Engine & BI**: Trino distributed query engine enabling federated SQL aggregations across hundreds of thousands of records in seconds, powering live Power BI tracking dashboards.

---

## 2. Platform Architecture

```mermaid
flowchart TD
    subgraph Ingestion ["1. INGESTION & DATA CONTRACT"]
        API["OpenSky Network REST API"] -->|OAuth2 / Bearer Token| Client["Async OpenSky Client"]
        Client -->|Pydantic Schema Validation| Contract{"Data Contract Gate"}
        Contract -->|Valid Records| Producer["Async Kafka Producer"]
        Contract -.->|Corrupted Records / Null Coords| DeadLetter["Telemetry Audit Log"]
        Producer -->|Key: icao24 | Kafka[("Kafka Topic: flight-positions (3 Partitions)")]
    end

    subgraph Streaming ["2. STREAMING ENGINE (Apache Spark 3.5)"]
        Kafka -->|Spark Structured Streaming| SparkStream["Spark Stream Processor"]
        SparkStream -->|withWatermark '10 mins'| Watermark["Event-Time Watermark Engine"]
        Watermark -->|Bronze Sink: Append| ParquetLakehouse[("Lakehouse Bronze: Parquet (by origin_country)")]
        Watermark -->|Operational Sink: Append| MongoServing[("MongoDB: flight_analytics.realtime_positions")]
        Watermark -->|5-Min Sliding Window| RealtimeDensity["Air Traffic Density Aggregations"]
    end

    subgraph BatchOrchestration ["3. BATCH LAKEHOUSE & DATA QUALITY (Apache Airflow 2.8)"]
        ParquetLakehouse -->|Airflow Batch Trigger| SilverJob["Silver ETL: Deduplication & Feature Engineering"]
        SilverJob --> Silver[("Lakehouse Silver Layer")]
        Silver --> DQGate{"Data Quality Gate"}
        DQGate -->|"Pass Score >= 80%"| GoldJob["Gold ETL: Traffic & Fleet Marts"]
        DQGate -.->|"Fail Score < 80%"| FailAlert["Airflow Fail Exception / Alerting"]
        GoldJob --> Gold[("Lakehouse Gold: Data Marts")]
    end

    subgraph Serving ["4. SERVING & ANALYTICS LAYER"]
        MongoServing --> PowerBI["Power BI Live Dashboard"]
        MongoServing --> Trino["Trino Distributed SQL Engine"]
        Gold --> Trino
        Trino --> AdHocBI["Ad-hoc SQL Analytics / Superset"]
    end
```

---

## 3. Engineering Highlights (Technical Defense)

### 3.1. High-Throughput Ingestion with Partition Keying
- **The Problem**: Naive Kafka producers without message keys cause random partition distribution, scrambling the chronological order of individual aircraft telemetry and triggering expensive cluster-wide shuffles downstream.
- **The Solution**: 
  - Records are partitioned explicitly using `key=record.icao24`. This guarantees all state updates for any given aircraft arrive at the exact same partition in strict chronological order.
  - Implemented asynchronous publishing with delivery callbacks, buffer batching (`linger_ms=50`, `batch_size=32KB`), and `gzip` compression, publishing **~6,600 messages per batch in ~1.2 seconds**.

### 3.2. Strict Data Contract Enforcement via Pydantic
- Telemetry data is validated at ingestion boundaries against strict domain rules in [`src/ingestion/models.py`](file:///d:/Data%20Engineer/Project/OpenSky%20Analytics/src/ingestion/models.py):
  - **WGS-84 Coordinate bounds**: $\text{latitude} \in [-90.0, 90.0]$, $\text{longitude} \in [-180.0, 180.0]$.
  - **Kinematic boundaries**: $\text{velocity} \ge 0$, $\text{baro\_altitude} \le 85,000\text{ ft}$.
  - **Sanitization**: Automatic callsign trimming and whitespace normalization.

### 3.3. Dual-Sink Stream Architecture & Watermarking
- Instead of treating MongoDB as an all-in-one storage, the streaming engine implements a **Dual-Sink pattern**:
  1. **Analytical Lakehouse Sink**: Writes raw immutable events to partitioned Parquet files (`lakehouse/bronze/origin_country=...`) for high-throughput columnar analytics.
  2. **Operational Serving Sink**: Streams cleaned documents to MongoDB for low-latency point lookups and Power BI dashboard refresh.
- State-bounded streaming using `withWatermark("event_time", "10 minutes")` bounds the internal Spark `StateStore`, preventing OOM memory leaks caused by late-arriving telemetry packets.

### 3.4. Production Airflow Orchestration & Data Quality Gate
- **Anti-Pattern Resolved**: Replaced long-running streaming loops inside Airflow tasks with standard scheduled batch orchestration.
- Airflow coordinates the discrete transition from Bronze to Silver and Gold:
  - **Silver Cleaning**: Deduplication by `(icao24, time_position)` and kinematic feature enrichment (`flight_status`: `CRUISING`, `CLIMBING`, `DESCENDING`).
  - **Data Quality Gate**: Evaluates Completeness, Coordinate Validity, Uniqueness, and Freshness. Fails deterministically with `AirflowFailException` if quality score falls below 80%.
  - **Gold Data Marts**: Pre-aggregates Hourly Air Traffic Density and Airline Fleet Activity.

### 3.5. Trino Distributed Query Federation
- Deployed **Trino** as a unified distributed SQL query engine. Analysts can run ANSI SQL queries against MongoDB and Lakehouse Parquet with distributed execution plans, achieving sub-4s aggregations across 350,000+ flight records.

---

## 4. Medallion Data Modeling

```text
┌────────────────────────────────────────────────────────────────────────┐
│ BRONZE LAYER (./lakehouse/bronze/origin_country=...)                   │
│ Raw, append-only flight events partitioned by origin_country           │
│ Fields: icao24, callsign, coords, altitude, velocity, timestamps       │
└──────────────────────────────────┬─────────────────────────────────────┘
                                   │
                                   ▼
┌────────────────────────────────────────────────────────────────────────┐
│ SILVER LAYER (./lakehouse/silver/)                                     │
│ Deduplicated by (icao24, time_position)                                │
│ Enriched with flight_status (CRUISING/CLIMBING/DESCENDING),            │
│ airline_prefix, speed_kmh, altitude_feet, emergency_flag               │
└──────────────────────────────────┬─────────────────────────────────────┘
                                   │
                                   ▼
┌────────────────────────────────────────────────────────────────────────┐
│ GOLD LAYER (./lakehouse/gold/)                                         │
│ • marts_air_traffic_density: Hourly traffic volume, avg speed/altitude │
│ • marts_airline_fleet_activity: Active fleet breakdown by phase        │
│ • marts_anomalous_flights: Emergency squawks (7700, 7600) & dives      │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 5. Automated Data Quality Gate

The pipeline implements an automated data validation gate ([`src/quality/quality_checker.py`](file:///d:/Data%20Engineer/Project/OpenSky%20Analytics/src/quality/quality_checker.py)) evaluating four core quality dimensions:

| Dimension | Rule | Threshold | Production SLA |
| :--- | :--- | :--- | :--- |
| **Completeness** | Null coordinates rate | $\le 5\%$ | 0.8% detected & filtered |
| **Completeness** | Missing callsign rate | $\le 35\%$ | Handled with `UNKNOWN` fallback |
| **Validity** | Invalid WGS-84 coordinates | 0 records | Zero tolerance |
| **Validity** | Negative or abnormal velocity | 0 records | Filtered by contract |
| **Uniqueness** | Duplicate `(icao24, timestamp)` | $\le 2\%$ | Deduplicated in Silver layer |
| **Freshness** | Max ingestion latency lag | $\le 600\text{ s}$ | Sub-minute real-time SLA |

---

## 6. Live Benchmark & Production Metrics

Measured on live execution runs:

| Metric | Measured Value | Standard Reference |
| :--- | :--- | :--- |
| **Ingestion Throughput** | **~6,600 events / batch** | ~400,000 events / hour |
| **Kafka Publishing Latency** | **1.21 seconds** (async batch) | < 3 seconds SLA |
| **Ingestion Failure Rate** | **0.00%** (zero data loss) | < 0.1% target |
| **Active MongoDB Records** | **360,000+ documents** | Scalable document store |
| **Trino Query Speed** | **~4.0 seconds** across 360K rows | High-concurrency SQL |
| **Data Quality Gate Score** | **100.0% Pass** | $\ge 80.0\%$ threshold |
| **Automated Test Coverage** | **11/11 tests passed** (0.35s) | CI/CD Gate |
| **Total Memory Footprint** | **~3.5 GB RAM** (10 containers) | Resource-efficient stack |

---

## 7. Project Structure

```text
OpenSky Analytics/
├── .github/
│   └── workflows/
│       └── ci.yml                     # GitHub Actions CI (Linting & Pytest)
├── dags/
│   ├── flight_analytics_batch_dag.py  # Production Lakehouse Batch & Quality Gate DAG
│   └── flight_stream_monitor_dag.py   # Kafka & stream health monitor DAG
├── docker/
│   ├── docker-compose.yml             # 10-Service Stack (Kafka, Spark, Trino, Airflow, Mongo, Postgres)
│   ├── Dockerfile                     # Custom Airflow container with pinned dependencies
│   └── trino_catalog_mongo.properties # Trino MongoDB connector configuration
├── lakehouse/
│   ├── bronze/                        # Parquet partitions by origin_country
│   ├── silver/                        # Cleaned & feature-engineered datasets
│   └── gold/                          # Aggregated analytical marts
├── src/
│   ├── config/
│   │   └── settings.py                # Centralized environment configuration
│   ├── ingestion/
│   │   ├── models.py                  # Pydantic Schema Data Contract & validations
│   │   └── producer.py                # Async Kafka Producer with batching & callbacks
│   ├── streaming/
│   │   └── flight_stream_job.py       # Spark Structured Streaming Dual-Sink with Watermarking
│   ├── processing/
│   │   ├── silver_cleaner.py          # Silver layer deduplication & feature enrichment
│   │   └── gold_aggregator.py         # Gold layer analytical marts generator
│   └── quality/
│       └── quality_checker.py         # Automated Data Quality Gate evaluator
├── tests/
│   ├── test_models.py                 # Tests for Pydantic schema validation
│   ├── test_quality.py                # Tests for Data Quality gates
│   └── test_transformations.py        # Tests for Silver/Gold transformations
├── airflow_dag.py                     # Root DAG discovery entrypoint
├── producer.py                        # Ingestion CLI entrypoint
├── streaming.py                       # Spark Streaming CLI entrypoint
├── requirements.txt                   # Production Python dependencies
└── README.md                          # Documentation & Architecture Guide
```

---

## 8. Quickstart & Deployment Guide

### 8.1. Prerequisites
- [Docker Desktop](https://www.docker.com/) (with Docker Compose v2)
- Python 3.11+
- Power BI Desktop (optional, for dashboard visualization)

### 8.2. Environment Setup
Create a `.env` file from the template:
```bash
cp .env.example .env
```
*(Optional)* Add OpenSky Network credentials. The pipeline functions automatically with anonymous access if credentials are not provided:
```env
OPENSKY_CLIENT_ID=your_client_id
OPENSKY_CLIENT_SECRET=your_client_secret
```

### 8.3. Run Automated Tests
Verify all data models, quality checks, and transformation logic:
```bash
python -m pytest tests/ -v
```

### 8.4. Start the Full Stack
Launch all 10 containerized services:
```bash
docker compose -f docker/docker-compose.yml up -d
```

| Service | Access URL | Credentials |
| :--- | :--- | :--- |
| **Airflow Web UI** | `http://localhost:8082` | `admin` / `admin` |
| **Spark Master UI** | `http://localhost:8081` | Open access |
| **Trino Query Engine** | `http://localhost:8080` | User: `trino` |
| **MongoDB Serving** | `mongodb://localhost:27018` | Open access |
| **Kafka Broker** | `localhost:9092` | Internal PLAINTEXT |

### 8.5. Launching the Streaming Engine
Inside the `spark-master` container, launch the production streaming job:
```bash
docker exec -d docker-spark-master-1 /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.driver.extraJavaOptions="-Divy.default.ivy.user.dir=/home/spark/.ivy2" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 \
  /opt/workspace/streaming.py
```

### 8.6. Querying via Trino Distributed SQL
Run interactive ANSI SQL queries against live flight data:
```bash
docker exec -it docker-trino-1 trino --execute "
  SELECT origin_country, count(*) as total_aircraft, round(avg(velocity), 1) as avg_speed_mps
  FROM mongodb.flight_analytics.realtime_positions
  GROUP BY origin_country
  ORDER BY total_aircraft DESC
  LIMIT 5;
"
```

---

## 9. Power BI Dashboard Integration

The platform provides a live connection for Power BI Desktop:
1. **Data Source**: Connect to **MongoDB** via `mongodb://localhost:27018` or via **Trino ODBC** on port `8080`.
2. **Collection**: Select `flight_analytics.realtime_positions`.
3. **Real-time Metrics**:
   - **Air Traffic Map**: Geo-plotted aircraft positions using `latitude` and `longitude`.
   - **Fleet Kinematics**: Gauges and distributions for `baro_altitude`, `velocity`, and `vertical_rate`.
   - **Streaming Latency**: Measure real-time processing lag via `DATEDIFF(event_time, processing_timestamp, SECOND)`.
   - **Traffic Breakdown**: Donut chart and bar charts by `origin_country` and flight phase (`on_ground`).

---

## 10. Author & License

- **Author**: Bui Tien Dat ([GitHub Profile](https://github.com/Bui-Tien-Dat-2808))
- **Email**: buid1066@gmail.com
- **License**: MIT
