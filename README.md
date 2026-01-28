# Real-Time User Activity Pipeline 🚀

## 📖 Project Overview
This project implements a scalable, real-time data pipeline to track and analyze user activity (page views, clicks, sessions). It ingests high-velocity events via **Apache Kafka**, processes them using **Apache Spark Structured Streaming**, and sinks aggregated metrics to **PostgreSQL** for real-time dashboards.

It features **stateful processing** for session tracking, **watermarking** for handling late data, and **idempotent writes** to ensure data consistency.

## 🏗 Architecture Overview

The pipeline follows a standard streaming ETL architecture:

```mermaid
graph LR
    A[User/Producer] -->|JSON Events| B(Kafka: user_activity)
    B --> C{Spark Streaming}
    C -->|Raw Events| D[Data Lake / Parquet]
    C -->|Aggregation| E[PostgreSQL]
    C -->|Enriched Data| F(Kafka: enriched_activity)
```

1.  **Ingestion:** A Python producer simulates user behavior and pushes JSON events to Kafka.
2.  **Processing:** Spark Streaming reads from Kafka, applies schema, handles watermarks (2 mins), and performs windowed aggregations.
3.  **Storage (Sinks):**
    * **PostgreSQL:** Stores live metrics (Page Views, Active Users, Session Durations).
    * **Data Lake:** Archives raw events in Parquet format partitioned by date.
    * **Kafka:** Publishes enriched events back to a new topic for downstream systems.

---

## 🛠 Technologies
* **Orchestration:** Docker Compose
* **Streaming Platform:** Apache Kafka (Confluent)
* **Processing Engine:** Apache Spark 3.5 (Structured Streaming)
* **Database:** PostgreSQL 14
* **Language:** Python 3 (PySpark)

---

## ⚡ Setup & Execution

### 1. Prerequisites
* Docker & Docker Compose
* Python 3.x (for the data generator)

### 2. Configure Environment
Create the environment file from the example.
```bash
cp .env.example .env
```

### 3. Start Services
Launch the entire stack with one command:
```bash
docker-compose up -d --build
```
*Note: Wait approx. 30-60 seconds for Spark and Kafka to initialize fully.*

### 4. Generate Traffic
Install dependencies and start the producer:
```bash
pip install kafka-python
python producer.py
```

---

## 🧪 Verification & Testing

### Database Metrics
Connect to the database to view real-time aggregations.
```bash
docker exec -it db psql -U pipeline_user -d stream_data
```

**Query 1: Page View Counts (1-min Tumbling Window)**
```sql
SELECT * FROM page_view_counts ORDER BY window_start DESC LIMIT 5;
```

**Query 2: Active Users (5-min Sliding Window)**
```sql
SELECT * FROM active_users ORDER BY window_start DESC LIMIT 5;
```

**Query 3: User Session Durations (Stateful)**
```sql
SELECT * FROM user_sessions ORDER BY session_start_time DESC LIMIT 5;
```

### Data Lake
Verify Parquet files are created locally:
```bash
# Windows
dir /s data\lake

# Linux/Mac
ls -R data/lake
```

---

## 🧠 Design Decisions

* **Watermarking:** A 2-minute watermark is applied to `event_time`. Events arriving later than this threshold are dropped to maintain state store size and accuracy.
* **Idempotency:** Database writes use `INSERT ON CONFLICT` (Upsert) logic. This ensures that if Spark re-processes a batch due to failure, we do not double-count metrics.
* **Checkpointing:** All streams use local checkpoint directories to ensure fault tolerance. If the container restarts, processing resumes exactly where it left off.