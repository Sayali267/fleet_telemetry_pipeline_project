# Fleet Telemetry Streaming Pipeline

An end-to-end real-time data pipeline that ingests simulated vehicle telemetry and IoT sensor data, processes it at scale, and serves live analytics dashboards — built to mirror production fleet data infrastructure.

---

## Architecture

```
Vehicle Sensors / IoT Devices
        │
        ▼
  Apache Kafka (Producer)
  ─ topics: telemetry.raw, sensors.battery, sensors.gps
        │
        ▼
  PySpark Streaming Consumer
  ─ schema validation, transformation, enrichment
        │
        ▼
  AWS S3 Data Lake
  ─ partitioned by vehicle_id / date / hour
        │
        ▼
  Trino Query Engine
  ─ ad-hoc SQL over S3 partitions
        │
        ▼
  Bokeh Dashboard (Jupyter Notebooks)
  ─ real-time speed, battery, GPS heatmaps
        │
  Apache Airflow DAGs
  ─ orchestrate pipeline runs, validation, alerting
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Streaming | Apache Kafka |
| Processing | Apache Spark (PySpark) |
| Orchestration | Apache Airflow |
| Storage | AWS S3 |
| Query Engine | Trino |
| Visualization | Bokeh, Jupyter Notebooks |
| Language | Python 3.10+ |
| Infrastructure | Docker, Docker Compose |

---

## Project Structure

```
fleet-telemetry-pipeline/
├── src/
│   ├── producer.py           # Kafka producer — simulates vehicle telemetry
│   ├── consumer.py           # PySpark streaming consumer
│   ├── transformations.py    # Data cleaning, enrichment logic
│   └── s3_writer.py          # Writes processed data to S3 partitions
├── dags/
│   └── telemetry_pipeline_dag.py   # Airflow DAG — orchestrates full pipeline
├── dashboards/
│   └── fleet_dashboard.ipynb       # Bokeh dashboard in Jupyter
├── data/
│   └── sample/
│       └── telemetry_sample.json   # Sample vehicle telemetry records
├── docker-compose.yml        # Kafka + Zookeeper + Airflow local setup
├── requirements.txt
└── README.md
```

---

## Quickstart

### Prerequisites
- Docker + Docker Compose
- Python 3.10+
- AWS credentials configured (`~/.aws/credentials`) or set as environment variables

### 1. Clone the repo
```bash
git clone https://github.com/sayali-bhongade/fleet-telemetry-pipeline.git
cd fleet-telemetry-pipeline
```

### 2. Start Kafka + Airflow
```bash
docker-compose up -d
```

### 3. Install Python dependencies
```bash
pip install -r requirements.txt
```

### 4. Run the Kafka producer
```bash
python src/producer.py
```

### 5. Run the PySpark consumer
```bash
spark-submit src/consumer.py
```

### 6. Open the dashboard
```bash
jupyter notebook dashboards/fleet_dashboard.ipynb
```

### 7. Trigger the Airflow DAG
Navigate to `http://localhost:8080` → enable `telemetry_pipeline_dag`

---

## Data Schema

Each vehicle publishes telemetry events to Kafka every 5 seconds:

```json
{
  "vehicle_id": "VH-00142",
  "timestamp": "2025-10-14T08:23:11Z",
  "speed_mph": 67.4,
  "battery_pct": 81.2,
  "lat": 37.3861,
  "lon": -122.0839,
  "odometer_miles": 14823,
  "motor_temp_f": 142.6,
  "charging": false,
  "fault_code": null
}
```

**Kafka Topics:**

| Topic | Description | Partitions |
|---|---|---|
| `telemetry.raw` | Raw vehicle events | 6 |
| `sensors.battery` | Battery + charging data | 3 |
| `sensors.gps` | GPS coordinates | 3 |

---

## Pipeline Details

### Kafka Producer (`src/producer.py`)
- Simulates a fleet of 500 vehicles publishing events every 5 seconds
- Randomizes speed, battery %, GPS coordinates, and fault codes
- Serializes events as JSON, published to `telemetry.raw`

### PySpark Consumer (`src/consumer.py`)
- Structured Streaming reads from Kafka topic
- Applies schema validation and null handling
- Computes rolling 5-minute averages per vehicle
- Writes to S3 in Parquet format, partitioned by `vehicle_id/date/hour`

### Airflow DAG (`dags/telemetry_pipeline_dag.py`)
- Runs every hour via cron schedule
- Tasks: validate_schema → transform_data → write_s3 → run_trino_query → alert_on_failure
- Sends Slack alerts on task failure

### Trino Queries
- Query processed Parquet files directly from S3
- Sample: avg speed by hour, fleet battery health, fault code frequency

### Bokeh Dashboard
- Real-time line charts: speed and battery % per vehicle
- GPS heatmap of fleet distribution
- Fault code frequency bar chart
- Auto-refreshes every 30 seconds

---

## Sample Trino Query

```sql
SELECT
    vehicle_id,
    DATE_TRUNC('hour', timestamp) AS hour,
    AVG(speed_mph)                AS avg_speed,
    MIN(battery_pct)              AS min_battery,
    COUNT(fault_code)             AS fault_count
FROM fleet.telemetry_processed
WHERE timestamp >= NOW() - INTERVAL '24' HOUR
GROUP BY 1, 2
ORDER BY 2 DESC, 1;
```

---

## Key Results (Simulated Fleet of 500 Vehicles)

- Kafka ingestion: **~6,000 events/minute** across 500 vehicles
- PySpark processing latency: **< 8 seconds** end-to-end
- S3 storage: Parquet compression reduces raw JSON size by **~68%**
- Airflow pipeline uptime: **99%+** over 30-day simulation
- Dashboard refresh: **30-second** data freshness on Bokeh charts

---

## Future Improvements

- Add anomaly detection on motor temperature spikes using MLlib
- Integrate with Redshift for historical trend queries
- Add Great Expectations for automated data quality checks
- Deploy on AWS ECS with auto-scaling Kafka brokers

---

## Requirements

```
kafka-python==2.0.2
pyspark==3.5.0
apache-airflow==2.8.1
boto3==1.34.0
trino==0.327.0
bokeh==3.3.4
pandas==2.1.4
numpy==1.26.3
jupyter==1.0.0
python-dotenv==1.0.0
```
