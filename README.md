# Real-Time E-Commerce Data Pipeline

End-to-end data platform processing e-commerce transactions through streaming and batch layers, with full observability.

```
Data Sources → Kafka → Stream Processing → GCS Data Lake → dbt → BigQuery → Grafana BI
```

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          STREAMING LAYER                                    │
│                                                                             │
│  EcommerceProducer ──► Kafka Topics ──► StreamProcessor ──► Redis Cache    │
│  (orders/payments/      (orders,         (real-time agg,     (orders/min,  │
│   user events)          payments,         EOS semantics,      revenue/hr,  │
│                         user-events)      fraud alerts)       sessions)    │
└─────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                           BATCH LAYER  (Airflow)                            │
│                                                                             │
│  KafkaToGCSExporter → GCS (Parquet) → BigQuery Raw → Great Expectations    │
│       (02:00 UTC daily, incremental, partitioned by date)                  │
└─────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                       TRANSFORMATION LAYER  (dbt)                           │
│                                                                             │
│  raw.orders ──► stg_orders ──► int_order_items ──► fct_daily_revenue       │
│  raw.payments ► stg_payments ──────────────────►   dim_customers_scd2     │
└─────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                       OBSERVABILITY                                          │
│  Prometheus ◄── metrics ── Producer / Processor / Airflow                   │
│  Grafana    ──► dashboards (orders/min, revenue, lag, failures)             │
│  Alertmanager ► Slack (pipeline failures, data quality, anomalies)          │
└─────────────────────────────────────────────────────────────────────────────┘
```


## Quick Start

### Prerequisites
- Docker Desktop (≥ 4.x) with Docker Compose v2
- Python 3.11+
- GCP account with BigQuery + GCS enabled (or swap for Snowflake/AWS S3)

### 1 — Clone & bootstrap

```bash
git https://github.com/Tae5567/Ecommerce-Events-Processing-Pipeline
cd Ecommerce-Events-Processing-Pipeline
bash scripts/bootstrap.sh
```

This will:
- Spin up Kafka, Zookeeper, Schema Registry, Postgres, Redis
- Initialise Airflow (DB migrate + admin user)
- Start Prometheus + Grafana
- Create all Kafka topics
- Install Python + dbt dependencies

### 2 — Configure credentials

```bash
cp .env.example .env
# Edit .env with your GCP_PROJECT, etc.
# Place GCP service account key at keys/gcp-key.json
```

### 3 — Start the streaming layer

```bash
# Terminal 1 — Producer (simulates 10 events/sec)
source .venv/bin/activate
python kafka/producers/ecommerce_producer.py

# Terminal 2 — Stream processor
python kafka/consumers/stream_processor.py
```

### 4 — Enable the Airflow DAG

Open http://localhost:8082 (admin/admin) → toggle `ecommerce_daily_etl` ON.

### 5 — Run dbt

```bash
cd dbt
dbt deps          # install packages
dbt run           # execute models
dbt test          # run all tests
dbt docs serve    # browse lineage at http://localhost:8080
```

### 6 — Open dashboards

| Service         | URL                        | Credentials  |
|-----------------|----------------------------|--------------|
| Kafka UI        | http://localhost:8080       | —            |
| Airflow         | http://localhost:8082       | admin/admin  |
| Grafana         | http://localhost:3000       | admin/admin  |
| Prometheus      | http://localhost:9090       | —            |
| Schema Registry | http://localhost:8081       | —            |

Import `monitoring/grafana/dashboards/pipeline_overview.json` into Grafana.

---

## Key Design Decisions

### Exactly-Once Semantics
The stream processor uses Kafka transactions + `send_offsets_to_transaction()` to guarantee no duplicate processing. Consumer `isolation.level=read_committed` ensures it only reads committed messages.

### Incremental dbt Models
All staging and intermediate models use `incremental` materialisation with `merge` strategy, scanning only the last 3 days on each run to keep BigQuery costs low.

### SCD Type 2 (dim_customers_scd2)
Customer attributes (tier, country, payment preference) are tracked historically using valid_from/valid_to timestamps and an `is_current` flag. New versions are inserted on each detected change; old rows are not deleted.

### Star Schema
```
fct_daily_revenue ──► dim_customers_scd2
                  ──► dim_products (extend as needed)
                  ──► dim_date    (extend as needed)
```

### Data Quality Gates
The Airflow DAG has three quality checkpoints:
1. `BigQueryCheckOperator` — row count & payment rate sanity checks
2. `great_expectations checkpoint run` — full suite validation
3. `dbt test` — model-level assertions + singular tests

If any gate fails, the DAG halts and fires a Slack alert.

---

## Extending the Pipeline

### Add a new Kafka topic
```python
# kafka/config/create_topics.py
TOPICS.append(("inventory-updates", 6, 1, 604800000))
```
Then run `python kafka/config/create_topics.py`.

### Add a new dbt model
```bash
touch dbt/models/marts/fct_customer_cohorts.sql
# Add YAML docs/tests to models/sources.yml
dbt run --select fct_customer_cohorts
dbt test --select fct_customer_cohorts
```

### Add a new alert
Edit `monitoring/prometheus/alerts.yml`, then:
```bash
docker compose restart prometheus
```

### Switch to Snowflake
```bash
pip install dbt-snowflake
# Update dbt/profiles.yml with Snowflake connection details
# Update airflow/dags/ecommerce_daily_etl.py load operators
```
