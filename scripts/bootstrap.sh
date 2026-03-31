#!/usr/bin/env bash
# bootstrap.sh — One-shot project setup
# Run this once after cloning the repo.
# Usage: bash scripts/bootstrap.sh

set -euo pipefail

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'
info()    { echo -e "${GREEN}[INFO]${NC}  $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}  $*"; }
die()     { echo -e "${RED}[ERROR]${NC} $*" >&2; exit 1; }

# Pre-flight checks 
command -v docker   >/dev/null 2>&1 || die "Docker not found. Install Docker Desktop."
command -v python3  >/dev/null 2>&1 || die "Python 3 not found."
command -v dbt      >/dev/null 2>&1 || warn "dbt not in PATH — install: pip install dbt-bigquery"

COMPOSE_VERSION=$(docker compose version --short 2>/dev/null || echo "0")
[[ "$COMPOSE_VERSION" == "0" ]] && die "Docker Compose v2 required."

info "All pre-flight checks passed."

# Python venv
info "Creating Python virtual environment..."
python3 -m venv .venv
source .venv/bin/activate
pip install --quiet --upgrade pip
pip install --quiet -r requirements.txt
info "Python dependencies installed."

# env
if [[ ! -f .env ]]; then
    cp .env.example .env
    warn ".env created from .env.example — fill in GCP_PROJECT, credentials, etc."
fi

# GCP keys directory 
mkdir -p keys
if [[ ! -f keys/gcp-key.json ]]; then
    warn "keys/gcp-key.json not found."
    warn "Create a GCP service account and download the JSON key to keys/gcp-key.json"
    warn "Required roles: BigQuery Admin, Storage Admin, Pub/Sub Admin"
fi

# Docker
info "Pulling Docker images (this may take a few minutes)..."
docker compose pull --quiet

info "Starting infrastructure (Zookeeper, Kafka, Postgres, Redis)..."
docker compose up -d zookeeper kafka postgres redis schema-registry

info "Waiting for Kafka to be healthy..."
for i in $(seq 1 30); do
    docker compose exec -T kafka \
        kafka-broker-api-versions --bootstrap-server localhost:9092 >/dev/null 2>&1 && break
    echo -n "."
    sleep 3
done
echo ""

# Kafka topics
info "Creating Kafka topics..."
docker compose run --rm stream-processor \
    python kafka/config/create_topics.py || \
    python kafka/config/create_topics.py   # fallback if container not built yet

# Airflow
info "Initialising Airflow database..."
docker compose up airflow-init
docker compose up -d airflow-webserver airflow-scheduler

# Monitoring
info "Starting monitoring stack (Prometheus + Grafana)..."
docker compose up -d prometheus grafana pushgateway

# dbt
if command -v dbt >/dev/null 2>&1; then
    info "Installing dbt packages..."
    cd dbt && dbt deps && cd ..
else
    warn "Skipping dbt deps — install dbt-bigquery first."
fi

# Great Expectations 
if python3 -c "import great_expectations" 2>/dev/null; then
    info "Setting up Great Expectations..."
    python3 great_expectations/setup_ge.py || warn "GE setup failed — run manually."
fi


echo ""
echo -e "${GREEN}═══════════════════════════════════════════════════════════${NC}"
echo -e "${GREEN}  Pipeline bootstrap complete!${NC}"
echo -e "${GREEN}═══════════════════════════════════════════════════════════${NC}"
echo ""
echo "  Service         URL"
echo "  ─────────────   ──────────────────────────────"
echo "  Kafka UI        http://localhost:8080"
echo "  Airflow         http://localhost:8082   (admin/admin)"
echo "  Grafana         http://localhost:3000   (admin/admin)"
echo "  Prometheus      http://localhost:9090"
echo "  Schema Registry http://localhost:8081"
echo ""
echo "  Next steps:"
echo "  1. Fill in keys/gcp-key.json and .env"
echo "  2. Start the producer:  python kafka/producers/ecommerce_producer.py"
echo "  3. Start the processor: python kafka/consumers/stream_processor.py"
echo "  4. Enable the Airflow DAG 'ecommerce_daily_etl' in the UI"
echo "  5. Open Grafana and import monitoring/grafana/dashboards/pipeline_overview.json"
echo ""
