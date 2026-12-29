# Pharmacy Stock Monitoring

Which medicines are about to run out, in which pharmacy, and how much will sell next month. This pipeline takes pharmacy events as they happen, flags low stock and near-expiry items, and forecasts demand.

This was a team capstone project. My part (Fatma Nour) was the machine learning: the demand forecasting models and connecting them to the rest of the pipeline. That code is in [`ml/`](ml/).

![Overview page of the dashboard, running on the sample data in this repo](docs/dashboard-overview.png)

## Architecture

```
Ingestion (Kafka) → Streaming (Spark) → Warehouse (BigQuery) → dBT → ML / RAG → Dashboard (Streamlit)
                                                                         ↕
                                                              Observability Layer
```

**Stack:** Kafka, Spark Structured Streaming, BigQuery, dBT, XGBoost, MLflow, ChromaDB, Streamlit, Airflow, Docker

## Project Structure

```
├── ingestion/              Kafka producer + event simulator + Pydantic validation
├── streaming/              Spark consumer, anomaly detection, alert engine
├── warehouse/              BigQuery migrations + Terraform
├── dbt_models/             dBT transformations (staging → intermediate → marts)
├── ml/                     XGBoost demand forecasting + MLflow registry
├── rag/                    RAG chatbot (ChromaDB + sentence-transformers)
├── dashboard/              Streamlit dashboard (sales, inventory, forecasts, chatbot)
├── airflow/dags/           Airflow DAGs (dbt, ML retrain, vector update, data quality)
├── infra/docker/           Docker Compose + Dockerfiles for all services
├── tests/                  Python tests (pytest)
└── observability/          Pipeline monitoring & alerting
```

## Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.10+

### Local Development

```bash
# Setup
python -m venv venv
venv\Scripts\activate    # Windows
pip install -r requirements.txt

# Run simulator
python ingestion/simulator.py

# Run dashboard (reads mock data)
streamlit run dashboard/app.py

# ML training
python -m ml.demand_forecasting.train

# Tests
pytest tests/ -v
```

### Docker Deployment

```bash
# Full stack (Kafka, Spark, MLflow, Dashboard, Airflow)
docker-compose -f infra/docker/docker-compose.yml up -d

# Services:
#   Dashboard:  http://localhost:8501
#   Airflow:    http://localhost:8080 (admin/admin)
#   MLflow:     http://localhost:5000
```

## Data Flow

1. **Simulator** generates realistic pharmacy events (sales, restocks, expiry, returns)
2. **Kafka Producer** validates via Pydantic & publishes to 4 topics
3. **Spark Streaming** consumes, detects anomalies (low stock, expiry alerts), writes to BigQuery
4. **dBT** transforms raw data through staging → intermediate → marts
5. **ML** trains XGBoost on mart data, logs to MLflow, generates 30-day forecasts
6. **RAG** indexes drug data + forecasts into ChromaDB for chatbot
7. **Dashboard** visualizes KPIs, forecasts, and chatbot
8. **Airflow** orchestrates daily dbt runs, weekly ML retraining, vector index updates

## Environment Variables

See `.env.example` for required variables:
- `GCP_PROJECT_ID` — BigQuery project
- `GOOGLE_APPLICATION_CREDENTIALS` — Service account path
- `KAFKA_BOOTSTRAP_SERVERS` — Kafka broker
- `SLACK_WEBHOOK_URL` — Alert channel

## Tests

```bash
# Run all tests
pytest tests/ -v

# Lint
ruff check .

# dBT tests
cd dbt_models && dbt test
```
