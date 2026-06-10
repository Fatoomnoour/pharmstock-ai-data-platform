.PHONY: install run-streaming dbt-run dbt-test ml-train test lint

install:
    pip install -r requirements.txt

run-simulator:
    python ingestion/simulator.py

run-streaming:
    spark-submit streaming/spark_consumer.py

dbt-run:
    cd dbt_models && dbt run

dbt-test:
    cd dbt_models && dbt test

dbt-docs:
    cd dbt_models && dbt docs generate && dbt docs serve

ml-train:
    python ml/demand_forecasting/train.py

run-dashboard:
    streamlit run dashboard/app.py

run-airflow:
    airflow standalone

test:
    pytest tests/ -v

lint:
    ruff check .

docker-up:
    docker-compose -f infra/docker/docker-compose.yml up -d

docker-dev:
    docker-compose -f infra/docker/docker-compose.yml --profile dev up -d
