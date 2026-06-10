FROM python:3.11-slim

WORKDIR /app

COPY requirements-ml.txt .
RUN pip install --no-cache-dir -r requirements-ml.txt

COPY ml/ ./ml/

EXPOSE 5000

CMD ["mlflow", "ui", "--backend-store-uri", "sqlite:///ml/mlflow.db", "--host", "0.0.0.0", "--port", "5000"]
