FROM python:3.11-slim
WORKDIR /app

COPY requirements-app.txt .
RUN pip install --no-cache-dir -r requirements-app.txt

COPY dashboard/ ./dashboard/
COPY rag/ ./rag/
COPY ml/mock_data/ ./ml/mock_data/
COPY ml/chroma_db/ ./ml/chroma_db/

EXPOSE 8501

CMD ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0"]
