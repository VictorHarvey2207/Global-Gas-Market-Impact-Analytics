#   docker build -f docker/ingestion.Dockerfile -t market-data/ingestion:latest .
FROM python:3.12-slim
WORKDIR /app
COPY ingestion/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY ingestion/ .
CMD ["python", "run.py", "history"]