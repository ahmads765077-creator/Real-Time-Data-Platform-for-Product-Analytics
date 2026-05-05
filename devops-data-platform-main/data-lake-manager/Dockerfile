FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY lake_manager.py .

RUN mkdir -p /app/data

HEALTHCHECK --interval=30s --timeout=10s --start-period=40s --retries=3 \
    CMD python -c "from minio import Minio; import os; client = Minio(os.getenv('MINIO_ENDPOINT', 'minio:9000'), access_key=os.getenv('MINIO_ACCESS_KEY', 'minioadmin'), secret_key=os.getenv('MINIO_SECRET_KEY', 'minioadmin123'), secure=False); client.list_buckets()"

CMD ["python", "-u", "lake_manager.py"]