FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y \
    gcc \
    postgresql-client \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY metadata_service.py .

EXPOSE 8001

CMD ["uvicorn", "metadata_service:app", "--host", "0.0.0.0", "--port", "8001"]