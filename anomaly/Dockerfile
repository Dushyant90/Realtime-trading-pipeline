FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

COPY anomaly/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY anomaly/app ./anomaly/app
COPY schemas ./schemas

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

CMD ["python", "-m", "anomaly.app.main"]
