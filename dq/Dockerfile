FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

COPY dq/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY dq/app ./dq/app
COPY schemas ./schemas

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

CMD ["python", "-m", "dq.app.main"]
