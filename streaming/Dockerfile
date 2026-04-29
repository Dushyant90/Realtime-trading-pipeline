FROM bitnami/spark:3.5

USER root

WORKDIR /app

# Use the apt sources Bitnami expects (Debian-based)
RUN install_packages python3-pip || true

COPY streaming/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY streaming ./streaming
COPY schemas ./schemas

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

# Default to enrich job; docker-compose overrides command per service
CMD ["python", "-m", "streaming.jobs.enrich_trades"]
