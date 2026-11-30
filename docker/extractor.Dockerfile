FROM python:3.11-slim AS builder

WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements-extractor.txt .

RUN pip wheel --no-cache-dir --wheel-dir /wheels -r requirements-extractor.txt

FROM python:3.11-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN groupadd -r appgroup && useradd -r -m -g appgroup appuser \
    && mkdir -p /home/appuser/.dlt \
    && chown -R appuser:appgroup /home/appuser

WORKDIR /app

COPY --from=builder /wheels /wheels

RUN pip install --no-cache-dir /wheels/* && rm -rf /wheels

COPY --chown=appuser:appgroup src/ ./src/

USER appuser