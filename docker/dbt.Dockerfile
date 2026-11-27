FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN groupadd -r dbtgroup && useradd -r -g dbtgroup dbtuser

WORKDIR /app/dbt

RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir --retries 10 --timeout 60 \
        dbt-bigquery==1.9.1 \
        sqlfluff==3.3.1 \
        sqlfluff-templater-dbt==3.3.1

USER dbtuser