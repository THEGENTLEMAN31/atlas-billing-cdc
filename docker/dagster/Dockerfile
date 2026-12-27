FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/opt/dagster/app:/app/src \
    DAGSTER_HOME=/opt/dagster_home

RUN pip install --no-cache-dir "dagster==1.13.35" "dagster-webserver==1.13.35" "docker==7.1.0"

WORKDIR /opt/dagster/app
