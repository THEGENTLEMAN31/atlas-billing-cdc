FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DBT_PROFILES_DIR=/opt/dbt \
    DBT_TARGET=aws

RUN pip install --no-cache-dir --retries 10 --timeout 180 "dbt-athena-community==1.9.5"

WORKDIR /opt/dbt
COPY dbt_project/ /opt/dbt/
COPY docker/aws_dbt/entrypoint.sh /usr/local/bin/dbt-entrypoint
RUN chmod +x /usr/local/bin/dbt-entrypoint

ENTRYPOINT ["/usr/local/bin/dbt-entrypoint"]
