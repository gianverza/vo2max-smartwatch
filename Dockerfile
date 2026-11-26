# Immagine della pipeline: Dagster (interfaccia + scheduler) con dbt e DuckDB.
# I dati NON sono nell'immagine: vengono scaricati da PhysioNet al primo avvio, nel volume /data.
FROM python:3.14-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    VO2_PROJECT_ROOT=/app \
    VO2_DATA_DIR=/data \
    VO2_WAREHOUSE=/data/warehouse.duckdb \
    DAGSTER_HOME=/app/.dagster

WORKDIR /app

# Prima solo le dipendenze: questo strato resta in cache finché pyproject.toml non cambia.
COPY pyproject.toml ./
COPY src ./src
RUN pip install .

COPY dbt ./dbt
RUN mkdir -p "$DAGSTER_HOME" /data dashboard \
    && dbt parse --project-dir dbt --profiles-dir dbt

VOLUME ["/data"]
EXPOSE 3000

# dagster dev avvia interfaccia web + daemon (che esegue le pianificazioni).
CMD ["dagster", "dev", "-h", "0.0.0.0", "-p", "3000", "-m", "vo2max.definitions"]
