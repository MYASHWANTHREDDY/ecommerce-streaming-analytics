FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir duckdb==2.0.1 psycopg2-binary==2.9.10
# Baked in at build time, same reason airflow/Dockerfile does this for the postgres/delta
# extensions: DuckDB's extensions download from the internet on first use, and this
# container polls every 15s at runtime -- it must not depend on network access then.
RUN python -c "import duckdb; c = duckdb.connect(); c.execute('INSTALL delta')"
COPY monitoring/cdc_exporter/cdc_exporter.py /app/cdc_exporter.py
CMD ["python", "cdc_exporter.py"]
