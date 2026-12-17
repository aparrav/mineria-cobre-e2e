FROM astrocrpublic.azurecr.io/runtime:3.4-2
# Entorno virtual separado para dbt: evita conflictos de librerías con Airflow.
# Queda en /usr/local/airflow/dbt_venv y el ejecutable en dbt_venv/bin/dbt
RUN python -m venv dbt_venv && \
    dbt_venv/bin/pip install --no-cache-dir dbt-snowflake

