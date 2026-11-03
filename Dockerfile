FROM astrocrpublic.azurecr.io/runtime:3.3-11
RUN python -m venv /usr/local/airflow/dbt_venv \
    && /usr/local/airflow/dbt_venv/bin/pip install \
       --no-cache-dir \
       "dbt-core==1.12.6" \
       "dbt-bigquery==1.12.1"