from datetime import datetime, timedelta

from airflow.sdk import dag

from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator
)


@dag(
    dag_id="test_conexion_bigquery",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30)
    },
    tags=["bigquery", "google-cloud", "tutorial"]
)
def test_bigquery():

    probar_conexion = BigQueryInsertJobOperator(

        task_id="probar_conexion",

        gcp_conn_id="google_cloud_default",

        location="US",

        configuration={
            "query": {
                "query": """
                    SELECT
                        'Conexion exitosa con BigQuery' AS mensaje,
                        CURRENT_DATE() AS fecha,
                        100 + 200 AS resultado
                """,

                "useLegacySql": False
            }
        }
    )

    probar_conexion


test_bigquery()