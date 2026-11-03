from datetime import datetime, timedelta

from airflow.sdk import dag

from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator
)


PROJECT_ID = "red-provider-513422-t9"


@dag(
    dag_id="pipeline_bigquery_ventas",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30)
    },
    tags=["bigquery", "ventas", "elt"]
)
def pipeline_bigquery():

    # TAREA 1: CARGAR VENTAS EN BIGQUERY

    cargar_ventas = BigQueryInsertJobOperator(
        task_id="cargar_ventas",
        gcp_conn_id="google_cloud_default",
        location="US",

        configuration={
            "query": {
                "query": f"""
                    CREATE OR REPLACE TABLE
                    `{PROJECT_ID}.raw.ventas`
                    AS

                    SELECT
                        1 AS id_venta,
                        'Notebook' AS producto,
                        850000 AS precio

                    UNION ALL

                    SELECT 2, 'Mouse', 15000

                    UNION ALL

                    SELECT 3, 'Teclado', 45000

                    UNION ALL

                    SELECT 4, 'Monitor', 180000

                    UNION ALL

                    SELECT 5, 'Audifonos', 35000
                """,
                "useLegacySql": False
            }
        }
    )

    # TAREA 2: TRANSFORMAR DATOS

    calcular_resumen = BigQueryInsertJobOperator(
        task_id="calcular_resumen",
        gcp_conn_id="google_cloud_default",
        location="US",

        configuration={
            "query": {
                "query": f"""
                    CREATE OR REPLACE TABLE
                    `{PROJECT_ID}.analytics.resumen_ventas`
                    AS

                    SELECT
                        COUNT(*) AS cantidad_ventas,
                        SUM(precio) AS total_ventas,
                        AVG(precio) AS ticket_promedio

                    FROM `{PROJECT_ID}.raw.ventas`
                """,
                "useLegacySql": False
            }
        }
    )

    # DEFINIR DEPENDENCIAS

    cargar_ventas >> calcular_resumen


pipeline_bigquery()