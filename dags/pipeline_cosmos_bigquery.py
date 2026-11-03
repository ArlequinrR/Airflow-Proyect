from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import dag

from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator
)

from cosmos import (
    DbtTaskGroup,
    ProjectConfig,
    ProfileConfig,
    ExecutionConfig,
    RenderConfig
)

from cosmos.constants import (
    LoadMode,
    TestBehavior
)

from cosmos.profiles import (
    GoogleCloudServiceAccountDictProfileMapping
)


# ==========================================
# CONFIGURACION GENERAL
# ==========================================

PROJECT_ID = "red-provider-513422-t9"

DBT_PROJECT_PATH = (
    Path(__file__).parent / "dbt" / "ventas_proyect"
)

DBT_EXECUTABLE_PATH = (
    "/usr/local/airflow/dbt_venv/bin/dbt"
)


# ==========================================
# CONFIGURACION DEL DAG
# ==========================================

@dag(
    dag_id="pipeline_cosmos_bigquery",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30)
    },
    tags=["airflow", "cosmos", "dbt", "bigquery"]
)
def pipeline_cosmos_bigquery():

    # ======================================
    # TAREA 1: CARGAR DATOS EN BIGQUERY
    # ======================================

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

    # ======================================
    # TAREA 2: EJECUTAR DBT CON COSMOS
    # ======================================

    transformar_ventas = DbtTaskGroup(

        group_id="transformar_ventas",

        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT_PATH
        ),

        profile_config=ProfileConfig(

            profile_name="ventas_proyect",

            target_name="dev",

            profile_mapping=(
                GoogleCloudServiceAccountDictProfileMapping(

                    conn_id="google_cloud_default",

                    profile_args={
                        "project": PROJECT_ID,
                        "dataset": "analytics",
                        "location": "US",
                        "threads": 4
                    }
                )
            )
        ),

        execution_config=ExecutionConfig(
            dbt_executable_path=DBT_EXECUTABLE_PATH
        ),

        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,
            test_behavior=TestBehavior.AFTER_EACH
        )
    )

    # ======================================
    # DEFINIR DEPENDENCIAS
    # ======================================

    cargar_ventas >> transformar_ventas


pipeline_cosmos_bigquery()