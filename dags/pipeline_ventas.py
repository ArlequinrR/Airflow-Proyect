from airflow.sdk import dag, task
from datetime import datetime, timedelta


@dag(
    dag_id="pipeline_ventas",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=10)
    },
    tags=["tutorial", "ventas"]
)
def pipeline_ventas():

    @task
    def extraer_datos():

        ventas = [
            {"id": 1, "producto": "Notebook", "precio": 850000},
            {"id": 2, "producto": "Mouse", "precio": 15000},
            {"id": 3, "producto": "Teclado", "precio": 45000},
            {"id":4, "producto": "Monitor", "precio": 180000},
            {"id":5, "producto": "Impresora", "precio": 35000} 
        ]

        return ventas

    @task
    def transformar_datos(ventas):

        total = sum(
            venta["precio"]
            for venta in ventas
        )
        
        return total

    @task
    def mostrar_resultado(total):

        print(f"Total de ventas: ${total}")

    datos = extraer_datos()

    total = transformar_datos(datos)

    mostrar_resultado(total)


pipeline_ventas()