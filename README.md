# Data Ingestion into BigQuery with Apache Airflow

This project demonstrates how to ingest data into Google BigQuery and organize it using a medallion architecture. Apache Airflow orchestrates the pipeline, and Astronomer Cosmos runs the dbt transformations. Sample sales records illustrate how data moves through three layers.

| Layer | What happens in BigQuery |
| --- | --- |
| Bronze · Raw | Airflow runs a SQL job that loads five sample sales records defined in the DAG into `raw.ventas`. |
| Silver · Staging | The dbt model `stg_ventas` trims and uppercases product names and converts prices to a numeric type. |
| Gold · Analytics | The dbt model `ventas_por_producto` groups sales by product and calculates the sales count, total sales amount, and average amount per sale. |

The end-to-end workflow is in [`dags/pipeline_cosmos_bigquery.py`](dags/pipeline_cosmos_bigquery.py). The repository also includes a SQL-only BigQuery pipeline, a BigQuery connection check, and introductory Airflow examples.