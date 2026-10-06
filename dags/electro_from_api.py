import logging

import duckdb
import requests
import pendulum
import pandas as pd
from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator


OWNER = "analetko"
DAG_ID = "electro_from_api"
 
LAYER = "raw"
SOURCE = "electro"
API_URL='https://beta.by/v1/stations?limit=100'
# S3
ACCESS_KEY = Variable.get("access_key")
SECRET_KEY = Variable.get("secret_key")



SHORT_DESCRIPTION = "Fetch electro stations from API and save to S3"

args = {
    "owner": OWNER,
    "retries": 3,
    "retry_delay": pendulum.duration(minutes=5),
}


def fetch_and_save(**context):
    """"""
    resp = requests.get(API_URL, timeout=60)
    resp.raise_for_status()
    data = resp.json()
    stations=data.get("data")
    if not stations:
        logging.warning("Нет данных из API")
        return
    logging.info(f"Получено станций: {len(stations)}")
    stations_rows = []
    connectors_rows = []
    for element in stations:
            station_id = element.get("id")
            station_name = element.get("name")
            adress_name=element.get("address")
            status=element.get("status")
            connector=element.get("connectorTypes")
            connector_n=element.get("connectors")
    stations_rows.append({
            "station_id": station_id,
            "name": station_name,
            "address": adress_name,
            "status": status,
            "connector_types": json.dumps(connector, ensure_ascii=False),
            "connectors_count": len(connector_n),
        })
    for i, c in enumerate(connector_n):
                     standard = c.get("standard")
                     power = c.get("powerKw")
                     status = c.get("status")
                     tariff = c.get("tariff", {})
                     price = tariff.get("amount")
    df_stations = pd.DataFrame(stations_rows)
    df_connectors = pd.DataFrame(connectors_rows)
    ds = context["ds"]  # YYYY-MM-DD
    con = duckdb.connect()
    con.sql(
        f"""
        SET TIMEZONE='UTC';
        INSTALL httpfs;
        LOAD httpfs;
        SET s3_url_style = 'path';
        SET s3_endpoint = 'minio:9000';
        SET s3_access_key_id = '{ACCESS_KEY}';
        SET s3_secret_access_key = '{SECRET_KEY}';
        SET s3_use_ssl = FALSE;
        con.register("df_stations", df_stations)
        con.register("df_connectors", df_connectors
         
        COPY (SELECT * FROM df_stations)
        TO 's3://electroprod/{LAYER}/{SOURCE}/{ds}/stations.parquet'
        (FORMAT PARQUET, COMPRESSION ZSTD);
     
        COPY (SELECT * FROM df_connectors)
        TO 's3://electroprod/{LAYER}/{SOURCE}/{ds}/connectors.parquet'
        (FORMAT PARQUET, COMPRESSION ZSTD);
    

        logging.info(
        f"Сохранено в s3://electroprod/{LAYER}/{SOURCE}/{ds}/ "
        f"(stations.parquet, connectors.parquet)"
        )
        """,
    )

    con.close()



with DAG(
    dag_id=DAG_ID,
    schedule_interval="0 5 * * *",
    default_args=args,
    tags=["s3", "raw","electro"],
    description=SHORT_DESCRIPTION,
    concurrency=1,
    max_active_tasks=1,
    max_active_runs=1,
) as dag:

    start = EmptyOperator(
        task_id="start",
    )

    get_and_transfer_api_data_to_s3 = PythonOperator(
        task_id="get_and_transfer_api_data_to_s3",
        python_callable=get_and_transfer_api_data_to_s3,
    )

    end = EmptyOperator(
        task_id="end",
    )

    start >> get_and_transfer_api_data_to_s3 >> end