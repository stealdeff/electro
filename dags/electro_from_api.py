import json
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
API_URL = "https://beta.by/v1/stations?limit=100"

SHORT_DESCRIPTION = "Fetch electro stations from API and save to S3"
start_date = pendulum.datetime(2026, 10, 1, tz="Europe/Moscow")
args = {
    "owner": OWNER,
    "retries": 3,
    "retry_delay": pendulum.duration(minutes=5),
}

def fetch_and_save(**context):
    logging.info("Начинаем выгрузку данных из API")
    resp = requests.get(API_URL, timeout=60)
    resp.raise_for_status()
    data = resp.json()
    stations = data.get("data", [])
    access_key = Variable.get("access_key")
    secret_key = Variable.get("secret_key")

    if not stations:
        logging.warning("Нет данных из API")
        return

    logging.info(f"Получено станций: {len(stations)}")

    stations_rows = []
    connectors_rows = []

    for element in stations:
        station_id = element.get("id")
        station_name = element.get("name")
        address_name = element.get("address")
        status = element.get("status")
        connector_types = element.get("connectorTypes", [])
        connectors = element.get("connectors", [])

        stations_rows.append({
            "station_id": station_id,
            "name": station_name,
            "address": address_name,
            "status": status,
            "connector_types": json.dumps(connector_types, ensure_ascii=False),
            "connectors_count": len(connectors),
        })

        for c in connectors:
            standard = c.get("standard")
            power = c.get("powerKw")
            c_status = c.get("status")
            tariff = c.get("tariff", {}) or {}
            price = tariff.get("amount")

            connectors_rows.append({
                "station_id": station_id,
                "standard": standard,
                "power_kw": power,
                "connector_status": c_status,
                "price_amount": price,
            })

    df_stations = pd.DataFrame(stations_rows)
    df_connectors = pd.DataFrame(connectors_rows)

    ds = context["ds"]   
 

    con = duckdb.connect()
    try:
        # cтрока для правильного распознавания access_key и secret_key
        s3_config = f"""
            SET TIMEZONE='UTC';
            INSTALL httpfs;
            LOAD httpfs;
            SET s3_url_style = 'path';
            SET s3_endpoint = 'minio:9000';
            SET s3_access_key_id = '{access_key}';
            SET s3_secret_access_key = '{secret_key}';
            SET s3_use_ssl = FALSE;
        """
        con.execute(s3_config)
 
        con.register("df_stations", df_stations)
        con.register("df_connectors", df_connectors)
 
        con.execute(f"""
            COPY (SELECT * FROM df_stations)
            TO 's3://electroprod/{LAYER}/{SOURCE}/{ds}/stations.parquet'
            (FORMAT PARQUET, COMPRESSION ZSTD);
        """)

        con.execute(f"""
            COPY (SELECT * FROM df_connectors)
            TO 's3://electroprod/{LAYER}/{SOURCE}/{ds}/connectors.parquet'
            (FORMAT PARQUET, COMPRESSION ZSTD);
        """)

        logging.info(
            f"Сохранено в s3://electroprod/{LAYER}/{SOURCE}/{ds}/ "
            f"(stations.parquet, connectors.parquet)"
        )
    finally:
        con.close()


with DAG(
    dag_id=DAG_ID,
    schedule_interval="0 5 * * *",
    default_args=args,
    start_date=start_date,          
    tags=["s3", "raw", "electro"],
    description=SHORT_DESCRIPTION,
    concurrency=1,
    max_active_runs=1,
) as dag:

    start = EmptyOperator(task_id="start")

    get_and_transfer_api_data_to_s3 = PythonOperator(
        task_id="get_and_transfer_api_data_to_s3",
        python_callable=fetch_and_save,   
    )

    end = EmptyOperator(task_id="end")

    start >> get_and_transfer_api_data_to_s3 >> end
