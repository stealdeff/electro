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
API_URL = "https://beta.by/v1/stations?"

SHORT_DESCRIPTION = "Fetch electro stations from API and save to S3"
start_date = pendulum.datetime(2026, 10, 10, tz="Europe/Moscow")
args = {
    "owner": OWNER,
    "retries": 3,
    "retry_delay": pendulum.duration(hours=2),
    "catchup": False
}

def fetch_and_save(**context):
    logging.info("Начинаем выгрузку данных из API")
    resp = requests.get(API_URL, timeout=60)
    #load_date = pendulum.parse(ds).date()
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
        externalId=element.get("externalId")
        station_name = element.get("name")
        
        #так как в оперпаторых есть вложеные данные еще
        operator = element.get("operator", {}) or {}
        operator_id = operator.get("id")
        operator_name = operator.get("name")
        operator_website = operator.get("websiteUrl")
        operator_logo = operator.get("logoUrl")
        
        latitude = element.get("latitude")
        longitude=element.get("longitude")
        status = element.get("status")
        powerKw=element.get("powerKw")
        evse_count = element.get("evseCountOnSite")
        last_imported = element.get("lastImportedAt")
        #в коннекторах тоже есть вложенные данные
        connector_types_raw = element.get("connectorTypes", [])
        connector_types_json = json.dumps(connector_types_raw, ensure_ascii=False)
       
        stations_rows.append({
            "station_id": station_id,
            "externalId":externalId,
            "station_name":station_name,
            "latitude": latitude,
            "longitude":longitude,
            "status":status,
            "powerKw": powerKw,
            "evse_count": evse_count,
            "last_imported":last_imported,
            
            "operator_id": operator_id,
            "operator_name": operator_name,
            "operator_website": operator_website,
            "operator_logo": operator_logo,
            
            "connector_types_json": connector_types_json,
           # "load_date": load_date.date()  ,
        })
        #каждый коннектор - отдельная строка
        connectors = element.get("connectors", [])
        for c in connectors:
            standard = c.get("standard")
            current_kind = c.get("currentKind")
            power = c.get("powerKw")
            c_status = c.get("status")
            tariff = c.get("tariff", {}) or {}
            price = tariff.get("amount")
            currency = tariff.get("currency")
            unit = tariff.get("unit")
            evse_index = c.get("evseIndex")
            
            connectors_rows.append({
                "station_id": station_id,  # id станции ( первичный ключ)
                "standard": standard,
                "current_kind": current_kind,
                "power_kw": power,
                "connector_status": c_status,
                "evse_index": evse_index,
                
                "tariff_amount": price,
                "tariff_currency": currency,
                "tariff_unit": unit,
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
    tags=["s3", "raw", "electro","operators"],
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
