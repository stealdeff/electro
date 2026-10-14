import logging
import duckdb
import pendulum
import os
from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

OWNER = "analetko"
DAG_ID = "raw_from_s3"

 
LAYER = "raw"
SOURCE = "electro"
SCHEMA = "raw_data_electro"
TARGET_TABLE = "stations"

# S3
ACCESS_KEY = Variable.get("access_key")
SECRET_KEY = Variable.get("secret_key")

 
PASSWORD = Variable.get("pg_password")

LONG_DESCRIPTION = """
# LONG DESCRIPTION
"""

SHORT_DESCRIPTION = "SHORT DESCRIPTION"

args = {
    "owner": OWNER,
    "start_date": pendulum.datetime(2026, 10, 8, tz="Europe/Moscow"),
    "catchup": True,
    "retries": 3,
    "retry_delay": pendulum.duration(minutes=1),
}


def get_dates(**context) -> tuple[str, str]:
    """"""
    start_date = context["data_interval_start"].format("YYYY-MM-DD")
    end_date = context["data_interval_end"].format("YYYY-MM-DD")

    return start_date, end_date


def get_and_transfer_raw_data_to_pg(**context):
    """"""
    ds = context["ds"]   
    db_path = "/opt/airflow/data_new/dwh.duckdb"
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    con = duckdb.connect(db_path)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw_data_electro;")
    con.execute("""
    CREATE TABLE IF NOT EXISTS raw_data_electro.stations (
        station_id VARCHAR,
        externalId VARCHAR,
        station_name VARCHAR,
        latitude VARCHAR,
        longitude VARCHAR,
        status VARCHAR,
        powerKw VARCHAR,
        evse_count VARCHAR,
        last_imported VARCHAR,
        operator_id VARCHAR,
        operator_name VARCHAR,
        operator_website VARCHAR,
        operator_logo VARCHAR,
        connector_types_json VARCHAR,
        load_date DATE
    );
    
""")
    con.execute("""
    CREATE TABLE IF NOT EXISTS raw_data_electro.connectors (
        station_id VARCHAR,
        standard VARCHAR,
        current_kind VARCHAR,
        power_kw VARCHAR,
        connector_status VARCHAR,
        evse_index VARCHAR,
        tariff_amount VARCHAR,
        tariff_currency VARCHAR,
        tariff_unit VARCHAR,
        load_date DATE
    );
    
""")    
    con.execute(
        f"""
        SET s3_url_style = 'path';
        SET s3_endpoint = 'minio:9000';
        SET s3_access_key_id = '{ACCESS_KEY}';
        SET s3_secret_access_key = '{SECRET_KEY}';
        SET s3_use_ssl = FALSE;
        """)
        
    s3_path = f"s3://electroprod/raw/electro/{ds}/stations.parquet"
    s3_path2 = f"s3://electroprod/raw/electro/{ds}/connectors.parquet"
     # Вставка данных из Parquet в DuckDB
    con.execute(f"""
            INSERT INTO raw_data_electro.connectors
            SELECT
                station_id ,
                standard ,
                current_kind ,
                power_kw ,
                connector_status ,
                evse_index ,
                tariff_amount ,
                tariff_currency ,
                tariff_unit ,
                CAST('{ds}' AS DATE) AS load_date
            FROM '{s3_path2}';
        """)
    con.execute(f"""
            INSERT INTO raw_data_electro.stations
            SELECT
                station_id,
                externalId,
                station_name,
                latitude,
                longitude,
                status,
                powerKw,
                evse_count,
                last_imported,
                operator_id,
                operator_name,
                operator_website,
                operator_logo,
                connector_types_json,
                CAST('{ds}' AS DATE) AS load_date
            FROM '{s3_path}';
        """)
    con.close()


with DAG(
    dag_id=DAG_ID,
    schedule_interval="0 5 * * *",
    default_args=args,
    tags=["s3", "raw_data_electro", "pg"],
    description=SHORT_DESCRIPTION,
    concurrency=1,
    max_active_tasks=1,
    max_active_runs=1,
) as dag:
    dag.doc_md = LONG_DESCRIPTION

    start = EmptyOperator(
        task_id="start",
    )

    sensor_on_raw_layer = ExternalTaskSensor(
        task_id="sensor_on_raw_layer",
        external_dag_id="electro_from_api",
        allowed_states=["success"],
        mode="reschedule",
        timeout=360000,  
        poke_interval=60,  
    )

    get_and_transfer_raw_data_to_pg = PythonOperator(
        task_id="get_and_transfer_raw_data_to_pg",
        python_callable=get_and_transfer_raw_data_to_pg,
    )

    end = EmptyOperator(
        task_id="end",
    )

    start >> sensor_on_raw_layer >> get_and_transfer_raw_data_to_pg >> end