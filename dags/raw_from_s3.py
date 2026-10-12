import logging
import duckdb
import pendulum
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

        CREATE SECRET dwh_postgres (
            TYPE postgres,
            HOST 'postgres_dwh',
            PORT 5432,
            DATABASE postgres,
            USER 'postgres',
            PASSWORD '{PASSWORD}'
        );

        ATTACH '' AS dwh_postgres_db (TYPE postgres, SECRET dwh_postgres);

        INSERT INTO dwh_postgres_db.{SCHEMA}.{TARGET_TABLE}
        (
         station_id           ,
         externalId           ,
         station_name         ,
         latitude             ,
         longitude            ,
         status               ,
         powerKw              ,
         evse_count           ,
         last_imported        ,          
         operator_id          ,
         operator_name        ,
         operator_website     ,
         operator_logo        ,
         connector_types_json       ,
         load_date  
        )
        SELECT
             station_id           ,
                    externalId           ,
                    station_name         ,
                    latitude             ,
                    longitude            ,
                    status               ,
                    powerKw              ,
                    evse_count           ,
                    last_imported        ,          
                    operator_id          ,
                    operator_name        ,
                    operator_website     ,
                    operator_logo        ,
                    connector_types_json       ,
                    load_date  
        FROM 's3://electroprod/{LAYER}/{SOURCE}/{ds}/stations.parquet';
        """,
    )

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
        external_dag_id="electro_from_api_to_s3",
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