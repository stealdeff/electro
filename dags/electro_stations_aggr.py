import pendulum
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sensors.external_task import ExternalTaskSensor

OWNER = "analetko"
DAG_ID = "electro_stations_aggr"
LAYER = "raw"
SCHEMA = "raw_data_electro"
PG_CONNECT = "postgres_dwh"
TARGET_TABLE = f"{SCHEMA}.stations_agg"

args = {
    "owner": OWNER,
    "start_date": pendulum.datetime(2026, 10, 10, tz="Europe/Moscow"),
    "catchup": False,  #чтобы куча раз за прошлые дни не запускалась
    "retries": 3,
    "retry_delay": pendulum.duration(minutes=10),
}

with DAG(
    dag_id=DAG_ID,
    schedule_interval="0 5 * * *",
    default_args=args,
    concurrency=1,
    max_active_tasks=1,
    max_active_runs=1,
) as dag:

    start = EmptyOperator(task_id="start")

    # Ждем успеха предыдущего DAG 
    sensor_on_raw_layer = ExternalTaskSensor(
        task_id="sensor_on_raw_layer",
        external_dag_id="raw_from_s3",
        allowed_states=["success"],
        mode="reschedule",
        timeout=360000,
        poke_interval=60,
    )
 
    create_aggr_table = SQLExecuteQueryOperator(
        task_id="create_aggr_table",
        conn_id=PG_CONNECT,
        autocommit=True,
        sql=f"""
        CREATE SCHEMA IF NOT EXISTS {SCHEMA};
        
        CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
            station_id VARCHAR,
            station_name VARCHAR,
            latitude DOUBLE PRECISION,
            longitude DOUBLE PRECISION,
            powerKw DOUBLE PRECISION,
            total_connectors INTEGER,
            available_connectors INTEGER,
            connector_types VARCHAR,
            last_updated TIMESTAMP
        );
        """,
    )

    truncate_target_table = SQLExecuteQueryOperator(
        task_id="truncate_target_table",
        conn_id=PG_CONNECT,
        autocommit=True,
        sql=f"TRUNCATE TABLE {TARGET_TABLE} CASCADE;",
    )
 
    insert_into_target_table = SQLExecuteQueryOperator(
        task_id="insert_into_target_table",
        conn_id=PG_CONNECT,
        autocommit=True,
        sql=f"""
        INSERT INTO {TARGET_TABLE}
        WITH latest_connectors AS (
           
            SELECT *,
                   ROW_NUMBER() OVER (
                       PARTITION BY station_id, standard, evse_index 
                       ORDER BY load_date DESC
                   ) AS rn
            FROM {SCHEMA}.connectors
        ),
        latest_stations AS (
            
            SELECT *,
                   ROW_NUMBER() OVER (PARTITION BY station_id ORDER BY load_date DESC) AS rn
            FROM {SCHEMA}.stations
        )
        SELECT
            ls.station_id,
            ls.station_name,
            ls.latitude,
            ls.longitude,
            ls."powerKw",
            COUNT(lc.station_id) AS total_connectors,
            SUM(CASE WHEN lc.connector_status = 'available' THEN 1 ELSE 0 END) AS available_connectors,
            STRING_AGG(DISTINCT lc.standard, ', ') AS connector_types,
            MAX(ls.load_date) AS last_updated
        FROM latest_stations ls
        LEFT JOIN latest_connectors lc 
            ON ls.station_id = lc.station_id AND lc.rn = 1
        WHERE ls.rn = 1
        GROUP BY ls.station_id, ls.station_name, ls.latitude, ls.longitude, ls."powerKw";
        """,
    )

    end = EmptyOperator(task_id="end")

    start >> sensor_on_raw_layer >> create_aggr_table >> truncate_target_table >> insert_into_target_table >> end
