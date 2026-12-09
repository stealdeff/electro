import pendulum
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sensors.external_task import ExternalTaskSensor

OWNER = "analetko"
DAG_ID = "electro_stations_aggr"
PG_CONNECT = "postgres_dwh"
MARTS_SCHEMA = "marts"
STAGING_SCHEMA = "staging"
TARGET_TABLE = f"{MARTS_SCHEMA}.stations_agg"

args = {
    "owner": OWNER,
    "start_date": pendulum.datetime(2026, 10, 10, tz="Europe/Moscow"),
    "catchup": False,  # чтобы не запускать прогон за прошлые даты
    "retries": 3,
    "retry_delay": pendulum.duration(minutes=10),
}

with DAG(
    dag_id=DAG_ID,
    schedule="0 5 * * *",
    default_args=args,
    concurrency=1,
    max_active_tasks=1,
    max_active_runs=1,
) as dag:

    start = EmptyOperator(task_id="start")

    # Ждём успешную загрузку raw-слоя  .
    sensor_on_raw_layer = ExternalTaskSensor(
        task_id="sensor_on_raw_layer",
        external_dag_id="raw_from_s3",
        external_task_id="load_to_postgres",
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        mode="reschedule",
        timeout=7200,
        poke_interval=60,
    )

    rebuild_stations_agg = SQLExecuteQueryOperator(
        task_id="rebuild_stations_agg",
        conn_id=PG_CONNECT,
        autocommit=False,   
        sql=f"""
        CREATE SCHEMA IF NOT EXISTS {MARTS_SCHEMA};

        CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
            station_id           VARCHAR,
            station_name         VARCHAR,
            latitude             DOUBLE PRECISION,
            longitude            DOUBLE PRECISION,
            power_kw             DOUBLE PRECISION,
            total_connectors     INTEGER,
            available_connectors INTEGER,
            connector_types      VARCHAR,
            last_updated         DATE
        );

        TRUNCATE TABLE {TARGET_TABLE};

        INSERT INTO {TARGET_TABLE} (
            station_id,
            station_name,
            latitude,
            longitude,
            power_kw,
            total_connectors,
            available_connectors,
            connector_types,
            last_updated
        )
        WITH latest_connectors AS (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY station_id, evse_index, standard, current_kind
                    ORDER BY load_date DESC, loaded_at DESC NULLS LAST
                ) AS rn
            FROM {STAGING_SCHEMA}.stg_connectors
        ),
        latest_stations AS (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY station_id
                    ORDER BY load_date DESC, loaded_at DESC NULLS LAST
                ) AS rn
            FROM {STAGING_SCHEMA}.stg_stations
        )
        SELECT
            ls.station_id,
            ls.station_name,
            ls.latitude,
            ls.longitude,
            ls.power_kw,
            COUNT(lc.station_id)::INTEGER AS total_connectors,
            COALESCE(
                SUM(CASE WHEN UPPER(lc.connector_status) = 'AVAILABLE' THEN 1 ELSE 0 END),
                0
            )::INTEGER AS available_connectors,
            STRING_AGG(DISTINCT lc.standard, ', ' ORDER BY lc.standard) AS connector_types,
            MAX(ls.load_date) AS last_updated
        FROM latest_stations ls
        LEFT JOIN latest_connectors lc
            ON ls.station_id = lc.station_id
           AND lc.rn = 1
        WHERE ls.rn = 1
        GROUP BY
            ls.station_id,
            ls.station_name,
            ls.latitude,
            ls.longitude,
            ls.power_kw;
        """,
    )

    end = EmptyOperator(task_id="end")

    start >> sensor_on_raw_layer >> rebuild_stations_agg >> end