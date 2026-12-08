CREATE TABLE IF NOT EXISTS marts.stations_agg (
    station_id           VARCHAR,
    station_name         VARCHAR,
    latitude             DOUBLE PRECISION,
    longitude            DOUBLE PRECISION,
    power_kw             DOUBLE PRECISION,
    total_connectors     INTEGER,
    available_connectors  INTEGER,
    connector_types      VARCHAR,
    last_updated         DATE
);

BEGIN;

TRUNCATE TABLE marts.stations_agg;

INSERT INTO marts.stations_agg (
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
    FROM staging.stg_connectors
),
latest_stations AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY station_id
            ORDER BY load_date DESC, loaded_at DESC NULLS LAST
        ) AS rn
    FROM staging.stg_stations
)
SELECT
    ls.station_id,
    ls.station_name,
    ls.latitude,
    ls.longitude,
    ls.power_kw,
    COUNT(lc.station_id)::INTEGER AS total_connectors,
    COALESCE(
        SUM(CASE WHEN lc.connector_status = 'AVAILABLE' THEN 1 ELSE 0 END),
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

COMMIT;