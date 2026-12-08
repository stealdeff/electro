CREATE VIEW IF NOT EXISTS staging.stg_stations AS
WITH dedup AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY station_id, load_date
            ORDER BY loaded_at DESC NULLS LAST
        ) AS rn
    FROM raw.stations
)
SELECT
    station_id                              AS station_id,
    "externalId"                            AS external_id,
    TRIM(station_name)                      AS station_name,
    CAST(latitude AS DOUBLE PRECISION)      AS latitude,
    CAST(longitude AS DOUBLE PRECISION)     AS longitude,
    UPPER(TRIM(status))                     AS status,
    CAST("powerKw" AS DOUBLE PRECISION)     AS power_kw,
    CAST(evse_count AS INTEGER)             AS evse_count,
    CAST(last_imported AS TIMESTAMPTZ)      AS last_imported_at,
    operator_id                             AS operator_id,
    TRIM(operator_name)                     AS operator_name,
    operator_website                        AS operator_website,
    operator_logo                           AS operator_logo,
    connector_types_json                    AS connector_types_json,
    CAST(load_date AS DATE)                 AS load_date,
    loaded_at                               AS loaded_at,
    source                                  AS source
FROM dedup
WHERE rn = 1;


CREATE VIEW IF NOT EXISTS staging.stg_connectors AS
WITH dedup AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY station_id, evse_index, standard, current_kind, load_date
            ORDER BY loaded_at DESC NULLS LAST
        ) AS rn
    FROM raw.connectors
)
SELECT
    station_id                              AS station_id,
    UPPER(TRIM(standard))                   AS standard,
    UPPER(TRIM(current_kind))               AS current_kind,
    CAST(power_kw AS DOUBLE PRECISION)      AS power_kw,
    UPPER(TRIM(connector_status))           AS connector_status,
    CAST(evse_index AS INTEGER)             AS evse_index,
    CAST(tariff_amount AS DOUBLE PRECISION) AS tariff_amount,
    TRIM(tariff_currency)                   AS tariff_currency,
    TRIM(tariff_unit)                       AS tariff_unit,
    CAST(load_date AS DATE)                 AS load_date,
    loaded_at                               AS loaded_at,
    source                                  AS source
FROM dedup
WHERE rn = 1;