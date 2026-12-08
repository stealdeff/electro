CREATE TABLE IF NOT EXISTS raw.stations (
 station_id           VARCHAR,
    "externalId"         VARCHAR,
    station_name         VARCHAR,
    latitude             DOUBLE PRECISION,
    longitude            DOUBLE PRECISION,
    status               VARCHAR,
    "powerKw"            DOUBLE PRECISION,
    evse_count           INTEGER,
    last_imported        VARCHAR,
    operator_id          VARCHAR,
    operator_name        VARCHAR,
    operator_website     VARCHAR,
    operator_logo        VARCHAR,
    connector_types_json JSON,
    load_date            DATE NOT NULL,
    loaded_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    source               TEXT NOT NULL DEFAULT 'electro_api'
);

CREATE TABLE IF NOT EXISTS raw.connectors (
     station_id        VARCHAR,
    standard          VARCHAR,
    current_kind      VARCHAR,
    power_kw          DOUBLE PRECISION,
    connector_status  VARCHAR,
    evse_index        INTEGER,
    tariff_amount     DOUBLE PRECISION,
    tariff_currency   VARCHAR,
    tariff_unit       VARCHAR,
    load_date         DATE NOT NULL,
    loaded_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    source            TEXT NOT NULL DEFAULT 'electro_api'
);

-- Индексы 
CREATE INDEX IF NOT EXISTS ix_raw_stations_load_date
    ON raw.stations (load_date);
CREATE INDEX IF NOT EXISTS ix_raw_stations_station_id_date
    ON raw.stations (station_id, load_date);

CREATE INDEX IF NOT EXISTS ix_raw_connectors_load_date
    ON raw.connectors (load_date);
CREATE INDEX IF NOT EXISTS ix_raw_connectors_station_id_date
    ON raw.connectors (station_id, load_date);