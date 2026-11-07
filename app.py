import streamlit as st
import pandas as pd
import numpy as np
import psycopg2
import os

 
PG_PARAMS = dict(st.secrets["postgres"])

SCHEMA = "raw_data_electro"
TABLE = "stations_agg"

R_EARTH_KM = 6371.0


@st.cache_data(ttl=300)  # кэш на 5 минут — данные обновляются раз в сутки
def load_stations() -> pd.DataFrame:
    query = f"""
        SELECT station_id, station_name, latitude, longitude,
              powerkw, total_connectors, available_connectors,
               connector_types, last_updated
        FROM {SCHEMA}.{TABLE};
    """
    with psycopg2.connect(**PG_PARAMS) as conn:
        return pd.read_sql(query, conn)


def haversine_km(df: pd.DataFrame, lat: float, lon: float) -> pd.Series:
    lat1 = np.radians(lat) #переводим в радианы
    lat2 = np.radians(df["latitude"])
    dlat = lat2 - lat1
    dlon = np.radians(df["longitude"] - lon)
    a = np.sin(dlat / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon / 2) ** 2
    return 2 * R_EARTH_KM * np.arcsin(np.sqrt(a))


st.set_page_config(page_title="Поиск зарядных станций", page_icon="⚡", layout="wide")
st.header("⚡ Поиск ближайшей свободной зарядной станции")

try:
    stations = load_stations()
except Exception as e:
    st.error(f"Не удалось подключиться к DWH: {e}")
    st.info("Проверьте параметры подключения и что таблица stations_agg заполнена.")
    st.stop()

if stations.empty:
    st.warning("Таблица пуста — проверьте, отработал ли DAG electro_stations_aggr.")
    st.stop()

# ---------- Список типов разъёмов из данных ----------
all_types = sorted(
    {t.strip() for s in stations["connector_types"].dropna() for t in s.split(",") if t.strip()}
)

col1, col2, col3, col4 = st.columns(4)
with col1:
    lat = st.number_input("Широта", format="%.6f", value=53.9006)   # Минск по умолчанию
with col2:
    lon = st.number_input("Долгота", format="%.6f", value=27.5590)
with col3:
    connector = st.selectbox("Тип разъёма", ["любой"] + all_types)
with col4:
    min_power = st.number_input("Мин. мощность, кВт", min_value=0, value=0, step=10)

# ---------- Фильтрация и расчёт расстояния ----------
result = stations.copy()
result["distance_km"] = haversine_km(result, lat, lon)

if connector != "любой":
    mask = result["connector_types"].fillna("").str.upper().str.contains(connector.upper())
    result = result[mask]

result = result[result["available_connectors"] > 0]
if min_power:
    result = result[result["powerkw"] >= min_power]

result = result.sort_values("distance_km").head(10).reset_index(drop=True)

if result.empty:
    st.warning("Свободных станций с такими параметрами не найдено — ослабьте фильтры.")
else:
    st.subheader(f"Найдено станций: {len(result)}")
    st.dataframe(
        result[[
            "station_name", "distance_km", "powerkw",
            "available_connectors", "total_connectors",
            "connector_types", "station_id",
        ]].rename(columns={
            "station_name": "Станция",
            "distance_km": "Расстояние, км",
            "powerkw": "Мощность, кВт",
            "available_connectors": "Свободно",
            "total_connectors": "Всего коннекторов",
            "connector_types": "Разъёмы",
        }),
        use_container_width=True,
        hide_index=True,
    )
    st.map(result, latitude="latitude", longitude="longitude")
