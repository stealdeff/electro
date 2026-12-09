# Electro — учебный ETL-проект

End-to-end проект по дата-инжинирингу: данные о зарядных станциях забираются из публичного API (https://beta.by/v1/stations?), сохраняются в MinIO (S3), загружаются в PostgreSQL (DWH), агрегируются в витрину и показываются в Streamlit-приложении.


## Что делает пайплайн

Public API
   |
   v
Airflow DAG: electro_from_api
   |  (Parquet в MinIO: stations.parquet, connectors.parquet)
   v
MinIO (S3)  s3://electroprod/raw/electro/<ds>/
   |
   v
Airflow DAG: raw_from_s3
   |  (DELETE + INSERT по load_date, идемпотентная загрузка)
   v
PostgreSQL DWH: raw.stations, raw.connectors
   |
   v
SQL слой staging (views): staging.stg_stations, staging.stg_connectors
   |
   v
Airflow DAG: electro_stations_aggr
   |
   v
PostgreSQL DWH: marts.stations_agg
   |
   v
Streamlit (app.py)
```

## Стек

- **Apache Airflow 2.10.5** (CeleryExecutor + Redis + Postgres metadata) — оркестрация.
- **MinIO** — S3-совместимое хранилище для raw-файлов.
- **PostgreSQL** — DWH (`raw` / `staging` / `marts`).
- **DuckDB** (внутри Airflow-задач) — чтение/запись Parquet в S3 и загрузка в Postgres.
- **Streamlit** — простое приложение для поиска ближайших станций.
- **Docker Compose** — локальный запуск инфраструктуры.

## Структура репозитория

```text
.
├── dags/
│   ├── electro_from_api.py      # API -> MinIO (Parquet)
│   ├── raw_from_s3.py           # MinIO -> Postgres (raw)
│   └── electro_stations_aggr.py # staging -> marts (витрина)
├── sql/
│   ├── 001_schemas.sql          # схемы raw/staging/marts/monitoring
│   ├── 002_raw.sql              # таблицы raw.stations/raw.connectors
│   ├── 003_staging.sql          # view staging.stg_stations/stg_connectors
│   └── 004_marts.sql            # витрина marts.stations_agg
├── app.py                       # Streamlit-приложение
├── docker-compose.yaml          # локальная инфраструктура
├── Dockerfile.airflow           # кастомный образ Airflow с зависимостями
├── requirements.txt             # Python-зависимости для образа Airflow
└── README.md
```

## DAG-и

| DAG | Расписание | Что делает |
|---|---|---|
| `electro_from_api` | `0 5 * * *` | Забирает станции из API и сохраняет `stations.parquet` + `connectors.parquet` в MinIO (`raw/electro/<ds>/`). |
| `raw_from_s3` | `0 5 * * *` | Ждёт успешный `electro_from_api`, проверяет parquet, загружает данные в `raw.stations` / `raw.connectors` через `DELETE + INSERT` по `load_date`. |
| `electro_stations_aggr` | `0 5 * * *` | Ждёт успешный `raw_from_s3.load_to_postgres`, пересобирает витрину `marts.stations_agg` из staging. |

## Быстрый старт (локально)

### 1. Подготовить `.env`

Создать файл `.env` в корне проекта (рядом с `docker-compose.yaml`):

```env
AIRFLOW_UID=1000
AIRFLOW_GID=1000

AIRFLOW__CORE__FERNET_KEY=<ваш_fernet_key>

_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=airflow
```

Сгенерировать Fernet key можно так (после первого запуска контейнеров или в любом окружении с `cryptography`):

```powershell
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

 

### 2. Поднять инфраструктуру

```powershell
docker compose up -d --build
```

Проверка:

```powershell
docker compose ps
```

### 3. Создать схемы и таблицы DWH

```powershell
Get-Content .\sql\001_schemas.sql -Raw -Encoding UTF8 | docker compose exec -T postgres_dwh psql -U postgres -d postgres
Get-Content .\sql\002_raw.sql     -Raw -Encoding UTF8 | docker compose exec -T postgres_dwh psql -U postgres -d postgres
Get-Content .\sql\003_staging.sql -Raw -Encoding UTF8 | docker compose exec -T postgres_dwh psql -U postgres -d postgres
Get-Content .\sql\004_marts.sql   -Raw -Encoding UTF8 | docker compose exec -T postgres_dwh psql -U postgres -d postgres
```

### 4. Настроить Airflow

Откройте Airflow UI: `http://localhost:8082` (логин/пароль по умолчанию `airflow` / `airflow`, если не меняли в `.env`).

Нужно настроить:

- **Connection** `postgres_dwh` (Postgres DWH):
  - Host: `postgres_dwh`
  - Schema: `postgres`
  - Login: `postgres`
  - Password: `postgres`
  - Port: `5432`

- **Variables** (используются DAG-ами):
  - `access_key` = `minioadmin` (или ваш MinIO access key)
  - `secret_key` = `minioadmin` (или ваш MinIO secret key)
  - `pg_password` = `postgres`

Также нужно убедиться, что в MinIO есть bucket `electroprod` (MinIO Console: `http://localhost:9013`).

### 5. Запустить DAG-и

Можно включить DAG-и в UI или прогнать вручную на конкретную дату:

```powershell
docker compose exec airflow-scheduler airflow tasks test electro_from_api get_and_transfer_api_data_to_s3 2026-12-07
docker compose exec airflow-scheduler airflow tasks test raw_from_s3 load_to_postgres 2026-12-07
docker compose exec airflow-scheduler airflow tasks test electro_stations_aggr rebuild_stations_agg 2026-12-07
```

## Как проверить результат

```powershell
docker compose exec -T postgres_dwh psql -U postgres -c "SELECT COUNT(*) FROM raw.stations;"
docker compose exec -T postgres_dwh psql -U postgres -c "SELECT COUNT(*) FROM raw.connectors;"
docker compose exec -T postgres_dwh psql -U postgres -c "SELECT COUNT(*) FROM marts.stations_agg;"
/Или же в DBeavere создать соединение с бд Postgresa  
```

Проверка идемпотентности (повторный запуск за ту же дату не должен создавать дубли):

```powershell
docker compose exec airflow-scheduler airflow tasks test raw_from_s3 load_to_postgres 2026-12-07
docker compose exec -T postgres_dwh psql -U postgres -c "SELECT load_date, COUNT(*) FROM raw.stations GROUP BY load_date ORDER BY load_date DESC LIMIT 5;"
```

## Streamlit-приложение

`app.py` читает витрину станций из Postgres и показывает ближайшие доступные станции.

Локальный запуск (после настройки `.streamlit/secrets.toml` с параметрами подключения к DWH):

```powershell
streamlit run app.py
```

Пример `.streamlit/secrets.toml`:

```toml
[postgres]
host = "localhost"
port = 5433
dbname = "postgres"
user = "postgres"
password = "postgres"
```

## Сервисы и порты

| Сервис | Адрес (с хоста) | Примечание |
|---|---|---|
| Airflow UI | `http://localhost:8082` | логин/пароль из `.env` |
| MinIO API | `http://localhost:9012` | S3 endpoint |
| MinIO Console | `http://localhost:9013` | веб-консоль |
| Postgres DWH | `localhost:5433` | база DWH (`postgres/postgres`) |
| Metabase | `http://localhost:3002` | опционально |

Внутри Docker-сети используйте имена сервисов: `minio:9000`, `postgres_dwh:5432`, `airflow-webserver:8080`.

 

## Полезные команды

```powershell
# Логи Airflow
docker compose logs --tail 100 airflow-scheduler

# Проверка ошибок импорта DAG-ов
docker compose exec airflow-scheduler airflow dags list-import-errors

# Список DAG-ов
docker compose exec airflow-scheduler airflow dags list

# Остановить стек
docker compose down
```
