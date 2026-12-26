# Daily Sales Data Pipeline — Airflow + Azure Key Vault + Snowflake + dbt Cloud

An end-to-end daily sales ETL pipeline orchestrated with **Apache Airflow 3.4.1** running locally in Docker. Credentials are managed securely via **Azure Key Vault**, raw CSV files are ingested from a **Snowflake internal stage** using **Snowpipe**, **dbt Cloud** builds the Silver and Gold layers, and automated checks validate the Gold output.

## Architecture

```mermaid
flowchart LR
    subgraph Azure["Azure Key Vault (kv-retail-2026)"]
        KV["Secrets Backend\n- airflow-conn-retail-snowflake\n- airflow-conn-dbt-cloud"]
    end

    subgraph Airflow["Apache Airflow 3.4.1 (Docker)"]
        S["start"]
        T1["wait_for_file\n(LIST @RAW_STAGE/daily)"]
        T2["snowpipe_refresh\n(ALTER PIPE REFRESH)"]
        T3["wait_for_load\n(SqlSensor on SALES_RAW)"]
        T4["dbt_job_run\n(DbtCloudRunJobOperator)"]
        T5["refresh_summary\n(CALL SP_REFRESH_DAILY_SUMMARY)"]
        T6["gold_quality_chk\n(COUNT(*) > 0 check)"]
        E["end"]

        S --> T1 --> T2 --> T3 --> T4 --> T5 --> T6 --> E
    end

    subgraph Snowflake["Snowflake"]
        STG["Internal Stage\n@RETAIL_BRONZE.RAW.RAW_STAGE/daily"]
        PIPE["Snowpipe\nPIPE_SALES"]
        RAW["SALES_RAW"]
        GOLD["RETAIL_GOLD.MART\nFACT_SALES & DAILY_SALES_SUMMARY"]
    end

    subgraph DBT["dbt Cloud"]
        JOB["Production Deploy Job\n(dbt build: Silver -> Gold)"]
    end

    KV -.->|"runtime secret lookup"| Airflow
    STG --> T1
    T2 --> PIPE --> RAW
    RAW --> T3
    T4 --> JOB --> GOLD
    T5 --> GOLD
    GOLD --> T6
```

## Tech Stack

- **Orchestration:** Apache Airflow 3.4.1 (`LocalExecutor`, Task SDK, `api-server`, `scheduler`, `dag-processor`, PostgreSQL 16)
- **Containerization:** Docker & Docker Compose
- **Secrets Management:** Azure Key Vault (`AzureKeyVaultBackend` via App Registration / Service Principal with `Key Vault Secrets User` role)
- **Data Warehouse & Ingestion:** Snowflake (Internal Stage, Snowpipe, Stored Procedure)
- **Transformations & Testing:** dbt Cloud (Silver & Gold layers via `dbt build`)

## Pipeline Flow (`daily_sales_retail`)

1. **`start`** — Pipeline entry marker (`EmptyOperator`).
2. **`wait_for_file`** — `@task.sensor` (`mode="reschedule"`) polling `@RETAIL_BRONZE.RAW.RAW_STAGE/daily` for `sales_YYYYMMDD.csv` using `LIST` + regex `PATTERN` (zero virtual warehouse spin-up).
3. **`snowpipe_refresh`** — Triggers `ALTER PIPE RETAIL_BRONZE.RAW.PIPE_SALES REFRESH;` and pushes the target filename to XCom.
4. **`wait_for_load`** — `SqlSensor` querying `SALES_RAW` via `_SOURCE_FILE` (pulled from XCom) to ensure Snowpipe commits rows before transformations start.
5. **`dbt_job_run`** — `DbtCloudRunJobOperator` (`wait_for_termination=True`) triggers the dbt Cloud Production job to build Silver and Gold models.
6. **`refresh_summary`** — `SQLExecuteQueryOperator` (`autocommit=True`) calls `RETAIL_GOLD.MART.SP_REFRESH_DAILY_SUMMARY()` to merge updates into `DAILY_SALES_SUMMARY`.
7. **`gold_quality_chk`** — Validates `RETAIL_GOLD.MART.FACT_SALES` has rows for the processed `SALE_DATE`; raises `AirflowFailException` if empty.
8. **`end`** — Pipeline completion marker (`EmptyOperator`).

## Project Structure

```text
airflow-snowflake-dbt-pipeline/
├── dags/
│   └── sales_pipeline_test.py   # Main Airflow 3.4.1 DAG
├── Dockerfile                   # Official Airflow 3.4.1 + providers
├── docker-compose.yaml          # Airflow 3 services + Postgres + Key Vault config
├── requirements.txt             # Snowflake, dbt Cloud, FAB, and Azure providers
├── .env.example                 # Template for local environment variables
└── .gitignore                   # Excludes .env, logs/, __pycache__/
```

## Setup & Run Locally

### 1. Configure `.env`
Copy `.env.example` to `.env` and fill in your generated keys and Azure Service Principal credentials:
```powershell
Copy-Item .env.example .env
```
*(Never commit `.env` to Git.)*

### 2. Azure Key Vault Secrets
Store these two JSON secrets in your Azure Key Vault (using prefix `airflow-conn` and separator `-`):
- `airflow-conn-retail-snowflake` — Snowflake connection JSON (`conn_type`, `login`, `password`, `schema`, `extra`)
- `airflow-conn-dbt-cloud` — dbt Cloud connection JSON (`conn_type`, `login` = Account ID, `password` = Service Token, `host`)

### 3. Build & Start Airflow
```powershell
docker compose up --build -d
docker compose ps
```

### 4. Trigger the DAG
1. Open **http://localhost:8080** and sign in (`admin` / `admin`).
2. Unpause **`daily_sales_retail`**.
3. Click **Trigger** and optionally enter **`file_date`** (e.g. `20261207`); leave blank for today's IST date.

## Future Enhancements

- Event-driven ingestion using **Azure Blob Storage (External Stage) + Event Grid + Storage Queue + Snowpipe `AUTO_INGEST = TRUE`**.
- Key-pair (RSA) authentication for Snowflake service user.
- Failure alerting (Slack / Email callbacks).