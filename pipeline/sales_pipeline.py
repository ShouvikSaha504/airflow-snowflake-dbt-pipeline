from __future__ import annotations

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.providers.dbt.cloud.operators.dbt import DbtCloudRunJobOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Param, dag, task

IST = pendulum.timezone("Asia/Kolkata")

# Connection IDs (match Azure Key Vault secrets)
SNOWFLAKE_CONN_ID = "retail-snowflake"  # use "airflow-conn-retail-snowflake" if connections_prefix is ""
DBT_CLOUD_CONN_ID = "dbt-cloud"         # use "airflow-conn-dbt-cloud" if connections_prefix is ""
DBT_CLOUD_JOB_ID = 70506183150709

# Snowflake objects
RAW_STAGE = "RETAIL_BRONZE.RAW.RAW_STAGE"
PIPE_SALES = "RETAIL_BRONZE.RAW.PIPE_SALES"
SALES_RAW = "RETAIL_BRONZE.RAW.SALES_RAW"


def _resolve_file_date(context: dict) -> str:
    """Use manual `file_date` param if provided, otherwise today's date in IST."""
    override = context["params"].get("file_date")
    if override:
        return str(override).strip().replace("-", "").replace("/", "")
    return pendulum.now(IST).strftime("%Y%m%d")


@dag(
    dag_id="daily_sales_snowflake_dbt_cloud",
    start_date=pendulum.datetime(2026, 12, 25, tz=IST),
    schedule=None,  # Manual trigger only
    catchup=False,
    max_active_runs=1,
    params={
        "file_date": Param(
            default=None,
            type=["null", "string"],
            description="Optional YYYYMMDD override (e.g. 20261201). Leave blank for today (IST).",
        )
    },
    tags=["snowflake", "snowpipe", "dbt-cloud", "sales"],
)
def daily_sales_pipeline():

    start = EmptyOperator(task_id="start")

    @task.sensor(
        poke_interval=300,      # check every 5 minutes
        timeout=6 * 60 * 60,    # wait up to 6 hours
        mode="reschedule",
    )
    def wait_for_sales_file(**context) -> bool:
        """Poll @RAW_STAGE/daily until sales_YYYYMMDD.csv appears."""
        file_date = _resolve_file_date(context)
        target_name = f"sales_{file_date}.csv"
        sql = f"LIST @{RAW_STAGE}/daily PATTERN = '.*sales_{file_date}\\\\.csv$';"

        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        rows = hook.get_records(sql)
        if rows:
            print(f"Found {target_name}: {rows[0][0]}")
            return True
        print(f"{target_name} not found yet in @{RAW_STAGE}/daily. Waiting...")
        return False

    @task
    def refresh_pipe_sales(**context) -> str:
        """Trigger Snowpipe refresh for the staged sales file."""
        file_date = _resolve_file_date(context)
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        result = hook.get_records(f"ALTER PIPE {PIPE_SALES} REFRESH;")
        print(f"Refreshed {PIPE_SALES} for sales_{file_date}.csv: {result}")
        return file_date

    @task.sensor(
        poke_interval=30,
        timeout=15 * 60,
        mode="reschedule",
    )
    def wait_for_pipe_load(file_date: str) -> bool:
        """Wait until COPY_HISTORY confirms sales_YYYYMMDD.csv is LOADED into SALES_RAW."""
        target_name = f"sales_{file_date}.csv"
        sql = f"""
            SELECT FILE_NAME, STATUS, ROW_COUNT, FIRST_ERROR_MESSAGE
            FROM TABLE(
                INFORMATION_SCHEMA.COPY_HISTORY(
                    TABLE_NAME => '{SALES_RAW}',
                    START_TIME => DATEADD('DAY', -7, CURRENT_TIMESTAMP())
                )
            )
            WHERE FILE_NAME LIKE '%{target_name}'
            ORDER BY LAST_LOAD_TIME DESC
            LIMIT 1;
        """
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        rows = hook.get_records(sql)
        if not rows:
            print(f"{target_name} not yet visible in COPY_HISTORY.")
            return False

        file_name, status, row_count, error_msg = rows[0]
        print(f"COPY_HISTORY -> file={file_name}, status={status}, rows={row_count}")
        if status == "LOADED":
            return True
        if status == "LOAD_FAILED":
            raise AirflowFailException(f"Snowpipe failed on {file_name}: {error_msg}")
        return False

    trigger_dbt_cloud_job = DbtCloudRunJobOperator(
        task_id="trigger_dbt_cloud_job",
        dbt_cloud_conn_id=DBT_CLOUD_CONN_ID,
        job_id=DBT_CLOUD_JOB_ID,
        check_interval=30,
        timeout=3600,
        wait_for_termination=True,
    )

    end = EmptyOperator(task_id="end")

    found = wait_for_sales_file()
    file_date = refresh_pipe_sales()
    loaded = wait_for_pipe_load(file_date)

    start >> found >> file_date >> loaded >> trigger_dbt_cloud_job >> end


daily_sales_pipeline()