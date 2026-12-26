from __future__ import annotations

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.providers.dbt.cloud.operators.dbt import DbtCloudRunJobOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.common.sql.sensors.sql import SqlSensor    
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.common.sql.operators.sql import (                   # tasks that run SQL
    SQLCheckOperator, SQLExecuteQueryOperator)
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
GOLD_TABLE = "RETAIL_GOLD.MART.FACT_SALES"

def _resolve_file_date(context: dict) -> str:
    """Use manual `file_date` param if provided, otherwise today's date in IST."""
    override = context["params"].get("file_date")
    if override:
        return str(override).strip()
    return pendulum.now(IST).strftime("%Y%m%d")

@dag(
    dag_id="daily_sales_retail",
    start_date=pendulum.datetime(2026, 12, 25, tz=IST),
    schedule=None,  # Manual trigger only
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": pendulum.duration(minutes=1),
    },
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
    finish = EmptyOperator(task_id="end")

    @task.sensor(
       poke_interval = 30, 
       mode = "reschedule",
       timeout = 600,
    )
    def wait_for_file(**context) -> bool:
        """Poll @RAW_STAGE/daily until sales_YYYYMMDD.csv appears."""
        file_date  = _resolve_file_date(context)
        target_name = f"sales_{file_date}.csv"
        sql_query = f"""LIST @{RAW_STAGE}/daily/ PATTERN = '.*sales_{file_date}.csv';"""
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        records = hook.get_records(sql_query)

        if records:
            print(f"""File Found - {target_name}: {records[0][0]}""")
            return True
        print(f'File Not Found Waiting for File: {target_name}')
        return False

    @task
    def snowpipe_refresh(**context):
        sql_query = f"""ALTER PIPE {PIPE_SALES} REFRESH;"""
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        hook.run(sql_query)
        file_date = _resolve_file_date(context)
        target_name = f"sales_{file_date}.csv"
        print(f"""Snowpipe {PIPE_SALES} refreshed for: {target_name}""" )
        return target_name

    wait_for_load = SqlSensor(
        task_id='wait_for_load',
        conn_id=SNOWFLAKE_CONN_ID,
        sql=f"""SELECT count(*) FROM {SALES_RAW} WhERE _SOURCE_FILE LIKE '%{{{{ti.xcom_pull(task_ids = 'snowpipe_refresh')}}}}%';""",
        poke_interval=30,
        mode='poke',
        timeout=600,
    )

    run_dbt_cloud = DbtCloudRunJobOperator(
        task_id='dbt_job_run',
        dbt_cloud_conn_id=DBT_CLOUD_CONN_ID,
        job_id=DBT_CLOUD_JOB_ID,
        wait_for_termination=True,
        check_interval=30,
        timeout=1800,
    )

    # 3. The stored procedure refreshes the daily summary table.
    refresh_summary = SQLExecuteQueryOperator(
        task_id="refresh_summary",
        conn_id=SNOWFLAKE_CONN_ID,
        sql="CALL RETAIL_GOLD.MART.SP_REFRESH_DAILY_SUMMARY()",
        autocommit=True,
    )

    # gold_quality_chk = SQLCheckOperator(
    #     task_id="gold_validation_chk",
    #     conn_id=SNOWFLAKE_CONN_ID,
    #     sql="""SELECT count(*)>0 FROM {GOLD_TABLE} WHERE SALE_DATE = TO_DATE('20261201', 'YYYYMMDD');"""
    # )

    @task
    def gold_quality_chk(**context)-> bool:
            file_date = _resolve_file_date(context)
            sql_query = f"""SELECT count(*)>0 FROM {GOLD_TABLE} WHERE SALE_DATE = TO_DATE('{file_date}', 'YYYYMMDD');"""
            hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
            records = hook.get_records(sql_query)[0][0]
            if records == False:
                raise AirflowFailException(f"No rows in {GOLD_TABLE} for {file_date}")

            print(f"Gold layer is refreshed for {file_date}")
            return True

    file_check = wait_for_file()
    pipe_run = snowpipe_refresh()
    gold_check = gold_quality_chk()

    start >> file_check >> pipe_run >> wait_for_load >> run_dbt_cloud >> refresh_summary >> gold_check >> finish

daily_sales_pipeline()
            

