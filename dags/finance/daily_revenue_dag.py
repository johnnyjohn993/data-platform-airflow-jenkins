import os
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task
from custom_operators.row_count_operator import RowCountCheckOperator
from include.utils.transforms import clean_and_calculate_net

TARGET_SCHEMA = os.getenv("AIRFLOW_VAR_TARGET_SCHEMA", "analytics_dev")
MIN_ROWS = int(os.getenv("AIRFLOW_VAR_MIN_EXPECTED_ROWS", "1"))
WAREHOUSE_DB = f"/tmp/{TARGET_SCHEMA}_warehouse.db"
SQL_PATH = (
        Path(__file__).resolve().parents[2] / "include" / "sql" / "aggregate_revenue.sql"
)

default_args = {
    "owner": "finance-data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="daily_revenue_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["finance", "revenue"],
)
def daily_revenue_pipeline():
    @task
    def extract_transform_load():
        raw_orders = [
            {"order_id": 101, "order_date": "2026-01-01", "gross_amount": 250.00},
            {"order_id": 102, "order_date": "2026-01-01", "gross_amount": 150.00},
            {"order_id": 103, "order_date": "2026-01-02", "gross_amount": -40.00},
            {"order_id": 104, "order_date": "2026-01-02", "gross_amount": 500.00},
        ]

        cleaned_rows = clean_and_calculate_net(raw_orders, tax_rate=0.12)
        sql_script = SQL_PATH.read_text().format(target_schema=TARGET_SCHEMA)

        with sqlite3.connect(WAREHOUSE_DB) as conn:
            conn.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {TARGET_SCHEMA}_raw_orders (
                    order_id INTEGER PRIMARY KEY,
                    order_date TEXT,
                    net_amount REAL
                )
                """
            )
            conn.executemany(
                f"""
                INSERT OR REPLACE INTO {TARGET_SCHEMA}_raw_orders (
                    order_id, order_date, net_amount
                )
                VALUES (:order_id, :order_date, :net_amount)
                """,
                cleaned_rows,
            )
            conn.executescript(sql_script)

    check_quality = RowCountCheckOperator(
        task_id="verify_daily_revenue_rows",
        db_path=WAREHOUSE_DB,
        table_name=f"{TARGET_SCHEMA}_daily_revenue",
        min_rows=MIN_ROWS,
    )

    extract_transform_load() >> check_quality


daily_revenue_pipeline()