from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

import pandas as pd
import psycopg2

CSV_PATH = "/opt/airflow/dags/data/olist_orders_dataset.csv"

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

def to_datetime_or_none(value):
    if pd.isna(value):
        return None
    return value

def create_orders_table():
    conn = psycopg2.connect(
        host="postgres",
        database="airflow",
        user="airflow",
        password="airflow",
        port=5432,
    )
    conn.autocommit = True

    create_table_sql = """
    CREATE TABLE IF NOT EXISTS olist_orders (
        order_id VARCHAR(50) PRIMARY KEY,
        customer_id VARCHAR(50) NOT NULL,
        order_status VARCHAR(20),
        order_purchase_timestamp TIMESTAMP,
        order_approved_at TIMESTAMP,
        order_delivered_carrier_date TIMESTAMP,
        order_delivered_customer_date TIMESTAMP,
        order_estimated_delivery_date TIMESTAMP
    );

    CREATE INDEX IF NOT EXISTS idx_orders_purchase_date
    ON olist_orders (order_purchase_timestamp);
    """

    with conn.cursor() as cur:
        cur.execute(create_table_sql)

    conn.close()
    print("olist_orders table is ready.")

def load_orders_to_postgres(**context):
    execution_date = context["execution_date"]
    target_date = execution_date.date()
    print(f"Loading orders for date: {target_date}")

    df = pd.read_csv(
        CSV_PATH, 
        parse_dates=[
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        ]
    )
   
    daily_df = df[
        df["order_purchase_timestamp"].dt.date == target_date
    ]

    print(f"Rows for {target_date}: {len(daily_df)}")

    if daily_df.empty:
        print("No data to load for this date.")
        return
   
    conn = psycopg2.connect(
        host="postgres",
        database="airflow",
        user="airflow",
        password="airflow",
        port=5432,
    )

    conn.autocommit = True

    insert_sql = """
    INSERT INTO olist_orders (
        order_id,
        customer_id,
        order_status,
        order_purchase_timestamp,
        order_approved_at,
        order_delivered_carrier_date,
        order_delivered_customer_date,
        order_estimated_delivery_date
    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
    ON CONFLICT (order_id)
    DO UPDATE SET
        order_status = EXCLUDED.order_status,
        order_approved_at = EXCLUDED.order_approved_at,
        order_delivered_carrier_date = EXCLUDED.order_delivered_carrier_date,
        order_delivered_customer_date = EXCLUDED.order_delivered_customer_date,
        order_estimated_delivery_date = EXCLUDED.order_estimated_delivery_date;
    """

    with conn.cursor() as cur:
        for row in daily_df.itertuples(index=False):
            cur.execute(insert_sql, (
                row.order_id,
                row.customer_id,
                row.order_status,
                to_datetime_or_none(row.order_approved_at),
                to_datetime_or_none(row.order_delivered_carrier_date),
                to_datetime_or_none(row.order_purchase_timestamp),
                to_datetime_or_none(row.order_delivered_customer_date),
                to_datetime_or_none(row.order_estimated_delivery_date)
            ))

    conn.close()
    print(f"Loaded {len(daily_df)} rows into olist_orders table.")


with DAG(
    dag_id="olist_orders_backfill",
    start_date=datetime(2017, 1, 1),
    end_date=datetime(2017, 1, 31),
    schedule="@daily",
    catchup=True,  # ⭐ 핵심
    default_args=default_args,
    tags=["backfill", "olist", "postgres"],
) as dag:
    
    create_table = PythonOperator(
        task_id="create_olist_orders_table",
        python_callable=create_orders_table,
    )

    load_task = PythonOperator(
        task_id="load_orders",
        python_callable=load_orders_to_postgres,
    )

    create_table >> load_task