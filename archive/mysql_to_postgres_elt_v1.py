from datetime import datetime, timedelta

import pandas as pd
from airflow.decorators import dag, task
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import inspect, text


MYSQL_CONN_ID = "mysql"
POSTGRES_CONN_ID = "postgres"
POSTGRES_SCHEMA = "staging"

TABLES_TO_LOAD = [
    "product_category_name_translation",
    "sellers",
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
    "order_reviews",
    "geolocation",
]

default_args = {
    "owner": "data_engineer",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


@dag(
    dag_id="step1_mysql_to_postgres_taskflow",
    default_args=default_args,
    description="Load Olist tables from MySQL to PostgreSQL staging schema",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["elt", "mysql", "postgres", "olist", "taskflow"],
)
def mysql_to_postgres_elt_pipeline():
    @task
    def extract_and_load_table(table_name: str):
        print(f"[{table_name}] Starting MySQL to PostgreSQL load...")

        mysql_hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
        postgres_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        mysql_engine = mysql_hook.get_sqlalchemy_engine()
        postgres_engine = postgres_hook.get_sqlalchemy_engine()

        print(f"[{table_name}] Reading data from MySQL...")
        df = pd.read_sql(f"SELECT * FROM `{table_name}`", con=mysql_engine)
        print(f"[{table_name}] Read {len(df)} rows from MySQL.")

        print(f"[{table_name}] Preparing PostgreSQL staging table...")
        with postgres_engine.begin() as conn:
            conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {POSTGRES_SCHEMA}"))
            if inspect(conn).has_table(table_name, schema=POSTGRES_SCHEMA):
                conn.execute(text(f'TRUNCATE TABLE {POSTGRES_SCHEMA}."{table_name}"'))

        print(f"[{table_name}] Writing data to PostgreSQL...")
        df.to_sql(
            name=table_name,
            con=postgres_engine,
            schema=POSTGRES_SCHEMA,
            if_exists="append",
            index=False,
        )
        print(f"[{table_name}] Finished loading to PostgreSQL.")

    extract_and_load_table.expand(table_name=TABLES_TO_LOAD)


dag_instance = mysql_to_postgres_elt_pipeline()
