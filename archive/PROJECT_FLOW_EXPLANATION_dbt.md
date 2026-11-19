# Giai thich du an ELT voi Airflow, PostgreSQL va dbt

Tai lieu nay giai thich cac file chinh trong `dags/` va `include/`, dong thoi mo ta luong xu ly du lieu cua du an.

## 1. Tong quan du an

Du an nay xay dung pipeline ELT cho bo du lieu Olist:

1. Du lieu CSV duoc nap vao MySQL.
2. Airflow chay DAG step 1 de doc cac bang tu MySQL.
3. Airflow ghi du lieu raw sang PostgreSQL schema `staging`.
4. Airflow chay DAG step 2 de kich hoat dbt thong qua Astronomer Cosmos.
5. dbt transform du lieu tu `staging` thanh cac bang phan tich trong schema `warehouse`.

Mo hinh xu ly:

```text
CSV files
   -> MySQL database: olist
   -> Airflow DAG: step1_mysql_to_postgres_taskflow
   -> PostgreSQL schema: staging
   -> Airflow DAG: step2_dbt_transform_cosmos
   -> dbt staging views
   -> dbt marts tables
   -> PostgreSQL schema: warehouse
```

## 2. Folder `dags/`

Folder `dags/` chua cac DAG cua Airflow. Airflow se quet folder nay de hien thi pipeline tren UI.

### 2.1. `dags/mysql_to_postgres_elt.py`

File nay dinh nghia DAG:

```text
step1_mysql_to_postgres_taskflow
```

Chuc nang chinh:

- Ket noi toi MySQL bang Airflow connection `mysql`.
- Ket noi toi PostgreSQL bang Airflow connection `postgres`.
- Doc tung bang Olist tu MySQL bang Pandas.
- Ghi tung bang sang PostgreSQL schema `staging`.
- Su dung dynamic task mapping de tao task rieng cho tung bang trong danh sach `TABLES_TO_LOAD`.

Nhung import quan trong:

```python
import pandas as pd
from airflow.decorators import dag, task
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import inspect, text
```

Y nghia:

- `pandas`: doc du lieu SQL vao DataFrame va ghi DataFrame sang PostgreSQL.
- `dag`, `task`: dung TaskFlow API cua Airflow de viet DAG bang function Python.
- `MySqlHook`: lay connection MySQL tu Airflow.
- `PostgresHook`: lay connection PostgreSQL tu Airflow.
- `inspect`, `text`: dung SQLAlchemy de kiem tra bang ton tai va chay SQL truc tiep.

Cac bien cau hinh:

```python
MYSQL_CONN_ID = "mysql"
POSTGRES_CONN_ID = "postgres"
POSTGRES_SCHEMA = "staging"
```

Y nghia:

- DAG se tim Airflow connection co `conn_id` la `mysql` de doc du lieu nguon.
- DAG se tim Airflow connection co `conn_id` la `postgres` de ghi du lieu dich.
- Du lieu raw sau khi load se nam trong schema `staging` cua PostgreSQL.

Danh sach bang can load:

```python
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
```

Moi phan tu trong danh sach nay se tao ra mot mapped task rieng trong Airflow.

Phan dinh nghia DAG:

```python
@dag(
    dag_id="step1_mysql_to_postgres_taskflow",
    default_args=default_args,
    description="Load Olist tables from MySQL to PostgreSQL staging schema",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["elt", "mysql", "postgres", "olist", "taskflow"],
)
```

Y nghia:

- `dag_id`: ten DAG hien thi tren Airflow UI.
- `schedule=None`: DAG chi chay khi trigger thu cong.
- `start_date`: moc thoi gian bat dau hop le cua DAG.
- `catchup=False`: khong chay bu cac lich trong qua khu.
- `tags`: nhom DAG de de tim tren UI.

Task chinh:

```python
def extract_and_load_table(table_name: str):
```

Task nay nhan vao ten bang, sau do thuc hien 3 buoc:

1. Tao engine ket noi:

```python
mysql_hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
postgres_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

mysql_engine = mysql_hook.get_sqlalchemy_engine()
postgres_engine = postgres_hook.get_sqlalchemy_engine()
```

2. Doc du lieu tu MySQL:

```python
df = pd.read_sql(f"SELECT * FROM `{table_name}`", con=mysql_engine)
```

3. Ghi du lieu sang PostgreSQL:

```python
with postgres_engine.begin() as conn:
    conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {POSTGRES_SCHEMA}"))
    if inspect(conn).has_table(table_name, schema=POSTGRES_SCHEMA):
        conn.execute(text(f'TRUNCATE TABLE {POSTGRES_SCHEMA}."{table_name}"'))

df.to_sql(
    name=table_name,
    con=postgres_engine,
    schema=POSTGRES_SCHEMA,
    if_exists="append",
    index=False,
)
```

Diem quan trong:

- Code tao schema `staging` neu schema chua ton tai.
- Neu bang da ton tai thi dung `TRUNCATE` de xoa du lieu cu.
- Sau do dung `append` de nap du lieu moi.
- Khong dung `replace` vi `replace` se drop table. Khi dbt da tao view phu thuoc vao bang staging, drop table se gay loi `DependentObjectsStillExist`.

Dong nay kich hoat dynamic task mapping:

```python
extract_and_load_table.expand(table_name=TABLES_TO_LOAD)
```

Airflow se tao nhieu task con, moi task xu ly mot bang.

### 2.2. `dags/dbt_transform_dag.py`

File nay dinh nghia DAG:

```text
step2_dbt_transform_cosmos
```

Chuc nang chinh:

- Chay dbt project trong `include/dbt`.
- Su dung Astronomer Cosmos de bien cac dbt model thanh task trong Airflow.
- Ket noi PostgreSQL thong qua Airflow connection `postgres`.
- Ghi output cua dbt vao schema `warehouse`.

Cac import quan trong:

```python
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping
```

Y nghia:

- `DbtTaskGroup`: tao mot nhom task Airflow tu dbt project.
- `ProjectConfig`: chi duong dan toi dbt project.
- `ProfileConfig`: cau hinh dbt profile.
- `ExecutionConfig`: cau hinh cach goi dbt executable.
- `PostgresUserPasswordProfileMapping`: map Airflow Postgres connection thanh dbt profile.

Duong dan dbt project:

```python
DBT_PROJECT_PATH = f"{os.environ.get('AIRFLOW_HOME', '/usr/local/airflow')}/include/dbt"
```

Trong container Airflow, `AIRFLOW_HOME` thuong la `/usr/local/airflow`, nen dbt project se nam tai:

```text
/usr/local/airflow/include/dbt
```

Cau hinh profile cho Cosmos:

```python
profile_config = ProfileConfig(
    profile_name="olist_postgres",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="postgres",
        profile_args={"schema": "warehouse"},
    )
)
```

Y nghia:

- dbt profile ten `olist_postgres`.
- target chay la `dev`.
- Cosmos lay thong tin host, user, password, database tu Airflow connection `postgres`.
- dbt ghi model vao schema `warehouse`.

Task group chay dbt:

```python
transform_data = DbtTaskGroup(
    group_id="dbt_transform_models",
    project_config=ProjectConfig(DBT_PROJECT_PATH),
    profile_config=profile_config,
    execution_config=ExecutionConfig(dbt_executable_path="dbt"),
)
```

Khi DAG chay, Cosmos doc dbt project va tao task tu cac model dbt. Thu tu chay duoc quyet dinh bang dependency trong dbt, vi du model `dim_customers` phu thuoc `stg_customers` qua `ref('stg_customers')`.

### 2.3. `dags/exampledag.py`

Day la DAG mau duoc tao san boi Astronomer.

DAG chinh:

```text
example_astronauts
```

Chuc nang:

- Goi API `http://api.open-notify.org/astros.json` de lay danh sach phi hanh gia dang o ngoai khong gian.
- Neu API loi, dung du lieu hardcoded.
- In ra ten phi hanh gia va tau vu tru cua tung nguoi.

File nay khong phai pipeline Olist chinh. No chi la vi du mau ve TaskFlow API, XCom, Asset va dynamic task mapping.

Trong file nay con co mot khoi code cu da comment lai. Khoi code do tung la ban dau cua pipeline MySQL -> PostgreSQL bang `PythonOperator`, nhung hien khong duoc Airflow chay vi da comment.

## 3. Folder `include/`

Folder `include/` chua cac file phu tro cho Airflow, trong du an nay gom:

- SQL init schema cho PostgreSQL.
- dbt project dung de transform du lieu.

## 4. `include/postgres/init/`

### 4.1. `include/postgres/init/01_create_schemas.sql`

File nay duoc mount vao container PostgreSQL `de_psql` tai:

```text
/docker-entrypoint-initdb.d
```

No chay khi PostgreSQL container khoi tao database lan dau.

Noi dung:

```sql
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS warehouse;
```

Y nghia:

- `staging`: noi Airflow load du lieu raw tu MySQL sang.
- `warehouse`: noi dbt tao cac view staging va bang mart sau transform.

Luu y:

- File init chi chay khi PostgreSQL volume moi duoc tao.
- Neu volume `de_psql_data` da ton tai tu truoc, thay doi file nay se khong tu dong chay lai.

## 5. `include/dbt/`

Folder nay la mot dbt project.

### 5.1. `include/dbt/dbt_project.yml`

File cau hinh chinh cua dbt project.

Noi dung quan trong:

```yml
name: 'olist_dwh'
profile: 'olist_postgres'
model-paths: ["models"]
```

Y nghia:

- Ten project dbt la `olist_dwh`.
- dbt dung profile `olist_postgres`.
- dbt tim model trong folder `models`.

Cau hinh materialization:

```yml
models:
  olist_dwh:
    staging:
      +materialized: view
    marts:
      +materialized: table
```

Y nghia:

- Cac model trong `models/staging/` mac dinh duoc tao thanh view.
- Cac model trong `models/marts/` mac dinh duoc tao thanh table.

### 5.2. `include/dbt/profiles.yml`

File cau hinh ket noi dbt toi PostgreSQL.

Noi dung:

```yml
olist_postgres:
  target: dev
  outputs:
    dev:
      type: postgres
      threads: 4
      host: de_psql
      port: 5432
      user: admin
      password: admin
      dbname: postgres
      schema: warehouse
```

Y nghia:

- dbt ket noi toi PostgreSQL service `de_psql`.
- Cong trong Docker network la `5432`.
- Database la `postgres`.
- Output schema la `warehouse`.
- `threads: 4` cho phep dbt chay song song toi da 4 model neu dependency cho phep.

Khi chay qua Cosmos, thong tin profile co the duoc override tu Airflow connection `postgres`, nhung file nay van huu ich khi chay dbt truc tiep trong container.

## 6. `include/dbt/models/staging/`

Folder nay chua cac dbt staging model. Muc dich cua staging model la:

- Doc du lieu raw tu PostgreSQL schema `staging`.
- Chuan hoa ten cot, kieu du lieu, gia tri null, text.
- Tao layer trung gian cho marts.

Theo `dbt_project.yml`, cac model trong folder nay mac dinh la `view`.

### 6.1. `sources.yml`

File nay khai bao cac bang source dbt co the doc.

```yml
sources:
  - name: staging
    database: postgres
    schema: staging
    tables:
      - name: customers
      - name: orders
      - name: order_items
      - name: payments
      - name: products
      - name: sellers
      - name: order_reviews
      - name: geolocation
      - name: product_category_name_translation
```

Y nghia:

- Source name la `staging`.
- dbt se doc cac bang trong database `postgres`, schema `staging`.
- Cac model co the goi source bang cu phap:

```sql
{{ source('staging', 'customers') }}
```

### 6.2. `stg_customers.sql`

Chuc nang:

- Doc bang `staging.customers`.
- Lam sach thanh pho va bang/tieu bang cua khach hang.
- Xu ly null cho `customer_zip_code_prefix`.

Logic:

```sql
COALESCE(customer_zip_code_prefix, 0)
INITCAP(TRIM(COALESCE(customer_city, 'Unknown')))
UPPER(TRIM(COALESCE(customer_state, 'NA')))
```

Y nghia:

- Null zip code thanh `0`.
- Thanh pho duoc trim khoang trang va viet hoa chu cai dau.
- State duoc trim va viet hoa toan bo.

### 6.3. `stg_orders.sql`

Chuc nang:

- Doc bang `staging.orders`.
- Chuan hoa trang thai don hang.
- Neu `order_approved_at` bi null thi lay `order_purchase_timestamp`.

Logic quan trong:

```sql
COALESCE(order_status, 'unknown') AS order_status
COALESCE(order_approved_at, order_purchase_timestamp) AS order_approved_at
```

### 6.4. `stg_order_items.sql`

Chuc nang:

- Doc bang `staging.order_items`.
- Giu cac thong tin item cua don hang: product, seller, ngay gioi han shipping, gia va phi van chuyen.

File nay chua transform phuc tap, chu yeu tao staging view de cac fact model dung lai.

### 6.5. `stg_payments.sql`

Chuc nang:

- Doc bang `staging.payments`.
- Giu thong tin thanh toan theo don hang.

Cot quan trong:

- `order_id`
- `payment_sequential`
- `payment_type`
- `payment_installments`
- `payment_value`

### 6.6. `stg_products.sql`

Chuc nang:

- Doc bang `staging.products`.
- Xu ly null cho category va cac thuoc tinh san pham.

Logic:

```sql
COALESCE(product_category_name, 'unknown')
COALESCE(product_weight_g, 0)
COALESCE(product_length_cm, 0)
COALESCE(product_height_cm, 0)
COALESCE(product_width_cm, 0)
```

Y nghia:

- Neu san pham thieu category thi gan `unknown`.
- Neu thieu kich thuoc/khoi luong thi gan `0`.

### 6.7. `stg_sellers.sql`

Chuc nang:

- Doc bang `staging.sellers`.
- Lam sach city/state cua seller.
- Xu ly null cho zip code.

Logic tuong tu `stg_customers.sql`.

### 6.8. `stg_reviews.sql`

Chuc nang:

- Doc bang `staging.order_reviews`.
- Giu thong tin review cua don hang.

Cot quan trong:

- `review_id`
- `order_id`
- `review_score`
- `review_comment_title`
- `review_comment_message`
- `review_creation_date`
- `review_answer_timestamp`

### 6.9. `stg_category_translation.sql`

Chuc nang:

- Doc bang `staging.product_category_name_translation`.
- Tao view mapping category tieng Bo Dao Nha sang tieng Anh.

Model nay duoc `dim_products.sql` dung de bo sung ten category tieng Anh.

## 7. `include/dbt/models/marts/`

Folder nay chua cac model phan tich cuoi. Theo `dbt_project.yml`, cac model trong folder nay mac dinh la `table`.

Muc tieu:

- Tao cac bang dimension de mo ta entity.
- Tao cac bang fact de phan tich giao dich/don hang.

### 7.1. `dim_customers.sql`

Chuc nang:

- Tao bang dimension khach hang.
- Lay du lieu tu `ref('stg_customers')`.

Cot output:

- `customer_id`
- `customer_unique_id`
- `customer_city`
- `customer_state`

### 7.2. `dim_products.sql`

Chuc nang:

- Tao bang dimension san pham.
- Lay du lieu tu `stg_products`.
- Join voi `stg_category_translation` de lay category tieng Anh.

Logic quan trong:

```sql
COALESCE(t.product_category_name_english, p.product_category_name, 'unknown') AS category_name_en
```

Y nghia:

- Uu tien category tieng Anh.
- Neu khong co ban dich thi dung category goc.
- Neu ca hai deu null thi gan `unknown`.

### 7.3. `dim_sellers.sql`

Chuc nang:

- Tao bang dimension seller.
- Lay du lieu tu `stg_sellers`.

Cot output:

- `seller_id`
- `seller_zip_code_prefix`
- `seller_city`
- `seller_state`

### 7.4. `dim_date.sql`

Chuc nang:

- Tao bang dimension ngay.
- Sinh day ngay tu `2016-01-01` trong 3001 ngay.

Logic:

```sql
DATE '2016-01-01' + (n || ' days')::interval AS date_day
FROM generate_series(0, 3000) n
```

Output:

- `date_id`
- `year`
- `month`
- `day`
- `quarter`
- `day_of_week`

Bang nay huu ich cho bao cao theo ngay, thang, quy, nam.

### 7.5. `fact_orders.sql`

Chuc nang:

- Tao fact table cap don hang.
- Lay don hang tu `stg_orders`.
- Tong hop payment tu `stg_payments`.
- Tong hop review tu `stg_reviews`.
- Tinh metric giao tre.

Logic tinh giao tre:

```sql
(o.order_delivered_customer_date - o.order_estimated_delivery_date) AS delivery_delay_days
```

Logic tao flag tre:

```sql
CASE 
    WHEN o.order_delivered_customer_date > o.order_estimated_delivery_date THEN TRUE 
    ELSE FALSE 
END AS is_late_delivery
```

Logic tong hop thanh toan:

```sql
SELECT order_id, SUM(payment_value) AS total_payment_value
FROM {{ ref('stg_payments') }}
GROUP BY order_id
```

Logic tong hop review:

```sql
SELECT order_id, AVG(review_score) AS average_review_score
FROM {{ ref('stg_reviews') }}
GROUP BY order_id
```

### 7.6. `fact_order_items.sql`

Chuc nang:

- Tao fact table cap item trong don hang.
- Lay item tu `stg_order_items`.
- Join voi `stg_orders` de lay `customer_id` va `order_purchase_timestamp`.
- Tinh tong gia tri item.

Logic:

```sql
(oi.price + oi.freight_value) AS total_item_value
```

Y nghia:

- `total_item_value` = gia san pham + phi van chuyen.

## 8. Luong xu ly chi tiet

### Buoc 1. Khoi dong moi truong

Chay:

```bash
astro dev start
```

Lenh nay khoi dong Airflow local bang Astronomer. Theo `docker-compose.override.yml`, du an co them PostgreSQL `de_psql` de lam data warehouse.

### Buoc 2. Nap CSV vao MySQL

Du lieu CSV trong folder `dataset/` duoc nap vao MySQL bang cac script trong `load_dataset_into_mysql/` va cac lenh trong `makefile`.

Chay:

```bash
make mysql_setup
```

Ket qua mong doi:

- Database MySQL `olist` co cac bang Olist.
- Cac bang co du lieu tu CSV.

### Buoc 3. Chay DAG step 1

Tren Airflow UI, trigger:

```text
step1_mysql_to_postgres_taskflow
```

DAG nay:

1. Doc bang tu MySQL.
2. Tao schema `staging` trong PostgreSQL neu chua co.
3. Neu bang staging da ton tai, truncate du lieu cu.
4. Append du lieu moi vao bang staging.

Ket qua:

```text
PostgreSQL
  staging.customers
  staging.orders
  staging.order_items
  staging.payments
  staging.products
  staging.sellers
  staging.order_reviews
  staging.geolocation
  staging.product_category_name_translation
```

### Buoc 4. Chay DAG step 2

Tren Airflow UI, trigger:

```text
step2_dbt_transform_cosmos
```

DAG nay dung Cosmos de chay dbt project trong `include/dbt`.

dbt se:

1. Doc source tu `staging`.
2. Tao staging views.
3. Tao marts tables.

Ket qua:

```text
PostgreSQL
  warehouse.stg_customers
  warehouse.stg_orders
  warehouse.stg_order_items
  warehouse.stg_payments
  warehouse.stg_products
  warehouse.stg_sellers
  warehouse.stg_reviews
  warehouse.stg_category_translation
  warehouse.dim_customers
  warehouse.dim_products
  warehouse.dim_sellers
  warehouse.dim_date
  warehouse.fact_orders
  warehouse.fact_order_items
```

## 9. Quan he phu thuoc dbt

dbt biet thu tu chay thong qua:

```sql
{{ source(...) }}
{{ ref(...) }}
```

Vi du:

```sql
FROM {{ source('staging', 'customers') }}
```

Nghia la model doc tu bang raw `staging.customers`.

Vi du:

```sql
FROM {{ ref('stg_customers') }}
```

Nghia la model phu thuoc vao model dbt `stg_customers`.

Mot so dependency chinh:

```text
staging.customers -> stg_customers -> dim_customers
staging.products -> stg_products -> dim_products
staging.product_category_name_translation -> stg_category_translation -> dim_products
staging.orders -> stg_orders -> fact_orders
staging.payments -> stg_payments -> fact_orders
staging.order_reviews -> stg_reviews -> fact_orders
staging.order_items -> stg_order_items -> fact_order_items
staging.orders -> stg_orders -> fact_order_items
```

## 10. Ghi chu van hanh

- Chay `step1_mysql_to_postgres_taskflow` truoc, sau do moi chay `step2_dbt_transform_cosmos`.
- Khi chay lai step 1, DAG dung `TRUNCATE` thay vi `DROP TABLE`, nen khong lam hong cac view dbt da tao.
- Neu thay doi file `include/postgres/init/01_create_schemas.sql` sau khi Postgres volume da ton tai, thay doi co the khong tu chay lai.
- `exampledag.py` chi la DAG mau, khong nam trong luong ELT Olist chinh.
- Cac staging model hien duoc materialize thanh view, cac marts model duoc materialize thanh table.

