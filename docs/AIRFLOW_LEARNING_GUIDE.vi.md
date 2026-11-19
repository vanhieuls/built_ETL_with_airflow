# Học Apache Airflow qua một pipeline ELT end-to-end

> 🇬🇧 English version: [AIRFLOW_LEARNING_GUIDE.md](AIRFLOW_LEARNING_GUIDE.md)

Dự án này là một khóa học thực hành về **Apache Airflow 3** (Astro Runtime 3.2,
Airflow 3.2.2). Nó chuyển bộ dữ liệu thương mại điện tử Brazil **Olist** từ
container **MySQL** có sẵn của bạn sang một data warehouse **PostgreSQL**. Trong
quá trình đó, bạn sẽ đi qua khoảng 40 khái niệm của Airflow, mỗi DAG (được đánh
số) là một bài học.

> dbt đã được gỡ bỏ có chủ đích để bạn nắm vững phần orchestration trước. Dự án
> dbt cũ được giữ trong `archive/dbt/`. Các model của nó được viết lại bằng SQL
> thuần trong `include/sql/warehouse/`.

---

## Mục lục

1. [Kiến trúc](#1-kien-truc)
2. [Cấu trúc thư mục](#2-cau-truc-thu-muc)
3. [Cài đặt từng bước](#3-cai-dat-tung-buoc)
4. [Airflow kết nối tới `mysql-8.0.36` như thế nào](#4-ket-noi-mysql)
5. [Lộ trình học: các DAG theo thứ tự](#5-lo-trinh-hoc)
6. [Tra cứu khái niệm (mỗi khái niệm nằm ở đâu)](#6-tra-cuu-khai-niem)
7. [Những "bẫy" của Airflow 3 mà dự án đã gặp (và đã sửa)](#7-bay-airflow-3)
8. [Các lệnh dùng hằng ngày](#8-lenh-hang-ngay)
9. [Xử lý sự cố](#9-xu-ly-su-co)
10. [Bài tập nâng cao](#10-bai-tap-nang-cao)

---

<a id="1-kien-truc"></a>

## 1. Kiến trúc

### Container và network

```
                          ┌──────────────── Docker Desktop ─────────────────────────────────────────┐
                          │                                                                          │
 máy của bạn              │   network: build-elt-with-airflow_94b97f_airflow  (do Astro tạo)         │
 ───────────              │   ┌────────────────────────────────────────────────────────────────┐    │
 http://localhost:8080 ───┼──►│ api-server  (UI + REST + execution API)                         │    │
                          │   │ scheduler   (lập lịch VÀ chạy task: LocalExecutor)             │    │
                          │   │ dag-processor (parse các file dags/*.py)                       │    │
                          │   │ triggerer   (chạy deferrable sensor, deadline callback)        │    │
                          │   │ postgres    (METADATA DB của Airflow - không phải dữ liệu!) :5432│  │
 localhost:5433 ──────────┼──►│ de_psql     (WAREHOUSE: staging/warehouse/audit)  :5432        │    │
                          │   └───────┬────────────────────────────────────────────────────────┘    │
                          │           │ scheduler, dag-processor, triggerer, api-server CŨNG được   │
                          │           │ gắn vào external network bên dưới                            │
                          │   network: elt_mysql_net  (external, bạn tạo một lần)                   │
                          │   ┌───────┴────────────────────────────────────────────────────────┐    │
 localhost:3306 ──────────┼──►│ mysql-8.0.36  (container CÓ SẴN của bạn, database `olist`)      │    │
                          │   └────────────────────────────────────────────────────────────────┘    │
                          └──────────────────────────────────────────────────────────────────────────┘
```

### Luồng dữ liệu (ELT)

```
 File CSV (dataset/)
     │  một lần: scripts/setup.ps1 mysql_setup  (MySQL của bạn đã có dữ liệu)
     ▼
 MySQL  olist.*            ── E + L ──►  Postgres  staging.*          ── T ──►  Postgres  warehouse.*
 (9 bảng OLTP)              DAG 02 (full)   (bản sao thô 1:1)           DAG 04     dim_customers, dim_products,
                            DAG 03 (daily)  staging.order_lines_incremental          dim_sellers, dim_date,
                                                                                    fact_orders, fact_order_items,
 include/landing/*.csv  ── DAG 06 ──►  staging.landing_reviews                     daily_sales (DAG 03),
                                                                                    state_sales_report (DAG 07)
                         mọi DAG đều ghi metadata ──►  audit.load_history / data_quality_results / alerts
```

### Các DAG liên kết với nhau thế nào

```
                     ┌──────────── Asset: staging_olist ───────────┐     ┌── Asset: warehouse_core ──┐
 09_master_orchestrator ─trigger─► 02_el_full_refresh ──────────────┴──► 04_transform_warehouse ─────┴──► 05_data_quality
   (cron 02:00)        (TriggerDagRunOperator)                              (schedule = asset)            (schedule = asset)
          ▲                                                                                                    │
          └──────────── @task.sensor poll audit.dq_runs (theo correlation id) ◄────────────────────────┘

 03_incremental_orders  (interval theo ngày, backfill)  ──► Asset: warehouse_daily_sales
 06_file_ingestion      (hằng giờ, FileSensor deferrable) ──► Asset: staging_landing_reviews
 06_simulate_partner_drop, 01, 07, 08: các DAG "sân chơi" chạy thủ công
```

---

<a id="2-cau-truc-thu-muc"></a>

## 2. Cấu trúc thư mục

```
build-ELT-with-airflow/
├── dags/                              # mỗi file = một bài học (01 … 09)
│   ├── 01_taskflow_fundamentals.py
│   ├── 02_el_full_refresh.py
│   ├── 03_incremental_orders.py
│   ├── 04_transform_warehouse.py
│   ├── 05_data_quality.py
│   ├── 06_file_ingestion.py           # 2 DAG: ingestion + giả lập đối tác thả file
│   ├── 07_dynamic_mapping_patterns.py
│   ├── 08_reliability_and_alerting.py
│   └── 09_master_orchestrator.py
├── include/
│   ├── elt_toolkit/                   # thư viện dùng chung CỦA BẠN (import: include.elt_toolkit…)
│   │   ├── config.py                  #   conn id, pool, schema, danh mục bảng
│   │   ├── assets.py                  #   định nghĩa Asset (data-aware scheduling)
│   │   ├── defaults.py                #   default_args dùng chung
│   │   ├── hooks/warehouse.py         #   CUSTOM HOOK  (kế thừa PostgresHook)
│   │   ├── operators/mysql_to_postgres.py  # CUSTOM OPERATOR
│   │   ├── sensors/mysql_table_ready.py    # CUSTOM SENSOR
│   │   └── notifiers.py               #   CUSTOM NOTIFIER + deadline callback
│   ├── sql/
│   │   ├── setup/create_warehouse.sql # DDL idempotent (schema + bảng audit)
│   │   ├── warehouse/*.sql            # dim & fact (build-then-swap)
│   │   └── incremental/*.sql          # extract theo cửa sổ thời gian + UPSERT
│   ├── landing/                       # vùng thả file cho DAG 06 (archive/, rejected/)
│   └── postgres/init/                 # chạy khi volume de_psql được tạo lần đầu
├── plugins/README.md                  # cái gì nên (và không nên) đặt trong plugins/
├── tests/                             # astro dev pytest
│   ├── dags/test_dag_integrity.py
│   └── unit/test_toolkit.py
├── dataset/ + load_dataset_into_mysql/  # CSV + script DDL/LOAD cho MySQL (seed một lần)
├── scripts/setup.ps1                  # công cụ hỗ trợ cho Windows (= makefile)
├── makefile                           # công cụ hỗ trợ cho Git Bash/WSL/macOS/Linux
├── docker-compose.override.yml        # de_psql + external network tới MySQL
├── airflow_settings.yaml              # connection / pool / variable local (gitignored)
├── airflow_settings.example.yaml      # bản mẫu (được commit) của file trên
├── .env / .env.example                # biến môi trường truyền vào mọi container
├── Dockerfile                         # FROM astro runtime 3.2
├── requirements.txt                   # provider mysql + postgres, pandas
└── archive/                           # dự án dbt cũ + phiên bản đầu của DAG EL
```

---

<a id="3-cai-dat-tung-buoc"></a>

## 3. Cài đặt từng bước

### 3.0 Yêu cầu

| Công cụ | Cách kiểm tra |
|---|---|
| Docker Desktop (đang chạy) | `docker info` phải in ra server version |
| Astro CLI ≥ 1.40 | `astro version` |
| Container MySQL `mysql-8.0.36` có database `olist` | `docker ps -a --filter name=mysql-8.0.36` |

### 3.1 Vì sao không có file `docker-compose.yml`

Đây là một dự án **Astro CLI**. Lệnh `astro dev start` tự sinh file compose cho
Airflow trong bộ nhớ: các service `postgres`, `db-migration`, `scheduler`,
`dag-processor`, `api-server`, `triggerer` và network `airflow`. Nó đặt tên
compose project là `<tên thư mục>_<hash>`, chính là
`build-elt-with-airflow_94b97f` của bạn.

Sau đó nó **gộp `docker-compose.override.yml` lên trên**. File override là file
compose duy nhất bạn tự viết. Nó thêm warehouse `de_psql` và gắn Airflow vào
network của MySQL. Không có gì bị mất cả; phần Airflow đơn giản là không bao giờ
được ghi ra đĩa.

### 3.2 Tạo network dùng chung và gắn MySQL vào (một lần)

PowerShell (không cần `make`):

```bash
.\scripts\setup.ps1 network
```

Thực chất lệnh này chạy:

```bash
docker start mysql-8.0.36
docker network create elt_mysql_net
docker network connect elt_mysql_net mysql-8.0.36
```

`docker network connect` là **vĩnh viễn**: MySQL vẫn nằm trong network đó sau
khi khởi động lại. Nó cũng vẫn ở các network khác (`bridge`,
`movie-ticket_booking_app`), nên các dự án khác của bạn không bị ảnh hưởng.

### 3.3 File môi trường và file settings

```bash
copy .env.example .env
copy airflow_settings.example.yaml airflow_settings.yaml
```

(Cả hai đã có sẵn trên máy bạn. Các lệnh này dành cho khi clone mới.)

`airflow_settings.yaml` tạo ra khi khởi động:

| Loại | Id | Giá trị |
|---|---|---|
| Connection | `mysql_olist` | `mysql://root:***@mysql-8.0.36:3306/olist` |
| Connection | `postgres_dwh` | `postgres://admin:***@de_psql:5432/postgres` |
| Connection | `fs_landing` | filesystem, path `/usr/local/airflow/include/landing` |
| Pool | `mysql_extract_pool` | 2 slot |
| Pool | `postgres_load_pool` | 4 slot |
| Variable | `olist_elt_config` | `{"chunk_size": 50000, …}` |

### 3.4 (Chỉ khi `olist` trống) nạp dữ liệu vào MySQL

Database `olist` của bạn đã có dữ liệu (khoảng 99k đơn hàng, 1 triệu dòng
geolocation). Để dựng lại từ `dataset/`, chạy lệnh dưới đây. Lệnh này sẽ **xóa**
`olist` trước.

```bash
.\scripts\setup.ps1 mysql_setup
```

### 3.5 Khởi động Airflow

```bash
astro dev start
```

Lần đầu sẽ build image (khoảng 2–4 phút). Sau đó:

| Cái gì | Ở đâu | Thông tin đăng nhập |
|---|---|---|
| Airflow UI | http://localhost:8080 | không cần (SimpleAuthManager, local thì ai cũng là admin) |
| Warehouse (DBeaver/psql) | `localhost:5433`, db `postgres` | `admin` / `admin` |
| MySQL (giữ nguyên) | `localhost:3306`, db `olist` | `root` / `root` |
| Metadata DB của Airflow | `localhost:5432` | `postgres` / `postgres` (chỉ để tò mò xem) |

### 3.6 Kiểm tra

1. **UI → Admin → Connections**: có `mysql_olist`, `postgres_dwh` và `fs_landing`.
2. Trigger **`01_taskflow_fundamentals`**. Log của `list_source_tables` phải in
   `Found 9 tables in MySQL`. Điều đó chứng minh đường mạng tới `mysql-8.0.36`
   hoạt động.
3. Chạy test: `astro dev pytest` (24 test).

### 3.7 Bật/tắt hằng ngày

```bash
astro dev stop
astro dev start
astro dev restart
astro dev kill
```

- `astro dev stop` giữ nguyên toàn bộ dữ liệu.
- `astro dev restart` build lại image, ví dụ sau khi sửa `requirements.txt`.
- `astro dev kill` **xóa** metadata DB và volume `de_psql`.

`mysql-8.0.36` không bao giờ bị lệnh `astro` nào động tới, vì nó không thuộc
compose project.

---

<a id="4-ket-noi-mysql"></a>

## 4. Airflow kết nối tới `mysql-8.0.36` như thế nào

**Vấn đề.** Các container ở những network khác nhau không thấy nhau. Astro đặt
Airflow vào network riêng của nó, còn MySQL của bạn nằm ở `bridge` và
`movie-ticket_booking_app`.

**Các phương án đã cân nhắc:**

| Phương án | Kết luận |
|---|---|
| Thêm service `mysql` vào compose | ❌ không được phép: dữ liệu của bạn đã nằm trong `mysql-8.0.36` |
| `host.docker.internal:3306` (đi ra máy host rồi vào lại qua port đã publish) | chạy được trên Docker Desktop, nhưng phụ thuộc port đã publish và không dùng được trên Linux |
| Tham gia network `movie-ticket_booking_app` của MySQL | gắn chặt dự án này vào vòng đời compose của một dự án khác |
| **External network riêng `elt_mysql_net`** | ✅ được chọn: rõ ràng, bền vững, do dự án này quản lý |

**Cách nối dây:**

1. `elt_mysql_net` là một user-defined bridge network. Loại network này có sẵn
   **DNS** nội bộ, nên container có thể phân giải `mysql-8.0.36` theo tên.
   Network mặc định `bridge` không có DNS, đó là lý do không dùng lại được nó.
2. `docker-compose.override.yml` khai báo nó là `external: true`. Compose không
   bao giờ tạo hay xóa nó, và `astro dev kill` cũng để yên.
3. Danh sách network được gộp giữa file do Astro sinh và file override, nên
   `scheduler`, `dag-processor`, `triggerer` và `api-server` nằm trên **cả hai**
   network `airflow` và `elt_mysql_net`.
4. Connection dùng port **trong container** là `3306` và host `mysql-8.0.36`.
   (Port publish ra máy host không liên quan khi ở trong Docker.)
5. `de_psql` giờ cũng ở trên network `airflow`, nên connection của nó là
   `de_psql:5432`. Trước đây nó nằm ở một network `_default` riêng và phải đi
   qua `host.docker.internal:5433`.

Tự kiểm tra:

```bash
docker inspect mysql-8.0.36 --format '{{range $k,$v := .NetworkSettings.Networks}}{{$k}} {{end}}'
docker exec build-elt-with-airflow_94b97f-scheduler-1 getent hosts mysql-8.0.36
```

---

<a id="5-lo-trinh-hoc"></a>

## 5. Lộ trình học: các DAG theo thứ tự

Mỗi DAG đều có `doc_md`. Mở một DAG trên UI và bấm **Docs** để xem bảng khái
niệm của nó. Thứ tự nên học:

### 01 · `01_taskflow_fundamentals` (chạy thủ công)

Bộ từ vựng cơ bản của Airflow.

```
say_hello ─► list_source_tables ─► count_rows ─► summarize ─► report ─► pull_xcom_with_jinja
    └─► inspect_context, read_variable
```

- **TaskFlow** `@dag` / `@task`. Giá trị trả về của một hàm là một **XCom**.
  Truyền nó cho task khác sẽ tạo ra cả dependency *lẫn* việc pull XCom.
- `multiple_outputs=True` tạo một XCom cho mỗi key của dict (`summary["total_rows"]`).
- Một **BashOperator** kiểu cổ điển với **Jinja** (`{{ params.greeting }}`,
  `{{ run_id }}`, `{{ ds }}`, `{{ var.json… }}`).
- `@task.bash`, `get_current_context()`, `chain()`.
- **Params** hiển thị thành form trong *Trigger → Trigger DAG w/ config*.

**Thử:** trigger với `big_table_threshold = 500000`. Sau đó mở tab **XCom** của
`summarize`.

### 02 · `02_el_full_refresh` (thủ công / do DAG 09 gọi)

Phần **E+L** của ELT, xây bằng chính các component của bạn.

```
wait_for_source_tables ─► bootstrap_warehouse ─► plan_loads ─► load_table [×9, mapped] ─► publish_staging
 (custom sensor,                                                (custom operator,           (outlet: Asset
  chế độ reschedule)                                             pool = 2 slot)              staging_olist)
```

- **Custom sensor** `MySqlTableReadySensor`, `mode="reschedule"`.
- **Custom operator** `MySqlToPostgresOperator`:
  - stream dữ liệu MySQL theo từng chunk qua server-side cursor
  - chuẩn hóa kiểu dữ liệu
  - ghi bằng lệnh PostgreSQL `COPY`
  - trả về một dict nhỏ, trở thành XCom
- **Custom hook** `WarehouseHook(PostgresHook)`: `ensure_schemas`,
  `load_dataframe_copy`, `swap_table`, `delete_insert`, `record_load`.
- **Dynamic task mapping**: `partial(...).expand_kwargs(plan)`, kèm
  `map_index_template` để các instance hiển thị là `orders`, `geolocation`… trên UI.
- **Pool** `mysql_extract_pool` (2): mỗi lúc chỉ extract 2 bảng.
- **Retry** với exponential backoff.
- **Idempotency**: build-then-swap. Mỗi bảng được nạp vào `<t>__tmp`, rồi `DROP`
  + `RENAME` diễn ra trong một transaction. Nếu lỗi, bảng tmp bị xóa và dữ liệu
  cũ vẫn nguyên vẹn.
- **Asset producer** với metadata `outlet_events[...].extra`.

**Thử:**
- Trigger với `{"tables": ["sellers", "products"]}`.
- Chỉnh pool còn 1 slot và quan sát các lượt load xếp hàng.

### 03 · `03_incremental_orders` (interval theo ngày / backfill)

Xử lý incremental và **chạy lại dữ liệu lịch sử**.

```
source_has_orders (short_circuit) ─► extract_order_lines (delete+insert của ngày đó) ─► upsert_daily_sales (ON CONFLICT)
```

- `CronDataIntervalTimetable`: mỗi run sở hữu cửa sổ
  `[data_interval_start, data_interval_end)`. Xem bẫy #1 ở mục 7.
- Hai pattern idempotency: **delete + insert** một lát dữ liệu, và **UPSERT**.
- `@task.short_circuit` bỏ qua (skip) toàn bộ phía sau vào những ngày không có
  đơn hàng.
- File SQL được Jinja render (`{{ data_interval_start | ds }}`) thông qua
  `template_searchpath`.
- **Backfill**:

  ```bash
  astro dev run backfill create --dag-id 03_incremental_orders --from-date 2017-11-20 --to-date 2017-11-26 --max-active-runs 3
  ```

  Thêm `--reprocess-behavior completed` để chạy lại những ngày đã thành công.
  Trên UI, dùng *Trigger → Backfill*.

**Đã kiểm chứng:** chạy cùng một tuần hai lần cho ra số liệu giống hệt nhau:
3.497 dòng, 2.979 đơn hàng, 7 ngày, Black Friday 2017-11-24 = 1.166 đơn hàng.

### 04 · `04_transform_warehouse` (lập lịch theo Asset)

Phần **T**, bằng SQL thuần. Không có cron: DAG chạy mỗi khi DAG 02 publish
`staging_olist`.

```
bootstrap (setup) ─► [dimensions: 4 task] ─► [facts: 2 task] ─► publish_warehouse (Asset warehouse_core)
                                                     └─► cleanup_tmp_tables (teardown)
```

- `schedule=STAGING_OLIST` (**data-aware scheduling**); đọc
  `triggering_asset_events`.
- `SQLExecuteQueryOperator` + file `.sql` + `params` bên trong SQL.
- **TaskGroup** (có thể thu gọn trong Graph view).
- **Setup/teardown**: `cleanup_tmp_tables` xóa các bảng `__new` dựng dở, kể cả
  khi việc build fact bị lỗi.
- Mọi model đều là build-then-swap: `CREATE … __new` → `DROP bảng cũ` →
  `RENAME`, trong một transaction.

### 05 · `05_data_quality` (lập lịch theo Asset)

```
[column checks, table checks]  ─►  run_soft_check [×5, mapped]  ─►  route_on_results (branch)
   hard gate: lỗi là run thất bại                                    ├─► all_checks_passed
                                                                     └─► raise_dq_warning (notifier)
                                                        record_results (trigger_rule = none_failed_min_one_success)
```

- `SQLColumnCheckOperator` / `SQLTableCheckOperator`.
- Check **cứng (hard) và mềm (soft)**.
- `@task.branch`: nhánh không được chọn sẽ bị *skip*.
- **Trigger rule**: điểm hợp nhất sau một nhánh cần
  `none_failed_min_one_success`.
- Kết quả được lưu vào `audit.data_quality_results`.
- Trạng thái cuối (`success` / `failed`) được ghi vào `audit.dq_runs`.
  `mark_dq_failed` dùng `trigger_rule=one_failed`, nên trạng thái vẫn được ghi
  khi một hard gate thất bại.

**Thử:** hạ ngưỡng max của `late_delivery_ratio` xuống `0.01` trong
`SOFT_CHECKS` rồi chạy lại. Nhánh cảnh báo sẽ chạy và một dòng xuất hiện trong
`audit.alerts`.

### 06 · `06_file_ingestion` + `06_simulate_partner_drop`

Ingestion theo sự kiện với một sensor **deferrable**.

```
wait_for_partner_file (FileSensor, deferrable) ─► list_files ─► load_file [×n] ─► archive_files (Asset)
```

- `FileSensor(fs_conn_id="fs_landing", filepath="reviews_*.csv", deferrable=True)`.
  Trong lúc chờ, task ở trạng thái **deferred**: một `FileTrigger` chạy trong
  *triggerer*, không chiếm worker slot nào.
- `soft_fail=True` + `timeout`: không có file trong 50 phút thì run bị SKIPPED,
  không phải FAILED.
- Kiểm tra và cách ly dữ liệu lỗi:
  - header sai thì file bị chuyển sang `include/landing/rejected/`
  - dòng lỗi bị loại bỏ và được đếm trong `audit.load_history.extra`
- Idempotency theo từng file: `DELETE WHERE source_file = …` + insert.

**Thử:**
1. Unpause `06_file_ingestion` (hoặc trigger nó). Sensor chuyển sang *deferred*.
2. Trigger `06_simulate_partner_drop` với `{"rows": 300, "bad_rows": 7}`.
   Sensor thức dậy trong vài giây.
3. Trigger lại với `{"broken_header": true}`.

### 07 · `07_dynamic_mapping_patterns` (thủ công, cần chạy 02 + 04 trước)

Mọi pattern mapping trên dữ liệu thật:

| Pattern | Task |
|---|---|
| fan-out lúc runtime (27 bang) + `map_index_template` + `max_active_tis_per_dagrun=4` | `state_metrics` |
| map-**reduce** → ghi idempotent theo khóa ngày | `save_state_report` |
| `.map()` + `expand_kwargs()` trên một operator cổ điển | `category_stats` |
| **mapped task group** (extract → chấm điểm cho từng category) | `category_pipeline` |
| **tích Descartes** (2 bang × 2 năm = 4 task) | `yearly_state_revenue` |

### 08 · `08_reliability_and_alerting` (sân chơi chạy thủ công)

Chọn `failure_mode` trong form trigger:

| Chế độ | Hành vi quan sát được (đã kiểm chứng) |
|---|---|
| `none` | tất cả xanh, `on_success_callback` của DAG → `audit.alerts` (info) |
| `flaky` | lần 1 lỗi → `on_retry_callback` → retry với backoff → thành công |
| `hard_fail` | `AirflowFailException`: lỗi ngay lần 1, **không retry**; `cleanup` vẫn chạy; `watcher` làm run chuyển đỏ |
| `skip` | `AirflowSkipException` lan việc skip xuống phía sau |
| `timeout` | `execution_timeout=10s` dừng task (có retry, rồi thất bại) |
| `late` | run vượt quá **DeadlineAlert** 2 phút → async callback trong triggerer ghi một alert `deadline` |

**Watcher pattern** quan trọng vì trạng thái của một DAG run được quyết định bởi
các task lá (leaf). `cleanup` (`all_done`) vẫn thành công dù task phía trước lỗi,
nên nếu không có `watcher` (`one_failed` → raise), run sẽ trông như xanh.

> Lưu ý: deadline callback cũng chạy với những run *thất bại* trước deadline (chỉ
> run thành công mới xóa deadline của nó). Bạn sẽ thấy alert `deadline` cho cả
> các run `hard_fail`/`timeout`.

### 09 · `09_master_orchestrator` (cron `0 2 * * *`)

```
check_connections ─► trigger_full_refresh (TriggerDagRunOperator, wait, deferrable) ─► wait_for_data_quality (@task.sensor) ─► nightly_report
```

- **Controller DAG** (kéo - pull) so với **asset** (đẩy - push); dự án này kết
  hợp cả hai.
- `trigger_run_id="orchestrated__{{ run_id }}"` + `reset_dag_run=True` → khi
  retry, *chính* run 02 đó được clear và chạy lại. (Đừng dùng
  `skip_when_already_exists` ở đây: lần retry sẽ bị SKIP, mọi task phía sau bị
  skip theo, và run kết thúc màu xanh dù 02 đã thất bại.)
- `@task.sensor` trả về `PokeReturnValue(is_done, xcom_value)`.
- **Correlation id** thay vì đoán run id: 09 gửi
  `conf={"correlation_id": "{{ run_id }}"}` cho 02. 02 đặt nó vào `extra` của
  asset event, 04 chuyển tiếp nó, và 05 ghi `audit.dq_runs(correlation_id, status)`,
  kể cả khi hard gate thất bại. Sensor chờ đúng id của mình và **thất bại ngay**
  khi status là `failed`.
- `Label` trên các cạnh của graph.

> Unpause một DAG cron với `catchup=False` sẽ tạo ngay interval **gần nhất** bị
> bỏ lỡ (02:00 hôm nay), nên bạn sẽ thấy một scheduled run xuất hiện liền.

---

<a id="6-tra-cuu-khai-niem"></a>

## 6. Tra cứu khái niệm

| Khái niệm | File |
|---|---|
| TaskFlow API (`@dag`, `@task`) | mọi DAG, bắt đầu từ 01 |
| Operator cổ điển (Bash, SQLExecuteQuery, TriggerDagRun, FileSensor, Empty) | 01, 03, 04, 05, 06, 09 |
| XCom (ngầm định, `multiple_outputs`, Jinja `xcom_pull`) | 01, 02, 07 |
| Jinja templating, macro, filter (`| ds`) | 01, 03, `include/sql/**` |
| Params (có kiểu, enum, array; form trên UI; conf ghi đè) | 01, 02, 04, 06, 07, 08 |
| Variables | 01, `notifiers.py` (`slack_webhook_url`) |
| Connections (mysql, postgres, fs) | `airflow_settings.yaml` |
| **Custom Hook** | `include/elt_toolkit/hooks/warehouse.py` |
| **Custom Operator** (`template_fields`, `template_ext`, `ui_color`) | `include/elt_toolkit/operators/mysql_to_postgres.py` |
| **Custom Sensor** (poke/reschedule) | `include/elt_toolkit/sensors/mysql_table_ready.py` |
| `@task.sensor` + `PokeReturnValue` | 09 |
| Deferrable operator + triggerer | 06 (FileSensor), 09 (TriggerDagRunOperator) |
| Branching (`@task.branch`), short-circuit | 05, 03 |
| Trigger rule (`none_failed_min_one_success`, `all_done`, `one_failed`) | 05, 08 |
| Dynamic task mapping (`expand`, `expand_kwargs`, `partial`, `.map`, tích Descartes, mapped task group, `map_index_template`) | 02, 05, 06, 07 |
| TaskGroup | 04 |
| Setup / teardown | 04 |
| Asset (producer, consumer, `outlet_events`, `triggering_asset_events`) | 02, 03, 04, 05, 06 |
| Pool | 02, 03, 04, 06, 07 |
| Retry, exponential backoff, `execution_timeout`, `dagrun_timeout` | 02, 08 |
| Callback + **custom Notifier** | `notifiers.py`, `defaults.py`, 08 |
| **Deadline Alert** (thay thế SLA trong Airflow 3) | 08 |
| `AirflowSkipException` / `AirflowFailException` | 08 |
| Idempotency: build+swap, delete+insert, UPSERT, theo khóa run_id/file | 02/04, 03/06, 03, 08/06 |
| Timetable (`CronDataIntervalTimetable`), catchup, backfill, `max_active_runs` | 03 |
| Controller DAG pattern | 09 |
| Test DAG (`DagBag`) và unit test | `tests/` |

**Về SLA:** `sla=` / `sla_miss_callback` của Airflow 2 đã bị **gỡ bỏ trong
Airflow 3**. Thay thế là `DeadlineAlert` (DAG 08). Nó được tính tương đối theo
`DAGRUN_QUEUED_AT`, `DAGRUN_LOGICAL_DATE` hoặc một thời điểm cố định, và callback
của nó chạy trong triggerer (`AsyncCallback`).

---

<a id="7-bay-airflow-3"></a>

## 7. Những "bẫy" của Airflow 3 mà dự án đã gặp

Những điều này xuất hiện trong lúc xây dựng và kiểm thử dự án. Mỗi cái là một
bài học.

1. **`schedule="@daily"` không có data interval trong Airflow 3.** Chuỗi cron
   giờ được ánh xạ sang `CronTriggerTimetable`, khi đó `data_interval_start ==
   data_interval_end`. Lần backfill đầu tiên của DAG 03 không nạp được gì, vì
   cửa sổ nào cũng rỗng. Cách sửa là
   `schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC")`.
2. **`logical_date` (và `ds`) có thể là `None`** với run trigger thủ công hoặc
   trigger bởi asset. DAG 07 ban đầu lỗi NOT NULL violation. Hãy dùng
   `dag_run.logical_date or dag_run.run_after`.
3. **Không truy cập được metadata DB bên ngoài task.** Gọi một hook trong lệnh
   `python -c` thuần bên trong container sẽ lỗi `conn_id isn't defined`.
   Connection chỉ được cấp cho *task đang chạy* thông qua execution API. Muốn
   thử code thì chạy một DAG (`astro dev run dags test <dag_id>`).
4. **`plugins/` chỉ được import một lần khi khởi động** (Astro:
   `lazy_load_plugins=False`), và các tiến trình task được fork sẽ thừa hưởng bản
   cũ đã cache. Vì vậy code dùng chung nằm trong `include/` (có trong
   `PYTHONPATH`), nơi mọi task đều import lại. Xem `plugins/README.md`.
5. **Các task được fork dùng chung trạng thái random.** `random.random()` trả
   về cùng một giá trị ở mọi run, nên task "flaky" không bao giờ lỗi.
   `random.SystemRandom()` khắc phục điều này.
6. **`DagBag.get_dag()` truy vấn DB** trong Airflow 3. Test dùng `dag_bag.dags[id]`.
7. **pandas + MySQL DATE → TEXT.** Driver trả về đối tượng `datetime.date` và
   `to_sql` tạo cột TEXT. Operator giờ chuẩn hóa date/decimal, nên staging có
   kiểu `timestamp` / `double precision` thật sự.
8. **View phụ thuộc chặn việc swap.** Các view dbt cũ phụ thuộc vào bảng
   staging, nên `DROP TABLE` thất bại. Đó là hành vi đúng và an toàn: đừng bao
   giờ âm thầm dùng `CASCADE` trong một lần load. Các view cũ đã được xóa một lần.

---

<a id="8-lenh-hang-ngay"></a>

## 8. Các lệnh dùng hằng ngày

```bash
astro dev run dags list
astro dev run dags list-import-errors
astro dev run dags test 01_taskflow_fundamentals
astro dev run dags trigger 02_el_full_refresh
astro dev run tasks clear 02_el_full_refresh --only-failed -y
astro dev run backfill create --dag-id 03_incremental_orders --from-date 2017-01-01 --to-date 2017-01-31
astro dev logs -f
astro dev logs --triggerer
astro dev pytest
astro dev parse
```

Ý nghĩa từng lệnh, theo thứ tự: liệt kê DAG; xem lỗi parse; chạy một DAG ngay
trong tiến trình (vòng debug nhanh); trigger một run; clear các task lỗi để chạy
lại trong cùng DAG run; backfill một tháng; theo dõi toàn bộ log; theo dõi
triggerer (task deferrable, deadline callback); chạy test; chạy kiểm tra parse
của Astro.

Truy vấn warehouse (`.\scripts\setup.ps1 psql`, hoặc DBeaver tại `localhost:5433`):

```sql
-- đã nạp gì, lúc nào, bởi run nào
SELECT target_table, load_mode, rows_loaded, loaded_at, run_id
FROM audit.load_history ORDER BY id DESC LIMIT 20;

-- lịch sử kiểm tra chất lượng dữ liệu
SELECT check_name, passed, observed, threshold, checked_at
FROM audit.data_quality_results ORDER BY id DESC LIMIT 20;

-- mọi alert / retry / trễ deadline
SELECT severity, message, created_at FROM audit.alerts ORDER BY id DESC LIMIT 20;

-- kết quả incremental
SELECT * FROM warehouse.daily_sales ORDER BY sales_date;
```

Cảnh báo Slack (tùy chọn): tạo Variable `slack_webhook_url` (Admin > Variables)
chứa URL incoming-webhook. `PipelineAlertNotifier` sẽ gửi tin nhắn tới đó.

---

<a id="9-xu-ly-su-co"></a>

## 9. Xử lý sự cố

| Triệu chứng | Nguyên nhân / cách sửa |
|---|---|
| `network elt_mysql_net declared as external, but could not be found` | Chạy `.\scripts\setup.ps1 network` trước `astro dev start` |
| `Can't connect to MySQL server on 'mysql-8.0.36'` | MySQL đang dừng (`docker start mysql-8.0.36`) hoặc chưa được gắn vào network (`docker network connect elt_mysql_net mysql-8.0.36`) |
| `request returned Internal Server Error … dockerDesktopLinuxEngine` | Engine của Docker Desktop bị lỗi. Thoát hẳn rồi mở lại Docker Desktop |
| Sửa code trong `include/` nhưng không thấy tác dụng | Thay đổi được áp dụng ở **lần chạy task tiếp theo**. *Cấu trúc* DAG được làm mới sau khi dag-processor parse lại (≤ 30 giây, `AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL`) |
| Sửa code trong `plugins/` nhưng không thấy tác dụng | `astro dev restart` |
| DAG lập lịch theo asset không bao giờ chạy | DAG đang bị pause. Bật nó lên (04 và 05 phải được unpause) |
| DAG được trigger nhưng mãi ở trạng thái `queued` | DAG đang bị pause, hoặc đã chạm giới hạn `max_active_runs` |
| Port 8080 / 5432 / 5433 đã bị chiếm | Dừng dự án kia, hoặc `astro config set api-server.port 8081` / đổi `5433` trong file override |

---

<a id="10-bai-tap-nang-cao"></a>

## 10. Bài tập nâng cao

1. **Incremental với watermark.** Viết một DAG đọc
   `MAX(order_purchase_timestamp)` từ warehouse và chỉ kéo các dòng mới hơn
   (pattern high-watermark; so sánh với pattern theo interval ở DAG 03).
2. **Điều kiện Asset.** Tạo một DAG báo cáo với
   `schedule=(WAREHOUSE_CORE & LANDING_REVIEWS)` hoặc biểu thức `(A | B)`.
3. **Custom timetable.** Chỉ chạy DAG 03 vào ngày làm việc ở Brazil. Đặt
   timetable trong `plugins/`, vì timetable *là* plugin thật sự.
4. **Custom sensor dạng deferrable.** Biến `MySqlTableReadySensor` thành
   deferrable bằng cách viết một `BaseTrigger` poll MySQL bất đồng bộ.
5. **SCD type 2.** Dựng lại `dim_customers` thành slowly-changing dimension với
   `valid_from` / `valid_to`.
6. **Backfill theo phân vùng.** Backfill toàn bộ năm 2017 cho DAG 03 với
   `--max-active-runs 5`, rồi điều chỉnh `mysql_extract_pool` và quan sát thông
   lượng thay đổi.
7. **CI.** Chạy `astro dev pytest` trên GitHub Actions mỗi lần push.
8. **Đưa dbt trở lại** (sau này): dùng `astronomer-cosmos` và so sánh
   `DbtTaskGroup` của Cosmos với TaskGroup SQL của bạn ở DAG 04.
