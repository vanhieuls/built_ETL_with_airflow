# Learning Apache Airflow with an end-to-end ELT pipeline

> 🇻🇳 Bản tiếng Việt: [AIRFLOW_LEARNING_GUIDE.vi.md](AIRFLOW_LEARNING_GUIDE.vi.md)

This project is a hands-on course in **Apache Airflow 3** (Astro Runtime 3.2,
Airflow 3.2.2). It moves the Brazilian e-commerce **Olist** dataset from your
existing **MySQL** container into a **PostgreSQL** warehouse. Along the way it
walks through about 40 Airflow concepts, one numbered DAG at a time.

> dbt was removed on purpose so you master orchestration first. The old dbt
> project is kept in `archive/dbt/`. Its models were rewritten as plain SQL in
> `include/sql/warehouse/`.

---

## Table of contents

1. [Architecture](#1-architecture)
2. [Project layout](#2-project-layout)
3. [Setup, step by step](#3-setup-step-by-step)
4. [How Airflow reaches `mysql-8.0.36`](#4-how-airflow-reaches-mysql-8036)
5. [Learning path: the DAGs in order](#5-learning-path-the-dags-in-order)
6. [Concept reference (where each concept lives)](#6-concept-reference)
7. [Airflow 3 gotchas this project hit (and fixed)](#7-airflow-3-gotchas-this-project-hit)
8. [Everyday commands](#8-everyday-commands)
9. [Troubleshooting](#9-troubleshooting)
10. [Exercises to go further](#10-exercises-to-go-further)

---

## 1. Architecture

### Containers and networks

```
                          ┌──────────────── Docker Desktop ─────────────────────────────────────────┐
                          │                                                                          │
 your laptop              │   network: build-elt-with-airflow_94b97f_airflow  (created by Astro)     │
 ───────────              │   ┌────────────────────────────────────────────────────────────────┐    │
 http://localhost:8080 ───┼──►│ api-server  (UI + REST + execution API)                         │    │
                          │   │ scheduler   (schedules AND runs tasks: LocalExecutor)          │    │
                          │   │ dag-processor (parses dags/*.py)                               │    │
                          │   │ triggerer   (runs deferrable sensors, deadline callbacks)      │    │
                          │   │ postgres    (Airflow METADATA DB - not your data!)  :5432      │    │
 localhost:5433 ──────────┼──►│ de_psql     (the WAREHOUSE: staging/warehouse/audit)  :5432    │    │
                          │   └───────┬────────────────────────────────────────────────────────┘    │
                          │           │ scheduler, dag-processor, triggerer, api-server are ALSO    │
                          │           │ attached to the external network below                       │
                          │   network: elt_mysql_net  (external, created once by you)              │
                          │   ┌───────┴────────────────────────────────────────────────────────┐    │
 localhost:3306 ──────────┼──►│ mysql-8.0.36  (your EXISTING container, database `olist`)       │    │
                          │   └────────────────────────────────────────────────────────────────┘    │
                          └──────────────────────────────────────────────────────────────────────────┘
```

### Data flow (ELT)

```
 CSV files (dataset/)
     │  one-time: scripts/setup.ps1 mysql_setup  (already done in your MySQL)
     ▼
 MySQL  olist.*            ── E + L ──►  Postgres  staging.*          ── T ──►  Postgres  warehouse.*
 (9 OLTP tables)            DAG 02 (full)   (raw 1:1 copies)            DAG 04     dim_customers, dim_products,
                            DAG 03 (daily)  staging.order_lines_incremental          dim_sellers, dim_date,
                                                                                    fact_orders, fact_order_items,
 include/landing/*.csv  ── DAG 06 ──►  staging.landing_reviews                     daily_sales (DAG 03),
                                                                                    state_sales_report (DAG 07)
                         every DAG writes metadata ──►  audit.load_history / data_quality_results / alerts
```

### How the DAGs connect

```
                     ┌──────────── Asset: staging_olist ───────────┐     ┌── Asset: warehouse_core ──┐
 09_master_orchestrator ─trigger─► 02_el_full_refresh ──────────────┴──► 04_transform_warehouse ─────┴──► 05_data_quality
   (cron 02:00)        (TriggerDagRunOperator)                              (schedule = asset)            (schedule = asset)
          ▲                                                                                                    │
          └──────────── @task.sensor polls audit.dq_runs (by correlation id) ◄─────────────────────────┘

 03_incremental_orders  (daily interval, backfills)     ──► Asset: warehouse_daily_sales
 06_file_ingestion      (hourly, deferrable FileSensor) ──► Asset: staging_landing_reviews
 06_simulate_partner_drop, 01, 07, 08: manual playgrounds
```

---

## 2. Project layout

```
build-ELT-with-airflow/
├── dags/                              # one file = one lesson (01 … 09)
│   ├── 01_taskflow_fundamentals.py
│   ├── 02_el_full_refresh.py
│   ├── 03_incremental_orders.py
│   ├── 04_transform_warehouse.py
│   ├── 05_data_quality.py
│   ├── 06_file_ingestion.py           # 2 DAGs: ingestion + partner-drop simulator
│   ├── 07_dynamic_mapping_patterns.py
│   ├── 08_reliability_and_alerting.py
│   └── 09_master_orchestrator.py
├── include/
│   ├── elt_toolkit/                   # YOUR reusable library (import: include.elt_toolkit…)
│   │   ├── config.py                  #   conn ids, pools, schemas, table catalogue
│   │   ├── assets.py                  #   Asset definitions (data-aware scheduling)
│   │   ├── defaults.py                #   shared default_args
│   │   ├── hooks/warehouse.py         #   CUSTOM HOOK  (extends PostgresHook)
│   │   ├── operators/mysql_to_postgres.py  # CUSTOM OPERATOR
│   │   ├── sensors/mysql_table_ready.py    # CUSTOM SENSOR
│   │   └── notifiers.py               #   CUSTOM NOTIFIER + deadline callback
│   ├── sql/
│   │   ├── setup/create_warehouse.sql # idempotent DDL (schemas + audit tables)
│   │   ├── warehouse/*.sql            # dims & facts (build-then-swap)
│   │   └── incremental/*.sql          # window extract + UPSERT
│   ├── landing/                       # drop zone for DAG 06 (archive/, rejected/)
│   └── postgres/init/                 # runs on first creation of the de_psql volume
├── plugins/README.md                  # what belongs in plugins/ (and what doesn't)
├── tests/                             # astro dev pytest
│   ├── dags/test_dag_integrity.py
│   └── unit/test_toolkit.py
├── dataset/ + load_dataset_into_mysql/  # CSVs + MySQL DDL/LOAD scripts (one-time seed)
├── scripts/setup.ps1                  # Windows helper (= makefile)
├── makefile                           # helper for Git Bash/WSL/macOS/Linux
├── docker-compose.override.yml        # de_psql + external MySQL network
├── airflow_settings.yaml              # local connections / pools / variables (gitignored)
├── airflow_settings.example.yaml      # committed template of the above
├── .env / .env.example                # env vars passed into every container
├── Dockerfile                         # FROM astro runtime 3.2
├── requirements.txt                   # mysql + postgres providers, pandas
└── archive/                           # old dbt project + first version of the EL DAG
```

---

## 3. Setup, step by step

### 3.0 Prerequisites

| Tool | Check |
|---|---|
| Docker Desktop (running) | `docker info` must print a server version |
| Astro CLI ≥ 1.40 | `astro version` |
| Your MySQL container `mysql-8.0.36` with database `olist` | `docker ps -a --filter name=mysql-8.0.36` |

### 3.1 Why there is no `docker-compose.yml`

This is an **Astro CLI** project. `astro dev start` generates the compose file
for Airflow in memory: services `postgres`, `db-migration`, `scheduler`,
`dag-processor`, `api-server`, `triggerer` and the network `airflow`. It names
the compose project `<folder>_<hash>`, which is your
`build-elt-with-airflow_94b97f`.

It then **merges `docker-compose.override.yml` on top**. That override is the
only compose file you write. It adds the warehouse `de_psql` and attaches
Airflow to your MySQL network. Nothing was missing; the Airflow side simply
never lives on disk.

### 3.2 Create the shared network and attach MySQL (one time)

PowerShell (no `make` needed):

```bash
.\scripts\setup.ps1 network
```

Under the hood this runs:

```bash
docker start mysql-8.0.36
docker network create elt_mysql_net
docker network connect elt_mysql_net mysql-8.0.36
```

`docker network connect` is **persistent**: MySQL stays on that network after
restarts. It also stays on its other networks (`bridge`,
`movie-ticket_booking_app`), so your other projects are unaffected.

### 3.3 Environment and settings files

```bash
copy .env.example .env
copy airflow_settings.example.yaml airflow_settings.yaml
```

(Both already exist on your machine. These commands are for a fresh clone.)

`airflow_settings.yaml` creates at start-up:

| Type | Id | Value |
|---|---|---|
| Connection | `mysql_olist` | `mysql://root:***@mysql-8.0.36:3306/olist` |
| Connection | `postgres_dwh` | `postgres://admin:***@de_psql:5432/postgres` |
| Connection | `fs_landing` | filesystem, path `/usr/local/airflow/include/landing` |
| Pool | `mysql_extract_pool` | 2 slots |
| Pool | `postgres_load_pool` | 4 slots |
| Variable | `olist_elt_config` | `{"chunk_size": 50000, …}` |

### 3.4 (Only if `olist` is empty) seed MySQL

Your `olist` database is already loaded (about 99k orders, 1M geolocation
rows). To rebuild it from `dataset/`, run the command below. It **drops**
`olist` first.

```bash
.\scripts\setup.ps1 mysql_setup
```

### 3.5 Start Airflow

```bash
astro dev start
```

The first start builds the image (about 2–4 min). Then:

| What | Where | Credentials |
|---|---|---|
| Airflow UI | http://localhost:8080 | none (SimpleAuthManager, everyone is admin locally) |
| Warehouse (DBeaver/psql) | `localhost:5433`, db `postgres` | `admin` / `admin` |
| MySQL (unchanged) | `localhost:3306`, db `olist` | `root` / `root` |
| Airflow metadata DB | `localhost:5432` | `postgres` / `postgres` (read-only curiosity) |

### 3.6 Verify

1. **UI → Admin → Connections**: `mysql_olist`, `postgres_dwh` and `fs_landing` exist.
2. Trigger **`01_taskflow_fundamentals`**. The `list_source_tables` log should
   say `Found 9 tables in MySQL`. That proves the network path to `mysql-8.0.36`.
3. Run the tests: `astro dev pytest` (24 tests).

### 3.7 Daily start/stop

```bash
astro dev stop
astro dev start
astro dev restart
astro dev kill
```

- `astro dev stop` keeps all data.
- `astro dev restart` rebuilds the image, e.g. after editing `requirements.txt`.
- `astro dev kill` **deletes** the metadata DB and the `de_psql` volume.

`mysql-8.0.36` is never touched by any `astro` command, because it isn't part
of the compose project.

---

## 4. How Airflow reaches `mysql-8.0.36`

**The problem.** Containers in different Docker networks can't see each other.
Astro puts Airflow on its own network, and your MySQL lived on `bridge` and
`movie-ticket_booking_app`.

**Options considered:**

| Option | Verdict |
|---|---|
| Add a `mysql` service to compose | ❌ forbidden: your data already lives in `mysql-8.0.36` |
| `host.docker.internal:3306` (go out to the host and back in through the published port) | works on Docker Desktop, but depends on the published port and isn't portable to Linux |
| Join MySQL's network `movie-ticket_booking_app` | couples this project to another project's compose lifecycle |
| **Dedicated external network `elt_mysql_net`** | ✅ chosen: explicit, persistent, owned by this project |

**How it's wired:**

1. `elt_mysql_net` is a user-defined bridge network. User-defined networks come
   with an embedded **DNS**, so a container resolves `mysql-8.0.36` by name.
   The default `bridge` network has no DNS, which is why it couldn't be reused.
2. `docker-compose.override.yml` declares it `external: true`. Compose never
   creates or deletes it, and `astro dev kill` leaves it alone.
3. Network lists merge between Astro's generated file and the override, so
   `scheduler`, `dag-processor`, `triggerer` and `api-server` are on **both**
   `airflow` and `elt_mysql_net`.
4. The connection uses the **container** port `3306` and host `mysql-8.0.36`.
   (The host-published port is irrelevant inside Docker.)
5. `de_psql` is now on the `airflow` network too, so its connection is
   `de_psql:5432`. Previously it sat on a separate `_default` network and had to
   be reached through `host.docker.internal:5433`.

Check it yourself:

```bash
docker inspect mysql-8.0.36 --format '{{range $k,$v := .NetworkSettings.Networks}}{{$k}} {{end}}'
docker exec build-elt-with-airflow_94b97f-scheduler-1 getent hosts mysql-8.0.36
```

---

## 5. Learning path: the DAGs in order

Every DAG has a `doc_md`. Open a DAG in the UI and click **Docs** to see its
concept table. Recommended order:

### 01 · `01_taskflow_fundamentals` (manual)

The vocabulary of Airflow.

```
say_hello ─► list_source_tables ─► count_rows ─► summarize ─► report ─► pull_xcom_with_jinja
    └─► inspect_context, read_variable
```

- **TaskFlow** `@dag` / `@task`. A function's return value is an **XCom**.
  Passing it to another task creates the dependency *and* the XCom pull.
- `multiple_outputs=True` gives one XCom per dict key (`summary["total_rows"]`).
- A classic **BashOperator** with **Jinja** (`{{ params.greeting }}`,
  `{{ run_id }}`, `{{ ds }}`, `{{ var.json… }}`).
- `@task.bash`, `get_current_context()`, `chain()`.
- **Params** render as a form in *Trigger → Trigger DAG w/ config*.

**Try:** trigger with `big_table_threshold = 500000`. Then open the **XCom**
tab of `summarize`.

### 02 · `02_el_full_refresh` (manual / by 09)

The **E+L** of ELT, built with your own components.

```
wait_for_source_tables ─► bootstrap_warehouse ─► plan_loads ─► load_table [×9, mapped] ─► publish_staging
 (custom sensor,                                                (custom operator,           (outlet: Asset
  reschedule mode)                                               pool = 2 slots)             staging_olist)
```

- **Custom sensor** `MySqlTableReadySensor`, `mode="reschedule"`.
- **Custom operator** `MySqlToPostgresOperator`:
  - streams MySQL in chunks through a server-side cursor
  - normalizes types
  - writes with PostgreSQL `COPY`
  - returns a small dict that becomes an XCom
- **Custom hook** `WarehouseHook(PostgresHook)`: `ensure_schemas`,
  `load_dataframe_copy`, `swap_table`, `delete_insert`, `record_load`.
- **Dynamic task mapping**: `partial(...).expand_kwargs(plan)`, with
  `map_index_template` so instances show as `orders`, `geolocation`… in the UI.
- **Pool** `mysql_extract_pool` (2): only 2 tables are extracted at a time.
- **Retries** with exponential backoff.
- **Idempotency**: build-then-swap. Each table is loaded into `<t>__tmp`, then
  `DROP` + `RENAME` happen in one transaction. A failure drops the tmp table and
  leaves the old data untouched.
- **Asset producer** with `outlet_events[...].extra` metadata.

**Try:**
- Trigger with `{"tables": ["sellers", "products"]}`.
- Set the pool to 1 slot and watch the loads queue.

### 03 · `03_incremental_orders` (daily interval / backfill)

Incremental processing and **reprocessing history**.

```
source_has_orders (short_circuit) ─► extract_order_lines (delete+insert of the day) ─► upsert_daily_sales (ON CONFLICT)
```

- `CronDataIntervalTimetable`: each run owns the window
  `[data_interval_start, data_interval_end)`. See gotcha #1 in section 7.
- Two idempotency patterns: **delete + insert** of a slice, and **UPSERT**.
- `@task.short_circuit` skips everything downstream on days without orders.
- SQL files rendered by Jinja (`{{ data_interval_start | ds }}`) via
  `template_searchpath`.
- **Backfill**:

  ```bash
  astro dev run backfill create --dag-id 03_incremental_orders --from-date 2017-11-20 --to-date 2017-11-26 --max-active-runs 3
  ```

  Add `--reprocess-behavior completed` to redo days that already succeeded. In
  the UI, use *Trigger → Backfill*.

**Verified:** running the same week twice gives identical numbers: 3,497 lines,
2,979 orders, 7 days, Black Friday 2017-11-24 = 1,166 orders.

### 04 · `04_transform_warehouse` (scheduled by Asset)

The **T**, in plain SQL. No cron: it runs whenever 02 publishes `staging_olist`.

```
bootstrap (setup) ─► [dimensions: 4 tasks] ─► [facts: 2 tasks] ─► publish_warehouse (Asset warehouse_core)
                                                       └─► cleanup_tmp_tables (teardown)
```

- `schedule=STAGING_OLIST` (**data-aware scheduling**); reads
  `triggering_asset_events`.
- `SQLExecuteQueryOperator` + `.sql` files + `params` inside SQL.
- **TaskGroups** (collapsible in the Graph view).
- **Setup/teardown**: `cleanup_tmp_tables` drops half-built `__new` tables even
  if a fact build fails.
- Every model is build-then-swap: `CREATE … __new` → `DROP old` → `RENAME`, in
  one transaction.

### 05 · `05_data_quality` (scheduled by Asset)

```
[column checks, table checks]  ─►  run_soft_check [×5, mapped]  ─►  route_on_results (branch)
   hard gates: fail the run                                          ├─► all_checks_passed
                                                                     └─► raise_dq_warning (notifier)
                                                        record_results (trigger_rule = none_failed_min_one_success)
```

- `SQLColumnCheckOperator` / `SQLTableCheckOperator`.
- **Hard vs soft** checks.
- `@task.branch`: the path that isn't chosen is *skipped*.
- **Trigger rules**: a join after a branch needs `none_failed_min_one_success`.
- Results are persisted in `audit.data_quality_results`.
- The final status (`success` / `failed`) goes to `audit.dq_runs`.
  `mark_dq_failed` uses `trigger_rule=one_failed`, so the status is written even
  when a hard gate fails.

**Try:** lower `late_delivery_ratio`'s max to `0.01` in `SOFT_CHECKS` and
re-run. The warning branch fires and a row appears in `audit.alerts`.

### 06 · `06_file_ingestion` + `06_simulate_partner_drop`

Event-driven ingestion with a **deferrable** sensor.

```
wait_for_partner_file (FileSensor, deferrable) ─► list_files ─► load_file [×n] ─► archive_files (Asset)
```

- `FileSensor(fs_conn_id="fs_landing", filepath="reviews_*.csv", deferrable=True)`.
  While it waits, the task is **deferred**: a `FileTrigger` runs in the
  *triggerer*, and no worker slot is used.
- `soft_fail=True` + `timeout`: no file in 50 minutes makes the run SKIPPED,
  not FAILED.
- Validation and quarantine:
  - a wrong header moves the file to `include/landing/rejected/`
  - bad rows are dropped and counted in `audit.load_history.extra`
- File-level idempotency: `DELETE WHERE source_file = …` + insert.

**Try:**
1. Unpause `06_file_ingestion` (or trigger it). The sensor goes *deferred*.
2. Trigger `06_simulate_partner_drop` with `{"rows": 300, "bad_rows": 7}`.
   The sensor wakes within seconds.
3. Trigger it again with `{"broken_header": true}`.

### 07 · `07_dynamic_mapping_patterns` (manual, needs 02 + 04 first)

Every mapping pattern on real data:

| Pattern | Task |
|---|---|
| runtime fan-out (27 states) + `map_index_template` + `max_active_tis_per_dagrun=4` | `state_metrics` |
| map-**reduce** → idempotent write keyed by date | `save_state_report` |
| `.map()` + `expand_kwargs()` on a classic operator | `category_stats` |
| **mapped task group** (extract → score per category) | `category_pipeline` |
| **cross product** (2 states × 2 years = 4 tasks) | `yearly_state_revenue` |

### 08 · `08_reliability_and_alerting` (manual playground)

Pick `failure_mode` in the trigger form:

| Mode | Observed behavior (verified) |
|---|---|
| `none` | all green, DAG `on_success_callback` → `audit.alerts` (info) |
| `flaky` | try 1 fails → `on_retry_callback` → retried with backoff → succeeds |
| `hard_fail` | `AirflowFailException`: fails on try 1, **no retries**; `cleanup` still runs; `watcher` makes the run red |
| `skip` | `AirflowSkipException` propagates skips downstream |
| `timeout` | `execution_timeout=10s` kills the task (retried, then failed) |
| `late` | the run exceeds its 2-minute **DeadlineAlert** → async callback in the triggerer writes a `deadline` alert |

The **watcher pattern** matters because a DAG run's state comes from its leaf
tasks. `cleanup` (`all_done`) succeeds even after an upstream failure, so
without the `watcher` (`one_failed` → raise) the run would look green.

> Note: deadline callbacks also fire for runs that *failed* before the deadline
> (only successful runs clear their deadline). You'll see `deadline` alerts for
> the `hard_fail`/`timeout` runs too.

### 09 · `09_master_orchestrator` (cron `0 2 * * *`)

```
check_connections ─► trigger_full_refresh (TriggerDagRunOperator, wait, deferrable) ─► wait_for_data_quality (@task.sensor) ─► nightly_report
```

- **Controller DAG** (pull) vs **assets** (push); this project combines both.
- `trigger_run_id="orchestrated__{{ run_id }}"` + `reset_dag_run=True` → a
  retry clears and re-runs the *same* 02 run. (Don't use
  `skip_when_already_exists` here: the retry would be SKIPPED, everything
  downstream would be skipped, and the run would end green although 02 failed.)
- `@task.sensor` returning `PokeReturnValue(is_done, xcom_value)`.
- **Correlation id** instead of guessing run ids: 09 sends
  `conf={"correlation_id": "{{ run_id }}"}` to 02. 02 puts it in its asset event
  `extra`, 04 forwards it, and 05 writes `audit.dq_runs(correlation_id, status)`,
  even when its hard gates fail. The sensor waits for its own id and **fails
  fast** when the status is `failed`.
- `Label` on graph edges.

> Unpausing a cron DAG with `catchup=False` immediately creates the **latest**
> missed interval (today 02:00), so you'll see one scheduled run right away.

---

## 6. Concept reference

| Concept | File(s) |
|---|---|
| TaskFlow API (`@dag`, `@task`) | every DAG, start with 01 |
| Classic operators (Bash, SQLExecuteQuery, TriggerDagRun, FileSensor, Empty) | 01, 03, 04, 05, 06, 09 |
| XCom (implicit, `multiple_outputs`, Jinja `xcom_pull`) | 01, 02, 07 |
| Jinja templating, macros, filters (`| ds`) | 01, 03, `include/sql/**` |
| Params (typed, enum, array; UI form; conf override) | 01, 02, 04, 06, 07, 08 |
| Variables | 01, `notifiers.py` (`slack_webhook_url`) |
| Connections (mysql, postgres, fs) | `airflow_settings.yaml` |
| **Custom Hook** | `include/elt_toolkit/hooks/warehouse.py` |
| **Custom Operator** (`template_fields`, `template_ext`, `ui_color`) | `include/elt_toolkit/operators/mysql_to_postgres.py` |
| **Custom Sensor** (poke/reschedule) | `include/elt_toolkit/sensors/mysql_table_ready.py` |
| `@task.sensor` + `PokeReturnValue` | 09 |
| Deferrable operators + triggerer | 06 (FileSensor), 09 (TriggerDagRunOperator) |
| Branching (`@task.branch`), short-circuit | 05, 03 |
| Trigger rules (`none_failed_min_one_success`, `all_done`, `one_failed`) | 05, 08 |
| Dynamic task mapping (`expand`, `expand_kwargs`, `partial`, `.map`, cross product, mapped task group, `map_index_template`) | 02, 05, 06, 07 |
| TaskGroups | 04 |
| Setup / teardown | 04 |
| Assets (producer, consumer, `outlet_events`, `triggering_asset_events`) | 02, 03, 04, 05, 06 |
| Pools | 02, 03, 04, 06, 07 |
| Retries, exponential backoff, `execution_timeout`, `dagrun_timeout` | 02, 08 |
| Callbacks + **custom Notifier** | `notifiers.py`, `defaults.py`, 08 |
| **Deadline Alerts** (Airflow 3 replacement for SLAs) | 08 |
| `AirflowSkipException` / `AirflowFailException` | 08 |
| Idempotency: build+swap, delete+insert, UPSERT, keyed by run_id/file | 02/04, 03/06, 03, 08/06 |
| Timetables (`CronDataIntervalTimetable`), catchup, backfill, `max_active_runs` | 03 |
| Controller DAG pattern | 09 |
| Testing DAGs (`DagBag`) and units | `tests/` |

**About SLAs:** Airflow 2's `sla=` / `sla_miss_callback` were **removed in
Airflow 3**. The replacement is `DeadlineAlert` (DAG 08). It's relative to
`DAGRUN_QUEUED_AT`, `DAGRUN_LOGICAL_DATE` or a fixed datetime, and its callback
runs in the triggerer (`AsyncCallback`).

---

## 7. Airflow 3 gotchas this project hit

These came up while building and testing the project. Each one is a lesson.

1. **`schedule="@daily"` has no data interval in Airflow 3.** Cron strings now
   map to `CronTriggerTimetable`, where `data_interval_start ==
   data_interval_end`. The first backfill of DAG 03 loaded nothing, because
   every window was empty. The fix is
   `schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC")`.
2. **`logical_date` (and `ds`) can be `None`** for manual and asset-triggered
   runs. DAG 07 first failed with a NOT NULL violation. Use
   `dag_run.logical_date or dag_run.run_after`.
3. **No metadata-DB access outside tasks.** Calling a hook in a plain
   `python -c` inside the container fails with `conn_id isn't defined`.
   Connections are served to *running tasks* through the execution API. To test
   code, run a DAG (`astro dev run dags test <dag_id>`).
4. **`plugins/` is imported once at start-up** (Astro: `lazy_load_plugins=False`),
   and forked task processes inherit the stale copy. Shared code therefore lives
   in `include/` (on `PYTHONPATH`), which every task re-imports. See
   `plugins/README.md`.
5. **Forked tasks share random state.** `random.random()` returned the same
   value in every run, so the "flaky" task never failed. `random.SystemRandom()`
   fixes it.
6. **`DagBag.get_dag()` hits the DB** in Airflow 3. Tests use `dag_bag.dags[id]`.
7. **pandas + MySQL DATE → TEXT.** The driver returns `datetime.date` objects
   and `to_sql` created TEXT columns. The operator now normalizes
   dates/decimals, so staging has real `timestamp` / `double precision` types.
8. **Dependent views block a swap.** Old dbt views depended on staging tables,
   so `DROP TABLE` failed. That's the correct, safe behavior: never silently
   `CASCADE` in a load. The legacy views were dropped once.

---

## 8. Everyday commands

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

What each one does, in order: list DAGs; show parse errors; run a DAG
in-process (fast debug loop); trigger a run; clear failed tasks so they re-run
in the same DAG run; backfill a month; follow all logs; follow the triggerer
(deferrable tasks, deadline callbacks); run the tests; run Astro's parse checks.

Warehouse queries (`.\scripts\setup.ps1 psql`, or DBeaver on `localhost:5433`):

```sql
-- what got loaded, when, by which run
SELECT target_table, load_mode, rows_loaded, loaded_at, run_id
FROM audit.load_history ORDER BY id DESC LIMIT 20;

-- data-quality history
SELECT check_name, passed, observed, threshold, checked_at
FROM audit.data_quality_results ORDER BY id DESC LIMIT 20;

-- every alert / retry / deadline miss
SELECT severity, message, created_at FROM audit.alerts ORDER BY id DESC LIMIT 20;

-- incremental output
SELECT * FROM warehouse.daily_sales ORDER BY sales_date;
```

Optional Slack alerts: create the Variable `slack_webhook_url` (Admin >
Variables) holding an incoming-webhook URL. `PipelineAlertNotifier` will post to
it.

---

## 9. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `network elt_mysql_net declared as external, but could not be found` | Run `.\scripts\setup.ps1 network` before `astro dev start` |
| `Can't connect to MySQL server on 'mysql-8.0.36'` | MySQL is stopped (`docker start mysql-8.0.36`) or not attached (`docker network connect elt_mysql_net mysql-8.0.36`) |
| `request returned Internal Server Error … dockerDesktopLinuxEngine` | Docker Desktop's engine is unhealthy. Quit and restart Docker Desktop |
| A code change in `include/` isn't picked up | It is picked up by the **next** task run. The DAG *structure* refreshes after the dag-processor re-parses (≤ 30 s, `AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL`) |
| A code change in `plugins/` isn't picked up | `astro dev restart` |
| Asset-triggered DAG never runs | It's paused. Toggle it on (04 and 05 must be unpaused) |
| Triggered DAG stays `queued` | The DAG is paused, or `max_active_runs` is reached |
| Port 8080 / 5432 / 5433 already in use | Stop the other project, or `astro config set api-server.port 8081` / change the override's `5433` |

---

## 10. Exercises to go further

1. **Incremental with a watermark.** Write a DAG that reads
   `MAX(order_purchase_timestamp)` from the warehouse and pulls only newer rows
   (high-watermark pattern; compare it with the interval pattern in 03).
2. **Asset conditions.** Make a reporting DAG with
   `schedule=(WAREHOUSE_CORE & LANDING_REVIEWS)` or `(A | B)` expressions.
3. **Custom timetable.** Run 03 only on Brazilian business days. Put the
   timetable in `plugins/`, since timetables *are* real plugins.
4. **Deferrable custom sensor.** Turn `MySqlTableReadySensor` into a deferrable
   one by writing a `BaseTrigger` that polls MySQL asynchronously.
5. **SCD type 2.** Rebuild `dim_customers` as a slowly-changing dimension with
   `valid_from` / `valid_to`.
6. **Partitioned backfill.** Backfill all of 2017 for DAG 03 with
   `--max-active-runs 5`, then tune `mysql_extract_pool` and watch the
   throughput change.
7. **CI.** Run `astro dev pytest` in GitHub Actions on every push.
8. **Bring dbt back** (later): use `astronomer-cosmos` and compare a Cosmos
   `DbtTaskGroup` with your SQL TaskGroup from DAG 04.
