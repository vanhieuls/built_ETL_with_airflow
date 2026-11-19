# build-ELT-with-airflow

A learning project for **Apache Airflow 3**. It's an end-to-end ELT pipeline
that moves the Olist e-commerce dataset from an **existing MySQL container**
(`mysql-8.0.36`) into a **PostgreSQL warehouse**, orchestrated by Airflow
(Astro CLI, Runtime 3.2 / Airflow 3.2.2).

**Read the full guide: [docs/AIRFLOW_LEARNING_GUIDE.md](docs/AIRFLOW_LEARNING_GUIDE.md)**
· 🇻🇳 Tiếng Việt: [docs/AIRFLOW_LEARNING_GUIDE.vi.md](docs/AIRFLOW_LEARNING_GUIDE.vi.md)

## Quick start (Windows PowerShell)

```bash
.\scripts\setup.ps1 network
```

```bash
astro dev start
```

The first command creates `elt_mysql_net` and attaches `mysql-8.0.36` to it
(one time only). The second builds and starts Airflow and the `de_psql`
warehouse.

- Airflow UI: http://localhost:8080
- Warehouse: `localhost:5433`, db `postgres`, user `admin` / `admin`
- Then trigger `01_taskflow_fundamentals`, then `02_el_full_refresh`. 04 and 05
  follow automatically through Assets.

## The DAGs (one lesson each)

| DAG | Main concepts |
|---|---|
| `01_taskflow_fundamentals` | TaskFlow, XCom, Jinja, params, variables |
| `02_el_full_refresh` | custom hook/operator/sensor, dynamic mapping, pools, assets, build-and-swap idempotency |
| `03_incremental_orders` | data intervals, delete+insert, UPSERT, short-circuit, **backfill** |
| `04_transform_warehouse` | asset scheduling, SQL files, TaskGroups, setup/teardown |
| `05_data_quality` | SQL check operators, branching, trigger rules |
| `06_file_ingestion` | deferrable FileSensor, triggerer, file validation and quarantine |
| `07_dynamic_mapping_patterns` | expand / expand_kwargs / map / mapped task groups / map-reduce |
| `08_reliability_and_alerting` | retries, timeouts, callbacks, notifier, **Deadline Alerts**, watcher pattern |
| `09_master_orchestrator` | TriggerDagRunOperator, `@task.sensor`, controller DAG |

Tests: `astro dev pytest` · Parse check: `astro dev parse`
