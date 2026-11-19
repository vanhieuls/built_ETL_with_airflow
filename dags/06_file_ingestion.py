"""
### 06 - Event-driven file ingestion with sensors (deferrable)

Scenario: a partner drops CSV files with customer reviews into a landing
folder (`include/landing/`). We must load each file exactly once, reject bad
files, and archive what we processed.

Two DAGs live in this file:

* **`06_simulate_partner_drop`** - manual helper that writes a random
  `reviews_<timestamp>.csv` into the landing folder (optionally with bad rows).
* **`06_file_ingestion`** - the real pipeline:

```
wait_for_partner_file ─► list_files ─► load_file[0..n] ─► archive_files (Asset LANDING_REVIEWS)
 (FileSensor,                           (mapped per file,
  DEFERRABLE: waits in                   validate + idempotent
  the triggerer, uses no                 delete/insert by file name)
  worker slot)
```

| Concept | Where |
|---|---|
| `FileSensor` + filesystem **Connection** (`fs_landing`) | `wait_for_partner_file` |
| **Deferrable** operators & the **triggerer** | `deferrable=True` |
| `soft_fail=True` + `timeout` (no file -> SKIPPED, not FAILED) | `wait_for_partner_file` |
| Dynamic mapping over files discovered at runtime | `load_file` |
| Validation + quarantine of bad input (`rejected/` folder) | `load_file` |
| File-level **idempotency** (`DELETE WHERE source_file = ...`) | `load_file` |
| Two DAGs in one file | this file |

Try: unpause `06_file_ingestion` (it runs hourly and waits up to 50 min),
then trigger `06_simulate_partner_drop` twice (once with `bad_rows: 5`).
Watch the sensor go from *deferred* to *success* within a few seconds.
"""

from __future__ import annotations

import random
import shutil
import string
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import Param, dag, get_current_context, task

from include.elt_toolkit.assets import LANDING_REVIEWS
from include.elt_toolkit.config import ARCHIVE_DIR, FS_LANDING_CONN_ID, LANDING_DIR, POSTGRES_POOL, STAGING_SCHEMA
from include.elt_toolkit.defaults import default_args
from include.elt_toolkit.hooks.warehouse import WarehouseHook


# Task processes are FORKED from a long-lived worker and inherit its random
# state -> every run would draw the SAME 'random' numbers. SystemRandom reads
# from the OS entropy pool, so each task really gets fresh randomness.
rng = random.SystemRandom()

FILE_PATTERN = "reviews_*.csv"
REQUIRED_COLUMNS = ["review_id", "order_id", "review_score", "review_comment", "review_date"]
REJECTED_DIR = LANDING_DIR / "rejected"


# =============================================================================
# DAG 1: the real ingestion pipeline
# =============================================================================
@dag(
    dag_id="06_file_ingestion",
    description="Sensor-driven ingestion of partner CSV files",
    schedule="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args(),
    tags=["06-sensors", "deferrable", "files", "idempotency"],
    doc_md=__doc__,
)
def file_ingestion():
    wait_for_partner_file = FileSensor(
        task_id="wait_for_partner_file",
        fs_conn_id=FS_LANDING_CONN_ID,  # base path = include/landing
        filepath=FILE_PATTERN,  # glob patterns are allowed
        deferrable=True,  # wait in the triggerer (async), free the worker slot
        poke_interval=10,
        timeout=50 * 60,  # give up before the next hourly run starts
        soft_fail=True,  # no file within the timeout -> SKIPPED, not FAILED
    )

    @task
    def list_files() -> list[str]:
        files = sorted(str(p) for p in LANDING_DIR.glob(FILE_PATTERN))
        print(f"{len(files)} file(s) to process: {files}")
        return files

    @task(pool=POSTGRES_POOL, map_index_template="{{ file_name }}")
    def load_file(path: str) -> dict:
        ctx = get_current_context()
        file = Path(path)
        ctx["file_name"] = file.name

        df = pd.read_csv(file)
        missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
        if missing:
            REJECTED_DIR.mkdir(parents=True, exist_ok=True)
            shutil.move(str(file), REJECTED_DIR / file.name)
            print(f"REJECTED {file.name}: missing columns {missing}")
            return {"file": file.name, "status": "rejected", "rows": 0, "bad_rows": len(df)}

        # Row-level validation: keep good rows, count bad ones.
        df["review_score"] = pd.to_numeric(df["review_score"], errors="coerce")
        df["review_date"] = pd.to_datetime(df["review_date"], errors="coerce").dt.date
        valid = df["review_score"].between(1, 5) & df["review_date"].notna() & df["review_id"].notna()
        good, bad = df[valid].copy(), df[~valid]
        good["review_score"] = good["review_score"].astype(int)
        good["source_file"] = file.name

        hook = WarehouseHook()
        hook.ensure_schemas()
        # Idempotent per file: re-processing the same file replaces its rows.
        rows = hook.delete_insert(
            good[REQUIRED_COLUMNS + ["source_file"]],
            STAGING_SCHEMA,
            "landing_reviews",
            delete_where="source_file = %(f)s",
            parameters={"f": file.name},
        )
        ti = ctx["ti"]
        hook.record_load(
            dag_id=ti.dag_id,
            run_id=ti.run_id,
            task_id=ti.task_id,
            target_table=f"{STAGING_SCHEMA}.landing_reviews",
            mode="file_delete_insert",
            rows_loaded=rows,
            extra={"file": file.name, "bad_rows": len(bad)},
        )
        print(f"{file.name}: loaded {rows} rows, dropped {len(bad)} invalid rows")
        return {"file": file.name, "status": "loaded", "rows": rows, "bad_rows": len(bad)}

    @task(outlets=[LANDING_REVIEWS])
    def archive_files(results: list[dict], outlet_events=None) -> None:
        ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now().strftime("%Y%m%dT%H%M%S")
        for r in results:
            src = LANDING_DIR / r["file"]
            if r["status"] == "loaded" and src.exists():
                shutil.move(str(src), ARCHIVE_DIR / f"{stamp}__{r['file']}")
        outlet_events[LANDING_REVIEWS].extra = {"files": results}
        print("Processed:", results)

    files = list_files()
    wait_for_partner_file >> files
    archive_files(load_file.expand(path=files))


# =============================================================================
# DAG 2: helper that simulates the partner dropping a file
# =============================================================================
@dag(
    dag_id="06_simulate_partner_drop",
    description="Helper: writes a sample reviews CSV into the landing folder",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args(retries=0),
    params={
        "rows": Param(200, type="integer", minimum=1, maximum=100_000),
        "bad_rows": Param(0, type="integer", minimum=0, description="Rows with an invalid score/date"),
        "broken_header": Param(False, type="boolean", description="Write a file with a wrong header"),
    },
    tags=["06-sensors", "helper"],
)
def simulate_partner_drop():
    @task
    def write_file(params: dict | None = None) -> str:
        LANDING_DIR.mkdir(parents=True, exist_ok=True)
        rand = lambda n: "".join(rng.choices(string.hexdigits.lower(), k=n))  # noqa: E731
        today = datetime.now().date()
        rows = [
            {
                "review_id": rand(32),
                "order_id": rand(32),
                "review_score": rng.randint(1, 5),
                "review_comment": rng.choice(["otimo", "bom", "ruim", "chegou rapido", ""]),
                "review_date": (today - timedelta(days=rng.randint(0, 30))).isoformat(),
            }
            for _ in range(params["rows"])
        ]
        for _ in range(params["bad_rows"]):
            rows.append({**rows[0], "review_id": rand(32), "review_score": 42, "review_date": "not-a-date"})
        df = pd.DataFrame(rows)
        if params["broken_header"]:
            df = df.rename(columns={"review_score": "score"})
        path = LANDING_DIR / f"reviews_{datetime.now():%Y%m%dT%H%M%S}.csv"
        df.to_csv(path, index=False)
        print(f"Wrote {len(df)} rows to {path}")
        return str(path)

    write_file()


file_ingestion()
simulate_partner_drop()
