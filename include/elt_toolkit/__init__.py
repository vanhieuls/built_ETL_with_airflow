"""
elt_toolkit - reusable building blocks shared by every DAG in this project.

Why does this live in `include/` and not in `plugins/`?
    * Astro sets PYTHONPATH=/usr/local/airflow, so `include.elt_toolkit` is
      importable from every component (dag-processor, worker, triggerer).
    * Each task runs in a fresh process that imports this package anew, so an
      edit here is picked up by the NEXT task run - no restart needed.
    * `plugins/` is different: Airflow imports it ONCE at component start-up
      (Astro sets lazy_load_plugins=False) and forked task processes inherit
      that cached copy. Edits there need `astro dev restart`. Keep `plugins/`
      for real Airflow plugins (UI views, macros, listeners, timetables).

Layout
    config.py            - connection ids, schemas, pools, table catalogue
    assets.py            - Asset objects used for data-aware scheduling
    hooks/warehouse.py   - custom Hook (extends PostgresHook)
    operators/           - custom Operator (MySQL -> Postgres transfer)
    sensors/             - custom Sensor (waits for rows in MySQL)
    notifiers.py         - custom Notifier used for alerting callbacks
"""
