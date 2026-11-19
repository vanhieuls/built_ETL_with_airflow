# plugins/

This folder is for **real Airflow plugins**: classes that subclass
`airflow.plugins_manager.AirflowPlugin` to extend Airflow itself, for example:

- UI extensions (FastAPI apps, React views, external menu links)
- custom macros available in Jinja
- listeners (react to task and DAG lifecycle events)
- custom timetables

Reusable *pipeline code* (hooks, operators, sensors, notifiers) does **not**
belong here. It lives in `include/elt_toolkit/`. Here's why:

| | `plugins/` | `include/` |
|---|---|---|
| Imported | once, when each Airflow component starts (`lazy_load_plugins=False` in Astro) | freshly by every task / parse |
| After editing | `astro dev restart` required | picked up by the next task run |
| Import path | `from my_plugin import ...` | `from include.elt_toolkit import ...` |

This project hit that difference while it was being built: an operator fix in
`plugins/` was ignored by running tasks until the scheduler restarted.
