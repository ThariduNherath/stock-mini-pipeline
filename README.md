# Automated Stock Market Mini-Batch Pipeline

A cloud-free, fully containerized data engineering project: Airflow orchestrates
a 5-minute micro-batch that pulls live stock ticks from Yahoo Finance, cleans
and enriches them with Pandas, idempotently upserts them into Postgres, and
fires alerts on big price swings — all visualized on a live Streamlit dashboard.

```
stock-pipeline/
├── docker-compose.yml          # whole stack: Airflow + 2x Postgres + Streamlit
├── requirements-airflow.txt
├── requirements-streamlit.txt
├── .env.example
├── dags/
│   └── stock_pipeline_dag.py   # the DAG: extract >> transform >> load >> notify
├── scripts/
│   ├── extract.py              # Task 1
│   ├── transform.py            # Task 2
│   ├── load.py                 # Task 3
│   └── notify.py               # Task 4
├── sql/
│   └── init.sql                # warehouse schema, auto-run on first Postgres boot
├── streamlit_app/
│   └── app.py                  # live dashboard
└── data/, logs/, plugins/      # Airflow working dirs (mounted volumes)
```

## Prerequisites

- Docker Desktop installed and running
- Free ports on your laptop: `8080` (Airflow UI), `8501` (Streamlit), `5433` (Postgres warehouse)
- ~4GB RAM free for the containers

## Run it (Phase 1 setup, in one shot)

```bash
cd stock-pipeline
docker compose up -d
```

First boot takes a few minutes: Postgres initializes, `airflow-init` creates the
metadata DB + admin user, then the webserver/scheduler/streamlit containers
install their Python deps and start.

Check everything is healthy:

```bash
docker compose ps
docker compose logs -f airflow-init   # watch until it exits successfully
```

## Use it

1. **Airflow UI** → http://localhost:8080 (login `admin` / `admin`)
   Find the DAG `stock_market_mini_batch_pipeline`, toggle it **on** (unpause).
   It runs automatically every 5 minutes, or click ▶ to trigger a run immediately.

2. **Dashboard** → http://localhost:8501
   Auto-refreshes every 30s, pulling straight from the warehouse table.

3. **Inspect the warehouse directly** (DBeaver/pgAdmin or psql):
   ```
   Host: localhost   Port: 5433
   DB: stock_warehouse   User: stockuser   Password: stockpass
   ```
   ```sql
   SELECT * FROM stock_metrics ORDER BY event_timestamp DESC LIMIT 10;
   SELECT * FROM pipeline_alerts ORDER BY created_at DESC;
   ```

## Stop it

```bash
docker compose down        # keep data
docker compose down -v     # wipe Postgres volumes too (fresh start)
```

---

## Learning Roadmap (maps to the original blueprint phases)

Everything below is already wired up in this repo — use this as the order to
**read and understand** the code, not just run it. That's the actual lap exercise.

### Phase 1 — Local Infrastructure
Read `docker-compose.yml` top to bottom. Understand:
- Why there are **two** Postgres containers (Airflow's own metadata DB vs. your
  analytics warehouse) — never mix orchestrator state with your data layer.
- The `x-airflow-common` YAML anchor — avoids repeating the same env/volumes
  across 3 services.
- `depends_on: condition: service_healthy` — why naive `depends_on` isn't
  enough to guarantee Postgres is *actually* ready before Airflow touches it.

### Phase 2 — Core Processing (`scripts/`)
Read in this order: `extract.py` → `transform.py` → `load.py` → `notify.py`.
- `extract.py`: one ticker fetch wrapped in try/except so one bad symbol
  doesn't kill the whole batch.
- `transform.py`: anomaly-dropping logic (`open > 0`, `volume.notna()`).
  Try adding your own rule — e.g. drop rows where `high < low`.
- `load.py`: this is the most important file. Study the `ON CONFLICT ...
  DO UPDATE` clause — that's the entire idempotency requirement in 6 lines.
  Then study the `RECOMPUTE_SQL` window function — moving averages computed
  *in the database*, not in Pandas, so they self-heal on backfills.
- `notify.py`: simple threshold check + an audit table. Swap in your own
  Slack webhook URL in `.env` to see live alerts.

### Phase 3 — DAG Orchestration (`dags/stock_pipeline_dag.py`)
- Note the `extract_task >> transform_task >> load_task >> notify_task` line —
  this is the whole DAG graph definition.
- In the Airflow UI, open the DAG's **Graph** view and **Grid** view after a
  few runs. Click a task instance → **Logs** to see your `print()` statements.
- Open **XCom** tab on a task instance to see the actual data passed between
  `extract_task` and `transform_task` — this demystifies how tasks "talk."

### Phase 4 — Presentation & Alerts (`streamlit_app/app.py`)
- Note `@st.cache_resource` on `get_engine()` — avoids reopening a DB
  connection on every 30-second auto-refresh.
- `time.sleep(REFRESH_SECONDS); st.rerun()` is the simplest possible
  auto-refresh pattern in Streamlit.

## Suggested next exercises (good CV talking points)

- Swap the fixed 5-min Airflow cron for a custom **Timetable** that only
  triggers during NASDAQ market hours.
- Add a `dbt` layer on top of `stock_metrics` for cleaner transformation SQL.
- Replace `requirements-airflow.txt` pip-install-on-boot with a proper custom
  `Dockerfile` (faster restarts, more "production-like").
- Add a Great Expectations or simple `pandas`-based data quality check task
  between transform and load.
