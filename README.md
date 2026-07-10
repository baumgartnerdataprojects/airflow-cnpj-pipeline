# Airflow CNPJ Pipeline

Orchestration layer for [dbt-cnpj-snowflake](https://github.com/baumgartnerdataprojects/dbt-cnpj-snowflake):
an Airflow DAG that waits for Receita Federal's monthly CNPJ data release,
extracts it, stages it in Snowflake, and runs the dbt transformation layer
(seed → run → test → snapshot).

This project focuses on **orchestration**, not on re-implementing the
transformation logic — the actual modeling (staging, marts, SCD2 snapshot)
lives in the dbt project it triggers.

## What this project demonstrates

- **TaskFlow API** DAG (`@dag` / `@task`) mixing native Python tasks with
  `BashOperator` calls into the dbt CLI — a common real-world pattern for
  teams that don't run a managed dbt orchestrator.
- **A custom sensor** (`ReceitaFederalDumpAvailableSensor`) polling an
  external HTTP endpoint with `mode="reschedule"`, instead of a built-in
  sensor — the monthly dump has no fixed publish day, so the pipeline has to
  wait for it rather than assume a schedule.
- **A custom extraction task** downloading and unzipping the source files,
  isolated in `include/` so it's independently testable outside of Airflow.
- **DAG integrity tests** (`tests/test_dag_integrity.py`): no import errors,
  no cycles, every DAG tagged, every task has retries configured — a
  standard CI gate for Airflow projects, runnable with `pytest` against the
  `DagBag`.
- **Local Airflow via Docker Compose**, with a custom image (`Dockerfile`)
  adding the extra Python dependencies the DAG needs.

## Pipeline

```
check_dump_available (sensor)
        │
        ▼
extract_and_stage (download + unzip)
        │
        ▼
load_to_raw (COPY INTO Snowflake)
        │
        ▼
dbt_seed → dbt_run → dbt_test → dbt_snapshot
```

## Project structure

```
├── dags/
│   └── cnpj_elt_pipeline.py
├── plugins/
│   └── sensors/
│       └── receita_federal_sensor.py
├── include/
│   ├── operators/
│   │   └── receita_federal_extract.py
│   └── sql/
│       └── copy_into_raw.sql
├── tests/
│   └── test_dag_integrity.py
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── .env.example
```

## Running locally

1. Copy `.env.example` to `.env` and set `AIRFLOW_UID` (`id -u` on Linux/macOS)
   and your Snowflake credentials.
2. Clone [dbt-cnpj-snowflake](https://github.com/baumgartnerdataprojects/dbt-cnpj-snowflake)
   into `include/dbt_cnpj_snowflake` (the path the DAG's `dbt_*` tasks expect).
3. Start Airflow:
   ```
   docker compose up airflow-init
   docker compose up
   ```
4. Open `localhost:8080` (user/password: `admin`/`admin`) and unpause `cnpj_elt_pipeline`.
5. Run the DAG integrity tests:
   ```
   pip install -r requirements.txt apache-airflow==2.9.3 pytest
   pytest tests/
   ```

## About

Personal project exploring orchestration patterns for a dbt + Snowflake
pipeline. I work as a Data Engineer with dbt and Snowflake in production —
see [my profile](https://github.com/baumgartnerdataprojects) for more.
