# Airflow CDC Books Pipeline

End-to-end data engineering pipeline that scrapes book data, enriches prices with a GBP/EUR exchange rate, and stores the results in PostgreSQL with trigger-based Change Data Capture (CDC).

## What it shows

- Apache Airflow DAG orchestration
- Python ETL tasks with XCom handoff
- PostgreSQL schema design
- PostgreSQL `INSERT ... ON CONFLICT DO UPDATE` with CDC audit logging
- Docker Compose local environment
- CLI helper for inspecting CDC results

## Architecture

```mermaid
flowchart LR
    source[books.toscrape.com] --> scrape[scrape_books]
    scrape --> convert[convert_prices]
    fx[open.er-api.com GBP/EUR] --> convert
    convert --> store[store_with_cdc]
    store --> books[(PostgreSQL books)]
    books --> trigger[CDC trigger]
    trigger --> cdc[(books_cdc_log)]
    cdc --> report[cdc_report]
```

## Project structure

```text
dags/                 Airflow DAG definition
scripts/              CDC inspection and standalone smoke-test helpers
sql/                  PostgreSQL schema, tables, views, and CDC trigger
docker-compose.yml    Local Airflow, PostgreSQL, Redis, worker, and Flower stack
```

## DAG Tasks

| Task | Purpose |
| --- | --- |
| `scrape_books` | scrape titles, GBP prices, ratings, and stock status |
| `convert_prices` | enrich each row with EUR price and exchange rate |
| `store_with_cdc` | upsert rows into PostgreSQL |
| `cdc_report` | query the audit log and print a CDC summary |

## Run

Start the local stack:

```bash
docker compose up -d
```

Open Airflow at `http://localhost:8080` and trigger `books_scrape_pipeline` manually.

This local demo uses Airflow SimpleAuth with all users treated as admins. Do not use this authentication mode in production.

Stop the stack:

```bash
docker compose down
```

Reset all local data:

```bash
docker compose down -v
```


## Execution Evidence

The pipeline was run locally with Docker Compose. The screenshots below show the Airflow DAG, successful task execution, and CDC output from PostgreSQL.

![Airflow DAG list with latest run](docs/images/airflow-dag-list-latest-run.png)

![Airflow DAG grid success](docs/images/airflow-dag-grid-success.png)

![Airflow DAG graph success](docs/images/airflow-dag-graph-success.png)

![CDC summary output](docs/images/cdc-summary-output.png)

![CDC changes output](docs/images/cdc-changes-output.png)

## Inspect CDC Output

After the DAG succeeds, inspect the PostgreSQL CDC tables:

```bash
uv run python scripts/query_cdc.py --summary
uv run python scripts/query_cdc.py --changes
uv run python scripts/query_cdc.py --books
```

Useful direct SQL:

```sql
SELECT * FROM v_cdc_summary;
SELECT * FROM v_recent_changes;
SELECT * FROM v_books_with_history;
```

## Standalone Smoke Test

This checks the scrape/enrichment logic without Airflow or PostgreSQL:

```bash
uv run python scripts/test_pipeline.py
```

## Local Checks

Use these shell checks before publishing changes:

```bash
uv run ruff check dags scripts
uv run python scripts/test_pipeline.py
```

Keep local runtime files out of Git: `.venv/`, `.ruff_cache/`, `__pycache__/`, `.env`, and `logs/`.

## Notes

This is a local portfolio project, not a production deployment. The Docker Compose credentials are development-only. For production, secrets should come from a secret manager and the scraper/API calls should have stronger retry and rate-limit handling.

The DAG reads PostgreSQL through the Airflow connection `books_postgres`, provided locally by `AIRFLOW_CONN_BOOKS_POSTGRES` in Docker Compose. The project passes a small scraped dataset through XCom for demo clarity; larger production datasets should pass file/object-storage references instead of full records.
