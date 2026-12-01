# Data Engineering: Spark batch and CDC streaming

[![CI](https://github.com/heejune9902-create/data-engineering/actions/workflows/ci.yml/badge.svg)](https://github.com/heejune9902-create/data-engineering/actions/workflows/ci.yml)

English | [한국어](README.ko.md)

Two pipelines I built on one laptop with Docker to practice data engineering end to end: loading, modeling, orchestration, data quality checks and failure recovery.

| Pipeline | What it does | Stack |
|---|---|---|
| [batch-orders](batch-orders) | Builds a partitioned order mart and per-customer activity table from 3 brands' orders | PySpark, Airflow, Parquet, Docker Compose |
| [cdc-reviews](cdc-reviews) | Streams review changes from Postgres into a star schema, then injects failures and checks that nothing is left wrong | Postgres, Debezium, Kafka, Python |

> This is a personal learning project, not a production or client system. Data is public or synthetic, and all numbers below come from a single laptop.

---

## 1. Review CDC pipeline (`cdc-reviews`)

![CDC pipeline architecture](docs/images/cdc-reviews-architecture.png)

**Problem.** Incremental batches that poll `updated_at` cannot see deletes and lag behind edits. I wanted every change in the source to reach the analytics tables exactly once, even when parts of the pipeline fail.

**How it works**
- Postgres 16 (source, logical WAL) → Debezium 2.7 (`pgoutput`) → Kafka 3.8 (3 partitions, key = review ID) → Python consumer → analytics Postgres star schema.
- The consumer writes one DB transaction per batch, upserts by review ID, skips versions older than the stored one, masks phone numbers in review text, and commits Kafka offsets only after the DB commit.
- Messages that fail 3 times go to a dead-letter topic; `recover_dlt.py` re-applies them from the source.
- `daily_check.py` compares source and analytics rows by ID and text hash and re-applies only what differs.
- Data: 200,000 public Naver shopping reviews; products, customers and timestamps are synthetic.

**How it was tested.** `simulate.py` writes every change to a separate answer log that never touches the source DB. Each scenario is scored against that log, not against the pipeline's own counts.

![CDC results](docs/images/cdc-reviews-results.png)

| Scenario | What was injected | Final diff |
|---|---|---|
| Normal load | 500 edits, 100 deletes, 200 inserts | 0 (p50 0.7 s, p95 1.1 s) |
| Consumer killed | killed mid-batch, restarted | 0 (1,500 duplicates absorbed) |
| Burst | 20,000 edits in 1.1 s | 0 (max lag 19,500, cleared in 32 s) |
| CDC stopped | Debezium off for 60 s during 1,100 edits | 0 (caught up 17 s after restart) |
| Bad messages | 20 processing failures + 5 malformed | 20 → 0 via DLT recovery |
| Lost events | consumer bug skips 1% | 50 → 0 via daily check |
| Out of order | 100 stale edits resent | 0 (all skipped as older) |

- **Scaling at 1,200 changes/s:** 627/s with 1 consumer, 1,113/s with 3. A 4th consumer sat idle because the topic has 3 partitions.
- **CDC vs. incremental batch:** under the same load, CDC reflected all 294 deletes that 10 s and 60 s `updated_at` batches missed, at p95 latency 1.19 s.

## 2. Batch order mart (`batch-orders`)

![Batch pipeline architecture](docs/images/batch-orders-architecture.png)

**Problem.** Three brands store orders and customer IDs differently. The goal was a clean fact/dimension model and a daily activity table that can answer "when did this customer come back, and when did they stop?"

**How it works**
- `generate_orders.py` creates synthetic data (default 200K customers, 3M orders, 60 days) with brand-specific ID and phone formats, written as CSV partitioned by `brand=` and `dt=`.
- `build_order_mart.py` (Spark) reads with explicit schemas, checks that `order_id` is unique, and writes `fact_orders` (Parquet, partitioned by `dt`), `dim_customer` and `f_purchase__ukey__daily`. Daily totals are reconciled against the fact table.
- `build_activity_detail.py` (Spark) checks that customer × date is unique, then uses window functions (`row_number`, `lag`, `lead`) to compute revisit gaps (`retain_days`), time to next visit (`churn_days`) and the last visit flag.
- An Airflow DAG (`order_batch_pipeline`) runs the two Spark jobs in order with `DockerOperator` and one retry. Reruns overwrite each output table in full, so a retry never duplicates rows.

**Benchmarks** (run separately)
- `explore_orders.py`: execution plans and the effect of shuffle partition counts.
- `benchmark_joins.py`: broadcast vs. sort-merge joins, salting and AQE skew-join handling, with automatic optimizations turned off for a fair baseline.
- `benchmark_engines.py`: pandas vs. Spark for CSV reads and aggregation.

---

## Quick start

Requirements: Docker, Python 3.11.

```bash
python scripts/init_env.py      # creates local .env files
```

Then follow the step-by-step guides (in Korean) in [batch-orders/README.md](batch-orders/README.md) and [cdc-reviews/README.md](cdc-reviews/README.md). Spark jobs run in Docker Compose; CDC scripts run in a Python virtual environment.

## Tests and lint

```bash
python -m pip install -r requirements-dev.txt
python -m pytest
python -m ruff check .
```

Tests cover the order generator (every order references a customer and lands in the right date partition) and the review event logic (phone masking, stable customer keys, duplicate detection, update and delete handling, failure injection).

## Repository layout

```
batch-orders/
  scripts/generate_orders.py     synthetic orders and customers
  jobs/                          Spark jobs and benchmarks
  airflow/                       DAG, Dockerfile and Compose for Airflow
cdc-reviews/
  consumer.py                    Kafka → star schema
  recover_dlt.py, daily_check.py recovery and reconciliation
  simulate.py, run_scenarios.py  answer log and failure scenarios
  batch_compare/                 incremental-batch baseline
  sql/                           source and warehouse schemas
examples/docker-service/         minimal container example
tests/                           pytest suite
docs/images/                     diagrams used in this README
```

## Limits

- Laptop-scale numbers on public or synthetic data; nothing here was tuned for or run in production.
- The incremental-batch baseline polls `updated_at`, so it cannot detect deletes by design. That gap is what the comparison measures.
- The Airflow Compose file is adapted from the Apache Airflow local example ([NOTICE](third_party/airflow/NOTICE)).

## License

[MIT](LICENSE). The adapted Airflow Compose configuration remains under the Apache License 2.0 ([NOTICE](third_party/airflow/NOTICE)).
