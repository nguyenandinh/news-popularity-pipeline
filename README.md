# News Popularity Data Engineering Pipeline

An end-to-end batch data engineering project that processes news popularity data using **AWS S3, Python, PySpark, Apache Airflow, Docker, PostgreSQL, and SQL**.

The project demonstrates data ingestion, data quality validation, batch transformation, data warehousing, and workflow orchestration.

## 1. Project Overview

This project uses the **Online News Popularity dataset (UCI Machine Learning Repository)** to simulate a batch-oriented data engineering workflow.

The pipeline follows a **Bronze–Silver–Gold architecture**:

- **Bronze:** Store raw CSV batches in AWS S3.
- **Ingestion:** Download selected batches from S3 using Python and boto3.
- **Silver:** Validate and transform data using PySpark.
- **Quarantine:** Isolate records that fail data quality checks.
- **Gold:** Load clean records into a PostgreSQL dimensional data warehouse.
- **Orchestration:** Use Apache Airflow and Docker to stage each batch (local or S3), transform it, and load Gold.

## 2. Architecture

```text
UCI Online News Popularity Dataset
                 |
                 v
      Synthetic Batch Generator
                 |
                 v
         AWS S3 (Bronze)
                 |
                 | Python + boto3
                 v
         Local Bronze CSV
                 |
                 | Apache Airflow + Docker
                 v
         PySpark Validation
            /          \
           v            v
    Silver Parquet   Quarantine Parquet
           |
           v
    PostgreSQL Gold Warehouse
           |
           v
       SQL Analytics
```

**Orchestration scope:** The DAG accepts one YYYYMMDD batch per run and supports local or S3 staging before transformation and Gold loading.

## 3. Technology Stack

| Component | Technology |
|---|---|
| Programming | Python |
| Cloud storage | AWS S3 |
| Cloud ingestion | boto3 |
| Data processing | PySpark |
| File format | CSV, Parquet |
| Orchestration | Apache Airflow |
| Containerization | Docker, Docker Compose |
| Data warehouse | PostgreSQL |
| Analytics | SQL |
| Version control | Git, GitHub |

## 4. Data Quality and Processing Results

Previous project run: three simulated daily batches of 1,000 records. The offline regression test reproduces the Silver and quarantine counts using a deterministic fixture; it does not contact AWS or PostgreSQL.

| Metric | Result |
|---|---:|
| Total input records | 3,000 |
| Valid Silver records | 2,940 |
| Quarantined records | 60 |
| Gold warehouse records | 2,940 |
| Duplicate URLs in Gold | 0 |

Implemented validation rules include:

- Positive article share counts.
- Sentiment values within the expected range.
- Valid weekday one-hot encoding.
- Nonblank URLs, nonnegative counts, channel flags, and weekend consistency.
- Duplicate URL detection.
- Record-count reconciliation between Bronze, Silver, and Quarantine.

Invalid records are separated into Quarantine Parquet datasets rather than silently discarded.

## 5. Airflow Orchestration

The primary DAG is `news_silver_to_gold`.

```text
stage_bronze → transform_silver → load_gold
```

Trigger with `batch_id` (YYYYMMDD) and `ingestion_mode` (`local` or `s3`).
Run separately for each prepared batch. In S3 mode, the generated batch is uploaded
with conditional-create semantics and then downloaded. S3 credentials are configured
as an Airflow connection, not committed. Local mode requires no AWS credentials.

## 6. Gold Data Warehouse

The Gold layer uses a dimensional model with the following tables:

- `gold.fact_news_popularity`
- `gold.dim_channel`
- `gold.dim_sentiment`
- `gold.dim_weekday`

The fact table supports downstream SQL analysis of news popularity across channels, sentiment categories, and weekdays.

The final validation confirmed **2,940 records, 2,940 distinct URLs, and zero duplicate URLs**.

## 7. Repository Structure

```text
dags/                    Airflow DAG definitions
docker/                  Docker image configuration
docs/                    Data quality documentation
sql/                     Gold schema and analytics SQL
src/
  generator/              Batch data generation
  ingestion/              AWS S3 download
  profiling/              Source data profiling
  transformation/         PySpark Silver and Quarantine
  loading/                PostgreSQL Gold loading
tests/                   Validation and integration tests
docker-compose.yaml      Local Airflow and ETL services
requirements.txt         Python dependencies
```

## 8. Running the Project

### Prerequisites

- Python and the dependencies in `requirements.txt`
- Docker Desktop and Docker Compose
- AWS credentials with access to the configured S3 bucket
- PostgreSQL with the Gold database and schema initialized
- An Apache Airflow connection for the Gold database

### Offline validation

```bash
python -m pip install -r requirements.txt
python -m pytest -q
```

Requires Python 3.11+ and Java 17+. Tests generate a temporary 61-column
synthetic source, process three batches, verify Parquet output, and test
quarantine and S3 upload logic without networking or cloud charges.

### Docker / Airflow workflow

1. Place the UCI CSV at `data/source/popularity.csv`; run
   `python src/generator/generate_data.py` (three demo batches).
2. Create `.env` locally with `NEWS_PROJECT_ROOT` set to the absolute host checkout
   path (use forward slashes on Windows), plus `AIRFLOW_DB_PASSWORD`,
   `AIRFLOW_API_SECRET_KEY` and `AIRFLOW_FERNET_KEY`. Create the data directory first.
3. Run `docker compose build etl` and `docker compose up -d`.
4. Configure Airflow connection `news_gold_postgres` with a reachable PostgreSQL
   database and appropriate permissions. Gold schema and dimension seeds are
   initialized idempotently by the loader.
5. For S3 mode, create connection `news_s3` with access key in Login,
   secret key in Password, and Extra JSON with `bucket`, `region_name`, optionally
   `aws_session_token`. Use a restricted test bucket. Local mode skips S3.
6. Trigger `news_silver_to_gold` with one batch ID; repeat for the other batches.
7. Execute `sql/03_gold_analytics.sql` on PostgreSQL.

The revised Docker/Airflow/S3 path requires integration verification in the
target environment. The offline CI does not exercise live S3 or Airflow.

## 9. Key Learnings

This project provided hands-on experience with:

- Designing a layered batch data pipeline.
- Working with AWS S3 and Python-based ingestion.
- Implementing data quality rules and quarantine handling in PySpark.
- Writing partitioned Parquet datasets.
- Building a dimensional PostgreSQL data warehouse.
- Orchestrating dependent ETL tasks with Apache Airflow.
- Running and troubleshooting ETL workloads with Docker.
- Validating pipeline output using SQL and record reconciliation.

## 10. Future Improvements

- Verify the revised S3-mode DAG in a disposable integration environment.
- Run integration tests with portable Docker configuration on Linux and Windows.
- Extend CI with a disposable PostgreSQL Gold integration test and Airflow DAG import check.
- Improve monitoring, alerting, and operational logging.
