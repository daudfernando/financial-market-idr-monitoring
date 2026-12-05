# Financial Market & IDR Exposure Monitoring

**End-to-end financial data engineering | Batch ingestion, event replay, data quality, and analytics**

This portfolio project builds an auditable data pipeline that combines historical US financial-sector equity prices with Bank Indonesia's official JISDOR USD/IDR exchange rates. It turns separate market and FX datasets into consistent, traceable analytical models for monitoring indicative asset values in Indonesian rupiah.

Built by Daud Fernando as a Data Engineering capstone at Purwadhika (JCDEAH-009).

## Business problem

A financial analyst monitoring foreign-currency assets needs to understand how both market prices and exchange rates affect their indicative domestic-currency value. Combining these datasets manually makes it difficult to maintain consistent dates, reproduce results, identify missing records, and trace dashboard figures back to their sources.

This project demonstrates how an automated data platform can address those challenges through:

- Scheduled ingestion of official daily exchange rates.
- Historical market-event replay through Kafka.
- Validated and deduplicated data in cloud storage and a data warehouse.
- Reusable analytical models with source-to-mart reconciliation.
- Monitoring views for comparing financial stocks and tracking indicative IDR values and returns.

## Data sources and scope

| Dataset | Source and grain | Purpose |
| --- | --- | --- |
| USD/IDR exchange rate | Bank Indonesia JISDOR; date and currency | Currency conversion |
| JPM, BAC, GS, MS | Yahoo Finance via yfinance; one-minute historical bars | Historical equity prices and comparison |
| Equity reference data | Manual reference list; one row per symbol | Company and currency attributes |
| Analytical marts | Prices, exchange rates, and equity dimensions | Per-share indicative values, returns, and simulated signals |

The indicative valuation assumes one share. SMA3/SMA8 signals are simulated rules, not backtested investment strategies or recommendations. Dates depend on source availability, including weekends and market holidays. Kafka replays historical data; it is not a live market-price feed.

## Architecture

```mermaid
flowchart LR
  BI[Bank Indonesia JISDOR] --> B[Airflow or manual execution]
  B --> G[GCS raw]
  G --> S[Spark]
  S --> P[GCS processed]
  P --> FX[BigQuery fact_jisdor_daily]
  Y[Historical Yahoo Finance prices] --> K[Python producer, Kafka, consumer]
  K --> R[GCS raw and validated]
  R --> ST[BigQuery equity snapshot]
  K --> E[GCS per-event raw and BigQuery demo tables]
  FX --> D[dbt]
  ST --> D
  DIM[dim_saham] --> D
  D --> M[Monitoring and latest marts]
  M --> L[Looker or HTML dashboard]
  B -. Failure alert .-> MAIL[Local Mailpit]
```

![Pipeline architecture](docs/arsitektur_project_icons.png)

The batch workflow supports both scheduled Airflow execution and manual execution using the same YAML configuration. Snapshot replay loads GCS data after all messages have been processed, then dbt builds the analytical marts. The per-event streaming demonstration inserts into separate tables and does not automatically refresh the dashboard marts.

## Technology stack

| Layer | Tools |
| --- | --- |
| Extraction and application logic | Python, BI JISDOR, yfinance |
| Orchestration | Apache Airflow, YAML |
| Event streaming | Apache Kafka |
| Batch transformation | Apache Spark |
| Cloud storage | Google Cloud Storage |
| Data warehouse | BigQuery |
| Analytics engineering | dbt, SQL |
| Presentation | Looker-compatible marts, HTML dashboard |
| Local infrastructure and alerts | Docker Compose, Mailpit |
| Testing and code quality | unittest, dbt tests, Ruff |

## Engineering design and reliability

| Control | Approach |
| --- | --- |
| Data contracts | Validate market-event structure before downstream processing |
| Raw data integrity | Validate raw-data hashes |
| Duplicate records | Apply deduplication checks |
| Reconciliation | Compare loaded record counts, date coverage, and mart outputs |
| Failure handling | Test sink failures and stop dependent tasks when required stages fail |
| Traceability | Document data grain, medallion layers, and dbt lineage |
| Reusable orchestration | Share business logic between Airflow tasks and manual commands |
| Secrets management | Keep generated environment files and credentials local |

These controls are documented in the repository and represented in its validation and testing workflows. Measured throughput, latency, and test-pass totals are not claimed here without recorded benchmark results.

## Repository structure

```text
jalankan.py                     CLI entry point
config/pipeline_kurs.yaml        Task IDs, parameters, dependencies, schedule
operator_pipeline/              Airflow operators, execution, connections, alerts
scripts/
  ekstraksi/                    Extract exchange rates and equity history
  transformasi/                 Clean exchange rates with Spark
  pemuatan/                     Persist sources and load the warehouse
  streaming/                    Event contracts, producer, consumer, replay
  pipeline/                     Preparation and end-to-end replay orchestration
  validasi/                     Reconciliation, date coverage, mart validation
  persiapan/                    Local configuration and bucket setup
  laporan/                      Dashboard, Excel, and dbt Docs exports
analytics/models/               Silver, dimensions, gold, and dbt tests
airflow/                        DAG and Spark image
```

All exchange-rate tasks use `OperatorKurs`; business logic is not duplicated inside the DAG. Existing BigQuery model names are retained for dashboard compatibility. The original command and file names are preserved.

## Getting started (Windows PowerShell)

Prerequisites:

- Python 3.11 or later
- Docker Desktop with Linux containers
- Google Cloud CLI
- Authorized access to a configured GCS and BigQuery project

Spark runs inside the Airflow container. The original capstone uses the GCP project `jcdeah-009` in `asia-southeast2`. Public repository access does not grant access to that cloud project. Use your own authorized cloud resources and verify the configuration and billing before running.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
gcloud auth application-default login
.\.venv\Scripts\python.exe jalankan.py siapkan-airflow
docker compose --env-file .env.airflow -f compose.yaml -f compose.streaming.yaml -f compose.analytics.yaml --profile streaming --profile analytics build airflow market dbt
docker compose --env-file .env.airflow -f compose.yaml -f compose.streaming.yaml -f compose.analytics.yaml --profile streaming --profile analytics up -d --wait airflow kafka
```

If a bucket is not available, the original setup command is:

```powershell
.\.venv\Scripts\python.exe jalankan.py siapkan-bucket --project jcdeah-009 --bucket jcdeah-009-daud-finalproject --use-local-adc
```

Replace the project and bucket arguments with your authorized resource names as needed, and review all related configuration. The generated `.env.airflow` file and credentials must remain local.

## Running the pipeline

| Operation | PowerShell command |
| --- | --- |
| Refresh sources through analytical marts | `.\.venv\Scripts\python.exe jalankan.py siapkan-data` |
| Refresh the equity archive only | `.\.venv\Scripts\python.exe jalankan.py ambil-saham --activate` |
| Run the full replay through marts | `.\.venv\Scripts\python.exe jalankan.py replay-lengkap` |
| Execute the batch manually in the Spark container | `docker compose --env-file .env.airflow -f compose.yaml exec -T airflow python jalankan.py batch` |
| Inspect three Kafka messages | `.\.venv\Scripts\python.exe jalankan.py lihat-kafka` |
| Audit analytical marts | `.\.venv\Scripts\python.exe jalankan.py periksa-mart --use-local-adc` |
| Refresh lineage documentation | `.\.venv\Scripts\python.exe jalankan.py lihat-lineage --refresh` |

Run only one preparation process at a time. The `siapkan-data` command extracts the sources, waits for successful completion of the batch DAG, then runs replay and dbt. The pipeline stops if a required stage fails.

For a limited per-event streaming demonstration after initial data setup:

```powershell
docker compose --env-file .env.airflow -f compose.yaml -f compose.streaming.yaml --profile streaming run --rm market /workspace/jalankan.py replay-event --limit 40 --interval 2
```

To execute a transformation for an existing source run:

```powershell
docker compose --env-file .env.airflow -f compose.yaml exec -T airflow python jalankan.py batch --task transform_spark --run-id SOURCE_RUN_ID
```

The source run ID must come from a valid extraction with raw data already uploaded to GCS. Automatic execution uses the `jisdor_daily` DAG at 18:00 WIB (UTC+7), while the container is running and the DAG is unpaused. See the batch documentation for alert-testing instructions.

## Testing and validation

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
.\.venv\Scripts\python.exe -m ruff check .
docker compose --env-file .env.airflow -f compose.yaml exec -T airflow python -m unittest discover -s tests -p test_spark_batch.py -v
docker compose --env-file .env.airflow -f compose.yaml -f compose.analytics.yaml --profile analytics run --rm dbt build
```

Local unit tests do not require cloud credentials. Spark tests run inside the container; dbt build requires BigQuery access. Validation covers event contracts, raw hashes, deduplication, load counts, sink failures, reconciliation, and failure propagation.

## Analytical outputs and demo

- Historical monitoring model: `mart_stock_monitoring`.
- Latest-status model: `mart_stock_latest`.
- BigQuery datasets: `daud_finalproject` and `daud_finalproject_demo`.
- HTML dashboard: [dashboard/index.html](dashboard/index.html); data is regenerated by the pipeline.
- Looker: connect the historical and latest marts. A public report URL is not currently provided.
- Local services: [Airflow](http://localhost:8085), [Mailpit](http://localhost:8025), [dbt Docs](http://localhost:8086).
- [BigQuery console](https://console.cloud.google.com/bigquery?project=jcdeah-009) (authorized users only).

## Further documentation

The linked technical guides retain their original file names and may be in Indonesian.

- [Module standards, error handling, and development](docs/standar_pengembangan.md)
- [Manual and automated batch processing](docs/bigquery_batch.md)
- [Streaming ingestion and per-event evidence](docs/streaming_ingestion.md)
- [Medallion architecture, grain, and lineage](docs/medallion_bronze_silver_gold.md)
- [Transformations and analytical mart usage](docs/demo_analytics.md)
- [Signal definitions](docs/stock_signals.md)

## Limitations and next steps

- Historical market replay is not a live data feed. Yahoo Finance minute-level history has availability limits; older replay dates require an existing local archive.
- The per-event demo writes to separate tables and does not automatically refresh dashboard marts.
- PostgreSQL serves as Airflow metadata storage. Business-table ingestion from PostgreSQL, HTML scraping, and Dataflow are outside the current implementation.
- Credentials, local data, exported results, and presentation notes are not published.
- Publishing source code does not transfer rights to third-party data.
- Potential enhancements include documented runtime benchmarks, automated CI validation, and a publicly accessible demo with non-sensitive data.

## Sources

- [Bank Indonesia JISDOR web service](https://www.bi.go.id/biwebservice/wskursbi.asmx?op=getSubKursJisdor3)
- [Yahoo Finance](https://finance.yahoo.com/)
- [yfinance documentation](https://ranaroussi.github.io/yfinance/)

---

**Author:** [Daud Fernando](https://github.com/daudfernando) · Data Engineering & Analytics | Banking & Financial Services

Independent educational portfolio project; not a production banking or investment system.
