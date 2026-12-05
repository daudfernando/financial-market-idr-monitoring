# Historical Market Event Replay and Streaming Validation

This guide demonstrates how historical one-minute price bars for JPM, BAC, GS, and MS move through a local Kafka broker into Google Cloud Storage (GCS) and BigQuery. It also describes how to collect reproducible engineering evidence for a technical interview.

**Scope:** Historical prices downloaded via yfinance are replayed one event at a time. Source event timestamps remain unchanged; replay timestamps reflect the current execution. This is not a live market feed.

## 1. Event lifecycle

| Stage | Implementation and observable evidence |
| --- | --- |
| Source | The active local candidate is selected by the `input` field in `config/current_market_replay.json`. The command selects the latest N bars and publishes them chronologically. |
| Python producer | Creates events and publishes them to Kafka. Terminal output `[KIRIM]` indicates broker acknowledgement. |
| Kafka | Uses topic `market.incremental.<lowercase_run_id>`, with a single partition and ordered offsets. |
| Python consumer | Validates schema, symbol, USD currency, positive finite price, timestamps, and event identity. Output `[TERIMA offset=...]` indicates receipt and validation. |
| GCS | Stores one raw JSON envelope per offset before the BigQuery insert. The raw payload is preserved as `value_base64` alongside Kafka metadata. |
| BigQuery | Uses `insert_rows_json` to send one event per request to `daud_finalproject.demo_streaming_events`. Output `[BIGQUERY]` indicates API acceptance, not query visibility. |
| Verification | In-run SELECT queries and final reconciliation check whether rows are queryable. The view `daud_finalproject_demo.demo_streaming_events` deduplicates events within a run. |

Kafka and the consumer run in local Docker containers. The capstone's GCS and BigQuery resources use project `jcdeah-009`. Dataflow is not used in this path.

## 2. Prerequisites

From the repository root in Windows PowerShell, complete the [README setup](../README.md). Docker Desktop must be running, Application Default Credentials (ADC) must have authorized GCS and BigQuery access, and the initial snapshot tables must exist.

Prepare the complete dataset:

```powershell
.\.venv\Scripts\python.exe jalankan.py siapkan-data
```

This refreshes the active candidate, executes batch processing, and builds the marts. To refresh only the market-price candidate in an already configured environment:

```powershell
.\.venv\Scripts\python.exe jalankan.py siapkan-data --stocks-only
```

The stocks-only mode does not update BigQuery. The most recent source date depends on actual data availability.

## 3. Run a controlled replay

In the first terminal:

```powershell
docker compose --env-file .env.airflow -f compose.yaml -f compose.streaming.yaml --profile streaming up -d --wait kafka
docker compose --env-file .env.airflow -f compose.yaml -f compose.streaming.yaml --profile streaming run --rm market /workspace/jalankan.py replay-event --limit 40 --interval 2
```

The command creates a run-specific topic and requests replay of the latest 40 bars. The producer interval is two seconds; total runtime also depends on the cloud sinks. Producer and consumer log messages may interleave differently because the producer can run faster than the consumer.

Follow these evidence checkpoints:

1. Record the `RUN_ID` and the source range displayed under `SUMBER TERPILIH`.
2. `[KIRIM]` indicates broker acknowledgement.
3. `[TERIMA offset=...]` indicates consumer receipt and validation.
4. `[BIGQUERY .../40]` indicates API acceptance.
5. `[CEK SAAT RUN]` reports the count already visible through SELECT while the consumer runs.
6. `SUKSES: 40 pesan diverifikasi` is the expected success message when final reconciliation passes. An error or incomplete run is not evidence of success.

## 4. Inspect Kafka independently

After at least three messages have been published, open a second terminal at the repository root:

```powershell
.\.venv\Scripts\python.exe jalankan.py lihat-kafka
```

This independent reader displays the topic, partition, keys, and offsets for three messages from the broker. It does not read local files or resend data to BigQuery. By default, it selects the most recent incremental topic. To inspect a specific run:

```powershell
.\.venv\Scripts\python.exe jalankan.py lihat-kafka --topic NAMA_TOPIC
```

Replace `NAMA_TOPIC` with the actual topic name.

## 5. Verify warehouse ingestion

Open the [BigQuery console](https://console.cloud.google.com/bigquery?project=jcdeah-009), using an authorized account. Adapt project identifiers to your own configured resources.

Replace the placeholder with the current terminal run ID and repeat the query while the consumer is active:

```sql
SELECT
  demo_run_id,
  COUNT(*) AS visible_events,
  MAX(sink_requested_at) AS latest_insert_request
FROM `jcdeah-009.daud_finalproject_demo.demo_streaming_events`
WHERE demo_run_id = 'RUN_ID_DARI_TERMINAL'
GROUP BY demo_run_id;
```

There may be no result before the first event is queryable. The editor does not refresh automatically; rerun the query and disable cached results if necessary. Counts can increase in batches because querying is slower than individual inserts.

Inspect individual events:

```sql
SELECT
  kafka_offset,
  symbol,
  price_usd,
  event_timestamp AS source_price_time,
  replayed_at AS replay_time,
  consumer_received_at,
  sink_requested_at,
  event_id
FROM `jcdeah-009.daud_finalproject_demo.demo_streaming_events`
WHERE demo_run_id = 'RUN_ID_DARI_TERMINAL'
ORDER BY kafka_offset;
```

The source event timestamp refers to the historical price bar. The replay, consumer, and sink request timestamps describe the current pipeline execution. The sink request timestamp is **not** the BigQuery server commit timestamp. A successful 40-event run should produce a visible count of 40.

Cloud objects (authorized access required): [physical ingestion table](https://console.cloud.google.com/bigquery?project=jcdeah-009&p=jcdeah-009&d=daud_finalproject&t=demo_streaming_events&page=table) and [deduplicated view](https://console.cloud.google.com/bigquery?project=jcdeah-009&p=jcdeah-009&d=daud_finalproject_demo&t=demo_streaming_events&page=table).

## 6. Inspect immutable raw evidence

Open the [incremental GCS folder](https://console.cloud.google.com/storage/browser/jcdeah-009-daud-finalproject/final-project/demo/incremental?project=jcdeah-009), select the run ID, and inspect its `raw/` folder.

Files such as `000000.json` and `000001.json` correspond to Kafka offsets. Each contains the raw message in base64 and topic, partition, and offset metadata. These fields enable traceability from a warehouse event to its original Kafka envelope. Refresh the object listing while replay is active; there is no separate GCS terminal log.

## 7. Reconciliation and acceptance criteria

Inspect the local run report at `data/incremental_streaming/RUN_ID/report.json` and the associated `events.jsonl`.

| Metric | Expected value for a successful 40-event run |
| --- | --- |
| status | passed |
| producer_sent | 40 |
| bq_accepted | 40 |
| bq_visible | 40 |
| mismatches | 0 |

These are **acceptance criteria, not measured results from a published benchmark**. Record actual values from your run. Each new replay has a different `demo_run_id`. The view deduplicates within a run; BigQuery insertId deduplication is best effort. Do not aggregate unrelated run IDs when verifying a single replay.

## 8. Reproducible performance benchmark

Use an authorized test environment, public source data, and a consistent active candidate. Cloud usage can incur charges. Run only one benchmark at a time. Start Kafka before recording timing.

The following PowerShell command captures elapsed wall-clock time and the Docker exit code for the controlled 40-event scenario:

```powershell
$timer = [System.Diagnostics.Stopwatch]::StartNew()
docker compose --env-file .env.airflow -f compose.yaml -f compose.streaming.yaml --profile streaming run --rm market /workspace/jalankan.py replay-event --limit 40 --interval 2
$exitCode = $LASTEXITCODE
$timer.Stop()
[PSCustomObject]@{
    ExitCode = $exitCode
    ElapsedSeconds = [Math]::Round($timer.Elapsed.TotalSeconds, 3)
}
```

Run the same scenario three times, recording each run ID, source window, Git commit, hardware, Docker allocation, cloud region, requested interval, and whether the environment was already warm. Inspect each run report before calculating a rate.

| Measurement | Definition |
| --- | --- |
| Elapsed time | Wall-clock seconds for the Docker replay command, including startup and final verification |
| Verified event rate | Actual bq_visible / elapsed seconds, for successful reconciled runs only |
| Visibility ratio | bq_visible / producer_sent, when producer_sent is positive |
| Mismatches | Actual mismatches from report.json |
| Local pipeline timing | Consumer received minus replayed timestamp; report as observed timing, subject to clock synchronization |
| Sink request timing | Sink requested minus consumer received timestamp; does not measure BigQuery commit or end-to-end visibility latency |

Because the producer deliberately waits between events, this measures a paced end-to-end demonstration, not maximum Kafka throughput. Do not extrapolate these numbers to production workloads.

Record actual results in a table after execution:

| Run ID | Source window | Elapsed seconds | Sent | Accepted | Visible | Mismatches | Verified events/s |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Pending measurement | — | — | — | — | — | — | — |

A benchmark has not been published here. Preserve actual logs and report values when documenting results; do not replace missing measurements with estimates.

## 9. Technical interview demo (2–3 minutes)

Suggested recording sequence:

| Time | Show | Explain |
| --- | --- | --- |
| 0:00–0:30 | [Architecture](../README.md#architecture) | Why financial analysts need traceable market and exchange-rate data. |
| 0:30–1:00 | Producer and consumer logs; independent Kafka reader | Historical replay, event identity, broker acknowledgement, and validation. |
| 1:00–1:30 | GCS raw envelope and BigQuery run-specific query | How the same event is traceable across systems; acceptance versus visibility. |
| 1:30–2:00 | Actual report.json and benchmark measurements | Reconciliation, failure detection, and the distinction between verified results and targets. |
| 2:00–2:45 | Analytical marts and dashboard | How the separate snapshot workflow produces indicative IDR valuations; clarify limitations. |

For the portfolio, capture screenshots from real runs, with credentials, tokens, account details, and sensitive cloud metadata redacted. A video should demonstrate actual execution rather than present this outline as completed work.

## 10. Relationship to analytical marts

The per-event demonstration writes to separate tables and does not automatically update dashboard marts. To refresh the analytical marts using the full active candidate:

```powershell
.\.venv\Scripts\python.exe jalankan.py replay-lengkap
```

The snapshot path replays Kafka events, validates consumer output, uploads raw and valid records to GCS, loads BigQuery staging, runs dbt, exports the dashboard, and performs an audit. `mart_stock_monitoring` and `mart_stock_latest` are the dashboard sources.

See [analytical transformations and marts](demo_analytics.md) for model definitions.

## Implementation references

- [Historical data collector](../scripts/ekstraksi/ambil_histori_saham.py)
- [CLI entry point](../jalankan.py)
- [Per-event replay, cloud sinks, and reconciliation](../scripts/streaming/replay_per_event.py)
- [Event contract and validation](../scripts/streaming/kontrak_event.py)
- [Independent Kafka reader](../scripts/streaming/lihat_pesan_kafka.py)
- [Full snapshot pipeline](../scripts/pipeline/jalankan_replay.py)
