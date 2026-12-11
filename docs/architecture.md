# Architecture

The same code runs in two modes, selected by environment variables
(`src/common/settings.py`):

| Layer | Local Docker (development) | Azure (proposal deployment) |
|---|---|---|
| Ingestion | Kafka (`apache/kafka`), PLAINTEXT | Azure Event Hubs, Kafka endpoint, SASL_SSL |
| Stream processing | Spark container | Azure Databricks job cluster |
| Storage | Parquet under `data/lakehouse` | Delta Lake on ADLS Gen2 (`abfss://lake@...`) |
| Query | DuckDB inside Superset | Synapse serverless SQL views |
| Secrets | `airflow/.env` (local only) | Azure Key Vault + Databricks secret scope |
| Orchestration | Airflow DAG `iot_hdf5_to_kafka` | Airflow DAG `iot_replay_azure` (or `iot_replay_azure_live`) on an Azure VM |
| Dashboards | Superset in Docker | Superset in Docker on the same VM |

```mermaid
flowchart LR
    H5[OnboardEU HDF5 journey] --> P[Python replay producer<br/>1x / 10x / 100x]
    P -->|sensor.raw| EH[Kafka / Azure Event Hubs]
    EH --> S[Spark Structured Streaming<br/>Databricks]
    S --> B[Bronze: raw events]
    S --> V[Silver: validated + cleaned]
    S --> G[Gold: event KPIs]
    S --> L[Gold: live 1 s windows<br/>watermark + threshold flag]
    S --> Q[Quarantine: rule + reason]
    V --> W[Batch: windowed KPIs]
    W --> A[Batch: anomaly candidates<br/>robust z-score / threshold]
    V --> M[Batch: replay metrics + DQ gate]
    W & A & M & L --> SY[Synapse serverless / DuckDB]
    SY --> SS[Apache Superset]
    AF[Airflow] -. replay, completeness wait,<br/>DQ gate, stop compute .-> P & S & W
```

## Processing stages

- **Producer** (`src/producers/producer_hdf5_to_kafka_fast.py`): reads the HDF5
  journey in chunks, paces it at 1x/10x/100x, and sends schema-version-2 JSON
  events keyed by journey. Each event carries `event_id`, `ingest_id`,
  `replay_id`, the original sensor time, and a simulated live time
  (`replay_time_unix_s`). Retries with the same `replay_id` are safe:
  duplicates are removed by `ingest_id`.
- **Bronze**: Kafka records as received, partitioned by ingest date.
- **Silver**: schema, type, and timestamp checks; small negative speed noise
  clamped to 0; RMS and peak acceleration per event; Kafka timestamp and
  processing time for latency. Partitioned by site, vehicle, journey, date.
- **Quarantine**: rejected records with the first failed rule (invalid JSON,
  missing field, NaN, unsupported schema version, invalid time, speed below
  tolerance) and the `replay_id` taken from the raw JSON.
- **Gold live windows**: 1-second event-time windows on the simulated live
  time, with a 30-second late-data watermark. Using the live time means every
  replay of a recorded journey behaves like a new live stream instead of being
  dropped as late data.
- **Gold windowed KPIs** (batch): 1-second windows on the original sensor
  time, rebuilt only for the replay being processed.
- **Anomaly candidates** (batch): robust z-score (median/MAD per journey
  replay, |z| >= 3.5) and an optional calibrated RMS threshold. Consecutive
  windows are merged into segments with status `unreviewed`. These are
  exploratory indicators, not certified defect alerts: the dataset has no
  confirmed defect label for every row.
- **Replay metrics + DQ gate** (batch): accepted, quarantined and duplicate
  counts, completeness, events per second, end-to-end latency p50/p95/max.
  The gate fails the run when completeness < 100 %, quarantine rate > 1 %, or
  duplicates > 0.1 % (all adjustable).
- **Compaction** (Azure): `OPTIMIZE ... ZORDER BY` on the streaming Delta
  tables after each replay.

## Orchestration

The DAGs are triggered manually with a speed parameter. Instead of the old
fixed 60-second sleep, `wait_for_replay` polls until accepted + quarantined
events equal the number the producer sent, and fails after a timeout. On Azure, the default DAG `iot_replay_azure` replays to Event Hubs and then
runs one Databricks job on a single 4-vCPU cluster. That job processes
everything waiting in Event Hubs (`availableNow`), then runs the batch steps.
This fits student vCPU quotas. Because processing starts after the replay,
latency in this mode includes the replay time. The live DAG
`iot_replay_azure_live` runs the streaming job during the replay to measure
real end-to-end latency, and always cancels it at the end so compute does not
keep running between replays.
