# Evaluation plan

Measured results of the Azure deployment: [evaluation-results.md](evaluation-results.md).

Measured after real replay runs, at 1x, 10x and 100x.

| Metric | Where it comes from |
|---|---|
| Replay speed | Airflow DAG parameter `speed`, stored as `replay_speed` on every event |
| Events per second | `gold/replay_metrics.events_per_second`: accepted events / span of Kafka timestamps |
| End-to-end p95 | `gold/replay_metrics.latency_p95_s`: producer send time (Kafka timestamp) until the Spark micro-batch that wrote the Silver record. Measure it locally or with the Azure live DAG `iot_replay_azure_live`. The default Azure DAG processes after the replay, so its latency includes the replay time. |
| Quarantine rate | `gold/replay_metrics.quarantine_rate`: quarantined / (accepted + quarantined) |
| Completeness | received events / events reported by the producer (DQ gate requires 100 %) |
| Cost per replay-hour | Azure Cost Management total for the resource group over the test period / replay hours |

## Procedure

1. Trigger the DAG three times with `{"speed": 1}`, `{"speed": 10}` and
   `{"speed": 100}`. Use `max_events` to keep the 1x run short if needed.
2. Local runs:
   ```powershell
   python scripts/evaluation/evaluation_report.py
   ```
   Azure runs: in Superset (SQL Lab, database Synapse) run
   `SELECT * FROM dbo.gold_replay_metrics` and download the result as CSV, read the resource group cost for the same days in Cost Management
   (costs appear with a delay of up to a day), then:
   ```powershell
   python scripts/evaluation/evaluation_report.py --csv replay_metrics.csv --azure-cost <total>
   ```
3. Record the table in the final report.

## Notes on interpretation

- Latency compares the producer's clock with the Spark cluster's clock. On
  Azure, the two machines can be slightly out of sync, so treat sub-second
  differences with care.
- The processing timestamp is taken when the micro-batch starts. The time to
  write the files is not included.
- Event Hubs Standard allows about 1,000 events/s per throughput unit.
  Auto-inflate goes up to 4 TU. If the throttling alert fires at 100x, the
  measured rate is limited by Event Hubs, not by Spark.
- Anomaly candidates are exploratory indicators for review, not verified track
  defects.
