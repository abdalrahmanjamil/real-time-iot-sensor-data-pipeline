# Evaluation results (Azure deployment, December 2026)

Measured on the Azure deployment described in
[azure-deployment.md](azure-deployment.md), following the
[evaluation plan](evaluation.md). Each row is one Airflow run of
`iot_replay_azure_vm` replaying journey `Y617_3285050 /vehicle06/0000`.

## Environment

| Component | Configuration |
|---|---|
| Ingestion | Azure Event Hubs Standard, hub `sensor.raw` (4 partitions, auto-inflate up to 4 TU), Spain Central |
| Stream processing | Spark Structured Streaming 4.2 + Delta Lake 4.4 on one `Standard_B4s_v2` VM (4 vCPU, 16 GB), 5-second micro-batches |
| Storage | ADLS Gen2, Delta tables Bronze / Silver / Gold / Quarantine, Spain Central |
| Query | Synapse serverless SQL views over Delta, France Central |
| Dashboards / orchestration | Superset and Airflow on the same VM |

## Results

| Replay speed | Events | Quarantine rate | Completeness | Events / second | End-to-end p95 | Anomaly segments |
|---|---:|---:|---:|---:|---:|---:|
| 1x | 20,000 | 0 % | 100 % | 2,452 | 29.3 s | 0 |
| 10x (run 1) | 50,000 | 0 % | 100 % | 2,184 | 167.2 s | 2 |
| 10x (run 2) | 50,000 | 0 % | 100 % | 2,175 | 124.3 s | 2 |
| 100x | 50,000 | 0 % | 100 % | 2,231 | 116.9 s | 2 |

![Throughput and latency by replay speed](images/evaluation-chart.png)

Raw values from the Superset table **Replay Quality and Throughput**
(Synapse view `dbo.gold_replay_metrics`):

![Replay metrics table](images/replay-metrics.png)

Notes:

- The 100x row is the first test run. It ran before the fix that gives each
  streaming query its own Kafka consumer group (commit `4f99a7f`).
- The 1x run used 20,000 events to keep its duration reasonable. It does not
  reach the part of the journey where the anomaly segments are.
- End-to-end latency is measured from the producer's send time (Kafka
  timestamp) to the start of the Spark micro-batch that wrote the Silver
  record. The two clocks are on different machines.
- Cost per replay-hour is computed from Azure Cost Management once the cost
  data for the resource group is available (it appears 24 to 48 hours after
  the resources are created).

## Findings

1. **Data quality holds under load.** Every run had 0 % quarantined events
   and 100 % completeness, and passed the data-quality gate. No event was lost
   or counted twice.
2. **Results are repeatable.** Two independent 10x runs gave 2,184 and
   2,175 events/s. The same two anomaly segments were found in every replay of
   the same section.
3. **Throughput ceiling of about 2,200 events/s.** Raising the replay speed
   above 1x did not raise throughput. The single Python producer and the
   Event Hubs Standard throughput units limit ingestion.
4. **Latency grows with the backlog.** p95 is about 29 s at 1x and 117 to
   167 s at 10x and 100x. Events arrive faster than one 4-vCPU Spark node
   processes them, so they queue.

## Dashboard

Railway KPIs per second (Superset on Synapse):

![Vibration RMS, speed and peak acceleration](images/dashboard-kpis.png)

Anomaly candidate segments (robust z-score, |z| >= 3.5). These are
exploratory indicators for review, not verified track defects:

![Anomaly candidate segments](images/anomaly-segments.png)

## Constraints of the Azure for Students subscription

| Constraint | Decision |
|---|---|
| Azure Databricks could not run: the regions that offer it allowed no usable VM size (quota 0 or "not available for subscription") | Spark Structured Streaming runs on the VM. The same code still deploys to Databricks with `--compute databricks` |
| Synapse blocked in Spain Central ("UnsupportedRegion") and Germany West Central (SQL provisioning restricted) | Synapse workspace in France Central, reading the data lake in Spain Central |
| Only five allowed regions and 6 vCPU per region; the default VM sizes were not offered | Searched for sizes that are both allowed and have quota: Spain Central, `Standard_B4s_v2` |
| Automatic VM shutdown is not offered in Spain Central | The VM is stopped manually (`az vm deallocate`) after each session |

## Scaling beyond the measured ceiling

- Azure Databricks with driver and workers (`--compute databricks`).
- More Event Hubs throughput units or the Premium tier.
- Several parallel producers and batched events.
- Fewer, combined streaming queries.
