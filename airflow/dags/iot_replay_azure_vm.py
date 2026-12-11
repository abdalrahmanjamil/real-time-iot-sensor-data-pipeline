"""Azure run without Databricks (Spark runs on the Airflow/Superset VM).

replay the HDF5 journey to Azure Event Hubs (Kafka endpoint, SASL_SSL)
  -> the spark-stream container on the VM streams it live into
     Bronze/Silver/Gold/Quarantine Delta tables on ADLS Gen2
  -> wait until every event has landed -> windowed KPIs -> anomaly
     candidates -> replay metrics -> DQ gate -> Delta compaction
  -> Synapse serverless views -> Superset

Used when the subscription cannot run Azure Databricks (region or VM-size
restrictions, e.g. Azure for Students). Configured by scripts/azure/deploy.sh.
"""

import os
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag

PROJECT = "/opt/iot-pipeline"
REPLAY_ID = "{{ run_id | replace(':', '') | replace('+', '') | replace('.', '') }}"
SENT_EVENTS = "{{ ti.xcom_pull(task_ids='replay_journey') }}"


def spark_job(task_id, script, args="", retries=2):
    return BashOperator(
        task_id=task_id,
        bash_command=f"python {PROJECT}/src/batch/{script} --replay-id '{REPLAY_ID}' {args}",
        retries=retries,
    )


@dag(
    dag_id="iot_replay_azure_vm",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    params={
        "speed": Param(100, enum=[1, 10, 100], description="Replay speed"),
        "max_events": Param(0, type="integer", minimum=0, description="0 = full journey"),
        "dataset": Param("/vehicle06/0000", type="string"),
        "max_quarantine_rate": Param(0.01, type="number", minimum=0, maximum=1),
    },
    tags=["iot", "azure", "event-hubs", "spark-on-vm"],
)
def iot_replay_azure_vm():
    replay = BashOperator(
        task_id="replay_journey",
        bash_command=(
            f"python {PROJECT}/src/producers/producer_hdf5_to_kafka_fast.py "
            "--file '/opt/iot-data/OnboardEU/Y617_3285050.h5' "
            "--dataset '{{ params.dataset }}' "
            "--max-events {{ params.max_events }} "
            "--speed {{ params.speed }} "
            "--chunk-rows 4096 "
            "--security-protocol SASL_SSL "
            f"--replay-id '{REPLAY_ID}'"
        ),
        env={
            "KAFKA_BOOTSTRAP_SERVERS": os.environ.get("AZURE_EVENTHUB_BOOTSTRAP", ""),
            "KAFKA_TOPIC": "sensor.raw",
            "EVENTHUB_CONNECTION_STRING": os.environ.get(
                "AZURE_EVENTHUB_CONNECTION_STRING", ""
            ),
        },
        append_env=True,
    )
    wait = spark_job(
        "wait_for_spark_stream",
        "wait_for_replay.py",
        f"--expected-events {SENT_EVENTS} --timeout-seconds 1800 --poll-seconds 30",
        retries=0,
    )
    windowed = spark_job("build_gold_windowed_kpis", "build_gold_windowed_kpis.py")
    anomalies = spark_job("build_anomaly_candidates", "build_anomaly_candidates.py")
    metrics = spark_job(
        "build_replay_metrics", "build_replay_metrics.py", f"--expected-events {SENT_EVENTS}"
    )
    dq_gate = spark_job(
        "data_quality_gate",
        "dq_gate.py",
        "--max-quarantine-rate {{ params.max_quarantine_rate }}",
        retries=0,
    )
    compact = BashOperator(
        task_id="compact_delta_tables", bash_command=f"python {PROJECT}/src/batch/compact_tables.py"
    )

    replay >> wait >> windowed >> anomalies >> metrics >> dq_gate >> compact


iot_replay_azure_vm()
