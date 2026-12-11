"""Azure run (default, fits student vCPU quotas):

replay the HDF5 journey to Azure Event Hubs (Kafka endpoint, SASL_SSL)
  -> one Databricks job on a single 4-vCPU cluster:
     catch-up streaming (Event Hubs -> Bronze/Silver/Gold/Quarantine Delta,
     availableNow) -> completeness check -> windowed KPIs -> anomaly
     candidates -> replay metrics -> DQ gate -> Delta compaction
  -> Synapse serverless views -> Superset

The Databricks cluster exists only while the job runs. Use the
iot_replay_azure_live DAG to measure live end-to-end latency (8+ vCPU).
Configured by scripts/azure/deploy.sh (environment of the Airflow VM).
"""

import os
from datetime import datetime, timedelta, timezone

from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag

PROJECT = "/opt/iot-pipeline"
CONN_ID = "databricks_default"
JOB_NAME = "iot-catch-up-and-batch"
REPLAY_ID = "{{ run_id | replace(':', '') | replace('+', '') | replace('.', '') }}"


@dag(
    dag_id="iot_replay_azure",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    params={
        "speed": Param(100, enum=[1, 10, 100], description="Replay speed"),
        "max_events": Param(0, type="integer", minimum=0, description="0 = full journey"),
        "dataset": Param("/vehicle06/0000", type="string"),
        "max_quarantine_rate": Param(0.01, type="number", minimum=0, maximum=1),
    },
    tags=["iot", "azure", "event-hubs", "databricks"],
)
def iot_replay_azure():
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

    process = DatabricksRunNowOperator(
        task_id="databricks_process_replay",
        databricks_conn_id=CONN_ID,
        job_name=JOB_NAME,
        job_parameters={
            "replay_id": REPLAY_ID,
            "expected_events": "{{ ti.xcom_pull(task_ids='replay_journey') }}",
            "max_quarantine_rate": "{{ params.max_quarantine_rate }}",
        },
        retries=0,
    )

    replay >> process


iot_replay_azure()
