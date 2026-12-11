"""Azure LIVE mode (needs 8+ vCPU quota): HDF5 replay -> Azure Event Hubs -> Azure Databricks
(Spark Structured Streaming) -> Delta Lake on ADLS Gen2 -> Synapse / Superset.

start streaming job (Databricks, no wait)
  -> replay to Event Hubs (Kafka endpoint, SASL_SSL)
  -> batch job (Databricks): wait for completeness -> windowed KPIs ->
     anomaly candidates -> replay metrics -> DQ gate -> compaction
  -> stop the streaming job (always runs, so compute stops after each replay)

Runs two Databricks clusters at the same time (streaming + batch), which is
what makes the end-to-end latency metric meaningful. On a student
subscription with a small vCPU quota, use the iot_replay_azure DAG instead.
Configured by scripts/azure/deploy.sh (environment of the Airflow VM). The Databricks jobs are found
by name (deployed from databricks.yml).
"""

import os
from datetime import datetime, timedelta, timezone

from airflow.providers.databricks.hooks.databricks import DatabricksHook
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag, task

PROJECT = "/opt/iot-pipeline"
CONN_ID = "databricks_default"
STREAM_JOB_NAME = "iot-streaming-lakehouse"
BATCH_JOB_NAME = "iot-replay-batch"
REPLAY_ID = "{{ run_id | replace(':', '') | replace('+', '') | replace('.', '') }}"


@dag(
    dag_id="iot_replay_azure_live",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    params={
        "speed": Param(10, enum=[1, 10, 100], description="Replay speed"),
        "max_events": Param(0, type="integer", minimum=0, description="0 = full journey"),
        "dataset": Param("/vehicle06/0000", type="string"),
        "max_quarantine_rate": Param(0.01, type="number", minimum=0, maximum=1),
    },
    tags=["iot", "azure", "event-hubs", "databricks", "live"],
)
def iot_replay_azure():
    start_stream = DatabricksRunNowOperator(
        task_id="start_streaming_job",
        databricks_conn_id=CONN_ID,
        job_name=STREAM_JOB_NAME,
        wait_for_termination=False,
        retries=0,
    )

    replay = BashOperator(
        task_id="replay_journey",
        bash_command=(
            # Give the streaming cluster time to start before the replay begins
            # (the stream reads from the earliest offset, so nothing is lost).
            "sleep {{ var.value.get('databricks_stream_warmup_seconds', 240) }} && "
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

    batch = DatabricksRunNowOperator(
        task_id="run_batch_job",
        databricks_conn_id=CONN_ID,
        job_name=BATCH_JOB_NAME,
        job_parameters={
            "replay_id": REPLAY_ID,
            "expected_events": "{{ ti.xcom_pull(task_ids='replay_journey') }}",
            "max_quarantine_rate": "{{ params.max_quarantine_rate }}",
        },
        retries=0,
    )

    @task(trigger_rule="all_done")
    def stop_streaming_job(**context):
        run_id = context["ti"].xcom_pull(task_ids="start_streaming_job", key="run_id")
        if not run_id:
            print("Streaming job was not started; nothing to stop.")
            return
        DatabricksHook(databricks_conn_id=CONN_ID).cancel_run(int(run_id))
        print(f"Cancelled Databricks streaming run {run_id}.")

    stop = stop_streaming_job()
    start_stream >> replay >> batch >> stop
    replay >> stop


iot_replay_azure()
