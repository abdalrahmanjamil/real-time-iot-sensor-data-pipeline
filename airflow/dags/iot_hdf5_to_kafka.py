"""Local pipeline run: HDF5 replay -> Kafka -> Spark streaming -> batch Gold.

Trigger manually from the Airflow UI. "Trigger DAG w/ config" lets you pick
the replay speed (1x / 10x / 100x) for the evaluation runs.

replay -> wait until every event has landed (no fixed sleep)
       -> windowed KPIs -> anomaly candidates -> replay metrics -> DQ gate
"""

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag

PROJECT = "/opt/iot-pipeline"
REPLAY_ID = "{{ run_id | replace(':', '') | replace('+', '') | replace('.', '') }}"
SENT_EVENTS = "{{ ti.xcom_pull(task_ids='replay_journey') }}"


def spark_job(task_id, script, args="", retries=2, **kwargs):
    return BashOperator(
        task_id=task_id,
        bash_command=f"python {PROJECT}/src/batch/{script} --replay-id '{REPLAY_ID}' {args}",
        retries=retries,
        **kwargs,
    )


@dag(
    dag_id="iot_hdf5_to_kafka",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    params={
        "speed": Param(10, enum=[1, 10, 100], description="Replay speed"),
        "max_events": Param(0, type="integer", minimum=0, description="0 = full journey"),
        "dataset": Param("/vehicle06/0000", type="string"),
        "max_quarantine_rate": Param(0.01, type="number", minimum=0, maximum=1),
    },
    tags=["iot", "kafka", "spark", "local"],
)
def iot_hdf5_to_kafka():
    # Retrying keeps the same replay_id; duplicates are removed by ingest_id.
    replay = BashOperator(
        task_id="replay_journey",
        bash_command=(
            f"python {PROJECT}/src/producers/producer_hdf5_to_kafka_fast.py "
            "--file '/opt/iot-data/OnboardEU/Y617_3285050.h5' "
            "--dataset '{{ params.dataset }}' "
            "--max-events {{ params.max_events }} "
            "--speed {{ params.speed }} "
            "--chunk-rows 4096 "
            "--bootstrap-servers iot-kafka:19092 "
            "--topic sensor.raw "
            f"--replay-id '{REPLAY_ID}'"
        ),
        retries=1,
    )

    wait_for_stream = spark_job(
        "wait_for_spark_stream",
        "wait_for_replay.py",
        f"--expected-events {SENT_EVENTS} --timeout-seconds 1800 --poll-seconds 15",
        retries=0,
    )
    windowed = spark_job("build_gold_windowed_kpis", "build_gold_windowed_kpis.py")
    anomalies = spark_job("build_anomaly_candidates", "build_anomaly_candidates.py")
    metrics = spark_job(
        "build_replay_metrics",
        "build_replay_metrics.py",
        f"--expected-events {SENT_EVENTS}",
    )
    dq_gate = spark_job(
        "data_quality_gate",
        "dq_gate.py",
        "--max-quarantine-rate {{ params.max_quarantine_rate }}",
        retries=0,
    )

    replay >> wait_for_stream >> windowed >> anomalies >> metrics >> dq_gate


iot_hdf5_to_kafka()
