"""End-to-end test of the Spark pipeline on synthetic events (no Kafka needed).

A file stream stands in for Kafka; every other step (Bronze/Silver/Gold/live
windows/Quarantine, windowed KPIs, anomaly candidates, replay metrics, DQ
gate, completeness wait) runs the real project code in local Parquet mode.

Run:  python -m pytest -q tests
"""

import json
import os
import sys
import tempfile
from pathlib import Path

import pytest

TMP = Path(tempfile.mkdtemp(prefix="iot-test-"))
os.environ["LAKE_ROOT"] = str(TMP / "lake")
os.environ["CHECKPOINT_ROOT"] = str(TMP / "checkpoints")
os.environ["TABLE_FORMAT"] = "parquet"
os.environ["STREAM_TRIGGER"] = "available_now"
os.environ["LATE_DATA_WATERMARK"] = "5 seconds"

PROJECT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_DIR))
sys.path.insert(0, str(PROJECT_DIR / "src" / "batch"))

from pyspark.sql import functions as F  # noqa: E402

from src.common import settings  # noqa: E402
from src.streaming import spark_kafka_native_pipeline as pipeline  # noqa: E402
import build_anomaly_candidates  # noqa: E402
import build_gold_windowed_kpis  # noqa: E402
import build_replay_metrics  # noqa: E402
import dq_gate  # noqa: E402
import wait_for_replay  # noqa: E402

HZ = 50
SECONDS = 60
SOURCE_START = 1_650_000_000.0
FIELDS = ["left_vz", "right_vz", "left_vx", "right_vx", "left_vy", "right_vy"]


def make_events(replay_id, replay_start, speed, spike_seconds=(30, 31)):
    events = []
    for i in range(HZ * SECONDS):
        rel = i / HZ
        second = int(rel)
        # Smooth baseline vibration with small variation, plus a spike.
        base = 1.0 + 0.05 * ((i * 7919) % 13) / 13
        value = base * (8.0 if second in spike_seconds else 1.0)
        events.append(
            {
                "schema_version": 2,
                "event_id": f"Y617:vehicle06:0000:{i}",
                "replay_id": replay_id,
                "ingest_id": f"{replay_id}:Y617:vehicle06:0000:{i}",
                "site_id": "Y617_3285050",
                "source_file": "Y617_3285050.h5",
                "vehicle_id": "vehicle06",
                "journey_id": "0000",
                "sample_index": i,
                "event_time_unix_s": SOURCE_START + rel,
                "relative_time_s": rel,
                "acceleration_m_s2": {f: value for f in FIELDS},
                "speed_m_s": -0.01 if i == 5 else 10.0,
                "distance_m": 10.0 * rel,
                "replay_time_unix_s": replay_start + rel / speed,
                "replay_speed": speed,
            }
        )
    return events


@pytest.fixture(scope="module")
def spark():
    session = settings.build_spark("IoTPipelineTest")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def landed(spark):
    source = TMP / "source"
    source.mkdir()
    replay_a = make_events("replay-a", 1_800_000_000.0, 1.0)
    replay_b = make_events("replay-b", 1_800_000_100.0, 10.0)
    bad = [
        "not json",
        json.dumps({**replay_a[0], "event_id": None}),
        json.dumps({**replay_a[1], "schema_version": 9}),
        json.dumps({**replay_a[2], "speed_m_s": -5.0}),
    ]
    duplicate = json.dumps(replay_a[10])
    lines = [json.dumps(e) for e in replay_a + replay_b] + bad + [duplicate]
    (source / "events.txt").write_text("\n".join(lines))

    fake_kafka = (
        spark.readStream.text(str(source))
        .select(
            F.lit("sensor.raw").alias("topic"),
            F.lit(0).alias("partition"),
            F.crc32(F.col("value")).alias("offset"),
            F.current_timestamp().alias("timestamp"),
            F.lit(None).cast("binary").alias("key"),
            F.col("value").cast("binary").alias("value"),
        )
    )
    for name, (df, parts) in pipeline.build_streams(fake_kafka).items():
        pipeline.start_query(df, name, parts).awaitTermination()
    return {"replay-a": len(replay_a) + 3, "replay-b": len(replay_b)}


def test_medallion_tables(spark, landed):
    silver = settings.read_table(spark, "silver")
    quarantine = settings.read_table(spark, "quarantine")
    assert silver.select("ingest_id").distinct().count() == 2 * HZ * SECONDS
    assert silver.count() == 2 * HZ * SECONDS + 1  # one duplicate delivery
    reasons = {r[0] for r in quarantine.select("quality_reason").collect()}
    assert reasons == {
        "invalid_json_or_schema",
        "missing_event_id",
        "unsupported_schema_version",
        "speed_below_negative_tolerance",
    }
    assert silver.filter("speed_was_clamped").count() == 2  # one per replay
    assert set(silver.columns) >= {"event_date", "processed_at_utc", "replay_time_utc"}


def test_live_windows_use_watermark_per_replay(spark, landed):
    live = settings.read_table(spark, "gold_live_windows")
    per_replay = {r["replay_id"]: r["n"] for r in
                  live.groupBy("replay_id").agg(F.count("*").alias("n")).collect()}
    # Replay A ended long before replay B's live time: the watermark has passed
    # all of its windows, so every one-second window was emitted.
    assert per_replay["replay-a"] == SECONDS
    # Replay B (10x) compresses 60 s of source data into 6 s of live time. Its
    # newest windows stay open until later data moves the watermark past them.
    assert per_replay.get("replay-b", 0) <= 6
    flagged = live.filter("rms_threshold_exceeded IS NOT NULL").count()
    assert flagged == 0  # no threshold configured -> flag left empty


def test_batch_jobs_and_dq_gate(spark, landed):
    wait_for_replay.main(
        ["--replay-id", "replay-a", "--expected-events", str(landed["replay-a"]),
         "--timeout-seconds", "5", "--poll-seconds", "1"]
    )
    for replay_id in ("replay-a", "replay-b"):
        build_gold_windowed_kpis.main(["--replay-id", replay_id])
        build_anomaly_candidates.main(["--replay-id", replay_id])
    build_replay_metrics.main(
        ["--replay-id", "replay-a", "--expected-events", str(landed["replay-a"])]
    )

    windowed = settings.read_table(spark, "gold_windowed")
    assert windowed.filter("replay_id = 'replay-a'").count() == SECONDS
    assert windowed.filter("replay_id = 'replay-b'").count() == SECONDS

    segments = settings.read_table(spark, "gold_anomaly_segments").filter(
        "replay_id = 'replay-a'"
    ).collect()
    assert len(segments) == 1
    assert segments[0]["candidate_windows"] == 2
    assert segments[0]["duration_s"] == 2.0
    assert segments[0]["journey_id"] == "0000"  # partition value stays a string

    metrics = settings.read_table(spark, "gold_replay_metrics").first().asDict()
    assert metrics["accepted_events"] == HZ * SECONDS
    assert metrics["quarantined_events"] == 3  # "not json" has no replay_id
    assert metrics["duplicate_events"] == 1
    assert metrics["completeness"] == 1.0
    assert metrics["latency_p95_s"] is not None

    # 3 / 3003 rejected = 0.1 %: passes at 1 %, fails at 0.05 %.
    dq_gate.main(["--replay-id", "replay-a"])
    with pytest.raises(SystemExit):
        dq_gate.main(["--replay-id", "replay-a", "--max-quarantine-rate", "0.0005"])


def test_wait_times_out_when_incomplete(spark, landed):
    with pytest.raises(SystemExit, match="Timed out"):
        wait_for_replay.main(
            ["--replay-id", "replay-b", "--expected-events", "999999",
             "--timeout-seconds", "1", "--poll-seconds", "1"]
        )


def test_table_exists(spark, landed):
    assert settings.table_exists(spark, "silver")
    original = settings.LAKE_ROOT
    try:
        settings.LAKE_ROOT = str(TMP / "missing-lake")
        assert not settings.table_exists(spark, "silver")
    finally:
        settings.LAKE_ROOT = original
