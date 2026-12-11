"""Data-quality gate for one replay. Fails (exit code 1) when a check fails,
which stops the Airflow run before the replay is published as complete.

Checks (from gold/replay_metrics):
  * completeness >= --min-completeness          (default 1.0)
  * quarantine_rate <= --max-quarantine-rate    (default 0.01 = 1 %)
  * duplicate_events / accepted <= --max-duplicate-rate (default 0.001)

Usage:
  python src/batch/dq_gate.py --replay-id ID [--max-quarantine-rate 0.01]
"""

import argparse

import _bootstrap  # noqa: F401
from pyspark.sql import functions as F

from src.common import settings


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replay-id", required=True)
    parser.add_argument("--min-completeness", type=float, default=1.0)
    parser.add_argument("--max-quarantine-rate", type=float, default=0.01)
    parser.add_argument("--max-duplicate-rate", type=float, default=0.001)
    return parser.parse_args(argv)


def evaluate(metrics, min_completeness, max_quarantine_rate, max_duplicate_rate):
    """Return a list of (check, passed, detail)."""
    accepted = metrics.get("accepted_events") or 0
    duplicate_rate = (metrics.get("duplicate_events") or 0) / accepted if accepted else 0
    completeness = metrics.get("completeness")
    quarantine_rate = metrics.get("quarantine_rate") or 0.0
    return [
        (
            "completeness",
            completeness is None or completeness >= min_completeness,
            f"{completeness} (min {min_completeness}; None = not measured)",
        ),
        (
            "quarantine_rate",
            quarantine_rate <= max_quarantine_rate,
            f"{quarantine_rate:.6f} (max {max_quarantine_rate})",
        ),
        (
            "duplicate_rate",
            duplicate_rate <= max_duplicate_rate,
            f"{duplicate_rate:.6f} (max {max_duplicate_rate})",
        ),
        ("has_accepted_events", accepted > 0, str(accepted)),
    ]


def main(argv=None):
    args = parse_args(argv)
    spark = settings.build_spark("IoTReplayDQGate")
    rows = (
        settings.read_table(spark, "gold_replay_metrics")
        .filter(F.col("replay_id") == args.replay_id)
        .collect()
    )
    if not rows:
        raise SystemExit(f"No metrics for replay {args.replay_id}; run build_replay_metrics first.")

    results = evaluate(
        rows[0].asDict(),
        args.min_completeness,
        args.max_quarantine_rate,
        args.max_duplicate_rate,
    )
    for check, passed, detail in results:
        print(f"[{'PASS' if passed else 'FAIL'}] {check}: {detail}")
    if not all(passed for _, passed, _ in results):
        raise SystemExit(1)
    print(f"Replay {args.replay_id} passed the data-quality gate.")


if __name__ == "__main__":
    main()
