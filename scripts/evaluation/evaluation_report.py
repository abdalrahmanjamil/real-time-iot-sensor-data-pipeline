"""Summarize the evaluation runs (1x / 10x / 100x) from gold/replay_metrics.

Reads the local Parquet output, or a CSV exported from the Synapse view
dbo.gold_replay_metrics for Azure runs. Optionally divides the Azure cost of
the runs (from Cost Management, same period) by the replay hours.

  python scripts/evaluation/evaluation_report.py
  python scripts/evaluation/evaluation_report.py --csv replay_metrics.csv --azure-cost 4.20
"""

import argparse
from pathlib import Path

import duckdb

DEFAULT_PATH = (
    Path(__file__).resolve().parents[2] / "data" / "lakehouse" / "gold" / "replay_metrics"
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", help="CSV export of dbo.gold_replay_metrics (Azure runs).")
    parser.add_argument("--path", default=str(DEFAULT_PATH), help="Local replay_metrics folder.")
    parser.add_argument(
        "--azure-cost",
        type=float,
        help="Total Azure cost of the measured runs (Cost Management, resource group).",
    )
    args = parser.parse_args()

    source = (
        f"read_csv_auto('{args.csv}')"
        if args.csv
        else f"read_parquet('{args.path}/**/*.parquet', hive_partitioning = true, "
        "hive_types_autocast = false)"
    )
    summary = duckdb.sql(
        f"""
        SELECT
            replay_speed AS speed,
            count(*) AS runs,
            sum(accepted_events) AS accepted,
            sum(quarantined_events) AS quarantined,
            round(avg(events_per_second), 1) AS events_per_s,
            round(avg(latency_p95_s), 3) AS e2e_p95_s,
            round(avg(quarantine_rate) * 100, 4) AS quarantine_pct,
            round(min(completeness), 4) AS min_completeness,
            round(sum(ingest_duration_s) / 3600, 4) AS replay_hours
        FROM {source}
        GROUP BY replay_speed
        ORDER BY replay_speed
        """
    )
    print(summary)

    if args.azure_cost is not None:
        hours = duckdb.sql(f"SELECT sum(ingest_duration_s) / 3600 FROM {source}").fetchall()[0][0]
        if hours:
            print(f"Cost per replay-hour: {args.azure_cost / hours:.4f} "
                  f"(total {args.azure_cost} / {hours:.4f} replay hours)")


if __name__ == "__main__":
    main()
