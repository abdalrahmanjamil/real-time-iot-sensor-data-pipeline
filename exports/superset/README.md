# Superset dashboard export

`iot_railway_track_monitoring.zip` contains only this project's Superset objects:

- `IoT Railway Track Monitoring` dashboard
- Rolling vibration RMS, average speed, and peak acceleration charts
- The `iot_gold_windowed_kpis` dataset
- The DuckDB database definition

Import the archive into the target Superset instance through its dashboard import page. The target instance must have `duckdb-engine` installed and the pipeline's `data/` directory mounted read-only at `/app/iot-data`, as configured by `infra/superset/compose.override.yaml`.

The export contains Superset object definitions. It does not contain HDF5 input, Parquet output, or the Superset metadata database and users.