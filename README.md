# Real-Time IoT Sensor Data Pipeline

An end-to-end pipeline for railway track condition monitoring. It replays recorded OnboardEU sensor journeys from HDF5 as a live stream, processes them with Spark Structured Streaming into Bronze/Silver/Gold/Quarantine tables, flags exploratory anomaly candidates, and shows journey KPIs and pipeline health in Apache Superset.

It runs in two modes from the same code:

- **Local (Docker):** Kafka, Spark, Parquet, DuckDB, Airflow, Superset.
- **Azure:** Event Hubs (Kafka endpoint), Azure Databricks, Delta Lake on ADLS Gen2, Synapse serverless SQL, Key Vault, Azure Monitor, and a small VM running Airflow + Superset. It is deployed from Azure Cloud Shell with one command, with nothing to install locally. See [docs/azure-deployment.md](docs/azure-deployment.md).

## Architecture

See [docs/architecture.md](docs/architecture.md) for the data-flow diagram and processing stages.

```text
HDF5 -> Python producer (1x/10x/100x) -> Kafka | Event Hubs (sensor.raw)
     -> Spark Structured Streaming (local | Databricks)
        -> Bronze / Silver / Gold / live 1 s windows (watermark) / Quarantine
     -> batch: windowed KPIs -> anomaly candidates -> replay metrics -> DQ gate
     -> DuckDB | Synapse serverless -> Superset
Airflow runs the replay, waits for completeness, runs the batch steps and the DQ gate.
```

## Repository layout

```text
src/
  common/           Settings shared by all Spark jobs (local or Azure)
  producers/        HDF5-to-Kafka/Event Hubs producers
  streaming/        Spark streaming job and its transformations
  batch/            Windowed KPIs, anomaly candidates, replay metrics,
                    completeness wait, DQ gate, Delta compaction
scripts/
  start-project.ps1 Start all services on Windows
  stop-project.ps1  Stop services while preserving their data
  azure/            Cloud Shell scripts: deploy, finish-setup, update, allow-my-ip, remove
  evaluation/       Evaluation report (1x / 10x / 100x)
  inspection/       HDF5, Kafka, and Parquet helpers
airflow/            Airflow DAGs (local and Azure), Compose file, custom image
infra/kafka/        Kafka and Spark streaming Compose services
infra/superset/     Superset image with DuckDB and Synapse drivers
infra/azure/        Bicep template, VM (cloud-init + Compose), Synapse SQL
databricks.yml      Databricks jobs (Asset Bundle)
exports/superset/   Dashboard exports: local (DuckDB) and Azure (Synapse)
tests/              End-to-end Spark test on synthetic events
docs/               Architecture, Azure deployment, evaluation plan
```

Local secrets, generated data, checkpoints, logs, Python environments, and the downloaded Superset source checkout stay out of Git.

## Run on a Windows computer

### One-time requirements

- Docker Desktop using the Linux container engine
- Git for Windows
- The HDF5 input file `Y617_3285050.h5` (the data file is intentionally not stored in GitHub)
- Enough free disk space for the Docker images, Parquet output, and checkpoints

Copy the HDF5 file to this layout on the computer:

```text
<your data folder>\OnboardEU\Y617_3285050.h5
```

For example, if it is at `D:\IOT Sensor\OnboardEU\Y617_3285050.h5`, the data folder is `D:\IOT Sensor`.

### Start everything

Clone this repository, open PowerShell in its folder, and run:

```powershell
git clone https://github.com/abdalrahmanjamil/real-time-iot-sensor-data-pipeline.git
Set-Location .\real-time-iot-sensor-data-pipeline
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned
.\scripts\start-project.ps1 -DataRoot "D:\IOT Sensor"
```

Replace the example path with the folder that contains `OnboardEU`. If `-DataRoot` is omitted, the script asks for it when it cannot find the input file. The script creates local Airflow secrets, builds the Airflow image with its Python and Java dependencies, downloads the Superset Compose files, then starts Kafka, Spark streaming, Airflow, and Superset. First startup downloads/builds several large images and can take a while.

When startup finishes:

1. Open [Airflow](http://localhost:8080) and sign in with the local development account `airflow` / `airflow`.
2. Trigger the `iot_hdf5_to_kafka` DAG manually when you want to replay the complete journey. Use **Trigger DAG w/ config** to choose the speed, for example `{"speed": 100}`. The data replay is not started automatically.
3. Open [Superset](http://localhost:8088). Import [the dashboard archive](exports/superset/iot_railway_track_monitoring.zip) once in Superset to restore the dashboard and its seven charts. The dashboard has data after the Airflow run finishes.

Each run gets its own `replay_id`. The DAG waits until every event sent has landed (no fixed sleep), then builds the one-second KPIs, anomaly candidates and replay metrics for that replay only, and fails the run if the data-quality gate does not pass. Generated data is written to `data/lakehouse`.

### Stop the project

From the repository folder, run:

```powershell
.\scripts\stop-project.ps1
```

This stops the project containers and preserves database volumes, Parquet output, checkpoints, and the source HDF5 file. It does not uninstall Docker Desktop.

## Run only the producer locally

For development outside Airflow, install Python 3.12+ and run:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

The Kafka producer scripts are under `src/producers/`.

## Tests

```powershell
python -m pip install -r requirements-dev.txt
python -m pytest -q tests
```

The test runs the real streaming and batch code on synthetic events (Java 17+ required, no Kafka needed).

## Evaluation

See [docs/evaluation.md](docs/evaluation.md) for how events per second, end-to-end p95 latency, quarantine rate and cost per replay-hour are measured at 1x, 10x and 100x.

Results of the Azure deployment (details in [docs/evaluation-results.md](docs/evaluation-results.md)):

| Replay speed | Events | Quarantine rate | Completeness | Events / second | End-to-end p95 |
|---|---:|---:|---:|---:|---:|
| 1x | 20,000 | 0 % | 100 % | 2,452 | 29.3 s |
| 10x | 50,000 | 0 % | 100 % | 2,175 to 2,184 | 124 to 167 s |
| 100x | 50,000 | 0 % | 100 % | 2,231 | 116.9 s |

Data quality held at every speed. Throughput levels off at about 2,200 events/s on one 4-vCPU VM with Event Hubs Standard, and latency grows once events queue.

![Superset dashboard: vibration RMS, speed and peak acceleration per second](docs/images/dashboard-kpis.png)

## Dashboard export

The archive contains the IoT dashboard, its seven charts (vibration RMS, speed, peak acceleration, replay quality and throughput, accepted vs quarantined, rows per second and lag, anomaly candidate segments), four DuckDB datasets, and the database definition. Anomaly candidates are exploratory indicators, not certified defect alerts. Superset's users and metadata database are local to each installation and are not part of the archive. The project mounts generated data read-only into Superset at `/app/iot-data`.

## Dataset and attribution

OnboardEU: urban light-rail onboard sensor data, Zenodo, DOI [10.5281/zenodo.16980643](https://doi.org/10.5281/zenodo.16980643), licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The data is not stored in this repository. This project replays historical recordings. Detected anomalies are exploratory and are not verified track defects.
