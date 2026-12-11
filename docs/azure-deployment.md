# Azure deployment

Everything runs in Azure, and the deployment is done from **Azure Cloud Shell**
in the browser. Nothing has to be installed on your computer.

| Proposal component | Azure resource |
|---|---|
| Ingestion | Event Hubs Standard, hub `sensor.raw` (Kafka endpoint 9093, SASL_SSL). Separate send-only and listen-only policies. |
| Stream processing | Azure Databricks (Premium). Jobs from `databricks.yml` run on single-node 4-vCPU job clusters that exist only while a job runs. |
| Cloud storage | ADLS Gen2, container `lake`, Delta tables `bronze/ silver/ gold/ quarantine/` |
| Query | Synapse workspace, serverless SQL only (database `iot`, views over Delta) |
| Orchestration and dashboards | VM `Standard_B2ms` running Airflow + Superset + PostgreSQL in Docker. Reachable only from your IP. Shuts down every day at 23:00. |
| Security | Key Vault (RBAC). The VM and Databricks read their secrets with managed identity or a secret scope. |
| Monitoring | Log Analytics, Event Hubs throttling alert, monthly budget e-mails (80 % actual, 100 % forecast) |
| Data | `Y617_3285050.h5` (14 MB) downloaded by the VM from Zenodo (DOI 10.5281/zenodo.16980643, CC BY 4.0) |

## Compute modes

| `--compute` | Spark runs on | When to use |
|---|---|---|
| `vm` (default) | The VM (`Standard_B4s_v2`, 4 vCPU / 16 GB): a `spark-stream` container streams Event Hubs into Delta on ADLS Gen2 live; Airflow DAG `iot_replay_azure_vm` runs the batch steps | Subscriptions where Azure Databricks or its VM sizes are not available, e.g. Azure for Students. Uses 4 vCPU. |
| `databricks` | Azure Databricks job clusters (DAGs `iot_replay_azure`, `iot_replay_azure_live`) | Subscriptions with Databricks and a 4-vCPU size available in the region |

Example for an Azure for Students subscription where only `spaincentral` has
usable VM sizes (Databricks is not offered there):

```bash
bash scripts/azure/deploy.sh -g rg-iot-spain -l spaincentral -e <email> -i <your-ip> -b 40
```

## vCPU quota

The default DAG `iot_replay_azure` needs at most **6 vCPU at the same time**:
2 for the VM and 4 for one Databricks cluster. The live DAG
`iot_replay_azure_live` needs 10, because the streaming and batch clusters run
together. Check your limits in the portal: **Subscriptions > your subscription >
Usage + quotas**, region filter, *Total Regional vCPUs*, *Standard BS Family*,
*Standard DDSv5 Family*.

## Steps

1. **Find your public IP.** On your own computer, open https://api.ipify.org.
2. **Open Cloud Shell.** In the Azure portal, select the `>_` icon at the top,
   then choose **Bash**. If asked about storage, choose *No storage account
   required*.
3. **Get the project and deploy:**
   ```bash
   git clone https://github.com/abdalrahmanjamil/real-time-iot-sensor-data-pipeline.git
   cd real-time-iot-sensor-data-pipeline
   ./scripts/azure/deploy.sh -g rg-iot-pipeline -l <region> -e <your-email> -i <your-ip> -b 40
   ```
   This takes about 30-40 minutes, mostly creating Databricks and Synapse and
   building the Docker images on the VM. At the end the script prints the
   Airflow and Superset addresses and passwords.
4. **Run a replay.** Open Airflow (`http://<vm>:8080`, user `admin`), select
   `iot_replay_azure`, then **Trigger DAG w/ config**, starting small:
   `{"speed": 100, "max_events": 50000}`. Progress is visible in Airflow and in
   Databricks under **Jobs & Pipelines > iot-catch-up-and-batch**.
5. **Synapse views and dashboard.** After the first successful run, in Cloud Shell:
   ```bash
   ./scripts/azure/finish-setup.sh
   ```
   Then open Superset (`http://<vm>:8088`), go to **Dashboards**, and open
   **IoT Railway Track Monitoring (Azure)**.
6. **Evaluation runs.** Trigger the DAG with speed 1, 10 and 100, then follow
   [evaluation.md](evaluation.md).

## Day-to-day

| Task | Command (Cloud Shell, inside the project folder) |
|---|---|
| Start the VM after the nightly shutdown | `az vm start -g rg-iot-pipeline -n <vm-name>` |
| Your home IP changed | `./scripts/azure/allow-my-ip.sh <new-ip>` |
| Code changed on GitHub | `git pull && ./scripts/azure/update-vm.sh` |
| Delete everything (stops all costs) | `./scripts/azure/remove.sh rg-iot-pipeline` |

Cloud Shell sessions without storage are temporary. If the project folder is
gone, clone it again. `deploy.sh` can be rerun safely: it keeps the existing
resources and passwords and recreates the local `.deployment.json`.

## Troubleshooting

| Message | Fix |
|---|---|
| `RequestDisallowedByPolicy` | The region is not allowed for your subscription. See **Policy > Assignments > Allowed locations** and use one of them with `-l`. |
| `QuotaExceeded` / `SkuNotAvailable` | Choose another region or request more vCPU under **Usage + quotas**. |
| "Cannot sign in to the Databricks workspace yet" | Portal > resource group > Databricks > **Launch Workspace** once, then rerun `deploy.sh`. |
| Databricks job: invalid `spark_version` | Run `databricks clusters spark-versions`, set the latest LTS in `databricks.yml`, and rerun `deploy.sh`. |
| Airflow/Superset page does not open | The VM may be stopped (`az vm start ...`) or your IP changed (`allow-my-ip.sh`). |
| Event Hubs throttling e-mail | Use a lower replay speed. |
