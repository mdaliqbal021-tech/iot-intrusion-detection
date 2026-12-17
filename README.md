# CICIoT2023 intrusion detection

These notebooks inspect the CICIoT2023 dataset and audit stratified subsets of its existing train, validation, and test splits.

Start with [Notebook 10 · Dissertation evidence](notebooks/10_dissertation_evidence.ipynb) for the dataset audits, model comparisons, tuning chronology, held-out results, inference timings and replay checks. Saved outputs and a source index support offline review. To rerun, use the subsets and export from 02 and 07, the logistic pipeline from the training command below and the saved outputs in 01–09. Full replay parity also requires the original local replay directory.

## Run from a fresh GitHub checkout

Use Bash on Linux or Ubuntu WSL, Git, Python 3.12 with `venv` support, and a running Docker engine with the Compose plugin (`up --wait` support). On Windows, start Docker Desktop and enable integration for your Ubuntu WSL distro. Check `docker info` and `docker compose version` in the same shell. You also need a browser, internet access for Python packages, the dataset, Docker images and Spark's Kafka connector, and several GiB of free disk space. The extracted dataset alone is about 2.2 GiB.

```sh
git clone --single-branch --branch dev https://github.com/mdaliqbal021-tech/iot-intrusion-detection.git
cd iot-intrusion-detection
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Run the rest of this guide from the repository root, where `README.md` and `requirements.txt` live. If you use GitHub's **Download ZIP**, select the **dev** branch first, extract the ZIP, enter the extracted directory, and start at the Python setup commands. Both the GitHub clone and GitHub source ZIP require you to generate the Git-ignored demo inputs.

### Generate the subsets and model

Notebook 02 downloads version 1 of the public CICIoT2023 dataset through KaggleHub or reuses its cache. The public download works without signing in. To use an existing extraction of version 1, export `CICIOT2023_DATA_DIR` in the same shell before running the notebooks. It must point to the directory containing `CICIOT23/` with `train/train.csv`, `validation/validation.csv`, and `test/test.csv` inside it. [CICIoT2023 on Kaggle](https://www.kaggle.com/datasets/himadri07/ciciot2023)

```sh
export CICIOT2023_DATA_DIR="/path/to/extracted/dataset"  # Optional. Omit for automatic download.
```

Find the three seed-42 subsets in `data/subsets/` after Notebook 02 finishes.

- `ciciot2023_train_stratified_100000_seed42.csv`
- `ciciot2023_validation_stratified_25000_seed42.csv`
- `ciciot2023_test_stratified_25000_seed42.csv`

If all three subsets already exist, skip Notebook 02. If only some exist, move those CSVs out of `data/subsets/` and run Notebook 02 to regenerate the whole set. Its sampling cell refuses to overwrite existing subsets.

Run the following from the repository root with the Python 3.12 environment active. For a complete existing subset set, remove the Notebook 02 argument from the first line. Notebook 07 trains and evaluates the final XGBoost model and exports the model, metadata, and the 32-row CLI check fixtures into `data/models/`. The command executes both notebooks in memory and preserves the checked-in outputs.

```sh
python - notebooks/02_eda_restart.ipynb notebooks/07_final_test_evaluation.ipynb <<'PYTHON'
import sys
from pathlib import Path

import nbformat
from nbclient import NotebookClient

for path in sys.argv[1:]:
    print(f"Running {path}", flush=True)
    notebook = nbformat.read(path, as_version=4)
    NotebookClient(notebook, timeout=1200, resources={"metadata": {"path": str(Path.cwd())}}).execute()
    print(f"Completed {path}", flush=True)
PYTHON
```

### Check the demo inputs

Before starting Docker, confirm that all three paths below are regular files with nonzero sizes. If the test CSV is missing, follow the subset steps above. If either model file is missing, run Notebook 07 through its export cell after ensuring all three subsets exist.

```sh
ls -lh data/models/xgboost_final.ubj \
  data/models/xgboost_final_metadata.json \
  data/subsets/ciciot2023_test_stratified_25000_seed42.csv
```

Use SHA-256 to check that the 25,000-row test CSV matches the original replay catalog byte for byte.

```sh
sha256sum -c <<'SHA256'
9a6b68f43ac6da53c56acd0833c65c93eaa56ab0ea150b12ea61d06d49866b12  data/subsets/ciciot2023_test_stratified_25000_seed42.csv
SHA256
```

If the check fails, verify that the source is Kaggle dataset version 1, move all three subset CSVs out of `data/subsets/`, and rerun both notebooks in the pinned Python environment. Use the Record 133 score below as a reference only after the checksum reports `OK`.

### Build and start the demo

The default localhost ports are `18501` for the dashboard and `18080` for the API. If either is busy, export `IOT_DASHBOARD_PORT` or `IOT_API_PORT` with a free port and substitute it in the URLs. To run alongside another checkout, also export a distinct `COMPOSE_PROJECT_NAME` before building and keep it set through shutdown.

```sh
mkdir -p data/replay
docker compose -f infra/compose.yaml build dashboard api replay-worker spark
docker compose -f infra/compose.yaml up -d --no-build --wait dashboard replay-worker
docker compose -f infra/compose.yaml ps -a
```

The dashboard, API, Kafka, and Cassandra should show as healthy, the replay worker should be running, and `cassandra-init` should show `Exited (0)`. On first startup, Compose may need to pull the Kafka and Cassandra images and wait a minute or more for Cassandra to initialize. Compose mounts the model, metadata, and test CSV read-only and writes replay job files to `data/replay/`. The Cassandra schema and the dashboard's Model results figures ship in the checkout.

### Get the first stored prediction

1. Open [http://127.0.0.1:18501](http://127.0.0.1:18501). In the sidebar, select **Replay** under **View**.
2. Choose **Example 1 · Benign traffic** and leave **Use the record number below** unchecked. Check that the page says **Will replay Record 133**, then click **Start replay**. Keep the same record selected while it runs.
3. Wait for **Replay status** to show **Completed**. With the verified catalog, the stored prediction should show **Benign**, an attack score around **0.12054**, and a threshold of **0.5**. You can also [read the stored prediction through the API](#dashboard-and-prediction-api-details).

To try another row, choose **Example 2 · DDoS traffic** or expand **Browse all 25,000 test records**, check **Use the record number below**, and select a one-based row number. Use **Explain prediction** to see the feature contributions for the completed run.

```sh
docker compose -f infra/compose.yaml down
```

Shutdown preserves the Cassandra volume and local replay files.

If you received a separately packaged demo ZIP containing the three files listed above, extract it, enter its repository root, and run the input checks before building. GitHub's source ZIP uses the generation steps above.

## Research reproduction and host-side tools

Use the Python 3.12 environment above. In VS Code, select the project's `.venv` kernel. Notebooks 02 and 07 support both the repository root and `notebooks/` as kernel working directories.

Run [Notebook 01](notebooks/01_dataset_inspection.ipynb) for dataset inspection and [Notebook 02](notebooks/02_eda_restart.ipynb) for subset sampling, class proportions, and the saved subset audits. Use the [dataset setup above](#generate-the-subsets-and-model) for the local extraction override and subset regeneration. For an interactive audit of existing subsets in Notebook 02, skip the sampling cell. Run [Notebook 07](notebooks/07_final_test_evaluation.ipynb) for held-out evaluation, model export, and the 32-row parity fixtures `xgboost_final_check_input.csv` and `xgboost_final_check_expected.csv`.

The host-side replay CLI also needs Python 3.10 with `venv` support. Docker supplies Python, Java, Spark, Kafka, and Cassandra for the dashboard demo. Use `curl` for the optional API checks below.

## Notebook conventions

Introduce each analysis with a short explanation, show its code and saved outputs, then interpret the actual findings and limitations underneath. Mark any missing result as unverified.

## Run the binary baseline from the terminal

The batch training and validation modules and their shared helpers are in `src/batch/`.

With the saved training and validation CSVs in `data/subsets/`, run these commands from the repository root using the project virtual environment.

```sh
source .venv/bin/activate
python -m src.batch.train
python -m src.batch.validate
```

Training writes the fitted scaler and logistic regression pipeline and its ordered feature list to `data/models/binary_baseline.pkl`. Validation loads that file and prints confusion matrix counts and classification metrics for both the always-attack reference and logistic regression at the 0.5 threshold. It reports results for the full validation subset and for rows with no exact match in training across the 46 original features.

## Check the exported XGBoost model locally

From the repo root, compare the batch prediction output with the reference from notebook 07.

```sh
.venv/bin/python -m src.batch.predict data/models/xgboost_final_check_input.csv \
  | diff - data/models/xgboost_final_check_expected.csv
```

## Replay test rows through Kafka and Spark

With Python 3.10, Docker Compose, and the four XGBoost artifacts from notebook 07 in `data/models/`, run:

```sh
python3.10 -m venv --without-pip .venv/replay-310
bash infra/run_replay.sh
```

The replay code is in `src/streaming/`. Docker Compose, the Spark image definition, and the Cassandra schema are under `infra/`. The launcher assigns zero-based IDs in CSV row order, publishes the rows to a fresh Kafka topic, and runs a finite Spark Structured Streaming query in microbatches of at most 1,000 rows. Spark reads the exported model and metadata through read-only mounts. Predictions and checkpoints stay in a fresh Git-ignored directory under `data/replay/`.

Add `--cassandra` to store and verify the predictions in `iot_replay.predictions`. The comparison requires every ID exactly once, exact class agreement, and a maximum absolute score difference of `1e-7`. The smoke mode also compares with the saved 32-row reference and verifies a retry with the same run ID. Cassandra uses a dedicated volume and an internal Compose network. Its prediction primary key combines the run ID and replay row ID.

Stop and remove the local containers with `docker compose -f infra/compose.yaml down`. The Cassandra volume and Git-ignored replay files persist.

## Measure end-to-end replay

The timed CLI publishes through the bundled Kafka client at a paced rate, waits for publication to finish, then starts a fresh Spark process. It records a Linux monotonic timestamp immediately before each Kafka send call. The Cassandra acknowledgement is shared by the rows in each micro-batch and recorded after the concurrent write helper returns successfully. Notebook 09 reports latency from send to this acknowledgement and throughput from first send to last acknowledgement. It measures Spark startup separately within that interval. Notebook 06 measures local model calls.

From Bash in the repo root, start the prepared stack and run a fresh benchmark. The following commands retain the existing saved results in `figures/`:

```bash
docker compose -f infra/compose.yaml build dashboard api replay-worker spark
docker compose -f infra/compose.yaml up -d --no-build --wait dashboard replay-worker
bench=$(mktemp -d)
set -o pipefail
bash infra/run_replay.sh --cassandra --smoke --timing-rate=200 | tee "$bench/smoke.log"
for trial in 1 2 3; do
  bash infra/run_replay.sh --cassandra --timing-rate=200 | tee "$bench/trial-$trial.log" || break
done
.venv/bin/python -m src.streaming.summarize_replay --output "$bench" \
  --smoke "$(sed -n 's/^Replay files: //p' "$bench/smoke.log")" \
  "$(sed -n 's/^Replay files: //p' "$bench/trial-1.log")" \
  "$(sed -n 's/^Replay files: //p' "$bench/trial-2.log")" \
  "$(sed -n 's/^Replay files: //p' "$bench/trial-3.log")"
```

The 1,000-row repetitions use the same first 1,000 held-out test records. Inspect the saved per-run comparison in [notebook 09](notebooks/09_streaming_performance.ipynb) or under **Model results → Measured streaming replay performance**.

## Dashboard and prediction API details

Follow [Run from a fresh GitHub checkout](#run-from-a-fresh-github-checkout) to start the services. The held-out CSV and deployed model files are mounted read-only. The technical source-record ID is the zero-based row position paired with the SHA-256 of the fixed seed-42 CSV (`9a6b68f43ac6da53c56acd0833c65c93eaa56ab0ea150b12ea61d06d49866b12` for the evaluated subset). Each new replay has its own run ID and one within-run event with ID 0. Retries of the same submission reuse the run ID. **Completed run** opens saved results, including CLI runs. **Prediction history** shows recent Cassandra results.

For the viva, start **Example 1 · Benign traffic** in **Replay**, wait for **Completed**, then select **Explain prediction**. The bars show the largest signed contributions in raw log-odds from the model and exact input used by Spark. **Verify the score reconstruction** shows the bias, sum across all features, model margin, and score checked against Cassandra. Switch to **Example 2 · DDoS traffic** and start another replay to explain the attack example. To explain an older single-record run, select its test record and replay it to capture the explanation.

Open **Model results** to review the validation comparison from notebook 05, the full held-out test results from notebook 07, and the two-thread local CPU batch benchmark from notebook 06. This view loads the saved artifacts from `figures/`.

The equivalent API submission returns a queued run ID. Poll its replay status until it completes, then read its Cassandra result through the existing predictions endpoint.

```sh
run_id=$(curl -fsS localhost:18080/replays -H 'Content-Type: application/json' \
  -d '{"source_record_id":132}' | .venv/bin/python -c 'import json, sys; print(json.load(sys.stdin)["run_id"])')
curl -fsS "localhost:18080/replays/$run_id"
```

Repeat the status request until it reports `completed`, then fetch the stored prediction.

```sh
curl -fsS "localhost:18080/runs/$run_id/predictions"
```

API clients can send a UUIDv4 `request_id` and the catalog's `dataset_sha256` with the source ID for safe submission retries. **Technical details** supplies the exact read-only Cassandra command for the displayed prediction. For a selected single-record replay, the command is:

```sh
docker compose -f infra/compose.yaml exec -T cassandra cqlsh -e "SELECT run_id, replay_id, attack_score, predicted_class FROM iot_replay.predictions WHERE run_id = '$run_id' AND replay_id = 0;"
```

The batch CLI remains available. Its 32-row smoke fixture is a fixed sample used for score parity, separate from the 25,000-row test catalog:

```sh
bash infra/run_replay.sh --cassandra --smoke  # 32 fixed rows and an idempotency check
bash infra/run_replay.sh --cassandra          # first 1,000 rows of the saved test subset
bash infra/run_replay.sh --cassandra --full   # all 25,000 rows of the saved test subset
```

FastAPI and Streamlit listen on localhost. Set `IOT_API_PORT` or `IOT_DASHBOARD_PORT` to change the host ports. The dashboard uses `http://api:8000` unless `IOT_API_BASE_URL` overrides it. Its default limits are one CPU and 512 MiB, configurable with `IOT_DASHBOARD_CPUS` and `IOT_DASHBOARD_MEMORY`. Cassandra stays on the internal Compose network. Selected replay status, Kafka inputs, and worker logs are under `data/replay/selected/<run_id>/`.

```sh
docker compose -f infra/compose.yaml down
```
