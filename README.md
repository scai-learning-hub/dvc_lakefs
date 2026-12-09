# MLOps Pipeline — DVC + lakeFS + Dagster + MLflow

An end-to-end MLOps pipeline migrated from DagsHub to **GitHub + lakeFS**, using **DVC** for data versioning, **lakeFS** for browsable dataset snapshots, **Dagster** for orchestration, and **MLflow** for experiment tracking.

## Author

**Vivek** — School of Core AI

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Project Structure](#project-structure)
3. [Prerequisites](#prerequisites)
4. [Windows Setup Instructions](#windows-setup-instructions)
5. [Lab 1 — DVC Pipeline with Local Storage](#lab-1--dvc-pipeline-with-local-storage)
6. [Lab 2 — MinIO Remote Storage](#lab-2--minio-remote-storage)
7. [Lab 3 — lakeFS Data Visualization](#lab-3--lakefs-data-visualization)
8. [Lab 4 — Historical Data Versioning](#lab-4--historical-data-versioning)
9. [Lab 5 — Dagster Automation](#lab-5--dagster-automation)
10. [Lab 6 — Complete MLOps Integration](#lab-6--complete-mlops-integration)
11. [Assignment — Cloud Storage Migration](#assignment--cloud-storage-migration)
12. [WSSL2 Instructions for Native Filesystem Integration](#wsl2-instructions-for-native-filesystem-integration)
13. [Configuration Reference](#configuration-reference)
14. [Complete Stack Commands](#complete-stack-commands)
15. [Known Limitations](#known-limitations)

---

## Architecture Overview

```
GitHub          Source code, Git commits, Git tags, params.yaml, dvc.yaml, dvc.lock
DVC             Data versioning, data hashing, pipeline dependencies, reproducibility
lakeFS          Centralized data explorer, project repositories, historical snapshots
Physical Store  Local filesystem | MinIO | AWS S3
Dagster         Job execution, scheduling, sensors, quality gates
MLflow          Experiment tracking, parameters, metrics, model artifacts
```

**Key principle:** DVC remains the primary owner of data versioning. lakeFS publishes corresponding snapshots for browsing and visualization. Do not replace DVC with lakeFS.

### Service Ports

| Service   | Port | URL                        |
|-----------|------|----------------------------|
| lakeFS    | 8000 | http://localhost:8000      |
| MLflow    | 5000 | http://localhost:5000      |
| Dagster   | 3000 | http://localhost:3000      |
| MinIO API | 9000 | http://localhost:9000      |
| MinIO UI  | 9001 | http://localhost:9001      |

---

## Project Structure

```
project/
├── .dvc/                        # DVC configuration (config, config.local)
├── .gitignore
├── .env.example                 # Configuration template
├── .env                         # Real config (git-ignored, never commit)
│
├── data/
│   ├── raw/dataset.csv          # DVC-tracked pipeline output
│   └── processed/
│       ├── train.csv
│       └── test.csv
│
├── reports/
│   ├── metrics.json
│   ├── data_metrics.json
│   └── feature_importance.csv
│
├── src/
│   ├── generate_data.py         # Stage 1: synthetic data generation
│   ├── process_data.py          # Stage 2: train/test split
│   └── evaluate.py              # Stage 3: RandomForest + metrics
│
├── orchestration/
│   └── pipeline.py              # Dagster jobs, schedules, sensors
│
├── integrations/
│   ├── __init__.py
│   ├── storage.py               # Storage abstraction (local/minio/s3)
│   └── lakefs_sync.py           # DVC-to-lakeFS synchronization module
│
├── scripts/
│   ├── init_project.py          # Create lakeFS repository
│   ├── configure_storage.py     # Configure DVC remotes
│   ├── migrate_git_remote.py    # Migrate Git origin to GitHub
│   ├── migrate_history.py       # Migrate all historical versions to lakeFS
│   ├── sync_version.py          # Sync a single version to lakeFS
│   └── verify_setup.py          # Verify complete setup
│
├── docker/
│   ├── compose.minio.yml
│   ├── compose.lakefs.yml
│   ├── compose.mlflow.yml
│   └── compose.full.yml
│
├── config/
│   ├── storage.local.yaml
│   ├── storage.minio.yaml
│   └── storage.s3.yaml
│
├── tests/
│   ├── test_storage.py
│   ├── test_lakefs_sync.py
│   └── test_versioning.py
│
├── params.yaml
├── dvc.yaml
├── dvc.lock
├── requirements.txt
└── README.md
```

---

## Prerequisites

- **Python 3.10+** (tested with 3.14)
- **Git**
- **DVC** (`pip install dvc`)
- **Docker Desktop** (for MinIO, lakeFS, MLflow)
- **Docker Compose** (included with Docker Desktop)

### Install Python Dependencies

```bash
pip install -r requirements.txt
```

### Verify Setup

```bash
python scripts/verify_setup.py
```

---

## Windows Setup Instructions

### 1. Clone or Copy the Repository

```bash
# If using GitHub:
git clone <your-github-repo-url> mlops-lakefs
cd mlops-lakefs

# If migrating from the existing DagsHub repo:
# The repository already has full Git history (v1–v5).
```

### 2. Create `.env` from Template

```bash
copy .env.example .env
# Edit .env with your preferred text editor
```

Set the following in `.env`:

```env
PROJECT_NAME=proj-1
STORAGE_BACKEND=minio
DVC_REMOTE=minio
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
MINIO_BUCKET=mlops-storage
LAKEFS_ACCESS_KEY_ID=AKIAIOSFOLKFSSAMPLES
LAKEFS_SECRET_ACCESS_KEY=wJJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
LAKEFS_REPOSITORY=proj-1
GIT_PUSH_ENABLED=false
MLFLOW_ENABLED=false
```

### 3. Configure DVC Storage

```bash
python scripts/configure_storage.py --backend minio
```

This configures the MinIO DVC remote and preserves DagsHub as a reference.

### 4. Migrate Git Remote to GitHub (Optional)

```bash
# Preview current remotes:
python scripts/migrate_git_remote.py

# Configure GitHub as origin:
python scripts/migrate_git_remote.py --github-url https://github.com/youruser/yourrepo.git

# Push branches and tags:
python scripts/migrate_git_remote.py --github-url https://github.com/youruser/yourrepo.git --push
```

The DagsHub remote is preserved as `dagshub` for historical reference.

---

## Lab 1 — DVC Pipeline with Local Storage

**Goal:** Understand basic data versioning without Docker or cloud accounts.

### Configure Local Storage

```bash
# Set in .env:
STORAGE_BACKEND=local
DVC_REMOTE=local
LOCAL_STORAGE_ROOT=../mlops-storage

python scripts/configure_storage.py --backend local
```

### Run the Pipeline

```bash
dvc repro           # run all stages: generate -> process -> evaluate
dvc status          # check pipeline status
dvc push            # upload data to local DVC remote
dvc metrics show    # display current metrics
dvc diff            # show data changes between versions
```

### Expected Output

```
dvc metrics show
    reports/metrics.json:
        accuracy: 0.9375
        f1: 0.9431818181818182
        roc_auc: 0.9907291011942175
```

### Version Management

```bash
dvc repro
dvc push
git add -A
git reset .env
git commit -m "vN: description"
git tag vN
git push origin main
git push origin vN
```

---

## Lab 2 — MinIO Remote Storage

**Goal:** Use S3-compatible local object storage as the DVC remote.

### Start MinIO

```bash
docker compose -f docker/compose.minio.yml up -d
```

Wait for MinIO to be healthy:

```bash
docker compose -f docker/compose.minio.yml ps
```

Open the MinIO console at http://localhost:9001 (login: `minioadmin` / `minioadmin`).

### Configure DVC for MinIO

```bash
# Set in .env:
STORAGE_BACKEND=minio
DVC_REMOTE=minio

python scripts/configure_storage.py --backend minio
```

### Push Artifacts

```bash
dvc push -r minio
```

### Verify in MinIO Console

Open http://localhost:9001 and browse the `mlops-storage` bucket. You will see DVC's content-addressed objects under `dvc/proj-1/`:

```
mlops-storage/
    dvc/proj-1/
        files/md5/...
        runs/...
```

These are DVC hash objects — not human-readable dataset paths. lakeFS (Lab 3) provides the browsable logical view.

### Test Pull and Restart Persistence

```bash
dvc pull -r minio         # download artifacts
docker compose -f docker/compose.minio.yml down
docker compose -f docker/compose.minio.yml up -d
dvc status -c -r minio    # verify data still accessible after restart
```

---

## Lab 3 — lakeFS Data Visualization

**Goal:** Browse dataset versions in the lakeFS web UI with original file paths.

### Start lakeFS

```bash
docker compose -f docker/compose.lakefs.yml up -d
```

Wait for both lakeFS and PostgreSQL to be healthy:

```bash
docker compose -f docker/compose.lakefs.yml ps
```

### Initialize a Project Repository

```bash
python scripts/init_project.py --project proj-1
```

This creates a lakeFS repository with the correct storage namespace pointing to the same MinIO bucket that DVC uses.

### Install the DVC-to-lakeFS Importer

```bash
pip install dvc-to-lakefs
```

### Import a Committed DVC Snapshot

First, ensure data is pushed to the DVC remote:

```bash
dvc push -r minio
git add -A && git commit -m "sync to lakeFS"
```

Then synchronize:

```bash
python scripts/sync_version.py --tag v5
```

### Open lakeFS in the Browser

Go to http://localhost:8000 and log in with your lakeFS credentials.

You will see:

```
Repositories
    proj-1
```

Within `proj-1`, select the `v5` tag:

```
data/
    raw/
        dataset.csv
    processed/
        train.csv
        test.csv
```

### What You Can Do in lakeFS

- **Browse files and folders** — navigate the tree view
- **Preview CSV files** — click a CSV to see row/column previews
- **Query with DuckDB** — use lakeFS's native DuckDB integration to run SQL queries on CSV/Parquet files
- **Inspect file sizes and metadata** — check object sizes and commit info
- **Compare versions** — use lakeFS's compare feature to diff between tags
- **Download files** — download any historical dataset version
- **See Git SHA metadata** — each lakeFS commit records the corresponding Git commit SHA

### Difference: DVC Hashes vs. Logical Paths

| Layer | What you see | Example |
|-------|-------------|---------|
| MinIO (physical) | DVC content-addressed hashes | `files/md5/ac/fd931ee9c986f7168ad8b1f59a0075` |
| lakeFS (logical) | Original dataset paths | `data/raw/dataset.csv` |

lakeFS uses the same underlying MinIO objects but presents them at their original logical paths via the DVC-to-lakeFS importer.

---

## Lab 4 — Historical Data Versioning

**Goal:** Migrate and browse multiple historical dataset versions.

### Existing Tags

The repository already has Git tags `v1` through `v5` with corresponding DVC data versions.

### Migrate All Historical Versions

```bash
# Dry run first:
python scripts/migrate_history.py --dry-run

# Full migration:
python scripts/migrate_history.py

# If some DVC objects are missing, try recovering from DagsHub:
python scripts/migrate_history.py --recover-from-dagshub
```

### Migration Report

After migration, check `reports/migration_report.txt`:

```
Git Tag | DVC Data | lakeFS Tag | Status
v1      | Present  | v1         | Success
v2      | Present  | v2         | Success
v3      | Present  | v3         | Success
v4      | Present  | v4         | Success
v5      | Present  | v5         | Success
```

### Browse Historical Versions in lakeFS

Open http://localhost:8000, select `proj-1`, and use the tag dropdown to switch between `v1`–`v5`. Each version shows the dataset as it was at that Git commit.

### Compare Versions

In lakeFS, use the compare feature to see differences between two tags (e.g., `v3` vs `v4`).

### Create New Demonstration Versions

To create a new version with actual parameter changes:

```bash
# Edit params.yaml — change n_samples or model parameters
notepad params.yaml

# Run pipeline
dvc repro
dvc push -r minio

# Commit and tag
git add -A
git reset .env
git commit -m "v6: changed n_samples to 1000"
git tag v6

# Sync to lakeFS
python scripts/sync_version.py --tag v6
```

---

## Lab 5 — Dagster Automation

**Goal:** Automate the full pipeline with scheduling, sensors, and quality gates.

### Start Dagster

```bash
dagster dev -f orchestration/pipeline.py -p 3000
```

Open http://localhost:3000.

### Manual Execution

1. Go to the Dagster UI.
2. Select the `dvc_pipeline_job`.
3. Click "Launch Run" to execute manually.

The job flow:

```
dvc_pipeline_run → dvc_push_data → pipeline_metrics → git_version_push → lakefs_sync → mlflow_log_run
```

### Scheduled Execution

The schedule `every_10_minutes` runs the pipeline on a cron schedule (`*/2 * * * *`) in `Asia/Kolkata` timezone.

### Parameter Change Sensor

The `params_change_sensor` monitors `params.yaml` and triggers a pipeline run when parameters change.

### Quality Validation

The `check_accuracy` asset check verifies that accuracy ≥ 0.80. If it fails, the pipeline reports the failure but does not block downstream assets (the quality gate is informational and prevents unintended publication).

### Automatic Data Publication

When `GIT_PUSH_ENABLED=true` and `LAKEFS_SYNC_ENABLED=true`, the pipeline automatically:
1. Pushes DVC artifacts to the remote.
2. Commits and tags the version in Git.
3. Pushes to GitHub.
4. Synchronizes the snapshot to lakeFS.
5. Creates a matching lakeFS tag.
6. Verifies dataset files are available.

### Configuration

Set these in `.env`:

```env
GIT_PUSH_ENABLED=false       # Set to true when GitHub is configured
LAKEFS_SYNC_ENABLED=true     # Enable lakeFS synchronization
MLFLOW_ENABLED=false         # Enable MLflow logging
DVC_REMOTE=minio
```

### Synchronization Retry

If lakeFS sync fails after Git push succeeds, the Git and DVC version is preserved. You can retry synchronization independently:

```bash
python scripts/sync_version.py --tag v6
```

This does not rerun model training — it only re-imports the already-committed DVC data to lakeFS.

---

## Lab 6 — Complete MLOps Integration

**Goal:** Run all services together and demonstrate independent web interfaces.

### Start the Full Stack

```bash
docker compose -f docker/compose.full.yml --env-file .env up -d
```

Wait for all services to be healthy:

```bash
docker compose -f docker/compose.full.yml ps
```

### Verify All Services

```bash
python scripts/verify_setup.py
```

### Enable MLflow (Optional)

Set in `.env`:

```env
MLFLOW_ENABLED=true
MLFLOW_TRACKING_URI=http://localhost:5000
```

### Run the Full Pipeline

```bash
dvc repro
dvc push -r minio
git add -A && git reset .env
git commit -m "v6: full integration"
git tag v6
python scripts/sync_version.py --tag v6
```

Or via Dagster:

```bash
dagster dev -f orchestration/pipeline.py -p 3000
```

### Web Interfaces

| Interface | URL | What you see |
|-----------|-----|-------------|
| lakeFS | http://localhost:8000 | Dataset versions, tags, CSV previews, DuckDB queries |
| MLflow | http://localhost:5000 | Experiment runs, metrics, model artifacts |
| Dagster | http://localhost:3000 | Pipeline executions, schedules, sensors |
| MinIO | http://localhost:9001 | Physical storage (DVC hash objects) |
| GitHub | your-repo-url | Source code, commits, tags |

### Shutdown

```bash
# Stop services (preserve data):
docker compose -f docker/compose.full.yml down

# Do NOT use `down -v` for routine shutdown — it destroys persistent volumes.
```

---

## Assignment — Cloud Storage Migration

**Goal:** Switch from MinIO to AWS S3 without changing the ML pipeline.

### Step 1: Configure AWS Credentials

Set in `.env`:

```env
STORAGE_BACKEND=s3
DVC_REMOTE=s3
AWS_REGION=us-east-1
AWS_ACCESS_KEY_ID=<your-aws-key>
AWS_SECRET_ACCESS_KEY=<your-aws-secret>
S3_BUCKET=<your-s3-bucket>
```

Or use `~/.aws/credentials`:

```ini
[default]
aws_access_key_id = <your-key>
aws_secret_access_key = <your-secret>
region = us-east-1
```

### Step 2: Create the S3 Bucket

```bash
aws s3 mb s3://<your-s3-bucket>
```

### Step 3: Reconfigure DVC

```bash
python scripts/configure_storage.py --backend s3
```

### Step 4: Push to S3

```bash
dvc push -r s3
```

### Step 5: Update lakeFS Storage Namespace

Create a new lakeFS repository with the S3 namespace:

```bash
python scripts/init_project.py --project proj-1-s3
```

Then re-sync versions:

```bash
python scripts/migrate_history.py
```

### Step 6: Verify

```bash
dvc status -c -r s3     # verify S3 sync
dvc pull -r s3          # verify download
```

The ML pipeline (`dvc repro`) works identically — only the storage backend changed.

---

## WSL2 Instructions for Native Filesystem Integration

The official DVC-to-lakeFS importer supports native filesystem remotes on Linux/macOS. For complete local filesystem integration on Windows, use WSL2.

### Set Up WSL2

```bash
# In PowerShell (Admin):
wsl --install -d Ubuntu
```

### Access the Project from WSL2

```bash
# In WSL2:
cd /mnt/d/Data_versioning/mlops-lakefs
```

### Install Dependencies in WSL2

```bash
sudo apt update
sudo apt install python3 python3-pip python3-venv git
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Configure Local Storage

```bash
# In .env:
STORAGE_BACKEND=local
DVC_REMOTE=local
LOCAL_STORAGE_ROOT=../mlops-storage

python scripts/configure_storage.py --backend local
```

### Run lakeFS in WSL2 (Optional)

For native filesystem integration, lakeFS can also run directly in WSL2:

```bash
# Download lakeFS binary:
curl -L https://github.com/treeverse/lakeFS/releases/download/v1.51.1/lakeFS_1.51.1_Linux_x86_64.tar.gz | tar xz
./lakefs run --local-config-dir ./config
```

Both DVC and lakeFS can now access the same local filesystem paths natively.

---

## Configuration Reference

### `.env` Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `PROJECT_NAME` | `proj-1` | Project identifier |
| `GITHUB_REPO_URL` | (empty) | GitHub repository URL |
| `GITHUB_TOKEN` | (empty) | GitHub personal access token for authenticated push |
| `GIT_PUSH_ENABLED` | `false` | Enable automatic Git push |
| `STORAGE_BACKEND` | `minio` | `local` / `minio` / `s3` |
| `DVC_REMOTE` | `minio` | DVC remote name |
| `LOCAL_STORAGE_ROOT` | `../mlops-storage` | Local storage root path |
| `MINIO_ENDPOINT` | `http://localhost:9000` | MinIO API endpoint |
| `MINIO_ACCESS_KEY` | `minioadmin` | MinIO access key |
| `MINIO_SECRET_KEY` | `minioadmin` | MinIO secret key |
| `MINIO_BUCKET` | `mlops-storage` | MinIO bucket name |
| `LAKEFS_ENDPOINT` | `http://localhost:8000` | lakeFS API endpoint |
| `LAKEFS_ACCESS_KEY_ID` | (sample) | lakeFS access key |
| `LAKEFS_SECRET_ACCESS_KEY` | (sample) | lakeFS secret key |
| `LAKEFS_REPOSITORY` | `proj-1` | lakeFS repository name |
| `LAKEFS_SYNC_ENABLED` | `true` | Enable lakeFS sync in Dagster |
| `MLFLOW_TRACKING_URI` | `http://localhost:5000` | MLflow server URI |
| `MLFLOW_ENABLED` | `false` | Enable MLflow logging |
| `AWS_REGION` | (empty) | AWS region for S3 backend |
| `AWS_ACCESS_KEY_ID` | (empty) | AWS access key |
| `AWS_SECRET_ACCESS_KEY` | (empty) | AWS secret key |
| `S3_BUCKET` | (empty) | AWS S3 bucket name |

### Storage Config Files

| File | Backend | Description |
|------|---------|-------------|
| `config/storage.local.yaml` | local | Local filesystem storage |
| `config/storage.minio.yaml` | minio | MinIO S3-compatible storage |
| `config/storage.s3.yaml` | s3 | AWS S3 storage |

---

## Complete Stack Commands

### Start Full Stack

```bash
docker compose -f docker/compose.full.yml --env-file .env up -d
```

### Start Individual Services

```bash
docker compose -f docker/compose.minio.yml up -d
docker compose -f docker/compose.lakefs.yml up -d
docker compose -f docker/compose.mlflow.yml up -d
```

### Check Service Status

```bash
docker compose -f docker/compose.full.yml ps
```

### View Logs

```bash
docker compose -f docker/compose.full.yml logs -f lakefs
docker compose -f docker/compose.full.yml logs -f mlflow
```

### Stop Services (Preserve Data)

```bash
docker compose -f docker/compose.full.yml down
```

### Start Dagster

```bash
dagster dev -f orchestration/pipeline.py -p 3000
```

### Run Tests

```bash
pytest tests/ -v
```

### Initialize lakeFS Project

```bash
python scripts/init_project.py --project proj-1
```

### Sync a Version to lakeFS

```bash
python scripts/sync_version.py --tag v5
```

### Migrate All History

```bash
python scripts/migrate_history.py
```

### Configure Storage

```bash
python scripts/configure_storage.py --backend minio
```

### Verify Setup

```bash
python scripts/verify_setup.py
```

---

## Known Limitations

1. **Native Windows local filesystem + lakeFS import:** The official DVC-to-lakeFS importer supports native filesystem remotes on Linux/macOS. For complete local filesystem integration on Windows, use WSL2 or switch to MinIO (the recommended default).

2. **DVC-to-lakeFS importer only imports branch HEAD:** Historical tags are imported using temporary Git worktrees to expose each tag's commit as a branch HEAD. This does not modify the user's active working tree.

3. **MinIO zero-copy import compatibility:** The importer uses zero-copy (copy-on-write) semantics that depend on both DVC and lakeFS sharing the same S3-compatible storage. Test with a small dataset first.

4. **DagsHub recovery:** The DagsHub remote is preserved as a reference. If DagsHub is inaccessible (new user registration is closed), historical artifacts that are not in the local cache cannot be recovered from DagsHub.

5. **lakeFS Community edition:** Uses the Community edition which has user limitations. Do not assume enterprise-only capabilities are available.

6. **Git push is disabled by default:** Set `GIT_PUSH_ENABLED=true` in `.env` only after configuring a valid GitHub remote.

7. **Credentials never committed:** `.env`, `.dvc/config.local`, and any credential files are git-ignored. The `.env.example` template contains no real secrets.

8. **Docker `down -v` destroys data:** Never use `docker compose down -v` for routine shutdown. It removes persistent volumes.
