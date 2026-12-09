# MLOps Pipeline — DVC + lakeFS + Dagster + MLflow

Migrated from DagsHub to **GitHub + lakeFS**, using **DVC** for data versioning, **lakeFS** for browsable dataset snapshots, **Dagster** for orchestration, and **MLflow** for experiment tracking.

## Author

**Vivek** — School of Core AI

---

## Learning Path — Two Branches

This repository is organized into two branches for incremental learning:

### Branch `branch-v1` — DVC + lakeFS (No Dagster, No MLflow)

**Scope:** Data versioning and browsing only.

| Component | Status |
|-----------|--------|
| Git + GitHub | ✅ Source control |
| DVC | ✅ Data versioning |
| MinIO | ✅ S3-compatible storage |
| lakeFS | ✅ Dataset browser UI |
| Dagster | ❌ Not included |
| MLflow | ❌ Not included |

**What you learn:**
- How DVC tracks data with content-addressed hashes
- How to push/pull data artifacts to MinIO
- How lakeFS imports DVC snapshots and shows them at logical paths
- How to browse historical dataset versions in the lakeFS web UI
- How to rollback to any version using Git + DVC

### Branch `branch-v2` — Full Stack (DVC + lakeFS + Dagster + MLflow)

**Scope:** Everything from v1 plus automation and experiment tracking.

| Component | Status |
|-----------|--------|
| Git + GitHub | ✅ Source control |
| DVC | ✅ Data versioning |
| MinIO | ✅ S3-compatible storage |
| lakeFS | ✅ Dataset browser UI |
| Dagster | ✅ Pipeline automation |
| MLflow | ✅ Experiment tracking |

**What you learn (additional):**
- How Dagster automates the pipeline with schedules and sensors
- How quality gates prevent publishing bad models
- How lakeFS sync happens automatically after each run
- How MLflow logs parameters, metrics, and model artifacts
- How all four web interfaces work together

---

## Quick Start

### Switch to the branch you want

```bash
# For v1 (no Dagster):
git checkout branch-v1

# For v2 (full stack with Dagster + MLflow):
git checkout branch-v2
```

### Check which branch you're on

```bash
git branch
git log --oneline --decorate -5
```

---

## Branch v1 — Step-by-Step Setup

### Prerequisites

- Python 3.10+
- Git
- Docker Desktop (for MinIO + lakeFS)

### Step 1: Install Dependencies

```bash
pip install -r requirements.txt
```

### Step 2: Configure Environment

```bash
copy .env.example .env
```

Edit `.env` — set these at minimum:

```env
PROJECT_NAME=proj-1
STORAGE_BACKEND=minio
DVC_REMOTE=minio
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
MINIO_BUCKET=mlops-storage
LAKECTL_SERVER_ENDPOINT_URL=http://localhost:8000
LAKECTL_CREDENTIALS_ACCESS_KEY_ID=AKIAIOSFOLKFSSAMPLES
LAKECTL_CREDENTIALS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
LAKEFS_REPOSITORY=proj-1
GIT_PUSH_ENABLED=false
MLFLOW_ENABLED=false
```

### Step 3: Start Docker Infrastructure

```bash
# Start MinIO + lakeFS (no MLflow needed in v1)
docker compose -f docker/compose.lakefs.yml --env-file .env up -d

# Wait for services to be healthy
docker compose -f docker/compose.lakefs.yml ps
```

Services:
- lakeFS UI: http://localhost:8000
- MinIO UI: http://localhost:9001 (login: minioadmin / minioadmin)

### Step 4: Create lakeFS Admin (first time only)

```bash
docker exec mlops-lakefs lakefs superuser -c /home/lakefs/.lakefs.yaml \
  --user-name admin \
  --access-key-id AKIAIOSFOLKFSSAMPLES \
  --secret-access-key "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
```

### Step 5: Configure DVC Storage

```bash
python scripts/configure_storage.py --backend minio
```

This sets up the MinIO DVC remote and preserves DagsHub as a reference.

### Step 6: Run the DVC Pipeline

```bash
dvc repro           # run: generate → process → evaluate
dvc status          # check pipeline status
dvc metrics show    # display metrics
dvc push -r minio   # upload data to MinIO
```

Expected metrics:

```
accuracy: 0.9375
f1: 0.9432
roc_auc: 0.9907
```

### Step 7: Initialize lakeFS Project

```bash
python scripts/init_project.py --project proj-1
```

### Step 8: Sync Data to lakeFS

```bash
# Sync current version
python scripts/sync_version.py --tag v5

# Or migrate all historical versions (v1–v5)
python scripts/migrate_history.py
```

### Step 9: Browse Data in lakeFS

1. Open http://localhost:8000
2. Login with access key `AKIAIOSFOLKFSSAMPLES` and secret `wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY`
3. Click **proj-1** → **Tags** tab
4. Click any version (v1, v2, v3, v4, v5)
5. Navigate to `data/raw/dataset.csv` — preview rows with DuckDB

### Step 10: Migrate Git Remote to GitHub (Optional)

```bash
# Configure GitHub as origin (preserves DagsHub as reference)
python scripts/migrate_git_remote.py --github-url https://github.com/youruser/yourrepo.git

# Push branches and tags
python scripts/migrate_git_remote.py --github-url https://github.com/youruser/yourrepo.git --push
```

### Step 11: Rollback to Any Version

```bash
# View available versions
git tag

# Rollback to v3
git checkout v3
dvc checkout    # restores the dataset from MinIO

# Verify
dvc metrics show
```

### Step 12: Verify Everything

```bash
python scripts/verify_setup.py
pytest tests/ -v
```

### Shutdown (v1)

```bash
docker compose -f docker/compose.lakefs.yml down
# Do NOT use "down -v" — it destroys persistent volumes
```

---

## Branch v2 — Step-by-Step Setup

### Prerequisites

Same as v1, plus:
- Dagster (`pip install dagster dagster-webserver`)
- MLflow (`pip install mlflow`)

### Step 1: Switch to v2 Branch

```bash
git checkout branch-v2
```

### Step 2: Install Dependencies

```bash
pip install -r requirements.txt
```

### Step 3: Configure Environment

```bash
copy .env.example .env
```

Edit `.env` — enable Dagster and MLflow:

```env
PROJECT_NAME=proj-1
STORAGE_BACKEND=minio
DVC_REMOTE=minio
GIT_PUSH_ENABLED=false
LAKEFS_SYNC_ENABLED=true
MLFLOW_ENABLED=true
MLFLOW_TRACKING_URI=http://localhost:5000
```

### Step 4: Start Full Docker Stack

```bash
# Start MinIO + lakeFS + MLflow (all services)
docker compose -f docker/compose.full.yml --env-file .env up -d

# Wait for all services
docker compose -f docker/compose.full.yml ps
```

Services:
- lakeFS UI: http://localhost:8000 (dataset versions)
- MLflow UI: http://localhost:5000 (experiment runs)
- MinIO UI: http://localhost:9001 (physical storage)

### Step 5: Create lakeFS Admin (first time only)

```bash
docker exec mlops-lakefs lakefs superuser -c /home/lakefs/.lakefs.yaml \
  --user-name admin \
  --access-key-id AKIAIOSFOLKFSSAMPLES \
  --secret-access-key "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
```

### Step 6: Configure Storage and Initialize lakeFS

```bash
python scripts/configure_storage.py --backend minio
python scripts/init_project.py --project proj-1
```

### Step 7: Run the DVC Pipeline Manually

```bash
dvc repro
dvc push -r minio
dvc metrics show
```

### Step 8: Sync to lakeFS Manually

```bash
python scripts/sync_version.py --tag v5
```

### Step 9: Start Dagster

```bash
dagster dev -f orchestration/pipeline.py -p 3000
```

Open http://localhost:3000

### Step 10: Run the Pipeline via Dagster

**Manual execution:**
1. Open Dagster UI at http://localhost:3000
2. Go to **Overview** → find `dvc_pipeline_job`
3. Click **Launch Run**

The pipeline will automatically:
1. Run `dvc repro` (generate → process → evaluate)
2. Push data to MinIO (`dvc push`)
3. Read metrics and validate accuracy ≥ 0.80
4. Create Git commit + version tag (v6, v7, v8...)
5. Sync to lakeFS (import DVC data, create matching tag)
6. Log to MLflow (parameters, metrics, artifacts)

**Scheduled execution:**
- The `every_10_minutes` schedule runs automatically (cron `*/2 * * * *`, Asia/Kolkata)
- No manual action needed — it will trigger on its own

**Sensor-triggered execution:**
- Edit `params.yaml` (change any parameter)
- The `params_change_sensor` detects the change and triggers a run

### Step 11: View Results in All UIs

| UI | URL | What to look for |
|----|-----|------------------|
| Dagster | http://localhost:3000 | Run status, timing, asset lineage |
| lakeFS | http://localhost:8000 | New version tag with dataset files |
| MLflow | http://localhost:5000 | Experiment run with metrics and artifacts |
| MinIO | http://localhost:9001 | Physical DVC hash objects |
| GitHub | your-repo-url | New commit + tag |

### Step 12: Enable Auto Git Push (Optional)

In `.env`:

```env
GIT_PUSH_ENABLED=true
GITHUB_REPO_URL=https://github.com/youruser/yourrepo.git
GITHUB_TOKEN=ghp_yourtokenhere
```

Now Dagster will automatically push commits and tags to GitHub after each run.

### Step 13: Verify Everything

```bash
python scripts/verify_setup.py
pytest tests/ -v
```

### Shutdown (v2)

```bash
# Stop Dagster: Ctrl+C in the terminal

# Stop Docker services (preserve data):
docker compose -f docker/compose.full.yml down
# Do NOT use "down -v" — it destroys persistent volumes
```

---

## Project Structure

```
project/
├── .dvc/                        # DVC configuration
├── .env.example                 # Configuration template
├── .gitignore
│
├── data/
│   ├── raw/dataset.csv          # DVC-tracked (pipeline output)
│   └── processed/
│       ├── train.csv
│       └── test.csv
│
├── reports/
│   ├── metrics.json             # accuracy, f1, roc_auc
│   ├── data_metrics.json        # row counts, feature stats
│   └── feature_importance.csv
│
├── src/
│   ├── generate_data.py         # Stage 1: synthetic data generation
│   ├── process_data.py          # Stage 2: train/test split
│   └── evaluate.py              # Stage 3: RandomForest + metrics
│
├── orchestration/
│   └── pipeline.py              # Dagster jobs, schedules, sensors (v2 only)
│
├── integrations/
│   ├── __init__.py
│   ├── storage.py               # Storage abstraction (local/minio/s3)
│   └── lakefs_sync.py           # DVC-to-lakeFS synchronization
│
├── scripts/
│   ├── init_project.py          # Create lakeFS repository
│   ├── configure_storage.py     # Configure DVC remotes
│   ├── migrate_git_remote.py    # Migrate Git origin to GitHub
│   ├── migrate_history.py       # Migrate all versions to lakeFS
│   ├── sync_version.py          # Sync single version to lakeFS
│   └── verify_setup.py          # Verify complete setup
│
├── docker/
│   ├── compose.minio.yml        # MinIO only
│   ├── compose.lakefs.yml       # MinIO + lakeFS (v1)
│   ├── compose.mlflow.yml       # MinIO + MLflow
│   ├── compose.full.yml         # Full stack (v2)
│   └── lakefs.yaml              # lakeFS config file
│
├── config/
│   ├── storage.local.yaml       # Local filesystem config
│   ├── storage.minio.yaml       # MinIO config (default)
│   └── storage.s3.yaml          # AWS S3 config
│
├── tests/
│   ├── test_storage.py
│   ├── test_lakefs_sync.py
│   └── test_versioning.py
│
├── params.yaml                  # Pipeline parameters
├── dvc.yaml                      # DVC pipeline definition
├── dvc.lock                      # Auto-generated data hashes
├── requirements.txt
├── commands_step_by_step.txt     # All commands (copy-paste ready)
└── README.md
```

---

## Architecture

```
GitHub          Source code, Git commits, Git tags
DVC             Data versioning, hashing, pipeline dependencies
lakeFS          Dataset browser, version tags, CSV preview, DuckDB queries
MinIO           S3-compatible physical storage (shared by DVC + lakeFS)
Dagster (v2)    Job execution, scheduling, sensors, quality gates
MLflow (v2)     Experiment tracking, metrics, model artifacts
```

### Service Ports

| Service   | Port  | URL                       |
|-----------|-------|---------------------------|
| lakeFS    | 8000  | http://localhost:8000     |
| MLflow    | 5000  | http://localhost:5000     |
| Dagster   | 3000  | http://localhost:3000     |
| MinIO API | 9000  | http://localhost:9000     |
| MinIO UI  | 9001  | http://localhost:9001     |

---

## Assignment — Cloud Storage Migration

Switch from MinIO to AWS S3 without changing the ML pipeline:

```bash
# 1. Set in .env:
STORAGE_BACKEND=s3
DVC_REMOTE=s3
AWS_REGION=us-east-1
AWS_ACCESS_KEY_ID=<your-key>
AWS_SECRET_ACCESS_KEY=<your-secret>
S3_BUCKET=<your-bucket>

# 2. Create the bucket:
aws s3 mb s3://<your-bucket>

# 3. Reconfigure DVC:
python scripts/configure_storage.py --backend s3

# 4. Push to S3:
dvc push -r s3

# 5. Create new lakeFS repo with S3 namespace:
python scripts/init_project.py --project proj-1-s3

# 6. Re-sync versions:
python scripts/migrate_history.py

# 7. Verify:
dvc status -c -r s3
dvc pull -r s3
```

The pipeline (`dvc repro`) works identically — only the storage backend changed.

---

## WSL2 Instructions (Native Filesystem Integration)

For local filesystem + lakeFS integration on Windows, use WSL2:

```bash
# In PowerShell (Admin):
wsl --install -d Ubuntu

# In WSL2:
cd /mnt/d/Data_versioning/mlops-lakefs
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Configure local storage:
# In .env: STORAGE_BACKEND=local, DVC_REMOTE=local
python scripts/configure_storage.py --backend local
```

---

## Known Limitations

1. **Native Windows local filesystem + lakeFS:** Use WSL2 or MinIO (recommended).
2. **dvc-to-lakefs importer:** Only imports branch HEAD — historical tags use temporary Git worktrees.
3. **lakeFS Community edition:** No enterprise-only features.
4. **Git push disabled by default:** Set `GIT_PUSH_ENABLED=true` after configuring GitHub.
5. **Credentials never committed:** `.env`, `.dvc/config.local` are git-ignored.

---

## Complete Stack Commands (v2)

```bash
# Start everything:
docker compose -f docker/compose.full.yml --env-file .env up -d
dagster dev -f orchestration/pipeline.py -p 3000

# Stop everything:
# Ctrl+C (Dagster)
docker compose -f docker/compose.full.yml down
```
