import subprocess
import json
import os
import sys
from pathlib import Path


from dagster import (
    asset,
    Definitions,
    define_asset_job,
    ScheduleDefinition,
    AssetCheckResult,
    asset_check,
    sensor,
    RunRequest,
    SkipReason,
    SensorEvaluationContext,
)





PYTHON = sys.executable
CONDA_ENV = os.path.dirname(PYTHON)
DVC = os.path.join(CONDA_ENV, "Scripts", "dvc.exe")
GIT = "git"


PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def run_cmd(cmd, cwd=None):
    """Run a shell command and return stdout. Raise on failure."""
    if cwd is None:
        cwd = PROJECT_ROOT
    result = subprocess.run(
        cmd, shell=True, capture_output=True, text=True, cwd=cwd
    )
    if result.returncode != 0:
        raise Exception(
            f"Command failed: {cmd}\n"
            f"stdout: {result.stdout}\n"
            f"stderr: {result.stderr}"
        )
    return result.stdout.strip()


def get_next_version():
    """Get the next version tag (v5, v6, ...) based on existing git tags."""
    try:
        tags = run_cmd("git tag")
        tag_list = [t for t in tags.split("\n") if t.startswith("v") and t[1:].isdigit()]
        if not tag_list:
            return "v1"
        latest_num = max(int(t[1:]) for t in tag_list)
        return f"v{latest_num + 1}"
    except Exception:
        return "v1"


@asset(description="Run the DVC pipeline: generate → process → evaluate")
def dvc_pipeline_run():
    output = run_cmd(f'"{DVC}" repro')
    return {"status": "success", "output": output[-200:]}

@asset(description="Push data cache to DagsHub/S3 DVC remote")
def dvc_push_data(dvc_pipeline_run):
    output = run_cmd(f'"{DVC}" push')
    return {"status": "pushed", "output": output[-100:]}

@asset(description="Read current metrics from reports/metrics.json")
def pipeline_metrics(dvc_pipeline_run):
    metrics_path = Path(PROJECT_ROOT) / "reports" / "metrics.json"
    if metrics_path.exists():
        metrics = json.loads(metrics_path.read_text())
        return metrics
    return {}



@asset(description="Read current params from params.yaml")
def pipeline_params():
    import yaml
    with open(Path(PROJECT_ROOT) / "params.yaml") as f:
        params = yaml.safe_load(f)
    return params


@asset(description="Commit changes, tag with next version, push to DagsHub")
def git_version_push(dvc_push_data, pipeline_metrics):
    version = get_next_version()

    # Stage everything except .env
    run_cmd("git add -A")
    run_cmd("git reset .env")

    # Check if there's anything to commit
    status = run_cmd("git status --porcelain")
    if not status:
        return {"status": "no_changes", "version": version}

    # Commit + tag + push to DagsHub only
    commit_msg = f"{version}: auto-pipeline run | accuracy={pipeline_metrics.get('accuracy', '?')}"
    run_cmd(f'git commit -m "{commit_msg}"')
    run_cmd(f"git tag {version}")

    # Push to DagsHub (origin) only — no GitHub
    run_cmd("git push origin main")
    run_cmd(f"git push origin {version}")

    return {
        "status": "committed",
        "version": version,
        "commit_message": commit_msg,
        "metrics": pipeline_metrics,
    }




@asset_check(asset=pipeline_metrics, description="Verify accuracy is above 0.80")
def check_accuracy(pipeline_metrics):
    accuracy = pipeline_metrics.get("accuracy", 0)
    passed = accuracy >= 0.80
    return AssetCheckResult(
        passed=passed,
        metadata={
            "accuracy": accuracy,
            "threshold": 0.80,
            "message": "OK" if passed else "Accuracy below threshold — consider rollback",
        },
    )



dvc_pipeline_job = define_asset_job(
    name="dvc_pipeline_job",
    selection=[dvc_pipeline_run, dvc_push_data, pipeline_metrics, pipeline_params, git_version_push],
    description="Full DVC pipeline: repro → push → commit → tag → push to remotes",
)

ten_minute_schedule = ScheduleDefinition(
    job=dvc_pipeline_job,
    cron_schedule="*/10 * * * *",
    name="every_10_minutes",
    execution_timezone="Asia/Kolkata",
)


@sensor(job=dvc_pipeline_job, minimum_interval_seconds=30)
def params_change_sensor(context: SensorEvaluationContext):
    """Trigger pipeline when params.yaml content changes."""
    params_path = Path(PROJECT_ROOT) / "params.yaml"

    if not params_path.exists():
        return SkipReason("params.yaml not found")

    current_hash = str(hash(params_path.read_text()))

    previous_hash = context.cursor or ""

    if current_hash != previous_hash:
        context.update_cursor(current_hash)
        yield RunRequest(
            run_key=f"params_changed_{current_hash}",
            run_config={},
            tags={"trigger": "params_change_sensor"},
        )
    else:
        yield SkipReason("params.yaml unchanged")


defs = Definitions(
    assets=[dvc_pipeline_run, dvc_push_data, pipeline_metrics, pipeline_params, git_version_push],
    jobs=[dvc_pipeline_job],
    schedules=[ten_minute_schedule],
    sensors=[params_change_sensor],
    asset_checks=[check_accuracy],
)