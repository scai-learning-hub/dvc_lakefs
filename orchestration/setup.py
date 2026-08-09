import subprocess
import os
from dotenv import load_dotenv


def run(cmd):
    print(f"  $ {cmd}")
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if r.stdout.strip():
        print(f"    {r.stdout.strip()}")
    if r.stderr.strip():
        print(f"    {r.stderr.strip()}")
    return r.returncode == 0


def setup_s3_remote():
    """Configure S3 as an additional DVC remote."""
    load_dotenv()

    bucket = os.environ.get("AWS_S3_BUCKET", "").strip()
    key = os.environ.get("AWS_ACCESS_KEY_ID", "").strip()
    secret = os.environ.get("AWS_SECRET_ACCESS_KEY", "").strip()
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1").strip()

    if not bucket or not key or not secret:
        print("S3 setup skipped — set AWS_S3_BUCKET, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY in .env")
        return

    print("Setting up S3 DVC remote...")
    run(f'dvc remote add s3remote {bucket}')
    run(f'dvc remote modify s3remote --local access_key_id {key}')
    run(f'dvc remote modify s3remote --local secret_access_key {secret}')
    run(f'dvc remote modify s3remote region {region}')
    print(f"S3 remote configured: {bucket} (region: {region})")
    print("\nTo use S3 instead of DagsHub storage:")
    print("  dvc push -r s3remote    # push to S3")
    print("  dvc pull -r s3remote    # pull from S3")
    print("  dvc status -c -r s3remote  # check S3 sync")


def setup_dagster():
    """Install dagster dependencies."""
    print("Installing Dagster dependencies...")
    run("pip install dagster dagster-webserver")


if __name__ == "__main__":
    print("=" * 50)
    print("  DVC + Dagster Setup")
    print("=" * 50)
    print()
    setup_dagster()
    print()
    setup_s3_remote()
    print()
    print("Done! To run the pipeline with Dagster:")
    print("  dagster dev -f orchestration/pipeline.py")
    print("  Then open http://localhost:3000")