import subprocess
import os
import sys
from unittest import result
from dotenv import load_dotenv

def run(cmd,check=True):
    print(f"Running: {cmd}")
    r=subprocess.run(cmd, shell=True, check=check, capture_output=True, text=True)

    if r.stdout.strip():
        print(f"Output: {r.stdout.strip()}")
    if r.stderr.strip():
        print(f"Error: {r.stderr.strip()}")
    if check and r.returncode != 0:
        raise subprocess.CalledProcessError(r.returncode, cmd, output=r.stdout, stderr=r.stderr)
        sys.exit(1)



def setup():
    if not os.path.exists(".env"):
        print("Please create a .env file with your DAGSHUB_USERNAME and DAGSHUB_API_KEY.")
        sys.exit(1)
    load_dotenv()
    username=os.getenv("DAGSHUB_USERNAME")  
    repo_name=os.getenv("DAGSHUB_REPO")
    token=os.getenv("DAGSHUB_TOKEN")


    #  Git Initalization

    if not os.path.exists(".git"):
        run("git init")
        run("git branch -M main")
        run(f"git remote add origin https://dagshub.com/{username}/{repo_name}.git")
    if not os.path.exists(".dvc"):
        run("dvc init")
        run("git add .dvc .gitignore")

    #  Dagshub Setup
    dagshub_url=f"https://dagshub.com/{username}/{repo_name}.dvc"
    run(f"dvc remote add -d dagshub {dagshub_url} ")
    run(f"dvc remote modify dagshub --local auth basic")
    run(f"dvc remote modify dagshub --local user {username}")
    run(f"dvc remote modify dagshub --local password {token}")


#    S3 Setup 
    s3_bucket        = os.environ.get("AWS_S3_BUCKET", "").strip()
    aws_key          = os.environ.get("AWS_ACCESS_KEY_ID", "").strip()
    aws_secret       = os.environ.get("AWS_SECRET_ACCESS_KEY", "").strip()
    aws_region       = os.environ.get("AWS_DEFAULT_REGION", "us-east-1").strip()


    if s3_bucket and aws_key and aws_secret:
        run(f"dvc remote add s3remote {s3_bucket}")
        run(f"dvc remote modify s3remote --local access_key_id {aws_key}")
        run(f"dvc remote modify s3remote --local secret_access_key {aws_secret}")
        run(f"dvc remote modify s3remote region {aws_region}")
        print(f"  S3 remote          : {s3_bucket} (region: {aws_region})")
    else:
        print("  S3 remote          : skipped (AWS_S3_BUCKET / AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY not set in .env)")

  
if __name__ == "__main__":
    setup() 