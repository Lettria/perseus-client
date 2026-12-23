import os
import sys
from pathlib import Path
from typing import Optional, Tuple

from dotenv import load_dotenv
from perseus_client import PerseusClient

load_dotenv()

BRAIN_ID_FILE = Path(__file__).parent / ".brain_id"


def resolve_brain_id(arg: Optional[str]) -> Tuple[str, str]:
    if arg:
        return arg, "argument"
    if os.environ.get("BRAIN_ID"):
        return os.environ["BRAIN_ID"], "env BRAIN_ID"
    if BRAIN_ID_FILE.exists() and BRAIN_ID_FILE.read_text().strip():
        return BRAIN_ID_FILE.read_text().strip(), str(BRAIN_ID_FILE)
    sys.exit("No brain id: pass it as an argument, set BRAIN_ID, or run 01_create_brain.py first")


def main() -> None:
    brain_id, source = resolve_brain_id(sys.argv[1] if len(sys.argv) > 1 else None)
    job_ids = [j.strip() for j in os.environ.get("BRAIN_JOB_IDS", "").split(",") if j.strip()]
    if not job_ids:
        sys.exit("Set BRAIN_JOB_IDS to the comma separated ids of succeeded text-to-graph jobs")
    print(f"Using brain {brain_id} (from {source})")
    with PerseusClient() as client:
        for job_id in job_ids:
            client.brain.attach_job(brain_id, job_id)
            print(f"Attached job {job_id}")
        status = client.brain.wait_for_sync(brain_id)
        print(f"Sync finished (status {status.brain.status})")
        for job in client.brain.list_jobs(brain_id).brain_jobs:
            print(f"{job.job_id} {job.status} {job.source}")


if __name__ == "__main__":
    main()
