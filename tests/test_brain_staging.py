"""
Brain smoke test on the staging API. It creates a real XS brain, so it costs money.

Run with PERSEUS_BRAIN_SMOKE=1 and BRAIN_JOB_IDS set to succeeded text-to-graph job ids, e.g.:
    PERSEUS_BRAIN_SMOKE=1 BRAIN_JOB_IDS=<ids> uv run pytest -q -m staging tests/test_brain_staging.py
Add PERSEUS_BRAIN_SMOKE_REBUILD=1 to also run the graph settings rebuild step.
Needs PERSEUS_API_KEY (and PERSEUS_API_HOST) in the environment or in a .env file in the working directory.
Takes about 10-15 minutes, plus a few minutes with the rebuild step. The brain is always deleted at the end.
"""

import os
import time
from uuid import uuid4

import pytest
from perseus_client import BrainNotReadyException, BrainStatus, PerseusClient

pytestmark = pytest.mark.staging


def wait_for_rebuild(client: PerseusClient, brain_id: str, timeout: int = 1800) -> None:
    # set_graph_settings does not wait, and the status can read READY before the rebuild starts
    deadline = time.monotonic() + timeout
    while True:
        time.sleep(10)
        rebuilding = client.brain.get_graph_settings(brain_id).rebuilding
        status = client.brain.get_status(brain_id).brain.status
        if status == BrainStatus.FAILED:
            raise RuntimeError(f"Brain {brain_id} rebuild failed")
        if not rebuilding and status == BrainStatus.READY:
            return
        if time.monotonic() > deadline:
            raise TimeoutError(f"Brain {brain_id} still rebuilding after {timeout} s")


def test_brain_end_to_end() -> None:
    job_ids = [j.strip() for j in os.environ.get("BRAIN_JOB_IDS", "").split(",") if j.strip()]
    if not job_ids:
        pytest.skip("BRAIN_JOB_IDS isn't set")

    with PerseusClient() as client:
        brain_id = None
        try:
            brain = client.brain.create(f"sdk-smoke-{uuid4().hex[:8]}", "XS")
            brain_id = brain.id
            client.brain.wait_until_ready(brain_id, timeout=1800)

            client.brain.update_jobs(brain_id, add=job_ids)
            client.brain.wait_for_sync(brain_id)
            listed = {job.job_id for job in client.brain.list_jobs(brain_id).brain_jobs}
            assert set(job_ids) <= listed

            assert client.brain.search(brain_id, "What are the main entities?") is not None
            assert client.brain.cypher(brain_id, "MATCH (n) RETURN count(n) AS nodes") is not None

            client.brain.set_retrieval_config(brain_id, {"max_hops": 2})
            assert client.brain.get_retrieval_config(brain_id).saved.max_hops == 2
            client.brain.reset_retrieval_config(brain_id)

            current = client.brain.get_graph_settings(brain_id)
            if os.environ.get("PERSEUS_BRAIN_SMOKE_REBUILD") == "1":
                new_value = not current.settings.source_job_ids
                client.brain.set_graph_settings(brain_id, {"source_job_ids": new_value})
                wait_for_rebuild(client, brain_id)
                assert client.brain.get_graph_settings(brain_id).settings.source_job_ids == new_value

            client.brain.stop(brain_id)
            client.brain.wait_until_stopped(brain_id)
            with pytest.raises(BrainNotReadyException):
                client.brain.search(brain_id, "What are the main entities?")
            client.brain.start(brain_id)
            client.brain.wait_until_ready(brain_id)
        finally:
            if brain_id:
                # No except: a cleanup failure must fail the test loudly
                client.brain.delete(brain_id)
                client.brain.wait_until_deleted(brain_id)
