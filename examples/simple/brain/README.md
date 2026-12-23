# Brain Example: Query a Knowledge Graph in Natural Language

A Brain is a hosted knowledge graph built from your text-to-graph jobs. Once jobs are attached, you can search it in natural language or Cypher. This example walks through the lifecycle one script at a time. Brains need a paid plan.

## The Workflow

This example is split into four scripts that should be run in order:

1.  **`01_create_brain.py`**: Creates an XS Brain and waits until it is ready. It saves the Brain id to `.brain_id` (git-ignored).
2.  **`02_attach_job.py`**: Attaches the jobs listed in `BRAIN_JOB_IDS`, waits for the sync, then lists the attached jobs.
3.  **`03_retrieve.py`**: Runs one retrieval call per run. Choose the mode on the command line: `search`, `stream`, `ask` or `cypher`.
4.  **`04_delete_brain.py`**: Deletes the Brain and removes `.brain_id`.

## How to Run

### 1. Setup Environment

- Copy `template.env` to `.env` and fill in `PERSEUS_API_KEY`, `PERSEUS_API_HOST` (if not the default) and `BRAIN_JOB_IDS` (comma separated ids of succeeded text-to-graph jobs).
  ```bash
  cp template.env .env
  ```

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

### 3. Run the Workflow

1.  **Create the Brain** (takes several minutes):

    ```bash
    python 01_create_brain.py
    ```

2.  **Attach the jobs and wait for the sync**:

    ```bash
    python 02_attach_job.py
    ```

3.  **Query the Brain**, one mode per run:

    ```bash
    python 03_retrieve.py search "Who founded the company?"
    python 03_retrieve.py stream "Who founded the company?"
    python 03_retrieve.py ask "How many people are there?"
    python 03_retrieve.py cypher "MATCH (n) RETURN labels(n) AS labels, count(*) AS n"
    ```

    Run `python 03_retrieve.py --help` for the usage.

### Which Brain Id is Used

`01_create_brain.py` saves the id to `.brain_id`. `02_attach_job.py` and `04_delete_brain.py` take the id as an argument, and `03_retrieve.py` takes it as `--brain-id`. Without an argument, the scripts use `BRAIN_ID` from the environment, then `.brain_id`. One `.brain_id` file means one active Brain per folder: a second run of `01_create_brain.py` overwrites it, so delete the earlier Brain by passing its id to `04_delete_brain.py`.

### 4. Cleaning Up

Run `python 04_delete_brain.py` when you are done. This script is the cleanup: the Brain keeps costing money until it is deleted.

## More Brain Methods

The scripts cover the main lifecycle. The snippets below show the other `client.brain` methods. See the [`client.brain` section of the main README](../../../README.md#clientbrain) for errors.

```python
from perseus_client import PerseusClient

with PerseusClient() as client:
    # Find brains by name, status or size
    found = client.brain.find(name="brain-example", limit=10)

    # Current status, including the status of each job
    status = client.brain.get_status(brain_id)

    # Rename or describe a brain
    client.brain.update(brain_id, name="Renamed", description="Quarterly data")

    # CPU and memory per container (neo4j, qdrant, retrieval); raises APIException 502 when unreadable
    metrics = client.brain.get_metrics(brain_id)

    # Add or remove jobs in one call, or follow whole projects
    client.brain.update_jobs(brain_id, add=["job-id"], remove=["old-job-id"])
    client.brain.detach_job(brain_id, "job-id")
```

Retrieval config is saved per brain. A `config=` argument on `search`, `search_stream` or `ask` overrides it for that call only:

```python
client.brain.set_retrieval_config(brain_id, {"max_hops": 2, "max_seed_nodes": 20})
config = client.brain.get_retrieval_config(brain_id)
client.brain.reset_retrieval_config(brain_id)
```

Saving graph settings rebuilds the Brain, which takes a few minutes and makes retrieval unavailable. The status can read READY right after saving, so wait until the rebuild has finished:

```python
import time

from perseus_client import BrainStatus, PerseusClient

with PerseusClient() as client:
    current = client.brain.get_graph_settings(brain_id)
    client.brain.set_graph_settings(brain_id, {"source_job_ids": not current.settings.source_job_ids})

    deadline = time.monotonic() + 1800
    while True:
        time.sleep(10)
        rebuilding = client.brain.get_graph_settings(brain_id).rebuilding
        status = client.brain.get_status(brain_id).brain.status
        if status == BrainStatus.FAILED:
            raise RuntimeError(f"Brain {brain_id} rebuild failed")
        if not rebuilding and status == BrainStatus.READY:
            break
        if time.monotonic() > deadline:
            raise TimeoutError(f"Brain {brain_id} still rebuilding after 1800 s")
```

Stop and start a Brain you are not using. Stopping takes about 1 minute and starting about 3 minutes:

```python
client.brain.stop(brain_id)
client.brain.wait_until_stopped(brain_id)
client.brain.start(brain_id)
client.brain.wait_until_ready(brain_id)
```

Upgrade a Brain to the latest version. It can trigger a rebuild, returns 409 when the Brain is busy or already up to date, and does not wait:

```python
result = client.brain.upgrade(brain_id)
print(result.outcome)  # started, rebuilding or unchanged
```

Each method also has an `_async` twin, for example `client.brain.search_async(...)`.
