import sys
from pathlib import Path
from uuid import uuid4

from dotenv import load_dotenv
from perseus_client import PerseusClient

load_dotenv()

BRAIN_ID_FILE = Path(__file__).parent / ".brain_id"


def main() -> None:
    name = sys.argv[1] if len(sys.argv) > 1 else f"brain-example-{uuid4().hex[:8]}"
    with PerseusClient() as client:
        brain = client.brain.create(name, "XS")
        # Saved before waiting, so a failed wait still leaves the id for 04
        BRAIN_ID_FILE.write_text(brain.id)
        print(f"Created brain {brain.id} ({name}), id saved to {BRAIN_ID_FILE}")
        ready = client.brain.wait_until_ready(brain.id)
        print(f"Brain is ready (status {ready.status})")
        print(
            "Run 04_delete_brain.py when done: the brain costs money until deleted."
        )


if __name__ == "__main__":
    main()
