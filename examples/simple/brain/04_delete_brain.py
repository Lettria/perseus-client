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
    print(f"Deleting brain {brain_id} (from {source})")
    with PerseusClient() as client:
        client.brain.delete(brain_id)
        client.brain.wait_until_deleted(brain_id)
    print(f"Brain {brain_id} deleted")
    if BRAIN_ID_FILE.exists() and BRAIN_ID_FILE.read_text().strip() == brain_id:
        BRAIN_ID_FILE.unlink()


if __name__ == "__main__":
    main()
