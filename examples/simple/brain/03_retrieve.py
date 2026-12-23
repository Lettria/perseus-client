import argparse
import os
import sys
from pathlib import Path
from typing import Optional, Tuple

from dotenv import load_dotenv
from perseus_client import (
    APIException,
    BrainNotReadyException,
    PerseusClient,
    SearchDone,
    SearchStep,
)

load_dotenv()

BRAIN_ID_FILE = Path(__file__).parent / ".brain_id"
DEFAULT_TEXT = {
    "search": "What are the main entities?",
    "stream": "What are the main entities?",
    "ask": "How many entities are there?",
    "cypher": "MATCH (n) RETURN count(n) AS nodes",
}


def resolve_brain_id(arg: Optional[str]) -> Tuple[str, str]:
    if arg:
        return arg, "argument"
    if os.environ.get("BRAIN_ID"):
        return os.environ["BRAIN_ID"], "env BRAIN_ID"
    if BRAIN_ID_FILE.exists() and BRAIN_ID_FILE.read_text().strip():
        return BRAIN_ID_FILE.read_text().strip(), str(BRAIN_ID_FILE)
    sys.exit("No brain id: pass it with --brain-id, set BRAIN_ID, or run 01_create_brain.py first")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run one retrieval call against a brain.")
    parser.add_argument("mode", choices=["search", "stream", "ask", "cypher"])
    parser.add_argument("text", nargs="?", help="question, or Cypher for the cypher mode")
    parser.add_argument("--brain-id", help="brain id (default: BRAIN_ID env, then .brain_id)")
    args = parser.parse_args()
    text = args.text or DEFAULT_TEXT[args.mode]

    brain_id, source = resolve_brain_id(args.brain_id)
    print(f"Using brain {brain_id} (from {source})")
    with PerseusClient() as client:
        try:
            if args.mode == "search":
                r = client.brain.search(brain_id, text)
                print(f"{len(r.nodes)} nodes, {len(r.relationships)} relationships")
                for node in r.nodes[:5]:
                    print(node.label or ", ".join(node.labels))
            elif args.mode == "stream":
                for event in client.brain.search_stream(brain_id, text):
                    if isinstance(event, SearchStep):
                        print(f"{event.key}: {event.title}", flush=True)
                    elif isinstance(event, SearchDone):
                        r = event.result
                        print(f"{len(r.nodes)} nodes, {len(r.relationships)} relationships")
            elif args.mode == "ask":
                r = client.brain.ask(brain_id, text)
                for query, rows in zip(r.cypher, r.results):
                    print(query)
                    for row in rows:
                        print(row)
            else:
                r = client.brain.cypher(brain_id, text)
                print(", ".join(r.columns))
                for row in r.rows:
                    print(row)
                if r.truncated:
                    print("Note: the result was truncated")
        except BrainNotReadyException as e:
            retry = f", retry in {e.retry_after} s" if e.retry_after else ""
            sys.exit(f"Brain not ready: {e.message}{retry}")
        except APIException as e:
            sys.exit(f"API error {e.status_code}: {e.message}")


if __name__ == "__main__":
    main()
