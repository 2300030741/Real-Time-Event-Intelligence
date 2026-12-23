import json
import sys
import time
from pathlib import Path
from .config import Settings


def healthy():
    try:
        data = json.loads((Path(Settings().metrics) / "pipeline.json").read_text())
        return (data["state"] == "running" and time.time() - data["heartbeat"] < 45
                and len(data["queries"]) == 4 and all(q["active"] for q in data["queries"]))
    except (OSError, ValueError, KeyError):
        return False


if __name__ == "__main__":
    sys.exit(0 if healthy() else 1)
