"""The app the kind test runs on each pod: it keeps the node's status in a file, for kubectl exec to read."""

import json
import threading
import time
from pathlib import Path

import clusterio
from clusterio import cluster

STATUS = Path("/tmp/status.json")


def main() -> None:
    node = cluster.default()

    def keep() -> None:
        while True:
            STATUS.write_text(json.dumps(node.status()))
            time.sleep(0.5)

    threading.Thread(target=keep, daemon=True).start()
    if node.node.endswith("-0"):
        threading.Thread(target=lambda: clusterio.dict("kind").__setitem__("written", 1), daemon=True).start()
    threading.Event().wait()
