"""A cron scheduler: run on every node, and each job runs once per period, on one node.

    clusterio run examples/cron.py:main

Each node wakes every second and tries to claim the jobs that are due. The
claim is a transaction, so for each job and period exactly one node wins,
whichever nodes are up.
"""

import os
import time

import clusterio

JOBS = {"heartbeat": 2, "report": 5}  # name: period in seconds


@clusterio.transaction
def claim(job, period, node):
    slot = int(clusterio.now() // period)
    last = clusterio.dict("cron.last")
    if last.get(job, -1) >= slot:
        return False
    last[job] = slot
    clusterio.list("cron.runs").append({"job": job, "slot": slot, "node": node})
    return True


def main(seconds=None):
    node = os.environ.get("CLUSTERIO_NODE", "local")
    seconds = seconds or float(os.environ.get("CRON_SECONDS", "inf"))
    start = time.monotonic()
    while time.monotonic() - start < seconds:
        for job, period in JOBS.items():
            if claim(job, period, node):
                print(f"{node} runs {job}", flush=True)
        time.sleep(1)
