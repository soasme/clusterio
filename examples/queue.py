"""A work queue: producers append jobs, workers on any node take each job once.

clusterio run examples/queue.py:produce
clusterio run examples/queue.py:work
"""

import time

import clusterio

jobs = clusterio.list("jobs")
results = clusterio.dict("results")


@clusterio.transaction
def take():
    return jobs.pop(0) if jobs else None


def produce(count=10):
    jobs.extend({"n": n} for n in range(count))


def work(idle_exit=1.0):
    idle_since = time.monotonic()
    while time.monotonic() - idle_since < idle_exit:
        job = take()
        if job is None:
            time.sleep(0.05)
            continue
        results[str(job["n"])] = job["n"] ** 2
        idle_since = time.monotonic()
