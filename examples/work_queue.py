"""A work queue: producers put jobs, workers on any node get each job once.

clusterio run examples/work_queue.py:produce
clusterio run examples/work_queue.py:work
"""

import queue

import clusterio

jobs = clusterio.queue("jobs")
results = clusterio.dict("results")


def produce(count=10):
    for n in range(count):
        jobs.put({"n": n})


def work(idle_exit=1.0):
    while True:
        try:
            job = jobs.get(timeout=idle_exit)
        except queue.Empty:
            return
        results[str(job["n"])] = job["n"] ** 2
