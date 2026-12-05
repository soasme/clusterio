"""A report service: post a text, a worker on any node counts its words, and any node serves the report.

A task runs at most once: one whose node dies mid-run fails, and its
submitter runs it again. A report whose submitter died too stays pending, so
a sweep, once a minute on one node, submits again the reports pending for
long. Both are safe because ``record`` stores a report once.

clusterio run examples/reports.py:serve     # on every node; PORT=8080 by default

curl -X POST localhost:8080/reports -d 'the cat and the hat'     # the report's id: 1
curl localhost:8080/reports/1                                    # waits until it is ready
curl localhost:8080/stats
"""

import collections
import concurrent.futures
import functools
import json
import os
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import clusterio

ids = clusterio.count("reports.ids", start=1)  # unique on every node
reports = clusterio.dict("reports")
stats = clusterio.counter("reports.stats")
ready = clusterio.condition("reports.ready")


@clusterio.lru_cache(maxsize=1024)
def count_words(text):
    """The ten commonest words and the number of words: computed once for the cluster per text."""
    words = re.findall(r"[a-z']+", text.lower())
    return {"top": collections.Counter(words).most_common(10), "words": len(words)}


@clusterio.transaction
def record(report_id, result):
    """Store a report and count it, in one step; once only, for a task run again."""
    if reports[str(report_id)]["state"] == "done":
        return
    reports[str(report_id)] = {"state": "done", **result}
    stats["done"] += 1


def make_report(report_id, text):
    """A task: runs on whichever node's worker takes it; again if that node dies first."""
    record(report_id, count_words(text))
    with ready:
        ready.notify_all()


@functools.cache
def submitter():
    return clusterio.executor("reports", max_workers=0)  # submits; the workers are start()'s


def start(workers=4, cluster=None):
    """This node's workers for reports."""
    return clusterio.executor("reports", max_workers=workers, cluster=cluster)


def submit(text):
    report_id = next(ids)
    reports[str(report_id)] = {"state": "pending", "text": text, "since": clusterio.now()}
    stats["submitted"] += 1
    run(report_id, text)
    return report_id


def run(report_id, text):
    future = submitter().submit(make_report, report_id, text)
    future.add_done_callback(lambda f: rerun(f, report_id, text))


def rerun(future, report_id, text):
    """A task runs at most once: one whose node died mid-run fails, and record() makes running it again safe."""
    if not future.cancelled() and isinstance(future.exception(), concurrent.futures.BrokenExecutor):
        run(report_id, text)


def sweep(older_than=60.0):
    """Submit again the reports pending for over ``older_than`` seconds: their submitter may have died."""
    now = clusterio.now()
    for report_id, report in reports.items():
        if report["state"] == "pending" and now - report["since"] > older_than:
            run(int(report_id), report["text"])


def wait(report_id, timeout=10.0):
    """The report once it is done, or None after ``timeout`` seconds."""

    def done():
        return reports.get(str(report_id), {}).get("state") == "done"

    with ready:
        if not ready.wait_for(done, timeout):
            return None
    return reports[str(report_id)]


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/reports":
            return self.reply(404, {"error": "not found"})
        text = self.rfile.read(int(self.headers.get("Content-Length", 0))).decode()
        self.reply(201, {"id": submit(text)})

    def do_GET(self):
        if self.path == "/stats":
            return self.reply(200, dict(stats))
        match = re.fullmatch(r"/reports/(\d+)", self.path)
        report = match and wait(int(match.group(1)))
        self.reply(200, report) if report else self.reply(404, {"error": "no such report, or not ready"})

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def serve():
    start()
    clusterio.schedule.add_job(sweep, "interval", minutes=1, id="reports.sweep", replace_existing=True)
    ThreadingHTTPServer(("", int(os.environ.get("PORT", "8080"))), Handler).serve_forever()
