"""The examples in the README and docs/, and examples/, run; the docs site builds."""

from __future__ import annotations

import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent


def python_blocks(*docs: str) -> list[str]:
    return [block for doc in docs for block in re.findall(r"```python\n(.*?)```", (ROOT / doc).read_text(), re.S)]


DOCS = ["README.md", *sorted(str(p.relative_to(ROOT)) for p in (ROOT / "docs").glob("*.md"))]


@pytest.mark.parametrize("block", python_blocks(*DOCS))
def test_doc_python_runs(block: str, tmp_path: Path) -> None:
    (tmp_path / "snippet.py").write_text(block)
    done = subprocess.run(
        [sys.executable, "snippet.py"],
        cwd=tmp_path,
        env={**os.environ, "CLUSTERIO_DATA": str(tmp_path / "data")},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == 0, done.stderr


def test_docs_site_builds(tmp_path: Path) -> None:
    done = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "build_docs.py"), str(tmp_path)], capture_output=True, text=True
    )
    assert done.returncode == 0, done.stderr
    assert (tmp_path / "quickstart" / "index.html").exists() and (tmp_path / "llms-full.txt").exists()


def run(app: str, tmp_path: Path, **env: str) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [sys.executable, "-m", "clusterio.cli", "run", str(ROOT / "examples" / app)],
        cwd=tmp_path,
        env={**os.environ, "CLUSTERIO_DATA": str(tmp_path / "data"), **env},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def request(method: str, url: str, body: str | None = None) -> tuple[int, str]:
    req = urllib.request.Request(url, data=body.encode() if body is not None else None, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def test_kv(tmp_path: Path) -> None:
    import socket

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = run("kv.py:serve", tmp_path, PORT=str(port))
    url = f"http://127.0.0.1:{port}/greeting"
    try:
        for _ in range(200):
            try:
                request("GET", url)
                break
            except OSError:
                time.sleep(0.05)
        assert request("GET", url) == (404, "")
        assert request("PUT", url, "hello") == (200, "hello")
        assert request("GET", url) == (200, "hello")
        assert request("PUT", url + "?prev=hello", "hi") == (200, "hi")
        assert request("PUT", url + "?prev=hello", "hey") == (409, "hi")
        assert request("DELETE", url) == (200, "hi")
        assert request("GET", url) == (404, "")
    finally:
        server.terminate()
        server.wait()


def test_reports(tmp_path: Path) -> None:
    import json
    import socket

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = run("reports.py:serve", tmp_path, PORT=str(port))
    url = f"http://127.0.0.1:{port}"
    try:
        for _ in range(200):
            try:
                request("GET", url + "/stats")
                break
            except OSError:
                time.sleep(0.05)
        status, body = request("POST", url + "/reports", "the cat and the hat")
        assert status == 201
        status, body = request("GET", f"{url}/reports/{json.loads(body)['id']}")
        assert status == 200 and json.loads(body)["top"][0] == ["the", 2]
        assert json.loads(request("GET", url + "/stats")[1]) == {"submitted": 1, "done": 1}
    finally:
        server.terminate()
        server.wait()


def test_queue(tmp_path: Path) -> None:
    assert run("work_queue.py:produce", tmp_path).wait(30) == 0
    assert run("work_queue.py:work", tmp_path).wait(30) == 0
    sys.path.insert(0, str(ROOT / "examples"))
    from clusterio import Cluster

    with Cluster(data=tmp_path / "data") as c:
        assert dict(c.dict("results")) == {str(n): n * n for n in range(10)}
        assert c.queue("jobs").empty()


def test_cron_runs_each_job_once_per_period(tmp_path: Path) -> None:
    cron = run("cron.py:main", tmp_path, CRON_SECONDS="3")
    out, err = cron.communicate(timeout=30)
    assert cron.returncode == 0, err
    assert "local runs heartbeat" in out and "local runs report" in out
    from clusterio import Cluster

    with Cluster(data=tmp_path / "data") as c:
        runs = [(r["job"], r["slot"]) for r in c.list("cron.runs")]
    assert len(runs) == len(set(runs))


def test_cron_on_three_nodes_runs_each_job_once_per_period(tmp_path: Path) -> None:
    import socket

    socks = [socket.socket() for _ in range(3)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    peers = ",".join(f"{n}=127.0.0.1:{s.getsockname()[1]}" for n, s in zip("abc", socks, strict=True))
    for s in socks:
        s.close()
    nodes = [
        run(
            "cron.py:main",
            tmp_path,
            CRON_SECONDS="6",
            CLUSTERIO_NODE=n,
            CLUSTERIO_PEERS=peers,
            CLUSTERIO_DATA=str(tmp_path / n),
        )
        for n in "abc"
    ]
    outs = [p.communicate(timeout=60) for p in nodes]
    for p, (_, err) in zip(nodes, outs, strict=True):
        assert p.returncode == 0, err
    lines = [line for out, _ in outs for line in out.splitlines()]
    heartbeats = [line for line in lines if line.endswith("runs heartbeat")]
    assert 2 <= len(heartbeats) <= 4  # every 2 seconds for 6 seconds, on one node each time
