"""A test run that ends, whatever the tests leave behind.

pytest-timeout fails a test that hangs, but a thread the test started and
left waiting forever still blocks the interpreter's exit, which joins every
non-daemon thread after the timeout no longer watches. So once the run is
reported, threads left alive get a few seconds; then their stacks are
printed and the process exits, failing the run.
"""

from __future__ import annotations

import faulthandler
import os
import sys
import threading
import time

import pytest

GRACE = 5.0  # seconds for threads left alive to finish
_status = {"exit": 0}


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    _status["exit"] = int(exitstatus)


@pytest.hookimpl(trylast=True)
def pytest_unconfigure(config: pytest.Config) -> None:
    deadline = time.monotonic() + GRACE
    for t in threading.enumerate():
        if t is not threading.main_thread() and not t.daemon:
            t.join(max(0.0, deadline - time.monotonic()))
    stuck = [t.name for t in threading.enumerate() if t is not threading.main_thread() and not t.daemon]
    if stuck:
        sys.stderr.write(f"\nthreads left waiting after the run, which would block its exit: {stuck}\n")
        faulthandler.dump_traceback(all_threads=True)
        sys.stderr.flush()
        sys.stdout.flush()
        os._exit(_status["exit"] or 1)
