"""An executor whose workers are the cluster's nodes, as ``concurrent.futures`` has them in one process.

    pool = clusterio.executor("pool")  # on every node: its workers
    future = pool.submit(resize, "cat.png", 200)  # on any node
    future.result()

Each node that makes an executor of a name runs ``max_workers`` threads for
it, and every executor of the name submits to all of them: a task goes to
one worker, on whichever node claims it first. Tasks are functions at a
module's top level, with JSON arguments and results, as transactions are.

A task runs at most once. Its worker renews a lease on it while it runs; a
task whose node stops renewing fails with ``BrokenExecutor``, and is not run
again, since its node may have done part of its work.
"""

from __future__ import annotations

import builtins
import concurrent.futures
import importlib
import inspect
import json
import logging
import os
import secrets
import threading
import time
import types
from collections.abc import Callable
from concurrent.futures import BrokenExecutor
from typing import TYPE_CHECKING, Any

from . import store
from .coordination import _in_transaction, _now
from .data import Dict, Getter, Transaction, _name

if TYPE_CHECKING:
    from .cluster import Cluster

log = logging.getLogger("clusterio")

TTL = 10.0  # seconds a worker's lease on a task lasts unless renewed

# The tasks of an executor, in the dict clusterio.tasks:NAME: id -> {"fn", "args", "kwargs", "order", "state",
# "node", "until", "result", "error"}; state is pending, running, done, failed or cancelled.


def _tasks(name: str) -> Dict:
    return Dict(_in_transaction, f"clusterio.tasks:{name}")


def _submit(name: str, task: str, fn: str, args: builtins.list[Any], kwargs: builtins.dict[str, Any]) -> None:
    tasks = _tasks(name)
    order = 1 + max((t["order"] for t in tasks.values()), default=0)
    tasks[task] = {"fn": fn, "args": args, "kwargs": kwargs, "order": order, "state": "pending"}


def _lapse(tasks: Dict, now: float) -> None:
    """Fail the running tasks whose node stopped renewing their lease: they may have run in part."""
    for task, t in tasks.items():
        if t["state"] == "running" and t["until"] <= now:
            tasks[task] = {**t, "state": "failed", "error": _lost(t["node"])}


def _lost(node: str) -> tuple[str, str, builtins.list[Any]]:
    return store.describe_error(BrokenExecutor(f"node {node} stopped while running the task"))


def _claim(name: str, node: str, ttl: float) -> builtins.list[Any] | None:
    """The oldest pending task, now running on ``node``: [id, fn, args, kwargs]; None if there is none."""
    tasks = _tasks(name)
    now = _now()
    _lapse(tasks, now)
    pending = [(t["order"], task) for task, t in tasks.items() if t["state"] == "pending"]
    if not pending:
        return None
    task = min(pending)[1]
    t = tasks[task]
    tasks[task] = {**t, "state": "running", "node": node, "until": now + ttl}
    return [task, t["fn"], t["args"], t["kwargs"]]


def _renew(name: str, node: str, running: builtins.list[str], ttl: float) -> None:
    tasks = _tasks(name)
    now = _now()
    for task in running:
        t = tasks.get(task)
        if t is not None and t["state"] == "running" and t["node"] == node and t["until"] > now:
            tasks[task] = {**t, "until": now + ttl}
    _lapse(tasks, now)


def _finish(name: str, node: str, task: str, result: builtins.list[Any]) -> None:
    """Record ``[True, value]`` or ``[False, error]``, unless the task lapsed and failed meanwhile."""
    tasks = _tasks(name)
    t = tasks.get(task)
    if t is None or t["state"] != "running" or t["node"] != node:
        return
    ok, value = result
    tasks[task] = {**t, "state": "done", "result": value} if ok else {**t, "state": "failed", "error": value}


def _cancel(name: str, task: str) -> bool:
    """Cancel the task if it has not started: whether it was cancelled."""
    tasks = _tasks(name)
    t = tasks.get(task)
    if t is None or t["state"] not in ("pending", "cancelled"):
        return False
    tasks[task] = {**t, "state": "cancelled"}
    return True


def _forget(name: str, done: builtins.list[str]) -> None:
    """Drop finished tasks whose results their submitter has."""
    tasks = _tasks(name)
    for task in done:
        tasks.pop(task, None)


def _reap(name: str) -> None:
    _lapse(_tasks(name), _now())


def _function_name(fn: Callable[..., Any]) -> str:
    if not isinstance(fn, types.FunctionType) or "<" in fn.__qualname__:
        raise TypeError("a task is a function defined at a module's top level, so every node can find it")
    if inspect.iscoroutinefunction(fn) or inspect.isgeneratorfunction(fn) or inspect.isasyncgenfunction(fn):
        raise TypeError("a task is a plain function")
    return f"{fn.__module__}:{fn.__qualname__}"


def _resolve(name: str) -> Callable[..., Any]:
    module, _, qualname = name.partition(":")
    found: Any = importlib.import_module(module)
    for part in qualname.split("."):
        found = getattr(found, part)
    return found  # type: ignore[no-any-return]


class _Future(concurrent.futures.Future[Any]):
    """A task's future: ``cancel`` takes the task back from the cluster if no worker has started it."""

    def __init__(self, executor: Executor, task: str):
        super().__init__()
        self._executor = executor
        self._task = task

    def cancel(self) -> bool:
        if self.done():
            return self.cancelled()
        if not self._executor._cancel(self._executor.name, self._task):
            return False
        cancelled = super().cancel()
        self.set_running_or_notify_cancel()  # as a pool's worker does: wait() and as_completed() count it done
        self._executor._settled([self._task])
        return cancelled


class Executor(concurrent.futures.Executor):
    """An executor of the cluster, as ``ThreadPoolExecutor`` in one process. See ``clusterio.futures``.

    ``max_workers`` threads on this node run tasks of the name, submitted on
    any node; ``0`` makes an executor that only submits. ``submit`` returns a
    ``concurrent.futures.Future``, so ``as_completed``, ``wait`` and ``map``
    work. A task's exception is raised by ``result()``: the same class if
    the submitter can make it again, else a ``RuntimeError`` saying what it was.
    """

    def __init__(self, cluster: Getter, name: str = "default", max_workers: int | None = None, ttl: float = TTL):
        if max_workers is None:
            max_workers = min(32, (os.cpu_count() or 1) + 4)
        if isinstance(max_workers, bool) or not isinstance(max_workers, int) or max_workers < 0:
            raise ValueError("max_workers must be 0 or more")
        self._cluster = cluster
        self.name = _name(name)
        self.max_workers = max_workers
        self.ttl = ttl
        self._tasks = Dict(cluster, f"clusterio.tasks:{name}")
        self._submit = Transaction(_submit, cluster)
        self._claim = Transaction(_claim, cluster)
        self._renew = Transaction(_renew, cluster)
        self._finish = Transaction(_finish, cluster)
        self._cancel = Transaction(_cancel, cluster)
        self._forget = Transaction(_forget, cluster)
        self._reap = Transaction(_reap, cluster)
        self._futures: builtins.dict[str, _Future] = {}
        self._running: builtins.set[str] = builtins.set()
        self._guard = threading.Lock()
        self._stop = threading.Event()
        self._shutdown = False
        node = cluster().node
        self._threads = [
            threading.Thread(target=self._work, name=f"clusterio-{node}-task-{self.name}-{i}", daemon=True)
            for i in range(max_workers)
        ]
        self._threads.append(threading.Thread(target=self._watch, name=f"clusterio-{node}-futures", daemon=True))
        if max_workers:
            self._threads.append(threading.Thread(target=self._keep, name=f"clusterio-{node}-leases", daemon=True))
        for t in self._threads:
            t.start()

    def submit(self, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> concurrent.futures.Future[Any]:
        name = _function_name(fn)
        with self._guard:
            if self._shutdown:
                raise RuntimeError("cannot schedule new futures after shutdown")
        task = secrets.token_hex(8)
        future = _Future(self, task)
        with self._guard:
            self._futures[task] = future
        try:
            self._submit(self.name, task, name, builtins.list(args), kwargs)
        except BaseException:
            with self._guard:
                self._futures.pop(task, None)
            raise
        return future

    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        """Take no more tasks; with ``cancel_futures``, cancel those not started; with ``wait``, wait for the rest."""
        with self._guard:
            self._shutdown = True
            futures = builtins.list(self._futures.values())
        if cancel_futures:
            for f in futures:
                f.cancel()
        if wait:
            concurrent.futures.wait(futures)
        self._stop.set()
        if wait:
            for t in self._threads:
                t.join()

    # The submitter's side: watch the tasks of its futures.

    def _watch(self) -> None:
        while True:
            with self._guard:
                waiting = builtins.list(self._futures)
            if self._stop.is_set() and not waiting:
                return
            if not waiting:
                self._stop.wait(0.1)
                continue
            try:
                self._cluster().wait_for(lambda waiting=waiting: self._any_finished(waiting), timeout=self.ttl / 3)
                tasks = self._tasks.copy()
            except Exception:
                if self._stop.wait(0.1):
                    return
                continue
            finished = [t for t in waiting if tasks.get(t, {}).get("state") in ("done", "failed", "cancelled")]
            for task in finished:
                self._settle(task, tasks[task])
            if finished:
                self._settled(finished)
            now = time.time()
            if any(tasks.get(t, {}).get("state") == "running" and tasks[t]["until"] <= now for t in waiting):
                self._quietly(self._reap, self.name)

    def _any_finished(self, waiting: builtins.list[str]) -> bool:
        tasks = self._tasks.copy()
        return any(tasks.get(t, {}).get("state") in ("done", "failed", "cancelled") for t in waiting)

    def _settle(self, task: str, t: builtins.dict[str, Any]) -> None:
        with self._guard:
            future = self._futures.get(task)
        if future is None or future.done():
            return
        if t["state"] == "done":
            future.set_result(t["result"])
        elif t["state"] == "failed":
            future.set_exception(store.make_error(t["error"]))
        else:
            concurrent.futures.Future.cancel(future)  # cancelled by another node's call: not ours to send again
            future.set_running_or_notify_cancel()

    def _settled(self, tasks: builtins.list[str]) -> None:
        with self._guard:
            for task in tasks:
                self._futures.pop(task, None)
        self._quietly(self._forget, self.name, tasks)

    # The worker's side: claim tasks, run them, renew their leases.

    def _work(self) -> None:
        node = self._cluster().node
        while not self._stop.is_set():
            try:
                claimed = self._claim(self.name, node, self.ttl)
            except Exception:
                if self._stop.wait(0.1):
                    return
                continue
            if claimed is None:
                self._cluster().wait_for(self._pending, timeout=0.5)
                continue
            task, fn, args, kwargs = claimed
            with self._guard:
                self._running.add(task)
            try:
                result = self._run(fn, args, kwargs)
                self._quietly(self._finish, self.name, node, task, result)
            finally:
                with self._guard:
                    self._running.discard(task)

    def _pending(self) -> bool:
        return self._stop.is_set() or any(t["state"] == "pending" for t in self._tasks.values())

    @staticmethod
    def _run(fn: str, args: builtins.list[Any], kwargs: builtins.dict[str, Any]) -> builtins.list[Any]:
        """``[True, result]``, or ``[False, the exception]`` described for its submitter."""
        try:
            value = _resolve(fn)(*args, **kwargs)
        except BaseException as e:  # the task's exception, for its submitter
            log.debug("task %s raised", fn, exc_info=True)
            return [False, store.describe_error(e)]
        try:
            json.dumps(value)
        except (TypeError, ValueError):
            return [False, store.describe_error(TypeError(f"task {fn} returned a value that is not JSON"))]
        return [True, value]

    def _keep(self) -> None:
        node = self._cluster().node
        while not self._stop.wait(self.ttl / 3) or self._running:
            with self._guard:
                running = builtins.list(self._running)
            if running:
                self._quietly(self._renew, self.name, node, running, self.ttl)

    def _quietly(self, call: Callable[..., Any], *args: Any) -> None:
        try:
            call(*args)
        except Exception:  # unavailable or closed: the next round tries again, or the task lapses
            log.debug("executor %s could not write", self.name, exc_info=True)

    def __repr__(self) -> str:
        return f"clusterio.executor({self.name!r}, max_workers={self.max_workers})"


def executor(name: str = "default", max_workers: int | None = None, *, cluster: Cluster | None = None) -> Executor:
    """The executor ``name``: this node's ``max_workers`` workers for it, and a ``submit`` that reaches all."""
    if cluster is not None:
        return Executor(cluster._self, name, max_workers)
    from .cluster import default

    return Executor(default, name, max_workers)
