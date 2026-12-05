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
again, since its node may have done part of its work. A submitter renews a
lease too, while it waits on futures: once it lapses, its tasks not running
are dropped, and the records of the rest once they finish.
"""

from __future__ import annotations

import builtins
import concurrent.futures
import functools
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

from . import protocols, store
from .coordination import _in_transaction, _now
from .data import Dict, Getter, Transaction, _name

if TYPE_CHECKING:
    from .cluster import Cluster

log = logging.getLogger("clusterio")

TTL = 10.0  # seconds a worker's lease on a task lasts unless renewed

# The tasks of an executor, in the dict clusterio.tasks:NAME: id -> {"fn", "args", "kwargs", "order", "by", "state",
# "node", "until", "result", "error"}; state is pending, running, done, failed or cancelled. "by" is the executor
# that submitted it, whose lease, in clusterio.submitters:NAME (id -> until), it renews while it waits on futures:
# once that lapses, its tasks not running are dropped, and those running once they finish. The decisions are
# clusterio.protocols', which TaskSpec checks.


def _tasks(name: str) -> Dict:
    return Dict(_in_transaction, f"clusterio.tasks:{name}")


def _submitters(name: str) -> Dict:
    return Dict(_in_transaction, f"clusterio.submitters:{name}")


def _submit(
    name: str, task: str, by: str, ttl: float, fn: str, args: builtins.list[Any], kwargs: builtins.dict[str, Any]
) -> None:
    tasks = _tasks(name)
    order = 1 + max((t["order"] for t in tasks.values()), default=0)
    tasks[task] = {"fn": fn, "args": args, "kwargs": kwargs, "order": order, "by": by, "state": "pending"}
    _submitters(name)[by] = _now() + ttl


def _attend(name: str, by: str, ttl: float) -> None:
    """Renew the lease of submitter ``by``: it still waits on its futures."""
    _submitters(name)[by] = _now() + ttl
    _lapse(name)


def _lapse(name: str) -> None:
    """Fail the running tasks whose node stopped renewing them, and drop those whose submitter is gone."""
    tasks, submitters = _tasks(name), _submitters(name)
    now = _now()
    for task, t in builtins.list(tasks.items()):
        state = protocols.after_lapse(t["state"], t.get("until", 0), submitters.get(t.get("by"), 0), now)  # ty: ignore[invalid-argument-type]
        if state == "none":
            del tasks[task]
        elif state != t["state"]:  # lapsed: failed
            tasks[task] = {**t, "state": state, "error": builtins.list(_lost(t["node"]))}
    waiting = {t.get("by") for t in tasks.values()}
    for by, until in builtins.list(submitters.items()):
        if not protocols.lease_held(until, now) and by not in waiting:  # ty: ignore[invalid-argument-type]
            del submitters[by]


def _lost(node: str) -> tuple[str, str, builtins.list[Any]]:
    return store.describe_error(BrokenExecutor(f"node {node} stopped while running the task"))


def _claim(name: str, node: str, ttl: float) -> builtins.list[Any] | None:
    """The oldest pending task, now running on ``node``: [id, fn, args, kwargs]; None if there is none."""
    _lapse(name)
    tasks = _tasks(name)
    pending = [(t["order"], task) for task, t in tasks.items() if t["state"] == "pending"]
    if not pending:
        return None
    task = min(pending)[1]
    t = tasks[task]
    tasks[task] = {**t, "state": "running", "node": node, "until": _now() + ttl}
    return [task, t["fn"], t["args"], t["kwargs"]]


def _renew(name: str, node: str, running: builtins.list[str], ttl: float) -> None:
    tasks = _tasks(name)
    now = _now()
    for task in running:
        t = tasks.get(task)
        if t is not None and protocols.may_renew(t["state"], t["node"], node, t["until"], now):  # ty: ignore[invalid-argument-type]
            tasks[task] = {**t, "until": now + ttl}
    _lapse(name)


def _finish(name: str, node: str, task: str, result: builtins.list[Any]) -> None:
    """Record ``[True, value]`` or ``[False, error]``, unless the task lapsed and failed meanwhile."""
    tasks = _tasks(name)
    t = tasks.get(task)
    if t is None or not protocols.may_finish(t["state"], t["node"], node):  # ty: ignore[invalid-argument-type]
        return
    ok, value = result
    tasks[task] = {**t, "state": "done", "result": value} if ok else {**t, "state": "failed", "error": value}
    _lapse(name)


def _cancel(name: str, task: str) -> bool:
    """Cancel the task if it has not started: whether it was cancelled."""
    tasks = _tasks(name)
    t = tasks.get(task)
    if t is None or not protocols.may_cancel(t["state"]):
        return False
    tasks[task] = {**t, "state": "cancelled"}
    return True


def _forget(name: str, done: builtins.list[str]) -> None:
    """Drop finished tasks whose results their submitter has."""
    tasks = _tasks(name)
    for task in done:
        tasks.pop(task, None)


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
    """A task's future: ``cancel`` takes the task back from the cluster if no worker has started it.

    It belongs to the node it was submitted through, which the executor's
    watcher reads it from, even if the module functions have since moved to
    another node, as in a test: if that node closes, the future is cancelled.
    """

    def __init__(self, executor: Executor, task: str, node: Cluster):
        super().__init__()
        self._executor = executor
        self._task = task
        self._node = node

    def cancel(self) -> bool:
        if self.done():
            return self.cancelled()
        if not Transaction(_cancel, self._node._self)(self._executor.name, self._task):
            return False
        cancelled = self._cancelled()
        self._executor._settled(self._node, [self._task])
        return cancelled

    def _cancelled(self) -> bool:
        cancelled = super().cancel()
        self.set_running_or_notify_cancel()  # as a pool's worker does: wait() and as_completed() count it done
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
        self._claim = Transaction(_claim, cluster)
        self._renew = Transaction(_renew, cluster)
        self._finish = Transaction(_finish, cluster)
        self._reap = Transaction(_lapse, cluster)
        self._id = secrets.token_hex(8)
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
        node = self._cluster()
        future = _Future(self, task, node)
        Transaction(_submit, node._self)(self.name, task, self._id, self.ttl, name, builtins.list(args), kwargs)
        with self._guard:  # once applied here, so the watcher finds its record, or knows it was dropped
            self._futures[task] = future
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
        attended = 0.0
        while True:
            with self._guard:
                waiting = builtins.list(self._futures.values())
            if self._stop.is_set() and not waiting:
                return
            if not waiting:
                self._stop.wait(0.1)
                continue
            nodes: builtins.dict[Cluster, builtins.list[str]] = {}
            for future in waiting:
                nodes.setdefault(future._node, []).append(future._task)
            if time.monotonic() - attended >= self.ttl / 3:  # still waiting: keep this submitter's tasks
                for node in nodes:
                    self._quietly(Transaction(_attend, node._self), self.name, self._id, self.ttl)
                attended = time.monotonic()
            first = next(iter(nodes))
            try:
                first.wait_for(functools.partial(self._any_finished, first, nodes[first]), timeout=self.ttl / 3)
            except Exception:  # the node closed: below, its futures are cancelled
                pass
            for node, tasks in nodes.items():
                try:
                    self._check(node, tasks)
                except Exception:  # the node closed meanwhile: the next round cancels its futures
                    log.debug("executor %s could not read node %s", self.name, node.node, exc_info=True)
            if self._stop.is_set() and not self._futures:
                return

    def _check(self, node: Cluster, waiting: builtins.list[str]) -> None:
        """Settle the futures of ``node`` whose tasks finished; cancel them all if it closed."""
        if node.status()["closed"]:
            for task in waiting:
                with self._guard:
                    future = self._futures.pop(task, None)
                if future is not None and not future.done():
                    future._cancelled()
            return
        tasks = Dict(node._self, f"clusterio.tasks:{self.name}").copy()
        finished = [t for t in waiting if t not in tasks or protocols.final(tasks[t]["state"])]
        for task in finished:
            self._settle(task, tasks.get(task))
        if finished:
            self._settled(node, [t for t in finished if t in tasks])
        if self._untidy(node, tasks):
            self._quietly(Transaction(_lapse, node._self), self.name)

    def _any_finished(self, node: Cluster, waiting: builtins.list[str]) -> bool:
        tasks = Dict(node._self, f"clusterio.tasks:{self.name}").copy()
        return any(t not in tasks or protocols.final(tasks[t]["state"]) for t in waiting)

    def _untidy(self, node: Cluster, tasks: builtins.dict[str, Any]) -> bool:
        """Whether, by this node's clock, a task lapsed or was abandoned: worth a write to settle it."""
        now = time.time()
        submitters = Dict(node._self, f"clusterio.submitters:{self.name}").copy()
        return any(
            protocols.after_lapse(t["state"], t.get("until", 0), submitters.get(t.get("by"), 0), now)  # ty: ignore[invalid-argument-type]
            != t["state"]
            for t in tasks.values()
        )

    def _settle(self, task: str, t: builtins.dict[str, Any] | None) -> None:
        with self._guard:
            future = self._futures.get(task)
        if future is None or future.done():
            return
        if t is None:  # dropped: this submitter's lease lapsed, cut off or paused for longer than ttl
            future.set_exception(BrokenExecutor("the task was dropped: its submitter stopped renewing its lease"))
        elif t["state"] == "done":
            future.set_result(t["result"])
        elif t["state"] == "failed":
            future.set_exception(store.make_error(t["error"]))
        else:
            concurrent.futures.Future.cancel(future)  # cancelled by another node's call: not ours to send again
            future.set_running_or_notify_cancel()

    def _settled(self, node: Cluster, tasks: builtins.list[str]) -> None:
        with self._guard:
            for task in tasks:
                self._futures.pop(task, None)
        self._quietly(Transaction(_forget, node._self), self.name, tasks)

    # The worker's side: claim tasks, run them, renew their leases.

    def _work(self) -> None:
        node = self._cluster().node
        while not self._stop.is_set():
            try:
                if not self._pending():  # a read: an idle worker writes nothing
                    self._cluster().wait_for(self._pending, timeout=self.ttl / 3)
                    continue
                claimed = self._claim(self.name, node, self.ttl)
            except Exception:  # unavailable, or the node closed
                if self._stop.wait(0.1):
                    return
                continue
            if claimed is None:  # another worker took it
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
        """Renew the leases of the tasks running here; settle tasks that lapsed or were abandoned, on any node."""
        node = self._cluster().node
        while not self._stop.wait(self.ttl / 3) or self._running:
            with self._guard:
                running = builtins.list(self._running)
            if running:
                self._quietly(self._renew, self.name, node, running, self.ttl)
            else:
                self._quietly(self._tidy)

    def _tidy(self) -> None:
        node = self._cluster()
        if self._untidy(node, self._tasks.copy()):
            self._reap(self.name)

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
