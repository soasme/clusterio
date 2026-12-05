# Running tasks

`clusterio.executor(name="default", max_workers=None)` is
`concurrent.futures.ThreadPoolExecutor` with the cluster's nodes as its
workers. Every node that makes an executor of a name runs `max_workers`
threads for it; `submit` on any node gives the task to one of them, on
whichever node claims it first, and returns a `concurrent.futures.Future`:

```py
import clusterio


def thumbnail(path, width):
    ...  # runs on whichever node claims it
    return {"path": path, "width": width}


pool = clusterio.executor("images")  # every node: workers for "images"
future = pool.submit(thumbnail, "cat.png", 200)  # any node
print(future.result(timeout=30))
for result in pool.map(thumbnail, ["a.png", "b.png"], [100, 100]):
    print(result)
```

`map`, `concurrent.futures.wait` and `as_completed` work as they do with
any executor. `max_workers=0` makes an executor that only submits, for a
node that should not run tasks; the default is `ThreadPoolExecutor`'s,
`min(32, os.cpu_count() + 4)`. `shutdown(wait=True, cancel_futures=False)`
and `with` stop this node's workers, as `ThreadPoolExecutor`'s do.

A task is a function at a module's top level, which every node has; its
arguments and result are JSON values, as a transaction's are. An exception
it raises is raised by `result()`, as the same class when the submitting
node can make it again, else as a `RuntimeError` that names it.

## Once, at most, or again on failure

Tasks start in the order they were submitted, each claimed by one worker in
one step, so none runs twice. `cancel()` takes back a task no worker has
started. While a task runs, its worker renews a lease on it every few
seconds; if its node dies, or loses the majority, the lease lapses and the
task fails with `concurrent.futures.BrokenExecutor`. It is not run again,
since its node may have done part of its work: submit it again if it is
safe to.

With `retries`, a task whose node dies, or pauses past its lease, runs
again instead, up to that many times more, and fails with
`BrokenExecutor` once they are spent:

```py
pool = clusterio.executor("images", retries=2)  # for tasks safe to run twice
```

A task run again may run twice at once: on the node that paused, which has
not yet learned its lease lapsed, and on the next. Each run has a number,
and only the task's latest run records its outcome; so a task with retries
must be safe to run twice, as writing a result keyed by the task is. A task
that ran, even in part, cannot be cancelled, even while it waits to run
again.

A task's record stays in the data until its submitter has the result.
While it waits on futures, a submitter renews a lease of its own; if its
node dies, or is cut off for longer than the lease, the tasks it submitted
that have not started are dropped, and the records of the rest go once they
finish. A future whose task was dropped fails with `BrokenExecutor`; one
whose node closed is cancelled.

So a task submitted by a node that died may never run. An app that must see
every task done keeps what it needs to submit it again, and does so for
tasks that fail with `BrokenExecutor`, and for those it finds left undone,
as [the report service](examples.md) does. A task that may run twice must
do its work once: in a transaction that checks it was not done.

Workers wait for tasks by reading the data their node holds, so an idle
executor writes nothing.
