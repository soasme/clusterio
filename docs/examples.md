# Examples

Each example is a plain Python module, started with `clusterio run`, and
each runs in ClusterIO's tests, on one node and on three.

## A key-value server

An etcd-like store over HTTP: `GET`, `PUT`, `DELETE`, and compare-and-set
with `?prev=`. Run it on three hosts and any of them serves any key.

```sh
$ PORT=8080 clusterio run examples/kv.py:serve
$ curl -X PUT localhost:8080/greeting -d hello
hello
$ curl -X PUT 'localhost:8080/greeting?prev=hello' -d hi
hi
$ curl -X PUT 'localhost:8080/greeting?prev=hello' -d hey     # 409: it changed
hi
```

<!-- include: examples/kv.py -->

## A report service

Post a text to any node; a worker on any node counts its words, and any
node serves the report. It puts most of ClusterIO to work: `count` for
ids, `counter` for stats, `lru_cache` so each text is counted once for the
cluster, `executor` for the work, `condition` to wait for a report, and
`schedule` for a sweep that runs once a minute on one node.

A task runs at most once, so the app does what an app on an executor must:
`record` stores a report in one transaction, once, so a task can run
again; a task whose node died mid-run fails with `BrokenExecutor`, and is
submitted again; and the sweep submits again reports whose submitter died
with its node.

```sh
$ PORT=8080 clusterio run examples/reports.py:serve      # on every node
$ curl -X POST localhost:8080/reports -d 'the cat and the hat'
{"id": 1}
$ curl localhost:8080/reports/1
{"state": "done", "top": [["the", 2], ["cat", 1], ["and", 1], ["hat", 1]], "words": 5}
```

<!-- include: examples/reports.py -->

Its tests, `examples/test_reports.py`, use the [pytest fixtures](testing.md)
ClusterIO installs, and crash the leader while reports are made:

<!-- include: examples/test_reports.py -->

## A work queue

Producers put jobs on a shared queue; workers on any node get each job
once.

```sh
$ clusterio run examples/work_queue.py:produce
$ clusterio run examples/work_queue.py:work
```

<!-- include: examples/work_queue.py -->

## A cron scheduler

Every node runs the scheduler, and each job runs once per period, on one
node, whichever nodes are up. Each node tries to claim the jobs that are
due; the claim is a transaction keyed by the job and its time slot, so
exactly one claim wins.

```sh
$ CLUSTERIO_NODE=a clusterio run examples/cron.py:main
a runs heartbeat
a runs report
```

<!-- include: examples/cron.py -->

## More ideas

- **Leader election**: hold `clusterio.lock("leader")`; the holder does the
  work, and another takes over within `ttl` if it dies.
- **Service discovery**: each service writes its address to
  `clusterio.dict("services")` and renews a timestamp; readers skip stale
  ones.
- **Feature flags and configuration**: a `dict` every host reads locally, at
  the cost of a SQLite query.
- **Rate limits and quotas**: a transaction that counts requests per key and
  time slot.
- **Exactly-once jobs**: claim each job in a transaction before running it,
  as the cron scheduler does.
