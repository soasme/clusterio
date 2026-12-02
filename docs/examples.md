# Examples

Each example is a plain Python module, started with `clusterio run`, and
each runs in clusterio's tests, on one node and on three.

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

## A work queue

Producers append jobs to a shared list; workers on any node take each job
once, because `take` is a transaction.

```sh
$ clusterio run examples/queue.py:produce
$ clusterio run examples/queue.py:work
```

<!-- include: examples/queue.py -->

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
