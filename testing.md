# Testing your app

`clusterio.testing` runs a cluster inside a test: real nodes on ports of
localhost, with data in a temporary directory, that a test can stop,
restart and cut off from each other. With pytest, two fixtures make one for
each test, with nothing to configure: installing clusterio installs them.

## With pytest

`clusterio_node` is a one-node cluster on the test's temporary directory,
and the module functions use it, so the app's code runs as it would in
production:

```py
# app.py
import clusterio

def place(item):
    clusterio.counter("orders")[item] += 1

# test_app.py
import clusterio
from app import place

def test_place(clusterio_node):
    place("tea")
    assert clusterio.counter("orders")["tea"] == 1
```

`clusterio_cluster` is a `TestCluster` of three nodes with a leader
elected, which the module functions use; after the leader is stopped or
crashed, they use the next. `@pytest.mark.clusterio(size=5)` sizes it:

```py
import pytest
from app import place

@pytest.mark.clusterio(size=5)
def test_an_order_survives_its_leader(clusterio_cluster):
    place("tea")
    clusterio_cluster.crash(clusterio_cluster.leader().node)
    assert clusterio_cluster.leader().counter("orders")["tea"] == 1
```

## TestCluster

`TestCluster(size=3, data=None, timeout=5.0)` starts nodes `a`, `b`, `c`,
and so on, each a `clusterio.Cluster`; `cluster["a"]` is one. Without
pytest, use it in a `with` block:

```python
from clusterio.testing import TestCluster, eventually

with TestCluster(3, timeout=1.0) as cluster:
    leader = cluster.leader()
    leader.dict("orders")["tea"] = 1

    cluster.crash(leader.node)  # dies: nothing it would say on leaving gets out
    assert cluster.leader().dict("orders")["tea"] == 1

    back = cluster.start(leader.node)  # again, with its data
    eventually(lambda: back.dict("orders").get("tea") == 1)
```

| | |
| --- | --- |
| `leader(timeout=10)` | The node that leads, once one does, reaches a majority and has applied every write completed before |
| `followers()` | The other running nodes |
| `stop(name)`, `crash(name)` | Stop a node as an exiting process does, or as a dying one |
| `start(name)` | Start a node, or start it again with its data |
| `isolate(name)` | Cut a node off from every other, both ways |
| `partition(group, group, ...)` | Let messages through only within each group |
| `heal()` | Let every message through again |
| `sync()` | Make each node apply every write completed before |

A write on a node cut off from the majority raises `clusterio.Unavailable`
after `timeout` seconds: a short `timeout` keeps such tests quick.

## Helpers

`use(node)` makes `node` the one the module functions use, for a `with`
block, and puts back the one there was; `use(cluster)`, a `TestCluster`,
makes them use its leader, and the next once it stops. `eventually(check, timeout=10.0)`
waits until `check()` is true, for what one node sees of another's writes.
`free_ports(n)` gives ports of localhost free now.

Jobs from [`clusterio.schedule`](scheduling.md) and tasks of an
[executor](futures.md) run on these nodes as on any. A future belongs to
the node it was submitted through: when a test stops that node, its
futures are cancelled, as they would be with the app that ran there.

[The report service](examples.md) is an app with tests of this kind.
