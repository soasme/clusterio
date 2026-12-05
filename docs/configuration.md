# Configuration and CLI

User code never says where the cluster is. The module functions
(`clusterio.dict`, `clusterio.transaction` and the rest) use a default node
that reads three environment variables the first time it is used:

| Variable | Meaning | Default |
| --- | --- | --- |
| `CLUSTERIO_NODE` | This node's name | `local` |
| `CLUSTERIO_PEERS` | Every node, this one included: `a=10.0.0.1:7000,b=10.0.0.2:7000,c=10.0.0.3:7000` | this node alone |
| `CLUSTERIO_DATA` | Directory for the node's SQLite database | `.clusterio/<node>` |

With nothing set, ClusterIO is a one-node cluster on disk, so a script runs
the same way on a laptop and, with three variables set, across three hosts.

A node listens on the address its own entry in `CLUSTERIO_PEERS` gives, so
that address must be one the host owns and the other nodes can reach.
Every node of a new cluster must be given the same peers. Each address is `host:port`, an
IPv6 host in brackets (`[::1]:7000`), with a port from 1 to 65535; a node
given another raises `ValueError` before it starts.

## How many nodes

A cluster of `n` nodes keeps working while a majority, more than `n / 2`,
are up and can reach each other:

| Nodes | Survives the loss of |
| --- | --- |
| 1 | none |
| 3 | 1 |
| 5 | 2 |

Three is the usual choice. An even number survives no more losses than the
odd number below it.

## clusterio run

```sh
clusterio run app:main              # start a node, then call main() from app.py
clusterio run app.py:main           # the same, by path
clusterio run app.py                # the function defaults to main
clusterio run                       # a node that only stores and votes
clusterio run app:main --node a --peers a=10.0.0.1:7000,b=10.0.0.2:7000,c=10.0.0.3:7000 --data /var/lib/app
clusterio run app.py -- --verbose   # app.py sees ["app.py", "--verbose"] in sys.argv
```

`APP` is `module:function` or `path/to/file.py:function`. `run` starts the
node, calls the function with no arguments, and stops the node when it
returns; the function's `int` result is the exit status. Arguments after
`--` are the app's `sys.argv[1:]`. With no `APP`, the node runs until
Ctrl-C. A file named as a module that is already imported, such as
`queue.py`, is refused: rename it.

| Option | Overrides |
| --- | --- |
| `--node NAME` | `CLUSTERIO_NODE` |
| `--peers PEERS` | `CLUSTERIO_PEERS` |
| `--data DIR` | `CLUSTERIO_DATA` |
| `--join` | `CLUSTERIO_JOIN=1` |

## Adding members

A running cluster takes new members one at a time. Start the new node with
`CLUSTERIO_JOIN=1`, and every member and itself in `CLUSTERIO_PEERS`, so it
knows where they are:

```sh
CLUSTERIO_NODE=d CLUSTERIO_JOIN=1 \
CLUSTERIO_PEERS=a=10.0.0.1:7000,b=10.0.0.2:7000,c=10.0.0.3:7000,d=10.0.0.4:7000 \
clusterio run app:main
```

It waits, and does not stand for election. Then, on any member:

```py
clusterio.add_member("d", "10.0.0.4:7000")
```

The leader appends the new configuration to the log; it counts from then on,
on each node as it receives it, and the new node gets the log, or a
snapshot of the data if the log was compacted. `add_member` returns once
this node has applied the change. Add members one after another: a change
waits until the last is committed, as Raft's single-server changes require
(Ongaro's dissertation, §4.1). Two added at once, from different nodes, each
add to the same members, and the leader takes only one; the other raises
`Unavailable` once its time is up, and adds its node when called again.

The configuration lives in the log and the data, with each member's
address: the members do not need restarting, and a node restarts with the
configuration its data holds. Its `CLUSTERIO_PEERS` may name the first
members or the newest; an address it gives overrides the one recorded, so a
node can still move.

A four-node cluster needs three nodes for a majority. Add a member while the
cluster is healthy: until the new node has caught up, it counts in the
majority without holding the log. To bring a new node up to date before it
counts, add it as a [follower](#followers) first.

## Removing members

Members are removed one at a time too, on any member:

```py
clusterio.remove_member("d")
```

The remaining members count from the moment the leader appends the change.
A leader that removes itself leads until the change commits, counting the
others only, then steps down, and one of the others is elected. The removed
node is sent nothing more, so it never applies the change: it stands for
election, and members that hear from a leader ignore it, and tell it it was
removed, once the change has committed. Its `status()["removed"]` turns
True then. Stop it. To bring it back, start it from new data, with
`CLUSTERIO_JOIN=1`, and add it again. Removing a node that is not a member does nothing; the last member
cannot be removed.

## Followers

A follower gets the log and serves reads of its copy of the data, but
neither votes nor counts in a majority: more readers, or a copy far away,
without a larger or slower majority. Start it as a node that joins, then, on
any member:

```py
clusterio.add_follower("r", "10.0.0.9:7000")
```

The leader sends it the log, or a snapshot, from then on. A follower
forwards writes to the leader as any node does, and never stands for
election. `add_member` makes it a member, which counts once its entry is
appended; `remove_follower` stops sending it the log. A member removed that
was a follower before is a follower again. The followers are named in the
data, so they survive a change of leader; `status()["followers"]` lists them.

## Deploying

Run one node per host, under whatever runs your services (systemd, a
container orchestrator, a process supervisor), with the variables in the
unit's environment. Keep `CLUSTERIO_DATA` on a disk that survives restarts:
a node that restarts with its data rejoins at once, while a node that loses
its data is a new, empty node with an old name.

A node's data serves one running node: a second node started on it, in
this process or another, raises `RuntimeError` while the first runs. And
it serves only that node of that cluster. A node started on data
written as another node, or with other members (`CLUSTERIO_PEERS` naming
other nodes), raises `ValueError` rather than vote with another node's state
or count another cluster's majority. Changing a node's address is fine: only
the names count. To grow a cluster, [add members](#adding-members); to
shrink one, [remove them](#removing-members).

ClusterIO's traffic is not encrypted or authenticated. Run it on a private
network, or a VPN such as WireGuard or Tailscale between the hosts.
