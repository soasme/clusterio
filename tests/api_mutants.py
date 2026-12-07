"""Plant bugs above the Raft core and check the tests find each: ``make mutants-api``.

``mutants.py`` plants Raft bugs; these are the bugs a state machine, a
coordination type or a node's plumbing could have: an op that is not
atomic, a lease that never lapses, an undo that never runs. Each names the
tests that should catch it, so a run takes minutes; a mutant they miss is a
hole in them. Source files are rewritten in place and restored at the end.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from mutants import exit_on_signals, shard

SRC = Path(__file__).parent.parent / "src" / "clusterio"

API = ["tests/test_api.py"]
COORDINATION = ["tests/test_coordination.py"]
AIO = ["tests/test_aio.py"]
CLUSTER = ["tests/test_cluster.py"]
WIRE = ["tests/test_wire.py"]
FAILURE = ["tests/test_failure.py"]
RAFT = ["tests/test_raft.py"]
STORE = ["tests/test_store.py"]
VALUES = ["tests/test_values.py"]
FILES = ["tests/test_files.py"]
TRANSACTIONS = ["tests/test_transactions.py"]
COMPACTION = ["tests/test_compaction.py", "tests/test_raft.py::test_random_behaviours_with_compaction_and_snapshots"]
MEMBERS = [
    "tests/test_members.py",
    "tests/test_raft.py::test_random_behaviours_adding_members",
    "tests/test_raft.py::test_random_behaviours_adding_members_with_snapshots",
    "tests/test_raft.py::test_random_behaviours_changing_members",
    "tests/test_raft.py::test_random_behaviours_with_learners",
]

# name: (file, before, after, tests)
SCHEDULE = ["tests/test_schedule.py"]
STRUCTURES = ["tests/test_structures.py"]
CONDITIONS = ["tests/test_conditions.py"]
MORE = ["tests/test_more_stdlib.py"]
FUTURES = ["tests/test_futures.py"]
TESTING = ["tests/test_testing.py"]
SQLITE = ["tests/test_sqlite3.py"]
DISK = ["tests/test_disk.py"]
MUTANTS: dict[str, tuple[str, str, str, list[str]]] = {
    # Jobs on a schedule.
    "the leader leaves a job on a node that stopped": (
        "schedule.py",
        'alive = {self.cluster.node} | {p for p, s in status["heard"].items() if s < DEAD_AFTER and p in members}',
        "alive = {self.cluster.node} | members",
        SCHEDULE,
    ),
    "missed runs run each": (
        "schedule.py",
        'if job["coalesce"] or skip:',
        "if skip:",
        SCHEDULE,
    ),
    "a job that returns CancelJob runs on": (
        "schedule.py",
        "if result is CancelJob or isinstance(result, CancelJob):",
        "if False:",
        SCHEDULE,
    ),
    # The state machine.
    "popitem takes the first key": ("store.py", "ORDER BY rowid DESC LIMIT 1", "ORDER BY rowid LIMIT 1", API),
    "pop leaves a gap": (
        "store.py",
        '    conn.execute("DELETE FROM lists WHERE name = ? AND pos = ?", (name, pos))\n    _shift(conn, name, pos + 1, -1)',
        '    conn.execute("DELETE FROM lists WHERE name = ? AND pos = ?", (name, pos))',
        API,
    ),
    "sort ignores reverse": (
        "store.py",
        "sorted(list_values(conn, name), reverse=reverse)",
        "sorted(list_values(conn, name))",
        API,
    ),
    "a failed transaction keeps its writes": (
        "store.py",
        '            self.conn.execute("ROLLBACK TO op")\n            return Applied(rid, error=describe_error(e))\n        finally:',
        "            return Applied(rid, error=describe_error(e))\n        finally:",
        API + FAILURE,
    ),
    "a retried write is applied twice": (
        "protocols.py",
        "    return seq < floor or applied\n",
        "    return seq < floor\n",
        STORE,
    ),
    "a write a node forgot is applied again": (
        "protocols.py",
        "    return seq < floor or applied\n",
        "    return applied\n",
        STORE,
    ),
    "a writer's floor passes a write it waits for": (
        "cluster.py",
        "            low = min(self._writes)\n",
        "            low = seq\n",
        STORE,
    ),
    "a writer's floor goes back": (
        "store.py",
        '            floor = max(floor, entry.get("low", 0))\n',
        '            floor = entry.get("low", 0)\n',
        STORE,
    ),
    "time goes back with a slow clock": (
        "store.py",
        'clock = max(self.meta("now", 0.0), entry["now"])',
        'clock = entry["now"]',
        STORE,
    ),
    "an entry's arguments reach SQLite unchecked": (
        "store.py",
        "                _check_args(op, args)\n",
        "",
        STORE,
    ),
    "a dict key in a value turns into a string": (
        "store.py",
        '            if not isinstance(k, str):\n                raise TypeError(f"keys of a dict',
        '            if False:\n                raise TypeError(f"keys of a dict',
        API,
    ),
    "a malformed entry stops every node": (
        "store.py",
        "if entry is None:  # every node skips it alike",
        "if False:  # every node skips it alike",
        WIRE,
    ),
    "remove is two steps": (
        "data.py",
        '_write(self._cluster, "list_remove", self.name, value)',
        "del self[self.index(value)]",
        CLUSTER,
    ),
    "a lone surrogate reaches the log": (
        "store.py",
        "    _check_utf8(text)\n    return text",
        "    return text",
        VALUES,
    ),
    "values nest without limit": (
        "store.py",
        '    if depth <= 0:\n        raise ValueError(f"lists and dicts nest',
        '    if False:\n        raise ValueError(f"lists and dicts nest',
        VALUES,
    ),
    "a leader takes a forward the log cannot hold": (
        "store.py",
        "        _check_utf8(text)  # the log stores it as UTF-8\n",
        "",
        VALUES,
    ),
    "a follower takes entries the log cannot hold": (
        "replica.py",
        "type(v) is str and is_utf8(v)",
        "type(v) is str",
        VALUES,
    ),
    "a path may climb out": (
        "store.py",
        'any(part in ("", ".", "..") for part in name.split("/"))',
        'any(part == "" for part in name.split("/"))',
        FILES,
    ),
    "a file may sit under a file": (
        "store.py",
        '        raise NotADirectoryError(20, "Not a directory", path)\n    if _is_directory',
        "        pass\n    if _is_directory",
        FILES,
    ),
    "a file whose close raised stays open": (
        "data.py",
        "        finally:\n            super().close()",
        "        except BaseException:\n            raise\n        super().close()",
        FILES,
    ),
    "a transaction's result is not checked": (
        "store.py",
        "    dumps(result)  # TypeError",
        "    (result)  # TypeError",
        TRANSACTIONS,
    ),
    "a BaseException from a transaction stops the node": (
        "store.py",
        "        except BaseException as e:  # what the entry does",
        "        except (Exception, SystemExit) as e:  # what the entry does",
        TRANSACTIONS,
    ),
    "an exception that cannot be made again breaks the caller": (
        "store.py",
        "    except Exception:  # its arguments came back as text",
        "    except ZeroDivisionError:  # its arguments came back as text",
        FAILURE,
    ),
    # Coordination.
    "a semaphore grants one permit too many": (
        "coordination.py",
        "elif protocols.may_grant(len(holders), value):",
        "elif protocols.may_grant(len(holders), value + 1):",
        COORDINATION,
    ),
    "a lapsed lease still counts": (
        "coordination.py",
        'holders = {p: lease for p, lease in held["holders"].items() if protocols.lease_held(lease[0], now)}',
        'holders = dict(held["holders"])',
        API + COORDINATION,
    ),
    "a lapsed lease is renewed": (
        "coordination.py",
        'kept = [p for p in permits if p in held["holders"] and protocols.lease_held(held["holders"][p][0], now)]',
        'kept = [p for p in permits if p in held["holders"]]',
        STORE,
    ),
    "tokens do not grow": ("coordination.py", 'held["fence"] += 1', 'held["fence"] = 1', COORDINATION),
    "a barrier releases one party early": (
        "coordination.py",
        'if b["arrived"] == parties:',
        'if b["arrived"] == parties - 1:',
        COORDINATION,
    ),
    "a reset does not break waiters": (
        "coordination.py",
        'b["reset"] = list(protocols.remembered(tuple(b["reset"]), b["generation"], _HISTORY))',
        "pass",
        COORDINATION,
    ),
    "a queue takes more than maxsize": (
        "coordination.py",
        'q = List(_in_transaction, f"clusterio.queue:{name}")\n    if maxsize > 0 and len(q) + len(items) > maxsize:',
        'q = List(_in_transaction, f"clusterio.queue:{name}")\n    if maxsize > 0 and len(q) + len(items) > maxsize + 1:',
        COORDINATION,
    ),
    "a queue is last in, first out": ("coordination.py", "[True, q.pop(0)]", "[True, q.pop()]", COORDINATION),
    "1 and True are two elements": (
        "coordination.py",
        "    if isinstance(value, bool):\n        value = int(value)\n    elif",
        "    if",
        COORDINATION,
    ),
    "a renewer runs on after its node closed": (
        "coordination.py",
        "            except Exception:  # the node closed or stopped: the leases lapse",
        "            except ZeroDivisionError:",
        COORDINATION,
    ),
    "a renewal that times out without a majority gives the lock up": (
        "coordination.py",
        "            except TimeoutError:  # unavailable for now",
        "            except ZeroDivisionError:  # unavailable for now",
        COORDINATION,
    ),
    # asyncio.
    "a cancelled call is never undone": (
        "aio.py",
        "def _undo(undo: Callable[[R], object], result: R) -> None:\n    try:",
        "def _undo(undo: Callable[[R], object], result: R) -> None:\n    return\n    try:",
        AIO,
    ),
    "a call done as its caller is cancelled is not undone": (
        "aio.py",
        "if outcome is not None and outcome[0] and undo is not None:",
        "if False:",
        AIO,
    ),
    "a call whose loop closed is not undone": (
        "aio.py",
        "            except RuntimeError:  # the loop closed: the caller is gone\n                pass",
        "            except RuntimeError:  # the loop closed: the caller is gone\n                return",
        AIO,
    ),
    "an item given back goes last": (
        "coordination.py",
        'List(_in_transaction, f"clusterio.queue:{name}").insert(0, item)',
        'List(_in_transaction, f"clusterio.queue:{name}").append(item)',
        AIO,
    ),
    "a cancelled party leaves the barrier whole": (
        "aio.py",
        "threading.Thread(target=b._break, args=(b.name, generation), daemon=True).start()",
        "pass",
        AIO,
    ),
    # The node.
    "sync does not wait": ("cluster.py", '        self.write("noop")', "        pass", CLUSTER),
    "close does not wake waiters": (
        "cluster.py",
        'future.set_exception(RuntimeError(f"node {self.node} is closed"))\n        self._wake()',
        'future.set_exception(RuntimeError(f"node {self.node} is closed"))',
        API + AIO,
    ),
    "a halted node takes writes": (
        "cluster.py",
        '        if self._halted:\n            raise RuntimeError(f"node {self.node} stopped applying',
        '        if False:\n            raise RuntimeError(f"node {self.node} stopped applying',
        FAILURE,
    ),
    "a leader takes a malformed forward": (
        "cluster.py",
        "and store.parse_entry(entry) is not None",
        "",
        WIRE,
    ),
    "a node's data serves any node": (
        "store.py",
        "            if known[0] != node or not (joining or joined or members == first or members in newest):",
        "            if False:",
        FAILURE,
    ),
    "a nan timeout is taken": (
        "coordination.py",
        "    if timeout is not None and timeout != timeout:\n        raise",
        "    if False:\n        raise",
        COORDINATION,
    ),
    "a name may be any object": (
        "data.py",
        '    if not isinstance(name, str):\n        raise TypeError(f"a clusterio name',
        '    if False:\n        raise TypeError(f"a clusterio name',
        COORDINATION,
    ),
    "the node's own thread waits on itself": (
        "cluster.py",
        "        if threading.current_thread() is self._thread:\n            # Code run by the node itself",
        "        if False:\n            # Code run by the node itself",
        FAILURE,
    ),
    "a large entry is dropped from its batch": (
        "replica.py",
        "if n and size > BATCH_BYTES:",
        "if size > BATCH_BYTES:",
        RAFT,
    ),
    "a busy leader's heartbeat never comes": (
        "replica.py",
        '        if node.role == "leader" and sent_to >= set(raft.targets(self.id, self.members, node.learners)):',
        "        if sent_to:",
        WIRE,
    ),
    "frames from another cluster are taken": (
        "net.py",
        'if message.get("cluster") != self.cluster:',
        "if False:",
        WIRE,
    ),
    # Compaction and snapshots.
    "a snapshot wakes no one": (
        "cluster.py",
        "            if self.raft.applied != applied:  # a snapshot replaced the state: wake whoever waits on it\n"
        "                self._sync_followers()\n"
        "                self._wake()",
        "            if self.raft.applied != applied:\n                self._sync_followers()",
        COMPACTION,
    ),
    "compaction drops entries not yet applied": (
        "replica.py",
        "node.compact(max(node.base_index, self.applied - COMPACT_KEEP))",
        "node.compact(max(node.base_index, node.commit_index - COMPACT_KEEP))",
        COMPACTION,
    ),
    "a repeated first chunk is taken again": (
        "protocols.py",
        "    if not same:\n        return 0 if offset == 0 else -1\n",
        "    if not same or offset == 0:\n        return 0 if offset == 0 else -1\n",
        COMPACTION,
    ),
    "a chunk is taken wherever it falls": (
        "protocols.py",
        "    return offset if offset == received else -1\n",
        "    return offset\n",
        COMPACTION,
    ),
    "a chunk of another file is taken": (
        "protocols.py",
        "        return 0 if offset == 0 else -1\n",
        "        return offset\n",
        COMPACTION,
    ),
    "a follower splices two files of the same index and size": (
        "replica.py",
        "incoming.name, incoming.size) == key",
        "incoming.name, incoming.size) == (*key[:4], incoming.name, key[5])",
        COMPACTION,
    ),
    "a lost chunk is never sent again": (
        "replica.py",
        "        if self.now - transfer.sent < RESEND:",
        "        if transfer.sent > float('-inf') and transfer.offset > 0:",
        COMPACTION,
    ),
    "a follower is sent again a snapshot it holds": (
        "replica.py",
        "transfer.term != node.term or transfer.snapshot.index < node.next_index[peer]:",
        "transfer.term != node.term:",
        COMPACTION,
    ),
    "a snapshot is installed without its log": (
        "replica.py",
        "                entries = list(zip(node.terms, node.values, strict=True))\n",
        "                entries = []\n",
        COMPACTION,
    ),
    # Adding members.
    "a configuration in the log is read as an ordinary entry": (
        "replica.py",
        '                [names(v) for v in m["entry_values"]],',
        '                [() for v in m["entry_values"]],',
        MEMBERS,
    ),
    "a leader adds members without waiting for the last change": (
        "replica.py",
        "            if raft.changes_one(self.members, config) and raft.changes_settled(",
        "            if raft.changes_one(self.members, config) or raft.changes_settled(",
        MEMBERS,
    ),
    "a leader refuses to remove a member": (
        "replica.py",
        "            if raft.changes_one(self.members, config) and raft.changes_settled(",
        "            if raft.adds_one(self.members, config) and raft.changes_settled(",
        MEMBERS,
    ),
    "the last member is removed": (
        "cluster.py",
        "        if len(config) == 1:\n",
        "        if False:\n",
        MEMBERS,
    ),
    "the leader sends the log to no follower": (
        "cluster.py",
        "        self._sync_followers()\n        self.raft.compact()\n",
        "        self.raft.compact()\n",
        MEMBERS,
    ),
    "a follower's writes are not taken": (
        "cluster.py",
        "            known = source in self.peers or source in self.raft.members or source in self._followers\n",
        "            known = source in self.peers or source in self.raft.members\n",
        MEMBERS,
    ),
    "a node answers no one whose address it has not been given": (
        "net.py",
        '                self._learn(message.get("source"), message.get("address"))\n',
        "",
        MEMBERS,
    ),
    "a waiter never renews its place": (
        "coordination.py",
        "                    break\n                self._enter(self.name, ticket, self.ttl)\n",
        "                    break\n",
        CONDITIONS,
    ),
    "a wake is lost on a waiter that died": (
        "coordination.py",
        "    for _, ticket in live[: protocols.handed_on(lapsed, len(live))]:\n",
        "    for _, ticket in live[:0]:\n",
        CONDITIONS,
    ),
    "notify wakes the newest waiters": (
        "coordination.py",
        "    chosen = live if n < 0 else live[:n]\n",
        "    chosen = live if n < 0 else live[::-1][:n]\n",
        CONDITIONS,
    ),
    "an rlock's holder cannot take it again": (
        "coordination.py",
        "        if self._owner == threading.get_ident():\n            self._depth += 1\n",
        "        if False:\n            self._depth += 1\n",
        CONDITIONS,
    ),
    "a node cut off still sends": (
        "testing.py",
        '                if (node.node, message["dest"]) in self._cut:\n',
        '                if (node.node, message["dest"]) in self._cut and False:\n',
        TESTING,
    ),
    "use leaves the module functions on the test's node": (
        "testing.py",
        "            cluster_module._using = previous\n",
        "            pass\n",
        TESTING,
    ),
    "a node takes a run of a job given to another": (
        "protocols.py",
        "    return node == mine and due == believed_due and (ends or following > believed_due)\n",
        "    return due == believed_due and (ends or following > believed_due)\n",
        SCHEDULE,
    ),
    "a run is taken twice": (
        "protocols.py",
        "    return node == mine and due == believed_due and (ends or following > believed_due)\n",
        "    return node == mine and (ends or following > believed_due)\n",
        SCHEDULE,
    ),
    "a job's next run comes round again": (
        "protocols.py",
        "    return node == mine and due == believed_due and (ends or following > believed_due)\n",
        "    return node == mine and due == believed_due\n",
        SCHEDULE,
    ),
    "a barrier party that cannot tell goes on": (
        "protocols.py",
        "    return (generation == g and broken) or g in reset or (len(reset) == history and reset[0] > g)\n",
        "    return (generation == g and broken) or g in reset\n",
        COORDINATION,
    ),
    "a barrier party goes on from a reset": (
        "protocols.py",
        "    return (generation == g and broken) or g in reset or (len(reset) == history and reset[0] > g)\n",
        "    return (generation == g and broken) or (len(reset) == history and reset[0] > g)\n",
        COORDINATION,
    ),
    "a barrier party goes on from a break": (
        "protocols.py",
        "    return (generation == g and broken) or g in reset or (len(reset) == history and reset[0] > g)\n",
        "    return g in reset or (len(reset) == history and reset[0] > g)\n",
        COORDINATION,
    ),
    "a task claimed stays pending": (
        "futures.py",
        '    tasks[task] = {**t, "state": "running", "node": node, "until": _now() + ttl, "run": run}\n',
        '    tasks[task] = {**t, "node": node, "until": _now() + ttl, "run": run}\n',
        FUTURES,
    ),
    "a task whose node died never fails": (
        "protocols.py",
        '    return state == "running" and not lease_held(until, now)\n',
        '    return state == "running" and not lease_held(until, now) and False\n',
        FUTURES,
    ),
    "a task that ran is cancelled": (
        "protocols.py",
        '    return (state == "pending" and run == 0) or state == "cancelled"\n',
        '    return state == "pending" or state == "cancelled"\n',
        FUTURES,
    ),
    "a dead submitter's tasks are kept": (
        "protocols.py",
        '    return state != "running" and not lease_held(submitted_until, now)\n',
        "    return False\n",
        FUTURES,
    ),
    "an idle worker claims anyway": (
        "futures.py",
        "                if not self._pending():  # a read: an idle worker writes nothing\n",
        "                if False:\n",
        FUTURES,
    ),
    "a stale run records its outcome": (
        "protocols.py",
        '    return state == "running" and run == mine\n',
        '    return state == "running"\n',
        FUTURES,
    ),
    "a lapsed task with retries fails": (
        "protocols.py",
        '    lapsed = "pending" if retries > 0 else "failed"\n',
        '    lapsed = "failed"\n',
        FUTURES,
    ),
    "a priority queue gives the highest": (
        "coordination.py",
        '    return [True, q.pop(-1 if kind == "lifo" else 0)]\n',
        "    return [True, q.pop(-1)]\n",
        MORE,
    ),
    "a full deque drops from the end just added to": (
        "structures.py",
        "        d.pop(-1 if left else 0)\n",
        "        d.pop(0 if left else -1)\n",
        MORE,
    ),
    "an lru cache never marks a hit used": (
        "caching.py",
        "            if self.maxsize is not None:\n                self._touch(self.name, key)\n",
        "            if False:\n                self._touch(self.name, key)\n",
        MORE,
    ),
    "a shelf's writeback is never written": (
        "shelve.py",
        "            self._open().update(self._cache)\n",
        "            pass\n",
        MORE,
    ),
    "a count added on top is set instead": (
        "structures.py",
        "            if value._delta:\n                self.add(key, value._delta)\n",
        "            if value._delta:\n                self._counts[key] = int(value)\n",
        STRUCTURES,
    ),
    "a sequence gives a number twice": (
        "structures.py",
        '    sequence["next"] = number + step\n',
        '    sequence["next"] = number\n',
        STRUCTURES,
    ),
    "a snapshot does not carry the configuration": (
        "store.py",
        '                meta["config"] = config[0]',
        "                pass",
        MEMBERS,
    ),
    "a new member is never sent to": (
        "cluster.py",
        "            for name, address in self.raft.addresses().items():\n"
        "                if name not in self.peers:\n                    self.transport.add(name, address)",
        "            pass",
        MEMBERS,
    ),
    "a joining node never learns the cluster's name": (
        "net.py",
        '                    self.cluster = message["cluster"]  # joining: the cluster that added this node\n',
        "",
        MEMBERS,
    ),
    "a restarted node forgets the members it was given": (
        "replica.py",
        "        base_config = tuple(sorted(applied_config)) if applied_config else ()",
        "        base_config = ()",
        MEMBERS,
    ),
    "a snapshot does not carry the clock": (
        "store.py",
        "now=clock[0] if clock else 0.0",
        "now=0.0",
        COMPACTION,
    ),
    "a snapshot of tables made otherwise passes for one": (
        "store.py",
        "        if made != OWN:",
        "        if False:",
        COMPACTION,
    ),
    "a snapshot brings the leader's vote": (
        "store.py",
        '            snapshot.execute("DELETE FROM meta")\n',
        "",
        SQLITE,
    ),
    # clusterio.sqlite3: every node computes the same.
    "SQL's now is the node's clock": (
        "sql.py",
        'values[at : at + 1] = [_entry().now, "subsec"] if word == "subsec" else [_entry().now]',
        "pass",
        SQLITE,
    ),
    "SQL's random() is the node's own": (
        "sql.py",
        "return _entry().rng.getrandbits(64) - 2**63",
        "return random.getrandbits(64) - 2**63",
        SQLITE,
    ),
    "SQL may use clusterio's tables": (
        "sql.py",
        'if name is not None and (name.lower() in self.reserved or name.lower().startswith("clusterio")):',
        "if False:",
        SQLITE,
    ),
    "a refused statement stops the node": (
        "store.py",
        "if isinstance(e, Missing) or statements.faults or not sql.is_outcome(e):",
        "if True:",
        SQLITE,
    ),
    "a node's own error caught in a transaction is its outcome": (
        "store.py",
        "        if statements.faults:\n            raise statements.faults[0]\n",
        "",
        SQLITE,
    ),
    "a fault a transaction catches is applied as its outcome": (
        "store.py",
        "        if entry is not None and sql.is_fault(e):\n",
        "        if False:\n",
        DISK,
    ),
    "the store rolls back what SQLite rolled back already": (
        "store.py",
        "            if self.conn.in_transaction:  # a full disk, among others, has SQLite roll it back itself\n"
        '                self.conn.execute("ROLLBACK")\n',
        '            self.conn.execute("ROLLBACK")\n',
        DISK,
    ),
    "foreign keys are not enforced": (
        "store.py",
        '        self.conn.execute("PRAGMA foreign_keys = ON")\n',
        "",
        SQLITE,
    ),
    "VACUUM fails as SQLite's own error": (
        "sql.py",
        '                if str(e).startswith("cannot VACUUM"):',
        "                if False:",
        SQLITE,
    ),
    "a write may leave the largest rowid": (
        "sql.py",
        "                _check_rowids(conn, policy.written)\n",
        "",
        SQLITE,
    ),
    "a call that raises keeps its statements before": (
        "sql.py",
        '        conn.execute("ROLLBACK TO clusterio_sql")\n',
        "",
        SQLITE,
    ),
}


def main() -> int:
    exit_on_signals()
    names = sys.argv[1:] or shard(list(MUTANTS))
    originals = {f: (SRC / f).read_text() for f in {MUTANTS[n][0] for n in names}}
    missed = []
    try:
        for name in names:
            file, before, after, tests = MUTANTS[name]
            assert originals[file].count(before) == 1, f"{name}: the code to change is not there once"
            (SRC / file).write_text(originals[file].replace(before, after))
            command = ["uv", "run", "pytest", "-x", "-q", "-p", "no:cacheprovider", "-o", "timeout=60", *tests]
            caught = subprocess.run(command, capture_output=True).returncode != 0
            (SRC / file).write_text(originals[file])
            print(f"{'caught' if caught else 'MISSED'}  {name}", flush=True)
            if not caught:
                missed.append(name)
    finally:
        for file, text in originals.items():
            (SRC / file).write_text(text)
    return 1 if missed else 0


if __name__ == "__main__":
    sys.exit(main())
