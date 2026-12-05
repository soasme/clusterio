"""The protocols clusterio builds on its log, with their specifications: leases, conditions and tasks.

A lock's lease, a condition's waiters and an executor's tasks are records
that transactions change, each transaction one entry that every node applies
alike, at the time the entry carries, which never goes back. The functions
at the top make each protocol's decisions; ``coordination`` and ``futures``
make them with these, and so do the specifications below, ``LeaseSpec``,
``ConditionSpec`` and ``TaskSpec``, which Tanny checks
(``tests/specs/protocol_models.py``). Raft itself is ``clusterio.raft``'s.

The specifications model the records alone, with time as a count that steps
forward: what a node believes, and when it acts, is any order of the steps,
so a node that pauses, dies or is cut off is a node whose steps do not come.
"""

from __future__ import annotations

from typing import Literal

# Leases: a lock's and a semaphore's permits, a waiter's place, a task's run, a submitter's interest.


def lease_held(until: float, now: float) -> bool:
    """Whether a lease that lasts until ``until`` holds at ``now``: renewed in time, it holds on."""
    return until > now


# Tasks of an executor: pending, then running on one node, then done or failed; or cancelled before it starts.

TaskState = Literal["none", "pending", "running", "done", "failed", "cancelled"]


def task_lapses(state: str, until: float, now: float) -> bool:
    """Whether a running task's node stopped renewing it: it fails, and is never run again."""
    return state == "running" and not lease_held(until, now)


def task_abandoned(state: str, submitted_until: float, now: float) -> bool:
    """Whether a task's submitter is gone: its record goes, unless it is running, when it goes once finished."""
    return state != "running" and not lease_held(submitted_until, now)


def may_finish(state: str, owner: str | int, node: str | int) -> bool:
    """Whether ``node`` may record a task's outcome: only while it runs there, so a task that lapsed stays failed."""
    return state == "running" and owner == node


def may_renew(state: str, owner: str | int, node: str | int, until: float, now: float) -> bool:
    return may_finish(state, owner, node) and lease_held(until, now)


def may_cancel(state: str) -> bool:
    """Whether a task can be cancelled: only before a worker takes it."""
    return state == "pending" or state == "cancelled"


def final(state: str) -> bool:
    return state == "done" or state == "failed" or state == "cancelled"
