"""Jobs on a schedule, each run once each time it is due, on a node the leader picks.

The interface is the `schedule` library's, and ``add_job`` takes APScheduler's
arguments::

    from clusterio import schedule

    def report(kind):
        ...

    schedule.every(10).minutes.do(report, "short")
    schedule.every().day.at("10:30", "Europe/Amsterdam").do(report, "daily")
    schedule.add_job(report, "interval", hours=1, args=["hourly"], misfire_grace_time=60)

Every node runs the same code, so each registers the same jobs; a job is
known by its id, its function's name unless given, and registering it again
changes nothing. The leader gives each job to a node, and gives it to another
once that node stops answering. A node claims each run in the log before it
runs it, so a run happens on at most one node, even across a failover; a node
that dies after claiming a run loses that run.

A job's function is found by its module and name on the node that runs it,
as a transaction's is, and its arguments are JSON values. Jobs run on a
thread of each node's own; ``run_pending`` runs what is due on this node now.
"""

from __future__ import annotations

import builtins
import datetime as dt
import functools
import importlib
import inspect
import logging
import math
import random
import re
import threading
import time
import types
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from . import protocols
from .coordination import _now, _state
from .data import Dict, Getter, Transaction

if TYPE_CHECKING:
    from .cluster import Cluster

log = logging.getLogger("clusterio")

JOBS = "clusterio.jobs"
DEAD_AFTER = 3.0  # seconds a node has not answered the leader before its jobs go to another
POLL = 0.1  # seconds between two looks at the jobs, on each node
IDLE = 0.5  # the same, when the cluster has no jobs

__all__ = [
    "CancelJob",
    "ConflictingIdError",
    "IntervalError",
    "Job",
    "JobLookupError",
    "ScheduleError",
    "ScheduleValueError",
    "Scheduler",
    "add_job",
    "cancel_job",
    "clear",
    "every",
    "get_job",
    "get_jobs",
    "idle_seconds",
    "next_run",
    "remove_job",
    "repeat",
    "run_all",
    "run_pending",
]


class ScheduleError(Exception):
    """A job that cannot be scheduled as asked."""


class ScheduleValueError(ScheduleError):
    """A value a job's schedule does not take."""


class IntervalError(ScheduleValueError):
    """An interval a unit does not take, as ``every(2).second``."""


class ConflictingIdError(KeyError):
    """A job of this id exists, with another definition, and ``replace_existing`` is False."""


class JobLookupError(KeyError):
    """No job has this id."""


class CancelJob:
    """Return it from a job, as the class or an instance, to cancel the job."""


# The jobs, in the dict JOBS: id -> {"func": "module:qualname", "args", "kwargs", "name", "trigger", "tags",
# "misfire_grace_time", "coalesce", "max_instances", "next": when it is due, or None, "node": who runs it, or None,
# "runs", "last"}. What a job is, as registered, is its definition; the rest the cluster keeps.

DEFINITION = ("func", "args", "kwargs", "name", "trigger", "tags", "misfire_grace_time", "coalesce", "max_instances")


def _register(job_id: str, job: builtins.dict[str, Any], replace: bool) -> bool:
    """Add the job, or change it if ``replace``; True if it changed anything."""
    jobs = _state(JOBS)
    old = jobs.get(job_id)
    if old is not None and all(old[k] == job[k] for k in DEFINITION):
        return False
    if old is not None and not replace:
        raise ConflictingIdError(job_id)
    kept = {"node": None, "runs": 0, "last": None}
    if old is not None:
        kept = {"node": old["node"], "runs": old["runs"], "last": old["last"]}
        if old["trigger"] == job["trigger"]:
            kept["next"] = old["next"]
    jobs[job_id] = {**job, **kept}
    return True


def _unregister(ids: builtins.list[str]) -> int:
    jobs = _state(JOBS)
    gone = [i for i in ids if i in jobs]
    for i in gone:
        del jobs[i]
    return len(gone)


def _assign(nodes: builtins.dict[str, str]) -> None:
    """Give each job its node, the leader's choice."""
    jobs = _state(JOBS)
    for job_id, node in nodes.items():
        job = jobs.get(job_id)
        if job is not None:
            jobs[job_id] = {**job, "node": node}


def _claim(job_id: str, node: str, due: float, following: float | None) -> bool:
    """Take the run of the job due at ``due``, if it is still ``node``'s and still due then; the next is at
    ``following``, or never. Every node applies claims in log order, so at most one takes each run."""
    jobs = _state(JOBS)
    job = jobs.get(job_id)
    if job is None:
        return False
    if not protocols.may_claim(job["node"], job["next"], node, due, following is None, following or 0):  # ty: ignore[invalid-argument-type]
        return False
    if following is None:
        del jobs[job_id]
    else:
        jobs[job_id] = {**job, "next": following, "runs": job["runs"] + 1, "last": _now()}
    return True


def _due(times: builtins.dict[str, float]) -> None:
    """Make the jobs due at the times given: ``run_all``."""
    jobs = _state(JOBS)
    for job_id, at in times.items():
        job = jobs.get(job_id)
        if job is not None:
            jobs[job_id] = {**job, "next": at}


# When a job is next due. Every computation here is the node's, outside the log: a local time zone and a random
# interval differ from node to node, so the node computes the time and the log records it.

UNITS = {"seconds": 1, "minutes": 60, "hours": 3600, "days": 86400, "weeks": 604800}
WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")


def following(trigger: builtins.dict[str, Any], after: float, rng: random.Random) -> float | None:
    """When the job is due next, after a run due at ``after``; None if never."""
    kind = trigger["kind"]
    if kind == "date":
        return None
    if kind == "interval":
        seconds = (
            trigger["seconds"] if trigger["latest"] is None else rng.uniform(trigger["seconds"], trigger["latest"])
        )
        at = after + seconds + (rng.uniform(0, trigger["jitter"]) if trigger["jitter"] else 0)
    else:  # "calendar": a time of day, hour or minute, every so many units
        unit, n = trigger["unit"], trigger["interval"]
        at = _aligned(trigger, after + (n - 1) * UNITS[unit] + 1)
    end = trigger.get("end")
    return None if end is not None and at > end else at


def first(trigger: builtins.dict[str, Any], now: float, rng: random.Random) -> float | None:
    """When the job is first due, registered at ``now``."""
    kind = trigger["kind"]
    if kind == "date":
        at = trigger["at"]
    elif kind == "interval":
        start = trigger.get("start")
        at = start if start is not None and start > now else following(trigger, now, rng)
        if at is None:
            return None
    else:
        at = _aligned(trigger, now)
    end = trigger.get("end")
    return None if end is not None and at > end else at


def _zone(trigger: builtins.dict[str, Any]) -> dt.tzinfo | None:
    return ZoneInfo(trigger["tz"]) if trigger.get("tz") else None


def _aligned(trigger: builtins.dict[str, Any], t: float) -> float:
    """The first time at or after ``t`` that is at the trigger's time of day, of the hour or of the minute."""
    zone = _zone(trigger)
    local = dt.datetime.fromtimestamp(t, zone)
    hour, minute, second = trigger["at"]
    unit = trigger["unit"]
    if unit == "minutes":
        candidate, step = local.replace(second=second, microsecond=0), dt.timedelta(minutes=1)
    elif unit == "hours":
        candidate, step = local.replace(minute=minute, second=second, microsecond=0), dt.timedelta(hours=1)
    else:  # days, or weeks on a weekday
        candidate, step = local.replace(hour=hour, minute=minute, second=second, microsecond=0), dt.timedelta(days=1)
    weekday = trigger.get("weekday")
    while candidate.timestamp() < t or (weekday is not None and candidate.weekday() != weekday):
        candidate = _step(candidate, step, zone)
    return candidate.timestamp()


def _step(when: dt.datetime, step: dt.timedelta, zone: dt.tzinfo | None) -> dt.datetime:
    """``when`` a step later on the clock: the same time of day a day later, across a change of daylight time."""
    later = when.replace(tzinfo=None) + step
    return later.replace(tzinfo=zone) if zone is not None else later


# A job, as the schedule library builds it: every(10).minutes.do(fn), every().day.at("10:30").do(fn).


class Job:
    """A job, as ``every`` starts it and ``do`` registers it; the state it shows is this node's copy."""

    def __init__(self, interval: float, scheduler: Scheduler | None = None):
        self.interval = interval
        self.latest: float | None = None
        self.unit: str | None = None
        self.at_time: dt.time | None = None
        self.at_time_zone: dt.tzinfo | None = None
        self.start_day: str | None = None
        self.cancel_after: dt.datetime | None = None
        self.tags: builtins.set[str] = builtins.set()
        self.job_func: functools.partial[Any] | None = None
        self.id: str | None = None
        self.name: str | None = None
        self.misfire_grace_time: float | None = None
        self.coalesce = True
        self.max_instances = 1
        self.scheduler = scheduler
        self._trigger: builtins.dict[str, Any] | None = None

    # Units.

    def _unit(self, unit: str, singular: bool = False) -> Job:
        if singular and self.interval != 1:
            raise IntervalError(f"Use {unit} instead of {unit[:-1]}")
        self.unit = unit
        return self

    @property
    def second(self) -> Job:
        return self._unit("seconds", True)

    @property
    def seconds(self) -> Job:
        return self._unit("seconds")

    @property
    def minute(self) -> Job:
        return self._unit("minutes", True)

    @property
    def minutes(self) -> Job:
        return self._unit("minutes")

    @property
    def hour(self) -> Job:
        return self._unit("hours", True)

    @property
    def hours(self) -> Job:
        return self._unit("hours")

    @property
    def day(self) -> Job:
        return self._unit("days", True)

    @property
    def days(self) -> Job:
        return self._unit("days")

    @property
    def week(self) -> Job:
        return self._unit("weeks", True)

    @property
    def weeks(self) -> Job:
        return self._unit("weeks")

    def _weekday(self, day: str) -> Job:
        if self.interval != 1:
            raise IntervalError(
                f"Scheduling .{day}() jobs is only allowed for weekly jobs."
                f" Using .{day}() on a job scheduled to run every 2 or more weeks is not supported."
            )
        self.start_day = day
        return self._unit("weeks")

    monday = property(lambda self: self._weekday("monday"))
    tuesday = property(lambda self: self._weekday("tuesday"))
    wednesday = property(lambda self: self._weekday("wednesday"))
    thursday = property(lambda self: self._weekday("thursday"))
    friday = property(lambda self: self._weekday("friday"))
    saturday = property(lambda self: self._weekday("saturday"))
    sunday = property(lambda self: self._weekday("sunday"))

    # What else a schedule says.

    def tag(self, *tags: str) -> Job:
        if not all(isinstance(t, str) for t in tags):
            raise TypeError("Tags must be strings")
        self.tags.update(tags)
        return self

    def at(self, time_str: str, tz: str | None = None) -> Job:
        """Run at a time of the day (``HH:MM:SS``, ``HH:MM``), of the hour (``MM:SS``, ``:MM``) or of the minute
        (``:SS``), in the time zone ``tz``, by its name, or the node's."""
        if self.unit not in ("days", "hours", "minutes") and not self.start_day:
            raise ScheduleValueError("Invalid unit (valid units are `days`, `hours`, and `minutes`)")
        if not isinstance(time_str, str):
            raise TypeError("at() should be passed a string")
        formats = {
            "days": r"^[0-2]\d:[0-5]\d(:[0-5]\d)?$",
            "hours": r"^([0-5]\d)?:[0-5]\d$",
            "minutes": r"^:[0-5]\d$",
        }
        if not re.match(formats["days" if self.start_day else self.unit or ""], time_str):
            raise ScheduleValueError(f"Invalid time format for a{'n hourly' if self.unit == 'hours' else ''} job")
        parts = time_str.split(":")
        if self.unit == "minutes":
            hour, minute, second = 0, 0, int(parts[1])
        elif self.unit == "hours":
            hour, minute, second = (0, int(parts[1]), 0) if not parts[0] else (0, int(parts[0]), int(parts[1]))
        else:
            hour, minute = int(parts[0]), int(parts[1])
            second = int(parts[2]) if len(parts) == 3 else 0
            if hour > 23:
                raise ScheduleValueError(f"Invalid number of hours ({hour} is not between 0 and 23)")
        if tz is not None:
            try:
                self.at_time_zone = ZoneInfo(tz)
            except (ZoneInfoNotFoundError, ValueError) as e:
                raise ScheduleValueError(f"Unknown time zone {tz!r}") from e
        self.at_time = dt.time(hour, minute, second)
        return self

    def to(self, latest: float) -> Job:
        """Run every ``interval`` to ``latest`` units, a random interval each time."""
        self.latest = latest
        return self

    def until(self, until_time: dt.datetime | dt.timedelta | dt.time | str) -> Job:
        """Run no more after ``until_time``."""
        now = dt.datetime.now()
        if isinstance(until_time, dt.datetime):
            end = until_time
        elif isinstance(until_time, dt.timedelta):
            end = now + until_time
        elif isinstance(until_time, dt.time):
            end = dt.datetime.combine(now.date(), until_time)
        elif isinstance(until_time, str):
            end = _parse_until(until_time, now)
        else:
            raise TypeError("until() takes a string, datetime.datetime, datetime.timedelta, datetime.time parameter")
        if end < now:
            raise ScheduleValueError("Cannot schedule a job to run until a time in the past")
        self.cancel_after = end
        return self

    def do(self, job_func: Callable[..., Any], *args: Any, **kwargs: Any) -> Job:
        """Register the job, to call ``job_func(*args, **kwargs)`` when it is due; this job."""
        self.job_func = functools.partial(job_func, *args, **kwargs)
        functools.update_wrapper(self.job_func, job_func)
        self._trigger = self._schedule()
        scheduler = self.scheduler or Scheduler(_default)
        scheduler._add(self, job_func, builtins.list(args), kwargs, replace=True)
        return self

    def _schedule(self) -> builtins.dict[str, Any]:
        """The trigger this job's schedule makes, as the log keeps it."""
        if self.unit is None:
            raise ScheduleError("A job needs a unit: every(10).seconds, every().day, ...")
        if self.latest is not None:
            if self.latest <= self.interval:
                raise ScheduleError("`latest` is greater than `interval`")
            if self.at_time is not None or self.start_day:
                raise ScheduleError("A random interval, to(), runs at no fixed time: drop at() or the weekday")
        end = self.cancel_after.timestamp() if self.cancel_after is not None else None
        tz = getattr(self.at_time_zone, "key", None)
        if self.at_time is None and not self.start_day:
            unit = UNITS[self.unit]
            latest = self.latest * unit if self.latest is not None else None
            return {
                "kind": "interval",
                "seconds": self.interval * unit,
                "latest": latest,
                "jitter": None,
                "start": None,
                "end": end,
            }
        at = self.at_time or dt.datetime.now(self.at_time_zone).time()  # on a weekday: this time of day
        return {
            "kind": "calendar",
            "unit": "days" if self.start_day else self.unit,
            "interval": self.interval,
            "at": [at.hour, at.minute, at.second],
            "weekday": WEEKDAYS.index(self.start_day) if self.start_day else None,
            "tz": tz,
            "end": end,
        }

    # What the cluster knows of it.

    def _state(self) -> builtins.dict[str, Any] | None:
        if self.scheduler is None or self.id is None:
            return None
        state: builtins.dict[str, Any] | None = Dict(self.scheduler._cluster, JOBS).get(self.id)
        return state

    @property
    def next_run(self) -> dt.datetime | None:
        """When it is next due, in the node's local time; None if never, or not registered."""
        state = self._state()
        return dt.datetime.fromtimestamp(state["next"]) if state and state["next"] is not None else None

    @property
    def next_run_time(self) -> dt.datetime | None:
        """When it is next due, in the node's time zone: APScheduler's name."""
        state = self._state()
        return dt.datetime.fromtimestamp(state["next"]).astimezone() if state and state["next"] is not None else None

    @property
    def last_run(self) -> dt.datetime | None:
        state = self._state()
        return dt.datetime.fromtimestamp(state["last"]) if state and state["last"] is not None else None

    @property
    def node(self) -> str | None:
        """The node the leader gave it to."""
        state = self._state()
        return state["node"] if state else None

    @property
    def period(self) -> dt.timedelta:
        return dt.timedelta(seconds=self.interval * UNITS[self.unit or "seconds"])

    @property
    def func(self) -> Callable[..., Any] | None:
        return self.job_func.func if self.job_func is not None else None

    @property
    def args(self) -> tuple[Any, ...]:
        return self.job_func.args if self.job_func is not None else ()

    @property
    def kwargs(self) -> builtins.dict[str, Any]:
        return builtins.dict(self.job_func.keywords) if self.job_func is not None else {}

    @property
    def should_run(self) -> bool:
        """Whether it is due, as this node sees it."""
        state = self._state()
        return bool(state and state["next"] is not None and state["next"] <= time.time())

    def remove(self) -> None:
        """Remove the job: APScheduler's ``Job.remove``."""
        if self.scheduler is not None:
            self.scheduler.cancel_job(self)

    def __lt__(self, other: Job) -> bool:
        mine, theirs = self.next_run, other.next_run
        return mine is not None and (theirs is None or mine < theirs)

    def __repr__(self) -> str:
        func = getattr(self.func, "__name__", repr(self.func))
        call = f"{func}({', '.join([*map(repr, self.args), *(f'{k}={v!r}' for k, v in self.kwargs.items())])})"
        if self.at_time is not None:
            when = (
                f"Every {self.interval} {(self.unit or '')[:-1] if self.interval == 1 else self.unit} at {self.at_time}"
            )
        else:
            when = f"Every {self.interval}{f' to {self.latest}' if self.latest else ''} {self.unit}"
        return f"{when} do {call} (last run: {self.last_run or '[never]'}, next run: {self.next_run or '[never]'})"


def _parse_until(text: str, now: dt.datetime) -> dt.datetime:
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return dt.datetime.strptime(text, fmt)
        except ValueError:
            pass
    for fmt in ("%H:%M:%S", "%H:%M"):
        try:
            return dt.datetime.combine(now.date(), dt.datetime.strptime(text, fmt).time())
        except ValueError:
            pass
    raise ScheduleValueError(f"Invalid string format for until(): {text!r}")


def _function_name(fn: Callable[..., Any]) -> str:
    if not isinstance(fn, types.FunctionType) or "<" in fn.__qualname__:
        raise TypeError("a job is a function defined at a module's top level, so every node can find it")
    if inspect.iscoroutinefunction(fn) or inspect.isgeneratorfunction(fn) or inspect.isasyncgenfunction(fn):
        raise TypeError("a job is a plain function")
    return f"{fn.__module__}:{fn.__qualname__}"


def _resolve(name: str) -> Callable[..., Any]:
    module, _, qualname = name.partition(":")
    found: Any = importlib.import_module(module)
    for part in qualname.split("."):
        found = getattr(found, part)
    return found  # type: ignore[no-any-return]


def _default() -> Cluster:
    from .cluster import default

    return default()


class Scheduler:
    """The jobs of a cluster, as the schedule library's ``Scheduler``, with APScheduler's ``add_job``."""

    def __init__(self, cluster: Getter):
        self._cluster = cluster
        self._add_job = Transaction(_register, cluster)
        self._remove = Transaction(_unregister, cluster)
        self._give = Transaction(_assign, cluster)
        self._take = Transaction(_claim, cluster)
        self._make_due = Transaction(_due, cluster)

    # The schedule library's.

    def every(self, interval: float = 1) -> Job:
        """A job to run every ``interval`` units: name the unit, then ``do``."""
        if isinstance(interval, bool) or not isinstance(interval, (int, float)) or not 0 < interval < math.inf:
            raise ScheduleValueError(f"every() takes a positive number, not {interval!r}")
        return Job(interval, self)

    def run_pending(self) -> None:
        """Run, here and now, the jobs given to this node that are due. Its own thread runs them otherwise."""
        _runner(self._cluster()).run_due(wait=True)

    def run_all(self, delay_seconds: float = 0) -> None:
        """Make every job due now, ``delay_seconds`` apart; each runs on its node."""
        now = time.time()
        jobs = sorted(Dict(self._cluster, JOBS).keys())
        self._make_due({j: now + k * delay_seconds for k, j in enumerate(jobs)})

    def get_jobs(self, tag: str | None = None) -> builtins.list[Job]:
        return [
            j for j in (self._job(i, s) for i, s in Dict(self._cluster, JOBS).items()) if tag is None or tag in j.tags
        ]

    def clear(self, tag: str | None = None) -> None:
        """Remove every job, or every job of ``tag``."""
        self._remove([j.id for j in self.get_jobs(tag) if j.id is not None])

    def cancel_job(self, job: Job) -> None:
        if job.id is not None:
            self._remove([job.id])

    def get_next_run(self, tag: str | None = None) -> dt.datetime | None:
        times = [j.next_run for j in self.get_jobs(tag)]
        known = [t for t in times if t is not None]
        return min(known) if known else None

    next_run = property(get_next_run)

    @property
    def idle_seconds(self) -> float | None:
        """Seconds until the next job is due; negative if one is late; None with no jobs."""
        when = self.get_next_run()
        return None if when is None else (when - dt.datetime.now()).total_seconds()

    @property
    def jobs(self) -> builtins.list[Job]:
        return self.get_jobs()

    # APScheduler's.

    def add_job(
        self,
        func: Callable[..., Any],
        trigger: str = "date",
        args: Iterable[Any] | None = None,
        kwargs: builtins.dict[str, Any] | None = None,
        id: str | None = None,
        name: str | None = None,
        misfire_grace_time: float | None = None,
        coalesce: bool = True,
        max_instances: int = 1,
        next_run_time: dt.datetime | None = None,
        replace_existing: bool = False,
        **trigger_args: Any,
    ) -> Job:
        """Add a job, as APScheduler's ``add_job``: ``trigger`` is ``"interval"`` (``weeks``, ``days``, ``hours``,
        ``minutes``, ``seconds``, ``start_date``, ``end_date``, ``jitter``) or ``"date"`` (``run_date``).

        Registered again with the same definition, it changes nothing; with another, it is refused unless
        ``replace_existing``. ``misfire_grace_time``: a run later than this many seconds is skipped (None: never);
        ``coalesce``: runs missed run once; ``max_instances``: runs at once on its node.
        """
        job = Job(1, self)
        job.job_func = functools.partial(func, *(args or ()), **(kwargs or {}))
        job.id, job.name = id, name
        job.misfire_grace_time, job.coalesce, job.max_instances = misfire_grace_time, coalesce, max_instances
        job._trigger = _trigger(trigger, trigger_args)
        if next_run_time is not None:
            job._trigger = {**job._trigger, "first": next_run_time.timestamp()}
        self._add(job, func, builtins.list(args or ()), builtins.dict(kwargs or {}), replace=replace_existing)
        return job

    def get_job(self, job_id: str) -> Job | None:
        state = Dict(self._cluster, JOBS).get(job_id)
        return None if state is None else self._job(job_id, state)

    def remove_job(self, job_id: str) -> None:
        if not self._remove([job_id]):
            raise JobLookupError(job_id)

    # Underneath.

    def _add(self, job: Job, func: Callable[..., Any], args: builtins.list[Any], kwargs: Any, replace: bool) -> None:
        name = _function_name(func)
        if job.max_instances < 1:
            raise ValueError("max_instances must be at least 1")
        if job.id is None:
            job.id = _runner(self._cluster()).default_id(name)
        assert job._trigger is not None
        trigger = job._trigger
        start = trigger.get("first")
        definition = {
            "func": name,
            "args": args,
            "kwargs": kwargs,
            "name": job.name or name.split(":", 1)[1],
            "trigger": trigger,
            "tags": sorted(job.tags),
            "misfire_grace_time": job.misfire_grace_time,
            "coalesce": job.coalesce,
            "max_instances": job.max_instances,
        }
        due = start if start is not None else first(trigger, time.time(), random.Random())
        if due is None:
            raise ScheduleValueError("The job would never run")
        self._add_job(job.id, {**definition, "next": due}, replace)

    def _job(self, job_id: str, state: builtins.dict[str, Any]) -> Job:
        """A Job for the job the cluster keeps."""
        job = Job(1, self)
        job.id, job.name, job.tags = job_id, state["name"], builtins.set(state["tags"])
        job.misfire_grace_time, job.coalesce, job.max_instances = (
            state["misfire_grace_time"],
            state["coalesce"],
            state["max_instances"],
        )
        trigger = job._trigger = state["trigger"]
        if trigger["kind"] == "interval":
            job.interval, job.unit = trigger["seconds"], "seconds"
            job.latest = trigger["latest"]
        elif trigger["kind"] == "calendar":
            job.interval, job.unit = trigger["interval"], trigger["unit"]
            job.at_time = dt.time(*trigger["at"])
            job.start_day = WEEKDAYS[trigger["weekday"]] if trigger["weekday"] is not None else None
        try:
            fn = _resolve(state["func"])
        except Exception:  # the code is not on this node: the job is still shown
            fn = None
        if fn is not None:
            job.job_func = functools.partial(fn, *state["args"], **state["kwargs"])
        return job


def _trigger(trigger: str, args: builtins.dict[str, Any]) -> builtins.dict[str, Any]:
    """APScheduler's trigger and its arguments, as the log keeps them."""

    def when(value: Any) -> float | None:
        if value is None:
            return None
        if isinstance(value, str):
            value = dt.datetime.fromisoformat(value)
        if isinstance(value, dt.date) and not isinstance(value, dt.datetime):
            value = dt.datetime.combine(value, dt.time())
        if not isinstance(value, dt.datetime):
            raise TypeError(f"a date is a datetime, date or ISO 8601 string, not {value!r}")
        return value.timestamp()

    if trigger == "date":
        unknown = builtins.set(args) - {"run_date", "timezone"}
        if unknown:
            raise TypeError(f"the date trigger takes run_date, not {', '.join(sorted(unknown))}")
        run_date = when(args.get("run_date"))
        return {"kind": "date", "at": run_date if run_date is not None else time.time()}
    if trigger == "interval":
        unknown = builtins.set(args) - {*UNITS, "start_date", "end_date", "jitter", "timezone"}
        if unknown:
            raise TypeError(f"the interval trigger does not take {', '.join(sorted(unknown))}")
        seconds = sum(args.get(unit, 0) * size for unit, size in UNITS.items())
        if seconds <= 0:
            raise ValueError("an interval is positive: give weeks, days, hours, minutes or seconds")
        return {
            "kind": "interval",
            "seconds": seconds,
            "latest": None,
            "jitter": args.get("jitter"),
            "start": when(args.get("start_date")),
            "end": when(args.get("end_date")),
        }
    raise ValueError(f"the trigger is 'interval' or 'date', not {trigger!r}: for a time of day, use every().day.at()")


class _Runner:
    """A node's thread for jobs: as leader, it gives jobs to nodes; on every node, it runs those given to it."""

    def __init__(self, cluster: Cluster):
        self.cluster = cluster
        self.scheduler = Scheduler(cluster._self)
        self.running: builtins.dict[str, int] = {}  # runs of each job under way on this node
        self.lock = threading.Lock()
        self.ids: builtins.dict[str, int] = {}  # jobs of each function registered without an id, on this node
        self.thread = threading.Thread(target=self.loop, name=f"clusterio-jobs-{cluster.node}", daemon=True)
        self.thread.start()

    def default_id(self, name: str) -> str:
        """A job's id, from its function: the same on every node, which registers the same jobs in order."""
        with self.lock:
            n = self.ids[name] = self.ids.get(name, 0) + 1
        return name if n == 1 else f"{name}#{n}"

    def loop(self) -> None:
        while not self.cluster._closed:
            pause = POLL
            try:
                if not Dict(self.cluster._self, JOBS):
                    pause = IDLE
                else:
                    if self.cluster.raft.role == "leader":
                        self.allocate()
                    self.run_due(wait=False)
            except Exception:
                if self.cluster._closed:
                    return
                log.debug("jobs on node %s: will try again", self.cluster.node, exc_info=True)
            time.sleep(pause)

    def allocate(self) -> None:
        """Give each job whose node is not answering to the answering node with the fewest jobs."""
        status = self.cluster.status()
        if status["role"] != "leader":
            return
        members = builtins.set(status["members"])
        alive = {self.cluster.node} | {p for p, s in status["heard"].items() if s < DEAD_AFTER and p in members}
        jobs = builtins.dict(Dict(self.cluster._self, JOBS).items())
        load = {n: 0 for n in alive}
        for job in jobs.values():
            if job["node"] in load:
                load[job["node"]] += 1
        moves = {}
        for job_id, job in sorted(jobs.items()):
            if job["node"] not in alive:
                node = min(sorted(load), key=lambda n: load[n])
                moves[job_id] = node
                load[node] += 1
        if moves:
            self.scheduler._give(moves)

    def run_due(self, wait: bool) -> None:
        """Claim each due run of this node's jobs, and make it; on threads, or here if ``wait``."""
        now = time.time()
        for job_id, job in builtins.list(Dict(self.cluster._self, JOBS).items()):
            if job["node"] != self.cluster.node or job["next"] is None or job["next"] > now:
                continue
            due = job["next"]
            late = now - due
            rng = random.Random(f"{job_id}:{job['runs']}")
            skip = job["misfire_grace_time"] is not None and late > job["misfire_grace_time"]
            after = due
            if job["coalesce"] or skip:
                while (n := following(job["trigger"], after, rng)) is not None and n <= now:
                    after = n
            nxt = following(job["trigger"], after, rng)
            if not self.scheduler._take(job_id, self.cluster.node, due, nxt):
                continue  # given to another node, or claimed already
            if skip:
                log.warning("job %s skipped a run %.3fs late, past its misfire_grace_time", job_id, late)
                continue
            with self.lock:
                if self.running.get(job_id, 0) >= job["max_instances"]:
                    log.warning("job %s skipped a run: %d of it run already", job_id, job["max_instances"])
                    continue
                self.running[job_id] = self.running.get(job_id, 0) + 1
            if wait:
                self.run(job_id, job)
            else:
                threading.Thread(
                    target=self.run, args=(job_id, job), name=f"clusterio-{self.cluster.node}-job-{job_id}", daemon=True
                ).start()

    def run(self, job_id: str, job: builtins.dict[str, Any]) -> None:
        try:
            result = _resolve(job["func"])(*job["args"], **job["kwargs"])
            if result is CancelJob or isinstance(result, CancelJob):
                self.scheduler._remove([job_id])
        except Exception:
            log.exception("job %s raised", job_id)
        finally:
            with self.lock:
                self.running[job_id] -= 1


def _runner(cluster: Cluster) -> _Runner:
    """The node's thread for jobs: every node runs one, from its start."""
    with _RUNNERS_LOCK:
        runner = cluster.__dict__.get("_jobs")
        if runner is None:
            runner = cluster.__dict__["_jobs"] = _Runner(cluster)
        return runner


_RUNNERS_LOCK = threading.Lock()


# On the default cluster, as the schedule library's module functions.

_scheduler = Scheduler(_default)


def every(interval: float = 1) -> Job:
    """A job to run every ``interval`` units, on the default cluster."""
    return _scheduler.every(interval)


def run_pending() -> None:
    _scheduler.run_pending()


def run_all(delay_seconds: float = 0) -> None:
    _scheduler.run_all(delay_seconds)


def get_jobs(tag: str | None = None) -> builtins.list[Job]:
    return _scheduler.get_jobs(tag)


def clear(tag: str | None = None) -> None:
    _scheduler.clear(tag)


def cancel_job(job: Job) -> None:
    _scheduler.cancel_job(job)


def next_run(tag: str | None = None) -> dt.datetime | None:
    return _scheduler.get_next_run(tag)


def idle_seconds() -> float | None:
    return _scheduler.idle_seconds


def add_job(func: Callable[..., Any], trigger: str = "date", **options: Any) -> Job:
    """Add a job to the default cluster, as APScheduler's ``add_job``. See ``Scheduler.add_job``."""
    return _scheduler.add_job(func, trigger, **options)


def get_job(job_id: str) -> Job | None:
    return _scheduler.get_job(job_id)


def remove_job(job_id: str) -> None:
    _scheduler.remove_job(job_id)


def repeat(job: Job, *args: Any, **kwargs: Any) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Register the decorated function as ``job``: ``@repeat(every(10).minutes)``."""

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        job.do(fn, *args, **kwargs)
        return fn

    return decorator
