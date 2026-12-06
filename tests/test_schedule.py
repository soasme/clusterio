"""Jobs on a schedule: when each is due, and that a cluster runs each run once, on the node the leader picks."""

from __future__ import annotations

import datetime as dt
import random
import threading
import time
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from test_cluster import Nodes, eventually

from clusterio import Cluster, schedule
from clusterio.schedule import Scheduler, first, following

# What the jobs did, on any node of this process: (node, label, time).
RUNS: list[tuple[str, str, float]] = []
RUNS_LOCK = threading.Lock()


def record(label: str) -> None:
    node = threading.current_thread().name.split("-")[1]  # clusterio-<node>-job-<id>, or the caller's
    with RUNS_LOCK:
        RUNS.append((node, label, time.time()))


def record_then_cancel(label: str) -> type[schedule.CancelJob]:
    record(label)
    return schedule.CancelJob


def runs(label: str) -> list[tuple[str, float]]:
    with RUNS_LOCK:
        return [(n, t) for n, lab, t in RUNS if lab == label]


@pytest.fixture
def one(tmp_path: Path) -> Cluster:
    node = Cluster(node="a", peers={"a": ""}, data=tmp_path / "a")
    yield node
    node.close()


AMSTERDAM = ZoneInfo("Europe/Amsterdam")


def at(*args: int) -> float:
    return dt.datetime(*args, tzinfo=AMSTERDAM).timestamp()


def trigger(job: schedule.Job) -> dict:
    return job._schedule()


def job(interval: float = 1) -> schedule.Job:
    return schedule.Job(interval, Scheduler(lambda: None))  # type: ignore[arg-type,return-value]


# When a job is due: what each node computes, outside the log.


def test_an_interval_is_counted_from_the_run_it_follows() -> None:
    rng = random.Random(0)
    every_ten = trigger(job(10).seconds)
    assert first(every_ten, 100.0, rng) == 110.0 and following(every_ten, 110.0, rng) == 120.0
    assert following(trigger(job(2).minutes), 0.0, rng) == 120.0
    assert following(trigger(job(3).weeks), 0.0, rng) == 3 * 7 * 86400


def test_a_random_interval_falls_between_its_bounds() -> None:
    t = trigger(job(5).to(10).seconds)
    gaps = [following(t, 0.0, random.Random(k)) for k in range(200)]
    assert all(5 <= g <= 10 for g in gaps) and len(set(gaps)) > 100  # type: ignore[operator]


def test_a_job_due_past_its_end_is_due_never() -> None:
    t = trigger(job(10).seconds.until(dt.timedelta(hours=1)))
    end = t["end"]
    assert following(t, end - 20, random.Random()) == end - 10
    assert following(t, end - 5, random.Random()) is None


def test_a_time_of_day_is_today_if_still_to_come_and_tomorrow_otherwise() -> None:
    t = trigger(job().day.at("10:30", "Europe/Amsterdam"))
    rng = random.Random()
    assert first(t, at(2026, 3, 10, 9, 0), rng) == at(2026, 3, 10, 10, 30)
    assert first(t, at(2026, 3, 10, 11, 0), rng) == at(2026, 3, 11, 10, 30)
    assert following(t, at(2026, 3, 10, 10, 30), rng) == at(2026, 3, 11, 10, 30)
    two_days = trigger(job(2).days.at("10:30:15", "Europe/Amsterdam"))
    assert following(two_days, at(2026, 3, 10, 10, 30, 15), rng) == at(2026, 3, 12, 10, 30, 15)


def test_a_time_of_day_stays_across_a_change_of_daylight_time() -> None:
    t = trigger(job().day.at("10:30", "Europe/Amsterdam"))
    # Clocks went forward an hour on 29 March 2026: 23 hours between the two runs, at 10:30 each day.
    after = following(t, at(2026, 3, 28, 10, 30), random.Random())
    assert after == at(2026, 3, 29, 10, 30) and after - at(2026, 3, 28, 10, 30) == 23 * 3600


def test_a_weekday_and_the_minute_of_an_hour_and_the_second_of_a_minute() -> None:
    rng = random.Random()
    monday = trigger(job().monday.at("09:00", "Europe/Amsterdam"))
    assert first(monday, at(2026, 3, 11, 12, 0), rng) == at(2026, 3, 16, 9, 0)  # a Wednesday: next Monday
    assert following(monday, at(2026, 3, 16, 9, 0), rng) == at(2026, 3, 23, 9, 0)
    half_past = trigger(job().hour.at(":30", "Europe/Amsterdam"))
    assert first(half_past, at(2026, 3, 11, 12, 40), rng) == at(2026, 3, 11, 13, 30)
    assert following(trigger(job(3).hours.at("15:00", "Europe/Amsterdam")), at(2026, 3, 11, 12, 15), rng) == at(
        2026, 3, 11, 15, 15
    )
    seventeen = trigger(job().minute.at(":17", "Europe/Amsterdam"))
    assert first(seventeen, at(2026, 3, 11, 12, 0, 20), rng) == at(2026, 3, 11, 12, 1, 17)


def test_a_schedule_is_refused_as_the_schedule_library_refuses_it() -> None:
    with pytest.raises(schedule.IntervalError):
        job(2).second  # noqa: B018
    with pytest.raises(schedule.IntervalError):
        job(2).monday  # noqa: B018
    with pytest.raises(schedule.ScheduleValueError):
        job().seconds.at("10:30")
    for unit, bad in [("day", "25:00"), ("day", "10:61"), ("hour", "10:30:00"), ("minute", "17"), ("minute", "1:17")]:
        with pytest.raises(schedule.ScheduleValueError):
            getattr(job(), unit).at(bad)
    with pytest.raises(schedule.ScheduleValueError):
        job().day.at("10:30", "Nowhere/Atlantis")
    with pytest.raises(schedule.ScheduleValueError):
        job().seconds.until(dt.datetime.now() - dt.timedelta(seconds=1))
    with pytest.raises(schedule.ScheduleError):
        trigger(job(10).to(5).seconds)
    with pytest.raises(schedule.ScheduleError):
        trigger(job(5))  # no unit
    with pytest.raises(schedule.ScheduleValueError):
        schedule.every(0)


# On a cluster.


def test_a_job_runs_every_interval_and_a_job_that_returns_cancel_job_runs_once(one: Cluster) -> None:
    jobs = one.scheduler
    start = time.time()
    every = jobs.every(0.2).seconds.do(record, "every")
    once = jobs.every(0.2).seconds.do(record_then_cancel, "once")
    eventually(lambda: len(runs("every")) >= 3)
    assert [n for n, _ in runs("every")] == ["a"] * len(runs("every"))
    times = [t for _, t in runs("every")]
    # The k-th run is due k intervals after the job was made, and runs no sooner: never more runs than intervals.
    assert len(times) <= (times[-1] - start) / 0.2 + 0.01
    assert len(runs("once")) == 1 and jobs.get_job(once.id) is None  # type: ignore[arg-type]
    assert [j.id for j in jobs.get_jobs()] == [every.id]
    assert every.node == "a" and every.next_run is not None and every.last_run is not None


def test_jobs_are_found_by_tag_and_cleared(one: Cluster) -> None:
    jobs = one.scheduler
    jobs.every(1).hours.tag("reports", "hourly").do(record, "tagged")
    jobs.every().day.at("10:00").tag("reports").do(record, "daily")
    jobs.every(10).minutes.do(record, "untagged")
    assert len(jobs.get_jobs()) == 3 and len(jobs.get_jobs("reports")) == 2
    assert jobs.get_jobs("hourly")[0].tags == {"reports", "hourly"}
    assert jobs.next_run is not None and 0 < jobs.idle_seconds <= 600  # type: ignore[operator]
    jobs.clear("reports")
    assert [j.args for j in jobs.get_jobs()] == [("untagged",)]
    jobs.clear()
    assert jobs.get_jobs() == [] and jobs.next_run is None and jobs.idle_seconds is None


def test_a_job_registered_again_is_the_same_job_and_do_changes_it(one: Cluster) -> None:
    """Every node runs the same code, and registers the same jobs: once is enough."""
    a = Scheduler(one._self)
    a.every(10).minutes.do(record, "x")
    a.every(10).minutes.do(record, "y")  # the same function again: another job
    b = Scheduler(one._self)  # as another node, or this one restarted, registers them
    one.__dict__["_jobs"].ids.clear()
    b.every(10).minutes.do(record, "x")
    b.every(10).minutes.do(record, "y")
    assert sorted(j.id for j in a.get_jobs()) == ["test_schedule:record", "test_schedule:record#2"]
    before = a.get_job("test_schedule:record").next_run  # type: ignore[union-attr]
    one.__dict__["_jobs"].ids.clear()
    b.every(20).minutes.do(record, "x")  # the code changed: do() changes the job
    changed = a.get_job("test_schedule:record")
    assert changed is not None and changed.interval == 1200 and changed.next_run != before


def test_add_job_takes_apschedulers_arguments(one: Cluster) -> None:
    jobs = one.scheduler
    soon = dt.datetime.now() + dt.timedelta(seconds=0.3)
    once = jobs.add_job(record, "date", run_date=soon, args=["date"], id="once", name="the date job")
    assert jobs.get_job("once").name == "the date job"  # type: ignore[union-attr]
    eventually(lambda: len(runs("date")) == 1)
    assert jobs.get_job(once.id) is None  # type: ignore[arg-type]
    jobs.add_job(record, "interval", seconds=0.2, kwargs={"label": "interval"}, id="tick")
    eventually(lambda: len(runs("interval")) >= 2)
    jobs.add_job(record, "interval", seconds=0.2, kwargs={"label": "interval"}, id="tick")  # the same: nothing
    with pytest.raises(schedule.ConflictingIdError):
        jobs.add_job(record, "interval", seconds=5, kwargs={"label": "interval"}, id="tick")
    jobs.add_job(record, "interval", seconds=5, kwargs={"label": "interval"}, id="tick", replace_existing=True)
    assert jobs.get_job("tick").interval == 5  # type: ignore[union-attr]
    jobs.remove_job("tick")
    with pytest.raises(schedule.JobLookupError):
        jobs.remove_job("tick")
    with pytest.raises(ValueError, match="'interval' or 'date'"):
        jobs.add_job(record, "cron", hour=10)
    with pytest.raises(TypeError, match="does not take"):
        jobs.add_job(record, "interval", seconds=1, hourz=1)
    with pytest.raises(TypeError, match="top level"):
        jobs.add_job(lambda: None, "interval", seconds=1)


def test_a_late_run_past_its_grace_is_skipped_and_missed_runs_run_once(one: Cluster) -> None:
    jobs = one.scheduler
    # Due 13.5s ago, every 6s: the last run missed was due 1.5s ago, past its second of grace; the next is in 4.5s.
    past = dt.datetime.now() - dt.timedelta(seconds=13.5)
    jobs.add_job(record, "interval", seconds=6, args=["graced"], next_run_time=past, misfire_grace_time=1)
    # Due 285s ago, every 30s: the last run missed was due 15s ago, so the next is due in 15s, not while we look.
    long_ago = dt.datetime.now() - dt.timedelta(seconds=285)
    jobs.add_job(record, "interval", seconds=30, args=["coalesced"], next_run_time=long_ago, id="coalesced")
    eventually(lambda: len(runs("coalesced")) >= 1)
    time.sleep(0.5)
    assert len(runs("coalesced")) == 1  # ten missed runs, run once
    assert runs("graced") == []  # each missed run late past its second of grace: skipped
    eventually(lambda: len(runs("graced")) >= 1, timeout=8)  # then on time


def test_run_all_makes_every_job_due_now(one: Cluster) -> None:
    jobs = one.scheduler
    jobs.every(1).hours.do(record, "hourly")
    jobs.every().day.at("03:00").do(record, "nightly")
    jobs.run_all()
    eventually(lambda: len(runs("hourly")) == 1 and len(runs("nightly")) == 1)


def test_the_cluster_runs_each_run_once_on_one_node_and_moves_jobs_off_a_node_that_stops(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(schedule, "DEAD_AFTER", 1.0)
    nodes = Nodes(tmp_path)
    try:
        nodes.leader()
        for name, node in nodes.nodes.items():  # every node registers it, as each runs the same code
            node.__dict__["_jobs"].ids.clear()
            Scheduler(node._self).every(0.2).seconds.do(record, "cluster")
            assert len(node.scheduler.get_jobs()) == 1, name
        eventually(lambda: len(runs("cluster")) >= 5)
        [job] = nodes.nodes["a"].scheduler.get_jobs()
        runner = job.node
        assert runner is not None and {n for n, _ in runs("cluster")} == {runner}
        nodes.stop(runner)
        survivors = next(iter(nodes.nodes.values()))
        eventually(lambda: survivors.scheduler.get_jobs()[0].node not in (None, runner), timeout=15)
        moved = len(runs("cluster"))
        eventually(lambda: len(runs("cluster")) >= moved + 5)
        assert {n for n, _ in runs("cluster")[moved:]} == {survivors.scheduler.get_jobs()[0].node}
        # Each run claimed once: no more runs made than the cluster counted, across the failover.
        [state] = survivors.scheduler.get_jobs()
        assert len(runs("cluster")) <= survivors.dict("clusterio.jobs")[state.id]["runs"]  # type: ignore[index]
    finally:
        nodes.close()


def test_a_run_is_claimed_once_by_the_node_given_the_job_and_only_when_due_then(
    one: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = one.scheduler
    jobs.add_job(record, "interval", hours=1, args=["claimed"], id="j")
    eventually(lambda: jobs.get_job("j").node == "a")  # type: ignore[union-attr]
    monkeypatch.setattr(schedule._Runner, "allocate", lambda self: None)  # the leader gives it nowhere else now
    due = one.dict("clusterio.jobs")["j"]["next"]
    jobs._give({"j": "b"})  # the leader gave it to b: a cannot take its runs
    assert not jobs._take("j", "a", due, due + 3600)
    jobs._give({"j": "a"})
    assert not jobs._take("j", "a", due - 1, due + 3600)  # a run not due then: taken already, or moved
    assert jobs._take("j", "a", due, due + 3600)
    assert not jobs._take("j", "a", due, due + 3600)  # the same run, again: once
    state = one.dict("clusterio.jobs")["j"]
    assert state["next"] == due + 3600 and state["runs"] == 1
    assert not jobs._take("j", "a", due + 3600, due + 3600)  # next due at the same time: it would come round again
    assert jobs._take("j", "a", due + 3600, None) and jobs.get_job("j") is None  # due never again: gone
