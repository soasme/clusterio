# Scheduling

`clusterio.schedule` runs jobs on a schedule across the cluster, with the
interface of the [schedule](https://schedule.readthedocs.io/) library, and
APScheduler's `add_job` arguments. Each run of a job happens once, on one
node, whichever node the leader gives the job to:

```py
from clusterio import schedule

def report(kind):
    ...

schedule.every(10).minutes.do(report, "short")
schedule.every().hour.at(":30").do(report, "half past")
schedule.every().day.at("10:30", "Europe/Amsterdam").do(report, "daily")
schedule.every().monday.at("09:00").tag("weekly").do(report, "weekly")
schedule.every(5).to(10).seconds.do(report, "jittered")
schedule.every(10).seconds.until("18:00").do(report, "office hours")
```

Code written for the schedule library runs as it is, once
`import schedule` is `from clusterio import schedule`: `run_pending`,
`run_all`, `get_jobs`, `clear`, `cancel_job`, `next_run`, `idle_seconds`,
the `@repeat` decorator, and `CancelJob`, which a job returns to cancel
itself. A job's next run is counted from when its last was due, not from
when it finished, so a late run does not push back the rest.

## APScheduler's arguments

`add_job` takes the arguments of APScheduler's `BaseScheduler.add_job`,
with the `interval` and `date` triggers:

```py
schedule.add_job(
    report,
    "interval",
    minutes=5,
    args=["metrics"],
    id="metrics",
    misfire_grace_time=30,  # a run later than this is skipped; None runs it however late
    coalesce=True,          # runs missed while no node could run them run once
    max_instances=1,        # runs of the job at once, on its node
    replace_existing=True,  # change the job if its definition changed
)
schedule.add_job(report, "date", run_date="2027-01-01T00:00:00", args=["new year"])
schedule.get_job("metrics")
schedule.remove_job("metrics")
```

For a time of day, a weekday or the minute of an hour, use
`every().day.at(...)` and its kin.

## Which node runs a job

Every node runs the same code, so every node registers the same jobs as it
starts. A job is known by its id, given or taken from its function's name,
with `#2`, `#3` for the same function registered again; registering a job
that exists with the same definition changes nothing. `do` changes a job
whose definition differs, as when the code changed; `add_job` refuses to,
with `ConflictingIdError`, unless `replace_existing`.

The leader gives each job to a node, the one with the fewest jobs, and
gives it to another once that node has not answered for three seconds. A
node claims each run in the log before it runs it, so a run happens on at
most one node, even across a failover. A node that dies after claiming a
run loses that run: jobs run at most once per due time, never twice.

A job's function is found by its module and name on the node that runs it,
as a transaction's is, so it is a function at a module's top level, and
its arguments are JSON values. Jobs run on threads of the node; a job that
raises is logged, and runs again when next due. `run_pending()` runs what is
due on this node at once, in the caller's thread; nothing needs to call it.

A time of day without a time zone is the local time of the node that
computes the next run. Name the time zone when nodes run in different ones.
