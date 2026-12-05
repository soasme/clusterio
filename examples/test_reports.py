"""Tests of examples/reports.py, with the fixtures clusterio installs for pytest: how to test a clusterio app."""

import concurrent.futures

import pytest
import reports


def test_a_report_counts_the_words(clusterio_node):
    with reports.start(workers=1):
        report_id = reports.submit("The cat and the hat")
        report = reports.wait(report_id)
        assert report["top"] == [["the", 2], ["cat", 1], ["and", 1], ["hat", 1]] and report["words"] == 5
        assert reports.stats["done"] == 1


def test_reports_posted_at_once_get_their_own_ids(clusterio_node):
    with reports.start(workers=4), concurrent.futures.ThreadPoolExecutor(8) as clients:
        ids = list(clients.map(reports.submit, ["a b", "b c"] * 10))
        assert sorted(ids) == list(range(1, 21))
        assert all(reports.wait(i) for i in ids)
        assert reports.stats == {"submitted": 20, "done": 20}
        assert reports.count_words.cache_info().currsize == 2  # each text counted once, for the cluster


@pytest.mark.clusterio(size=3)
def test_reports_are_made_while_the_leader_crashes(clusterio_cluster):
    pools = [reports.start(workers=2, cluster=node) for node in clusterio_cluster]
    try:
        before = [reports.submit(f"report {n}") for n in range(5)]
        clusterio_cluster.crash(clusterio_cluster.leader().node)  # the module functions move to the next leader
        after = [reports.submit(f"report {n}") for n in range(5, 10)]
        reports.sweep(older_than=0)  # what the minutely sweep does: the crashed node's reports are run again
        ids = before + after
        assert len(set(ids)) == 10
        assert all(reports.wait(i, timeout=20) for i in ids)
        assert reports.stats["done"] == 10  # each ran once
    finally:
        for pool in pools:
            pool.shutdown(wait=False, cancel_futures=True)
