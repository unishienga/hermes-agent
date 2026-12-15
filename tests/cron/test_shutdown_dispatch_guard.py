"""Regression coverage: a shutdown must not be reported as a cron job failure.

Measured on this host, 2026-12-06 14:14:39Z (systemd restart, ``hermes-gateway`` NRestarts=2).
Five restart-safe cron workers were spawned into a cgroup that was being torn down and were
SIGTERMed before they could publish their ownership acknowledgement::

    ERROR cron.scheduler: Job 'd285d3a0c32e': Restart-safe cron worker dispatch failed:
    cron external worker exited before ownership acknowledgement (exit -15); worker stderr: ...

and the operator received ``⚠️ Cron 'RFH genuine-human alert (single watchdog)' failed`` for a
job that then ran clean on the very next tick. The job was never broken — the dispatch raced the
gateway's own shutdown.

``_interpreter_shutting_down()`` cannot cover this: it flips only once CPython is finalizing, and
these workers die from the SIGNAL, earlier. The guard therefore keys on
``agent.interpreter_shutdown.shutdown_requested()``, marked from the gateway's signal handler.
"""

from __future__ import annotations

from contextlib import nullcontext
from unittest.mock import patch

import pytest


def _job(**overrides):
    job = {
        "id": "job-shutdown",
        "name": "RFH genuine-human alert (single watchdog)",
        "deliver": "local",
        "execution_id": "exec-shutdown-1",
        "schedule": {"kind": "interval", "minutes": 30},
    }
    job.update(overrides)
    return job


_DISPATCH_ERROR = RuntimeError(
    "cron external worker exited before ownership acknowledgement (exit -15); worker stderr: "
    "<frozen runpy>:130: RuntimeWarning: 'cron.scheduler' found in sys.modules after import of "
    "package 'cron', but prior to execution of 'cron.scheduler'; this may result in "
    "unpredictable behaviour"
)


@pytest.fixture()
def harness():
    """Capture every terminal/bookkeeping write ``run_one_job`` can reach."""
    import cron.scheduler as sched

    calls = {"launch": 0, "crash_delivery": [], "mark_job_run": [], "settled": []}

    def _launch(job):
        calls["launch"] += 1
        raise _DISPATCH_ERROR

    def _crash_delivery(job, error, adapters=None, loop=None):
        calls["crash_delivery"].append((job["id"], error))
        return None, "failed"

    def _mark(job_id, success, error=None, **kwargs):
        calls["mark_job_run"].append((job_id, success, error))
        return True

    def _settle(execution_id, job_id, error):
        calls["settled"].append((execution_id, job_id, error))

    with patch.object(sched, "_launch_external_cron_worker", _launch), \
            patch.object(sched, "_deliver_crash_failure", _crash_delivery), \
            patch.object(sched, "mark_job_run", _mark), \
            patch.object(sched, "settle_unstarted_execution", _settle), \
            patch.object(sched, "note_cron_execution", lambda job: None), \
            patch.object(sched, "_fire_secret_scope", nullcontext):
        yield calls


def _shutdown(value: bool):
    """Patch the predicate at its source module: ``_shutdown_requested`` imports it per call."""
    return patch("agent.interpreter_shutdown.shutdown_requested", return_value=value)


class TestShutdownIsNotAJobFailure:

    def test_no_worker_is_spawned_once_shutdown_is_requested(self, harness):
        """A worker spawned after the signal dies pre-ack — so it must not be spawned at all."""
        from cron.scheduler import run_one_job

        with _shutdown(True):
            processed = run_one_job(_job())

        assert processed is True
        assert harness["launch"] == 0, "a worker was spawned into a dying cgroup"
        assert harness["crash_delivery"] == [], "the operator was paged for a run that never happened"
        assert [c[2] for c in harness["settled"]] == [
            "Interrupted by shutdown before terminal completion."
        ], "the receipt must be closed as interrupted, not left claimed"

    def test_worker_killed_by_shutdown_is_interrupted_not_failed(self, harness):
        """The measured shape: dispatch began, the signal landed, the child died with exit -15.

        The signal arrives DURING the handoff, so the pre-spawn guard is (correctly) not yet
        tripped: first read False, second read (in the except branch) True.
        """
        from cron.scheduler import run_one_job

        with patch("agent.interpreter_shutdown.shutdown_requested", side_effect=[False, True]):
            processed = run_one_job(_job())

        assert processed is True
        assert harness["launch"] == 1
        assert harness["crash_delivery"] == [], "an interruption must not open a failure incident"
        assert harness["mark_job_run"] == [], "last_status must not read 'failed' for a shutdown"
        assert harness["settled"][0][2] == "Interrupted by shutdown before terminal completion."

    def test_dispatch_failure_without_shutdown_still_uses_the_failure_lane(self, harness):
        """Control: the guard widens nothing. A real dispatch failure still alerts and records."""
        from cron.scheduler import run_one_job

        with _shutdown(False):
            processed = run_one_job(_job())

        assert processed is True
        assert harness["launch"] == 1
        assert len(harness["crash_delivery"]) == 1, "a genuine dispatch failure must still be reported"
        assert harness["mark_job_run"] and harness["mark_job_run"][0][1] is False
        assert harness["settled"] == [], "a real failure closes through finish_execution, not settle"


class TestShutdownFlag:
    def test_marking_is_idempotent_and_visible(self):
        from agent.interpreter_shutdown import mark_shutdown_requested, shutdown_requested

        with patch("agent.interpreter_shutdown._shutdown_requested", False):
            assert shutdown_requested() is False
            assert mark_shutdown_requested() is True
            assert shutdown_requested() is True
            assert mark_shutdown_requested() is False, "the transition must be reported once"

    def test_finalizing_interpreter_counts_as_shutdown(self):
        from agent.interpreter_shutdown import shutdown_requested

        with patch("agent.interpreter_shutdown.sys.is_finalizing", return_value=True):
            assert shutdown_requested() is True
