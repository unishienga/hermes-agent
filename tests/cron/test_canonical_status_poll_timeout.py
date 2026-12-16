"""A status poll that outruns its RPC budget is not a verdict on the run.

Measured 2026-12-16 13:50 UTC: the owner's loop answered a ``cron.status`` 31 s after the worker
asked (default budget 30 s). The TimeoutError left observe(), was relabelled "Gateway connection
failed; no local fallback" by connect_gateway's catch-all, and surfaced as CronExecutionUnknown:
the worker paused the job for an unverified admission and paged the operator while the turn was
still running in the owner. The admission is on disk and the poll is idempotent, so a timed-out
poll keeps observing the same receipt; only a dead socket stays a verdict.
"""
import pytest

from cron import scheduler_authority


class Peer:
    def __init__(self, silent=0):
        self.calls, self.silent = [], silent

    async def rpc(self, method, **params):
        self.calls.append(method)
        if method == 'cron.submit':
            return {'session_id': 'cron-fire', 'admission_id': 'admit'}
        if method == 'cron.status' and self.silent:
            self.silent -= 1
            raise TimeoutError
        return {'status': 'terminal', 'job': {}, 'result': [True, 'document', 'answer', None]}


def _connector(monkeypatch, peer):
    from contextlib import asynccontextmanager

    from hermes_cli import gateway_client

    @asynccontextmanager
    async def connect():
        yield peer

    monkeypatch.setattr(gateway_client, 'connect_gateway', connect)


def test_a_status_poll_that_times_out_keeps_observing_the_same_admission(monkeypatch):
    peer = Peer(silent=2)
    _connector(monkeypatch, peer)
    assert scheduler_authority.run_canonical_job({'id': 'job'}, execution_id='fire') == (
        True, 'document', 'answer', None)
    # One submission; the two silent polls re-ask the same receipt instead of re-firing.
    assert peer.calls == ['cron.submit', 'cron.status', 'cron.status', 'cron.status']


def test_a_status_poll_silent_past_the_bound_still_reports_unknown(monkeypatch):
    """The fail-safe stays: a run of silent polls is abandoned, never booked failed or re-fired."""
    peer = Peer(silent=99)
    _connector(monkeypatch, peer)
    monkeypatch.setattr(scheduler_authority, '_STATUS_POLLS_WITHOUT_ANSWER', 2)
    with pytest.raises(scheduler_authority.CronExecutionUnknown):
        scheduler_authority.run_canonical_job({'id': 'job'}, execution_id='fire')
    assert peer.calls == ['cron.submit', 'cron.status', 'cron.status', 'cron.status']
