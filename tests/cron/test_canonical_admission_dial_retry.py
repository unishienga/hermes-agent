"""A transport blip on an admitted fire's dial must not pause the schedule.

A headless tick dials the owner to submit its admission, and a fire whose journal is already on disk
must be observed to a verdict: abandoning it pauses the schedule and pages the operator for a run the
owner may well have admitted. The owner's loop can be blocked for several seconds by a write-lock
storm or a slow adapter connect, so the dial is retried — but only for a fire whose journal proves
the attempt, and never by re-submitting: a fresh fire keeps its single-dial refusal so the next tick
owns that retry.
"""
import json

import pytest

from cron import scheduler_authority


class Peer:
    def __init__(self, calls):
        self.calls = calls

    async def rpc(self, method, **params):
        self.calls.append(method)
        if method == 'cron.submit':
            return {'session_id': 'cron-fire', 'admission_id': 'admit'}
        return {'status': 'terminal', 'job': {}, 'result': [True, 'document', 'answer', None]}


def _connector(monkeypatch, failures, calls, dials):
    from contextlib import asynccontextmanager

    from hermes_cli import gateway_client

    @asynccontextmanager
    async def connect():
        dials.append(len(dials))
        if len(dials) <= failures:
            raise gateway_client.GatewayClientError('Gateway connection failed; no local fallback')
        yield Peer(calls)

    monkeypatch.setattr(gateway_client, 'connect_gateway', connect)
    monkeypatch.setattr(scheduler_authority, '_ADMISSION_DIAL_BACKOFF_S', 0)
    monkeypatch.setattr(scheduler_authority, '_ADMISSION_DIAL_MAX_BACKOFF_S', 0)


def _journal(job_id='job', request_id='fire'):
    journal = scheduler_authority.journal_path(job_id, request_id)
    journal.parent.mkdir(parents=True, exist_ok=True)
    journal.write_text(json.dumps({'params': {'job_id': job_id, 'request_id': request_id,
                                              'extra_prompt': None}, 'receipt': None}))
    return journal


def test_an_admitted_fire_redials_through_a_transport_blip(monkeypatch):
    _journal()
    calls, dials = [], []
    _connector(monkeypatch, 2, calls, dials)
    assert scheduler_authority.run_canonical_job({'id': 'job'}, execution_id='fire') == (
        True, 'document', 'answer', None)
    # Two refused dials, then one admitted fire: submit and status are each issued exactly once.
    assert len(dials) == 3
    assert calls == ['cron.submit', 'cron.status']


def test_an_admitted_fire_whose_dial_keeps_failing_is_never_booked_failed(monkeypatch):
    """The fail-safe is intact: a recorded admission is left to the next reconcile, not re-fired."""
    journal = _journal()
    calls, dials = [], []
    _connector(monkeypatch, 99, calls, dials)
    with pytest.raises(scheduler_authority.CronExecutionUnknown):
        scheduler_authority.run_canonical_job({'id': 'job'}, execution_id='fire')
    assert len(dials) == scheduler_authority._ADMISSION_DIAL_ATTEMPTS
    assert calls == []  # no attempt ever reached the owner
    assert journal.exists()


def test_a_fresh_fire_still_refuses_on_its_first_dial(monkeypatch):
    calls, dials = [], []
    _connector(monkeypatch, 99, calls, dials)
    result = scheduler_authority.run_canonical_job({'id': 'job'}, execution_id='fire')
    assert result[0] is False and 'no local fallback' in result[3]
    assert len(dials) == 1
    assert calls == []
