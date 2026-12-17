"""A gateway restart mid-fire is not a verdict on the cron admission.

The owner a worker observes can be restarted while it polls ``cron.status`` (a forced restart, the
liveness watchdog). The socket then dies with GatewayClientError; the worker used to turn that into
CronExecutionUnknown — the job was paused for an unverified admission and the operator paged —
although the receipt was on disk and the next owner still held the admission and could settle it.
A transport loss AFTER the receipt now re-dials and keeps observing the SAME admission; a returned
owner refusal stays a verdict, and a closed reconnect window still leaves the fire unverified for
reconcile (never booked failed, never re-submitted).
"""
import pytest

from cron import scheduler_authority


class Peer:
    """One gateway connection: records the verbs it served; a scripted status can raise."""

    def __init__(self, status=()):
        self.calls = []
        self.status_script = list(status)

    async def rpc(self, method, **params):
        self.calls.append(method)
        if method == 'cron.submit':
            return {'session_id': 'cron-fire', 'admission_id': 'admit'}
        if method == 'cron.status':
            step = self.status_script.pop(0) if self.status_script else {
                'status': 'terminal', 'job': {}, 'result': [True, 'document', 'answer', None]}
            if isinstance(step, BaseException):
                raise step
            return step
        raise AssertionError(method)


def _connect(monkeypatch, *plan):
    """connect_gateway stand-in: one plan entry per dial (a Peer yields, an exception is raised).
    The last entry is reused once the plan is exhausted."""
    from contextlib import asynccontextmanager

    from hermes_cli import gateway_client

    state = {'dials': 0, 'plan': list(plan)}

    @asynccontextmanager
    async def connect():
        state['dials'] += 1
        item = state['plan'].pop(0) if len(state['plan']) > 1 else state['plan'][0]
        if isinstance(item, BaseException):
            raise item
        yield item

    monkeypatch.setattr(gateway_client, 'connect_gateway', connect)
    return state


def _fast_reconnect(monkeypatch):
    monkeypatch.setattr(scheduler_authority, '_RECONNECT_BACKOFF_S', 0.0)
    monkeypatch.setattr(scheduler_authority, '_RECONNECT_MAX_BACKOFF_S', 0.0)


def test_a_socket_drop_while_observing_reattaches_to_the_same_admission(monkeypatch):
    from hermes_cli.gateway_client import DISCONNECTED, GatewayClientError
    first = Peer(status=[GatewayClientError(DISCONNECTED)])
    second = Peer()
    state = _connect(monkeypatch, first, second)
    _fast_reconnect(monkeypatch)
    assert scheduler_authority.run_canonical_job({'id': 'job'}, execution_id='fire') == (
        True, 'document', 'answer', None)
    assert first.calls == ['cron.submit', 'cron.status']
    assert second.calls == ['cron.status']     # observed the receipt, never re-submitted
    assert state['dials'] == 2


def test_a_dial_refused_while_the_gateway_restarts_is_retried_until_it_answers(monkeypatch):
    from hermes_cli.gateway_client import DISCONNECTED, GatewayClientError, GatewayUnavailableError
    first = Peer(status=[GatewayClientError(DISCONNECTED)])
    second = Peer()
    plan = (first, GatewayUnavailableError('Gateway starting: starting', 'starting', 'starting'),
            GatewayUnavailableError('Gateway starting: starting', 'starting', 'starting'), second)
    state = _connect(monkeypatch, *plan)
    _fast_reconnect(monkeypatch)
    assert scheduler_authority.run_canonical_job({'id': 'job'}, execution_id='fire') == (
        True, 'document', 'answer', None)
    assert second.calls == ['cron.status']
    assert state['dials'] == 4


def test_a_closed_reconnect_window_leaves_the_fire_unverified(monkeypatch):
    from hermes_cli.gateway_client import DISCONNECTED, GatewayClientError
    first = Peer(status=[GatewayClientError(DISCONNECTED)])
    state = _connect(monkeypatch, first, GatewayClientError(DISCONNECTED))
    _fast_reconnect(monkeypatch)
    monkeypatch.setattr(scheduler_authority, '_RECONNECT_WINDOW_S', 0.0)
    with pytest.raises(scheduler_authority.CronExecutionUnknown):
        scheduler_authority.run_canonical_job({'id': 'job'}, execution_id='fire')
    assert first.calls == ['cron.submit', 'cron.status']   # never re-submitted
    assert state['dials'] == 1


def test_an_owner_refusal_is_a_verdict_and_is_not_retried(monkeypatch):
    from hermes_cli.gateway_client import GatewayRPCError
    first = Peer(status=[GatewayRPCError('runtime_draining')])
    state = _connect(monkeypatch, first, Peer())
    _fast_reconnect(monkeypatch)
    with pytest.raises(scheduler_authority.CronExecutionUnknown):
        scheduler_authority.run_canonical_job({'id': 'job'}, execution_id='fire')
    assert first.calls == ['cron.submit', 'cron.status']
    assert state['dials'] == 1
