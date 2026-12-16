"""SWAH-899: an unclean boot continues a fresh attended ``unknown_execution`` fence once.

A canonical admission whose turn was lost across a restart is fenced ``unknown`` and pauses its
session's FIFO.  The legacy synthetic resume path must keep skipping canonical sessions, so on an
unclean boot only a fresh attended person's unknown admission is resolved through the authority
and followed by one continuable admission on the same session (request-id identity + generation
CAS).  Cold messaging sessions are mounted from their persisted route before the transcript
freshness check; stale or undated fences stay parked for ``/discard``.
"""
from __future__ import annotations

import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from gateway.config import GatewayConfig, Platform
from gateway.run_startup import GatewayStartupMixin
from gateway.session import SessionSource, SessionStore
from gateway.session_authority import admission_row, initialize_session_authority
from gateway.session_contract import Submission
from gateway.session_controls import AuthorityConnection
from tests.fixtures.storage_seed import seed_messages
from tests.waiting import async_wait_until


class _Peer:
    def __init__(self):
        self.frames = []

    def write(self, frame):
        self.frames.append(frame)
        return True


class _RecordingAdapter:
    """The delivery seam a recovered messaging session uses to reach its chat."""

    interactive_resume = True

    def __init__(self):
        self.sent = []

    def _unwrap_ephemeral(self, response):
        return response, 0

    async def _extract_response_content(self, text, event, session_key, *, is_ephemeral_response=False):
        return SimpleNamespace(text_content=text, images=[], media_files=[], local_files=[],
                               force_document_attachments=False, pre_extract=text)

    async def _send_final_text(self, event, session_key, content, metadata, is_ephemeral, ttl, record_delivery):
        from gateway.platforms.base import SendResult
        self.sent.append((event.source.platform.value, event.source.chat_id, content))
        record_delivery(SendResult(success=True, message_id='m-1'))

    async def _deliver_attachments(self, *args, **kwargs):
        return None


class _Host(GatewayStartupMixin):
    def __init__(self, authority, adapter, *, unclean=True):
        self.session_authority = authority
        self._delivery_adapter_for = lambda source: adapter
        self._unclean_boot = unclean


def _source(chat_id: str = 'swah899-chat') -> SessionSource:
    return SessionSource(platform=Platform.TELEGRAM, chat_id=chat_id, user_id='u-person', chat_type='dm')


def _runner(tmp_path, monkeypatch, adapter, executed):
    monkeypatch.setenv('HERMES_HOME', str(tmp_path))
    store = SessionStore(tmp_path / 'sessions', GatewayConfig())

    async def answer(event):
        from gateway.session_results import execution_result
        executed.append(event.text)
        response = 'ACK:' + event.text
        execution_result.get()['result'] = {'final_response': response, 'completed': True, 'messages': []}
        return response

    runner = SimpleNamespace(
        _session_db=store.persistence, session_store=store, _draining=False, _running=False,
        _handle_message=answer, _adapter_for_source=lambda source: adapter,
        config=GatewayConfig(), _restored_source=lambda entry: entry.origin,
        _cached_agent_for=lambda route: None,
    )
    return store, runner


async def _restarted_with_unknown(tmp_path, monkeypatch, *, transcript='fresh',
                                   principal='human', window='3600'):
    """Owner 1 claims an admission then dies; owner 2 boots cold with that row fenced unknown."""
    monkeypatch.setenv('HERMES_AUTO_CONTINUE_FRESHNESS', window)
    adapter = _RecordingAdapter()
    executed = []
    store, runner = _runner(tmp_path, monkeypatch, adapter, executed)
    db = store.persistence
    source = _source()

    first = await initialize_session_authority(runner, profile_id='default', instance_id='owner-1')
    ref = first.register(source)
    sid = ref.session_id
    first._schedule = lambda ref: None
    if principal == 'human':
        actor = AuthorityConnection(first, _Peer(), {'user_id': 'u-person'}).actor
        receipt = await first.submit(actor, Submission('lost-head', ref, {'text': 'LOST WORK'}, 'queue'))
        head_id = receipt.admission_id
    else:
        row, _created = db.admissions.admit(
            epoch=first.epoch, principal_id=principal, session_id=sid,
            request_id='lost-head', payload={'text': 'LOST WORK'},
        )
        head_id = row.admission_id
    claimed = db.admissions.claim(epoch=first.epoch, session_id=sid)
    assert claimed.admission_id == head_id
    if transcript == 'fresh':
        seed_messages(db, sid, {'role': 'user', 'content': 'LOST WORK', 'timestamp': time.time() - 30})
    elif transcript == 'stale':
        seed_messages(db, sid, {'role': 'user', 'content': 'LOST WORK', 'timestamp': time.time() - 7200})
    elif transcript != 'undated':
        raise AssertionError(f'unknown transcript case {transcript!r}')

    second = await initialize_session_authority(runner, profile_id='default', instance_id='owner-2')
    rows = {r.admission_id: admission_row(r)
            for r in db.admissions.list(session_id=sid, pending_only=False)}
    if principal == 'human':
        assert rows[head_id]['status'] == 'unknown'
        assert sid not in second.sessions, 'a cold messaging session is not published at boot'
    host = _Host(second, adapter)
    return store, runner, second, host, ref, sid, head_id, adapter, executed


def _rows(authority, sid):
    return [admission_row(r) for r in authority.persistence.admissions.list(session_id=sid, pending_only=False)]


def _continuations(rows, head_id):
    return [r for r in rows if r['request_id'] == 'hermes:auto-continue:unknown:' + head_id]


@pytest.mark.asyncio
async def test_fresh_attended_unknown_continues_once_on_cold_session_and_delivers_to_chat(
        tmp_path, monkeypatch):
    store, _runner_obj, authority, host, _ref, sid, head_id, adapter, executed = (
        await _restarted_with_unknown(tmp_path, monkeypatch, transcript='fresh')
    )
    try:
        assert await host._recover_fresh_person_unknowns() == 1

        live = authority.sessions[sid]
        await async_wait_until(lambda: live.task is not None and live.task.done(),
                               what='continuation drain finished')
        if live.task.exception() is not None:
            raise live.task.exception()

        rows = _rows(authority, sid)
        by_id = {r['admission_id']: r for r in rows}
        assert (by_id[head_id]['status'], by_id[head_id]['outcome']) == ('terminal', 'interrupted')
        continuations = _continuations(rows, head_id)
        assert len(continuations) == 1, rows
        continuation = continuations[0]
        assert (continuation['status'], continuation['outcome']) == ('terminal', 'completed')
        # The one continuation turn carried the recovery note and never replayed the raw payload.
        note = continuation['payload']['text']
        assert len(executed) == 1 and executed[0] == note
        assert 'The previous turn was interrupted' in note
        assert 'inspect current state' in note
        assert 'Do NOT re-run tool calls' in note
        assert 'LOST WORK' not in note
        # Its reply reached the same destination chat.
        assert len(adapter.sent) == 1
        platform, chat_id, reply = adapter.sent[0]
        assert (platform, chat_id) == ('telegram', 'swah899-chat')
        assert reply.startswith('ACK:')
    finally:
        store.close_all_db_handles()


@pytest.mark.asyncio
@pytest.mark.parametrize('transcript', ['stale', 'undated'])
async def test_stale_or_undated_fence_stays_parked_for_discard(tmp_path, monkeypatch, transcript):
    store, _runner_obj, authority, host, _ref, sid, head_id, adapter, executed = (
        await _restarted_with_unknown(tmp_path, monkeypatch, transcript=transcript)
    )
    try:
        assert await host._recover_fresh_person_unknowns() == 0
        rows = _rows(authority, sid)
        by_id = {r['admission_id']: r for r in rows}
        assert by_id[head_id]['status'] == 'unknown'
        assert not _continuations(rows, head_id)
        assert executed == [] and adapter.sent == []
    finally:
        store.close_all_db_handles()


@pytest.mark.asyncio
async def test_second_boot_before_continuation_runs_does_not_double_submit(tmp_path, monkeypatch):
    store, runner, authority, host, _ref, sid, head_id, adapter, executed = (
        await _restarted_with_unknown(tmp_path, monkeypatch, transcript='fresh')
    )
    try:
        authority._schedule = lambda ref: None
        assert await host._recover_fresh_person_unknowns() == 1
        first_boot = _rows(authority, sid)
        by_id = {r['admission_id']: r for r in first_boot}
        assert (by_id[head_id]['status'], by_id[head_id]['outcome']) == ('terminal', 'interrupted')
        assert len(_continuations(first_boot, head_id)) == 1
        assert _continuations(first_boot, head_id)[0]['status'] == 'queued'

        # Another restart before that continuation is claimed: the old fence is terminal, so the
        # new boot submits nothing and the one queued continuation stays the only one.
        third = await initialize_session_authority(runner, profile_id='default', instance_id='owner-3')
        third._schedule = lambda ref: None
        host3 = _Host(third, adapter)
        assert await host3._recover_fresh_person_unknowns() == 0
        second_boot = _rows(third, sid)
        assert len(second_boot) == len(first_boot) == 2
        continuations = _continuations(second_boot, head_id)
        assert len(continuations) == 1 and continuations[0]['status'] == 'queued'
        assert executed == []
    finally:
        store.close_all_db_handles()


@pytest.mark.asyncio
async def test_restart_after_admit_before_resolution_reuses_the_request_id(tmp_path, monkeypatch):
    store, runner, authority, host, _ref, sid, head_id, adapter, executed = (
        await _restarted_with_unknown(tmp_path, monkeypatch, transcript='fresh')
    )
    try:
        authority._schedule = lambda ref: None

        async def crash_before_resolve(ref, admission_id, generation, *, notice=None):
            raise RuntimeError('simulated crash before generation CAS')

        authority.resolve_unknown_as_owner = crash_before_resolve
        assert await host._recover_fresh_person_unknowns() == 0
        interrupted_boot = _rows(authority, sid)
        by_id = {r['admission_id']: r for r in interrupted_boot}
        assert by_id[head_id]['status'] == 'unknown'
        assert len(_continuations(interrupted_boot, head_id)) == 1

        # A second boot re-reads the unknown fence: the continuation admit is an exact request-id
        # replay (created False), then the generation CAS resolves the old row. Still one continuation.
        third = await initialize_session_authority(runner, profile_id='default', instance_id='owner-3')
        third._schedule = lambda ref: None
        host3 = _Host(third, adapter)
        assert await host3._recover_fresh_person_unknowns() == 1
        after = _rows(third, sid)
        assert len(after) == 2
        by_id = {r['admission_id']: r for r in after}
        assert (by_id[head_id]['status'], by_id[head_id]['outcome']) == ('terminal', 'interrupted')
        continuations = _continuations(after, head_id)
        assert len(continuations) == 1 and continuations[0]['status'] == 'queued'
        assert executed == []
    finally:
        store.close_all_db_handles()


@pytest.mark.asyncio
async def test_clean_shutdown_never_auto_resumes(tmp_path, monkeypatch):
    store, _runner_obj, authority, host, _ref, sid, head_id, adapter, executed = (
        await _restarted_with_unknown(tmp_path, monkeypatch, transcript='fresh')
    )
    try:
        host._unclean_boot = False
        assert await host._recover_fresh_person_unknowns() == 0
        rows = _rows(authority, sid)
        by_id = {r['admission_id']: r for r in rows}
        assert by_id[head_id]['status'] == 'unknown'
        assert not _continuations(rows, head_id)
        assert executed == [] and adapter.sent == []
    finally:
        store.close_all_db_handles()


@pytest.mark.asyncio
async def test_startup_clean_marker_sets_no_auto_continue_and_unclean_defers_it(
        tmp_path, monkeypatch):
    store, _runner_obj, authority, host, _ref, sid, head_id, adapter, executed = (
        await _restarted_with_unknown(tmp_path, monkeypatch, transcript='fresh')
    )
    try:
        host._start_register_plugins_relay_hooks = lambda: None
        host._start_relay_provision_retry = lambda: None
        host._subscribe_plugin_rewire = lambda manager: None
        host.hooks = SimpleNamespace(discover_and_load=lambda: None)
        host._recover_process_checkpoints = lambda registry: 0
        host._consume_clean_shutdown_marker = AsyncMock(return_value=0)
        host._recover_unclean_sessions = AsyncMock(return_value=(0, 0))
        host._suspend_stuck_loop_sessions = lambda: 0
        host._recover_fresh_person_unknowns = AsyncMock(return_value=99)
        monkeypatch.setattr('gateway.run._hermes_home', tmp_path)
        monkeypatch.setattr('hermes_cli.plugins.get_plugin_manager', lambda: object())
        monkeypatch.setattr('agent.subagents.background.restore_undelivered_completions', lambda queue: None)

        marker = tmp_path / '.clean_shutdown'
        marker.touch()
        await host._start_recover_previous_run()
        assert host._unclean_boot is False
        host._consume_clean_shutdown_marker.assert_awaited_once()
        host._recover_unclean_sessions.assert_not_awaited()
        host._recover_fresh_person_unknowns.assert_not_awaited()

        marker.unlink()
        await host._start_recover_previous_run()
        assert host._unclean_boot is True
        assert host._recover_unclean_sessions.await_count == 1
        # Continuation is deferred until platform adapters are connected (_start_finish_wiring).
        host._recover_fresh_person_unknowns.assert_not_awaited()
        # Clean boot would have skipped recovery; the still-unknown fence stays parked.
        assert next(r for r in _rows(authority, sid) if r['admission_id'] == head_id)['status'] == 'unknown'
        assert executed == [] and adapter.sent == []
    finally:
        store.close_all_db_handles()


@pytest.mark.asyncio
async def test_unattended_unknown_keeps_settle_recovered_unattended_path(tmp_path, monkeypatch):
    store, _runner_obj, authority, host, _ref, sid, head_id, adapter, executed = (
        await _restarted_with_unknown(tmp_path, monkeypatch, transcript='fresh', principal='automation:test')
    )
    try:
        # Boot's settle_recovered_unattended already resolved it interrupted; auto-continue adds nothing.
        rows = _rows(authority, sid)
        by_id = {r['admission_id']: r for r in rows}
        assert (by_id[head_id]['status'], by_id[head_id]['outcome']) == ('terminal', 'interrupted')
        assert await host._recover_fresh_person_unknowns() == 0
        assert len(_rows(authority, sid)) == 1
        assert executed == [] and adapter.sent == []
    finally:
        store.close_all_db_handles()
