"""SWAH-906: a clean restart continues a fresh canonical chat interruption through its FIFO.

The legacy synthetic resume sweep must keep skipping canonical sessions.  A graceful stop
settles the active admission ``terminal/interrupted`` and marks the route ``resume_pending``;
the next clean boot must enqueue exactly one continuation admission on the canonical root
(even when the route points at a compression child), with a deterministic request id so a
second boot before the continuation runs is an exact replay.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from gateway.config import GatewayConfig, Platform
from gateway.run_startup import GatewayStartupMixin
from gateway.session import SessionSource, SessionStore
from gateway.session_authority import admission_row, initialize_session_authority
from gateway.session_contract import Submission
from gateway.session_controls import AuthorityConnection
from persistence.conversation.lineage import CompressionChild
from persistence.conversation.messages import NewMessage
from tests.fixtures.storage_seed import seed_messages
from tests.waiting import async_wait_until


class _Peer:
    def __init__(self):
        self.frames = []

    def write(self, frame):
        self.frames.append(frame)
        return True


class _RecordingAdapter:
    interactive_resume = True

    def __init__(self):
        self.sent = []

    def _unwrap_ephemeral(self, response):
        return response, 0

    async def _extract_response_content(self, text, event, session_key, *, is_ephemeral_response=False, cleanup=None):
        return SimpleNamespace(text_content=text, images=[], media_files=[], local_files=[],
                               force_document_attachments=False, pre_extract=text)

    async def _send_final_text(self, event, session_key, content, metadata, is_ephemeral, ttl, record_delivery):
        from gateway.platforms.base import SendResult
        self.sent.append((event.source.platform.value, event.source.chat_id, content))
        record_delivery(SendResult(success=True, message_id='m-1'))

    async def _deliver_attachments(self, *args, **kwargs):
        return None


class _Host(GatewayStartupMixin):
    def __init__(self, authority, adapter, entry):
        self.session_authority = authority
        self._delivery_adapter_for = lambda source: adapter
        self._restored_source = lambda entry: entry.origin
        self._unclean_boot = False
        self._is_session_running = lambda key: False
        self._is_user_authorized_for_source = lambda source: True
        self._unready_authorization_homes = lambda sources: set()
        self._retain_background_task = lambda task: task
        self._startup_restore_in_progress = True
        self._startup_restore_tasks = []
        self._candidate_entry = entry

    def _resume_pending_candidates(self, platform=None):
        return [self._candidate_entry]


def _source(chat_id: str = 'swah906-chat') -> SessionSource:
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


async def _clean_interrupted(tmp_path, monkeypatch, *, compressed=True):
    monkeypatch.setenv('HERMES_AUTO_CONTINUE_FRESHNESS', '3600')
    adapter = _RecordingAdapter()
    executed = []
    store, runner = _runner(tmp_path, monkeypatch, adapter, executed)
    db = store.persistence
    source = _source()

    first = await initialize_session_authority(runner, profile_id='default', instance_id='owner-1')
    ref = first.register(source)
    sid = ref.session_id
    entry = next(iter(store._entries.values()))
    if compressed:
        child = 'swah906-compression-child'
        db.lineage.publish_compression_child(
            sid, CompressionChild(session_id=child, source='telegram'),
            [NewMessage.from_live({'role': 'user', 'content': 'summary'})],
            require_compression_lease=False,
        )
        moved = store.advance_compression_session(entry.session_key, sid, child)
        assert moved is not None and moved.session_id == child
        entry = moved
    first._schedule = lambda ref: None
    actor = AuthorityConnection(first, _Peer(), {'user_id': 'u-person'}).actor
    receipt = await first.submit(actor, Submission('lost-head', ref, {'text': 'LOST WORK'}, 'queue'))
    head_id = receipt.admission_id
    claimed = db.admissions.claim(epoch=first.epoch, session_id=sid)
    assert claimed.admission_id == head_id
    db.admissions.settle(epoch=first.epoch, admission_id=head_id, generation=claimed.generation,
                         outcome='interrupted')
    seed_messages(db, entry.session_id, {'role': 'assistant', 'content': 'Gateway shutting down', 'timestamp': __import__('time').time() - 30})
    assert store.mark_resume_pending(entry.session_key, 'shutdown_timeout')

    second = await initialize_session_authority(runner, profile_id='default', instance_id='owner-2')
    host = _Host(second, adapter, entry)
    return store, second, host, ref, sid, head_id, adapter, executed


def _rows(authority, sid):
    return [admission_row(record) for record in authority.persistence.admissions.list(session_id=sid, pending_only=False)]


def _continuations(rows, head_id):
    return [row for row in rows if row['request_id'] == 'hermes:auto-continue:resume:' + head_id]


@pytest.mark.asyncio
@pytest.mark.parametrize('compressed', [False, True], ids=['root-entry', 'compression-child'])
async def test_clean_restart_queues_one_canonical_continuation_and_delivers(tmp_path, monkeypatch, compressed):
    store, authority, host, _ref, sid, head_id, adapter, executed = (
        await _clean_interrupted(tmp_path, monkeypatch, compressed=compressed)
    )
    try:
        assert host._schedule_resume_pending_sessions() == 1
        assert host._startup_restore_tasks
        await host._startup_restore_tasks[0]
        live = authority.sessions[sid]
        await async_wait_until(lambda: live.task is not None and live.task.done(),
                               what='canonical continuation drain finished')
        if live.task.exception() is not None:
            raise live.task.exception()

        rows = _rows(authority, sid)
        by_id = {row['admission_id']: row for row in rows}
        assert (by_id[head_id]['status'], by_id[head_id]['outcome']) == ('terminal', 'interrupted')
        continuations = _continuations(rows, head_id)
        assert len(continuations) == 1, rows
        continuation = continuations[0]
        assert (continuation['status'], continuation['outcome']) == ('terminal', 'completed')
        assert len(executed) == 1 and 'The previous turn was interrupted' in executed[0]
        assert 'LOST WORK' not in executed[0]
        assert len(adapter.sent) == 1
        platform, chat_id, reply = adapter.sent[0]
        assert (platform, chat_id) == ('telegram', 'swah906-chat')
        assert reply.startswith('ACK:')
    finally:
        store.close_all_db_handles()


@pytest.mark.asyncio
async def test_second_clean_boot_before_continuation_runs_replays_the_request_id(tmp_path, monkeypatch):
    store, authority, host, _ref, sid, head_id, adapter, executed = (
        await _clean_interrupted(tmp_path, monkeypatch, compressed=True)
    )
    try:
        authority._schedule = lambda ref: None
        assert host._schedule_resume_pending_sessions() == 1
        await host._startup_restore_tasks[0]
        boot_rows = _rows(authority, sid)
        assert len(boot_rows) == 2
        assert _continuations(boot_rows, head_id)[0]['status'] == 'queued'
        assert executed == []

        third = await initialize_session_authority(host.session_authority.runner,
                                                    profile_id='default', instance_id='owner-3')
        third._schedule = lambda ref: None
        host3 = _Host(third, adapter, host._candidate_entry)
        assert host3._schedule_resume_pending_sessions() == 1
        await host3._startup_restore_tasks[0]
        after = _rows(third, sid)
        assert len(after) == 2
        continuations = _continuations(after, head_id)
        assert len(continuations) == 1 and continuations[0]['status'] == 'queued'
        assert executed == []
    finally:
        store.close_all_db_handles()


@pytest.mark.asyncio
async def test_stale_resume_marker_does_not_queue_canonical_continuation(tmp_path, monkeypatch):
    from datetime import datetime, timedelta
    store, authority, host, _ref, sid, head_id, adapter, executed = (
        await _clean_interrupted(tmp_path, monkeypatch, compressed=False)
    )
    try:
        entry = host._candidate_entry
        entry.last_resume_marked_at = datetime.now() - timedelta(hours=2)
        assert host._schedule_resume_pending_sessions() == 0
        rows = _rows(authority, sid)
        assert len(rows) == 1
        assert _continuations(rows, head_id) == []
        assert executed == [] and adapter.sent == []
    finally:
        store.close_all_db_handles()
