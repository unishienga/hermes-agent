"""An ``unknown`` turn nobody is waiting on settles as interrupted (#134889 GW-10, #139532).

A turn lost across an owner restart is fenced ``unknown`` and pauses its session's FIFO, because
only the person who sent it knows whether to resend it. An automation delivery has no such person:
a cron run (``CRON_PRINCIPAL_ID``), a process completion or heartbeat (``automation:<route>``,
``local_automation_v1``, a native envelope's ``automation`` block) or a webhook delivery
(``webhook_delivery``), an A2A peer request (``native_text_v1.source.platform == 'a2a'``: the
remote agent cannot run ``/discard`` here) or a Kanban card attempt (``kanban_card_v1``, set by the
dispatcher). Pausing on it stalls every message queued behind it until an operator notices (a Bot
Chat sat ten hours behind one).

Such a row settles through the same fenced resolution a person's Discard uses
(``admissions.resolve_unknown``): terminal ``interrupted``, never requeued or replayed, with a
Hermes transcript notice committed in the same transaction. No second recovery store.

A person's row on a session that has already ENDED is no longer a live barrier: ``/new`` (or a
compression/reset) already told them the paused messages stay on the old session for ``/resume``
then ``/discard``. Boot recovery keeps that path quiet for a retention window
(``HERMES_UNKNOWN_ENDED_RETENTION_HOURS``, default 24h), then retires the unknown head as
interrupted and cancels the queued followers so an abandoned session cannot warn forever.
"""
from __future__ import annotations

import logging
import os
import time

from persistence.authority.vocabulary import CRON_PRINCIPAL_ID

logger = logging.getLogger(__name__)

_ENDED_RETENTION_ENV = 'HERMES_UNKNOWN_ENDED_RETENTION_HOURS'
_DEFAULT_ENDED_RETENTION_HOURS = 24.0


def _is_a2a_delivery(row) -> bool:
    payload = row.get('payload') or {}
    native = payload.get('native_text_v1')
    if isinstance(native, dict):
        source = native.get('source')
        if isinstance(source, dict) and str(source.get('platform') or '').lower() == 'a2a':
            return True
        provenance = native.get('provenance')
        if isinstance(provenance, dict) and str(provenance.get('platform') or '').lower() == 'a2a':
            return True
    principal = str(row.get('principal_id') or '')
    return principal.startswith('messaging:[') and '"a2a"' in principal


def is_unattended(row) -> bool:
    """True for an admission no person submitted (so nobody can be asked to resend it)."""
    principal = row.get('principal_id') or ''
    if principal == CRON_PRINCIPAL_ID or principal.startswith('automation:'):
        return True
    payload = row.get('payload') or {}
    native = payload.get('native_text_v1') or {}
    # A webhook delivery: the provider already got its 202 and nobody can be asked to resend it.
    # An A2A inbound request: the remote peer cannot acknowledge or discard a lost turn here.
    # A Kanban card attempt (#134889 KB-8): the dispatcher's marker, committed only by
    # ``SessionAuthority.submit(_kanban_card=...)``; a card row main minted without it still pauses.
    return ('local_automation_v1' in payload or 'kanban_card_v1' in payload
            or 'automation' in native or 'webhook_delivery' in native or _is_a2a_delivery(row))


def _ended_unknown_retention_seconds() -> float:
    raw = os.environ.get(_ENDED_RETENTION_ENV)
    if raw is None or not raw.strip():
        return _DEFAULT_ENDED_RETENTION_HOURS * 3600.0
    try:
        hours = float(raw)
    except ValueError:
        logger.warning('Invalid %s=%r; using %.0fh retention', _ENDED_RETENTION_ENV, raw,
                       _DEFAULT_ENDED_RETENTION_HOURS)
        return _DEFAULT_ENDED_RETENTION_HOURS * 3600.0
    if hours < 0:
        logger.warning('Invalid %s=%r (negative); using %.0fh retention', _ENDED_RETENTION_ENV, raw,
                       _DEFAULT_ENDED_RETENTION_HOURS)
        return _DEFAULT_ENDED_RETENTION_HOURS * 3600.0
    return hours * 3600.0


def _ended_at(store, session_id):
    sessions = getattr(store, 'sessions', None)
    getter = getattr(sessions, 'get', None) if sessions is not None else None
    if getter is None:
        return None
    try:
        row = getter(session_id)
    except Exception as exc:
        logger.debug('Could not read session %s while triaging unknown admission: %s', session_id, exc)
        return None
    if row is None:
        return None
    return row.get('ended_at') if isinstance(row, dict) else getattr(row, 'ended_at', None)


def _unattended_unknown(records):
    from gateway.session_authority import admission_row
    return [row for row in map(admission_row, records) if row['status'] == 'unknown' and is_unattended(row)]


def _retire_ended_unknowns(store, epoch, rows) -> int:
    """Retire person's unknown heads (and their queued followers) on abandoned ended sessions."""
    from gateway.session_ingress_media import release_admission_media
    from persistence.core.errors import AuthorityRefusal
    by_session: dict[str, list] = {}
    for row in rows:
        by_session.setdefault(row['target_session_id'], []).append(row)
    retired = 0
    for session_id, session_rows in by_session.items():
        resolved = 0
        for row in session_rows:
            try:
                # Do not write a failed-turn boundary into a live compression continuation: this
                # session is ended and its followers are cancelled below, so no turn can merge the input.
                store.admissions.resolve_unknown(epoch=epoch, admission_id=row['admission_id'],
                                                 generation=row['generation'], close_boundary=False)
            except AuthorityRefusal as exc:
                logger.warning('Stale unknown admission %s on ended session %s left unknown: %s',
                               row['admission_id'], session_id, exc.reason)
                continue
            release_admission_media(store, row['admission_id'])
            resolved += 1
        cancelled = 0
        try:
            pending = store.admissions.list(session_id=session_id, pending_only=True)
        except Exception as exc:
            logger.warning('Could not list queued followers on ended session %s: %s', session_id, exc)
            pending = []
        for record in pending:
            if getattr(record, 'status', None) != 'queued':
                continue
            try:
                store.admissions.cancel(epoch=epoch, admission_id=record.admission_id)
            except AuthorityRefusal as exc:
                logger.warning('Queued admission %s on ended session %s not cancelled: %s',
                               record.admission_id, session_id, exc.reason)
                continue
            release_admission_media(store, record.admission_id)
            cancelled += 1
        if resolved or cancelled:
            logger.info('Retired %d stale unknown admission(s) and cancelled %d queued follower(s) on '
                        'ended session %s', resolved, cancelled, session_id)
        retired += resolved
    return retired


def settle_recovered_unattended(store, epoch) -> int:
    """Boot recovery, right after ``admissions.recover`` fenced lost turns ``unknown`` and before
    any FIFO is scheduled: settle every unattended one and warn about each person's lost turn,
    which stays a barrier even when no route or adapter recovers to show its pause notice.
    An unknown on an ENDED session is no longer a live barrier: it stays quiet for the retention
    window (so ``/resume`` + ``/discard`` still works) and is then retired with its queued
    followers. Synchronous; runs off the owner loop. *store* is the profile's storage interface."""
    from agent.turn_failure_copy import AUTOMATION_INTERRUPTED_NOTICE
    from gateway.session_ingress_media import release_admission_media
    from persistence.core.errors import AuthorityRefusal
    records = store.admissions.list_unknown()
    unattended = _unattended_unknown(records)
    settle_ids = {row['admission_id'] for row in unattended}
    retention = _ended_unknown_retention_seconds()
    now = time.time()
    stale_ended, recent_ended, active = [], [], []
    for record in records:
        if record.admission_id in settle_ids:
            continue
        ended_at = _ended_at(store, record.target_session_id)
        if ended_at is None:
            active.append(record)
        elif ended_at <= now - retention:
            stale_ended.append({'admission_id': record.admission_id, 'generation': record.generation,
                                'target_session_id': record.target_session_id})
        else:
            recent_ended.append(record)
    for record in active:
        logger.warning('Session %s admission %s (profile=%s) remains unknown_execution; queued input is '
                       'blocked, not replayed. Use /discard (Slack: /hermes discard) to acknowledge the '
                       'lost turn, or /reset', record.target_session_id, record.admission_id,
                       store.scope.hermes_home_key)
    if recent_ended:
        logger.info('%d unknown admission(s) on recently ended session(s) kept quiet for /resume '
                    'then /discard', len(recent_ended))
    settled = 0
    for row in unattended:
        try:
            store.admissions.resolve_unknown(epoch=epoch, admission_id=row['admission_id'],
                                             generation=row['generation'], notice=AUTOMATION_INTERRUPTED_NOTICE)
        except AuthorityRefusal as exc:
            logger.warning('Lost automation admission %s left unknown: %s', row['admission_id'], exc.reason)
            continue
        release_admission_media(store, row['admission_id'])
        settled += 1
        logger.info('Lost automation admission %s on session %s settled interrupted (not replayed)',
                    row['admission_id'], row['target_session_id'])
    if stale_ended:
        # An ended session already told the person (/new); retire silently without a transcript write.
        settled += _retire_ended_unknowns(store, epoch, stale_ended)
    return settled


async def settle_unattended_unknown(authority, ref) -> bool:
    """The drain found an ``unknown`` head (fenced in this owner, e.g. a lost managed worker):
    settle the unattended ones through the owner's resolution. True when any settled, so the
    drain re-reads its FIFO instead of pausing; a person's ``unknown`` row still pauses it."""
    import asyncio

    from agent.turn_failure_copy import AUTOMATION_INTERRUPTED_NOTICE
    from gateway.session_persistence import authority_persistence
    from persistence.core.errors import AuthorityRefusal
    rows = await asyncio.to_thread(authority_persistence(authority).admissions.list, session_id=ref.session_id)
    settled = False
    for row in _unattended_unknown(rows):
        try:
            await authority.resolve_unknown_as_owner(ref, row['admission_id'], row['generation'],
                                                     notice=AUTOMATION_INTERRUPTED_NOTICE)
        except AuthorityRefusal as exc:
            logger.warning('Lost automation admission %s left unknown: %s', row['admission_id'], exc.reason)
            continue
        settled = True
    return settled
