"""Continue a fresh clean-shutdown interruption through the canonical admission FIFO.

A graceful gateway stop interrupts the active turn, settles its canonical admission
``terminal/interrupted`` and marks the route ``resume_pending``.  The legacy synthetic
resume sweep must keep skipping canonical sessions (it builds no admission row and would
race the restored FIFO), so a clean boot enqueues exactly one continuation admission on
the same canonical session instead.  The request id is derived from the interrupted
admission, making a second boot before the continuation runs an exact replay.
"""
from __future__ import annotations

import asyncio
import logging

from gateway.session_persistence import authority_persistence
from persistence.conversation.messages import ConversationRequest

logger = logging.getLogger("gateway.run")


def mount_unknown_session(authority, session_id):
    """Make a persisted session live before its fence is continued.

    A cold messaging session is not in ``authority.sessions`` at boot: its lane is published
    only on the first post-restart inbound.  Mount it from the persisted route (the same
    restore a viewer's first touch uses), falling back to the local receipt and API binding
    restorers so a cold chat is never skipped merely because nothing has touched it yet.
    """
    sessions = getattr(authority, "sessions", {})
    live = sessions.get(session_id)
    if live is not None:
        return live
    if authority_persistence(authority).sessions.get(session_id) is None:
        return None
    from gateway.session_route_recovery import restore_routed_session
    try:
        restore_routed_session(authority, session_id)
    except Exception:
        logger.debug("Could not mount routed session %s for auto-continue", session_id, exc_info=True)
    if session_id not in sessions:
        from gateway.session_local_recovery import restore_local_session
        try:
            restore_local_session(authority, session_id)
        except Exception:
            logger.debug("Could not mount local session %s for auto-continue", session_id, exc_info=True)
    if session_id not in sessions:
        from gateway.session_api import restore_api_session
        try:
            restore_api_session(authority, session_id)
        except Exception:
            logger.debug("Could not mount API session %s for auto-continue", session_id, exc_info=True)
    return sessions.get(session_id)


async def continue_clean_canonical_resume(runner, entry, authority, adapter) -> bool:
    """Admit one continuation for *entry*'s canonical FIFO; return whether it was created."""
    from gateway.run import build_resume_recovery_note
    from gateway.session_authorities import admission_owner, async_owner_scope
    from gateway.session_authority import admission_row
    from gateway.session_contract import SessionRef

    root = admission_owner(authority, entry.session_id)
    if not root:
        return False
    ref = SessionRef(authority.profile_id, root)
    async with async_owner_scope(authority):
        rows = await asyncio.to_thread(
            lambda: [admission_row(record) for record in authority_persistence(authority).admissions.list(
                session_id=root, pending_only=False)]
        )
        interrupted = next((row for row in reversed(rows) if row.get("status") == "terminal"), None)
        if interrupted is None or interrupted.get("outcome") != "interrupted":
            logger.debug(
                "Skipping canonical auto-resume for %s: latest terminal admission is not interrupted",
                entry.session_key,
            )
            return False
        live = mount_unknown_session(authority, root)
        if live is None or live.source is None:
            logger.debug(
                "Skipping canonical auto-resume for %s: session %s did not mount",
                entry.session_key, root,
            )
            return False
        target = authority.physical_target(ref)
        history = await asyncio.to_thread(
            lambda: [message.as_openai_message() for message in authority_persistence(authority).messages.read_conversation(
                target, ConversationRequest(include_row_ids=True))]
        )
        interactive = bool(getattr(adapter, "interactive_resume", True))
        note = build_resume_recovery_note(
            entry.resume_reason or "shutdown_timeout", "", interactive=interactive, history=history,
        )
        request_id = "hermes:auto-continue:resume:" + str(interrupted["admission_id"])
        _row, created = await asyncio.to_thread(
            authority_persistence(authority).admissions.admit,
            epoch=authority.epoch, principal_id=interrupted["principal_id"], session_id=root,
            request_id=request_id, payload={"text": note},
        )
        if created:
            logger.info("Queued canonical auto-resume for %s (request %s)", entry.session_key, request_id)
        # Schedule even on an exact replay: an earlier boot may have admitted the continuation
        # and died before its drain started, leaving the queued row with no live task.
        if root in getattr(authority, "sessions", {}):
            authority._schedule(ref)
        return bool(created)
