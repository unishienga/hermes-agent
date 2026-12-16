"""Continue fresh attended ``unknown_execution`` fences after an unclean gateway boot.

Canonical admissions own their FIFO, so the legacy synthetic resume path must keep skipping
them.  On an unclean boot (no clean-shutdown receipt) a fresh attended person's unknown
admission is resolved interrupted through the authority's generation CAS and followed by
exactly one durable continuation admission on the same session.  Cold messaging sessions are
mounted from their persisted route first; stale or undated transcript fences stay parked for
``/discard``.
"""
from __future__ import annotations

import asyncio
import logging

from gateway.session_persistence import authority_persistence
from persistence.conversation.messages import ConversationRequest
from persistence.core.errors import AuthorityRefusal

logger = logging.getLogger("gateway.run")


def mount_unknown_session(authority, session_id):
    """Make a persisted session live before its unknown fence is continued.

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


async def recover_fresh_person_unknowns(runner) -> int:
    """Release and continue fresh attended fences left by an unclean boot.

    This is deliberately separate from ``resume_pending``.  Canonical admissions own their
    FIFO, so the old synthetic session event must continue to skip them.  The admission is
    first resolved with its generation CAS and then receives one durable continuation
    admission with a request id derived from the fenced admission.  A second boot therefore
    sees neither the old unknown row nor a new request it can submit again.  Missing
    transcript timestamps are not fresh: the old /discard contract remains the safe result
    for undated and stale fences.  Cold messaging sessions are mounted from their persisted
    route before the timestamp is read.
    """
    if getattr(runner, "_unclean_boot", True) is False:
        return 0
    from gateway.run import (
        _auto_continue_freshness_window, _is_fresh_gateway_interruption,
        _last_transcript_timestamp, build_resume_recovery_note,
    )
    from gateway.session_authorities import all_authorities, async_owner_scope
    from gateway.session_authority import admission_row
    from gateway.session_contract import SessionRef
    from gateway.session_unattended_unknown import is_unattended

    window = _auto_continue_freshness_window()
    recovered = 0
    for authority in all_authorities(runner):
        try:
            records = await asyncio.to_thread(authority_persistence(authority).admissions.list_unknown)
        except Exception:
            logger.warning("Could not inspect unknown admissions during startup recovery", exc_info=True)
            continue
        async with async_owner_scope(authority):
            for record in records:
                row = admission_row(record)
                if row.get("status", "unknown") != "unknown":
                    continue
                if is_unattended(row):
                    continue  # settle_recovered_unattended owns this path.
                session_id = row["target_session_id"]
                ref = SessionRef(authority.profile_id, session_id)
                try:
                    live = mount_unknown_session(authority, session_id)
                    if live is None or live.source is None:
                        continue
                    target = authority.physical_target(ref)
                    history = await asyncio.to_thread(
                        lambda: [message.as_openai_message() for message in authority_persistence(authority).messages.read_conversation(
                            target, ConversationRequest(include_row_ids=True))]
                    )
                    last_timestamp = _last_transcript_timestamp(history)
                    # Undated (including an empty/legacy transcript) is never fresh here:
                    # only a real last-message timestamp inside the window continues.
                    if last_timestamp is None or not _is_fresh_gateway_interruption(
                        last_timestamp, window_secs=window
                    ):
                        continue
                    source = live.source
                    resolver = getattr(runner, "_delivery_adapter_for", None)
                    adapter = resolver(source) if callable(resolver) else None
                    if callable(resolver) and adapter is None:
                        logger.debug(
                            "Skipping auto-continue for %s: no connected delivery adapter for %s",
                            session_id, getattr(source.platform, "value", source.platform),
                        )
                        continue
                    interactive = bool(getattr(adapter, "interactive_resume", True))
                    note = build_resume_recovery_note(
                        "restart_interrupted", "", interactive=interactive, history=history,
                    )
                    request_id = "hermes:auto-continue:unknown:" + str(row["admission_id"])
                    # Admit before resolving the barrier.  The continuation is then already
                    # in the canonical FIFO when the CAS releases it; the request id makes
                    # the sequence recoverable if a second boot races between these writes.
                    await asyncio.to_thread(
                        authority_persistence(authority).admissions.admit,
                        epoch=authority.epoch, principal_id=row["principal_id"],
                        session_id=session_id, request_id=request_id,
                        payload={"text": note},
                    )
                    await authority.resolve_unknown_as_owner(
                        ref, row["admission_id"], row["generation"],
                    )
                except AuthorityRefusal as exc:
                    # A concurrent boot or owner already won the generation CAS.
                    logger.debug("Unknown admission %s was already recovered: %s", row["admission_id"], exc.reason)
                    continue
                except Exception:
                    logger.warning("Fresh person admission %s could not be auto-continued", row["admission_id"], exc_info=True)
                    continue
                recovered += 1
    return recovered
