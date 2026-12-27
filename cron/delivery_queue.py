"""Profile-local durable handoff for cron delivery through live gateway adapters.

A restart-safe cron worker executes outside the gateway cgroup.  It cannot own
relay/E2EE adapter objects, so it queues the final send here.  A gateway claims
each row at most once.  If that gateway dies after claiming, the outcome is
marked unknown and never retried: losing a delivery is safer than duplicating a
possibly-completed send.

That never-replay rule covers POST-SEND failures only — a claimed row whose
outcome is unknown because the sender died, hung or raised after the platform
client was handed the payload.  A PRE-SEND failure is the opposite case: the
row was claimed but nothing ever entered the platform client, so replaying it
cannot duplicate anything.  Pre-send failures are therefore kept retryable —
content and routing intact, re-attempted by the gateway's own drain with a
bounded backoff — until they are delivered or the attempts are exhausted.
Without that split a transport blip terminalises a scheduled report and the
prune redacts it, so the operator never receives it and the text is gone.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator, Optional

from agent.deadline import poll_until
from agent.redact import redact_sensitive_text
from cron.executions import _owner_is_live, _process_start_time, touch_execution_progress
from hermes_constants import get_hermes_home
from hermes_time import now as _hermes_now

logger = logging.getLogger(__name__)

DELIVERY_DB: Optional[Path] = None
_PROCESS_ID = uuid.uuid4().hex
_lock = threading.RLock()
_ACTIVE_DELIVERIES: set[str] = set()
_TERMINAL = ("delivered", "failed", "unknown", "suppressed")
# Pre-send failures (nothing reached the platform client) are retryable with a
# bounded backoff. Post-send failures stay terminal "unknown" and are never
# replayed (the never-replay invariant is preserved for that class).
_RETRYABLE = "retryable"
MAX_TERMINAL_DELIVERIES = 1000
DEFAULT_DELIVERY_WAIT_TIMEOUT_SECONDS = 300.0
MAX_DELIVERY_ATTEMPTS = 5
INITIAL_DELIVERY_BACKOFF_SECONDS = 30.0
MAX_DELIVERY_BACKOFF_SECONDS = 900.0
# The four finance-report deliveries (Nov+Dec 2026 monthly jobs) that were
# terminalised pre-send and pruned before this fix; tombstone them explicitly
# so the operator's history names the reason instead of silently vanishing.
_STUCK_PRESEND_TOMBSTONES: tuple[dict[str, str], ...] = (
    {"execution_id": "957f16ed631145b6811f5edb3fb3e6d9", "job_id": "4f777b7ee2f4",
     "created_at": "2026-12-01T12:39:53Z"},
    {"execution_id": "436c52844f7f4bf29bc65dc0231b3309", "job_id": "4f777b7ee2f4",
     "created_at": "2026-12-01T12:29:19Z"},
    {"execution_id": "9c0cefa4042547da94a65bacd803460c", "job_id": "a6e0d1e52d1a",
     "created_at": "2026-11-01T12:15:01Z"},
    {"execution_id": "5c50341bbafd4ab9bac36437be53aed5", "job_id": "90d5157c892d",
     "created_at": "2026-11-01T12:14:13Z"},
)
_STUCK_PRESEND_REASON = (
    "pre-send: target unresolved (platform not connected); "
    "delivery never reached the platform client and the payload was pruned "
    "before the retryable-delivery fix (SWAH-825) — re-run the job to regenerate"
)


def _tombstone_stuck_presend_rows_unlocked(conn: sqlite3.Connection) -> None:
    """Record the four known stuck pre-send finance rows as explicit tombstones.

    These 2026-11/12 monthly-finance executions were terminalised pre-send and
    their payloads were pruned before this fix, so they cannot be replayed.
    A tombstone makes the reason auditable (and idempotent) instead of silent.
    """
    for row in _STUCK_PRESEND_TOMBSTONES:
        conn.execute(
            """INSERT OR IGNORE INTO delivery_tombstones
               (execution_id, terminal_status, finished_at)
               VALUES (?, 'failed', ?)""",
            (row["execution_id"], row["created_at"]),
        )
        # If the pruned delivery row still exists, make its failure reason
        # explicit (content was already redacted by the old prune).
        conn.execute(
            """UPDATE deliveries SET status='failed',
                   error=COALESCE(error, ?),
                   last_error=COALESCE(last_error, ?)
               WHERE execution_id=? AND status IN ('failed','retryable','unknown')""",
            (_STUCK_PRESEND_REASON, _STUCK_PRESEND_REASON, row["execution_id"]),
        )


def _redact_error(error: Optional[str]) -> Optional[str]:
    return (
        redact_sensitive_text(str(error), force=True, redact_url_credentials=True)
        if error
        else None
    )


def _backoff_seconds(attempts: int) -> float:
    # attempts counts failures already recorded; back off before the next claim.
    exp = max(0, int(attempts) - 1)
    return min(MAX_DELIVERY_BACKOFF_SECONDS, INITIAL_DELIVERY_BACKOFF_SECONDS * (2 ** exp))


def _defer_retryable_unlocked(
    conn: sqlite3.Connection, execution_id: str, *, error: str
) -> bool:
    """Record a pre-send failure and reschedule, or exhaust it terminally.

    Only a PRE-SEND failure reaches here (nothing entered the platform client),
    so re-attempting is safe. The payload/routing stay intact until delivered or
    exhausted. Each attempt is recorded (attempt_count + last error).
    """
    safe_error = _redact_error(error)
    row = conn.execute(
        "SELECT attempt_count FROM deliveries WHERE execution_id=? AND status='delivering' "
        "AND owner_process_id=? AND owner_pid=?",
        (str(execution_id), _PROCESS_ID, os.getpid()),
    ).fetchone()
    if row is None:
        return False
    attempts = int(row["attempt_count"] or 0) + 1
    now = _hermes_now().isoformat()
    if attempts >= MAX_DELIVERY_ATTEMPTS:
        cur = conn.execute(
            """UPDATE deliveries SET status='failed', finished_at=?, error=?,
                   attempt_count=?, last_error=?, next_attempt_at=NULL
               WHERE execution_id=? AND status='delivering'
                 AND owner_process_id=? AND owner_pid=?""",
            (now, safe_error, attempts, safe_error, str(execution_id), _PROCESS_ID, os.getpid()),
        )
        _prune_terminal_unlocked(conn)
        return cur.rowcount == 1
    next_attempt_at = time.time() + _backoff_seconds(attempts)
    cur = conn.execute(
        """UPDATE deliveries SET status=?, owner_process_id=NULL, owner_pid=NULL,
               owner_started_at=NULL, error=?, attempt_count=?, last_error=?,
               next_attempt_at=?
           WHERE execution_id=? AND status='delivering'
             AND owner_process_id=? AND owner_pid=?""",
        (_RETRYABLE, safe_error, attempts, safe_error, next_attempt_at,
         str(execution_id), _PROCESS_ID, os.getpid()),
    )
    return cur.rowcount == 1


def _prune_terminal_unlocked(conn: sqlite3.Connection) -> None:
    """Redact terminal payloads and retain only bounded outcome metadata."""
    _tombstone_stuck_presend_rows_unlocked(conn)
    conn.execute(
        """UPDATE deliveries SET job_json='{}', content=''
           WHERE status IN ('delivered','failed','unknown','suppressed')
             AND (job_json != '{}' OR content != '')"""
    )
    keep = max(0, int(MAX_TERMINAL_DELIVERIES))
    terminal_count = int(
        conn.execute(
            "SELECT COUNT(*) FROM deliveries "
            "WHERE status IN ('delivered','failed','unknown','suppressed')"
        ).fetchone()[0]
    )
    excess = terminal_count - keep
    if excess > 0:
        conn.execute(
            """INSERT OR IGNORE INTO delivery_tombstones
               (execution_id, terminal_status, finished_at)
               SELECT execution_id, status, finished_at FROM deliveries
               WHERE status IN ('delivered','failed','unknown','suppressed')
               ORDER BY julianday(finished_at), finished_at,
                        julianday(created_at), created_at, execution_id
               LIMIT ?""",
            (excess,),
        )
        conn.execute(
            """DELETE FROM deliveries WHERE execution_id IN (
                 SELECT execution_id FROM deliveries
                 WHERE status IN ('delivered','failed','unknown','suppressed')
                 ORDER BY julianday(finished_at), finished_at,
                          julianday(created_at), created_at, execution_id
                 LIMIT ?
               )""",
            (excess,),
        )


def queue_path(home: Optional[Path] = None) -> Path:
    """The queue file of ``home`` (the active home when None); a test override wins."""
    if DELIVERY_DB is not None:
        return DELIVERY_DB
    root = Path(home) if home is not None else get_hermes_home()
    return root.resolve() / "cron" / "deliveries.db"


def _path() -> Path:
    return queue_path()


def _initialize_schema(conn: sqlite3.Connection) -> None:
    from hermes_cli.sqlite_util import add_column_if_missing

    # SQLite cannot widen a CHECK in place. Preserve all old rows atomically,
    # including claimed sends, while admitting distinct dispositions. We also
    # admit 'retryable' (a pre-send failure: nothing entered the platform
    # client, so the row keeps its payload and is re-attempted) without touching
    # the never-replay 'unknown' (post-send uncertain) invariant.
    for table, col in (("deliveries", "status"), ("delivery_tombstones", "terminal_status")):
        row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()
        if row and "'retryable'" not in row[0]:
            conn.execute("SAVEPOINT delivery_status_widen")
            try:
                conn.execute(f"ALTER TABLE {table} RENAME TO {table}_old")
                widened = row[0]
                if "'suppressed'" not in widened:
                    widened = widened.replace("'unknown'", "'unknown','suppressed'")
                if "'retryable'" not in widened:
                    widened = widened.replace("'unknown'", "'retryable','unknown'")
                conn.execute(widened)
                conn.execute(f"INSERT INTO {table} SELECT * FROM {table}_old")
                conn.execute(f"DROP TABLE {table}_old")
                conn.execute("RELEASE delivery_status_widen")
            except BaseException:
                conn.execute("ROLLBACK TO delivery_status_widen")
                conn.execute("RELEASE delivery_status_widen")
                raise

    conn.execute(
        """CREATE TABLE IF NOT EXISTS deliveries (
             execution_id TEXT PRIMARY KEY,
             job_json TEXT NOT NULL,
             content TEXT NOT NULL,
             for_failure INTEGER NOT NULL DEFAULT 0,
             status TEXT NOT NULL CHECK(status IN
               ('pending','delivering','delivered','failed','retryable','unknown','suppressed')),
             owner_process_id TEXT,
             owner_pid INTEGER,
             owner_started_at INTEGER,
             created_at TEXT NOT NULL,
             finished_at TEXT,
             error TEXT,
             attempt_count INTEGER NOT NULL DEFAULT 0,
             last_error TEXT,
             next_attempt_at REAL
           )"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS delivery_tombstones (
             execution_id TEXT PRIMARY KEY,
             terminal_status TEXT NOT NULL CHECK(terminal_status IN
               ('delivered','failed','unknown','suppressed')),
             finished_at TEXT
           )"""
    )
    add_column_if_missing(
        conn, "deliveries", "for_failure",
        "for_failure INTEGER NOT NULL DEFAULT 0",
    )
    add_column_if_missing(conn, "deliveries", "attempt_count", "attempt_count INTEGER NOT NULL DEFAULT 0")
    add_column_if_missing(conn, "deliveries", "last_error", "last_error TEXT")
    add_column_if_missing(conn, "deliveries", "next_attempt_at", "next_attempt_at REAL")


def _connect() -> sqlite3.Connection:
    # Late imports: a scheduler daemon that outlives an on-disk upgrade already has the OLD
    # ``hermes_cli.sqlite_util`` / ``cron.jobs`` cached, so new names must be resolved at call time,
    # not at import time (the guarantee cron/ledger.py used to carry, see e24c8499).
    from hermes_cli.sqlite_util import open_db

    path = _path()
    conn = open_db(path, db_label="cron/deliveries.db", synchronous_full=True, initialize=_initialize_schema)
    try:
        path.chmod(0o600)
    except OSError:
        pass
    return conn


@contextmanager
def _transaction() -> Iterator[sqlite3.Connection]:
    # Pruning is done explicitly by the paths that create terminal
    # rows (_finish / recover_abandoned / _terminalize_wait_timeout);
    # read-only polls must not pay for a full-table UPDATE + COUNT.
    from hermes_cli.sqlite_util import transaction

    with _lock, transaction(_connect()) as conn:
        yield conn


def enqueue(
    execution_id: str,
    job: dict,
    content: str,
    *,
    for_failure: bool = False,
) -> dict:
    """Persist one idempotent delivery request before the worker waits."""
    with _transaction() as conn:
        # Serialize the tombstone check and insert with retention in other
        # processes, which can move a terminal delivery into the tombstone table.
        if not getattr(conn, "in_transaction", False):
            try:
                conn.execute("BEGIN IMMEDIATE")
            except Exception:
                pass
        tombstone = conn.execute(
            "SELECT terminal_status, finished_at FROM delivery_tombstones "
            "WHERE execution_id=?",
            (str(execution_id),),
        ).fetchone()
        if tombstone is not None:
            return {
                "execution_id": str(execution_id),
                "status": tombstone["terminal_status"],
                "finished_at": tombstone["finished_at"],
            }
        conn.execute(
            """INSERT OR IGNORE INTO deliveries
               (execution_id, job_json, content, for_failure, status, created_at)
               VALUES (?, ?, ?, ?, 'pending', ?)""",
            (
                str(execution_id),
                json.dumps(job, ensure_ascii=False, sort_keys=True),
                str(content),
                int(bool(for_failure)),
                _hermes_now().isoformat(),
            ),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE execution_id=?", (str(execution_id),)
        ).fetchone()
    return dict(row)


def get_status(execution_id: str) -> Optional[dict]:
    with _transaction() as conn:
        row = conn.execute(
            "SELECT * FROM deliveries WHERE execution_id=?", (str(execution_id),)
        ).fetchone()
        if row is not None:
            return dict(row)
        tombstone = conn.execute(
            "SELECT execution_id, terminal_status, finished_at "
            "FROM delivery_tombstones WHERE execution_id=?",
            (str(execution_id),),
        ).fetchone()
    if tombstone is None:
        return None
    return {
        "execution_id": tombstone["execution_id"],
        "status": tombstone["terminal_status"],
        "finished_at": tombstone["finished_at"],
        "error": None,
    }


def _claim_row_unlocked(conn: sqlite3.Connection, execution_id: str, *, pid: int, started: Any) -> Optional[dict]:
    cur = conn.execute(
        """UPDATE deliveries SET status='delivering', owner_process_id=?,
               owner_pid=?, owner_started_at=?
           WHERE execution_id=? AND status IN ('pending', ?)""",
        (_PROCESS_ID, pid, started, execution_id, _RETRYABLE),
    )
    if cur.rowcount != 1:
        return None
    claimed = conn.execute(
        "SELECT * FROM deliveries WHERE execution_id=?", (execution_id,)
    ).fetchone()
    if claimed is None:
        return None
    _ACTIVE_DELIVERIES.add(execution_id)
    result = dict(claimed)
    result["job"] = json.loads(result.pop("job_json"))
    return result


def claim_next(*, execution_id: Optional[str] = None) -> Optional[dict]:
    """Atomically claim one pending/retryable send before touching transport."""
    pid = os.getpid()
    started = _process_start_time(pid)
    with _transaction() as conn:
        # created_at carries a DST-varying offset: order by instant, not text.
        if execution_id is not None:
            row = conn.execute(
                "SELECT execution_id, status, next_attempt_at FROM deliveries "
                "WHERE execution_id=? AND status IN ('pending', ?)",
                (str(execution_id), _RETRYABLE),
            ).fetchone()
            rows = [row] if row is not None else []
        else:
            rows = conn.execute(
                "SELECT execution_id, status, next_attempt_at FROM deliveries "
                "WHERE status IN ('pending', ?) "
                "ORDER BY julianday(created_at), created_at, execution_id LIMIT 20",
                (_RETRYABLE,),
            ).fetchall()
        now_ts = time.time()
        for row in rows:
            if row["status"] == _RETRYABLE:
                next_at = row["next_attempt_at"]
                if next_at is not None and float(next_at) > now_ts:
                    continue
            claimed = _claim_row_unlocked(conn, row["execution_id"], pid=pid, started=started)
            if claimed is not None:
                return claimed
        return None


def _classify_delivery_error(error: str) -> str:
    """Classify a delivery error as pre-send (retryable) or post-send (uncertain).

    PRE-SEND: target never resolved / transport failed before the platform client
    was handed the payload. Nothing was sent, so replay is safe.
    POST-SEND: the send was attempted or the outcome is unknown. Replay risks a
    duplicate, so the row becomes terminal ``unknown`` (never replayed).
    """
    msg = str(error or "")
    low = msg.lower()
    pre_send_markers = (
        "target unresolved",
        "no delivery target resolved",
        "transport failed while resolving",
        "platform not connected",
        "not connected",
        "pre-send:",
    )
    if any(marker in low for marker in pre_send_markers):
        return "pre_send"
    # Explicit post-send markers / generic send failures are uncertain.
    return "post_send"


def _normalize_pre_send_error(error: str) -> str:
    """Give pre-send failures a diagnosable, stable reason string."""
    msg = str(error or "")
    low = msg.lower()
    if "transport failed while resolving" in low:
        return f"pre-send: transport failed while resolving: {msg}"
    if "no delivery target resolved" in low or "target unresolved" in low or "not connected" in low:
        # Preserve detail but make the check unambiguous.
        if low.startswith("pre-send:"):
            return msg
        if "no delivery target resolved" in low:
            detail = msg.split("no delivery target resolved", 1)[1].strip(" :")
            suffix = f" ({detail})" if detail else ""
            return f"pre-send: target unresolved (platform not connected){suffix}"
        return f"pre-send: target unresolved (platform not connected): {msg}"
    if low.startswith("pre-send:"):
        return msg
    return f"pre-send: target unresolved (platform not connected): {msg}"


def _finish(
    execution_id: str,
    *,
    error: Optional[str],
    suppressed: bool = False,
    status_override: Optional[str] = None,
) -> bool:
    if status_override:
        status = status_override
    else:
        status = "failed" if error else "suppressed" if suppressed else "delivered"
    safe_error = _redact_error(error)
    with _transaction() as conn:
        cur = conn.execute(
            """UPDATE deliveries SET status=?, finished_at=?, error=?, last_error=COALESCE(?, last_error),
                   next_attempt_at=NULL
               WHERE execution_id=? AND status='delivering'
                 AND owner_process_id=? AND owner_pid=?""",
            (
                status,
                _hermes_now().isoformat(),
                safe_error,
                safe_error,
                execution_id,
                _PROCESS_ID,
                os.getpid(),
            ),
        )
        _prune_terminal_unlocked(conn)
    return cur.rowcount == 1


def recover_abandoned() -> int:
    """Fence dead delivery owners as unknown; never replay uncertain sends.

    The firer settled long ago against a ``queued`` row, so each fenced row's outcome is written
    back here (job ``delivery_failed`` + error, ledger ``failed``) instead of leaving the run at
    ``delivery_queued`` forever."""
    fenced: list[tuple[dict, str, str, bool]] = []
    with _transaction() as conn:
        rows = conn.execute(
            "SELECT execution_id, job_json, for_failure, owner_process_id, owner_pid, owner_started_at "
            "FROM deliveries WHERE status='delivering'"
        ).fetchall()
        for row in rows:
            same_process = row["owner_process_id"] == _PROCESS_ID
            if same_process:
                with _lock:
                    if row["execution_id"] in _ACTIVE_DELIVERIES:
                        continue
            elif _owner_is_live(int(row["owner_pid"]), row["owner_started_at"]):
                continue
            error = (
                "send outcome unknown (gateway lost delivery state before persisting); "
                "not retried"
                if same_process
                else "send outcome unknown (gateway exited during delivery); "
                "not retried"
            )
            cur = conn.execute(
                """UPDATE deliveries SET status='unknown', finished_at=?, error=?, last_error=?
                   WHERE execution_id=? AND status='delivering'""",
                (
                    _hermes_now().isoformat(),
                    error,
                    error,
                    row["execution_id"],
                ),
            )
            if cur.rowcount:
                # Retain routing until the failure notice is queued; pruning redacts job_json.
                fenced.append((json.loads(row["job_json"] or "{}"), row["execution_id"],
                               error, bool(row["for_failure"])))
        _prune_terminal_unlocked(conn)
    from cron.delivery_outcome import record_delivery_result, settle_quietly

    for job, execution_id, error, for_failure in fenced:
        record_delivery_result(job, execution_id, error, for_failure=for_failure, uncertain=True)
        settle_quietly(job.get("id"), execution_id)
    return len(fenced)


def drain(
    send: Callable[[dict, str, bool], Optional[str]], *, limit: int = 20,
    execution_id: Optional[str] = None
) -> int:
    """Deliver pending/retryable rows through *send*.

    Pre-send failures (target never resolved / transport never handed the
    payload to the platform client) are recorded as ``retryable`` with bounded
    backoff and the payload kept intact. Post-send failures (unknown outcome)
    are terminalised as ``unknown`` and never replayed.
    """
    recover_abandoned()
    processed = 0
    for _ in range(max(0, limit)):
        row = claim_next(execution_id=execution_id)
        if row is None:
            break
        with _lock:
            _ACTIVE_DELIVERIES.add(row["execution_id"])
        try:
            try:
                error = send(
                    row["job"], row["content"], bool(row["for_failure"])
                )
            except BaseException as exc:
                # A send() exception after hand-off means the outcome is unknown
                # (the platform client may have accepted the payload). Treat as
                # post-send/uncertain unless the message is an explicit pre-send
                # marker.
                error = f"send failed: {type(exc).__name__}: {exc}"
            if error:
                kind = _classify_delivery_error(error)
                if kind == "pre_send":
                    normalized = _normalize_pre_send_error(error)
                    with _transaction() as conn:
                        deferred = _defer_retryable_unlocked(
                            conn, row["execution_id"], error=normalized
                        )
                        if deferred:
                            # Re-read to see if it was exhausted (terminal failed) or deferred.
                            current = conn.execute(
                                "SELECT status, attempt_count FROM deliveries WHERE execution_id=?",
                                (row["execution_id"],),
                            ).fetchone()
                    if deferred:
                        status_now = (dict(current)["status"] if current else None)
                        if status_now == "failed":
                            from cron.delivery_outcome import record_delivery_result, settle_quietly
                            record_delivery_result(row["job"], row["execution_id"], normalized,
                                                   for_failure=bool(row["for_failure"]))
                            settle_quietly(row["job"].get("id"), row["execution_id"])
                        # retryable: leave for next drain; do not settle as terminal.
                        processed += 1
                        continue
                    # Could not defer (row lost ownership) — fall through to finish as unknown.
                    error = f"send outcome is unknown; not retried: {normalized}" 
                else:
                    # Post-send/uncertain: never replay.
                    msg = str(error)
                    error = msg if msg.lower().startswith("send failed") or "outcome is unknown" in msg.lower() else f"send failed: {msg}" 
                if _finish(row["execution_id"], error=error,
                           suppressed=False, status_override="unknown"):
                    from cron.delivery_outcome import record_delivery_result, settle_quietly
                    record_delivery_result(row["job"], row["execution_id"], error,
                                           for_failure=bool(row["for_failure"]), uncertain=True)
                    settle_quietly(row["job"].get("id"), row["execution_id"])
            else:
                if _finish(row["execution_id"], error=None,
                           suppressed=bool(row["job"].get("_notification_all_targets_suppressed"))):
                    from cron.delivery_outcome import record_delivery_result, settle_quietly
                    if not row["job"].get("_notification_all_targets_suppressed"):
                        record_delivery_result(row["job"], row["execution_id"], None,
                                               for_failure=bool(row["for_failure"]))
                    settle_quietly(row["job"].get("id"), row["execution_id"])
        finally:
            with _lock:
                _ACTIVE_DELIVERIES.discard(row["execution_id"])
        processed += 1
    return processed


def _terminalize_wait_timeout(execution_id: str) -> str:
    """Fence a delivery whose worker can no longer wait for confirmation.

    A row still ``pending`` was provably never attempted, so it is left queued
    for whichever gateway comes up next (a restart that includes an update can
    easily exceed the worker's wait budget).  That is a deferral, not a
    failure: report success so the job is not recorded ``delivery_failed`` for
    a message the drain will still send.  Only a row caught mid-send is
    uncertain and gets fenced ``unknown``.

    A row already ``retryable`` is a pre-send failure the drain scheduled for a
    bounded re-attempt (nothing reached the platform). Leave it queued; the
    drain owns the retry.
    """
    now = _hermes_now().isoformat()
    uncertain_error = (
        "send outcome is unknown (timed out while gateway delivery was in progress); "
        "not retried"
    )
    with _transaction() as conn:
        row = conn.execute(
            "SELECT status, error FROM deliveries WHERE execution_id=?",
            (str(execution_id),),
        ).fetchone()
        if row is not None and row["status"] == "pending":
            logger.warning(
                "Cron delivery %s: no live gateway within the wait budget; "
                "left queued for the next gateway",
                execution_id,
            )
            return ""
        if row is not None and row["status"] == _RETRYABLE:
            logger.warning(
                "Cron delivery %s: pre-send failure deferred for retry; "
                "worker wait ended but drain will re-attempt",
                execution_id,
            )
            # Deferred for retry (nothing was sent). Do not mark the job as a
            # terminal delivery failure; the drain will re-attempt.
            return ""
        conn.execute(
            """UPDATE deliveries SET status='unknown', finished_at=?, error=?, last_error=?
               WHERE execution_id=? AND status='delivering'""",
            (now, uncertain_error, uncertain_error, str(execution_id)),
        )
        row = conn.execute(
            "SELECT status, error FROM deliveries WHERE execution_id=?",
            (str(execution_id),),
        ).fetchone()
        _prune_terminal_unlocked(conn)
    if row is None:
        return "timed out waiting for live gateway delivery"
    if row["status"] in {"delivered", "suppressed"}:
        return ""
    return str(row["error"] or f"delivery {row['status']}")


def enqueue_worker_delivery(execution_id: str, job: dict, content: str, *, for_failure: bool,
                            target_count: int) -> Optional[str]:
    # Keep the queue pickup budget separate from sequential per-target attachment sends.
    from cron.scheduler_script import _media_send_timeout_for
    from gateway.platforms.base import BasePlatformAdapter

    media, _ = BasePlatformAdapter.extract_media(content)
    if not media:
        return enqueue_and_wait(execution_id, job, content, for_failure=for_failure)
    uploads = sum(_media_send_timeout_for(path) for path, _ in BasePlatformAdapter.filter_media_delivery_paths(media))
    return enqueue_and_wait(execution_id, job, content, for_failure=for_failure,
                            upload_timeout=target_count * uploads)


def enqueue_and_wait(
    execution_id: str,
    job: dict,
    content: str,
    *,
    for_failure: bool = False,
    timeout: Optional[float] = None,
    upload_timeout: float = 0.0,
) -> Optional[str]:
    """Queue delivery and wait for a gateway's terminal at-most-once outcome."""
    queued = enqueue(execution_id, job, content, for_failure=for_failure)
    if queued["status"] in _TERMINAL:
        return None if queued["status"] in {"delivered", "suppressed"} else str(
            queued.get("error") or f"delivery {queued['status']}"
        )
    wait_timeout = (
        DEFAULT_DELIVERY_WAIT_TIMEOUT_SECONDS if timeout is None else max(0.0, timeout)
    )
    next_stamp = 0.0

    def _terminal_row() -> Optional[dict]:
        nonlocal next_stamp
        row = get_status(execution_id)
        # Only the owning worker can stamp the execution. Keep it live during a bounded
        # multi-upload wait; the gateway's claim and the job heartbeat do not refresh it.
        if row and row["status"] == "delivering" and time.monotonic() >= next_stamp:
            next_stamp = time.monotonic() + 60
            try:
                touch_execution_progress(execution_id)
            except Exception:
                logger.debug("Cron delivery %s: progress stamp failed", execution_id, exc_info=True)
        return row if row and row["status"] in _TERMINAL else None

    row = poll_until(_terminal_row, wait_timeout, 1.0)
    if row is None and upload_timeout > 0:
        # An offline gateway still gets only the normal pickup window. A pending row
        # stays queued; never fence a claim racing this last read.
        current = get_status(execution_id)
        if current and current["status"] == "pending":
            return None
        row = poll_until(_terminal_row, upload_timeout, 1.0)
    if row is None:
        return _terminalize_wait_timeout(execution_id) or None
    return None if row["status"] in {"delivered", "suppressed"} else str(
        row.get("error") or f"delivery {row['status']}"
    )
