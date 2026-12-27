"""Shared interpreter-shutdown predicate for background threads that can outlive
process teardown (cron delivery, concurrent tool submission, retry paths).

Once finalization starts, ``concurrent.futures`` refuses new work and asyncio's
default executor is gone, so any further scheduling only produces noise (stray
prints after the TUI exited, tracebacks in ``errors.log``, futile retries).
CPython raises ``cannot schedule new futures after interpreter shutdown``
(module-global flag) or ``... after shutdown`` (a pool whose ``shutdown()`` ran);
the short prefix catches both — safe here because every pool involved is a
module-global daemon or a ``with``-scoped local only finalization can shut down.
"""

from __future__ import annotations

import sys
from typing import Optional

_shutdown_requested = False


def mark_shutdown_requested() -> bool:
    """Record that this process has been asked to stop (SIGTERM/SIGINT/drain).

    Distinct from :func:`interpreter_shutting_down`, which flips only once CPython has already
    begun finalizing. That is far too late for work that SPAWNS A CHILD: the same SIGTERM that
    asked us to stop kills every process in the unit's cgroup, so a worker spawned after the
    signal dies before it can acknowledge ownership and the caller reads that death as a job
    failure. Marking on the signal itself closes that window. Returns True on the transition.
    """
    global _shutdown_requested
    if _shutdown_requested:
        return False
    _shutdown_requested = True
    return True


def shutdown_requested() -> bool:
    """True once this process has begun shutting down (see :func:`mark_shutdown_requested`)."""
    return _shutdown_requested or sys.is_finalizing()


def interpreter_shutting_down(exc: Optional[BaseException] = None) -> bool:
    """True when the interpreter is finalizing. ``exc`` lets a caller treat an
    already-raised scheduling error as a shutdown signal: the ``concurrent.futures``
    flag can be set a hair before ``sys.is_finalizing()`` flips."""
    if sys.is_finalizing():
        return True
    return exc is not None and "cannot schedule new futures" in str(exc).lower()
