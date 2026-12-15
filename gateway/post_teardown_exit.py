"""Post-teardown hard-exit guard and wedged-state verdict (SWAH-497).

A SIGUSR1 drain-and-relaunch (`systemctl --user reload` / `hermes gateway restart`)
completes teardown in a fraction of a second and logs
``Gateway stopped (total teardown ...)`` -- and then, intermittently, the process
never exits. ``systemd``'s ``Restart=always`` only relaunches on EXIT, so the unit
stays ``active (running)`` with every adapter disconnected: Telegram (all
multiplex profiles), WhatsApp, WeCom, a2a and cron all stop, nothing reports an
error, and ``hermes gateway status`` reads the unit's ActiveState and prints
"running".

``gateway/run.py`` already carries an ``os._exit`` backstop in the ``main()``
exit funnel, but that funnel only runs after ``asyncio.run()`` returns -- and
``asyncio.run()``'s own finalization joins the default executor, so a single
worker thread still blocked with no timeout keeps the interpreter alive and the
backstop never fires. ``teardown-complete`` is the last moment at which the
process provably has nothing left to do; from there this guard guarantees exit
within a bounded grace, out of the event loop.

The guard fires only for a signal/restart-initiated shutdown. An embedded caller
that drives ``runner.stop()`` programmatically and then keeps running must never
be hard-exited.
"""

from __future__ import annotations

import os
import threading
import time

# Mirrors ``gateway.restart.GATEWAY_SERVICE_RESTART_EXIT_CODE`` (kept local so this module stays
# stdlib-only and importable on its own, which is what makes the guard's contract testable).
SERVICE_RESTART_EXIT_CODE = 75

# Bounded well inside the supervisor's budget: the acceptance contract requires a drain restart to
# change ExecMainPID within 60 s and forbids a >90 s window of "gateway_state=stopped + alive". It is
# also comfortably past the bounded post-teardown tail (control-socket stop, cron/housekeeping thread
# reap, MCP close), so a slow-but-progressing teardown is never cut short.
DEFAULT_POST_TEARDOWN_EXIT_GRACE_S = 30.0

_GRACE_ENV = "GATEWAY_POST_TEARDOWN_EXIT_GRACE_S"


def post_teardown_exit_grace_s(environ=None) -> float:
    """Grace in seconds before a teardown-complete process is hard-exited (env override, must be >0)."""
    env = os.environ if environ is None else environ
    raw = env.get(_GRACE_ENV)
    if raw is None or not str(raw).strip():
        return DEFAULT_POST_TEARDOWN_EXIT_GRACE_S
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return DEFAULT_POST_TEARDOWN_EXIT_GRACE_S
    return value if value > 0 else DEFAULT_POST_TEARDOWN_EXIT_GRACE_S


def should_arm_post_teardown_exit(*, restart_requested, signal_initiated, exit_code) -> bool:
    """True when this shutdown is a signal/service-restart that MUST end in process exit.

    A programmatic ``stop()`` from an embedded caller sets none of these and is left alone.
    """
    if restart_requested or signal_initiated:
        return True
    return exit_code == SERVICE_RESTART_EXIT_CODE


def arm_post_teardown_exit_guard(*, exit_code, grace_s=None, logger=None, exit_call=None) -> bool:
    """Arm a daemon thread that hard-exits the process if teardown-complete does not end in exit.

    ``exit_call`` is a test seam; production resolves ``gateway.run._exit_after_graceful_shutdown``
    lazily (import cycle) so PID/lock release and the log drain still run.
    """
    grace = post_teardown_exit_grace_s() if grace_s is None else float(grace_s)
    if grace <= 0:
        grace = DEFAULT_POST_TEARDOWN_EXIT_GRACE_S

    def _guard() -> None:
        time.sleep(grace)
        if logger is not None:
            try:
                logger.error(
                    "Gateway teardown completed %.0fs ago but the process is still alive; hard-exiting "
                    "with code %s so systemd Restart=always relaunches it (SWAH-497).",
                    grace, exit_code)
            except Exception:
                pass
        try:
            if exit_call is not None:
                exit_call(exit_code)
                return
            from gateway.run import _exit_after_graceful_shutdown

            _exit_after_graceful_shutdown(exit_code)
        except SystemExit:
            raise
        except BaseException:
            os._exit(exit_code if isinstance(exit_code, int) else 1)

    try:
        thread = threading.Thread(target=_guard, daemon=True, name="gateway-post-teardown-exit")
        thread.start()
    except Exception:
        if logger is not None:
            try:
                logger.debug("Failed to start post-teardown exit guard", exc_info=True)
            except Exception:
                pass
        return False
    return True


def is_wedged_after_teardown(*, unit_active, gateway_state, pid_alive) -> bool:
    """True for the silent-outage state: the unit is active, the gateway says ``stopped``, the
    process is still alive. This is teardown-complete-without-exit, and it must never read as
    "running"."""
    if not unit_active or not pid_alive:
        return False
    return str(gateway_state or "").strip().lower() == "stopped"


def wedged_status_message(scope_label: str) -> str:
    """Operator-facing line for the wedged state; deliberately not the "running" success line."""
    return (
        f"⚠ {scope_label} gateway unit is active but NOT SERVING: teardown completed "
        "(gateway_state='stopped') while the process is still alive, so every adapter is down. "
        "Restart it: systemctl --user restart hermes-gateway.service"
    )
