"""Post-drain shutdown phases stay inside the watchdog leash (SWAH-903).

Live 2026-12-17 00:32Z: a 20s signal drain + 45s runtime settle + 30s finalize cleanup reached
the 90s watchdog grace and was force-exited mid-teardown.  The grace now covers the fixed phase
budgets, and finalize/cleanup/adapter teardown clamp their timeouts to the remaining leash so the
watchdog is a last resort and the gateway exits by itself.
"""

from __future__ import annotations

import asyncio
import types

from gateway.run_adapters import GatewayAdapterLifecycleMixin
from gateway.run_shutdown import GatewayShutdownMixin, _shutdown_remaining_budget


class _Ctx:
    def __init__(self, elapsed: float = 0.0):
        self._elapsed = elapsed

    def elapsed(self) -> float:
        return self._elapsed


def _signal_runner(*, drain: float = 180.0, launchd=None):
    return types.SimpleNamespace(
        _restart_drain_timeout=drain,
        _stop_requested_by_signal=True,
        _launchd_exit_timeout_s=launchd,
        _cron_drain_timeout=30.0,
    )


def test_remaining_budget_uses_signal_capped_drain_plus_grace():
    runner = _signal_runner()
    # effective signal drain min(180, 20) + DEFAULT_SHUTDOWN_WATCHDOG_GRACE_S 120 = leash 140.
    assert _shutdown_remaining_budget(runner, _Ctx(0.0)) == 140.0
    assert _shutdown_remaining_budget(runner, _Ctx(30.0)) == 110.0
    assert _shutdown_remaining_budget(runner, _Ctx(30.0), reserve=12.0) == 98.0
    assert _shutdown_remaining_budget(runner, _Ctx(500.0)) == 0.0


def test_finalize_skips_when_budget_exhausted():
    calls: list[str] = []
    fake = types.SimpleNamespace(
        _flush_agent_transcript_at_shutdown=lambda agent: calls.append("flush"),
    )

    async def finalize(**kwargs):
        calls.append("finalize")
        return []

    async def cleanup(*args, **kwargs):
        calls.append("cleanup")

    fake._finalize_session_off_loop = finalize
    fake._cleanup_agent_resources_off_loop = cleanup
    agent = types.SimpleNamespace(session_id="s1", session_key="k1")
    asyncio.run(
        GatewayShutdownMixin._finalize_shutdown_agents(fake, {"k1": agent}, budget=0.0)
    )
    assert calls == ["flush"]


def test_finalize_passes_clamped_timeouts():
    seen: dict[str, float] = {}
    fake = types.SimpleNamespace(
        _flush_agent_transcript_at_shutdown=lambda agent: None,
    )

    async def finalize(**kwargs):
        seen["finalize"] = kwargs["timeout"]
        return []

    async def cleanup(*args, **kwargs):
        seen["cleanup"] = kwargs["timeout"]

    fake._finalize_session_off_loop = finalize
    fake._cleanup_agent_resources_off_loop = cleanup
    fake._deliver_session_end_messages = _async_noop
    agent = types.SimpleNamespace(session_id="s1")
    asyncio.run(
        GatewayShutdownMixin._finalize_shutdown_agents(fake, {"k1": agent}, budget=7.0)
    )
    assert 0.0 < seen["finalize"] <= 7.0
    assert 0.0 < seen["cleanup"] <= 7.0


async def _async_noop(*args, **kwargs):
    return None


class _Adapter:
    def __init__(self):
        self.calls: list[str] = []

    async def cancel_background_tasks(self):
        self.calls.append("cancel")

    async def disconnect(self):
        self.calls.append("disconnect")


def test_adapter_teardown_clamps_both_steps_to_remaining_budget():
    waits: list[float] = []

    class _Mixin(GatewayAdapterLifecycleMixin):
        async def _await_adapter_cleanup_with_timeout(self, awaitable, timeout):
            waits.append(timeout)
            await awaitable
            return True

        @staticmethod
        def _adapter_disconnect_timeout_secs() -> float:
            return 5.0

    mixin = object.__new__(_Mixin)
    adapter = _Adapter()
    platform = types.SimpleNamespace(value="telegram")
    asyncio.run(mixin._bounded_adapter_teardown(adapter, platform, timeout=3.0))
    assert adapter.calls == ["cancel", "disconnect"]
    assert waits[0] == 3.0 and 0.0 < waits[1] <= 3.0


def test_adapter_teardown_skips_when_budget_exhausted():
    class _Mixin(GatewayAdapterLifecycleMixin):
        async def _await_adapter_cleanup_with_timeout(self, awaitable, timeout):
            raise AssertionError("must not await with zero budget")

        @staticmethod
        def _adapter_disconnect_timeout_secs() -> float:
            return 5.0

    mixin = object.__new__(_Mixin)
    adapter = _Adapter()
    platform = types.SimpleNamespace(value="telegram")
    asyncio.run(mixin._bounded_adapter_teardown(adapter, platform, timeout=0.0))
    assert adapter.calls == []
