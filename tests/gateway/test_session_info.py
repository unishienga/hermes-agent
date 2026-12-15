"""Tests for GatewayRunner._format_session_info — session config surfacing."""

import json
from pathlib import Path

import pytest
from contextlib import nullcontext
from unittest.mock import patch

from gateway.run import GatewayRunner


@pytest.fixture()
def runner():
    """Create a bare GatewayRunner without __init__."""
    return GatewayRunner.__new__(GatewayRunner)


def _patch_info(tmp_path, config_yaml, model, runtime):
    """Return a context-manager stack that patches _format_session_info deps."""
    cfg_path = tmp_path / "config.yaml"
    if config_yaml is not None:
        cfg_path.write_text(config_yaml)
    return (
        patch("gateway.run._hermes_home", tmp_path),
        patch("gateway.run._resolve_gateway_model", return_value=model),
        patch("gateway.run._resolve_runtime_agent_kwargs", return_value=runtime),
    )


class TestFormatSessionInfo:



    def test_config_context_length(self, runner, tmp_path):
        p1, p2, p3 = _patch_info(tmp_path, "model:\n  default: test-model\n  context_length: 32768\n",
                                  "test-model",
                                  {"provider": "custom", "base_url": "", "api_key": ""})
        with p1, p2, p3:
            info = runner._format_session_info()
        assert "32K" in info
        assert "config" in info


    def test_local_endpoint_shown(self, runner, tmp_path):
        p1, p2, p3 = _patch_info(
            tmp_path,
            "model:\n  default: qwen3:8b\n  provider: custom\n  base_url: http://localhost:11434/v1\n  context_length: 8192\n",
            "qwen3:8b",
            {"provider": "custom", "base_url": "http://localhost:11434/v1", "api_key": ""})
        with p1, p2, p3:
            info = runner._format_session_info()
        assert "localhost:11434" in info
        assert "8K" in info

    def test_moa_preset_names_the_billed_aggregator(self, runner, tmp_path):
        """#112359: the preset name hides who pays; /model must name the acting aggregator."""
        p1, p2, p3 = _patch_info(tmp_path, "model:\n  default: review\n  provider: moa\n",
                                  "review", {"provider": "moa", "base_url": "", "api_key": ""})
        moa_cfg = {"moa": {"presets": {"review": {
            "reference_models": [{"provider": "openai", "model": "gpt-5.5"}],
            "aggregator": {"provider": "nous", "model": "claude-opus-4.8"},
        }}}}
        with p1, p2, p3, patch("hermes_cli.config.load_config", return_value=moa_cfg):
            info = runner._format_session_info()
        assert "nous:claude-opus-4.8" in info

    def test_named_custom_provider_keeps_context_pin_without_model_base_url(
        self, runner, tmp_path
    ):
        """Session-reset banner must honor model.context_length for named custom providers.

        Repro: /status shows 262144 from config while the reset banner said
        ``131K tokens (detected)`` because empty model.base_url + runtime URL
        falsely cleared the pin and fell through to the Qwen family default.
        """
        model = "custom-local-agentw/Qwen-AgentWorld-35B-A3B-Q5_K_XL"
        config_yaml = (
            "model:\n"
            f"  default: {model}\n"
            "  provider: custom-local-agentw\n"
            "  context_length: 262144\n"
            "custom_providers:\n"
            "  - name: custom-local-agentw\n"
            "    base_url: http://127.0.0.1:8080/v1\n"
            "    models: {}\n"
        )
        p1, p2, p3 = _patch_info(
            tmp_path,
            config_yaml,
            model,
            {
                "provider": "custom-local-agentw",
                "base_url": "http://127.0.0.1:8080/v1",
                "api_key": "",
            },
        )
        with p1, p2, p3, patch(
            "hermes_cli.config.get_compatible_custom_providers",
            return_value=[
                {
                    "name": "custom-local-agentw",
                    "base_url": "http://127.0.0.1:8080/v1",
                    "models": {},
                }
            ],
        ), patch(
            "agent.model_metadata.get_model_context_length",
            side_effect=lambda *args, **kwargs: (
                kwargs.get("config_context_length")
                if kwargs.get("config_context_length")
                else 131072
            ),
        ):
            info = runner._format_session_info()
        assert "262K" in info
        assert "config" in info
        assert "131K" not in info


class TestChannelOverrideSessionInfo:
    """The /new and auto-reset banners must advertise the channel override's
    model/provider (and that provider's runtime endpoint), not the global default."""

    _GLOBAL_RUNTIME = {
        "provider": "openrouter",
        "base_url": "https://openrouter.ai/api/v1",
        "api_key": "global-key",
    }
    _OVERRIDE_RUNTIME = {
        "provider": "anthropic",
        "base_url": "http://127.0.0.1:4000/v1",
        "api_key": "override-key",
    }

    def _runner_with_override(self, runner, chat_id="123", **override_kwargs):
        from gateway.config import ChannelOverride, GatewayConfig, Platform, PlatformConfig
        runner.config = GatewayConfig(platforms={
            Platform.TELEGRAM: PlatformConfig(
                enabled=True,
                channel_overrides={chat_id: ChannelOverride(**override_kwargs)},
            ),
        })
        return runner

    def _source(self, chat_id="123", thread_id=None):
        from gateway.config import Platform
        from gateway.session import SessionSource
        return SessionSource(
            platform=Platform.TELEGRAM, chat_id=chat_id, user_id="u1",
            thread_id=thread_id,
        )

    def test_override_model_and_provider_shown(self, runner, tmp_path):
        self._runner_with_override(runner, model="override-model", provider="anthropic")
        p1, p2, p3 = _patch_info(
            tmp_path, "model:\n  default: base-model\n  provider: openrouter\n",
            "base-model", self._GLOBAL_RUNTIME)
        with p1, p2, p3, patch(
            "gateway.run._resolve_runtime_agent_kwargs_for_provider",
            return_value=self._OVERRIDE_RUNTIME,
        ):
            info = runner._format_session_info(self._source())
        assert "override-model" in info
        assert "anthropic" in info
        assert "base-model" not in info

    def test_no_source_uses_base_model(self, runner, tmp_path):
        self._runner_with_override(runner, model="override-model")
        p1, p2, p3 = _patch_info(
            tmp_path, "model:\n  default: base-model\n",
            "base-model", self._GLOBAL_RUNTIME)
        with p1, p2, p3:
            info = runner._format_session_info()
        assert "base-model" in info
        assert "override-model" not in info

    def test_unmatched_chat_uses_base_model(self, runner, tmp_path):
        self._runner_with_override(runner, chat_id="999", model="override-model")
        p1, p2, p3 = _patch_info(
            tmp_path, "model:\n  default: base-model\n",
            "base-model", self._GLOBAL_RUNTIME)
        with p1, p2, p3:
            info = runner._format_session_info(self._source(chat_id="123"))
        assert "base-model" in info
        assert "override-model" not in info

    def test_override_provider_survives_runtime_failure(self, runner, tmp_path):
        self._runner_with_override(runner, model="override-model", provider="anthropic")
        p1, p2, p3 = _patch_info(
            tmp_path, "model:\n  default: base-model\n  context_length: 4096\n",
            "base-model", self._GLOBAL_RUNTIME)
        with p1, p2, p3, patch(
            "gateway.run._resolve_runtime_agent_kwargs_for_provider",
            side_effect=RuntimeError("no creds"),
        ):
            info = runner._format_session_info(self._source())
        assert "override-model" in info
        assert "anthropic" in info

    def test_reset_notice_helper_uses_channel_override(self, runner, tmp_path):
        """Production path: _reset_notice_session_info(source) must pass source through."""
        self._runner_with_override(runner, model="override-model", provider="anthropic")
        # Keep profile scoping a no-op so this asserts the override path, not multiplex homes.
        runner.config.multiplex_profiles = False
        p1, p2, p3 = _patch_info(
            tmp_path, "model:\n  default: base-model\n  provider: openrouter\n",
            "base-model", self._GLOBAL_RUNTIME)
        with p1, p2, p3, patch(
            "gateway.run._resolve_runtime_agent_kwargs_for_provider",
            return_value=self._OVERRIDE_RUNTIME,
        ), patch.object(GatewayRunner, "_standalone_launch_scope", return_value=nullcontext()):
            info = runner._reset_notice_session_info(self._source())
        assert "override-model" in info
        assert "anthropic" in info
        assert "base-model" not in info

    def test_override_runtime_endpoint_not_global(self, runner, tmp_path):
        """Context probe / endpoint must come from the override provider, not the global route."""
        self._runner_with_override(runner, model="override-model", provider="anthropic")
        p1, p2, p3 = _patch_info(
            tmp_path,
            "model:\n  default: base-model\n  provider: openrouter\n  context_length: 8192\n",
            "base-model",
            self._GLOBAL_RUNTIME,
        )
        with p1, p2, p3, patch(
            "gateway.run._resolve_runtime_agent_kwargs_for_provider",
            return_value=self._OVERRIDE_RUNTIME,
        ) as for_provider:
            info = runner._format_session_info(self._source())
        for_provider.assert_called_once()
        assert for_provider.call_args.args[0] == "anthropic"
        assert "127.0.0.1:4000" in info
        assert "openrouter.ai" not in info
        assert "anthropic" in info


class TestResetNoticeSessionInfo:
    """#59003: the auto-reset banner must report the serving profile's config,
    not the multiplexer's base config."""

    _RUNTIME = {"provider": "", "base_url": "", "api_key": ""}

    def _source(self):
        from gateway.config import Platform
        from gateway.session import SessionSource
        return SessionSource(
            platform=Platform.TELEGRAM, chat_id="123", user_id="u1",
            profile="planner",
        )

    def _homes(self, tmp_path):
        base = tmp_path / "base"
        profile = tmp_path / "profiles" / "planner"
        profile.mkdir(parents=True)
        base.mkdir()
        base.joinpath("config.yaml").write_text(
            "model:\n  default: base-model\n  provider: custom\n  context_length: 1000\n")
        profile.joinpath("config.yaml").write_text(
            "model:\n  default: profile-model\n  provider: anthropic\n  context_length: 2000\n")
        return base, profile

    def test_multiplex_uses_profile_config(self, runner, tmp_path):
        from types import SimpleNamespace
        base, profile = self._homes(tmp_path)
        runner.config = SimpleNamespace(multiplex_profiles=True)
        with patch("gateway.run._hermes_home", base), \
             patch.object(GatewayRunner, "_resolve_profile_home_for_source", return_value=profile), \
             patch("gateway.run._resolve_runtime_agent_kwargs", return_value=self._RUNTIME):
            info = runner._reset_notice_session_info(self._source())
        assert "profile-model" in info
        assert "anthropic" in info
        assert "base-model" not in info


class TestRoutedTierSessionInfo:
    """A ``hermes-*`` model is a router POLICY, not a model.

    The gateway points at the shienga auto-router, so the configured model is the
    category (hermes-medium/high) and the provider is the generic ``custom``
    router hop. The banner hid both what actually ran and who served it: this
    class locks the resolved lines AND the degradation path, so an absent or
    unreadable snapshot can never cost more than the old banner.

    Every fixture token below is deliberately NEUTRAL: the banner must echo
    whatever the router snapshot carries, so naming a real model or account here
    would pin an identity into the tree (check-no-hardcoded-models) and assert the
    routing authority of the day instead of the behaviour.
    """

    _RUNTIME = {
        "provider": "custom",
        "base_url": "http://127.0.0.1:19876/v1",
        "api_key": "",
    }

    def _write_snapshot(self, tmp_path, monkeypatch, payload):
        path = tmp_path / "resolved.json"
        path.write_text(json.dumps(payload), encoding="utf-8")
        monkeypatch.setattr(
            "gateway.router_tier_resolution._router_resolved_path", lambda: path,
        )
        return path

    def _served_entry(self, **overrides):
        entry = {
            "model": "vendor-tier-model-a",
            "provider": "vendor-account-a",
            "executor": "vendor-account-a",
            "executor_label": "VENDOR-ACCOUNT-A",
        }
        entry.update(overrides)
        return {"resolved": {"hermes-medium": entry}}

    def _info(self, runner, tmp_path, model="hermes-medium"):
        p1, p2, p3 = _patch_info(
            tmp_path,
            "model:\n"
            f"  default: {model}\n"
            "  provider: custom\n"
            "  context_length: 262144\n",
            model,
            self._RUNTIME,
        )
        with p1, p2, p3:
            return runner._format_session_info()

    def test_routed_tier_names_the_model_and_the_account(self, runner, tmp_path, monkeypatch):
        """Model: hermes-medium -> vendor-tier-model-a; Provider: VENDOR-ACCOUNT-A."""
        self._write_snapshot(tmp_path, monkeypatch, self._served_entry())
        info = self._info(runner, tmp_path)
        assert "hermes-medium" in info
        assert "vendor-tier-model-a" in info
        assert "VENDOR-ACCOUNT-A" in info
        # ``custom`` is the router hop, not the provider that answered.
        assert "custom" not in info

    def test_account_id_used_when_no_label(self, runner, tmp_path, monkeypatch):
        self._write_snapshot(
            tmp_path, monkeypatch,
            self._served_entry(executor_label=None, executor="vendor-account-a"),
        )
        info = self._info(runner, tmp_path)
        assert "vendor-tier-model-a" in info
        assert "vendor-account-a" in info

    def test_provider_family_used_when_no_account(self, runner, tmp_path, monkeypatch):
        self._write_snapshot(
            tmp_path, monkeypatch,
            self._served_entry(executor_label=None, executor=None, provider="vendor-family-b"),
        )
        info = self._info(runner, tmp_path)
        assert "vendor-family-b" in info

    def test_missing_snapshot_degrades_to_the_previous_lines(self, runner, tmp_path, monkeypatch):
        monkeypatch.setattr(
            "gateway.router_tier_resolution._router_resolved_path",
            lambda: tmp_path / "absent.json",
        )
        info = self._info(runner, tmp_path)
        assert "hermes-medium" in info
        assert "custom" in info
        assert "→" not in info

    def test_unreadable_snapshot_degrades(self, runner, tmp_path, monkeypatch):
        path = tmp_path / "resolved.json"
        path.write_text("not: [valid", encoding="utf-8")
        monkeypatch.setattr(
            "gateway.router_tier_resolution._router_resolved_path", lambda: path,
        )
        info = self._info(runner, tmp_path)
        assert "hermes-medium" in info
        assert "custom" in info
        assert "→" not in info

    def test_entry_that_resolves_to_its_own_name_degrades(self, runner, tmp_path, monkeypatch):
        """An unresolved category (model == category) must not render a fake arrow."""
        self._write_snapshot(
            tmp_path, monkeypatch,
            {"resolved": {"hermes-medium": {"model": "hermes-medium", "provider": "custom"}}},
        )
        info = self._info(runner, tmp_path)
        assert "→" not in info
        assert "custom" in info

    def test_unresolvable_tier_degrades(self, runner, tmp_path, monkeypatch):
        self._write_snapshot(
            tmp_path, monkeypatch,
            {"resolved": {"hermes-medium": {
                "resolution": "unresolvable",
                "resolvable": False,
                "cause": "vendor balance exhausted",
            }}},
        )
        info = self._info(runner, tmp_path)
        assert "→" not in info
        assert "custom" in info

    def test_non_tier_model_is_untouched(self, runner, tmp_path, monkeypatch):
        self._write_snapshot(tmp_path, monkeypatch, self._served_entry())
        info = self._info(runner, tmp_path, model="vendor-model-plain")
        assert "vendor-model-plain" in info
        assert "vendor-tier-model-a" not in info
        assert "custom" in info

    def test_helper_ignores_non_tier_models(self, tmp_path, monkeypatch):
        """The reader is scoped to the router's tiers; anything else answers {}."""
        self._write_snapshot(tmp_path, monkeypatch, self._served_entry())
        from gateway.router_tier_resolution import router_resolved_for_tier
        assert router_resolved_for_tier("auto-medium") == {}
        assert router_resolved_for_tier("") == {}
        assert router_resolved_for_tier("hermes-medium")["model"] == "vendor-tier-model-a"

    def test_snapshot_path_follows_xdg_state_home(self, tmp_path, monkeypatch):
        from gateway.router_tier_resolution import _router_resolved_path
        monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
        assert _router_resolved_path() == tmp_path / "shienga" / "auto-router" / "resolved.json"

    def test_snapshot_path_defaults_to_the_home_state_dir(self, monkeypatch):
        from gateway.router_tier_resolution import _router_resolved_path
        monkeypatch.delenv("XDG_STATE_HOME", raising=False)
        expected = Path.home() / ".local" / "state" / "shienga" / "auto-router" / "resolved.json"
        assert _router_resolved_path() == expected

