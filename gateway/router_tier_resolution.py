"""Name the model and account behind a shienga auto-router ``hermes-*`` tier.

``model.default: hermes-medium`` is a router POLICY, not a model, and the provider it
runs under is the generic ``custom`` router hop. A session banner that stopped at
those two lines named the hop instead of the thing (operator-reported from a ``/new``
notice), while the router already publishes what each tier currently resolves to.

This module reads that snapshot and returns the banner's two leading lines: the
concrete model the tier is serving, and the account serving it. Read-only and
fail-open by design — an absent, unreadable or unresolved snapshot returns exactly the
lines the banner rendered before, so the only possible cost is losing the detail.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

from agent.i18n import t

# The router's tier namespace. ``auto-*`` categories are not served to this gateway.
_TIER_PREFIX = "hermes-"


def _router_resolved_path() -> Path:
    """Path to the auto-router's live category -> concrete-model snapshot."""
    state_home = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local" / "state")
    return state_home / "shienga" / "auto-router" / "resolved.json"


def router_resolved_for_tier(model: str) -> dict:
    """The router's live resolution for a tier, else ``{}``.

    Returns ``{"model": ..., "provider": ...}`` — the concrete model the tier is
    serving and the account serving it (account label, else account id, else the
    provider family). The banner uses both to name what actually runs instead of the
    router placeholder (``custom``) and the bare category.
    """
    name = str(model or "").strip()
    if not name.startswith(_TIER_PREFIX):
        return {}
    try:
        data = json.loads(_router_resolved_path().read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        return {}
    entry = (data.get("resolved") or {}).get(name) or {}
    resolved_model = str(entry.get("model") or "").strip()
    if not resolved_model or resolved_model == name:
        return {}
    provider = str(
        entry.get("executor_label") or entry.get("executor") or entry.get("provider") or ""
    ).strip()
    return {"model": resolved_model, "provider": provider}


def router_tier_banner_lines(model: str, provider: str) -> list[str]:
    """The banner's model + provider lines, with the router's resolution applied.

    Without a resolution these are the plain configured lines, so a caller never has
    to branch: the router placeholder and the bare category are what remains.
    """
    model_line = t("gateway.session.info_model", model=model)
    routed = router_resolved_for_tier(model)
    if routed.get("model"):
        # The router pins the tier as the model; name the concrete model it is
        # serving so the banner does not stop at the category.
        model_line = f"{model_line} → `{routed['model']}`"
    # ``custom`` names only the router hop; report the account that answered instead.
    provider_name = routed.get("provider") or provider or "openrouter"
    return [model_line, t("gateway.session.info_provider", provider=provider_name)]
