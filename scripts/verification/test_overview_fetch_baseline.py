"""Preserve Overview request ordering, cache decisions and error handling."""

import asyncio
import json
from contextlib import nullcontext
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from streamlit_app.page import overview


SNAPSHOT = Path(__file__).parent / "fixtures" / "overview_fetch_baseline.json"
DAY = date(2026, 11, 2)


def payload_for(uri):
    metric = {"current_period": {"metrics": {"total_ad_cost": 1, "active_user": 1,
                                               "cost_leads": 1, "cost_to_revenue_cost": 1, "ctr": 1}}}
    data = {"cost_metrics_with_growth": metric, "stickiness_with_growth": metric,
            "metrics_with_growth": metric, "daily_rows": [{"date": "2026-11-02"}],
            "cost_to_revenue_modes": {mode: {"metrics_with_growth": metric}
                                      for mode in ("user_acquisition", "brand_awareness")}}
    return {"data": data, "source": uri}


async def collect_scenario(allow_install, failure):
    state = {"access_token": "synthetic", "allowed_pages": ["install"] if allow_install else []}
    errors, calls = [], []
    st = SimpleNamespace(session_state=state, spinner=lambda *_: nullcontext(), error=errors.append)

    async def fetch(**kwargs):
        calls.append([kwargs["uri"], kwargs["params"].get("source")])
        ok = kwargs["uri"] != failure
        return SimpleNamespace(ok=ok, raw=payload_for(kwargs["uri"]) if ok else None,
                               message="synthetic failure" if not ok else None)

    with patch.object(overview, "st", st), patch.object(overview, "fetch_api_result", fetch):
        selected = (DAY.isoformat(), DAY.isoformat())
        first = await overview._ensure_overview_payloads("synthetic", DAY, DAY, selected)
        first_calls = list(calls)
        first_state = json.loads(json.dumps(state, default=str))
        calls.clear()
        second = await overview._ensure_overview_payloads("synthetic", DAY, DAY, selected)
        return {"first": first, "calls": first_calls, "state": first_state,
                "second": second, "second_calls": calls, "errors": errors}


@pytest.mark.parametrize("allow_install,failure", [
    (False, None), (True, None), (True, "install/analytics"),
    (True, "overview/leads-acquisition"), (True, "overview/active-users"),
])
def test_overview_fetch_matches_pre_refactor_baseline(allow_install, failure):
    key = f"{allow_install}:{failure}"
    expected = json.loads(SNAPSHOT.read_text(encoding="utf-8"))
    assert asyncio.run(collect_scenario(allow_install, failure)) == expected[key]


def test_range_change_and_incomplete_cache_refetch_only_affected_payloads():
    async def scenario():
        state = {"access_token": "synthetic", "allowed_pages": ["install"]}
        calls = []
        st = SimpleNamespace(session_state=state, spinner=lambda *_: nullcontext(), error=lambda *_: None)

        async def fetch(**kwargs):
            calls.append(kwargs["uri"])
            return SimpleNamespace(ok=True, raw=payload_for(kwargs["uri"]), message=None)

        with patch.object(overview, "st", st), patch.object(overview, "fetch_api_result", fetch):
            assert await overview._ensure_overview_payloads("synthetic", DAY, DAY, ("first",))
            calls.clear()
            assert await overview._ensure_overview_payloads("synthetic", DAY, DAY, ("second",))
            assert calls == ["overview/campaign-cost", "overview/active-users", "overview/active-users",
                             "overview/active-users", "install/analytics", "overview/leads-acquisition",
                             "overview/brand-awareness", "overview/remarketing"]
            calls.clear()
            state["overview_brand_payload"] = {"data": {}}
            assert await overview._ensure_overview_payloads("synthetic", DAY, DAY, ("second",))
            assert calls == ["overview/brand-awareness"]

    asyncio.run(scenario())
