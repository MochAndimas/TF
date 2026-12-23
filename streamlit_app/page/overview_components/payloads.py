"""Payload retrieval and cache decisions for the Overview page."""

import asyncio

from streamlit_app.functions.api import ApiClientResult


def _has_metric(payload: dict, *path: str) -> bool:
    current = payload
    for key in path:
        if not isinstance(current, dict):
            return False
        current = current.get(key, {})
    return bool(current)


def _raw_payload_or_error(result: ApiClientResult | None, fallback_message: str, *, st) -> dict[str, object] | None:
    """Return legacy-shaped raw payload when an API result succeeds."""
    if result is None:
        st.error(fallback_message)
        return None
    if result.ok and isinstance(result.raw, dict):
        return result.raw
    st.error(result.message or fallback_message)
    return None


async def _ensure_overview_payloads(host: str, start_date, end_date, selected_range, *, st, fetch_api_result, _has_metric, _raw_payload_or_error) -> bool:
    cached_cost_payload = st.session_state.get("overview_campaign_cost_payload", {})
    cached_active_payload_map = st.session_state.get("overview_active_users_payload_by_source", {})
    cached_install_payload = st.session_state.get("overview_install_payload", {})
    cached_leads_payload = st.session_state.get("overview_leads_payload", {})
    cached_brand_payload = st.session_state.get("overview_brand_payload", {})
    cached_remarketing_payload = st.session_state.get("overview_remarketing_payload", {})
    can_view_install = "install" in st.session_state.get("allowed_pages", [])

    should_fetch_cost = (
        "overview_campaign_cost_payload" not in st.session_state
        or not _has_metric(cached_cost_payload, "data", "cost_metrics_with_growth", "current_period", "metrics", "total_ad_cost")
        or st.session_state.get("overview_cost_range") != selected_range
    )
    should_fetch_active = (
        "overview_active_users_payload_by_source" not in st.session_state
        or not _has_metric(cached_active_payload_map.get("app", {}), "data", "stickiness_with_growth", "current_period", "metrics", "active_user")
        or not _has_metric(cached_active_payload_map.get("web", {}), "data", "stickiness_with_growth", "current_period", "metrics", "active_user")
        or not _has_metric(cached_active_payload_map.get("app_web", {}), "data", "stickiness_with_growth", "current_period", "metrics", "active_user")
        or st.session_state.get("overview_active_range") != selected_range
    )
    should_fetch_install = can_view_install and (
        "overview_install_payload" not in st.session_state
        or not _has_metric(cached_install_payload, "data", "daily_rows")
        or st.session_state.get("overview_install_range") != selected_range
    )
    should_fetch_leads = (
        "overview_leads_payload" not in st.session_state
        or not _has_metric(cached_leads_payload, "data", "metrics_with_growth", "current_period", "metrics", "cost_leads")
        or not _has_metric(cached_leads_payload, "data", "cost_to_revenue_modes", "user_acquisition", "metrics_with_growth", "current_period", "metrics", "cost_to_revenue_cost")
        or not _has_metric(cached_leads_payload, "data", "cost_to_revenue_modes", "brand_awareness", "metrics_with_growth", "current_period", "metrics", "cost_to_revenue_cost")
        or st.session_state.get("overview_leads_range") != selected_range
    )
    should_fetch_brand = (
        "overview_brand_payload" not in st.session_state
        or not _has_metric(cached_brand_payload, "data", "metrics_with_growth", "current_period", "metrics", "ctr")
        or st.session_state.get("overview_brand_range") != selected_range
    )
    should_fetch_remarketing = (
        "overview_remarketing_payload" not in st.session_state
        or not _has_metric(cached_remarketing_payload, "data", "metrics_with_growth", "current_period", "metrics", "ctr")
        or st.session_state.get("overview_remarketing_range") != selected_range
    )

    if not any([should_fetch_cost, should_fetch_active, should_fetch_install, should_fetch_leads, should_fetch_brand, should_fetch_remarketing]):
        return True

    if not st.session_state.get("access_token"):
        st.error("Session invalid. Please log in again.")
        return False

    result_cost = result_leads = result_brand = result_remarketing = None
    result_install = None
    result_app = result_web = result_combined = None
    with st.spinner("Fetching data..."):
        if should_fetch_cost:
            result_cost = await fetch_api_result(st=st, host=host, uri="overview/campaign-cost", method="GET", params={"start_date": start_date.isoformat(), "end_date": end_date.isoformat()})
        if should_fetch_active:
            result_app, result_web, result_combined = await asyncio.gather(
                fetch_api_result(st=st, host=host, uri="overview/active-users", method="GET", params={"start_date": start_date.isoformat(), "end_date": end_date.isoformat(), "source": "app"}),
                fetch_api_result(st=st, host=host, uri="overview/active-users", method="GET", params={"start_date": start_date.isoformat(), "end_date": end_date.isoformat(), "source": "web"}),
                fetch_api_result(st=st, host=host, uri="overview/active-users", method="GET", params={"start_date": start_date.isoformat(), "end_date": end_date.isoformat(), "source": "app_web"}),
            )
        if should_fetch_install:
            result_install = await fetch_api_result(
                st=st,
                host=host,
                uri="install/analytics",
                method="GET",
                params={
                    "start_date": start_date.isoformat(),
                    "end_date": end_date.isoformat(),
                    "package_name": "all",
                    "country": "all",
                },
            )
        if should_fetch_leads:
            result_leads = await fetch_api_result(st=st, host=host, uri="overview/leads-acquisition", method="GET", params={"start_date": start_date.isoformat(), "end_date": end_date.isoformat()})
        if should_fetch_brand:
            result_brand = await fetch_api_result(st=st, host=host, uri="overview/brand-awareness", method="GET", params={"start_date": start_date.isoformat(), "end_date": end_date.isoformat()})
        if should_fetch_remarketing:
            result_remarketing = await fetch_api_result(st=st, host=host, uri="overview/remarketing", method="GET", params={"start_date": start_date.isoformat(), "end_date": end_date.isoformat()})

    if should_fetch_cost:
        response_cost = _raw_payload_or_error(result_cost, "Failed to fetch overview campaign cost.")
        if response_cost is None:
            return False
        st.session_state["overview_campaign_cost_payload"] = response_cost
        st.session_state["overview_cost_range"] = selected_range
    if should_fetch_leads:
        response_leads = _raw_payload_or_error(result_leads, "Failed to fetch overview register acquisition.")
        if response_leads is None:
            return False
        st.session_state["overview_leads_payload"] = response_leads
        st.session_state["overview_leads_range"] = selected_range
    if should_fetch_brand:
        response_brand = _raw_payload_or_error(result_brand, "Failed to fetch overview brand awareness.")
        if response_brand is None:
            return False
        st.session_state["overview_brand_payload"] = response_brand
        st.session_state["overview_brand_range"] = selected_range
    if should_fetch_remarketing:
        response_remarketing = _raw_payload_or_error(result_remarketing, "Failed to fetch overview remarketing.")
        if response_remarketing is None:
            return False
        st.session_state["overview_remarketing_payload"] = response_remarketing
        st.session_state["overview_remarketing_range"] = selected_range
    if should_fetch_active:
        response_app = _raw_payload_or_error(result_app, "Failed to fetch overview active users.")
        response_web = _raw_payload_or_error(result_web, "Failed to fetch overview active users.")
        response_combined = _raw_payload_or_error(result_combined, "Failed to fetch overview active users.")
        if not response_app or not response_web or not response_combined:
            return False
        st.session_state["overview_active_users_payload_by_source"] = {"app": response_app, "web": response_web, "app_web": response_combined}
        st.session_state["overview_active_range"] = selected_range
    if should_fetch_install:
        response_install = _raw_payload_or_error(result_install, "Failed to fetch overview install analytics.")
        if response_install is not None:
            st.session_state["overview_install_payload"] = response_install
            st.session_state["overview_install_range"] = selected_range
    return True
