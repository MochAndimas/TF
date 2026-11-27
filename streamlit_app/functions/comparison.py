"""Keep dashboard requests and cached responses tied to the selected period."""
import streamlit as st


def select_comparison(period):
    st.session_state["analytics_comparison"] = {
        "This Month": "month_to_date", "Last Month": "previous_month",
    }.get(period, "previous_period")


def comparison_cache_key():
    page = str(st.query_params.get("page", ""))
    entries = st.session_state.get("chart_growth_comparisons", {}).get(page, {})
    sections = tuple(
        (key, entry.get("scope"), entry["dates"], entry["period"], entry["order"])
        for key, entry in sorted(entries.items())
        if st.session_state.get(f"{key}_compare", False)
    )
    return ("comparison-v4", st.session_state.get("analytics_comparison", "previous_period"), sections)


def active_chart_comparison(dates=None, scope=None):
    """Resolve enabled comparisons within one page and metric section."""
    page = str(st.query_params.get("page", ""))
    entries = st.session_state.get("chart_growth_comparisons", {}).get(page, {})
    candidates = [entry for key, entry in entries.items()
                  if st.session_state.get(f"{key}_compare", False)
                  and (scope is None or entry.get("scope") == scope)
                  and (dates is None or tuple(entry["dates"]) == tuple(dates))]
    return max(candidates, key=lambda entry: entry["order"], default=None)


def update_chart_growth(key, dates, page, scope=None):
    """Widget callback: update growth before the page's metrics are rendered."""
    from datetime import timedelta
    import pandas as pd
    from app.utils.period_comparison import previous_period_range

    registry = dict(st.session_state.get("chart_growth_comparisons", {}))
    entries = dict(registry.get(page, {}))
    entries.pop(key, None)
    if st.session_state.get(f"{key}_compare", False):
        start, end = dates
        mode = st.session_state.get(f"{key}_compare_mode", "Previous period")
        if mode == "Previous year":
            period = ((pd.Timestamp(start) - pd.DateOffset(years=1)).date(),
                      (pd.Timestamp(end) - pd.DateOffset(years=1)).date())
        elif mode == "Custom":
            period = st.session_state.get(f"{key}_compare_dates", (
                start - timedelta(days=(end - start).days + 1), start - timedelta(days=1)))
        else:
            period = previous_period_range(start, end, mode=st.session_state.get("analytics_comparison", "previous_period"))
        if len(period) == 2 and period[0] <= period[1]:
            order = st.session_state.get("chart_growth_order", 0) + 1
            st.session_state["chart_growth_order"] = order
            entries[key] = {"dates": tuple(dates), "period": tuple(period), "order": order, "scope": scope}
    registry[page] = entries
    st.session_state["chart_growth_comparisons"] = registry
