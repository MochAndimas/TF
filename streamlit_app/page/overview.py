"""Streamlit renderer for the main Overview page."""

from streamlit_app.functions.chart_comparison import ChartComparison

from streamlit_app.functions.comparison import comparison_cache_key

import asyncio

import pandas as pd
import streamlit as st

from streamlit_app.functions.api import ApiClientResult, fetch_api_result
from streamlit_app.functions.charting import campaign_figure_from_payload
from streamlit_app.functions.metrics import (
    _render_metric_with_growth,
    _campaign_format_growth,
    _campaign_format_number,
    render_brand_awareness_metric_cards,
    render_overview_cost_to_revenue_metric_cards,
    render_overview_cost_metric_cards,
    render_overview_leads_metric_cards,
    render_overview_metric_cards,
)
from streamlit_app.page.campaign_components.common import render_period_filter
from streamlit_app.page.install import _build_daily_figure as build_install_daily_figure
from streamlit_app.page.install import _combine_install_data as combine_install_data
from streamlit_app.page.install import _daily_dataframe as install_daily_dataframe
from streamlit_app.page.install import _normalize_apple_data as normalize_apple_install_data
from streamlit_app.page.overview_components.charts import (
    build_cost_to_deposit_ratio_figure,
    build_cost_vs_deposit_figure,
)
from streamlit_app.page.overview_components.formatting import (
    apply_currency_to_ua_figure,
    apply_currency_to_ua_table,
    render_currency_toggle,
    set_transparent_chart_background,
)

PAGE_STYLE = """
<style>
.campaign-title {
    text-align: center;
    font-size: 3rem;
    font-weight: 800;
    margin-bottom: 1rem;
}
.metric-section-title {
    text-align: center;
    font-size: 2.6rem;
    font-weight: 800;
    margin: 1.6rem 0 1.1rem 0;
}
</style>
"""


def _format_campaign_source_table(rows: list[dict[str, object]]) -> pd.DataFrame:
    table_df = pd.DataFrame(rows)
    if table_df.empty:
        return table_df

    table_df = table_df.rename(
        columns={
            "source": "Source",
            "spend": "Spend",
            "impressions": "Impressions",
            "clicks": "Clicks",
            "ctr": "CTR",
            "cpm": "CPM",
            "cpc": "CPC",
        }
    )
    ordered_columns = ["Source", "Spend", "Impressions", "Clicks", "CTR", "CPM", "CPC"]
    table_df = table_df[[column for column in ordered_columns if column in table_df.columns]]
    for numeric_column in ("Spend", "Impressions", "Clicks", "CTR", "CPM", "CPC"):
        table_df[numeric_column] = pd.to_numeric(table_df[numeric_column], errors="coerce").fillna(0)

    table_df["Spend"] = table_df["Spend"].apply(lambda value: f"Rp {float(value):,.0f}")
    table_df["Impressions"] = table_df["Impressions"].apply(lambda value: f"{int(value):,}")
    table_df["Clicks"] = table_df["Clicks"].apply(lambda value: f"{int(value):,}")
    table_df["CTR"] = table_df["CTR"].apply(lambda value: f"{float(value):.2f}%")
    table_df["CPM"] = table_df["CPM"].apply(lambda value: f"Rp {float(value):,.2f}")
    table_df["CPC"] = table_df["CPC"].apply(lambda value: f"Rp {float(value):,.2f}")
    return table_df


def _render_overall_source_breakdown(section_data: dict[str, object], *, title_prefix: str) -> None:
    breakdown_data = section_data.get("performance_by_source", {})
    source_rows = breakdown_data.get("table_rows", [])
    table_df = _format_campaign_source_table(source_rows)
    pie_figure = set_transparent_chart_background(
        campaign_figure_from_payload(
            breakdown_data.get("pie_chart", {}).get("figure"),
            f"{title_prefix} Cost by Source",
        )
    )
    pie_figure.update_layout(height=430)

    left_column, right_column = st.columns(2, gap="small")
    with left_column:
        with st.container(border=True):
            st.markdown(f"### {title_prefix} by Source Table")
            if table_df.empty:
                st.info("No source breakdown data for selected period.")
            else:
                st.dataframe(table_df, width="stretch", hide_index=True, height=380)
    with right_column:
        with st.container(border=True):
            st.plotly_chart(pie_figure, width="stretch")


def _has_metric(payload: dict, *path: str) -> bool:
    current = payload
    for key in path:
        if not isinstance(current, dict):
            return False
        current = current.get(key, {})
    return bool(current)


def _raw_payload_or_error(result: ApiClientResult | None, fallback_message: str) -> dict[str, object] | None:
    """Return legacy-shaped raw payload when an API result succeeds."""
    if result is None:
        st.error(fallback_message)
        return None
    if result.ok and isinstance(result.raw, dict):
        return result.raw
    st.error(result.message or fallback_message)
    return None


def _render_install_metric_cards(install_payload: dict[str, object]) -> None:
    summary_payload = install_payload.get("metrics", {})
    all_time = install_payload.get("all_time", {})
    current_metrics = summary_payload.get("current_period", {}).get("metrics", {})
    growth_metrics = summary_payload.get("growth_percentage", {})
    cards = [
        ("All-time Install", "all_time_installers", all_time.get("installers", 0), None),
        ("Active Devices", "active_devices", current_metrics.get("active_devices", 0), growth_metrics.get("active_devices", 0.0)),
        ("Install", "installers", current_metrics.get("installers", 0), growth_metrics.get("installers", 0.0)),
        ("Uninstall", "uninstallers", current_metrics.get("uninstallers", 0), growth_metrics.get("uninstallers", 0.0)),
    ]

    for column, (label, key, raw_value, growth_value) in zip(st.columns(4, gap="small"), cards):
        with column:
            with st.container(border=True):
                delta_color = "inverse" if key == "uninstallers" else "normal"
                if growth_value is None:
                    st.metric(label=label, value=_campaign_format_number(raw_value))
                    continue
                if growth_value == 0:
                    delta_color = "off"
                _render_metric_with_growth(st,
                    label=label,
                    value=_campaign_format_number(raw_value),
                    delta=_campaign_format_growth(growth_value, summary_payload),
                    delta_color=delta_color,
                )


async def _ensure_overview_payloads(host: str, start_date, end_date, selected_range) -> bool:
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


async def show_overview_page(host: str) -> None:
    st.markdown(PAGE_STYLE, unsafe_allow_html=True)
    st.markdown('<div class="campaign-title">Overview Ads</div>', unsafe_allow_html=True)

    selected_dates = render_period_filter("overview")
    if selected_dates is None:
        return
    start_date, end_date = selected_dates

    selected_range = (start_date, end_date) + comparison_cache_key()
    if not await _ensure_overview_payloads(host, start_date, end_date, selected_range):
        return

    st.markdown('<div class="metric-section-title">FireBase Active User</div>', unsafe_allow_html=True)
    source_options = {"App + Web": "app_web", "App": "app", "Web": "web"}
    source_col_left, source_col_right = st.columns([1, 3], gap="small")
    with source_col_left:
        selected_source = st.selectbox("Source", options=list(source_options.keys()), index=0, key="overview_active_users_source")
    with source_col_right:
        st.empty()

    selected_source_key = source_options[selected_source]
    active_data = st.session_state.get("overview_active_users_payload_by_source", {}).get(selected_source_key, {}).get("data", {})
    compare = ChartComparison(host, selected_dates, "overview_active", "overview/active-users", active_data, params={"source": selected_source_key})
    stickiness_summary = active_data.get("stickiness_with_growth", {})
    active_chart_figure = set_transparent_chart_background(campaign_figure_from_payload(active_data.get("active_users_chart", {}).get("figure"), f"FireBase Active User {selected_source.upper()}"))
    active_chart_figure.update_layout(height=430)
    render_overview_metric_cards(st, stickiness_summary)
    with st.container(border=True):
        await compare.render(active_chart_figure, width="stretch")

    if "install" in st.session_state.get("allowed_pages", []):
        st.markdown('<div class="metric-section-title">App Install</div>', unsafe_allow_html=True)
        install_payload = st.session_state.get("overview_install_payload", {}).get("data", {})
        install_platform_options = {
            "Overall": "overall",
            "Google Play Console": "google_play",
            "Apple App Store": "apple_app_store",
        }
        platform_column, _ = st.columns([1, 3], gap="small")
        with platform_column:
            selected_install_platform = st.selectbox(
                "Platform",
                options=list(install_platform_options.keys()),
                index=0,
                key="overview_install_platform",
            )
        selected_install_platform_key = install_platform_options[selected_install_platform]
        if selected_install_platform_key == "overall":
            install_data = combine_install_data(
                install_payload,
                install_payload.get("apple", {}),
            )
        elif selected_install_platform_key == "apple_app_store":
            install_data = normalize_apple_install_data(install_payload.get("apple", {}))
        else:
            install_data = install_payload
        _render_install_metric_cards(install_data)
        install_daily_df = install_daily_dataframe(install_data.get("daily_rows", []))
        install_compare = ChartComparison(host, selected_dates, "overview_install", "install/analytics", install_payload)
        install_daily_figure = install_compare.figure(lambda data, dates: build_install_daily_figure(install_daily_dataframe(
            (combine_install_data(data, data.get("apple", {})) if selected_install_platform_key == "overall"
             else normalize_apple_install_data(data.get("apple", {})) if selected_install_platform_key == "apple_app_store"
             else data).get("daily_rows", [])
        )))
        install_daily_figure = set_transparent_chart_background(install_daily_figure)
        install_daily_figure.update_layout(title=f"Daily Installs - {selected_install_platform}", height=440)
        with st.container(border=True):
            await install_compare.render(install_daily_figure, width="stretch")

    overview_data = st.session_state.get("overview_campaign_cost_payload", {}).get("data", {})
    cost_summary = overview_data.get("cost_metrics_with_growth", {})
    cost_charts = overview_data.get("cost_breakdown_charts", {})
    st.markdown('<div class="metric-section-title">Ad Cost Spend</div>', unsafe_allow_html=True)
    render_overview_cost_metric_cards(st, cost_summary)
    pie_figures = [
        set_transparent_chart_background(campaign_figure_from_payload(cost_charts.get("cost_by_campaign_type", {}).get("figure"), "Cost by Campaign Type")),
        set_transparent_chart_background(campaign_figure_from_payload(cost_charts.get("ua_cost_by_platform", {}).get("figure"), "User Acquisition Cost by Platform")),
        set_transparent_chart_background(campaign_figure_from_payload(cost_charts.get("ba_cost_by_platform", {}).get("figure"), "Brand Awareness Cost by Platform")),
        set_transparent_chart_background(campaign_figure_from_payload(cost_charts.get("remarketing_cost_by_platform", {}).get("figure"), "Remarketing Cost by Platform")),
    ]
    for figure in pie_figures:
        figure.update_layout(height=420)
    for column, figure in zip(st.columns(4, gap="small"), pie_figures):
        with column:
            with st.container(border=True):
                await compare.render(figure, width="stretch")

    leads_data = st.session_state.get("overview_leads_payload", {}).get("data", {})
    brand_data = st.session_state.get("overview_brand_payload", {}).get("data", {})
    remarketing_data = st.session_state.get("overview_remarketing_payload", {}).get("data", {})
    st.markdown('<div class="metric-section-title">Overall Performance Campaign</div>', unsafe_allow_html=True)
    performance_options = {"User Acquisition": "user_acquisition", "Brand Awareness": "brand_awareness", "Remarketing": "remarketing"}
    _, performance_control, _ = st.columns([1.2, 1.2, 1.2], gap="small")
    with performance_control:
        selected_performance_label = st.selectbox("Campaign Performance Type", options=list(performance_options.keys()), index=0, key="overview_campaign_performance_type")

    if performance_options[selected_performance_label] == "brand_awareness":
        compare = ChartComparison(host, selected_dates, "overview_brand", "overview/brand-awareness", brand_data)
        render_brand_awareness_metric_cards(st, brand_data.get("metrics_with_growth", {}), "")
        _render_overall_source_breakdown(brand_data, title_prefix="Brand Awareness")
        brand_spend_figure = set_transparent_chart_background(campaign_figure_from_payload(brand_data.get("spend_chart", {}).get("figure"), "Overall Brand Awareness Spend - All Platforms"))
        brand_performance_figure = set_transparent_chart_background(campaign_figure_from_payload(brand_data.get("performance_chart", {}).get("figure"), "Overall Brand Awareness Performance - All Platforms"))
        brand_spend_figure.update_layout(height=430)
        brand_performance_figure.update_layout(height=430)
        for column, figure in zip(st.columns(2, gap="small"), [brand_spend_figure, brand_performance_figure]):
            with column:
                with st.container(border=True):
                    await compare.render(figure, width="stretch")
    elif performance_options[selected_performance_label] == "remarketing":
        compare = ChartComparison(host, selected_dates, "overview_remarketing", "overview/remarketing", remarketing_data)
        render_brand_awareness_metric_cards(st, remarketing_data.get("metrics_with_growth", {}), "")
        _render_overall_source_breakdown(remarketing_data, title_prefix="Remarketing")
        remarketing_spend_figure = set_transparent_chart_background(campaign_figure_from_payload(remarketing_data.get("spend_chart", {}).get("figure"), "Overall Remarketing Spend - All Platforms"))
        remarketing_performance_figure = set_transparent_chart_background(campaign_figure_from_payload(remarketing_data.get("performance_chart", {}).get("figure"), "Overall Remarketing Performance - All Platforms"))
        remarketing_spend_figure.update_layout(height=430)
        remarketing_performance_figure.update_layout(height=430)
        for column, figure in zip(st.columns(2, gap="small"), [remarketing_spend_figure, remarketing_performance_figure]):
            with column:
                with st.container(border=True):
                    await compare.render(figure, width="stretch")
    else:
        compare = ChartComparison(host, selected_dates, "overview_leads", "overview/leads-acquisition", leads_data)
        leads_currency_unit = "IDR"
        render_overview_leads_metric_cards(st, leads_data.get("metrics_with_growth", {}), currency_unit=leads_currency_unit)

        leads_by_source = leads_data.get("leads_by_source", {})
        leads_table_df = pd.DataFrame(leads_by_source.get("table_rows", []))
        if not leads_table_df.empty:
            leads_table_df = leads_table_df.rename(columns={"source": "Source", "cost": "Cost", "impressions": "Impressions", "clicks": "Clicks", "leads": "Register", "cost_per_lead": "Cost/Register"})
            desired_columns = ["Source", "Cost", "Impressions", "Clicks", "Register", "Cost/Register"]
            leads_table_df = leads_table_df[[column for column in desired_columns if column in leads_table_df.columns]]
            for column_name in ("Cost", "Impressions", "Clicks", "Register", "Cost/Register"):
                leads_table_df[column_name] = pd.to_numeric(leads_table_df[column_name], errors="coerce").fillna(0)
            leads_table_df = apply_currency_to_ua_table(leads_table_df, leads_currency_unit)

        leads_pie_figure = set_transparent_chart_background(campaign_figure_from_payload(leads_by_source.get("pie_chart", {}).get("figure"), "Register by Source"))
        leads_pie_figure.update_layout(height=430)
        leads_source_left, leads_source_right = st.columns(2, gap="small")
        with leads_source_left:
            with st.container(border=True):
                st.markdown("### Register by Source Table")
                if leads_table_df.empty:
                    st.info("No register source data for selected period.")
                else:
                    st.dataframe(leads_table_df, width="stretch", hide_index=True, height=380)
        with leads_source_right:
            with st.container(border=True):
                st.plotly_chart(leads_pie_figure, width="stretch")

        cost_vs_leads_figure = set_transparent_chart_background(campaign_figure_from_payload(leads_data.get("cost_vs_leads_chart", {}).get("figure"), "Overall Cost per Register - All Platforms"))
        cost_vs_leads_figure = apply_currency_to_ua_figure(cost_vs_leads_figure, chart_type="cost_vs_leads", currency_unit=leads_currency_unit)
        cost_vs_leads_figure.update_layout(height=430)
        leads_per_day_figure = set_transparent_chart_background(campaign_figure_from_payload(leads_data.get("leads_per_day_chart", {}).get("figure"), "Register per Day"))
        leads_per_day_figure.update_layout(height=430)
        for column, figure in zip(st.columns(2, gap="small"), [cost_vs_leads_figure, leads_per_day_figure]):
            with column:
                with st.container(border=True):
                    await compare.render(figure, width="stretch")

    st.markdown('<div class="metric-section-title">Cost to Revenue</div>', unsafe_allow_html=True)
    cost_to_revenue_options = {
        "User Acquisition": {
            "key": "user_acquisition",
            "cost_label": "User Acquisition Cost",
            "revenue_label": "First Deposit",
        },
        "Brand Awareness": {
            "key": "brand_awareness",
            "cost_label": "Brand Awareness Cost",
            "revenue_label": "Brand Awareness Revenue",
        },
        "Remarketing": {
            "key": "remarketing",
            "cost_label": "Remarketing Cost",
            "revenue_label": "Remarketing Deposit",
        },
        "Overall": {
            "key": "overall",
            "cost_label": "Overall Cost",
            "revenue_label": "Overall Revenue",
        },
    }
    _, control_left, control_right, _ = st.columns([1, 0.75, 1.15, 1], gap="small")
    with control_left:
        _, currency_column = st.columns([0.2, 0.8], gap="small")
        with currency_column:
            cost_to_revenue_currency_unit = render_currency_toggle("overview_cost_to_revenue_currency_unit")
    with control_right:
        cost_to_revenue_labels = list(cost_to_revenue_options.keys())
        default_cost_to_revenue_index = cost_to_revenue_labels.index("Overall")
        selected_cost_to_revenue_label = st.selectbox(
            "Cost to Revenue Type",
            options=cost_to_revenue_labels,
            index=default_cost_to_revenue_index,
            key="overview_cost_to_revenue_type",
        )
    selected_cost_to_revenue = cost_to_revenue_options[selected_cost_to_revenue_label]
    revenue_compare = ChartComparison(host, selected_dates, "overview_cost_revenue", "overview/leads-acquisition", leads_data).for_section("cost_revenue")
    revenue_data = await revenue_compare.metrics_payload()
    cost_to_revenue_modes = revenue_data.get("cost_to_revenue_modes", {})
    selected_cost_to_revenue_payload = cost_to_revenue_modes.get(selected_cost_to_revenue["key"], {})
    selected_cost_to_revenue_metrics = selected_cost_to_revenue_payload.get("metrics_with_growth") or revenue_data.get("metrics_with_growth", {})
    render_overview_cost_to_revenue_metric_cards(
        st,
        selected_cost_to_revenue_metrics,
        currency_unit=cost_to_revenue_currency_unit,
        cost_label=selected_cost_to_revenue["cost_label"],
        revenue_label=selected_cost_to_revenue["revenue_label"],
    )

    cost_to_revenue_rows = (selected_cost_to_revenue_payload.get("chart") or revenue_data.get("cost_to_revenue_chart", {})).get("rows", [])
    compare = revenue_compare
    def comparison_revenue_rows(data):
        return (data.get("cost_to_revenue_modes", {}).get(selected_cost_to_revenue["key"], {}).get("chart")
                or data.get("cost_to_revenue_chart", {})).get("rows", [])
    cost_vs_deposit_figure = compare.figure(lambda data, dates: build_cost_vs_deposit_figure(
        comparison_revenue_rows(data), cost_to_revenue_currency_unit, selected_cost_to_revenue["revenue_label"]))
    cost_to_deposit_ratio_figure = compare.figure(lambda data, dates: build_cost_to_deposit_ratio_figure(
        comparison_revenue_rows(data), selected_cost_to_revenue["revenue_label"]))
    cost_vs_deposit_figure.update_layout(height=460)
    cost_to_deposit_ratio_figure.update_layout(height=460)
    for column, figure in zip(st.columns(2, gap="small"), [cost_vs_deposit_figure, cost_to_deposit_ratio_figure]):
        with column:
            with st.container(border=True):
                await compare.render(figure, width="stretch")
