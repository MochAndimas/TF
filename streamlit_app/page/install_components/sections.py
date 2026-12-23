"""Metric cards and sections for Install analytics."""

import streamlit as st

from streamlit_app.functions.metrics import _render_metric_with_growth, _campaign_format_growth
from streamlit_app.page.campaign_components.common import set_transparent_chart_background
from streamlit_app.page.install_components.data import (
    _daily_dataframe, _details_dataframe, _normalize_apple_data, _overview_platform_frame,
)
from streamlit_app.page.install_components.figures import (
    _build_overview_figure, _build_active_device_trend_figure, _build_daily_figure,
)


def _fmt_int(value) -> str:
    return f"{int(float(value or 0)):,.0f}"


def _fmt_float(value) -> str:
    return f"{float(value or 0):,.2f}"


def _render_metric_card(
    *,
    label: str,
    value: str,
    growth_value: float | None = None,
    summary: dict | None = None,
    delta_color: str = "normal",
) -> None:
    if growth_value is None:
        st.metric(label=label, value=value)
        return

    _render_metric_with_growth(st,
        label=label,
        value=value,
        delta=_campaign_format_growth(growth_value, summary),
        delta_color="off" if growth_value == 0 else delta_color,
    )


def _render_metrics(metrics: dict[str, object], all_time: dict[str, object] | None = None) -> None:
    current = metrics.get("current_period", {}).get("metrics", {})
    growth = metrics.get("growth_percentage", {})
    all_time = all_time or {}
    top_specs = [
        (
            "All-time Installers",
            _fmt_int(all_time.get("installers")),
            None,
            "normal",
        ),
        (
            "Active Devices",
            _fmt_int(current.get("active_devices")),
            growth.get("active_devices", 0.0),
            "normal",
        ),
    ]
    bottom_specs = [
        ("Installers", "installers", _fmt_int(current.get("installers"))),
        ("Uninstallers", "uninstallers", _fmt_int(current.get("uninstallers"))),
        ("Net Installs", "net_installs", _fmt_int(current.get("net_installs"))),
        ("Churn Rate", "churn_rate", f"{_fmt_float(current.get('churn_rate'))}%"),
    ]

    for column, (label, value, growth_value, delta_color) in zip(st.columns(2, gap="small"), top_specs):
        with column:
            with st.container(border=True):
                _render_metric_card(
                    label=label,
                    value=value,
                    growth_value=growth_value,
                    summary=metrics,
                    delta_color=delta_color,
                )

    for column, (label, key, value) in zip(st.columns(4, gap="small"), bottom_specs):
        with column:
            with st.container(border=True):
                _render_metric_card(
                    label=label,
                    value=value,
                    growth_value=growth.get(key, 0.0),
                    summary=metrics,
                    delta_color="inverse" if key in {"uninstallers", "churn_rate"} else "normal",
                )


async def _render_overview(play: dict[str, object], apple: dict[str, object], compare) -> None:
    normalized_apple = _normalize_apple_data(apple)
    st.markdown("### Google Play")
    _render_metrics(play.get("metrics", {}), play.get("all_time", {}))
    st.markdown("### Apple App Store")
    _render_metrics(normalized_apple.get("metrics", {}), normalized_apple.get("all_time", {}))

    overview_df = _overview_platform_frame(play, apple)
    figure = set_transparent_chart_background(compare.figure(lambda data, dates: _build_overview_figure(_overview_platform_frame(data, data.get("apple", {})))))
    figure.update_layout(height=460)
    with st.container(border=True):
        await compare.render(figure, width="stretch")

    trend_figure = set_transparent_chart_background(compare.figure(lambda data, dates: _build_active_device_trend_figure(_overview_platform_frame(data, data.get("apple", {})))))
    trend_figure.update_layout(height=420)
    with st.container(border=True):
        await compare.render(trend_figure, width="stretch")

    st.markdown("### Install Details - All Platforms")
    if overview_df.empty:
        st.info("No install data for selected date range.")
        return
    details = overview_df.rename(
        columns={
            "date": "Date",
            "platform": "Platform",
            "installers": "Installers",
            "uninstallers": "Uninstallers",
            "net_installs": "Net Installs",
            "active_devices": "Active Devices",
            "churn_rate": "Churn Rate",
        }
    )
    details = details[["Date", "Platform", "Installers", "Uninstallers", "Net Installs", "Active Devices", "Churn Rate"]]
    st.dataframe(
        details,
        width="stretch",
        hide_index=True,
        column_config={
            "Date": st.column_config.DateColumn("Date"),
            "Platform": st.column_config.TextColumn("Platform"),
            "Installers": st.column_config.NumberColumn("Installers", format="%d"),
            "Uninstallers": st.column_config.NumberColumn("Uninstallers", format="%d"),
            "Net Installs": st.column_config.NumberColumn("Net Installs", format="%d"),
            "Active Devices": st.column_config.NumberColumn("Active Devices", format="%d"),
            "Churn Rate": st.column_config.NumberColumn("Churn Rate", format="%.2f%%"),
        },
    )


async def _render_install_analytics(data: dict[str, object], compare, *, title: str) -> None:
    _render_metrics(data.get("metrics", {}), data.get("all_time", {}))
    daily_df = _daily_dataframe(data.get("daily_rows", []))
    daily_figure = set_transparent_chart_background(compare.figure(lambda payload, dates: _build_daily_figure(_daily_dataframe((_normalize_apple_data(payload.get("apple", {})) if title == "Apple App Store" else payload).get("daily_rows", [])))))
    daily_figure.update_layout(title=f"Daily Installs - {title}", height=440)
    with st.container(border=True):
        await compare.render(daily_figure, width="stretch")

    st.markdown(f"### Install Details - {title}")
    details_df = _details_dataframe(data.get("details", []))
    if details_df.empty:
        st.info("No install data for selected date range.")
        return
    st.dataframe(
        details_df,
        width="stretch",
        hide_index=True,
        column_config={
            "Date": st.column_config.DateColumn("Date"),
            "Installers": st.column_config.NumberColumn("Installers", format="%d"),
            "Uninstallers": st.column_config.NumberColumn("Uninstallers", format="%d"),
            "Net Installs": st.column_config.NumberColumn("Net Installs", format="%d"),
            "Active Devices": st.column_config.NumberColumn("Active Devices", format="%d"),
            "Churn Rate": st.column_config.NumberColumn("Churn Rate", format="%.2f%%"),
        },
    )
