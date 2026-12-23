"""User-acquisition page helpers."""

from __future__ import annotations

import textwrap

import pandas as pd
import streamlit as st
from app.utils.campaign.sources import GPT_REPORT_LEVEL_BY_DIMENSION


def build_performance_dataframe(detail_rows: list[dict], level_column: str) -> pd.DataFrame:
    """Aggregate campaign detail rows for selected grouping dimension."""
    if not detail_rows:
        return pd.DataFrame()
    details_df = pd.DataFrame(detail_rows)
    if details_df.empty:
        return pd.DataFrame()
    if "report_level" in details_df.columns:
        details_df = details_df.loc[details_df["report_level"] == GPT_REPORT_LEVEL_BY_DIMENSION[level_column]].copy()
        if details_df.empty:
            return pd.DataFrame()

    for column in ("spend", "impressions", "clicks", "leads"):
        details_df[column] = pd.to_numeric(details_df.get(column, 0), errors="coerce").fillna(0)
    details_df[level_column] = details_df.get(level_column, "N/A").fillna("N/A").replace("", "N/A")
    details_df["campaign_source"] = details_df.get("campaign_source", "N/A").fillna("N/A").replace("", "N/A")

    group_columns = ["campaign_source", level_column]
    if "report_level" in details_df.columns:
        identity_columns = ["account_id", "campaign_id", "ad_group_id", "ad_id"][:{"campaign_id": 2, "ad_group": 3, "ad_name": 4}[level_column]]
        group_columns += [column for column in identity_columns if column in details_df.columns and column not in group_columns]
    if level_column == "campaign_id":
        details_df["campaign_name"] = details_df.get("campaign_name", "N/A").fillna("N/A").replace("", "N/A")
        group_columns.append("campaign_name")
    grouped = details_df.groupby(group_columns, as_index=False)[["spend", "impressions", "clicks", "leads"]].sum().sort_values("spend", ascending=False)
    grouped["avg_click_to_leads_pct"] = grouped.apply(lambda row: round((float(row["leads"]) / float(row["clicks"])) * 100, 2) if float(row["clicks"]) else 0.0, axis=1)
    grouped["avg_ctr_pct"] = grouped.apply(lambda row: round((float(row["clicks"]) / float(row["impressions"])) * 100, 2) if float(row["impressions"]) else 0.0, axis=1)
    grouped["cpc"] = grouped.apply(lambda row: round(float(row["spend"]) / float(row["clicks"]), 2) if float(row["clicks"]) else 0.0, axis=1)
    grouped["cpm"] = grouped.apply(lambda row: round((float(row["spend"]) / float(row["impressions"])) * 1000, 2) if float(row["impressions"]) else 0.0, axis=1)
    grouped["cost_per_leads"] = grouped.apply(lambda row: round(float(row["spend"]) / float(row["leads"])) if float(row["leads"]) else 0.0, axis=1)
    return grouped


def format_performance_display(df: pd.DataFrame, level_label: str) -> pd.DataFrame:
    """Prepare aggregated dataframe values for UI readability."""
    if df.empty:
        return df
    formatted = df.copy()
    if level_label in formatted.columns:
        formatted[level_label] = formatted[level_label].astype(str).apply(lambda value: textwrap.fill(value, width=46, break_long_words=False))
    if "Campaign Name" in formatted.columns:
        formatted["Campaign Name"] = formatted["Campaign Name"].astype(str).apply(lambda value: textwrap.fill(value, width=42, break_long_words=False))
    return formatted


def build_performance_table(detail_rows: list[dict]):
    """Build UA performance table data and return the active level selection."""
    level_options = {
        "Ad Campaign Performance": ("campaign_id", "Campaign ID"),
        "Ad group Performance": ("ad_group", "Ad Group"),
        "Ad Name Performance": ("ad_name", "Ad Name"),
    }
    selected_level = st.selectbox("Performance Table", options=list(level_options.keys()), key="campaign_performance_level")
    level_column, level_label = level_options[selected_level]
    performance_df = build_performance_dataframe(detail_rows=detail_rows, level_column=level_column)
    if performance_df.empty:
        return selected_level, None, None, None

    display_df = performance_df.rename(
        columns={
            "campaign_source": "Ads Source",
            level_column: level_label,
            "campaign_name": "Campaign Name",
            "spend": "Cost",
            "impressions": "Impressions",
            "clicks": "Clicks",
            "leads": "Register",
            "avg_click_to_leads_pct": "Click->Register %",
            "avg_ctr_pct": "Avg. CTR",
            "cpc": "CPC",
            "cpm": "CPM",
            "cost_per_leads": "Cost/Register",
        }
    )
    display_columns = ["Ads Source", level_label]
    if level_column == "campaign_id":
        display_columns.append("Campaign Name")
    display_columns += ["Cost", "Impressions", "Clicks", "Register", "Click->Register %", "Avg. CTR", "CPC", "CPM", "Cost/Register"]
    display_df = display_df[[column for column in display_columns if column in display_df.columns]]
    display_df = format_performance_display(display_df, level_label)

    return selected_level, level_column, level_label, display_df


select_and_build_performance_table = build_performance_table


def render_performance_table(level_label: str, display_df: pd.DataFrame) -> None:
    """Render the prepared UA performance table."""
    if display_df is None or display_df.empty:
        return

    with st.container(border=True):
        st.dataframe(
            display_df,
            width="stretch",
            hide_index=True,
            row_height=76,
            column_config={
                "Ads Source": st.column_config.TextColumn("Ads Source", width="small"),
                level_label: st.column_config.TextColumn(level_label, width="small" if level_label == "Campaign ID" else "large"),
                "Campaign Name": st.column_config.TextColumn("Campaign Name", width="medium"),
                "Cost": st.column_config.NumberColumn("Cost", width="small", format="Rp %.0f"),
                "Impressions": st.column_config.NumberColumn("Impressions", width="small", format="localized"),
                "Clicks": st.column_config.NumberColumn("Clicks", width="small", format="localized"),
                "Register": st.column_config.NumberColumn("Register", width="small", format="localized"),
                "Click->Register %": st.column_config.NumberColumn("Click->Register %", width="small", format="%.2f%%"),
                "Avg. CTR": st.column_config.NumberColumn("Avg. CTR", width="small", format="%.2f%%"),
                "CPC": st.column_config.NumberColumn("CPC", width="small", format="Rp %.0f"),
                "CPM": st.column_config.NumberColumn("CPM", width="small", format="Rp %.0f"),
                "Cost/Register": st.column_config.NumberColumn("Cost/Register", width="medium", format="Rp %.0f"),
            },
        )
