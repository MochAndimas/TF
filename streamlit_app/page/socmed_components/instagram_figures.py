"""Plotly figures for Instagram analytics."""

import pandas as pd
import plotly.graph_objects as go


def _fmt_media_bucket(value) -> str:
    return str(value or "").replace("_", " ").title()

def _date_labels(series: pd.Series) -> list[str]:
    return pd.to_datetime(series).dt.strftime("%b %d\n%Y").tolist()

def _build_growth_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(
            title="Followers Growth",
            annotations=[{"text": "No data available", "xref": "paper", "yref": "paper", "x": 0.5, "y": 0.5, "showarrow": False}],
        )
        return figure

    labels = _date_labels(df["date"])
    figure.add_trace(
        go.Bar(
            x=labels,
            y=df["new_followers"],
            name="New Followers",
            text=[f"{value:,}" for value in df["new_followers"]],
            textposition="auto",
            hovertemplate="<b>%{x}</b><br>New Followers: %{y:,}<extra></extra>",
        )
    )
    figure.add_trace(
        go.Bar(
            x=labels,
            y=df["unfollowers"],
            name="Unfollowers",
            text=[f"{value:,}" for value in df["unfollowers"]],
            textposition="auto",
            hovertemplate="<b>%{x}</b><br>Unfollowers: %{y:,}<extra></extra>",
        )
    )
    follower_snapshot = df.loc[df["total_followers"] > 0].copy()
    if not follower_snapshot.empty:
        figure.add_trace(
            go.Scatter(
                x=_date_labels(follower_snapshot["date"]),
                y=follower_snapshot["total_followers"],
                name="Total Followers Snapshot",
                mode="lines+markers",
                yaxis="y2",
                hovertemplate="<b>%{x}</b><br>Total Followers: %{y:,}<extra></extra>",
            )
        )
    figure.update_layout(
        title="Followers Growth",
        xaxis_title="Date",
        yaxis_title="Followers Activity",
        yaxis2=dict(title="Total Followers", overlaying="y", side="right", showgrid=False),
        xaxis=dict(type="category"),
        barmode="group",
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure

def _build_engagement_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(
            title="Daily Engagement",
            annotations=[{"text": "No data available", "xref": "paper", "yref": "paper", "x": 0.5, "y": 0.5, "showarrow": False}],
        )
        return figure

    labels = _date_labels(df["date"])
    for column, label in [
        ("likes", "Likes"),
        ("comments", "Comments"),
        ("shares", "Shares"),
        ("saves", "Saves"),
    ]:
        figure.add_trace(
            go.Bar(
                x=labels,
                y=df[column],
                name=label,
                hovertemplate=f"<b>%{{x}}</b><br>{label}: %{{y:,}}<extra></extra>",
            )
        )
    figure.add_trace(
        go.Scatter(
            x=labels,
            y=df["total_engagement"],
            name="Total Engagement",
            mode="lines+markers",
            hovertemplate="<b>%{x}</b><br>Total Engagement: %{y:,}<extra></extra>",
        )
    )
    figure.update_layout(
        title="Daily Engagement",
        xaxis_title="Date",
        yaxis_title="Engagement",
        barmode="stack",
        xaxis=dict(type="category"),
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure

def _build_composition_figure(df: pd.DataFrame) -> go.Figure:
    totals = {
        "Likes": int(df["likes"].sum()) if not df.empty else 0,
        "Comments": int(df["comments"].sum()) if not df.empty else 0,
        "Shares": int(df["shares"].sum()) if not df.empty else 0,
        "Saves": int(df["saves"].sum()) if not df.empty else 0,
    }
    figure = go.Figure(
        data=[
            go.Pie(
                labels=list(totals.keys()),
                values=list(totals.values()),
                hole=0.48,
                textinfo="label+percent",
                hovertemplate="<b>%{label}</b><br>Value: %{value:,}<extra></extra>",
            )
        ]
    )
    figure.update_layout(
        title="Engagement Mix",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        legend=dict(orientation="h", y=1.08, x=0),
    )
    return figure

def _build_media_engagement_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(
            title="Media Engagement by Upload Date",
            annotations=[{"text": "No media data available", "xref": "paper", "yref": "paper", "x": 0.5, "y": 0.5, "showarrow": False}],
        )
        return figure

    for media_type in sorted(df["media_bucket"].dropna().unique()):
        subset = df[df["media_bucket"] == media_type]
        if subset.empty:
            continue
        label = _fmt_media_bucket(media_type)
        figure.add_trace(
            go.Bar(
                x=_date_labels(subset["date"]),
                y=subset["total_engagement"],
                name=label,
                customdata=subset[["media_count", "reach"]].values,
                hovertemplate=(
                    "<b>%{x}</b><br>"
                    + label
                    + " Engagement: %{y:,}<br>"
                    + "Media: %{customdata[0]:,}<br>"
                    + "Reach: %{customdata[1]:,}<extra></extra>"
                ),
            )
        )
    figure.update_layout(
        title="Media Engagement by Upload Date",
        xaxis_title="Upload Date",
        yaxis_title="Engagement",
        barmode="group",
        xaxis=dict(type="category"),
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure

def _build_media_type_figure(media_summary: dict[str, object]) -> go.Figure:
    rows = media_summary.get("by_type", []) if isinstance(media_summary, dict) else []
    df = pd.DataFrame(rows)
    figure = go.Figure()
    if df.empty:
        figure.update_layout(
            title="Media Type Performance",
            annotations=[{"text": "No media data available", "xref": "paper", "yref": "paper", "x": 0.5, "y": 0.5, "showarrow": False}],
        )
        return figure
    if "media_bucket" not in df.columns and "media_product_type" in df.columns:
        df["media_bucket"] = df["media_product_type"]
    df["media_label"] = df["media_bucket"].map(_fmt_media_bucket)

    for column, label in [
        ("likes", "Likes"),
        ("comments", "Comments"),
        ("shares", "Shares"),
        ("saves", "Saves"),
    ]:
        figure.add_trace(
            go.Bar(
                x=df["media_label"],
                y=pd.to_numeric(df[column], errors="coerce").fillna(0),
                name=label,
                hovertemplate=f"<b>%{{x}}</b><br>{label}: %{{y:,}}<extra></extra>",
            )
        )
    figure.update_layout(
        title="Media Type Performance",
        xaxis_title="Media Type",
        yaxis_title="Engagement",
        barmode="stack",
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure

def _build_top_media_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(
            title="Top 5 Post/Reels",
            annotations=[{"text": "No media data available", "xref": "paper", "yref": "paper", "x": 0.5, "y": 0.5, "showarrow": False}],
        )
        return figure

    top_df = df.sort_values(["total_engagement", "reach", "date"], ascending=[False, False, False]).head(5).copy()
    top_df = top_df.sort_values("total_engagement", ascending=True)
    caption = top_df["caption"].fillna("").astype(str).str.replace(r"\s+", " ", regex=True).str.strip()
    caption = caption.where(caption != "", top_df["media_id"].astype(str))
    top_df["label"] = (
        top_df["media_product_type"].str.title()
        + " | "
        + pd.to_datetime(top_df["date"]).dt.strftime("%b %d")
        + " | "
        + caption.str.slice(0, 48)
    )

    for column, label in [
        ("likes", "Likes"),
        ("comments", "Comments"),
        ("shares", "Shares"),
        ("saves", "Saves"),
    ]:
        figure.add_trace(
            go.Bar(
                y=top_df["label"],
                x=top_df[column],
                name=label,
                orientation="h",
                customdata=top_df[["total_engagement", "reach", "media_product_type"]].values,
                hovertemplate=(
                    "<b>%{y}</b><br>"
                    + f"{label}: %{{x:,}}<br>"
                    + "Total Engagement: %{customdata[0]:,}<br>"
                    + "Reach: %{customdata[1]:,}<br>"
                    + "Type: %{customdata[2]}<extra></extra>"
                ),
            )
        )
    figure.update_layout(
        title="Top 5 Post/Reels by Engagement",
        xaxis_title="Engagement",
        yaxis_title=None,
        barmode="stack",
        legend=dict(orientation="h", y=1.12, x=0),
        margin=dict(l=18, r=18, t=70, b=36),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure

def _build_hashtag_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(
            title="Top Hashtags by Engagement",
            annotations=[{"text": "No hashtag data available", "xref": "paper", "yref": "paper", "x": 0.5, "y": 0.5, "showarrow": False}],
        )
        return figure

    top_df = df.head(12).sort_values("total_engagement", ascending=True)
    figure.add_trace(
        go.Bar(
            y=top_df["hashtag"],
            x=top_df["total_engagement"],
            orientation="h",
            name="Engagement",
            customdata=top_df[["post_count", "reach", "views", "engagement_rate"]].values,
            hovertemplate=(
                "<b>%{y}</b><br>"
                + "Engagement: %{x:,}<br>"
                + "Posts: %{customdata[0]:,}<br>"
                + "Reach: %{customdata[1]:,}<br>"
                + "Views: %{customdata[2]:,}<br>"
                + "Engagement Rate: %{customdata[3]:.2f}%<extra></extra>"
            ),
        )
    )
    figure.update_layout(
        title="Top Hashtags by Engagement",
        xaxis_title="Engagement",
        yaxis_title=None,
        margin=dict(l=18, r=18, t=70, b=36),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure

def _build_best_time_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(
            title="Best Time Heatmap",
            annotations=[{"text": "No post timing data available", "xref": "paper", "yref": "paper", "x": 0.5, "y": 0.5, "showarrow": False}],
        )
        return figure

    day_order = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
    pivot_rate = (
        df.pivot_table(index="day_of_week", columns="hour", values="engagement_rate", aggfunc="mean")
        .reindex(day_order)
        .reindex(columns=list(range(24)))
    )
    pivot_posts = (
        df.pivot_table(index="day_of_week", columns="hour", values="post_count", aggfunc="sum")
        .reindex(day_order)
        .reindex(columns=list(range(24)))
        .fillna(0)
    )
    pivot_engagement = (
        df.pivot_table(index="day_of_week", columns="hour", values="avg_engagement", aggfunc="mean")
        .reindex(day_order)
        .reindex(columns=list(range(24)))
        .fillna(0)
    )
    customdata = [
        [
            [
                int(pivot_posts.iloc[row_index, column_index]),
                float(pivot_engagement.iloc[row_index, column_index]),
            ]
            for column_index in range(len(pivot_rate.columns))
        ]
        for row_index in range(len(pivot_rate.index))
    ]
    figure.add_trace(
        go.Heatmap(
            x=[f"{hour:02d}:00" for hour in pivot_rate.columns],
            y=pivot_rate.index.tolist(),
            z=pivot_rate.values,
            customdata=customdata,
            colorscale="Blues",
            colorbar=dict(title="Engagement Rate"),
            hovertemplate=(
                "<b>%{y} %{x}</b><br>"
                + "Engagement Rate: %{z:.2f}%<br>"
                + "Posts: %{customdata[0]:,}<br>"
                + "Avg Engagement: %{customdata[1]:,.2f}<extra></extra>"
            ),
        )
    )
    figure.update_layout(
        title="Best Time Heatmap",
        xaxis_title="Upload Hour",
        yaxis_title="Upload Day",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure
