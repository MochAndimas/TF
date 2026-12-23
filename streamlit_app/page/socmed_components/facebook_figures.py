"""Plotly figures for Facebook analytics."""

import pandas as pd
import plotly.graph_objects as go


def _date_labels(series: pd.Series) -> list[str]:
    return pd.to_datetime(series).dt.strftime("%b %d\n%Y").tolist()

def _fmt_post_type(value) -> str:
    return str(value or "Unknown").replace("_", " ").title()

def _build_followers_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Followers Growth")
        return figure
    labels = _date_labels(df["date"])
    for column, label in [("page_fan_adds", "New Followers"), ("page_fan_removes", "Unfollowers")]:
        figure.add_trace(go.Bar(x=labels, y=df[column], name=label, hovertemplate=f"<b>%{{x}}</b><br>{label}: %{{y:,}}<extra></extra>"))
    figure.add_trace(
        go.Scatter(
            x=labels,
            y=df["page_fans"],
            name="Total Page Fans",
            mode="lines+markers",
            yaxis="y2",
            hovertemplate="<b>%{x}</b><br>Total Page Fans: %{y:,}<extra></extra>",
        )
    )
    figure.update_layout(
        title="Followers Growth",
        xaxis_title="Date",
        yaxis_title="Followers Activity",
        yaxis2=dict(title="Total Page Fans", overlaying="y", side="right", showgrid=False),
        xaxis=dict(type="category"),
        barmode="group",
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure

def _build_daily_performance_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Daily Page Performance")
        return figure
    labels = _date_labels(df["date"])
    for column, label in [
        ("organic_impressions", "Organic Impressions"),
        ("video_views", "Video Views"),
        ("page_views", "Page Views"),
    ]:
        figure.add_trace(go.Scatter(x=labels, y=df[column], name=label, mode="lines+markers", hovertemplate=f"<b>%{{x}}</b><br>{label}: %{{y:,}}<extra></extra>"))
    figure.update_layout(
        title="Daily Page Performance",
        xaxis_title="Date",
        yaxis_title="Volume",
        xaxis=dict(type="category"),
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure

def _build_reaction_figure(df: pd.DataFrame) -> go.Figure:
    reaction_columns = [
        ("reaction_like", "Like"),
        ("reaction_love", "Love"),
        ("reaction_wow", "Wow"),
        ("reaction_haha", "Haha"),
        ("reaction_sorry", "Sorry"),
        ("reaction_anger", "Anger"),
    ]
    totals = [int(df[column].sum()) if not df.empty else 0 for column, _ in reaction_columns]
    figure = go.Figure(
        data=[go.Pie(labels=[label for _, label in reaction_columns], values=totals, hole=0.48, textinfo="label+percent")]
    )
    figure.update_layout(title="Reaction Mix", paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)")
    return figure

def _build_media_activity_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Media Engagement by Upload Date")
        return figure
    for post_type in sorted(df["post_type"].dropna().unique()):
        subset = df[df["post_type"] == post_type]
        if subset.empty:
            continue
        label = _fmt_post_type(post_type)
        figure.add_trace(
            go.Bar(
                x=_date_labels(subset["date"]),
                y=subset["total_engagement"],
                name=label,
                customdata=subset[["post_count", "post_media_view", "post_video_views"]].values,
                hovertemplate=(
                    "<b>%{x}</b><br>"
                    + label
                    + " Engagement: %{y:,}<br>"
                    + "Posts: %{customdata[0]:,}<br>"
                    + "Media Views: %{customdata[1]:,}<br>"
                    + "Video Views: %{customdata[2]:,}<extra></extra>"
                ),
            )
        )
    figure.update_layout(
        title="Media Engagement by Upload Date",
        xaxis_title="Upload Date",
        yaxis_title="Engagement",
        xaxis=dict(type="category"),
        barmode="group",
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure

def _build_media_type_figure(summary: dict[str, object]) -> go.Figure:
    rows = summary.get("by_type", []) if isinstance(summary, dict) else []
    df = pd.DataFrame(rows)
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Media Type Performance")
        return figure
    df["post_type_label"] = df["post_type"].map(_fmt_post_type)
    for column, label in [
        ("total_reactions", "Reactions"),
        ("comments", "Comments"),
        ("shares", "Shares"),
    ]:
        figure.add_trace(
            go.Bar(
                x=df["post_type_label"],
                y=pd.to_numeric(df[column], errors="coerce").fillna(0),
                name=label,
                hovertemplate=f"<b>%{{x}}</b><br>{label}: %{{y:,}}<extra></extra>",
            )
        )
    figure.update_layout(
        title="Media Type Performance",
        xaxis_title="Post Type",
        yaxis_title="Engagement",
        barmode="stack",
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure

def _build_top_posts_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Top 5 Facebook Media by Engagement")
        return figure
    top_df = df.head(5).sort_values("total_engagement", ascending=True).copy()
    messages = top_df["message"].str.replace(r"\s+", " ", regex=True).str.strip()
    messages = messages.where(messages != "", top_df["post_id"].astype(str))
    top_df["label"] = (
        top_df["post_type"].map(_fmt_post_type)
        + " | "
        + pd.to_datetime(top_df["date"]).dt.strftime("%b %d")
        + " | "
        + messages.str.slice(0, 58)
    )
    for column, label in [
        ("total_reactions", "Reactions"),
        ("comments", "Comments"),
        ("shares", "Shares"),
    ]:
        figure.add_trace(
            go.Bar(
                y=top_df["label"],
                x=top_df[column],
                name=label,
                orientation="h",
                customdata=top_df[["total_engagement", "post_media_view", "post_type"]].values,
                hovertemplate=(
                    "<b>%{y}</b><br>"
                    + f"{label}: %{{x:,}}<br>"
                    + "Total Engagement: %{customdata[0]:,}<br>"
                    + "Media Views: %{customdata[1]:,}<br>"
                    + "Type: %{customdata[2]}<extra></extra>"
                ),
            )
        )
    figure.update_layout(
        title="Top 5 Facebook Media by Engagement",
        xaxis_title="Engagement",
        yaxis_title=None,
        barmode="stack",
        legend=dict(orientation="h", y=1.12, x=0),
        margin=dict(l=18, r=18, t=70, b=36),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure
