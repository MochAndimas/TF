"""Plotly figures for TikTok analytics."""

import pandas as pd
import plotly.graph_objects as go



def _date_labels(series: pd.Series) -> list[str]:
    return pd.to_datetime(series).dt.strftime("%b %d\n%Y").tolist()


def _build_followers_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Followers Snapshot")
        return figure
    labels = _date_labels(df["date"])
    figure.add_trace(
        go.Scatter(
            x=labels,
            y=df["followers_snapshot"],
            name="Followers",
            mode="lines+markers",
            hovertemplate="<b>%{x}</b><br>Followers: %{y:,}<extra></extra>",
        )
    )
    figure.add_trace(
        go.Scatter(
            x=labels,
            y=df["video_count"],
            name="Video Count",
            mode="lines+markers",
            yaxis="y2",
            hovertemplate="<b>%{x}</b><br>Video Count: %{y:,}<extra></extra>",
        )
    )
    figure.update_layout(
        title="Account Snapshot",
        xaxis_title="Date",
        yaxis_title="Followers",
        yaxis2=dict(title="Video Count", overlaying="y", side="right", showgrid=False),
        xaxis=dict(type="category"),
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure


def _build_account_performance_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Account Performance Snapshot")
        return figure
    labels = _date_labels(df["date"])
    for column, label in [("views", "Views / Plays"), ("engagement", "Engagement")]:
        figure.add_trace(
            go.Scatter(
                x=labels,
                y=df[column],
                name=label,
                mode="lines+markers",
                hovertemplate=f"<b>%{{x}}</b><br>{label}: %{{y:,}}<extra></extra>",
            )
        )
    figure.update_layout(
        title="Account Performance Snapshot",
        xaxis_title="Date",
        yaxis_title="Lifetime Count",
        xaxis=dict(type="category"),
        legend=dict(orientation="h", y=1.14, x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure


def _build_media_daily_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Media Views by Upload Date")
        return figure
    labels = _date_labels(df["date"])
    figure.add_trace(
        go.Bar(
            x=labels,
            y=df["views"],
            name="Views / Plays",
            customdata=df[["video_count", "engagement", "engagement_rate"]].values,
            hovertemplate=(
                "<b>%{x}</b><br>"
                "Views: %{y:,}<br>"
                "Videos: %{customdata[0]:,}<br>"
                "Engagement: %{customdata[1]:,}<br>"
                "Engagement Rate: %{customdata[2]:.2f}%<extra></extra>"
            ),
        )
    )
    figure.update_layout(
        title="Media Views by Upload Date",
        xaxis_title="Upload Date",
        yaxis_title="Views / Plays",
        xaxis=dict(type="category"),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure


def _build_top_media_figure(df: pd.DataFrame) -> go.Figure:
    figure = go.Figure()
    if df.empty:
        figure.update_layout(title="Top 5 TikTok Videos")
        return figure
    top_df = df.head(5).sort_values("views", ascending=True).copy()
    text = top_df["description"].str.replace(r"\s+", " ", regex=True).str.strip()
    text = text.where(text != "", top_df["video_id"].astype(str))
    top_df["label"] = pd.to_datetime(top_df["date"]).dt.strftime("%b %d") + " | " + text.str.slice(0, 58)
    for column, label in [("likes", "Likes"), ("comments", "Comments"), ("shares", "Shares")]:
        figure.add_trace(
            go.Bar(
                y=top_df["label"],
                x=top_df[column],
                name=label,
                orientation="h",
                customdata=top_df[["views", "engagement", "engagement_rate"]].values,
                hovertemplate=(
                    "<b>%{y}</b><br>"
                    + f"{label}: %{{x:,}}<br>"
                    + "Views: %{customdata[0]:,}<br>"
                    + "Engagement: %{customdata[1]:,}<br>"
                    + "Engagement Rate: %{customdata[2]:.2f}%<extra></extra>"
                ),
            )
        )
    figure.update_layout(
        title="Top 5 TikTok Videos by Views",
        xaxis_title="Engagement",
        barmode="stack",
        legend=dict(orientation="h", y=1.12, x=0),
        margin=dict(l=18, r=18, t=70, b=36),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return figure
