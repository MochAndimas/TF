"""Shared chart serialization for register and login analytics."""

import asyncio
import json

import pandas as pd
import plotly.graph_objects as go
import plotly.utils


def _serialize_figure(figure: go.Figure) -> dict[str, object]:
    return json.loads(json.dumps(figure, cls=plotly.utils.PlotlyJSONEncoder))

def _date_labels(series: pd.Series) -> list[str]:
    return pd.to_datetime(series).dt.strftime("%b %d\n%Y").tolist()

async def _figure_payload(figure: go.Figure, rows: pd.DataFrame) -> dict[str, object]:
    serializable = rows.copy()
    if "date" in serializable.columns:
        serializable["date"] = pd.to_datetime(serializable["date"]).dt.date.astype(str)
    return {
        "rows": await asyncio.to_thread(lambda: serializable.to_dict(orient="records")),
        "figure": _serialize_figure(figure),
    }
