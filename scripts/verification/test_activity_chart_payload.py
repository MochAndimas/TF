"""Characterize chart serialization shared by activity analytics."""

import asyncio
from datetime import date

import pandas as pd
import plotly.graph_objects as go
import pytest

from app.api.v1.functions import fetch_internal_register, fetch_login_activity


@pytest.mark.parametrize("module", [fetch_internal_register, fetch_login_activity])
def test_chart_rows_and_figure_preserve_payload(module):
    async def scenario():
        rows = pd.DataFrame({"date": [date(2026, 11, 1)], "count": [7]})
        figure = go.Figure(go.Bar(x=["Nov 01"], y=[7], name="Activity"))
        payload = await module._figure_payload(figure, rows)
        assert payload["rows"] == [{"date": "2026-11-01", "count": 7}]
        assert payload["figure"] == module._serialize_figure(figure)
        assert payload["figure"]["data"][0]["y"] == [7]
        assert module._date_labels(rows["date"]) == ["Nov 01\n2026"]
        assert rows.iloc[0]["date"] == date(2026, 11, 1)
        assert (await module._figure_payload(figure, pd.DataFrame()))["rows"] == []

    asyncio.run(scenario())
