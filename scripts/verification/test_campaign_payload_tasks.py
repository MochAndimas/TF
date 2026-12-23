"""Characterize concurrent campaign payload task mapping."""

import asyncio

import pytest

from app.api.v1.functions import fetch_campaign as campaign


def test_campaign_task_maps_keep_source_dimension_and_metric_order():
    async def scenario():
        async def value(*parts):
            await asyncio.sleep(0)
            return ":".join(parts)

        sources = ("google", "facebook")
        specs = (
            campaign.PerSourceTaskSpec("first", lambda source: value(source, "first")),
            campaign.PerSourceTaskSpec("second", lambda source: value(source, "second")),
        )
        assert await campaign._run_source_map(sources=sources, task_factory=value) == {
            "google": "google", "facebook": "facebook",
        }
        assert await campaign._run_per_source_task_specs(sources=sources, task_specs=specs) == {
            "google": {"first": "google:first", "second": "google:second"},
            "facebook": {"first": "facebook:first", "second": "facebook:second"},
        }
        metric = await campaign._run_nested_metric_tasks(
            sources=sources, dimensions=("campaign", "ad"), metrics=("cost", "leads"), task_factory=value)
        assert metric["google"]["campaign"] == {"cost": "google:campaign:cost", "leads": "google:campaign:leads"}
        assert metric["facebook"]["ad"]["leads"] == "facebook:ad:leads"
        dim_specs = (campaign.PerSourceTaskSpec("chart", lambda source, dim: value(source, dim)),)
        dimensions = await campaign._run_nested_dimension_tasks(
            sources=sources, dimensions=("campaign", "ad"), task_specs=dim_specs)
        assert dimensions["google"]["chart"] == {"campaign": "google:campaign", "ad": "google:ad"}
        assert await campaign._run_source_map(sources=(), task_factory=value) == {}

    asyncio.run(scenario())


def test_campaign_task_map_propagates_failure():
    async def scenario():
        async def fail(_source):
            raise ValueError("synthetic failure")

        with pytest.raises(ValueError, match="synthetic failure"):
            await campaign._run_source_map(sources=("google",), task_factory=fail)

    asyncio.run(scenario())
