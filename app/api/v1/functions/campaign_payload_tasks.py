"""Concurrent task mapping for campaign analytics payloads."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass


@dataclass(frozen=True)
class PerSourceTaskSpec:
    """Declare one keyed task to be executed for every selected source."""

    key: str
    task_factory: callable

async def _run_source_map(
    *,
    sources: tuple[str, ...],
    task_factory,
) -> dict[str, object]:
    """Run one async task per source and map results back by source name."""
    results = await asyncio.gather(*[task_factory(source) for source in sources])
    return {source: result for source, result in zip(sources, results)}  # noqa: B905 - preserve zip behavior

async def _run_per_source_task_specs(
    *,
    sources: tuple[str, ...],
    task_specs: tuple[PerSourceTaskSpec, ...],
) -> dict[str, dict[str, object]]:
    """Run multiple keyed tasks per source and return `{source: {key: value}}`."""
    tasks = []
    for source in sources:
        for spec in task_specs:
            tasks.append(spec.task_factory(source))
    results = await asyncio.gather(*tasks)

    payload: dict[str, dict[str, object]] = {}
    index = 0
    for source in sources:
        payload[source] = {}
        for spec in task_specs:
            payload[source][spec.key] = results[index]
            index += 1
    return payload

async def _run_nested_metric_tasks(
    *,
    sources: tuple[str, ...],
    dimensions: tuple[str, ...],
    metrics: tuple[str, ...],
    task_factory,
) -> dict[str, dict[str, dict[str, object]]]:
    """Run tasks for each source/dimension/metric and return nested payload."""
    tasks = [
        task_factory(source, dimension, metric)
        for source in sources
        for dimension in dimensions
        for metric in metrics
    ]
    results = await asyncio.gather(*tasks)

    payload: dict[str, dict[str, dict[str, object]]] = {source: {} for source in sources}
    index = 0
    for source in sources:
        for dimension in dimensions:
            payload[source][dimension] = {}
            for metric in metrics:
                payload[source][dimension][metric] = results[index]
                index += 1
    return payload

async def _run_nested_dimension_tasks(
    *,
    sources: tuple[str, ...],
    dimensions: tuple[str, ...],
    task_specs: tuple[PerSourceTaskSpec, ...],
) -> dict[str, dict[str, dict[str, object]]]:
    """Run tasks for each source/dimension and return `{source: {key: {dim: value}}}`."""
    tasks = [
        spec.task_factory(source, dimension)
        for source in sources
        for dimension in dimensions
        for spec in task_specs
    ]
    results = await asyncio.gather(*tasks)

    payload: dict[str, dict[str, dict[str, object]]] = {
        source: {spec.key: {} for spec in task_specs}
        for source in sources
    }
    index = 0
    for source in sources:
        for dimension in dimensions:
            for spec in task_specs:
                payload[source][spec.key][dimension] = results[index]
                index += 1
    return payload
