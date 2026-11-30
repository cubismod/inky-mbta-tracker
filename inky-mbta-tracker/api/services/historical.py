import logging
import os
from datetime import UTC, datetime
from statistics import fmean
from typing import Any

import orjson
from api.models import (
    HistoricalSnapshot,
    HistoricalVehicleCountSnapshot,
    HistoricalVehicleCountsResponse,
    HistoricalVehiclesEarliestResponse,
    HistoricalVehiclesLatestResponse,
    HistoricalVehicleSpeedSnapshot,
    HistoricalVehicleSpeedsResponse,
    HistoricalVehiclesResponse,
    LineSpeedStats,
)
from consts import HISTORICAL_V_DATA, HISTORICAL_V_INDEX, is_silver_line_route
from mbta_client_extended import silver_line_lookup
from opentelemetry import trace
from otel_utils import add_span_attributes, add_transaction_ids_to_span
from redis.asyncio import Redis
from vehicle_counting import _classify_route, count_routes

logger = logging.getLogger(__name__)
tracer = trace.get_tracer(__name__)

DEFAULT_HISTORICAL_SAMPLE_RATE = 0.3


def _format_timestamp(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")


async def sample_snapshots(hash_name: str, r_client: Redis) -> dict[bytes, bytes]:
    rate_setting = os.getenv(
        "IMT_HISTORICAL_SAMPLE_RATE", str(DEFAULT_HISTORICAL_SAMPLE_RATE)
    )
    try:
        sample_rate = float(rate_setting)
        if not 0 < sample_rate <= 1:
            raise ValueError("Expected a sample rate greater than 0 and at most 1")
    except ValueError as exc:
        logger.warning(
            "Invalid IMT_HISTORICAL_SAMPLE_RATE %r, using %s",
            rate_setting,
            DEFAULT_HISTORICAL_SAMPLE_RATE,
            exc_info=exc,
        )
        sample_rate = DEFAULT_HISTORICAL_SAMPLE_RATE

    if sample_rate == 1:
        snapshots = await r_client.hgetall(hash_name)  # type: ignore[misc]
        return dict(sorted(snapshots.items(), key=lambda item: float(item[0])))

    # The hash includes older snapshots that may never have been added to the index.
    fields = await r_client.hkeys(hash_name)  # type: ignore[misc]
    if not fields:
        return {}

    sample_size = max(1, int(len(fields) * sample_rate))
    if sample_size == 1:
        selected_fields = [max(fields, key=float)]
    else:
        fields.sort(key=float)
        last_index = len(fields) - 1
        selected_fields = [
            fields[round(index * last_index / (sample_size - 1))]
            for index in range(sample_size)
        ]

    values = await r_client.hmget(hash_name, selected_fields)  # type: ignore[misc]
    return {
        field: value
        for field, value in zip(selected_fields, values, strict=True)
        if value is not None  # A snapshot may expire between the reads.
    }


async def fetch_earliest_historical_vehicle_timestamp(
    r_client: Redis,
) -> HistoricalVehiclesEarliestResponse:
    with tracer.start_as_current_span(
        "api.services.fetch_earliest_historical_vehicle_timestamp"
    ) as span:
        add_transaction_ids_to_span(span)
        # Hash fields expire individually, while the index can retain stale entries.
        # Read only retained timestamps, without loading vehicle snapshot payloads.
        fields = await r_client.hkeys(HISTORICAL_V_DATA)  # type: ignore[misc]
        earliest = min((float(field) for field in fields), default=None)
        add_span_attributes(
            span,
            {
                "historical.snapshots.count": len(fields),
                "historical.fetch.status": "success",
            },
        )
        return HistoricalVehiclesEarliestResponse(
            earliest_timestamp=(
                datetime.fromtimestamp(earliest, tz=UTC)
                if earliest is not None
                else None
            )
        )


async def fetch_latest_historical_vehicle_timestamp(
    r_client: Redis,
) -> HistoricalVehiclesLatestResponse:
    with tracer.start_as_current_span(
        "api.services.fetch_latest_historical_vehicle_timestamp"
    ) as span:
        add_transaction_ids_to_span(span)
        # Hash fields expire individually, while the index can retain stale entries.
        # Read only retained timestamps, without loading vehicle snapshot payloads.
        fields = await r_client.hkeys(HISTORICAL_V_DATA)  # type: ignore[misc]
        latest = max((float(field) for field in fields), default=None)
        add_span_attributes(
            span,
            {
                "historical.snapshots.count": len(fields),
                "historical.fetch.status": "success",
            },
        )
        return HistoricalVehiclesLatestResponse(
            latest_timestamp=(
                datetime.fromtimestamp(latest, tz=UTC) if latest is not None else None
            )
        )


async def fetch_historical_snapshots(
    r_client: Redis, start: datetime, end: datetime
) -> HistoricalVehiclesResponse:
    with tracer.start_as_current_span(
        "api.services.fetch_historical_snapshots"
    ) as span:
        add_transaction_ids_to_span(span)
        matching_fields = await r_client.zrangebyscore(  # type: ignore[misc]
            HISTORICAL_V_INDEX,
            min=start.timestamp(),
            max=f"({end.timestamp()}",
        )
        raw_values = (
            await r_client.hmget(  # type: ignore[misc]
                HISTORICAL_V_DATA, matching_fields
            )
            if matching_fields
            else []
        )
        snapshots = [
            HistoricalSnapshot(
                timestamp=_format_timestamp(float(field)),
                vehicles=orjson.loads(body),
            )
            for field, body in zip(matching_fields, raw_values, strict=True)
            if body is not None
        ]
        add_span_attributes(
            span,
            {
                "historical.snapshots.count": len(snapshots),
                "historical.index.matches": len(matching_fields),
                "historical.fetch.status": "success",
            },
        )
        return HistoricalVehiclesResponse(snapshots=snapshots)


async def fetch_historical_vehicle_counts(
    r_client: Redis,
) -> HistoricalVehicleCountsResponse:
    with tracer.start_as_current_span(
        "api.services.fetch_historical_vehicle_counts"
    ) as span:
        add_transaction_ids_to_span(span)
        raw = await sample_snapshots(HISTORICAL_V_DATA, r_client)
        snapshots: list[HistoricalVehicleCountSnapshot] = []
        for ts_bytes, body_bytes in raw.items():
            vehicles: dict[str, dict] = orjson.loads(body_bytes)
            routes = [
                str(vehicle.get("properties", {}).get("route") or "")
                for vehicle in vehicles.values()
            ]
            counts, totals_by_line = count_routes(routes)
            snapshots.append(
                HistoricalVehicleCountSnapshot(
                    timestamp=_format_timestamp(float(ts_bytes)),
                    counts=counts,
                    totals_by_line=totals_by_line,
                )
            )
        add_span_attributes(
            span,
            {
                "historical.snapshots.count": len(snapshots),
                "historical.fetch.status": "success",
            },
        )
        return HistoricalVehicleCountsResponse(snapshots=snapshots)


def _speed_stats_by_line(
    vehicles: dict[str, dict[str, Any]],
) -> dict[str, LineSpeedStats]:
    speeds_by_line: dict[str, list[float]] = {}
    for vehicle in vehicles.values():
        properties: dict[str, Any] = vehicle.get("properties", {})
        speed = properties.get("speed")
        if not isinstance(speed, (int, float)) or speed <= 0:
            continue
        route = str(properties.get("route") or "")
        if is_silver_line_route(route):
            route = silver_line_lookup(route)
        line, _ = _classify_route(route)
        if not line:
            continue
        speeds_by_line.setdefault(line, []).append(float(speed))
    return {
        line: LineSpeedStats(
            avg_speed=fmean(speeds),
            min_speed=min(speeds),
            max_speed=max(speeds),
            vehicle_count=len(speeds),
        )
        for line, speeds in speeds_by_line.items()
    }


async def fetch_historical_vehicle_speeds(
    r_client: Redis,
) -> HistoricalVehicleSpeedsResponse:
    with tracer.start_as_current_span(
        "api.services.fetch_historical_vehicle_speeds"
    ) as span:
        add_transaction_ids_to_span(span)
        raw = await sample_snapshots(HISTORICAL_V_DATA, r_client)
        snapshots: list[HistoricalVehicleSpeedSnapshot] = []
        for ts_bytes, body_bytes in raw.items():
            vehicles: dict[str, dict] = orjson.loads(body_bytes)
            snapshots.append(
                HistoricalVehicleSpeedSnapshot(
                    timestamp=_format_timestamp(float(ts_bytes)),
                    lines=_speed_stats_by_line(vehicles),
                )
            )
        add_span_attributes(
            span,
            {
                "historical.snapshots.count": len(snapshots),
                "historical.fetch.status": "success",
            },
        )
        return HistoricalVehicleSpeedsResponse(snapshots=snapshots)
