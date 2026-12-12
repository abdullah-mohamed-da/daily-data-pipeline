"""Shared fixtures: build bronze partitions on disk without touching the network."""
from __future__ import annotations

import json
from pathlib import Path

import pytest


def _payload(days):
    """days: iterable of (date, temp_max, temp_min, precipitation, wind_speed)."""
    days = list(days)
    return {
        "latitude": 30.04,
        "longitude": 31.23,
        "timezone": "Africa/Cairo",
        "daily_units": {
            "time": "iso8601",
            "temperature_2m_max": "°C",
            "temperature_2m_min": "°C",
            "precipitation_sum": "mm",
            "wind_speed_10m_max": "km/h",
        },
        "daily": {
            "time": [day[0] for day in days],
            "temperature_2m_max": [day[1] for day in days],
            "temperature_2m_min": [day[2] for day in days],
            "precipitation_sum": [day[3] for day in days],
            "wind_speed_10m_max": [day[4] for day in days],
        },
    }


def write_bronze(bronze_dir: Path, run_date: str, location_id: str, days) -> Path:
    path = Path(bronze_dir) / f"dt={run_date}" / f"location_id={location_id}" / "response.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(_payload(days)), encoding="utf-8")
    return path


@pytest.fixture
def bronze_factory(tmp_path):
    bronze_dir = tmp_path / "bronze"

    def _make(run_date: str, location_id: str, days):
        return write_bronze(bronze_dir, run_date, location_id, days)

    _make.dir = bronze_dir
    return _make


@pytest.fixture
def silver_dir(tmp_path):
    return tmp_path / "silver"


@pytest.fixture
def gold_dir(tmp_path):
    return tmp_path / "gold"
