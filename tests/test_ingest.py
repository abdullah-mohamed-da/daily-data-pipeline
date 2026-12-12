"""Bronze layer: the request we send and the bytes we keep."""
from __future__ import annotations

import json
import os

import pytest

from pipeline import config, ingest

CAIRO = config.LOCATIONS[0]


def test_build_url_uses_the_configured_contract():
    url = ingest.build_url(CAIRO)
    assert url.startswith("https://api.open-meteo.com/v1/forecast?")
    assert "daily=temperature_2m_max%2Ctemperature_2m_min" in url
    assert "past_days=7" in url
    assert "forecast_days=1" in url
    assert "timezone=Africa%2FCairo" in url
    assert "latitude=30.0444" in url


def test_build_url_carries_no_credentials():
    url = ingest.build_url(CAIRO).lower()
    for marker in ("apikey", "api_key", "token", "secret"):
        assert marker not in url


def test_validate_payload_accepts_a_complete_response():
    payload = {
        "daily": {
            "time": ["2026-12-10", "2026-12-11"],
            "temperature_2m_max": [20.5, 21.0],
            "temperature_2m_min": [9.3, 10.1],
            "precipitation_sum": [0.0, 0.4],
            "wind_speed_10m_max": [7.9, 11.2],
        }
    }
    parsed = ingest.validate_payload(json.dumps(payload).encode("utf-8"), CAIRO)
    assert parsed["daily"]["time"] == ["2026-12-10", "2026-12-11"]


def test_validate_payload_rejects_missing_daily_block():
    with pytest.raises(ingest.IngestionError):
        ingest.validate_payload(b'{"latitude": 30.0}', CAIRO)


def test_validate_payload_rejects_a_short_variable():
    payload = {
        "daily": {
            "time": ["2026-12-10", "2026-12-11"],
            "temperature_2m_max": [20.5],
            "temperature_2m_min": [9.3, 10.1],
            "precipitation_sum": [0.0, 0.4],
            "wind_speed_10m_max": [7.9, 11.2],
        }
    }
    with pytest.raises(ingest.IngestionError):
        ingest.validate_payload(json.dumps(payload).encode("utf-8"), CAIRO)


def test_validate_payload_rejects_non_json():
    with pytest.raises(ingest.IngestionError):
        ingest.validate_payload(b"<html>rate limited</html>", CAIRO)


def test_write_partition_keeps_the_exact_bytes(tmp_path):
    raw = b'{"daily": {"time": ["2026-12-10"]}}'
    path = ingest.write_partition(raw, __import__("datetime").date(2026, 12, 10), "cairo-eg", tmp_path)
    assert path == tmp_path / "dt=2026-12-10" / "location_id=cairo-eg" / "response.json"
    assert path.read_bytes() == raw


@pytest.mark.skipif(
    os.environ.get("RUN_NETWORK_TESTS") != "1",
    reason="set RUN_NETWORK_TESTS=1 to call the live API",
)
def test_live_api_returns_a_usable_payload():
    raw = ingest.fetch_raw(CAIRO)
    payload = ingest.validate_payload(raw, CAIRO)
    assert len(payload["daily"]["time"]) >= 8
