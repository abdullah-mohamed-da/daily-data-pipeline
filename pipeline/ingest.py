"""Bronze layer: fetch the raw API response and land it unmodified.

Bronze is deliberately dumb. It stores the exact bytes the API returned, in a
partition named after the run date and the location, so every later layer can
be rebuilt from what we actually received rather than from what we remember.
"""
from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from datetime import date
from pathlib import Path
from typing import Any

from . import config


class IngestionError(RuntimeError):
    """The API did not return something we can build on."""


def build_url(location: dict[str, Any]) -> str:
    """Build the request URL for one location. No key, no token, no header tricks."""
    params = {
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "daily": ",".join(config.DAILY_VARIABLES),
        "timezone": location["timezone"],
        "past_days": config.PAST_DAYS,
        "forecast_days": config.FORECAST_DAYS,
    }
    return f"{config.API_URL}?{urllib.parse.urlencode(params)}"


def fetch_raw(location: dict[str, Any]) -> bytes:
    """Return the response body exactly as the server sent it."""
    url = build_url(location)
    request = urllib.request.Request(url, headers={"User-Agent": "daily-data-pipeline/1.0"})
    try:
        with urllib.request.urlopen(request, timeout=config.REQUEST_TIMEOUT_SECONDS) as response:
            status = getattr(response, "status", 200)
            body = response.read()
    except urllib.error.URLError as exc:
        raise IngestionError(f"{location['location_id']}: request to {url} failed ({exc})") from exc
    if status != 200:
        raise IngestionError(f"{location['location_id']}: HTTP {status} from {url}")
    if not body:
        raise IngestionError(f"{location['location_id']}: empty response body from {url}")
    return body


def validate_payload(raw: bytes, location: dict[str, Any]) -> dict[str, Any]:
    """Fail fast when the payload does not have the shape the silver layer expects."""
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise IngestionError(f"{location['location_id']}: response is not valid JSON ({exc})") from exc
    daily = payload.get("daily") or {}
    dates = daily.get("time") or []
    if not dates:
        raise IngestionError(f"{location['location_id']}: response has no daily.time values")
    for variable in config.DAILY_VARIABLES:
        values = daily.get(variable)
        if values is None:
            raise IngestionError(f"{location['location_id']}: response is missing daily.{variable}")
        if len(values) != len(dates):
            raise IngestionError(
                f"{location['location_id']}: daily.{variable} has {len(values)} values for {len(dates)} dates"
            )
    return payload


def partition_path(run_date: date, location_id: str, bronze_dir: Path | None = None) -> Path:
    base = Path(bronze_dir) if bronze_dir is not None else config.BRONZE_DIR
    return base / f"dt={run_date.isoformat()}" / f"location_id={location_id}" / "response.json"


def write_partition(raw: bytes, run_date: date, location_id: str, bronze_dir: Path | None = None) -> Path:
    path = partition_path(run_date, location_id, bronze_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    return path


def run(run_date: date, locations=None, bronze_dir: Path | None = None) -> list[Path]:
    written: list[Path] = []
    for location in locations or config.LOCATIONS:
        raw = fetch_raw(location)
        validate_payload(raw, location)
        written.append(write_partition(raw, run_date, location["location_id"], bronze_dir))
    return written
