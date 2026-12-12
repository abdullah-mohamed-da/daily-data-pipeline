"""Silver layer: typed, deduplicated daily records.

Each run lands eight days of data per location (seven days back plus today), so
the same calendar day appears in several bronze partitions. Silver keeps one
row per (date, location_id): the one written by the most recent run.
"""
from __future__ import annotations

import csv
import json
from datetime import date
from pathlib import Path
from typing import Any, Iterable

from . import config

SILVER_FILENAME = "daily_weather.csv"

SILVER_COLUMNS = (
    "date",
    "location_id",
    "temp_max_c",
    "temp_min_c",
    "precipitation_mm",
    "wind_speed_max_kmh",
    "source_run_date",
)

MEASURE_COLUMNS = ("temp_max_c", "temp_min_c", "precipitation_mm", "wind_speed_max_kmh")


def _coerce_float(value: Any) -> float | None:
    """Return a float, or None when the value is missing or not a number."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _coerce_date(value: Any) -> str | None:
    """Return an ISO date string, or None when the value is not a real date."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text).isoformat()
    except ValueError:
        return None


def _value_at(daily: dict[str, Any], variable: str, index: int) -> Any:
    values = daily.get(variable) or []
    if index < len(values):
        return values[index]
    return None


def read_bronze(bronze_dir: Path | None = None) -> list[dict[str, Any]]:
    """Flatten every bronze partition into one record per location per day."""
    base = Path(bronze_dir) if bronze_dir is not None else config.BRONZE_DIR
    records: list[dict[str, Any]] = []
    for path in sorted(base.glob("dt=*/location_id=*/response.json")):
        run_date = path.parent.parent.name.split("=", 1)[1]
        location_id = path.parent.name.split("=", 1)[1]
        payload = json.loads(path.read_text(encoding="utf-8"))
        daily = payload.get("daily") or {}
        for index, day in enumerate(daily.get("time") or []):
            records.append(
                {
                    "date": day,
                    "location_id": location_id,
                    "temp_max_c": _value_at(daily, "temperature_2m_max", index),
                    "temp_min_c": _value_at(daily, "temperature_2m_min", index),
                    "precipitation_mm": _value_at(daily, "precipitation_sum", index),
                    "wind_speed_max_kmh": _value_at(daily, "wind_speed_10m_max", index),
                    "source_run_date": run_date,
                }
            )
    return records


def to_silver_records(raw_records: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Cast to explicit types. Rows without a usable date or location are dropped."""
    silver: list[dict[str, Any]] = []
    for record in raw_records:
        day = _coerce_date(record.get("date"))
        location_id = str(record.get("location_id") or "").strip()
        if day is None or not location_id:
            continue
        silver.append(
            {
                "date": day,
                "location_id": location_id,
                "temp_max_c": _coerce_float(record.get("temp_max_c")),
                "temp_min_c": _coerce_float(record.get("temp_min_c")),
                "precipitation_mm": _coerce_float(record.get("precipitation_mm")),
                "wind_speed_max_kmh": _coerce_float(record.get("wind_speed_max_kmh")),
                "source_run_date": str(record.get("source_run_date") or ""),
            }
        )
    return silver


def deduplicate(records: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep one row per (date, location_id), preferring the newest run."""
    latest: dict[tuple[str, str], dict[str, Any]] = {}
    for record in records:
        key = (record["date"], record["location_id"])
        current = latest.get(key)
        if current is None or record.get("source_run_date", "") >= current.get("source_run_date", ""):
            latest[key] = record
    return [latest[key] for key in sorted(latest)]


def null_counts(records: Iterable[dict[str, Any]], columns=SILVER_COLUMNS) -> dict[str, int]:
    counts = {column: 0 for column in columns}
    for record in records:
        for column in columns:
            if record.get(column) in (None, ""):
                counts[column] += 1
    return counts


def _csv_value(value: Any) -> Any:
    return "" if value is None else value


def write_silver(records: Iterable[dict[str, Any]], silver_dir: Path | None = None) -> Path:
    directory = Path(silver_dir) if silver_dir is not None else config.SILVER_DIR
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / SILVER_FILENAME
    ordered = sorted(records, key=lambda row: (row["date"], row["location_id"]))
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(SILVER_COLUMNS))
        writer.writeheader()
        for record in ordered:
            writer.writerow({column: _csv_value(record.get(column)) for column in SILVER_COLUMNS})
    return path


def read_silver(silver_dir: Path | None = None) -> list[dict[str, Any]]:
    directory = Path(silver_dir) if silver_dir is not None else config.SILVER_DIR
    path = directory / SILVER_FILENAME
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            rows.append(
                {
                    "date": row["date"],
                    "location_id": row["location_id"],
                    "temp_max_c": _coerce_float(row["temp_max_c"]),
                    "temp_min_c": _coerce_float(row["temp_min_c"]),
                    "precipitation_mm": _coerce_float(row["precipitation_mm"]),
                    "wind_speed_max_kmh": _coerce_float(row["wind_speed_max_kmh"]),
                    "source_run_date": row["source_run_date"],
                }
            )
    return rows


def run(bronze_dir: Path | None = None, silver_dir: Path | None = None) -> tuple[Path, dict[str, Any]]:
    raw_records = read_bronze(bronze_dir)
    typed = to_silver_records(raw_records)
    deduped = deduplicate(typed)
    path = write_silver(deduped, silver_dir)
    stats = {
        "bronze_records": len(raw_records),
        "typed_records": len(typed),
        "dropped_invalid": len(raw_records) - len(typed),
        "bronze_distinct_keys": len({(row["date"], row["location_id"]) for row in typed}),
        "silver_rows": len(deduped),
        "null_counts": null_counts(deduped),
    }
    return path, stats
