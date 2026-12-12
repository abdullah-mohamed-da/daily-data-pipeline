"""Gold layer: a small star schema with surrogate keys and Unknown members.

    fact_daily_weather   grain: one row per date per location
    dim_date             one row per calendar date seen in silver
    dim_location         one row per configured location

Both dimensions carry an Unknown member at key -1 so a fact row can never
dangle, and a lookup that falls back to it is caught by the quality gate.
"""
from __future__ import annotations

import csv
from datetime import date
from pathlib import Path
from typing import Any, Iterable

from . import config

DATE_KEY_EPOCH = date(2000, 1, 1)
UNKNOWN_KEY = -1

DIM_DATE_FILENAME = "dim_date.csv"
DIM_LOCATION_FILENAME = "dim_location.csv"
FACT_FILENAME = "fact_daily_weather.csv"

DIM_DATE_COLUMNS = ("date_key", "date", "year", "month", "day", "weekday_name", "is_weekend")
DIM_LOCATION_COLUMNS = (
    "location_key",
    "location_id",
    "location_name",
    "country",
    "latitude",
    "longitude",
    "timezone",
)
FACT_COLUMNS = (
    "date_key",
    "location_key",
    "temp_max_c",
    "temp_min_c",
    "temp_range_c",
    "precipitation_mm",
    "wind_speed_max_kmh",
)

WEEKDAY_NAMES = (
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
)


def date_key(iso_date: str) -> int:
    """Surrogate key: whole days since 2000-01-01.

    Counting days rather than using the date itself means a key never shifts
    when older history is added later, which a row number would.
    """
    return (date.fromisoformat(iso_date) - DATE_KEY_EPOCH).days


def unknown_date_row() -> dict[str, Any]:
    return {
        "date_key": UNKNOWN_KEY,
        "date": "1900-01-01",
        "year": 1900,
        "month": 1,
        "day": 1,
        "weekday_name": "Unknown",
        "is_weekend": 0,
    }


def unknown_location_row() -> dict[str, Any]:
    return {
        "location_key": UNKNOWN_KEY,
        "location_id": "unknown",
        "location_name": "Unknown",
        "country": "Unknown",
        "latitude": None,
        "longitude": None,
        "timezone": "UTC",
    }


def build_dim_date(dates: Iterable[str]) -> list[dict[str, Any]]:
    rows = [unknown_date_row()]
    for iso in sorted(set(dates)):
        parsed = date.fromisoformat(iso)
        rows.append(
            {
                "date_key": date_key(iso),
                "date": iso,
                "year": parsed.year,
                "month": parsed.month,
                "day": parsed.day,
                "weekday_name": WEEKDAY_NAMES[parsed.weekday()],
                "is_weekend": 1 if parsed.weekday() >= 5 else 0,
            }
        )
    return rows


def build_dim_location(locations: Iterable[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    rows = [unknown_location_row()]
    for index, location in enumerate(locations if locations is not None else config.LOCATIONS, start=1):
        rows.append(
            {
                "location_key": index,
                "location_id": location["location_id"],
                "location_name": location["location_name"],
                "country": location["country"],
                "latitude": location["latitude"],
                "longitude": location["longitude"],
                "timezone": location["timezone"],
            }
        )
    return rows


def build_fact(
    silver_records: Iterable[dict[str, Any]],
    dim_date_rows: Iterable[dict[str, Any]],
    dim_location_rows: Iterable[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Resolve natural keys to surrogate keys and compute the derived measures."""
    date_keys = {row["date"]: row["date_key"] for row in dim_date_rows}
    location_keys = {row["location_id"]: row["location_key"] for row in dim_location_rows}
    fact: list[dict[str, Any]] = []
    for record in silver_records:
        temp_max = record.get("temp_max_c")
        temp_min = record.get("temp_min_c")
        temp_range = None
        if temp_max is not None and temp_min is not None:
            temp_range = round(temp_max - temp_min, 2)
        fact.append(
            {
                "date_key": date_keys.get(record["date"], UNKNOWN_KEY),
                "location_key": location_keys.get(record["location_id"], UNKNOWN_KEY),
                "temp_max_c": temp_max,
                "temp_min_c": temp_min,
                "temp_range_c": temp_range,
                "precipitation_mm": record.get("precipitation_mm"),
                "wind_speed_max_kmh": record.get("wind_speed_max_kmh"),
            }
        )
    return sorted(fact, key=lambda row: (row["date_key"], row["location_key"]))


def _write_csv(path: Path, columns: Iterable[str], rows: Iterable[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    columns = list(columns)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        for row in rows:
            writer.writerow({column: ("" if row.get(column) is None else row.get(column)) for column in columns})
    return path


def write_gold(
    dim_date_rows: Iterable[dict[str, Any]],
    dim_location_rows: Iterable[dict[str, Any]],
    fact_rows: Iterable[dict[str, Any]],
    gold_dir: Path | None = None,
) -> dict[str, Path]:
    directory = Path(gold_dir) if gold_dir is not None else config.GOLD_DIR
    return {
        "dim_date": _write_csv(directory / DIM_DATE_FILENAME, DIM_DATE_COLUMNS, dim_date_rows),
        "dim_location": _write_csv(directory / DIM_LOCATION_FILENAME, DIM_LOCATION_COLUMNS, dim_location_rows),
        "fact": _write_csv(directory / FACT_FILENAME, FACT_COLUMNS, fact_rows),
    }


def _int(value: Any) -> int | None:
    if value in (None, ""):
        return None
    return int(value)


def _float(value: Any) -> float | None:
    if value in (None, ""):
        return None
    return float(value)


def read_gold(gold_dir: Path | None = None) -> dict[str, list[dict[str, Any]]]:
    directory = Path(gold_dir) if gold_dir is not None else config.GOLD_DIR
    with (directory / DIM_DATE_FILENAME).open("r", encoding="utf-8", newline="") as handle:
        dim_date = [
            {
                "date_key": _int(row["date_key"]),
                "date": row["date"],
                "year": _int(row["year"]),
                "month": _int(row["month"]),
                "day": _int(row["day"]),
                "weekday_name": row["weekday_name"],
                "is_weekend": _int(row["is_weekend"]),
            }
            for row in csv.DictReader(handle)
        ]
    with (directory / DIM_LOCATION_FILENAME).open("r", encoding="utf-8", newline="") as handle:
        dim_location = [
            {
                "location_key": _int(row["location_key"]),
                "location_id": row["location_id"],
                "location_name": row["location_name"],
                "country": row["country"],
                "latitude": _float(row["latitude"]),
                "longitude": _float(row["longitude"]),
                "timezone": row["timezone"],
            }
            for row in csv.DictReader(handle)
        ]
    with (directory / FACT_FILENAME).open("r", encoding="utf-8", newline="") as handle:
        fact = [
            {
                "date_key": _int(row["date_key"]),
                "location_key": _int(row["location_key"]),
                "temp_max_c": _float(row["temp_max_c"]),
                "temp_min_c": _float(row["temp_min_c"]),
                "temp_range_c": _float(row["temp_range_c"]),
                "precipitation_mm": _float(row["precipitation_mm"]),
                "wind_speed_max_kmh": _float(row["wind_speed_max_kmh"]),
            }
            for row in csv.DictReader(handle)
        ]
    return {"dim_date": dim_date, "dim_location": dim_location, "fact": fact}
