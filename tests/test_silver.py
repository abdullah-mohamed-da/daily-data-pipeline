"""Silver layer: typing, explicit nulls, deduplication."""
from __future__ import annotations

from pipeline import silver


def test_types_are_explicit():
    records = silver.to_silver_records(
        [
            {
                "date": "2026-12-10",
                "location_id": "cairo-eg",
                "temp_max_c": "20.5",
                "temp_min_c": 9,
                "precipitation_mm": 0,
                "wind_speed_max_kmh": 7.9,
                "source_run_date": "2026-12-10",
            }
        ]
    )
    assert records[0]["temp_max_c"] == 20.5
    assert isinstance(records[0]["temp_max_c"], float)
    assert records[0]["temp_min_c"] == 9.0
    assert isinstance(records[0]["precipitation_mm"], float)


def test_missing_and_unparseable_values_become_none():
    records = silver.to_silver_records(
        [
            {
                "date": "2026-12-10",
                "location_id": "cairo-eg",
                "temp_max_c": None,
                "temp_min_c": "",
                "precipitation_mm": "n/a",
                "wind_speed_max_kmh": 7.9,
                "source_run_date": "2026-12-10",
            }
        ]
    )
    assert records[0]["temp_max_c"] is None
    assert records[0]["temp_min_c"] is None
    assert records[0]["precipitation_mm"] is None
    assert records[0]["wind_speed_max_kmh"] == 7.9


def test_rows_without_a_usable_date_are_dropped():
    records = silver.to_silver_records(
        [
            {"date": "not-a-date", "location_id": "cairo-eg"},
            {"date": "", "location_id": "cairo-eg"},
            {"date": "2026-12-10", "location_id": ""},
            {"date": "2026-12-10", "location_id": "cairo-eg"},
        ]
    )
    assert len(records) == 1
    assert records[0]["date"] == "2026-12-10"


def test_deduplicate_keeps_the_newest_run():
    records = [
        {"date": "2026-12-10", "location_id": "cairo-eg", "temp_max_c": 19.0, "source_run_date": "2026-12-10"},
        {"date": "2026-12-10", "location_id": "cairo-eg", "temp_max_c": 20.5, "source_run_date": "2026-12-12"},
        {"date": "2026-12-10", "location_id": "alexandria-eg", "temp_max_c": 18.1, "source_run_date": "2026-12-11"},
    ]
    deduped = silver.deduplicate(records)
    assert len(deduped) == 2
    cairo = next(row for row in deduped if row["location_id"] == "cairo-eg")
    assert cairo["temp_max_c"] == 20.5
    assert cairo["source_run_date"] == "2026-12-12"


def test_deduplicate_is_ordered_and_stable():
    records = [
        {"date": "2026-12-11", "location_id": "cairo-eg", "source_run_date": "2026-12-11"},
        {"date": "2026-12-10", "location_id": "cairo-eg", "source_run_date": "2026-12-11"},
    ]
    assert [row["date"] for row in silver.deduplicate(records)] == ["2026-12-10", "2026-12-11"]


def test_read_bronze_flattens_every_partition(bronze_factory):
    bronze_factory("2026-12-10", "cairo-eg", [("2026-12-09", 19.0, 8.0, 0.0, 6.0), ("2026-12-10", 20.5, 9.3, 0.0, 7.9)])
    bronze_factory("2026-12-11", "cairo-eg", [("2026-12-10", 21.1, 9.9, 0.0, 8.1), ("2026-12-11", 22.0, 10.2, 0.0, 9.0)])
    bronze_factory("2026-12-11", "alexandria-eg", [("2026-12-11", 19.4, 12.0, 1.2, 15.0)])

    records = silver.read_bronze(bronze_factory.dir)
    assert len(records) == 5
    assert {record["source_run_date"] for record in records} == {"2026-12-10", "2026-12-11"}
    assert {record["location_id"] for record in records} == {"cairo-eg", "alexandria-eg"}


def test_run_reports_what_it_dropped(bronze_factory, silver_dir):
    bronze_factory("2026-12-10", "cairo-eg", [("2026-12-10", 20.5, 9.3, 0.0, 7.9)])
    path, stats = silver.run(bronze_factory.dir, silver_dir)
    assert path.exists()
    assert stats["bronze_records"] == 1
    assert stats["silver_rows"] == 1
    assert stats["dropped_invalid"] == 0
    assert stats["null_counts"]["temp_max_c"] == 0


def test_write_then_read_round_trip(bronze_factory, silver_dir):
    bronze_factory("2026-12-10", "cairo-eg", [("2026-12-10", 20.5, 9.3, 0.0, 7.9)])
    silver.run(bronze_factory.dir, silver_dir)
    rows = silver.read_silver(silver_dir)
    assert rows == [
        {
            "date": "2026-12-10",
            "location_id": "cairo-eg",
            "temp_max_c": 20.5,
            "temp_min_c": 9.3,
            "precipitation_mm": 0.0,
            "wind_speed_max_kmh": 7.9,
            "source_run_date": "2026-12-10",
        }
    ]
