"""Gold layer: the star schema, surrogate keys and Unknown members."""
from __future__ import annotations

from pipeline import config, gold


def test_date_key_counts_days_and_is_stable():
    assert gold.date_key("2000-01-01") == 0
    assert gold.date_key("2000-01-02") == 1
    assert gold.date_key("2026-12-10") == gold.date_key("2026-12-10")


def test_dim_date_starts_with_the_unknown_member():
    rows = gold.build_dim_date(["2026-12-10", "2026-12-11"])
    assert rows[0]["date_key"] == gold.UNKNOWN_KEY
    assert rows[0]["weekday_name"] == "Unknown"
    assert len(rows) == 3
    assert rows[1]["date"] == "2026-12-10"
    assert rows[2]["date"] == "2026-12-11"


def test_dim_date_flags_weekends():
    rows = {row["date"]: row for row in gold.build_dim_date(["2026-12-11", "2026-12-12"])}
    assert rows["2026-12-11"]["weekday_name"] == "Friday"
    assert rows["2026-12-11"]["is_weekend"] == 0
    assert rows["2026-12-12"]["weekday_name"] == "Saturday"
    assert rows["2026-12-12"]["is_weekend"] == 1


def test_dim_date_does_not_duplicate_a_repeated_date():
    assert len(gold.build_dim_date(["2026-12-10", "2026-12-10"])) == 2


def test_dim_location_starts_with_the_unknown_member():
    rows = gold.build_dim_location()
    assert rows[0]["location_key"] == gold.UNKNOWN_KEY
    assert rows[0]["location_id"] == "unknown"
    assert [row["location_id"] for row in rows[1:]] == [loc["location_id"] for loc in config.LOCATIONS]
    assert [row["location_key"] for row in rows[1:]] == list(range(1, len(config.LOCATIONS) + 1))


def test_fact_resolves_keys_and_computes_the_range():
    dim_date = gold.build_dim_date(["2026-12-10"])
    dim_location = gold.build_dim_location()
    fact = gold.build_fact(
        [
            {
                "date": "2026-12-10",
                "location_id": "cairo-eg",
                "temp_max_c": 20.5,
                "temp_min_c": 9.3,
                "precipitation_mm": 0.0,
                "wind_speed_max_kmh": 7.9,
            }
        ],
        dim_date,
        dim_location,
    )
    assert fact[0]["date_key"] == gold.date_key("2026-12-10")
    assert fact[0]["location_key"] == 1
    assert fact[0]["temp_range_c"] == 11.2


def test_fact_keeps_nulls_and_skips_the_range_when_it_cannot_be_computed():
    dim_date = gold.build_dim_date(["2026-12-10"])
    dim_location = gold.build_dim_location()
    fact = gold.build_fact(
        [
            {
                "date": "2026-12-10",
                "location_id": "cairo-eg",
                "temp_max_c": None,
                "temp_min_c": 9.3,
                "precipitation_mm": None,
                "wind_speed_max_kmh": 7.9,
            }
        ],
        dim_date,
        dim_location,
    )
    assert fact[0]["temp_max_c"] is None
    assert fact[0]["temp_range_c"] is None


def test_an_unmatched_location_falls_back_to_the_unknown_member():
    dim_date = gold.build_dim_date(["2026-12-10"])
    dim_location = gold.build_dim_location()
    fact = gold.build_fact(
        [{"date": "2026-12-10", "location_id": "nowhere", "temp_max_c": 1.0, "temp_min_c": 0.0}],
        dim_date,
        dim_location,
    )
    assert fact[0]["location_key"] == gold.UNKNOWN_KEY


def test_fact_has_one_row_per_silver_row():
    silver_rows = [
        {"date": "2026-12-10", "location_id": "cairo-eg", "temp_max_c": 20.5, "temp_min_c": 9.3},
        {"date": "2026-12-10", "location_id": "alexandria-eg", "temp_max_c": 19.1, "temp_min_c": 12.0},
    ]
    dim_date = gold.build_dim_date(row["date"] for row in silver_rows)
    dim_location = gold.build_dim_location()
    fact = gold.build_fact(silver_rows, dim_date, dim_location)
    assert len(fact) == len(silver_rows)
    assert {row["location_key"] for row in fact} == {1, 2}


def test_write_then_read_round_trip(gold_dir):
    dim_date = gold.build_dim_date(["2026-12-10"])
    dim_location = gold.build_dim_location()
    fact = gold.build_fact(
        [
            {
                "date": "2026-12-10",
                "location_id": "cairo-eg",
                "temp_max_c": 20.5,
                "temp_min_c": 9.3,
                "precipitation_mm": 0.0,
                "wind_speed_max_kmh": 7.9,
            }
        ],
        dim_date,
        dim_location,
    )
    gold.write_gold(dim_date, dim_location, fact, gold_dir)
    read_back = gold.read_gold(gold_dir)
    assert read_back["fact"] == fact
    assert read_back["dim_date"] == dim_date
    assert read_back["dim_location"] == dim_location
