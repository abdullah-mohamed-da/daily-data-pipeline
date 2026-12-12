"""One run through every layer, with the quality gate deciding the outcome."""
from __future__ import annotations

from pipeline import config, gold, quality, silver

GOOD_DAYS = [
    ("2026-12-09", 19.0, 8.0, 0.0, 6.0),
    ("2026-12-10", 20.5, 9.3, 0.0, 7.9),
]


def build_layers(bronze_dir, silver_dir, gold_dir):
    silver.run(bronze_dir, silver_dir)
    silver_rows = silver.read_silver(silver_dir)
    dim_date = gold.build_dim_date(row["date"] for row in silver_rows)
    dim_location = gold.build_dim_location()
    fact = gold.build_fact(silver_rows, dim_date, dim_location)
    gold.write_gold(dim_date, dim_location, fact, gold_dir)
    return silver_rows, dim_date, dim_location, fact


def run_checks(silver_rows, dim_date, dim_location, fact):
    results = [
        quality.check_unique_key(fact, ("date_key", "location_key")),
        quality.check_unique_key(dim_date, ("date_key",)),
        quality.check_unique_key(dim_location, ("location_key",)),
        quality.check_referential_integrity(fact, "date_key", dim_date, "date_key"),
        quality.check_referential_integrity(fact, "location_key", dim_location, "location_key"),
        quality.check_row_count_reconciliation(len(silver_rows), len(fact), "silver rows", "fact rows"),
        quality.check_completeness(silver_rows, config.REQUIRED_COLUMNS),
        quality.check_no_sentinel_values(fact, ("date_key", "location_key"), gold.UNKNOWN_KEY),
    ]
    for column, (minimum, maximum) in config.VALUE_RANGES.items():
        results.append(quality.check_value_range(fact, column, minimum, maximum))
    return results


def test_a_clean_batch_passes_every_check(bronze_factory, silver_dir, gold_dir):
    bronze_factory("2026-12-10", "cairo-eg", GOOD_DAYS)
    bronze_factory("2026-12-10", "alexandria-eg", GOOD_DAYS)
    bronze_factory("2026-12-11", "cairo-eg", GOOD_DAYS)

    silver_rows, dim_date, dim_location, fact = build_layers(
        bronze_factory.dir, silver_dir, gold_dir
    )
    results = run_checks(silver_rows, dim_date, dim_location, fact)

    failed = [result for result in results if not result.passed]
    assert failed == []
    assert len(silver_rows) == 4
    assert len(fact) == 4


def test_a_row_with_an_impossible_temperature_fails_the_gate(bronze_factory, silver_dir, gold_dir):
    bronze_factory("2026-12-10", "cairo-eg", [("2026-12-10", 999.0, 9.3, 0.0, 7.9)])
    silver_rows, dim_date, dim_location, fact = build_layers(
        bronze_factory.dir, silver_dir, gold_dir
    )
    results = run_checks(silver_rows, dim_date, dim_location, fact)
    failed = [result.name for result in results if not result.passed]
    assert any("temp_max_c" in name for name in failed)


def test_a_missing_location_fails_the_unknown_member_check(bronze_factory, silver_dir, gold_dir):
    bronze_factory("2026-12-10", "nowhere-eg", GOOD_DAYS)
    silver_rows, dim_date, dim_location, fact = build_layers(
        bronze_factory.dir, silver_dir, gold_dir
    )
    results = run_checks(silver_rows, dim_date, dim_location, fact)
    failed = [result.name for result in results if not result.passed]
    assert any("Unknown member" in name for name in failed)
