"""The data quality gate: each check has to fail when the data is actually broken."""
from __future__ import annotations

import pytest

from pipeline import quality


def test_primary_key_uniqueness_passes_on_distinct_keys():
    result = quality.check_unique_key([{"a": 1}, {"a": 2}], ("a",))
    assert result.passed is True


def test_primary_key_uniqueness_fails_on_a_duplicate():
    result = quality.check_unique_key([{"a": 1}, {"a": 1}], ("a",))
    assert result.passed is False
    assert "1 duplicate" in result.detail


def test_primary_key_uniqueness_fails_on_a_duplicate_composite_key():
    rows = [{"a": 1, "b": 2}, {"a": 1, "b": 2}, {"a": 1, "b": 3}]
    assert quality.check_unique_key(rows, ("a", "b")).passed is False


def test_referential_integrity_passes_when_every_key_exists():
    fact = [{"date_key": 1}, {"date_key": 2}]
    dim = [{"date_key": 1}, {"date_key": 2}]
    assert quality.check_referential_integrity(fact, "date_key", dim, "date_key").passed is True


def test_referential_integrity_fails_on_an_orphan():
    fact = [{"date_key": 1}, {"date_key": 99}]
    dim = [{"date_key": 1}]
    result = quality.check_referential_integrity(fact, "date_key", dim, "date_key")
    assert result.passed is False
    assert "99" in result.detail


def test_row_count_reconciliation_passes_when_counts_match():
    assert quality.check_row_count_reconciliation(5, 5, "silver rows", "fact rows").passed is True


def test_row_count_reconciliation_fails_when_a_row_was_lost():
    result = quality.check_row_count_reconciliation(5, 4, "silver rows", "fact rows")
    assert result.passed is False
    assert "silver rows=5" in result.detail


def test_value_range_passes_inside_the_range():
    assert quality.check_value_range([{"x": 1.0}, {"x": 5.0}], "x", 0.0, 10.0).passed is True


def test_value_range_fails_outside_the_range():
    result = quality.check_value_range([{"x": 1.0}, {"x": 99.0}], "x", 0.0, 10.0)
    assert result.passed is False
    assert "99" in result.detail


def test_value_range_ignores_nulls_but_reports_them():
    result = quality.check_value_range([{"x": None}, {"x": 5.0}], "x", 0.0, 10.0)
    assert result.passed is True
    assert "1 null" in result.detail


def test_completeness_fails_on_a_missing_key_column():
    rows = [{"date": "2026-12-10", "location_id": "cairo-eg"}, {"date": "", "location_id": "cairo-eg"}]
    result = quality.check_completeness(rows, ("date", "location_id"))
    assert result.passed is False
    assert "date=1" in result.detail


def test_no_sentinel_values_fails_when_a_lookup_fell_back():
    rows = [{"date_key": 1, "location_key": -1}]
    result = quality.check_no_sentinel_values(rows, ("date_key", "location_key"), -1)
    assert result.passed is False
    assert "location_key=1" in result.detail


def test_enforce_raises_with_every_failure():
    results = [
        quality.check_unique_key([{"a": 1}, {"a": 1}], ("a",)),
        quality.check_row_count_reconciliation(2, 1, "a", "b"),
        quality.check_unique_key([{"a": 1}], ("a",)),
    ]
    with pytest.raises(quality.DataQualityError) as error:
        quality.enforce(results)
    assert len(error.value.failures) == 2


def test_enforce_is_silent_when_everything_passes():
    quality.enforce([quality.check_unique_key([{"a": 1}], ("a",))])


def test_format_report_shows_pass_and_fail_lines():
    report = quality.format_report(
        [
            quality.check_unique_key([{"a": 1}], ("a",)),
            quality.check_row_count_reconciliation(2, 1, "a", "b"),
        ]
    )
    assert "[PASS]" in report
    assert "[FAIL]" in report
    assert "1/2 checks passed" in report
