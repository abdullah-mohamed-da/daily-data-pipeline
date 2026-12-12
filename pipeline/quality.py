"""Data quality gate.

Every check returns a CheckResult instead of printing a warning. The pipeline
collects the results, prints them, and exits non-zero if any of them failed, so
a bad batch never gets committed.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Sequence


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    detail: str

    def line(self) -> str:
        status = "PASS" if self.passed else "FAIL"
        return f"[{status}] {self.name}: {self.detail}"


class DataQualityError(RuntimeError):
    """Raised when one or more checks failed."""

    def __init__(self, failures: Sequence[CheckResult]):
        self.failures = list(failures)
        summary = "; ".join(f"{failure.name} ({failure.detail})" for failure in self.failures)
        super().__init__(f"{len(self.failures)} data quality check(s) failed: {summary}")


def check_unique_key(
    rows: Iterable[dict[str, Any]],
    key_columns: Sequence[str],
    name: str | None = None,
) -> CheckResult:
    """A primary key must identify exactly one row."""
    rows = list(rows)
    seen: dict[tuple, int] = {}
    for row in rows:
        key = tuple(row.get(column) for column in key_columns)
        seen[key] = seen.get(key, 0) + 1
    duplicates = sum(count - 1 for count in seen.values() if count > 1)
    label = name or f"primary key uniqueness ({', '.join(key_columns)})"
    detail = f"{len(rows)} rows, {len(seen)} distinct keys"
    if duplicates:
        detail += f", {duplicates} duplicate row(s)"
    return CheckResult(label, duplicates == 0, detail)


def check_referential_integrity(
    fact_rows: Iterable[dict[str, Any]],
    fact_column: str,
    dim_rows: Iterable[dict[str, Any]],
    dim_column: str,
    name: str | None = None,
) -> CheckResult:
    """Every foreign key in the fact table must exist in its dimension."""
    fact_rows = list(fact_rows)
    dim_values = {row.get(dim_column) for row in dim_rows}
    orphans = [row.get(fact_column) for row in fact_rows if row.get(fact_column) not in dim_values]
    label = name or f"referential integrity {fact_column} -> {dim_column}"
    detail = f"{len(fact_rows)} fact rows checked against {len(dim_values)} dimension keys"
    if orphans:
        detail += f", {len(orphans)} orphan value(s): {sorted(set(orphans))[:5]}"
    return CheckResult(label, not orphans, detail)


def check_row_count_reconciliation(
    source_count: int,
    target_count: int,
    source_layer: str,
    target_layer: str,
    name: str | None = None,
) -> CheckResult:
    """Nothing may be silently lost or invented between two layers."""
    label = name or f"row count reconciliation {source_layer} -> {target_layer}"
    detail = f"{source_layer}={source_count}, {target_layer}={target_count}"
    return CheckResult(label, source_count == target_count, detail)


def check_value_range(
    rows: Iterable[dict[str, Any]],
    column: str,
    minimum: float,
    maximum: float,
    name: str | None = None,
) -> CheckResult:
    """Values must sit inside a range a human has thought about. Nulls are allowed here."""
    rows = list(rows)
    values = [row.get(column) for row in rows]
    present = [value for value in values if value is not None]
    out_of_range = [value for value in present if not (minimum <= value <= maximum)]
    label = name or f"value range {column} within [{minimum}, {maximum}]"
    detail = f"{len(present)} values checked, {len(values) - len(present)} null"
    if out_of_range:
        detail += f", {len(out_of_range)} outside the range: {sorted(out_of_range)[:5]}"
    return CheckResult(label, not out_of_range, detail)


def check_completeness(
    rows: Iterable[dict[str, Any]],
    columns: Sequence[str],
    name: str | None = None,
) -> CheckResult:
    """Columns that identify a row must never be empty."""
    rows = list(rows)
    missing = {
        column: sum(1 for row in rows if row.get(column) in (None, ""))
        for column in columns
    }
    incomplete = {column: count for column, count in missing.items() if count}
    label = name or f"completeness ({', '.join(columns)})"
    detail = f"{len(rows)} rows checked"
    if incomplete:
        detail += ", nulls: " + ", ".join(f"{column}={count}" for column, count in incomplete.items())
    return CheckResult(label, not incomplete, detail)


def check_no_sentinel_values(
    rows: Iterable[dict[str, Any]],
    columns: Sequence[str],
    sentinel: int,
    name: str | None = None,
) -> CheckResult:
    """No fact row may fall back to an Unknown member: that hides a failed lookup."""
    rows = list(rows)
    counts = {
        column: sum(1 for row in rows if row.get(column) == sentinel)
        for column in columns
    }
    used = {column: count for column, count in counts.items() if count}
    label = name or f"no Unknown member fallback ({', '.join(columns)})"
    detail = f"{len(rows)} rows checked against sentinel {sentinel}"
    if used:
        detail += ", " + ", ".join(f"{column}={count}" for column, count in used.items())
    return CheckResult(label, not used, detail)


def enforce(results: Sequence[CheckResult]) -> None:
    """Raise DataQualityError if anything failed."""
    failures = [result for result in results if not result.passed]
    if failures:
        raise DataQualityError(failures)


def format_report(results: Sequence[CheckResult]) -> str:
    passed = sum(1 for result in results if result.passed)
    lines = ["", "data quality checks"]
    lines.extend(f"  {result.line()}" for result in results)
    lines.append(f"  {passed}/{len(results)} checks passed")
    return "\n".join(lines)
