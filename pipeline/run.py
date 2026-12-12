"""Entry point: ingest -> silver -> gold -> data quality gate.

Exit code 0 means every layer was written and every check passed.
Exit code 1 means the batch is bad and must not be published.
"""
from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, timezone
from typing import Sequence

from . import config, gold, ingest, quality, silver


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the daily weather pipeline.")
    parser.add_argument(
        "--run-date",
        help="Bronze partition date (YYYY-MM-DD). Defaults to today in UTC.",
    )
    parser.add_argument(
        "--skip-fetch",
        action="store_true",
        help="Rebuild silver and gold from the bronze partitions already on disk.",
    )
    args = parser.parse_args(argv)

    started = datetime.now(timezone.utc)
    run_date = date.fromisoformat(args.run_date) if args.run_date else started.date()

    print(f"run date      : {run_date.isoformat()}")
    print(f"data directory: {config.DATA_DIR}")

    if args.skip_fetch:
        print("ingestion     : skipped (--skip-fetch)")
    else:
        for path in ingest.run(run_date):
            print(f"ingestion     : wrote {path.relative_to(config.DATA_DIR)} ({path.stat().st_size} bytes)")

    _, silver_stats = silver.run()
    print(
        "silver        : "
        f"{silver_stats['bronze_records']} bronze records -> "
        f"{silver_stats['silver_rows']} rows "
        f"({silver_stats['dropped_invalid']} dropped as unusable)"
    )

    silver_rows = silver.read_silver()
    dim_date_rows = gold.build_dim_date(row["date"] for row in silver_rows)
    dim_location_rows = gold.build_dim_location()
    fact_rows = gold.build_fact(silver_rows, dim_date_rows, dim_location_rows)
    gold.write_gold(dim_date_rows, dim_location_rows, fact_rows)
    print(
        "gold          : "
        f"{len(fact_rows)} fact rows, {len(dim_date_rows)} dim_date rows, "
        f"{len(dim_location_rows)} dim_location rows"
    )

    results = [
        quality.check_unique_key(fact_rows, ("date_key", "location_key"), "primary key uniqueness: fact_daily_weather"),
        quality.check_unique_key(dim_date_rows, ("date_key",), "primary key uniqueness: dim_date"),
        quality.check_unique_key(dim_location_rows, ("location_key",), "primary key uniqueness: dim_location"),
        quality.check_referential_integrity(fact_rows, "date_key", dim_date_rows, "date_key"),
        quality.check_referential_integrity(fact_rows, "location_key", dim_location_rows, "location_key"),
        quality.check_row_count_reconciliation(
            silver_stats["bronze_distinct_keys"], silver_stats["silver_rows"], "bronze distinct keys", "silver rows"
        ),
        quality.check_row_count_reconciliation(len(silver_rows), len(fact_rows), "silver rows", "fact rows"),
        quality.check_completeness(silver_rows, config.REQUIRED_COLUMNS, "completeness: silver key columns"),
        quality.check_no_sentinel_values(fact_rows, ("date_key", "location_key"), gold.UNKNOWN_KEY),
    ]
    for column, (minimum, maximum) in config.VALUE_RANGES.items():
        results.append(quality.check_value_range(fact_rows, column, minimum, maximum))

    print(quality.format_report(results))

    failures = [result for result in results if not result.passed]
    if failures:
        print("", file=sys.stderr)
        print(f"DATA QUALITY FAILED: {len(failures)} of {len(results)} checks failed. Nothing was published.", file=sys.stderr)
        return 1

    elapsed = (datetime.now(timezone.utc) - started).total_seconds()
    print(f"PIPELINE OK: {len(results)} checks passed in {elapsed:.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
