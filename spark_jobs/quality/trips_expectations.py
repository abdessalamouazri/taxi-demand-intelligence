"""Great Expectations suite applied to trips at the entry of the Silver layer.

`mostly` thresholds accept the known noise of raw TLC data; below them the run fails.
"""
import json
import os
from datetime import datetime

import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import DataFrame

REPORT_DIR = "/data/quality"


def build_suite() -> gx.ExpectationSuite:
    suite = gx.ExpectationSuite(name="trips_silver_entry")
    for exp in [
        gxe.ExpectColumnValuesToNotBeNull(column="pickup_ts"),
        gxe.ExpectColumnValuesToNotBeNull(column="pu_zone_id"),
        gxe.ExpectColumnValuesToBeBetween(column="fare_amount", min_value=0, max_value=1000, mostly=0.95),
        gxe.ExpectColumnValuesToBeBetween(column="trip_distance", min_value=0, max_value=200, mostly=0.95),
        gxe.ExpectColumnValuesToBeBetween(column="passenger_count", min_value=1, max_value=6, mostly=0.80),
        gxe.ExpectColumnValuesToBeBetween(column="pu_zone_id", min_value=1, max_value=265),
        gxe.ExpectColumnValuesToBeInSet(column="payment_type", value_set=[0, 1, 2, 3, 4, 5, 6]),
        gxe.ExpectColumnValuesToBeBetween(column="duration_min", min_value=0, max_value=300, mostly=0.95),
    ]:
        suite.add_expectation(exp)
    return suite


def validate(df: DataFrame, name: str) -> dict:
    """Validate df, write a JSON report to /data/quality and raise if the suite fails."""
    context = gx.get_context(mode="ephemeral")
    batch = (context.data_sources.add_spark("spark")
             .add_dataframe_asset(name)
             .add_batch_definition_whole_dataframe("all")
             .get_batch(batch_parameters={"dataframe": df}))
    result = batch.validate(build_suite())

    summary = {
        "dataset": name, "success": result.success, "run_at": datetime.utcnow().isoformat(),
        "checks": [{"expectation": r.expectation_config.type,
                    "column": r.expectation_config.kwargs.get("column"),
                    "success": r.success,
                    "unexpected_percent": r.result.get("unexpected_percent")} for r in result.results],
    }
    os.makedirs(REPORT_DIR, exist_ok=True)
    with open(f"{REPORT_DIR}/{name}_{datetime.utcnow():%Y%m%dT%H%M%S}.json", "w") as f:
        json.dump(summary, f, indent=2)
    for c in summary["checks"]:
        print(f"[GX] {'OK  ' if c['success'] else 'FAIL'} {c['expectation']}({c['column']})"
              f" unexpected={c['unexpected_percent']}")
    if not result.success:
        raise RuntimeError(f"Great Expectations suite failed for {name}")
    return summary
