"""Step 2 — the second silver run found nothing new and left the table alone.

Exports 2 and 3 opened no row, so the target's watermark still points at export 1. A run
that trusted it alone would apply B's delete again: B's __LAST_MODIFIED_DT would move and
a second step would be logged for an export already applied.
"""

import sys

# Databricks exec()s a workspace file, so __file__ is never defined here;
# the workflow passes this script's directory as the first parameter.
sys.path.append(sys.argv[1])

from _shared import (  # noqa: E402
    AFTER_ROUND_1,
    SILVER_TABLE,
    deletes,
    expect_exports,
    expect_history,
    expect_no_step,
    qualified,
    updates,
)
from pyspark.sql import SparkSession  # noqa: E402

spark = SparkSession.builder.getOrCreate()

expect_history(spark, AFTER_ROUND_1)

# Every export is on record for each table that brought it, changed rows or not.
expect_exports(spark, "silver_first", "export_processed", updates(1, 2, 3) | deletes(1, 2))

expect_exports(spark, "silver_rerun", "export_skipped", updates(2, 3) | deletes(2))
expect_exports(spark, "silver_rerun", "export_processed", set())
expect_no_step(spark, "silver_rerun")

# One write time per run, so a second one would be the rerun's.
stamps = spark.table(qualified(SILVER_TABLE)).select("__LAST_MODIFIED_DT").distinct().count()
assert stamps == 1, f"expected the first run's write time only, found {stamps}"

print("silver rerun validated")
