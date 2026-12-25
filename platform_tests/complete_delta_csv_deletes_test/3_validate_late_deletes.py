"""Step 3 — deletes that landed after their export's updates still apply.

Silver had already taken export 3 from the updates table, and it changed nothing. That
says nothing about the deletes table, so C is retired now. Export 2, taken from both
tables, stays skipped. E goes too: export 4's deletes came before its updates.
"""

import sys

# Databricks exec()s a workspace file, so __file__ is never defined here;
# the workflow passes this script's directory as the first parameter.
sys.path.append(sys.argv[1])

from _shared import (  # noqa: E402
    AFTER_ROUND_2,
    deletes,
    expect_exports,
    expect_history,
    updates,
)
from pyspark.sql import SparkSession  # noqa: E402

spark = SparkSession.builder.getOrCreate()

expect_history(spark, AFTER_ROUND_2)
expect_exports(spark, "silver_late_deletes", "export_skipped", updates(2) | deletes(2))
expect_exports(spark, "silver_late_deletes", "export_processed", updates(3) | deletes(3, 4))

print("late deletes validated")
