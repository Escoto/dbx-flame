"""Step 4 — updates that landed after their export's deletes are still promoted.

Silver had already taken export 4 from the deletes table. Its updates open A v2 and E v2,
and the deletes of the same export are replayed behind them, so E does not come back.
"""

import sys

# Databricks exec()s a workspace file, so __file__ is never defined here;
# the workflow passes this script's directory as the first parameter.
sys.path.append(sys.argv[1])

from _shared import (  # noqa: E402
    AFTER_ROUND_3,
    deletes,
    expect_exports,
    expect_history,
    updates,
)
from pyspark.sql import SparkSession  # noqa: E402

spark = SparkSession.builder.getOrCreate()

expect_history(spark, AFTER_ROUND_3)
expect_exports(spark, "silver_late_updates", "export_skipped", updates(2, 3) | deletes(2, 3))
expect_exports(spark, "silver_late_updates", "export_processed", updates(4) | deletes(4))

print("late updates validated")
