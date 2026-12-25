"""Step 0 — put this test's own corner of the volume back to nothing.

Scoped deliberately: the inbound and metadata roots are shared with the other
platform tests, so wiping them wholesale would delete a neighbour's checkpoints and
make its next run re-read files it had already consumed.
"""

import os
import shutil
import sys

# Databricks exec()s a workspace file, so __file__ is never defined here;
# the workflow passes this script's directory as the first parameter.
sys.path.append(sys.argv[1])

from _shared import (  # noqa: E402
    CATALOG,
    DELETES_DIRECTORY,
    DELETES_TABLE,
    INBOUND,
    METADATA,
    SCHEMA,
    SILVER_TABLE,
    UPDATES_DIRECTORY,
    UPDATES_TABLE,
    qualified,
)
from pyspark.sql import SparkSession  # noqa: E402

spark = SparkSession.builder.getOrCreate()

tables = (UPDATES_TABLE, DELETES_TABLE, SILVER_TABLE)
for table in tables:
    spark.sql(f"DROP TABLE IF EXISTS {qualified(table)}")
    print(f"dropped {qualified(table)}")

# One directory per table, matching how the framework lays metadata out:
# {metadata_path}/{catalog}/{schema}/{table}/_checkpoint/
directories = [f"{INBOUND}/{name}" for name in (UPDATES_DIRECTORY, DELETES_DIRECTORY)] + [
    f"{METADATA}/{CATALOG}/{SCHEMA}/{table}" for table in tables
]

for directory in directories:
    shutil.rmtree(directory, ignore_errors=True)
    os.makedirs(directory, exist_ok=True)
    print(f"cleared {directory}")
