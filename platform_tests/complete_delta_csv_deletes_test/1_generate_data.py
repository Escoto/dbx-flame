"""Step 1 — drop this round's exports into the directory of their feed.

The file names carry fixed stamps rather than the current time, because an export's
updates and deletes share one stamp and here they land in different rounds.
"""

import os
import sys

# Databricks exec()s a workspace file, so __file__ is never defined here;
# the workflow passes this script's directory as the first parameter.
sys.path.append(sys.argv[1])

from _shared import HEADERS, INBOUND, ROUNDS  # noqa: E402

for directory, exports in ROUNDS[sys.argv[4]].items():
    os.makedirs(f"{INBOUND}/{directory}", exist_ok=True)
    for day, rows in exports.items():
        path = f"{INBOUND}/{directory}/SUBJECTS_2026020{day}050000.csv"
        with open(path, "w", encoding="utf-8") as handle:
            handle.write("\n".join([HEADERS[directory], *rows]) + "\n")
        print(f"wrote {path}")
