"""Constants and assertions shared by the complete_delta_csv_deletes_test steps.

Deliberately dependency-free: these run as spark_python_task on a cluster, not
under pytest, so a failed assert is what fails the task.

Two feeds, each with its own Bronze table, bring the exports of Feb 1 to 4. Export 1 is
the only one that opens rows until the last round, so the target's own watermark stays
there and every later run sees exports 2 onward as pending. Only the export_processed
records tell it which of them it already took, and from which table.
"""

import json
import sys

# Every step is called with [base, catalog, env, ...]; the framework resolves the same pair.
CATALOG = f"{sys.argv[2]}_{sys.argv[3]}"
SCHEMA = "functional_testing"
AUDIT_TABLE = f"`monitoring_{sys.argv[3]}`.`audit`.`flame_logs`"

UPDATES_TABLE = "COMPLETE_DELTA_DELETES_BRONZE_UPDATES_1"
DELETES_TABLE = "COMPLETE_DELTA_DELETES_BRONZE_DELETES_1"
SILVER_TABLE = "COMPLETE_DELTA_DELETES_SILVER_1"

VOLUME = f"/Volumes/{CATALOG}/{SCHEMA}/source_data"
INBOUND = f"{VOLUME}/inbound"
METADATA = f"{VOLUME}/metadata"
UPDATES_DIRECTORY = "COMPLETE_DELTA_DELETES_UPDATES_SOURCE_1"
DELETES_DIRECTORY = "COMPLETE_DELTA_DELETES_DELETES_SOURCE_1"

HEADERS = {UPDATES_DIRECTORY: "ID,PAYLOAD,CHANGE_TS", DELETES_DIRECTORY: "ID,DELETED_TS"}

# A as every export re-sends it until export 4: the same content, so it changes nothing.
UNCHANGED = "A,v1,2026-02-01 04:00:00"

# Round -> directory -> export (the day of February in its file name) -> rows.
ROUNDS = {
    # Exports 2 and 3 change no record. Export 2 also deletes B.
    "1": {
        UPDATES_DIRECTORY: {
            1: [UNCHANGED, *(f"{key},v1,2026-02-01 04:00:00" for key in "BCDE")],
            2: [UNCHANGED],
            3: [UNCHANGED],
        },
        DELETES_DIRECTORY: {1: ["D,2026-02-01 04:30:00"], 2: ["B,2026-02-02 04:30:00"]},
    },
    # Export 3's deletes land after its updates were taken, export 4's before its updates.
    "2": {
        DELETES_DIRECTORY: {3: ["C,2026-02-03 04:30:00"], 4: ["E,2026-02-04 04:30:00"]},
    },
    # Export 4's updates, at last: E changed before it was deleted.
    "3": {
        UPDATES_DIRECTORY: {4: ["A,v2,2026-02-04 04:00:00", "E,v2,2026-02-04 04:00:00"]},
    },
}

# Silver after each round, as (ID, PAYLOAD, start, end, current, deleted).
_OPENED = "2026-02-01 04:00:00"
_CHANGED = "2026-02-04 04:00:00"
_B = ("B", "v1", _OPENED, "2026-02-02 04:30:00", "N", "Y")
_C = ("C", "v1", _OPENED, "2026-02-03 04:30:00", "N", "Y")
_D = ("D", "v1", _OPENED, "2026-02-01 04:30:00", "N", "Y")
_E = ("E", "v1", _OPENED, "2026-02-04 04:30:00", "N", "Y")

AFTER_ROUND_1 = {
    ("A", "v1", _OPENED, None, "Y", "N"),
    _B,
    ("C", "v1", _OPENED, None, "Y", "N"),
    _D,
    ("E", "v1", _OPENED, None, "Y", "N"),
}
AFTER_ROUND_2 = {("A", "v1", _OPENED, None, "Y", "N"), _B, _C, _D, _E}
AFTER_ROUND_3 = {
    ("A", "v1", _OPENED, _CHANGED, "N", "N"),
    ("A", "v2", _CHANGED, None, "Y", "N"),
    _B,
    _C,
    _D,
    _E,
    ("E", "v2", _CHANGED, "2026-02-04 04:30:00", "N", "Y"),
}


def qualified(table: str) -> str:
    return f"`{CATALOG}`.`{SCHEMA}`.`{table}`"


def updates(*exports: int) -> set:
    """These exports of the updates table, as the audit records name them."""
    return {(qualified(UPDATES_TABLE), f"2026-02-0{export}T05:00:00") for export in exports}


def deletes(*exports: int) -> set:
    return {(qualified(DELETES_TABLE), f"2026-02-0{export}T05:00:00") for export in exports}


def expect_history(spark, expected: set) -> None:
    """Every history row silver holds, and no other."""
    rows = spark.table(qualified(SILVER_TABLE)).collect()
    actual = [
        (
            row["ID"],
            row["PAYLOAD"],
            str(row["__START_DATE"]),
            None if row["__END_DATE"] is None else str(row["__END_DATE"]),
            row["__CURRENT_FLAG"],
            row["__DELETED_FLAG"],
        )
        for row in rows
    ]
    assert len(actual) == len(set(actual)), f"duplicate history rows: {sorted(actual, key=str)}"
    assert (
        set(actual) == expected
    ), f"history differs: missing={expected - set(actual)} extra={set(actual) - expected}"


def expect_exports(spark, task_key: str, event: str, expected: set) -> None:
    """One task of this run logged the event for exactly these (source table, export) pairs.

    A validation step is called with the job's run id after [base, catalog, env].
    """
    logged = [
        (record["source_table"], record["export_date"])
        for record in _logged(spark, task_key, event)
    ]
    assert sorted(logged) == sorted(expected), f"{task_key}: {event} logged for {sorted(logged)}"


def expect_no_step(spark, task_key: str) -> None:
    steps = _logged(spark, task_key, "step_promoted")
    assert not steps, f"{task_key} promoted {steps}"


def _logged(spark, task_key: str, event: str) -> list:
    """The metadata of every row one task of this run logged for an event."""
    rows = spark.table(AUDIT_TABLE).where(
        f"__workflow_run_id = '{sys.argv[4]}' AND __task_key = '{task_key}' AND name = '{event}'"
    )
    return [json.loads(row["metadata"]) for row in rows.collect()]
