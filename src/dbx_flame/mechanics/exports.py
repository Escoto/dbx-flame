"""Which exports a target already took: the record each step leaves, and the check a
watermark read makes against it (gh #84).

An export that changes nothing leaves no row behind, so the target's own watermark can't
pass it. Its export_processed record can. The record names the table the export was read
from, because an updates and a deletes table can bring the same export in different runs.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from pyspark.sql import functions as F

from dbx_flame.pipelines.enrichment import EXPORT_DATE, SOURCE

if TYPE_CHECKING:
    from datetime import datetime

    from pyspark.sql import Column, DataFrame

    from dbx_flame.context.context import Context

EXPORT_PROCESSED = "export_processed"
EXPORT_SKIPPED = "export_skipped"


def exports_in(df: DataFrame) -> dict[datetime, list[str]]:
    """Each export the frame carries, with the sources it came from."""
    assert EXPORT_DATE in df.columns and SOURCE in df.columns  # stamped where data enters
    found: dict[datetime, list[str]] = {}
    for export, source in df.select(EXPORT_DATE, SOURCE).distinct().collect():
        found.setdefault(export, []).append(source)
    return {export: sorted(sources) for export, sources in found.items()}


def log_processed(
    ctx: Context,
    writer: str,
    version: int,
    source_table: str | None,
    exports: dict[datetime, list[str]],
) -> None:
    """Log one export_processed record per export a step took from a table, changed rows or not.

    The record names the target by its Delta table id, so a dropped and recreated target
    starts with none, and carries the version after the step, so a restore can undo it.
    A file origin has no source_table; no watermark read looks for its records.
    """
    if not exports:
        return

    table_id = _table_id(ctx)
    for export, sources in sorted(exports.items()):
        ctx.logger.info(
            name=EXPORT_PROCESSED,
            source=writer,
            total=version,
            description=f"export {export} processed into {ctx.target_table} (version {version})",
            metadata=json.dumps(
                {
                    "export_date": export.isoformat(),
                    "version": version,
                    "table_id": table_id,
                    "source_table": source_table,
                    "sources": sources,
                }
            ),
        )


def newest_promoted(ctx: Context, pending: dict[str, list[datetime]]) -> dict[str, datetime]:
    """The newest pending export the target already took from each source table, by its
    export_processed records. A table it took none from is absent.

    One audit query for every table, filtered to the target and the pending exports. A
    record that a restore has since undone doesn't count, so a rolled-back export is
    promoted again.
    """
    by_stamp = {export.isoformat(): export for exports in pending.values() for export in exports}
    if not by_stamp or not ctx.spark.catalog.tableExists(ctx.target_table):
        return {}

    records = (
        ctx.logger.recorded(EXPORT_PROCESSED)
        .filter(
            (_field("table_id") == _table_id(ctx))
            & _field("source_table").isin(list(pending))
            & _field("export_date").isin(list(by_stamp))
        )
        .select(_field("source_table"), _field("export_date"), _field("version").cast("long"))
        .collect()
    )
    restores = _restores(ctx)
    newest: dict[str, datetime] = {}
    for table, stamp, version in records:
        if any(restored_to < version < at for restored_to, at in restores):
            continue
        newest[table] = max(by_stamp[stamp], newest.get(table, by_stamp[stamp]))
    return newest


def _field(key: str) -> Column:
    return F.get_json_object(F.col("metadata"), f"$.{key}")


def _table_id(ctx: Context) -> str:
    return ctx.spark.sql(f"DESCRIBE DETAIL {ctx.target_table}").collect()[0]["id"]


def _restores(ctx: Context) -> list[tuple[int, int]]:
    """(version restored to, version of the restore) for every RESTORE of the target.

    A restore by timestamp names no version, so it counts as one to before the first
    commit: every record older than it is distrusted, and its export is promoted again,
    which the record hash makes a no-op.
    """
    commits = (
        ctx.spark.sql(f"DESCRIBE HISTORY {ctx.target_table}")
        .filter(F.col("operation") == "RESTORE")
        .select("version", "operationParameters")
        .collect()
    )
    restores = []
    for at, parameters in commits:
        restored_to = (parameters or {}).get("version")
        restores.append((int(restored_to) if restored_to is not None else -1, at))
    return restores
