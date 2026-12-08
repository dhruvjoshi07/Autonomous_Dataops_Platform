import argparse
import json
import re
from datetime import datetime, timezone

from engine.iceberg_session import create_iceberg_spark_session


DEFAULT_TABLE = "lakehouse.sales.stream_orders"
TABLE_PATTERN = re.compile(r"^[A-Za-z_]\w*(?:\.[A-Za-z_]\w*){2}$")


def _validate_table(table):
    if not isinstance(table, str) or not TABLE_PATTERN.fullmatch(table):
        raise ValueError("table must be a three-part Iceberg identifier")
    return table


def list_snapshots(spark, table=DEFAULT_TABLE):
    table = _validate_table(table)
    rows = spark.sql(
        "SELECT snapshot_id, committed_at, operation, summary "
        f"FROM {table}.snapshots ORDER BY committed_at DESC"
    ).collect()
    return [
        {
            "snapshot_id": int(row["snapshot_id"]),
            "committed_at": row["committed_at"],
            "operation": row["operation"],
            "summary": row["summary"],
        }
        for row in rows
    ]


def rollback_to_snapshot(spark, snapshot_id, table=DEFAULT_TABLE):
    table = _validate_table(table)
    if isinstance(snapshot_id, bool) or not isinstance(snapshot_id, int):
        raise ValueError("snapshot_id must be an integer")
    snapshots = list_snapshots(spark, table)
    if not snapshots:
        raise ValueError(f"No snapshots exist for {table}")
    known_snapshots = {snapshot["snapshot_id"] for snapshot in snapshots}
    if snapshot_id not in known_snapshots:
        raise ValueError(f"Snapshot {snapshot_id} does not belong to {table}")

    current_snapshot = snapshots[0]["snapshot_id"]
    tag_name = "pre_rollback_" + datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )
    spark.sql(
        f"ALTER TABLE {table} CREATE TAG {tag_name} "
        f"AS OF VERSION {current_snapshot}"
    )
    catalog, namespace, name = table.split(".")
    spark.sql(
        f"CALL {catalog}.system.rollback_to_snapshot("
        f"'{namespace}.{name}', {snapshot_id})"
    )
    return {
        "table": table,
        "snapshot_id": snapshot_id,
        "previous_snapshot_id": current_snapshot,
        "recovery_tag": tag_name,
    }


def main():
    parser = argparse.ArgumentParser(
        description="Inspect Iceberg snapshots or roll a table back safely"
    )
    parser.add_argument("action", choices=("history", "rollback"))
    parser.add_argument("--table", default=DEFAULT_TABLE)
    parser.add_argument("--snapshot-id", type=int)
    args = parser.parse_args()
    spark = create_iceberg_spark_session("DataOpsIcebergRollback")
    try:
        if args.action == "history":
            result = list_snapshots(spark, args.table)
        else:
            if args.snapshot_id is None:
                parser.error("--snapshot-id is required for rollback")
            result = rollback_to_snapshot(
                spark,
                args.snapshot_id,
                args.table,
            )
        print(json.dumps(result, indent=2, default=str))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
