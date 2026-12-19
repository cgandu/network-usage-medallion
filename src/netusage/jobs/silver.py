"""Silver job: bronze Delta tables -> silver Delta tables.

Two kinds of silver table, written two ways:
- **Snapshot tables** (users, apps, groups, rules, memberships, resolutions, rule_access): built
  from the newest bronze snapshot and small enough to rebuild on every run, so each one is
  overwritten in a single commit. Re-running gives the same rows (a new table version with the
  same content).
- **Traffic events**: the bronze batches ``start <= batch_date <= end`` (a day, or a range for a
  backfill), merged into silver on ``event_id``. A new event is inserted; an event already in
  silver (a duplicate delivered again in a later batch, or the same batch re-run) is replaced
  only by a better copy, ranked like the dedup within a batch (``EVENT_COPY_RANK``: clean beats
  corrupt, then the earliest batch). So the table does not depend on the order batches are run
  in, and re-running a batch inserts and updates nothing.
- **Quarantine**: events with no ``event_id`` cannot be merged (no key to match on; inserting
  them on every run would duplicate them). They go to ``traffic_events_quarantine``, replaced by
  ``batch_date`` like bronze.

The tables are written one by one, so the set is not atomic: if a run fails halfway, some tables
are new and some old. Re-running the job fixes that, because every write is idempotent.

Locally: ``python -m netusage.jobs.silver --start 2025-01-01 --end 2025-01-31``.
"""

import argparse
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from netusage import config as C
from netusage import io
from netusage.transforms.silver import (
    EVENT_COPY_RANK,
    ad_groups,
    apps,
    group_members,
    latest_snapshot,
    resolution_states,
    rule_access,
    traffic_events,
    users,
    vpn_rules,
)

EVENTS_TABLE = "traffic_events"
QUARANTINE_TABLE = "traffic_events_quarantine"


def build_snapshot_tables(spark: SparkSession, bronze: str | Path) -> dict[str, DataFrame]:
    """Every silver snapshot table, as lazy DataFrames read from bronze (nothing is written).

    This is the one place that decides which input goes to which transform; the job and the
    integration tests both use it. Tables that feed others (groups, rules, states) are reused as
    DataFrames, so Spark recomputes them inside each plan that needs them: cheap at this size,
    and every table comes from the same bronze snapshot.
    """

    def read(entity: str) -> DataFrame:
        return io.read_delta(spark, io.table_target(bronze, entity))

    # Every user of the newest snapshot, ANY status: decides is_orphan. Not silver users (active
    # only): a disabled user is still a real person, so their memberships are not orphans.
    all_users = latest_snapshot(read("users"))
    groups = ad_groups(read("ad_group"))
    rules = vpn_rules(read("vpn_rules"))
    states = resolution_states(read("resource_resolution"))
    return {
        "users": users(read("users")),
        "apps": apps(read("apps")),
        "ad_groups": groups,
        "vpn_rules": rules,
        "group_members": group_members(read("ad_group_membership"), groups, all_users),
        "resolution_states": states,
        "rule_access": rule_access(rules, states),
    }


def write_snapshot_tables(spark: SparkSession, bronze: str | Path, silver: str | Path) -> list[str]:
    """Overwrite every silver snapshot table with a rebuild from the newest bronze snapshot.

    Returns the names of the tables written.
    """
    tables = build_snapshot_tables(spark, bronze)
    for name, df in tables.items():
        io.overwrite_delta(df, io.table_target(silver, name))
    return list(tables)


def better_copy(new: str = "s", old: str = "t") -> str:
    """SQL condition: the row aliased ``new`` is a better copy of the event than ``old``.

    Compares ``EVENT_COPY_RANK`` as structs, which Spark orders field by field like Python
    tuples (``false < true``): ``struct(s.is_corrupt, s.batch_date, s.source_file) <
    struct(t.is_corrupt, t.batch_date, t.source_file)``. Strictly less: an identical copy (the
    same batch re-run) is not better, so it changes nothing.
    """

    def rank(alias: str) -> str:
        return f"struct({', '.join(f'{alias}.{c}' for c in EVENT_COPY_RANK)})"

    return f"{rank(new)} < {rank(old)}"


def write_traffic_events(
    spark: SparkSession, bronze: str | Path, silver: str | Path, start: date, end: date
) -> dict[str, int]:
    """Merge the bronze batches in ``[start, end]`` into silver events; quarantine id-less rows.

    Returns the MERGE's ``num_inserted_rows`` and ``num_updated_rows``.
    """
    condition = io.batch_range(start, end)
    batches = io.read_delta(spark, io.table_target(bronze, io.EVENT_ENTITY)).where(condition)
    events = traffic_events(batches)  # deduplicated within the batches: one row per event_id
    no_id = F.col("event_id").isNull()

    io.replace_delta(events.where(no_id), io.table_target(silver, QUARANTINE_TABLE), condition)
    return io.merge_delta(
        events.where(~no_id),
        io.table_target(silver, EVENTS_TABLE),
        on="t.event_id = s.event_id",
        update_when=better_copy(),
    )


def run(
    spark: SparkSession,
    bronze: str | Path,
    silver: str | Path,
    start: date,
    end: date,
    rebuild_snapshots: bool = True,
) -> dict[str, int]:
    """Run the silver job for the bronze batches in ``[start, end]``.

    Returns the row count of each table written (read back from silver), plus the events MERGE's
    ``events_inserted`` and ``events_updated``.
    """
    if start > end:
        raise ValueError(f"start {start} is after end {end}")

    written = write_snapshot_tables(spark, bronze, silver) if rebuild_snapshots else []
    merged = write_traffic_events(spark, bronze, silver, start, end)

    rows = {
        name: io.read_delta(spark, io.table_target(silver, name)).count()
        for name in [*written, EVENTS_TABLE, QUARANTINE_TABLE]
    }
    return {
        **rows,
        "events_inserted": merged["num_inserted_rows"],
        "events_updated": merged["num_updated_rows"],
    }


def main(argv: list[str] | None = None) -> None:
    from netusage.session import local_spark

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, help="default: same as --start")
    parser.add_argument("--bronze", default=str(C.LOCAL_BRONZE_PATH))
    parser.add_argument("--silver", default=str(C.LOCAL_SILVER_PATH))
    parser.add_argument("--no-snapshots", action="store_true", help="traffic events only")
    args = parser.parse_args(argv)

    spark = local_spark("netusage-silver")
    result = run(
        spark,
        args.bronze,
        args.silver,
        args.start,
        args.end or args.start,
        rebuild_snapshots=not args.no_snapshots,
    )
    for name, value in result.items():
        print(f"{name:<26} {value:>10,}")


if __name__ == "__main__":
    main()
