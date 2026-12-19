"""Silver job: bronze Delta tables -> silver Delta tables.

Two kinds of silver table, written two ways:
- **Snapshot tables** (users, apps, groups, rules, memberships, resolutions, rule_access): built
  from the newest bronze snapshot and small enough to rebuild on every run, so each one is
  overwritten in a single commit. Re-running gives the same rows (a new table version with the
  same content).
- **Traffic events**: one batch at a time, merged on ``event_id`` (next step, not built yet).

The tables are written one by one, so the set is not atomic: if a run fails halfway, some tables
are new and some old. Re-running the job fixes that, because every write is idempotent.

Locally: ``python -m netusage.jobs.silver``.
"""

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from netusage import config as C
from netusage import io
from netusage.transforms.silver import (
    ad_groups,
    apps,
    group_members,
    latest_snapshot,
    resolution_states,
    rule_access,
    users,
    vpn_rules,
)


def read_all_users(spark: SparkSession, bronze: str | Path) -> DataFrame:
    """Every user of the newest snapshot, ANY status (not silver ``users``, which is active only).

    Decides ``is_orphan`` (memberships) and ``is_unknown_user`` (events): a disabled user is still
    a real person, so their rows are not orphans or unknown users.
    """
    return latest_snapshot(io.read_delta(spark, io.table_target(bronze, "users")))


def build_snapshot_tables(spark: SparkSession, bronze: str | Path) -> dict[str, DataFrame]:
    """Every silver snapshot table, as lazy DataFrames read from bronze (nothing is written).

    This is the one place that decides which input goes to which transform; the job and the
    integration tests both use it. Tables that feed others (groups, rules, states) are reused as
    DataFrames, so Spark recomputes them inside each plan that needs them: cheap at this size,
    and every table comes from the same bronze snapshot.
    """

    def read(entity: str) -> DataFrame:
        return io.read_delta(spark, io.table_target(bronze, entity))

    all_users = read_all_users(spark, bronze)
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


def run(spark: SparkSession, bronze: str | Path, silver: str | Path) -> dict[str, int]:
    """Run the silver job. Returns the row count of each table written, read back from silver."""
    written = write_snapshot_tables(spark, bronze, silver)
    return {name: io.read_delta(spark, io.table_target(silver, name)).count() for name in written}


def main(argv: list[str] | None = None) -> None:
    from netusage.session import local_spark

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bronze", default=str(C.LOCAL_BRONZE_PATH))
    parser.add_argument("--silver", default=str(C.LOCAL_SILVER_PATH))
    args = parser.parse_args(argv)

    spark = local_spark("netusage-silver")
    for name, rows in run(spark, args.bronze, args.silver).items():
        print(f"{name:<20} {rows:>10,}")


if __name__ == "__main__":
    main()
