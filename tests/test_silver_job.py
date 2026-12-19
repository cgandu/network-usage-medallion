"""Silver job on TINY data: what it writes to Delta, and that re-running it changes nothing.

What the silver tables *contain* is tested per transform (test_silver.py) and end to end
(test_silver_integration.py). These tests are about the writing: the right tables land in silver,
they hold exactly what the transforms produce, and a re-run is idempotent.
"""

from datetime import UTC, datetime

import pytest
from pyspark.errors import AnalysisException

from netusage import io
from netusage.jobs import bronze as bronze_job
from netusage.jobs import silver as job

TS = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
SNAPSHOT_TABLES = [
    "users",
    "apps",
    "ad_groups",
    "vpn_rules",
    "group_members",
    "resolution_states",
    "rule_access",
]


@pytest.fixture(scope="module")
def bronze(spark, tiny_landing, tmp_path_factory):
    root, start, end = tiny_landing
    path = str(tmp_path_factory.mktemp("silver_job") / "bronze")
    bronze_job.run(spark, root, path, start, end, ingest_ts=TS)
    return path


@pytest.fixture(scope="module")
def silver(spark, bronze, tmp_path_factory):
    path = str(tmp_path_factory.mktemp("silver_job") / "silver")
    counts = job.run(spark, bronze, path)
    return path, counts


def _read(spark, silver_path, name):
    return io.read_delta(spark, io.table_target(silver_path, name))


def _history(spark, silver_path, name):
    """Delta's commit log of one table, newest first (local tables are paths, not catalog names)."""
    return spark.sql(f"DESCRIBE HISTORY delta.`{io.table_target(silver_path, name)}`")


def _same_rows(a, b):
    """Equal as multisets: exceptAll keeps duplicates, so a doubled row is a difference."""
    return a.exceptAll(b).count() == 0 and b.exceptAll(a).count() == 0


def test_run_writes_every_snapshot_table_and_reports_its_rows(spark, silver):
    path, counts = silver

    assert list(counts) == SNAPSHOT_TABLES
    for name, rows in counts.items():
        assert rows > 0, name
        assert _read(spark, path, name).count() == rows, name


def test_written_tables_hold_exactly_what_the_transforms_produce(spark, bronze, silver):
    path, _ = silver
    expected = job.build_snapshot_tables(spark, bronze)

    for name, df in expected.items():
        written = _read(spark, path, name)
        assert written.columns == df.columns, name
        assert _same_rows(written, df), name


def test_rerun_writes_a_new_version_with_the_same_rows(spark, bronze, silver):
    """Idempotent means same content, not "no commit": an overwrite always adds a version."""
    path, counts = silver
    before = {name: _read(spark, path, name).collect() for name in SNAPSHOT_TABLES}
    versions = {name: _history(spark, path, name).count() for name in SNAPSHOT_TABLES}

    assert job.run(spark, bronze, path) == counts

    for name in SNAPSHOT_TABLES:
        after = _read(spark, path, name)
        assert _same_rows(after, spark.createDataFrame(before[name], after.schema)), name
        last = _history(spark, path, name).first()
        assert last["version"] == versions[name], name  # exactly one new commit
        assert last["operation"] == "WRITE", name
        assert last["operationParameters"]["mode"] == "Overwrite", name


def test_overwrite_refuses_a_different_schema(spark, tmp_path):
    """No overwriteSchema: a transform that changes its columns fails loudly, not silently."""
    target = str(tmp_path / "table")
    io.overwrite_delta(spark.createDataFrame([(1,)], "a INT"), target)

    with pytest.raises(AnalysisException):
        io.overwrite_delta(spark.createDataFrame([(1, "x")], "a INT, b STRING"), target)
    with pytest.raises(AnalysisException):
        io.overwrite_delta(spark.createDataFrame([("1",)], "a STRING"), target)

    assert io.read_delta(spark, target).columns == ["a"]
