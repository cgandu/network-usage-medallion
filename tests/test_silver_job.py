"""Silver job: what it writes to Delta, and that re-running it changes nothing.

What the silver tables *contain* is tested per transform (test_silver.py) and end to end
(test_silver_integration.py). These tests are about the writing:
- snapshot tables: every table lands in silver, holds exactly what its transform produces, and a
  re-run writes the same rows;
- traffic events: the MERGE across batches. Daily runs, a backfill and daily runs in reverse
  order all give the same table; re-running a batch inserts and updates nothing; the better copy
  of a duplicated event wins whatever the order; id-less events go to quarantine.
"""

from datetime import UTC, date, datetime, timedelta

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F

from netusage import io
from netusage.jobs import bronze as bronze_job
from netusage.jobs import silver as job
from netusage.transforms.silver import traffic_events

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


def _read(spark, base, name):
    return io.read_delta(spark, io.table_target(base, name))


def _history(spark, base, name):
    """Delta's commit log of one table, newest first (local tables are paths, not catalog names)."""
    return spark.sql(f"DESCRIBE HISTORY delta.`{io.table_target(base, name)}`")


def _same_rows(a, b):
    """Equal as multisets: exceptAll keeps duplicates, so a doubled row is a difference."""
    return a.exceptAll(b).count() == 0 and b.exceptAll(a).count() == 0


def _days(start, end):
    return [start + timedelta(days=d) for d in range((end - start).days + 1)]


# --- On generated TINY data ----------------------------------------------------------------------


@pytest.fixture(scope="module")
def bronze(spark, tiny_landing, tmp_path_factory):
    root, start, end = tiny_landing
    path = str(tmp_path_factory.mktemp("silver_job") / "bronze")
    bronze_job.run(spark, root, path, start, end, ingest_ts=TS)
    return path


@pytest.fixture(scope="module")
def silver(spark, bronze, tiny_landing, tmp_path_factory):
    """Silver from one backfill run over every TINY day."""
    path = str(tmp_path_factory.mktemp("silver_job") / "silver")
    result = job.run(spark, bronze, path, tiny_landing.start, tiny_landing.end)
    return path, result


def test_run_writes_every_table_and_reports_its_rows(spark, silver):
    path, result = silver
    tables = [*SNAPSHOT_TABLES, job.EVENTS_TABLE, job.QUARANTINE_TABLE]

    assert list(result) == [*tables, "events_inserted", "events_updated"]
    for name in tables:
        assert _read(spark, path, name).count() == result[name], name
    assert result[job.EVENTS_TABLE] > 0
    # First run into an empty table: every event is new.
    assert result["events_inserted"] == result[job.EVENTS_TABLE]
    assert result["events_updated"] == 0


def test_snapshot_tables_hold_exactly_what_the_transforms_produce(spark, bronze, silver):
    path, _ = silver

    for name, df in job.build_snapshot_tables(spark, bronze).items():
        written = _read(spark, path, name)
        assert written.columns == df.columns, name
        assert _same_rows(written, df), name


def test_backfill_events_equal_the_transform_on_all_of_bronze(spark, bronze, silver):
    path, _ = silver
    events = traffic_events(_read(spark, bronze, io.EVENT_ENTITY))
    has_id = F.col("event_id").isNotNull()

    assert _same_rows(_read(spark, path, job.EVENTS_TABLE), events.where(has_id))
    assert _same_rows(_read(spark, path, job.QUARANTINE_TABLE), events.where(~has_id))


def test_tiny_data_has_duplicates_across_batches(spark, bronze):
    """Guard for the comparisons below: without cross-batch duplicates they would prove little."""
    batches_per_event = (
        _read(spark, bronze, io.EVENT_ENTITY)
        .groupBy("event_id")
        .agg(F.countDistinct(io.BATCH_COLUMN).alias("batches"))
    )
    assert batches_per_event.where("batches > 1").count() > 0


@pytest.mark.parametrize("order", ["forward", "reverse"])
def test_daily_runs_in_any_order_equal_one_backfill(
    spark, bronze, silver, tiny_landing, tmp_path, order
):
    """Daily MERGEs, even run newest first, end with exactly the backfill's table."""
    days = _days(tiny_landing.start, tiny_landing.end)
    daily = str(tmp_path / "silver")
    for day in days if order == "forward" else reversed(days):
        job.write_traffic_events(spark, bronze, daily, day, day)

    backfill, _ = silver
    for name in (job.EVENTS_TABLE, job.QUARANTINE_TABLE):
        assert _same_rows(_read(spark, daily, name), _read(spark, backfill, name)), name


def test_rerun_inserts_and_updates_nothing(spark, bronze, silver, tiny_landing):
    """Idempotent means same content, not "no commit".

    Overwrites and the MERGE commit a new version even when nothing changed; a replaceWhere that
    removes and adds nothing (the quarantine, empty on TINY) commits nothing. So: at most one new
    version per table, and the same rows.
    """
    path, first = silver
    tables = [*SNAPSHOT_TABLES, job.EVENTS_TABLE, job.QUARANTINE_TABLE]
    before = {name: _read(spark, path, name).collect() for name in tables}
    versions = {name: _history(spark, path, name).count() for name in tables}

    again = job.run(spark, bronze, path, tiny_landing.start, tiny_landing.end)

    assert (again["events_inserted"], again["events_updated"]) == (0, 0)
    assert {t: again[t] for t in tables} == {t: first[t] for t in tables}
    for name in tables:
        after = _read(spark, path, name)
        assert _same_rows(after, spark.createDataFrame(before[name], after.schema)), name
        assert _history(spark, path, name).first()["version"] <= versions[name], name
    assert _history(spark, path, job.EVENTS_TABLE).first()["operation"] == "MERGE"


def test_overwrite_refuses_a_different_schema(spark, tmp_path):
    """No overwriteSchema: a transform that changes its columns fails loudly, not silently."""
    target = str(tmp_path / "table")
    io.overwrite_delta(spark.createDataFrame([(1,)], "a INT"), target)

    with pytest.raises(AnalysisException):
        io.overwrite_delta(spark.createDataFrame([(1, "x")], "a INT, b STRING"), target)
    with pytest.raises(AnalysisException):
        io.overwrite_delta(spark.createDataFrame([("1",)], "a STRING"), target)

    assert io.read_delta(spark, target).columns == ["a"]


# --- Hand-built cases: one event, delivered in several batches ----------------------------------

BRONZE_TRAFFIC = (
    "event_id string, event_time string, user_email string, destination_ip string, "
    "destination_port string, protocol string, action string, _corrupt_record string, "
    "source_file string, batch_date date, ingest_ts timestamp"
)
DAY1 = date(2025, 1, 1)
DAY2 = DAY1 + timedelta(days=1)


def _bronze_row(event_id="e1", batch_date=DAY1, corrupt=None):
    """One valid bronze traffic row; ``corrupt`` sets ``_corrupt_record`` (flags it corrupt)."""
    source = f"traffic_logs/batch_date={batch_date}/part-0.csv"
    row = (event_id, "2025-01-01T03:00:00Z", "alice@corp.example", "10.0.0.1", "443", "tcp")
    return (*row, "ALLOW", corrupt, source, batch_date, TS)


def _ingest(spark, bronze, day, *rows):
    """Replace one day of bronze traffic_logs, as the bronze job does."""
    df = spark.createDataFrame(list(rows), BRONZE_TRAFFIC)
    io.replace_delta(df, io.table_target(bronze, io.EVENT_ENTITY), io.batch_range(day, day))


def _silver_events(spark, silver):
    rows = _read(spark, silver, job.EVENTS_TABLE).collect()
    return {(r.event_id, r.batch_date, r.is_corrupt) for r in rows}


@pytest.fixture
def paths(tmp_path):
    return str(tmp_path / "bronze"), str(tmp_path / "silver")


def test_duplicate_in_a_later_batch_is_stored_once(spark, paths):
    bronze, silver = paths
    _ingest(spark, bronze, DAY1, _bronze_row(batch_date=DAY1))
    _ingest(spark, bronze, DAY2, _bronze_row(batch_date=DAY2))

    assert job.write_traffic_events(spark, bronze, silver, DAY1, DAY1)["num_inserted_rows"] == 1
    merged = job.write_traffic_events(spark, bronze, silver, DAY2, DAY2)

    assert merged == {"num_inserted_rows": 0, "num_updated_rows": 0}
    assert _silver_events(spark, silver) == {("e1", DAY1, False)}


def test_clean_copy_in_a_later_batch_replaces_a_corrupt_one(spark, paths):
    bronze, silver = paths
    _ingest(spark, bronze, DAY1, _bronze_row(batch_date=DAY1, corrupt="e1,...,EXTRA"))
    _ingest(spark, bronze, DAY2, _bronze_row(batch_date=DAY2))

    job.write_traffic_events(spark, bronze, silver, DAY1, DAY1)
    merged = job.write_traffic_events(spark, bronze, silver, DAY2, DAY2)

    assert merged == {"num_inserted_rows": 0, "num_updated_rows": 1}
    assert _silver_events(spark, silver) == {("e1", DAY2, False)}


def test_earlier_batch_run_late_still_wins(spark, paths):
    """Out of order (day 2 first, then a backfill of day 1): the same result as in order."""
    bronze, silver = paths
    _ingest(spark, bronze, DAY1, _bronze_row(batch_date=DAY1))
    _ingest(spark, bronze, DAY2, _bronze_row(batch_date=DAY2))

    job.write_traffic_events(spark, bronze, silver, DAY2, DAY2)
    merged = job.write_traffic_events(spark, bronze, silver, DAY1, DAY1)

    assert merged == {"num_inserted_rows": 0, "num_updated_rows": 1}
    assert _silver_events(spark, silver) == {("e1", DAY1, False)}


def test_events_without_id_go_to_quarantine_once(spark, paths):
    bronze, silver = paths
    _ingest(spark, bronze, DAY1, _bronze_row(), _bronze_row(None), _bronze_row(None))

    for _ in range(2):  # the re-run replaces the quarantined day, never appends to it
        job.write_traffic_events(spark, bronze, silver, DAY1, DAY1)

    assert _silver_events(spark, silver) == {("e1", DAY1, False)}
    quarantine = _read(spark, silver, job.QUARANTINE_TABLE)
    assert quarantine.count() == 2
    assert quarantine.where(F.col("event_id").isNotNull()).count() == 0
