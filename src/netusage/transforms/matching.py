"""Matching: which rules could have allowed each traffic event.

Logs do not say which rule allowed a connection, so an event counts for EVERY rule that could
have allowed it. A rule could have allowed an event when (architecture.md §3, "Matching join
path", steps 1-5):

- the event's user is an active user (step 1) who is a member of the rule's AD group (steps 2-4),
- the protocols are equal,
- the destination IP is inside the rule's IP range and the destination port inside its port range,
- the event's instant is inside the resolution state's period ``[first_seen, last_seen)`` (step 5).

The range join (step 3 of ``match_rules``) has two strategies that return the same rows:

- ``naive``: one join whose only equality key is the protocol; everything else is a range
  condition checked pair by pair. The correct reference, and slow at scale.
- ``binned`` (default): the IP's bucket (``ip_bucket``) becomes a second equality key, so an
  event is only compared with the rule rows whose range touches its block of addresses.
  Design and measurements: docs/exercises/matching-step3-binning.md.

Read either plan with ``.explain("formatted")``.
"""

from typing import Literal

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from netusage import config as C

# Output columns of rule_matches, in order: one row per (event, rule).
MATCH_COLUMNS = [
    "event_id",
    "event_ts",
    "event_date",
    "user_sys_id",
    "rule_sys_id",
    "app_sys_id",
    "protocol",
    "destination_ip",
    "destination_port",
]


def _usable_events(events: DataFrame) -> DataFrame:
    """Silver ``traffic_events`` rows that can match a rule, narrowed to the columns used.

    Silver flags bad rows instead of dropping them; matching is where they are excluded.
    Rows with a null IP, port, protocol or timestamp need no filter of their own: a comparison
    with null is never true, so they cannot satisfy the join condition. A null ``event_id``
    is excluded explicitly because the output is deduplicated on it.

    Events of unknown users (an email no user has) need no filter either: step 1 of
    ``match_rules`` is an inner join on users, which drops them, together with the events of
    disabled users. Silver stores no "unknown user" flag, so the decision uses the users of
    this run, the same for a daily run and a rebuild.
    """
    usable = ~F.col("is_corrupt") & F.col("event_id").isNotNull()
    return events.where(usable).select(
        "event_id",
        "event_ts",
        "event_date",
        "user_email",
        "destination_ip",
        "destination_port",
        "protocol",
    )


def _usable_rule_access(access: DataFrame) -> DataFrame:
    """Silver ``rule_access`` rows that can grant access, narrowed to the columns used.

    ``rule_access`` carries its validity flags uncombined; this is the one place that decides
    which rows are usable. ``protocol`` is renamed to ``rule_protocol`` so both sides of the
    range join have distinct column names and the condition reads without aliases.
    """
    usable = (
        F.col("has_resolution")
        & F.col("port_spec_valid")
        & F.col("ip_range_valid")
        & F.col("period_valid")
        & ~F.col("is_corrupt")
    )
    return access.where(usable).select(
        "rule_sys_id",
        "app_sys_id",
        "ad_group_name",
        "ad_group_domain",
        F.col("protocol").alias("rule_protocol"),
        "ip_start",
        "ip_end",
        "port_start",
        "port_end",
        "first_seen",
        "last_seen",
    )


def ip_bucket(ip: Column | str, bits: int = C.MATCH_IP_BUCKET_BITS) -> Column:
    """The bucket (block of ``2**bits`` addresses) an IP belongs to: ``ip >> bits``.

    With ``bits = 8``, a bucket is a /24 block: 10.0.3.0 to 10.0.3.255 all give the same
    bucket, and 10.0.4.0 starts the next one. Shifting right is integer division by ``2**bits``,
    so it keeps the order of IPs (a <= b implies bucket(a) <= bucket(b)): the reason the binned
    join loses no match. Null in, null out (cannot throw under ANSI mode).
    """
    ip = F.col(ip) if isinstance(ip, str) else ip
    return F.shiftright(ip, bits)


def ip_range_buckets(
    ip_start: Column | str, ip_end: Column | str, bits: int = C.MATCH_IP_BUCKET_BITS
) -> Column:
    """Every bucket an IP range touches, as an array: ``[bucket(ip_start), ..., bucket(ip_end)]``.

    A range inside one /24 gives one bucket; a range crossing a block boundary gives one bucket
    per block it touches (10.0.3.128 to 10.0.4.10 -> two buckets). The caller explodes the array
    into one row per bucket (``F.explode``), so the expression stays composable in a ``select``.

    Expects a valid range (``ip_start <= ip_end``, both non-null: ``ip_range_valid`` in silver).
    A null bound gives a null array, which ``explode`` turns into NO row. The array has one
    element per bucket, so a very wide range makes a very large array (a /8 is 65,536 buckets of
    /24); generated ranges are at most 256 addresses.
    """
    return F.sequence(ip_bucket(ip_start, bits), ip_bucket(ip_end, bits))


def grants_event() -> Column:
    """The range-join condition: this rule_access row covers this event.

    Ranges are inclusive at both ends (``between``): a rule ``"80-90"`` allows port 90, and an
    IP range's ``ip_end`` is its last address. The resolution period is half-open: the event
    must be at or after ``first_seen`` and strictly before ``last_seen`` (NULL = still current),
    so an event at the exact instant of a change matches exactly one state.

    Exposed (not private) so the binned version can reuse the exact same predicate.
    """
    return (
        (F.col("protocol") == F.col("rule_protocol"))
        & F.col("destination_ip").between(F.col("ip_start"), F.col("ip_end"))
        & F.col("destination_port").between(F.col("port_start"), F.col("port_end"))
        & (F.col("event_ts") >= F.col("first_seen"))
        & (F.col("last_seen").isNull() | (F.col("event_ts") < F.col("last_seen")))
    )


def _range_join_naive(event_users: DataFrame, rule_groups: DataFrame) -> DataFrame:
    """Every (event, rule_access row) pair that satisfies ``grants_event``: the naive join.

    Its only equality is the protocol (2 values: TCP, UDP), so Spark builds a hash join keyed on
    protocol, and the ranges are checked pair by pair after it:
    - SortMergeJoin (what runs on TINY and SMALL): both sides are shuffled by protocol, so every
      event of one protocol lands in the same task: 2 tasks do nearly all the work (skew).
    - BroadcastHashJoin (if the rule side is small enough): every task gets all the rules, so
      the work is spread evenly and the skew is gone, but each event is still compared with
      every rule of its protocol.
    (A BroadcastNestedLoopJoin only appears when there is NO equality at all.) Either way it
    compares close to events x rule_access rows / 2.
    """
    return event_users.join(rule_groups, grants_event())


def _range_join_binned(event_users: DataFrame, rule_groups: DataFrame, bits: int) -> DataFrame:
    """The same pairs as ``_range_join_naive``, with the IP bucket as a second equality key.

    - Event side: one IP, one bucket (``ip_bucket``).
    - Rule side: one row per bucket its range touches (``explode`` of ``ip_range_buckets``).
      With /24 buckets and generated ranges (at most a /24, aligned) that is one row per rule
      row; a range crossing block boundaries is copied once per block.

    The join keys become (protocol, bucket): Spark only pairs an event with the rule rows of its
    own block, then checks the full ``grants_event`` ranges, so the result is the naive one:
    - no match lost: an IP inside [ip_start, ip_end] has a bucket inside
      [bucket(ip_start), bucket(ip_end)], so it meets the rule row in one of its exploded copies;
    - no false match: the bucket only narrows the candidates, ``grants_event`` still decides;
    - no new duplicate: an event has one bucket and one rule row's buckets are distinct, so they
      meet at most once.
    """
    events_b = event_users.withColumn("ip_bucket", ip_bucket("destination_ip", bits))
    rules_b = rule_groups.withColumn(
        "rule_ip_bucket", F.explode(ip_range_buckets("ip_start", "ip_end", bits))
    )
    same_bucket = F.col("ip_bucket") == F.col("rule_ip_bucket")
    return events_b.join(rules_b, same_bucket & grants_event())


Strategy = Literal["naive", "binned"]
STRATEGIES: tuple[Strategy, ...] = ("naive", "binned")


def match_rules(
    events: DataFrame,
    access: DataFrame,
    members: DataFrame,
    users: DataFrame,
    groups: DataFrame,
    strategy: Strategy = "binned",
    bits: int = C.MATCH_IP_BUCKET_BITS,
) -> DataFrame:
    """Build ``rule_matches``: one row per (event, rule that could have allowed it).

    Inputs (all silver):
    - ``events``: ``traffic_events`` (ALLOW only, deduplicated, flagged).
    - ``access``: ``rule_access`` (one row per rule, resolution state and IP range).
    - ``members``: ``group_members`` (user memberships, flagged).
    - ``users``: ``users``, ACTIVE users only. Joining on it drops events from disabled users:
      gold counts active users on both sides of metric 3.

      Known limitation: silver ``users`` is the LATEST snapshot, so "active" means active at
      the time of the run, not at the time of the event. A user active in January and disabled
      in March loses their January matches when January is re-run after March (backfill, late
      events). So re-running a past date can change its result if users changed status in
      between. Accepted for now (the fix is user status over time, SCD2, parked in
      docs/later.md); Session 5's "re-runs change nothing" check holds only for unchanged inputs.
    - ``groups``: ``ad_groups``, used to turn a rule's group (name, domain) into a ``group_id``.

    Options:
    - ``strategy``: how step 3 is computed, ``"binned"`` (default) or ``"naive"`` (the
      reference). Both return the same rows; only the work differs.
    - ``bits``: bucket size for ``"binned"`` (``2**bits`` addresses per bucket).

    Steps, in order:
    1. Event email -> ``user_sys_id`` (inner join on active users).
    2. Rule group (name, domain) -> ``group_id`` (inner join on groups).
    3. The range join: every (event, rule_access row) pair that satisfies ``grants_event``,
       naive or binned.
    4. Keep pairs whose user is a member of the rule's group (left semi join, never broadcast).
    5. One row per (event, rule).
    """
    if strategy not in STRATEGIES:
        raise ValueError(f"strategy must be one of {STRATEGIES}, got {strategy!r}")

    # Step 1. Email is normalized on both sides by silver (normalize_email), so a plain equality
    # works. Emails are unique among users (checked by validation.py), so no fan-out.
    active_users = users.where(~F.col("is_corrupt")).select(
        F.col("email").alias("user_email"),
        F.col("sys_id").alias("user_sys_id"),
    )
    event_users = _usable_events(events).join(active_users, "user_email")

    # Step 2. Group names are only unique within a domain, so the key is the pair.
    group_ids = groups.where(~F.col("is_corrupt")).select(
        "group_id",
        F.col("name").alias("ad_group_name"),
        F.col("domain").alias("ad_group_domain"),
    )
    rule_groups = _usable_rule_access(access).join(group_ids, ["ad_group_name", "ad_group_domain"])

    # Step 3. The range join, the expensive step (see the two _range_join_* functions).
    if strategy == "naive":
        candidates = _range_join_naive(event_users, rule_groups)
    else:
        candidates = _range_join_binned(event_users, rule_groups, bits)

    # Step 4. Membership. left_semi keeps the candidate rows that have a match and adds no
    # columns, so a user listed twice in a group cannot multiply rows. Orphans are skipped.
    #
    # Never broadcast the memberships: Spark would pick a broadcast join here (the table looks
    # small after the filters), but it is every user membership: ~2M rows at SMALL (320 MiB as a
    # broadcast, with several copies in memory while it is built), ~20M at FULL. On the full year
    # at SMALL that broadcast ran a 2-core / 8 GB Codespace out of memory. The "shuffle_merge"
    # hint makes it a sort-merge join: both sides are shuffled by (user, group) and the work and
    # memory are spread over tasks, with spill to disk if needed. Small lookups keep broadcasting.
    user_groups = members.where(~F.col("is_corrupt") & ~F.col("is_orphan")).select(
        F.col("member_id").alias("user_sys_id"),
        "group_id",
    )
    matched = candidates.join(
        user_groups.hint("shuffle_merge"), ["user_sys_id", "group_id"], "left_semi"
    )

    # Step 5. A state may hold several IP ranges, and the event can fall in more than one of
    # them, giving the same (event, rule) twice. The copies differ only in the IP range columns,
    # which are not selected, so they are identical here and it does not matter which one stays.
    return matched.select(*MATCH_COLUMNS).dropDuplicates(["event_id", "rule_sys_id"])
