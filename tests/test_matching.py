"""Unit tests for the matching transform, on tiny hand-built silver DataFrames.

The inputs are built directly in their silver shape (not from bronze rows), with only the
columns ``match_rules`` reads. The defaults form ONE event that matches ONE rule; each test
changes one thing and checks whether the match survives.
"""

import re
from datetime import UTC, date, datetime, timedelta

import pytest

from netusage.transforms.matching import (
    MATCH_COLUMNS,
    STRATEGIES,
    ip_bucket,
    ip_range_buckets,
    match_rules,
)

# Timezone-aware datetimes: createDataFrame would read naive ones in the machine's local zone.
JAN_1 = datetime(2025, 1, 1, tzinfo=UTC)
JAN_2 = datetime(2025, 1, 2, tzinfo=UTC)
NOON = datetime(2025, 1, 1, 12, tzinfo=UTC)
ONE_MICROSECOND = timedelta(microseconds=1)  # TimestampType's precision


def _ip(a, b, c, d):
    """Dotted IPv4 to the integer silver stores (same as ip_to_long)."""
    return ((a * 256 + b) * 256 + c) * 256 + d


# 10.0.0.0/24 as integers (ip_to_long), and 10.0.0.5 inside it.
RANGE_START = 167772160  # 10.0.0.0
RANGE_END = 167772415  # 10.0.0.255
IP = 167772165  # 10.0.0.5

ALICE = "alice@corp.example"
GROUP = "vpn-web"
DOMAIN = "corp.example"

EVENTS = (
    "event_id string, event_ts timestamp, event_date date, user_email string, "
    "destination_ip long, destination_port int, protocol string, "
    "is_corrupt boolean"
)
ACCESS = (
    "rule_sys_id string, app_sys_id string, ad_group_name string, ad_group_domain string, "
    "protocol string, port_start int, port_end int, state_id string, ip_start long, ip_end long, "
    "first_seen timestamp, last_seen timestamp, has_resolution boolean, port_spec_valid boolean, "
    "ip_range_valid boolean, period_valid boolean, is_corrupt boolean"
)
MEMBERS = "group_id string, member_id string, is_corrupt boolean, is_orphan boolean"
USERS = "sys_id string, email string, is_corrupt boolean"
GROUPS = "group_id string, name string, domain string, is_corrupt boolean"


def _event(
    event_id="e1",
    ts=NOON,
    email=ALICE,
    ip=IP,
    port=443,
    protocol="TCP",
    is_corrupt=False,
):
    """A silver traffic_events row; event_date follows ts (UTC)."""
    event_date = ts.date() if ts else None
    return (event_id, ts, event_date, email, ip, port, protocol, is_corrupt)


def _access(
    rule_sys_id="r1",
    app_sys_id="a1",
    group=GROUP,
    domain=DOMAIN,
    protocol="TCP",
    port_start=440,
    port_end=450,
    state_id="s1",
    ip_start=RANGE_START,
    ip_end=RANGE_END,
    first_seen=JAN_1,
    last_seen=JAN_2,
    has_resolution=True,
    port_spec_valid=True,
    ip_range_valid=True,
    period_valid=True,
    is_corrupt=False,
):
    """A silver rule_access row: rule r1 grants TCP 440-450 on 10.0.0.0/24 during [JAN_1, JAN_2)."""
    return (
        rule_sys_id,
        app_sys_id,
        group,
        domain,
        protocol,
        port_start,
        port_end,
        state_id,
        ip_start,
        ip_end,
        first_seen,
        last_seen,
        has_resolution,
        port_spec_valid,
        ip_range_valid,
        period_valid,
        is_corrupt,
    )


def _match(
    spark, strategy, events=None, access=None, members=None, users=None, groups=None, **options
):
    """Run match_rules; any input left as None gets its default one-row table."""
    return match_rules(
        spark.createDataFrame(events or [_event()], EVENTS),
        spark.createDataFrame(access or [_access()], ACCESS),
        spark.createDataFrame(members or [("g1", "u1", False, False)], MEMBERS),
        spark.createDataFrame(users or [("u1", ALICE, False)], USERS),
        spark.createDataFrame(groups or [("g1", GROUP, DOMAIN, False)], GROUPS),
        strategy=strategy,
        **options,
    )


@pytest.fixture(params=STRATEGIES)
def match(spark, request):
    """``_match`` bound to one strategy. Every test that uses it runs once per strategy
    (``[naive]`` and ``[binned]`` in the test id): both must give the same rows."""
    return lambda **inputs: _match(spark, request.param, **inputs)


def _pairs(df):
    """Collect as a set of (event_id, rule_sys_id) so row order never matters."""
    return {(r.event_id, r.rule_sys_id) for r in df.collect()}


# --- The default case ------------------------------------------------------------------------


def test_match_default_event_matches_default_rule(match):
    rows = match().collect()

    assert len(rows) == 1
    row = rows[0]
    assert (row.event_id, row.rule_sys_id, row.app_sys_id, row.user_sys_id) == (
        "e1",
        "r1",
        "a1",
        "u1",
    )
    assert (row.protocol, row.destination_ip, row.destination_port) == ("TCP", IP, 443)
    assert row.event_date == date(2025, 1, 1)


def test_match_output_schema(match):
    result = match()

    assert result.columns == MATCH_COLUMNS
    types = dict(result.dtypes)
    assert types["destination_ip"] == "bigint"
    assert types["destination_port"] == "int"
    assert types["event_ts"] == "timestamp"


# --- Range edges: ports and IPs are inclusive at both ends -----------------------------------


@pytest.mark.parametrize(
    ("port", "matches"),
    [(440, True), (450, True), (439, False), (451, False)],
)
def test_match_port_range_is_inclusive(match, port, matches):
    assert bool(_pairs(match(events=[_event(port=port)]))) is matches


@pytest.mark.parametrize(
    ("ip", "matches"),
    [(RANGE_START, True), (RANGE_END, True), (RANGE_START - 1, False), (RANGE_END + 1, False)],
)
def test_match_ip_range_is_inclusive(match, ip, matches):
    assert bool(_pairs(match(events=[_event(ip=ip)]))) is matches


def test_match_single_ip_range(match):
    """A single-IP resource has ip_start = ip_end; only that exact address matches."""
    access = [_access(ip_start=IP, ip_end=IP)]

    assert _pairs(match(events=[_event(ip=IP)], access=access)) == {("e1", "r1")}
    assert _pairs(match(events=[_event(ip=IP + 1)], access=access)) == set()


def test_match_protocol_must_be_equal(match):
    assert _pairs(match(events=[_event(protocol="UDP")])) == set()


# --- Resolution period: half-open [first_seen, last_seen) ------------------------------------


@pytest.mark.parametrize(
    ("ts", "matches"),
    [
        (JAN_1, True),  # exactly first_seen: included
        (JAN_1 - ONE_MICROSECOND, False),  # just before the state starts
        (JAN_2 - ONE_MICROSECOND, True),  # last instant of the state
        (JAN_2, False),  # exactly last_seen: excluded (it belongs to the next state)
    ],
)
def test_match_period_is_half_open(match, ts, matches):
    assert bool(_pairs(match(events=[_event(ts=ts)]))) is matches


def test_match_null_last_seen_means_current(match):
    later = datetime(2025, 6, 1, tzinfo=UTC)
    access = [_access(last_seen=None)]

    assert _pairs(match(events=[_event(ts=later)], access=access)) == {("e1", "r1")}


def test_match_uses_the_state_valid_at_the_event_instant(match):
    """The resource moved IPs at JAN_2: s1 had IP, s2 has another address.

    An event to IP before the change matches (through s1); at the change and after, it does
    not, because s2 does not contain IP. Point-in-time matching, not "any state ever".
    """
    other_ip = RANGE_END + 100
    access = [
        _access(state_id="s1", ip_start=IP, ip_end=IP, first_seen=JAN_1, last_seen=JAN_2),
        _access(
            state_id="s2", ip_start=other_ip, ip_end=other_ip, first_seen=JAN_2, last_seen=None
        ),
    ]
    events = [
        _event("before", ts=JAN_2 - ONE_MICROSECOND),
        _event("at_change", ts=JAN_2),
        _event("new_ip", ts=JAN_2, ip=other_ip),
    ]

    assert _pairs(match(events=events, access=access)) == {
        ("before", "r1"),
        ("new_ip", "r1"),
    }


# --- One row per (event, rule) ----------------------------------------------------------------


def test_match_every_rule_that_could_allow_the_event_counts(match):
    """Logs don't say which rule allowed them: two rules covering the event both match."""
    access = [_access("r1", app_sys_id="a1"), _access("r2", app_sys_id="a2", port_start=1)]

    assert _pairs(match(access=access)) == {("e1", "r1"), ("e1", "r2")}


def test_match_two_ranges_of_one_state_give_one_row(match):
    """Overlapping ranges in the same state both contain the IP: deduped to one (event, rule)."""
    access = [
        _access(state_id="s1", ip_start=RANGE_START, ip_end=RANGE_END),
        _access(state_id="s1", ip_start=IP, ip_end=IP),
    ]

    assert match(access=access).count() == 1


def test_match_duplicate_membership_does_not_multiply_rows(match):
    members = [("g1", "u1", False, False), ("g1", "u1", False, False)]

    assert match(members=members).count() == 1


def test_match_several_events_keep_their_own_rows(match):
    events = [_event("e1"), _event("e2", port=445), _event("e3", port=9999)]

    assert _pairs(match(events=events)) == {("e1", "r1"), ("e2", "r1")}


# --- Who: the user must be an active member of the rule's group ------------------------------


def test_match_user_not_in_the_rules_group(match):
    members = [("g_other", "u1", False, False)]
    groups = [("g1", GROUP, DOMAIN, False), ("g_other", "other-group", DOMAIN, False)]

    assert _pairs(match(members=members, groups=groups)) == set()


def test_match_same_group_name_in_another_domain_does_not_count(match):
    """The rule names (vpn-web, corp.example); the user is only in vpn-web of lab.example."""
    members = [("g_lab", "u1", False, False)]
    groups = [("g1", GROUP, DOMAIN, False), ("g_lab", GROUP, "lab.example", False)]

    assert _pairs(match(members=members, groups=groups)) == set()


def test_match_inactive_user_is_not_in_silver_users(match):
    """Silver users holds active users only, so a disabled user is simply absent: no match."""
    users = [("u_other", "bob@corp.example", False)]

    assert _pairs(match(users=users)) == set()


def test_match_unknown_user_matches_nothing(match):
    """An email no user has: silver keeps the event (no flag), the users join drops it."""
    assert _pairs(match(events=[_event(email="ghost00000001@corp.example")])) == set()


def test_match_other_member_of_the_group_does_not_grant_alice(match):
    users = [("u1", ALICE, False), ("u2", "bob@corp.example", False)]
    members = [("g1", "u2", False, False)]  # bob is in the group, alice is not

    assert _pairs(match(users=users, members=members)) == set()


# --- Flagged rows are excluded -----------------------------------------------------------------


@pytest.mark.parametrize(
    "flag",
    [
        {"has_resolution": False},
        {"port_spec_valid": False},
        {"ip_range_valid": False},
        {"period_valid": False},
        {"is_corrupt": True},
    ],
)
def test_match_unusable_rule_access_rows_are_excluded(match, flag):
    """Each flag alone excludes the row, even though its values would otherwise match."""
    assert _pairs(match(access=[_access(**flag)])) == set()


@pytest.mark.parametrize(
    "event",
    [
        _event(is_corrupt=True),
        _event(event_id=None),
    ],
)
def test_match_unusable_events_are_excluded(match, event):
    assert match(events=[event]).count() == 0


@pytest.mark.parametrize(
    "inputs",
    [
        {"members": [("g1", "u1", False, True)]},  # orphan membership
        {"members": [("g1", "u1", True, False)]},  # corrupt membership
        {"users": [("u1", ALICE, True)]},  # corrupt user
        {"groups": [("g1", GROUP, DOMAIN, True)]},  # corrupt group
    ],
)
def test_match_flagged_lookup_rows_are_excluded(match, inputs):
    assert _pairs(match(**inputs)) == set()


@pytest.mark.parametrize(
    "event",
    [
        _event(ts=None),
        _event(ip=None),
        _event(port=None),
        _event(protocol=None),
        _event(email=None),
    ],
)
def test_match_null_event_values_match_nothing_and_do_not_throw(match, event):
    """Silver turns unparseable values into null; a comparison with null is never true."""
    assert match(events=[event]).count() == 0


# --- Ranges crossing bucket boundaries (what binning must get right) -------------------------

# A range crossing a /24 boundary: 10.0.3.128 to 10.0.4.10 touches 2 buckets. The generator never
# makes one (its subnets are aligned /24 or smaller), so only these tests cover the explode.
CROSSING = _access(ip_start=_ip(10, 0, 3, 128), ip_end=_ip(10, 0, 4, 10))
CROSSING_EVENTS = [
    _event("before_start", ip=_ip(10, 0, 3, 127)),  # same bucket as the start, outside the range
    _event("first_block", ip=_ip(10, 0, 3, 200)),
    _event("second_block", ip=_ip(10, 0, 4, 5)),  # only meets the rule's SECOND exploded row
    _event("range_end", ip=_ip(10, 0, 4, 10)),
    _event("past_end", ip=_ip(10, 0, 4, 11)),  # same bucket as the end, outside the range
]
CROSSING_MATCHES = {("first_block", "r1"), ("second_block", "r1"), ("range_end", "r1")}


def test_match_range_crossing_a_bucket_boundary(match):
    """Events in both blocks of the range match; same-bucket IPs outside it do not."""
    assert _pairs(match(events=CROSSING_EVENTS, access=[CROSSING])) == CROSSING_MATCHES


@pytest.mark.parametrize("bits", [0, 4, 8, 16])
def test_match_binned_result_does_not_depend_on_the_bucket_size(spark, bits):
    """Bucket size changes the work, never the rows. bits=0 is one bucket per address (the
    crossing range explodes into 139 rows); bits=16 puts everything in one bucket."""
    result = _match(spark, "binned", events=CROSSING_EVENTS, access=[CROSSING], bits=bits)

    assert _pairs(result) == CROSSING_MATCHES


def test_match_membership_join_is_never_broadcast(match):
    """2M+ memberships must go through a shuffle join, not a broadcast (memory, see match_rules
    step 4). Tiny inputs would normally be broadcast, so this checks the hint is honored, also in
    the plan AQE settles on at run time."""
    result = match()
    result.collect()  # run it: the executed plan is AQE's final plan
    plan = result._jdf.queryExecution().executedPlan().toString()

    # AQE's plan text holds the final AND the initial plan: the join appears in both.
    membership_joins = re.findall(r"(\w+Join) \[user_sys_id#\d+, group_id#\d+\]", plan)
    assert membership_joins
    assert set(membership_joins) == {"SortMergeJoin"}


def test_match_rejects_an_unknown_strategy(spark):
    with pytest.raises(ValueError, match="strategy"):
        _match(spark, "fast")


# --- Bucket expressions for the binned join --------------------------------------------------


def _bucket_of(spark, ip, bits=8):
    df = spark.createDataFrame([(ip,)], "ip long")
    return df.select(ip_bucket("ip", bits).alias("b")).first().b


def _buckets_of(spark, start, end, bits=8):
    df = spark.createDataFrame([(start, end)], "ip_start long, ip_end long")
    return df.select(ip_range_buckets("ip_start", "ip_end", bits).alias("b")).first().b


def test_ip_bucket_groups_a_24_block(spark):
    """10.0.3.0 to 10.0.3.255 share one bucket; 10.0.4.0 starts the next one."""
    first, last, next_block = _ip(10, 0, 3, 0), _ip(10, 0, 3, 255), _ip(10, 0, 4, 0)

    assert _bucket_of(spark, first) == _bucket_of(spark, last) == first // 256
    assert _bucket_of(spark, next_block) == first // 256 + 1


def test_ip_bucket_bits_set_the_block_size(spark):
    """bits=4: blocks of 16 addresses, so .15 and .16 fall in different buckets."""
    assert _bucket_of(spark, _ip(10, 0, 3, 15), bits=4) == _ip(10, 0, 3, 0) // 16
    assert _bucket_of(spark, _ip(10, 0, 3, 16), bits=4) == _ip(10, 0, 3, 0) // 16 + 1


def test_ip_bucket_of_null_is_null(spark):
    assert _bucket_of(spark, None) is None


@pytest.mark.parametrize(
    ("start", "end", "buckets"),
    [
        # One address, and a whole /24: one bucket.
        (_ip(10, 0, 3, 7), _ip(10, 0, 3, 7), 1),
        (_ip(10, 0, 3, 0), _ip(10, 0, 3, 255), 1),
        # Crossing one block boundary by a few addresses: two buckets.
        (_ip(10, 0, 3, 128), _ip(10, 0, 4, 10), 2),
        # A /16: 256 blocks of /24.
        (_ip(10, 0, 0, 0), _ip(10, 0, 255, 255), 256),
    ],
)
def test_ip_range_buckets_lists_every_block_touched(spark, start, end, buckets):
    result = _buckets_of(spark, start, end)

    assert result == list(range(start // 256, start // 256 + buckets))


def test_ip_range_buckets_contains_the_bucket_of_every_ip_in_range(spark):
    """The property that makes binning lose no match, checked at the edges of a 2-block range."""
    start, end = _ip(10, 0, 3, 128), _ip(10, 0, 4, 10)
    buckets = _buckets_of(spark, start, end)

    for ip in (start, _ip(10, 0, 3, 255), _ip(10, 0, 4, 0), end):
        assert _bucket_of(spark, ip) in buckets


def test_ip_range_buckets_with_a_null_bound_is_null(spark):
    assert _buckets_of(spark, None, _ip(10, 0, 3, 7)) is None
