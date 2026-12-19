# Optimization notes

Measured performance work on the pipeline: what was slow, why (read from the query plan and the
Spark UI), what was changed, and the numbers before and after. Every entry states the data and
the machine it was measured on; numbers from different setups are not compared.

Two parts, because the two environments expose different things:
- **Local (Spark internals):** Spark UI, stage and task metrics, join strategies, AQE, skew.
  How to keep the UI open or replay a run: `docs/spark-ui.md`.
- **Databricks (platform):** serverless compute has no Spark UI; it is measured with the query
  profile, and tuned with join hints, partitioning and Delta file layout. Not started yet.

## Setup used for local measurements

| | |
|---|---|
| Machine | GitHub Codespaces, 2 cores, 8 GB RAM |
| Spark | PySpark 4.2, local mode (`local[*]`), driver memory 4 GB (`netusage.session.local_spark`) for the runs below, except the binned full year (2 GB); since then `C.LOCAL_DRIVER_MEMORY = "2g"` (see "Out of memory on the full year") |
| Shuffle partitions | 16 (`spark.sql.shuffle.partitions`; Spark's default of 200 is sized for clusters) |
| AQE | on (Spark default): coalesces small shuffle partitions, may change join strategies at run time |
| Data | SMALL profile: 1M traffic events over 2025, 12,000 rules, 50,000 AD groups (`config.py`) |

How the numbers are read: the Spark UI while the session is open (port 4040), or its REST API
(`/api/v1/applications/<app-id>/stages/<id>/0/taskList`, `/sql?details=true`) for exact task and
plan-node metrics.

---

## Local

### 1. Matching: the range join between events and rules

`match_rules` (`src/netusage/transforms/matching.py`) finds, for every traffic event, every rule
whose resolved IP range, port range and resolution period contain it, with the same protocol.
Only one of these conditions is an equality: the protocol. The rest are ranges (`between`, `>=`,
`<`).

#### Before: the naive join (equality on protocol only)

**Plan.** `SortMergeJoin [protocol], [rule_protocol]` with the IP, port and period conditions
as a post-join condition, checked pair by pair. Both sides are shuffled by protocol; AQE then
coalesces the 16 shuffle partitions to **2** (TCP and UDP). Every other join in the query is a
broadcast hash join against a small lookup table.

**Measured** (full details: `docs/exercises/matching-step2-naive.md`):

| | One month (Jan 2025) | Full year (2025) |
|---|---|---|
| Events entering the join (TCP / UDP) | 70,884 / 6,949 | ~863k / ~84k |
| `rule_access` rows entering the join (TCP / UDP) | 346,467 / 41,525 | 346,467 / 41,525 |
| Comparisons (events × rules, same protocol) | ~2.5 × 10¹⁰ | ~3.0 × 10¹¹ |
| Candidate pairs → matches | 88,374 → 79,486 | not reached |
| Query time | **585.6 s (9.8 min)** | **did not finish** (killed after ~60 min; ~1 h 45 min estimated) |
| Join stage: TCP task / UDP task | 551 s / 20.5 s | 55+ min (running) / finished |
| Cost per comparison | ~22 ns | |
| Spill, GC | none, 0.2 s | GC 2.4 s in an hour |

**Why it is slow.**
- **Comparisons, not data volume.** About 10 MB of shuffled input per month became 2.5 × 10¹⁰
  comparisons. Only one pair in ~280,000 produces a candidate: an event is compared with every
  rule of its protocol, although only rules whose range includes its IP can match.
- **Skew from a 2-value key.** A join keyed on protocol has at most 2 busy tasks, and the
  protocols are unequal (~90% TCP): the TCP task does ~99% of the work and the second core is
  idle for almost the whole join. On a cluster, all but one core would be.
- **Time is not used.** Every resolution state of the year is compared with every event, even
  states that cannot be valid at the event's time; the period condition only rejects them after
  the comparison.
- **Not the cause:** memory (no spill, little GC), the membership semi-join (removes only ~10%
  of the candidates), the rest of the query (~15 s of 585 s).

#### After: binned join

The IP's /24 block becomes a second join key: `ip >> 8` on the event side, each rule range
exploded into every block it touches (`explode(sequence(ip_start >> 8, ip_end >> 8))`), join on
`(protocol, block)`, then the same `grants_event()` range check. Design, proof of equal results
and the bucket-size trade-off: `docs/exercises/matching-step3-binning.md`.

**Comparisons** (one month, measured with SQL before building it): ~2.5 × 10¹⁰ → ~9.5 × 10⁷
(~260× fewer). With /24 blocks no rule range is exploded: every generated range fits in one
block.

**Measured** (default `local_spark` settings; details in the design note §8):

| | Naive | Binned, before the hint | Binned, with the hint |
|---|---|---|---|
| One month: query time | 585.6 s | **34.1 s** | **54.7 s** |
| One month: range-join stage | 571 s (TCP task 551 s, UDP 20.5 s) | 3.8 s | 2.9 s |
| One month: matches / candidates | 79,486 / 88,374 | same | same |
| Full year: query time | did not finish (~1 h 45 min est.) | JVM terminated (out of memory, see below) | **96.7 s** (2 GB heap) |
| Full year: range-join stage | | | 36.5 s, 3 tasks (1.9 / 15.3 / 19.3 s) |
| Full year: matches / candidates | | | 937,049 / 1,040,883 |

**What the plan showed.**
- The join keys became `[ip_bucket, protocol] = [rule_ip_bucket, rule_protocol]`: thousands of
  key values instead of 2, so the shuffle spreads over all 16 partitions.
- **AQE switched the range join to a broadcast at run time.** Once the events had been shuffled,
  AQE measured them at 7.7 MB, under the 10 MB broadcast threshold, and broadcast them; the rule
  side was read with a *local* shuffle reader (no network, since a broadcast join needs no
  co-partitioning). The naive run had an event side of the same size but kept its
  `SortMergeJoin`. Most likely reason: AQE does not switch to a broadcast when fewer than 20% of
  a side's shuffle partitions hold data (`spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin`),
  and partitioning by protocol filled only 2 of 16 (12.5%). Not verified further.
- **The bottleneck moved to silver.** With binning, most of the query is reading and
  deduplicating the inputs, above all the ~2M memberships.

- **Full year:** the event side (~920k rows) is too big for AQE to broadcast, so the range join
  stays a shuffle join. It is the largest stage again (36.5 s of task time for ~1.1 × 10⁹
  comparisons, ~22 ns each, as predicted), with mild skew between its 3 tasks.

**The membership hint.** See "Out of memory on the full year" below: the membership semi-join no
longer broadcasts (`shuffle_merge` hint). On one month it costs ~20 s of wall time (two shuffles
and a sort of 2M rows instead of a lookup in a broadcast table) for ~2 s of extra task time.

### 2. Out of memory on the full year

**Symptom.** The binned full-year run (SMALL, 4 GB driver heap) failed after about a minute
with `IllegalStateException: Cannot call methods on a stopped SparkContext ... stopped at
SparkShutdownHookManager`, followed by long stack traces from AQE failing to cancel query
stages. Those traces are a consequence: the JVM was shutting down under a running query. The
Spark UI disappeared with it, and the JVM was left as a zombie process (`[java] <defunct>`).

**Diagnosis** (each step rules something out):
- No `java.lang.OutOfMemoryError` in the log (also at `WARN` level): the heap was not full.
- No JVM crash file (`hs_err_pid*.log`): not a JVM crash.
- `/sys/fs/cgroup/memory.events` showed `oom_kill 0`: not the container's out-of-memory killer.
- No failed Spark task in the event log, and Spark logged an orderly `ApplicationEnd`: the
  shutdown came from outside Spark (a termination signal runs the JVM's shutdown hooks).
- `/tmp`, where Spark writes shuffle files, is on disk, not in RAM.
- **Memory sampled every 2 s:** the JVM grew from ~0.3 GB to ~2.6 GB while the machine's
  available memory fell from ~3.3 GB to ~0.7–0.9 GB, and the JVM was terminated right there,
  every time. The Codespace has 7.9 GB, but VS Code (Pylance ~1 GB, extension host ~0.6 GB) and
  the system leave only ~3.3–3.5 GB free, less than the 4 GB heap `local_spark` allows. Whatever
  terminates the largest process when memory runs low is outside the container (not visible
  from it).

**Cause.** The largest memory user was the broadcast of all 1,986,735 memberships for the
membership semi-join (320 MiB as a broadcast, with several copies in memory while it is built).
A run with broadcast joins disabled (and a 2.5 GB heap) completed in 93.5 s with available memory
never below 1.5 GB.

**Fix 1: never broadcast the memberships.** A `shuffle_merge` hint on that join
(`match_rules` step 4; a test checks AQE's final plan). Needed at FULL scale anyway: ~20M
memberships cannot be broadcast. Cost: ~20 s more on one month (two shuffles and a sort of 2M
rows instead of a lookup in a broadcast table), ~2 s more task time.

**Not enough on its own.** With the hint and the 4 GB heap, four full-year runs gave 92.5 s,
145.0 s (UI open; JVM terminated right after the count), and one termination mid-query (available
memory down to 748 MB). The heap can still grow past what the machine has free.

**Fix 2: a heap that fits the machine.** With `spark.driver.memory = 2g`, the full year completed
in 96.7 s: JVM at most 2.37 GB, available memory never below 1.16 GB, no spill, ~1.5 s of GC.
Spark works inside a smaller heap (it would spill to disk if needed) instead of the machine
running out. `local_spark` now uses `C.LOCAL_DRIVER_MEMORY = "2g"`. Checked with it on SMALL,
full year: generator 106 s (JVM peak 2.5 GB), validation 44/44, bronze 174 s (1.6 GB), binned
matching 91.7 s and 91.2 s (2.3 GB, at least 2.7 GB left free).

**Lessons.**
- "Stopped SparkContext" with no Spark error means the JVM was shut down from outside: look at
  the machine (available memory, other processes), not at Spark's log.
- A heap larger than the free memory is a time bomb: it works until the data grows.
- When the UI may die with the JVM, record the run: `spark.eventLog.enabled=true` (and
  `spark.eventLog.compress=false` to read it without a History Server); `docs/spark-ui.md`.
- Broadcast joins trade memory for speed; for big tables, a hint pins the decision in code.

### 3. Silver MERGE: rows rewritten to change nothing

`traffic_events` is merged on `event_id` (`jobs.silver`, architecture.md §4): a new event is
inserted, an existing one replaced only by a better copy. Measured on SMALL locally (this WSL2
machine, 4 cores, 2 GB driver heap): silver backfill Jan–Nov 2025, then daily runs of Dec 1–3,
then Dec 3 again. Numbers from `DESCRIBE HISTORY` (`operationMetrics`).

#### Before: unpartitioned table

| MERGE | Source rows | Matched (retries) | Inserted | Updated | Rows copied | Files removed / added | Time |
|---|---|---|---|---|---|---|---|
| Backfill Jan–Nov | 869,065 | 0 | 869,065 | 0 | 0 | 0 / 5 | 103 s (incl. snapshot tables) |
| Daily 12-01 | 2,640 | 4 | 2,636 | 0 | **489,299** | 3 / 5 | 12.4 s |
| Daily 12-02 | 2,658 | 7 | 2,651 | 0 | **437,176** | 4 / 5 | 9.7 s |
| Daily 12-03 | 2,605 | 8 | 2,597 | 0 | **276,011** | 3 / 5 | 9.0 s |
| Re-run 12-03 | 2,605 | 2,605 | 0 | 0 | **278,608** | 5 / 5 | 7.0 s |

**Why.** Delta's MERGE first finds the *touched* files: those holding a row that satisfies the
`ON` condition. It rewrites each of them whole (the unchanged rows are "copied"), even when the
`WHEN MATCHED` condition then turns out false for every row. Checked on a 2-file toy table:
re-merging the same rows removed and re-added the file holding them and left the other file
alone. Without partitioning, the table is ~10 large files mixing months, so a handful of retried
events from last week drags in files of ~100k–170k rows each: about half the table rewritten
per daily run, to change nothing. The target is also scanned in full to find the matches.

**Not the fix: insert-only.** With only `WHEN NOT MATCHED THEN INSERT`, a re-run commits nothing
at all (no new version), but the first copy of an event would win forever (a corrupt copy is
never replaced, and the result depends on run order). Rejected for correctness.

**After:** partitioning by `event_date` + a pruning predicate in the `ON` condition (next step
of Session 5). Expected: only the files of the few dates a batch touches are read and rewritten.

### Other observations

- **`latest_snapshot` costs nothing at scan time on Delta.** Its "one-row max `batch_date`" side
  appears as a `LocalTableScan` in the plan: Delta answers the `max` from its transaction log
  statistics, so no Parquet file is read for it.
- **Flag-then-filter is free.** Silver flags rows with left joins (`is_orphan`,
  `has_resolution`); matching then filters on those flags. The optimizer turns each
  *left join + filter on the match* into an inner join, so flagging adds no extra cost here.
- **Large broadcast (resolved).** The membership semi-join broadcast all memberships
  (1,986,735 rows, 320 MiB as reported by the UI at SMALL). It is now a sort-merge join; see
  "Out of memory on the full year".

---

## Databricks

Not measured yet. Known constraints of serverless compute (checked when the workspace was set up):
shuffle partitions can be set; `cache()` is accepted but cannot be verified; the broadcast
threshold and the AQE switch cannot be changed (AQE is always on); there is no Spark UI and no
`sparkContext` (query profile only). So join strategies there are steered with hints
(`F.broadcast()`, Databricks' range-join hint) and data layout, not with session settings.
