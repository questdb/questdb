# Plan for attributing QuestDB work with async-profiler spans

Use a query ID from the log or a JFR completion event to find the
query's page-frame work on every worker, including workers that picked
it up while waiting for a different query. Use the table ID and starting
transaction for WAL batches and out-of-order (O3) writes.

For a worked example with serial queries, reader versions and Linux page
faults, see [Investigating query latency during ingestion](async-profiler-query-latency.md).

## What the experiments established

Two temporary probes ran against the embedded engine with async-profiler 4.5.
The JDK JFR reader independently checked the sample counts by thread and time.

| Workload | What the owner thread showed | What task spans added |
| --- | --- | --- |
| Concurrent `sum(sin(v))` and `sum(ln(v))` grouped over six million rows | The `ln` owner spent 258 of 305 CPU samples on the other query. | The `ln` reducers accounted for 118 samples across four threads, including 43 on their owner. |
| A late WAL batch of 200,000 rows across eight daily partitions | The 57 ms apply interval contained 54 CPU samples on its thread. | Five partition tasks on two helpers added 78 samples. The batch wrote 2.4 million physical rows. |

These are individual observations. Use ownership and interval boundaries
as test expectations. Sampling counts and elapsed times vary between runs.
The probes used platform threads, explicit SQL owner registration and one
WAL batch at a time. Production code has to handle all three constraints.

## 1. Enable spans in the packaged server

- [x] Pin the async-profiler submodule and the Linux AArch64 and x86-64
  binaries to [4.5](https://github.com/async-profiler/async-profiler/releases/tag/v4.5).
  The binaries come from the checksum-verified upstream release archives.
  The [source rebuild workflow](../.github/workflows/rebuild_async_profiler.yml)
  commits and pushes its outputs, so it remains a separate release check.
- [x] Package `one.profiler.Span` and `Recording` from the same revision.
  QuestDB adapts the Java API to distinguish successive recordings. The
  4.5 agent writes the state field at each start and stop. Java assigns a
  session number on first use and keeps the public state values intact.
  [ProfilerSpans](../core/src/main/java/io/questdb/std/ProfilerSpans.java)
  discards open intervals from older sessions. Recheck the JNI state
  updates and the restart test when upgrading the agent.
- [x] Check startup, late attach, stop and restart on Linux AArch64.
  A 4.4 startup agent still supports user events. Spans require 4.5.
- [ ] Run the packaged server on Linux x86-64. The binary comparison
  covers both architectures, but only AArch64 has run locally.

## 2. Attribute parallel SQL to the originating query

- [x] [QueryRegistry](../core/src/main/java/io/questdb/griffin/QueryRegistry.java)
  stores the query ID on `SqlExecutionResources`. Ordered and unordered
  sequences capture `q:<id>:reduce` before dispatch. Ordinary executions
  and protocol owners both supply IDs, including zero.
- [x] The reducer uses the sequence's tag even when another query steals
  the work. A nested task ends the current interval and restores the
  previous tag on return. A fiber carries the tag across suspension and
  starts a fresh interval on its next carrier.
- [x] `QueryProgress` emits `questdb.query` when a measured cursor closes.
  The payload includes `id`, `elapsed_ns`, `client_wait_ns` and
  `outcome=ok|error`. Elapsed time includes client wait and can span
  threads. The event omits SQL text, bind values and principal names.
  HTTP JSON, CSV and PGWire report projection failures even when
  `hasNext()` succeeds. Embedded consumers should call
  `cursor.markResultError()` before closing on a column read failure.
- [x] Exercise stolen work, nested cursors, validation, cancellation,
  registration rollback, cursor reuse, owner remount and carrier migration.

Use the query event or log for latency. A query may have no reduction
spans because it ran serially, started before attachment or received no
samples or user events during reductions. Mapping events keep their spans
even without samples. Reader snapshots carry the query ID, so a snapshot
alone does not keep a cursor setup span.

## 3. Extend attribution to WAL and O3

- [x] `questdb.wal.txn` includes `table_id` alongside the table name,
  `seq_from`, `seq_to`, row counts and `dur_ns`. A successful batch
  reports its final transaction after apply.
- [x] Tasks capture `wal:<table_id>:<seq_from>:<phase>` at publication.
  The phases are `apply`, `partition`, `open` and `copy`. Helpers read the
  tag before releasing a queue slot. Inline calls use the same tags.
- [x] The per-table tracker counts profiled attempts by starting transaction
  until the writer commits the lag. This distinguishes each batch even
  when writer eviction replays several transactions in sequence.
  Attempt two uses `wal:<table_id>:<seq_from>:retry2:<phase>` and the
  successful event includes `attempt=2`. Counts reset on process restart.
- [x] Force one writer to help another table at the same sequence number.
  Check batched transactions, deduplication, a partition split, full
  queues, failed apply, recovery and subsequent non-WAL writes.

Use the batch event for elapsed time. The owner records every `apply`
interval, including those without samples. It can emit several intervals
as it switches tasks. Helpers run concurrently, so
adding their durations overstates latency. For a single attempt, select
the phase names explicitly, e.g. `wal:9:1837:(apply|partition|open|copy)`
for the first attempt or `wal:9:1837:retry2:.*` for the second.

## Local verification of steps 1–3

The JDK JFR reader and `ap-query` agreed on 2,409 CPU samples across 240
query intervals and 513 CPU samples across 419 WAL intervals in two
embedded-engine recordings. No two selected intervals overlapped on one
thread. With a 10-second CPU sampling interval, the WAL span filter
retained all 632 mmap and munmap events from the O3 workers. On the
packaged server, each of two late-attach sessions captured a three-million-row
WAL load and a grouped query spanning three workers.

The following JMH averages compare the branch baseline with the working
tree on Linux AArch64, JDK 25. Both used async-profiler 4.5 where present.
Each run used one fork, three 500 ms warmups and five 500 ms measurements.
Recording used CPU sampling at 2 ms. Values include the user-event changes
in this worktree. The O3 timing estimates have wide confidence intervals,
so these short runs cannot establish the size of any slowdown.

| Workload | Agent | Before (µs/op) | After (µs/op) | Allocated before → after (B/op) |
| --- | --- | ---: | ---: | ---: |
| Parallel filter | Absent | 120 | 115 | 46 → 46 |
| Parallel filter | Idle | 114 | 114 | 46 → 46 |
| Parallel filter | Recording | 117 | 115 | 46 → 102 |
| WAL apply | Absent | 522 | 603 | 49,577 → 49,425 |
| WAL apply | Idle | 548 | 550 | 49,555 → 49,400 |
| WAL apply | Recording | 581 | 665 | 49,617 → 50,120 |

[AsyncFilterBenchmark](../benchmarks/src/main/java/org/questdb/AsyncFilterBenchmark.java)
used 100,000 rows, 10,000 rows per frame, two legacy workers, a stealing
threshold of two and JIT off. [O3WalApplyBenchmark](../benchmarks/src/main/java/org/questdb/O3WalApplyBenchmark.java)
applied 4,000 late rows over four days containing 40,000 rows. The
timed operation excludes setup. GC and JFR totals include setup.

Whole-recording bytes per operation grew from 23 to 100 for the filter
and from 1,214 to 10,077 for WAL apply. The latter includes the seed batch
and about 80 mmap and munmap events per iteration of the workload. These
figures include JFR metadata and warmup. The allocation test checks that
switching between existing tags allocates zero bytes after warmup.

## 4. Make the workflow usable in ap-query

Start with `ap-query queries recording.jfr --min 100ms` to see completed
queries with client wait, phase durations, faults and reader snapshots.
Use `q:<id>:open` for cursor creation and `q:<id>:first` for the first
row or frame fetch. Serial aggregates can do most of their work there.

Use `--operation-min` to select whole queries or batches by elapsed
time. Use `--span` to drill into a particular ID or phase.
The CLI matches tasks across chunks of the same recording. If a query or
batch started before capture, the CLI warns and shows the work it saw.

```sh
ap-query hot recording.jfr -e cpu --operation questdb.query --operation-min 100ms
ap-query threads recording.jfr --operation questdb.wal.txn --operation-min 10ms
ap-query user-events recording.jfr --type questdb.mmap --operation questdb.wal.txn --operation-min 10ms
ap-query user-events recording.jfr --type questdb.query --list --sort elapsed_ns --top 10
ap-query spans recording.jfr -e cpu --span 'q:.*:reduce'
ap-query threads recording.jfr -e cpu --span 'q:1842:reduce'
ap-query hot recording.jfr -e cpu --span 'q:1842:reduce'
ap-query hot recording.jfr -e wall --span 'q:1842:reduce'
ap-query user-events recording.jfr --type questdb.wal.txn --list --sort dur_ns --top 10
ap-query hot recording.jfr -e cpu --span 'wal:9:1837:.*'
ap-query user-events recording.jfr --type questdb.mmap --span 'wal:9:1837:.*'
```

- [x] Document that `--span-min` tests individual intervals. A 336 ms
  query in the experiment had 60 reduction tasks, all shorter than 4 ms.
  Likewise, combining `--during questdb.wal.txn` with a batch span filter
  intersects the selections and excludes helpers on other threads.
- [x] Select completed query IDs by `elapsed_ns` or WAL batches by
  `dur_ns`. Match their task spans across threads and chunks. Count
  nested matches once and warn about missing or invalid completions.
  The raw tag filter remains available without completion events.
- [x] Test cross-chunk selection, missing completions, overlapping operations,
  zero samples and thread/time filters. Update CLI help, README and
  `skill_template.md` together. Run the Go tests, race detector and vet.

On the recordings from steps 1–3, the JDK reader and `ap-query` agreed on
2,041 CPU samples across 120 reducer spans for the two queries taking at
least 100 ms. Five WAL batches taking at least 10 ms accounted for 490
CPU samples across 332 spans. Explicit tag filters selected the same CPU
and wall stacks with the same weights in both recordings.

## Release checks

1. Run targeted QuestDB lifecycle, reducer, fiber and WAL tests with leak
   checks and `ci/diff_coverage.py`. Use deterministic hooks for scheduling
   and a forked JVM for the native recording. Run Go tests, race tests and
   `go vet` for CLI changes.
2. Verify zero per-task tag allocations after warm-up. Compare baseline and
   instrumented JMH runs for short reductions and O3 tasks with the agent
   absent, idle and recording. Measure throughput, allocation rate and JFR
   bytes per operation. Include many distinct IDs to expose tag growth.
3. Validate a packaged server and the CLI together on both Linux targets.
   Keep SQL compilation, materialized view refresh and additional phases
   for follow-up once the ownership and overhead checks pass.
