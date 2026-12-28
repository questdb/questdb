# Investigating query latency during ingestion

Use a single async-profiler JFR to follow a slow query back to the table
version it read. A fast query on another worker can change a mapping before
the slow query touches it. Looking only at the slow worker can miss that step.

## Record a quiet period and a busy period

Use async-profiler 4.5 on Linux and an [ap-query](https://github.com/jerrinot/ap-query)
build with the `queries` command. Run the same query throughout. Let the server
and data warm up first. In this example ingestion starts one minute into the
recording. Allow a few seconds for the first use of the profiler.

```sh
asprof -e cpu -i 2ms --wall 2ms -j 96 -d 120 -f load.jfr "$pid"
ap-query events load.jfr
ap-query queries load.jfr --where table=ticks --from 5s --to 1m --vs-from 1m --vs-to 2m
ap-query queries load.jfr --min 100ms --top 5
ap-query hot load.jfr -e cpu --operation questdb.query --operation-min 100ms
```

Each window selects completions. Omit `--min` to compare `elapsed.p99` across
all matching queries. Fast setups often leave no span, so `open.p99` can
skew high and even exceed `elapsed.p99`. Check the number of observations.
For example, `minor.p99 1(n=7)` means only seven queries reported counters.
A table filter includes every query that opened that table, including joins.
Use the query ID in QuestDB's query log to check which SQL ran. The events
omit SQL text and bind values. They include table names and mapping addresses.

## Follow one slow query

The IDs below come from a recording with a 26.9 GB native day partition.
Two clients alternated a recent-row lookup and an indexed aggregate. A
writer appended 16,384 rows every 390 ms, sending every second batch late.
The aggregate always read the same historical interval.

```sql
SELECT sum(v), sum(a), sum(b)
FROM ticks
WHERE sym = '17' AND ts < '1970-01-01T07:00:00Z';
```

Choose a slower and a faster execution of the same SQL from the query log.
Here 4655 is the slow one and 4652 is the baseline.

```sh
ap-query queries load.jfr --id 4655 --vs-id 4652 --context
```

The comparison shows where the extra 124 ms went. The first fetch went
from 17.50 ms to 141.59 ms.
Of its 70 wall samples, 65 landed in `SumLongGroupByFunction.computeNext`.
To check the underlying events, run

```sh
ap-query spans load.jfr --span 'q:4655:.*' --list
ap-query user-events load.jfr --span 'q:4655:.*' --list
ap-query hot load.jfr -e wall --span 'q:4655:first'
ap-query hot load.jfr -e wall --operation questdb.query --operation-min 100ms --span 'q:.*:first' --top 3
```

The last command checks whether the same method dominates across slow
queries. In this recording, 4,124 of 4,244 wall samples (97.2%) from the
first fetches of all 74 slow queries landed in the sum calculation.

Query 4655 took 142 ms with no client wait.
The first fetch took 141.6 ms and reported 48,404 minor faults, zero major
faults, 30 ms of user CPU and 87 ms of kernel CPU. The aggregate reads
the matching values before it can return its one row.

| Signal | How to interpret it |
| --- | --- |
| `ELAPSED`, `WAIT` | Cursor lifetime includes time waiting for the client. SQL compilation occurs outside this measurement. |
| `OPEN`, `FIRST` | Recorded work in cursor creation and the first row or frame fetch. Later fetches and time between calls fall outside these spans. |
| `REDUCE` | Parallel tasks, including work on other workers. Tasks can overlap. Use elapsed time for latency. |
| `MINOR`, `MAJOR` | Linux thread fault counts during first fetch and reduction tasks. A minor fault can install a mapping for data already in memory. A major fault can involve reading storage. |
| `user_us`, `sys_us` on `questdb.page_faults` | CPU time in user space and in the kernel for the whole interval reporting faults. Fault counts alone cannot measure time spent handling faults. |
| `READERS` | One snapshot per reader borrowed during cursor setup. Later borrows can be absent. |

A dash means no recorded value. QuestDB skips fault counters during cursor
setup and omits fault events when both counts are zero. Older recordings
can include setup faults. A query can cross a recording boundary. Check
CLI warnings before interpreting totals.

`READERS` can show a table version even when `OPEN` is missing. A reader
snapshot carries the query ID, so QuestDB can skip the setup span if it
contains only reader snapshots and no samples. A mapping event keeps the
span even on a fast lookup. Use `queries --id` to find all reader snapshots
for one query. For a group of queries, `user-events` and timeline overlays
match readers by query ID with `--operation questdb.query`. Adding `--span`
or `--span-min` excludes readers outside matching spans.

## Find who changed the mapping

Query 4655 read table 8 at transaction 724. In the related activity,
`q:4653:open reader_mmaps=5 replacements=5 old_refs=3` points to a different
query. The offset marks the first mapping in its setup span. Check the
other readers of that version, their setup spans and the matching WAL batch.

Check the phase on each mapping row. For example, `q:17:first reader_mmaps=4`
means the query created four mappings during its first fetch. Worker tasks
can also create mappings in `reduce`. If a row says `source=ambiguous`, the
query read multiple table versions. Mapping events omit the table ID, so
even `--where table_id=8` cannot establish which table owns those mappings.

```sh
ap-query queries load.jfr --where table_id=8 --where txn=724
ap-query user-events load.jfr --span 'q:4653:open' --type questdb.mmap --list
ap-query user-events load.jfr --type questdb.partition.merge --where table_id=8 --where target_txn=724 --list
ap-query user-events load.jfr --type questdb.wal.txn --where table_id=8 --where seq_from=252 --list
ap-query user-events load.jfr --type questdb.mmap --where tag=MMAP_TABLE_READER --group-by old_refs
ap-query user-events load.jfr --type questdb.munmap --where addr=0xfff590000000 --where len=3825286352 --list
```

1. The WAL batch applied 16,384 incoming rows and wrote 32,768 physical rows.
   The reader's `seq_txn=252` matched this batch. For a batch spanning several
   transactions, find the inclusive range `seq_from` through `seq_to` that
   contains `seq_txn`. The table's `txn` uses a different counter.
2. `questdb.partition.merge` reported a composite merge targeting transaction
   724. This event describes work before publication. Confirm the batch and
   the visible reader version. Other out-of-order write paths can have no
   merge event.
3. Query 4653 took 722 µs on another worker. It created fresh read-only
   mappings about 66 ms before query 4655 started. Each fixed-width LONG
   file mapped 478,193,562 physical rows × 8 bytes = 3,825,548,496 bytes.
   The logical row count was lower because the merge recopied some rows.
4. `old_refs=3` means three references held the old mapping at resize time.
   QuestDB had to map the file again. `old_addr` and `old_len` identify the
   previous mapping. WAL batch 254 later spent 21 ms releasing the mapping
   at `0xfff590000000`. That happened after query 4655 had finished. The OS
   can reuse addresses, so check the time and length as well.

The index picked one row in 4,096. Reading three LONG columns touched
widely spaced pages. A fresh mapping can make the first aggregate pay for
establishing access to those pages again, even if the data remains in memory.
In this example an independent Linux trace placed all 94 sampled faults of
query 4655 inside the new mappings. A shared table version by itself cannot
prove that two queries used the same addresses.

## Test the explanation

- Repeat with `count()` over the same predicate. This avoids reading the
  three value columns. Also try the same aggregate on an unindexed copy of
  the symbol column. Compare the change from each query's own baseline.
- Compare one reader with two. Multiple readers can cause replacements
  even during ordered ingestion. Check `questdb.partition.split` to see
  whether writes moved to a smaller partition while the query stayed on
  the original data.
- For a composite merge, the writer can keep a read-only source frame
  open in [its cache](../core/src/main/java/io/questdb/cairo/frm/file/CompositeFrameCache.java).
  In a one-reader experiment, every one of 50 merges led to a resize with
  `old_refs=2` and a burst of minor faults. With the writer frame cache
  disabled on the test instance, all 50 merges ran without either signal.
  Restoring the default brought both back. The 99th percentile went from
  78 to 41 to 79 ms. A reference count alone cannot identify the holders.
- If Linux permits sampling page faults, take a second recording to find
  the code that touches the pages. The interval below samples every 512
  faults. The per-span counters and sampled stacks measure different things.

```sh
asprof -e page-faults -i 512 --wall 2ms -j 96 -d 60 -f faults.jfr "$pid"
ap-query hot faults.jfr -e page-faults --operation questdb.query --operation-min 100ms
```

## Recording cost

While recording, QuestDB calls Linux `getrusage` twice per first-fetch or
reduction interval, even if the agent saves no span. Switching tasks ends
one interval and starts another. Skipping counters during cursor setup cut
the calls per indexed point lookup from four to two. In a parallel group-by
with the caller running all 32 tasks, the count fell from 132 to 130.

[QueryProfilerBenchmark](../benchmarks/src/main/java/org/questdb/QueryProfilerBenchmark.java)
compares the same cached plans before and after the change. The earlier
build counted setup faults, kept a setup span for every reader and looked
up thread state even with the agent idle. Both builds used Linux AArch64,
JDK 25 and async-profiler 4.5 with 2 ms CPU and wall sampling when recording.

| Cached plan | Agent | Before (µs) | After (µs) |
| --- | --- | ---: | ---: |
| Indexed point lookup | Absent | 0.913 | 0.920 |
| Indexed point lookup | Idle | 0.942 | 0.884 |
| Indexed point lookup | Recording | 2.95 | 2.09 |
| Indexed aggregate | Recording | 25.43 | 22.17 |
| Full scan | Recording | 6,117 | 6,053 |
| Group by, caller runs all tasks | Recording | 777 | 775 |

These are medians across four JVMs per point lookup case and three for
the other cases. Each JVM ran five 1 s warmups and seven 750 ms measurements.
The no-agent lookup, scan and group-by timings varied more between JVMs
than the differences between the medians.

In a separate run of 300,010 point lookups, the extra JFR data per lookup
fell from 197 to 161 bytes compared with the same recording without QuestDB
instrumentation. Both builds allocated 144 bytes per lookup while recording
and 32 bytes with the agent absent or idle.

Use short targeted captures at high query rates. Confirm that the latency
pattern also occurs with recording off.
