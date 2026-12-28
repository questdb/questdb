# Forward bitmap cursor under O3 ingestion

## Question and prediction

When O3 leaves many obsolete row IDs at the front of a symbol's bitmap chain,
the forward cursor walks those blocks before finding the current partition
range. If this is a significant query cost, a bounded initial forward search
followed by a search from both ends should reduce late-range query time.
It should leave query results unchanged. A competing explanation for large
end-to-end spikes is O3 rewrite work, page faults, or host memory pressure.

## Controlled inputs

The rebuilt seed has one 48 GiB logical day, 640 million rows, 20 million
distinct indexed symbols, seven projected LONG columns, and WAL enabled after
the initial load. The replay schedules 2,000 QWP queries per second through
384 persistent connections and 720 commits of 512 sorted O3 rows, 350 ms
apart. One percent of queries use the repeatedly updated symbol. The other
queries sample two million unchanged symbols. Linux 7.0.0-38-generic, ext4,
JDK 25; async munmap disabled. Each server starts from an independently copied
and checksum-verified seed. The query client and server use separate pinned CPU
sets. The replay records scheduled, start, and end times for every request,
and send and visibility times for every commit.

The original master, row-ID midpoint cursor, always-two-ended cursor, and
index-header midpoint cursor differ by one class in their comparison JARs.
All completed runs produced the same final row count and exact sums. Their
physical rewrite work still differed, so the concurrent replay cannot
isolate the cursor's contribution to rare O3 stalls.

## Concurrent replay: prewarmed index and columns

Client end minus scheduled time in ms. The hot-key window covers the last 90
commits and the drain. The "all" window includes 516,000 requests per run.

| Variant | All p99 | All p99.9 | All max | All >=100 ms | Hot median | Hot p99 | Dead physical rows |
|---|---:|---:|---:|---:|---:|---:|---:|
| Master | 1995.1 | 3601.4 | 3701.3 | 10,178 | 28.87 | 46.18 | 127,791,042 |
| Midpoint | 2233.8 | 3641.6 | 3710.3 | 10,867 | 7.59 | 11.96 | 128,977,222 |
| Always two-ended | 1.97 | 26.75 | 184.7 | 210 | 7.71 | 13.50 | 129,573,640 |

The master and midpoint runs each had a four-second service disruption near
seconds 132-138; the always-two-ended run did not. The midpoint run also had
13,786 server major faults versus 7,075 in the simpler run, plus swap-in and
swap-out activity. These observations do not prove which event caused the
disruption. The partition rewrite schedules and physical work were not
identical, and the run order changed the host's file-cache state. The first
large O3 operation produced 100-ms responses in all three runs. No change to
the cursor alone can claim to eliminate those tail events from these data.

A later traced replay used the same seed and request schedule. These are
separate runs; the Systing and BPF probes may also affect timing.

| Variant | All p99 | All p99.9 | All max | All >=100 ms | Hot median | Dead physical rows |
|---|---:|---:|---:|---:|---:|---:|
| Always two-ended | 2.44 | 48.24 | 236.6 | 390 | 7.75 | not collected |
| Row-ID midpoint | 7.13 | 814.64 | 859.8 | 3,308 | 7.60 | 133,071,764 |
| Index-header midpoint | 7.66 | 607.14 | 688.3 | 2,634 | 7.90 | 131,622,959 |

In both always-two-ended runs, all responses above 100 ms occurred at the
first O3 operation. That correlation does not establish a cursor cause: the
physical rewrite work and the page-cache histories differed. The final
index-header variant also retained a roughly 3.7x lower late hot-key median
than master, but its O3 burst remained.

## Same-snapshot read-only replay

All six read-only runs used the *same* final master partition files: 2,000
QPS, 384 connections, 30 seconds. The second pass reversed variant order and
prewarmed the index. The stable partition files had matching checksums after
the replays. Hot-key client latency medians, in ms:

| Pass | Master | Midpoint | Always two-ended |
|---|---:|---:|---:|
| First | 23.07 | 10.79 | 9.69 |
| Reverse | 29.99 | 8.45 | 10.22 |

Both candidates consistently reduce the cost of the old-row scan. These
measurements show no stable winner between them. The midpoint condition keeps
ordinary near-front searches on the original forward path; the simpler
version can walk blocks from both ends for those searches. This is a reason
to keep the midpoint condition unless a further measurement establishes a
material cost from that condition.

The seed was then reset for the prewarmed concurrent runs, so later read-only
passes used a *different physical* master result with the same logical rows.
Two index-header passes on this later result gave 11.24 and 11.21 ms hot-key
medians. An unchanged-key burst in the first pass occurred entirely in the
first second; the repeat had no unchanged response above 10 ms. A fresh
master/index-header pair on this same later result gave hot-key medians of
29.49 and 8.93 ms, respectively; neither run had an unchanged response above
10 ms. All 38 recorded stable files matched their checksums before and after
that pair (`base-warm-final-stable.sha256`). Comparisons across the earlier
and later physical results are not controlled same-snapshot comparisons.

## Focused JMH control

The JMH JARs differ in exactly one entry,
`BitmapIndexFwdReader$Cursor.class`. On CPU 10, one fork, four measured
two-second iterations, S5 skewed bitmap data:

| Cursor | Front 64 rows ops/s | Middle half ops/s | Last 64 rows ops/s |
|---|---:|---:|---:|
| Master | 9,417 | 1,601 | 6,622 |
| Row-ID midpoint | 8,054 | 1,600 | 7,852 |
| Always two-ended | 8,167 | 1,568 | 7,849 |
| 32-block forward probe | 9,497 | not measured | 6,800 |
| Index-header midpoint | 9,500 | 1,616 | 7,827 |

The narrow front-range case exposed a 13-14% regression in the first two
prototypes that the broad middle-range case hid. A 32-block forward probe
restored front performance but lost nearly all tail gain. The index-header
midpoint avoids fetching each key's remote last block for front ranges and
keeps the tail gain (+18% versus master here). A uniform S2 control gave
10,901 vs 10,851 tail ops/s and 2,960 vs 2,968 middle-range ops/s (master
vs index-header), within measurement error. Raw iteration results are in
`research/rebuild/jmh/*.json`; the throughput differences are measured
properties of these distributions, not universal constants.

## Decision

Keep the index-header midpoint cursor change. It uses the partition maximum
already stored in the bitmap index header to classify a late range without
touching each key's last block. If an old index has no maximum, it keeps the
original forward search. This leaves front-range throughput near master in
the measured skewed case while retaining the late-row gain. The rule only
chooses a search direction; both routes return the same rows.

## Cause of the remaining O3 bursts

The traced row-ID midpoint run had a 0.86-second service burst near second
131; the final variant had a 0.69-second burst near second 133. In both,
Systing sampled *both* HTTP workers in uninterruptible sleep inside
`filemap_fault()` and `folio_wait_bit_common()` during the burst. One captured
stack went through ext4 readahead and `ext4_map_blocks()`. The WAL apply thread
was simultaneously in `fsync()`, waiting for an ext4 journal commit. The
first affected queries took hundreds of milliseconds to complete, then
persistent clients started later requests late because earlier responses had
not arrived. The final run's host still reported about 65 GiB available RAM
at the burst; file refaults rose by about 25,000 and major faults by about
1,000 in the following second. Global RAM exhaustion or swap is therefore
not required to reproduce this event.

The process-filtered BPF trace also confirmed mapping costs. Over its
50-second window, the row-ID midpoint run had a 74.8 ms `munmap`, a 25.5 ms
write-side mmap-lock hold, and a 15.0 ms maximum write-side lock wait. The
final run had a 113.8 ms `munmap`, a 26.3 ms `mremap`/write-side hold, and a
14.0 ms maximum write-side lock wait. A read-side mmap-lock hold exceeded
100 ms. These events expose queries to tens or hundreds of
milliseconds and can delay mapping changes, but the measured lock waits do
not span the 0.69-0.86 second service bursts. The bursts' immediate measured
cause is synchronous file-page waiting on both available HTTP workers.

## Reproduction and limits

Raw per-request, per-commit, server perf, `/proc` and `vmstat` records are in
`research/rebuild/runs/*/timed/`; read-only results are in
`research/rebuild/reopen/`. The seed checksum manifest is
`research/rebuild/seed-ticks-relative.sha256`. `research/rebuild/build_seed.py`,
`run_trial.sh`, `BitmapTailReplay.java`, and `analyze_replay.py` contain the
fixture and replay procedure. The data are local and untracked because they
include hundreds of GiB of database files. Do not combine independent runs'
percentiles or treat their different O3 rewrite histories as equivalent.

The trace files are under `runs/{candidate-b,global-a}/timed/systing-o3/`,
with process-filtered mmap-lock and syscall events in each run's
`mmap-lock.bt.log`. The Systing build on this machine could not attach a
custom `sys_enter_mremap` event, so the targeted BPF trace supplied those
durations. The trace directly explains the two repeated subsecond bursts;
the earlier four-second bursts were not traced and should not receive a
stronger attribution. The fix addresses a bitmap cursor scan. It does not
change mmap, munmap, O3 rewrite, file readahead, or ext4 journal behavior.

## Correctness validation

The focused bitmap, concurrent bitmap fuzz, O3 composite partition, and
composite frame cursor suite passed all 117 tests. The long-seek tests check
exact rows at block boundaries, no-match ranges, cursor reuse, a bounded
tail traversal, the front-range choice, and an older index without a maximum
row ID. The front-range test failed on the previous midpoint code, reporting
275 unnecessary block hops.
`ci/diff_coverage.py --base 0dcef4cc015f6df0449110c87f4370347d365062
--tests BitmapIndexLongSeekTest` covered all 13 changed production lines and
all 12 changed branches. Both new tests passed with Java assertions disabled.
Ten further bitmap-index fuzz runs passed with 6,409 generated transaction
iterations and ten distinct logged seed pairs.
The complete rebuilt-fixture logs are under
`research/rebuild/`; earlier validation logs recovered from the deleted
benchmark root are under `research/recovered/`.
