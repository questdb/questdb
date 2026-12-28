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

The original master, the midpoint cursor, and the simpler always-two-ended
cursor differ by one class in their server JARs. All three produced the same
final row count and exact sums. Their physical rewrite work still differed,
so the concurrent replay cannot isolate the cursor's contribution to rare
O3 stalls.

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

## Focused JMH control

The two JMH JARs differ in exactly one entry,
`BitmapIndexFwdReader$Cursor.class`. On CPU 10, one fork, four measured
two-second iterations, S5 skewed bitmap data:

| Cursor operation | Master ops/s | Midpoint ops/s | Change |
|---|---:|---:|---:|
| Last 64 rows | 6,622 | 7,852 | +18.6% |
| Middle half | 1,601 | 1,600 | -0.1% |

This isolates the cursor change from O3 rewriting and confirms the expected
direction: faster tail seeks without a material cost for this middle-range
case. A uniform S2 control gave 10,901 vs 10,912 tail ops/s and 2,960 vs
2,957 middle-range ops/s (master vs midpoint), within measurement error.
Raw iteration results are in `research/rebuild/jmh/*.json`.

## Decision

Keep the midpoint cursor change. It avoids traversing the whole old prefix
for late O3 rows, while preserving the original forward search for ranges
near the front. The always-two-ended variant does not show a stable
same-snapshot advantage and can traverse more blocks for ordinary front
ranges. The remaining large O3 spikes require a separate write-path and
kernel trace; the cursor result does not establish their cause.

## Reproduction and limits

Raw per-request, per-commit, server perf, `/proc` and `vmstat` records are in
`research/rebuild/runs/*/timed/`; read-only results are in
`research/rebuild/reopen/`. The seed checksum manifest is
`research/rebuild/seed-ticks-relative.sha256`. `research/rebuild/build_seed.py`,
`run_trial.sh`, `BitmapTailReplay.java`, and `analyze_replay.py` contain the
fixture and replay procedure. The data are local and untracked because they
include hundreds of GiB of database files. Do not combine independent runs'
percentiles or treat their different O3 rewrite histories as equivalent.

The fix addresses a bitmap cursor scan. It does not change mmap, munmap, O3
rewrite, or the kernel's mmap lock. A separate trace at the large O3 transition
would be needed to attribute the remaining multi-second stalls.

## Correctness validation

The focused bitmap, concurrent bitmap fuzz, O3 composite partition, and
composite frame cursor suite passed all 116 tests. The new long-seek test
checks exact rows at block boundaries, no-match ranges, cursor reuse, and
bounded traversal of a tail range; it failed before the cursor change.
`ci/diff_coverage.py --base 0dcef4cc015f6df0449110c87f4370347d365062
--tests BitmapIndexLongSeekTest` covered all 14 changed production lines and
all 10 changed branches. An earlier targeted run also passed with Java
assertions disabled. The complete rebuilt-fixture logs are under
`research/rebuild/`; earlier validation logs recovered from the deleted
benchmark root are under `research/recovered/`.
