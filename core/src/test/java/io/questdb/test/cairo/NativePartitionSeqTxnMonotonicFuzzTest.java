/*******************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.Rnd;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static io.questdb.cairo.wal.WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE;

/**
 * Fuzzes the per-partition seqTxn contract: the stamp of a logical partition, the highest of its parts, is the
 * seqTxn of the last transaction that changed its rows. The test keeps its own record of that transaction, the
 * canonical stamp, and applies the same WAL to two tables: one transaction at a time, and in blocks. A stamp below
 * the canonical one would make cold storage skip a needed upload, one above it repeats an upload.
 * <p>
 * The serial path is sampled after every applied commit so a transient decrease cannot hide behind a later recovery.
 * The test also proves the two groupings hold identical data.
 */
public class NativePartitionSeqTxnMonotonicFuzzTest extends AbstractCairoTest {

    private static final long BASE_TS = 1_577_836_800_000_000L; // 2020-01-01
    private static final long DAY = 86_400_000_000L;
    private static final long SECOND = 1_000_000L;

    @Test
    public void testEveryStampIsTheLastWriteOfItsDay() throws Exception {
        assertEveryStampIsTheLastWriteOfItsDay(false);
    }

    @Test
    public void testEveryStampIsTheLastWriteOfItsDayMergeAppend() throws Exception {
        assertEveryStampIsTheLastWriteOfItsDay(true);
    }

    @Test
    public void testNativeSeqTxnStaysMonotonicSafeAcrossBlockBatching() throws Exception {
        // Samples every native partition's offset-3 seqTxn stamp. A COMPOSITE partition spends that
        // field on its geometry pointer and keeps its seqTxn in the _geometry record instead, so it
        // reports no stamp here. Pin the production default so the invariant is exercised against the
        // partitions it was written for.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final int txnCount = 30 + rnd.nextInt(60);
            final int daySpan = 4 + rnd.nextInt(8);

            execute("CREATE TABLE blk (ts TIMESTAMP, seq LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE ser (ts TIMESTAMP, seq LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");

            // Build the transaction stream once; both tables receive byte-for-byte identical inserts.
            // canonical[dayFloor] = highest transaction ordinal (== that commit's WAL seqTxn on a fresh
            // table) that wrote a row into that day.
            final Map<Long, Long> canonical = new HashMap<>();
            final String[] inserts = new String[txnCount];
            final List<Set<Long>> touchedPartitions = new ArrayList<>(txnCount);
            for (int t = 0; t < txnCount; t++) {
                final long ord = t + 1;
                final int rows = 1 + rnd.nextInt(6);
                final StringBuilder sb = new StringBuilder("INSERT INTO %s VALUES ");
                final Set<Long> touched = new HashSet<>();
                for (int r = 0; r < rows; r++) {
                    // O3 bias: each row lands in a random day, so later transactions routinely backfill
                    // older partitions -- the shape that lets a block straddle and over-stamp.
                    final long day = rnd.nextInt(daySpan);
                    final long withinDay = (rnd.nextLong() >>> 1) % DAY;
                    final long ts = BASE_TS + day * DAY + withinDay;
                    if (r > 0) {
                        sb.append(", ");
                    }
                    sb.append('(').append(ts).append("::timestamp, ").append(ord).append(')');
                    final long floor = ts - ts % DAY;
                    canonical.merge(floor, ord, Math::max);
                    touched.add(floor);
                }
                inserts[t] = sb.toString();
                touchedPartitions.add(touched);
            }

            // blk: every commit is visible to one drain, so ApplyWal2TableJob forms multi-transaction blocks.
            for (int t = 0; t < txnCount; t++) {
                execute(String.format(inserts[t], "blk"));
            }
            drainWalQueue();

            // ser: drain after every commit, so exactly one seqTxn is ever visible -> block size 1.
            final Map<Long, Long> canonicalSoFar = new HashMap<>();
            final Map<Long, Long> previousStamps = new HashMap<>();
            for (int t = 0; t < txnCount; t++) {
                execute(String.format(inserts[t], "ser"));
                drainWalQueue();
                final long ord = t + 1;
                final Set<Long> touched = touchedPartitions.get(t);
                for (long floor : touched) {
                    canonicalSoFar.put(floor, ord);
                }
                assertMonotonicStep("ser", ord, canonicalSoFar, previousStamps, touched);
            }

            Assert.assertEquals("ser", new TreeMap<>(canonical), readStamps("ser"));
            Assert.assertEquals("blk", new TreeMap<>(canonical), readStamps("blk"));

            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    "SELECT ts, seq FROM ser ORDER BY ts, seq",
                    "SELECT ts, seq FROM blk ORDER BY ts, seq",
                    LOG
            );

            LOG.info().$("monotonic-safe fuzz done [txns=").$(txnCount)
                    .$(", daySpan=").$(daySpan).I$();
        });
    }

    private static long floorDay(long ts) {
        return ts - ts % DAY;
    }

    // The stamp of each day, the highest of its parts. Every part must have one.
    private static TreeMap<Long, Long> readStamps(String table) {
        final TreeMap<Long, Long> stamps = new TreeMap<>();
        final TableToken tableToken = engine.verifyTableName(table);
        try (TableReader reader = getReader(table); Path path = new Path()) {
            final TxReader tx = reader.getTxFile();
            for (int i = 0, n = tx.getPartitionCount(); i < n; i++) {
                final long partitionTimestamp = tx.getPartitionTimestampByIndex(i);
                final long stamp;
                if (tx.isPartitionParquet(i)) {
                    path.of(configuration.getDbRoot()).concat(tableToken);
                    TableUtils.setPathForParquetPartitionMetadata(path, tx.getTimestampType(), PartitionBy.DAY, partitionTimestamp, tx.getPartitionNameTxn(i));
                    stamp = TestUtils.readSeqTxnForVersion(configuration.getFilesFacade(), path.$(), tx.getPartitionParquetFileSize(i));
                } else if (tx.isPartitionComposite(i)) {
                    stamp = reader.getGeometry().getSeqTxn(i);
                } else {
                    stamp = tx.getNativePartitionSeqTxn(i);
                }
                Assert.assertTrue(table + " part " + partitionTimestamp + " has no stamp", stamp > 0);
                stamps.merge(tx.getPartitionFloor(partitionTimestamp), stamp, Math::max);
            }
        }
        return stamps;
    }

    // Applies one generated stream one transaction at a time to "ser" and in blocks to "blk".
    private void assertEveryStampIsTheLastWriteOfItsDay(boolean isMergeAppend) throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, isMergeAppend);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 512);
        node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 1 + rnd.nextInt(6));
        node1.setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS, 1 + rnd.nextInt(6));
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 16);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, rnd.nextInt(3));
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_PIECE_THRESHOLD, 2 + rnd.nextInt(4));
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_LOOK_AHEAD_TXN_COUNT, 2 + rnd.nextInt(40));
        // Rows that wait in the WAL lag take the seqTxn of the transaction that flushes them.
        node1.setProperty(PropertyKey.CAIRO_WAL_MAX_LAG_TXN_COUNT, 0);
        // A type change does not stamp a Parquet partition, so one stream has either Parquet or type changes.
        final boolean isParquetRun = rnd.nextBoolean();
        final int daySpan = 3 + rnd.nextInt(5);
        final int txnCount = 60 + rnd.nextInt(60);

        assertMemoryLeak(() -> {
            final List<Step> steps = new ArrayList<>();
            final TreeMap<Long, Long> canonical = new TreeMap<>();
            // timestamp -> row count
            final TreeMap<Long, Integer> rows = new TreeMap<>();
            final Set<Long> parquetDays = new HashSet<>();
            String type = "LONG";
            long seqTxn = 0;

            for (int t = 0; t < txnCount; t++) {
                seqTxn++;
                final Set<Long> touched = new TreeSet<>();
                final int op = t < daySpan ? 0 : rnd.nextInt(100);
                String sql = null;
                long replaceLo = 0;
                long replaceHi = 0;
                long[] timestamps = null;
                if (op < 40) {
                    // a burst into one day
                    final long day = BASE_TS + (t < daySpan ? t : rnd.nextInt(daySpan)) * DAY;
                    final int count = t < daySpan ? 600 + rnd.nextInt(1_000) : 1 + rnd.nextInt(150);
                    final long step = t < daySpan ? DAY / 1_700 : SECOND;
                    final long lo = day + (t < daySpan ? 0 : (rnd.nextLong() >>> 1) % (DAY - count * step));
                    sql = "INSERT INTO %s SELECT x::int, x, timestamp_sequence(" + lo + "::timestamp, " + step + "L) FROM long_sequence(" + count + ")";
                    for (int r = 0; r < count; r++) {
                        rows.merge(lo + r * step, 1, Integer::sum);
                    }
                    touched.add(day);
                } else if (op < 75) {
                    // rows spread over several days, which can leave a day in the middle alone
                    timestamps = new long[2 + rnd.nextInt(5)];
                    for (int r = 0; r < timestamps.length; r++) {
                        timestamps[r] = BASE_TS + rnd.nextInt(daySpan) * DAY + (rnd.nextLong() >>> 1) % DAY;
                        rows.merge(timestamps[r], 1, Integer::sum);
                        touched.add(floorDay(timestamps[r]));
                    }
                    if (rnd.nextBoolean()) {
                        Arrays.sort(timestamps);
                    }
                    final StringBuilder sb = new StringBuilder("INSERT INTO %s VALUES ");
                    for (int r = 0; r < timestamps.length; r++) {
                        sb.append(r > 0 ? ", (" : "(").append(r).append(", ").append(t).append(", ").append(timestamps[r]).append("::timestamp)");
                    }
                    sql = sb.toString();
                } else if (op < 83) {
                    // Replace-range: often cuts a day at one of its rows, as a split does. It ends right above a row:
                    // a partition that the range overlaps without a row to remove takes the commit's seqTxn too.
                    final long key = new ArrayList<>(rows.keySet()).get(rnd.nextInt(rows.size()));
                    replaceLo = rnd.nextBoolean() ? floorDay(key) : key;
                    replaceHi = rows.floorKey(Math.max(key, replaceLo + (rnd.nextLong() >>> 1) % DAY)) + 1;
                    final Map<Long, Integer> removed = rows.subMap(replaceLo, replaceHi);
                    for (long ts : removed.keySet()) {
                        touched.add(floorDay(ts));
                    }
                    removed.clear();
                    timestamps = new long[touched.isEmpty() || rows.isEmpty() || rnd.nextBoolean() ? 1 + rnd.nextInt(3) : 0];
                    for (int r = 0; r < timestamps.length; r++) {
                        timestamps[r] = replaceLo + (rnd.nextLong() >>> 1) % (replaceHi - replaceLo);
                    }
                    Arrays.sort(timestamps);
                    for (long ts : timestamps) {
                        rows.merge(ts, 1, Integer::sum);
                        touched.add(floorDay(ts));
                    }
                } else if (op < 90) {
                    sql = "ALTER TABLE %s SQUASH PARTITIONS";
                } else if (isParquetRun) {
                    final long day = floorDay(new ArrayList<>(rows.keySet()).get(rnd.nextInt(rows.size())));
                    if (day == floorDay(rows.lastKey()) || !parquetDays.add(day)) {
                        sql = "ALTER TABLE %s SQUASH PARTITIONS";
                    } else {
                        sql = "ALTER TABLE %s CONVERT PARTITION TO PARQUET WHERE ts >= " + day + " AND ts < " + (day + DAY);
                    }
                } else if (op < 96) {
                    final long lo = BASE_TS + (rnd.nextLong() >>> 1) % (daySpan * DAY);
                    final long hi = lo + (rnd.nextLong() >>> 1) % DAY;
                    sql = "UPDATE %s SET i = i + 1 WHERE ts >= " + lo + " AND ts < " + hi;
                    for (long ts : rows.subMap(lo, hi).keySet()) {
                        touched.add(floorDay(ts));
                    }
                } else {
                    type = "LONG".equals(type) ? "DOUBLE" : "LONG";
                    sql = "ALTER TABLE %s ALTER COLUMN v TYPE " + type;
                    for (long ts : rows.keySet()) {
                        touched.add(floorDay(ts));
                    }
                }

                for (long day : touched) {
                    canonical.put(day, seqTxn);
                }
                final Set<Long> days = new HashSet<>();
                for (long ts : rows.keySet()) {
                    days.add(floorDay(ts));
                }
                canonical.keySet().retainAll(days);
                parquetDays.retainAll(days);
                steps.add(new Step(sql, replaceLo, replaceHi, timestamps, new TreeMap<>(canonical)));
            }

            // One table after the other: draining the WAL queue applies every table.
            for (String table : new String[]{"ser", "blk"}) {
                execute("CREATE TABLE " + table + " (i INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int t = 0; t < txnCount; t++) {
                    final Step step = steps.get(t);
                    LOG.info().$("fuzz step [table=").$(table).$(", seqTxn=").$(t + 1).$(", sql=").$(step.sql)
                            .$(", replaceLo=").$(step.replaceLo).$(", replaceHi=").$(step.replaceHi).I$();
                    if (step.sql != null) {
                        execute(String.format(step.sql, table));
                    } else {
                        replaceRange(table, step.replaceLo, step.replaceHi, step.timestamps);
                    }
                    if (table.equals("ser") || rnd.nextInt(8) == 0 || t == txnCount - 1) {
                        drainWalQueue();
                        Assert.assertEquals(table + ", seqTxn " + (t + 1), step.stamps, readStamps(table));
                    }
                }
            }

            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    "SELECT ts, i, v FROM ser ORDER BY ts, i, v",
                    "SELECT ts, i, v FROM blk ORDER BY ts, i, v",
                    LOG
            );
        });
    }

    // Samples all native partitions, including the active partition, immediately after one serial WAL
    // commit. A touched existing partition must advance strictly; every other existing partition must not
    // decrease. The canonical lower bound is checked at the same point so a transient under-stamp cannot
    // be repaired by a later transaction before the fuzz test observes it.
    private void assertMonotonicStep(
            String table,
            long expectedSeqTxn,
            Map<Long, Long> canonical,
            Map<Long, Long> previousStamps,
            Set<Long> touched
    ) {
        final Map<Long, Long> currentStamps = new HashMap<>();
        final Set<Long> seenTouched = new HashSet<>();
        try (TableReader reader = getReader(table)) {
            final TxReader tx = reader.getTxFile();
            final long highWater = tx.getSeqTxn();
            Assert.assertEquals(table + " must apply exactly one WAL transaction per drain", expectedSeqTxn, highWater);
            for (int i = 0, n = tx.getPartitionCount(); i < n; i++) {
                final long floor = tx.getPartitionFloor(tx.getPartitionTimestampByIndex(i));
                final long stamp = tx.getNativePartitionSeqTxn(i);
                final long canon = canonical.getOrDefault(floor, 0L);
                final Long previous = previousStamps.get(floor);

                Assert.assertTrue(
                        table + " seqTxn=" + highWater + " floor=" + floor + " stamp=" + stamp
                                + " < canonical=" + canon + " at intermediate sample",
                        stamp >= canon
                );
                Assert.assertTrue(
                        table + " seqTxn=" + highWater + " floor=" + floor + " stamp=" + stamp
                                + " > highWater=" + highWater,
                        stamp <= highWater
                );
                Assert.assertTrue(table + " seqTxn=" + highWater + " floor=" + floor + " was not stamped", stamp >= 1);
                if (touched.contains(floor)) {
                    seenTouched.add(floor);
                    if (previous != null) {
                        Assert.assertTrue(
                                table + " seqTxn=" + highWater + " touched floor=" + floor + " did not advance"
                                        + " [previous=" + previous + ", current=" + stamp + ']',
                                stamp > previous
                        );
                    }
                } else if (previous != null) {
                    Assert.assertTrue(
                            table + " seqTxn=" + highWater + " untouched floor=" + floor + " decreased"
                                    + " [previous=" + previous + ", current=" + stamp + ']',
                            stamp >= previous
                    );
                }
                currentStamps.put(floor, stamp);
            }
        }
        Assert.assertEquals(table + " touched partitions must all be present after apply", touched, seenTouched);
        Assert.assertTrue(
                table + " must not lose partitions while replaying insert-only WAL",
                currentStamps.keySet().containsAll(previousStamps.keySet())
        );
        previousStamps.clear();
        previousStamps.putAll(currentStamps);
    }

    private void replaceRange(String table, long lo, long hi, long[] timestamps) {
        try (WalWriter walWriter = getWalWriter(table)) {
            for (int r = 0; r < timestamps.length; r++) {
                final TableWriter.Row row = walWriter.newRow(timestamps[r]);
                row.putInt(0, 900_000 + r);
                row.append();
            }
            walWriter.commitWithParams(lo, hi, WAL_DEDUP_MODE_REPLACE_RANGE);
        }
    }

    // One transaction of the generated stream, a replace-range commit when it has no SQL, and the stamp of each day
    // after it.
    private record Step(String sql, long replaceLo, long replaceHi, long[] timestamps, TreeMap<Long, Long> stamps) {
    }
}
