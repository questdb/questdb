/*+*****************************************************************************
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

package io.questdb.test.cairo.composite;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.PartitionCompactionScanJob;
import io.questdb.cairo.PostingSealPurgeJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.frm.file.CompositeFrameCache;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static io.questdb.cairo.wal.WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE;

/**
 * A merge-append plan grows every column file once, ahead of its first action, and the writer keeps the frames of the
 * last few partitions it wrote open across commits - so a steady stream of inserts into one partition opens, maps and
 * allocates each column file once per commit at most, and nothing at all when a cached frame serves the commit. Any
 * operation that is not a plain insert, and any failure, lets the frames go.
 */
public class CompositeFrameCacheTest extends AbstractCairoTest {
    private static final String DAY = "2024-01-01";
    private static final String DDL = " (ts TIMESTAMP, v LONG, w VARCHAR, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY";

    @Test
    public void testCacheDisabledStillWritesCorrectly() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "0");
            createTables();
            insertBoth(batch("T12:00:30", 10_000, 10));
            insertBoth(batch("T06:00:30", 20_000, 10));
            insertBoth(batch("T23:00:30", 30_000, 10));

            try (TableWriter writer = getWriter("t")) {
                Assert.assertNull(writer.getCompositeFrameCache());
            }
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testCacheHoldsAtMostConfiguredPartitions() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "2");
            execute("CREATE TABLE t" + DDL + " WAL");
            execute("CREATE TABLE ref" + DDL + " BYPASS WAL");
            for (int day = 1; day <= 3; day++) {
                final String base = "SELECT timestamp_sequence('2024-01-0" + day + "', 60_000_000L) ts, x v, 'a' || x w, 's' || (x % 3) s FROM long_sequence(600)";
                insertBoth(base);
            }
            // Two commits, each O3 into all three partitions at once: every partition runs a plan in both.
            for (int round = 0; round < 2; round++) {
                final StringBuilder union = new StringBuilder("SELECT * FROM (");
                for (int day = 1; day <= 3; day++) {
                    if (day > 1) {
                        union.append(" UNION ALL ");
                    }
                    union.append("SELECT timestamp_sequence('2024-01-0").append(day).append("T0").append(round + 1)
                            .append(":00:30', 60_000_000L) ts, ").append(day * 1000 + round * 100)
                            .append(" + x v, 'b' || x w, 's' || (x % 3) s FROM long_sequence(5)");
                }
                insertBoth(union.append(')').toString());
            }
            assertReusable(2);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testColumnOpenedEmptyGainsDataUnderCachedFrame() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            createTables();
            // Added while every row of the partition lies below it: the first plan's read-only frame opens it as
            // EMPTY, with no file. That plan then writes rows for it, and the next plan - served by the cached
            // frame - merges a piece that has them.
            execute("ALTER TABLE t ADD COLUMN e INT");
            execute("ALTER TABLE ref ADD COLUMN e INT");
            drainWalQueue();
            for (int i = 0; i < 4; i++) {
                final String select = "SELECT timestamp_sequence('" + DAY + "T0" + (2 * i + 1) + ":00:30', 1_000_000L) ts, "
                        + (10_000 * (i + 1)) + " + x v, 'w' || x w, 's' || (x % 3) s, x::INT e FROM long_sequence(50)";
                execute("INSERT INTO t (ts, v, w, s, e) " + select);
                execute("INSERT INTO ref (ts, v, w, s, e) " + select);
                drainWalQueue();
                Assert.assertFalse("commit " + i + " suspended the table", engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
            }
            assertReusable(1);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testStaleOverReservedFrameDoesNotTrimLaterWrites() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1G");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO, "10.0");
            execute("CREATE TABLE t (v LONG, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts)");
            execute("CREATE TABLE ref (v LONG, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final String base = "SELECT x v, 'abc' s, timestamp_sequence('" + DAY + "', 1_000_000L) ts FROM long_sequence(40_000)"
                    + " UNION ALL SELECT 0L v, 'abc' s, '2024-01-03'::TIMESTAMP ts FROM long_sequence(1)";
            execute("INSERT INTO t " + base);
            execute("INSERT INTO ref " + base);
            // Added under 40,000 rows: each has a column top in the day.
            for (String table : new String[]{"t", "ref"}) {
                execute("ALTER TABLE " + table + " ADD COLUMN w VARCHAR");
                execute("ALTER TABLE " + table + " ADD COLUMN l LONG");
                execute("ALTER TABLE " + table + " ADD COLUMN str STRING");
            }
            drainWalQueue();

            // Every row replaces one the day holds: each var-size column reserves the data of the piece's rows plus
            // the incoming ones, and the merge drops the replaced rows' data, over-reserving the var-size files of its
            // cached frame by well over a page each.
            execute("INSERT INTO t (v, s, ts, w, l, str) SELECT x + 100_000 v, 'abc' s, "
                    + "timestamp_sequence('" + DAY + "T01:00:00', 1_000_000L) ts, ('w' || x)::VARCHAR w, x l, 'str' || x str "
                    + "FROM long_sequence(20_000)");
            drainWalQueue();
            execute("UPDATE ref SET v = v - 3_600 + 100_000, w = ('w' || (v - 3_600))::VARCHAR, l = v - 3_600, str = 'str' || (v - 3_600) "
                    + "WHERE ts >= '" + DAY + "T01:00:00' AND ts < '" + DAY + "T06:33:20'");
            assertReusable(1);

            execute("ALTER TABLE t ADD COLUMN e INT");
            execute("ALTER TABLE ref ADD COLUMN e INT");
            drainWalQueue();

            // Writes the day's files past where the over-reserved frame left them: once it has let go of its
            // reservation, nothing may trim them back to it.
            final String grow = "SELECT x + 500_000 v, 'xyz' s, timestamp_sequence('" + DAY + "T01:00:00.5', 1_000_000L) ts, "
                    + "('n' || x)::VARCHAR w, -x l, 'm' || x str, x::INT e FROM long_sequence(20_000)";
            execute("INSERT INTO t (v, s, ts, w, l, str, e) " + grow);
            execute("INSERT INTO ref (v, s, ts, w, l, str, e) " + grow);
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));

            final String tail = "SELECT x + 900_000 v, 'tail' s, timestamp_sequence('" + DAY + "T12:00:00', 1_000_000L) ts, "
                    + "('t' || x)::VARCHAR w, x l, 'u' || x str, x::INT e FROM long_sequence(10)";
            execute("INSERT INTO t (v, s, ts, w, l, str, e) " + tail);
            execute("INSERT INTO ref (v, s, ts, w, l, str, e) " + tail);
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testTruncatedTableReleasesCachedFrames() throws Exception {
        assertRemovedPartitionReleasesCachedFrames("TRUNCATE TABLE t");
    }

    @Test
    public void testIndexLookupsAfterReplaceRangeCommits() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            for (String indexClause : new String[]{"POSTING", "POSTING INCLUDE (v)", "BITMAP"}) {
                final String ddl = " (ts TIMESTAMP, v LONG, s SYMBOL INDEX TYPE " + indexClause + ") TIMESTAMP(ts) PARTITION BY DAY";
                execute("CREATE TABLE t" + ddl + " WAL");
                execute("CREATE TABLE ref" + ddl + " BYPASS WAL");
                execute("INSERT INTO t SELECT timestamp_sequence('" + DAY + "', 60_000_000L) ts, x v, 'k' || (x % 5) s FROM long_sequence(600)");
                drainWalQueue();

                final long dayLo = MicrosTimestampDriver.floor(DAY + "T00:00:00.000000Z");
                final List<long[]> expectedRows = new ArrayList<>();
                for (long x = 1; x <= 600; x++) {
                    expectedRows.add(new long[]{dayLo + (x - 1) * 60_000_000L, x, x % 5});
                }

                final TableToken tt = engine.verifyTableName("t");
                // Replace-range commits into the LAST partition: merge-append keeps the frame and index writers cached.
                for (int i = 0; i < 8; i++) {
                    final long lo = dayLo + (long) (i * 37) * 60_000_000L;
                    final long hi = lo + 20 * 60_000_000L;
                    expectedRows.removeIf(r -> r[0] >= lo && r[0] < hi);
                    try (WalWriter ww = engine.getWalWriter(tt)) {
                        // Exercise a pure-DROP replace-range (0 new rows, e unchanged) on iteration 4.
                        if (i != 4) {
                            for (int r = 0; r < 10; r++) {
                                final long ts = lo + r * 60_000_000L + 1;
                                final long v = 100_000L * (i + 1) + r;
                                final long keyIdx = (r + i) % 5;
                                final TableWriter.Row row = ww.newRow(ts);
                                row.putLong(1, v);
                                row.putSym(2, "k" + keyIdx);
                                row.append();
                                expectedRows.add(new long[]{ts, v, keyIdx});
                            }
                        }
                        ww.commitWithParams(lo, hi, WAL_DEDUP_MODE_REPLACE_RANGE);
                    }
                    drainWalQueue();
                    Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tt));
                    assertReusable(1);
                }

                expectedRows.sort(Comparator.comparingLong(r -> r[0]));
                try (TableWriter refWriter = getWriter("ref")) {
                    for (long[] r : expectedRows) {
                        final TableWriter.Row row = refWriter.newRow(r[0]);
                        row.putLong(1, r[1]);
                        row.putSym(2, "k" + r[2]);
                        row.append();
                    }
                    refWriter.commit();
                }

                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
                assertQuery("SELECT ts, v FROM t WHERE s = 'k0'")
                        .withBatchPlanContaining("Index Scan", "keys: s = 'k0'")
                        .assertsPlanContaining("Index");
                for (int k = 0; k < 5; k++) {
                    TestUtils.assertSqlCursors(
                            engine,
                            sqlExecutionContext,
                            "SELECT * FROM ref WHERE s = 'k" + k + "'",
                            "SELECT * FROM t WHERE s = 'k" + k + "'",
                            LOG
                    );
                    TestUtils.assertSqlCursors(
                            engine,
                            sqlExecutionContext,
                            "SELECT ts, v FROM ref WHERE s = 'k" + k + "'",
                            "SELECT ts, v FROM t WHERE s = 'k" + k + "'",
                            LOG
                    );
                    // lower() keeps the second query off the index, so it reads the column itself.
                    TestUtils.assertSqlCursors(
                            engine,
                            sqlExecutionContext,
                            "SELECT * FROM t WHERE lower(s) = 'k" + k + "'",
                            "SELECT * FROM t WHERE s = 'k" + k + "'",
                            LOG
                    );
                }
                execute("DROP TABLE t");
                execute("DROP TABLE ref");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testIndexedTableKeepsFramesAndStaysCorrect() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            for (String indexClause : new String[]{"POSTING", "POSTING INCLUDE (v)", "BITMAP"}) {
                final String ddl = " (ts TIMESTAMP, v LONG, s SYMBOL INDEX TYPE " + indexClause + ") TIMESTAMP(ts) PARTITION BY DAY";
                execute("CREATE TABLE t" + ddl + " WAL");
                execute("CREATE TABLE ref" + ddl + " BYPASS WAL");
                // The day is the LAST partition: cached merge-append frames own both data columns and index writers.
                final String base = "SELECT timestamp_sequence('" + DAY + "', 60_000_000L) ts, x v, 's' || (x % 7) s FROM long_sequence(1440)";
                execute("INSERT INTO t " + base);
                execute("INSERT INTO ref " + base);
                drainWalQueue();
                final TableToken tt = engine.verifyTableName("t");
                final String tableDir = Paths.get(root, tt.getDirName()).toString();
                final int sealThreshold = engine.getConfiguration().getPostingSealGenThreshold();
                // 24 consecutive O3 commits into the same partition: crosses the default 16-gen posting seal
                // threshold in place while keeping the partition frame and index writers cached.
                for (int i = 0; i < 24; i++) {
                    final int hour = 10 + (i / 2);
                    final int minute = (i % 2) * 20;
                    final String select = "SELECT timestamp_sequence('" + DAY + "T" + String.format("%02d:%02d", hour, minute) + ":30', 1_000_000L) ts, "
                            + (10_000 * (i + 1)) + " + x v, 's' || ((x + " + i + ") % 7) s FROM long_sequence(40)";
                    execute("INSERT INTO t " + select);
                    execute("INSERT INTO ref " + select);
                    drainWalQueue();
                    Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tt));
                    assertReusable(1);
                    if ("POSTING".equals(indexClause)) {
                        // Single plain POSTING column hits FrameImpl.sealPostingIndexes's sealCount == 1 fast path.
                        // Base commit creates gen 1 (s.pv.0); commit i adds gen i + 2, so commit i == sealThreshold - 1
                        // crosses > sealThreshold and rotates to a second .pv file.
                        final int expectedPvCount = i < sealThreshold - 1 ? 1 : 2;
                        Assert.assertEquals("unexpected .pv file count at commit " + i, expectedPvCount, listPostingValueFiles(tableDir, "s").size());
                    }
                }
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
                for (int k = 0; k < 7; k++) {
                    TestUtils.assertSqlCursors(
                            engine,
                            sqlExecutionContext,
                            "SELECT * FROM ref WHERE s = 's" + k + "'",
                            "SELECT * FROM t WHERE s = 's" + k + "'",
                            LOG
                    );
                    TestUtils.assertSqlCursors(
                            engine,
                            sqlExecutionContext,
                            "SELECT ts, v FROM ref WHERE s = 's" + k + "'",
                            "SELECT ts, v FROM t WHERE s = 's" + k + "'",
                            LOG
                    );
                }
                execute("DROP TABLE t");
                execute("DROP TABLE ref");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testIndexedTableAddDropIndexAndColumnTopUnderCachedFrame() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            execute("CREATE TABLE t (ts TIMESTAMP, v LONG, s SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE ref (ts TIMESTAMP, v LONG, s SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

            final String base = "SELECT timestamp_sequence('" + DAY + "T00:00:00', 60_000_000L) ts, x v, 's' || (x % 5) s FROM long_sequence(60)";
            execute("INSERT INTO t " + base);
            execute("INSERT INTO ref " + base);
            drainWalQueue();
            assertReusable(0);

            // Warm cache on the indexed partition.
            final String warm = "SELECT timestamp_sequence('" + DAY + "T01:00:00', 60_000_000L) ts, 1000 + x v, 's' || (x % 5) s FROM long_sequence(20)";
            execute("INSERT INTO t " + warm);
            execute("INSERT INTO ref " + warm);
            drainWalQueue();
            assertReusable(1);

            // Add a covering POSTING column after data already exists (non-zero column top).
            execute("ALTER TABLE t ADD COLUMN s2 SYMBOL");
            execute("ALTER TABLE t ALTER COLUMN s2 ADD INDEX TYPE POSTING INCLUDE (v)");
            execute("ALTER TABLE ref ADD COLUMN s2 SYMBOL");
            execute("ALTER TABLE ref ALTER COLUMN s2 ADD INDEX TYPE POSTING INCLUDE (v)");
            drainWalQueue();
            assertReusable(0);

            // Commit with NULLs only for s2: raises s2 column top without creating covering index files yet.
            final String nullsOnly = "SELECT timestamp_sequence('" + DAY + "T02:00:00', 60_000_000L) ts, 2000 + x v, 's' || (x % 5) s FROM long_sequence(10)";
            execute("INSERT INTO t (ts, v, s) " + nullsOnly);
            execute("INSERT INTO ref (ts, v, s) " + nullsOnly);
            drainWalQueue();
            assertReusable(1);

            // 20 commits with real values for s2: lazily opens covering writer, caches it, crosses 16-gen seal threshold.
            for (int i = 0; i < 20; i++) {
                final String sql = "SELECT timestamp_sequence('" + DAY + "T" + String.format("%02d:%02d", 3 + i / 2, (i % 2) * 20)
                        + ":00', 1_000_000L) ts, " + (3000 + i * 100) + " + x v, 's' || ((x + " + i + ") % 5) s, 'c' || ((x + " + i + ") % 4) s2 FROM long_sequence(15)";
                execute("INSERT INTO t (ts, v, s, s2) " + sql);
                execute("INSERT INTO ref (ts, v, s, s2) " + sql);
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
                assertReusable(1);
            }

            for (int k = 0; k < 4; k++) {
                TestUtils.assertSqlCursors(
                        engine,
                        sqlExecutionContext,
                        "SELECT ts, v, s2 FROM ref WHERE s2 = 'c" + k + "'",
                        "SELECT ts, v, s2 FROM t WHERE s2 = 'c" + k + "'",
                        LOG
                );
            }

            // DROP INDEX evicts cached frames; subsequent inserts recache cleanly.
            execute("ALTER TABLE t ALTER COLUMN s2 DROP INDEX");
            execute("ALTER TABLE ref ALTER COLUMN s2 DROP INDEX");
            drainWalQueue();
            assertReusable(0);

            final String afterDrop = "SELECT timestamp_sequence('" + DAY + "T15:00:00', 1_000_000L) ts, 9000 + x v, 's' || (x % 5) s, 'c' || (x % 4) s2 FROM long_sequence(10)";
            execute("INSERT INTO t (ts, v, s, s2) " + afterDrop);
            execute("INSERT INTO ref (ts, v, s, s2) " + afterDrop);
            drainWalQueue();
            assertReusable(1);

            // ADD INDEX evicts cached frames again; subsequent inserts recache with the new index.
            execute("ALTER TABLE t ALTER COLUMN s2 ADD INDEX");
            execute("ALTER TABLE ref ALTER COLUMN s2 ADD INDEX");
            drainWalQueue();
            assertReusable(0);

            final String afterAdd = "SELECT timestamp_sequence('" + DAY + "T16:00:00', 1_000_000L) ts, 10_000 + x v, 's' || (x % 5) s, 'c' || (x % 4) s2 FROM long_sequence(10)";
            execute("INSERT INTO t (ts, v, s, s2) " + afterAdd);
            execute("INSERT INTO ref (ts, v, s, s2) " + afterAdd);
            drainWalQueue();
            assertReusable(1);

            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
            for (int k = 0; k < 4; k++) {
                TestUtils.assertSqlCursors(
                        engine,
                        sqlExecutionContext,
                        "SELECT * FROM ref WHERE s2 = 'c" + k + "'",
                        "SELECT * FROM t WHERE s2 = 'c" + k + "'",
                        LOG
                );
            }
        });
    }

    @Test
    public void testFailedPlanOnIndexedTableEvictsAndResumeRecovers() throws Exception {
        final AtomicBoolean failAllocate = new AtomicBoolean();
        final DayFdTrackingFacade ff = new DayFdTrackingFacade() {
            @Override
            public boolean allocate(long fd, long size) {
                if (failAllocate.get()) {
                    return false;
                }
                return super.allocate(fd, size);
            }
        };
        assertMemoryLeak(ff, () -> {
            engine.resetFrameFactory();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            for (String indexClause : new String[]{"POSTING", "POSTING INCLUDE (v)", "BITMAP"}) {
                ff.clear();
                final String ddl = " (ts TIMESTAMP, v LONG, w VARCHAR, s SYMBOL INDEX TYPE " + indexClause + ") TIMESTAMP(ts) PARTITION BY DAY";
                execute("CREATE TABLE t" + ddl + " WAL");
                execute("CREATE TABLE ref" + ddl + " BYPASS WAL");

                final String base = "SELECT timestamp_sequence('" + DAY + "', 60_000_000L) ts, x v, 'a' || x w, 's' || (x % 3) s FROM long_sequence(1440)"
                        + " UNION ALL SELECT '2024-01-02T00:00:00'::TIMESTAMP ts, 0L v, 'z' w, 's0' s FROM long_sequence(1)";
                insertBoth(base);
                insertBoth(batch("T12:00:30", 10_000, 10));
                insertBoth(batch("T06:00:30", 20_000, 10));
                assertReusable(1);

                final TableToken token = engine.verifyTableName("t");
                Assert.assertTrue("expected cached partition files to be open before failure (" + indexClause + ")", ff.countForTable(token) > 0);

                execute("INSERT INTO t (ts, v, w, s) " + batch("T18:00:30", 30_000, 10_000));
                failAllocate.set(true);
                drainWalQueue();
                failAllocate.set(false);
                Assert.assertTrue("a failed allocation did not suspend the table", engine.getTableSequencerAPI().isSuspended(token));
                engine.releaseAllReaders();
                ff.assertNoOpenFiles(token, "leaked partition fds after failed allocation (" + indexClause + ")");
                assertReusable(0);

                execute("ALTER TABLE t RESUME WAL");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
                execute("INSERT INTO ref (ts, v, w, s) " + batch("T18:00:30", 30_000, 10_000));
                assertReusable(1);

                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
                for (int k = 0; k < 3; k++) {
                    TestUtils.assertSqlCursors(
                            engine,
                            sqlExecutionContext,
                            "SELECT ts, v, w, s FROM ref WHERE s = 's" + k + "'",
                            "SELECT ts, v, w, s FROM t WHERE s = 's" + k + "'",
                            LOG
                    );
                }

                execute("DROP TABLE t");
                execute("DROP TABLE ref");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testDropIndexReleasesCachedFrames() throws Exception {
        final DayFdTrackingFacade ff = new DayFdTrackingFacade();
        assertMemoryLeak(ff, () -> {
            engine.resetFrameFactory();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            for (String indexClause : new String[]{"BITMAP", "POSTING", "POSTING INCLUDE (v)"}) {
                ff.clear();
                execute("CREATE TABLE t (ts TIMESTAMP, v LONG, s SYMBOL INDEX TYPE " + indexClause + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO t SELECT timestamp_sequence('" + DAY + "T00:00:00', 60_000_000L) ts, x v, 's' || (x % 5) s FROM long_sequence(60)");
                drainWalQueue();
                // Second commit populates the merge-append frame cache with both data columns and index writers.
                execute("INSERT INTO t SELECT timestamp_sequence('" + DAY + "T01:00:00', 60_000_000L) ts, 1000 + x v, 's' || (x % 5) s FROM long_sequence(20)");
                drainWalQueue();
                assertReusable(1);
                Assert.assertTrue("expected cached partition files to be open before DROP INDEX (" + indexClause + ")", ff.openDayFiles.size() > 0);

                // DROP INDEX must immediately evict cached frames and close all partition file handles
                // without closing the pooled TableWriter or running a follow-up insert.
                execute("ALTER TABLE t ALTER COLUMN s DROP INDEX");
                drainWalQueue();
                engine.releaseAllReaders();
                ff.assertNoOpenFiles("cached partition files left open after DROP INDEX (" + indexClause + ")");
                assertReusable(0);

                execute("DROP TABLE t");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testMultiColumnPlainPostingParallelSealAndReaderPinPurge() throws Exception {
        assertMemoryLeak(() -> {
            final int sealThreshold = 6;
            setCurrentMicros(1_000_000L);
            // Disable adaptive durable epoch pinning so only pinnedReader holds the scoreboard pin.
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_POSTING_SEAL_GEN_THRESHOLD, sealThreshold);
            node1.setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_RETRY_DELAY, 1);

            final String ddl = " (ts TIMESTAMP, v LONG, s1 SYMBOL INDEX TYPE POSTING, s2 SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY";
            execute("CREATE TABLE t" + ddl + " WAL");
            execute("CREATE TABLE ref" + ddl + " BYPASS WAL");

            // Gen 1: initial partition creation.
            final String base = "SELECT timestamp_sequence('" + DAY + "T00:00:00', 60_000_000L) ts, x v, 'a' || (x % 5) s1, 'b' || (x % 4) s2 FROM long_sequence(60)";
            execute("INSERT INTO t " + base);
            execute("INSERT INTO ref " + base);
            drainWalQueue();

            // Gen 2: warm cache so both plain POSTING columns stay kept open in the cached frame.
            final String warm = "SELECT timestamp_sequence('" + DAY + "T01:00:00', 60_000_000L) ts, 1000 + x v, 'a' || (x % 5) s1, 'b' || (x % 4) s2 FROM long_sequence(20)";
            execute("INSERT INTO t " + warm);
            execute("INSERT INTO ref " + warm);
            drainWalQueue();
            assertReusable(1);

            final TableToken tt = engine.verifyTableName("t");
            final String tableDir = Paths.get(root, tt.getDirName()).toString();
            Assert.assertEquals(1, listPostingValueFiles(tableDir, "s1").size());
            Assert.assertEquals(1, listPostingValueFiles(tableDir, "s2").size());
            final int s1ColIdx;
            final int s2ColIdx;

            try (PostingSealPurgeJob purgeJob = new PostingSealPurgeJob(engine)) {
                // Pin a reader BEFORE crossing the posting seal threshold.
                try (TableReader pinnedReader = engine.getReader(tt)) {
                    Assert.assertEquals(80L, pinnedReader.size());
                    s1ColIdx = pinnedReader.getMetadata().getColumnIndex("s1");
                    s2ColIdx = pinnedReader.getMetadata().getColumnIndex("s2");

                    // Commits bringing genCount from 3 up to sealThreshold: neither column may seal yet.
                    final int commitsToBoundary = sealThreshold - 2;
                    for (int i = 0; i < commitsToBoundary; i++) {
                        final int hour = 2 + (i / 2);
                        final int minute = (i % 2) * 20;
                        final String select = "SELECT timestamp_sequence('" + DAY + "T" + String.format("%02d:%02d", hour, minute)
                                + ":30', 1_000_000L) ts, " + (10_000 * (i + 1)) + " + x v, 'a' || ((x + " + i
                                + ") % 5) s1, 'b' || ((x + " + i + ") % 4) s2 FROM long_sequence(20)";
                        execute("INSERT INTO t " + select);
                        execute("INSERT INTO ref " + select);
                        drainWalQueue();
                        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tt));
                        assertReusable(1);
                        Assert.assertEquals("s1 sealed before crossing threshold at step " + i, 1, listPostingValueFiles(tableDir, "s1").size());
                        Assert.assertEquals("s2 sealed before crossing threshold at step " + i, 1, listPostingValueFiles(tableDir, "s2").size());
                    }

                    // Commit sealThreshold + 1: both s1 and s2 cross threshold together, exercising
                    // FrameImpl.sealPostingIndexes's parallel column-task dispatch.
                    final String crossThreshold = "SELECT timestamp_sequence('" + DAY + "T08:00:30', 1_000_000L) ts, "
                            + "100_000 + x v, 'a' || (x % 5) s1, 'b' || (x % 4) s2 FROM long_sequence(20)";
                    execute("INSERT INTO t " + crossThreshold);
                    execute("INSERT INTO ref " + crossThreshold);
                    drainWalQueue();
                    Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tt));
                    assertReusable(1);

                    // Both columns must have sealed on disk into a second .pv.{sealTxn} file on this exact commit.
                    final List<String> s1PvBeforeUnpin = listPostingValueFiles(tableDir, "s1");
                    final List<String> s2PvBeforeUnpin = listPostingValueFiles(tableDir, "s2");
                    Assert.assertEquals("expected s1 to seal into a new .pv file at threshold + 1: " + s1PvBeforeUnpin, 2, s1PvBeforeUnpin.size());
                    Assert.assertEquals("expected s2 to seal into a new .pv file at threshold + 1: " + s2PvBeforeUnpin, 2, s2PvBeforeUnpin.size());

                    // Running PostingSealPurgeJob while the reader is pinned must NOT delete the pinned .pv files.
                    purgeJob.run();
                    setCurrentMicros(10_000_000L);
                    purgeJob.run();
                    Assert.assertEquals("pinned s1 .pv files must stay on disk while reader is open", s1PvBeforeUnpin, listPostingValueFiles(tableDir, "s1"));
                    Assert.assertEquals("pinned s2 .pv files must stay on disk while reader is open", s2PvBeforeUnpin, listPostingValueFiles(tableDir, "s2"));

                    // The pinned reader must still return exact pre-seal indexed counts for every key of s1 and s2.
                    pinnedReader.openPartition(0);
                    final IndexReader s1Index = pinnedReader.getIndexReader(0, s1ColIdx, IndexReader.DIR_FORWARD);
                    for (int k = 0; k < 5; k++) {
                        final int symKey = pinnedReader.getSymbolMapReader(s1ColIdx).keyOf("a" + k);
                        Assert.assertTrue(symKey >= 0);
                        Assert.assertEquals("pinned s1 key a" + k, 16, countIndexRows(s1Index, TableUtils.toIndexKey(symKey), 80L));
                    }
                    final IndexReader s2Index = pinnedReader.getIndexReader(0, s2ColIdx, IndexReader.DIR_FORWARD);
                    for (int k = 0; k < 4; k++) {
                        final int symKey = pinnedReader.getSymbolMapReader(s2ColIdx).keyOf("b" + k);
                        Assert.assertTrue(symKey >= 0);
                        Assert.assertEquals("pinned s2 key b" + k, 20, countIndexRows(s2Index, TableUtils.toIndexKey(symKey), 80L));
                    }
                }

                // After releasing the pinned reader and advancing clock past retry delay, superseded .pv files purge.
                engine.releaseAllReaders();
                setCurrentMicros(100_000_000L);
                for (int i = 0; i < 4; i++) {
                    purgeJob.run();
                }
                final List<String> s1PvAfterPurge = listPostingValueFiles(tableDir, "s1");
                final List<String> s2PvAfterPurge = listPostingValueFiles(tableDir, "s2");
                Assert.assertEquals("expected superseded s1 .pv files to be purged: " + s1PvAfterPurge, 1, s1PvAfterPurge.size());
                Assert.assertEquals("expected superseded s2 .pv files to be purged: " + s2PvAfterPurge, 1, s2PvAfterPurge.size());
            }

            // Verify full scan and indexed queries on both s1 and s2 match the BYPASS WAL reference table.
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
            for (int k = 0; k < 5; k++) {
                TestUtils.assertSqlCursors(
                        engine,
                        sqlExecutionContext,
                        "SELECT * FROM ref WHERE s1 = 'a" + k + "'",
                        "SELECT * FROM t WHERE s1 = 'a" + k + "'",
                        LOG
                );
            }
            for (int k = 0; k < 4; k++) {
                TestUtils.assertSqlCursors(
                        engine,
                        sqlExecutionContext,
                        "SELECT * FROM ref WHERE s2 = 'b" + k + "'",
                        "SELECT * FROM t WHERE s2 = 'b" + k + "'",
                        LOG
                );
            }
        });
    }

    @Test
    public void testCoveringPublishIoErrorEvictsAndResumeRecovers() throws Exception {
        final AtomicBoolean armed = new AtomicBoolean();
        final AtomicBoolean faultTriggered = new AtomicBoolean();
        final String[] failFileSuffix = new String[1];
        final DayFdTrackingFacade ff = new DayFdTrackingFacade() {
            @Override
            public long openRO(LPSZ name) {
                final String targetSuffix = failFileSuffix[0];
                if (armed.get()
                        && targetSuffix != null
                        && Utf8s.containsAscii(name, Files.SEPARATOR + DAY)
                        && Utf8s.endsWithAscii(name, targetSuffix)) {
                    faultTriggered.set(true);
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            engine.resetFrameFactory();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            // Test both fault points while a covering PostingIndexWriter is cached in FrameImpl:
            // 1. Failing openRO on s.d inside publishCoveredIndexesForAppend before indexWriter.add().
            // 2. Failing openRO on v.d inside indexWriter.commit() when reading covered column values.
            for (String targetFile : new String[]{Files.SEPARATOR + "s.d", Files.SEPARATOR + "v.d"}) {
                ff.clear();
                failFileSuffix[0] = targetFile;
                faultTriggered.set(false);
                armed.set(false);

                final String ddl = " (ts TIMESTAMP, v LONG, s SYMBOL INDEX TYPE POSTING INCLUDE (v)) TIMESTAMP(ts) PARTITION BY DAY";
                execute("CREATE TABLE t" + ddl + " WAL");
                execute("CREATE TABLE ref" + ddl + " BYPASS WAL");

                final String base = "SELECT timestamp_sequence('" + DAY + "T00:00:00', 60_000_000L) ts, x v, 's' || (x % 5) s FROM long_sequence(60)";
                execute("INSERT INTO t " + base);
                execute("INSERT INTO ref " + base);
                drainWalQueue();

                // Warm cache so FrameImpl caches both data columns and the covering PostingIndexWriter for s.
                final String warm = "SELECT timestamp_sequence('" + DAY + "T01:00:00', 60_000_000L) ts, 1000 + x v, 's' || (x % 5) s FROM long_sequence(20)";
                execute("INSERT INTO t " + warm);
                execute("INSERT INTO ref " + warm);
                drainWalQueue();
                assertReusable(1);

                final TableToken token = engine.verifyTableName("t");
                Assert.assertTrue("expected cached partition files to be open before failure", ff.countForTable(token) > 0);
                final String failingBatch = "SELECT timestamp_sequence('" + DAY + "T02:00:00', 60_000_000L) ts, 2000 + x v, 's' || (x % 5) s FROM long_sequence(30)";
                execute("INSERT INTO t " + failingBatch);

                // Arm fault only for WAL apply so the cached covering writer trips inside publishCoveredIndexesForAppend.
                armed.set(true);
                drainWalQueue();
                armed.set(false);

                Assert.assertTrue("expected I/O fault on " + targetFile + " to trigger", faultTriggered.get());
                Assert.assertTrue("I/O fault on " + targetFile + " must suspend the table", engine.getTableSequencerAPI().isSuspended(token));
                engine.releaseAllReaders();
                ff.assertNoOpenFiles(token, "leaked fd for table t after failed covering publish (" + targetFile + ")");
                assertReusable(0);

                // Recover cleanly via RESUME WAL and verify full scan + covering index queries match ref.
                execute("ALTER TABLE t RESUME WAL");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
                execute("INSERT INTO ref " + failingBatch);
                // When the fault hit inside commit() (v.d), the failed attempt left a partial indexed tail,
                // so recovery detects hasStaleIndexedTail and delegates to the full-reseal sweep (evicting cache
                // for exclusive ownership). When the fault hit before add() (s.d), recovery caches immediately.
                assertReusable(targetFile.endsWith("s.d") ? 1 : 0);

                // Run one more commit on the recovered table to confirm steady-state cache reuse in both cases.
                final String followUp = "SELECT timestamp_sequence('" + DAY + "T03:00:00', 60_000_000L) ts, 3000 + x v, 's' || (x % 5) s FROM long_sequence(15)";
                execute("INSERT INTO t " + followUp);
                execute("INSERT INTO ref " + followUp);
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
                assertReusable(1);

                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
                for (int k = 0; k < 5; k++) {
                    TestUtils.assertSqlCursors(
                            engine,
                            sqlExecutionContext,
                            "SELECT ts, v FROM ref WHERE s = 's" + k + "'",
                            "SELECT ts, v FROM t WHERE s = 's" + k + "'",
                            LOG
                    );
                    TestUtils.assertSqlCursors(
                            engine,
                            sqlExecutionContext,
                            "SELECT * FROM ref WHERE s = 's" + k + "'",
                            "SELECT * FROM t WHERE s = 's" + k + "'",
                            LOG
                    );
                }

                execute("DROP TABLE t");
                execute("DROP TABLE ref");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testAdaptiveEpochOffLinuxSyncsCachedIndexWritersAndHandlesMsyncFailure() throws Exception {
        final AtomicBoolean armed = new AtomicBoolean();
        final AtomicBoolean failMsync = new AtomicBoolean();
        final AtomicBoolean faultTriggered = new AtomicBoolean();
        final String[] activeTableDir = new String[1];
        final ConcurrentHashMap<String, AtomicInteger> msyncedFiles = new ConcurrentHashMap<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean isSyncfsFileSystemWide() {
                return false;
            }

            @Override
            public void msync(long addr, long len, boolean async) {
                final String path = Files.findPathOfMapping(addr);
                final String tableDir = activeTableDir[0];
                final String indexFile = matchPartitionIndexFile(path, tableDir);
                if (!async && indexFile != null) {
                    if (failMsync.get()) {
                        faultTriggered.set(true);
                        throw CairoException.dataSyncFailureOfMapping(this, addr, 5, "msync", "injected index msync failure");
                    }
                    if (armed.get()) {
                        msyncedFiles.computeIfAbsent(indexFile, k -> new AtomicInteger()).incrementAndGet();
                    }
                }
                super.msync(addr, len, async);
            }
        };
        assertMemoryLeak(ff, () -> {
            engine.resetFrameFactory();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            // High thresholds so WAL commits stay lazy and never advance an epoch on their own.
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, "10000");
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, "600000");
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "true");

            for (String indexClause : new String[]{"BITMAP", "POSTING", "POSTING INCLUDE (v)"}) {
                final String ddl = " (ts TIMESTAMP, v LONG, s SYMBOL INDEX TYPE " + indexClause + ") TIMESTAMP(ts) PARTITION BY DAY";
                execute("CREATE TABLE t" + ddl + " WAL");
                execute("CREATE TABLE ref" + ddl + " BYPASS WAL");
                final TableToken token = engine.verifyTableName("t");
                activeTableDir[0] = token.getDirName();

                // Populate partition and warm cache while writer stays open.
                final String base = "SELECT timestamp_sequence('" + DAY + "T00:00:00', 60_000_000L) ts, x v, 's' || (x % 5) s FROM long_sequence(60)";
                execute("INSERT INTO t " + base);
                execute("INSERT INTO ref " + base);
                drainWalQueue();

                final String warm = "SELECT timestamp_sequence('" + DAY + "T01:00:00', 60_000_000L) ts, 1000 + x v, 's' || (x % 5) s FROM long_sequence(10)";
                execute("INSERT INTO t " + warm);
                execute("INSERT INTO ref " + warm);
                drainWalQueue();
                assertReusable(1);

                // Under ADAPTIVE, a merge-append commit writes lazily without calling msync on cached index files.
                msyncedFiles.clear();
                armed.set(true);
                final String lazyCommit = "SELECT timestamp_sequence('" + DAY + "T02:00:00', 60_000_000L) ts, 2000 + x v, 's' || (x % 5) s FROM long_sequence(15)";
                execute("INSERT INTO t " + lazyCommit);
                drainWalQueue();
                armed.set(false);
                execute("INSERT INTO ref " + lazyCommit);
                Assert.assertTrue("ADAPTIVE commit must not msync cached index files: " + msyncedFiles, msyncedFiles.isEmpty());
                assertReusable(1);

                // Now advance the adaptive durable epoch explicitly (no commit in flight) while frames and their
                // index writers stay cached in CompositeFrameCache. Every recorded msync comes strictly from the epoch.
                msyncedFiles.clear();
                armed.set(true);
                try (TableWriter writer = getWriter("t")) {
                    writer.advanceDurableEpoch(engine.getConfiguration().getMicrosecondClock().getTicks() / 1000L);
                } finally {
                    armed.set(false);
                }

                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
                assertReusable(1);
                if ("BITMAP".equals(indexClause)) {
                    Assert.assertTrue("expected msync on .k file: " + msyncedFiles, hasKeyWithPrefix(msyncedFiles, "s.k"));
                    Assert.assertTrue("expected msync on .v file: " + msyncedFiles, hasKeyWithPrefix(msyncedFiles, "s.v"));
                } else {
                    Assert.assertTrue("expected msync on .pk file: " + msyncedFiles, hasKeyWithPrefix(msyncedFiles, "s.pk"));
                    Assert.assertTrue("expected msync on .pv file: " + msyncedFiles, hasKeyWithPrefix(msyncedFiles, "s.pv"));
                    if (indexClause.contains("INCLUDE")) {
                        Assert.assertTrue("expected msync on covering .pc file: " + msyncedFiles, hasKeyWithPrefix(msyncedFiles, "s.pc"));
                    }
                }
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
                for (int k = 0; k < 5; k++) {
                    TestUtils.assertSqlCursors(
                            engine,
                            sqlExecutionContext,
                            "SELECT ts, v FROM ref WHERE s = 's" + k + "'",
                            "SELECT ts, v FROM t WHERE s = 's" + k + "'",
                            LOG
                    );
                }

                // Commit another lazy batch cleanly so the writer owes a durable epoch while the frame stays cached,
                // then arm the msync fault ONLY for the close-time durable epoch flush (zero commit code runs).
                final String failBatch = "SELECT timestamp_sequence('" + DAY + "T03:00:00', 60_000_000L) ts, 3000 + x v, 's' || (x % 5) s FROM long_sequence(15)";
                execute("INSERT INTO t " + failBatch);
                drainWalQueue();
                assertReusable(1);

                faultTriggered.set(false);
                failMsync.set(true);
                try {
                    engine.releaseAllWriters();
                } catch (Throwable ignored) {
                    // Fatal data sync error propagates from compositeFrameCache.syncMapped().
                } finally {
                    failMsync.set(false);
                }
                Assert.assertTrue("expected msync failure on cached index writer (" + indexClause + ")", faultTriggered.get());
                Assert.assertTrue("expected durability failure flag after msync error (" + indexClause + ")", engine.isDurabilityFailed());

                engine.releaseAllWriters();
                engine.resetDurabilityFailure();
                execute("DROP TABLE t");
                execute("DROP TABLE ref");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testCoveringPublishFatalSyncAbandonsCachedWritersWithoutLeak() throws Exception {
        final AtomicBoolean failMsync = new AtomicBoolean();
        final AtomicBoolean faultTriggered = new AtomicBoolean();
        final String[] activeTableDir = new String[1];
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public void msync(long addr, long len, boolean async) {
                final String path = Files.findPathOfMapping(addr);
                if (!async && failMsync.get() && path != null && activeTableDir[0] != null
                        && path.contains(activeTableDir[0])
                        && path.contains(Files.SEPARATOR + DAY)
                        && path.endsWith(Files.SEPARATOR + "s2.pk")) {
                    faultTriggered.set(true);
                    throw CairoException.dataSyncFailureOfMapping(this, addr, 5, "msync", "injected covering pk msync failure");
                }
                super.msync(addr, len, async);
            }
        };
        assertMemoryLeak(ff, () -> {
            engine.resetFrameFactory();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");

            final String ddl = " (ts TIMESTAMP, v LONG, s1 SYMBOL INDEX TYPE POSTING INCLUDE (v), s2 SYMBOL INDEX TYPE POSTING INCLUDE (v)) TIMESTAMP(ts) PARTITION BY DAY";
            execute("CREATE TABLE t" + ddl + " WAL");
            final TableToken token = engine.verifyTableName("t");
            activeTableDir[0] = token.getDirName();

            execute("INSERT INTO t SELECT timestamp_sequence('" + DAY + "T00:00:00', 60_000_000L) ts, x v, 'a' || (x % 3) s1, 'b' || (x % 3) s2 FROM long_sequence(60)");
            drainWalQueue();
            execute("INSERT INTO t SELECT timestamp_sequence('" + DAY + "T01:00:00', 60_000_000L) ts, 1000 + x v, 'a' || (x % 3) s1, 'b' || (x % 3) s2 FROM long_sequence(15)");
            drainWalQueue();
            assertReusable(1);

            // s1 publishes cleanly and stays cached; s2 fails with fatal msync inside publishCoveredIndexesForAppend,
            // abandoning s2 via isAbandonOnFailure and abandoning s1 via FrameImpl.resetReservation(false).
            execute("INSERT INTO t SELECT timestamp_sequence('" + DAY + "T02:00:00', 60_000_000L) ts, 2000 + x v, 'a' || (x % 3) s1, 'b' || (x % 3) s2 FROM long_sequence(15)");
            failMsync.set(true);
            try {
                drainWalQueue();
            } catch (Throwable ignored) {
                // Fatal data sync error propagates.
            } finally {
                failMsync.set(false);
            }
            Assert.assertTrue("expected fatal msync failure on s2.pk", faultTriggered.get());
            Assert.assertTrue("expected durability failure after covering pk msync error", engine.isDurabilityFailed());

            engine.releaseAllWriters();
            engine.resetDurabilityFailure();
            execute("DROP TABLE t");
            drainWalQueue();
        });
    }

    @Test
    public void testCachedIndexedColumnAppendNullsMatchesReference() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "8K");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, "16");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_MIN_SIZE, "1");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO, "0.15");
            for (String indexClause : new String[]{"POSTING", "BITMAP"}) {
                // Build a 2-piece composite partition (T00, T02) before adding the indexed column so its
                // column top sits above both pieces. Inserting real values between them (T01) creates a
                // 3-piece partition (T00 < colTop, T01 with values, T02 < colTop). A follow-up merge into
                // T01 breaches the dead-row threshold so assembleFreshPartitionVersion rewrites in timestamp
                // order: T00 takes addTop, T01 writes indexed values, and T02 hits appendNulls.
                final String baseDdl = " (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY";
                execute("CREATE TABLE t" + baseDdl + " WAL");
                execute("CREATE TABLE ref" + baseDdl + " BYPASS WAL");

                final String latePiece = "SELECT timestamp_sequence('" + DAY + "T02:00:00', 10_000_000L) ts, 2000 + x v FROM long_sequence(200)";
                execute("INSERT INTO t " + latePiece);
                execute("INSERT INTO ref " + latePiece);
                drainWalQueue();

                final String earlyPiece = "SELECT timestamp_sequence('" + DAY + "T00:00:00', 10_000_000L) ts, x v FROM long_sequence(200)";
                execute("INSERT INTO t " + earlyPiece);
                execute("INSERT INTO ref " + earlyPiece);
                drainWalQueue();

                execute("ALTER TABLE t ADD COLUMN s_null SYMBOL INDEX TYPE " + indexClause);
                execute("ALTER TABLE ref ADD COLUMN s_null SYMBOL INDEX TYPE " + indexClause);
                drainWalQueue();

                final String midPiece = "SELECT timestamp_sequence('" + DAY + "T01:00:00', 10_000_000L) ts, 1000 + x v, 'k' || (x % 4) s_null FROM long_sequence(150)";
                execute("INSERT INTO t (ts, v, s_null) " + midPiece);
                execute("INSERT INTO ref (ts, v, s_null) " + midPiece);
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));

                // Merge across all of T01 pushes dead rows past 15% and triggers fresh-partition rewrite through appendNulls.
                final String triggerRewrite = "SELECT timestamp_sequence('" + DAY + "T01:00:05', 10_000_000L) ts, 1500 + x v, 'k' || (x % 4) s_null FROM long_sequence(150)";
                execute("INSERT INTO t (ts, v, s_null) " + triggerRewrite);
                execute("INSERT INTO ref (ts, v, s_null) " + triggerRewrite);
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));

                // Follow-up commits warm the cache and append both real values and NULLs on the cached column.
                final String warm = "SELECT timestamp_sequence('" + DAY + "T03:00:00', 10_000_000L) ts, 3000 + x v, 'k' || (x % 4) s_null FROM long_sequence(20)";
                execute("INSERT INTO t (ts, v, s_null) " + warm);
                execute("INSERT INTO ref (ts, v, s_null) " + warm);
                drainWalQueue();
                assertReusable(1);

                final String omitNulls = "SELECT timestamp_sequence('" + DAY + "T04:00:00', 10_000_000L) ts, 4000 + x v FROM long_sequence(25)";
                execute("INSERT INTO t (ts, v) " + omitNulls);
                execute("INSERT INTO ref (ts, v) " + omitNulls);
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
                assertReusable(1);

                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM ref WHERE s_null IS NULL", "SELECT * FROM t WHERE s_null IS NULL", LOG);
                for (int k = 0; k < 4; k++) {
                    TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM ref WHERE s_null = 'k" + k + "'", "SELECT * FROM t WHERE s_null = 'k" + k + "'", LOG);
                }

                execute("DROP TABLE t");
                execute("DROP TABLE ref");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testCoveringIndexWithCacheDisabledWritesAndQueriesCorrectly() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "0");
            node1.setProperty(PropertyKey.CAIRO_POSTING_SEAL_GEN_THRESHOLD, "4");

            final String ddl = " (ts TIMESTAMP, v LONG, s SYMBOL INDEX TYPE POSTING INCLUDE (v)) TIMESTAMP(ts) PARTITION BY DAY";
            execute("CREATE TABLE t" + ddl + " WAL");
            execute("CREATE TABLE ref" + ddl + " BYPASS WAL");

            final String base = "SELECT timestamp_sequence('" + DAY + "T00:00:00', 60_000_000L) ts, x v, 's' || (x % 5) s FROM long_sequence(60)";
            execute("INSERT INTO t " + base);
            execute("INSERT INTO ref " + base);
            drainWalQueue();

            for (int i = 0; i < 6; i++) {
                final String batchSql = "SELECT timestamp_sequence('" + DAY + "T0" + (i + 1) + ":00:30', 1_000_000L) ts, "
                        + ((i + 1) * 1000) + " + x v, 's' || ((x + " + i + ") % 5) s FROM long_sequence(20)";
                execute("INSERT INTO t " + batchSql);
                execute("INSERT INTO ref " + batchSql);
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
            }

            try (TableWriter writer = getWriter("t")) {
                Assert.assertNull(writer.getCompositeFrameCache());
            }
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
            for (int k = 0; k < 5; k++) {
                TestUtils.assertSqlCursors(
                        engine,
                        sqlExecutionContext,
                        "SELECT ts, v FROM ref WHERE s = 's" + k + "'",
                        "SELECT ts, v FROM t WHERE s = 's" + k + "'",
                        LOG
                );
            }
        });
    }

    @Test
    public void testFullyReplacedPartitionEvictsIndexedFrameAndDropsDay() throws Exception {
        final DayFdTrackingFacade ff = new DayFdTrackingFacade();
        assertMemoryLeak(ff, () -> {
            engine.resetFrameFactory();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");

            final String ddl = " (ts TIMESTAMP, v LONG, s1 SYMBOL INDEX TYPE POSTING, s2 SYMBOL INDEX TYPE POSTING INCLUDE (v)) TIMESTAMP(ts) PARTITION BY DAY";
            execute("CREATE TABLE t" + ddl + " WAL");
            execute("CREATE TABLE ref" + ddl + " BYPASS WAL");

            final String base = "SELECT timestamp_sequence('" + DAY + "T00:00:00', 60_000_000L) ts, x v, 'a' || (x % 4) s1, 'b' || (x % 3) s2 FROM long_sequence(60)"
                    + " UNION ALL SELECT timestamp_sequence('2024-01-02T00:00:00', 60_000_000L) ts, 10_000 + x v, 'a' || (x % 4) s1, 'b' || (x % 3) s2 FROM long_sequence(30)";
            execute("INSERT INTO t " + base);
            execute("INSERT INTO ref " + base);
            drainWalQueue();

            // Warm cache on DAY with both plain and covering POSTING indexes open.
            final String warm = "SELECT timestamp_sequence('" + DAY + "T01:00:00', 60_000_000L) ts, 1000 + x v, 'a' || (x % 4) s1, 'b' || (x % 3) s2 FROM long_sequence(20)";
            execute("INSERT INTO t " + warm);
            execute("INSERT INTO ref " + warm);
            drainWalQueue();
            assertReusable(1);

            final TableToken token = engine.verifyTableName("t");
            Assert.assertTrue("expected cached partition files to be open before full replace", ff.countForTable(token) > 0);

            // Empty replace-range covering the entire DAY wipes every piece (piecesOut.size() == 0).
            final long dayLo = MicrosTimestampDriver.floor(DAY + "T00:00:00.000000Z");
            final long dayHi = MicrosTimestampDriver.floor("2024-01-02T00:00:00.000000Z");
            try (WalWriter ww = engine.getWalWriter(token)) {
                ww.commitWithParams(dayLo, dayHi, WAL_DEDUP_MODE_REPLACE_RANGE);
            }
            drainWalQueue();
            execute("ALTER TABLE ref DROP PARTITION LIST '" + DAY + "'");

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            engine.releaseAllReaders();
            ff.assertNoOpenFiles(token, "dropped partition files left open after full replace-range");
            assertReusable(0);

            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
            for (int k = 0; k < 4; k++) {
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM ref WHERE s1 = 'a" + k + "'", "SELECT * FROM t WHERE s1 = 'a" + k + "'", LOG);
            }
            for (int k = 0; k < 3; k++) {
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT ts, v FROM ref WHERE s2 = 'b" + k + "'", "SELECT ts, v FROM t WHERE s2 = 'b" + k + "'", LOG);
            }
        });
    }

    @Test
    public void testParallelPostingSealIoErrorEvictsAndResumeRecovers() throws Exception {
        final AtomicBoolean armed = new AtomicBoolean();
        final AtomicBoolean faultTriggered = new AtomicBoolean();
        final DayFdTrackingFacade ff = new DayFdTrackingFacade() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (armed.get()
                        && Utf8s.containsAscii(name, Files.SEPARATOR + DAY)
                        && Utf8s.containsAscii(name, ".pv.")) {
                    faultTriggered.set(true);
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            engine.resetFrameFactory();
            final int sealThreshold = 4;
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_POSTING_SEAL_GEN_THRESHOLD, sealThreshold);

            final String ddl = " (ts TIMESTAMP, v LONG, s1 SYMBOL INDEX TYPE POSTING, s2 SYMBOL INDEX TYPE POSTING, s3 SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY";
            execute("CREATE TABLE t" + ddl + " WAL");
            execute("CREATE TABLE ref" + ddl + " BYPASS WAL");

            // Gen 1..4: warm cache right up to sealThreshold without sealing yet.
            for (int i = 0; i < sealThreshold; i++) {
                final String sql = "SELECT timestamp_sequence('" + DAY + "T0" + i + ":00:00', 60_000_000L) ts, "
                        + (i * 1000) + " + x v, 'a' || ((x + " + i + ") % 4) s1, 'b' || ((x + " + i + ") % 3) s2, 'c' || ((x + " + i + ") % 5) s3 FROM long_sequence(20)";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
            }
            assertReusable(1);

            final TableToken token = engine.verifyTableName("t");
            Assert.assertTrue("expected cached partition files to be open before seal failure", ff.countForTable(token) > 0);

            // Gen 5 crosses threshold across s1, s2, s3 in parallel; failing .pv. openRW trips cthSealPostingColumn
            // onError + errorCount > 0 early return on sibling columns.
            final String sealBatch = "SELECT timestamp_sequence('" + DAY + "T05:00:00', 60_000_000L) ts, "
                    + "5000 + x v, 'a' || (x % 4) s1, 'b' || (x % 3) s2, 'c' || (x % 5) s3 FROM long_sequence(20)";
            execute("INSERT INTO t " + sealBatch);
            armed.set(true);
            drainWalQueue();
            armed.set(false);

            Assert.assertTrue("expected parallel posting seal I/O fault to trigger", faultTriggered.get());
            Assert.assertTrue("failed parallel posting seal must suspend the table", engine.getTableSequencerAPI().isSuspended(token));
            engine.releaseAllReaders();
            ff.assertNoOpenFiles(token, "leaked partition fds after failed parallel posting seal");
            assertReusable(0);

            execute("ALTER TABLE t RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            execute("INSERT INTO ref " + sealBatch);

            // Follow-up commit confirms steady-state cache reuse after recovery.
            final String followUp = "SELECT timestamp_sequence('" + DAY + "T06:00:00', 60_000_000L) ts, "
                    + "6000 + x v, 'a' || (x % 4) s1, 'b' || (x % 3) s2, 'c' || (x % 5) s3 FROM long_sequence(15)";
            execute("INSERT INTO t " + followUp);
            execute("INSERT INTO ref " + followUp);
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertReusable(1);

            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
            for (int k = 0; k < 4; k++) {
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM ref WHERE s1 = 'a" + k + "'", "SELECT * FROM t WHERE s1 = 'a" + k + "'", LOG);
            }
            for (int k = 0; k < 3; k++) {
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM ref WHERE s2 = 'b" + k + "'", "SELECT * FROM t WHERE s2 = 'b" + k + "'", LOG);
            }
            for (int k = 0; k < 5; k++) {
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM ref WHERE s3 = 'c" + k + "'", "SELECT * FROM t WHERE s3 = 'c" + k + "'", LOG);
            }
        });
    }

    @Test
    public void testDroppedPartitionReleasesCachedFrames() throws Exception {
        assertRemovedPartitionReleasesCachedFrames("ALTER TABLE t DROP PARTITION LIST '" + DAY + "'");
    }

    @Test
    public void testFailedPlanEvictsAndResumeRewrites() throws Exception {
        final AtomicBoolean failAllocate = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean allocate(long fd, long size) {
                if (failAllocate.get()) {
                    return false;
                }
                return super.allocate(fd, size);
            }
        };
        assertMemoryLeak(ff, () -> {
            engine.resetFrameFactory();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            createTables();
            insertBoth(batch("T12:00:30", 10_000, 10));
            insertBoth(batch("T06:00:30", 20_000, 10));
            assertReusable(1);

            final TableToken token = engine.verifyTableName("t");
            // Enough rows to grow the column files past the page-rounded length the previous plan left them at,
            // whatever the page size: 10,000 longs are 80,000 bytes, more than a 64KiB page on Windows. Armed after
            // the WAL commit, so only the apply can trip on it.
            execute("INSERT INTO t (ts, v, w, s) " + batch("T18:00:30", 30_000, 10_000));
            failAllocate.set(true);
            drainWalQueue();
            failAllocate.set(false);
            Assert.assertTrue("a failed allocation did not suspend the table", engine.getTableSequencerAPI().isSuspended(token));
            // The plan that failed part-way let its frames go.
            assertReusable(0);

            execute("ALTER TABLE t RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            execute("INSERT INTO ref (ts, v, w, s) " + batch("T18:00:30", 30_000, 10_000));
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
            assertReusable(1);
        });
    }

    @Test
    public void testFramesStayOpenAcrossCommitsAndGoOnAnyOtherOperation() throws Exception {
        final AtomicBoolean armed = new AtomicBoolean();
        final ConcurrentHashMap<Long, String> fdNames = new ConcurrentHashMap<>();
        final ConcurrentHashMap<String, AtomicInteger> opens = new ConcurrentHashMap<>();
        final ConcurrentHashMap<String, AtomicInteger> allocations = new ConcurrentHashMap<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean allocate(long fd, long size) {
                final String name = fdNames.get(fd);
                if (armed.get() && name != null) {
                    allocations.computeIfAbsent(name, k -> new AtomicInteger()).incrementAndGet();
                }
                return super.allocate(fd, size);
            }

            @Override
            public boolean close(long fd) {
                fdNames.remove(fd);
                return super.close(fd);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                final String file = columnFile(name);
                if (file != null) {
                    fdNames.put(fd, file);
                    if (armed.get()) {
                        opens.computeIfAbsent(file, k -> new AtomicInteger()).incrementAndGet();
                    }
                }
                return fd;
            }

            private String columnFile(LPSZ name) {
                if (!Utf8s.containsAscii(name, Files.SEPARATOR + DAY)) {
                    return null;
                }
                final String path = Utf8s.stringFromUtf8Bytes(name);
                final String file = path.substring(path.lastIndexOf(Files.SEPARATOR) + 1);
                // Column files only: v.d, w.d, w.i, s.d.
                return file.length() == 3 && file.charAt(1) == '.' ? file : null;
            }
        };
        assertMemoryLeak(ff, () -> {
            // Pooled frame columns capture the FilesFacade they were built with; start from a fresh pool.
            engine.resetFrameFactory();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "8K");
            // Small pieces, so a batch cuts the partition and lands as several actions.
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 16);
            createTables();

            // Two O3 commits: the first may rebuild the partition as a fresh version (the start of its chain), the
            // second runs a plan against that version and leaves its frames in the cache.
            insertBoth(batch("T12:00:30", 10_000, 10));
            insertBoth(batch("T06:00:30", 20_000, 10));
            assertReusable(1);

            // Several clusters, so this is a plan of several MERGE and NEW_PIECE actions on the same files - and
            // enough rows that every file has to grow past the page the previous commit left it rounded up to, whatever
            // the page size: 8,400 longs are 67,200 bytes, more than a 64KiB page on Windows.
            final String multi = "SELECT * FROM (" +
                    batch("T01:00:30", 30_000, 2_100) +
                    " UNION ALL " + batch("T06:03:15", 40_000, 2_100) +
                    " UNION ALL " + batch("T18:00:30", 50_000, 2_100) +
                    " UNION ALL " + batch("T22:40:00", 60_000, 2_100) +
                    ")";
            armed.set(true);
            execute("INSERT INTO t (ts, v, w, s) " + multi);
            drainWalQueue();
            armed.set(false);
            execute("INSERT INTO ref (ts, v, w, s) " + multi);

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
            // The cached frames served the plan: no column file of the partition was opened for it...
            Assert.assertEquals("opens: " + opens, 0, opens.size());
            // ...and each file was grown exactly once, ahead of the plan, however many actions wrote to it.
            Assert.assertEquals("allocations: " + allocations, 1, count(allocations, "v.d"));
            Assert.assertEquals("allocations: " + allocations, 1, count(allocations, "w.d"));
            Assert.assertEquals("allocations: " + allocations, 1, count(allocations, "w.i"));
            // The 4-byte symbol column's new rows may fit inside the page the previous commit rounded its file up
            // to - a 16K page does - and then it needs no allocation at all.
            Assert.assertTrue("allocations: " + allocations, count(allocations, "s.d") <= 1);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
            assertReusable(1);

            // A structural change lets the frames go; the next insert opens them anew, over the new shape.
            execute("ALTER TABLE t ADD COLUMN x INT");
            execute("ALTER TABLE ref ADD COLUMN x INT");
            drainWalQueue();
            assertReusable(0);
            final String withX = "SELECT timestamp_sequence('" + DAY + "T09:00:30', 60_000_000L) ts, 70_000 + x v, 'g' || x w, 's' || (x % 3) s, x::INT x FROM long_sequence(7)";
            execute("INSERT INTO t (ts, v, w, s, x) " + withX);
            drainWalQueue();
            execute("INSERT INTO ref (ts, v, w, s, x) " + withX);
            assertReusable(1);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);

            // An UPDATE rewrites column files under the frames' feet; the cache is emptied before it runs.
            execute("UPDATE t SET v = v + 1 WHERE v >= 70_000");
            execute("UPDATE ref SET v = v + 1 WHERE v >= 70_000");
            drainWalQueue();
            assertReusable(0);
            insertBoth(batch("T10:00:30", 80_000, 3));
            assertReusable(1);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);

            // Dropping the partition the frames are open on.
            execute("ALTER TABLE t DROP PARTITION LIST '" + DAY + "'");
            execute("ALTER TABLE ref DROP PARTITION LIST '" + DAY + "'");
            drainWalQueue();
            assertReusable(0);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testWideTableKeepsFrames() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            // Far wider than any batch of frame column tasks: every column still stays open across commits.
            final int extraColumns = 196;
            final StringBuilder ddl = new StringBuilder("(ts TIMESTAMP, v LONG, w VARCHAR, s SYMBOL");
            final StringBuilder names = new StringBuilder("ts, v, w, s");
            final StringBuilder values = new StringBuilder();
            for (int i = 0; i < extraColumns; i++) {
                final boolean isVar = (i & 1) == 1;
                ddl.append(", c").append(i).append(isVar ? " VARCHAR" : " LONG");
                names.append(", c").append(i);
                values.append(", ").append(isVar ? "('c" + i + "-' || x)::VARCHAR" : "x * " + (i + 1));
            }
            ddl.append(") TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t " + ddl + " WAL");
            execute("CREATE TABLE ref " + ddl + " BYPASS WAL");
            final String[] batches = {
                    "SELECT timestamp_sequence('" + DAY + "', 60_000_000L) ts, x v, 'a' || x w, 's' || (x % 3) s" + values + " FROM long_sequence(1440)"
                            + " UNION ALL SELECT '2024-01-02T00:00:00'::TIMESTAMP ts, 0L v, 'z' w, 's0' s" + values + " FROM long_sequence(1)",
                    batch("T12:00:30", 10_000, 10).replace(" FROM long_sequence", values + " FROM long_sequence"),
                    batch("T06:00:30", 20_000, 10).replace(" FROM long_sequence", values + " FROM long_sequence"),
                    batch("T18:00:30", 30_000, 10).replace(" FROM long_sequence", values + " FROM long_sequence"),
                    batch("T03:00:30", 40_000, 10).replace(" FROM long_sequence", values + " FROM long_sequence")
            };
            for (int i = 0; i < batches.length; i++) {
                execute("INSERT INTO t (" + names + ") " + batches[i]);
                execute("INSERT INTO ref (" + names + ") " + batches[i]);
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
                if (i > 1) {
                    assertReusable(1);
                }
            }
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testPooledPostingWriterDoesNotLeakStaleCurrentTableTxnAcrossTables() throws Exception {
        final List<String> unlinkedTargetPvFiles = new ArrayList<>();
        final String[] targetSplitDir = new String[1];
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean removeQuiet(LPSZ name) {
                final boolean existed = super.exists(name);
                final boolean removed = super.removeQuiet(name);
                if (existed && removed) {
                    trackUnlink(name);
                }
                return removed;
            }

            @Override
            public void remove(LPSZ name) {
                final boolean existed = super.exists(name);
                super.remove(name);
                if (existed) {
                    trackUnlink(name);
                }
            }

            private void trackUnlink(LPSZ name) {
                final String dir = targetSplitDir[0];
                if (dir != null && Utf8s.containsAscii(name, dir) && Utf8s.containsAscii(name, ".pv.")) {
                    synchronized (unlinkedTargetPvFiles) {
                        unlinkedTargetPvFiles.add(Utf8s.stringFromUtf8Bytes(name));
                    }
                }
            }
        };
        assertMemoryLeak(ff, () -> {
            engine.resetFrameFactory();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 4 << 10);
            node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 1000);
            node1.setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS, 1000);
            node1.setProperty(PropertyKey.CAIRO_POSTING_SEAL_GEN_THRESHOLD, "4");
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");

            final String ddlB = " (ts TIMESTAMP, v LONG, s SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY";
            execute("CREATE TABLE b" + ddlB + " WAL");
            execute("CREATE TABLE ref_b" + ddlB + " BYPASS WAL");
            final TableToken tokenB = engine.verifyTableName("b");

            // Populate DAY [00:00..04:10) and append 16 small in-order batches [04:15..04:47) so DAY stays PLAIN,
            // reaches txn > 15, and seals its POSTING index into multiple .pv files with txnAtSeal > 10.
            final String baseB = "SELECT timestamp_sequence('" + DAY + "T00:00:00', 1_000_000L) ts, x v, 'b' || (x % 5) s FROM long_sequence(15_000)";
            execute("INSERT INTO b " + baseB);
            execute("INSERT INTO ref_b " + baseB);
            drainWalQueue();

            for (int i = 0; i < 16; i++) {
                final String batchB = "SELECT timestamp_sequence('" + DAY + "T04:" + String.format("%02d", 15 + i * 2)
                        + ":00', 1_000_000L) ts, " + (50_000 + i * 100) + " + x v, 'b' || ((x + " + i + ") % 5) s FROM long_sequence(15)";
                execute("INSERT INTO b " + batchB);
                execute("INSERT INTO ref_b " + batchB);
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tokenB));
            }

            // Append a later in-order tail [05:00..06:23), then force an O3 split at 05:00 so Split 1 (2024-01-01)
            // stays PLAIN with its committed POSTING chain (txnAtSeal > 15) intact while Split 2 splits off the tail.
            final String tailB = "SELECT timestamp_sequence('" + DAY + "T05:00:00', 1_000_000L) ts, 20_000 + x v, 'b' || (x % 5) s FROM long_sequence(5_000)";
            execute("INSERT INTO b " + tailB);
            execute("INSERT INTO ref_b " + tailB);
            drainWalQueue();

            engine.releaseAllWriters();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
            final String splitInsert = "SELECT timestamp_sequence('" + DAY + "T05:00:00', 1_000L) ts, 40_000 + x v, 'b' || (x % 5) s FROM long_sequence(200)";
            execute("INSERT INTO b " + splitInsert);
            execute("INSERT INTO ref_b " + splitInsert);
            drainWalQueue();
            engine.releaseAllWriters();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");

            try (TableReader readerB = engine.getReader(tokenB)) {
                Assert.assertTrue("expected split partitions inside DAY, got " + readerB.getPartitionCount(), readerB.getPartitionCount() >= 2);
                final long split2Start = readerB.getPartitionTimestampByIndex(1);
                Assert.assertTrue(
                        "expected second partition to be a split of DAY",
                        split2Start > MicrosTimestampDriver.floor(DAY + "T00:00:00.000000Z")
                                && split2Start < MicrosTimestampDriver.floor("2024-01-02T00:00:00.000000Z")
                );
            }
            engine.releaseAllReaders();

            // Locate the exact directory of Table B's first (target) split sub-partition.
            final java.nio.file.Path tableBPath = Paths.get(root, tokenB.getDirName());
            java.nio.file.Path targetSplitPath = null;
            try (Stream<java.nio.file.Path> dirs = java.nio.file.Files.list(tableBPath)) {
                for (java.nio.file.Path d : dirs.toList()) {
                    final String name = d.getFileName().toString();
                    if (java.nio.file.Files.isDirectory(d) && (name.equals(DAY) || name.startsWith(DAY + "."))) {
                        targetSplitPath = d;
                        break;
                    }
                }
            }
            Assert.assertNotNull("expected target split directory for " + DAY, targetSplitPath);
            final List<String> targetPvBefore = listPostingValueFiles(targetSplitPath.toString(), "s");
            Assert.assertTrue("expected sealed .pv files in target split: " + targetPvBefore, targetPvBefore.size() >= 2);
            targetSplitDir[0] = Files.SEPARATOR + tokenB.getDirName() + Files.SEPARATOR + targetSplitPath.getFileName() + Files.SEPARATOR;

            // Flush all writers and reset the engine-wide frame column pool so Table A populates it cleanly.
            engine.releaseAllWriters();
            engine.resetFrameFactory();

            // Table A (WAL, merge-append) at low txn (txn 2-3): ADD COLUMN POSTING (columnTop >= rowCount),
            // then insert a batch opening ContiguousFileIndexedFrameColumn with isEmpty = true and low currentTableTxn.
            execute("CREATE TABLE a (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO a SELECT timestamp_sequence('" + DAY + "T00:00:00', 60_000_000L) ts, x v FROM long_sequence(60)");
            drainWalQueue();
            execute("ALTER TABLE a ADD COLUMN s SYMBOL INDEX TYPE POSTING");
            drainWalQueue();
            execute("INSERT INTO a SELECT timestamp_sequence('" + DAY + "T01:00:00', 60_000_000L) ts, 1000 + x v, 'a' || (x % 3) s FROM long_sequence(20)");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("a")));

            // Return Table A's ContiguousFileIndexedFrameColumn (and its PostingIndexWriter) to ContiguousFileColumnPool.
            engine.releaseAllWriters();

            // Squash Table B's split partitions: TableWriter.squashSplitPartitions opens the PLAIN target split RW
            // with currentTableTxn = -1, popping Table A's pooled column. Must NOT run recovery with Table A's stale
            // low txn, drop committed chain entries, or unlink any live .pv file in the target split.
            unlinkedTargetPvFiles.clear();
            execute("ALTER TABLE b SQUASH PARTITIONS");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tokenB));
            Assert.assertTrue("squash must not unlink live .pv files in target split of table b: " + unlinkedTargetPvFiles, unlinkedTargetPvFiles.isEmpty());
            for (String pvPath : targetPvBefore) {
                Assert.assertTrue("live .pv file disappeared during squash: " + pvPath, java.nio.file.Files.exists(Paths.get(pvPath)));
            }

            try (TableReader readerB = engine.getReader(tokenB)) {
                Assert.assertEquals("expected DAY splits to be squashed into 1 partition", 1, readerB.getPartitionCount());
                final long pinnedRows = readerB.size();
                Assert.assertTrue(pinnedRows > 0);
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref_b", "b", LOG);
                for (int k = 0; k < 5; k++) {
                    TestUtils.assertSqlCursors(
                            engine,
                            sqlExecutionContext,
                            "SELECT * FROM ref_b WHERE s = 'b" + k + "'",
                            "SELECT * FROM b WHERE s = 'b" + k + "'",
                            LOG
                    );
                }
                Assert.assertEquals(pinnedRows, readerB.size());
            }

            execute("DROP TABLE a");
            execute("DROP TABLE b");
            execute("DROP TABLE ref_b");
            drainWalQueue();
        });
    }

    @Test
    public void testConvertCachedIndexedNativePartitionToParquetTrimsIndexSlack() throws Exception {
        final DayFdTrackingFacade ff = new DayFdTrackingFacade();
        assertMemoryLeak(ff, () -> {
            engine.resetFrameFactory();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_INDEX_KEY_APPEND_PAGE_SIZE, 512 * 1024);
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_INDEX_VALUE_APPEND_PAGE_SIZE, 1024 * 1024);
            final long keyPageSize = 512 * 1024L;
            final long valPageSize = 1024 * 1024L;

            for (String indexClause : new String[]{"BITMAP", "POSTING", "POSTING INCLUDE (v)"}) {
                for (boolean useAsyncJob : new boolean[]{false, true}) {
                    ff.clear();
                    final String ddl = " (ts TIMESTAMP, v LONG, s SYMBOL CAPACITY 1024 INDEX TYPE " + indexClause + ") TIMESTAMP(ts) PARTITION BY DAY";
                    execute("CREATE TABLE t" + ddl + " WAL");
                    execute("CREATE TABLE ref" + ddl + " BYPASS WAL");

                    final String base = "SELECT timestamp_sequence('" + DAY + "T00:00:00', 60_000_000L) ts, x v, 's' || (x % 5) s FROM long_sequence(600)"
                            + " UNION ALL SELECT timestamp_sequence('2024-01-02T00:00:00', 60_000_000L) ts, 5000 + x v, 's' || (x % 5) s FROM long_sequence(600)";
                    execute("INSERT INTO t " + base);
                    execute("INSERT INTO ref " + base);
                    drainWalQueue();

                    // Append new distinct symbols in order to DAY so it stays a plain native partition cached in
                    // CompositeFrameCache and its open BitmapIndexWriter / PostingIndexWriter extends .k/.v/.pk by a
                    // full 512K/1M append page.
                    final String warmDay1 = "SELECT timestamp_sequence('" + DAY + "T12:00:00', 1_000_000L) ts, 1000 + x v, 'new1_' || x s FROM long_sequence(200)";
                    execute("INSERT INTO t " + warmDay1);
                    execute("INSERT INTO ref " + warmDay1);
                    drainWalQueue();
                    assertReusable(1);

                    final TableToken token = engine.verifyTableName("t");
                    Assert.assertTrue("expected cached DAY files to be open before parquet conversion", ff.countForTable(token) > 0);

                    if (useAsyncJob) {
                        // Async PartitionCompactionScanJob -> swapMergedLogicalPartition (isIndexLinkedAtSwap=true)
                        // while the TableWriter still holds DAY cached in CompositeFrameCache.
                        final long dayTs = MicrosTimestampDriver.floor(DAY + "T00:00:00.000000Z");
                        try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                            Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, dayTs));
                            Assert.assertTrue("expected async parquet conversion to run", job.run());
                        }
                        try (TableWriter writer = getWriter("t")) {
                            writer.tick();
                        }
                    } else {
                        execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '" + DAY + "'");
                        drainWalQueue();
                    }

                    Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
                    engine.releaseAllReaders();
                    ff.assertNoOpenFiles(token, "cached DAY files left open after parquet conversion (" + indexClause + ", async=" + useAsyncJob + ")");
                    assertReusable(0);

                    // Verify index files in the Parquet partition dir were trimmed before hard-linking (well below append page size).
                    assertPartitionIndexFilesTrimmed(Paths.get(root, token.getDirName()), DAY, indexClause, keyPageSize, valPageSize);

                    if (!useAsyncJob) {
                        // Also convert the active/last partition (2024-01-02) via convertPartitionNativeToParquet.
                        final String warmDay2 = "SELECT timestamp_sequence('2024-01-02T12:00:00', 1_000_000L) ts, 6000 + x v, 'new2_' || x s FROM long_sequence(200)";
                        execute("INSERT INTO t " + warmDay2);
                        execute("INSERT INTO ref " + warmDay2);
                        drainWalQueue();
                        assertReusable(1);

                        execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
                        drainWalQueue();
                        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
                        assertReusable(0);
                        assertPartitionIndexFilesTrimmed(Paths.get(root, token.getDirName()), "2024-01-02", indexClause, keyPageSize, valPageSize);
                    }

                    TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
                    for (int k = 0; k < 5; k++) {
                        TestUtils.assertSqlCursors(
                                engine,
                                sqlExecutionContext,
                                "SELECT ts, v FROM ref WHERE s = 's" + k + "'",
                                "SELECT ts, v FROM t WHERE s = 's" + k + "'",
                                LOG
                        );
                    }

                    execute("DROP TABLE t");
                    execute("DROP TABLE ref");
                    drainWalQueue();
                }
            }
        });
    }

    private static void assertPartitionIndexFilesTrimmed(
            java.nio.file.Path tableDir,
            String partitionPrefix,
            String indexClause,
            long keyPageSize,
            long valPageSize
    ) throws IOException {
        boolean foundKey = false;
        boolean foundVal = false;
        try (Stream<java.nio.file.Path> dirs = java.nio.file.Files.list(tableDir)) {
            for (java.nio.file.Path dir : dirs.toList()) {
                if (!java.nio.file.Files.isDirectory(dir) || !dir.getFileName().toString().startsWith(partitionPrefix)) {
                    continue;
                }
                if (!java.nio.file.Files.exists(dir.resolve("data.parquet"))) {
                    continue;
                }
                if ("BITMAP".equals(indexClause)) {
                    final java.nio.file.Path kFile = dir.resolve("s.k");
                    final java.nio.file.Path vFile = dir.resolve("s.v");
                    Assert.assertTrue("expected s.k in parquet dir " + dir, java.nio.file.Files.exists(kFile));
                    Assert.assertTrue("expected s.v in parquet dir " + dir, java.nio.file.Files.exists(vFile));
                    final long kLen = java.nio.file.Files.size(kFile);
                    final long vLen = java.nio.file.Files.size(vFile);
                    Assert.assertTrue("s.k kept untrimmed append-page slack: " + kLen + " bytes", kLen < keyPageSize);
                    Assert.assertTrue("s.v kept untrimmed append-page slack: " + vLen + " bytes", vLen < valPageSize);
                    foundKey = true;
                    foundVal = true;
                } else {
                    final java.nio.file.Path pkFile = dir.resolve("s.pk");
                    Assert.assertTrue("expected s.pk in parquet dir " + dir, java.nio.file.Files.exists(pkFile));
                    final long pkLen = java.nio.file.Files.size(pkFile);
                    Assert.assertTrue("s.pk kept untrimmed append-page slack: " + pkLen + " bytes", pkLen < keyPageSize);
                    foundKey = true;
                    foundVal = true;
                }
            }
        }
        Assert.assertTrue("expected parquet partition for " + partitionPrefix + " (" + indexClause + ")", foundKey && foundVal);
    }

    /**
     * Runs {@code removal} against a partition the cache holds frames on, and checks no file of the partition is
     * left open once it is gone: the frames hold every column file of it, on a directory nothing reads any more.
     */
    private static void assertRemovedPartitionReleasesCachedFrames(String removal) throws Exception {
        final DayFdTrackingFacade ff = new DayFdTrackingFacade();
        assertMemoryLeak(ff, () -> {
            // Pooled frame columns capture the FilesFacade they were built with; start from a fresh pool.
            engine.resetFrameFactory();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            createTables();
            insertBoth(batch("T12:00:30", 10_000, 10));
            insertBoth(batch("T06:00:30", 20_000, 10));
            assertReusable(1);

            execute(removal);
            drainWalQueue();
            engine.releaseAllReaders();
            ff.assertNoOpenFiles("files of the removed partition left open");
        });
    }

    /**
     * How many partitions the next insert would find open in the cache.
     */
    private static void assertReusable(int expected) {
        try (TableWriter writer = getWriter("t")) {
            final CompositeFrameCache cache = writer.getCompositeFrameCache();
            Assert.assertNotNull(cache);
            Assert.assertEquals(expected, cache.getReusableCount(writer.getTxn()));
        }
    }

    /**
     * {@code rows} rows a second from {@code timeOfDay}. The varchar is longer than the aux entry holds inline, so it
     * lands in the data file.
     */
    private static String batch(String timeOfDay, int base, int rows) {
        return "SELECT timestamp_sequence('" + DAY + timeOfDay + "', 1_000_000L) ts, " + base + " + x v, '" + base + "-abcdefghijklmnop-' || x w, 's' || (x % 3) s FROM long_sequence(" + rows + ")";
    }

    private static int count(ConcurrentHashMap<String, AtomicInteger> counts, String file) {
        final AtomicInteger n = counts.get(file);
        return n != null ? n.get() : 0;
    }

    private static int countIndexRows(IndexReader indexReader, int key, long maxRowExclusive) {
        final RowCursor cursor = indexReader.getCursor(key, 0, Long.MAX_VALUE);
        int count = 0;
        while (cursor.hasNext()) {
            final long rowId = cursor.next();
            Assert.assertTrue("pinned index returned rowId past pinned extent: " + rowId, rowId >= 0 && rowId < maxRowExclusive);
            count++;
        }
        return count;
    }

    private static List<String> listPostingValueFiles(String tableDir, String columnName) {
        final String prefix = columnName + ".pv";
        final List<String> result = new ArrayList<>();
        try (Stream<java.nio.file.Path> paths = java.nio.file.Files.walk(Paths.get(tableDir))) {
            paths.filter(p -> p.getFileName().toString().startsWith(prefix))
                    .sorted()
                    .forEach(p -> result.add(p.toString()));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return result;
    }

    private static void createTables() throws Exception {
        execute("CREATE TABLE t" + DDL + " WAL");
        execute("CREATE TABLE ref" + DDL + " BYPASS WAL");
        // A row a minute through the day, plus a later day so this one is never the active partition.
        final String base = "SELECT timestamp_sequence('" + DAY + "', 60_000_000L) ts, x v, 'a' || x w, 's' || (x % 3) s FROM long_sequence(1440)" +
                " UNION ALL SELECT '2024-01-02T00:00:00'::TIMESTAMP ts, 0L v, 'z' w, 's0' s FROM long_sequence(1)";
        insertBoth(base);
    }

    @Test
    public void testAdaptiveDurableEpochSyncsCachedDataColumnsOffLinux() throws Exception {
        final AtomicBoolean armed = new AtomicBoolean();
        final AtomicBoolean failDataMsync = new AtomicBoolean();
        final AtomicBoolean faultTriggered = new AtomicBoolean();
        final String[] activeTableDir = new String[1];
        final List<String> msyncOrder = java.util.Collections.synchronizedList(new ArrayList<>());
        final ConcurrentHashMap<String, AtomicInteger> msyncCounts = new ConcurrentHashMap<>();
        final ConcurrentHashMap<String, Long> msyncLens = new ConcurrentHashMap<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean isSyncfsFileSystemWide() {
                return false;
            }

            @Override
            public void msync(long addr, long len, boolean async) {
                final String path = Files.findPathOfMapping(addr);
                final String tableDir = activeTableDir[0];
                final String file = matchPartitionFile(path, tableDir);
                if (!async && file != null) {
                    if (failDataMsync.get() && (file.endsWith(".d") || file.endsWith(".i"))) {
                        faultTriggered.set(true);
                        throw CairoException.dataSyncFailureOfMapping(this, addr, 5, "msync", "injected column msync failure");
                    }
                    if (armed.get()) {
                        msyncOrder.add(file);
                        msyncCounts.computeIfAbsent(file, k -> new AtomicInteger()).incrementAndGet();
                        msyncLens.put(file, len);
                    }
                }
                super.msync(addr, len, async);
            }
        };
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, false);
            engine.resetFrameFactory();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, "10000");
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, "600000");
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "true");

            for (String indexClause : new String[]{"", " INDEX TYPE BITMAP", " INDEX TYPE POSTING", " INDEX TYPE POSTING INCLUDE (v)"}) {
                final String ddl = " (ts TIMESTAMP, v LONG, w VARCHAR, u STRING, s SYMBOL" + indexClause + ") TIMESTAMP(ts) PARTITION BY DAY";
                execute("CREATE TABLE t" + ddl + " WAL");
                execute("CREATE TABLE ref" + ddl + " BYPASS WAL");
                final TableToken token = engine.verifyTableName("t");
                activeTableDir[0] = token.getDirName();

                // Populate and warm the cache (use >9-byte VARCHAR values so w.d is written in addition to w.i).
                final String base = "SELECT timestamp_sequence('" + DAY + "T00:00:00', 60_000_000L) ts, x v, 'varchar_base_' || x w, 'str_' || x u, 's' || (x % 5) s FROM long_sequence(60)";
                execute("INSERT INTO t " + base);
                execute("INSERT INTO ref " + base);
                drainWalQueue();

                final String warm = "SELECT timestamp_sequence('" + DAY + "T01:00:00', 60_000_000L) ts, 1000 + x v, 'varchar_warm_' || x w, 'str_w_' || x u, 's' || (x % 5) s FROM long_sequence(10)";
                execute("INSERT INTO t " + warm);
                execute("INSERT INTO ref " + warm);
                drainWalQueue();
                assertReusable(1);

                // Lazy ADAPTIVE commit must not msync cached data or index files.
                msyncOrder.clear();
                msyncCounts.clear();
                msyncLens.clear();
                armed.set(true);
                final String lazyCommit = "SELECT timestamp_sequence('" + DAY + "T02:00:00', 60_000_000L) ts, 2000 + x v, 'varchar_lazy_' || x w, 'str_l_' || x u, 's' || (x % 5) s FROM long_sequence(15)";
                execute("INSERT INTO t " + lazyCommit);
                drainWalQueue();
                armed.set(false);
                execute("INSERT INTO ref " + lazyCommit);
                Assert.assertTrue("ADAPTIVE commit must not msync cached files: " + msyncCounts, msyncCounts.isEmpty());
                assertReusable(1);

                // Advance durable epoch while frames stay cached: every dirty RW data column must msync before indexes,
                // and var data (.d) must msync before aux (.i).
                msyncOrder.clear();
                msyncCounts.clear();
                msyncLens.clear();
                armed.set(true);
                try (TableWriter writer = getWriter("t")) {
                    writer.advanceDurableEpoch(engine.getConfiguration().getMicrosecondClock().getTicks() / 1000L);
                } finally {
                    armed.set(false);
                }

                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
                assertReusable(1);
                for (String expected : new String[]{"ts.d", "v.d", "w.d", "w.i", "u.d", "u.i", "s.d"}) {
                    Assert.assertTrue("expected msync on " + expected + " (" + indexClause + "): " + msyncCounts, msyncCounts.containsKey(expected));
                    Assert.assertTrue("expected positive msync len on " + expected, msyncLens.get(expected) > 0);
                }
                Assert.assertTrue("w.d must msync before w.i: " + msyncOrder, msyncOrder.indexOf("w.d") < msyncOrder.indexOf("w.i"));
                Assert.assertTrue("u.d must msync before u.i: " + msyncOrder, msyncOrder.indexOf("u.d") < msyncOrder.indexOf("u.i"));
                if (!indexClause.isEmpty()) {
                    final int lastDataIdx = Math.max(msyncOrder.indexOf("s.d"), Math.max(msyncOrder.indexOf("w.i"), msyncOrder.indexOf("u.i")));
                    final int firstIndexIdx = firstIndexFilePosition(msyncOrder);
                    Assert.assertTrue("expected index msync after data columns (" + indexClause + "): " + msyncOrder,
                            firstIndexIdx > lastDataIdx);
                }

                // A second durable epoch with no new writes must not re-msync clean cached data columns.
                msyncOrder.clear();
                msyncCounts.clear();
                armed.set(true);
                try (TableWriter writer = getWriter("t")) {
                    writer.advanceDurableEpoch(engine.getConfiguration().getMicrosecondClock().getTicks() / 1000L);
                } finally {
                    armed.set(false);
                }
                for (String col : new String[]{"ts.d", "v.d", "w.d", "w.i", "u.d", "u.i", "s.d"}) {
                    Assert.assertFalse("clean cached column should not re-msync on idle epoch: " + col, msyncCounts.containsKey(col));
                }

                // O3 merge into the cached partition dirties mappings again; epoch must flush them.
                final String o3Merge = "SELECT timestamp_sequence('" + DAY + "T01:30:00', 30_000_000L) ts, 3000 + x v, 'varchar_merge_' || x w, 'str_m_' || x u, 's' || (x % 5) s FROM long_sequence(8)";
                execute("INSERT INTO t " + o3Merge);
                execute("INSERT INTO ref " + o3Merge);
                drainWalQueue();
                assertReusable(1);

                msyncOrder.clear();
                msyncCounts.clear();
                armed.set(true);
                try (TableWriter writer = getWriter("t")) {
                    writer.advanceDurableEpoch(engine.getConfiguration().getMicrosecondClock().getTicks() / 1000L);
                } finally {
                    armed.set(false);
                }
                for (String expected : new String[]{"ts.d", "v.d", "w.d", "w.i", "u.d", "u.i", "s.d"}) {
                    Assert.assertTrue("expected msync after O3 merge on " + expected + ": " + msyncCounts, msyncCounts.containsKey(expected));
                }

                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);

                // Add a column that gets dropped BEFORE live added columns so keptColumns has a null slot
                // (covering the null-slot skip in FrameImpl.syncMapped()) and added columns exercise merge with top.
                execute("ALTER TABLE t ADD COLUMN dropped INT");
                execute("ALTER TABLE t ADD COLUMN af LONG");
                execute("ALTER TABLE t ADD COLUMN av STRING");
                execute("ALTER TABLE ref ADD COLUMN dropped INT");
                execute("ALTER TABLE ref ADD COLUMN af LONG");
                execute("ALTER TABLE ref ADD COLUMN av STRING");
                drainWalQueue();
                execute("ALTER TABLE t DROP COLUMN dropped");
                execute("ALTER TABLE ref DROP COLUMN dropped");
                drainWalQueue();

                final String withAdded = "SELECT timestamp_sequence('" + DAY + "T02:30:00', 60_000_000L) ts, 3500 + x v, 'varchar_add_' || x w, 'str_n_' || x u, 's' || (x % 5) s, x af, 'av_' || x av FROM long_sequence(5)";
                execute("INSERT INTO t (ts, v, w, u, s, af, av) " + withAdded);
                execute("INSERT INTO ref (ts, v, w, u, s, af, av) " + withAdded);
                drainWalQueue();

                try (TableWriter writer = getWriter("t")) {
                    writer.advanceDurableEpoch(engine.getConfiguration().getMicrosecondClock().getTicks() / 1000L);
                }

                // O3 merge below the added columns' top writes through writable mappings (merge with top).
                final String o3BeforeTop = "SELECT '" + DAY + "T00:00:30'::TIMESTAMP ts, 3600L v, 'varchar_nul_0' w, 'str_nm_0' u, 's0' s, 99L af, 'av_o3' av";
                execute("INSERT INTO t (ts, v, w, u, s, af, av) " + o3BeforeTop);
                execute("INSERT INTO ref (ts, v, w, u, s, af, av) " + o3BeforeTop);
                drainWalQueue();
                assertReusable(1);

                msyncOrder.clear();
                msyncCounts.clear();
                armed.set(true);
                try (TableWriter writer = getWriter("t")) {
                    writer.advanceDurableEpoch(engine.getConfiguration().getMicrosecondClock().getTicks() / 1000L);
                } finally {
                    armed.set(false);
                }
                for (String expected : new String[]{"af.d", "av.d", "av.i"}) {
                    Assert.assertTrue("expected msync on added column " + expected + ": " + msyncCounts, hasKeyWithPrefix(msyncCounts, expected));
                }
                Assert.assertTrue("av.d must msync before av.i: " + msyncOrder,
                        firstFileWithPrefix(msyncOrder, "av.d") < firstFileWithPrefix(msyncOrder, "av.i"));
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);

                // Inject an msync failure on a cached data column during close-time durable epoch.
                final String failBatch = "SELECT timestamp_sequence('" + DAY + "T03:00:00', 60_000_000L) ts, 4000 + x v, 'vw_f_' || x w, 'str_f_' || x u, 's' || (x % 5) s, x af, 'avf_' || x av FROM long_sequence(10)";
                execute("INSERT INTO t (ts, v, w, u, s, af, av) " + failBatch);
                drainWalQueue();
                assertReusable(1);

                faultTriggered.set(false);
                failDataMsync.set(true);
                try {
                    engine.releaseAllWriters();
                } catch (Throwable ignored) {
                    // Fatal data sync error propagates from compositeFrameCache.syncMapped().
                } finally {
                    failDataMsync.set(false);
                }
                Assert.assertTrue("expected msync failure on cached data column (" + indexClause + ")", faultTriggered.get());
                Assert.assertTrue("expected durability failure flag after data column msync error (" + indexClause + ")", engine.isDurabilityFailed());

                engine.releaseAllWriters();
                engine.resetDurabilityFailure();
                execute("DROP TABLE t");
                execute("DROP TABLE ref");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testSyncCommitMsyncsMappedColumnsBeforeFsyncOffLinux() throws Exception {
        final AtomicBoolean isSyncfsWide = new AtomicBoolean(false);
        final AtomicBoolean armed = new AtomicBoolean();
        final String[] activeTableDir = new String[1];
        final ConcurrentHashMap<Long, String> fdToFile = new ConcurrentHashMap<>();
        final List<String> events = java.util.Collections.synchronizedList(new ArrayList<>());
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                fdToFile.remove(fd);
                return super.close(fd);
            }

            @Override
            public void fsync(long fd) {
                final String file = fdToFile.get(fd);
                if (armed.get() && file != null) {
                    events.add("fsync:" + file);
                }
                super.fsync(fd);
            }

            @Override
            public boolean isSyncfsFileSystemWide() {
                return isSyncfsWide.get();
            }

            @Override
            public void msync(long addr, long len, boolean async) {
                final String file = matchPartitionFile(Files.findPathOfMapping(addr), activeTableDir[0]);
                if (!async && armed.get() && file != null) {
                    events.add("msync:" + file);
                }
                super.msync(addr, len, async);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd > -1) {
                    final String file = matchPartitionFile(Utf8s.stringFromUtf8Bytes(name), activeTableDir[0]);
                    if (file != null) {
                        fdToFile.put(fd, file);
                    }
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");

            // Case 1: allowMixedIO=false (Windows) -> every SYNC append/merge msyncs before fsync.
            node1.setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, false);
            engine.resetFrameFactory();
            final String ddl = " (ts TIMESTAMP, v LONG, w VARCHAR, s SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY";
            execute("CREATE TABLE t" + ddl + " WAL");
            execute("CREATE TABLE ref" + ddl + " BYPASS WAL");
            activeTableDir[0] = engine.verifyTableName("t").getDirName();

            final String base = "SELECT timestamp_sequence('" + DAY + "T00:00:00', 60_000_000L) ts, x v, 'varchar_base_' || x w, 's' || (x % 3) s FROM long_sequence(20)";
            execute("INSERT INTO t " + base);
            execute("INSERT INTO ref " + base);
            drainWalQueue();

            events.clear();
            armed.set(true);
            final String append = "SELECT timestamp_sequence('" + DAY + "T01:00:00', 60_000_000L) ts, 100 + x v, 'varchar_append_' || x w, 's' || (x % 3) s FROM long_sequence(10)";
            execute("INSERT INTO t " + append);
            drainWalQueue();
            armed.set(false);
            execute("INSERT INTO ref " + append);

            for (String col : new String[]{"ts.d", "v.d", "w.d", "w.i", "s.d"}) {
                final int msyncIdx = events.indexOf("msync:" + col);
                final int fsyncIdx = events.indexOf("fsync:" + col);
                Assert.assertTrue("expected msync before fsync for " + col + ": " + events, msyncIdx >= 0 && fsyncIdx > msyncIdx);
            }
            Assert.assertTrue("w.d must fsync before w.i msyncs: " + events,
                    events.indexOf("fsync:w.d") < events.indexOf("msync:w.i"));
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);

            // Case 2: allowMixedIO=true off Linux (macOS) -> pwrite append skips msync (both before and after
            // mappings exist), while O3 merge msyncs before fsync.
            execute("DROP TABLE t");
            execute("DROP TABLE ref");
            drainWalQueue();
            node1.setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, true);
            engine.resetFrameFactory();

            execute("CREATE TABLE t" + ddl + " WAL");
            execute("CREATE TABLE ref" + ddl + " BYPASS WAL");
            activeTableDir[0] = engine.verifyTableName("t").getDirName();

            execute("INSERT INTO t " + base);
            execute("INSERT INTO ref " + base);
            drainWalQueue();

            events.clear();
            armed.set(true);
            execute("INSERT INTO t " + append);
            drainWalQueue();
            armed.set(false);
            execute("INSERT INTO ref " + append);

            for (String col : new String[]{"ts.d", "v.d", "w.d", "w.i", "s.d"}) {
                Assert.assertEquals("pwrite append should not msync " + col + ": " + events, -1, events.indexOf("msync:" + col));
                Assert.assertTrue("pwrite append should still fsync " + col + ": " + events, events.contains("fsync:" + col));
            }

            events.clear();
            armed.set(true);
            final String merge = "SELECT timestamp_sequence('" + DAY + "T00:30:00', 30_000_000L) ts, 200 + x v, 'varchar_merge_' || x w, 's' || (x % 3) s FROM long_sequence(6)";
            execute("INSERT INTO t " + merge);
            drainWalQueue();
            armed.set(false);
            execute("INSERT INTO ref " + merge);

            for (String col : new String[]{"ts.d", "v.d", "w.d", "w.i", "s.d"}) {
                final int msyncIdx = events.indexOf("msync:" + col);
                final int fsyncIdx = events.indexOf("fsync:" + col);
                Assert.assertTrue("O3 merge must msync before fsync for " + col + ": " + events, msyncIdx >= 0 && fsyncIdx > msyncIdx);
            }
            assertReusable(1);

            // Post-merge in-order pwrite append while RW mappings are still live in the cached frame must keep
            // dirtyMapHi clean (isMapped=false) and skip msync, while still calling fsync.
            events.clear();
            armed.set(true);
            final String postMergeAppend = "SELECT timestamp_sequence('" + DAY + "T02:00:00', 60_000_000L) ts, 300 + x v, 'varchar_post_' || x w, 's' || (x % 3) s FROM long_sequence(8)";
            execute("INSERT INTO t " + postMergeAppend);
            drainWalQueue();
            armed.set(false);
            execute("INSERT INTO ref " + postMergeAppend);

            for (String col : new String[]{"ts.d", "v.d", "w.d", "w.i", "s.d"}) {
                Assert.assertEquals("post-merge pwrite append must not msync live clean mapping " + col + ": " + events,
                        -1, events.indexOf("msync:" + col));
                Assert.assertTrue("post-merge pwrite append must fsync " + col + ": " + events, events.contains("fsync:" + col));
            }
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);

            // Case 3: isSyncfsFileSystemWide=true (Linux) -> fsync covers mapped writes directly; zero column msyncs.
            execute("DROP TABLE t");
            execute("DROP TABLE ref");
            drainWalQueue();
            isSyncfsWide.set(true);
            node1.setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, false);
            engine.resetFrameFactory();

            execute("CREATE TABLE t" + ddl + " WAL");
            execute("CREATE TABLE ref" + ddl + " BYPASS WAL");
            activeTableDir[0] = engine.verifyTableName("t").getDirName();

            execute("INSERT INTO t " + base);
            execute("INSERT INTO ref " + base);
            drainWalQueue();

            events.clear();
            armed.set(true);
            execute("INSERT INTO t " + append);
            drainWalQueue();
            armed.set(false);
            execute("INSERT INTO ref " + append);

            for (String col : new String[]{"ts.d", "v.d", "w.d", "w.i", "s.d"}) {
                Assert.assertEquals("Linux SYNC commit should not msync " + col + ": " + events, -1, events.indexOf("msync:" + col));
                Assert.assertTrue("Linux SYNC commit should fsync " + col + ": " + events, events.contains("fsync:" + col));
            }
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testAppendNullsMsyncsFullNullTailOffLinux() throws Exception {
        final AtomicBoolean armed = new AtomicBoolean();
        final String[] activeTableDir = new String[1];
        final ConcurrentHashMap<Long, String> fdToFile = new ConcurrentHashMap<>();
        final ConcurrentHashMap<String, Long> msyncLens = new ConcurrentHashMap<>();
        final List<String> events = java.util.Collections.synchronizedList(new ArrayList<>());
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                fdToFile.remove(fd);
                return super.close(fd);
            }

            @Override
            public void fsync(long fd) {
                final String file = fdToFile.get(fd);
                if (armed.get() && file != null) {
                    events.add("fsync:" + file);
                }
                super.fsync(fd);
            }

            @Override
            public boolean isSyncfsFileSystemWide() {
                return false;
            }

            @Override
            public void msync(long addr, long len, boolean async) {
                final String file = matchPartitionFile(Files.findPathOfMapping(addr), activeTableDir[0]);
                if (!async && armed.get() && file != null) {
                    events.add("msync:" + file);
                    msyncLens.merge(file, len, Math::max);
                }
                super.msync(addr, len, async);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd > -1) {
                    final String file = matchPartitionFile(Utf8s.stringFromUtf8Bytes(name), activeTableDir[0]);
                    if (file != null) {
                        fdToFile.put(fd, file);
                    }
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
            node1.setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, false);
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "8K");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, "16");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_MIN_SIZE, "1");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO, "0.15");
            engine.resetFrameFactory();

            // Build 2 pieces (T00, T02) before adding af (LONG) and av (STRING), insert values in T01 (150 rows),
            // then merge 150 rows into T01 to trigger fresh-partition rewrite: T00 takes addTop (200 rows),
            // T01 merges 300 rows, and T02 appends 200 NULLs through ContiguousFileFixFrameColumn.appendNulls()
            // and ContiguousFileVarFrameColumn.appendNulls().
            final String baseDdl = " (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY";
            execute("CREATE TABLE t" + baseDdl + " WAL");
            execute("CREATE TABLE ref" + baseDdl + " BYPASS WAL");
            activeTableDir[0] = engine.verifyTableName("t").getDirName();

            final String latePiece = "SELECT timestamp_sequence('" + DAY + "T02:00:00', 10_000_000L) ts, 2000 + x v FROM long_sequence(200)";
            execute("INSERT INTO t " + latePiece);
            execute("INSERT INTO ref " + latePiece);
            drainWalQueue();

            final String earlyPiece = "SELECT timestamp_sequence('" + DAY + "T00:00:00', 10_000_000L) ts, x v FROM long_sequence(200)";
            execute("INSERT INTO t " + earlyPiece);
            execute("INSERT INTO ref " + earlyPiece);
            drainWalQueue();

            execute("ALTER TABLE t ADD COLUMN af LONG");
            execute("ALTER TABLE t ADD COLUMN av STRING");
            execute("ALTER TABLE ref ADD COLUMN af LONG");
            execute("ALTER TABLE ref ADD COLUMN av STRING");
            drainWalQueue();

            // Constant-length 4-char STRING ('abcd') => 4-byte length + 8-byte UTF-16 = 12 bytes/row.
            final String midPiece = "SELECT timestamp_sequence('" + DAY + "T01:00:00', 10_000_000L) ts, 1000 + x v, x af, 'abcd' av FROM long_sequence(150)";
            execute("INSERT INTO t (ts, v, af, av) " + midPiece);
            execute("INSERT INTO ref (ts, v, af, av) " + midPiece);
            drainWalQueue();

            events.clear();
            msyncLens.clear();
            armed.set(true);
            final String triggerRewrite = "SELECT timestamp_sequence('" + DAY + "T01:00:05', 10_000_000L) ts, 1500 + x v, 1000 + x af, 'abcd' av FROM long_sequence(150)";
            execute("INSERT INTO t (ts, v, af, av) " + triggerRewrite);
            drainWalQueue();
            armed.set(false);
            execute("INSERT INTO ref (ts, v, af, av) " + triggerRewrite);

            // Physical bytes after T01 (300 rows) + T02 appendNulls (200 rows):
            //   af.d: (300 + 200) * 8 = 4000 bytes (only 2400 without appendNulls dirty tracking)
            //   av.d: 300 * 12 + 200 * 4 = 4400 bytes (only 3600 without appendNulls dirty tracking)
            //   av.i: getAuxVectorSize(300) + getAuxVectorSize(200) = 2408 + 1608 = 4016 bytes (only 2408 without appendNulls)
            final long afLen = maxLenWithPrefix(msyncLens, "af.d");
            final long avDataLen = maxLenWithPrefix(msyncLens, "av.d");
            final long avAuxLen = maxLenWithPrefix(msyncLens, "av.i");
            Assert.assertEquals("af.d msync len must cover T02 appendNulls tail: " + msyncLens, 4000L, afLen);
            Assert.assertEquals("av.d msync len must cover T02 appendNulls tail: " + msyncLens, 4400L, avDataLen);
            Assert.assertEquals("av.i msync len must cover T02 appendNulls tail: " + msyncLens, 4016L, avAuxLen);

            final int avDataMsync = firstFileWithPrefix(events, "msync:av.d");
            final int avDataFsync = firstFileWithPrefix(events, "fsync:av.d");
            final int avAuxMsync = firstFileWithPrefix(events, "msync:av.i");
            final int avAuxFsync = firstFileWithPrefix(events, "fsync:av.i");
            Assert.assertTrue("av.d must msync before fsync and before av.i: " + events,
                    avDataMsync >= 0 && avDataFsync > avDataMsync && avAuxMsync > avDataFsync && avAuxFsync > avAuxMsync);

            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    private static long maxLenWithPrefix(ConcurrentHashMap<String, Long> lens, String prefix) {
        long max = -1L;
        for (java.util.Map.Entry<String, Long> e : lens.entrySet()) {
            if (e.getKey().startsWith(prefix)) {
                max = Math.max(max, e.getValue());
            }
        }
        return max;
    }

    private static int firstFileWithPrefix(List<String> files, String prefix) {
        for (int i = 0, n = files.size(); i < n; i++) {
            if (files.get(i).startsWith(prefix)) {
                return i;
            }
        }
        return -1;
    }

    private static int firstIndexFilePosition(List<String> files) {
        for (int i = 0, n = files.size(); i < n; i++) {
            final String file = files.get(i);
            final int dot = file.indexOf('.');
            if (dot > 0 && dot + 1 < file.length()) {
                final String ext = file.substring(dot + 1);
                if (ext.equals("k") || ext.equals("v") || ext.equals("pk")
                        || ext.equals("pv") || ext.startsWith("pv.")
                        || ext.startsWith("pc")) {
                    return i;
                }
            }
        }
        return -1;
    }

    private static String matchPartitionFile(String path, String tableDir) {
        if (path == null || tableDir == null || !path.contains(tableDir) || !path.contains(Files.SEPARATOR + DAY)) {
            return null;
        }
        final int sep = path.lastIndexOf(Files.SEPARATOR);
        final String file = sep >= 0 ? path.substring(sep + 1) : path;
        final int dot = file.indexOf('.');
        if (dot <= 0 || dot + 1 >= file.length()) {
            return null;
        }
        final String ext = file.substring(dot + 1);
        if (ext.equals("d") || ext.startsWith("d.") || ext.equals("i") || ext.startsWith("i.")
                || ext.equals("k") || ext.startsWith("k.") || ext.equals("v") || ext.startsWith("v.")
                || ext.equals("pk") || ext.startsWith("pk.")
                || ext.equals("pv") || ext.startsWith("pv.")
                || ext.startsWith("pc")) {
            return file;
        }
        return null;
    }

    private static boolean hasKeyWithPrefix(ConcurrentHashMap<String, AtomicInteger> counts, String prefix) {
        for (String key : counts.keySet()) {
            if (key.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }

    private static String matchPartitionIndexFile(String path, String tableDir) {
        if (path == null || tableDir == null || !path.contains(tableDir) || !path.contains(Files.SEPARATOR + DAY)) {
            return null;
        }
        final int sep = path.lastIndexOf(Files.SEPARATOR);
        final String file = sep >= 0 ? path.substring(sep + 1) : path;
        final int dot = file.indexOf('.');
        if (dot <= 0 || dot + 1 >= file.length()) {
            return null;
        }
        final String ext = file.substring(dot + 1);
        if (ext.equals("k") || ext.equals("v") || ext.equals("pk")
                || ext.equals("pv") || ext.startsWith("pv.")
                || ext.startsWith("pc")) {
            return file;
        }
        return null;
    }

    private static void insertBoth(String select) throws Exception {
        execute("INSERT INTO t (ts, v, w, s) " + select);
        execute("INSERT INTO ref (ts, v, w, s) " + select);
        drainWalQueue();
    }

    private static class DayFdTrackingFacade extends TestFilesFacadeImpl {
        final ConcurrentHashMap<Long, String> openDayFiles = new ConcurrentHashMap<>();

        @Override
        public boolean close(long fd) {
            openDayFiles.remove(fd);
            return super.close(fd);
        }

        @Override
        public long openRO(LPSZ name) {
            return track(name, super.openRO(name));
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            return track(name, super.openRW(name, opts));
        }

        void assertNoOpenFiles(String message) {
            Assert.assertEquals(message + ": " + openDayFiles.values(), 0, openDayFiles.size());
        }

        void assertNoOpenFiles(TableToken token, String message) {
            final List<String> leaked = new ArrayList<>();
            final String dirName = token.getDirName();
            for (String path : openDayFiles.values()) {
                if (path.contains(dirName)) {
                    leaked.add(path);
                }
            }
            Assert.assertEquals(message + ": " + leaked, 0, leaked.size());
        }

        void clear() {
            openDayFiles.clear();
        }

        int countForTable(TableToken token) {
            int count = 0;
            final String dirName = token.getDirName();
            for (String path : openDayFiles.values()) {
                if (path.contains(dirName)) {
                    count++;
                }
            }
            return count;
        }

        private long track(LPSZ name, long fd) {
            if (fd > -1 && Utf8s.containsAscii(name, Files.SEPARATOR + DAY)) {
                openDayFiles.put(fd, Utf8s.stringFromUtf8Bytes(name));
            }
            return fd;
        }
    }
}
