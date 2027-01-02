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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.batch.SegmentDelivery;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongHashSet;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Comparator;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * End-to-end and white-box regression tests for Module M4 (native storage explicit-IO,
 * posting index scan, and EXPLAIN ANALYZE) audit fixes.
 */
public class BatchM4StorageFixesTest extends AbstractCairoTest {

    @Test
    public void testEmitFilterRowsClearsUnreadColumnsAndMultiPartitionScan() throws Exception {
        for (boolean isDirect : new boolean[]{false, true}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE t_unread_wb AS (
                            SELECT x::INT k,
                                   'short_' || (x % 10) v,
                                   rpad(x::VARCHAR, 256, 'w')::VARCHAR wide,
                                   ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP ts
                            FROM long_sequence(200)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                execute("""
                        CREATE TABLE t_unread AS (
                            SELECT x::INT k,
                                   'short_' || (x % 10) v,
                                   rpad(x::VARCHAR, 256, 'w')::VARCHAR wide,
                                   ('2024-01-01'::TIMESTAMP + (x - 1) * 43_200_000L)::TIMESTAMP ts
                            FROM long_sequence(6_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                // White-box verification: emitFilterRows must clear stale unread ColumnView + owners.
                final BufferOwner staleOwner = new BufferOwner() {
                    @Override
                    public long getCapacity() {
                        return 0;
                    }

                    @Override
                    protected @Nullable Throwable free(@Nullable Throwable failure) {
                        return failure;
                    }

                    @Override
                    protected @Nullable MemoryTracker getMemoryTracker() {
                        return null;
                    }
                };
                try (TableReader reader = engine.getReader("t_unread_wb")) {
                    BatchOperatorWhiteBoxVerifiers.verifyIoMorselSourceEmitFilterRowsClearsUnreadColumn(
                            sqlExecutionContext,
                            reader,
                            TestUtils.tableDescriptor(reader.getMetadata()),
                            staleOwner
                    );
                }

                // End-to-end multi-partition scan with late filter + retained wide column (unread by scan).
                final String sql = "SELECT k, v, wide FROM t_unread WHERE k % 17 = 0 ORDER BY k";
                final StringSink expected = new StringSink();
                expected.put("k\tv\twide\n");
                for (int k = 17; k <= 6_000; k += 17) {
                    expected.put(k).put("\tshort_").put(k % 10).put('\t');
                    appendRpad(expected, k, 256, 'w');
                    expected.put('\n');
                }
                withQueryEngine(QueryEngine.BATCH, () -> {
                    final StringSink actual = new StringSink();
                    printSql(sql, actual);
                    TestUtils.assertEquals("direct=" + isDirect, expected, actual);
                });
                execute("DROP TABLE t_unread_wb");
                execute("DROP TABLE t_unread");
            });
        }
    }

    @Test
    public void testEmptyPayloadWithUnmeasuredVarSizeFilterAndWindowByteLimitOne() throws Exception {
        for (boolean isDirect : new boolean[]{false, true}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE t_empty_payload AS (
                            SELECT ('val_' || x)::VARCHAR v,
                                   rpad(x::VARCHAR, 256, 'p')::VARCHAR wide,
                                   ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                            FROM long_sequence(200)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                // White-box check for both M4-M1 (empty payloadColumns + unmeasured var-size filter -> 0 late windows)
                // and M4-H3 (setWindowByteLimit(1) clamps to 2 -> window.getByteLimit() == 1 > 0).
                try (TableReader reader = engine.getReader("t_empty_payload")) {
                    BatchOperatorWhiteBoxVerifiers.verifyIoMorselSourceEmptyPayloadAndWindowByteLimitOne(
                            sqlExecutionContext,
                            reader,
                            TestUtils.tableDescriptor(reader.getMetadata())
                    );
                }

                // End-to-end SQL check under batchReadWindowByteLimit = 1 (M4-H3 under both -ea and -da!).
                node1.getConfigurationOverrides().setBatchReadWindowByteLimit(1);
                try {
                    final String ascExpected = expectedEmptyPayloadRows(true);
                    final String descExpected = expectedEmptyPayloadRows(false);
                    for (String[] testCase : new String[][]{
                            {"SELECT v, wide FROM t_empty_payload WHERE length(v) > 6", ascExpected},
                            {"SELECT v, wide FROM t_empty_payload WHERE length(v) > 6 ORDER BY ts DESC", descExpected},
                            {"SELECT v, wide FROM t_empty_payload WHERE length(v) > 6 ORDER BY v", ascExpected}
                    }) {
                        withQueryEngine(QueryEngine.BATCH, () -> {
                            final StringSink actual = new StringSink();
                            printSql(testCase[0], actual);
                            TestUtils.assertEquals("direct=" + isDirect + " sql=" + testCase[0], testCase[1], actual);
                        });
                    }
                } finally {
                    node1.getConfigurationOverrides().setBatchReadWindowByteLimit(0);
                }
                execute("DROP TABLE t_empty_payload");
            });
        }
    }

    @Test
    public void testExplainAnalyzeMetadataOnlyCountOmitsBytesReadInExplicitIo() throws Exception {
        for (String mode : new String[]{"mmap", "io", "direct_io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE t_meta AS (
                            SELECT x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                            FROM long_sequence(500)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                withQueryEngine(QueryEngine.BATCH, () -> {
                    // M15-L2: metadata-only COUNT() has no claimed morsels -> matches mmap (0 B, no native format).
                    final StringSink countText = new StringSink();
                    printSql("EXPLAIN ANALYZE SELECT count() FROM t_meta", countText);
                    TestUtils.assertContains(mode + "\n" + countText, "read mode: " + mode + "\n");
                    TestUtils.assertContains(mode + "\n" + countText, "bytes read: 0 B\n");
                    TestUtils.assertNotContains(mode + "\n" + countText, "(native)");

                    // All-pruned interval scan with 0 output rows still reports bytes read: 0 B.
                    final StringSink prunedText = new StringSink();
                    printSql("EXPLAIN ANALYZE SELECT sum(x) FROM t_meta WHERE ts IN '2099-01-01'", prunedText);
                    TestUtils.assertContains(mode + "\n" + prunedText, "bytes read: 0 B");

                    // Real full scan reports read mode and bytes read.
                    final StringSink scanText = new StringSink();
                    printSql("EXPLAIN ANALYZE SELECT sum(x) FROM t_meta", scanText);
                    TestUtils.assertContains(mode + "\n" + scanText, "read mode: " + mode + " (native)");
                    TestUtils.assertContains(mode + "\n" + scanText, "bytes read: ");
                });
                execute("DROP TABLE t_meta");
            });
        }
    }

    @Test
    public void testIoMorselReaderCloseBestEffortOnCleanupFailure() throws Exception {
        // M4-M2: when releasing columnSource/partition fails on close, IoMorselReader.close() must still
        // close rowGroupSource and deltaSource cleanly with zero native memory leaks.
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        final LongHashSet trackedFds = new LongHashSet();
        final AtomicBoolean failNextClose = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                final boolean closed = super.close(fd);
                if (trackedFds.remove(fd) != -1 && failNextClose.compareAndSet(true, false)) {
                    return false;
                }
                return closed;
            }

            @Override
            public long openRONoCache(LPSZ name) {
                final long fd = super.openRONoCache(name);
                if (fd >= 0 && Utf8s.containsAscii(name, "t_close_fail~") && Utf8s.endsWithAscii(name, Files.SEPARATOR + "x.d")) {
                    trackedFds.add(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            engine.clear();
            execute("""
                    CREATE TABLE t_close_fail AS (
                        SELECT x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            // Add a Parquet partition so rowGroupSource is also opened and holds native memory.
            execute("INSERT INTO t_close_fail VALUES (999, '2024-01-05T00:00:00.000000Z')");
            execute("ALTER TABLE t_close_fail CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            withQueryEngine(QueryEngine.BATCH, () -> {
                final RecordCursorFactory factory = select("SELECT sum(x) FROM t_close_fail");
                final RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                try {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(6_049L, cursor.getRecord().getLong(0));
                    failNextClose.set(true);
                } finally {
                    try {
                        cursor.close();
                    } catch (CairoException ignore) {
                        // Close failure injected on native FD; factory.close() must still free all sub-sources.
                    }
                    try {
                        factory.close();
                    } catch (CairoException ignore) {
                        // Expected cleanup failure surfaced cleanly after best-effort close of all sub-sources.
                    }
                }
            });
            Assert.assertEquals(0, engine.getBusyReaderCount());
            execute("DROP TABLE t_close_fail");
        });
    }

    @Test
    public void testLatestOnMultiGenerationSparseEfPostingIndex() throws Exception {
        // M4-C1 end-to-end SQL regression: multi-generation sparse Elias-Fano posting index (with covering column)
        // must never silently drop the newest sparse generation during LATEST ON!
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_ROW_ID_ENCODING, "ef");
        setProperty(PropertyKey.CAIRO_POSTING_SEAL_GEN_THRESHOLD, 100);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_ef_latest (
                        s SYMBOL CAPACITY 32 INDEX TYPE POSTING INCLUDE (v),
                        v LONG,
                        extra VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            // 3 separate commits into the same active partition -> 3 sparse EF generations!
            execute("""
                    INSERT INTO t_ef_latest
                    SELECT ('k' || (x % 4))::SYMBOL, x, 'g0_' || x, ('2024-01-01T00:00:00Z'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP
                    FROM long_sequence(80)""");
            execute("""
                    INSERT INTO t_ef_latest
                    SELECT ('k' || (x % 3))::SYMBOL, 1_000 + x, 'g1_' || x, ('2024-01-01T01:00:00Z'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP
                    FROM long_sequence(60)""");
            execute("""
                    INSERT INTO t_ef_latest
                    SELECT ('k' || (x % 2))::SYMBOL, 2_000 + x, 'g2_' || x, ('2024-01-01T02:00:00Z'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP
                    FROM long_sequence(40)""");

            final String expectedLatest = """
                    s\tv\tts
                    k0\t2040\t2024-01-01T02:00:40.000000Z
                    k1\t2039\t2024-01-01T02:00:39.000000Z
                    k2\t1059\t2024-01-01T01:00:59.000000Z
                    k3\t79\t2024-01-01T00:01:19.000000Z
                    """;
            final String expectedLatestExtra = """
                    s\tv\textra\tts
                    k0\t2040\tg2_40\t2024-01-01T02:00:40.000000Z
                    k1\t2039\tg2_39\t2024-01-01T02:00:39.000000Z
                    k2\t1059\tg1_59\t2024-01-01T01:00:59.000000Z
                    k3\t79\tg0_79\t2024-01-01T00:01:19.000000Z
                    """;
            final String expectedBefore0130 = """
                    s\tv\tts
                    k0\t1060\t2024-01-01T01:01:00.000000Z
                    k1\t1058\t2024-01-01T01:00:58.000000Z
                    k2\t1059\t2024-01-01T01:00:59.000000Z
                    k3\t79\t2024-01-01T00:01:19.000000Z
                    """;
            for (String[] testCase : new String[][]{
                    {"SELECT s, v, ts FROM t_ef_latest LATEST ON ts PARTITION BY s ORDER BY s", expectedLatest},
                    {"SELECT s, v, extra, ts FROM t_ef_latest LATEST ON ts PARTITION BY s ORDER BY s", expectedLatestExtra},
                    {"SELECT s, v, ts FROM t_ef_latest WHERE s IN ('k0', 'k1', 'k2', 'k3') LATEST ON ts PARTITION BY s ORDER BY s", expectedLatest},
                    {"SELECT s, v, ts FROM t_ef_latest WHERE ts < '2024-01-01T01:30:00Z' LATEST ON ts PARTITION BY s ORDER BY s", expectedBefore0130}
            }) {
                withQueryEngine(QueryEngine.BATCH, () -> {
                    final StringSink actual = new StringSink();
                    printSql(testCase[0], actual);
                    TestUtils.assertEquals(testCase[0], testCase[1], actual);
                });
            }
            execute("DROP TABLE t_ef_latest");
        });
    }

    @Test
    public void testShortVarcharOnlyOrderByDoesNotRefetchFromDisk() throws Exception {
        // M4-H1: non-scan-order var-size-only queries must measure var-size column widths so short/inlined
        // VARCHARs are copied directly rather than located and randomly refetched from disk.
        for (boolean isDirect : new boolean[]{false, true}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE t_vc AS (
                            SELECT ('a' || (x % 100))::VARCHAR a_vc,
                                   ('b' || (x % 50))::VARCHAR b_vc,
                                   rpad(x::VARCHAR, 256, 'w')::VARCHAR wide_vc,
                                   rpad(x::VARCHAR, 4_200, 'x')::VARCHAR xl_vc,
                                   ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                            FROM long_sequence(500)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                final Integer[] sortedXs = new Integer[500];
                for (int i = 0; i < 500; i++) {
                    sortedXs[i] = i + 1;
                }
                Arrays.sort(sortedXs, Comparator.comparing((Integer x) -> "a" + (x % 100)));

                // 1. Short/inlined VARCHAR-only ORDER BY: must NOT locate or refetch from disk!
                final String shortSql = "SELECT a_vc, b_vc FROM t_vc ORDER BY a_vc, b_vc";
                final StringSink expectedShort = new StringSink();
                expectedShort.put("a_vc\tb_vc\n");
                for (int x : sortedXs) {
                    expectedShort.put('a').put(x % 100).put("\tb").put(x % 50).put('\n');
                }
                withQueryEngine(QueryEngine.BATCH, () -> {
                    final PlanAnalysis evidence;
                    try (RecordCursorFactory factory = select(shortSql);
                         BatchMetrics metrics = BatchMetrics.open();
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final StringSink actual = new StringSink();
                        TestUtils.assertCursor(expectedShort, cursor, factory.getMetadata(), true, actual);
                        evidence = metrics.metrics();
                    }
                    Assert.assertEquals("short VARCHAR-only ORDER BY must not refetch (direct=" + isDirect + ")", 0L, evidence.getMetric(Metric.REFETCH_BYTES));
                    Assert.assertEquals("short VARCHAR-only ORDER BY must not locate rows (direct=" + isDirect + ")", 0L, evidence.getMetric(Metric.REFETCHED_ROWS));
                });

                // 2. Moderate-width (256 B < 4 KiB) VARCHAR in unbounded ORDER BY copies sequentially (0 refetch),
                //    while Top-K (LIMIT) still locates and refetches >= 64 B columns, and >= 4 KiB VARCHAR still
                //    locates and refetches in unbounded ORDER BY.
                final String wideSql = "SELECT a_vc, wide_vc FROM t_vc ORDER BY a_vc";
                final String wideTopKSql = "SELECT a_vc, wide_vc FROM t_vc ORDER BY a_vc LIMIT 100";
                final String xlSql = "SELECT a_vc, xl_vc FROM t_vc ORDER BY a_vc";
                final StringSink expectedWide = new StringSink();
                expectedWide.put("a_vc\twide_vc\n");
                final StringSink expectedWideTopK = new StringSink();
                expectedWideTopK.put("a_vc\twide_vc\n");
                final StringSink expectedXl = new StringSink();
                expectedXl.put("a_vc\txl_vc\n");
                for (int i = 0; i < sortedXs.length; i++) {
                    final int x = sortedXs[i];
                    expectedWide.put('a').put(x % 100).put('\t');
                    appendRpad(expectedWide, x, 256, 'w');
                    expectedWide.put('\n');
                    if (i < 100) {
                        expectedWideTopK.put('a').put(x % 100).put('\t');
                        appendRpad(expectedWideTopK, x, 256, 'w');
                        expectedWideTopK.put('\n');
                    }
                    expectedXl.put('a').put(x % 100).put('\t');
                    appendRpad(expectedXl, x, 4_200, 'x');
                    expectedXl.put('\n');
                }
                withQueryEngine(QueryEngine.BATCH, () -> {
                    final PlanAnalysis wideEvidence;
                    try (RecordCursorFactory factory = select(wideSql);
                         BatchMetrics metrics = BatchMetrics.open();
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final StringSink actual = new StringSink();
                        TestUtils.assertCursor(expectedWide, cursor, factory.getMetadata(), true, actual);
                        wideEvidence = metrics.metrics();
                    }
                    Assert.assertEquals("moderate 256B VARCHAR unbounded ORDER BY should copy sequentially (direct=" + isDirect + ")",
                            0L, wideEvidence.getMetric(Metric.REFETCH_BYTES));

                    final PlanAnalysis topKEvidence;
                    try (RecordCursorFactory factory = select(wideTopKSql);
                         BatchMetrics metrics = BatchMetrics.open();
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final StringSink actual = new StringSink();
                        TestUtils.assertCursor(expectedWideTopK, cursor, factory.getMetadata(), true, actual);
                        topKEvidence = metrics.metrics();
                    }
                    Assert.assertTrue("256B VARCHAR Top-K ORDER BY should still refetch (direct=" + isDirect + ", bytes=" + topKEvidence.getMetric(Metric.REFETCH_BYTES) + ")",
                            topKEvidence.getMetric(Metric.REFETCH_BYTES) > 0L);

                    final PlanAnalysis xlEvidence;
                    try (RecordCursorFactory factory = select(xlSql);
                         BatchMetrics metrics = BatchMetrics.open();
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final StringSink actual = new StringSink();
                        TestUtils.assertCursor(expectedXl, cursor, factory.getMetadata(), true, actual);
                        xlEvidence = metrics.metrics();
                    }
                    Assert.assertTrue("4200B VARCHAR unbounded ORDER BY should still refetch (direct=" + isDirect + ", bytes=" + xlEvidence.getMetric(Metric.REFETCH_BYTES) + ")",
                            xlEvidence.getMetric(Metric.REFETCH_BYTES) > 0L);
                });
                execute("DROP TABLE t_vc");
            });
        }
    }

    @Test
    public void testSingleThreadNativeExplicitIoUsesInlineFastPath() throws Exception {
        // M4-H4(b): small 1T synchronous native io/direct_io scans must run inline on the calling thread
        // with 0 FileReadPool lock hops, while multi-partition (> 4) scans continue using the worker pool.
        for (boolean isDirect : new boolean[]{false, true}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            assertMemoryLeak(() -> {
                engine.clear();
                Assert.assertEquals(2, engine.getFileReadPool().getWorkerCount());
                Assert.assertFalse(engine.getBatchTestHooks().isSmallDataShared());
                execute("""
                        CREATE TABLE t_inline AS (
                            SELECT x,
                                   ('v_' || x)::VARCHAR v,
                                   ('2024-01-01'::TIMESTAMP + (x - 1) * 60_000_000L)::TIMESTAMP ts
                            FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                final StringSink expectedEvery50 = new StringSink();
                expectedEvery50.put("x\tv\n");
                for (int x = 50; x <= 2_000; x += 50) {
                    expectedEvery50.put(x).put("\tv_").put(x).put('\n');
                }
                final String expectedMode = isDirect ? "direct_io" : "io";
                for (String[] testCase : new String[][]{
                        {"SELECT count(), sum(x), max(v) FROM t_inline WHERE x > 10", "count\tsum\tmax\n1990\t2000945\tv_999\n"},
                        {"SELECT count(), sum(x) FROM t_inline WHERE ts BETWEEN '2024-01-01T01:00:00Z' AND '2024-01-01T23:00:00Z'", "count\tsum\n1321\t952441\n"},
                        {"SELECT x, v FROM t_inline WHERE x % 50 = 0 ORDER BY x", expectedEvery50.toString()}
                }) {
                    final String sql = testCase[0];
                    final String expected = testCase[1];
                    withQueryEngine(QueryEngine.BATCH, () -> {
                        final StringSink actual = new StringSink();
                        printSql(sql, actual);
                        TestUtils.assertEquals("direct=" + isDirect + " sql=" + sql, expected, actual);
                        final StringSink analyzed = new StringSink();
                        printSql("EXPLAIN ANALYZE " + sql, analyzed);
                        TestUtils.assertContains(analyzed, "read mode: " + expectedMode + " (native)");
                        TestUtils.assertContains(analyzed, "bytes read: ");
                    });
                }

                // Multi-partition (> 4 partitions) scan runs through the FileReadPool worker queue.
                execute("""
                        CREATE TABLE t_many_parts AS (
                            SELECT x, ('2024-01-01'::TIMESTAMP + (x - 1) * 86_400_000_000L)::TIMESTAMP ts
                            FROM long_sequence(6)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                final long locksBeforeMany = engine.getFileReadPool().getSubmitLockCount();
                withQueryEngine(QueryEngine.BATCH, () -> {
                    final StringSink actual = new StringSink();
                    printSql("SELECT sum(x) FROM t_many_parts", actual);
                    TestUtils.assertEquals("sum\n21\n", actual);
                });
                Assert.assertTrue("6-partition scan should use FileReadPool workers",
                        engine.getFileReadPool().getSubmitLockCount() > locksBeforeMany);

                execute("DROP TABLE t_inline");
                execute("DROP TABLE t_many_parts");
            });
        }
    }

    @Test
    public void testMultiCoreSmallNativeScanUsesInlineFastPathAndLargeScanUsesPool() throws Exception {
        // R2-H2: on multi-core servers (sharedQueryWorkerCount > 1, readers.size() > 1), DriverSegment
        // propagates driverCount == 1 via ScanInput.setDriverCount -> IoTableScan.setDriverCount so small
        // native scans (<= 2_048 rows, <= 4 partitions) still hit the inline fast path with 0 pool lock hops,
        // while larger scans (> 2_048 rows) preserve async FileReadPool read-ahead.
        for (boolean isDirect : new boolean[]{false, true}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            assertMemoryLeak(() -> {
                final TestWorkerPool workerPool = new TestWorkerPool("m4-inline-multi", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                TestUtils.execute(workerPool, (e, compiler, ctx) -> {
                    Assert.assertEquals(2, e.getFileReadPool().getWorkerCount());
                    Assert.assertTrue("expected multi-driver execution context", BatchRuntime.executionDriverCount(ctx) > 1);
                    e.execute("""
                            CREATE TABLE t_mc_small AS (
                                SELECT x,
                                       ('v_' || x)::VARCHAR v,
                                       rpad(x::VARCHAR, 200, 'w')::VARCHAR wide,
                                       ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP ts
                                FROM long_sequence(1_500)
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
                    e.execute("""
                            CREATE TABLE t_mc_large AS (
                                SELECT x,
                                       ('v_' || x)::VARCHAR v,
                                       ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP ts
                                FROM long_sequence(3_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

                    final StringSink expectedSmallWide = new StringSink();
                    expectedSmallWide.put("x\twide\n");
                    for (int x = 50; x <= 1_500; x += 50) {
                        expectedSmallWide.put(x).put('\t');
                        appendRpad(expectedSmallWide, x, 200, 'w');
                        expectedSmallWide.put('\n');
                    }
                    final StringSink actual = new StringSink();
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    for (String[] testCase : new String[][]{
                            {"SELECT count(), sum(x), max(v) FROM t_mc_small WHERE x > 10", "count\tsum\tmax\n1490\t1125695\tv_999\n"},
                            {"SELECT x, wide FROM t_mc_small WHERE x % 50 = 0 ORDER BY x", expectedSmallWide.toString()}
                    }) {
                        final String sql = testCase[0];
                        actual.clear();
                        try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory();
                             RecordCursor c = f.getCursor(ctx)) {
                            CursorPrinter.println(c, f.getMetadata(), actual);
                        }
                        TestUtils.assertEquals("direct=" + isDirect + " sql=" + sql, testCase[1], actual);
                    }

                    // Larger scan (> INLINE_MAX_ROWS == 2_048) must continue using the async FileReadPool queue.
                    final String largeSql = "SELECT count(), sum(x) FROM t_mc_large WHERE x > 10";
                    final long locksBeforeLarge = e.getFileReadPool().getSubmitLockCount();
                    actual.clear();
                    try (RecordCursorFactory f = compiler.compile(largeSql, ctx).getRecordCursorFactory();
                         RecordCursor c = f.getCursor(ctx)) {
                        CursorPrinter.println(c, f.getMetadata(), actual);
                    }
                    TestUtils.assertEquals("direct=" + isDirect + " largeSql", "count\tsum\n2990\t4501445\n", actual);
                    Assert.assertTrue(
                            "scan above 2_048 rows should use FileReadPool async queue (direct=" + isDirect + ")",
                            e.getFileReadPool().getSubmitLockCount() > locksBeforeLarge
                    );
                    e.execute("DROP TABLE t_mc_small", ctx);
                    e.execute("DROP TABLE t_mc_large", ctx);
                }, configuration, LOG);
            });
        }
    }

    @Test
    public void testUnboundedWindowByteLimitAndTinyMemoryLimitPhaseTwoPayload() throws Exception {
        // R2-H1: (1) setWindowByteLimit(0) must treat 0 as unbounded consistently across firstWindowRows and
        // Phase-2 startPayload() under both -ea and -da; (2) tiny MemoryTracker limits must clamp
        // decodeWindowBytes() to >= 2 and never trip AssertionError when an absent Phase-1 filter column
        // reaches Phase-2 payload reading.
        for (boolean isDirect : new boolean[]{false, true}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE t_r2h1 AS (
                            SELECT x::INT k,
                                   rpad(x::VARCHAR, 256, 'p')::VARCHAR wide,
                                   ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                            FROM long_sequence(200)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                execute("ALTER TABLE t_r2h1 ADD COLUMN absent_f INT");

                // 1. White-box: setWindowByteLimit(0) through Phase-2 startPayload() works cleanly under -ea and -da.
                try (TableReader reader = engine.getReader("t_r2h1")) {
                    BatchOperatorWhiteBoxVerifiers.verifyIoMorselSourceUnboundedWindowLimitThroughPhaseTwoPayload(
                            sqlExecutionContext,
                            reader,
                            TestUtils.tableDescriptor(reader.getMetadata())
                    );
                }

                // 2. Tiny MemoryTracker limits clamp SegmentDelivery.Headless.decodeWindowBytes() to >= 2
                //    and fail absent-filter Phase-2 queries with a clean memory-limit error (never AssertionError).
                for (long tinyLimit : new long[]{4L, 16L}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, tinyLimit);
                    try {
                        try (MemoryTracker tinyTracker = engine.getMemoryTrackerProvider().acquire(
                                sqlExecutionContext.getSecurityContext(),
                                0,
                                MemoryTrackerWorkload.QUERY
                        )) {
                            Assert.assertEquals(tinyLimit, tinyTracker.getEffectiveLimit());
                            Assert.assertTrue(
                                    "Headless.decodeWindowBytes must clamp tiny limit " + tinyLimit + " to >= 2",
                                    SegmentDelivery.Headless.decodeWindowBytes(tinyTracker, 4) >= 2L
                            );
                        }
                        withQueryEngine(QueryEngine.BATCH, () -> {
                            try (RecordCursorFactory factory = select("SELECT absent_f, wide FROM t_r2h1 WHERE absent_f IS NULL");
                                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    cursor.getRecord().getVarcharA(1);
                                }
                                Assert.fail("expected memory limit failure under tiny limit " + tinyLimit);
                            } catch (CairoException e) {
                                // Clean memory limit failure — never AssertionError under -ea or silent stall under -da.
                                Assert.assertTrue("unexpected CairoException: " + e.getMessage(),
                                        e.getMessage().contains("memory") || e.getMessage().contains("limit"));
                            }
                        });
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                }

                // Confirm normal unbounded execution still succeeds cleanly after tiny-limit failures.
                final String verifySql = "SELECT count(), sum(length(wide)) FROM t_r2h1 WHERE absent_f IS NULL";
                withQueryEngine(QueryEngine.BATCH, () -> {
                    final StringSink actual = new StringSink();
                    printSql(verifySql, actual);
                    TestUtils.assertEquals("direct=" + isDirect, "count\tsum\n200\t51200\n", actual);
                });

                execute("DROP TABLE t_r2h1");
            });
        }
    }

    private static void appendRpad(StringSink sink, int value, int width, char pad) {
        final int start = sink.length();
        sink.put(value);
        for (int n = width - (sink.length() - start); n > 0; n--) {
            sink.put(pad);
        }
    }

    private static String expectedEmptyPayloadRows(boolean isAscending) {
        final StringSink sink = new StringSink();
        sink.put("v\twide\n");
        final int start = isAscending ? 100 : 200;
        final int end = isAscending ? 200 : 100;
        final int step = isAscending ? 1 : -1;
        for (int x = start; x != end + step; x += step) {
            sink.put("val_").put(x).put('\t');
            appendRpad(sink, x, 256, 'p');
            sink.put('\n');
        }
        return sink.toString();
    }
}
