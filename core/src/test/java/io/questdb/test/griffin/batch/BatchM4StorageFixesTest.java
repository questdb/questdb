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
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.batch.SegmentDelivery;
import io.questdb.griffin.batch.scan.ScanTestHooks;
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

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * End-to-end and white-box regression tests for Module M4 (native storage explicit-IO,
 * posting index scan, and EXPLAIN ANALYZE) audit fixes.
 */
public class BatchM4StorageFixesTest extends AbstractCairoTest {

    @Test
    public void testEmitFilterRowsClearsUnreadColumnsAndMultiPartitionScan() throws Exception {
        for (boolean isDirect : new boolean[]{false, true}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, String.valueOf(isDirect));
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
                    ScanTestHooks.verifyIoMorselSourceEmitFilterRowsClearsUnreadColumn(
                            sqlExecutionContext,
                            reader,
                            TestUtils.tableDescriptor(reader.getMetadata()),
                            staleOwner
                    );
                }

                // End-to-end multi-partition scan with late filter + retained wide column (unread by scan).
                final String sql = "SELECT k, v, wide FROM t_unread WHERE k % 17 = 0 ORDER BY k";
                final StringSink expected = new StringSink();
                withQueryEngine(QueryEngine.LEGACY, () -> printSql(sql, expected));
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
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, String.valueOf(isDirect));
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
                    ScanTestHooks.verifyIoMorselSourceEmptyPayloadAndWindowByteLimitOne(
                            sqlExecutionContext,
                            reader,
                            TestUtils.tableDescriptor(reader.getMetadata())
                    );
                }

                // End-to-end SQL check under batchReadWindowByteLimit = 1 (M4-H3 under both -ea and -da!).
                node1.getConfigurationOverrides().setBatchReadWindowByteLimit(1);
                try {
                    for (String sql : new String[]{
                            "SELECT v, wide FROM t_empty_payload WHERE length(v) > 6",
                            "SELECT v, wide FROM t_empty_payload WHERE length(v) > 6 ORDER BY ts DESC",
                            "SELECT v, wide FROM t_empty_payload WHERE length(v) > 6 ORDER BY v"
                    }) {
                        final StringSink expected = new StringSink();
                        withQueryEngine(QueryEngine.LEGACY, () -> printSql(sql, expected));
                        withQueryEngine(QueryEngine.BATCH, () -> {
                            final StringSink actual = new StringSink();
                            printSql(sql, actual);
                            TestUtils.assertEquals("direct=" + isDirect + " sql=" + sql, expected, actual);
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
        for (String[] modeSpec : new String[][]{
                {"mmap", "false", "mmap"},
                {"io", "false", "io"},
                {"io", "true", "direct_io"}
        }) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, modeSpec[0]);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, modeSpec[1]);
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
                    TestUtils.assertContains(modeSpec[2] + "\n" + countText, "read mode: " + modeSpec[2] + "\n");
                    TestUtils.assertContains(modeSpec[2] + "\n" + countText, "bytes read: 0 B\n");
                    TestUtils.assertNotContains(modeSpec[2] + "\n" + countText, "(native)");

                    // All-pruned interval scan with 0 output rows still reports bytes read: 0 B.
                    final StringSink prunedText = new StringSink();
                    printSql("EXPLAIN ANALYZE SELECT sum(x) FROM t_meta WHERE ts IN '2099-01-01'", prunedText);
                    TestUtils.assertContains(modeSpec[2] + "\n" + prunedText, "bytes read: 0 B");

                    // Real full scan reports read mode and bytes read.
                    final StringSink scanText = new StringSink();
                    printSql("EXPLAIN ANALYZE SELECT sum(x) FROM t_meta", scanText);
                    TestUtils.assertContains(modeSpec[2] + "\n" + scanText, "read mode: " + modeSpec[2] + " (native)");
                    TestUtils.assertContains(modeSpec[2] + "\n" + scanText, "bytes read: ");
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

            for (String sql : new String[]{
                    "SELECT s, v, ts FROM t_ef_latest LATEST ON ts PARTITION BY s ORDER BY s",
                    "SELECT s, v, extra, ts FROM t_ef_latest LATEST ON ts PARTITION BY s ORDER BY s",
                    "SELECT s, v, ts FROM t_ef_latest WHERE s IN ('k0', 'k1', 'k2', 'k3') LATEST ON ts PARTITION BY s ORDER BY s",
                    "SELECT s, v, ts FROM t_ef_latest WHERE ts < '2024-01-01T01:30:00Z' LATEST ON ts PARTITION BY s ORDER BY s"
            }) {
                final StringSink expected = new StringSink();
                withQueryEngine(QueryEngine.LEGACY, () -> printSql(sql, expected));
                withQueryEngine(QueryEngine.BATCH, () -> {
                    final StringSink actual = new StringSink();
                    printSql(sql, actual);
                    TestUtils.assertEquals(sql, expected, actual);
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
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, String.valueOf(isDirect));
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE t_vc AS (
                            SELECT ('a' || (x % 100))::VARCHAR a_vc,
                                   ('b' || (x % 50))::VARCHAR b_vc,
                                   rpad(x::VARCHAR, 256, 'w')::VARCHAR wide_vc,
                                   ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                            FROM long_sequence(500)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                // 1. Short/inlined VARCHAR-only ORDER BY: must NOT locate or refetch from disk!
                final String shortSql = "SELECT a_vc, b_vc FROM t_vc ORDER BY a_vc, b_vc";
                final StringSink expectedShort = new StringSink();
                withQueryEngine(QueryEngine.LEGACY, () -> printSql(shortSql, expectedShort));
                withQueryEngine(QueryEngine.BATCH, () -> {
                    try (RecordCursorFactory factory = select(shortSql);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final StringSink actual = new StringSink();
                        TestUtils.assertCursor(expectedShort, cursor, factory.getMetadata(), true, actual);
                        final ExchangeEvidence evidence = new ExchangeEvidence();
                        ((BatchRecordCursorFactory) factory.getBaseFactory()).readExchangeEvidence(evidence);
                        Assert.assertEquals("short VARCHAR-only ORDER BY must not refetch (direct=" + isDirect + ")", 0L, evidence.getRefetchBytes());
                        Assert.assertEquals("short VARCHAR-only ORDER BY must not locate rows (direct=" + isDirect + ")", 0L, evidence.getRefetchedRows());
                    }
                });

                // 2. Wide VARCHAR in non-scan-order ORDER BY: MUST still locate and refetch from disk!
                final String wideSql = "SELECT a_vc, wide_vc FROM t_vc ORDER BY a_vc";
                final StringSink expectedWide = new StringSink();
                withQueryEngine(QueryEngine.LEGACY, () -> printSql(wideSql, expectedWide));
                withQueryEngine(QueryEngine.BATCH, () -> {
                    try (RecordCursorFactory factory = select(wideSql);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final StringSink actual = new StringSink();
                        TestUtils.assertCursor(expectedWide, cursor, factory.getMetadata(), true, actual);
                        final ExchangeEvidence evidence = new ExchangeEvidence();
                        ((BatchRecordCursorFactory) factory.getBaseFactory()).readExchangeEvidence(evidence);
                        Assert.assertTrue("wide VARCHAR ORDER BY should still refetch (direct=" + isDirect + ", bytes=" + evidence.getRefetchBytes() + ")",
                                evidence.getRefetchBytes() > 0L);
                    }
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
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, String.valueOf(isDirect));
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

                final String expectedMode = isDirect ? "direct_io" : "io";
                for (String sql : new String[]{
                        "SELECT count(), sum(x), max(v) FROM t_inline WHERE x > 10",
                        "SELECT count(), sum(x) FROM t_inline WHERE ts BETWEEN '2024-01-01T01:00:00Z' AND '2024-01-01T23:00:00Z'",
                        "SELECT x, v FROM t_inline WHERE x % 50 = 0 ORDER BY x"
                }) {
                    final StringSink expected = new StringSink();
                    withQueryEngine(QueryEngine.LEGACY, () -> printSql(sql, expected));
                    final long locksBefore = engine.getFileReadPool().getSubmitLockCount();
                    withQueryEngine(QueryEngine.BATCH, () -> {
                        final StringSink actual = new StringSink();
                        printSql(sql, actual);
                        TestUtils.assertEquals("direct=" + isDirect + " sql=" + sql, expected, actual);
                        final StringSink analyzed = new StringSink();
                        printSql("EXPLAIN ANALYZE " + sql, analyzed);
                        TestUtils.assertContains(analyzed, "read mode: " + expectedMode + " (native)");
                        TestUtils.assertContains(analyzed, "bytes read: ");
                    });
                    Assert.assertEquals("small 1T native explicit-IO scan must avoid FileReadPool hops (direct="
                            + isDirect + ", sql=" + sql + ")", locksBefore, engine.getFileReadPool().getSubmitLockCount());
                }

                // Multi-partition (> 4 partitions) scan falls back cleanly to FileReadPool worker execution.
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
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, String.valueOf(isDirect));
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

                    final StringSink expected = new StringSink();
                    final StringSink actual = new StringSink();
                    for (String sql : new String[]{
                            "SELECT count(), sum(x), max(v) FROM t_mc_small WHERE x > 10",
                            "SELECT x, wide FROM t_mc_small WHERE x % 50 = 0 ORDER BY x"
                    }) {
                        expected.clear();
                        ctx.setQueryEngine(QueryEngine.LEGACY);
                        try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory();
                             RecordCursor c = f.getCursor(ctx)) {
                            CursorPrinter.println(c, f.getMetadata(), expected);
                        }
                        final long locksBefore = e.getFileReadPool().getSubmitLockCount();
                        actual.clear();
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory();
                             RecordCursor c = f.getCursor(ctx)) {
                            CursorPrinter.println(c, f.getMetadata(), actual);
                        }
                        TestUtils.assertEquals("direct=" + isDirect + " sql=" + sql, expected, actual);
                        Assert.assertEquals(
                                "multi-core small native scan must take inline fast path (direct=" + isDirect + ", sql=" + sql + ")",
                                locksBefore,
                                e.getFileReadPool().getSubmitLockCount()
                        );
                    }

                    // Larger scan (> INLINE_MAX_ROWS == 2_048) must continue using the async FileReadPool queue.
                    final String largeSql = "SELECT count(), sum(x) FROM t_mc_large WHERE x > 10";
                    expected.clear();
                    ctx.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory f = compiler.compile(largeSql, ctx).getRecordCursorFactory();
                         RecordCursor c = f.getCursor(ctx)) {
                        CursorPrinter.println(c, f.getMetadata(), expected);
                    }
                    final long locksBeforeLarge = e.getFileReadPool().getSubmitLockCount();
                    actual.clear();
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory f = compiler.compile(largeSql, ctx).getRecordCursorFactory();
                         RecordCursor c = f.getCursor(ctx)) {
                        CursorPrinter.println(c, f.getMetadata(), actual);
                    }
                    TestUtils.assertEquals("direct=" + isDirect + " largeSql", expected, actual);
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
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, String.valueOf(isDirect));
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
                    ScanTestHooks.verifyIoMorselSourceUnboundedWindowLimitThroughPhaseTwoPayload(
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
                final StringSink expected = new StringSink();
                withQueryEngine(QueryEngine.LEGACY, () -> printSql(verifySql, expected));
                withQueryEngine(QueryEngine.BATCH, () -> {
                    final StringSink actual = new StringSink();
                    printSql(verifySql, actual);
                    TestUtils.assertEquals("direct=" + isDirect, expected, actual);
                });

                execute("DROP TABLE t_r2h1");
            });
        }
    }
}
