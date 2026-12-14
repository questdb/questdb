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

package io.questdb.test.griffin.engine.join;

import io.questdb.DefaultFactoryProvider;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.sql.async.WorkStealingStrategy;
import io.questdb.cairo.sql.async.WorkStealingStrategyFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.join.UnnestRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilterAtom;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The workers of a parallel filter count the rows that UNNEST returns for the rows of their page frames, for a
 * negative LIMIT over UNNEST, each with a copy of the UNNEST expressions of its own, see AsyncFilterFanOut. The
 * query thread only collects the counts. Every test runs on a pool of workers, and the owner of a query that a
 * test gates waits until a worker took a copy, see FanOutGatedStrategy, so that a worker counts at least one
 * page frame. Tables of 2_000 rows span 20 page frames of 100 rows.
 */
public class UnnestFanOutWorkerTest extends AbstractCairoTest {
    private static final String JSON_HEADER = "id\tv\n";
    // every row passes the filter, x runs from 1
    private static final String JSON_SQL = "SELECT t.id, u.v FROM tw t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0";
    private static final int WORKER_COUNT = 4;
    // counts down when the owner of a gated query starts to wait for a worker to take a copy, see FanOutGatedStrategy
    private static volatile CountDownLatch ownerWaiting;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        // one reduce queue, which the query threads of parallel queries steal the tasks of each other from
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testBindVariableLimit() throws Exception {
        // One factory reads with negative, positive and NULL limits, and with a negative one beyond
        // cairo.sql.max.negative.limit: only a negative LIMIT within it counts the rows above the scan, and a
        // read that counts none returns the rows of the filter, not the pairs of a counting read.
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 50);
        withPool(context -> {
            createJsonTable();
            bindVariableService.clear();
            bindVariableService.setLong(0, -3);
            try (RecordCursorFactory factory = select(JSON_SQL + " LIMIT $1", context)) {
                for (int i = 0; i < 2; i++) {
                    assertBoundRows(factory, context, -3, JSON_HEADER + "3\t3\n4\t4\n5\t5\n");
                    assertBoundRows(factory, context, 2, JSON_HEADER + "1\t1\n2\t2\n");
                    assertBoundRows(factory, context, Numbers.LONG_NULL, JSON_HEADER + "1\t1\n2\t2\n3\t3\n4\t4\n5\t5\n");
                    assertBoundRows(factory, context, -100, JSON_HEADER + "1\t1\n2\t2\n3\t3\n4\t4\n5\t5\n");
                    assertBoundRows(factory, context, -1, JSON_HEADER + "5\t5\n");
                }
            }
        });
    }

    @Test
    public void testErrorOutsideLimitWindowPartialFrameConcurrentWave() throws Exception {
        // Partition 2024-01-03 (task 0) has an empty array so Wave 1 yields 0 rows and keeps
        // remainingRowLimit=10. Wave 2 dispatches Day 2 (task 1, 6 valid rows) and Day 1 (task 2,
        // 6 valid newer rows followed by 2 failing older rows) concurrently. Deterministic hooks
        // force task 2 to record its deferred error before task 1 is collected, so when the active
        // sequence advances to task 2, nextReduced() must deliver task 2's valid prefix rows
        // instead of throwing the deferred error immediately.
        final String partialSql = "SELECT t.id, u.v FROM tp t, UNNEST(t.a * t.b) u(v) WHERE t.x > 10";
        final String expectedPartial = """
                id\tv
                7\t14.0
                8\t16.0
                9\t18.0
                10\t20.0
                11\t22.0
                12\t24.0
                13\t26.0
                14\t28.0
                15\t30.0
                16\t32.0
                """;
        withPool(context -> {
            createErrorPartialFrameTable();
            execute("INSERT INTO tp VALUES (100, 20, ARRAY[]::DOUBLE[], ARRAY[]::DOUBLE[], '2024-01-03T00:01:00.000000Z')");
            final AtomicBoolean isWaitingForTask2Error = new AtomicBoolean();
            final AtomicBoolean isTask2ErrorRecorded = new AtomicBoolean();
            PageFrameSequence.setPerFrameErrorHookForTesting(taskIndex -> {
                if (taskIndex == 2) {
                    isTask2ErrorRecorded.set(true);
                }
            });
            PageFrameSequence.setReducedCheckHookForTesting(taskIndex -> {
                if (taskIndex == 1 && isWaitingForTask2Error.get()) {
                    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                    while (!isTask2ErrorRecorded.get()) {
                        if (System.nanoTime() > deadline) {
                            throw new AssertionError("task 2 did not record deferred error before task 1 collection");
                        }
                        Os.pause();
                    }
                }
            });
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    context.setJitMode(jitMode);
                    isTask2ErrorRecorded.set(false);
                    isWaitingForTask2Error.set(true);
                    try {
                        assertRows(context, partialSql + " LIMIT -10", expectedPartial);
                    } finally {
                        isWaitingForTask2Error.set(false);
                    }
                    Assert.assertTrue("expected task 2 deferred error to be recorded during Wave 2", isTask2ErrorRecorded.get());
                    assertFails(context, partialSql + " LIMIT -13", "arrays have incompatible shapes [leftShape=[3], rightShape=[2]]");
                }
            } finally {
                PageFrameSequence.setReducedCheckHookForTesting(null);
                PageFrameSequence.setPerFrameErrorHookForTesting(null);
            }
        });
    }

    @Test
    public void testErrorOutsideLimitWindowPartialFrameSingleWorker() throws Exception {
        // Zero speculative dispatch (1 worker, dispatchLimit = 1): exercises local reduction of
        // Frame 1 after Frame 0 already yielded 6 rows.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
        final String partialSql = "SELECT t.id, u.v FROM tp t, UNNEST(t.a * t.b) u(v) WHERE t.x > 10";
        final String expectedPartial = """
                id\tv
                7\t14.0
                8\t16.0
                9\t18.0
                10\t20.0
                11\t22.0
                12\t24.0
                13\t26.0
                14\t28.0
                15\t30.0
                16\t32.0
                """;
        assertMemoryLeak(() -> {
            createErrorPartialFrameTable();
            try (SqlExecutionContextImpl singleContext = new SqlExecutionContextImpl(engine, 1)
                    .with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, null)) {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    singleContext.setJitMode(jitMode);
                    assertRows(singleContext, partialSql + " LIMIT -10", expectedPartial);
                    assertFails(singleContext, partialSql + " LIMIT -13", "arrays have incompatible shapes [leftShape=[3], rightShape=[2]]");
                }
            }
        });
    }

    @Test
    public void testFuzzAgainstModel() throws Exception {
        // JSON documents and arrays of zero to three elements, NULL in one row of five, empty arrays written as
        // [] and [ ], a NULL x in one row of ten; a model of the table gives the rows of every LIMIT, through the
        // JIT and the Java filter, over page frames of random size
        final Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1 + rnd.nextInt(8));
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 8 + rnd.nextInt(120));
        withPool(context -> {
            for (int iteration = 0; iteration < 10; iteration++) {
                context.setJitMode(rnd.nextBoolean() ? SqlJitMode.JIT_MODE_ENABLED : SqlJitMode.JIT_MODE_DISABLED);
                execute("DROP TABLE IF EXISTS tf");
                execute("CREATE TABLE tf (x INT, arr DOUBLE[], j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                final int rowCount = 1 + rnd.nextInt(1_000);
                final int threshold = rnd.nextInt(10);
                final StringBuilder insert = new StringBuilder("INSERT INTO tf VALUES ");
                final StringBuilder expectedArray = new StringBuilder();
                final StringBuilder expectedJson = new StringBuilder();
                final int[] expectedRowStarts = new int[rowCount * 3 + 1];
                final int[] expectedJsonRowStarts = new int[rowCount * 3 + 1];
                int expectedRowCount = 0;
                for (int r = 0; r < rowCount; r++) {
                    final boolean isNullX = rnd.nextInt(10) == 0;
                    final int x = rnd.nextInt(15);
                    final boolean isNull = rnd.nextInt(5) == 0;
                    final int len = rnd.nextInt(4);
                    if (r > 0) {
                        insert.append(',');
                    }
                    insert.append('(').append(isNullX ? "NULL" : Integer.toString(x)).append(',');
                    final StringBuilder json = new StringBuilder();
                    if (isNull) {
                        insert.append("NULL,NULL");
                    } else {
                        insert.append("ARRAY[");
                        json.append(len == 0 && rnd.nextBoolean() ? "[ " : "[");
                        for (int e = 0; e < len; e++) {
                            if (e > 0) {
                                insert.append(',');
                                json.append(',');
                            }
                            insert.append(r).append(".5");
                            json.append(r);
                        }
                        insert.append(']');
                        if (len == 0) {
                            insert.append("::DOUBLE[]");
                        }
                        json.append(']');
                        insert.append(",'").append(json).append('\'');
                    }
                    // one row an hour, so the table spans several DAY partitions
                    insert.append(',').append((long) r * 3_600_000_000L).append("::TIMESTAMP)");
                    if (!isNullX && x > threshold && !isNull) {
                        for (int e = 0; e < len; e++) {
                            expectedRowStarts[expectedRowCount] = expectedArray.length();
                            expectedJsonRowStarts[expectedRowCount] = expectedJson.length();
                            expectedRowCount++;
                            expectedArray.append(x).append('\t').append(r).append(".5\n");
                            expectedJson.append(x).append('\t').append(r).append('\n');
                        }
                    }
                }
                expectedRowStarts[expectedRowCount] = expectedArray.length();
                expectedJsonRowStarts[expectedRowCount] = expectedJson.length();
                execute(insert);
                final String arraySql = "SELECT t.x, u.val FROM tf t, UNNEST(t.arr) u(val) WHERE t.x > " + threshold;
                final String jsonSql = "SELECT t.x, u.v FROM tf t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > " + threshold;
                for (int k = 0; k < 4; k++) {
                    final int n = 1 + rnd.nextInt(expectedRowCount + 3);
                    final int from = Math.max(0, expectedRowCount - n);
                    assertRows(context, arraySql + " LIMIT -" + n, "x\tval\n" + expectedArray.substring(expectedRowStarts[from], expectedRowStarts[expectedRowCount]));
                    assertRows(context, jsonSql + " LIMIT -" + n, "x\tv\n" + expectedJson.substring(expectedJsonRowStarts[from], expectedJsonRowStarts[expectedRowCount]));
                }
            }
        });
    }

    @Test
    public void testJsonNegativeLimitEmptyTableReleasesCleanly() throws Exception {
        withPool(context -> {
            execute("CREATE TABLE te_empty (id INT, x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT t.id, u.v FROM te_empty t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -5";
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                context.setJitMode(jitMode);
                assertRows(context, sql, JSON_HEADER);
            }
        });
    }

    @Test
    public void testParallelQueries() throws Exception {
        // Two queries read at the same time on the pool, so a query thread that waits for its own frames can
        // count a frame of the other query, with a copy of the other query.
        withPool(context -> {
            createJsonTable();
            final int threadCount = 2;
            final CyclicBarrier start = new CyclicBarrier(threadCount);
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicInteger readCount = new AtomicInteger();
            final Thread[] threads = new Thread[threadCount];
            for (int t = 0; t < threadCount; t++) {
                threads[t] = new Thread(() -> {
                    try (
                            SqlExecutionContextImpl threadContext = newContext();
                            RecordCursorFactory factory = select(JSON_SQL + " LIMIT -4", threadContext)
                    ) {
                        start.await();
                        for (int i = 0; i < 20; i++) {
                            try (RecordCursor cursor = factory.getCursor(threadContext)) {
                                final StringBuilder ids = new StringBuilder();
                                while (cursor.hasNext()) {
                                    ids.append(cursor.getRecord().getInt(0)).append(',');
                                }
                                Assert.assertEquals("2,3,4,5,", ids.toString());
                            }
                            readCount.incrementAndGet();
                        }
                    } catch (Throwable th) {
                        failure.compareAndSet(null, th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                threads[t].start();
            }
            for (Thread thread : threads) {
                thread.join();
            }
            if (failure.get() != null) {
                throw new AssertionError(failure.get());
            }
            Assert.assertEquals(threadCount * 20, readCount.get());
        });
    }

    @Test
    public void testReadAfterFailedOpen() throws Exception {
        // A read that fails to open clears none of its state, so the next read of the factory sets its own: a
        // positive LIMIT after a negative one that failed counts no rows above the scan, and returns the rows of
        // the filter.
        withPool(context -> {
            createJsonTable();
            bindVariableService.clear();
            bindVariableService.setLong(0, -3);
            final String sql = "SELECT t.id, u.v FROM tw t, UNNEST(CASE WHEN test_fault() THEN t.j END COLUMNS(v INT)) u WHERE t.x > 0 LIMIT $1";
            try (RecordCursorFactory factory = select(sql, context)) {
                TestFaultFunctionFactory.armToFailAfterInits(0);
                try (RecordCursor ignored = factory.getCursor(context)) {
                    Assert.fail("expected the read to fail to open");
                } catch (Throwable e) {
                    TestUtils.assertContains(e.getMessage(), "test_fault: injected init failure");
                } finally {
                    TestFaultFunctionFactory.disarm();
                }
                assertBoundRows(factory, context, 2, JSON_HEADER + "1\t1\n2\t2\n");
                assertBoundRows(factory, context, -2, JSON_HEADER + "4\t4\n5\t5\n");
            }
        });
    }

    private void assertBoundRows(RecordCursorFactory factory, SqlExecutionContextImpl context, long limit, String expected) throws Exception {
        bindVariableService.setLong(0, limit);
        try (RecordCursor cursor = factory.getCursor(context)) {
            assertCursorTwoPass(expected, cursor, factory.getMetadata());
        }
    }

    private void assertFails(SqlExecutionContextImpl context, String sql, String expectedError) {
        try (
                RecordCursorFactory factory = select(sql, context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
            Assert.fail("expected query to fail: " + sql);
        } catch (Throwable e) {
            TestUtils.assertContains(e.getMessage(), expectedError);
        }
    }

    private void assertRows(SqlExecutionContextImpl context, String sql, String expected) throws Exception {
        assertQuery(sql)
                .withContext(context)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .sizeMayVary()
                .returns(expected);
    }

    private static void createErrorMultiFrameTables() throws SqlException {
        execute("CREATE TABLE te (id INT, x INT, a DOUBLE[], b DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO te VALUES
                (1, 20, ARRAY[1.0, 2.0, 3.0], ARRAY[1.0, 2.0], '2024-01-01T01:00:00.000000Z'),
                (2, 20, ARRAY[1.0, 2.0, 3.0], ARRAY[1.0, 2.0], '2024-01-01T02:00:00.000000Z')
                """);
        for (int i = 1; i <= 12; i++) {
            execute("INSERT INTO te VALUES ("
                    + (i + 2) + ", 20, ARRAY[" + i + ".0, " + (i + 1) + ".0], ARRAY[2.0, 3.0], '2024-01-02T00:"
                    + String.format("%02d", i) + ":00.000000Z')");
        }

        execute("CREATE TABLE tm (id INT, x INT, m DOUBLE[][], n DOUBLE[][], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO tm VALUES
                (1, 20, ARRAY[[1.0, 2.0]], ARRAY[[1.0]], '2024-01-01T01:00:00.000000Z'),
                (2, 20, ARRAY[[1.0, 2.0]], ARRAY[[1.0]], '2024-01-01T02:00:00.000000Z')
                """);
        for (int i = 1; i <= 12; i++) {
            execute("INSERT INTO tm VALUES ("
                    + (i + 2) + ", 20, ARRAY[[" + i + ".0, 1.0]], ARRAY[[2.0], [1.0]], '2024-01-02T00:"
                    + String.format("%02d", i) + ":00.000000Z')");
        }
    }

    private static void createErrorPartialFrameTable() throws SqlException {
        execute("CREATE TABLE tp (id INT, x INT, a DOUBLE[], b DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO tp VALUES
                (1, 20, ARRAY[1.0, 2.0, 3.0], ARRAY[1.0, 2.0], '2024-01-01T00:01:00.000000Z'),
                (2, 20, ARRAY[1.0, 2.0, 3.0], ARRAY[1.0, 2.0], '2024-01-01T00:02:00.000000Z'),
                (3, 20, ARRAY[]::DOUBLE[], ARRAY[]::DOUBLE[], '2024-01-01T00:03:00.000000Z'),
                (4, 20, NULL, NULL, '2024-01-01T00:04:00.000000Z')
                """);
        for (int id = 5; id <= 10; id++) {
            execute("INSERT INTO tp VALUES ("
                    + id + ", 20, ARRAY[" + id + ".0], ARRAY[2.0], '2024-01-01T01:"
                    + String.format("%02d", id) + ":00.000000Z')");
        }
        for (int id = 11; id <= 16; id++) {
            execute("INSERT INTO tp VALUES ("
                    + id + ", 20, ARRAY[" + id + ".0], ARRAY[2.0], '2024-01-02T01:"
                    + String.format("%02d", id) + ":00.000000Z')");
        }
    }

    private static void createLargeJsonTable(Utf8String bigJson) throws SqlException {
        execute("DROP TABLE IF EXISTS tl");
        execute("CREATE TABLE tl (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        final TableToken token = engine.verifyTableName("tl");
        final Utf8String smallJson = new Utf8String("[{\"a\":1,\"s\":\"x\"}]");
        final long baseDay = 1_704_067_200_000_000L;
        try (TableWriter writer = engine.getWriter(token, "test-large-json")) {
            for (int p = 0; p < 16; p++) {
                final long dayTs = baseDay + p * 86_400_000_000L;
                for (int r = 0; r < 4; r++) {
                    final TableWriter.Row row = writer.newRow(dayTs + r * 1_000L);
                    row.putInt(0, p * 10 + r + 1);
                    row.putVarchar(1, smallJson);
                    row.append();
                }
                final TableWriter.Row bigRow = writer.newRow(dayTs + 100_000L);
                bigRow.putInt(0, (p + 1) * 100);
                bigRow.putVarchar(1, bigJson);
                bigRow.append();
            }
            writer.commit();
        }
    }

    // rows 1 to 5 hold the element of their id, the rest empty arrays, written [] and [ ]; 100 rows a day make
    // 20 DAY partitions of a page frame each
    private static void createJsonTable() throws SqlException {
        execute("""
                CREATE TABLE tw AS (
                    SELECT x::INT id, x::INT x,
                        CASE WHEN x <= 5 THEN '[' || x || ']' WHEN x % 2 = 0 THEN '[]' ELSE '[ ]' END::VARCHAR j,
                        timestamp_sequence('2024-01-01', 864_000_000L) ts
                    FROM long_sequence(2_000)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
    }

    private static Utf8String makeJsonArrayOfApproxBytes(int targetBytes) {
        final StringBuilder sb = new StringBuilder(targetBytes + 64);
        sb.append('[');
        int i = 0;
        while (sb.length() + 30 < targetBytes) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append("{\"a\":").append(i).append(",\"s\":\"abcde\"}");
            i++;
        }
        sb.append(']');
        return new Utf8String(sb.toString());
    }

    private static String makeJsonObjectOfSize(int totalBytes) {
        final String prefix = "{\"k\":\"";
        final String suffix = "\"}";
        final StringBuilder sb = new StringBuilder(totalBytes);
        sb.append(prefix);
        for (int i = 0, n = Math.max(0, totalBytes - prefix.length() - suffix.length()); i < n; i++) {
            sb.append((char) ('a' + (i % 26)));
        }
        sb.append(suffix);
        return sb.toString();
    }

    private static Utf8String makeSingleElementJsonArray(int value, int totalBytes) {
        final String prefix = "[{\"v\":" + value + ",\"pad\":\"";
        final String suffix = "\"}]";
        final StringBuilder sb = new StringBuilder(totalBytes);
        sb.append(prefix);
        for (int i = 0, n = Math.max(0, totalBytes - prefix.length() - suffix.length()); i < n; i++) {
            sb.append((char) ('a' + (i % 26)));
        }
        sb.append(suffix);
        return new Utf8String(sb.toString());
    }

    private static SqlExecutionContextImpl newContext() {
        return new SqlExecutionContextImpl(engine, WORKER_COUNT).with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, null);
    }

    private static void runArrayRangeWithRssHeadroom(
            RecordCursorFactory factory,
            SqlExecutionContextImpl context,
            int expectedRows,
            int expectedFirstId,
            int expectedLastId,
            long rssHeadroom
    ) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            if (rssHeadroom >= 0) {
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + rssHeadroom);
            }
            try {
                int rows = 0;
                int firstId = -1;
                int lastId = -1;
                while (cursor.hasNext()) {
                    final int id = cursor.getRecord().getInt(0);
                    if (rows == 0) {
                        firstId = id;
                    }
                    lastId = id;
                    rows++;
                }
                Unsafe.setRssMemLimit(0);
                Assert.assertEquals("row count at headroom=" + rssHeadroom, expectedRows, rows);
                Assert.assertEquals("firstId at headroom=" + rssHeadroom, expectedFirstId, firstId);
                Assert.assertEquals("lastId at headroom=" + rssHeadroom, expectedLastId, lastId);

                // Verify second pass via toTop() stays consistent after OOM fallback.
                cursor.toTop();
                int secondRows = 0;
                int secondFirstId = -1;
                int secondLastId = -1;
                while (cursor.hasNext()) {
                    final int id = cursor.getRecord().getInt(0);
                    if (secondRows == 0) {
                        secondFirstId = id;
                    }
                    secondLastId = id;
                    secondRows++;
                }
                Assert.assertEquals(expectedRows, secondRows);
                Assert.assertEquals(expectedFirstId, secondFirstId);
                Assert.assertEquals(expectedLastId, secondLastId);
            } finally {
                Unsafe.setRssMemLimit(0);
            }
        }
    }

    private void withPool(PoolTest test) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool(WORKER_COUNT);
            TestUtils.setupWorkerPool(pool, engine);
            pool.start();
            try (SqlExecutionContextImpl context = newContext()) {
                test.run(context);
            } finally {
                pool.halt();
            }
        });
    }

    @FunctionalInterface
    private interface PoolTest {
        void run(SqlExecutionContextImpl context) throws Exception;
    }


    @Test
    public void testForeignQueryThreadCounts() throws Exception {
        // No worker runs, and the owner of query A waits until a thread takes a copy of A, so the frames of A wait
        // in the reduce queue until the query thread of query B steals them, as it waits for its own frames: B
        // counts the rows of A with a copy of A, not with the fan-out of A, which only the owner of A reads.
        assertMemoryLeak(() -> {
            createJsonTable();
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                try (
                        SqlExecutionContextImpl contextA = newContext();
                        SqlExecutionContextImpl contextB = newContext()
                ) {
                    contextA.setJitMode(jitMode);
                    contextB.setJitMode(jitMode);
                    try (
                            RecordCursorFactory factoryA = select(JSON_SQL + " LIMIT -3", contextA);
                            RecordCursorFactory factoryB = select(JSON_SQL + " LIMIT -2", contextB)
                    ) {
// [pr7674-only]                         final AsyncFilterFanOut fanOutA = findScanAtom(factoryA).getFanOut();
// [pr7674-only]                         Assert.assertNotNull(fanOutA);
                        ownerWaiting = new CountDownLatch(1);
// [pr7674-only]                         fanOutA.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                        final AtomicReference<Throwable> failure = new AtomicReference<>();
                        final StringBuilder idsA = new StringBuilder();
                        final Thread threadA = new Thread(() -> {
                            try (RecordCursor cursor = factoryA.getCursor(contextA)) {
                                while (cursor.hasNext()) {
                                    idsA.append(cursor.getRecord().getInt(0)).append(',');
                                }
                            } catch (Throwable th) {
                                failure.set(th);
                            } finally {
                                Path.clearThreadLocals();
                            }
                        });
                        try {
                            threadA.start();
                            Assert.assertTrue(ownerWaiting.await(30, TimeUnit.SECONDS));
                            try (RecordCursor cursor = factoryB.getCursor(contextB)) {
                                assertCursorTwoPass(JSON_HEADER + "4\t4\n5\t5\n", cursor, factoryB.getMetadata());
                            }
                            threadA.join();
                        } finally {
// [pr7674-only]                             fanOutA.getLocks().setTestAcquireLatch(null);
                            ownerWaiting = null;
                            threadA.join();
                        }
                        if (failure.get() != null) {
                            throw new AssertionError(failure.get());
                        }
                        Assert.assertEquals("3,4,5,", idsA.toString());
// [pr7674-only]                         Assert.assertTrue(fanOutA.getWorkerCountedRowCount() > 0);
// [pr7674-only]                         Assert.assertEquals(0, fanOutA.getLocks().getAcquiredSlotCount());
                    }
                }
            }
        });
    }


    @Test
    public void testJsonExtractNegativeLimitAllocatesLazilyAndBounded() throws Exception {
        // Per-worker VARCHAR json_extract() copies must not allocate 1 MiB / 2 MiB output sinks
        // at compile time or getCursor() time, must size stateA lazily to the input document
        // without ever opening unused stateB, and must deflate back to 0 on cursor close.
        withPool(context -> {
            execute("""
                    CREATE TABLE tj AS (
                        SELECT x::INT id, x::INT x,
                            CASE WHEN x <= 5 THEN '{"items":[' || x || ']}' ELSE '{"items":[]}' END::VARCHAR j,
                            timestamp_sequence('2024-01-01', 864_000_000L) ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT t.id, u.v FROM tj t CROSS JOIN UNNEST(json_extract(t.j, '$.items') COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -3";
            final String expected = JSON_HEADER + "3\t3\n4\t4\n5\t5\n";

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                context.setJitMode(jitMode);
                final long sinkBeforeCompile = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                try (RecordCursorFactory factory = select(sql, context)) {
// [pr7674-only]                     final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
// [pr7674-only]                     Assert.assertNotNull(fanOut);
                    // Only JsonUnnestSource's column name sink (32 B) is allocated at compile time;
                    // JsonExtractFunction copies allocate 0 bytes of output sink memory.
                    Assert.assertTrue(
                            "unexpected compile-time UTF8 sink bytes=" + (Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeCompile),
                            Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeCompile <= 64
                    );

                    final long defAfterCompile = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                    final long sinkAfterCompile = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);

                    for (int run = 0; run < 2; run++) {
// [pr7674-only]                         fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            // Before reading any row, only the tiny JSON pointer sinks (1 + WORKER_COUNT) exist,
                            // never (1 + WORKER_COUNT) * 2 MiB of pre-allocated output sinks.
                            final long sinkAtOpen = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkAfterCompile;
                            Assert.assertTrue("expected small sink delta at open, got=" + sinkAtOpen, sinkAtOpen > 0 && sinkAtOpen < 4 * 1024);

                            assertCursorTwoPass(expected, cursor, factory.getMetadata());

                            // Even after workers scanned 2,000 rows, live sinks stay sized to the small JSON docs.
                            final long sinkAtScanEnd = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkAfterCompile;
                            Assert.assertTrue("expected bounded live sink bytes, got=" + sinkAtScanEnd, sinkAtScanEnd > 0 && sinkAtScanEnd < 64 * 1024);
                        } finally {
// [pr7674-only]                             fanOut.getLocks().setTestAcquireLatch(null);
                        }
// [pr7674-only]                         Assert.assertTrue(fanOut.getWorkerCountedRowCount() > 0);
// [pr7674-only]                         Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defAfterCompile);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkAfterCompile);
                    }
                }
            }
        });
    }


    @Test
    public void testJsonExtractNegativeLimitChargesMemoryTracker() throws Exception {
        // Per-worker and owner JsonExtractFunction buffers (SimdJsonParser, jsonSink, destUtf8Sink)
        // must charge the active per-query MemoryTracker so cairo.query.memory.limit.bytes bounds
        // large JSON documents even when the extracted array handed to JsonUnnestSource is tiny.
        withPool(context -> {
            final int docSize = 4 * 1024 * 1024;
            final StringBuilder sb = new StringBuilder(docSize + 64);
            sb.append("{\"rows\":[");
            final String item = "{\"k\":1,\"v\":\"ab\"}";
            for (int i = 0; sb.length() + item.length() + 30 < docSize; i++) {
                if (i > 0) {
                    sb.append(',');
                }
                sb.append(item);
            }
            sb.append("],\"a\":[1,2,3]}");
            final Utf8String largeDoc = new Utf8String(sb.toString());

            execute("CREATE TABLE tj_mem (x INT, d VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final TableToken token = engine.verifyTableName("tj_mem");
            final long baseDay = 1_704_067_200_000_000L;
            try (TableWriter writer = engine.getWriter(token, "test-json-extract-memory-tracker")) {
                for (int p = 0; p < 16; p++) {
                    final long dayTs = baseDay + p * 86_400_000_000L;
                    for (int r = 0; r < 2; r++) {
                        final TableWriter.Row row = writer.newRow(dayTs + r * 1_000L);
                        row.putInt(0, p * 10 + r + 1);
                        row.putVarchar(1, largeDoc);
                        row.append();
                    }
                }
                writer.commit();
            }

            final String expected = """
                    x\tv
                    152\t1
                    152\t2
                    152\t3
                    """;
            final String[] queries = {
                    "SELECT t.x, u.v FROM tj_mem t, UNNEST(json_extract(t.d, '$.a') COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -3",
                    "SELECT t.x, u.v FROM tj_mem t, UNNEST(CASE WHEN t.x > 0 THEN json_extract(t.d, '$.a') ELSE '[]' END COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -3"
            };

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                context.setJitMode(jitMode);
                final String filterName = jitMode == SqlJitMode.JIT_MODE_ENABLED ? "Async JIT Filter" : "Async Filter";
                for (String sql : queries) {
                    assertQuery(sql)
                            .withContext(context)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .sizeMayVary()
                            .withPlan(
                                    "Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3\n"
                                            + "    SelectedRecord\n"
                                            + "        Unnest\n"
                                            + "          columns: [v]\n"
                                            + "            " + filterName + " workers: 4\n"
                                            + "              fan-out limit: 3\n"
                                            + "              filter: 0<x\n"
                                            + "                PageFrame\n"
                                            + "                    Row backward scan\n"
                                            + "                    Frame backward scan on: tj_mem\n"
                            )
                            .returns(expected);

                    try (RecordCursorFactory factory = select(sql, context)) {
// [pr7674-only]                         final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
// [pr7674-only]                         Assert.assertNotNull(fanOut);
                        final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                        final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);

                        // Unlimited run charges per-worker and owner JsonExtractFunction buffers to MemoryTracker
                        // and deflates cleanly to 0 on cursor close.
// [pr7674-only]                         fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                        long usedWhileOpen;
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            assertCursorTwoPass(expected, cursor, factory.getMetadata());
                            final MemoryTracker tracker = context.getMemoryTracker();
                            Assert.assertNotNull(tracker);
                            usedWhileOpen = tracker.getUsed();
                        } finally {
// [pr7674-only]                             fanOut.getLocks().setTestAcquireLatch(null);
                        }
                        Assert.assertTrue("expected JsonExtractFunction buffers charged to MemoryTracker, used=" + usedWhileOpen, usedWhileOpen > 20L * 1024 * 1024);
// [pr7674-only]                         Assert.assertTrue(fanOut.getWorkerCountedRowCount() > 0);
// [pr7674-only]                         Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);

                        // A 1 MiB per-query memory limit must reject the 4 MiB JSON extraction cleanly,
                        // release worker locks, deflate buffers, and leave the cached factory reusable.
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
// [pr7674-only]                         fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected query memory limit exceeded");
                        } catch (CairoException e) {
                            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        } finally {
// [pr7674-only]                             fanOut.getLocks().setTestAcquireLatch(null);
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                        }
// [pr7674-only]                         Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);

                        // Lifting the limit lets the same cached factory succeed and recycles the tracker at used == 0.
// [pr7674-only]                         assertGatedFactoryRows(factory, context, expected);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                    }
                }
            }
        });
    }


    @Test
    public void testJsonNegativeLimitStopsIntraFrameCountingAtRemainingLimit() throws Exception {
        // Frame 0 (Day 2) contributes 3 of the 5 rows needed by LIMIT -5; Frame 1 (Day 1) ends with
        // 2 tiny rows preceded by 3 older 1 MB JSON arrays. Workers must bound Frame 1 by the
        // remaining 2 rows rather than the full LIMIT 5, never parsing the older 1 MB documents.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
        withPool(context -> {
            final Utf8String doc1MB = makeJsonArrayOfApproxBytes(1_000_000);
            final Utf8String small = new Utf8String("[2]");
            execute("CREATE TABLE t_intra (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final TableToken token = engine.verifyTableName("t_intra");
            final long baseDay = 1_704_067_200_000_000L;
            try (TableWriter writer = engine.getWriter(token, "t_intra")) {
                for (int r = 0; r < 3; r++) {
                    final TableWriter.Row row = writer.newRow(baseDay + r * 1_000L);
                    row.putInt(0, r + 1);
                    row.putVarchar(1, doc1MB);
                    row.append();
                }
                for (int r = 3; r < 5; r++) {
                    final TableWriter.Row row = writer.newRow(baseDay + r * 1_000L);
                    row.putInt(0, r + 1);
                    row.putVarchar(1, small);
                    row.append();
                }
                final long day1 = baseDay + 86_400_000_000L;
                for (int r = 0; r < 3; r++) {
                    final TableWriter.Row row = writer.newRow(day1 + r * 1_000L);
                    row.putInt(0, 100 + r);
                    row.putVarchar(1, small);
                    row.append();
                }
                writer.commit();
            }

            final String baseSql = "SELECT t.x, u.v FROM t_intra t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 ";
            final String expected = """
                    x\tv
                    4\t2
                    5\t2
                    100\t2
                    101\t2
                    102\t2
                    """;

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    context.setJitMode(jitMode);
                    try (RecordCursorFactory factory = select(baseSql + "LIMIT -5", context)) {
// [pr7674-only]                         final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
// [pr7674-only]                         Assert.assertNotNull(fanOut);
// [pr7674-only]                         fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            assertCursorTwoPass(expected, cursor, factory.getMetadata());
                            final MemoryTracker tracker = context.getMemoryTracker();
                            Assert.assertNotNull(tracker);
                            Assert.assertTrue("unexpected JSON parse memory: " + tracker.getUsed(), tracker.getUsed() < 64 * 1024);
                        } finally {
// [pr7674-only]                             fanOut.getLocks().setTestAcquireLatch(null);
                        }
// [pr7674-only]                         Assert.assertEquals(5, fanOut.getOwnerCountedRowCount() + fanOut.getWorkerCountedRowCount());
// [pr7674-only]                         Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                    }

                    // Widening to LIMIT -6 genuinely reaches row 3's 1 MB array and must trip 2 MiB.
                    assertFails(context, baseSql + "LIMIT -6", "query memory limit exceeded");
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }
        });
    }


    @Test
    public void testJsonNegativeLimitWave1ProbeSkipsOlderFramesAndReleasesWorkerBuffers() throws Exception {
        withPool(context -> {
            final Utf8String doc1MB = makeJsonArrayOfApproxBytes(1_000_000);
            final Utf8String doc1MiB = makeJsonArrayOfApproxBytes(1_048_576);
            final Utf8String tiny = new Utf8String("[1]");
            final Utf8String smallObj = new Utf8String("[{\"a\":1,\"s\":\"x\"}]");
            final long baseDay = 1_704_067_200_000_000L;

            // Table A: newest partition has 10 tiny rows satisfying LIMIT -5; 15 older partitions hold 1 MB arrays.
            execute("CREATE TABLE t_inter (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_inter"), "t_inter")) {
                for (int p = 0; p < 15; p++) {
                    final TableWriter.Row row = writer.newRow(baseDay + p * 86_400_000_000L);
                    row.putInt(0, p + 1);
                    row.putVarchar(1, doc1MB);
                    row.append();
                }
                final long lastDay = baseDay + 15 * 86_400_000_000L;
                for (int r = 0; r < 10; r++) {
                    final TableWriter.Row row = writer.newRow(lastDay + r * 1_000L);
                    row.putInt(0, 1_000 + r);
                    row.putVarchar(1, tiny);
                    row.append();
                }
                writer.commit();
            }

            // Table B: every partition has 4 small rows, a 1 MiB array (>40k elements), and a trailing small row
            // so backward scanning hits the small row first (growing jsonSink to 2 MiB on the 1 MiB row).
            execute("CREATE TABLE t_j1mib (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_j1mib"), "t_j1mib")) {
                for (int p = 0; p < 16; p++) {
                    final long dayTs = baseDay + p * 86_400_000_000L;
                    for (int r = 0; r < 4; r++) {
                        final TableWriter.Row row = writer.newRow(dayTs + r * 1_000L);
                        row.putInt(0, p * 10 + r + 1);
                        row.putVarchar(1, smallObj);
                        row.append();
                    }
                    final TableWriter.Row bigRow = writer.newRow(dayTs + 100_000L);
                    bigRow.putInt(0, (p + 1) * 100);
                    bigRow.putVarchar(1, doc1MiB);
                    bigRow.append();
                    final TableWriter.Row tailSmall = writer.newRow(dayTs + 200_000L);
                    tailSmall.putInt(0, (p + 1) * 100 + 1);
                    tailSmall.putVarchar(1, smallObj);
                    tailSmall.append();
                }
                writer.commit();
            }

            final String interSql = "SELECT t.x, u.v FROM t_inter t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -5";
            final String expectedInter = """
                    x\tv
                    1005\t1
                    1006\t1
                    1007\t1
                    1008\t1
                    1009\t1
                    """;
            final String bigSql = "SELECT t.x, u.a, u.s FROM t_j1mib t CROSS JOIN UNNEST(t.j COLUMNS(a INT, s VARCHAR)) u WHERE t.x > 0 LIMIT -5";

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                context.setJitMode(jitMode);

                // Part A: Wave-1 single-frame probe satisfies LIMIT -5 in Frame 0 under 2 MiB without
                // ever dispatching Frames 1..15.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
                try (RecordCursorFactory factory = select(interSql, context)) {
// [pr7674-only]                     final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
// [pr7674-only]                     Assert.assertNotNull(fanOut);
// [pr7674-only]                     fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        assertCursorTwoPass(expectedInter, cursor, factory.getMetadata());
                        final MemoryTracker tracker = context.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        Assert.assertTrue("unexpected inter-frame memory: " + tracker.getUsed(), tracker.getUsed() < 64 * 1024);
// [pr7674-only]                         Assert.assertEquals(1, findDispatchedTaskCount(factory));
                    } finally {
// [pr7674-only]                         fanOut.getLocks().setTestAcquireLatch(null);
                    }
// [pr7674-only]                     Assert.assertEquals(5, fanOut.getWorkerCountedRowCount());
// [pr7674-only]                     Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }

                // Part B: 10 MiB fits owner extraction (~8.3 MiB) but cannot hold worker (7 MiB) +
                // owner (8.3 MiB) simultaneously or 4 workers (28 MiB). Releasing worker buffers at
                // the end of fetchAllFrames() lets the gated worker run succeed cleanly under 10 MiB.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 10L * 1024 * 1024);
                try (RecordCursorFactory factory = select(bigSql, context)) {
// [pr7674-only]                     final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
// [pr7674-only]                     Assert.assertNotNull(fanOut);
                    final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                    final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
// [pr7674-only]                     fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        int rows = 0;
                        int lastX = -1;
                        while (cursor.hasNext()) {
                            lastX = cursor.getRecord().getInt(0);
                            rows++;
                        }
                        Assert.assertEquals(5, rows);
                        Assert.assertEquals(1_601, lastX);
// [pr7674-only]                         Assert.assertEquals(1, findDispatchedTaskCount(factory));
                        final MemoryTracker tracker = context.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        Assert.assertTrue("expected owner-only memory <= 10 MiB, got=" + tracker.getUsed(), tracker.getUsed() <= 10L * 1024 * 1024);
                    } finally {
// [pr7674-only]                         fanOut.getLocks().setTestAcquireLatch(null);
                    }
// [pr7674-only]                     Assert.assertTrue(fanOut.getWorkerCountedRowCount() > 0);
// [pr7674-only]                     Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }
        });
    }


    @Test
    public void testJsonNegativeLimitWorkerOomFallbackToOwner() throws Exception {
        withPool(context -> {
            final long baseDay = 1_704_067_200_000_000L;

            // Table 1: 4 partitions, each with 1 row holding a 1-element 1 MiB JSON array.
            // LIMIT -4 genuinely requires all 4 partitions; 1 owner needs 6 MiB while 4 workers need 24 MiB.
            execute("CREATE TABLE t_need4 (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_need4"), "t_need4")) {
                for (int p = 0; p < 4; p++) {
                    final TableWriter.Row row = writer.newRow(baseDay + p * 86_400_000_000L);
                    row.putInt(0, p + 1);
                    row.putVarchar(1, makeSingleElementJsonArray(p + 1, 1_048_576));
                    row.append();
                }
                writer.commit();
            }

            // Table 2: Frame 0 has a tiny row while Frames 1..3 hold 1 MiB 1-element arrays
            // (so Wave 1 allocates ~5 KiB and Wave 2 triggers concurrent worker OOM fallback).
            execute("CREATE TABLE t_mixed4 (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_mixed4"), "t_mixed4")) {
                for (int p = 0; p < 3; p++) {
                    final TableWriter.Row row = writer.newRow(baseDay + p * 86_400_000_000L);
                    row.putInt(0, p + 1);
                    row.putVarchar(1, makeSingleElementJsonArray(p + 1, 1_048_576));
                    row.append();
                }
                final TableWriter.Row last = writer.newRow(baseDay + 3 * 86_400_000_000L);
                last.putInt(0, 4);
                last.putVarchar(1, new Utf8String("[{\"v\":4}]"));
                last.append();
                writer.commit();
            }

            // Table 3: Wave-2 speculative OOM past LIMIT: Frame 0 empty, Frame 1 has 5 tiny rows,
            // Frames 2..5 hold 1 MB JSON arrays.
            final Utf8String doc1MB = makeJsonArrayOfApproxBytes(1_000_000);
            execute("CREATE TABLE t_wave2_oom (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_wave2_oom"), "t_wave2_oom")) {
                for (int p = 0; p < 4; p++) {
                    final TableWriter.Row row = writer.newRow(baseDay + p * 86_400_000_000L);
                    row.putInt(0, p + 1);
                    row.putVarchar(1, doc1MB);
                    row.append();
                }
                final long day4 = baseDay + 4 * 86_400_000_000L;
                for (int r = 0; r < 5; r++) {
                    final TableWriter.Row row = writer.newRow(day4 + r * 1_000L);
                    row.putInt(0, 100 + r);
                    row.putVarchar(1, new Utf8String("[10]"));
                    row.append();
                }
                final TableWriter.Row emptyRow = writer.newRow(baseDay + 5 * 86_400_000_000L);
                emptyRow.putInt(0, 200);
                emptyRow.putVarchar(1, new Utf8String("[]"));
                emptyRow.append();
                writer.commit();
            }

            final String expected4 = """
                    x\tv
                    1\t1
                    2\t2
                    3\t3
                    4\t4
                    """;
            final String expectedWave2 = """
                    x\tv
                    100\t10
                    101\t10
                    102\t10
                    103\t10
                    104\t10
                    """;

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                context.setJitMode(jitMode);

                // Part A: genuine multi-frame need succeeds at 8, 12, and 20 MiB via fallback,
                // rejects cleanly at 2 MiB (genuine OOM below single-owner footprint), and recovers
                // on the same cached factory across repeated runs and bind-variable cycling.
                final String need4Sql = "SELECT t.x, u.v FROM t_need4 t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 LIMIT $1";
                bindVariableService.clear();
                bindVariableService.setLong(0, -4);
                try (RecordCursorFactory factory = select(need4Sql, context)) {
// [pr7674-only]                     final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
// [pr7674-only]                     Assert.assertNotNull(fanOut);
                    final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                    final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);

                    for (long memLimit : new long[]{8L * 1024 * 1024, 12L * 1024 * 1024, 20L * 1024 * 1024}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, memLimit);
                        try {
                            bindVariableService.setLong(0, -4);
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                assertCursorTwoPass(expected4, cursor, factory.getMetadata());
                                final MemoryTracker tracker = context.getMemoryTracker();
                                Assert.assertNotNull(tracker);
                                Assert.assertTrue("expected <= 8 MiB on owner fallback, got=" + tracker.getUsed(), tracker.getUsed() <= 8L * 1024 * 1024);
                            }
// [pr7674-only]                             Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                            Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                            Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                        }
                    }

                    // 2 MiB is below single-owner 6 MiB: fallback retries on owner and reports exact OOM.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
                    try {
                        bindVariableService.setLong(0, -4);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected query memory limit exceeded");
                        } catch (CairoException e) {
                            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        }
// [pr7674-only]                         Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }

                    // Cached factory remains reusable across negative, positive, NULL, and >maxNegativeLimit binds.
                    assertBoundRows(factory, context, -4, expected4);
                    assertBoundRows(factory, context, 2, "x\tv\n1\t1\n2\t2\n");
                    assertBoundRows(factory, context, Numbers.LONG_NULL, expected4);
                    assertBoundRows(factory, context, -1, "x\tv\n4\t4\n");
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                }

                // Part B: mixed small Frame 0 + 1 MiB Frames 1..3 succeeds under 8 MiB via Wave-2 fallback.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L * 1024 * 1024);
                try {
                    assertRows(context, "SELECT t.x, u.v FROM t_mixed4 t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -4", expected4);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }

                // Part C: Wave-2 speculative OOM on Frames 2..5 past LIMIT -5 must not fail the query;
                // widening to LIMIT -6 must still fail with query memory limit exceeded.
                final String wave2Base = "SELECT t.x, u.v FROM t_wave2_oom t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 ";
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
                try {
                    for (int rep = 0; rep < 5; rep++) {
                        assertRows(context, wave2Base + "LIMIT -5", expectedWave2);
                    }
                    assertFails(context, wave2Base + "LIMIT -6", "query memory limit exceeded");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }

            // Part D: Parquet partitions (including split row-group sub-frames) with fallback under memory limit.
            execute("ALTER TABLE t_mixed4 CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 12L * 1024 * 1024);
            try {
                context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                assertRows(context, "SELECT t.x, u.v FROM t_mixed4 t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -4", expected4);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }
        });
    }


    @Test
    public void testJsonNegativeLimitWorkerOomFallbackWithoutPoolWorkers() throws Exception {
        // With no pool workers running, a foreign query thread steals Frame 0 of query A and triggers
        // recoverable worker OOM fallback while another frame is queued. Query A's awaitInFlightTasks()
        // steals the remaining queued work on the owner thread without deadlocking and returns exact rows.
        assertMemoryLeak(() -> {
            final long baseDay = 1_704_067_200_000_000L;
            execute("CREATE TABLE t_fsteer (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_fsteer"), "t_fsteer")) {
                for (int p = 0; p < 3; p++) {
                    final TableWriter.Row row = writer.newRow(baseDay + p * 86_400_000_000L);
                    row.putInt(0, p + 1);
                    row.putVarchar(1, makeSingleElementJsonArray(p + 1, 1_048_576));
                    row.append();
                }
                final TableWriter.Row last = writer.newRow(baseDay + 3 * 86_400_000_000L);
                last.putInt(0, 4);
                last.putVarchar(1, new Utf8String("[{\"v\":4}]"));
                last.append();
                writer.commit();
            }
            createJsonTable();

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L * 1024 * 1024);
            try (
                    SqlExecutionContextImpl contextA = newContext();
                    SqlExecutionContextImpl contextB = newContext();
                    RecordCursorFactory factoryA = select("SELECT t.x, u.v FROM t_fsteer t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -4", contextA);
                    RecordCursorFactory factoryB = select(JSON_SQL + " LIMIT -2", contextB)
            ) {
// [pr7674-only]                 final AsyncFilterFanOut fanOutA = findScanAtom(factoryA).getFanOut();
// [pr7674-only]                 Assert.assertNotNull(fanOutA);
                ownerWaiting = new CountDownLatch(1);
// [pr7674-only]                 fanOutA.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final StringBuilder rowsA = new StringBuilder();
                final Thread threadA = new Thread(() -> {
                    try (RecordCursor cursor = factoryA.getCursor(contextA)) {
                        while (cursor.hasNext()) {
                            rowsA.append(cursor.getRecord().getInt(0)).append(':').append(cursor.getRecord().getInt(1)).append(',');
                        }
                    } catch (Throwable th) {
                        failure.set(th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                try {
                    threadA.start();
                    Assert.assertTrue(ownerWaiting.await(30, TimeUnit.SECONDS));
                    try (RecordCursor cursor = factoryB.getCursor(contextB)) {
                        assertCursorTwoPass(JSON_HEADER + "4\t4\n5\t5\n", cursor, factoryB.getMetadata());
                    }
                    threadA.join();
                } finally {
// [pr7674-only]                     fanOutA.getLocks().setTestAcquireLatch(null);
                    ownerWaiting = null;
                    threadA.join();
                }
                if (failure.get() != null) {
                    throw new AssertionError(failure.get());
                }
                Assert.assertEquals("1:1,2:2,3:3,4:4,", rowsA.toString());
// [pr7674-only]                 Assert.assertEquals(0, fanOutA.getLocks().getAcquiredSlotCount());
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }
        });
    }


    @Test
    public void testSubQueryCountsOnQueryThread() throws Exception {
        // A copy of an UNNEST expression with a sub-query would run the sub-query once more, so the scan holds no
        // copies, and the query thread counts the rows of the frames that it collects; the sub-query sits on
        // either side of an operator, and among the arguments of a function
        withPool(context -> {
            createJsonTable();
            final String[] expressions = {
                    "CASE WHEN (SELECT max(id) FROM tw) > 0 THEN t.j END",
                    "CASE WHEN 0 < (SELECT max(id) FROM tw) THEN t.j END",
                    "CASE WHEN (SELECT max(id) FROM tw) > 0 THEN t.j ELSE t.j END"
            };
            for (String expression : expressions) {
                final String sql = "SELECT t.id, u.v FROM tw t, UNNEST(" + expression + " COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -3";
                try (RecordCursorFactory factory = select(sql, context)) {
// [pr7674-only]                     Assert.assertNull(findScanAtom(factory).getFanOut());
                }
                assertQuery(sql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .sizeMayVary()
                        .withPlanContaining("fan-out limit: 3")
                        .returns(JSON_HEADER + "3\t3\n4\t4\n5\t5\n");
            }
        });
    }
}
