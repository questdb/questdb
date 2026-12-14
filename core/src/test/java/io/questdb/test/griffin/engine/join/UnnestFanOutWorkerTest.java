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
}
