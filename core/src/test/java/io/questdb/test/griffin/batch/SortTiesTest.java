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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Rows of equal keys of a sort over a scan that reads backward go by the frames of the scan, which are those of the legacy
 * engine for the same number of workers. The drivers read parts of the frames.
 */
public class SortTiesTest extends AbstractCairoTest {
    // the last of the 6 hours has fewer rows than the others
    private static final int ROWS = 20_000;

    @Test
    public void testTiesOfBackwardScan() throws Exception {
        assertMemoryLeak(() -> {
            for (int workers : new int[]{1, 2, 4}) {
                TestUtils.execute(new TestWorkerPool("sort-ties", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
                    engine.execute("CREATE TABLE t AS (SELECT x id, ('k' || (x % 5))::SYMBOL k, ('s' || (x % 3))::SYMBOL s, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(" + ROWS + "))," +
                            " INDEX(s) TIMESTAMP(ts) PARTITION BY HOUR", context);
                    for (String rows : new String[]{
                            "SELECT id, k FROM (SELECT id, k, ts FROM t ORDER BY ts DESC LIMIT 3_000)",
                            "SELECT id, k FROM (SELECT id, k, ts FROM t WHERE id > 10 ORDER BY ts DESC LIMIT 3_000)",
                            "SELECT id, k FROM (SELECT id, k, ts FROM t WHERE id > 10 ORDER BY ts DESC LIMIT 17_000)",
                            "SELECT id, k FROM (SELECT id, k, ts FROM t WHERE s = 's1' ORDER BY ts DESC LIMIT 2_600)",
                            "SELECT id, k FROM (SELECT id, k, ts FROM t WHERE s = 's1' AND id > 10 ORDER BY ts DESC LIMIT 2_600)",
                    }) {
                        for (String order : new String[]{" ORDER BY k", " ORDER BY k DESC", " ORDER BY k LIMIT 7", " ORDER BY k LIMIT 2_500", " ORDER BY k DESC LIMIT 1_000"}) {
                            assertRows(compiler, context, rows + order);
                        }
                    }
                    engine.execute("DROP TABLE t", context);
                }, configuration, LOG);
            }
        });
    }

    @Test
    public void testDriversShareFrames() throws Exception {
        // for one worker a partition is a single frame, which has morsels for both drivers
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool("sort-ties", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, ('k' || (x % 5))::SYMBOL k, x::TIMESTAMP ts FROM long_sequence(500_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            for (String sql : new String[]{
                    "SELECT id, k FROM (SELECT id, k, ts FROM t WHERE id > 10 ORDER BY ts DESC LIMIT 400_000) ORDER BY k",
                    "SELECT id, k FROM (SELECT id, k, ts FROM t WHERE id > 10 ORDER BY ts DESC LIMIT 400_000) ORDER BY k LIMIT 7",
                    "SELECT id, k FROM (SELECT id, k, ts FROM t WHERE id > 10 ORDER BY ts DESC LIMIT 400_000) ORDER BY k LIMIT -3_000",
                    "SELECT id, k FROM (SELECT id, k, ts FROM t ORDER BY ts DESC LIMIT 400_000) ORDER BY k",
                    "SELECT id, k FROM t ORDER BY k, ts DESC",
                    "SELECT id, k FROM t ORDER BY ts DESC, k"
            }) {
                final PlanAnalysis evidence = assertRows(compiler, context, sql);
                Assert.assertEquals(sql, 2, evidence.getMetric(Metric.DRIVERS));
                // the largest morsels are four
                Assert.assertTrue(sql + ", morsels=" + evidence.getMetric(Metric.MORSELS), evidence.getMetric(Metric.MORSELS) > 10);
            }
        }, configuration, LOG));
    }

    @Test
    public void testTiesOfLastRowsOfScan() throws Exception {
        // a scan reads its last rows from the other end, where it counts the frames of a filter or of a backward scan anew
        assertMemoryLeak(() -> {
            for (int workers : new int[]{1, 4}) {
                TestUtils.execute(new TestWorkerPool("sort-ties", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
                    engine.execute("CREATE TABLE t AS (SELECT x id, ('k' || (x % 5))::SYMBOL k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(" + ROWS + "))" +
                            " TIMESTAMP(ts) PARTITION BY HOUR", context);
                    for (String filter : new String[]{"", " WHERE id > 10"}) {
                        for (String direction : new String[]{"", " DESC"}) {
                            for (String limit : new String[]{"-3_000", "$1", "-9_000, -1_000", "$1, $2"}) {
                                context.getBindVariableService().clear();
                                context.getBindVariableService().setLong(0, -5_000);
                                context.getBindVariableService().setLong(1, -1_500);
                                final String rows = "SELECT id, k FROM (SELECT id, k, ts FROM t" + filter + " ORDER BY ts" + direction + " LIMIT " + limit + ")";
                                assertRows(compiler, context, rows + " ORDER BY k");
                                assertRows(compiler, context, rows + " ORDER BY k DESC LIMIT 700");
                            }
                        }
                    }
                    engine.execute("DROP TABLE t", context);
                }, configuration, LOG);
            }
        });
    }

    @Test
    public void testDeliveredKeysAndBackwardMultiKeyTies() throws Exception {
        assertMemoryLeak(() -> {
            for (int workers : new int[]{1, 4}) {
                TestUtils.execute(new TestWorkerPool("sort-ties", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
                    // Repeated timestamps and keys across hourly partitions exercise tie-breaking under backward scans and delivered keys.
                    engine.execute("CREATE TABLE t AS (SELECT x id, ('k' || (x % 5))::SYMBOL k, ('s' || (x % 3))::SYMBOL s, " +
                            "((x / 17) * 10_000_000)::TIMESTAMP ts FROM long_sequence(" + ROWS + "))," +
                            " INDEX(s) TIMESTAMP(ts) PARTITION BY HOUR", context);
                    for (String sql : new String[]{
                            "SELECT id, k, ts FROM t ORDER BY ts DESC, k",
                            "SELECT id, k, ts FROM t WHERE id > 10 ORDER BY ts DESC, k",
                            "SELECT id, k, s FROM (SELECT id, k, s FROM t ORDER BY k, s LIMIT 3_000) ORDER BY k, s",
                            "SELECT id, k, s FROM (SELECT id, k, s FROM t ORDER BY s, k LIMIT 3_000) WHERE s = 's1' ORDER BY k",
                            "SELECT id, k, ts FROM t WHERE k = 'k1' ORDER BY ts DESC, k",
                            "SELECT id, k, s FROM (SELECT id, k, s, ts FROM t WHERE k = 'k1' AND s = 's1' ORDER BY ts DESC LIMIT 3_000) ORDER BY k, s",
                    }) {
                        assertRows(compiler, context, sql);
                    }
                    // A single pinned key over a backward scan drops the outer sort on BATCH (leaving rows in ts DESC order)
                    // while LEGACY still sorts by k with row-id ties: verify no outer Sort on BATCH, strictly decreasing ids
                    // before sorting, and the exact same multiset of rows.
                    final String pinnedOverBackward = "SELECT id, k FROM (SELECT id, k, ts FROM t WHERE k = 'k1' ORDER BY ts DESC LIMIT 3_000) ORDER BY k";
                    final StringSink legacy = new StringSink();
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory factory = compiler.compile(pinnedOverBackward, context).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        print(factory, cursor, legacy);
                    }
                    final StringSink batchPlan = new StringSink();
                    final StringSink batch = new StringSink();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.printSql(compiler, context, "EXPLAIN " + pinnedOverBackward, batchPlan);
                        Assert.assertFalse("BATCH should eliminate outer sort: " + batchPlan, batchPlan.toString().contains("Sort"));
                        try (RecordCursorFactory factory = compiler.compile(pinnedOverBackward, context).getRecordCursorFactory();
                             RecordCursor cursor = factory.getCursor(context)) {
                            print(factory, cursor, batch);
                        }
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                    final String[] legacyLines = legacy.toString().split("\n");
                    final String[] batchLines = batch.toString().split("\n");
                    Assert.assertEquals(legacyLines.length, batchLines.length);
                    Assert.assertTrue(batchLines.length > 0);
                    long prevId = Long.MAX_VALUE;
                    for (String line : batchLines) {
                        final int tab = line.indexOf('\t');
                        Assert.assertTrue(line, tab > 0);
                        final long id = Long.parseLong(line.substring(0, tab));
                        Assert.assertTrue("expected strictly decreasing ids before sort: prev=" + prevId + ", id=" + id, id < prevId);
                        prevId = id;
                    }
                    java.util.Arrays.sort(legacyLines);
                    java.util.Arrays.sort(batchLines);
                    Assert.assertArrayEquals(legacyLines, batchLines);
                    engine.execute("DROP TABLE t", context);
                }, configuration, LOG);
            }
        });
    }

    @Test
    public void testSignedZeroOrderByAndWindowPeers() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool("sort-zeros", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE z (id LONG, d DOUBLE, f FLOAT, k LONG)", context);
            engine.execute(
                    """
                            INSERT INTO z VALUES
                                (1, 0.0, 0.0::FLOAT, 30),
                                (2, -0.0, (-0.0)::FLOAT, 10),
                                (3, 0.0, 0.0::FLOAT, 20),
                                (4, -0.0, (-0.0)::FLOAT, 40),
                                (5, -1.0, (-1.0)::FLOAT, 5),
                                (6, 1.0, 1.0::FLOAT, 6),
                                (7, NULL, NULL, 7)
                            """,
                    context
            );
            // Verify negative zero sign bits are actually stored in z (rows 2 and 4).
            try (RecordCursorFactory f = compiler.compile("SELECT id, d, f FROM z WHERE id IN (1, 2) ORDER BY id", context).getRecordCursorFactory();
                 RecordCursor c = f.getCursor(context)) {
                Assert.assertTrue(c.hasNext());
                Assert.assertEquals(0L, Double.doubleToRawLongBits(c.getRecord().getDouble(1)));
                Assert.assertEquals(0, Float.floatToRawIntBits(c.getRecord().getFloat(2)));
                Assert.assertTrue(c.hasNext());
                Assert.assertEquals(Long.MIN_VALUE, Double.doubleToRawLongBits(c.getRecord().getDouble(1)));
                Assert.assertEquals(Integer.MIN_VALUE, Float.floatToRawIntBits(c.getRecord().getFloat(2)));
            }
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                // Multi-key tie-break: -0.0 and +0.0 must tie on primary key so secondary `k` orders them [2(10), 3(20), 1(30), 4(40)].
                for (String col : new String[]{"d", "f"}) {
                    for (String dir : new String[]{"ASC", "DESC", "ASC NULLS FIRST", "ASC NULLS LAST", "DESC NULLS FIRST", "DESC NULLS LAST"}) {
                        final String sql = "SELECT id, k FROM z WHERE " + col + " = 0.0 ORDER BY " + col + " " + dir + ", k ASC";
                        final StringSink sink = new StringSink();
                        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                             RecordCursor cursor = factory.getCursor(context)) {
                            print(factory, cursor, sink);
                        }
                        TestUtils.assertEquals(sql, "2\t10\n3\t20\n1\t30\n4\t40\n", sink);
                    }
                    // Window RANK() and DENSE_RANK(): -0.0 and +0.0 must share one peer group!
                    final String winAsc = "SELECT id, rank() OVER (ORDER BY " + col + " ASC), dense_rank() OVER (ORDER BY " + col + " ASC) FROM z WHERE " + col + " IS NOT NULL ORDER BY " + col + " ASC, id ASC";
                    final StringSink winAscSink = new StringSink();
                    try (RecordCursorFactory factory = compiler.compile(winAsc, context).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        print(factory, cursor, winAscSink);
                    }
                    TestUtils.assertEquals(
                            winAsc,
                            """
                                    5\t1\t1
                                    1\t2\t2
                                    2\t2\t2
                                    3\t2\t2
                                    4\t2\t2
                                    6\t6\t3
                                    """,
                            winAscSink
                    );
                    final String winDesc = "SELECT id, rank() OVER (ORDER BY " + col + " DESC), dense_rank() OVER (ORDER BY " + col + " DESC) FROM z WHERE " + col + " IS NOT NULL ORDER BY " + col + " DESC, id ASC";
                    final StringSink winDescSink = new StringSink();
                    try (RecordCursorFactory factory = compiler.compile(winDesc, context).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        print(factory, cursor, winDescSink);
                    }
                    TestUtils.assertEquals(
                            winDesc,
                            """
                                    6\t1\t1
                                    1\t2\t2
                                    2\t2\t2
                                    3\t2\t2
                                    4\t2\t2
                                    5\t6\t3
                                    """,
                            winDescSink
                    );
                }
            } finally {
                context.setQueryEngine(QueryEngine.LEGACY);
            }
            engine.execute("DROP TABLE z", context);
        }, configuration, LOG));
    }

    @Test
    public void testKeyOnlyTopNAndSharedPrefixStrings() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool("sort-m12", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE m12 AS (
                                SELECT
                                    (x * 73) % 1000 a,
                                    'prefix_0123456789_' || lpad(((x * 37) % 500)::VARCHAR, 4, '0') || '_tail' s,
                                    x id
                                FROM long_sequence(10_000)
                            )
                            """,
                    context
            );
            for (String sql : new String[]{
                    "SELECT a FROM m12 ORDER BY a LIMIT 25",
                    "SELECT a FROM m12 ORDER BY a DESC LIMIT 25",
                    "SELECT a FROM m12 ORDER BY a LIMIT -25",
                    "SELECT s, id FROM m12 ORDER BY s, id LIMIT 50",
                    "SELECT s, id FROM m12 ORDER BY s DESC, id LIMIT 50",
            }) {
                assertRows(compiler, context, sql);
            }
            engine.execute("DROP TABLE m12", context);
        }, configuration, LOG));
    }

    /**
     * Compares the rows of the engines, and returns what the batch engine did.
     */
    private static PlanAnalysis assertRows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink expected = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory(); RecordCursor cursor = factory.getCursor(context)) {
            print(factory, cursor, expected);
        }
        final PlanAnalysis evidence;
        final StringSink actual = new StringSink();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             BatchMetrics metrics = BatchMetrics.open();
             RecordCursor cursor = factory.getCursor(context)) {
            print(factory, cursor, actual);
            evidence = metrics.metrics();
        } finally {
            context.setQueryEngine(previousEngine);
        }
        TestUtils.assertEquals(sql, expected, actual);
        return evidence;
    }

    private static void print(RecordCursorFactory factory, RecordCursor cursor, StringSink sink) {
        while (cursor.hasNext()) {
            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
        }
    }
}
