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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.IntHashSet;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Rows of equal keys of a sort over a scan that reads backward go deterministically by the frames of the scan while
 * drivers share parts of those frames.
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
                    final Object[][] inputs = {
                            {"SELECT id, k FROM (SELECT id, k, ts FROM t ORDER BY ts DESC LIMIT 3_000)", backwardIds(1, false, 3_000), true},
                            {"SELECT id, k FROM (SELECT id, k, ts FROM t WHERE id > 10 ORDER BY ts DESC LIMIT 3_000)", backwardIds(11, false, 3_000), true},
                            {"SELECT id, k FROM (SELECT id, k, ts FROM t WHERE id > 10 ORDER BY ts DESC LIMIT 17_000)", backwardIds(11, false, 17_000), true},
                            {"SELECT id, k FROM (SELECT id, k, ts FROM t WHERE s = 's1' ORDER BY ts DESC LIMIT 2_600)", backwardIds(1, true, 2_600), false},
                            {"SELECT id, k FROM (SELECT id, k, ts FROM t WHERE s = 's1' AND id > 10 ORDER BY ts DESC LIMIT 2_600)", backwardIds(11, true, 2_600), false},
                    };
                    final Object[][] orders = {
                            {" ORDER BY k", false, -1},
                            {" ORDER BY k DESC", true, -1},
                            {" ORDER BY k LIMIT 7", false, 7},
                            {" ORDER BY k LIMIT 2_500", false, 2_500},
                            {" ORDER BY k DESC LIMIT 1_000", true, 1_000},
                    };
                    for (Object[] input : inputs) {
                        final String baseSql = (String) input[0];
                        final int[] innerIds = (int[]) input[1];
                        final boolean checkPartMonotonic = (boolean) input[2];
                        for (Object[] order : orders) {
                            assertKeySorted(compiler, context, baseSql + order[0], innerIds, (boolean) order[1], (int) order[2], checkPartMonotonic);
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
            // Single-frame backward scan keeps rows 100_001..500_000 with ascending frame row ids within the frame.
            final StringSink allTailAsc = new StringSink();
            for (int k = 0; k < 5; k++) {
                int first = 100_001 + (k - 100_001 % 5 + 5) % 5;
                for (int id = first; id <= 500_000; id += 5) {
                    allTailAsc.put(id).put("\tk").put(k).put('\n');
                }
            }
            final StringSink tailLimit7 = new StringSink();
            for (int i = 0; i < 7; i++) {
                tailLimit7.put(100_005 + 5 * i).put("\tk0\n");
            }
            final StringSink tailLimitNeg3000 = new StringSink();
            for (int id = 485_004; id <= 499_999; id += 5) {
                tailLimitNeg3000.put(id).put("\tk4\n");
            }
            final StringSink orderKTsDesc = new StringSink();
            for (int k = 0; k < 5; k++) {
                int last = 500_000 - (500_000 % 5 - k + 5) % 5;
                for (int id = last; id >= 1; id -= 5) {
                    orderKTsDesc.put(id).put("\tk").put(k).put('\n');
                }
            }
            final StringSink orderTsDescK = new StringSink();
            for (int id = 500_000; id >= 1; id--) {
                orderTsDescK.put(id).put("\tk").put(id % 5).put('\n');
            }
            final Object[][] cases = {
                    {"SELECT id, k FROM (SELECT id, k, ts FROM t WHERE id > 10 ORDER BY ts DESC LIMIT 400_000) ORDER BY k", allTailAsc},
                    {"SELECT id, k FROM (SELECT id, k, ts FROM t WHERE id > 10 ORDER BY ts DESC LIMIT 400_000) ORDER BY k LIMIT 7", tailLimit7},
                    {"SELECT id, k FROM (SELECT id, k, ts FROM t WHERE id > 10 ORDER BY ts DESC LIMIT 400_000) ORDER BY k LIMIT -3_000", tailLimitNeg3000},
                    {"SELECT id, k FROM (SELECT id, k, ts FROM t ORDER BY ts DESC LIMIT 400_000) ORDER BY k", allTailAsc},
                    {"SELECT id, k FROM t ORDER BY k, ts DESC", orderKTsDesc},
                    {"SELECT id, k FROM t ORDER BY ts DESC, k", orderTsDescK},
            };
            for (Object[] testCase : cases) {
                final String sql = (String) testCase[0];
                final PlanAnalysis evidence = assertExactRows(compiler, context, sql, (CharSequence) testCase[1]);
                Assert.assertEquals(sql, 2, evidence.getMetric(Metric.DRIVERS));
                // At TableScan.MORSEL_ROW_LIMIT (122_880), 400_000..500_000 rows are 4..5 morsels.
                // With 2 drivers and MORSELS_PER_DRIVER = 4, ScanInput cuts the single frame into
                // 63_488-row morsels (7..8 morsels for LIMIT 400_000). LIMIT 7 runs Top K serially
                // on the consumer (no fan-out segment), while the other queries add sort/fan-out morsels.
                final long minMorsels = sql.endsWith("LIMIT 7") ? 6 : 10;
                Assert.assertTrue(sql + ", morsels=" + evidence.getMetric(Metric.MORSELS), evidence.getMetric(Metric.MORSELS) > minMorsels);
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
                    final Object[][] limits = {
                            {"-3_000", -3_000, 0},
                            {"$1", -5_000, 0},
                            {"-9_000, -1_000", -9_000, -1_000},
                            {"$1, $2", -5_000, -1_500},
                    };
                    for (boolean filtered : new boolean[]{false, true}) {
                        final String filter = filtered ? " WHERE id > 10" : "";
                        final int minId = filtered ? 11 : 1;
                        for (boolean desc : new boolean[]{false, true}) {
                            final String direction = desc ? " DESC" : "";
                            for (Object[] limitSpec : limits) {
                                context.getBindVariableService().clear();
                                context.getBindVariableService().setLong(0, -5_000);
                                context.getBindVariableService().setLong(1, -1_500);
                                final int[] innerIds = tailSliceIds(minId, desc, (int) limitSpec[1], (int) limitSpec[2]);
                                final String rows = "SELECT id, k FROM (SELECT id, k, ts FROM t" + filter + " ORDER BY ts" + direction + " LIMIT " + limitSpec[0] + ")";
                                assertKeySorted(compiler, context, rows + " ORDER BY k", innerIds, false, -1, false);
                                assertKeySorted(compiler, context, rows + " ORDER BY k DESC LIMIT 700", innerIds, true, 700, false);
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
                    assertTsDescK(compiler, context, "SELECT id, k, ts FROM t ORDER BY ts DESC, k", 1, -1);
                    assertTsDescK(compiler, context, "SELECT id, k, ts FROM t WHERE id > 10 ORDER BY ts DESC, k", 11, -1);
                    assertKSOrdered(compiler, context, "SELECT id, k, s FROM (SELECT id, k, s FROM t ORDER BY k, s LIMIT 3_000) ORDER BY k, s", 3_000);
                    // First 3_000 rows ordered by (s, k) all have s = 's0' (6_666 such rows), so WHERE s = 's1' is empty.
                    assertExactRows(compiler, context, "SELECT id, k, s FROM (SELECT id, k, s FROM t ORDER BY s, k LIMIT 3_000) WHERE s = 's1' ORDER BY k", "");
                    assertTsDescK(compiler, context, "SELECT id, k, ts FROM t WHERE k = 'k1' ORDER BY ts DESC, k", 1, 1);
                    assertK1S1(compiler, context, "SELECT id, k, s FROM (SELECT id, k, s, ts FROM t WHERE k = 'k1' AND s = 's1' ORDER BY ts DESC LIMIT 3_000) ORDER BY k, s");

                    // A single pinned key over a backward scan drops the outer sort on BATCH (leaving rows in ts DESC order):
                    // verify no outer Sort on BATCH and exact strictly-decreasing ids (19_996 down to 5_001 step 5).
                    final String pinnedOverBackward = "SELECT id, k FROM (SELECT id, k, ts FROM t WHERE k = 'k1' ORDER BY ts DESC LIMIT 3_000) ORDER BY k";
                    final StringSink expectedPinned = new StringSink();
                    for (int i = 0; i < 3_000; i++) {
                        expectedPinned.put(19_996 - 5 * i).put("\tk1\n");
                    }
                    final StringSink batchPlan = new StringSink();
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.printSql(compiler, context, "EXPLAIN " + pinnedOverBackward, batchPlan);
                        Assert.assertFalse("BATCH should eliminate outer sort: " + batchPlan, batchPlan.toString().contains("Sort"));
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                    assertExactRows(compiler, context, pinnedOverBackward, expectedPinned);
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
            final QueryEngine previousEngine = context.getQueryEngine();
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
                context.setQueryEngine(previousEngine);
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
            // gcd(73, 1000) = 1 -> each a in 0..999 appears 10 times; gcd(37, 500) = 1 -> each s value appears 20 times.
            final StringSink ascA = new StringSink();
            for (int i = 0; i < 25; i++) {
                ascA.put(i / 10).put('\n');
            }
            final StringSink descA = new StringSink();
            for (int i = 0; i < 25; i++) {
                descA.put(999 - i / 10).put('\n');
            }
            final StringSink tailA = new StringSink();
            for (int i = 0; i < 5; i++) {
                tailA.put(997).put('\n');
            }
            for (int i = 0; i < 10; i++) {
                tailA.put(998).put('\n');
            }
            for (int i = 0; i < 10; i++) {
                tailA.put(999).put('\n');
            }
            record SRow(String s, int id) {
            }
            final List<SRow> sRows = new ArrayList<>(10_000);
            for (int x = 1; x <= 10_000; x++) {
                final int key = (x * 37) % 500;
                final String padded = String.format("%04d", key);
                sRows.add(new SRow("prefix_0123456789_" + padded + "_tail", x));
            }
            sRows.sort(Comparator.comparing(SRow::s).thenComparingInt(SRow::id));
            final StringSink ascS = new StringSink();
            for (int i = 0; i < 50; i++) {
                ascS.put(sRows.get(i).s).put('\t').put(sRows.get(i).id).put('\n');
            }
            sRows.sort(Comparator.comparing(SRow::s).reversed().thenComparingInt(SRow::id));
            final StringSink descS = new StringSink();
            for (int i = 0; i < 50; i++) {
                descS.put(sRows.get(i).s).put('\t').put(sRows.get(i).id).put('\n');
            }
            assertExactRows(compiler, context, "SELECT a FROM m12 ORDER BY a LIMIT 25", ascA);
            assertExactRows(compiler, context, "SELECT a FROM m12 ORDER BY a DESC LIMIT 25", descA);
            assertExactRows(compiler, context, "SELECT a FROM m12 ORDER BY a LIMIT -25", tailA);
            assertExactRows(compiler, context, "SELECT s, id FROM m12 ORDER BY s, id LIMIT 50", ascS);
            assertExactRows(compiler, context, "SELECT s, id FROM m12 ORDER BY s DESC, id LIMIT 50", descS);
            engine.execute("DROP TABLE m12", context);
        }, configuration, LOG));
    }

    private static PlanAnalysis assertExactRows(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected) throws Exception {
        final StringSink actual = new StringSink();
        final PlanAnalysis evidence = runBatch(compiler, context, sql, actual);
        TestUtils.assertEquals(sql, expected, actual);
        return evidence;
    }

    private static void assertK1S1(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink first = new StringSink();
        runBatch(compiler, context, sql, first);
        final StringSink second = new StringSink();
        runBatch(compiler, context, sql, second);
        TestUtils.assertEquals(sql + " (deterministic)", first, second);

        final IntHashSet expectedIds = new IntHashSet();
        for (int x = 1; x <= ROWS; x++) {
            if (x % 5 == 1 && x % 3 == 1) {
                expectedIds.add(x);
            }
        }
        final String[] lines = splitNonEmptyLines(first);
        Assert.assertEquals(sql, expectedIds.size(), lines.length);
        final IntHashSet seen = new IntHashSet(lines.length);
        for (String line : lines) {
            final String[] cols = line.split("\t");
            Assert.assertEquals(sql + ": " + line, 3, cols.length);
            final int id = Integer.parseInt(cols[0]);
            Assert.assertTrue(sql + " unexpected id=" + id, expectedIds.contains(id));
            Assert.assertTrue(sql + " duplicate id=" + id, seen.add(id));
            Assert.assertEquals(sql, "k1", cols[1]);
            Assert.assertEquals(sql, "s1", cols[2]);
        }
    }

    private static void assertKSOrdered(SqlCompiler compiler, SqlExecutionContext context, String sql, int limit) throws Exception {
        final StringSink first = new StringSink();
        runBatch(compiler, context, sql, first);
        final StringSink second = new StringSink();
        runBatch(compiler, context, sql, second);
        TestUtils.assertEquals(sql + " (deterministic)", first, second);

        final int[] pairCounts = new int[15];
        for (int x = 1; x <= ROWS; x++) {
            pairCounts[(x % 5) * 3 + (x % 3)]++;
        }
        final int[] expectedPairs = new int[limit];
        int p = 0;
        for (int pair = 0; pair < 15 && p < limit; pair++) {
            for (int c = 0; c < pairCounts[pair] && p < limit; c++) {
                expectedPairs[p++] = pair;
            }
        }
        final String[] lines = splitNonEmptyLines(first);
        Assert.assertEquals(sql, limit, lines.length);
        final IntHashSet seen = new IntHashSet(limit);
        for (int i = 0; i < limit; i++) {
            final String[] cols = lines[i].split("\t");
            Assert.assertEquals(sql + ": " + lines[i], 3, cols.length);
            final int id = Integer.parseInt(cols[0]);
            Assert.assertTrue(sql + " id out of range: " + id, id >= 1 && id <= ROWS);
            Assert.assertTrue(sql + " duplicate id: " + id, seen.add(id));
            final int k = id % 5;
            final int s = id % 3;
            Assert.assertEquals(sql, "k" + k, cols[1]);
            Assert.assertEquals(sql, "s" + s, cols[2]);
            Assert.assertEquals(sql + " at row " + i, expectedPairs[i], k * 3 + s);
        }
    }

    private static void assertKeySorted(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            int[] innerIds,
            boolean desc,
            int outerLimit,
            boolean checkPartitionMonotonic
    ) throws Exception {
        final StringSink first = new StringSink();
        runBatch(compiler, context, sql, first);
        final StringSink second = new StringSink();
        runBatch(compiler, context, sql, second);
        TestUtils.assertEquals(sql + " (deterministic)", first, second);

        final IntHashSet allowed = new IntHashSet(innerIds.length);
        final int[] keyCounts = new int[5];
        for (int id : innerIds) {
            allowed.add(id);
            keyCounts[id % 5]++;
        }
        final int expectedCount = outerLimit < 0 ? innerIds.length : Math.min(outerLimit, innerIds.length);
        final int[] expectedKeys = new int[expectedCount];
        int pos = 0;
        for (int step = 0; step < 5 && pos < expectedCount; step++) {
            final int k = desc ? (4 - step) : step;
            for (int c = 0; c < keyCounts[k] && pos < expectedCount; c++) {
                expectedKeys[pos++] = k;
            }
        }
        final String[] lines = splitNonEmptyLines(first);
        Assert.assertEquals(sql, expectedCount, lines.length);
        final IntHashSet seen = new IntHashSet(expectedCount);
        int prevKey = -1;
        int prevPartition = Integer.MAX_VALUE;
        for (int i = 0; i < expectedCount; i++) {
            final String line = lines[i];
            final int tab = line.indexOf('\t');
            Assert.assertTrue(sql + ": " + line, tab > 0);
            final int id = Integer.parseInt(line.substring(0, tab));
            final String kStr = line.substring(tab + 1);
            Assert.assertTrue(sql + " unexpected id=" + id, allowed.contains(id));
            Assert.assertTrue(sql + " duplicate id=" + id, seen.add(id));
            final int k = id % 5;
            Assert.assertEquals(sql, "k" + k, kStr);
            Assert.assertEquals(sql + " key mismatch at row " + i, expectedKeys[i], k);
            if (checkPartitionMonotonic) {
                final int partition = id / 3_600;
                if (k != prevKey) {
                    prevKey = k;
                    prevPartition = partition;
                } else {
                    Assert.assertTrue(sql + " backward scan partition order broke at id=" + id, partition <= prevPartition);
                    prevPartition = partition;
                }
            }
        }
    }

    private static void assertTsDescK(SqlCompiler compiler, SqlExecutionContext context, String sql, int minId, int onlyK) throws Exception {
        final StringSink first = new StringSink();
        runBatch(compiler, context, sql, first);
        final StringSink second = new StringSink();
        runBatch(compiler, context, sql, second);
        TestUtils.assertEquals(sql + " (deterministic)", first, second);

        final List<long[]> expectedKeys = new ArrayList<>();
        final IntHashSet allowed = new IntHashSet();
        for (int x = minId; x <= ROWS; x++) {
            if (onlyK >= 0 && x % 5 != onlyK) {
                continue;
            }
            allowed.add(x);
            expectedKeys.add(new long[]{(x / 17L) * 10_000_000L, x % 5});
        }
        expectedKeys.sort((a, b) -> {
            final int cmp = Long.compare(b[0], a[0]);
            return cmp != 0 ? cmp : Long.compare(a[1], b[1]);
        });
        final String[] lines = splitNonEmptyLines(first);
        Assert.assertEquals(sql, expectedKeys.size(), lines.length);
        final IntHashSet seen = new IntHashSet(lines.length);
        final StringSink tsSink = new StringSink();
        for (int i = 0; i < lines.length; i++) {
            final String[] cols = lines[i].split("\t");
            Assert.assertEquals(sql + ": " + lines[i], 3, cols.length);
            final int id = Integer.parseInt(cols[0]);
            Assert.assertTrue(sql + " unexpected id=" + id, allowed.contains(id));
            Assert.assertTrue(sql + " duplicate id=" + id, seen.add(id));
            final long ts = (id / 17L) * 10_000_000L;
            final int k = id % 5;
            Assert.assertEquals(sql, "k" + k, cols[1]);
            tsSink.clear();
            MicrosTimestampDriver.INSTANCE.append(tsSink, ts);
            TestUtils.assertEquals(sql, tsSink, cols[2]);
            Assert.assertEquals(sql + " ts order at row " + i, expectedKeys.get(i)[0], ts);
            Assert.assertEquals(sql + " k order at row " + i, expectedKeys.get(i)[1], k);
        }
    }

    private static int[] backwardIds(int minId, boolean s1Only, int limit) {
        final int[] ids = new int[limit];
        int count = 0;
        for (int id = ROWS; id >= minId && count < limit; id--) {
            if (!s1Only || id % 3 == 1) {
                ids[count++] = id;
            }
        }
        if (count == limit) {
            return ids;
        }
        final int[] trimmed = new int[count];
        System.arraycopy(ids, 0, trimmed, 0, count);
        return trimmed;
    }

    private static PlanAnalysis runBatch(SqlCompiler compiler, SqlExecutionContext context, String sql, StringSink actual) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             BatchMetrics metrics = BatchMetrics.open();
             RecordCursor cursor = factory.getCursor(context)) {
            print(factory, cursor, actual);
            return metrics.metrics();
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String[] splitNonEmptyLines(StringSink sink) {
        if (sink.length() == 0) {
            return new String[0];
        }
        return sink.toString().split("\n");
    }

    private static int[] tailSliceIds(int minId, boolean desc, int negLo, int negHi) {
        final int total = ROWS - minId + 1;
        final int lo = total + negLo;
        final int hi = negHi == 0 ? total : total + negHi;
        final int[] ids = new int[hi - lo];
        for (int i = lo; i < hi; i++) {
            ids[i - lo] = desc ? (ROWS - i) : (minId + i);
        }
        return ids;
    }

    private static void print(RecordCursorFactory factory, RecordCursor cursor, StringSink sink) {
        while (cursor.hasNext()) {
            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
        }
    }
}
