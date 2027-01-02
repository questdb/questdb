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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.jit.JitUtil;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

/**
 * A filter whose conjuncts the JIT compiles only in part runs the JIT on those conjuncts and the Java filter on the
 * rows they keep with the conjuncts the JIT declined, see {@link io.questdb.jit.CompiledFilter#isPartial}. The expected rows come from plain Java over the
 * rows the tests insert: row {@code x} has {@code v = x % 10}, {@code s = 'a' || x % 3} and {@code sym = 's' || x % 4}.
 */
public class PartialJitFilterTest extends AbstractCairoTest {
    private static final String FILTER = "v = 3 AND concat(s, 'x') = 'a1x'";
    private static final int[] JIT_MODES = {SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR, SqlJitMode.JIT_MODE_ENABLED};
    private static final int ROW_COUNT = 1_000;

    @Override
    @Before
    public void setUp() {
        Assume.assumeTrue(JitUtil.isJitSupported());
        super.setUp();
    }

    @Test
    public void testAggregatesJitCompileTheConjunctsTheJitAccepts() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final long[] symCounts = new long[4];
            long count = 0;
            final StringBuilder topIds = new StringBuilder("id\n");
            for (int x = ROW_COUNT, top = 0; x > 0; x--) {
                if (isKept(x)) {
                    symCounts[x % 4]++;
                    count++;
                    if (top++ < 3) {
                        topIds.append(x).append('\n');
                    }
                }
            }
            final StringBuilder bySym = new StringBuilder("sym\tc\n");
            final StringBuilder rollup = new StringBuilder("sym\tc\n\t").append(count).append('\n');
            for (int i = 0; i < 4; i++) {
                if (symCounts[i] > 0) {
                    bySym.append('s').append(i).append('\t').append(symCounts[i]).append('\n');
                    rollup.append('s').append(i).append('\t').append(symCounts[i]).append('\n');
                }
            }
            for (int jitMode : JIT_MODES) {
                sqlExecutionContext.setJitMode(jitMode);
                final String jit = jitMode == SqlJitMode.JIT_MODE_DISABLED ? "Async " : "Async JIT ";
                assertQuery("SELECT sym, count() c FROM pj WHERE " + FILTER + " ORDER BY sym")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining(jit + "Group By")
                        .withBatchPlanContaining("Group By", "Table Scan", "filter: v = 3 AND concat(s, 'x') = 'a1x'")
                        .returns(bySym.toString());
                // Count sizes the filter's cursor, whose count-only frames a partial compiled filter fills
                assertQuery("SELECT count() c FROM pj WHERE " + FILTER)
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .withPlanContaining("Count", jit + "Filter")
                        .withBatchPlanContaining("Group By", "Table Scan", "filter: v = 3 AND concat(s, 'x') = 'a1x'")
                        .returns("c\n" + count + "\n");
                assertQuery("SELECT id FROM pj WHERE " + FILTER + " ORDER BY id DESC LIMIT 3")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining(jit + "Top K")
                        .withBatchPlanContaining("Top K", "Table Scan", "filter: v = 3 AND concat(s, 'x') = 'a1x'")
                        .returns(topIds.toString());
                assertQuery("SELECT sym, count() c FROM pj WHERE " + FILTER + " GROUP BY ROLLUP(sym) ORDER BY sym")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining(jit + "Group By")
                        .withBatchPlanContaining("Group By", "grouping sets:", "Table Scan", "filter: v = 3 AND concat(s, 'x') = 'a1x'")
                        .returns(rollup.toString());
            }
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        });
    }

    @Test
    public void testBindVariablesOfTheJitConjuncts() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.clear();
            bindVariableService.setLong(0, 3);
            bindVariableService.setStr(1, "a1x");
            try (RecordCursorFactory factory = select("SELECT id FROM pj WHERE v = $1 AND concat(s, 'x') = $2")) {
                assertFactory(factory).withContext(sqlExecutionContext).returns(expectedIds(3, 1));
                bindVariableService.setLong(0, 4);
                bindVariableService.setStr(1, "a2x");
                assertFactory(factory).withContext(sqlExecutionContext).returns(expectedIds(4, 2));
            }
            assertQuery("SELECT id FROM pj WHERE v = $1 AND concat(s, 'x') = $2")
                    .noLeakCheck()
                    .withPlanContaining("Async JIT Filter")
                    .withBatchPlanContaining("Table Scan", "filter: v = $1 AND concat(s, 'x') = $2")
                    .returns(expectedIds(4, 2));
        });
    }

    @Test
    public void testCountOnlyFramesOfPartialFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            long expected = 0;
            for (int x = 1; x <= ROW_COUNT; x++) {
                if (isKept(x)) {
                    expected++;
                }
            }
            for (int jitMode : JIT_MODES) {
                sqlExecutionContext.setJitMode(jitMode);
                try (
                        RecordCursorFactory factory = select("SELECT id FROM pj WHERE " + FILTER);
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals("jit mode " + jitMode, expected, counter.get());
                }
            }
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        });
    }

    @Test
    public void testFilterJitCompilesTheConjunctsTheJitAccepts() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String expected = expectedIds(3, 1);
            final String[] filters = {
                    FILTER,
                    "concat(s, 'x') = 'a1x' AND v = 3",
                    "(v = 3 AND concat(s, 'x') = 'a1x') AND id > 0",
                    "v = 3 AND (concat(s, 'x') = 'a1x' AND id > 0)",
                    "v = 3 AND concat(s, 'x') = 'a1x' AND concat(sym, 'y') != 'zy'"
            };
            for (String filter : filters) {
                for (int jitMode : JIT_MODES) {
                    sqlExecutionContext.setJitMode(jitMode);
                    assertQuery("SELECT id FROM pj WHERE " + filter)
                            .noLeakCheck()
                            .withPlanContaining(jitMode == SqlJitMode.JIT_MODE_DISABLED ? "Async Filter" : "Async JIT Filter")
                            .withBatchPlanContaining("Table Scan", "pj", "filter:")
                            .returns(expected);
                }
            }
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            // with no conjunct the JIT accepts, the filter stays a Java filter
            assertQuery("SELECT id FROM pj WHERE concat(s, 'x') = 'a1x' AND concat(v::VARCHAR, 'y') = '3y'")
                    .noLeakCheck()
                    .withPlanContaining("Async Filter")
                    .withBatchPlanContaining("Table Scan", "filter: concat(s, 'x') = 'a1x' AND concat(v::VARCHAR, 'y') = '3y'")
                    .returns(expected);
            // nor does an OR split
            assertQuery("SELECT id FROM pj WHERE v = 3 AND concat(s, 'x') = 'a1x' OR id < 0")
                    .noLeakCheck()
                    .withPlanContaining("Async Filter")
                    .withBatchPlanContaining("Table Scan", "filter: v = 3 AND concat(s, 'x') = 'a1x' OR id < 0")
                    .returns(expected);
        });
    }

    @Test
    public void testFramesWithColumnTopsAndParquetFrames() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            execute("ALTER TABLE pj ADD COLUMN w INT");
            execute("""
                    INSERT INTO pj
                    SELECT (x + 1_000)::INT, (x + 1_000) % 10, 'a' || ((x + 1_000) % 3), 's' || ((x + 1_000) % 4),
                        timestamp_sequence('2024-01-05', 300_000_000L), ((x + 1_000) % 2)::INT
                    FROM long_sequence(1_000)
                    """);
            execute("ALTER TABLE pj CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            final StringBuilder all = new StringBuilder("id\n");
            final StringBuilder withW = new StringBuilder("id\n");
            for (int x = 1; x <= 2 * ROW_COUNT; x++) {
                if (isKept(x)) {
                    all.append(x).append('\n');
                    if (x > ROW_COUNT && x % 2 == 1) {
                        withW.append(x).append('\n');
                    }
                }
            }
            for (int jitMode : JIT_MODES) {
                sqlExecutionContext.setJitMode(jitMode);
                assertQuery("SELECT id FROM pj WHERE " + FILTER)
                        .noLeakCheck()
                        .returns(all.toString());
                assertQuery("SELECT id FROM pj WHERE w = 1 AND " + FILTER)
                        .noLeakCheck()
                        .returns(withW.toString());
            }
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            assertQuery("SELECT id FROM pj WHERE w = 1 AND " + FILTER)
                    .noLeakCheck()
                    .withPlanContaining("Async JIT Filter")
                    .withBatchPlanContaining("Table Scan", "filter: w = 1 AND v = 3 AND concat(s, 'x') = 'a1x'")
                    .returns(withW.toString());
        });
    }

    @Test
    public void testIrTooLargeForConjunctsTheJitAcceptsAlone() throws Exception {
        // id + i <> 0 takes 6 IR instructions of 24 bytes, so 500 of them overflow the IR memory of the JIT, 64 KiB by
        // default, which each fits on its own: no conjunct is left to the Java filter, and the whole filter runs in
        // Java, as when the JIT declines it.
        assertMemoryLeak(() -> {
            createTable();
            final StringBuilder filter = new StringBuilder("v = 3");
            for (int i = 1; i <= 500; i++) {
                filter.append(" AND id + ").append(i).append(" <> 0");
            }
            final StringBuilder expected = new StringBuilder("id\n");
            for (int x = 1; x <= ROW_COUNT; x++) {
                if (x % 10 == 3) {
                    expected.append(x).append('\n');
                }
            }
            assertQuery("SELECT id FROM pj WHERE " + filter)
                    .noLeakCheck()
                    .withPlanContaining("Async Filter")
                    .withBatchPlanContaining("Table Scan", "filter: v = 3 AND id + 1 != 0")
                    .returns(expected.toString());
            assertQuery("SELECT id FROM pj WHERE v = 3 AND id + 500 <> 0")
                    .noLeakCheck()
                    .withPlanContaining("Async JIT Filter")
                    .withBatchPlanContaining("Table Scan", "filter: v = 3 AND id + 500 != 0")
                    .returns(expected.toString());
        });
    }

    @Test
    public void testJavaFilterReadsOnlyTheConjunctsTheJitDeclines() throws Exception {
        // The Java filter re-checks the rows the compiled filter keeps with the conjuncts the JIT declined, in their
        // written order, and leaves out the ones it compiled. Each worker evaluates its own clone of a residual filter
        // that is not thread-safe. The residual filters borrow those conjuncts from the filter and its clones.
        assertMemoryLeak(() -> {
            createTable();
            // the plan of a filter alone names column i of pj [column i]: s is column 2 and sym column 3
            final String[][] filters = {
                    {FILTER, "concat([[column 2],'x'])='a1x'"},
                    {"concat(s, 'x') = 'a1x' AND v = 3", "concat([[column 2],'x'])='a1x'"},
                    {"v = 3 AND concat(s, 'x') = 'a1x' AND id > 0 AND concat(sym, 'y') != 'zy'", "(concat([[column 2],'x'])='a1x' and concat([[column 3],'y'])!='zy')"},
                    {"s ~ '1$' AND v = 3", "[column 2] ~ 1$"}
            };
            final String expected = expectedIds(3, 1);
            for (String[] filter : filters) {
                // AsyncJitFilterAtom is LEGACY-only; BATCH evaluates the full filter inside Table Scan.
                if (sqlExecutionContext.getQueryEngine() == QueryEngine.LEGACY) {
                    try (RecordCursorFactory factory = select("SELECT * FROM pj WHERE " + filter[0])) {
                        final AsyncJitFilteredRecordCursorFactory.AsyncJitFilterAtom atom = jitFilterAtom(factory);
                        Assert.assertTrue(filter[0], atom.getCompiledFilter().isPartial());
                        final Function residual = atom.getResidualFilter(-1);
                        Assert.assertNotSame(filter[0], atom.getFilter(-1), residual);
                        final TextPlanSink sink = new TextPlanSink();
                        sink.val(residual);
                        TestUtils.assertEquals(filter[1], sink.getSink());
                        if (!residual.isThreadSafe()) {
                            Assert.assertNotSame(filter[0], residual, atom.getResidualFilter(0));
                        }
                    }
                }
                assertQuery("SELECT id FROM pj WHERE " + filter[0])
                        .noLeakCheck()
                        .withPlanContaining("Async JIT Filter")
                        .withBatchPlanContaining("Table Scan", "pj", "filter:")
                        .returns(expected);
            }
            // a filter the JIT compiles whole has no residual filter
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.LEGACY) {
                try (RecordCursorFactory factory = select("SELECT * FROM pj WHERE v = 3 AND id > 0")) {
                    final AsyncJitFilteredRecordCursorFactory.AsyncJitFilterAtom atom = jitFilterAtom(factory);
                    Assert.assertFalse(atom.getCompiledFilter().isPartial());
                    Assert.assertNull(atom.getResidualFilter(-1));
                }
            }
        });
    }

    @Test
    public void testJitConjunctsStayBehindFallibleOrRandomJavaConjuncts() throws Exception {
        // The JIT runs its conjuncts before the Java filter, so it takes none written after a conjunct it declines that
        // may fail on a value or draws random values: s > 0 fails on 'bad', which v = 1 drops only when it runs first,
        // as the Java filter runs it with the JIT off. A conjunct whose value varies with time alone, such as
        // systimestamp(), takes the same value whichever rows the JIT drops before it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE inputs (s VARCHAR, v INT)");
            execute("INSERT INTO inputs VALUES ('bad', 0), ('7', 1)");
            final String error = "inconvertible value: `bad` [VARCHAR -> INT]";
            for (int jitMode : JIT_MODES) {
                sqlExecutionContext.setJitMode(jitMode);
                final String jitFilter = jitMode == SqlJitMode.JIT_MODE_DISABLED ? "Async Filter" : "Async JIT Filter";
                final String[][] cases = {
                        {"s > 0 AND v = 1", "Async Filter"},
                        {"s > 0 AND (v + 1) * (v + 2) > 3", "Async Filter"},
                        {"v >= 0 AND s > 0 AND v = 1", jitFilter},
                        {"concat(s, 'x') != 'x' AND s > 0 AND v = 1", "Async Filter"}
                };
                for (String[] c : cases) {
                    assertQuery("SELECT v FROM inputs WHERE " + c[0]).noLeakCheck().withBatchPlanContaining("Table Scan", "inputs", "filter:").assertsPlanContaining(c[1]);
                    assertQuery("SELECT v FROM inputs WHERE " + c[0]).noLeakCheck().failsWith(error);
                }
                final String[][] kept = {
                        {"v = 1 AND s > 0", jitFilter},
                        {"(v + 1) * (v + 2) > 3 AND s > 0", jitFilter},
                        {"concat(s, 'x') != 'x' AND v = 1 AND s > 0", jitFilter},
                        {"rnd_int(0, 1, 0) >= 0 AND v = 1", "Async Filter"},
                        {"v = 1 AND rnd_int(0, 1, 0) >= 0", jitFilter},
                        {"systimestamp() >= 0::TIMESTAMP AND v = 1", jitFilter}
                };
                for (String[] c : kept) {
                    assertQuery("SELECT v FROM inputs WHERE " + c[0])
                            .noLeakCheck()
                            .withPlanContaining(c[1])
                            .withBatchPlanContaining("Table Scan", "inputs", "filter:")
                            .returns("v\n1\n");
                }
            }
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        });
    }

    @Test
    public void testJitConjunctsStayBehindTextComparedWithTimestamp() throws Exception {
        // a comparison of text with a TIMESTAMP parses the text of each row and fails on 'bad', which v = 1 drops only
        // when it runs first
        assertMemoryLeak(() -> {
            execute("CREATE TABLE inputs (s VARCHAR, y SYMBOL, v INT, ts TIMESTAMP)");
            execute("INSERT INTO inputs VALUES ('bad', 'bad', 0, '2024-01-01'),"
                    + " ('2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z', 1, '2024-01-01')");
            for (int jitMode : JIT_MODES) {
                sqlExecutionContext.setJitMode(jitMode);
                final String jitFilter = jitMode == SqlJitMode.JIT_MODE_DISABLED ? "Async Filter" : "Async JIT Filter";
                final String[][] cases = {
                        {"ts = s AND v = 1", "inconvertible value: `bad` [VARCHAR -> TIMESTAMP]"},
                        {"ts <= s AND v = 1", "inconvertible value: `bad` [VARCHAR -> TIMESTAMP]"},
                        {"y = ts AND v = 1", "inconvertible value: `bad` [SYMBOL -> TIMESTAMP]"},
                        {"ts = y AND v = 1", "inconvertible value: `bad` [SYMBOL -> TIMESTAMP]"},
                        {"y <> '2023-01-01T00:00:00.000000Z'::timestamp AND v = 1", "inconvertible value: `bad` [SYMBOL -> TIMESTAMP]"},
                        {"ts IN (y, '2023-01-01') AND v = 1", "inconvertible value: `bad` [SYMBOL -> TIMESTAMP]"},
                };
                for (String[] c : cases) {
                    assertQuery("SELECT v FROM inputs WHERE " + c[0]).noLeakCheck().withBatchPlanContaining("Table Scan", "inputs", "filter:").assertsPlanContaining("Async Filter");
                    assertQuery("SELECT v FROM inputs WHERE " + c[0]).noLeakCheck().failsWith(c[1]);
                }
                for (String filter : new String[]{"v = 1 AND ts = s", "v = 1 AND y = ts", "ts IN s AND v = 1"}) {
                    assertQuery("SELECT v FROM inputs WHERE " + filter)
                            .noLeakCheck()
                            .withPlanContaining(jitFilter)
                            .withBatchPlanContaining("Table Scan", "inputs", "filter:", "v = 1")
                            .returns("v\n1\n");
                }
            }
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        });
    }

    @Test
    public void testJitConjunctsRunBeforeLenientPolicyComparison() throws Exception {
        // an EXPIRE ROWS policy reads text that spells no timestamp as NULL, so its comparisons with a TIMESTAMP never
        // fail on 'bad', and the JIT takes v = 1 ahead of them
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (s VARCHAR, y SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('bad', 'bad', 0, '2024-01-01'),"
                    + " ('2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z', 1, '2024-01-01T01:00:00.000000Z'),"
                    + " ('2023-01-01T00:00:00.000000Z', '2023-01-01T00:00:00.000000Z', 1, '2023-01-01')");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)");
            drainWalAndMatViewQueues();
            for (String policy : new String[]{
                    "y = '2023-01-01T00:00:00.000000Z'::TIMESTAMP",
                    "ts IN (y, '2023-01-01')",
                    "ts = s",
            }) {
                execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN " + policy);
                drainWalAndMatViewQueues();
                // the policy hides the row of 2023, and keeps the row of 'bad', whose text reads as NULL
                assertQuery("SELECT s, v FROM mv WHERE v = 1")
                        .noLeakCheck()
                        .withPlanContaining("Async JIT Filter")
                        .withBatchPlanContaining("Table Scan", "mv", "filter:")
                        .returns("""
                                s\tv
                                2024-01-01T00:00:00.000000Z\t1
                                """);
                assertQuery("SELECT s, v FROM mv")
                        .noLeakCheck()
                        .returns("""
                                s\tv
                                bad\t0
                                2024-01-01T00:00:00.000000Z\t1
                                """);
            }
        });
    }

    @Test
    public void testOuterJoinKeepsJitOfPreservedSide() throws Exception {
        // WHERE reduces the FULL JOIN to a LEFT JOIN and pushes both conjuncts into the scan of l, whose JIT filter
        // keeps v = 3, as it would without the conjunct the JIT cannot compile.
        assertMemoryLeak(() -> {
            createTable();
            execute("CREATE TABLE pr AS (SELECT x::INT id FROM long_sequence(100))");
            final StringBuilder expected = new StringBuilder("id\tid1\n");
            for (int x = 1; x <= ROW_COUNT; x++) {
                if (isKept(x)) {
                    expected.append(x).append('\t').append(x <= 100 ? Integer.toString(x) : "null").append('\n');
                }
            }
            for (String join : new String[]{"LEFT", "FULL"}) {
                assertQuery("SELECT l.id, r.id FROM pj l " + join + " JOIN pr r ON l.id = r.id WHERE l.v = 3 AND concat(l.s, 'x') = 'a1x' ORDER BY l.id")
                        .noLeakCheck()
                        .withPlanContaining("Async JIT Filter")
                        .withBatchPlanContaining("Hash Left Join", "Table Scan", "filter: l.v = 3 AND concat(l.s, 'x') = 'a1x'")
                        .returns(expected.toString());
            }
        });
    }

    @Test
    public void testWorkersEvaluateTheirOwnResidualFilter() throws Exception {
        // Four workers filter 1_000-row frames, and each evaluates the declined conjunct, which keeps state between
        // rows, on the rows v > 3 keeps. A worker that shared another one's residual filter would mix up the rows it
        // reads: row x has v = x % 10 and s = s2 = letter(x % 5) || x % 7, with letters A to E.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 64);
        final int rowCount = 300_000;
        long countA = 0;
        long sumA = 0;
        long countA1 = 0;
        long sumA1 = 0;
        final long[] countByS2 = new long[7];
        final long[] sumByS2 = new long[7];
        final StringBuilder idsA1 = new StringBuilder("id\n");
        for (int x = 1; x <= rowCount; x++) {
            final long v = x % 10;
            if (v > 3 && x % 5 == 0) {
                countA++;
                sumA += v;
                countByS2[x % 7]++;
                sumByS2[x % 7] += v;
                if (x % 7 == 1) {
                    countA1++;
                    sumA1 += v;
                    idsA1.append(x).append('\n');
                }
            }
        }
        final StringBuilder rollup = new StringBuilder("s2\tc\tsv\n\t").append(countA).append('\t').append(sumA).append('\n');
        for (int i = 0; i < 7; i++) {
            rollup.append('A').append(i).append('\t').append(countByS2[i]).append('\t').append(sumByS2[i]).append('\n');
        }
        // the query, its plan, its rows and whether its factory supports random access (r) and knows its size (s)
        final String[][] cases = {
                {"SELECT count() c, sum(v) sv FROM pw WHERE v > 3 AND s ~ 'A'", "Async JIT Group By workers: 4", "c\tsv\n" + countA + '\t' + sumA + '\n', "s"},
                {"SELECT count() c, sum(v) sv FROM pw WHERE v > 3 AND s2 ~ 'A'", "Async JIT Group By workers: 4", "c\tsv\n" + countA + '\t' + sumA + '\n', "s"},
                {"SELECT count() c, sum(v) sv FROM pw WHERE v > 3 AND concat(s, 'x') = 'A1x'", "Async JIT Group By workers: 4", "c\tsv\n" + countA1 + '\t' + sumA1 + '\n', "s"},
                {"SELECT count() c FROM pw WHERE v > 3 AND concat(s, 'x') = 'A1x'", "Async JIT Filter workers: 4", "c\n" + countA1 + '\n', "s"},
                {"SELECT id FROM pw WHERE v > 3 AND concat(s, 'x') = 'A1x'", "Async JIT Filter workers: 4", idsA1.toString(), "r"},
                {"SELECT s2, count() c, sum(v) sv FROM pw WHERE v > 3 AND s ~ 'A' GROUP BY ROLLUP(s2) ORDER BY s2", "Async JIT Group By workers: 4", rollup.toString(), "rs"}
        };
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(4), (engine, _, context) -> {
            engine.execute("CREATE TABLE pw (id INT, v LONG, s VARCHAR, s2 STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    INSERT INTO pw
                    SELECT x::INT, x % 10, (CASE x % 5 WHEN 0 THEN 'A' WHEN 1 THEN 'B' WHEN 2 THEN 'C' WHEN 3 THEN 'D' ELSE 'E' END || (x % 7))::VARCHAR,
                        CASE x % 5 WHEN 0 THEN 'A' WHEN 1 THEN 'B' WHEN 2 THEN 'C' WHEN 3 THEN 'D' ELSE 'E' END || (x % 7),
                        timestamp_sequence('2024-01-01', 1_000_000L)
                    FROM long_sequence(300_000)
                    """, context);
            context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            for (String[] c : cases) {
                for (int i = 0; i < 4; i++) {
                    final QueryAssertion assertion = assertQuery(c[0])
                            .withEngine(engine)
                            .withContext(context)
                            .noLeakCheck()
                            .withPlanContaining(c[1])
                            .withBatchPlanContaining("Table Scan", "pw", "filter: v > 3 AND");
                    if (c[3].indexOf('r') < 0) {
                        assertion.noRandomAccess();
                    }
                    if (c[3].indexOf('s') >= 0) {
                        assertion.expectSize();
                    }
                    assertion.returns(c[2]);
                }
            }
        }, configuration, LOG));
    }

    private static void createTable() throws Exception {
        execute("CREATE TABLE pj (id INT, v LONG, s VARCHAR, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO pj
                SELECT x::INT, x % 10, 'a' || (x % 3), 's' || (x % 4), timestamp_sequence('2024-01-01', 300_000_000L)
                FROM long_sequence(1_000)
                """);
    }

    private static String expectedIds(int v, int s) {
        final StringBuilder sb = new StringBuilder("id\n");
        for (int x = 1; x <= ROW_COUNT; x++) {
            if (x % 10 == v && x % 3 == s) {
                sb.append(x).append('\n');
            }
        }
        return sb.toString();
    }

    private static boolean isKept(int x) {
        return x % 10 == 3 && x % 3 == 1;
    }

    private static AsyncJitFilteredRecordCursorFactory.AsyncJitFilterAtom jitFilterAtom(RecordCursorFactory factory) {
        RecordCursorFactory f = factory;
        while (!(f instanceof AsyncJitFilteredRecordCursorFactory jit)) {
            Assert.assertNotNull(factory.toString(), f);
            f = f.getBaseFactory();
        }
        return jit.getAtom();
    }
}
