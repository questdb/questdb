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

import io.questdb.PropertyKey;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Compares the projections that the Rust expression engine computes with the LEGACY engine, which shares none of their
 * code, and checks that the Rust engine computed them.
 */
public class NativeProjectionTest extends AbstractCairoTest {
    private final AtomicInteger programs = new AtomicInteger();

    @Before
    public void installHooks() {
        programs.set(0);
        engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
            @Override
            public void onGenerate() {
            }

            @Override
            public void onJitCompile() {
            }

            @Override
            public void onJitSerialize() {
            }

            @Override
            public void onNativeProgram() {
                programs.incrementAndGet();
            }
        });
    }

    @After
    @Override
    public void tearDown() throws Exception {
        engine.getBatchTestHooks().setCompileObserver(null);
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        super.tearDown();
    }

    @Test
    public void testAggregateArguments() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            // the arguments share a subexpression, one is masked by its FILTER, and one is a text
            assertMatchesLegacy("SELECT i, sum(d * (1 - f)) a, sum(d * (1 - f) * (1 + f)) b, avg(l * 2) c, max(l + i) e, count(l / i) g, "
                    + "sum(l + 1) FILTER (WHERE i > 100) h, count_distinct(substring(v, 2, 12)) k FROM t ORDER BY i");
            assertMatchesLegacy("SELECT sum(d * (1 - f)) a, min(substring(v, 2, 30)) b, max(left(s, 9)) c FROM t");
            assertMatchesLegacy("SELECT sum(added * 2) a, count(coalesce(v, 'x')) b FROM t WHERE l > 1_000_000_000");
        });
    }

    @Test
    public void testAggregateReadsFailedCells() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dec AS (SELECT x, x % 10 k, (CASE WHEN x = 700 THEN 9999999999999999.99m ELSE 1.25m END)::DECIMAL(18, 2) m "
                    + "FROM long_sequence(1_000))");
            assertErrorMatchesLegacy("SELECT k, sum(m * m * m * m * m) s FROM dec");
            assertMatchesLegacy("SELECT k, sum(m * m * m) s FROM dec WHERE x <> 700 ORDER BY k");
        });
    }

    @Test
    public void testBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            // the last four hold one value for every row, which the batches of an execution share
            final String sql = "SELECT l + $1 a, d * $2 b, substring(v, $3, 2) c, coalesce(v, $4) e, l % $1 g, i / $3 h, "
                    + "$5::VARCHAR f, $1 * 2 j, $2 + 1.5 k, from_base64('AQAB') m FROM t";
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bind(5, 0.5, 1, "x", "text");
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertEquals(1, programs.get());
                // each execution of one plan reads the values bound when it opens, NULL and an empty text included
                for (Object[] values : new Object[][]{{5L, 0.5, 1, "x", "text"}, {-7L, 3.0, 2, "", ""}, {null, null, 1, null, null}}) {
                    bind(values);
                    assertFactoryMatchesLegacy(sql, factory);
                }
            }
        });
    }

    @Test
    public void testColumnsOfOneProgram() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            // passed on, computed over fixed-width values, a constant, and texts that point into the input
            assertMatchesLegacy("SELECT l, l + i a, d * 2 - f b, 7 c, i / 0 z, v, left(v, 3) p, right(s, 2) q, substring(v, 2, 30) r, "
                    + "length(v) n, l > i g, CASE WHEN i > 0 THEN v ELSE 'none' END w, coalesce(v, 'null') y FROM t");
            assertMatchesLegacy("SELECT added + 1 a, coalesce(added, -1) b FROM t");
            assertMatchesLegacy("SELECT l + 1 a FROM t WHERE i > 100_000_000");
        });
    }

    @Test
    public void testEvaluationsAllocateNothing() throws Exception {
        // once warm, an evaluation allocates nothing on the heap, whatever it computes: a projection and a filter none
        // for a batch after the first, and the arguments of an aggregate, whose batches no reader sees, no more over the
        // many rows than over the few. An allocation of an evaluation recurs in every run, while those the JVM makes for
        // itself, as it recompiles a method, do not, so the least of several runs counts
        final String[] batches = {
                "SELECT x * 2 + 1 a, d / 3 b, x > 5 c, x::INT e FROM ",
                "SELECT concat(s, '-', x) a, upper(s) b, left(v, 9) c, x::VARCHAR e, v FROM ",
                "SELECT s::SYMBOL a, k::VARCHAR b, upper(k) c, coalesce(k, s) e FROM ",
                "SELECT ARRAY[d, x] a, array_sum(ARRAY[d, d]) b, m * m c, m::VARCHAR e, u::VARCHAR f, ts::VARCHAR g FROM ",
                "SELECT regexp_replace(v, 'l(o)ng', '$1') a, v ~ 'text [0-9]+' b, now() c, now()::LONG - x e FROM ",
                "SELECT x FROM %s WHERE length(concat(s, k)) > 4 AND d > 1",
                "SELECT x + 1 a, left(v, 4) b FROM %s WHERE k LIKE 'k1%' OR upper(s) = 'S2'"
        };
        final String[] aggregates = {
                "SELECT sum(x * 2) a, avg(d / 3) b, max(concat(s, x)) c, min(upper(v)) e, count_distinct(left(s, 2)) f FROM ",
                "SELECT count(rnd_double() * x) a, max(txid_current() + x) - min(txid_current() + x) > 0 b FROM ",
                "SELECT k, sum(m * m) a, max(x::VARCHAR) b, max(x * 3) FILTER (WHERE x > 5) c FROM "
        };
        assertMemoryLeak(() -> {
            for (int i = 0; i < 2; i++) {
                execute("CREATE TABLE " + (i == 0 ? "few" : "many") + " AS (SELECT x, x / 8.0 d, 's' || (x % 13) s, "
                        + "('a long text ' || (x % 1_000))::VARCHAR v, ('k' || (x % 7))::SYMBOL k, (x % 100)::DECIMAL(10, 2) m, rnd_uuid4() u, "
                        + "(x * 1_000_000)::TIMESTAMP ts FROM long_sequence(" + (i == 0 ? "20_000" : "200_000") + "))");
            }
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            // the compiled filter would evaluate the filters it can
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            try (var allocations = TestUtils.threadAllocationScope()) {
                for (String sql : batches) {
                    programs.set(0);
                    try (RecordCursorFactory factory = select(sql.contains("%s") ? sql.replace("%s", "many") : sql + "many")) {
                        Assert.assertTrue(sql, programs.get() > 0);
                        long least = Long.MAX_VALUE;
                        for (int run = 0; run < 8; run++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                                Assert.assertTrue(sql, batch.ensureRows());
                                batch.skip(batch.remaining());
                                int count = 0;
                                final long before = allocations.getBean().getCurrentThreadAllocatedBytes();
                                while (batch.ensureRows()) {
                                    batch.skip(batch.remaining());
                                    count++;
                                }
                                least = Math.min(least, allocations.getBean().getCurrentThreadAllocatedBytes() - before);
                                Assert.assertTrue(sql + ": " + count + " batches", count > 10);
                            }
                        }
                        Assert.assertEquals(sql, 0, least);
                    }
                }
                for (String sql : aggregates) {
                    programs.set(0);
                    try (RecordCursorFactory few = select(sql + "few"); RecordCursorFactory many = select(sql + "many")) {
                        Assert.assertTrue(sql, programs.get() > 1);
                        long leastOfFew = Long.MAX_VALUE;
                        long leastOfMany = Long.MAX_VALUE;
                        for (int run = 0; run < 8; run++) {
                            leastOfFew = Math.min(leastOfFew, allocatedBy(few, allocations.getBean()));
                            leastOfMany = Math.min(leastOfMany, allocatedBy(many, allocations.getBean()));
                        }
                        Assert.assertTrue(sql + ": " + leastOfFew + ", " + leastOfMany, leastOfMany <= leastOfFew);
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            }
        });
    }

    @Test
    public void testFailedCells() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            execute("CREATE TABLE dec AS (SELECT x, (CASE WHEN x = 700 THEN 9999999999999999.99m ELSE 1.25m END)::DECIMAL(18, 2) m "
                    + "FROM long_sequence(1_000))");
            // the row that fails raises its error where a reader reads it, and none where no reader does
            assertErrorMatchesLegacy("SELECT x, m * m * m * m * m p FROM dec");
            assertMatchesLegacy("SELECT x, p FROM (SELECT x, m * m * m * m * m p FROM dec) WHERE x < 700");
        });
    }

    @Test
    public void testRetainedBatches() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            // the sort keeps the batches of the projection, whose texts point into the batches of its input
            assertMatchesLegacy("SELECT substring(v, 2, 30) r, l * 3 k, left(s, 4) q FROM t ORDER BY k DESC, r, q");
            assertMatchesLegacy("SELECT a.k, a.r, b.q FROM (SELECT l * 3 k, substring(v, 2, 30) r FROM t) a "
                    + "JOIN (SELECT l * 3 k, right(v, 12) q FROM t) b ON (k) ORDER BY k, r, q");
        });
    }

    /** The bytes one execution of {@code factory} allocates on the heap of this thread. */
    private static long allocatedBy(RecordCursorFactory factory, com.sun.management.ThreadMXBean bean) throws Exception {
        final long before = bean.getCurrentThreadAllocatedBytes();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Assert.assertTrue(cursor.hasNext());
        }
        return bean.getCurrentThreadAllocatedBytes() - before;
    }

    private void assertErrorMatchesLegacy(String sql) {
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        final String expected = Assert.assertThrows(RuntimeException.class, () -> printSql(sql, new StringSink())).getMessage();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        programs.set(0);
        final String actual = Assert.assertThrows(RuntimeException.class, () -> printSql(sql, new StringSink())).getMessage();
        Assert.assertTrue(sql, programs.get() > 0);
        Assert.assertEquals(expected, actual);
    }

    private void assertFactoryMatchesLegacy(String sql, RecordCursorFactory factory) throws Exception {
        final StringSink expected = new StringSink();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        printSql(sql, expected);
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        // the plan opens twice, each execution with states of its own
        for (int i = 0; i < 2; i++) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final StringSink actual = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                final String[] expectedLines = expected.toString().split("\n"), actualLines = actual.toString().split("\n");
                for (int line = 0; line < Math.min(expectedLines.length, actualLines.length); line++) {
                    Assert.assertEquals(sql + ", line " + line, expectedLines[line], actualLines[line]);
                }
                Assert.assertEquals(sql, expectedLines.length, actualLines.length);
            }
        }
    }

    private void assertMatchesLegacy(String sql) throws Exception {
        for (int workers : new int[]{0, 4}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, workers);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            programs.set(0);
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertTrue(sql, programs.get() > 0);
                assertFactoryMatchesLegacy(sql, factory);
            }
        }
    }

    private void bind(Object... values) throws Exception {
        bindVariableService.clear();
        bindVariableService.setLong(0, values[0] == null ? Numbers.LONG_NULL : ((Number) values[0]).longValue());
        bindVariableService.setDouble(1, values[1] == null ? Double.NaN : (Double) values[1]);
        bindVariableService.setInt(2, (Integer) values[2]);
        bindVariableService.setStr(3, (String) values[3]);
        bindVariableService.setStr(4, (String) values[4]);
    }

    /**
     * More rows than a batch holds, a NULL in each column, and texts of every storage class: inlined, ASCII and not.
     */
    private void createTable() throws Exception {
        execute("CREATE TABLE t AS (SELECT CASE WHEN x % 11 = 0 THEN NULL ELSE x END l, "
                + "CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 1_000 - 500)::INT END i, CASE WHEN x % 5 = 0 THEN NULL ELSE x / 8.0 END d, "
                + "(x / 4.0)::FLOAT f, CASE WHEN x % 13 = 0 THEN NULL WHEN x % 3 = 0 THEN 'short' WHEN x % 3 = 1 THEN 'a longer text ' || x "
                + "ELSE '\u017c\u00f3\u0142\u0107 \uD83D\uDE00 ' || x END::VARCHAR v, CASE WHEN x % 17 = 0 THEN NULL ELSE 'string ' || x END::STRING s, "
                + "(x * 60_000_000)::TIMESTAMP ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY");
        // the column stands on top of the rows written before it
        execute("ALTER TABLE t ADD COLUMN added INT");
        execute("INSERT INTO t (l, i, v, ts, added) SELECT x, x::INT, 'late ' || x, (x * 60_000_000 + 1_209_600_000_000)::TIMESTAMP, "
                + "(x * 2)::INT FROM long_sequence(500)");
    }
}
