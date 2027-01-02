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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.std.BinarySequence;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies the projections that the Rust expression engine computes against independent Java reference models
 * and checks that the Rust engine computed them.
 */
public class NativeProjectionTest extends AbstractCairoTest {
    private static final String DECIMAL_MUL_OVERFLOW_MSG =
            "[-1] '*' operation failed: Overflow in multiplication (256-bit \u00d7 64-bit): product exceeds 256-bit capacity";
    private final AtomicInteger programs = new AtomicInteger();
    private QueryEngine previousEngine;

    @Before
    public void installHooks() {
        previousEngine = sqlExecutionContext.getQueryEngine();
        programs.set(0);
        engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
            @Override
            public void onGenerate() {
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
        sqlExecutionContext.setQueryEngine(previousEngine);
        super.tearDown();
    }

    @Test
    public void testAggregateArguments() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final List<TableRow> rows = buildExpectedRows();

            final class GroupAcc {
                double sumA;
                boolean hasA;
                double sumB;
                boolean hasB;
                double sumC;
                long countC;
                long maxE = Long.MIN_VALUE;
                boolean hasE;
                long countG;
                long sumH;
                boolean hasH;
                final HashSet<String> distinctK = new HashSet<>();
            }
            final TreeMap<Integer, GroupAcc> byI = new TreeMap<>();
            double totalA = 0.0;
            boolean hasTotalA = false;
            String minSubV = null;
            String maxLeftS = null;
            for (TableRow row : rows) {
                final int keyI = row.i == null ? Numbers.INT_NULL : row.i;
                final GroupAcc acc = byI.computeIfAbsent(keyI, k -> new GroupAcc());
                if (row.d != null && !Float.isNaN(row.f)) {
                    final double termA = row.d * (1.0 - row.f);
                    final double termB = termA * (1.0 + row.f);
                    acc.sumA += termA;
                    acc.hasA = true;
                    acc.sumB += termB;
                    acc.hasB = true;
                    totalA += termA;
                    hasTotalA = true;
                }
                if (row.l != null) {
                    acc.sumC += row.l * 2.0;
                    acc.countC++;
                }
                if (row.l != null && row.i != null) {
                    final long sumLI = row.l + row.i;
                    if (!acc.hasE || sumLI > acc.maxE) {
                        acc.maxE = sumLI;
                        acc.hasE = true;
                    }
                    if (row.i != 0) {
                        acc.countG++;
                    }
                }
                if (row.i != null && row.i > 100 && row.l != null) {
                    acc.sumH += row.l + 1L;
                    acc.hasH = true;
                }
                if (row.v != null) {
                    acc.distinctK.add(substringUtf16(row.v, 2, 12));
                    final String sub30 = substringUtf16(row.v, 2, 30);
                    if (minSubV == null || sub30.compareTo(minSubV) < 0) {
                        minSubV = sub30;
                    }
                }
                if (row.s != null) {
                    final String ls = leftStr(row.s, 9);
                    if (maxLeftS == null || ls.compareTo(maxLeftS) > 0) {
                        maxLeftS = ls;
                    }
                }
            }
            final double expectedTotalA = hasTotalA ? totalA : Double.NaN;
            final String expectedMinSubV = minSubV;
            final String expectedMaxLeftS = maxLeftS;

            // the arguments share a subexpression, one is masked by its FILTER, and one is a text
            assertNativeCursor(
                    "SELECT i, sum(d * (1 - f)) a, sum(d * (1 - f) * (1 + f)) b, avg(l * 2) c, max(l + i) e, count(l / i) g, "
                            + "sum(l + 1) FILTER (WHERE i > 100) h, count_distinct(substring(v, 2, 12)) k FROM t ORDER BY i",
                    (cursor, metadata) -> {
                        final Record rec = cursor.getRecord();
                        for (Map.Entry<Integer, GroupAcc> entry : byI.entrySet()) {
                            Assert.assertTrue(cursor.hasNext());
                            final int expectedI = entry.getKey();
                            final GroupAcc acc = entry.getValue();
                            Assert.assertEquals(expectedI, rec.getInt(0));
                            assertDoubleApprox(acc.hasA ? acc.sumA : Double.NaN, rec.getDouble(1));
                            assertDoubleApprox(acc.hasB ? acc.sumB : Double.NaN, rec.getDouble(2));
                            assertDoubleApprox(acc.countC > 0 ? acc.sumC / acc.countC : Double.NaN, rec.getDouble(3));
                            Assert.assertEquals(acc.hasE ? acc.maxE : Numbers.LONG_NULL, rec.getLong(4));
                            Assert.assertEquals(acc.countG, rec.getLong(5));
                            Assert.assertEquals(acc.hasH ? acc.sumH : Numbers.LONG_NULL, rec.getLong(6));
                            Assert.assertEquals(acc.distinctK.size(), rec.getLong(7));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
            assertNativeCursor(
                    "SELECT sum(d * (1 - f)) a, min(substring(v, 2, 30)) b, max(left(s, 9)) c FROM t",
                    (cursor, metadata) -> {
                        Assert.assertTrue(cursor.hasNext());
                        final Record rec = cursor.getRecord();
                        assertDoubleApprox(expectedTotalA, rec.getDouble(0));
                        Assert.assertEquals(expectedMinSubV, readText(rec, metadata, 1));
                        Assert.assertEquals(expectedMaxLeftS, readText(rec, metadata, 2));
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
            assertNativePrinted(
                    "SELECT sum(added * 2) a, count(coalesce(v, 'x')) b FROM t WHERE l > 1_000_000_000",
                    "a\tb\nnull\t0\n"
            );
        });
    }

    @Test
    public void testAggregateReadsFailedCells() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dec AS (SELECT x, x % 10 k, (CASE WHEN x = 700 THEN 9999999999999999.99m ELSE 1.25m END)::DECIMAL(18, 2) m "
                    + "FROM long_sequence(1_000))");
            assertNativeError("SELECT k, sum(m * m * m * m * m) s FROM dec", DECIMAL_MUL_OVERFLOW_MSG);
            assertNativePrinted(
                    "SELECT k, sum(m * m * m) s FROM dec WHERE x <> 700 ORDER BY k",
                    """
                            k\ts
                            0\t193.359375
                            1\t195.312500
                            2\t195.312500
                            3\t195.312500
                            4\t195.312500
                            5\t195.312500
                            6\t195.312500
                            7\t195.312500
                            8\t195.312500
                            9\t195.312500
                            """
            );
        });
    }

    @Test
    public void testBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final List<TableRow> rows = buildExpectedRows();
            // the last four hold one value for every row, which the batches of an execution share
            final String sql = "SELECT l + $1 a, d * $2 b, substring(v, $3, 2) c, coalesce(v, $4) e, l % $1 g, i / $3 h, "
                    + "$5::VARCHAR f, $1 * 2 j, $2 + 1.5 k, from_base64('AQAB') m FROM t";
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bind(5, 0.5, 1, "x", "text");
            // Reset count after createTable() so we only count the native program for select(sql)
            programs.set(0);
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertEquals(1, programs.get());
                // each execution of one plan reads the values bound when it opens, NULL and an empty text included
                for (Object[] values : new Object[][]{{5L, 0.5, 1, "x", "text"}, {-7L, 3.0, 2, "", ""}, {null, null, 1, null, null}}) {
                    bind(values);
                    final Long b0 = (Long) values[0];
                    final Double b1 = (Double) values[1];
                    final int b2 = (Integer) values[2];
                    final String b3 = (String) values[3];
                    final String b4 = (String) values[4];
                    assertFactoryCursorTwice(sql, factory, (cursor, metadata) -> {
                        final Record rec = cursor.getRecord();
                        for (int idx = 0; idx < rows.size(); idx++) {
                            Assert.assertTrue("row " + idx, cursor.hasNext());
                            final TableRow row = rows.get(idx);
                            Assert.assertEquals(row.l == null || b0 == null ? Numbers.LONG_NULL : row.l + b0, rec.getLong(0));
                            assertDoubleExact(row.d == null || b1 == null ? Double.NaN : row.d * b1, rec.getDouble(1));
                            Assert.assertEquals(substringUtf16(row.v, b2, 2), readText(rec, metadata, 2));
                            Assert.assertEquals(row.v != null ? row.v : b3, readText(rec, metadata, 3));
                            Assert.assertEquals(row.l == null || b0 == null ? Numbers.LONG_NULL : row.l % b0, rec.getLong(4));
                            Assert.assertEquals(row.i == null ? Numbers.INT_NULL : row.i / b2, rec.getInt(5));
                            Assert.assertEquals(b4, readText(rec, metadata, 6));
                            Assert.assertEquals(b0 == null ? Numbers.LONG_NULL : b0 * 2L, rec.getLong(7));
                            assertDoubleExact(b1 == null ? Double.NaN : b1 + 1.5, rec.getDouble(8));
                            final BinarySequence bin = rec.getBin(9);
                            Assert.assertNotNull(bin);
                            Assert.assertEquals(3L, bin.length());
                            Assert.assertEquals((byte) 1, bin.byteAt(0));
                            Assert.assertEquals((byte) 0, bin.byteAt(1));
                            Assert.assertEquals((byte) 1, bin.byteAt(2));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    });
                }
            }
        });
    }

    @Test
    public void testColumnsOfOneProgram() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final List<TableRow> rows = buildExpectedRows();
            // passed on, computed over fixed-width values, a constant, and texts that point into the input
            assertNativeCursor(
                    "SELECT l, l + i a, d * 2 - f b, 7 c, i / 0 z, v, left(v, 3) p, right(s, 2) q, substring(v, 2, 30) r, "
                            + "length(v) n, l > i g, CASE WHEN i > 0 THEN v ELSE 'none' END w, coalesce(v, 'null') y FROM t",
                    (cursor, metadata) -> {
                        final Record rec = cursor.getRecord();
                        for (int idx = 0; idx < rows.size(); idx++) {
                            Assert.assertTrue("row " + idx, cursor.hasNext());
                            final TableRow row = rows.get(idx);
                            Assert.assertEquals(row.l == null ? Numbers.LONG_NULL : row.l, rec.getLong(0));
                            Assert.assertEquals(row.l == null || row.i == null ? Numbers.LONG_NULL : row.l + row.i, rec.getLong(1));
                            assertDoubleExact(row.d == null || Float.isNaN(row.f) ? Double.NaN : row.d * 2.0 - (double) row.f, rec.getDouble(2));
                            Assert.assertEquals(7, rec.getInt(3));
                            Assert.assertEquals(Numbers.INT_NULL, rec.getInt(4));
                            Assert.assertEquals(row.v, readText(rec, metadata, 5));
                            Assert.assertEquals(leftVarchar(row.v, 3), readText(rec, metadata, 6));
                            Assert.assertEquals(rightStr(row.s, 2), readText(rec, metadata, 7));
                            Assert.assertEquals(substringUtf16(row.v, 2, 30), readText(rec, metadata, 8));
                            Assert.assertEquals(row.v == null ? -1 : row.v.codePointCount(0, row.v.length()), rec.getInt(9));
                            Assert.assertEquals(row.l != null && row.i != null && row.l > row.i, rec.getBool(10));
                            Assert.assertEquals(row.i != null && row.i > 0 ? row.v : "none", readText(rec, metadata, 11));
                            Assert.assertEquals(row.v != null ? row.v : "null", readText(rec, metadata, 12));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
            assertNativeCursor(
                    "SELECT added + 1 a, coalesce(added, -1) b FROM t",
                    (cursor, metadata) -> {
                        final Record rec = cursor.getRecord();
                        for (int idx = 0; idx < rows.size(); idx++) {
                            Assert.assertTrue("row " + idx, cursor.hasNext());
                            final Integer added = rows.get(idx).added;
                            Assert.assertEquals(added == null ? Numbers.INT_NULL : added + 1, rec.getInt(0));
                            Assert.assertEquals(added == null ? -1 : added, rec.getInt(1));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
            assertNativePrinted("SELECT l + 1 a FROM t WHERE i > 100_000_000", "a\n");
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
            assertNativeError("SELECT x, m * m * m * m * m p FROM dec", DECIMAL_MUL_OVERFLOW_MSG);
            final StringSink expected = new StringSink();
            expected.put("x\tp\n");
            for (int x = 1; x < 700; x++) {
                expected.put(x).put("\t3.0517578125\n");
            }
            assertNativePrinted(
                    "SELECT x, p FROM (SELECT x, m * m * m * m * m p FROM dec) WHERE x < 700",
                    expected.toString()
            );
        });
    }

    @Test
    public void testRetainedBatches() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final List<TableRow> rows = buildExpectedRows();
            // the sort keeps the batches of the projection, whose texts point into the batches of its input
            final record SortRow(String r, long k, String q) {
            }
            final List<SortRow> sorted = new ArrayList<>(rows.size());
            final TreeMap<Long, List<String>> joinLeftByK = new TreeMap<>();
            final TreeMap<Long, List<String>> joinRightByK = new TreeMap<>();
            for (TableRow row : rows) {
                final long k = row.l == null ? Numbers.LONG_NULL : row.l * 3L;
                final String r = substringUtf16(row.v, 2, 30);
                sorted.add(new SortRow(r, k, leftStr(row.s, 4)));
                joinLeftByK.computeIfAbsent(k, key -> new ArrayList<>()).add(r);
                joinRightByK.computeIfAbsent(k, key -> new ArrayList<>()).add(rightVarchar(row.v, 12));
            }
            final Comparator<String> nullableStrCmp = Comparator.nullsFirst(Comparator.naturalOrder());
            final Comparator<String> nullableUtf8Cmp = Comparator.nullsFirst(NativeProjectionTest::compareUtf8);
            sorted.sort((a, b) -> {
                int c = Long.compare(b.k, a.k);
                if (c != 0) {
                    return c;
                }
                c = nullableStrCmp.compare(a.r, b.r);
                return c != 0 ? c : nullableStrCmp.compare(a.q, b.q);
            });
            for (List<String> list : joinLeftByK.values()) {
                list.sort(nullableStrCmp);
            }
            for (List<String> list : joinRightByK.values()) {
                list.sort(nullableUtf8Cmp);
            }

            assertNativeCursor(
                    "SELECT substring(v, 2, 30) r, l * 3 k, left(s, 4) q FROM t ORDER BY k DESC, r, q",
                    (cursor, metadata) -> {
                        final Record rec = cursor.getRecord();
                        for (int idx = 0; idx < sorted.size(); idx++) {
                            Assert.assertTrue("row " + idx, cursor.hasNext());
                            final SortRow exp = sorted.get(idx);
                            Assert.assertEquals(exp.r, readText(rec, metadata, 0));
                            Assert.assertEquals(exp.k, rec.getLong(1));
                            Assert.assertEquals(exp.q, readText(rec, metadata, 2));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
            assertNativeCursor(
                    "SELECT a.k, a.r, b.q FROM (SELECT l * 3 k, substring(v, 2, 30) r FROM t) a "
                            + "JOIN (SELECT l * 3 k, right(v, 12) q FROM t) b ON (k) ORDER BY k, r, q",
                    (cursor, metadata) -> {
                        final Record rec = cursor.getRecord();
                        for (Map.Entry<Long, List<String>> entry : joinLeftByK.entrySet()) {
                            final long k = entry.getKey();
                            final List<String> rList = entry.getValue();
                            final List<String> qList = joinRightByK.get(k);
                            for (int ri = 0, rn = rList.size(); ri < rn; ) {
                                final String expR = rList.get(ri);
                                int rEnd = ri + 1;
                                while (rEnd < rn && (expR == null ? rList.get(rEnd) == null : expR.equals(rList.get(rEnd)))) {
                                    rEnd++;
                                }
                                final int rDupCount = rEnd - ri;
                                for (int qi = 0, qn = qList.size(); qi < qn; qi++) {
                                    final String expQ = qList.get(qi);
                                    for (int dup = 0; dup < rDupCount; dup++) {
                                        Assert.assertTrue(cursor.hasNext());
                                        Assert.assertEquals(k, rec.getLong(0));
                                        Assert.assertEquals(expR, readText(rec, metadata, 1));
                                        Assert.assertEquals(expQ, readText(rec, metadata, 2));
                                    }
                                }
                                ri = rEnd;
                            }
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
        });
    }

    @FunctionalInterface
    private interface CursorCheck {
        void check(RecordCursor cursor, RecordMetadata metadata);
    }

    private record TableRow(Long l, Integer i, Double d, float f, String v, String s, Integer added) {
    }

    /**
     * The bytes one execution of {@code factory} allocates on the heap of this thread.
     */
    private static long allocatedBy(RecordCursorFactory factory, com.sun.management.ThreadMXBean bean) throws Exception {
        final long before = bean.getCurrentThreadAllocatedBytes();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Assert.assertTrue(cursor.hasNext());
        }
        return bean.getCurrentThreadAllocatedBytes() - before;
    }

    private static void assertDoubleApprox(double expected, double actual) {
        if (Double.isNaN(expected)) {
            Assert.assertTrue("expected NaN, got " + actual, Double.isNaN(actual));
        } else {
            Assert.assertEquals(expected, actual, Math.max(1e-11, Math.abs(expected) * 1e-11));
        }
    }

    private static void assertDoubleExact(double expected, double actual) {
        if (Double.isNaN(expected)) {
            Assert.assertTrue("expected NaN, got " + actual, Double.isNaN(actual));
        } else {
            Assert.assertEquals(expected, actual, 0.0);
        }
    }

    private static List<TableRow> buildExpectedRows() {
        final List<TableRow> rows = new ArrayList<>(20_500);
        for (int x = 1; x <= 20_000; x++) {
            final Long l = x % 11 == 0 ? null : (long) x;
            final Integer i = x % 7 == 0 ? null : x % 1_000 - 500;
            final Double d = x % 5 == 0 ? null : x / 8.0;
            final float f = (float) (x / 4.0);
            final String v = x % 13 == 0 ? null
                    : (x % 3 == 0 ? "short" : (x % 3 == 1 ? "a longer text " + x : "\u017c\u00f3\u0142\u0107 \uD83D\uDE00 " + x));
            final String s = x % 17 == 0 ? null : "string " + x;
            rows.add(new TableRow(l, i, d, f, v, s, null));
        }
        for (int x = 1; x <= 500; x++) {
            rows.add(new TableRow((long) x, x, null, Float.NaN, "late " + x, null, x * 2));
        }
        return rows;
    }

    private static int compareUtf8(String a, String b) {
        return Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    private static String leftStr(String s, int count) {
        if (s == null) {
            return null;
        }
        final int len = s.length();
        final int take = count >= 0 ? Math.min(len, count) : Math.max(0, len + count);
        return s.substring(0, take);
    }

    private static String leftVarchar(String s, int count) {
        if (s == null) {
            return null;
        }
        final int cpLen = s.codePointCount(0, s.length());
        final int take = count >= 0 ? Math.min(cpLen, count) : Math.max(0, cpLen + count);
        return s.substring(0, s.offsetByCodePoints(0, take));
    }

    private static String readText(Record rec, RecordMetadata metadata, int col) {
        if (ColumnType.isVarchar(metadata.getColumnType(col))) {
            final Utf8Sequence u = rec.getVarcharA(col);
            return u == null ? null : u.toString();
        }
        final CharSequence cs = rec.getStrA(col);
        return cs == null ? null : cs.toString();
    }

    private static String rightStr(String s, int count) {
        if (s == null) {
            return null;
        }
        final int len = s.length();
        final int take = count >= 0 ? Math.min(len, count) : Math.max(0, len + count);
        return s.substring(len - take);
    }

    private static String rightVarchar(String s, int count) {
        if (s == null) {
            return null;
        }
        final int cpLen = s.codePointCount(0, s.length());
        final int take = count >= 0 ? Math.min(cpLen, count) : Math.max(0, cpLen + count);
        return s.substring(s.offsetByCodePoints(0, cpLen - take));
    }

    private static String substringUtf16(String s, int rawStart, int len) {
        if (s == null) {
            return null;
        }
        final int start = Math.max(0, rawStart - 1);
        final int end = Math.min(s.length(), rawStart + len - 1);
        return len > 0 && start < end ? s.substring(start, end) : "";
    }

    private void assertFactoryCursorTwice(String sql, RecordCursorFactory factory, CursorCheck check) throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        // the plan opens twice, each execution with states of its own
        for (int i = 0; i < 2; i++) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                check.check(cursor, factory.getMetadata());
            }
        }
    }

    private void assertNativeCursor(String sql, CursorCheck check) throws Exception {
        for (int workers : new int[]{0, 4}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, workers);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            programs.set(0);
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertTrue(sql, programs.get() > 0);
                assertFactoryCursorTwice(sql, factory, check);
            }
        }
    }

    private void assertNativeError(String sql, String expectedMessage) {
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        programs.set(0);
        final CairoException ex = Assert.assertThrows(CairoException.class, () -> printSql(sql, new StringSink()));
        Assert.assertTrue(sql, programs.get() > 0);
        Assert.assertEquals(expectedMessage, ex.getMessage());
    }

    private void assertNativePrinted(String sql, String expected) throws Exception {
        for (int workers : new int[]{0, 4}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, workers);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            programs.set(0);
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertTrue(sql, programs.get() > 0);
                for (int i = 0; i < 2; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final StringSink actual = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        Assert.assertEquals(sql, expected, actual.toString());
                    }
                }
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
