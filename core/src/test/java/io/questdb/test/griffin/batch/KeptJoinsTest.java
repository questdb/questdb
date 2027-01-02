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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * The hash and the block join keep small objects from one execution of a factory to the next.
 */
public class KeptJoinsTest extends AbstractKeptMemoryTest {
    private static final String[] QUERIES = {
            "SELECT a.v, b.w FROM t a JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.v = b.v WHERE a.v <= $1::LONG",
            "SELECT a.v, b.v u FROM t a JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.k = b.k WHERE a.v <= 3",
            "SELECT a.v, b.v u FROM t a LEFT JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.v = b.v + 1 AND a.k > b.k WHERE a.v <= $1::LONG",
            "SELECT a.v, b.v u, b.w FROM (SELECT * FROM t WHERE v <= 700) a RIGHT JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.w = b.w AND a.k = b.k",
            "SELECT a.v, b.v u, b.s FROM (SELECT * FROM t WHERE v < 5) a FULL JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.s = b.s AND a.v <> b.v",
            "SELECT count(*) c FROM t a JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.k = b.k WHERE a.v <= $1::LONG",
            "SELECT a.k, count(*) c, sum(b.v) s FROM t a JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.v = b.v WHERE a.v <= $1::LONG GROUP BY a.k",
            "SELECT a.v, b.v u, c.w FROM t a JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.v = b.v JOIN (SELECT * FROM t WHERE v % 2 = 0) c ON b.v = c.v WHERE a.v <= $1::LONG",
            "SELECT a.v, b.v u FROM (SELECT * FROM t WHERE v <= 3) a JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.v * 100 > b.v",
            "SELECT a.v, b.v u, b.w FROM (SELECT * FROM t WHERE v <= 3) a FULL JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.v * 100 < b.v AND a.k <> b.k",
            // the groups go by the numbers of the build rows
            "SELECT b.v, b.w, sum(a.v) s FROM t a JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.v = b.v GROUP BY b.v, b.w"
    };

    private static final String[][] SMALL_EXPECTED = {
            {"", "1\ta longer value 1", "1\ta longer value 1\n2\ta longer value 2"},
            {"", "1\t1", "1\t1\n2\t2"},
            {"", "1\tnull", "1\tnull\n2\t1"},
            {"", "1\t1\ta longer value 1", "1\t1\ta longer value 1\n2\t2\ta longer value 2"},
            {
                    "1\tnull\t\n2\tnull\t\n3\tnull\t\n4\tnull\t",
                    "1\tnull\t\n2\tnull\t\n3\tnull\t\n4\tnull\t\nnull\t1\ts1",
                    "1\tnull\t\n2\tnull\t\n3\tnull\t\n4\tnull\t\nnull\t1\ts1\nnull\t2\ts2"
            },
            {"0", "1", "2"},
            {"", "1\t1\t1", "1\t1\t1\n2\t1\t2"},
            {"", "", "2\t2\ta longer value 2"},
            {"", "1\t1\n2\t1\n3\t1", "1\t1\n1\t2\n2\t1\n2\t2\n3\t1\n3\t2"},
            {
                    "1\tnull\t\n2\tnull\t\n3\tnull\t",
                    "1\tnull\t\n2\tnull\t\n3\tnull\t\nnull\t1\ta longer value 1",
                    "1\tnull\t\n2\tnull\t\n3\tnull\t\nnull\t1\ta longer value 1\nnull\t2\ta longer value 2"
            },
            {"", "1\ta longer value 1\t1", "1\ta longer value 1\t1\n2\ta longer value 2\t2"}
    };

    public KeptJoinsTest() {
        super(false, QUERIES);
    }

    @Test
    public void testPreparedRightAndFullJoinsReuseReaderAfterMidUnitLimit() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                // Keyed and non-keyed RIGHT and FULL joins with thousands of unmatched build rows
                final String[] sqls = {
                        "SELECT a.v, b.v u, b.w FROM (SELECT * FROM t WHERE v <= 5) a RIGHT JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.v = b.v",
                        "SELECT a.v, b.v u, b.w FROM (SELECT * FROM t WHERE v <= 5) a FULL JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.v = b.v",
                        "SELECT a.v, b.v u, b.w FROM (SELECT * FROM t WHERE v <= 3) a RIGHT JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.v * 10_000 < b.v AND a.k = 99",
                        "SELECT a.v, b.v u, b.w FROM (SELECT * FROM t WHERE v <= 3) a FULL JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.v * 10_000 < b.v AND a.k = 99",
                };
                for (int q = 0; q < sqls.length; q++) {
                    final String sql = sqls[q];
                    final boolean isKeyed = q < 2;
                    final boolean isFull = (q & 1) == 1;
                    final int leftBound = isKeyed ? 5 : 3;
                    final String expected4000 = expectedRightOrFullRows(leftBound, 4_000, isKeyed, isFull);
                    final String expected1500 = expectedRightOrFullRows(leftBound, 1_500, isKeyed, isFull);
                    try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                        // Round 1: stop mid-unmatched-unit after reading only 5 rows, then close cursor
                        context.getBindVariableService().setLong(0, 4_000);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            int seen = 0;
                            while (seen < 5 && cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                                seen++;
                            }
                            Assert.assertEquals(5, seen);
                        }
                        // Round 2: full read + cursor.toTop() + second full read on the same kept reader
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertEquals(sql + " after early close", expected4000, sortedRows(cursor, factory));
                            cursor.toTop();
                            Assert.assertEquals(sql + " after toTop", expected4000, sortedRows(cursor, factory));
                        }
                        // Round 3: different bind value
                        context.getBindVariableService().setLong(0, 1_500);
                        Assert.assertEquals(sql + " round 3", expected1500, rows(factory, context));
                    }
                    // Explicit SQL LIMIT stopping mid-unmatched-unit, executed twice + toTop()
                    final String limitedSql = sql + " ORDER BY u LIMIT 12";
                    final String expectedLimited = expectedRightOrFullLimitedRows(leftBound, 4_000, isKeyed, isFull, 12);
                    try (RecordCursorFactory factory = compile(limitedSql, compiler, context)) {
                        context.getBindVariableService().setLong(0, 4_000);
                        Assert.assertEquals(limitedSql + " pass 1", expectedLimited, rows(factory, context));
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertEquals(limitedSql + " pass 2", expectedLimited, sortedRows(cursor, factory));
                            cursor.toTop();
                            Assert.assertEquals(limitedSql + " toTop", expectedLimited, sortedRows(cursor, factory));
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    @Test
    public void testAdaptiveSmallerBuildFlipsSidesBetweenExecutions() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("CREATE TABLE left_flip (k LONG, v VARCHAR)", context);
                engine.execute("CREATE TABLE right_flip (k LONG, w VARCHAR)", context);
                final String[] sqls = {
                        "SELECT l.k, l.v, r.k rk, r.w FROM left_flip l FULL JOIN right_flip r ON l.k = r.k",
                        "SELECT l.k, l.v, r.k rk, r.w FROM left_flip l JOIN right_flip r ON l.k = r.k",
                        "SELECT l.k, l.v, r.k rk, r.w FROM left_flip l RIGHT JOIN right_flip r ON l.k = r.k",
                };
                final int[][] sizes = {{15, 400}, {400, 15}, {10, 350}, {350, 10}};
                for (int q = 0; q < sqls.length; q++) {
                    final String sql = sqls[q];
                    try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                        for (int round = 0; round < sizes.length; round++) {
                            engine.execute("TRUNCATE TABLE left_flip", context);
                            engine.execute("TRUNCATE TABLE right_flip", context);
                            engine.execute(
                                    "INSERT INTO left_flip SELECT x % 120, 'l_' || x FROM long_sequence(" + sizes[round][0] + ")",
                                    context
                            );
                            engine.execute(
                                    "INSERT INTO right_flip SELECT x % 120, 'r_' || x FROM long_sequence(" + sizes[round][1] + ")",
                                    context
                            );
                            final String expected = expectedFlipJoinRows(sizes[round][0], sizes[round][1], q);
                            Assert.assertEquals(sql + " round " + round, expected, rows(factory, context));
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    @Test
    public void testRightAndFullJoinRecoverCleanlyAfterOomAndCancelMidUnmatchedRead() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                final String[] sqls = {
                        "SELECT a.v, b.v u, b.w FROM (SELECT * FROM t WHERE v <= 10) a RIGHT JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.v = b.v",
                        "SELECT a.v, b.v u, b.w FROM (SELECT * FROM t WHERE v <= 10) a FULL JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.v = b.v",
                        "SELECT a.v, b.v u, b.w FROM (SELECT * FROM t WHERE v <= 3) a FULL JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON a.v * 10_000 < b.v AND a.k = 99",
                };
                for (int q = 0; q < sqls.length; q++) {
                    final String sql = sqls[q];
                    final String expected = switch (q) {
                        case 0 -> expectedRightOrFullRows(10, 4_000, true, false);
                        case 1 -> expectedRightOrFullRows(10, 4_000, true, true);
                        default -> expectedRightOrFullRows(3, 4_000, false, true);
                    };
                    context.getBindVariableService().setLong(0, 4_000);
                    try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                        // 1. Trigger OOM with a tight per-query memory limit, assert zero tracker leak, then re-execute cleanly
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32L * 1024);
                        final BindVariableServiceImpl binds = new BindVariableServiceImpl(configuration);
                        binds.setLong(0, 4_000);
                        try (
                                MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                                SqlExecutionContextImpl oomCtx = new SqlExecutionContextImpl(engine, 4)
                        ) {
                            oomCtx.with(context.getSecurityContext(), binds, null, -1, null);
                            oomCtx.setMemoryTracker(tracker);
                            oomCtx.setQueryEngine(QueryEngine.BATCH);
                            boolean failedOom = false;
                            try {
                                rows(factory, oomCtx);
                            } catch (CairoException e) {
                                Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
                                failedOom = true;
                            }
                            Assert.assertTrue("expected OOM for " + sql, failedOom);
                            Assert.assertEquals("tracker leak after OOM for " + sql, 0, tracker.getUsed());
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        context.getBindVariableService().setLong(0, 4_000);
                        Assert.assertEquals(sql + " recovery after OOM", expected, rows(factory, context));

                        // 2. Cancel mid-unmatched-read, then re-execute cleanly + toTop()
                        final SqlExecutionCircuitBreaker savedBreaker = context.getCircuitBreaker();
                        final AtomicBooleanCircuitBreaker canceller = new AtomicBooleanCircuitBreaker(engine);
                        ((SqlExecutionContextImpl) context).with(canceller);
                        boolean cancelled = false;
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            int seen = 0;
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                                if (++seen == 25) {
                                    canceller.cancel();
                                }
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue(e.getFlyweightMessage().toString(), e.isInterruption());
                            cancelled = true;
                        } finally {
                            ((SqlExecutionContextImpl) context).with(savedBreaker);
                        }
                        Assert.assertTrue("expected cancellation for " + sql, cancelled);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertEquals(sql + " recovery after cancel", expected, sortedRows(cursor, factory));
                            cursor.toTop();
                            Assert.assertEquals(sql + " toTop after cancel", expected, sortedRows(cursor, factory));
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    @Test
    public void testKeptThreeTableJoinWithLimitHandlesBuildSideFlipColumnCountChange() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_flip_a (k INT, a_v LONG)");
            execute("CREATE TABLE t_flip_b (k INT, b_v LONG, b_extra VARCHAR)");
            execute("CREATE TABLE t_flip_c (k INT, c_v LONG, c_d1 INT, c_d2 INT)");
            execute("INSERT INTO t_flip_a SELECT x::INT % 20, x FROM long_sequence(50)");
            execute("INSERT INTO t_flip_b SELECT x::INT % 20, x * 2, 'b_' || x FROM long_sequence(400)");
            execute("INSERT INTO t_flip_c SELECT x::INT % 20, x * 3, x::INT, x::INT + 1 FROM long_sequence(500)");

            final String sql = """
                    SELECT a.k, a.a_v, b.b_v, b.b_extra, c.c_v
                    FROM t_flip_a a
                    JOIN t_flip_b b ON a.k = b.k
                    JOIN t_flip_c c ON b.k = c.k
                    LIMIT 10
                    """;
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compile(sql, compiler, sqlExecutionContext)) {
                    // Execution 1: t_flip_a (50 rows, 2 cols) is smaller than t_flip_b (400 rows, 3 cols).
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            Assert.assertNotNull(cursor.getRecord());
                            count++;
                        }
                        Assert.assertEquals(10, count);
                    }

                    // Grow t_flip_a well past t_flip_b so the kept plan flips its build side
                    // (switching the upstream batch feeding SlicedInput between 2-col and 3-col batches).
                    execute("INSERT INTO t_flip_a SELECT x::INT % 20, x + 1000 FROM long_sequence(2_000)");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            Assert.assertNotNull(cursor.getRecord());
                            count++;
                        }
                        Assert.assertEquals(10, count);
                    }

                    // Flip back by growing t_flip_b past t_flip_a.
                    execute("INSERT INTO t_flip_b SELECT x::INT % 20, x * 2, 'b2_' || x FROM long_sequence(4_000)");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            Assert.assertNotNull(cursor.getRecord());
                            count++;
                        }
                        Assert.assertEquals(10, count);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    private static String expectedFlipJoinRows(int leftSize, int rightSize, int joinKind) {
        final IntList[] leftByK = new IntList[120];
        final IntList[] rightByK = new IntList[120];
        for (int x = 1; x <= leftSize; x++) {
            final int k = x % 120;
            if (leftByK[k] == null) {
                leftByK[k] = new IntList();
            }
            leftByK[k].add(x);
        }
        for (int x = 1; x <= rightSize; x++) {
            final int k = x % 120;
            if (rightByK[k] == null) {
                rightByK[k] = new IntList();
            }
            rightByK[k].add(x);
        }
        final List<String> lines = new ArrayList<>();
        for (int k = 0; k < 120; k++) {
            final IntList left = leftByK[k];
            final IntList right = rightByK[k];
            if (left != null && right != null) {
                for (int i = 0, ln = left.size(); i < ln; i++) {
                    final int lx = left.getQuick(i);
                    for (int j = 0, rn = right.size(); j < rn; j++) {
                        lines.add(k + "\tl_" + lx + '\t' + k + "\tr_" + right.getQuick(j));
                    }
                }
            } else if (left != null && joinKind == 0) {
                for (int i = 0, ln = left.size(); i < ln; i++) {
                    lines.add(k + "\tl_" + left.getQuick(i) + "\tnull\t");
                }
            } else if (right != null && (joinKind == 0 || joinKind == 2)) {
                for (int j = 0, rn = right.size(); j < rn; j++) {
                    lines.add("null\t\t" + k + "\tr_" + right.getQuick(j));
                }
            }
        }
        Collections.sort(lines);
        return String.join("\n", lines);
    }

    private static String expectedRightOrFullLimitedRows(int leftBound, int rightBound, boolean isKeyed, boolean isFull, int limit) {
        final List<String> lines = new ArrayList<>(limit);
        if (!isKeyed && isFull) {
            for (int v = 1; v <= leftBound && lines.size() < limit; v++) {
                lines.add(v + "\tnull\t");
            }
            for (int u = 1; u <= rightBound && lines.size() < limit; u++) {
                lines.add("null\t" + u + "\ta longer value " + (u % 1_000));
            }
        } else {
            for (int u = 1; u <= rightBound && lines.size() < limit; u++) {
                if (isKeyed && u <= leftBound) {
                    lines.add(u + "\t" + u + "\ta longer value " + (u % 1_000));
                } else {
                    lines.add("null\t" + u + "\ta longer value " + (u % 1_000));
                }
            }
        }
        Collections.sort(lines);
        return String.join("\n", lines);
    }

    private static String expectedRightOrFullRows(int leftBound, int rightBound, boolean isKeyed, boolean isFull) {
        final List<String> lines = new ArrayList<>(rightBound + leftBound);
        if (isKeyed) {
            final int matched = Math.min(leftBound, rightBound);
            for (int v = 1; v <= matched; v++) {
                lines.add(v + "\t" + v + "\ta longer value " + (v % 1_000));
            }
            if (isFull) {
                for (int v = rightBound + 1; v <= leftBound; v++) {
                    lines.add(v + "\tnull\t");
                }
            }
            for (int v = leftBound + 1; v <= rightBound; v++) {
                lines.add("null\t" + v + "\ta longer value " + (v % 1_000));
            }
        } else {
            if (isFull) {
                for (int v = 1; v <= leftBound; v++) {
                    lines.add(v + "\tnull\t");
                }
            }
            for (int v = 1; v <= rightBound; v++) {
                lines.add("null\t" + v + "\ta longer value " + (v % 1_000));
            }
        }
        Collections.sort(lines);
        return String.join("\n", lines);
    }

    private static String sortedRows(RecordCursor cursor, RecordCursorFactory factory) {
        final StringSink sink = new StringSink();
        CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
        final String[] lines = sink.toString().split("\n");
        Arrays.sort(lines);
        return String.join("\n", lines);
    }

    @Override
    void assertPlan(String sql, String plan) {
        // a join without an equality pairs the rows of blocks
        TestUtils.assertContains(plan, "Join");
        Assert.assertEquals(plan, !sql.contains("a.v * 100"), plan.contains("Hash"));
    }

    @Override
    void assertSmallExpected(String sql, long rows, String actual) {
        for (int i = 0; i < QUERIES.length; i++) {
            if (QUERIES[i].equals(sql)) {
                Assert.assertEquals(sql + ", rows=" + rows, SMALL_EXPECTED[i][(int) rows], actual);
                return;
            }
        }
        Assert.fail("missing small expected entry for " + sql);
    }

    @Override
    long operatorMemory() {
        return super.operatorMemory() + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
    }
}
