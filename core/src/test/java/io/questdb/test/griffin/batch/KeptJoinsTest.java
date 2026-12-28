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
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

/**
 * The hash and the block join keep small objects from one execution of a factory to the next.
 */
public class KeptJoinsTest extends AbstractKeptMemoryTest {
    public KeptJoinsTest() {
        super(
                false,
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
        );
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
                for (String sql : sqls) {
                    final String expected4000 = legacyRows(sql, 4_000, compiler, context);
                    final String expected1500 = legacyRows(sql, 1_500, compiler, context);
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
                    final String expectedLimited = legacyRows(limitedSql, 4_000, compiler, context);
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
                for (String sql : sqls) {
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
                            final String expected;
                            final QueryEngine previousEngine = context.getQueryEngine();
                            context.setQueryEngine(QueryEngine.LEGACY);
                            try (RecordCursorFactory legacy = compiler.compile(sql, context).getRecordCursorFactory()) {
                                expected = rows(legacy, context);
                            } finally {
                                context.setQueryEngine(previousEngine);
                            }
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
                for (String sql : sqls) {
                    final String expected = legacyRows(sql, 4_000, compiler, context);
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
    long operatorMemory() {
        return super.operatorMemory() + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
    }
}
