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
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Time-series joins keep small native state ({@code FrameTable}, {@code TimeRows}, {@code SpliceInput},
 * {@code BatchSpliceJoin}) across executions of a compiled factory while respecting {@link #MAX_IDLE_BYTES},
 * DDL mutations, OOM recovery, cancellation, and overlapping cursors.
 */
public class KeptTimeJoinsTest extends AbstractKeptMemoryTest {
    private static final String BATCH_SPLICE_JOIN_SQL =
            "SELECT /*+ parallel(1) */ a.v, b.m FROM (SELECT * FROM t WHERE v <= $1::LONG) a "
                    + "SPLICE JOIN (SELECT ts, k, max(v) m FROM t WHERE v <= $1::LONG SAMPLE BY 30s) b ON (k)";
    private static final String MARKOUT_JOIN_SQL =
            "SELECT /*+ markout_horizon(a o) */ a.v, o.x, a.ts + o.x ht FROM (SELECT * FROM t WHERE v <= $1::LONG) a "
                    + "CROSS JOIN (SELECT x * 1_000_000 x FROM long_sequence(3)) o ORDER BY a.ts + o.x";
    private static final String SUBQUERY_SPLICE_STORE_SQL =
            "SELECT a.v, b.m FROM (SELECT * FROM t WHERE v <= $1::LONG) a "
                    + "SPLICE JOIN (SELECT ts, k, max(v) m FROM t WHERE v <= $1::LONG SAMPLE BY 30s) b ON (k)";
    private static final String SUBQUERY_WINDOW_SQL =
            "SELECT a.v, sum(b.v) s FROM (SELECT * FROM t WHERE v <= $1::LONG) a "
                    + "WINDOW JOIN (SELECT * FROM t WHERE v <= $1::LONG AND v % 2 = 0) b ON (k) "
                    + "RANGE BETWEEN 10 SECONDS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";

    private static final String[] QUERIES = {
            // FrameTable: ASOF, LT, HORIZON, WINDOW JOIN over designated-timestamp table t
            "SELECT a.v, b.v u, b.w FROM (SELECT * FROM t WHERE v <= $1::LONG) a ASOF JOIN t b ON (k)",
            "SELECT a.v, b.v u, b.s FROM (SELECT * FROM t WHERE v <= $1::LONG) a LT JOIN t b ON (s)",
            "SELECT a.v, h.offset, b.v u FROM (SELECT * FROM t WHERE v <= $1::LONG) a HORIZON JOIN t b ON (k) LIST (-10s, 0s, 10s) AS h",
            // FusedHorizonGroups: no key, the offset, and a key of the master, whose drivers leave their groups to the shared ones
            "SELECT count() c, sum(b.v) s FROM (SELECT * FROM t WHERE v <= $1::LONG) a HORIZON JOIN t b ON (k) LIST (-10s, 0s, 10s) AS h",
            "SELECT h.offset, count() c, sum(b.v) s FROM (SELECT * FROM t WHERE v <= $1::LONG) a HORIZON JOIN t b ON (k) LIST (-10s, 0s, 10s) AS h GROUP BY h.offset",
            "SELECT a.k, h.offset, count() c, sum(b.v) s FROM (SELECT * FROM t WHERE v <= $1::LONG) a HORIZON JOIN t b ON (k) LIST (-10s, 0s, 10s) AS h GROUP BY a.k, h.offset",
            "SELECT a.v, sum(b.v) s, count(b.v) c FROM (SELECT * FROM t WHERE v <= $1::LONG) a WINDOW JOIN t b ON (k) RANGE BETWEEN 10 SECONDS PRECEDING AND CURRENT ROW",
            // TimeRows (isFixed = true): subquery ASOF, LT, and WINDOW JOIN
            "SELECT a.v, b.v u, b.w FROM (SELECT * FROM t WHERE v <= $1::LONG) a ASOF JOIN (SELECT * FROM t WHERE v <= $1::LONG AND v % 2 = 0) b ON (k)",
            "SELECT a.v, b.m FROM (SELECT * FROM t WHERE v <= $1::LONG) a LT JOIN (SELECT ts, k, max(v) m FROM t WHERE v <= $1::LONG SAMPLE BY 30s) b ON (k)",
            SUBQUERY_WINDOW_SQL,
            // SpliceInput (multi-driver table SPLICE JOIN)
            "SELECT a.v, b.v u, b.s FROM (SELECT * FROM t WHERE v <= $1::LONG) a SPLICE JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON (s)",
            // SpliceInput with SpliceBuild (multi-driver subquery SPLICE JOIN)
            SUBQUERY_SPLICE_STORE_SQL,
            // BatchSpliceJoin (serial streaming SPLICE JOIN, zero Splice Build)
            BATCH_SPLICE_JOIN_SQL,
            // BatchMarkoutJoin (kept Markout + MarkoutDriver with Renew)
            MARKOUT_JOIN_SQL
    };

    private static final String[][] SMALL_EXPECTED = {
            {"", "1\t1\ta longer value 1", "1\t1\ta longer value 1\n2\t2\ta longer value 2"},
            {"", "1\tnull\t", "1\tnull\t\n2\tnull\t"},
            {
                    "",
                    "1\t-10000000\tnull\n1\t0\t1\n1\t10000000\t1",
                    "1\t-10000000\tnull\n1\t0\t1\n1\t10000000\t1\n2\t-10000000\tnull\n2\t0\t2\n2\t10000000\t2"
            },
            {"0\tnull", "3\t2", "6\t6"},
            {
                    "",
                    "-10000000\t1\tnull\n0\t1\t1\n10000000\t1\t1",
                    "-10000000\t2\tnull\n0\t2\t3\n10000000\t2\t3"
            },
            {
                    "",
                    "1\t-10000000\t1\tnull\n1\t0\t1\t1\n1\t10000000\t1\t1",
                    "1\t-10000000\t1\tnull\n1\t0\t1\t1\n1\t10000000\t1\t1\n2\t-10000000\t1\tnull\n2\t0\t1\t2\n2\t10000000\t1\t2"
            },
            {"", "1\t1\t1", "1\t1\t1\n2\t2\t1"},
            {"", "1\tnull\t", "1\tnull\t\n2\t2\ta longer value 2"},
            {"", "1\tnull", "1\tnull\n2\tnull"},
            {"", "1\tnull", "1\tnull\n2\t2"},
            {"", "1\t1\ts1", "1\t1\ts1\n2\t2\ts2"},
            {"", "1\t1", "1\t1\n2\t2"},
            {"", "1\t1", "1\t1\n2\t2"},
            {
                    "",
                    "1\t1000000\t1970-01-01T00:00:01.000000Z\n1\t2000000\t1970-01-01T00:00:02.000000Z\n1\t3000000\t1970-01-01T00:00:03.000000Z",
                    "1\t1000000\t1970-01-01T00:00:01.000000Z\n1\t2000000\t1970-01-01T00:00:02.000000Z\n1\t3000000\t1970-01-01T00:00:03.000000Z\n"
                            + "2\t1000000\t1970-01-01T00:00:01.000000Z\n2\t2000000\t1970-01-01T00:00:02.000000Z\n2\t3000000\t1970-01-01T00:00:03.000000Z"
            }
    };

    public KeptTimeJoinsTest() {
        super(false, QUERIES);
    }

    @Test
    public void testKeptTimeJoinsSurviveTruncateAlterNewSymbolsAndNonFixedWindow() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE tl AS (
                                SELECT x id, (x % 5)::INT k, ('sym_' || x % 4)::SYMBOL s, ('lv_' || x)::VARCHAR w,
                                    (x * 1_000_000)::TIMESTAMP ts
                                FROM long_sequence(200)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE tr AS (
                                SELECT x id, (x % 5)::INT k, ('sym_' || x % 4)::SYMBOL s, ('rv_' || x)::VARCHAR w,
                                    (x * 1_000_000)::TIMESTAMP ts
                                FROM long_sequence(200)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );

            // Queries covering FrameTable (ASOF/LT/HORIZON/WINDOW), TimeRows
            // (subquery ASOF + subquery WINDOW isFixed=true), SpliceInput (table SPLICE),
            // BatchSpliceJoin (subquery SPLICE), and BatchMarkoutJoin.
            final String[] queries = {
                    "SELECT a.id, b.id bid, b.s FROM tl a ASOF JOIN tr b ON (s)",
                    "SELECT a.id, b.id bid, b.s FROM tl a LT JOIN tr b ON (s)",
                    "SELECT a.id, h.offset, b.id bid, b.s FROM tl a HORIZON JOIN tr b ON (s) LIST (-2s, 0s) AS h",
                    "SELECT a.id, count(b.id) c, last(b.s) ls FROM tl a WINDOW JOIN tr b ON (s) RANGE BETWEEN 5 SECONDS PRECEDING AND CURRENT ROW",
                    "SELECT a.id, b.id bid, b.s FROM tl a ASOF JOIN (SELECT * FROM tr WHERE id % 2 = 0) b ON (s)",
                    "SELECT a.id, count(b.id) c FROM tl a WINDOW JOIN (SELECT * FROM tr WHERE id % 2 = 0) b ON (s) RANGE BETWEEN 5 SECONDS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    "SELECT a.id, b.id bid, b.s FROM tl a SPLICE JOIN tr b ON (s)",
                    "SELECT a.id, b.m FROM tl a SPLICE JOIN (SELECT ts, k, max(id) m FROM tr SAMPLE BY 5s) b ON (k)",
                    "SELECT /*+ markout_horizon(a o) */ a.id, o.x, a.ts + o.x ht FROM tl a CROSS JOIN (SELECT id * 1_000_000 x FROM tr WHERE id <= 3) o ORDER BY a.ts + o.x",
            };

            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final long before = operatorMemory();
                try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                    final long compiled = idleMemory();
                    // Round 1: initial population, early close, toTop(), full check, assert kept memory rose.
                    final String expected1 = q == 7
                            ? freshBatchRowsNoBind(sql, compiler, context)
                            : expectedTlTrRound1(q);
                    Assert.assertTrue(sql + " round 1 non-empty", expected1.split("\n").length >= 200);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(sql, cursor.hasNext());
                    }
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertEquals(sql + " round 1", expected1, sortedRows(cursor, factory));
                        cursor.toTop();
                        Assert.assertEquals(sql + " round 1 toTop", expected1, sortedRows(cursor, factory));
                    }
                    Assert.assertTrue(sql + " expected kept operator memory", operatorMemory() > before);
                    Assert.assertTrue(sql + " idle exceeded MAX_IDLE_BYTES", idleMemory() - compiled <= MAX_IDLE_BYTES);

                    // Round 2: insert rows with brand-new symbol values so symbol dictionaries grow.
                    engine.execute(
                            """
                                    INSERT INTO tl
                                    SELECT 200 + x, (x % 5)::INT, ('sym_new_' || x % 6)::SYMBOL, 'ln_' || x,
                                        ((200 + x) * 1_000_000)::TIMESTAMP
                                    FROM long_sequence(60)""",
                            context
                    );
                    engine.execute(
                            """
                                    INSERT INTO tr
                                    SELECT 200 + x, (x % 5)::INT, ('sym_new_' || x % 6)::SYMBOL, 'rn_' || x,
                                        ((200 + x) * 1_000_000)::TIMESTAMP
                                    FROM long_sequence(60)""",
                            context
                    );
                    final String expected2 = freshBatchRowsNoBind(sql, compiler, context);
                    Assert.assertTrue(sql + " round 2 grew", expected2.split("\n").length > expected1.split("\n").length);
                    Assert.assertEquals(sql + " after new symbols", expected2, rows(factory, context));
                    Assert.assertTrue(sql + " idle after new symbols", idleMemory() - compiled <= MAX_IDLE_BYTES);

                    // Round 3: TRUNCATE both tables (0 rows), then repopulate and re-read on same factory.
                    engine.execute("TRUNCATE TABLE tl", context);
                    engine.execute("TRUNCATE TABLE tr", context);
                    Assert.assertEquals(sql + " after TRUNCATE", "", rows(factory, context));

                    engine.execute(
                            """
                                    INSERT INTO tl
                                    SELECT x, (x % 5)::INT, ('sym_' || x % 4)::SYMBOL, 'lv_' || x,
                                        (x * 1_000_000)::TIMESTAMP
                                    FROM long_sequence(200)""",
                            context
                    );
                    engine.execute(
                            """
                                    INSERT INTO tr
                                    SELECT x, (x % 5)::INT, ('sym_' || x % 4)::SYMBOL, 'rv_' || x,
                                        (x * 1_000_000)::TIMESTAMP
                                    FROM long_sequence(200)""",
                            context
                    );
                    Assert.assertEquals(sql + " after repopulate", expected1, rows(factory, context));

                    // Round 4: ALTER TABLE ADD COLUMN bumps metadataVersion -> factory throws
                    // TableReferenceOutOfDateException cleanly with 0 leaks, and recompiled factory succeeds.
                    engine.execute("ALTER TABLE tr ADD COLUMN extra INT", context);
                    boolean isOutOfDate = false;
                    try {
                        rows(factory, context);
                    } catch (TableReferenceOutOfDateException e) {
                        isOutOfDate = true;
                    }
                    Assert.assertTrue(sql + " expected TableReferenceOutOfDateException after ALTER", isOutOfDate);
                    try (RecordCursorFactory recompiled = compile(sql, compiler, context)) {
                        Assert.assertEquals(sql + " recompiled after ALTER", expected1, rows(recompiled, context));
                    }
                    engine.execute("ALTER TABLE tr DROP COLUMN extra", context);
                }
                Assert.assertEquals(sql + " leaked operator memory", before, operatorMemory());
            }

            // TimeRows with isFixed = false (bind-variable aggregate parameter in subquery WINDOW JOIN):
            // WindowJoinSpec changes per execution, so TimeRows disables keeping and updates params cleanly.
            engine.execute(
                    """
                            CREATE TABLE tr_even AS (
                                SELECT * FROM tr WHERE id % 2 = 0
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            final String nonFixedWindowSql = "SELECT a.id, percentile_disc(b.id, $1::DOUBLE) p FROM tl a "
                    + "WINDOW JOIN (SELECT * FROM tr WHERE id % 2 = 0) b ON (k) "
                    + "RANGE BETWEEN 30 SECONDS PRECEDING AND CURRENT ROW";
            final String nonFixedWindowTableSql = "SELECT a.id, percentile_disc(b.id, $1::DOUBLE) p "
                    + "FROM tl a WINDOW JOIN tr_even b ON (k) RANGE BETWEEN 30 SECONDS PRECEDING AND CURRENT ROW";
            final long beforeNonFixed = operatorMemory();
            try (RecordCursorFactory factory = compile(nonFixedWindowSql, compiler, context)) {
                final long compiled = idleMemory();
                for (double q : new double[]{0.25, 0.5, 0.9, 0.25}) {
                    context.getBindVariableService().setDouble(0, q);
                    final String expected = expectedNonFixedWindowRows(q);
                    Assert.assertEquals("nonFixed table parity q=" + q, expected, freshBatchRowsNoBind(nonFixedWindowTableSql, compiler, context));
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertEquals("nonFixed q=" + q, expected, sortedRows(cursor, factory));
                        cursor.toTop();
                        Assert.assertEquals("nonFixed toTop q=" + q, expected, sortedRows(cursor, factory));
                    }
                    Assert.assertTrue("nonFixed idle", idleMemory() - compiled <= MAX_IDLE_BYTES);
                }
            }
            Assert.assertEquals("nonFixed leaked operator memory", beforeNonFixed, operatorMemory());
        });
    }

    @Test
    public void testKeptTimeJoinsOomCancelAndEarlyLimitZeroLeak() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            try {
                final String[] sqls = {
                        // FrameTable (ASOF)
                        "SELECT a.v, b.v u, b.w FROM (SELECT * FROM t WHERE v <= $1::LONG) a ASOF JOIN t b ON (k)",
                        // TimeRows (subquery ASOF + subquery WINDOW isFixed=true)
                        "SELECT a.v, b.v u, b.w FROM (SELECT * FROM t WHERE v <= $1::LONG) a ASOF JOIN (SELECT * FROM t WHERE v <= $1::LONG AND v % 2 = 0) b ON (k)",
                        SUBQUERY_WINDOW_SQL,
                        // SpliceInput (multi-driver table SPLICE)
                        "SELECT a.v, b.v u, b.w FROM (SELECT * FROM t WHERE v <= $1::LONG) a SPLICE JOIN (SELECT * FROM t WHERE v <= $1::LONG) b ON (k)",
                        // SpliceInput with SpliceBuild (subquery SPLICE)
                        SUBQUERY_SPLICE_STORE_SQL,
                        // BatchSpliceJoin (serial streaming SPLICE, zero Splice Build)
                        BATCH_SPLICE_JOIN_SQL,
                        // BatchMarkoutJoin (kept Markout + MarkoutDriver)
                        MARKOUT_JOIN_SQL,
                };
                final String[] expected4000s = new String[sqls.length];
                final String[] expected20s = new String[sqls.length];
                for (int q = 0; q < sqls.length; q++) {
                    expected4000s[q] = freshBatchRows(sqls[q], 4_000, compiler, context);
                    expected20s[q] = freshBatchRows(sqls[q], 20, compiler, context);
                    Assert.assertTrue(sqls[q] + " bound=20", expected20s[q].split("\n").length >= 20);
                    Assert.assertTrue(sqls[q] + " bound=4000", expected4000s[q].split("\n").length >= 4_000);
                }
                engine.getBatchTestHooks().setSmallDataShared(true);
                for (int q = 0; q < sqls.length; q++) {
                    final String sql = sqls[q];
                    final String expected4000 = expected4000s[q];
                    final String expected20 = expected20s[q];
                    final long before = operatorMemory();
                    try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                        // 1. Warm up on small data so operator memory is kept.
                        context.getBindVariableService().setLong(0, 20);
                        Assert.assertEquals(sql + " warm", expected20, rows(factory, context));

                        // 2. Tight MemoryTracker OOM -> assert 0 tracker leak and full recovery.
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L * 1024);
                        final BindVariableServiceImpl binds = new BindVariableServiceImpl(configuration);
                        binds.setLong(0, 4_000);
                        try (
                                MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                                SqlExecutionContextImpl oomCtx = new SqlExecutionContextImpl(engine, 4)
                        ) {
                            oomCtx.with(context.getSecurityContext(), binds, null, -1, null);
                            oomCtx.setMemoryTracker(tracker);
                            oomCtx.setQueryEngine(QueryEngine.BATCH);
                            boolean isOom = false;
                            try {
                                rows(factory, oomCtx);
                            } catch (CairoException e) {
                                Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
                                isOom = true;
                            }
                            Assert.assertTrue("expected OOM for " + sql, isOom);
                            Assert.assertEquals("tracker leak after OOM for " + sql, 0, tracker.getUsed());
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        context.getBindVariableService().setLong(0, 4_000);
                        Assert.assertEquals(sql + " recovery after OOM", expected4000, rows(factory, context));

                        // 3. Early close after reading 5 rows, then full recovery + toTop().
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            int seen = 0;
                            while (seen < 5 && cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                                seen++;
                            }
                            Assert.assertEquals(5, seen);
                        }
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertEquals(sql + " after early close", expected4000, sortedRows(cursor, factory));
                            cursor.toTop();
                            Assert.assertEquals(sql + " toTop after early close", expected4000, sortedRows(cursor, factory));
                        }

                        // 4. Mid-read cancellation via circuit breaker, then full recovery.
                        final SqlExecutionCircuitBreaker savedBreaker = context.getCircuitBreaker();
                        final AtomicBooleanCircuitBreaker canceller = new AtomicBooleanCircuitBreaker(engine);
                        ((SqlExecutionContextImpl) context).with(canceller);
                        boolean isCancelled = false;
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            int seen = 0;
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                                if (++seen == 15) {
                                    canceller.cancel();
                                }
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue(e.getFlyweightMessage().toString(), e.isInterruption());
                            isCancelled = true;
                        } finally {
                            ((SqlExecutionContextImpl) context).with(savedBreaker);
                        }
                        Assert.assertTrue("expected cancellation for " + sql, isCancelled);
                        Assert.assertEquals(sql + " recovery after cancel", expected4000, rows(factory, context));
                    }
                    Assert.assertEquals(sql + " leaked operator memory", before, operatorMemory());
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    @Test
    public void testSpliceInputModeSwitchingAndBatchSpliceJoinKeptReuse() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE sl AS (
                                SELECT x id, ('sym_' || x % 5)::SYMBOL s, ('lvc_' || x)::VARCHAR vc,
                                    ('lst_' || x)::STRING st, (x * 1_000_000)::TIMESTAMP ts
                                FROM long_sequence(240)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE sr AS (
                                SELECT x id, ('sym_' || x % 5)::SYMBOL s, ('rvc_' || x)::VARCHAR vc,
                                    ('rst_' || x)::STRING st, (x * 1_000_000)::TIMESTAMP ts
                                FROM long_sequence(240)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );

            // 1. Verify genuine BatchSpliceJoin plans (parallel(1) AND brief LIMIT 100) have zero Splice Build
            // and keep/reuse native state cleanly across executions, toTop(), and TRUNCATE.
            final String[] batchSpliceSqls = {
                    """
                            SELECT /*+ parallel(1) */ a.id, a.s, a.vc, a.st, b.m, b.bvc, b.bst
                            FROM (SELECT * FROM sl WHERE id <= $1::LONG) a
                            SPLICE JOIN (
                                SELECT ts, s, max(id) m, last(vc) bvc, last(st) bst
                                FROM sr WHERE id <= $1::LONG SAMPLE BY 5s
                            ) b ON (s)""",
                    """
                            SELECT a.id, a.s, a.vc, a.st, b.m, b.bvc, b.bst
                            FROM (SELECT * FROM sl WHERE id <= $1::LONG) a
                            SPLICE JOIN (
                                SELECT ts, s, max(id) m, last(vc) bvc, last(st) bst
                                FROM sr WHERE id <= $1::LONG SAMPLE BY 5s
                            ) b ON (s)
                            LIMIT 100"""
            };
            context.getBindVariableService().clear();
            context.getBindVariableService().setLong(0, 240);
            for (String sql : batchSpliceSqls) {
                final long before = operatorMemory();
                try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                    final TextPlanSink planSink = new TextPlanSink();
                    planSink.of(factory, context);
                    final String plan = planSink.getSink().toString();
                    TestUtils.assertContains(plan, "Join");
                    Assert.assertFalse("expected BatchSpliceJoin without Splice Build:\n" + plan, plan.contains("Splice Build"));

                    final long compiled = idleMemory();
                    for (long bound : new long[]{240, 40, 240}) {
                        context.getBindVariableService().setLong(0, bound);
                        final String expected = freshBatchRows(sql, bound, compiler, context);
                        final int lineCount = expected.split("\n").length;
                        if (sql.contains("LIMIT 100") && bound == 240) {
                            Assert.assertEquals(sql + " limit=100", 100, lineCount);
                        } else {
                            Assert.assertTrue(sql + " bound=" + bound, lineCount >= bound);
                        }
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertEquals(sql + " bound=" + bound, expected, sortedRows(cursor, factory));
                            cursor.toTop();
                            Assert.assertEquals(sql + " toTop bound=" + bound, expected, sortedRows(cursor, factory));
                        }
                        Assert.assertTrue(sql + " idle exceeded MAX_IDLE_BYTES", idleMemory() - compiled <= MAX_IDLE_BYTES);
                    }
                }
                Assert.assertEquals(sql + " leaked operator memory", before, operatorMemory());
            }

            // 2. SpliceInput Store -> Stream -> Store mode-switching reuse on the exact same compiled factory
            // for BOTH Table+Build and Build+Build, with SYMBOL keys, VARCHAR + STRING payloads, early close,
            // tight MemoryTracker OOM, new SYMBOL insertion, and TRUNCATE + repopulate.
            final String[] modeSwitchSqls = {
                    // Table + Build (Table+Store <-> Table+Stream)
                    """
                            SELECT a.id, a.s, a.vc, a.st, b.m, b.bvc, b.bst
                            FROM (SELECT * FROM sl WHERE id <= $1::LONG) a
                            SPLICE JOIN (
                                SELECT ts, s, max(id) m, last(vc) bvc, last(st) bst
                                FROM sr WHERE id <= $1::LONG SAMPLE BY 5s
                            ) b ON (s)""",
                    // Build + Build (Store+Store <-> Stream+Stream)
                    """
                            SELECT a.m am, a.s, a.avc, a.ast, b.m bm, b.bvc, b.bst
                            FROM (
                                SELECT ts, s, max(id) m, last(vc) avc, last(st) ast
                                FROM sl WHERE id <= $1::LONG SAMPLE BY 5s
                            ) a
                            SPLICE JOIN (
                                SELECT ts, s, max(id) m, last(vc) bvc, last(st) bst
                                FROM sr WHERE id <= $1::LONG SAMPLE BY 5s
                            ) b ON (s)"""
            };

            try {
                for (String sql : modeSwitchSqls) {
                    // Confirm EXPLAIN ANALYZE actually switches between Store and Stream modes for this SQL.
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    context.getBindVariableService().setLong(0, 240);
                    final String storeAnalyze = explainAnalyze(sql, compiler, context);
                    TestUtils.assertContains(storeAnalyze, "Splice Build");
                    Assert.assertFalse("expected Store mode without streaming fallback:\n" + storeAnalyze,
                            storeAnalyze.contains("streamed on one driver"));

                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                    try {
                        final BindVariableServiceImpl streamBinds = new BindVariableServiceImpl(configuration);
                        streamBinds.setLong(0, 240);
                        try (
                                MemoryTracker streamTracker = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                                SqlExecutionContextImpl streamCtx = new SqlExecutionContextImpl(engine, 4)
                        ) {
                            streamCtx.with(context.getSecurityContext(), streamBinds, null, -1, null);
                            streamCtx.setMemoryTracker(streamTracker);
                            streamCtx.setQueryEngine(QueryEngine.BATCH);
                            final String streamAnalyze = explainAnalyze(sql, compiler, streamCtx);
                            TestUtils.assertContains(streamAnalyze, "streamed on one driver within the memory limit");
                            Assert.assertEquals(0, streamTracker.getUsed());
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }

                    engine.getBatchTestHooks().setSmallDataShared(false);
                    final String expected240 = freshBatchRows(sql, 240, compiler, context);
                    final String expected40 = freshBatchRows(sql, 40, compiler, context);
                    Assert.assertFalse(sql + " expected240 empty", expected240.isEmpty());
                    Assert.assertFalse(sql + " expected40 empty", expected40.isEmpty());
                    Assert.assertTrue(sql + " expected240 > expected40",
                            expected240.split("\n").length > expected40.split("\n").length);
                    final long before = operatorMemory();
                    try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                        final TextPlanSink planSink = new TextPlanSink();
                        planSink.of(factory, context);
                        TestUtils.assertContains(planSink.getSink().toString(), "Splice Build");
                        final long compiled = idleMemory();

                        // Leg 1: Store mode (setSmallDataShared=true, unlimited context).
                        engine.getBatchTestHooks().setSmallDataShared(true);
                        context.getBindVariableService().setLong(0, 240);
                        Assert.assertEquals(sql + " leg 1 (Store)", expected240, rows(factory, context));
                        Assert.assertTrue(sql + " idle after leg 1", idleMemory() - compiled <= MAX_IDLE_BYTES);

                        // Leg 2: Stream mode via MemoryTracker limit (4 MiB + STRING payload triggers exceedsStoreBudget).
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                        try {
                            final BindVariableServiceImpl binds = new BindVariableServiceImpl(configuration);
                            binds.setLong(0, 240);
                            try (
                                    MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                                    SqlExecutionContextImpl limitedCtx = new SqlExecutionContextImpl(engine, 4)
                            ) {
                                limitedCtx.with(context.getSecurityContext(), binds, null, -1, null);
                                limitedCtx.setMemoryTracker(tracker);
                                limitedCtx.setQueryEngine(QueryEngine.BATCH);
                                Assert.assertEquals(sql + " leg 2 (Stream via limit)", expected240, rows(factory, limitedCtx));
                                Assert.assertEquals(sql + " tracker leak leg 2", 0, tracker.getUsed());
                            }
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }

                        // Leg 3: Stream mode via setSmallDataShared=false and small bind (isSmall -> single-driver stream).
                        engine.getBatchTestHooks().setSmallDataShared(false);
                        context.getBindVariableService().setLong(0, 40);
                        Assert.assertEquals(sql + " leg 3 (Stream via small bind)", expected40, rows(factory, context));

                        // Leg 4: Back to Store mode on the same factory after inserting brand-new SYMBOL values.
                        engine.execute(
                                """
                                        INSERT INTO sl
                                        SELECT 240 + x, ('sym_new_' || x % 4)::SYMBOL, 'lnvc_' || x, 'lnst_' || x,
                                            ((240 + x) * 1_000_000)::TIMESTAMP
                                        FROM long_sequence(40)""",
                                context
                        );
                        engine.execute(
                                """
                                        INSERT INTO sr
                                        SELECT 240 + x, ('sym_new_' || x % 4)::SYMBOL, 'rnvc_' || x, 'rnst_' || x,
                                            ((240 + x) * 1_000_000)::TIMESTAMP
                                        FROM long_sequence(40)""",
                                context
                        );
                        engine.getBatchTestHooks().setSmallDataShared(false);
                        final String expected280 = freshBatchRows(sql, 280, compiler, context);
                        Assert.assertTrue(sql + " expected280 grew",
                                expected280.split("\n").length > expected240.split("\n").length);
                        TestUtils.assertContains(expected280, "sym_new_");
                        engine.getBatchTestHooks().setSmallDataShared(true);
                        context.getBindVariableService().setLong(0, 280);
                        Assert.assertEquals(sql + " leg 4 (Store after new symbols)", expected280, rows(factory, context));

                        // Leg 5: Early cursor close (5 rows) in Store mode, then full recovery + toTop().
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            int seen = 0;
                            while (seen < 5 && cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                                seen++;
                            }
                            Assert.assertEquals(5, seen);
                        }
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertEquals(sql + " leg 5 after early close", expected280, sortedRows(cursor, factory));
                            cursor.toTop();
                            Assert.assertEquals(sql + " leg 5 toTop", expected280, sortedRows(cursor, factory));
                        }

                        // Leg 6: Tight MemoryTracker OOM (16 KiB) -> zero tracker leak -> Store recovery.
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L * 1024);
                        try {
                            final BindVariableServiceImpl binds = new BindVariableServiceImpl(configuration);
                            binds.setLong(0, 280);
                            try (
                                    MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                                    SqlExecutionContextImpl oomCtx = new SqlExecutionContextImpl(engine, 4)
                            ) {
                                oomCtx.with(context.getSecurityContext(), binds, null, -1, null);
                                oomCtx.setMemoryTracker(tracker);
                                oomCtx.setQueryEngine(QueryEngine.BATCH);
                                boolean isOom = false;
                                try {
                                    rows(factory, oomCtx);
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
                                    isOom = true;
                                }
                                Assert.assertTrue("expected OOM for " + sql, isOom);
                                Assert.assertEquals("tracker leak after OOM for " + sql, 0, tracker.getUsed());
                            }
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        context.getBindVariableService().setLong(0, 280);
                        Assert.assertEquals(sql + " leg 6 recovery after OOM", expected280, rows(factory, context));

                        // Leg 7: TRUNCATE both tables (0 rows), then repopulate and re-run in Store mode.
                        engine.execute("TRUNCATE TABLE sl", context);
                        engine.execute("TRUNCATE TABLE sr", context);
                        Assert.assertEquals(sql + " leg 7 after TRUNCATE", "", rows(factory, context));

                        engine.execute(
                                """
                                        INSERT INTO sl
                                        SELECT x, ('sym_' || x % 5)::SYMBOL, 'lvc_' || x, 'lst_' || x,
                                            (x * 1_000_000)::TIMESTAMP
                                        FROM long_sequence(240)""",
                                context
                        );
                        engine.execute(
                                """
                                        INSERT INTO sr
                                        SELECT x, ('sym_' || x % 5)::SYMBOL, 'rvc_' || x, 'rst_' || x,
                                            (x * 1_000_000)::TIMESTAMP
                                        FROM long_sequence(240)""",
                                context
                        );
                        context.getBindVariableService().setLong(0, 240);
                        Assert.assertEquals(sql + " leg 7 after repopulate", expected240, rows(factory, context));
                        Assert.assertTrue(sql + " idle at end", idleMemory() - compiled <= MAX_IDLE_BYTES);
                    }
                    Assert.assertEquals(sql + " leaked operator memory", before, operatorMemory());
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    private static String expectedNonFixedWindowRows(double q) {
        final List<String> lines = new ArrayList<>(200);
        final IntList vals = new IntList();
        for (int aId = 1; aId <= 200; aId++) {
            final int k = aId % 5;
            final int lo = aId - 30;
            vals.clear();
            int prevailing = -1;
            for (int bId = 2; bId <= aId; bId += 2) {
                if (bId % 5 != k) {
                    continue;
                }
                if (bId < lo) {
                    prevailing = bId;
                } else {
                    if (prevailing > 0 && vals.size() == 0 && bId > lo) {
                        vals.add(prevailing);
                    }
                    vals.add(bId);
                }
            }
            if (vals.size() == 0 && prevailing > 0) {
                vals.add(prevailing);
            }
            if (vals.size() == 0) {
                lines.add(aId + "\tnull");
            } else {
                final int idx = (int) SqlUtil.getPercentileDiscIndex(q, vals.size());
                lines.add(aId + "\t" + vals.getQuick(idx));
            }
        }
        Collections.sort(lines);
        return String.join("\n", lines);
    }

    private static String expectedTlTrRound1(int queryIndex) {
        final List<String> lines = new ArrayList<>();
        final StringSink tsSink = new StringSink();
        switch (queryIndex) {
            case 0, 6 -> {
                for (int id = 1; id <= 200; id++) {
                    lines.add(id + "\t" + id + "\tsym_" + (id % 4));
                }
            }
            case 1 -> {
                for (int id = 1; id <= 200; id++) {
                    lines.add(id <= 4 ? id + "\tnull\t" : id + "\t" + (id - 4) + "\tsym_" + (id % 4));
                }
            }
            case 2 -> {
                for (int id = 1; id <= 200; id++) {
                    lines.add(id <= 4
                            ? id + "\t-2000000\tnull\t"
                            : id + "\t-2000000\t" + (id - 4) + "\tsym_" + (id % 4));
                    lines.add(id + "\t0\t" + id + "\tsym_" + (id % 4));
                }
            }
            case 3 -> {
                for (int id = 1; id <= 200; id++) {
                    final int c = id <= 4 ? 1 : (id <= 8 ? 2 : 3);
                    lines.add(id + "\t" + c + "\tsym_" + (id % 4));
                }
            }
            case 4 -> {
                for (int id = 1; id <= 200; id++) {
                    lines.add((id & 1) == 1 ? id + "\tnull\t" : id + "\t" + id + "\tsym_" + (id % 4));
                }
            }
            case 5 -> {
                for (int id = 1; id <= 200; id++) {
                    final int c = (id & 1) == 1 ? 0 : (id <= 4 ? 1 : 2);
                    lines.add(id + "\t" + c);
                }
            }
            case 8 -> {
                for (int id = 1; id <= 200; id++) {
                    for (int m = 1; m <= 3; m++) {
                        tsSink.clear();
                        MicrosFormatUtils.appendDateTimeUSec(tsSink, (id + m) * 1_000_000L);
                        lines.add(id + "\t" + (m * 1_000_000) + '\t' + tsSink);
                    }
                }
            }
            default -> throw new IllegalArgumentException("unexpected queryIndex: " + queryIndex);
        }
        Collections.sort(lines);
        return String.join("\n", lines);
    }

    private static String explainAnalyze(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile("EXPLAIN ANALYZE " + sql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                final StringSink sink = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
                return sink.toString();
            }
        } finally {
            context.setQueryEngine(prev);
        }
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
        TestUtils.assertContains(plan, sql.contains("count() c") && !sql.contains("GROUP BY a.k") ? "FusedHorizonAggregate" : "Join");
        if (sql.equals(BATCH_SPLICE_JOIN_SQL)) {
            Assert.assertFalse("expected BatchSpliceJoin without Splice Build:\n" + plan, plan.contains("Splice Build"));
        } else if (sql.equals(SUBQUERY_SPLICE_STORE_SQL)) {
            TestUtils.assertContains(plan, "Splice Build");
        }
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
