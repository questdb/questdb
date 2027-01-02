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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.kernel.NativeKernelTestHooks;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Stages above an aggregate or a join, which the drivers that produce its rows run in parallel, verified against
 * single-driver serial batch execution and independent plain-Java reference calculations.
 */
public class BatchPipelineTest extends AbstractCairoTest {
    // each with the operations that run on the drivers besides the scan
    private static final String[][] QUERIES = {
            {"SELECT k, sum(v) s FROM t GROUP BY k", "Group By"},
            {"SELECT k, sum(v) s FROM t GROUP BY k HAVING sum(v) > 500", "Filter", "Group By", "Partial Group By"},
            {"SELECT k, sum(v) s FROM t GROUP BY k HAVING sum(v) < 0", "Filter", "Group By"},
            {"SELECT k, s * 2 d, s + n e FROM (SELECT k, sum(v) s, count() n FROM t GROUP BY k)", "Projection", "Group By"},
            {"SELECT k, sum(v) s FROM t GROUP BY k HAVING sum(v) > (SELECT avg(v) * 30 FROM t)", "Filter", "Group By"},
            {"SELECT n, count() c FROM (SELECT k, count() n FROM t GROUP BY k) GROUP BY n", "Partial Group By", "Group By"},
            {"SELECT count() c, max(s) m FROM (SELECT k, sum(v) s FROM t GROUP BY k HAVING count() > 2)", "Filter", "Partial Group By"},
            {"SELECT c, max(n) m FROM (SELECT n, count() c FROM (SELECT k, count() n FROM t GROUP BY k) WHERE n > 1 GROUP BY n) GROUP BY c",
                    "Filter", "Partial Group By", "Group By"},
            {"SELECT s, count() c FROM (SELECT k, s, min(v) m FROM t GROUP BY k, s) WHERE m IS NOT NULL GROUP BY s", "Filter", "Partial Group By"},
            {"SELECT x, count() c FROM (SELECT x, k, last(v) l FROM t GROUP BY x, k) GROUP BY x", "Partial Group By", "Group By"},
            {"SELECT o, n, max(k) m FROM (SELECT o, k, count() n FROM t GROUP BY o, k) WHERE o <> '7' GROUP BY o, n", "Partial Group By", "Group By"},
            {"SELECT u, sum(v) s, min(o) o FROM t GROUP BY u HAVING min(o) > '3'", "Filter", "Group By"},
            {"SELECT length(o) l, count() c FROM (SELECT DISTINCT o, s FROM t) GROUP BY l", "Partial Group By"},
            {"SELECT k, count() c FROM (SELECT k, s FROM t GROUP BY k, s) GROUP BY k HAVING count() > 1", "Filter", "Partial Group By", "Group By"},
            {"SELECT w, sum(s) z FROM (SELECT t.k k, d.w w, sum(t.v) s FROM t JOIN d ON t.k = d.k GROUP BY t.k, d.w) WHERE s > 10 GROUP BY w",
                    "Filter", "Partial Group By", "Hash Join"},
            {"SELECT k, sum(v) s FROM t WHERE v > 1_000_000 GROUP BY k HAVING sum(v) > 0", "Filter", "Group By"},
    };

    // joins over rows that drivers produce, each with the operations that run on the drivers besides the scan; no plan
    // hands the batches of a serial stage out to drivers again, except where the last operation says so
    private static final String[][] JOIN_QUERIES = {
            // the probes run in the drivers that read the groups
            {"SELECT g.k, g.s, d.w FROM (SELECT k, sum(v) s FROM t GROUP BY k) g JOIN d ON g.k = d.k", "Hash Join", "Group By", "Partial Group By"},
            {"SELECT g.k, g.s, d.w FROM (SELECT k, sum(v) s FROM t GROUP BY k HAVING sum(v) > 50) g LEFT JOIN d ON g.k = d.k AND d.w <> '1'",
                    "Hash Left Join", "Filter", "Group By"},
            // the drivers that read the groups collect the build
            {"SELECT t.k, t.v, g.s FROM t LEFT JOIN (SELECT k, sum(v) s FROM t GROUP BY k) g ON t.k = g.k", "Hash Left Join", "Hash Build", "Group By"},
            // a join on both sides of a join
            {"SELECT a.k, a.v, b.w, b.n FROM (SELECT t.k, t.v, t.x FROM t LEFT JOIN d ON t.k = d.k) a"
                    + " LEFT JOIN (SELECT d.k, d.w, e.n FROM d JOIN e ON d.w = e.w) b ON a.k = b.k", "Hash Left Join", "Hash Build", "Hash Join"},
            {"SELECT b.w, count() c, sum(a.v) s FROM (SELECT t.k, t.v FROM t LEFT JOIN d ON t.k = d.k) a"
                    + " LEFT JOIN (SELECT d.k, d.w FROM d JOIN e ON d.w = e.w) b ON a.k = b.k GROUP BY b.w", "Hash Left Join", "Partial Group By", "Group By"},
            // the aggregate reads the rows that nothing matched too
            {"SELECT d.w, count() c, sum(t.v) s, max(d.k) m FROM t RIGHT JOIN d ON t.k = d.k GROUP BY d.w", "Hash Right Join", "Partial Group By", "Group By"},
            {"SELECT d.w, count() c, sum(t.v) s, max(d.k) m FROM t FULL JOIN d ON t.k = d.k GROUP BY d.w", "Hash Full Join", "Partial Group By", "Group By"},
            {"SELECT count(t.k) c, sum(d.k) s, max(t.v) m FROM t FULL JOIN d ON t.k = d.k", "Hash Full Join", "Partial Group By"},
            {"SELECT count() c FROM t FULL JOIN d ON t.k = d.k", "Hash Full Join", "Partial Group By"},
            {"SELECT e.n, count() c, sum(q.v) s FROM (SELECT t.v v, d.w w FROM t FULL JOIN d ON t.k = d.k) q FULL JOIN e ON q.w = e.w GROUP BY e.n",
                    "Hash Full Join", "Partial Group By", "Group By"},
            // the rows that nothing matched feed the build of another join
            {"SELECT e.n, q.k, q.v FROM e LEFT JOIN (SELECT d.w w, d.k k, t.v v FROM t RIGHT JOIN d ON t.k = d.k) q ON e.w = q.w", "Hash Left Join", "Hash Right Join"},
            // a block join between aggregates
            {"SELECT x, count() c, sum(s) z FROM (SELECT g.x, g.s, e.n FROM (SELECT x, k, sum(v) s FROM t GROUP BY x, k) g CROSS JOIN e) GROUP BY x",
                    "Cross Join", "Partial Group By", "Group By"},
            {"SELECT n, count() c FROM (SELECT g.k, count() n FROM (SELECT DISTINCT k, x FROM t) g JOIN d ON g.k = d.k GROUP BY g.k) GROUP BY n",
                    "Hash Join", "Partial Group By", "Group By"},
    };

    // SEMI and ANTI joins over the rows of drivers, each with an equivalent JOIN/LEFT JOIN rewrite over the distinct
    // keys of d, and then the operations that run on the drivers
    private static final String[][] SEMI_JOIN_QUERIES = {
            {"SELECT k, s FROM (SELECT k, sum(v) s FROM t GROUP BY k) WHERE k IN (SELECT k FROM d WHERE w = '1')",
                    "SELECT g.k, g.s FROM (SELECT k, sum(v) s FROM t GROUP BY k) g JOIN (SELECT k FROM d WHERE w = '1') d ON g.k = d.k",
                    "Hash Semi Join", "Group By", "Partial Group By"},
            {"SELECT g.k, g.s FROM (SELECT k, sum(v) s FROM t GROUP BY k) g WHERE NOT EXISTS (SELECT 1 FROM d WHERE d.k = g.k AND d.w = '1')",
                    "SELECT g.k, g.s FROM (SELECT k, sum(v) s FROM t GROUP BY k) g LEFT JOIN (SELECT k FROM d WHERE w = '1') d ON g.k = d.k WHERE d.k IS NULL",
                    "Hash Anti Join", "Group By", "Partial Group By"},
    };

    // consumers of a UNION ALL, whose branches the drivers read one after another, each with the operations that run on
    // the drivers besides the scans
    private static final String[][] UNION_ALL_QUERIES = {
            {"SELECT k, count() c, sum(v) s, max(x) m FROM (SELECT k, v, x FROM t UNION ALL SELECT k, v, x FROM t WHERE v > 50) GROUP BY k",
                    "Union All", "Partial Group By", "Group By"},
            {"SELECT count() c, sum(v) s, min(k) m FROM (SELECT k, v FROM t WHERE v < 5 UNION ALL SELECT k, x FROM t UNION ALL SELECT k, v FROM t WHERE v < 0)",
                    "Union All", "Partial Group By"},
            // the branches convert to the types of the union
            {"SELECT k, count() c FROM (SELECT k FROM t UNION ALL SELECT v FROM t UNION ALL SELECT n FROM e) GROUP BY k",
                    "Union All", "Projection", "Partial Group By"},
            {"SELECT a, count() c, max(b) m FROM (SELECT o a, k::DOUBLE b FROM t UNION ALL SELECT w, k FROM d) GROUP BY a",
                    "Union All", "Projection", "Partial Group By"},
            // a join probes with the union or builds from it
            {"SELECT u.k, u.v, d.w FROM (SELECT k, v FROM t UNION ALL SELECT k, x FROM t) u JOIN d ON u.k = d.k", "Union All", "Hash Join"},
            {"SELECT t.v, u.n FROM t LEFT JOIN (SELECT k, w n FROM d UNION ALL SELECT k, o FROM t) u ON t.k = u.k", "Hash Left Join", "Hash Build", "Union All"},
            {"SELECT u.v, d.w FROM (SELECT k, v FROM t UNION ALL SELECT k, x FROM t) u FULL JOIN d ON u.k = d.k", "Union All", "Hash Full Join"},
            // the branches are aggregates
            {"SELECT n, count() c FROM (SELECT k, count() n FROM t GROUP BY k UNION ALL SELECT k, sum(v) n FROM t GROUP BY k HAVING sum(v) > 10) GROUP BY n",
                    "Union All", "Filter", "Group By", "Partial Group By"},
            // the branches are joins, which build their tables before the drivers enter them and end with the rows that
            // nothing matched
            {"SELECT w, count() c, sum(v) s FROM (SELECT d.w, t.v FROM t FULL JOIN d ON t.k = d.k UNION ALL SELECT o, v FROM t"
                    + " UNION ALL SELECT d.w, t.v FROM t RIGHT JOIN d ON t.k = d.k) GROUP BY w",
                    "Union All", "Hash Full Join", "Hash Right Join", "Hash Build", "Partial Group By"},
            // a union within a join within a union
            {"SELECT w, count() c FROM (SELECT d.w FROM (SELECT k FROM t UNION ALL SELECT x::INT FROM t) u JOIN d ON u.k = d.k UNION ALL SELECT o FROM t) GROUP BY w",
                    "Union All", "Hash Join", "Partial Group By"},
    };

    // DISTINCT and the set operations, each with the operations that run on the drivers besides the scans
    private static final String[][] SET_QUERIES = {
            {"SELECT DISTINCT k, v FROM t", "Group By", "Partial Group By"},
            {"SELECT k FROM t UNION SELECT k FROM d", "Group By", "Partial Group By", "Union All"},
            {"SELECT k, x FROM t INTERSECT SELECT k, k % 5 FROM d", "Group By", "Partial Group By", "Hash Semi Join", "Hash Build"},
            {"SELECT k, o FROM t EXCEPT SELECT k, w FROM d WHERE k < 2_000", "Group By", "Partial Group By", "Hash Anti Join", "Hash Build"},
            {"SELECT k, v FROM t INTERSECT ALL SELECT k, k % 101 FROM d", "Hash Semi Join", "Hash Build"},
            {"SELECT v, x FROM t EXCEPT ALL SELECT k, k FROM d", "Hash Anti Join", "Hash Build"},
            // the branches convert to one type
            {"SELECT k FROM t INTERSECT SELECT v FROM t", "Group By", "Projection", "Hash Semi Join"},
            {"SELECT o FROM t EXCEPT SELECT k FROM d", "Group By", "Projection", "Hash Anti Join"},
            // an operation within another, an aggregate or a join, and over them
            {"SELECT k FROM t UNION SELECT k FROM d EXCEPT SELECT v FROM t", "Group By", "Partial Group By", "Union All", "Hash Anti Join"},
            {"SELECT v, count() c FROM (SELECT k, v FROM t UNION SELECT k, x FROM t) GROUP BY v", "Group By", "Partial Group By", "Union All"},
            {"SELECT count() c, sum(k) s FROM (SELECT k, v FROM t INTERSECT SELECT k, k % 101 FROM d)", "Group By", "Partial Group By", "Hash Semi Join"},
            {"SELECT n, sum(k) s FROM (SELECT k, count() n FROM t GROUP BY k UNION SELECT k, sum(v) n FROM t GROUP BY k) GROUP BY n",
                    "Group By", "Partial Group By", "Union All"},
            {"SELECT u.k, d.w FROM (SELECT k FROM t UNION SELECT x::INT FROM t) u JOIN d ON u.k = d.k", "Hash Join", "Group By", "Union All"},
            {"SELECT t.k, u.k k2 FROM t LEFT JOIN (SELECT k FROM d EXCEPT SELECT x::INT FROM t) u ON t.k = u.k", "Hash Left Join", "Hash Build", "Group By", "Hash Anti Join"},
    };

    // the count of the rows of e up to a column of g, for each row of g, whose distinct values another read of g yields
    // rows of t whose groups by k the drivers partition by a hash of the key, which takes 65_536 of them together
    private static final int PARTITIONED_ROWS = 90_000;
    private static final String LATERAL_COUNTS = " JOIN LATERAL (SELECT count() c FROM e WHERE e.n <= g.s) l ON true"
            + " JOIN LATERAL (SELECT count() c FROM e WHERE e.n < g.s) r ON true";
    // consumers of rows that the drivers compute once and share, each with the operations that run on the drivers
    private static final String[][] SHARED_QUERIES = {
            {"SELECT g.k, g.s, l.c, r.c c2 FROM (SELECT k, sum(v) s FROM t GROUP BY k) g" + LATERAL_COUNTS, "Shared Result #1", "Shared Read #1", "Group By"},
            {"SELECT g.k, g.s, l.c, r.c c2 FROM (SELECT k, sum(v) s FROM t GROUP BY k HAVING sum(v) > 50) g" + LATERAL_COUNTS,
                    "Shared Result #1", "Filter", "Group By", "Shared Read #1"},
            // the shared rows of a join, and an aggregate over their consumer
            {"SELECT l.c, r.c c2, count() n FROM (SELECT d.w, t.x s FROM t JOIN d ON t.k = d.k) g" + LATERAL_COUNTS + " GROUP BY l.c, r.c",
                    "Shared Result #1", "Hash Join", "Shared Read #1", "Partial Group By"},
            {"SELECT g.o, g.s, l.c, r.c c2 FROM (SELECT DISTINCT o, x s FROM t) g" + LATERAL_COUNTS, "Shared Result #1", "Shared Read #1"},
            // SYMBOL, UUID and VARCHAR values, which the readers read from the producer's storage
            {"SELECT g.s, g.u, g.o, l.m FROM (SELECT s, u, min(o) o, max(x) x FROM t GROUP BY s, u) g"
                    + " JOIN LATERAL (SELECT max(d.w) m FROM d WHERE d.k = g.x UNION ALL SELECT min(e.w) m FROM e WHERE e.n = g.x) l ON true",
                    "Shared Result #1", "Shared Read #1"},
            // no row of the join probes, so the probe reads no shared row
            {"SELECT g.k, l.n FROM (SELECT k, sum(v) s FROM t GROUP BY k) g JOIN LATERAL (SELECT d.k n FROM d WHERE d.k <= g.s AND d.w = 'none') l ON true",
                    "Shared Result #1", "Shared Read #1"},
            // the rows of g come from one thread, and the drivers share the reads
            {"SELECT g.k, g.s, l.c, r.c c2 FROM (SELECT k, sum(v) s FROM t GROUP BY k ORDER BY k LIMIT 3_000) g" + LATERAL_COUNTS, "Shared Read #1"},
    };

    // aggregates over rows that one thread computes, whose batches the drivers share, each with the operations that run on
    // the drivers
    private static final String[][] SERIAL_INPUT_QUERIES = {
            {"SELECT x % 7 k, count() c, sum(x) s FROM long_sequence(20_000) GROUP BY k", "Group By", "Partial Group By"},
            {"SELECT DISTINCT x % 1_000 k FROM long_sequence(20_000)", "Group By", "Partial Group By"},
            {"SELECT x * 2 k, count() c FROM (SELECT * FROM t ORDER BY ts LIMIT 5_000) WHERE v > 20 GROUP BY k", "Filter", "Group By", "Partial Group By"},
            {"SELECT k, max(r) m FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY ts) r FROM t) GROUP BY k", "Group By", "Partial Group By"},
            {"SELECT m, count() c FROM (SELECT x, max(v) m FROM (SELECT * FROM t LIMIT 7_000) GROUP BY x) GROUP BY m", "Group By", "Partial Group By"},
            // first() takes the value of the earliest row that any driver read
            {"SELECT x, first(v) f, count() c FROM (SELECT * FROM t LIMIT 7_000) GROUP BY x", "Group By", "Partial Group By"},
    };

    @Test
    public void testSetOperationsRemoveNoDuplicatesOfGroups() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createTables(engine, context, 3_000);
            final Object[][] queries = {
                    // the rows hold the keys of their groups, so only the GROUP BYs of the branches remain
                    {"SELECT k, count() c FROM t GROUP BY k EXCEPT SELECT k, 1L FROM d", 1},
                    {"SELECT c + 1 n, k FROM (SELECT k, count() c FROM t GROUP BY k HAVING count() > 1) INTERSECT SELECT v, k FROM t", 1},
                    // both branches read one computation of the sum
                    {"SELECT count() c, sum(v) s FROM t INTERSECT SELECT 3_000L, sum(v) FROM t", 1},
                    {"SELECT DISTINCT k, s FROM t EXCEPT SELECT k, s FROM t WHERE v > 50", 1},
                    {"SELECT k, x FROM (SELECT k, x, count() c FROM t GROUP BY k, x LIMIT 100_000) EXCEPT SELECT k, x FROM t WHERE v > 50", 1},
                    {"SELECT k FROM (SELECT k, x, count() c FROM t GROUP BY k, x) EXCEPT SELECT k FROM d WHERE k < 2_000", 2},
                    {"SELECT k + 0 k FROM (SELECT k, count() c FROM t GROUP BY k) EXCEPT SELECT k FROM d WHERE k < 2_000", 2},
                    {"SELECT k, count() c FROM t GROUP BY k UNION SELECT k, 1L FROM d", 2},
            };
            for (Object[] query : queries) {
                final String sql = (String) query[0];
                final String plan = assertOperations(compiler, context, new String[]{sql}, 1);
                Assert.assertEquals(plan, query[1], (int) plan.lines().filter(line -> line.matches(".*[ \u2500]Group By +\\|.*") && !line.contains("Partial")).count());
                assertParallelMatchesSerial(engine, compiler, context, sql);
            }
            // Independent exact check on the global aggregate INTERSECT query.
            long sumV = 0;
            for (int x = 1; x <= 3_000; x++) {
                if (x % 13 != 0) {
                    sumV += x % 101;
                }
            }
            final StringSink intersectOut = new StringSink();
            context.setQueryEngine(QueryEngine.BATCH);
            TestUtils.printSql(compiler, context, (String) queries[2][0], intersectOut);
            TestUtils.assertEquals("c\ts\n3000\t" + sumV + "\n", intersectOut);
        }, configuration, LOG));
    }

    @Test
    public void testSharedRows() throws Exception {
        assertQueries(SHARED_QUERIES, 6_000);
    }

    @Test
    public void testSharedRowsAreComputedOnce() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            context.setQueryEngine(QueryEngine.BATCH);
            for (String source : new String[]{
                    "SELECT k, sum(v) s FROM t WHERE test_latched_counter() GROUP BY k",
                    "SELECT k, sum(v) s FROM t WHERE test_latched_counter() GROUP BY k HAVING sum(v) > 50",
                    "SELECT t.k, t.x s FROM t JOIN d ON t.k = d.k WHERE test_latched_counter()"
            }) {
                final String sql = "SELECT g.k, g.s, l.c, r.c c2 FROM (" + source + ") g" + LATERAL_COUNTS;
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int run = 0; run < 3; run++) {
                        TestLatchedCounterFunctionFactory.reset(null);
                        rows(factory, context);
                        Assert.assertTrue(sql + ": " + TestLatchedCounterFunctionFactory.getCount(), TestLatchedCounterFunctionFactory.getCount() <= 6_000);
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testSharedRowsFailureLeavesTheQueryReusable() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createTables(engine, context, 5_000);
            // the producer of the shared rows fails, for both of its readers
            final String sql = "SELECT g.k, l.c, r.c c2 FROM (SELECT k, max(x)::DOUBLE::DECIMAL(3,2) d, sum(v) s FROM t WHERE x < $1 GROUP BY k) g"
                    + LATERAL_COUNTS + " WHERE g.d >= 0::DECIMAL(3,2)";
            context.setQueryEngine(QueryEngine.BATCH);
            context.getBindVariableService().clear();
            context.getBindVariableService().setLong(0, 10);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final List<String> expected = rows(factory, context).stream().sorted().toList();
                Assert.assertTrue(expected.size() > 1_000);
                for (int run = 0; run < 3; run++) {
                    context.getBindVariableService().setLong(0, 17);
                    try {
                        rows(factory, context);
                        Assert.fail("a value past the precision of the cast");
                    } catch (ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "[DOUBLE -> DECIMAL(3,2)]");
                    }
                    context.getBindVariableService().setLong(0, 10);
                    Assert.assertEquals(expected, rows(factory, context).stream().sorted().toList());
                }
            } finally {
                context.getBindVariableService().clear();
            }
        }, configuration, LOG));
    }

    @Test
    public void testSharedRowsKeepTheOrderTheirConsumerReads() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createTables(engine, context, 9_000);
            final String q1 = "SELECT g.x, g.s, l.c, r.c c2 FROM (SELECT t.x x, t.v s FROM t JOIN d ON t.k = d.k) g" + LATERAL_COUNTS + " LIMIT 4_500";
            final String q2 = "SELECT g.x, g.s, l.c, r.c c2 FROM (SELECT x, v s FROM t ORDER BY ts DESC LIMIT 5_000) g" + LATERAL_COUNTS + " LIMIT 100, 4_100";
            // BuildSide.SMALLER builds the smaller input t (9_000 rows) and probes in d's scan order (k = 0..19_999).
            final int[] tRowByKey = new int[20_000];
            for (int x = 1; x <= 9_000; x++) {
                if (x % 11 != 0) {
                    final int k = (int) ((x * 7_919L) % 40_009L);
                    if (k < 20_000) {
                        tRowByKey[k] = x;
                    }
                }
            }
            final StringSink exp1 = new StringSink();
            exp1.put("x\ts\tc\tc2\n");
            for (int dk = 0, emitted = 0; dk < 20_000 && emitted < 4_500; dk++) {
                final int x = tRowByKey[dk];
                if (x != 0) {
                    final long v = x % 13 == 0 ? Numbers.LONG_NULL : x % 101;
                    final long lc = v == Numbers.LONG_NULL ? 0 : Math.min(5L, Math.max(0L, v));
                    final long rc = v == Numbers.LONG_NULL ? 0 : Math.min(5L, Math.max(0L, v - 1L));
                    exp1.put(x % 17).put('\t').put(v).put('\t').put(lc).put('\t').put(rc).put('\n');
                    emitted++;
                }
            }
            final StringSink exp2 = new StringSink();
            exp2.put("x\ts\tc\tc2\n");
            for (int x = 9_000 - 100; x > 9_000 - 4_100; x--) {
                final long v = x % 13 == 0 ? Numbers.LONG_NULL : x % 101;
                final long lc = v == Numbers.LONG_NULL ? 0 : Math.min(5L, Math.max(0L, v));
                final long rc = v == Numbers.LONG_NULL ? 0 : Math.min(5L, Math.max(0L, v - 1L));
                exp2.put(x % 17).put('\t').put(v).put('\t').put(lc).put('\t').put(rc).put('\n');
            }
            assertParallelMatchesSerialInOrder(engine, compiler, context, q1, exp1.toString());
            assertParallelMatchesSerialInOrder(engine, compiler, context, q2, exp2.toString());
        }, configuration, LOG));
    }

    @Test
    public void testSharedRowsOfPartitionedGroups() throws Exception {
        assertQueries(SHARED_QUERIES, PARTITIONED_ROWS);
    }

    @Test
    public void testSharedRowsOverNoRows() throws Exception {
        assertQueries(SHARED_QUERIES, 0);
    }

    @Test
    public void testSharedRowsUnderALimitThatStopsEarly() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createTables(engine, context, 9_000);
            context.setQueryEngine(QueryEngine.BATCH);
            final String sql = "SELECT g.k, g.s, l.c, r.c c2 FROM (SELECT k, sum(v) s FROM t GROUP BY k) g" + LATERAL_COUNTS + " LIMIT 3";
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int run = 0; run < 5; run++) {
                    Assert.assertEquals(4, rows(factory, context).stream().distinct().count());
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testStagesOverFewGroups() throws Exception {
        assertQueries(QUERIES, 700);
    }

    @Test
    public void testStagesOverNoRows() throws Exception {
        assertQueries(QUERIES, 0);
    }

    @Test
    public void testStagesOverPartitionedGroups() throws Exception {
        assertQueries(QUERIES, PARTITIONED_ROWS);
    }

    @Test
    public void testJoinsOfRowsOfDrivers() throws Exception {
        assertJoins(3_000);
    }

    @Test
    public void testJoinsOfPartitionedGroups() throws Exception {
        assertJoins(PARTITIONED_ROWS);
    }

    @Test
    public void testJoinsOfRowsOfDriversOverNoRows() throws Exception {
        assertJoins(0);
    }

    /**
     * A driver whose wait fails to end leaves the others running, and the cursor waits for them before it frees what they
     * read.
     */
    @Test(timeout = 60_000)
    public void testCloseWaitsForTheDriversWhateverTheirStopRaises() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE g AS (SELECT x v, (x % 5)::INT k FROM long_sequence(100_000))", context);
            final Thread owner = Thread.currentThread();
            final AtomicBoolean isHeld = new AtomicBoolean();
            final AtomicBoolean isInside = new AtomicBoolean();
            final AtomicBoolean isWaiting = new AtomicBoolean();
            final CountDownLatch isReady = new CountDownLatch(2);
            final CountDownLatch release = new CountDownLatch(1);
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    // the owner delivers the first morsel
                    if (rec.getLong(0) > 512 && Thread.currentThread() != owner && isHeld.compareAndSet(false, true)) {
                        isInside.set(true);
                        isReady.countDown();
                        await(release);
                        isInside.set(false);
                    }
                    return true;
                }
            });
            engine.getBatchTestHooks().setStopWaitObserver(release::countDown);
            engine.getBatchTestHooks().setPendingInjection((_, sink, stage) -> {
                if (stage == -1 && Thread.currentThread() != owner && isHeld.get() && isWaiting.compareAndSet(false, true)) {
                    sink.accept(newWait(isReady::countDown, () -> {
                        throw CairoException.nonCritical().put("the wait does not end");
                    }));
                    throw QueryPendingException.INSTANCE;
                }
            });
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT v, k FROM g WHERE test_latched_counter()", context).getRecordCursorFactory()) {
                final RecordCursor cursor = factory.getCursor(context);
                Assert.assertTrue(cursor.hasNext());
                await(isReady);
                try {
                    cursor.close();
                    Assert.fail("the stop of a driver failed");
                } catch (CairoException e) {
                    Assert.assertEquals("the wait does not end", e.getFlyweightMessage().toString());
                }
                Assert.assertFalse("a driver runs after its cursor closed", isInside.get());
                // the factory runs again
                Assert.assertEquals(100_001, rows(factory, context).size());
            } finally {
                release.countDown();
                engine.getBatchTestHooks().setPendingInjection(null);
                engine.getBatchTestHooks().setStopWaitObserver(null);
                TestLatchedCounterFunctionFactory.reset(null);
            }
        }, configuration, LOG));
    }

    /**
     * A driver fails the query while another one is inside a batch, whose rows it hands on once the close of the cursor
     * waits for it: the groups, the tuples, the build and the order that take them are still there.
     */
    /**
     * A defect of the engine ends a query that reads its rows in order at once, whatever holds the morsels before the one
     * that met it: they may wait for what the defect left half done. An error of a row waits for its turn.
     */
    @Test(timeout = 60_000)
    public void testDefectEndsAnOrderedReadAtOnce() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.execute("CREATE TABLE g AS (SELECT x v, x::TIMESTAMP ts FROM long_sequence(50_000)) TIMESTAMP(ts)", context);
            final Thread owner = Thread.currentThread();
            for (boolean isDefect : new boolean[]{true, false}) {
                final CountDownLatch arrivals = new CountDownLatch(2);
                final CountDownLatch stop = new CountDownLatch(1);
                final AtomicLong lowest = new AtomicLong(Long.MAX_VALUE);
                final AtomicBoolean isStoppedFirst = new AtomicBoolean();
                final AtomicBoolean isOver = new AtomicBoolean();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean canReadAhead() {
                        return true;
                    }

                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (isOver.get()) {
                            return true;
                        }
                        // two workers meet, each at the first row of its morsel, while the owner waits for them
                        final long v = rec.getLong(0);
                        final boolean isWorker = Thread.currentThread() != owner;
                        if (isWorker) {
                            lowest.accumulateAndGet(v, Math::min);
                            arrivals.countDown();
                        }
                        Assert.assertTrue("two workers read", await(arrivals, 20));
                        if (isWorker && v == lowest.get()) {
                            isStoppedFirst.set(await(stop, isDefect ? 20 : 1));
                            isOver.set(true);
                        } else if (isWorker) {
                            throw isDefect ? CairoException.critical(CairoException.KERNEL_DEFECT).put("a kernel panicked")
                                    : CairoException.nonCritical().put("a row fails");
                        }
                        return true;
                    }
                });
                engine.getBatchTestHooks().setStopWaitObserver(stop::countDown);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT v, v + 1 w FROM g WHERE v > 0 AND test_latched_counter()", context).getRecordCursorFactory()) {
                    try {
                        rows(factory, context);
                        Assert.fail();
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), isDefect ? "a kernel panicked" : "a row fails");
                        Assert.assertEquals(isDefect, e.isKernelDefect());
                    }
                    Assert.assertEquals(isDefect, isStoppedFirst.get());
                    isOver.set(true);
                    // the header and the rows
                    Assert.assertEquals(1 + 50_000, rows(factory, context).size());
                } finally {
                    engine.getBatchTestHooks().setStopWaitObserver(null);
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        }, configuration, LOG));
    }

    @Test(timeout = 60_000)
    public void testCloseWaitsForTheDriversBeforeItFreesWhatTheyFill() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE g AS (SELECT x v, (x % 5)::INT k, x::TIMESTAMP ts FROM long_sequence(100_000)) TIMESTAMP(ts)", context);
            // the filter reads v, the first column, in each query
            final String input = "(SELECT v, k, ts FROM g WHERE v > 0 AND test_latched_counter())";
            final String[] queries = {
                    "SELECT sum(v) s, max(v) m FROM " + input,
                    "SELECT k, sum(v) s FROM " + input + " GROUP BY k ORDER BY k",
                    "SELECT count() c FROM (SELECT DISTINCT k FROM " + input + ")",
                    "SELECT ts, sum(v) s FROM " + input + " TIMESTAMP(ts) SAMPLE BY 10T",
                    "SELECT count() c, sum(a.v) s FROM g a JOIN " + input + " b ON a.v = b.v",
                    "SELECT v, k FROM " + input + " ORDER BY k, v DESC"
            };
            final List<List<String>> expectedList = buildCloseWaitsExpected();
            final Thread owner = Thread.currentThread();
            try {
                for (int qi = 0; qi < queries.length; qi++) {
                    final String sql = queries[qi];
                    final List<String> expected = expectedList.get(qi);
                    // The query reports the failure of a morsel once those before it ended, so the driver that stays holds a
                    // later morsel than another one, which fails: each thread waits at its first row until there is such a pair.
                    final Object arrivals = new Object();
                    final AtomicLong lowest = new AtomicLong(Long.MAX_VALUE);
                    final AtomicBoolean isHeld = new AtomicBoolean();
                    final CountDownLatch release = new CountDownLatch(1);
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean canReadAhead() {
                            return true;
                        }

                        @Override
                        public boolean onGet(Record rec, int count) {
                            if (release.getCount() == 0) {
                                return true;
                            }
                            final long v = rec.getLong(0);
                            boolean isHolder = false;
                            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                            synchronized (arrivals) {
                                lowest.accumulateAndGet(v, Math::min);
                                arrivals.notifyAll();
                                while (!isHeld.get() && !isHolder) {
                                    isHolder = Thread.currentThread() != owner && v > lowest.get();
                                    if (isHolder) {
                                        isHeld.set(true);
                                        arrivals.notifyAll();
                                    } else {
                                        final long remainingNanos = deadline - System.nanoTime();
                                        if (remainingNanos <= 0) {
                                            throw new AssertionError(
                                                    "timed out waiting for paired driver [sql=" + sql
                                                            + ", v=" + v + ", lowest=" + lowest.get()
                                                            + ", isOwner=" + (Thread.currentThread() == owner) + ']'
                                            );
                                        }
                                        final long waitMillis = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
                                        try {
                                            arrivals.wait(waitMillis);
                                        } catch (InterruptedException e) {
                                            throw new AssertionError(e);
                                        }
                                    }
                                }
                            }
                            if (isHolder) {
                                await(release);
                                return true;
                            }
                            throw CairoException.nonCritical().put("a driver fails");
                        }
                    });
                    engine.getBatchTestHooks().setStopWaitObserver(release::countDown);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        try {
                            rows(factory, context);
                            Assert.fail(sql);
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "a driver fails");
                        }
                        Assert.assertEquals(sql, 0, release.getCount());
                        Assert.assertEquals(sql, expected, rows(factory, context));
                    } finally {
                        release.countDown();
                        engine.getBatchTestHooks().setStopWaitObserver(null);
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        }, configuration, LOG));
    }

    @Test
    public void testFailureInAStageOverGroupsLeavesTheQueryReusable() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createTables(engine, context, 5_000);
            context.setQueryEngine(QueryEngine.BATCH);
            final String failing = "SELECT k, n FROM (SELECT k, count() n, max(x) m FROM t GROUP BY k) WHERE m::DOUBLE::DECIMAL(3,2) > 1::DECIMAL(3,2)";
            final String expectedQ1 = expectedSumByK(5_000, 500L);
            for (int i = 0; i < 3; i++) {
                try {
                    TestUtils.printSql(compiler, context, failing, sink);
                    Assert.fail("a value past the precision of the cast");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "[DOUBLE -> DECIMAL(3,2)]");
                }
                final StringSink actual = new StringSink();
                TestUtils.printSql(compiler, context, QUERIES[1][0], actual);
                Assert.assertEquals(QUERIES[1][0], expectedQ1, sorted(actual));
            }
        }, configuration, LOG));
    }

    /**
     * One driver fails in its morsel once another one found every group that the LIMIT needs, and the end of the input
     * reached a third one, which waits.
     */
    @Test(timeout = 60_000)
    public void testFailureInRowsThatALimitKeepsOutFailsNoQuery() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE g AS (SELECT x v, (x % 5)::INT k FROM long_sequence(100_000))", context);
            final AtomicBoolean isReading = new AtomicBoolean();
            final AtomicBoolean isWaiting = new AtomicBoolean();
            final AtomicLong failingMorsel = new AtomicLong(-1);
            final CountDownLatch isFailing = new CountDownLatch(1);
            final CountDownLatch waits = new CountDownLatch(1);
            final CountDownLatch hasEnded = new CountDownLatch(1);
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    final long morsel = (rec.getLong(0) - 1) / 512;
                    if (morsel == 0) {
                        isReading.set(true);
                        // reads every group once the others are where the test needs them
                        await(waits);
                        return true;
                    }
                    if (failingMorsel.compareAndSet(-1, morsel)) {
                        isFailing.countDown();
                        await(hasEnded);
                    }
                    return failingMorsel.get() == morsel;
                }
            });
            engine.getBatchTestHooks().setPendingInjection((_, sink, stage) -> {
                if (stage == -1 && isReading.get() && isFailing.getCount() == 0 && isWaiting.compareAndSet(false, true)) {
                    sink.accept(newWait(waits::countDown, hasEnded::countDown));
                    throw QueryPendingException.INSTANCE;
                }
            });
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                final String sql = "SELECT DISTINCT k FROM g WHERE test_latched_counter()"
                        + " AND (CASE WHEN v <= 512 THEN 1.0 ELSE 1000.0 END)::DECIMAL(3,1) > 0::DECIMAL(3,1)";
                try (RecordCursorFactory factory = compiler.compile(sql + " LIMIT 5", context).getRecordCursorFactory()) {
                    Assert.assertEquals(List.of("0", "1", "2", "3", "4", "k"), rows(factory, context).stream().sorted().toList());
                    Assert.assertEquals("the driver failed after the input ended", 0, hasEnded.getCount());
                }
                // without the LIMIT the query needs the row
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    rows(factory, context);
                    Assert.fail("a value past the precision of the cast");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: 1000.0 [DOUBLE -> DECIMAL(3,1)]");
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                engine.getBatchTestHooks().setPendingInjection(null);
                TestLatchedCounterFunctionFactory.reset(null);
            }
        }, configuration, LOG));
    }

    @Test(timeout = 60_000)
    public void testLimitOverGroupsEndsADriverThatWaitsInItsMorsel() throws Exception {
        assertLimitEndsWaitingDriver("SELECT DISTINCT k FROM g WHERE test_latched_counter() LIMIT 5", false);
    }

    @Test(timeout = 60_000)
    public void testLimitOverGroupsEndsADriverThatWaitsWithTheClaim() throws Exception {
        // the drivers claim the batches of a serial input in turn
        assertLimitEndsWaitingDriver("SELECT DISTINCT k FROM (SELECT * FROM g LIMIT 200_000) WHERE test_latched_counter() LIMIT 5", true);
    }

    @Test
    public void testLimitOverGroupsReadsNoMoreInputThanItNeeds() throws Exception {
        assertLimitEndsInput(4);
    }

    @Test
    public void testLimitOverGroupsReadsNoMoreInputThanItNeedsOnOneDriver() throws Exception {
        assertLimitEndsInput(1);
    }

    /**
     * The driver that finds the last group the LIMIT needs ends the input while its batch still waits for the consumer,
     * which only some of the runs meet.
     */
    @Test
    public void testLimitOverGroupsReadsTheBatchThatEndsTheInput() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE g AS (SELECT (x % 5)::INT k FROM long_sequence(100_000))", context);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT DISTINCT k FROM g LIMIT 5", context).getRecordCursorFactory()) {
                for (int run = 0; run < 500; run++) {
                    Assert.assertEquals("run " + run, List.of("0", "1", "2", "3", "4", "k"), rows(factory, context).stream().sorted().toList());
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testLimitOverGroupsReturnsExactRowCount() throws Exception {
        assertGroupsUnderLimit(9_000);
    }

    @Test
    public void testLimitOverPartitionedGroupsReturnsExactRowCount() throws Exception {
        assertGroupsUnderLimit(PARTITIONED_ROWS);
    }

    @Test
    public void testSetOperationsOfDrivers() throws Exception {
        assertQueries(SET_QUERIES, 3_000);
    }

    @Test
    public void testSetOperationsOfPartitionedGroups() throws Exception {
        assertQueries(SET_QUERIES, PARTITIONED_ROWS);
    }

    @Test
    public void testSetOperationsOfDriversOverNoRows() throws Exception {
        assertQueries(SET_QUERIES, 0);
    }

    @Test
    public void testStagesOverSerialInputs() throws Exception {
        assertQueries(SERIAL_INPUT_QUERIES, 9_000);
    }

    @Test
    public void testStagesOverLongSerialInputs() throws Exception {
        assertQueries(SERIAL_INPUT_QUERIES, PARTITIONED_ROWS);
    }

    @Test
    public void testStagesOverSerialInputsOfNoRows() throws Exception {
        assertQueries(SERIAL_INPUT_QUERIES, 0);
    }

    /**
     * One driver waits in its morsel for what never happens, and the driver of the first morsel then finds that no row
     * after its own is among those the LIMIT keeps: the sort, which reads what every driver found, goes on without the wait.
     */
    @Test(timeout = 60_000)
    public void testTopKInTheOrderOfItsInputEndsADriverThatWaits() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE g AS (SELECT x v, x::TIMESTAMP ts FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final AtomicBoolean isWaiting = new AtomicBoolean();
            final CountDownLatch reads = new CountDownLatch(1);
            final CountDownLatch waits = new CountDownLatch(1);
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (rec.getLong(0) == 1) {
                        reads.countDown();
                        await(waits);
                    }
                    if (rec.getLong(0) <= 3) {
                        return true;
                    }
                    // the other drivers find no row that ends the input, and go on to the next morsel, which one waits in
                    await(reads);
                    return waits.getCount() == 0;
                }
            });
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.getBatchTestHooks().setPendingInjection((_, sink, stage) -> {
                if (stage == -1 && reads.getCount() == 0 && isWaiting.compareAndSet(false, true)) {
                    sink.accept(newWait(waits::countDown, () -> {
                    }));
                    throw QueryPendingException.INSTANCE;
                }
            });
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT v FROM g WHERE test_latched_counter() ORDER BY ts, v LIMIT 3", context).getRecordCursorFactory()) {
                Assert.assertEquals(List.of("v", "1", "2", "3"), rows(factory, context));
                Assert.assertTrue(isWaiting.get());
            } finally {
                engine.getBatchTestHooks().setPendingInjection(null);
                engine.getBatchTestHooks().setSmallDataShared(false);
                TestLatchedCounterFunctionFactory.reset(null);
            }
        }, configuration, LOG));
    }

    @Test
    public void testUnionAllCursorThatClosesEarlyLeavesTheQueryReusable() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createTables(engine, context, 9_000);
            context.setQueryEngine(QueryEngine.BATCH);
            // the first rows come from the first branch, the last ones from the rows of the last branch that nothing matched
            final String sql = "SELECT t.x, t.v FROM t UNION ALL SELECT d.k, t.v FROM t RIGHT JOIN d ON t.k = d.k";
            final StringSink expected = new StringSink();
            expected.put("x\tv\n");
            final boolean[] matchedD = new boolean[20_000];
            for (int x = 1; x <= 9_000; x++) {
                final long v = x % 13 == 0 ? Numbers.LONG_NULL : x % 101;
                // First branch: SELECT t.x, t.v FROM t
                expected.put(x % 17).put('\t').put(v).put('\n');
                // Second branch matched rows: SELECT d.k, t.v FROM t RIGHT JOIN d ON t.k = d.k
                if (x % 11 != 0) {
                    final int k = (int) ((x * 7_919L) % 40_009L);
                    if (k < 20_000) {
                        matchedD[k] = true;
                        expected.put(k).put('\t').put(v).put('\n');
                    }
                }
            }
            // Second branch unmatched right rows
            for (int dk = 0; dk < 20_000; dk++) {
                if (!matchedD[dk]) {
                    expected.put(dk).put('\t').put(Numbers.LONG_NULL).put('\n');
                }
            }
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int rows : new int[]{0, 1, 5_000, 9_000, 9_001, 20_000}) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        for (int i = 0; i < rows; i++) {
                            Assert.assertTrue(cursor.hasNext());
                        }
                    }
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final StringSink actual = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        Assert.assertEquals("after " + rows + " rows", sorted(expected), sorted(actual));
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testUnionAllInTheOrderOfItsBranches() throws Exception {
        // a consumer that reads an order gets the rows of the branches one after another, each in the order of its scan
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createTables(engine, context, 9_000);
            final String union = "SELECT k, v, ts FROM t WHERE x > 14 UNION ALL SELECT k, x, ts FROM t WHERE v = 7 UNION ALL SELECT k, v, ts FROM t WHERE x = 3";
            final List<long[]> uRows = new ArrayList<>();
            for (int i = 1; i <= 9_000; i++) {
                if (i % 17 > 14) {
                    uRows.add(new long[]{tKey(i), tVal(i), i * 1_000_000L});
                }
            }
            for (int i = 1; i <= 9_000; i++) {
                if (i % 13 != 0 && i % 101 == 7) {
                    uRows.add(new long[]{tKey(i), i % 17, i * 1_000_000L});
                }
            }
            for (int i = 1; i <= 9_000; i++) {
                if (i % 17 == 3) {
                    uRows.add(new long[]{tKey(i), tVal(i), i * 1_000_000L});
                }
            }
            final int total = uRows.size();
            final String[][] limitCases = {
                    {"7", formatUnionSlice(uRows, 0, Math.min(7, total))},
                    {"-7", formatUnionSlice(uRows, Math.max(0, total - 7), total)},
                    {"1_580, 1_600", formatUnionSlice(uRows, Math.min(1_580, total), Math.min(1_600, total))},
                    {"100_000", formatUnionSlice(uRows, 0, total)},
                    {"-1_000, -990", formatUnionSlice(uRows, Math.max(0, total - 1_000), Math.max(0, total - 990))}
            };
            for (String[] limitCase : limitCases) {
                assertParallelMatchesSerialInOrder(engine, compiler, context, "SELECT * FROM (" + union + ") LIMIT " + limitCase[0], limitCase[1]);
            }
            // GROUP BY k ORDER BY k with first(v) and last(v)
            final TreeMap<Integer, long[]> firstLastByK = new TreeMap<>();
            for (long[] row : uRows) {
                final int k = (int) row[0];
                final long[] fl = firstLastByK.get(k);
                if (fl == null) {
                    firstLastByK.put(k, new long[]{row[1], row[1]});
                } else {
                    fl[1] = row[1];
                }
            }
            final StringSink groupExp = new StringSink();
            groupExp.put("k\tf\tl\n");
            for (Map.Entry<Integer, long[]> entry : firstLastByK.entrySet()) {
                groupExp.put(entry.getKey()).put('\t').put(entry.getValue()[0]).put('\t').put(entry.getValue()[1]).put('\n');
            }
            assertParallelMatchesSerialInOrder(engine, compiler, context, "SELECT k, first(v) f, last(v) l FROM (" + union + ") GROUP BY k ORDER BY k", groupExp.toString());

            final List<long[]> ascV = new ArrayList<>(uRows);
            ascV.sort(Comparator.comparingLong(r -> r[1]));
            assertParallelMatchesSerialInOrder(engine, compiler, context, "SELECT * FROM (" + union + ") ORDER BY v", formatUnionSlice(ascV, 0, ascV.size()));

            final List<long[]> descV = new ArrayList<>(uRows);
            descV.sort((a, b) -> {
                final boolean aNull = a[1] == Numbers.LONG_NULL;
                final boolean bNull = b[1] == Numbers.LONG_NULL;
                if (aNull != bNull) {
                    return aNull ? 1 : -1;
                }
                return Long.compare(b[1], a[1]);
            });
            assertParallelMatchesSerialInOrder(engine, compiler, context, "SELECT * FROM (" + union + ") ORDER BY v DESC LIMIT 40", formatUnionSlice(descV, 0, Math.min(40, descV.size())));
        }, configuration, LOG));
    }

    @Test
    public void testUnionAllOfDriversAndASerialBranch() throws Exception {
        // the drivers take the batches of the branch that one thread computes as they take the morsels of a scan
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createTables(engine, context, 9_000);
            final String serial = "(SELECT k, v FROM t ORDER BY v, ts LIMIT 5_000)";
            final String scan = "SELECT k, x FROM t";
            for (String union : new String[]{scan + " UNION ALL " + serial, serial + " UNION ALL " + scan,
                    serial + " UNION ALL " + scan + " UNION ALL " + serial, serial + " UNION ALL " + serial}) {
                final String[] query = {"SELECT k, count() c, sum(v) s FROM (SELECT NULL::INT k, 0L v FROM e UNION ALL " + union + ") GROUP BY k", "Partial Group By"};
                assertOperations(compiler, context, query, 1);
                assertParallelMatchesSerial(engine, compiler, context, query[0]);
            }
            // Independent exact check on (e UNION ALL serial UNION ALL serial): e contributes 5 rows (k=NULL, v=0),
            // each serial branch contributes the first 5,000 rows of t ordered by (v ASC NULLS FIRST, ts ASC).
            final List<long[]> tSorted = new ArrayList<>(9_000);
            for (int i = 1; i <= 9_000; i++) {
                tSorted.add(new long[]{tKey(i), tVal(i), i});
            }
            tSorted.sort(Comparator.comparingLong((long[] r) -> r[1]).thenComparingLong(r -> r[2]));
            final Map<Integer, long[]> agg = new HashMap<>();
            agg.put(Numbers.INT_NULL, new long[]{5L, 0L, 1L}); // count, sum, hasNonNull
            for (int copy = 0; copy < 2; copy++) {
                for (int i = 0; i < 5_000; i++) {
                    final long[] r = tSorted.get(i);
                    final long[] st = agg.computeIfAbsent((int) r[0], ignored -> new long[3]);
                    st[0]++;
                    if (r[1] != Numbers.LONG_NULL) {
                        st[1] += r[1];
                        st[2] = 1L;
                    }
                }
            }
            final StringSink expSerialTwice = new StringSink();
            expSerialTwice.put("k\tc\ts\n");
            for (Map.Entry<Integer, long[]> entry : agg.entrySet()) {
                final long[] st = entry.getValue();
                expSerialTwice.put(entry.getKey()).put('\t').put(st[0]).put('\t')
                        .put(st[2] != 0 ? st[1] : Numbers.LONG_NULL).put('\n');
            }
            final StringSink actualSerialTwice = new StringSink();
            context.setQueryEngine(QueryEngine.BATCH);
            TestUtils.printSql(compiler, context,
                    "SELECT k, count() c, sum(v) s FROM (SELECT NULL::INT k, 0L v FROM e UNION ALL " + serial + " UNION ALL " + serial + ") GROUP BY k",
                    actualSerialTwice);
            Assert.assertEquals(sorted(expSerialTwice), sorted(actualSerialTwice));
        }, configuration, LOG));
    }

    @Test
    public void testUnionAllReadsNoBranchThatItsLimitKeepsOut() throws Exception {
        // the second branch fails while it builds its join, or in a row: neither runs when the rows of the first branch
        // satisfy the LIMIT, and both raise their error when they do not
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createTables(engine, context, 9_000);
            final String failing = "x::DOUBLE::DECIMAL(3,2) > 1::DECIMAL(3,2)";
            for (String branch : new String[]{
                    "SELECT t.v FROM t JOIN (SELECT k FROM t WHERE " + failing + ") f ON t.k = f.k",
                    "SELECT v FROM t WHERE " + failing,
                    "SELECT sum(v) FROM t WHERE " + failing + " GROUP BY k"
            }) {
                final String union = "SELECT v FROM (SELECT v FROM t WHERE v > 90 UNION ALL " + branch + ")";
                context.setQueryEngine(QueryEngine.BATCH);
                for (int i = 0; i < 5; i++) {
                    final StringSink expected = new StringSink();
                    final StringSink actual = new StringSink();
                    TestUtils.printSql(compiler, context, "SELECT v FROM t WHERE v > 90 LIMIT 40", expected);
                    TestUtils.printSql(compiler, context, union + " LIMIT 40", actual);
                    TestUtils.assertEquals(union, expected, actual);
                    try {
                        TestUtils.printSql(compiler, context, union + " LIMIT 8_000", actual);
                        Assert.fail("a value past the precision of the cast");
                    } catch (ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "[DOUBLE -> DECIMAL(3,2)]");
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testUnionsOfDrivers() throws Exception {
        assertUnions(3_000);
    }

    @Test
    public void testUnionsOfPartitionedGroups() throws Exception {
        assertUnions(PARTITIONED_ROWS);
    }

    @Test
    public void testUnionsOfDriversOverNoRows() throws Exception {
        assertUnions(0);
    }

    private static void assertParallelMatchesSerial(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        assertParallelMatchesSerial(engine, compiler, context, sql, sql);
    }

    /**
     * The rows of {@code sql} under multi-driver parallel execution equal those of single-driver serial execution
     * of {@code reference} on the same BATCH engine.
     */
    private static void assertParallelMatchesSerial(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, String sql, String reference) throws SqlException {
        final StringSink expected = new StringSink();
        engine.getBatchTestHooks().setSmallDataShared(false);
        try (SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
            serialCtx.setQueryEngine(QueryEngine.BATCH);
            TestUtils.printSql(compiler, serialCtx, reference, expected);
        } finally {
            engine.getBatchTestHooks().setSmallDataShared(true);
        }
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink actual = new StringSink();
        TestUtils.printSql(compiler, context, sql, actual);
        // a GROUP BY promises no order of its groups
        Assert.assertEquals(sql, sorted(expected), sorted(actual));
    }

    private static void assertParallelMatchesSerialInOrder(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expectedRef
    ) throws SqlException {
        final StringSink serialOut = new StringSink();
        engine.getBatchTestHooks().setSmallDataShared(false);
        try (SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
            serialCtx.setQueryEngine(QueryEngine.BATCH);
            TestUtils.printSql(compiler, serialCtx, sql, serialOut);
        } finally {
            engine.getBatchTestHooks().setSmallDataShared(true);
        }
        TestUtils.assertEquals(sql + " (serial vs oracle)", expectedRef, serialOut);
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink actual = new StringSink();
        TestUtils.printSql(compiler, context, sql, actual);
        TestUtils.assertEquals(sql, expectedRef, actual);
    }

    private static List<List<String>> buildCloseWaitsExpected() {
        final int n = 100_000;
        final long totalSum = (long) n * (n + 1L) / 2L;
        final List<List<String>> out = new ArrayList<>(6);
        // 0: sum(v) s, max(v) m
        out.add(List.of("s\tm", totalSum + "\t" + n));
        // 1: k, sum(v) s GROUP BY k ORDER BY k
        final long[] sumByK = new long[5];
        for (int x = 1; x <= n; x++) {
            sumByK[x % 5] += x;
        }
        final List<String> q1 = new ArrayList<>(6);
        q1.add("k\ts");
        for (int k = 0; k < 5; k++) {
            q1.add(k + "\t" + sumByK[k]);
        }
        out.add(q1);
        // 2: count() c FROM (SELECT DISTINCT k)
        out.add(List.of("c", "5"));
        // 3: ts, sum(v) s TIMESTAMP(ts) SAMPLE BY 10T (10ms = 10_000 micros)
        final long[] bucketSums = new long[11];
        for (int x = 1; x <= n; x++) {
            bucketSums[x / 10_000] += x;
        }
        final List<String> q3 = new ArrayList<>(12);
        q3.add("ts\ts");
        final StringSink tsSink = new StringSink();
        for (int bi = 0; bi < bucketSums.length; bi++) {
            tsSink.clear();
            MicrosTimestampDriver.INSTANCE.append(tsSink, bi * 10_000L);
            tsSink.put('\t').put(bucketSums[bi]);
            q3.add(tsSink.toString());
        }
        out.add(q3);
        // 4: count() c, sum(a.v) s FROM g a JOIN ... b ON a.v = b.v
        out.add(List.of("c\ts", n + "\t" + totalSum));
        // 5: v, k ORDER BY k, v DESC
        final List<String> q5 = new ArrayList<>(n + 1);
        q5.add("v\tk");
        for (int k = 0; k < 5; k++) {
            for (int x = n; x >= 1; x--) {
                if (x % 5 == k) {
                    q5.add(x + "\t" + k);
                }
            }
        }
        out.add(q5);
        return out;
    }

    private static int expectedLimitRowCount(long total, Long loObj, Long hiObj) throws SqlException {
        final LimitBounds.Values values = new LimitBounds.Values();
        values.of(loObj == null ? Numbers.LONG_NULL : loObj, hiObj == null ? Numbers.LONG_NULL : hiObj, true, 0);
        final long lo = values.getLo();
        final long hi = values.getHi();
        if (lo == hi) {
            return 0;
        }
        long rowLo = lo;
        long rowHi = hi;
        if (lo < 0 || hi < 0) {
            rowLo = lo < 0 ? Math.max(0L, total + lo) : lo;
            rowHi = total + hi;
        }
        rowHi = Math.min(rowHi, total);
        return rowLo >= rowHi ? 0 : (int) (rowHi - rowLo);
    }

    private static String expectedSumByK(int rows, long minSumExclusive) {
        final Map<Integer, long[]> map = new HashMap<>();
        for (int x = 1; x <= rows; x++) {
            final int k = tKey(x);
            final long[] st = map.computeIfAbsent(k, ignored -> new long[2]); // [sum, hasNonNull]
            if (x % 13 != 0) {
                st[0] += x % 101;
                st[1] = 1L;
            }
        }
        final StringSink sink = new StringSink();
        sink.put("k\ts\n");
        for (Map.Entry<Integer, long[]> entry : map.entrySet()) {
            final long[] st = entry.getValue();
            if (minSumExclusive == Long.MIN_VALUE || (st[1] != 0 && st[0] > minSumExclusive)) {
                sink.put(entry.getKey()).put('\t').put(st[1] != 0 ? st[0] : Numbers.LONG_NULL).put('\n');
            }
        }
        return sorted(sink);
    }

    private static String formatUnionSlice(List<long[]> rows, int from, int to) {
        final StringSink sink = new StringSink();
        sink.put("k\tv\tts\n");
        for (int i = from; i < to; i++) {
            final long[] r = rows.get(i);
            sink.put((int) r[0]).put('\t').put(r[1]).put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, r[2]);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static int tKey(int x) {
        return x % 11 == 0 && x <= 9_000 ? Numbers.INT_NULL : (int) ((x * 7_919L) % 40_009L);
    }

    private static long tVal(int x) {
        return x % 13 == 0 ? Numbers.LONG_NULL : x % 101;
    }

    private static void await(CountDownLatch latch) {
        Assert.assertTrue(await(latch, 30));
    }

    private static boolean await(CountDownLatch latch, int seconds) {
        try {
            return latch.await(seconds, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private static void configure() {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
    }

    private static void createTables(CairoEngine engine, SqlExecutionContext context, int rows) throws SqlException {
        // the drivers of a few rows show what those of many do
        engine.getBatchTestHooks().setSmallDataShared(true);
        // k has at most 818 NULLs, as a join of t with itself pairs each with each
        engine.execute("CREATE TABLE t AS (SELECT CASE WHEN x % 11 = 0 AND x <= 9_000 THEN NULL ELSE (x * 7_919 % 40_009)::INT END k,"
                + " CASE WHEN x % 13 = 0 THEN NULL ELSE x % 101 END v, (x % 5)::SYMBOL s, x % 17 x,"
                + " CASE WHEN x % 19 = 0 THEN NULL ELSE (x % 1_009)::VARCHAR END o, CASE WHEN x % 23 = 0 THEN NULL ELSE to_uuid(x % 307, 1) END u, (x * 1_000_000)::TIMESTAMP ts"
                + " FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
        engine.execute("CREATE TABLE d AS (SELECT (x - 1)::INT k, (x % 3)::VARCHAR w FROM long_sequence(20_000))", context);
        engine.execute("CREATE TABLE e AS (SELECT (x % 4)::VARCHAR w, x n FROM long_sequence(5))", context);
    }

    /**
     * No gather hands rows to the drivers through one thread: the only one of {@code plan}, if any, delivers the result.
     */
    private static void assertNoInnerGather(String sql, String plan) {
        Assert.assertTrue(sql + "\n" + plan, plan.lines().filter(line -> line.contains("Gather ")).count() <= 1);
        Assert.assertFalse(sql + "\n" + plan, plan.contains("\u2500Ordered Gather ") || plan.contains("\u2500Gather "));
    }

    /**
     * Asserts that the operations of {@code query} from {@code firstOperation} on run on the four drivers, and returns the
     * plan of the query, its first element.
     */
    private static String assertOperations(SqlCompiler compiler, SqlExecutionContext context, String[] query, int firstOperation) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink sink = new StringSink();
        TestUtils.printSql(compiler, context, "EXPLAIN " + query[0], sink);
        final String plan = sink.toString();
        for (int i = firstOperation; i < query.length; i++) {
            final String operation = query[i];
            Assert.assertTrue(query[0] + "\n" + plan, plan.lines()
                    .anyMatch(line -> line.matches(".*[ \u2500]" + operation + " +\\|.*\\| +4 \\|$")));
        }
        return plan;
    }

    /**
     * A wait for what never happens, which runs {@code onArm} as its driver begins to wait and {@code onClose} as another
     * one ends the wait.
     */
    private static TaskWait newWait(Runnable onArm, Runnable onClose) {
        return new TaskWait() {
            @Override
            public void arm(Runnable wake) {
                onArm.run();
            }

            @Override
            public void close() {
                onClose.run();
            }

            @Override
            public int getReason() {
                return FiberWaitCoordinator.REASON_NONE;
            }
        };
    }

    private static String sorted(StringSink rows) {
        return String.join("\n", rows.toString().lines().sorted().toList());
    }

    private static List<String> rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString().lines().toList();
    }

    /**
     * Asserts that the operations of each of {@code queries} run on the drivers and its rows match single-driver
     * serial execution plus independent plain-Java checks on representative queries.
     */
    private void assertQueries(String[][] queries, int rows) throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createTables(engine, context, rows);
            for (String[] query : queries) {
                assertOperations(compiler, context, query, 1);
                assertParallelMatchesSerial(engine, compiler, context, query[0]);
            }
            // Independent exact assertions on representative queries of each suite so a shared bug cannot hide.
            final StringSink out = new StringSink();
            context.setQueryEngine(QueryEngine.BATCH);
            if (queries == QUERIES) {
                TestUtils.printSql(compiler, context, QUERIES[0][0], out);
                Assert.assertEquals(expectedSumByK(rows, Long.MIN_VALUE), sorted(out));
                TestUtils.printSql(compiler, context, QUERIES[1][0], out);
                Assert.assertEquals(expectedSumByK(rows, 500L), sorted(out));
                TestUtils.printSql(compiler, context, QUERIES[2][0], out);
                TestUtils.assertEquals("k\ts\n", out);
            } else if (queries == SET_QUERIES) {
                final Set<Integer> unionKeys = new HashSet<>();
                for (int dk = 0; dk < 20_000; dk++) {
                    unionKeys.add(dk);
                }
                for (int x = 1; x <= rows; x++) {
                    unionKeys.add(tKey(x));
                }
                final StringSink expUnion = new StringSink();
                expUnion.put("k\n");
                for (int k : unionKeys) {
                    expUnion.put(k).put('\n');
                }
                TestUtils.printSql(compiler, context, SET_QUERIES[1][0], out);
                Assert.assertEquals(sorted(expUnion), sorted(out));
            } else if (queries == SHARED_QUERIES) {
                final Map<Integer, long[]> byK = new HashMap<>();
                for (int x = 1; x <= rows; x++) {
                    final long[] st = byK.computeIfAbsent(tKey(x), ignored -> new long[2]);
                    if (x % 13 != 0) {
                        st[0] += x % 101;
                        st[1] = 1L;
                    }
                }
                final StringSink expShared = new StringSink();
                expShared.put("k\ts\tc\tc2\n");
                for (Map.Entry<Integer, long[]> entry : byK.entrySet()) {
                    final long[] st = entry.getValue();
                    final long s = st[1] != 0 ? st[0] : Numbers.LONG_NULL;
                    final long lc = s == Numbers.LONG_NULL ? 0 : Math.min(5L, Math.max(0L, s));
                    final long rc = s == Numbers.LONG_NULL ? 0 : Math.min(5L, Math.max(0L, s - 1L));
                    expShared.put(entry.getKey()).put('\t').put(s).put('\t').put(lc).put('\t').put(rc).put('\n');
                }
                TestUtils.printSql(compiler, context, SHARED_QUERIES[0][0], out);
                Assert.assertEquals(sorted(expShared), sorted(out));
                TestUtils.printSql(compiler, context, SHARED_QUERIES[5][0], out);
                TestUtils.assertEquals("k\tn\n", out);
            } else if (queries == SERIAL_INPUT_QUERIES) {
                final long[] cnt7 = new long[7];
                final long[] sum7 = new long[7];
                for (int x = 1; x <= 20_000; x++) {
                    cnt7[x % 7]++;
                    sum7[x % 7] += x;
                }
                final StringSink expSeq = new StringSink();
                expSeq.put("k\tc\ts\n");
                for (int k = 0; k < 7; k++) {
                    expSeq.put(k).put('\t').put(cnt7[k]).put('\t').put(sum7[k]).put('\n');
                }
                TestUtils.printSql(compiler, context, SERIAL_INPUT_QUERIES[0][0], out);
                Assert.assertEquals(sorted(expSeq), sorted(out));
            }
        }, configuration, LOG));
    }

    private void assertJoins(int rows) throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createTables(engine, context, rows);
            for (String[] query : JOIN_QUERIES) {
                assertNoInnerGather(query[0], assertOperations(compiler, context, query, 1));
                assertParallelMatchesSerial(engine, compiler, context, query[0]);
            }
            for (String[] query : SEMI_JOIN_QUERIES) {
                assertNoInnerGather(query[0], assertOperations(compiler, context, query, 2));
                assertParallelMatchesSerial(engine, compiler, context, query[0], query[1]);
            }
            // Independent exact check on FULL JOIN count and SEMI/ANTI join outputs.
            final boolean[] matchedD = new boolean[20_000];
            final Map<Integer, long[]> byK = new HashMap<>();
            for (int x = 1; x <= rows; x++) {
                final int k = tKey(x);
                if (k != Numbers.INT_NULL && k < 20_000) {
                    matchedD[k] = true;
                }
                final long[] st = byK.computeIfAbsent(k, ignored -> new long[2]);
                if (x % 13 != 0) {
                    st[0] += x % 101;
                    st[1] = 1L;
                }
            }
            long unmatchedD = 0;
            for (boolean m : matchedD) {
                if (!m) {
                    unmatchedD++;
                }
            }
            final StringSink out = new StringSink();
            context.setQueryEngine(QueryEngine.BATCH);
            TestUtils.printSql(compiler, context, JOIN_QUERIES[8][0], out);
            TestUtils.assertEquals("c\n" + (rows + unmatchedD) + "\n", out);

            final StringSink expSemi = new StringSink();
            final StringSink expAnti = new StringSink();
            expSemi.put("k\ts\n");
            expAnti.put("k\ts\n");
            for (Map.Entry<Integer, long[]> entry : byK.entrySet()) {
                final int k = entry.getKey();
                final long[] st = entry.getValue();
                final boolean inDWithW1 = k != Numbers.INT_NULL && k >= 0 && k < 20_000 && k % 3 == 0;
                final StringSink target = inDWithW1 ? expSemi : expAnti;
                target.put(k).put('\t').put(st[1] != 0 ? st[0] : Numbers.LONG_NULL).put('\n');
            }
            TestUtils.printSql(compiler, context, SEMI_JOIN_QUERIES[0][0], out);
            Assert.assertEquals(sorted(expSemi), sorted(out));
            TestUtils.printSql(compiler, context, SEMI_JOIN_QUERIES[1][0], out);
            Assert.assertEquals(sorted(expAnti), sorted(out));
        }, configuration, LOG));
    }

    private void assertUnions(int rows) throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createTables(engine, context, rows);
            for (String[] query : UNION_ALL_QUERIES) {
                assertNoInnerGather(query[0], assertOperations(compiler, context, query, 1));
                assertParallelMatchesSerial(engine, compiler, context, query[0]);
            }
            // Independent exact check on UNION_ALL_QUERIES[1].
            long cnt = 0;
            long sum = 0;
            boolean hasV = false;
            int minK = Integer.MAX_VALUE;
            boolean hasK = false;
            for (int x = 1; x <= rows; x++) {
                final int k = tKey(x);
                final long v = tVal(x);
                if (v != Numbers.LONG_NULL && v < 5) {
                    cnt++;
                    sum += v;
                    hasV = true;
                    if (k != Numbers.INT_NULL) {
                        minK = Math.min(minK, k);
                        hasK = true;
                    }
                }
                cnt++;
                sum += x % 17;
                hasV = true;
                if (k != Numbers.INT_NULL) {
                    minK = Math.min(minK, k);
                    hasK = true;
                }
            }
            final StringSink expected = new StringSink();
            expected.put("c\ts\tm\n").put(cnt).put('\t')
                    .put(hasV ? sum : Numbers.LONG_NULL).put('\t')
                    .put(hasK ? minK : Numbers.INT_NULL).put('\n');
            final StringSink out = new StringSink();
            context.setQueryEngine(QueryEngine.BATCH);
            TestUtils.printSql(compiler, context, UNION_ALL_QUERIES[1][0], out);
            TestUtils.assertEquals(expected, out);
        }, configuration, LOG));
    }

    /**
     * LIMIT over groups without aggregates returns the exact expected row count, none twice, whatever its bounds.
     */
    private void assertGroupsUnderLimit(int rows) throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createTables(engine, context, rows);
            for (String groups : new String[]{
                    "SELECT DISTINCT k, s FROM t",
                    "SELECT DISTINCT s FROM t",
                    "SELECT * FROM (SELECT v FROM t UNION SELECT k FROM d WHERE k < 3_000)",
                    "SELECT * FROM (SELECT k, v FROM t EXCEPT SELECT k, k FROM d)",
                    "SELECT t.x, d.w FROM t JOIN d ON t.k = d.k GROUP BY t.x, d.w",
                    // the rows that nothing matched come after the last morsel of t
                    "SELECT t.x, d.k FROM t RIGHT JOIN d ON t.k = d.k GROUP BY t.x, d.k",
                    "SELECT d.k, t.v FROM t FULL JOIN d ON t.k = d.k AND t.v > 50 GROUP BY d.k, t.v",
                    "SELECT DISTINCT k FROM t WHERE v > 1_000"
            }) {
                final StringSink all = new StringSink();
                engine.getBatchTestHooks().setSmallDataShared(false);
                try (SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
                    serialCtx.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.printSql(compiler, serialCtx, groups, all);
                } finally {
                    engine.getBatchTestHooks().setSmallDataShared(true);
                }
                final Set<String> expected = new HashSet<>(all.toString().lines().toList());
                final long totalGroups = expected.size() - 1L;
                if (groups.equals("SELECT DISTINCT s FROM t")) {
                    Assert.assertEquals(rows == 0 ? 0L : 5L, totalGroups);
                } else if (groups.equals("SELECT DISTINCT k FROM t WHERE v > 1_000")) {
                    Assert.assertEquals(0L, totalGroups);
                }
                // null: no bound
                final Long[][] bounds = {{3L, null}, {0L, null}, {1L, 4L}, {5L, 5L}, {-3L, null}, {-5L, -2L}, {1_000_000L, null}, {2L, -1L}, {null, 7L}, {null, null}};
                final String sql = groups + " LIMIT $1, $2";
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (Long[] bound : bounds) {
                        for (int i = 0; i < 2; i++) {
                            context.getBindVariableService().setLong(i, bound[i] == null ? Numbers.LONG_NULL : bound[i]);
                        }
                        final String message = sql + " " + Arrays.toString(bound);
                        final List<String> actual = rows(batch, context);
                        Assert.assertEquals(message, 1 + expectedLimitRowCount(totalGroups, bound[0], bound[1]), actual.size());
                        Assert.assertEquals(message, actual.size(), new HashSet<>(actual).size());
                        Assert.assertTrue(message, expected.containsAll(actual));
                    }
                } finally {
                    context.getBindVariableService().clear();
                }
            }
        }, configuration, LOG));
    }

    private void assertLimitEndsInput(int workers) throws Exception {
        // the last rows of g fail their filter, and the first ones hold every group: a driver that holds as many groups as
        // the LIMIT takes ends the input for all of them, long before those rows
        configure();
        final TestWorkerPool pool = new TestWorkerPool(workers, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE g AS (SELECT (x % 5)::INT k, x v FROM long_sequence(100_000))", context);
            context.setQueryEngine(QueryEngine.BATCH);
            final String input = "FROM g WHERE (v::DOUBLE / 1_000)::DECIMAL(3,1) >= 0::DECIMAL(3,1)";
            for (String groups : new String[]{
                    "SELECT DISTINCT k " + input,
                    "SELECT k " + input + " GROUP BY k",
                    "SELECT k + 1 n FROM (SELECT DISTINCT k " + input + ")",
                    "SELECT * FROM (SELECT k " + input + " UNION SELECT k " + input + ")",
                    "SELECT * FROM (SELECT k " + input + " INTERSECT SELECT k FROM g)",
                    "SELECT DISTINCT k FROM (SELECT * FROM g LIMIT 200_000) WHERE (v::DOUBLE / 1_000)::DECIMAL(3,1) >= 0::DECIMAL(3,1)"
            }) {
                for (int run = 0; run < 3; run++) {
                    for (String limit : new String[]{"5", "1", "0", "2, 4"}) {
                        final String sql = groups + " LIMIT " + limit;
                        final StringSink rows = new StringSink();
                        TestUtils.printSql(compiler, context, sql, rows);
                        final int count = limit.equals("2, 4") ? 2 : Integer.parseInt(limit);
                        Assert.assertEquals(sql + "\n" + rows, count + 1, rows.toString().lines().distinct().count());
                        Assert.assertEquals(sql + "\n" + rows, count + 1, rows.toString().lines().count());
                    }
                    // more groups than there are, or the last ones, need the whole input
                    for (String limit : new String[]{"6", "-2", "3, 6"}) {
                        try {
                            TestUtils.printSql(compiler, context, groups + " LIMIT " + limit, new StringSink());
                            Assert.fail(groups + " LIMIT " + limit + " reads a value past the precision of the cast");
                        } catch (ImplicitCastException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "[DOUBLE -> DECIMAL(3,1)]");
                        }
                    }
                }
            }
            // an aggregate needs every row of its groups
            try {
                TestUtils.printSql(compiler, context, "SELECT k, count() " + input + " GROUP BY k LIMIT 1", new StringSink());
                Assert.fail("an aggregate reads the whole input");
            } catch (ImplicitCastException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "[DOUBLE -> DECIMAL(3,1)]");
            }
        }, configuration, LOG));
    }

    /**
     * A shared window stream or costly stage directly in a segment or inside a UNION ALL branch must prevent late
     * driver opening (for shared windows) and propagate costly-row detection without corrupting results.
     */
    @Test(timeout = 60_000)
    public void testUnionAllWithWindowAndCostlyBranch() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE w1 AS (
                        SELECT x, (x % 5)::INT k, 'v' || (x % 17) s, timestamp_sequence('2024-01-01', 1_000_000L) ts
                        FROM long_sequence(70_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            engine.execute("""
                    CREATE TABLE w2 AS (
                        SELECT x, (x % 5)::INT k, 'v' || (x % 13) s, timestamp_sequence('2024-01-01', 1_000_000L) ts
                        FROM long_sequence(70_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            final String directWindowLimit = "SELECT x, sum(x) OVER (PARTITION BY k ORDER BY ts) sw FROM w1 LIMIT 20";
            final String unionWindowLimit = """
                    SELECT x, sw FROM (
                        SELECT x, sum(x) OVER (PARTITION BY k ORDER BY ts) sw FROM w1
                        UNION ALL
                        SELECT x, sum(x) OVER (PARTITION BY k ORDER BY ts) sw FROM w2
                    ) LIMIT 40
                    """;
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink directPlan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + directWindowLimit, directPlan);
                Assert.assertTrue(directPlan.toString(), directPlan.toString().lines().anyMatch(line -> line.contains("Window") && line.endsWith(" 4 |")));
                final StringSink unionPlan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + unionWindowLimit, unionPlan);
                Assert.assertTrue(unionPlan.toString(), unionPlan.toString().lines().anyMatch(line -> line.contains("Window") && line.endsWith(" 4 |")));
                TestUtils.assertContains(unionPlan, "Union All");
            } finally {
                context.setQueryEngine(previousEngine);
            }
            final String[] queries = {
                    // Direct LIMIT (no ORDER BY) hits plannedDelivery.isBrief() -> WindowStream.canOpenLate() == false
                    directWindowLimit,
                    // Direct LIMIT over UNION ALL hits UnionInput.canOpenDriversLate() -> WindowStream.canOpenLate() == false
                    unionWindowLimit,
                    // Ordered shared window stream with LIMIT
                    "SELECT x, sum(x) OVER (PARTITION BY k ORDER BY ts) sw FROM w1 ORDER BY x LIMIT 20",
                    // Ordered shared window stream inside a UNION ALL branch
                    """
                    SELECT x, sw FROM (
                        SELECT x, sum(x) OVER (PARTITION BY k ORDER BY ts) sw FROM w1
                        UNION ALL
                        SELECT x, sum(x) OVER (PARTITION BY k ORDER BY ts) sw FROM w2
                    ) ORDER BY x, sw LIMIT 40
                    """,
                    // Costly regex stage directly and inside a UNION ALL branch (UnionInput.hasCostlyRows())
                    "SELECT x FROM w1 WHERE s ~ '^v1[0-9]$' ORDER BY x LIMIT 25",
                    """
                    SELECT x FROM (
                        SELECT x FROM w1 WHERE s ~ '^v1[0-9]$'
                        UNION ALL
                        SELECT x FROM w2 WHERE s ~ '^v1[0-9]$'
                    ) ORDER BY x LIMIT 50
                    """
            };
            final String[] expected = new String[queries.length];
            final long[] runSum = new long[5];
            final StringSink exp20 = new StringSink();
            final StringSink exp40 = new StringSink();
            final StringSink expDup40 = new StringSink();
            exp20.put("x\tsw\n");
            exp40.put("x\tsw\n");
            expDup40.put("x\tsw\n");
            for (int x = 1; x <= 40; x++) {
                runSum[x % 5] += x;
                final double sw = runSum[x % 5];
                exp40.put(x).put('\t').put(sw).put('\n');
                if (x <= 20) {
                    exp20.put(x).put('\t').put(sw).put('\n');
                    expDup40.put(x).put('\t').put(sw).put('\n');
                    expDup40.put(x).put('\t').put(sw).put('\n');
                }
            }
            expected[0] = exp20.toString();
            expected[1] = exp40.toString();
            expected[2] = expected[0];
            expected[3] = expDup40.toString();

            final StringSink expRegex1 = new StringSink();
            expRegex1.put("x\n");
            for (int x = 1, cnt = 0; cnt < 25; x++) {
                if (x % 17 >= 10) {
                    expRegex1.put(x).put('\n');
                    cnt++;
                }
            }
            expected[4] = expRegex1.toString();

            final List<Integer> regexUnion = new ArrayList<>();
            for (int x = 1; x <= 200; x++) {
                if (x % 17 >= 10) {
                    regexUnion.add(x);
                }
                if (x % 13 >= 10) {
                    regexUnion.add(x);
                }
            }
            regexUnion.sort(Integer::compareTo);
            final StringSink expRegexUnion = new StringSink();
            expRegexUnion.put("x\n");
            for (int i = 0; i < 50; i++) {
                expRegexUnion.put(regexUnion.get(i)).put('\n');
            }
            expected[5] = expRegexUnion.toString();

            context.setQueryEngine(QueryEngine.BATCH);
            try {
                for (int i = 0; i < queries.length; i++) {
                    final StringSink actual = new StringSink();
                    TestUtils.printSql(compiler, context, queries[i], actual);
                    TestUtils.assertEquals(queries[i], expected[i], actual);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    /**
     * Both OrderedGather and ReadyGather park drivers once enough rows are queued for a downstream LIMIT, still
     * delivering exact rows across repeated executions.
     */
    @Test(timeout = 60_000)
    public void testGatherParksHeadDriverAtEnoughRows() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE gp AS (SELECT x, (x % 97)::INT k, 'row_' || x s FROM long_sequence(100_000))", context);
            // Costly regex filter + setSmallDataShared(true) opens all 4 drivers in parallel so both gathers park drivers at enoughRows.
            final String orderedSql = "SELECT x, s FROM gp WHERE s ~ '^row_[0-9]+$' LIMIT 5";
            final String readySql = "SELECT x, count() c FROM gp WHERE s ~ '^row_[0-9]+$' GROUP BY x LIMIT 5";
            final String orderedExpected = """
                    x\ts
                    1\trow_1
                    2\trow_2
                    3\trow_3
                    4\trow_4
                    5\trow_5
                    """;
            final QueryEngine previousEngine = context.getQueryEngine();
            engine.getBatchTestHooks().setSmallDataShared(true);
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink orderedPlan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + orderedSql, orderedPlan);
                TestUtils.assertContains(orderedPlan, "Ordered Gather");
                Assert.assertTrue(orderedPlan.toString(), orderedPlan.toString().lines().anyMatch(line -> line.contains("Table Scan") && line.endsWith(" 4 |")));

                final StringSink readyPlan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + readySql, readyPlan);
                // Limit directly consumes unordered 4-worker Group By through ReadyGather (no Ordered Gather)
                TestUtils.assertNotContains(readyPlan, "Ordered Gather");
                Assert.assertTrue(readyPlan.toString(), readyPlan.toString().lines().anyMatch(line -> line.contains("Limit") && line.endsWith(" 1 |")));
                Assert.assertTrue(readyPlan.toString(), readyPlan.toString().lines().anyMatch(line -> line.contains("Group By") && line.endsWith(" 4 |")));

                try (
                        RecordCursorFactory orderedFactory = compiler.compile(orderedSql, context).getRecordCursorFactory();
                        RecordCursorFactory readyFactory = compiler.compile(readySql, context).getRecordCursorFactory()
                ) {
                    for (int i = 0; i < 3; i++) {
                        TestUtils.assertEquals(orderedSql, orderedExpected, String.join("\n", rows(orderedFactory, context)) + "\n");
                        final List<String> readyRows = rows(readyFactory, context);
                        Assert.assertEquals(readySql, 6, readyRows.size());
                        for (int r = 1; r < readyRows.size(); r++) {
                            Assert.assertTrue(readyRows.get(r), readyRows.get(r).endsWith("\t1"));
                        }
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        }, configuration, LOG));
    }

    /**
     * When a non-head OrderedGather driver charges grown output bytes via {@code tryChargeAhead} and then returns
     * {@code PUBLISH_HOLDS_PAGES} because {@code willPark && driver.hasPages()}, it must refund those ahead bytes so
     * {@code QueryBudget} and {@code OrderedGather.release()} under {@code -ea} observe zero leaked storage.
     */
    @Test(timeout = 60_000)
    public void testOrderedGatherRefundsAheadBytesWhenNonHeadWillParkHoldingPages() throws Exception {
        configure();
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32 * 1024 * 1024);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        final AtomicLong nonHeadBatchRows = new AtomicLong();
        final CountDownLatch nonHeadSeen = new CountDownLatch(1);
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean canReadAhead() {
                return true;
            }

            @Override
            public boolean onGet(Record rec, int count) {
                final long x = rec.getLong(0);
                if (x > 2_048) {
                    if (nonHeadBatchRows.incrementAndGet() >= 2_048) {
                        nonHeadSeen.countDown();
                    }
                } else if (x == 1) {
                    try {
                        nonHeadSeen.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return true;
            }
        });
        try {
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute(
                        "CREATE TABLE pq_gather AS ("
                                + "SELECT x, timestamp_sequence(0, 86_400_000L) ts FROM long_sequence(16_384)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute("ALTER TABLE pq_gather CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                // Wide computed VARCHAR grows output batch bytes well past the initial slot reservation (grown > 0)
                // while Parquet decoding holds pages (driver.hasPages() == true) and LIMIT 5 triggers willPark == true.
                final String sql = "SELECT x, ('pad_' || lpad(x::STRING, 256, 'x'))::VARCHAR big_s "
                        + "FROM pq_gather WHERE test_latched_counter() LIMIT 5";
                final StringSink expected = new StringSink();
                expected.put("x\tbig_s\n");
                final String pad255 = "x".repeat(255);
                for (int x = 1; x <= 5; x++) {
                    expected.put(x).put("\tpad_").put(pad255).put(x).put('\n');
                }
                final QueryEngine previousEngine = context.getQueryEngine();
                nonHeadSeen.countDown();

                engine.getBatchTestHooks().setSmallDataShared(true);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int iter = 0; iter < 3; iter++) {
                        final CountDownLatch iterLatch = new CountDownLatch(1);
                        nonHeadBatchRows.set(0);
                        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                            @Override
                            public boolean canReadAhead() {
                                return true;
                            }

                            @Override
                            public boolean onGet(Record rec, int count) {
                                final long x = rec.getLong(0);
                                if (x > 2_048) {
                                    if (nonHeadBatchRows.incrementAndGet() >= 2_048) {
                                        iterLatch.countDown();
                                    }
                                } else if (x == 1) {
                                    try {
                                        iterLatch.await(5, TimeUnit.SECONDS);
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                    }
                                }
                                return true;
                            }
                        });
                        final String actual = String.join("\n", rows(factory, context)) + "\n";
                        TestUtils.assertEquals("iter=" + iter, expected.toString(), actual);
                        final MemoryTracker tracker = context.getMemoryTracker();
                        if (tracker != null) {
                            Assert.assertEquals("iter=" + iter + " leaked tracked bytes", 0L, tracker.getUsed());
                        }
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                    engine.getBatchTestHooks().setSmallDataShared(false);
                }
            }, configuration, LOG));
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        }
    }

    @Test
    public void testNativeCallsFailureClassificationAndDirectPanic() throws Exception {
        configure();
        assertMemoryLeak(() -> {
            // Query error: non-critical, no context prefix, no defect, preserves query position.
            try {
                NativeKernelTestHooks.fail(NativeKernelTestHooks.FAIL_QUERY, 17);
                Assert.fail("expected query failure");
            } catch (CairoException e) {
                Assert.assertFalse(e.isCritical());
                Assert.assertFalse(e.isKernelDefect());
                Assert.assertFalse(e.isOutOfMemory());
                Assert.assertEquals(17, e.getPosition());
                TestUtils.assertEquals("test query failure", e.getFlyweightMessage());
            }

            // Invalid argument: critical kernel defect, includes context prefix and query position.
            try {
                NativeKernelTestHooks.fail(NativeKernelTestHooks.FAIL_INVALID, 23);
                Assert.fail("expected invalid failure");
            } catch (CairoException e) {
                Assert.assertTrue(e.isCritical());
                Assert.assertTrue(e.isKernelDefect());
                Assert.assertFalse(e.isOutOfMemory());
                Assert.assertEquals(23, e.getPosition());
                TestUtils.assertEquals("native test: test invalid failure", e.getFlyweightMessage());
            }

            // Out of memory: non-critical OOM with context prefix.
            try {
                NativeKernelTestHooks.fail(NativeKernelTestHooks.FAIL_OOM, 31);
                Assert.fail("expected OOM failure");
            } catch (CairoException e) {
                Assert.assertFalse(e.isCritical());
                Assert.assertFalse(e.isKernelDefect());
                Assert.assertTrue(e.isOutOfMemory());
                Assert.assertEquals(31, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "native test:");
            }

            // Direct Rust panic across FFM: caught by boundary::read, surfaces as critical kernel defect.
            try {
                NativeKernelTestHooks.fail(NativeKernelTestHooks.FAIL_PANIC, 0);
                Assert.fail("expected caught panic failure");
            } catch (CairoException e) {
                Assert.assertTrue(e.isCritical());
                Assert.assertTrue(e.isKernelDefect());
                Assert.assertFalse(e.isOutOfMemory());
                TestUtils.assertEquals("native test: panicked: test kernel panic", e.getFlyweightMessage());
            }

            // Subsequent SQL execution succeeds with zero leaks after the caught panic.
            execute("CREATE TABLE tp AS (SELECT x, (x % 5)::INT k FROM long_sequence(1_000))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertQuery("SELECT k, count() c FROM tp GROUP BY k ORDER BY k")
                        .noRandomAccess()
                        .returns("""
                                k\tc
                                0\t200
                                1\t200
                                2\t200
                                3\t200
                                4\t200
                                """);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test(timeout = 60_000)
    public void testCaughtPanicInStreamedWindowFailsWithoutHang() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE wp AS (SELECT x v, (x % 8)::INT k FROM long_sequence(100_000))", context);
            final String sql = "SELECT k, v, row_number() OVER (PARTITION BY k) r FROM wp";
            final QueryEngine previousEngine = context.getQueryEngine();
            final List<String> expected = new ArrayList<>(100_001);
            expected.add("k\tv\tr");
            final int[] rnByK = new int[8];
            for (int x = 1; x <= 100_000; x++) {
                final int k = x % 8;
                expected.add(k + "\t" + x + "\t" + (++rnByK[k]));
            }
            engine.getBatchTestHooks().setSmallDataShared(true);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                NativeKernelTestHooks.armPanic("native window:run_turn", 0);
                try {
                    rows(factory, context);
                    Assert.fail("expected caught panic in WindowStream::run_turn");
                } catch (CairoException e) {
                    Assert.assertTrue("expected critical exception", e.isCritical());
                    Assert.assertTrue("expected kernel defect", e.isKernelDefect());
                    TestUtils.assertContains(e.getFlyweightMessage(), "injected test panic at native window:run_turn");
                    Assert.assertTrue("expected run_turn panic to fire", NativeKernelTestHooks.isPanicTriggered());
                } finally {
                    NativeKernelTestHooks.disarmPanic();
                }
                // Reused factory must rebuild cleanly and return exact rows with zero leaks.
                Assert.assertEquals(expected, rows(factory, context));
                Assert.assertEquals(expected, rows(factory, context));
            } finally {
                NativeKernelTestHooks.disarmPanic();
                context.setQueryEngine(previousEngine);
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        }, configuration, LOG));
    }

    @Test(timeout = 60_000)
    public void testCaughtPanicBehindLimitDestroysNativeStateAndReusedFactorySucceeds() throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE lp AS (SELECT x, (x % 17)::INT v FROM long_sequence(100_000))", context);
            final String sql = "SELECT x, v + 1 y FROM lp WHERE test_latched_counter() LIMIT 5";
            TestLatchedCounterFunctionFactory.reset(null);
            final QueryEngine previousEngine = context.getQueryEngine();
            final List<String> expected = List.of("x\ty", "1\t2", "2\t3", "3\t4", "4\t5", "5\t6");
            final Thread owner = Thread.currentThread();
            final Object arrivals = new Object();
            final AtomicLong lowest = new AtomicLong(Long.MAX_VALUE);
            final AtomicBoolean isHeld = new AtomicBoolean();
            final AtomicBoolean isInjecting = new AtomicBoolean();
            final CountDownLatch release = new CountDownLatch(1);
            // Install callback BEFORE compile so TestLatchedCounterFunctionFactory reports canReadAhead() = true
            // during compilation; toggle `isInjecting` off for warm-up and reuse passes.
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (!isInjecting.get() || release.getCount() == 0) {
                        return true;
                    }
                    final long x = rec.getLong(0);
                    boolean isHolder = false;
                    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                    synchronized (arrivals) {
                        lowest.accumulateAndGet(x, Math::min);
                        arrivals.notifyAll();
                        while (!isHeld.get() && !isHolder) {
                            isHolder = Thread.currentThread() != owner && x > lowest.get();
                            if (isHolder) {
                                isHeld.set(true);
                                arrivals.notifyAll();
                            } else {
                                final long remainingNanos = deadline - System.nanoTime();
                                if (remainingNanos <= 0) {
                                    throw new AssertionError(
                                            "timed out waiting for behind-limit driver [x=" + x
                                                    + ", lowest=" + lowest.get()
                                                    + ", isOwner=" + (Thread.currentThread() == owner) + ']'
                                    );
                                }
                                final long waitMillis = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
                                try {
                                    arrivals.wait(waitMillis);
                                } catch (InterruptedException e) {
                                    throw new AssertionError(e);
                                }
                            }
                        }
                    }
                    if (isHolder) {
                        await(release);
                        NativeKernelTestHooks.armPanic("native expression", 0);
                        return true;
                    }
                    return true;
                }
            });
            engine.getBatchTestHooks().setSmallDataShared(true);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final long compiledMem = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                // Warm up the compiled factory so ExecutionMemory keeps native state across executions.
                Assert.assertEquals(expected, rows(factory, context));
                final long warmMem = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                Assert.assertTrue(
                        "expected warm-up to keep native state above compiled baseline [compiled="
                                + compiledMem + ", warm=" + warmMem + ']',
                        warmMem > compiledMem
                );

                isInjecting.set(true);
                engine.getBatchTestHooks().setStopWaitObserver(release::countDown);

                final List<String> first = rows(factory, context);
                Assert.assertEquals(expected, first);
                Assert.assertEquals(0, release.getCount());
                Assert.assertTrue("expected native panic behind LIMIT to fire", NativeKernelTestHooks.isPanicTriggered());
                // Half-changed native state from the caught panic must be destroyed before the factory closes.
                Assert.assertEquals(
                        "expected kept native state to drop to compiled baseline after behind-LIMIT panic",
                        compiledMem,
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT)
                );
                isInjecting.set(false);
                NativeKernelTestHooks.disarmPanic();
                engine.getBatchTestHooks().setStopWaitObserver(null);
                // Reused factory rebuilds native state cleanly and returns exact rows.
                Assert.assertEquals(expected, rows(factory, context));
                Assert.assertTrue(
                        "expected reused factory to keep native state again",
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) > compiledMem
                );
                Assert.assertEquals(expected, rows(factory, context));
            } finally {
                release.countDown();
                NativeKernelTestHooks.disarmPanic();
                TestLatchedCounterFunctionFactory.reset(null);
                engine.getBatchTestHooks().setStopWaitObserver(null);
                context.setQueryEngine(previousEngine);
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        }, configuration, LOG));
    }

    /**
     * Runs {@code sql} while one driver waits for what never happens, in the claim of the serial input with
     * {@code isClaim}, in its morsel otherwise: another driver, which reads every group before it goes on, ends the input,
     * and the query returns without the driver that waits.
     */
    private void assertLimitEndsWaitingDriver(String sql, boolean isClaim) throws Exception {
        configure();
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE g AS (SELECT (x % 5)::INT k, x v FROM long_sequence(100_000))", context);
            final AtomicBoolean isReading = new AtomicBoolean();
            final AtomicBoolean isWaiting = new AtomicBoolean();
            final CountDownLatch waits = new CountDownLatch(1);
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (waits.getCount() == 0) {
                        return true;
                    }
                    if (!isReading.compareAndSet(false, true)) {
                        // the other drivers go on to the next morsel, which one of them waits in
                        return false;
                    }
                    try {
                        return waits.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
            });
            engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                if (stage == -1 && pipeline instanceof BatchPipeline == isClaim && isReading.get() && isWaiting.compareAndSet(false, true)) {
                    sink.accept(newWait(waits::countDown, () -> {
                    }));
                    throw QueryPendingException.INSTANCE;
                }
            });
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                // the header and the groups
                final List<String> expected = List.of("0", "1", "2", "3", "4", "k");
                Assert.assertEquals(expected, rows(factory, context).stream().sorted().toList());
                Assert.assertTrue(isWaiting.get());
                // the factory runs again, without a wait
                Assert.assertEquals(expected, rows(factory, context).stream().sorted().toList());
            } finally {
                engine.getBatchTestHooks().setPendingInjection(null);
                TestLatchedCounterFunctionFactory.reset(null);
            }
        }, configuration, LOG));
    }
}
