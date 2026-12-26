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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.join.HashJoinLightRecordCursorFactory;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.CancelAfterChecksCircuitBreaker;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * INNER joins whose serial plan may switch the input it hashes: those of a left input that tells its
 * row count as it opens, such as an unfiltered table, and a right one that does not, such as a table
 * under a WHERE or a time range. The serial light hash join hashes the right input until it holds more
 * than 8 rows per row of the left one, and then hashes the left one instead. The parallel hash join
 * does not switch, so such a join, and the joins after it, keep the serial plan, which reads few rows
 * of a large right input under a LIMIT and holds few of them in memory. Every other join of two table
 * scans keeps the parallel one.
 * <p>
 * m holds 3 rows, id, k and v from 1 to 3, so the serial join switches once the filter keeps a 25th row of s. s
 * holds 27 rows, id and v x and k x % 9 + 1, and its rows 1, 2, 9, 10, 11, 18, 19, 20 and 27 match a
 * row of m. e holds 4 rows, id, k and v from 1 to 4.
 */
public class AsyncHashJoinTrialBuildTest extends AbstractCairoTest {
    private static final long HOUR_MICROS = 3_600_000_000L;
    private static final long JANUARY_1_2024 = 1_704_067_200_000_000L;
    private static final String JOIN = "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k";
    // Joins that may switch and whose filter keeps every row of s, so that they return the rows of S_ORDER
    // over the tables of createTables(), and follow what the tables hold later.
    private static final String[] MAY_SWITCH = {
            // a WHERE of a constant, a bind variable, a sub-query, a regex and a LIKE
            JOIN + " WHERE s.v > 0",
            JOIN + " WHERE s.v > :lo",
            JOIN + " WHERE s.v >= (SELECT min(v) FROM e)",
            JOIN + " WHERE s.vc ~ 'v[0-9]+'",
            JOIN + " WHERE s.vc LIKE 'v%'",
            // a time range of a constant, a bind variable, now(), a sub-query, and one beside a filter
            JOIN + " WHERE s.ts >= '2024-01-01'",
            JOIN + " WHERE s.ts >= :from",
            JOIN + " WHERE s.ts < now()",
            JOIN + " WHERE s.ts >= (SELECT min(ts) FROM e)",
            JOIN + " WHERE s.ts >= '2024-01-01' AND s.v > 0",
            // an ON condition over s alone, and two keys on one column of m, which filter s by s.k = s.k2
            JOIN + " AND s.v > 0",
            JOIN + " AND s.k2 = m.k",
            // keys of other types, and of two columns
            "SELECT m.id, s.id FROM m JOIN s ON s.sym = m.sym WHERE s.v > 0",
            "SELECT m.id, s.id FROM m JOIN s ON s.vk = m.vk WHERE s.v > 0",
            JOIN + " AND s.sym = m.sym WHERE s.v > 0",
            // a LEFT join whose WHERE drops the rows without a match, which joins as an INNER one
            "SELECT m.id, s.id FROM m LEFT JOIN s ON s.k = m.k WHERE s.v > 0",
            // the filter in a view, a sub-query, a CTE and over the join
            "SELECT m.id, s.id FROM m JOIN s_view s ON s.k = m.k",
            "SELECT m.id, s.id FROM m JOIN (SELECT id, k FROM s WHERE v > 0) s ON s.k = m.k",
            "WITH l AS (SELECT * FROM m), r AS (SELECT * FROM s WHERE v > 0) SELECT l.id, r.id FROM l JOIN r ON r.k = l.k",
            "SELECT id, id1 FROM (SELECT m.id, s.id id1, s.v FROM m JOIN s ON s.k = m.k) WHERE v > 0",
            // m as a view and under an ORDER BY that its scan delivers
            "SELECT m.id, s.id FROM m_view m JOIN s ON s.k = m.k WHERE s.v > 0",
            "SELECT m.id, s.id FROM (SELECT * FROM m ORDER BY ts) m JOIN s ON s.k = m.k WHERE s.v > 0",
            // a condition on no column, which passes every row of m or none, and one beside a time range of s
            "SELECT m.id, s.id FROM (SELECT * FROM m WHERE :gate = 1) m JOIN s ON s.k = m.k WHERE s.v > 0",
            "SELECT m.id, s.id FROM m JOIN (SELECT * FROM s WHERE ts >= '2024-01-01' AND :gate = 1) s ON s.k = m.k",
    };
    // As MAY_SWITCH, over files and a materialized view, which hold the rows of createTables() whatever
    // becomes of the tables.
    private static final String[] MAY_SWITCH_OVER_COPIES = {
            "SELECT m.id, s.id FROM read_parquet('m.parquet') m JOIN s ON s.k = m.k WHERE s.v > 0",
            "SELECT m.id, s.id FROM m JOIN read_parquet('s.parquet') s ON s.k = m.k WHERE s.v > 0",
            // a policy that expires no row, which the read of the view applies as a filter
            "SELECT m.id, s.id FROM m JOIN s_expiring s ON s.k = m.k",
    };
    // Joins that may switch and return other rows.
    private static final String[] MAY_SWITCH_TO_OTHER_ROWS = {
            // filters that keep no row
            JOIN + " WHERE s.v = NULL",
            JOIN + " WHERE s.v > :none",
            JOIN + " WHERE s.ts >= :none_ts",
            JOIN + " WHERE s.ts > '2030'",
            // a condition over both tables that reads s alone, once s.k stands for m.k
            JOIN + " WHERE s.v > m.k",
            // a table joined with itself, and a large left table with a small filtered right one, which the
            // row counts of the compile alone would hash
            "SELECT a.id, b.id FROM s a JOIN s b ON a.k = b.k WHERE b.v > 0",
            "SELECT s.id, m.id FROM s JOIN m ON m.k = s.k WHERE m.v > 0",
            "SELECT s.id, m.id FROM s JOIN m ON m.k = s.k WHERE m.ts >= '2024-01-01'",
    };
    // Joins that cannot switch, of scans that carry no filter: the parallel join runs them whether the
    // parallel filter is on or off.
    private static final String[] NEVER_SWITCH = {
            // both inputs tell their row counts
            JOIN,
            "SELECT s.id, m.id FROM s JOIN m ON m.k = s.k",
            "SELECT m.id, x.n FROM m JOIN (SELECT id n, k j FROM s) x ON x.j = m.k",
            "SELECT m.id, s.id FROM m_view m JOIN s ON s.k = m.k",
            "SELECT m.id, s.id FROM m JOIN (s TIMESTAMP(ts)) s ON s.k = m.k",
            "SELECT m.id, s.id FROM m JOIN (SELECT * FROM s ORDER BY ts) s ON s.k = m.k",
            "SELECT a.id, b.id FROM s a JOIN s b ON a.k = b.k",
            // a condition over a column of each table
            JOIN + " WHERE m.v < s.v",
            // the left table has a time range, whatever the right one has
            JOIN + " WHERE m.ts >= '2024-01-01'",
            JOIN + " WHERE m.ts >= '2024-01-01' AND s.ts >= '2024-01-01'",
            JOIN + " WHERE m.ts >= :from AND s.ts >= '2024-01-01'",
            JOIN + " WHERE m.ts < now() AND s.ts >= '2024-01-01'",
            JOIN + " WHERE m.ts >= (SELECT min(ts) FROM e) AND s.ts >= '2024-01-01'",
            // LEFT joins hash the right input
            "SELECT m.id, s.id FROM m LEFT JOIN s ON s.k = m.k",
            "SELECT m.id, s.id FROM m LEFT JOIN (SELECT * FROM s WHERE ts >= '2024-01-01T03') s ON s.k = m.k",
            // conditions that hold for every row
            JOIN + " WHERE true",
            JOIN + " WHERE 1 = 1",
            JOIN + " WHERE s.v > 0 OR true",
            // a condition on no column, over the whole right table
            "SELECT m.id, s.id FROM m JOIN (SELECT * FROM s WHERE :gate = 1) s ON s.k = m.k",
    };
    // As NEVER_SWITCH, over files and a materialized view.
    private static final String[] NEVER_SWITCH_OVER_COPIES = {
            "SELECT m.id, s.id FROM read_parquet('m.parquet') m JOIN s ON s.k = m.k",
            "SELECT m.id, s.id FROM m JOIN read_parquet('s.parquet') s ON s.k = m.k",
            "SELECT m.id, s.id FROM m JOIN s_copy s ON s.k = m.k",
    };
    // Joins that cannot switch and steal a filter of an input, which has to run in parallel.
    private static final String[] NEVER_SWITCH_FILTERED = {
            // the left table has a WHERE, whatever the right one has
            JOIN + " WHERE m.v > 0",
            JOIN + " WHERE m.v > 0 AND s.v > 0",
            JOIN + " WHERE m.v > 0 AND s.ts >= '2024-01-01'",
            JOIN + " WHERE m.v > :lo AND s.v > 0",
            JOIN + " WHERE m.ts >= '2024-01-01' AND s.v > 0",
            JOIN + " WHERE m.ts >= :from AND s.v > :lo",
            "SELECT m.id, s.id FROM (SELECT * FROM (SELECT * FROM m WHERE v > 0) WHERE :gate = 1) m JOIN s ON s.k = m.k WHERE s.v > 0",
            // the left table has a time range under a condition on no column, which tells 0 rows when it is false
            "SELECT m.id, s.id FROM (SELECT * FROM m WHERE ts >= '2024-01-01' AND :gate = 1) m JOIN s ON s.k = m.k WHERE s.v > 0",
            // a condition on the key, which both tables get
            JOIN + " WHERE m.k = 2",
            // LEFT joins
            "SELECT m.id, s.id FROM m LEFT JOIN (SELECT * FROM s WHERE v > 3) s ON s.k = m.k",
            "SELECT m.id, s.id FROM m LEFT JOIN s ON s.k = m.k AND s.v > 3",
            // a consumer that reads the rows in m's order, and a table without row ids
            "SELECT m.ts, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > 0 ORDER BY m.ts",
            "SELECT m.id, s.id, e.id FROM m JOIN s ON s.k = m.k ASOF JOIN e WHERE s.v > 0",
            "SELECT m.id, s.id FROM '*!*m' m JOIN s ON s.k = m.k WHERE s.v > 0",
    };
    // the rows of s past its third, in m order: s hashed, newest row first in each chain, and m streamed
    private static final String M_ORDER_PAST_3 = """
            id\tid1
            1\t27
            1\t18
            1\t9
            2\t19
            2\t10
            3\t20
            3\t11
            """;
    // the 9 rows of s that match a row of m, in s order: m hashed and s streamed
    private static final String S_ORDER = """
            id\tid1
            2\t1
            3\t2
            1\t9
            2\t10
            3\t11
            1\t18
            2\t19
            3\t20
            1\t27
            """;

    @Override
    @Before
    public void setUp() {
        super.setUp();
        inputRoot = root;
        sqlExecutionContext.setParallelHashJoinEnabled(true);
        sqlExecutionContext.setParallelReadParquetEnabled(true);
        bind(1, 0, JANUARY_1_2024);
    }

    @After
    public void restoreContext() {
        sqlExecutionContext.restoreToDefaultPageFrameSizes();
        TestLatchedCounterFunctionFactory.reset(null);
        bindVariableService.clear();
    }

    @Test
    public void testDecisionHoldsAsTablesChange() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createCopies();
            final ObjList<CachedQuery> cached = new ObjList<>();
            try {
                for (String[] queries : new String[][]{MAY_SWITCH, MAY_SWITCH_OVER_COPIES, MAY_SWITCH_TO_OTHER_ROWS}) {
                    for (String sql : queries) {
                        cached.add(new CachedQuery(sql, false, queries == MAY_SWITCH));
                    }
                }
                for (String[] queries : new String[][]{NEVER_SWITCH, NEVER_SWITCH_OVER_COPIES, NEVER_SWITCH_FILTERED}) {
                    for (String sql : queries) {
                        cached.add(new CachedQuery(sql, true, false));
                    }
                }
                // 3 rows of m make the serial join switch at the 25th row of s
                assertExecutions(cached, 3, 27);
                execute("TRUNCATE TABLE s");
                assertExecutions(cached, 3, 0);
                insertS("s", 1, 1);
                assertExecutions(cached, 3, 1);
                insertS("s", 2, 24);
                assertExecutions(cached, 3, 24);
                insertS("s", 25, 25);
                assertExecutions(cached, 3, 25);
                insertS("s", 26, 60);
                assertExecutions(cached, 3, 60);
                // 8 rows of m make it switch at the 65th
                insertM(4, 8);
                assertExecutions(cached, 8, 60);
                insertS("s", 61, 65);
                assertExecutions(cached, 8, 65);
                execute("ALTER TABLE s CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
                assertExecutions(cached, 8, 65);
                execute("TRUNCATE TABLE m");
                assertExecutions(cached, 0, 65);
                insertM(1, 1);
                assertExecutions(cached, 1, 65);
            } finally {
                Misc.freeObjList(cached);
            }
        });
    }

    @Test
    public void testFailuresOfASwitchingJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Frames of one row, so that the failing row's frame fails alone.
            sqlExecutionContext.changePageFrameSizes(1, 1);
            for (boolean isParallelFilter : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelFilterEnabled(isParallelFilter);
                // The cast overflows at the row of s that :lo names: the 5th row fails while the join hashes
                // s, and the 26th once it hashed m instead.
                final String cast = JOIN + " WHERE (CASE WHEN s.v = :lo THEN 1_000_000 ELSE 1 END)::DECIMAL(4,0) > 0::DECIMAL(4,0)";
                try (RecordCursorFactory factory = serialFactory(cast)) {
                    for (long row : new long[]{5, 26}) {
                        bind(1, row, JANUARY_1_2024);
                        final String expected = ordinaryError(cast);
                        TestUtils.assertContains(expected, "inconvertible value: 1000000 [INT -> DECIMAL(4,0)]");
                        Assert.assertEquals(cast, expected, error(factory));
                        Assert.assertEquals(cast, row == 26, isSwitched(factory));
                        Assert.assertEquals(0, engine.getBusyReaderCount());
                    }
                    bind(1, 0, JANUARY_1_2024);
                    assertRows(factory, S_ORDER);
                }
                // A pattern that does not parse fails as the cursor opens.
                final String regex = JOIN + " WHERE s.vc ~ :pattern";
                bindVariableService.setStr("pattern", "v.*");
                try (RecordCursorFactory factory = serialFactory(regex)) {
                    bindVariableService.setStr("pattern", "v[");
                    final String expected = ordinaryError(regex);
                    TestUtils.assertContains(expected, "Unclosed character class");
                    Assert.assertEquals(regex, expected, error(factory));
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    bindVariableService.setStr("pattern", "v.*");
                    assertRows(factory, S_ORDER);
                }
                try (RecordCursorFactory factory = serialFactory(JOIN + " WHERE s.v > 0")) {
                    // A cancellation at each check of the query, and then past the last one.
                    final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
                    long checks = 0;
                    try {
                        while (true) {
                            final CancelAfterChecksCircuitBreaker breaker = new CancelAfterChecksCircuitBreaker(engine, checks);
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                            final String error = error(factory);
                            Assert.assertEquals(0, engine.getBusyReaderCount());
                            if (error == null) {
                                Assert.assertFalse(breaker.isTripped());
                                break;
                            }
                            Assert.assertTrue(breaker.isTripped());
                            TestUtils.assertContains(error, "cancelled by user");
                            checks++;
                        }
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    }
                    // the serial join checks once per row of s it reads, and once per row of m it hashes
                    Assert.assertTrue("checks: " + checks, checks >= 27);
                    assertRows(factory, S_ORDER);
                    // Memory limits from 4 bytes up, until one admits the hash of the 3 rows of m.
                    final int failures = assertMemoryLimitSweep(
                            ordinary(JOIN + " WHERE s.v > 0", sqlExecutionContext),
                            limit -> setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit),
                            () -> result(factory, sqlExecutionContext),
                            null,
                            () -> Assert.assertEquals(0, engine.getBusyReaderCount())
                    );
                    Assert.assertTrue(failures > 0);
                    assertRows(factory, S_ORDER);
                }
            }
        });
    }

    @Test
    public void testGuardedReadMaySwitch() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The planner guards the filter on s, which only a row of e without a match passes when :from is NULL:
            // such an execution reads s whole, which tells its 27 rows, so the serial join hashes m from the
            // start, and any other reads its time range, which does not, so the join switches.
            final String sql = "SELECT m.id, s.id, e.id FROM m JOIN s ON s.k = m.k RIGHT JOIN e ON e.k = m.k WHERE s.ts >= :from";
            assertOrdinaryPlan(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = serialFactory(sql)) {
                final HashJoinLightRecordCursorFactory join = findAll(factory, sqlExecutionContext, HashJoinLightRecordCursorFactory.class).getLast();
                for (int run = 0; run < 2; run++) {
                    bind(1, 0, Numbers.LONG_NULL);
                    assertRows(factory, """
                            id\tid1\tid2
                            null\tnull\t4
                            """);
                    Assert.assertTrue(join.isMasterHashed());
                    Assert.assertFalse(join.isMasterHashedInstead());
                    bind(1, 0, JANUARY_1_2024);
                    // the rows of S_ORDER, each with the row of e of m's key
                    assertRows(factory, """
                            id\tid1\tid2
                            2\t1\t2
                            3\t2\t3
                            1\t9\t1
                            2\t10\t2
                            3\t11\t3
                            1\t18\t1
                            2\t19\t2
                            3\t20\t3
                            1\t27\t1
                            """);
                    Assert.assertTrue(join.isMasterHashedInstead());
                }
            }
            // The same of m, beside a filtered s: when :from is NULL, the execution reads m whole, which tells
            // its 3 rows, so the join switches, and any other reads its time range, so the join hashes s.
            final String leftSql = "SELECT m.id, s.id, e.id FROM m JOIN (SELECT * FROM s WHERE v > 0) s ON s.k = m.k RIGHT JOIN e ON e.k = m.k WHERE m.ts >= :from";
            assertOrdinaryPlan(leftSql, sqlExecutionContext);
            try (RecordCursorFactory factory = serialFactory(leftSql)) {
                final HashJoinLightRecordCursorFactory join = findAll(factory, sqlExecutionContext, HashJoinLightRecordCursorFactory.class).getLast();
                for (int run = 0; run < 2; run++) {
                    bind(1, 0, Numbers.LONG_NULL);
                    assertRows(factory, """
                            id\tid1\tid2
                            null\tnull\t4
                            """);
                    Assert.assertTrue(join.isMasterHashedInstead());
                    bind(1, 0, JANUARY_1_2024);
                    // the 9 pairs in m order, the newest row of s first, each with the row of e of m's key
                    assertRows(factory, """
                            id\tid1\tid2
                            1\t27\t1
                            1\t18\t1
                            1\t9\t1
                            2\t19\t2
                            2\t10\t2
                            2\t1\t2
                            3\t20\t3
                            3\t11\t3
                            3\t2\t3
                            """);
                    Assert.assertFalse(join.isMasterHashed());
                }
            }
        });
    }

    @Test
    public void testJoinsThatCannotSwitchStayParallel() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createCopies();
            createStorageTables();
            assertInEveryMode(isParallelFilter -> {
                for (String[] queries : new String[][]{NEVER_SWITCH, NEVER_SWITCH_OVER_COPIES, NEVER_SWITCH_FILTERED}) {
                    // the operator steals parallel filters alone
                    if (isParallelFilter || queries != NEVER_SWITCH_FILTERED) {
                        for (String sql : queries) {
                            assertParallelHashJoin(sql, sqlExecutionContext);
                        }
                    }
                }
                for (String s : new String[]{"s_flat", "s_wal", "s_parquet", "s_late", "s_indexed"}) {
                    assertParallelHashJoin("SELECT m.id, s.id FROM m JOIN " + s + " s ON s.k = m.k", sqlExecutionContext);
                    if (isParallelFilter) {
                        assertParallelHashJoin("SELECT m.id, s.id FROM m JOIN " + s + " s ON s.k = m.k WHERE m.v > 0 AND s.v > 0", sqlExecutionContext);
                    }
                }
                assertQuery(JOIN + " WHERE false")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("Empty table")
                        .returns("id\tid1\n");
            });
        });
    }

    @Test
    public void testJoinsThatMaySwitchKeepTheSerialPlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createCopies();
            createStorageTables();
            assertInEveryMode(isParallelFilter -> {
                for (String[] queries : new String[][]{MAY_SWITCH, MAY_SWITCH_OVER_COPIES}) {
                    for (String sql : queries) {
                        assertOrdinaryPlan(sql, sqlExecutionContext);
                        assertSwitchingJoin(sql, S_ORDER);
                    }
                }
                for (String sql : MAY_SWITCH_TO_OTHER_ROWS) {
                    assertOrdinaryPlan(sql, sqlExecutionContext);
                    assertQuery(sql).noLeakCheck().assertsPlanContaining("Hash Join Light");
                }
                // 24 rows of s, 8 per row of m, stay hashed
                bind(1, 3, JANUARY_1_2024);
                assertOrdinaryPlan(JOIN + " WHERE s.v > :lo", sqlExecutionContext);
                assertQuery(JOIN + " WHERE s.v > :lo").noLeakCheck().noRandomAccess().returns(M_ORDER_PAST_3);
                bind(1, 0, JANUARY_1_2024);
                for (String s : new String[]{"s_flat", "s_wal", "s_parquet", "s_late", "s_indexed"}) {
                    final String join = "SELECT m.id, s.id FROM m JOIN " + s + " s ON s.k = m.k WHERE ";
                    // rows of s_late older than its column v hold NULL in it
                    for (String filter : new String[]{"s.v > 0 OR s.v IS NULL", "s.vc LIKE 'v%'"}) {
                        assertOrdinaryPlan(join + filter, sqlExecutionContext);
                        assertSwitchingJoin(join + filter, S_ORDER);
                    }
                }
                // an equality on an indexed symbol reads the index, which the parallel join never reads
                final String indexed = "SELECT m.id, s.id FROM m JOIN s_indexed s ON s.k = m.k WHERE s.sym = 'k1'";
                assertOrdinaryPlan(indexed, sqlExecutionContext);
                assertQuery(indexed).noLeakCheck().noRandomAccess().withPlanContaining("Index forward scan on: sym").returns("""
                        id\tid1
                        1\t27
                        1\t18
                        1\t9
                        """);
            });
        });
    }

    @Test
    public void testSmallTableReadsFewRowsOfTheLargeOne() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE b AS (SELECT x::INT id, (x % 9 + 1)::INT k, x v FROM long_sequence(200_000))");
            sqlExecutionContext.changePageFrameSizes(100, 100);
            // The join hashes m at the 25th row of b, and the 10th row gives the fourth joined one, so the first
            // frame of b serves the LIMIT.
            final String sql = "SELECT m.id, b.id FROM m JOIN (SELECT * FROM b WHERE test_latched_counter()) b ON b.k = m.k LIMIT 4";
            assertOrdinaryPlan(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = serialFactory(sql)) {
                TestLatchedCounterFunctionFactory.reset(null);
                assertRows(factory, """
                        id\tid1
                        2\t1
                        3\t2
                        1\t9
                        2\t10
                        """);
                final int evaluations = TestLatchedCounterFunctionFactory.getCount();
                Assert.assertTrue("evaluations: " + evaluations, evaluations >= 25 && evaluations <= 1_000);
            }
        });
    }

    @Test
    public void testStarsKeepOrLoseTheOperatorWhole() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The first join may switch, so the operator runs neither join: it reads page frames as its left
            // input, which no join serves.
            final String serial = "SELECT m.id, s.id, e.id FROM m JOIN s ON s.k = m.k JOIN e ON e.k = m.k WHERE s.ts >= '2024-01-01'";
            assertOrdinaryPlan(serial, sqlExecutionContext);
            assertQuery(serial).noLeakCheck().assertsPlan("""
                    SelectedRecord
                        Hash Join Light
                          condition: e.k=m.k
                            Hash Join Light
                              condition: s.k=m.k
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: m
                                Hash
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: s
                                          intervals: [("2024-01-01T00:00:00.000000Z","MAX")]
                            Hash
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: e
                    """);
            // Only the first join can switch: a later one has a join as its left input, which has no row ids.
            final String laterRange = "SELECT m.id, s.id, e.id FROM m JOIN s ON s.k = m.k JOIN e ON e.k = m.k WHERE e.ts >= '2024-01-01'";
            assertParallelHashJoin(laterRange, sqlExecutionContext);
            assertQuery(laterRange).noLeakCheck().assertsPlan("""
                    SelectedRecord
                        Async Hash Join workers: 1
                          stages: 2
                            Probe
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: m
                            Build
                              joinType: inner
                              condition: s.k=m.k
                              inputSwap: when the left input is smaller
                              buildPayload: copied when the probe is large enough
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: s
                            Build
                              joinType: inner
                              condition: e.k=m.k
                              buildPayload: copied when the probe is large enough
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: e
                                      intervals: [("2024-01-01T00:00:00.000000Z","MAX")]
                    """);
            final String afterLeft = "SELECT m.id, s.id, e.id FROM m LEFT JOIN e ON e.k = m.k JOIN s ON s.k = m.k WHERE s.ts >= '2024-01-01'";
            assertParallelHashJoin(afterLeft, sqlExecutionContext);
            assertQuery(afterLeft).noLeakCheck().assertsPlan("""
                    SelectedRecord
                        Async Hash Join workers: 1
                          stages: 2
                            Probe
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: m
                            Build
                              joinType: left outer
                              condition: e.k=m.k
                              buildPayload: copied when the probe is large enough
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: e
                            Build
                              joinType: inner
                              condition: s.k=m.k
                              buildPayload: copied when the probe is large enough
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: s
                                      intervals: [("2024-01-01T00:00:00.000000Z","MAX")]
                    """);
            // A chain, whose second join keys on s: the operator runs the first join alone, or none.
            final String chain = "SELECT m.id, s.id, e.id FROM m JOIN s ON s.k = m.k JOIN e ON e.v = s.v";
            final String chainPlan = assertParallelHashJoin(chain, sqlExecutionContext);
            TestUtils.assertContains(chainPlan, "stages: 1");
            TestUtils.assertContains(chainPlan, "Hash Join Light");
            final String filteredChain = chain + " WHERE s.id > 0";
            assertOrdinaryPlan(filteredChain, sqlExecutionContext);
            assertQuery(filteredChain).noLeakCheck().noRandomAccess().returns("""
                    id\tid1\tid2
                    2\t1\t1
                    3\t2\t2
                    """);
        });
    }

    @Test
    public void testStaleJoinCompilesAsBefore() throws Exception {
        assertMemoryLeak(() -> {
            final String sql = JOIN + " WHERE s.v > 0";
            for (String table : new String[]{"m", "s"}) {
                for (String ddl : new String[]{
                        "ALTER TABLE " + table + " ADD COLUMN extra INT",
                        "ALTER TABLE " + table + " DROP COLUMN sym",
                        "RENAME TABLE " + table + " TO x",
                        "DROP TABLE " + table,
                }) {
                    createTables();
                    try (RecordCursorFactory factory = serialFactory(sql)) {
                        final String ordinaryError;
                        sqlExecutionContext.setParallelHashJoinEnabled(false);
                        try (RecordCursorFactory ordinary = select(sql)) {
                            execute(ddl);
                            ordinaryError = error(ordinary);
                        } finally {
                            sqlExecutionContext.setParallelHashJoinEnabled(true);
                        }
                        Assert.assertNotNull(ddl, ordinaryError);
                        Assert.assertEquals(ddl, ordinaryError, error(factory));
                        Assert.assertEquals(0, engine.getBusyReaderCount());
                    }
                    if (ddl.startsWith("ALTER")) {
                        assertOrdinaryPlan(sql, sqlExecutionContext);
                        assertSwitchingJoin(sql, S_ORDER);
                    } else {
                        assertException(sql, table.equals("m") ? 23 : 30, "table does not exist [table=" + table + "]");
                    }
                    execute("DROP ALL");
                }
            }
        });
    }

    @Test
    public void testSwitchingJoinInSqlContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String join = "SELECT m.id, s.id id1, s.ts FROM m JOIN s ON s.k = m.k WHERE s.v > 0";
            // As a sub-query and a CTE, on either side of other joins, under a GROUP BY that does not fuse, a
            // window function, sorts, LIMITs and in set operations, the join keeps the serial plan.
            for (String sql : new String[]{
                    "SELECT id, id1 FROM (" + join + ") WHERE id1 > id",
                    "WITH j AS (" + join + ") SELECT j.id, j.id1 FROM j WHERE j.id1 % 2 = 1",
                    "SELECT j.id, j.id1, e.v FROM (" + join + ") j JOIN e ON e.k = j.id",
                    "SELECT e.v, j.id, j.id1 FROM e JOIN (" + join + ") j ON e.k = j.id",
                    "SELECT j.id, j.id1, e.v FROM (" + join + ") j LEFT JOIN e ON e.k = j.id1",
                    "SELECT e.v, j.id, j.id1 FROM e LEFT JOIN (" + join + ") j ON e.k = j.id",
                    "SELECT j.id, j.id1, e.v FROM (" + join + ") j RIGHT JOIN e ON e.k = j.id",
                    "SELECT e.v, j.id, j.id1 FROM e RIGHT JOIN (" + join + ") j ON e.k = j.id1",
                    "SELECT j.id, j.id1, e.v FROM (" + join + ") j FULL JOIN e ON e.k = j.id1",
                    "SELECT e.v, j.id, j.id1 FROM e FULL JOIN (" + join + ") j ON e.k = j.id1",
                    "SELECT j.id, j.id1, e.v FROM (" + join + ") j CROSS JOIN e",
                    "SELECT e.v, j.id, j.id1 FROM e CROSS JOIN (" + join + ") j",
                    "SELECT id, string_agg(id1::STRING, ',') ids FROM (" + join + ") ORDER BY id",
                    "SELECT ts, string_agg(id1::STRING, ',') ids FROM ((" + join + " ORDER BY ts) TIMESTAMP(ts)) SAMPLE BY 6h",
                    "SELECT * FROM (" + join + ") LATEST ON ts PARTITION BY id",
                    "SELECT id, id1, sum(id1) OVER (PARTITION BY id ORDER BY ts) s FROM (" + join + ")",
                    join + " ORDER BY s.id DESC",
                    join + " ORDER BY m.id, s.id LIMIT 3",
                    join + " UNION ALL " + join,
                    "(" + join + " UNION " + join + ") ORDER BY id1",
                    join + " EXCEPT " + JOIN.replace(" FROM", ", s.ts FROM") + " WHERE s.v > 9",
                    join + " INTERSECT " + JOIN.replace(" FROM", ", s.ts FROM") + " WHERE s.v > 9",
            }) {
                assertOrdinaryPlan(sql, sqlExecutionContext);
                assertQuery(sql).noLeakCheck().assertsPlanContaining("Hash Join Light");
            }
            // The rows that a LIMIT keeps, counts, and aggregates that read the rows in the join's order. A LIMIT from
            // the end counts the rows of the join first, so it alone tells its size.
            assertSwitchingJoin(JOIN + " WHERE s.v > 0 LIMIT 4", """
                    id\tid1
                    2\t1
                    3\t2
                    1\t9
                    2\t10
                    """);
            assertSwitchingJoin(JOIN + " WHERE s.v > 0 LIMIT -4", """
                    id\tid1
                    1\t18
                    2\t19
                    3\t20
                    1\t27
                    """, true);
            assertSwitchingJoin(JOIN + " WHERE s.v > 0 LIMIT 2, 5", """
                    id\tid1
                    1\t9
                    2\t10
                    3\t11
                    """);
            assertQuery("SELECT id, string_agg(id1::STRING, ',') ids FROM (" + join + ") ORDER BY id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tids
                            1\t9,18,27
                            2\t1,10,19
                            3\t2,11,20
                            """);
            assertQuery("SELECT id1, row_number() OVER () n FROM (" + join + ") LIMIT 3")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light")
                    .withPlanNotContaining("Hash Join workers:")
                    .returns("""
                            id1\tn
                            1\t1
                            2\t2
                            9\t3
                            """);
            // A LATERAL join, which decorrelates into the join.
            assertSwitchingJoin("SELECT m.id, l.id id1 FROM m JOIN LATERAL (SELECT s.id FROM s WHERE s.k = m.k AND s.v > 0) l", S_ORDER);
            // A GROUP BY and a count(*) that fuse with the join never ran the operator, and still fuse.
            final String count = "SELECT count(*) FROM m JOIN s ON s.k = m.k WHERE s.v > 0";
            for (boolean isFused : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(isFused);
                assertQuery(count)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(isFused ? "Hash Join Group By" : "Hash Join Light")
                        .withPlanNotContaining("Hash Join workers:")
                        .returns("count\n9\n");
                assertQuery("SELECT m.id, count(*) c, sum(s.v) v FROM m JOIN s ON s.k = m.k WHERE s.v > 0 ORDER BY m.id")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining(isFused ? "Hash Join Group By" : "Hash Join Light")
                        .withPlanNotContaining("Hash Join workers:")
                        .returns("""
                                id\tc\tv
                                1\t3\t54
                                2\t3\t30
                                3\t3\t33
                                """);
            }
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(true);
            // An ASOF join reads the order of the join on either side of it, which fixes the input the join
            // streams, so the join cannot switch and stays parallel.
            for (String sql : new String[]{
                    "SELECT m.id, s.id, e.id FROM m JOIN s ON s.k = m.k ASOF JOIN e WHERE s.v > 0",
                    "SELECT e.id, j.id, j.id1 FROM e ASOF JOIN ((SELECT m.ts, m.id, s.id id1 FROM m JOIN s ON s.k = m.k WHERE s.v > 0) TIMESTAMP(ts)) j",
            }) {
                TestUtils.assertContains(assertParallelHashJoin(sql, sqlExecutionContext), "AsOf Join");
            }
            // EXPLAIN, as text and as JSON.
            assertQuery(JOIN + " WHERE s.ts >= '2024-01-01'").noLeakCheck().assertsPlan("""
                    SelectedRecord
                        Hash Join Light
                          condition: s.k=m.k
                            PageFrame
                                Row forward scan
                                Frame forward scan on: m
                            Hash
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: s
                                      intervals: [("2024-01-01T00:00:00.000000Z","MAX")]
                    """);
            final String json = "EXPLAIN (FORMAT JSON) " + JOIN + " WHERE s.v > 0";
            printSql(json, sink);
            TestUtils.assertContains(sink, "\"Node Type\": \"Hash Join Light\"");
            Assert.assertFalse(sink.toString(), sink.toString().contains("\"Node Type\": \"Async Hash Join\""));
        });
    }

    // Executes every query over m of mRows rows and s of sRows rows, with the gate open, shut and NULL, and asserts
    // the rows of a serial compile of the moment, in order, and that the joins that may switch did once s
    // held more than 8 rows per row of m.
    private static void assertExecutions(ObjList<CachedQuery> queries, int mRows, int sRows) throws Exception {
        for (long gate : new long[]{1, 0, Numbers.LONG_NULL}) {
            bind(gate, 0, JANUARY_1_2024);
            for (int i = 0, n = queries.size(); i < n; i++) {
                final CachedQuery query = queries.getQuick(i);
                final boolean isGated = query.sql.contains(":gate");
                if (gate != 1 && !isGated) {
                    continue;
                }
                final String label = query.sql + ", rows of m: " + mRows + ", of s: " + sRows + ", gate: " + gate;
                final String expected = ordinary(query.sql, sqlExecutionContext);
                Assert.assertEquals(label, expected, query.execute());
                if (query.isKeepingEveryRow) {
                    Assert.assertEquals(label, gate == 1 && mRows > 0 && sRows > 8 * mRows, isSwitched(query.factory));
                }
            }
        }
    }

    // Runs the check with the JIT on and off, the parallel filter on and off, and page frames of the default size
    // and of one row.
    private static void assertInEveryMode(ModeCheck check) throws Exception {
        for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
            sqlExecutionContext.setJitMode(jitMode);
            for (boolean isParallelFilter : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelFilterEnabled(isParallelFilter);
                check.run(isParallelFilter);
                sqlExecutionContext.changePageFrameSizes(1, 1);
                check.run(isParallelFilter);
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        }
    }

    private static void assertRows(RecordCursorFactory factory, String expected) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
        }
    }

    // Binds the variables that the queries read: the gate, open at 1, the value that s.v exceeds, or that a row
    // fails at, and the start of a time range. The variables of filters that keep no row stay NULL.
    private static void bind(long gate, long lo, long from) {
        try {
            bindVariableService.clear();
            bindVariableService.setLong("gate", gate);
            bindVariableService.setLong("lo", lo);
            bindVariableService.setTimestamp("from", from);
            bindVariableService.setLong("none", Numbers.LONG_NULL);
            bindVariableService.setTimestamp("none_ts", Numbers.LONG_NULL);
        } catch (SqlException e) {
            throw new AssertionError(e);
        }
    }

    // The rows of m and s in files, and those of s in two materialized views, the second of which expires no row by
    // its policy.
    private static void createCopies() throws Exception {
        for (String table : new String[]{"m", "s"}) {
            // one partition, which the file holds
            execute("CREATE TABLE " + table + "_file AS (SELECT * FROM " + table + ")");
            encodeTable(table + "_file", table + ".parquet");
        }
        execute("CREATE TABLE s_base (id INT, k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO s_base SELECT id, k, v, ts FROM s");
        drainWalQueue();
        // each hour holds one row
        execute("CREATE MATERIALIZED VIEW s_copy AS (SELECT ts, id, k, sum(v) v FROM s_base SAMPLE BY 1h)");
        execute("CREATE MATERIALIZED VIEW s_expiring AS (SELECT * FROM s_base) EXPIRE ROWS WHEN v < 1");
        drainWalAndMatViewQueues();
    }

    // s in other storage: non-partitioned, a WAL table with rows out of order, in Parquet, with v added after its
    // first 13 rows, and with an indexed symbol.
    private static void createStorageTables() throws Exception {
        final String columns = "id INT, k INT, k2 INT, v LONG, sym SYMBOL, vk VARCHAR, vc VARCHAR, ts TIMESTAMP";
        execute("CREATE TABLE s_flat (" + columns + ")");
        insertS("s_flat", 1, 27);
        execute("CREATE TABLE s_wal (" + columns + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
        insertS("s_wal", 15, 27);
        insertS("s_wal", 1, 14);
        drainWalQueue();
        execute("CREATE TABLE s_parquet (" + columns + ") TIMESTAMP(ts) PARTITION BY DAY");
        insertS("s_parquet", 1, 27);
        execute("ALTER TABLE s_parquet CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
        execute("CREATE TABLE s_late (" + columns + ") TIMESTAMP(ts) PARTITION BY DAY");
        insertS("s_late", 1, 13);
        execute("ALTER TABLE s_late DROP COLUMN v");
        execute("ALTER TABLE s_late ADD COLUMN v LONG");
        insertS("s_late", 14, 27);
        execute("CREATE TABLE s_indexed (" + columns.replace("SYMBOL", "SYMBOL INDEX") + ") TIMESTAMP(ts) PARTITION BY DAY");
        insertS("s_indexed", 1, 27);
    }

    private static void createTables() throws Exception {
        execute("CREATE TABLE m (id INT, k INT, v LONG, sym SYMBOL, vk VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        insertM(1, 3);
        execute("CREATE TABLE s (id INT, k INT, k2 INT, v LONG, sym SYMBOL, vk VARCHAR, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        insertS("s", 1, 27);
        execute("CREATE TABLE e (id INT, k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO e SELECT x::INT, x::INT, x, timestamp_sequence('2024-01-01', 3_600_000_000) FROM long_sequence(4)");
        execute("CREATE VIEW m_view AS (SELECT * FROM m)");
        execute("CREATE VIEW s_view AS (SELECT * FROM s WHERE v > 0)");
    }

    // The message and position of the failure that reading every row of the factory ends with, null for none.
    private static String error(RecordCursorFactory factory) {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
            return null;
        } catch (CairoException | ImplicitCastException | SqlException | TableReferenceOutOfDateException e) {
            final FlyweightMessageContainer failure = (FlyweightMessageContainer) e;
            return failure.getPosition() + ": " + failure.getFlyweightMessage();
        }
    }

    // Appends the rows of m whose x runs from lo to hi, an hour apart.
    private static void insertM(int lo, int hi) throws Exception {
        execute("INSERT INTO m SELECT x::INT, x::INT, x, 'k' || x, 'k' || x, " + timestamp() + " FROM " + sequence(lo, hi));
    }

    // Appends the rows of s, or of the table that stands for it, whose x runs from lo to hi, an hour apart.
    private static void insertS(String table, int lo, int hi) throws Exception {
        execute("INSERT INTO " + table + " (id, k, k2, v, sym, vk, vc, ts) SELECT x::INT, (x % 9 + 1)::INT, (x % 9 + 1)::INT, x, 'k' || (x % 9 + 1), 'k' || (x % 9 + 1), 'v' || x, "
                + timestamp() + " FROM " + sequence(lo, hi));
    }

    // Whether a serial light hash join of the factory hashed its left input instead of the right one in its last
    // execution.
    private static boolean isSwitched(RecordCursorFactory factory) {
        final ObjList<HashJoinLightRecordCursorFactory> joins = findAll(factory, sqlExecutionContext, HashJoinLightRecordCursorFactory.class);
        for (int i = 0, n = joins.size(); i < n; i++) {
            if (joins.getQuick(i).isMasterHashedInstead()) {
                return true;
            }
        }
        return false;
    }

    // The error of the query with the parallel join off, see error().
    private static String ordinaryError(String sql) throws SqlException {
        sqlExecutionContext.setParallelHashJoinEnabled(false);
        try (RecordCursorFactory factory = select(sql)) {
            return error(factory);
        } finally {
            sqlExecutionContext.setParallelHashJoinEnabled(true);
        }
    }

    private static String sequence(int lo, int hi) {
        return "(SELECT x + " + (lo - 1) + " x FROM long_sequence(" + (hi - lo + 1) + "))";
    }

    // Compiles the query with the parallel join on, and asserts that no join of it runs in parallel.
    private static RecordCursorFactory serialFactory(String sql) throws SqlException {
        final RecordCursorFactory factory = select(sql);
        try {
            Assert.assertEquals(sql, 0, findAll(factory, sqlExecutionContext).size());
            return factory;
        } catch (Throwable th) {
            factory.close();
            throw th;
        }
    }

    private static String timestamp() {
        return "'2024-01-01'::TIMESTAMP + (x - 1) * " + HOUR_MICROS;
    }

    private void assertSwitchingJoin(String sql, String expected) throws Exception {
        assertSwitchingJoin(sql, expected, false);
    }

    // Asserts that the query returns the rows, in order, through the serial light hash join, which switched.
    private void assertSwitchingJoin(String sql, String expected, boolean isSized) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize(isSized)
                .withPlanContaining("Hash Join Light")
                .withPlanNotContaining("Hash Join workers:")
                .returns(expected);
        try (RecordCursorFactory factory = serialFactory(sql)) {
            assertRows(factory, expected);
            Assert.assertTrue(sql, isSwitched(factory));
        }
    }

    @FunctionalInterface
    private interface ModeCheck {
        void run(boolean isParallelFilter) throws Exception;
    }

    // A compiled query that stays as the tables change, as a server's query cache keeps it.
    private static final class CachedQuery implements QuietCloseable {
        // Whether the query's join may switch, and keeps every row that s holds.
        private final boolean isKeepingEveryRow;
        private final boolean isParallel;
        private final String sql;
        private RecordCursorFactory factory;

        private CachedQuery(String sql, boolean isParallel, boolean isKeepingEveryRow) throws SqlException {
            this.sql = sql;
            this.isParallel = isParallel;
            this.isKeepingEveryRow = isKeepingEveryRow;
            compile();
        }

        @Override
        public void close() {
            factory = Misc.free(factory);
        }

        private void compile() throws SqlException {
            factory = select(sql);
            Assert.assertEquals(sql, isParallel ? 1 : 0, findAll(factory, sqlExecutionContext).size());
        }

        // The query's result; a server compiles a query again once it is stale.
        private String execute() throws SqlException {
            try {
                return result(factory, sqlExecutionContext);
            } catch (TableReferenceOutOfDateException e) {
                close();
                compile();
                return result(factory, sqlExecutionContext);
            }
        }
    }
}
