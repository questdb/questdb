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

package io.questdb.test.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.join.HashJoinLightRecordCursorFactory;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TableFunctionTestUtils;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Where only the master of a light INNER hash join tells its size, the join hashes the slave until it holds more than 8
 * times the rows the master reported, and then hashes the master and probes it with the rows it read of the slave, by
 * their row ids, before it reads the slave on, so that it reads each input once. A master that cannot tell its size
 * stays streamed. m holds 3 rows with keys 1, 2 and 3, so the join hashes m once the slave keeps a 25th row; s holds 27
 * rows, id and v x and key x % 9 + 1, and its rows 1, 2, 9, 10, 11, 18, 19, 20 and 27 match a row of m.
 * {@code counted(x)} returns {@code x} and counts its evaluations, which a serial filter makes once per row it reads,
 * and throws at the evaluation {@link #failAt} names. {@code counted_key(k)} returns {@code k} and counts its
 * evaluations, which the join makes once per row it hashes or probes with when it reads its join key.
 */
public class HashJoinLightTrialBuildTest extends AbstractCairoTest {
    private static final String FILTERED_MASTER = "SELECT s.id, m.id FROM s JOIN m ON s.k = m.k WHERE counted(s.v) > ";
    private static final String FILTERED_SLAVE = "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE counted(s.v) > ";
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
    // the 9 rows of s that match a row of m, in s order, joined with m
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
    // as S_ORDER, with the s column first
    private static final String S_ORDER_S_FIRST = """
            id\tid1
            1\t2
            2\t3
            9\t1
            10\t2
            11\t3
            18\t1
            19\t2
            20\t3
            27\t1
            """;
    private static final AtomicLong evaluationCount = new AtomicLong();
    private static final AtomicLong keyReadCount = new AtomicLong();
    private static volatile long failAt = -1;

    @Override
    @Before
    public void setUp() {
        // The tests pin the plans of the serial join factories, which the parallel hash join, on by
        // default, would replace; the AsyncHashJoin tests cover the parallel join.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_ENABLED, "false");
        super.setUp();
    }

    @Test
    public void testBuildDecidedBeforeSizeAndSkip() throws Exception {
        assertWithCounted(() -> {
            try (RecordCursorFactory factory = select(FILTERED_SLAVE + "0")) {
                final HashJoinLightRecordCursorFactory join = lightJoin(factory);
                final RecordCursor.Counter counter = new RecordCursor.Counter();
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(9, counter.get());
                    Assert.assertTrue(join.isMasterHashed());
                    // the build read 25 rows of s before it hashed m, and the count read the other 2
                    Assert.assertEquals(27, evaluationCount.get());
                }
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    counter.set(5);
                    cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
                    Assert.assertEquals(0, counter.get());
                    Assert.assertTrue(join.isMasterHashed());
                    TestUtils.assertCursor("""
                            id\tid1
                            1\t18
                            2\t19
                            3\t20
                            1\t27
                            """, cursor, factory.getMetadata(), true, sink);
                    Assert.assertEquals(27, evaluationCount.get());
                }
            }
        });
    }

    @Test
    public void testFailureBeforeAndAfterSwitch() throws Exception {
        assertWithCounted(() -> {
            try (RecordCursorFactory factory = select(FILTERED_SLAVE + "0")) {
                final HashJoinLightRecordCursorFactory join = lightJoin(factory);
                // the query's own cursor closes the cursors under it when a read fails, so the rewind reads the
                // projection under it
                final RecordCursorFactory projection = factory.getBaseFactory();
                // the build reads 25 rows of s and then hashes m: the third and the 25th row fail while the join hashes
                // s, and the 26th and 27th once it probes m with the rows of s past the 25 it read
                for (long failure : new long[]{3, 25, 26, 27}) {
                    try (RecordCursor cursor = projection.getCursor(sqlExecutionContext)) {
                        evaluationCount.set(0);
                        failAt = failure;
                        assertFailure(cursor);
                        Assert.assertEquals("failure at " + failure, failure > 25, join.isMasterHashed());
                        // a rewind builds the hash again from the first row of s, or keeps the hash of m and reads s
                        // again from its first row, and returns the rows in the order of an uninterrupted read
                        failAt = -1;
                        evaluationCount.set(0);
                        cursor.toTop();
                        TestUtils.assertCursor(S_ORDER, cursor, projection.getMetadata(), true, sink);
                        Assert.assertTrue(join.isMasterHashed());
                        Assert.assertEquals(27, evaluationCount.get());
                    }
                }
                assertJoin(factory, S_ORDER, true, 27);
            }
        });
    }

    @Test
    public void testHashesKnownMasterOfFarLargerFilteredSlave() throws Exception {
        assertWithCounted(() -> {
            // the shape of issue #8062: o reports its 2 rows, and the filter keeps 19 of the 20 rows of a, more than
            // 8 times 2, so the join hashes o and streams a
            execute("CREATE TABLE o AS (SELECT x::INT id, x::INT x FROM long_sequence(2))");
            execute("CREATE TABLE a AS (SELECT x::INT id, (x % 10)::INT x, x::INT v FROM long_sequence(20))");
            final String sql = "SELECT o.id, a.id FROM o JOIN a ON a.x = o.x WHERE a.v != ";
            assertJoin(sql + "7", """
                    id\tid1
                    1\t1
                    2\t2
                    1\t11
                    2\t12
                    """, true, 0);
            // the filter keeps 16 rows of a, 8 times 2, so the join hashes a and streams o
            assertJoin("SELECT o.id, a.id FROM o JOIN a ON a.x = o.x WHERE a.v > 4", """
                    id\tid1
                    1\t11
                    2\t12
                    """, false, 0);
        });
    }

    @Test
    public void testHashesSlaveWhenNeitherCursorTells() throws Exception {
        assertWithCounted(() -> {
            // the filtered m keeps fewer rows than the filtered s, but neither cursor tells its size, so the join hashes
            // s and reads each input once
            assertJoin("SELECT m.id, s.id FROM (SELECT * FROM m WHERE counted(k) > 0) m JOIN s ON s.k = m.k WHERE counted(s.v) > 0", """
                    id\tid1
                    1\t27
                    1\t18
                    1\t9
                    2\t19
                    2\t10
                    2\t1
                    3\t20
                    3\t11
                    3\t2
                    """, false, 3 + 27);
        });
    }

    @Test
    public void testHashesSmallerInputWhenBothCursorsTell() throws Exception {
        assertWithCounted(() -> {
            final String sql = "SELECT m.id, l.id FROM m JOIN (SELECT x::INT id, (x % 3 + 1)::INT k FROM long_sequence(@rows)) l ON l.k = m.k";
            assertJoin(sql.replace("@rows", "9"), """
                    id\tid1
                    2\t1
                    3\t2
                    1\t3
                    2\t4
                    3\t5
                    1\t6
                    2\t7
                    3\t8
                    1\t9
                    """, true, 0);
            // a tie hashes the slave
            assertJoin(sql.replace("@rows", "3"), """
                    id\tid1
                    1\t3
                    2\t1
                    3\t2
                    """, false, 0);
            assertJoin(sql.replace("@rows", "2"), """
                    id\tid1
                    2\t1
                    3\t2
                    """, false, 0);
            assertJoin(sql.replace("@rows", "9") + " LIMIT 2", """
                    id\tid1
                    2\t1
                    3\t2
                    """, true, 0);
        });
    }

    @Test
    public void testKnownEmptyInput() throws Exception {
        assertWithCounted(() -> {
            // an input known to hold no rows empties the join, which then reads neither input, whichever it picked to
            // hash: e, the slave of the filtered s, which cannot tell its size, the filtered s against the 0 rows e
            // reports, or e, the smaller
            final String empty = "(SELECT * FROM m WHERE 1 = 2) e";
            assertJoin("SELECT s.id, e.id FROM s JOIN " + empty + " ON e.k = s.k WHERE counted(s.v) > 0", "id\tid1\n", false, 0);
            assertJoin("SELECT e.id, s.id FROM " + empty + " JOIN s ON e.k = s.k WHERE counted(s.v) > 0", "id\tid1\n", false, 0);
            assertJoin("SELECT s.id, e.id FROM s JOIN " + empty + " ON e.k = s.k", "id\tid1\n", false, 0);
            assertJoin("SELECT e.id, s.id FROM " + empty + " JOIN s ON e.k = s.k", "id\tid1\n", true, 0);
            // a LIMIT over the join keeps s streamed and still reads nothing
            assertJoin("SELECT s.id, e.id FROM s JOIN " + empty + " ON e.k = s.k WHERE counted(s.v) > 0 LIMIT 2", "id\tid1\n", false, 0);
        });
    }

    @Test
    public void testLimitedFilteredSlave() throws Exception {
        assertWithCounted(() -> {
            final String sql = "SELECT m.id, s.id FROM m JOIN (SELECT id, k FROM s WHERE counted(v) > 0 LIMIT :n) s ON s.k = m.k";
            bindVariableService.setLong("n", 2);
            assertJoin(sql, """
                    id\tid1
                    2\t1
                    3\t2
                    """, false, 2);
            // the LIMIT keeps 24 rows, 8 times the 3 rows of m, so the join hashes s
            bindVariableService.setLong("n", 24);
            assertJoin(sql, """
                    id\tid1
                    1\t18
                    1\t9
                    2\t19
                    2\t10
                    2\t1
                    3\t20
                    3\t11
                    3\t2
                    """, false, 24);
            // the LIMIT keeps 25 rows, so the join hashes m once it reads the 25th
            bindVariableService.setLong("n", 25);
            assertJoin(sql, """
                    id\tid1
                    2\t1
                    3\t2
                    1\t9
                    2\t10
                    3\t11
                    1\t18
                    2\t19
                    3\t20
                    """, true, 25);
        });
    }

    @Test
    public void testLimitedIterationStreamsFilteredMaster() throws Exception {
        assertWithCounted(() -> {
            // the join hashes m and streams s, which cannot tell its size, and a LIMIT over the join stops it after the
            // rows of s that give the 2 rows the LIMIT keeps
            assertJoin(FILTERED_MASTER + "0 LIMIT 2", """
                    id\tid1
                    1\t2
                    2\t3
                    """, false, 2);
            // the 2 rows the LIMIT keeps sit late in s
            assertJoin(FILTERED_MASTER + "17 LIMIT 2", """
                    id\tid1
                    18\t1
                    19\t2
                    """, false, 19);
            // without the LIMIT the join still streams s, though it keeps 10 rows, more than the 3 of m
            assertJoin(FILTERED_MASTER + "17", """
                    id\tid1
                    18\t1
                    19\t2
                    20\t3
                    27\t1
                    """, false, 27);
            // the join still counts the rows of s as the slave, which hashing s would read in full: it hashes m once
            // s holds 25 rows, and the LIMIT stops before the join reads the other 2
            assertJoin(FILTERED_SLAVE + "0 LIMIT 2", """
                    id\tid1
                    2\t1
                    3\t2
                    """, true, 25);
            assertJoin(FILTERED_SLAVE + "0", S_ORDER, true, 27);
            // a LIMIT that keeps the last rows counts the rows of the join and reads them again, so it reads s twice,
            // in the same order whether its bounds are constant or known only at execution
            final String sql = "SELECT s.id, m.id FROM (SELECT id, k FROM s WHERE counted(v) > 17 LIMIT 100) s JOIN m ON s.k = m.k LIMIT ";
            final String lastRows = """
                    id\tid1
                    20\t3
                    27\t1
                    """;
            assertJoin(sql + "-2", lastRows, false, 27 + 27);
            bindVariableService.setLong("n", 2);
            try (RecordCursorFactory factory = select(sql + ":n")) {
                assertJoin(factory, """
                        id\tid1
                        18\t1
                        19\t2
                        """, false, 19);
                bindVariableService.setLong("n", -2);
                assertJoin(factory, lastRows, false, 27 + 27);
                bindVariableService.setLong("n", 100);
                assertJoin(factory, """
                        id\tid1
                        18\t1
                        19\t2
                        20\t3
                        27\t1
                        """, false, 27);
            }
        });
    }

    @Test
    public void testLimitedParallelFilteredInputs() throws Exception {
        assertWithCounted(() -> {
            sqlExecutionContext.setParallelFilterEnabled(true);
            final String slaveSql = "SELECT m.id, s.id FROM m JOIN (SELECT id, k FROM s WHERE v > 0 LIMIT @n) s ON s.k = m.k";
            assertQuery(slaveSql.replace("@n", "25")).noLeakCheck().assertsPlanContaining("Async JIT Filter workers: 1", "limit: 25");
            // the async filter keeps 24 rows, 8 times the 3 rows of m, so the join hashes them
            assertJoin(slaveSql.replace("@n", "24"), """
                    id\tid1
                    1\t18
                    1\t9
                    2\t19
                    2\t10
                    2\t1
                    3\t20
                    3\t11
                    3\t2
                    """, false, 0);
            // the async filter reads on to the 25th row its LIMIT keeps after the join hashed m
            final String rowsUpTo25 = """
                    id\tid1
                    2\t1
                    3\t2
                    1\t9
                    2\t10
                    3\t11
                    1\t18
                    2\t19
                    3\t20
                    """;
            assertJoin(slaveSql.replace("@n", "25"), rowsUpTo25, true, 0);
            assertJoin("SELECT s.id, m.id FROM (SELECT id, k FROM s WHERE v > 0 LIMIT 25) s JOIN m ON s.k = m.k", """
                    id\tid1
                    1\t2
                    2\t3
                    9\t1
                    10\t2
                    11\t3
                    18\t1
                    19\t2
                    20\t3
                    """, false, 0);
            // a LIMIT over the join keeps its rows when the join hashes m after it read 25 rows of s
            assertJoin("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > 0 LIMIT 4", """
                    id\tid1
                    2\t1
                    3\t2
                    1\t9
                    2\t10
                    """, true, 0);
        });
    }

    @Test
    public void testLimitedParallelFilteredSlaveOfSwitchedJoin() throws Exception {
        // b spans 10 frames of 10_000 rows. The join hashes m once b holds more than its 24 rows, 8 times the 3 rows of
        // m, and then streams b, whose async filter starts with a frame of 1_000 rows when the join passes on the LIMIT
        // over it, and would dispatch every regular frame otherwise.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 1_000);
        assertWithCounted(() -> {
            execute("CREATE TABLE b AS (SELECT x::INT id, (x % 9 + 1)::INT k, x::INT v FROM long_sequence(100_000))");
            sqlExecutionContext.setParallelFilterEnabled(true);
            final String sql = "SELECT m.id, b.id FROM m JOIN b ON b.k = m.k WHERE counted(b.v) > 0 LIMIT 4";
            assertQuery(sql).noLeakCheck().assertsPlanContaining("Async Filter workers: 1");
            try (RecordCursorFactory factory = select(sql)) {
                final HashJoinLightRecordCursorFactory join = lightJoin(factory);
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor("""
                            id\tid1
                            2\t1
                            3\t2
                            1\t9
                            2\t10
                            """, cursor, factory.getMetadata(), true, sink);
                }
                Assert.assertTrue(join.isMasterHashed());
                Assert.assertTrue("evaluations: " + evaluationCount.get(), evaluationCount.get() < 10_000);
            }
        });
    }

    @Test
    public void testMasterOrderConsumerFixesMaster() throws Exception {
        assertWithCounted(() -> {
            execute("""
                    CREATE TABLE ts AS (
                        SELECT (x * 1_000_000)::TIMESTAMP ts, CASE WHEN x > 7 THEN 4 ELSE x % 3 + 1 END::INT k, x::INT v
                        FROM long_sequence(9)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            // a consumer that reads the order of ts fixes ts as the input the join streams, so the join hashes m and
            // counts no rows, though the filter keeps more rows of ts than the 3 of m
            final String ordered = "SELECT ts.v, m.id FROM ts JOIN m ON ts.k = m.k WHERE counted(ts.v) > 0 ORDER BY ts.ts";
            assertQuery(ordered).noLeakCheck().assertsPlanContaining("""
                            Hash Join Light
                              condition: m.k=ts.k
                                Filter filter: 0<counted(v)
                    """);
            assertJoin(ordered, """
                    v\tid
                    1\t2
                    2\t3
                    3\t1
                    4\t2
                    5\t3
                    6\t1
                    7\t2
                    """, false, 9);
            // the last 2 rows of ts match no row of m, so the LIMIT reads older rows of ts, asking the join how many
            // rows it has left of each
            final String last = "SELECT ts.v, m.id FROM ts JOIN m ON ts.k = m.k WHERE ts.v > 0 LIMIT -2";
            assertQuery(last).noLeakCheck().assertsPlanContaining("Hash Join Light\n", "Last Rows\n", "limit: 2\n");
            assertJoin(last, """
                    v\tid
                    6\t1
                    7\t2
                    """, false, 0);
            // t.s > 2 may fail to cast t.s, so the join evaluates it on the pairs it joins and cannot tell how many rows
            // of a row of ts it has left: it drops the last of the t rows 7, 4 and 1 it reads for ts row 7, and the
            // LIMIT reads ts row 6 too
            execute("CREATE TABLE t AS (SELECT x::INT id, (x % 3 + 1)::INT k, x::VARCHAR s FROM long_sequence(9))");
            final String filtered = "SELECT ts.v, t.id FROM ts LEFT JOIN t ON t.k = ts.k WHERE ts.v > 0 AND t.s > 2 LIMIT -3";
            assertQuery(filtered).noLeakCheck().assertsPlanContaining("Hash Join Light\n", "filter: 2<t.s\n", "Last Rows\n", "limit: 3\n");
            assertJoin(filtered, """
                    v\tid
                    6\t3
                    7\t7
                    7\t4
                    """, false, 0);
        });
    }

    @Test
    public void testResidualFilter() throws Exception {
        assertWithCounted(() -> {
            execute("CREATE TABLE t AS (SELECT x::INT id, (x % 9 + 1)::INT k, x::VARCHAR s FROM long_sequence(27))");
            // t.s > 2 may fail to cast t.s, so the join evaluates it on the pairs it joins, whichever input it hashes
            final String sql = "SELECT m.id, t.id FROM m LEFT JOIN t ON t.k = m.k WHERE counted(t.id) > @c AND t.s > 2";
            assertQuery(sql.replace("@c", "0")).noLeakCheck().assertsPlanContaining("""
                        Hash Join Light
                          condition: t.k=m.k
                          filter: 2<t.s
                    """);
            // the rows of t that match a row of m and pass t.s > 2, in t order
            final String tOrder = """
                    id\tid1
                    1\t9
                    2\t10
                    3\t11
                    1\t18
                    2\t19
                    3\t20
                    1\t27
                    """;
            // both inputs report their sizes, and the join hashes m, the smaller, from the start
            assertJoin("SELECT m.id, t.id FROM m LEFT JOIN t ON t.k = m.k WHERE t.s > 2", tOrder, true, 0);
            // the filtered t keeps 17 rows, no more than 8 times the 3 rows of m, so the join hashes t
            assertJoin(sql.replace("@c", "10"), """
                    id\tid1
                    1\t27
                    1\t18
                    2\t19
                    3\t20
                    3\t11
                    """, false, 27);
            // the join probes with the 25 rows it read of t, 2 of which fail t.s > 2, and then with the rows t reads on
            assertJoin(sql.replace("@c", "0"), tOrder, true, 27);
            for (int c = 0; c < 11; c += 10) {
                try (RecordCursorFactory factory = select(sql.replace("@c", String.valueOf(c)))) {
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    evaluationCount.set(0);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    }
                    Assert.assertEquals(c == 0 ? 7 : 5, counter.get());
                    Assert.assertEquals(27, evaluationCount.get());
                    Assert.assertEquals(c == 0, lightJoin(factory).isMasterHashed());
                }
            }
        });
    }

    @Test
    public void testRewindAndReexecution() throws Exception {
        assertWithCounted(() -> {
            // a rewind while the join probes with the rows it read of s before it hashed m reads s from its top
            try (RecordCursorFactory factory = select(FILTERED_SLAVE + "0")) {
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(25, evaluationCount.get());
                    cursor.toTop();
                    TestUtils.assertCursor(S_ORDER, cursor, factory.getMetadata(), true, sink);
                    Assert.assertTrue(lightJoin(factory).isMasterHashed());
                    Assert.assertEquals(25 + 27, evaluationCount.get());
                }
            }
            try (RecordCursorFactory factory = select(FILTERED_SLAVE + "3")) {
                final HashJoinLightRecordCursorFactory join = lightJoin(factory);
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // the filtered s keeps 24 rows, 8 times the 3 rows of m
                    TestUtils.assertCursor(M_ORDER_PAST_3, cursor, factory.getMetadata(), true, sink);
                    Assert.assertFalse(join.isMasterHashed());
                    Assert.assertEquals(27, evaluationCount.get());
                    // a rewind keeps the hash of s and its snapshot
                    cursor.toTop();
                    TestUtils.assertCursor(M_ORDER_PAST_3, cursor, factory.getMetadata(), true, sink);
                    Assert.assertFalse(join.isMasterHashed());
                    Assert.assertEquals(27, evaluationCount.get());
                }
                // the filtered s keeps a 25th row, so the next execution hashes m
                execute("INSERT INTO s VALUES (28, 2, 28)");
                final String rowsHashingM = """
                        id\tid1
                        1\t9
                        2\t10
                        3\t11
                        1\t18
                        2\t19
                        3\t20
                        1\t27
                        2\t28
                        """;
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor(rowsHashingM, cursor, factory.getMetadata(), true, sink);
                    Assert.assertTrue(join.isMasterHashed());
                    Assert.assertEquals(28, evaluationCount.get());
                    // a rewind keeps the hash of m and reads s again
                    cursor.toTop();
                    TestUtils.assertCursor(rowsHashingM, cursor, factory.getMetadata(), true, sink);
                    Assert.assertTrue(join.isMasterHashed());
                    Assert.assertEquals(28 + 28, evaluationCount.get());
                }
            }
        });
    }

    @Test
    public void testSaturatesSwitchRowCount() throws Exception {
        assertWithCounted(() -> {
            // l reports 2^61 + 1 rows, 8 times as many as a long holds, so the join hashes s whole and probes it with
            // the first row of l
            assertJoin("SELECT l.k, s.id FROM (SELECT x::INT k FROM long_sequence(2_305_843_009_213_693_953)) l JOIN s ON s.k = l.k WHERE counted(s.v) > 0 LIMIT 1", """
                    k\tid
                    1\t27
                    """, false, 27);
        });
    }

    @Test
    public void testStreamsFilteredMaster() throws Exception {
        assertWithCounted(() -> {
            // m reports its 3 rows and s cannot tell its size, so the join hashes m and reads s in its order, however
            // few or many rows the filter keeps of s
            assertJoin(FILTERED_MASTER + "24", """
                    id\tid1
                    27\t1
                    """, false, 27);
            assertJoin(FILTERED_MASTER + "0", S_ORDER_S_FIRST, false, 27);
            // the negative LIMIT reads the last rows of s, the master, and the join reads none of them twice
            try (RecordCursorFactory factory = select(FILTERED_MASTER + "0 LIMIT -2")) {
                final HashJoinLightRecordCursorFactory join = lightJoin(factory);
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor("""
                            id\tid1
                            20\t3
                            27\t1
                            """, cursor, factory.getMetadata(), true, sink);
                }
                Assert.assertFalse(join.isMasterHashed());
                Assert.assertTrue(evaluationCount.get() <= 27);
            }
        });
    }

    @Test
    public void testSwitchAcrossEightTimesMaster() throws Exception {
        assertWithCounted(() -> {
            // k holds 1_000 rows with keys 0 to 999, and each row of u matches the one row of k with its key
            execute("CREATE TABLE k AS (SELECT x::INT id, (x - 1)::INT k FROM long_sequence(1_000))");
            execute("""
                    CREATE TABLE u AS (
                        SELECT x::INT id, (x % 1_000)::INT k, x::INT v, (x * 12_000_000)::TIMESTAMP ts FROM long_sequence(9_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            assertSwitchAcrossEightTimesMaster("native");
            // u spans hours 0 to 30, and the conversion leaves the last partition native
            execute("ALTER TABLE u CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            assertQuery("SELECT count() FROM table_partitions('u') WHERE isParquet").noLeakCheck().noRandomAccess().expectSize().returns("count\n30\n");
            assertSwitchAcrossEightTimesMaster("parquet");
        });
    }

    @Test
    public void testSwitchesFilteredSlaveAtEightTimesMaster() throws Exception {
        assertWithCounted(() -> {
            assertQuery(FILTERED_SLAVE + "6")
                    .noLeakCheck()
                    .assertsPlanContaining("""
                                Hash Join Light
                                  condition: s.k=m.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: m
                                    Hash
                                        Filter filter: 6<counted(v)
                            """);
            // the filtered s keeps no rows, so the join reads s once and m never
            assertJoin(FILTERED_SLAVE + "27", "id\tid1\n", false, 27);
            // the filtered s keeps 23 and then 24 rows, no more than 8 times the 3 rows of m, so the join hashes s,
            // reads it once, and reads m in its order
            assertJoin(FILTERED_SLAVE + "4", M_ORDER_PAST_3, false, 27);
            assertJoin(FILTERED_SLAVE + "3", M_ORDER_PAST_3, false, 27);
            // the filtered s keeps 25 rows, the 25th its last, so the join reads s whole, hashes m, and probes it with
            // the 25 rows it read
            assertJoin(FILTERED_SLAVE + "2", """
                    id\tid1
                    1\t9
                    2\t10
                    3\t11
                    1\t18
                    2\t19
                    3\t20
                    1\t27
                    """, true, 27);
            // the filtered s keeps 27 rows, so the join stops at the 25th row of s, hashes m, probes it with the 25 rows
            // it read, and reads s on
            assertJoin(FILTERED_SLAVE + "0", S_ORDER, true, 27);
            assertJoin(FILTERED_SLAVE + "0 LIMIT 2", """
                    id\tid1
                    2\t1
                    3\t2
                    """, true, 25);
            // the negative LIMIT reads the join twice, to count its rows and to return the last 2, and the second read
            // reads s again from its first row
            assertJoin(FILTERED_SLAVE + "0 LIMIT -2", """
                    id\tid1
                    3\t20
                    1\t27
                    """, true, 27 + 27);
        });
    }

    @Test
    public void testSymbolKeys() throws Exception {
        assertWithCounted(() -> {
            // the symbol tables of the two inputs number the keys differently
            execute("CREATE TABLE ms AS (SELECT x::INT id, ('k' || x)::SYMBOL k FROM long_sequence(3))");
            execute("CREATE TABLE ss AS (SELECT x::INT id, ('k' || (x % 9 + 1))::SYMBOL k, x::INT v FROM long_sequence(27))");
            final String filteredSlave = "SELECT m.id, s.id FROM ms m JOIN ss s ON s.k = m.k WHERE counted(s.v) > ";
            assertQuery(filteredSlave + "0").noLeakCheck().assertsPlanContaining("symbolKeyJoin: true");
            assertJoin(filteredSlave + "3", M_ORDER_PAST_3, false, 27);
            assertJoin(filteredSlave + "0", S_ORDER, true, 27);
            final String filteredMaster = "SELECT s.id, m.id FROM ss s JOIN ms m ON s.k = m.k WHERE counted(s.v) > ";
            assertJoin(filteredMaster + "3", """
                    id\tid1
                    9\t1
                    10\t2
                    11\t3
                    18\t1
                    19\t2
                    20\t3
                    27\t1
                    """, false, 27);
            assertJoin(filteredMaster + "0", S_ORDER_S_FIRST, false, 27);
        });
    }

    @Test
    public void testTrialBuildStaysUnderMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id FROM long_sequence(3))");
            execute("CREATE TABLE a AS (SELECT x::INT id FROM long_sequence(60_000))");
            execute("""
                    CREATE TABLE b AS (
                        SELECT x::INT id, x::INT v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            // the parallel hash join could not stop its hash of b, so the joins run serially with it on, too
            for (boolean isParallelJoin : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHashJoinEnabled(isParallelJoin);
                // a hash of the 200_000 rows a filter or a time range keeps of b would not fit the limit, and the join
                // stops it at the 25th
                for (String filter : new String[]{"b.v > 0", "b.ts >= '2024-01-01'"}) {
                    final String sql = "SELECT m.id, b.id FROM m JOIN b ON b.id = m.id WHERE " + filter;
                    final String rows = """
                            id\tid1
                            1\t1
                            2\t2
                            3\t3
                            """;
                    assertQuery(sql).noLeakCheck().noRandomAccess().returns(rows);
                    try (RecordCursorFactory factory = select(sql)) {
                        assertJoin(factory, rows, true, 0);
                        Assert.assertTrue(lightJoin(factory).isMasterHashedInstead());
                    }
                }
                // nor would a hash of the 60_000 rows of a, and the filter keeps one row of b
                assertJoin("SELECT a.id, b.id FROM a JOIN b ON a.id = b.id WHERE b.v = 1", "id\tid1\n1\t1\n", false, 0);
            }
        });
    }

    private static void assertFailure(RecordCursor cursor) {
        try {
            while (cursor.hasNext()) {
                Assert.assertTrue(evaluationCount.get() < failAt);
            }
            Assert.fail("expected a failure");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "counted failure");
        }
    }

    /**
     * Asserts the rows two cursors of the factory return, the input the join hashes, and the evaluations of
     * {@code counted()} each cursor makes.
     */
    private static void assertJoin(RecordCursorFactory factory, String expected, boolean isMasterHashed, long evaluations) throws Exception {
        final HashJoinLightRecordCursorFactory join = lightJoin(factory);
        for (int run = 0; run < 2; run++) {
            evaluationCount.set(0);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
            }
            Assert.assertEquals(isMasterHashed, join.isMasterHashed());
            Assert.assertEquals(evaluations, evaluationCount.get());
        }
    }

    private static void assertJoin(String sql, String expected, boolean isMasterHashed, long evaluations) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            assertJoin(factory, expected, isMasterHashed, evaluations);
        }
    }

    /**
     * Joins k with the rows of u the filter keeps, 7_999, 8_000, 8_001 and 9_000 of them, with u as the master and as
     * the slave, under a serial filter that counts its evaluations and a parallel one, checks each row against the key
     * of the row of u, and reads the join again after a rewind.
     */
    private static void assertSwitchAcrossEightTimesMaster(String storage) throws Exception {
        for (int kept : new int[]{7_999, 8_000, 8_001, 9_000}) {
            final int minId = 9_000 - kept + 1;
            for (int filter = 0; filter < 2; filter++) {
                final boolean isParallel = filter == 1;
                sqlExecutionContext.setParallelFilterEnabled(isParallel);
                final String uFilter = isParallel ? "v >= " + minId : "counted(v) >= " + minId;
                final String keyedU = "(SELECT id, counted_key(k) k FROM u WHERE " + uFilter + ") u";
                for (int uMaster = 0; uMaster < 2; uMaster++) {
                    final boolean isUMaster = uMaster == 0;
                    // the join streams u as the master, which cannot tell its size, and hashes u as the slave until it
                    // keeps more than 8 times the 1_000 rows of k
                    final boolean isSwitched = !isUMaster && kept > 8_000;
                    final boolean isUHashed = !isUMaster && !isSwitched;
                    final String sql = isUMaster
                            ? "SELECT u.id, k.id FROM " + keyedU + " JOIN k ON u.k = k.k"
                            : "SELECT k.id, u.id FROM k JOIN " + keyedU + " ON u.k = k.k";
                    final String message = storage + ", " + sql;
                    try (RecordCursorFactory factory = select(sql)) {
                        final HashJoinLightRecordCursorFactory join = lightJoin(factory);
                        final boolean[] isSeen = new boolean[kept];
                        final IntList uIds = new IntList(kept);
                        final int uColumn = isUMaster ? 0 : 1;
                        evaluationCount.set(0);
                        keyReadCount.set(0);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final Record record = cursor.getRecord();
                            while (cursor.hasNext()) {
                                if (uIds.size() == 0) {
                                    // a join that hashes u reads every key of u first, one that switched has read the
                                    // keys of the 8_000 rows of u it hashed and then the key of the first row of u it
                                    // probes with, and one that streams u the key of its first row
                                    Assert.assertEquals(message, isUHashed ? kept : isSwitched ? 8_001 : 1, keyReadCount.get());
                                    if (!isParallel) {
                                        // the join reads u to its end, to the 8_001st row the filter keeps, or to the first
                                        Assert.assertEquals(message, isUHashed ? 9_000 : isSwitched ? minId + 8_000 : minId, evaluationCount.get());
                                    }
                                }
                                final int uId = record.getInt(uColumn);
                                Assert.assertTrue(message, uId >= minId && uId <= 9_000);
                                Assert.assertFalse(message, isSeen[uId - minId]);
                                isSeen[uId - minId] = true;
                                Assert.assertEquals(message, uId % 1_000 + 1, record.getInt(1 - uColumn));
                                // a join that streams u emits its rows in u order
                                Assert.assertTrue(message, isUHashed || uId == minId + uIds.size());
                                uIds.add(uId);
                            }
                            Assert.assertEquals(message, kept, uIds.size());
                            Assert.assertEquals(message, isSwitched ? kept + 8_000 : kept, keyReadCount.get());
                            Assert.assertEquals(message, isParallel ? 0 : 9_000, evaluationCount.get());
                            Assert.assertEquals(message, isSwitched, join.isMasterHashed());
                            // a rewind returns the rows in the order of the first read, and reads u again unless the
                            // join hashed u
                            cursor.toTop();
                            int rowCount = 0;
                            while (cursor.hasNext()) {
                                Assert.assertEquals(message, uIds.getQuick(rowCount++), record.getInt(uColumn));
                            }
                            Assert.assertEquals(message, kept, rowCount);
                            Assert.assertEquals(message, isUHashed ? kept : isSwitched ? 2L * kept + 8_000 : 2L * kept, keyReadCount.get());
                            Assert.assertEquals(message, isParallel ? 0 : isUHashed ? 9_000 : 2 * 9_000, evaluationCount.get());
                            Assert.assertEquals(message, isSwitched, join.isMasterHashed());
                        }
                    }
                }
            }
        }
        sqlExecutionContext.setParallelFilterEnabled(false);
    }

    private static void assertWithCounted(TestUtils.LeakProneCode code) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id, x::INT k FROM long_sequence(3))");
            execute("CREATE TABLE s AS (SELECT x::INT id, (x % 9 + 1)::INT k, x::INT v FROM long_sequence(27))");
            final ObjList<FunctionFactoryDescriptor> counted = new ObjList<>();
            counted.add(new FunctionFactoryDescriptor(new CountedFunctionFactory()));
            Assert.assertNull(engine.getFunctionFactoryCache().getFactories().get("counted"));
            engine.getFunctionFactoryCache().getFactories().put("counted", counted);
            final ObjList<FunctionFactoryDescriptor> countedKey = new ObjList<>();
            countedKey.add(new FunctionFactoryDescriptor(new CountedKeyFunctionFactory()));
            Assert.assertNull(engine.getFunctionFactoryCache().getFactories().get("counted_key"));
            engine.getFunctionFactoryCache().getFactories().put("counted_key", countedKey);
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                code.run();
            } finally {
                failAt = -1;
                sqlExecutionContext.setParallelFilterEnabled(true);
                TableFunctionTestUtils.unregister(engine, "counted");
                TableFunctionTestUtils.unregister(engine, "counted_key");
            }
        });
    }

    private static HashJoinLightRecordCursorFactory lightJoin(RecordCursorFactory factory) {
        while (!(factory instanceof HashJoinLightRecordCursorFactory join)) {
            factory = factory.getBaseFactory();
        }
        return join;
    }

    private static class CountedFunction extends LongFunction implements UnaryFunction {
        private final Function arg;

        private CountedFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getLong(Record rec) {
            if (evaluationCount.incrementAndGet() == failAt) {
                throw CairoException.nonCritical().put("counted failure");
            }
            return arg.getLong(rec);
        }

        @Override
        public String getName() {
            return "counted";
        }
    }

    private static class CountedFunctionFactory implements FunctionFactory {
        @Override
        public Constness getConstness() {
            return Constness.ARGUMENTS;
        }

        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.LONG;
        }

        @Override
        public String getSignature() {
            return "counted(L)";
        }

        @Override
        public Function newInstance(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                CairoConfiguration configuration,
                SqlExecutionContext executionContext
        ) {
            return new CountedFunction(args.getQuick(0));
        }
    }

    private static class CountedKeyFunction extends IntFunction implements UnaryFunction {
        private final Function arg;

        private CountedKeyFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public int getInt(Record rec) {
            keyReadCount.incrementAndGet();
            return arg.getInt(rec);
        }

        @Override
        public String getName() {
            return "counted_key";
        }
    }

    private static class CountedKeyFunctionFactory implements FunctionFactory {
        @Override
        public Constness getConstness() {
            return Constness.ARGUMENTS;
        }

        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.INT;
        }

        @Override
        public String getSignature() {
            return "counted_key(I)";
        }

        @Override
        public Function newInstance(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                CairoConfiguration configuration,
                SqlExecutionContext executionContext
        ) {
            return new CountedKeyFunction(args.getQuick(0));
        }
    }
}
