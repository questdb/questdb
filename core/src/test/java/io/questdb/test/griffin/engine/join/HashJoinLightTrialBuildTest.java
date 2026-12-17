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
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.join.HashJoinLightRecordCursorFactory;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TableFunctionTestUtils;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Where one input of a light INNER hash join cannot tell its size, the join hashes that input until it holds more rows
 * than the cursor of the other input reports, and then hashes the other input and probes it with the rows it read of
 * the first, by their row ids, before it reads the first on, so that it reads each input once. m holds 3 rows with keys 1, 2 and 3; s holds 9 rows, id and v x and key x % 3 + 1. {@code counted(x)} returns
 * {@code x} and counts its evaluations, which a serial filter makes once per row it reads, and throws at the evaluation
 * {@link #failAt} names.
 */
public class HashJoinLightTrialBuildTest extends AbstractCairoTest {
    private static final String FILTERED_MASTER = "SELECT s.id, m.id FROM s JOIN m ON s.k = m.k WHERE counted(s.v) > ";
    private static final String FILTERED_SLAVE = "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE counted(s.v) > ";
    // the 9 rows of s in its order, joined with m
    private static final String S_ORDER = """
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
            """;
    private static final AtomicLong evaluationCount = new AtomicLong();
    private static volatile long failAt = -1;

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
                    // the build read 4 rows of s before it hashed m, and the count read the other 5
                    Assert.assertEquals(9, evaluationCount.get());
                }
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    counter.set(5);
                    cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
                    Assert.assertEquals(0, counter.get());
                    Assert.assertTrue(join.isMasterHashed());
                    TestUtils.assertCursor("""
                            id\tid1
                            1\t6
                            2\t7
                            3\t8
                            1\t9
                            """, cursor, factory.getMetadata(), true, sink);
                    Assert.assertEquals(9, evaluationCount.get());
                }
            }
        });
    }

    @Test
    public void testFailureDuringTrialBuild() throws Exception {
        assertWithCounted(() -> {
            try (RecordCursorFactory factory = select(FILTERED_SLAVE + "0")) {
                final HashJoinLightRecordCursorFactory join = lightJoin(factory);
                // the query's own cursor closes the cursors under it when a read fails, so the rewind reads the
                // projection under it
                final RecordCursorFactory projection = factory.getBaseFactory();
                try (RecordCursor cursor = projection.getCursor(sqlExecutionContext)) {
                    // the third row of s fails while the join hashes s
                    evaluationCount.set(0);
                    failAt = 3;
                    assertFailure(cursor);
                    Assert.assertFalse(join.isMasterHashed());
                    // a rewind starts the build again from the first row of s
                    failAt = -1;
                    evaluationCount.set(0);
                    cursor.toTop();
                    TestUtils.assertCursor(S_ORDER, cursor, projection.getMetadata(), true, sink);
                    Assert.assertTrue(join.isMasterHashed());
                    Assert.assertEquals(9, evaluationCount.get());
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // the build read 4 rows of s and hashed m, and the probe fails at the second row it reads past them
                    evaluationCount.set(0);
                    failAt = 6;
                    assertFailure(cursor);
                    Assert.assertTrue(join.isMasterHashed());
                }
                failAt = -1;
                assertJoin(factory, S_ORDER, true, 9);
            }
        });
    }

    @Test
    public void testHashesFilteredMasterUntilItOutnumbersSlave() throws Exception {
        assertWithCounted(() -> {
            // the filtered s keeps 3 rows, as many as m, so the join hashes s and reads m in its order
            assertJoin(FILTERED_MASTER + "6", """
                    id\tid1
                    9\t1
                    7\t2
                    8\t3
                    """, true, 9);
            // the filtered s keeps 9 rows, so the join reads 4 rows of s, hashes m, and probes it with s in its order
            assertJoin(FILTERED_MASTER + "0", """
                    id\tid1
                    1\t2
                    2\t3
                    3\t1
                    4\t2
                    5\t3
                    6\t1
                    7\t2
                    8\t3
                    9\t1
                    """, false, 9);
            // the negative LIMIT reads the last rows of s, the master, and the join reads none of them twice
            try (RecordCursorFactory factory = select(FILTERED_MASTER + "0 LIMIT -2")) {
                final HashJoinLightRecordCursorFactory join = lightJoin(factory);
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor("""
                            id\tid1
                            8\t3
                            9\t1
                            """, cursor, factory.getMetadata(), true, sink);
                }
                Assert.assertFalse(join.isMasterHashed());
                Assert.assertTrue(evaluationCount.get() <= 9);
            }
        });
    }

    @Test
    public void testHashesFilteredSlaveUntilItOutnumbersMaster() throws Exception {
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
            assertJoin(FILTERED_SLAVE + "9", "id\tid1\n", false, 9);
            // the filtered s keeps 2 and then 3 rows, no more than the 3 rows of m, so the join hashes s, reads it
            // once, and reads m in its order
            assertJoin(FILTERED_SLAVE + "7", """
                    id\tid1
                    1\t9
                    3\t8
                    """, false, 9);
            assertJoin(FILTERED_SLAVE + "6", """
                    id\tid1
                    1\t9
                    2\t7
                    3\t8
                    """, false, 9);
            // the filtered s keeps 4 rows, the fourth its last, so the join reads s whole, hashes m, and probes it with
            // the 4 rows it read
            assertJoin(FILTERED_SLAVE + "5", """
                    id\tid1
                    1\t6
                    2\t7
                    3\t8
                    1\t9
                    """, true, 9);
            // the filtered s keeps 9 rows, so the join stops at the fourth row of s, hashes m, probes it with the 4 rows
            // it read, and reads s on
            assertJoin(FILTERED_SLAVE + "0", S_ORDER, true, 9);
            assertJoin(FILTERED_SLAVE + "0 LIMIT 2", """
                    id\tid1
                    2\t1
                    3\t2
                    """, true, 4);
            // the negative LIMIT reads the join twice, to count its rows and to return the last 2, and the second read
            // reads s again from its first row
            assertJoin(FILTERED_SLAVE + "0 LIMIT -2", """
                    id\tid1
                    3\t8
                    1\t9
                    """, true, 9 + 9);
        });
    }

    @Test
    public void testHashesSmallerInputWhenBothCursorsTell() throws Exception {
        assertWithCounted(() -> {
            final String sql = "SELECT m.id, l.id FROM m JOIN (SELECT x::INT id, (x % 3 + 1)::INT k FROM long_sequence(@rows)) l ON l.k = m.k";
            assertJoin(sql.replace("@rows", "9"), S_ORDER, true, 0);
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
    public void testHashesSlaveWhenNeitherCursorTells() throws Exception {
        assertWithCounted(() -> {
            // the filtered m keeps fewer rows than the filtered s, but neither cursor tells its size, so the join hashes
            // s and reads each input once
            assertJoin("SELECT m.id, s.id FROM (SELECT * FROM m WHERE counted(k) > 0) m JOIN s ON s.k = m.k WHERE counted(s.v) > 0", """
                    id\tid1
                    1\t9
                    1\t6
                    1\t3
                    2\t7
                    2\t4
                    2\t1
                    3\t8
                    3\t5
                    3\t2
                    """, false, 3 + 9);
        });
    }

    @Test
    public void testKnownEmptyInput() throws Exception {
        assertWithCounted(() -> {
            // an input known to hold no rows empties the join, which then reads neither input, whichever it picked to
            // hash: the filtered s, which cannot tell its size, against the 0 rows e reports, or e, the smaller
            final String empty = "(SELECT * FROM m WHERE 1 = 2) e";
            assertJoin("SELECT s.id, e.id FROM s JOIN " + empty + " ON e.k = s.k WHERE counted(s.v) > 0", "id\tid1\n", true, 0);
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
            // the LIMIT keeps 5 rows, so the join hashes m after it read 4, and reads the fifth
            bindVariableService.setLong("n", 5);
            assertJoin(sql, """
                    id\tid1
                    2\t1
                    3\t2
                    1\t3
                    2\t4
                    3\t5
                    """, true, 5);
        });
    }

    @Test
    public void testLimitedIterationStreamsFilteredMaster() throws Exception {
        assertWithCounted(() -> {
            // a LIMIT over the join may stop early, so the join hashes m and streams s, which cannot tell its size,
            // rather than read s to count it: it reads 2 rows of s for the 2 rows the LIMIT keeps
            assertJoin(FILTERED_MASTER + "0 LIMIT 2", """
                    id\tid1
                    1\t2
                    2\t3
                    """, false, 2);
            // the 2 rows the LIMIT keeps sit late in s
            assertJoin(FILTERED_MASTER + "6 LIMIT 2", """
                    id\tid1
                    7\t2
                    8\t3
                    """, false, 8);
            // without the LIMIT the join reads s in full, and hashes the 3 rows it keeps, no more than the 3 of m
            assertJoin(FILTERED_MASTER + "6", """
                    id\tid1
                    9\t1
                    7\t2
                    8\t3
                    """, true, 9);
            // the join still counts the rows of s as the slave, which hashing s would read in full: it hashes m once
            // s holds 4 rows, and the LIMIT stops before the join reads the other 5
            assertJoin(FILTERED_SLAVE + "0 LIMIT 2", """
                    id\tid1
                    2\t1
                    3\t2
                    """, true, 4);
            assertJoin(FILTERED_SLAVE + "0", S_ORDER, true, 9);
            // a constant LIMIT that keeps the last rows reads the join in full, and the join hashes the rows of s it
            // counts, which emits them in m order
            final String sql = "SELECT s.id, m.id FROM (SELECT id, k FROM s WHERE counted(v) > 6 LIMIT 100) s JOIN m ON s.k = m.k LIMIT ";
            assertJoin(sql + "-2", """
                    id\tid1
                    7\t2
                    8\t3
                    """, true, 9);
            // a LIMIT whose bounds only execution knows streams s at every execution, so each bound slices the rows
            // of s order: the last 2 rows are the last 2 of the rows LIMIT 100 returns, which the LIMIT reads after
            // it counted the rows of the join, so it reads s twice
            bindVariableService.setLong("n", 2);
            try (RecordCursorFactory factory = select(sql + ":n")) {
                assertJoin(factory, """
                        id\tid1
                        7\t2
                        8\t3
                        """, false, 8);
                bindVariableService.setLong("n", -2);
                assertJoin(factory, """
                        id\tid1
                        8\t3
                        9\t1
                        """, false, 18);
                bindVariableService.setLong("n", 100);
                assertJoin(factory, """
                        id\tid1
                        7\t2
                        8\t3
                        9\t1
                        """, false, 9);
            }
        });
    }

    @Test
    public void testLimitedParallelFilteredInputs() throws Exception {
        assertWithCounted(() -> {
            sqlExecutionContext.setParallelFilterEnabled(true);
            final String slaveSql = "SELECT m.id, s.id FROM m JOIN (SELECT id, k FROM s WHERE v > 0 LIMIT 5) s ON s.k = m.k";
            assertQuery(slaveSql).noLeakCheck().assertsPlanContaining("Async JIT Filter workers: 1", "limit: 5");
            // the async filter reads on to the fifth row its LIMIT keeps after the join hashed m
            assertJoin(slaveSql, """
                    id\tid1
                    2\t1
                    3\t2
                    1\t3
                    2\t4
                    3\t5
                    """, true, 0);
            assertJoin("SELECT s.id, m.id FROM (SELECT id, k FROM s WHERE v > 0 LIMIT 5) s JOIN m ON s.k = m.k", """
                    id\tid1
                    1\t2
                    2\t3
                    3\t1
                    4\t2
                    5\t3
                    """, false, 0);
            // a LIMIT over the join keeps its rows when the join hashes m after it read 4 rows of s
            assertJoin("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > 0 LIMIT 4", """
                    id\tid1
                    2\t1
                    3\t2
                    1\t3
                    2\t4
                    """, true, 0);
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
            execute("CREATE TABLE t AS (SELECT x::INT id, (x % 3 + 1)::INT k, x::VARCHAR s FROM long_sequence(9))");
            // t.s > 2 may fail to cast t.s, so the join evaluates it on the pairs it joins, whichever input it hashes
            final String sql = "SELECT m.id, t.id FROM m LEFT JOIN t ON t.k = m.k WHERE counted(t.id) > @c AND t.s > 2";
            assertQuery(sql.replace("@c", "0")).noLeakCheck().assertsPlanContaining("""
                        Hash Join Light
                          condition: t.k=m.k
                          filter: 2<t.s
                    """);
            // both inputs report their sizes, and the join hashes m, the smaller, from the start
            assertJoin("SELECT m.id, t.id FROM m LEFT JOIN t ON t.k = m.k WHERE t.s > 2", """
                    id\tid1
                    1\t3
                    2\t4
                    3\t5
                    1\t6
                    2\t7
                    3\t8
                    1\t9
                    """, true, 0);
            assertJoin(sql.replace("@c", "6"), """
                    id\tid1
                    1\t9
                    2\t7
                    3\t8
                    """, false, 9);
            // the join probes with the 4 rows it read of t, 2 of which fail t.s > 2, and then with the rows t reads on
            assertJoin(sql.replace("@c", "0"), """
                    id\tid1
                    1\t3
                    2\t4
                    3\t5
                    1\t6
                    2\t7
                    3\t8
                    1\t9
                    """, true, 9);
            for (int c = 0; c < 7; c += 6) {
                try (RecordCursorFactory factory = select(sql.replace("@c", String.valueOf(c)))) {
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    evaluationCount.set(0);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    }
                    Assert.assertEquals(c == 0 ? 7 : 3, counter.get());
                    Assert.assertEquals(9, evaluationCount.get());
                    Assert.assertEquals(c == 0, lightJoin(factory).isMasterHashed());
                }
            }
        });
    }

    @Test
    public void testRewindAndReexecution() throws Exception {
        assertWithCounted(() -> {
            final String rowsHashingS = """
                    id\tid1
                    1\t9
                    2\t7
                    3\t8
                    """;
            try (RecordCursorFactory factory = select(FILTERED_SLAVE + "6")) {
                final HashJoinLightRecordCursorFactory join = lightJoin(factory);
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor(rowsHashingS, cursor, factory.getMetadata(), true, sink);
                    Assert.assertFalse(join.isMasterHashed());
                    Assert.assertEquals(9, evaluationCount.get());
                    // a rewind keeps the hash of s and its snapshot
                    cursor.toTop();
                    TestUtils.assertCursor(rowsHashingS, cursor, factory.getMetadata(), true, sink);
                    Assert.assertFalse(join.isMasterHashed());
                    Assert.assertEquals(9, evaluationCount.get());
                }
                // the filtered s keeps a fourth row, so the next execution hashes m
                execute("INSERT INTO s VALUES (10, 2, 10)");
                final String rowsHashingM = """
                        id\tid1
                        2\t7
                        3\t8
                        1\t9
                        2\t10
                        """;
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor(rowsHashingM, cursor, factory.getMetadata(), true, sink);
                    Assert.assertTrue(join.isMasterHashed());
                    Assert.assertEquals(10, evaluationCount.get());
                    // a rewind keeps the hash of m and reads s again
                    cursor.toTop();
                    TestUtils.assertCursor(rowsHashingM, cursor, factory.getMetadata(), true, sink);
                    Assert.assertTrue(join.isMasterHashed());
                    Assert.assertEquals(10 + 10, evaluationCount.get());
                }
                // a rewind while the join probes with the rows it read of s before it hashed m reads s from its top
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10, evaluationCount.get());
                    cursor.toTop();
                    TestUtils.assertCursor(rowsHashingM, cursor, factory.getMetadata(), true, sink);
                    Assert.assertEquals(10 + 10, evaluationCount.get());
                }
            }
        });
    }

    @Test
    public void testSymbolKeys() throws Exception {
        assertWithCounted(() -> {
            // the symbol tables of the two inputs number the keys differently
            execute("CREATE TABLE ms AS (SELECT x::INT id, ('k' || x)::SYMBOL k FROM long_sequence(3))");
            execute("CREATE TABLE ss AS (SELECT x::INT id, ('k' || (x % 3 + 1))::SYMBOL k, x::INT v FROM long_sequence(9))");
            final String filteredSlave = "SELECT m.id, s.id FROM ms m JOIN ss s ON s.k = m.k WHERE counted(s.v) > ";
            assertQuery(filteredSlave + "0").noLeakCheck().assertsPlanContaining("symbolKeyJoin: true");
            assertJoin(filteredSlave + "6", """
                    id\tid1
                    1\t9
                    2\t7
                    3\t8
                    """, false, 9);
            assertJoin(filteredSlave + "0", S_ORDER, true, 9);
            final String filteredMaster = "SELECT s.id, m.id FROM ss s JOIN ms m ON s.k = m.k WHERE counted(s.v) > ";
            assertJoin(filteredMaster + "6", """
                    id\tid1
                    9\t1
                    7\t2
                    8\t3
                    """, true, 9);
            assertJoin(filteredMaster + "0", """
                    id\tid1
                    1\t2
                    2\t3
                    3\t1
                    4\t2
                    5\t3
                    6\t1
                    7\t2
                    8\t3
                    9\t1
                    """, false, 9);
        });
    }

    @Test
    public void testTrialBuildStaysUnderMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id FROM long_sequence(3))");
            execute("CREATE TABLE a AS (SELECT x::INT id FROM long_sequence(60_000))");
            execute("CREATE TABLE b AS (SELECT x::INT id, x::INT v FROM long_sequence(200_000))");
            // a hash of the 60_000 rows of a would not fit the limit, and the filter keeps one row of b
            assertJoin("SELECT a.id, b.id FROM a JOIN b ON a.id = b.id WHERE b.v = 1", "id\tid1\n1\t1\n", false, 0);
            // nor would a hash of the 200_000 rows the filter keeps of b, which the join stops at the fourth
            assertJoin("SELECT m.id, b.id FROM m JOIN b ON b.id = m.id WHERE b.v > 0", """
                    id\tid1
                    1\t1
                    2\t2
                    3\t3
                    """, true, 0);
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

    private static void assertWithCounted(TestUtils.LeakProneCode code) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id, x::INT k FROM long_sequence(3))");
            execute("CREATE TABLE s AS (SELECT x::INT id, (x % 3 + 1)::INT k, x::INT v FROM long_sequence(9))");
            final ObjList<FunctionFactoryDescriptor> counted = new ObjList<>();
            counted.add(new FunctionFactoryDescriptor(new CountedFunctionFactory()));
            Assert.assertNull(engine.getFunctionFactoryCache().getFactories().get("counted"));
            engine.getFunctionFactoryCache().getFactories().put("counted", counted);
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                code.run();
            } finally {
                failAt = -1;
                sqlExecutionContext.setParallelFilterEnabled(true);
                TableFunctionTestUtils.unregister(engine, "counted");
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
}
