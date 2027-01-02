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

package io.questdb.test.griffin.engine.window;

import io.questdb.PropertyKey;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.engine.join.SymbolJoinKeyMapping;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;

public class LagLeadSymbolTableTest extends AbstractCairoTest {
    @Test
    public void testAsOfJoinCachedLight() throws Exception {
        assertAsOfJoin(true);
    }

    @Test
    public void testAsOfJoinCachedNonLight() throws Exception {
        assertAsOfJoin(false);
    }

    @Test
    public void testBorrowedAndClonedStaticTablesIncludeGeneratedNull() throws Exception {
        assertMemoryLeak(() -> {
            createSourceTable();
            for (String function : List.of("lag", "lead")) {
                for (String over : List.of("OVER ()", "OVER (PARTITION BY grp ORDER BY rn)")) {
                    for (int offset = 0; offset <= 1; offset++) {
                        String sql = "SELECT a, " + function + "(a, " + offset + ") " + over + " g FROM src";
                        try (RecordCursorFactory factory = select(sql)) {
                            Assert.assertTrue(factory.getMetadata().isSymbolTableStatic(1));
                            for (int run = 0; run < 2; run++) {
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    StaticSymbolTable source = SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(0));
                                    StaticSymbolTable borrowed = SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(1));
                                    Assert.assertFalse(source.containsNullValue());
                                    assertSymbolTable(source, borrowed, offset > 0);
                                    Assert.assertSame(borrowed, SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(1)));
                                    SymbolTable clone = cursor.newSymbolTable(1);
                                    try {
                                        StaticSymbolTable cloned = SymbolJoinKeyMapping.toStaticSymbolTable(clone);
                                        assertSymbolTable(source, cloned, offset > 0);
                                        CharSequence a = cloned.valueOf(0);
                                        TestUtils.assertEquals("bb", source.valueOf(1));
                                        TestUtils.assertEquals("aa", a);
                                        TestUtils.assertEquals("bb", cloned.valueBOf(1));
                                        TestUtils.assertEquals("aa", a);
                                    } finally {
                                        Misc.freeIfCloseable(clone);
                                    }
                                    TestUtils.assertEquals("aa", source.valueOf(0));
                                    for (int pass = 0; pass < 2; pass++) {
                                        int count = 0;
                                        while (cursor.hasNext()) {
                                            int key = cursor.getRecord().getInt(1);
                                            TestUtils.assertEquals(borrowed.valueOf(key), cursor.getRecord().getSymA(1));
                                            count++;
                                        }
                                        Assert.assertEquals(4, count);
                                        cursor.toTop();
                                    }
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testDynamicArgumentsKeepTheirSymbolTables() throws Exception {
        assertMemoryLeak(() -> {
            createSourceTable();
            for (String function : List.of("lag", "lead")) {
                String query = "SELECT rn, " + function + "(a::STRING::SYMBOL) OVER (ORDER BY rn) g FROM src";
                try (RecordCursorFactory factory = select(query)) {
                    Assert.assertFalse(factory.getMetadata().isSymbolTableStatic(1));
                }
                assertQuery(query)
                        .noLeakCheck()
                        .expectSize()
                        .returns(function.equals("lag")
                                ? """
                                rn\tg
                                1\t
                                2\taa
                                3\tbb
                                4\tcc
                                """
                                : """
                                rn\tg
                                1\tbb
                                2\tcc
                                3\tdd
                                4\t
                                """);
            }
        });
    }

    @Test
    public void testSampleByFillNullAggregateGeneratedNullMatchesOracle() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src (ts TIMESTAMP, a SYMBOL NOCACHE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO src VALUES
                    ('2026-05-12T00:00:01.000000Z', 'aa'),
                    ('2026-05-12T00:00:03.000000Z', 'bb')
                    """);
            execute("CREATE TABLE prices (ts TIMESTAMP, g SYMBOL, price LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO prices VALUES
                    ('2026-05-12T00:00:00.000000Z', NULL, 7),
                    ('2026-05-12T00:00:00.100000Z', 'aa', 11),
                    ('2026-05-12T00:00:00.200000Z', 'bb', 13)
                    """);
            execute("CREATE TABLE probe (ts TIMESTAMP, id INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO probe VALUES
                    ('2026-05-12T00:00:05.000000Z', 1, 'aa'),
                    ('2026-05-12T00:00:06.000000Z', 2, NULL),
                    ('2026-05-12T00:00:07.000000Z', 3, 'bb'),
                    ('2026-05-12T00:00:08.000000Z', 4, 'absent')
                    """);
            for (String fn : List.of("first", "last", "first_not_null", "last_not_null", "mode")) {
                String sampled = "SELECT ts, " + fn + "(a) g FROM src SAMPLE BY 1s FILL(NULL)";
                String windowJoinActual = "SELECT w.ts, sum(p.price) total FROM (" + sampled + ") w " +
                        "WINDOW JOIN prices p ON (w.g = p.g) " +
                        "RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING";
                String windowJoinOracle = "SELECT w.ts, sum(p.price) total FROM (" + sampled + ") w " +
                        "WINDOW JOIN prices p ON (w.g::VARCHAR = p.g::VARCHAR) " +
                        "RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING";
                assertSqlCursors(windowJoinOracle, windowJoinActual);
                assertQuery(windowJoinActual)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Window Fast Join")
                        .withBatchPlanContaining("Window Join", "Fill", "Stream Group By")
                        .returns("""
                                ts\ttotal
                                2026-05-12T00:00:01.000000Z\t11
                                2026-05-12T00:00:02.000000Z\t7
                                2026-05-12T00:00:03.000000Z\t13
                                """);

                String asofActual = "SELECT p.id, w.ts FROM probe p ASOF JOIN (" + sampled + ") w ON (p.g = w.g)";
                String asofOracle = "SELECT p.id, w.ts FROM (SELECT ts, id, g::VARCHAR g FROM probe) p " +
                        "ASOF JOIN (SELECT ts, g::VARCHAR g FROM (" + sampled + ")) w ON (p.g = w.g)";
                assertSqlCursors(asofOracle, asofActual);
                assertQuery(asofActual)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                id\tts
                                1\t2026-05-12T00:00:01.000000Z
                                2\t2026-05-12T00:00:02.000000Z
                                3\t2026-05-12T00:00:03.000000Z
                                4\t
                                """);
            }
        });
    }

    @Test
    public void testEmptyWindowJoinAggregateGeneratedNullMatchesOracle() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master_t (ts TIMESTAMP, id INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO master_t VALUES
                    ('2026-05-12T00:00:01.000000Z', 1),
                    ('2026-05-12T00:00:10.000000Z', 2),
                    ('2026-05-12T00:00:20.000000Z', 3)
                    """);
            execute("CREATE TABLE slave_t (ts TIMESTAMP, a SYMBOL NOCACHE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO slave_t VALUES
                    ('2026-05-12T00:00:01.000000Z', 'aa'),
                    ('2026-05-12T00:00:20.000000Z', 'bb')
                    """);
            execute("CREATE TABLE prices (ts TIMESTAMP, g SYMBOL, price LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO prices VALUES
                    ('2026-05-12T00:00:00.000000Z', NULL, 7),
                    ('2026-05-12T00:00:00.100000Z', 'aa', 11),
                    ('2026-05-12T00:00:00.200000Z', 'bb', 13)
                    """);
            execute("CREATE TABLE probe (ts TIMESTAMP, id INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO probe VALUES
                    ('2026-05-12T00:00:25.000000Z', 1, 'aa'),
                    ('2026-05-12T00:00:26.000000Z', 2, NULL),
                    ('2026-05-12T00:00:27.000000Z', 3, 'bb'),
                    ('2026-05-12T00:00:28.000000Z', 4, 'absent')
                    """);
            for (String fn : List.of("first", "last", "first_not_null", "last_not_null", "mode")) {
                String inner = "SELECT m.ts, m.id, " + fn + "(s.a) g FROM master_t m " +
                        "WINDOW JOIN slave_t s RANGE BETWEEN 1 SECOND PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING";
                String windowJoinActual = "SELECT w.id, sum(p.price) total FROM (" + inner + ") w " +
                        "WINDOW JOIN prices p ON (w.g = p.g) " +
                        "RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING";
                String windowJoinOracle = "SELECT w.id, sum(p.price) total FROM (" + inner + ") w " +
                        "WINDOW JOIN prices p ON (w.g::VARCHAR = p.g::VARCHAR) " +
                        "RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING";
                assertSqlCursors(windowJoinOracle, windowJoinActual);
                assertQuery(windowJoinActual)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Window Fast Join")
                        .withBatchPlanContaining("Window Join")
                        .returns("""
                                id\ttotal
                                1\t11
                                2\t7
                                3\t13
                                """);

                String asofActual = "SELECT p.id, w.id w_id FROM probe p ASOF JOIN (" + inner + ") w ON (p.g = w.g)";
                String asofOracle = "SELECT p.id, w.id w_id FROM (SELECT ts, id, g::VARCHAR g FROM probe) p " +
                        "ASOF JOIN (SELECT ts, id, g::VARCHAR g FROM (" + inner + ")) w ON (p.g = w.g)";
                assertSqlCursors(asofOracle, asofActual);
                assertQuery(asofActual)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                id\tw_id
                                1\t1
                                2\t2
                                3\t3
                                4\tnull
                                """);
            }
        });
    }

    @Test
    public void testAggregateDynamicArgumentsStayDynamic() throws Exception {
        assertMemoryLeak(() -> {
            createSourceTable();
            for (String fn : List.of("first", "last", "first_not_null", "last_not_null", "mode")) {
                String sql = "SELECT grp, " + fn + "(a::STRING::SYMBOL) g FROM src GROUP BY grp ORDER BY grp";
                try (RecordCursorFactory factory = select(sql)) {
                    Assert.assertFalse(factory.getMetadata().isSymbolTableStatic(1));
                }
            }
        });
    }

    @Test
    public void testNestedFirstOverLagAndLagOverFirst() throws Exception {
        assertMemoryLeak(() -> {
            createSourceTable();
            execute("CREATE TABLE prices (ts TIMESTAMP, g SYMBOL, price LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO prices VALUES
                    ('2026-05-12T00:00:00.000000Z', NULL, 7),
                    ('2026-05-12T00:00:00.100000Z', 'aa', 11),
                    ('2026-05-12T00:00:00.200000Z', 'bb', 13),
                    ('2026-05-12T00:00:00.300000Z', 'cc', 17),
                    ('2026-05-12T00:00:00.400000Z', 'dd', 19)
                    """);
            String firstOfLag = "SELECT ts, first(g) g FROM (SELECT ts, lag(a) OVER (ORDER BY rn) g FROM src ORDER BY ts) SAMPLE BY 2s FILL(NULL)";
            try (RecordCursorFactory factory = select(firstOfLag)) {
                Assert.assertTrue(factory.getMetadata().isSymbolTableStatic(1));
            }
            String actual1 = "SELECT w.ts, sum(p.price) total FROM (" + firstOfLag + ") w " +
                    "WINDOW JOIN prices p ON (w.g = p.g) " +
                    "RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING";
            String oracle1 = "SELECT w.ts, sum(p.price) total FROM (" + firstOfLag + ") w " +
                    "WINDOW JOIN prices p ON (w.g::VARCHAR = p.g::VARCHAR) " +
                    "RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING";
            assertSqlCursors(oracle1, actual1);

            String lagOfFirst = "SELECT ts, lag(g) OVER (ORDER BY ts) g FROM (SELECT ts, first(a) g FROM src SAMPLE BY 1s FILL(NULL)) ORDER BY ts";
            try (RecordCursorFactory factory = select(lagOfFirst)) {
                Assert.assertTrue(factory.getMetadata().isSymbolTableStatic(1));
            }
            String actual2 = "SELECT w.ts, sum(p.price) total FROM (" + lagOfFirst + ") w " +
                    "WINDOW JOIN prices p ON (w.g = p.g) " +
                    "RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING";
            String oracle2 = "SELECT w.ts, sum(p.price) total FROM (" + lagOfFirst + ") w " +
                    "WINDOW JOIN prices p ON (w.g::VARCHAR = p.g::VARCHAR) " +
                    "RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING";
            assertSqlCursors(oracle2, actual2);
        });
    }

    @Test
    public void testCorrelatedFullOuterJoinAndUnionWithSymbolAggregates() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (id INT, s SYMBOL NOCACHE)");
            execute("INSERT INTO outer_t VALUES (1, 'aa'), (2, 'bb'), (3, 'cc')");
            execute("CREATE TABLE left_t (id INT, k INT)");
            execute("INSERT INTO left_t VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE right_t (id INT, k INT)");
            execute("INSERT INTO right_t VALUES (2, 20), (3, 30)");

            // FULL OUTER JOIN introduces a CASE carrier (dynamic SYMBOL), flipping first(s) from static to dynamic.
            String fullJoinFirst = """
                    SELECT o.id, lat.g
                    FROM outer_t o
                    CROSS JOIN LATERAL (
                        SELECT first(sub.s) g FROM (
                            SELECT o.s s
                            FROM left_t l FULL OUTER JOIN right_t r ON l.id = r.id
                            WHERE coalesce(l.id, r.id) = o.id
                        ) sub
                    ) lat
                    ORDER BY o.id
                    """;
            String fullJoinOracle = """
                    SELECT o.id, lat.g
                    FROM outer_t o
                    CROSS JOIN LATERAL (
                        SELECT first(sub.s::VARCHAR) g FROM (
                            SELECT o.s s
                            FROM left_t l FULL OUTER JOIN right_t r ON l.id = r.id
                            WHERE coalesce(l.id, r.id) = o.id
                        ) sub
                    ) lat
                    ORDER BY o.id
                    """;
            String fullJoinFirstAsVarchar = "SELECT id, g::VARCHAR g FROM (" + fullJoinFirst + ")";
            assertSqlCursors(fullJoinOracle, fullJoinFirstAsVarchar);
            assertQuery(fullJoinFirst)
                    .noLeakCheck()
                    .returns("""
                            id\tg
                            1\taa
                            2\tbb
                            3\tcc
                            """);

            // FULL OUTER JOIN with lag(s) OVER (...)
            String fullJoinLag = """
                    SELECT o.id, lat.g
                    FROM outer_t o
                    CROSS JOIN LATERAL (
                        SELECT lag(sub.s, 0) OVER (ORDER BY sub.k) g FROM (
                            SELECT o.s s, coalesce(l.id, r.id) k
                            FROM left_t l FULL OUTER JOIN right_t r ON l.id = r.id
                            WHERE coalesce(l.id, r.id) = o.id
                        ) sub
                    ) lat
                    ORDER BY o.id
                    """;
            assertQuery(fullJoinLag)
                    .noLeakCheck()
                    .returns("""
                            id\tg
                            1\taa
                            2\tbb
                            3\tcc
                            """);

            // UNION inside correlated LATERAL also carries outer_t.s as dynamic SYMBOL.
            String unionFirst = """
                    SELECT o.id, lat.g
                    FROM outer_t o
                    CROSS JOIN LATERAL (
                        SELECT first(sub.s) g FROM (
                            SELECT id, o.s s FROM left_t WHERE id = o.id
                            UNION
                            SELECT id, o.s s FROM right_t WHERE id = o.id
                        ) sub
                    ) lat
                    ORDER BY o.id
                    """;
            assertQuery(unionFirst)
                    .noLeakCheck()
                    .returns("""
                            id\tg
                            1\taa
                            2\tbb
                            3\tcc
                            """);
        });
    }

    @Test
    public void testFullFatTemporalJoinFeedingWindowJoinAndAggregate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m_str (ts TIMESTAMP, k STRING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO m_str VALUES
                    ('2026-05-12T00:00:01.000000Z', 'aa'),
                    ('2026-05-12T00:00:02.000000Z', 'bb')
                    """);
            execute("CREATE TABLE m_sym (ts TIMESTAMP, k SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO m_sym VALUES
                    ('2026-05-12T00:00:01.000000Z', 'aa'),
                    ('2026-05-12T00:00:02.000000Z', 'bb')
                    """);
            execute("CREATE TABLE s_sym (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO s_sym VALUES
                    ('2026-05-12T00:00:01.000000Z', 'aa', 10),
                    ('2026-05-12T00:00:02.000000Z', 'bb', 20)
                    """);
            execute("CREATE TABLE prices (ts TIMESTAMP, k SYMBOL, price LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO prices VALUES
                    ('2026-05-12T00:00:00.000000Z', 'aa', 100),
                    ('2026-05-12T00:00:00.000000Z', 'bb', 200)
                    """);

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                // Master STRING joined full-fat ASOF to slave static SYMBOL: slave key becomes dynamic SYMBOL.
                String strToSym = """
                        SELECT w.ts, sum(p.price) total FROM (
                            SELECT m.ts, s.k FROM m_str m ASOF JOIN s_sym s ON (m.k = s.k)
                        ) w
                        WINDOW JOIN prices p ON (w.k = p.k)
                        RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING
                        """;
                assertQuery(strToSym)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\ttotal
                                2026-05-12T00:00:01.000000Z\t100
                                2026-05-12T00:00:02.000000Z\t200
                                """);

                // Master dynamic SYMBOL joined full-fat ASOF to slave static SYMBOL, then aggregated with first(k).
                String dynToStatic = """
                        SELECT first(k) g FROM (
                            SELECT m.ts, s.k
                            FROM (SELECT ts, k::STRING::SYMBOL k FROM m_sym) m
                            ASOF JOIN s_sym s ON (m.k = s.k)
                        )
                        """;
                assertQuery(dynToStatic)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                g
                                aa
                                """);

                // Master static SYMBOL joined full-fat ASOF to slave dynamic SYMBOL, then feeding WINDOW JOIN.
                String staticToDyn = """
                        SELECT w.ts, sum(p.price) total FROM (
                            SELECT m.ts, s.k
                            FROM m_sym m
                            ASOF JOIN (SELECT ts, k::STRING::SYMBOL k, v FROM s_sym) s ON (m.k = s.k)
                        ) w
                        WINDOW JOIN prices p ON (w.k = p.k)
                        RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING
                        """;
                assertQuery(staticToDyn)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\ttotal
                                2026-05-12T00:00:01.000000Z\t100
                                2026-05-12T00:00:02.000000Z\t200
                                """);
            }
        });
    }

    @Test
    public void testWindowJoinMasterGeneratedNull() throws Exception {
        assertMemoryLeak(() -> {
            createSourceTable();
            execute("CREATE TABLE prices (ts TIMESTAMP, g SYMBOL, price LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO prices VALUES
                    ('2026-05-12T00:00:00.000000Z', NULL, 7),
                    ('2026-05-12T00:00:00.100000Z', 'cc', 17),
                    ('2026-05-12T00:00:00.200000Z', 'bb', 13),
                    ('2026-05-12T00:00:00.300000Z', 'aa', 11)
                    """);
            for (String function : List.of("lag", "lead")) {
                assertQuery("SELECT w.rn, sum(p.price) total FROM " +
                        "(SELECT ts, rn, " + function + "(a) OVER (ORDER BY rn) g FROM src ORDER BY ts) w " +
                        "WINDOW JOIN prices p ON (w.g = p.g) " +
                        "RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Window Fast Join", "CachedWindowLight")
                        .withBatchPlanContaining("Window Join", "Cached Window")
                        .returns(function.equals("lag")
                                ? """
                                rn\ttotal
                                1\t7
                                2\t11
                                3\t13
                                4\t17
                                """
                                : """
                                rn\ttotal
                                1\t13
                                2\t17
                                3\tnull
                                4\t7
                                """);
            }
        });
    }

    @Test
    public void testAsOfAndLtWrapOverJoinStaticSymbolTableIncludesNull() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m_sym (ts TIMESTAMP, id INT, k SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO m_sym VALUES
                    ('2026-05-12T00:00:01.000000Z', 1, 'aa'),
                    ('2026-05-12T00:00:02.000000Z', 2, 'bb'),
                    ('2026-05-12T00:00:05.000000Z', 3, 'aa')
                    """);
            execute("CREATE TABLE q1 (ts TIMESTAMP, k SYMBOL, tag SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO q1 VALUES ('2026-05-12T00:00:03.000000Z', 'aa', 't1')");
            execute("CREATE TABLE q2 (ts TIMESTAMP, k SYMBOL, tag SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO q2 VALUES ('2026-05-12T00:00:04.000000Z', 'bb', 't2')");
            execute("CREATE TABLE prices (ts TIMESTAMP, k SYMBOL, price INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO prices VALUES
                    ('2026-05-12T00:00:00.000000Z', NULL, 7),
                    ('2026-05-12T00:00:00.500000Z', 'aa', 11),
                    ('2026-05-12T00:00:00.600000Z', 'bb', 13),
                    ('2026-05-12T00:00:00.700000Z', 't1', 19),
                    ('2026-05-12T00:00:00.800000Z', 't2', 23)
                    """);
            execute("CREATE TABLE prices_v AS (SELECT ts, k::VARCHAR k, price FROM prices) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE prices_after (ts TIMESTAMP, k SYMBOL, price LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO prices_after VALUES
                    ('2026-05-12T00:00:10.000000Z', NULL, 7),
                    ('2026-05-12T00:00:10.100000Z', 'aa', 11),
                    ('2026-05-12T00:00:10.200000Z', 'bb', 13),
                    ('2026-05-12T00:00:10.300000Z', 'cc', 17),
                    ('2026-05-12T00:00:10.400000Z', 'dd', 19)
                    """);
            execute("CREATE TABLE prices_after_v AS (SELECT ts, k::VARCHAR k, price FROM prices_after) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

            final String dynSlave = "((SELECT ts, k, tag FROM q1 UNION ALL SELECT ts, k, tag FROM q2 ORDER BY ts) TIMESTAMP(ts))";
            for (String joinType : List.of("ASOF JOIN", "LT JOIN")) {
                final String baseJoin = "SELECT m.ts, m.id, m.k mk, s.k sk, s.tag stag FROM m_sym m " +
                        joinType + " " + dynSlave + " s ON (m.k = s.k)";
                try (RecordCursorFactory factory = select(baseJoin); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // Master column is never null-extended; wrapped slave key is static and includes NULL;
                    // UNION ALL non-key slave symbol column remains dynamic.
                    Assert.assertFalse(SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(2)).containsNullValue());
                    Assert.assertTrue(SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(3)).containsNullValue());
                    Assert.assertFalse(cursor.getSymbolTable(4) instanceof StaticSymbolTable);
                    assertClonedSymbolTableContainsNull(cursor, 2, false);
                    assertClonedSymbolTableContainsNull(cursor, 3, true);
                }

                // Also test static non-key slave symbol column through full-fat wrap-over cursor (via SAMPLE BY slave).
                final String sampleSlave = "(SELECT ts, k, first(tag) tag FROM q1 SAMPLE BY 1s)";
                final String sampleJoin = "SELECT m.ts, m.id, m.k mk, s.k sk, s.tag stag FROM m_sym m " +
                        joinType + " " + sampleSlave + " s ON (m.k = s.k)";
                try (RecordCursorFactory factory = select(sampleJoin); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertFalse(SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(2)).containsNullValue());
                    Assert.assertTrue(SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(3)).containsNullValue());
                    Assert.assertTrue(SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(4)).containsNullValue());
                    assertClonedSymbolTableContainsNull(cursor, 2, false);
                    assertClonedSymbolTableContainsNull(cursor, 3, true);
                    assertClonedSymbolTableContainsNull(cursor, 4, true);
                }

                // Downstream WINDOW JOIN on wrapped slave key column must match NULL to NULL.
                final String winSql = "SELECT w.id, sum(p.price) total FROM (" + baseJoin + ") w " +
                        "WINDOW JOIN prices p ON (w.sk = p.k) " +
                        "RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING";
                final String winOracle = "SELECT w.id, sum(p.price) total FROM (" +
                        "SELECT m.ts, m.id, s.k::VARCHAR sk FROM m_sym m " + joinType + " " + dynSlave + " s ON (m.k = s.k)) w " +
                        "WINDOW JOIN prices_v p ON (w.sk = p.k) " +
                        "RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING";
                assertQuery(winSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Window Fast Join")
                        .withBatchPlanContaining("Window Join", "Merge Union All")
                        .returns("""
                                id\ttotal
                                1\t7
                                2\t7
                                3\t11
                                """);
                assertSqlCursors(winOracle, winSql);

                // Downstream ASOF JOIN with wrapped join on slave side must match NULL to NULL.
                final String asofSql = "SELECT p.price, w.id FROM prices_after p ASOF JOIN (" +
                        "SELECT m.ts, m.id, s.k sk FROM m_sym m " + joinType + " " + dynSlave + " s ON (m.k = s.k)) w " +
                        "ON (p.k = w.sk)";
                final String asofOracle = "SELECT p.price, w.id FROM prices_after_v p ASOF JOIN (" +
                        "SELECT m.ts, m.id, s.k::VARCHAR sk FROM m_sym m " + joinType + " " + dynSlave + " s ON (m.k = s.k)) w " +
                        "ON (p.k = w.sk)";
                assertSqlCursors(asofOracle, asofSql);
                assertQuery("SELECT count() c FROM (" + asofSql + ") WHERE price = 7 AND id IS NOT NULL")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                c
                                1
                                """);
            }
        });
    }

    @Test
    public void testOuterAndTemporalJoinsIncludeNullOnNullExtendedSides() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (ts TIMESTAMP, id INT, k SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO l VALUES
                    ('2026-05-12T00:00:01.000000Z', 1, 'aa'),
                    ('2026-05-12T00:00:02.000000Z', 2, 'bb'),
                    ('2026-05-12T00:00:04.000000Z', 3, 'cc')
                    """);
            execute("CREATE TABLE r (ts TIMESTAMP, id INT, k SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO r VALUES
                    ('2026-05-12T00:00:02.000000Z', 2, 'bb'),
                    ('2026-05-12T00:00:03.000000Z', 4, 'dd')
                    """);
            execute("CREATE TABLE prices (ts TIMESTAMP, k SYMBOL, price INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO prices VALUES
                    ('2026-05-12T00:00:00.000000Z', NULL, 7),
                    ('2026-05-12T00:00:00.100000Z', 'aa', 11),
                    ('2026-05-12T00:00:00.200000Z', 'bb', 13),
                    ('2026-05-12T00:00:00.300000Z', 'cc', 17),
                    ('2026-05-12T00:00:00.400000Z', 'dd', 19)
                    """);
            execute("CREATE TABLE prices_v AS (SELECT ts, k::VARCHAR k, price FROM prices) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE prices_after (ts TIMESTAMP, k SYMBOL, price LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO prices_after VALUES
                    ('2026-05-12T00:00:10.000000Z', NULL, 7),
                    ('2026-05-12T00:00:10.100000Z', 'aa', 11),
                    ('2026-05-12T00:00:10.200000Z', 'bb', 13),
                    ('2026-05-12T00:00:10.300000Z', 'cc', 17),
                    ('2026-05-12T00:00:10.400000Z', 'dd', 19)
                    """);
            execute("CREATE TABLE prices_after_v AS (SELECT ts, k::VARCHAR k, price FROM prices_after) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

            // INNER JOIN must keep containsNullValue() == false on both sides.
            try (RecordCursorFactory factory = select("SELECT l.k lk, r.k rk FROM l INNER JOIN r ON (l.id = r.id)");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertFalse(SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(0)).containsNullValue());
                Assert.assertFalse(SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(1)).containsNullValue());
                assertClonedSymbolTableContainsNull(cursor, 0, false);
                assertClonedSymbolTableContainsNull(cursor, 1, false);
            }

            // Test every outer and temporal join feeding Window Fast Join + ASOF Join Light against ::VARCHAR oracle.
            final String[][] cases = {
                    {
                            "SELECT l.ts, l.id tag, r.k k FROM l LEFT OUTER JOIN r ON (l.id = r.id) ORDER BY l.ts",
                            "SELECT l.ts, l.id tag, r.k::VARCHAR k FROM l LEFT OUTER JOIN r ON (l.id = r.id) ORDER BY l.ts"
                    },
                    {
                            "SELECT l.ts, l.id tag, r.k k FROM l LEFT OUTER JOIN r ON (l.id = r.id AND l.id > 1) ORDER BY l.ts",
                            "SELECT l.ts, l.id tag, r.k::VARCHAR k FROM l LEFT OUTER JOIN r ON (l.id = r.id AND l.id > 1) ORDER BY l.ts"
                    },
                    {
                            "SELECT l.ts, l.id tag, r.k k FROM l LEFT OUTER JOIN r ON (l.id < r.id AND r.id = 2) ORDER BY l.ts",
                            "SELECT l.ts, l.id tag, r.k::VARCHAR k FROM l LEFT OUTER JOIN r ON (l.id < r.id AND r.id = 2) ORDER BY l.ts"
                    },
                    {
                            "SELECT r.ts, r.id tag, l.k k FROM l RIGHT OUTER JOIN r ON (l.id = r.id) ORDER BY r.ts",
                            "SELECT r.ts, r.id tag, l.k::VARCHAR k FROM l RIGHT OUTER JOIN r ON (l.id = r.id) ORDER BY r.ts"
                    },
                    {
                            "SELECT r.ts, r.id tag, l.k k FROM l RIGHT OUTER JOIN r ON (l.id = r.id AND l.id > 1) ORDER BY r.ts",
                            "SELECT r.ts, r.id tag, l.k::VARCHAR k FROM l RIGHT OUTER JOIN r ON (l.id = r.id AND l.id > 1) ORDER BY r.ts"
                    },
                    {
                            "SELECT r.ts, r.id tag, l.k k FROM l RIGHT OUTER JOIN r ON (l.id < r.id AND l.id = 2) ORDER BY r.ts",
                            "SELECT r.ts, r.id tag, l.k::VARCHAR k FROM l RIGHT OUTER JOIN r ON (l.id < r.id AND l.id = 2) ORDER BY r.ts"
                    },
                    {
                            "SELECT coalesce(l.ts, r.ts) ts, coalesce(l.id, r.id) tag, r.k k FROM l FULL OUTER JOIN r ON (l.id = r.id) ORDER BY ts",
                            "SELECT coalesce(l.ts, r.ts) ts, coalesce(l.id, r.id) tag, r.k::VARCHAR k FROM l FULL OUTER JOIN r ON (l.id = r.id) ORDER BY ts"
                    },
                    {
                            "SELECT coalesce(l.ts, r.ts) ts, coalesce(l.id, r.id) tag, l.k k FROM l FULL OUTER JOIN r ON (l.id = r.id) ORDER BY ts",
                            "SELECT coalesce(l.ts, r.ts) ts, coalesce(l.id, r.id) tag, l.k::VARCHAR k FROM l FULL OUTER JOIN r ON (l.id = r.id) ORDER BY ts"
                    },
                    {
                            "SELECT coalesce(l.ts, r.ts) ts, coalesce(l.id, r.id) tag, l.k k FROM l FULL OUTER JOIN r ON (l.id = r.id AND l.id > 1) ORDER BY ts",
                            "SELECT coalesce(l.ts, r.ts) ts, coalesce(l.id, r.id) tag, l.k::VARCHAR k FROM l FULL OUTER JOIN r ON (l.id = r.id AND l.id > 1) ORDER BY ts"
                    },
                    {
                            "SELECT coalesce(l.ts, r.ts) ts, coalesce(l.id, r.id) tag, l.k k FROM l FULL OUTER JOIN r ON (l.id < r.id AND l.id = 2) ORDER BY ts",
                            "SELECT coalesce(l.ts, r.ts) ts, coalesce(l.id, r.id) tag, l.k::VARCHAR k FROM l FULL OUTER JOIN r ON (l.id < r.id AND l.id = 2) ORDER BY ts"
                    },
                    {
                            "SELECT l.ts, l.id tag, s.k k FROM l LEFT JOIN LATERAL (SELECT r.k FROM r WHERE r.id = l.id) s ON true ORDER BY l.ts",
                            "SELECT l.ts, l.id tag, s.k::VARCHAR k FROM l LEFT JOIN LATERAL (SELECT r.k FROM r WHERE r.id = l.id) s ON true ORDER BY l.ts"
                    },
                    {
                            "SELECT coalesce(l.ts, r.ts) ts, coalesce(l.id, r.id) tag, r.k k FROM l SPLICE JOIN r ON (l.k = r.k) ORDER BY ts",
                            "SELECT coalesce(l.ts, r.ts) ts, coalesce(l.id, r.id) tag, r.k::VARCHAR k FROM l SPLICE JOIN r ON (l.k = r.k) ORDER BY ts"
                    },
                    {
                            "SELECT coalesce(l.ts, r.ts) ts, coalesce(l.id, r.id) tag, l.k k FROM l SPLICE JOIN r ON (l.k = r.k) ORDER BY ts",
                            "SELECT coalesce(l.ts, r.ts) ts, coalesce(l.id, r.id) tag, l.k::VARCHAR k FROM l SPLICE JOIN r ON (l.k = r.k) ORDER BY ts"
                    },
                    {
                            "SELECT l.ts, l.id tag, r.k k FROM l ASOF JOIN r ON (l.k = r.k)",
                            "SELECT l.ts, l.id tag, r.k::VARCHAR k FROM l ASOF JOIN r ON (l.k = r.k)"
                    },
                    {
                            "SELECT l.ts, l.id tag, r.k k FROM l ASOF JOIN r",
                            "SELECT l.ts, l.id tag, r.k::VARCHAR k FROM l ASOF JOIN r"
                    },
                    {
                            "SELECT l.ts, l.id tag, r.k k FROM l LT JOIN r ON (l.k = r.k)",
                            "SELECT l.ts, l.id tag, r.k::VARCHAR k FROM l LT JOIN r ON (l.k = r.k)"
                    },
                    {
                            "SELECT r.ts, r.id tag, l.k k FROM l RIGHT OUTER JOIN (SELECT ts, id, k FROM r UNION ALL SELECT ts, id, k FROM r WHERE id > 100) r ON (l.id = r.id) ORDER BY r.ts",
                            "SELECT r.ts, r.id tag, l.k::VARCHAR k FROM l RIGHT OUTER JOIN (SELECT ts, id, k FROM r UNION ALL SELECT ts, id, k FROM r WHERE id > 100) r ON (l.id = r.id) ORDER BY r.ts"
                    },
                    {
                            "SELECT l.ts, l.id tag, r.k k FROM l LT JOIN r",
                            "SELECT l.ts, l.id tag, r.k::VARCHAR k FROM l LT JOIN r"
                    }
            };

            for (String[] tc : cases) {
                final String sub = tc[0];
                final String oracleSub = tc[1];
                final String winSql = "SELECT w.tag, sum(p.price) total FROM (" + sub + ") w " +
                        "WINDOW JOIN prices p ON (w.k = p.k) " +
                        "RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING";
                final String winOracle = "SELECT w.tag, sum(p.price) total FROM (" + oracleSub + ") w " +
                        "WINDOW JOIN prices_v p ON (w.k = p.k) " +
                        "RANGE BETWEEN 1 DAY PRECEDING AND 0 FOLLOWING EXCLUDE PREVAILING";
                assertSqlCursors(winOracle, winSql);

                final String asofSql = "SELECT p.price, w.tag FROM prices_after p ASOF JOIN (" + sub + ") w ON (p.k = w.k)";
                final String asofOracle = "SELECT p.price, w.tag FROM prices_after_v p ASOF JOIN (" + oracleSub + ") w ON (p.k = w.k)";
                assertSqlCursors(asofOracle, asofSql);
                // Ensure the NULL key row actually matched a NULL-extended joined row (price=7 has k=NULL).
                assertQuery("SELECT count() c FROM (" + asofSql + ") WHERE price = 7 AND tag IS NOT NULL")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                c
                                1
                                """);
            }

            // Exercise AbstractAsOfJoinFastRecordCursor's getSymbolTable() and newSymbolTable()
            // wraps directly, plus chained AsOf Join Fast execution against the ::VARCHAR oracle.
            final String[][] fastAsofCases = {
                    {
                            "SELECT l.ts, l.id tag, r.k k FROM l ASOF JOIN r ON (l.k = r.k)",
                            "SELECT l.ts, l.id tag, r.k::VARCHAR k FROM l ASOF JOIN r ON (l.k = r.k)",
                            "2"
                    },
                    {
                            "SELECT l.ts, l.id tag, r.k k FROM l ASOF JOIN r",
                            "SELECT l.ts, l.id tag, r.k::VARCHAR k FROM l ASOF JOIN r",
                            "1"
                    }
            };
            for (String[] tc : fastAsofCases) {
                assertQuery(tc[0])
                        .noLeakCheck()
                        .withBatchPlanContaining("Asof Join Frame Lookup")
                        .assertsPlanContaining("AsOf Join Fast");
                try (RecordCursorFactory factory = select(tc[0]);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(2)).containsNullValue());
                    assertClonedSymbolTableContainsNull(cursor, 2, true);
                }

                final String downstreamFastAsof = "SELECT w.tag, p.price FROM (" + tc[0] + ") w ASOF JOIN prices p ON (w.k = p.k)";
                final String downstreamOracle = "SELECT w.tag, p.price FROM (" + tc[1] + ") w ASOF JOIN prices_v p ON (w.k = p.k)";
                assertQuery(downstreamFastAsof)
                        .noLeakCheck()
                        .withBatchPlanContaining("Asof Join Frame Lookup", "condition: w.k = p.k")
                        .assertsPlanContaining("""
                                SelectedRecord
                                    AsOf Join Fast
                                      condition: p.k=w.k
                                        SelectedRecord
                                            AsOf Join Fast""");
                assertSqlCursors(downstreamOracle, downstreamFastAsof);
                assertQuery("SELECT count() c FROM (" + downstreamFastAsof + ") WHERE price = 7")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("c\n" + tc[2] + "\n");
            }
        });
    }

    @Test
    public void testOrderByOuterJoinedSymbolUsesReaderOrderAndSkipsViews() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (id INT)");
            execute("INSERT INTO l VALUES (1), (2), (3), (4)");
            execute("CREATE TABLE r (id INT, sym SYMBOL)");
            execute("INSERT INTO r VALUES (1, 'cc'), (2, 'aa'), (3, 'bb')");

            // Direct SortKeyEncoder.buildRankMap check: unwraps NullIncludingSymbolTable over a
            // SymbolMapReader (reusing cached reader sort order), but leaves a wrapped
            // SymbolTableView on the local sort path.
            // SymbolMapReader direct cast requires a legacy table-scan cursor.
            withQueryEngine(QueryEngine.LEGACY, () -> {
                try (
                        RecordCursorFactory factory = select("SELECT sym FROM r");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                        DirectIntList rankMap = new DirectIntList(8, MemoryTag.NATIVE_DEFAULT, true)
                ) {
                    final SymbolMapReader reader = (SymbolMapReader) cursor.getSymbolTable(0);
                    final SymbolTable wrappedView = NullIncludingSymbolTable.wrapOwned(reader.newSymbolTableView());
                    SymbolMapReaderImpl.isKeySortCounterEnabled = true;
                    try {
                        SymbolMapReaderImpl.testKeySorts.set(0);
                        SortKeyEncoder.buildRankMap(wrappedView, rankMap);
                        Assert.assertEquals(0, SymbolMapReaderImpl.testKeySorts.get());
                        Assert.assertEquals(3, rankMap.size());
                        Assert.assertEquals(3, rankMap.get(0)); // 'cc'
                        Assert.assertEquals(1, rankMap.get(1)); // 'aa'
                        Assert.assertEquals(2, rankMap.get(2)); // 'bb'

                        final NullIncludingSymbolTable wrappedReader = new NullIncludingSymbolTable(reader, false, true);
                        SortKeyEncoder.buildRankMap(wrappedReader, rankMap);
                        SortKeyEncoder.buildRankMap(wrappedReader, rankMap);
                        Assert.assertEquals(1, SymbolMapReaderImpl.testKeySorts.get());
                        Assert.assertEquals(3, rankMap.size());
                        Assert.assertEquals(3, rankMap.get(0));
                        Assert.assertEquals(1, rankMap.get(1));
                        Assert.assertEquals(2, rankMap.get(2));
                    } finally {
                        SymbolMapReaderImpl.isKeySortCounterEnabled = false;
                        Misc.freeIfCloseable(wrappedView);
                    }
                }
            });

            final String ascSql = "SELECT l.id, r.sym FROM l LEFT OUTER JOIN r ON (l.id = r.id) ORDER BY r.sym ASC, l.id ASC";
            final String ascOracle = "SELECT l.id, r.sym::VARCHAR sym FROM l LEFT OUTER JOIN r ON (l.id = r.id) ORDER BY sym ASC, l.id ASC";
            assertSqlCursors(ascOracle, "SELECT id, sym::VARCHAR sym FROM (" + ascSql + ")");
            assertQuery(ascSql)
                    .noLeakCheck()
                    .returns("""
                            id\tsym
                            4\t
                            2\taa
                            3\tbb
                            1\tcc
                            """);

            final String descSql = "SELECT l.id, r.sym FROM l LEFT OUTER JOIN r ON (l.id = r.id) ORDER BY r.sym DESC, l.id ASC";
            final String descOracle = "SELECT l.id, r.sym::VARCHAR sym FROM l LEFT OUTER JOIN r ON (l.id = r.id) ORDER BY sym DESC, l.id ASC";
            assertSqlCursors(descOracle, "SELECT id, sym::VARCHAR sym FROM (" + descSql + ")");
            assertQuery(descSql)
                    .noLeakCheck()
                    .returns("""
                            id\tsym
                            1\tcc
                            3\tbb
                            2\taa
                            4\t
                            """);
        });
    }

    private static void assertClonedSymbolTableContainsNull(RecordCursor cursor, int columnIndex, boolean expected) {
        final SymbolTable cloned = cursor.newSymbolTable(columnIndex);
        try {
            Assert.assertEquals(expected, SymbolJoinKeyMapping.toStaticSymbolTable(cloned).containsNullValue());
        } finally {
            Misc.freeIfCloseable(cloned);
        }
    }

    private static void assertSymbolTable(StaticSymbolTable source, StaticSymbolTable table, boolean hasNull) {
        Assert.assertEquals(hasNull, table.containsNullValue());
        Assert.assertEquals(source.getSymbolCount(), table.getSymbolCount());
        Assert.assertEquals(source.getSymbolTableGeneration(), table.getSymbolTableGeneration());
        Assert.assertEquals(SymbolTable.VALUE_IS_NULL, table.keyOf(null));
        Assert.assertNull(table.valueOf(SymbolTable.VALUE_IS_NULL));
        Assert.assertNull(table.valueBOf(SymbolTable.VALUE_IS_NULL));
        Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, table.keyOf("absent"));
        for (int key = 0; key < source.getSymbolCount(); key++) {
            String value = source.valueOf(key).toString();
            TestUtils.assertEquals(value, table.valueOf(key));
            Assert.assertEquals(key, table.keyOf(value));
        }
    }

    private void assertAsOfJoin(boolean isLight) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, isLight);
        assertMemoryLeak(() -> {
            createSourceTable();
            execute("CREATE TABLE probe (ts TIMESTAMP, id INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            // Different key order from src, plus a missing key and a NULL absent from src's dictionary.
            execute("""
                    INSERT INTO probe VALUES
                    ('2026-05-12T00:00:09.000000Z', 1, 'bb'),
                    ('2026-05-12T00:00:10.000000Z', 2, 'aa'),
                    ('2026-05-12T00:00:11.000000Z', 3, NULL),
                    ('2026-05-12T00:00:12.000000Z', 4, 'absent')
                    """);
            for (String function : List.of("lag", "lead")) {
                for (boolean isPartitioned : new boolean[]{false, true}) {
                    String expected = function.equals("lag")
                            ? (isPartitioned ? """
                            id\trn
                            1\t4
                            2\t3
                            3\t2
                            4\tnull
                            """ : """
                            id\trn
                            1\t3
                            2\t2
                            3\t1
                            4\tnull
                            """)
                            : (isPartitioned ? """
                            id\trn
                            1\tnull
                            2\tnull
                            3\t4
                            4\tnull
                            """ : """
                            id\trn
                            1\t1
                            2\tnull
                            3\t4
                            4\tnull
                            """);
                    for (String nullTreatment : List.of("", "IGNORE NULLS")) {
                        String window = "SELECT ts, rn, " + function + "(a) " + nullTreatment + " OVER (" +
                                (isPartitioned ? "PARTITION BY grp " : "") + "ORDER BY rn) g FROM src ORDER BY ts";
                        for (String type : List.of("SYMBOL", "STRING", "VARCHAR")) {
                            assertQuery("SELECT p.id, w.rn FROM (SELECT ts, id, g::" + type + " g FROM probe) p " +
                                    "ASOF JOIN (" + window + ") w ON (p.g = w.g)")
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .withPlanContaining("AsOf Join Light", isLight ? "CachedWindowLight\n" : "CachedWindow\n")
                                    .withBatchPlanContaining("Asof Join Sweep", "Cached Window")
                                    .returns(expected);
                        }
                    }
                }
            }
        });
    }

    private void createSourceTable() throws Exception {
        execute("CREATE TABLE src (ts TIMESTAMP, a SYMBOL NOCACHE, grp SYMBOL, rn INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("""
                INSERT INTO src VALUES
                ('2026-05-12T00:00:01.000000Z', 'aa', 'x', 1),
                ('2026-05-12T00:00:02.000000Z', 'bb', 'y', 2),
                ('2026-05-12T00:00:03.000000Z', 'cc', 'x', 3),
                ('2026-05-12T00:00:04.000000Z', 'dd', 'y', 4)
                """);
    }
}
