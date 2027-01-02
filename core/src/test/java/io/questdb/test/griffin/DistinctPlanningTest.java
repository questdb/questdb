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

import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.std.Misc;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class DistinctPlanningTest extends AbstractCairoTest {
    @Test
    public void testComputedOrderExpressionsPreserveDirectDistinctTuple() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertRowsOnly("SELECT DISTINCT id+1 AS v, max(id) OVER () m FROM lp_distinct ORDER BY id+1", """
                    v	m
                    null	3
                    2	3
                    3	3
                    4	3
                    """);
            assertRowsOnly("SELECT DISTINCT id, max(id) OVER () m FROM lp_distinct ORDER BY id+1", """
                    id	m
                    null	3
                    1	3
                    2	3
                    3	3
                    """);
            assertRowsOnly("SELECT DISTINCT id AS v, max(id) OVER () m FROM lp_distinct ORDER BY v+1", """
                    v	m
                    null	3
                    1	3
                    2	3
                    3	3
                    """);
            assertRowsOnly("SELECT DISTINCT id+1 AS v, max(id) OVER () m FROM lp_distinct ORDER BY v DESC", """
                    v	m
                    4	3
                    3	3
                    2	3
                    null	3
                    """);
            assertRowsOnly("SELECT DISTINCT id AS v, max(id) OVER () m FROM lp_distinct ORDER BY lp_distinct.id", """
                    v	m
                    null	3
                    1	3
                    2	3
                    3	3
                    """);
            assertRowsOnly("SELECT DISTINCT sym,id, max(id) OVER () m FROM lp_distinct ORDER BY 2,1", """
                    sym	id	m
                    	null	3
                    A	1	3
                    B	1	3
                    B	2	3
                    C	3	3
                    """);
        });
    }

    @Test
    public void testEqualityTupleSurvivesOuterPruningAndFilter() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertRowsOnly(
                    "SELECT id FROM (SELECT DISTINCT id,sym, max(id) OVER () m FROM lp_distinct) ORDER BY id",
                    """
                            id
                            null
                            1
                            1
                            2
                            3
                            """
            );
            assertRowsOnly(
                    "SELECT id FROM (SELECT DISTINCT id,sym, max(id) OVER () m FROM lp_distinct) WHERE id>1 ORDER BY id",
                    """
                            id
                            2
                            3
                            """
            );
            assertRowsOnly(
                    "SELECT 7 AS v FROM (SELECT DISTINCT id,sym, max(id) OVER () m FROM lp_distinct)",
                    """
                            v
                            7
                            7
                            7
                            7
                            7
                            """
            );
        });
    }

    @Test
    public void testDistinctOverLatestByWithoutTimestampKeepsOuterOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 'b', 1.0),
                    ('2024-01-01T00:00:01.000000Z', 'c', 2.0),
                    ('2024-01-01T00:00:02.000000Z', 'a', 3.0),
                    ('2024-01-01T00:00:03.000000Z', 'c', 4.0),
                    ('2024-01-01T00:00:04.000000Z', 'b', 5.0),
                    ('2024-01-01T00:00:05.000000Z', 'a', 6.0)
                    """);
            final String distinct = """
                    SELECT DISTINCT ts, k, sum(s) OVER (PARTITION BY k) AS s2
                    FROM (
                        SELECT ts, k, s FROM (SELECT ts, k, sum(v) OVER (PARTITION BY k) AS s FROM t)
                        LATEST ON ts PARTITION BY k
                    )""";
            assertQuery("SELECT * FROM (" + distinct + ") ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlanContaining("""
                            Encode sort
                              keys: [ts]
                                Distinct
                            """)
                    .withBatchPlanContaining("Sort", "Distinct", "0 - keys: [ts]")
                    .returns("""
                            ts	k	s2
                            2024-01-01T00:00:03.000000Z	c	6.0
                            2024-01-01T00:00:04.000000Z	b	6.0
                            2024-01-01T00:00:05.000000Z	a	9.0
                            """);
            assertQuery("SELECT ts, k, sum(s2) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS c FROM ("
                    + distinct + " ORDER BY ts)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts	k	c
                            2024-01-01T00:00:03.000000Z	c	6.0
                            2024-01-01T00:00:04.000000Z	b	12.0
                            2024-01-01T00:00:05.000000Z	a	21.0
                            """);
            assertQuery("SELECT ts, count() FROM (" + distinct + " ORDER BY ts) SAMPLE BY 2s")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts	count
                            2024-01-01T00:00:02.000000Z	1
                            2024-01-01T00:00:04.000000Z	2
                            """);
        });
    }

    @Test
    public void testGenericDistinctNullsSymbolsAndVariableColumns() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertRowsOnly(
                    "SELECT DISTINCT id,sym,label,note, max(id) OVER () m FROM lp_distinct ORDER BY id,sym",
                    """
                            id	sym	label	note	m
                            null				3
                            1	A	a	alpha	3
                            1	B	b	beta	3
                            2	B	b	beta	3
                            3	C	c	café	3
                            """
            );
            assertRowsOnly("SELECT DISTINCT id, max(id) OVER () m FROM lp_distinct", """
                    id	m
                    3	3
                    1	3
                    null	3
                    2	3
                    """);
            assertPlan(
                    "SELECT DISTINCT id, max(id) OVER () m FROM lp_distinct",
                    "Distinct",
                    "DistinctTimeSeries",
                    "Group By",
                    "Distinct"
            );
        });
    }

    @Test
    public void testLimitAdviceDoesNotReplaceLimit() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertRowsOnly("SELECT DISTINCT id, max(id) OVER () m FROM lp_distinct LIMIT 2", """
                    id	m
                    3	3
                    1	3
                    """);
            assertRowsOnly("SELECT DISTINCT id, max(id) OVER () m FROM lp_distinct LIMIT 1,3", """
                    id	m
                    1	3
                    null	3
                    """);
            assertRowsOnly("SELECT DISTINCT id, max(id) OVER () m FROM lp_distinct LIMIT -2", """
                    id	m
                    null	3
                    2	3
                    """);
            assertRowsOnly("SELECT DISTINCT id, max(id) OVER () m FROM lp_distinct ORDER BY id LIMIT 2", """
                    id	m
                    null	3
                    1	3
                    """);
            assertPlan(
                    "SELECT DISTINCT id, max(id) OVER () m FROM lp_distinct LIMIT 2",
                    "earlyExit: 2",
                    "DistinctTimeSeries",
                    "1 - keys: [id, m]\n      values: []\n      limit: 2",
                    "Distinct"
            );
            // the copying sort applies the LIMIT over the rows the DISTINCT emits
            assertPlan(
                    "SELECT DISTINCT id, max(id) OVER () m FROM lp_distinct ORDER BY id LIMIT 2",
                    "Encode sort lo: 2",
                    "earlyExit",
                    "Top K",
                    "1 - keys: [id, m]\n      values: []\n      limit:"
            );
        });
    }

    @Test
    public void testOrderErrorsAndCompilerRecovers() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertErrorOnCompilerReuse("SELECT DISTINCT id, max(id) OVER () m FROM lp_distinct ORDER BY ts", 64, "ORDER BY expressions must appear in select list. Invalid column: ts");
            assertErrorOnCompilerReuse("SELECT DISTINCT id, max(id) OVER () m FROM lp_distinct ORDER BY missing", 64, "Invalid column: missing");
            assertErrorOnCompilerReuse("SELECT DISTINCT id, max(id) OVER () m FROM lp_distinct ORDER BY 3", 64, "order column position is out of range [max=2]");
        });
    }

    @Test
    public void testPreparedDistinctFactorySurvivesCompilerReuseAndClose() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            RecordCursorFactory retained = null;
            try {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    retained = compiler.compile("SELECT DISTINCT id, max(id) OVER () m FROM lp_distinct ORDER BY id", sqlExecutionContext)
                            .getRecordCursorFactory();
                    try (RecordCursorFactory other = compiler.compile("SELECT DISTINCT sym, max(id) OVER () m FROM lp_distinct LIMIT 1", sqlExecutionContext)
                            .getRecordCursorFactory()) {
                        try (RecordCursor cursor = other.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                    compiler.clear();
                }
                assertFactory(retained).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp()
                        .sizeMayVary().returns("id\tm\nnull\t3\n1\t3\n2\t3\n3\t3\n");
            } finally {
                Misc.free(retained);
            }
        });
    }

    @Test
    public void testTimeSeriesDistinctKeepsInputOrderAndFactoryChoice() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertRowsOnly("SELECT DISTINCT ts,id, max(id) OVER () m FROM lp_distinct", """
                    ts	id	m
                    2020-01-01T00:00:00.000000Z	3	3
                    2020-01-01T00:00:01.000000Z	1	3
                    2020-01-01T00:00:02.000000Z	null	3
                    2020-01-01T00:00:03.000000Z	2	3
                    2020-01-01T00:00:04.000000Z	3	3
                    """);
            assertRowsOnly("SELECT DISTINCT ts,id, max(id) OVER () m FROM lp_distinct ORDER BY ts", """
                    ts	id	m
                    2020-01-01T00:00:00.000000Z	3	3
                    2020-01-01T00:00:01.000000Z	1	3
                    2020-01-01T00:00:02.000000Z	null	3
                    2020-01-01T00:00:03.000000Z	2	3
                    2020-01-01T00:00:04.000000Z	3	3
                    """);
            assertRowsOnly("SELECT DISTINCT ts,id, max(id) OVER () m FROM lp_distinct ORDER BY ts DESC", """
                    ts	id	m
                    2020-01-01T00:00:04.000000Z	3	3
                    2020-01-01T00:00:03.000000Z	2	3
                    2020-01-01T00:00:02.000000Z	null	3
                    2020-01-01T00:00:01.000000Z	1	3
                    2020-01-01T00:00:00.000000Z	3	3
                    """);
            assertRowsOnly("SELECT DISTINCT ts,id, max(id) OVER () m FROM lp_distinct LIMIT 2", """
                    ts	id	m
                    2020-01-01T00:00:00.000000Z	3	3
                    2020-01-01T00:00:01.000000Z	1	3
                    """);
            assertPlan(
                    "SELECT DISTINCT ts,id, max(id) OVER () m FROM lp_distinct ORDER BY ts",
                    "DistinctTimeSeries",
                    "sort",
                    "Distinct",
                    "Sort"
            );
        });
    }

    @Test
    public void testTimeSeriesDistinctRecordBSurvivesHasNext() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (id INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO x VALUES
                    (3, '2020-01-01T00:00:00Z'),
                    (3, '2020-01-01T00:00:00Z'),
                    (1, '2020-01-01T00:00:01Z'),
                    (1, '2020-01-01T00:00:01Z'),
                    (null, '2020-01-01T00:00:02Z'),
                    (null, '2020-01-01T00:00:02Z'),
                    (2, '2020-01-01T00:00:03Z'),
                    (3, '2020-01-01T00:00:04Z')
                    """);
            assertQuery("SELECT DISTINCT ts, id, max(id) OVER () m FROM x")
                    .noLeakCheck()
                    .withPlanContaining("DistinctTimeSeries")
                    .withBatchPlanContaining("Distinct", "output ordered by ts")
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns("""
                            ts	id	m
                            2020-01-01T00:00:00.000000Z	3	3
                            2020-01-01T00:00:01.000000Z	1	3
                            2020-01-01T00:00:02.000000Z	null	3
                            2020-01-01T00:00:03.000000Z	2	3
                            2020-01-01T00:00:04.000000Z	3	3
                            """);
        });
    }

    private static boolean containsDistinct(LogicalPlan plan) {
        if (plan instanceof DistinctPlan) {
            return true;
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            if (containsDistinct(plan.inputAt(i))) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsDistinctGroupBy(LogicalPlan plan) {
        if (plan instanceof AggregatePlan agg && agg.getAggregates().size() == 0) {
            return true;
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            if (containsDistinctGroupBy(plan.inputAt(i))) {
                return true;
            }
        }
        return false;
    }

    private void assertErrorOnCompilerReuse(String sql, int position, String message) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            for (int reuse = 0; reuse < 2; reuse++) {
                try (RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.fail("expected ORDER BY validation failure");
                } catch (SqlException e) {
                    Assert.assertEquals(position, e.getPosition());
                    TestUtils.assertEquals(message, e.getFlyweightMessage());
                }
            }
            try (RecordCursorFactory recovered = compiler.compile("SELECT DISTINCT id FROM lp_distinct LIMIT 1", sqlExecutionContext)
                    .getRecordCursorFactory(); RecordCursor cursor = recovered.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
            }
        }
    }

    private void assertPlan(String sql, String present, String absent, String batchPresent, String batchAbsent) throws Exception {
        try (RecordCursorFactory factory = compile(sql)) {
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                // TextPlanSink omits BatchRecordCursorFactory numbered prefixes and notes; check EXPLAIN directly on BATCH.
                final String plan = TestUtils.printSqlToString(engine, sqlExecutionContext, "EXPLAIN " + sql, new StringSink());
                TestUtils.assertContains(plan, batchPresent);
                Assert.assertFalse(plan, plan.contains(batchAbsent));
            } else {
                final TextPlanSink sink = new TextPlanSink();
                sink.of(factory, sqlExecutionContext);
                TestUtils.assertContains(sink.getSink(), present);
                Assert.assertFalse(sink.getSink().toString(), sink.getSink().toString().contains(absent));
            }
        }
        assertQuery(sql)
                .noLeakCheck()
                .withBatchPlanContaining(batchPresent)
                .withBatchPlanNotContaining(batchAbsent)
                .assertsPlanContaining(present);
    }

    private RecordCursorFactory compile(String sql) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            final RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
            try {
                final LogicalPlan plan = compiler.getPlanForTesting();
                if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                    // BATCH lowers non-time-series DISTINCT to an empty-aggregate AggregatePlan rather than DistinctPlan.
                    Assert.assertTrue(containsDistinct(plan) || containsDistinctGroupBy(plan));
                } else {
                    Assert.assertTrue(containsDistinct(plan));
                }
            } catch (Throwable th) {
                factory.close();
                throw th;
            }
            return factory;
        }
    }

    private void createRows() throws Exception {
        execute("CREATE TABLE lp_distinct(id INT,sym SYMBOL,label STRING,note VARCHAR,ts TIMESTAMP) TIMESTAMP(ts)");
        execute("""
                INSERT INTO lp_distinct VALUES
                (3,'C','c','café','2020-01-01T00:00:00Z'),
                (3,'C','c','café','2020-01-01T00:00:00Z'),
                (1,'A','a','alpha','2020-01-01T00:00:01Z'),
                (1,'B','b','beta','2020-01-01T00:00:01Z'),
                (null,null,null,null,'2020-01-01T00:00:02Z'),
                (null,null,null,null,'2020-01-01T00:00:02Z'),
                (2,'B','b','beta','2020-01-01T00:00:03Z'),
                (3,'C','c','café','2020-01-01T00:00:04Z')
                """);
    }
}
