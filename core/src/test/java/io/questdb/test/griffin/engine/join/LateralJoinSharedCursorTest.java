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
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.cast.CastToSymbolDictionary;
import io.questdb.griffin.engine.functions.cast.CastToSymbolTable;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.functions.groupby.ArrayAggDoubleGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.FirstSymbolGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ModeSymbolGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MultiApproxPercentileDoubleGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MultiApproxPercentileDoublePackedGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MultiApproxPercentileLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MultiApproxPercentileLongPackedGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MultiPercentileContDoubleGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MultiPercentileDiscDoubleGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.PercentileContDoubleGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.PercentileDiscDoubleGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.PercentileDiscLongGroupByFunction;
import io.questdb.griffin.engine.functions.memoization.SymbolFunctionMemoizer;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.groupby.FastGroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.engine.groupby.MapSymbolColumn;
import io.questdb.griffin.engine.groupby.SimpleMapValue;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.engine.table.AsyncGroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.cairo.Overrides;
import io.questdb.test.tools.MutationStep;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.Closeable;
import java.util.Arrays;
import java.util.Collection;

/**
 * Runs LATERAL bodies that read a sub-query of the outer query through a shared cursor. A body that equates a column with
 * an outer column reads that column instead and joins no outer values, so the bodies that must read the shared cursor
 * correlate on BETWEEN, which selects the same rows.
 */
@RunWith(Parameterized.class)
public class LateralJoinSharedCursorTest extends AbstractCairoTest {
    private static final String CAST_SYMBOL_AGGREGATES = """
            SELECT o.grp, l.qty, l.f, l.fnn, l.la, l.lnn, l.m, l.fs, l.ms
            FROM (
                SELECT grp,
                       first(label::SYMBOL) AS f,
                       first_not_null(label::SYMBOL) AS fnn,
                       last(label::SYMBOL) AS la,
                       last_not_null(label::SYMBOL) AS lnn,
                       mode(label::SYMBOL) AS m,
                       first(sym) AS fs,
                       mode(sym) AS ms
                FROM orders
                GROUP BY grp
            ) o
            LEFT JOIN LATERAL (
                SELECT fl.qty, o.f, o.fnn, o.la, o.lnn, o.m, o.fs, o.ms FROM fills fl WHERE fl.order_id BETWEEN o.grp AND o.grp
            ) l
            ORDER BY o.grp, l.qty
            """;
    private static final String DISCARDED_BY_EMPTIED_MASTER = """
            SELECT o.id, l.v FROM o JOIN LATERAL (
                SELECT c.id v FROM (SELECT a.id, a.x FROM a WHERE a.x = o.x AND a.id > o.id) aa RIGHT JOIN c ON c.id = aa.id AND false
                UNION ALL
                SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
            ) l ORDER BY 1, 2
            """;
    private static final String DISCARDED_BY_EMPTIED_SLAVE = """
            SELECT o.id, l.v FROM o JOIN LATERAL (
                SELECT c.id v FROM c LEFT JOIN (SELECT a.id, a.x FROM a WHERE a.x = o.x AND a.id > o.id) aa ON c.id = aa.id AND false
                UNION ALL
                SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
            ) l ORDER BY 1, 2
            """;
    private static final String DISCARDED_BY_EMPTY_WINDOW_JOIN = """
            SELECT o.id, l.v FROM o JOIN LATERAL (
                SELECT tt.id v, sum(p.v) s FROM (SELECT * FROM t WHERE t.x = o.x AND t.id > o.id) tt
                WINDOW JOIN p ON (tt.x = p.x) RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING WHERE false
                UNION ALL
                SELECT b.id v, 0.0 s FROM b WHERE b.x = o.x AND b.id > o.id
            ) l ORDER BY 1, 2
            """;
    private static final String DISCARDED_BY_FILTER = """
            SELECT o.id, l.v FROM o JOIN LATERAL (
                SELECT v FROM (SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id) WHERE false
                UNION ALL
                SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
            ) l ORDER BY 1, 2
            """;
    private static final String DISCARDED_BY_JOIN_FILTER = """
            SELECT o.id, l.v FROM o JOIN LATERAL (
                SELECT a.id v FROM a JOIN c ON a.id = c.id WHERE a.x = o.x AND a.id > o.id AND false
                UNION ALL
                SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
            ) l ORDER BY 1, 2
            """;
    private final boolean enableParallelGroupBy;

    public LateralJoinSharedCursorTest(boolean enableParallelGroupBy) {
        this.enableParallelGroupBy = enableParallelGroupBy;
    }

    @Parameterized.Parameters(name = "parallel={0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {false},
                {true},
        });
    }

    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, String.valueOf(enableParallelGroupBy));
        super.setUp();
    }

    @Test
    public void testAsyncGroupBySharedThroughConstantTrueFilterOverLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    (1, 10.0, '2024-01-01T00:00:01.000000Z'),
                    (2, 20.0, '2024-01-01T00:00:02.000000Z')
                    """);
            execute("CREATE TABLE u (x DOUBLE)");
            execute("INSERT INTO u VALUES (5.0), (15.0)");

            assertQuery("""
                    SELECT o.k, o.s, lat.cnt
                    FROM (
                        SELECT k, s
                        FROM (
                            SELECT k, sum(v + 1) AS s FROM t GROUP BY k
                        )
                        WHERE abs(-1) = 1
                    ) o
                    JOIN LATERAL (
                        SELECT count() AS cnt FROM u WHERE u.x < o.s
                    ) lat ON true
                    ORDER BY o.k
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Group By", "Shared Result", "Shared Read")
                    .withPlanContaining(enableParallelGroupBy ? "Async Group By" : "GroupBy vectorized: false", "(Shared)")
                    .returns("""
                            k\ts\tcnt
                            1\t11.0\t1
                            2\t21.0\t2
                            """);
        });
    }

    @Test
    public void testAsyncKeyedGroupByOuter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (category SYMBOL, region SYMBOL, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    ('A', 'US', 10.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 'US', 20.0, '2024-01-01T01:00:00.000000Z'),
                    ('B', 'EU',  5.0, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (10.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (25.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.category, o.region, o.total, sub.rate
                    FROM (
                        SELECT category, region, sum(amount) AS total
                        FROM orders
                        GROUP BY category, region
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    ORDER BY o.category, o.region, sub.rate
                    """)
                    .withBatchPlan("""
                            -----------------------------------------------------------
                            |  Id | Operation                      | Table  | Workers |
                            -----------------------------------------------------------
                            |   0 | Sort                           |        |       1 |
                            |   1 | └─Projection                   |        |       1 |
                            |*  2 |   └─Hash Join                  |        |       1 |
                            |   3 |     ├─Shared Result #1         |        |       1 |
                            |   4 |     │ └─Group By               |        |       1 |
                            |   5 |     │   └─Table Scan           | orders |       1 |
                            |   6 |     └─Hash Build               |        |       1 |
                            |   7 |       └─Projection             |        |       1 |
                            |*  8 |         └─Filter               |        |       1 |
                            |   9 |           └─Cross Join         |        |       1 |
                            |  10 |             ├─Table Scan       | rates  |       1 |
                            |  11 |             └─Group By         |        |       1 |
                            |  12 |               └─Shared Read #1 |        |       1 |
                            -----------------------------------------------------------
                            
                               0 - keys: [category, region, rate]
                               1 - columns: [o.category, o.region, o.total, sub.rate]
                               2 - condition: o.total = sub.__qdb_outer_ref__0_total
                               3 - rows: stored for 2 readers
                               4 - keys: [category, region]
                                   values: [sum(amount) AS total]
                               7 - columns: [rate, __qdb_outer_ref__0.__qdb_outer_ref__0_total]
                               8 - filter: min_amount <= __qdb_outer_ref__0.__qdb_outer_ref__0_total
                              11 - keys: [total AS __qdb_outer_ref__0_total]
                                   values: []
                            
                            Note
                              - operation 9 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan(enableParallelGroupBy ? """
                            Encode sort
                              keys: [category, region, rate]
                                SelectedRecord
                                    Hash Join
                                      condition: sub.__qdb_outer_ref__0_total=o.total
                                        Async Group By workers: 1
                                          keys: [category,region]
                                          values: [sum(amount)]
                                          filter: null
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: orders
                                        Hash
                                            SelectedRecord
                                                Filter filter: __qdb_outer_ref__0.__qdb_outer_ref__0_total>=min_amount
                                                    Cross Join
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: rates
                                                        GroupBy vectorized: false
                                                          keys: [__qdb_outer_ref__0_total]
                                                            SelectedRecord
                                                                (Shared)
                                                                  source: o
                            """ : """
                            Encode sort
                              keys: [category, region, rate]
                                SelectedRecord
                                    Hash Join
                                      condition: sub.__qdb_outer_ref__0_total=o.total
                                        GroupBy vectorized: false
                                          keys: [category,region]
                                          values: [sum(amount)]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: orders
                                        Hash
                                            SelectedRecord
                                                Filter filter: __qdb_outer_ref__0.__qdb_outer_ref__0_total>=min_amount
                                                    Cross Join
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: rates
                                                        GroupBy vectorized: false
                                                          keys: [__qdb_outer_ref__0_total]
                                                            SelectedRecord
                                                                (Shared)
                                                                  source: o
                            """)
                    .expectSize()
                    .returns("""
                            category\tregion\ttotal\trate
                            A\tUS\t30.0\t0.1
                            A\tUS\t30.0\t0.2
                            """);
        });
    }

    @Test
    public void testAsyncKeyedGroupByOuterSharded() throws Exception {
        Assume.assumeTrue(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, "1");
            execute("CREATE TABLE orders (id INT, region SYMBOL, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            StringBuilder sb = new StringBuilder("INSERT INTO orders VALUES ");
            for (int hour = 0; hour < 4; hour++) {
                for (int i = 0; i < 50; i++) {
                    if (hour > 0 || i > 0) {
                        sb.append(',');
                    }
                    sb.append("(").append(i).append(", 'R").append(i % 5).append("', ")
                            .append(i * 10.0).append(", '2024-01-01T0").append(hour)
                            .append(":00:0").append(i % 10).append(".000000Z')");
                }
            }
            execute(sb.toString());
            execute("""
                    INSERT INTO rates VALUES
                    (1000.0, 0.1, '2024-01-01T00:00:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, o.region, o.total, sub.rate
                    FROM (
                        SELECT id, region, sum(amount) AS total
                        FROM orders
                        GROUP BY id, region
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    WHERE o.total > 1900
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id	region	total	rate
                            48	R3	1920.0	0.1
                            49	R4	1960.0	0.1
                            """);
        });
    }

    @Test
    public void testAsyncNotKeyedGroupByOuter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (x DOUBLE, y DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_val DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1.0, 2.0, '2024-01-01T00:00:00.000000Z'),
                    (2.0, 4.0, '2024-01-01T01:00:00.000000Z'),
                    (3.0, 6.0, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (0.5, 0.1, '2024-01-01T00:00:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.correlation, sub.rate
                    FROM (SELECT corr(x, y) AS correlation FROM orders) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_val <= o.correlation
                    ) sub
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            correlation\trate
                            1.0\t0.1
                            """);
        });
    }

    @Test
    public void testExpressionKeyGroupByOuter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 10.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 20.0, '2024-01-01T01:00:00.000000Z'),
                    (3,  5.0, '2024-01-01T02:00:00.000000Z'),
                    (4, 15.0, '2024-01-01T03:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (10.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (25.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.bucket, o.total, sub.rate
                    FROM (SELECT id % 2 AS bucket, sum(amount) AS total FROM orders GROUP BY id % 2) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    ORDER BY o.bucket, sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            bucket\ttotal\trate
                            0\t35.0\t0.1
                            0\t35.0\t0.2
                            1\t15.0\t0.1
                            """);
        });
    }

    @Test
    public void testFalseGateLeavesOtherJoinInputUnread() throws Exception {
        // While $1 is false the gated input is known to be empty when the join opens, so an INNER or CROSS join, or a
        // LEFT join of the gated input, reads no row of the other input.
        assertMemoryLeak(() -> {
            createGateTables();
            final String gated = "(SELECT id, k FROM a WHERE $1) x";
            final String other = "(SELECT k, v FROM u WHERE test_latched_counter()) y";
            for (String join : new String[]{
                    gated + " JOIN " + other + " ON y.k = x.k",
                    other + " JOIN " + gated + " ON y.k = x.k",
                    gated + " JOIN " + other + " ON y.k = x.k AND y.v > x.id",
                    gated + " CROSS JOIN " + other,
                    other + " CROSS JOIN " + gated,
                    gated + " LEFT JOIN " + other + " ON y.k = x.k",
                    gated + " LEFT JOIN " + other + " ON y.k = x.k AND y.v > x.id",
                    gated + " LEFT JOIN " + other + " ON y.k > x.k",
                    "(SELECT x.id, x.k FROM " + gated + " JOIN d ON d.k = x.k) x JOIN " + other + " ON y.k = x.k",
            }) {
                final String sql = "SELECT x.id, y.v FROM " + join;
                for (boolean isFullFat : new boolean[]{false, true}) {
                    bindVariableService.clear();
                    bindVariableService.setBoolean(0, false);
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        compiler.setFullFatJoins(isFullFat);
                        try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                            for (boolean gate : new boolean[]{false, true, false}) {
                                bindVariableService.setBoolean(0, gate);
                                TestLatchedCounterFunctionFactory.reset(null);
                                int rowCount = 0;
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        rowCount++;
                                    }
                                }
                                Assert.assertEquals(sql, gate, rowCount > 0);
                                Assert.assertEquals(sql, gate, TestLatchedCounterFunctionFactory.getCount() > 0);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testJoinGateBindVariableOverSharedGroupBy() throws Exception {
        // A bind variable in an INNER join ON clause gates the GROUP BY of the joined table when a RIGHT join
        // follows it. The LATERAL, written after the RIGHT join, reads the same GROUP BY through a shared cursor
        // for each row that the RIGHT join returns, also while the gate is false. The gate opens the GROUP BY in
        // every execution of one factory, so the shared cursor reads the state of the current execution: the
        // first execution with false read a primary cursor that was never opened, and an execution with false
        // after one with true read the state that the previous execution closed. With first(), the parallel
        // GROUP BY is not vectorized, and the threshold makes it shard its maps, which then left no owner map to
        // read.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, "1");
            createGateTables();
            execute("CREATE TABLE t64 AS (SELECT (x % 64)::INT k, x::INT v FROM long_sequence(128))");
            final String groupBy = enableParallelGroupBy ? "GroupBy vectorized: true workers: 1" : "GroupBy vectorized: false";
            for (String values : new String[]{"count() n", "count() n, first(v) f"}) {
                final String query = """
                        SELECT a.id, o.n, d.id did, l.mv
                        FROM a
                        JOIN (SELECT k, %s FROM t64 GROUP BY k) o ON a.k = o.k AND $1
                        RIGHT JOIN d ON d.k = a.k
                        CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                        ORDER BY did
                        """.formatted(values);
                bindVariableService.clear();
                bindVariableService.setBoolean(0, false);
                if (values.equals("count() n")) {
                    assertQuery(query)
                            .noLeakCheck()
                            .withBatchPlan("""
                                    --------------------------------------------------------------------
                                    |  Id | Operation                                | Table | Workers |
                                    --------------------------------------------------------------------
                                    |   0 | Sort                                     |       |       1 |
                                    |   1 | └─Projection                             |       |       1 |
                                    |*  2 |   └─Hash Left Join                       |       |       1 |
                                    |*  3 |     ├─Hash Right Join                    |       |       1 |
                                    |*  4 |     │ ├─Filter                           |       |       1 |
                                    |*  5 |     │ │ └─Hash Join                      |       |       1 |
                                    |   6 |     │ │   ├─Table Scan                   | a     |       1 |
                                    |   7 |     │ │   └─Hash Build                   |       |       1 |
                                    |   8 |     │ │     └─Shared Result #1           |       |       1 |
                                    |   9 |     │ │       └─Group By                 |       |       1 |
                                    |  10 |     │ │         └─Table Scan             | t64   |       1 |
                                    |  11 |     │ └─Hash Build                       |       |       1 |
                                    |  12 |     │   └─Table Scan                     | d     |       1 |
                                    |  13 |     └─Hash Build                         |       |       1 |
                                    |  14 |       └─Projection                       |       |       1 |
                                    |  15 |         └─Group By                       |       |       1 |
                                    |* 16 |           └─Filter                       |       |       1 |
                                    |  17 |             └─Cross Join                 |       |       1 |
                                    |  18 |               ├─Table Scan               | u     |       1 |
                                    |  19 |               └─Group By                 |       |       1 |
                                    |* 20 |                 └─Hash Right Join        |       |       1 |
                                    |* 21 |                   ├─Filter               |       |       1 |
                                    |* 22 |                   │ └─Hash Join          |       |       1 |
                                    |  23 |                   │   ├─Table Scan       | a     |       1 |
                                    |  24 |                   │   └─Hash Build       |       |       1 |
                                    |  25 |                   │     └─Shared Read #1 |       |       1 |
                                    |  26 |                   └─Hash Build           |       |       1 |
                                    |  27 |                     └─Table Scan         | d     |       1 |
                                    --------------------------------------------------------------------
                                    
                                       0 - keys: [did]
                                       1 - columns: [a.id, o.n, d.id AS did, l.mv]
                                       2 - condition: o.k = l.__qdb_outer_ref__0_k1
                                       3 - condition: a.k = d.k
                                       4 - filter: $1
                                       5 - condition: a.k = o.k
                                       8 - rows: stored for 2 readers
                                       9 - keys: [k]
                                           values: [count() AS n]
                                      14 - columns: [mv, __qdb_outer_ref__0_k1]
                                      15 - keys: [__qdb_outer_ref__0.__qdb_outer_ref__0_k1]
                                           values: [max(v) AS mv]
                                      16 - filter: k <= __qdb_outer_ref__0.__qdb_outer_ref__0_k1
                                      19 - keys: [o.k AS __qdb_outer_ref__0_k1]
                                           values: []
                                      20 - condition: a.k = d.k
                                      21 - filter: $1
                                      22 - condition: a.k = o.k
                                    
                                    Note
                                      - operation 17 builds the input that reports fewer rows when it executes and probes the other
                                    """)
                            .assertsPlan("""
                                    Encode sort
                                      keys: [did]
                                        SelectedRecord
                                            Hash Left Outer Join Light
                                              condition: l.__qdb_outer_ref__0_k1=o.k
                                                Hash Right Outer Join Light
                                                  condition: d.k=a.k
                                                    Filter filter: $0::boolean
                                                        Hash Join Light
                                                          condition: o.k=a.k
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: a
                                                            Hash
                                                                %1$s
                                                                  keys: [k]
                                                                  values: [count(*)]
                                                                    PageFrame
                                                                        Row forward scan
                                                                        Frame forward scan on: t64
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: d
                                                Hash
                                                    SelectedRecord
                                                        GroupBy vectorized: false
                                                          keys: [__qdb_outer_ref__0_k1]
                                                          values: [max(v)]
                                                            Filter filter: __qdb_outer_ref__0.__qdb_outer_ref__0_k1>=k
                                                                Cross Join
                                                                    PageFrame
                                                                        Row forward scan
                                                                        Frame forward scan on: u
                                                                    GroupBy vectorized: false
                                                                      keys: [__qdb_outer_ref__0_k1]
                                                                        Hash Right Outer Join Light
                                                                          condition: d.k=a.k
                                                                            Filter filter: $0::boolean
                                                                                Hash Join Light
                                                                                  condition: o.k=a.k
                                                                                    PageFrame
                                                                                        Row forward scan
                                                                                        Frame forward scan on: a
                                                                                    Hash
                                                                                        SelectedRecord
                                                                                            (Shared)
                                                                                              source: o
                                                                            Hash
                                                                                PageFrame
                                                                                    Row forward scan
                                                                                    Frame forward scan on: d
                                    """.formatted(groupBy));
                }
                try (RecordCursorFactory factory = select(query)) {
                    for (boolean flag : new boolean[]{false, true, false, true}) {
                        bindVariableService.setBoolean(0, flag);
                        new QueryAssertion(engine, factory)
                                .withContext(sqlExecutionContext)
                                .returns(flag
                                        ? """
                                        id\tn\tdid\tmv
                                        1\t2\t1\t100
                                        2\t2\t2\t200
                                        null\tnull\t3\tnull
                                        """
                                        : """
                                        id\tn\tdid\tmv
                                        null\tnull\t1\tnull
                                        null\tnull\t2\tnull
                                        null\tnull\t3\tnull
                                        """
                                );
                    }
                }
            }
        });
    }

    @Test
    public void testJoinGateConstantFalseOverNestedSharedGroupBy() throws Exception {
        // The GROUP BY that the outer LATERAL reads holds a LATERAL of its own, which shares the GROUP BY g. A
        // constant false ON conjunct empties the join and drops both LATERALs with the GROUP BYs they share.
        assertMemoryLeak(() -> {
            createGateTables();
            assertQuery("""
                    SELECT a.id, l.mv, d.id did
                    FROM a
                    JOIN (
                        SELECT k, count() n FROM (
                            SELECT g.k FROM (SELECT k, count() c FROM t GROUP BY k) g
                            CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= g.k) l2
                        ) GROUP BY k
                    ) o ON a.k = o.k AND 1 = 0
                    CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                    RIGHT JOIN d ON d.k = a.k
                    ORDER BY did
                    """)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Sort                |       |       1 |
                            |  1 | └─Projection        |       |       1 |
                            |* 2 |   └─Hash Right Join |       |       1 |
                            |  3 |     ├─Empty Scan    |       |       1 |
                            |  4 |     └─Hash Build    |       |       1 |
                            |  5 |       └─Table Scan  | d     |       1 |
                            ----------------------------------------------
                            
                              0 - keys: [did]
                              1 - columns: [a.id, l.mv, d.id AS did]
                              2 - condition: a.k = d.k
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [did]
                                SelectedRecord
                                    Hash Right Outer Join Light
                                      condition: d.k=a.k
                                        Empty table
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: d
                            """)
                    .returns("""
                            id\tmv\tdid
                            null\tnull\t1
                            null\tnull\t2
                            null\tnull\t3
                            """);
        });
    }

    @Test
    public void testJoinGateConstantFalseOverSharedGroupBy() throws Exception {
        // A constant false ON conjunct of an INNER join empties the join, and the LATERAL that reads its rows with
        // it, when a RIGHT join follows: the plan holds neither the GROUP BY nor the LATERAL that shared it.
        assertMemoryLeak(() -> {
            createGateTables();
            for (String conjunct : new String[]{"1 = 0", "false"}) {
                final String query = """
                        SELECT a.id, o.n, l.mv, d.id did
                        FROM a
                        JOIN (SELECT k, count() n FROM t GROUP BY k) o ON a.k = o.k AND %s
                        CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                        RIGHT JOIN d ON d.k = a.k
                        ORDER BY did, a.id
                        """.formatted(conjunct);
                assertQuery(query)
                        .noLeakCheck()
                        .withBatchPlan("""
                                ----------------------------------------------
                                | Id | Operation           | Table | Workers |
                                ----------------------------------------------
                                |  0 | Sort                |       |       1 |
                                |  1 | └─Projection        |       |       1 |
                                |* 2 |   └─Hash Right Join |       |       1 |
                                |  3 |     ├─Empty Scan    |       |       1 |
                                |  4 |     └─Hash Build    |       |       1 |
                                |  5 |       └─Table Scan  | d     |       1 |
                                ----------------------------------------------
                                
                                  0 - keys: [did, id]
                                  1 - columns: [a.id, o.n, l.mv, d.id AS did]
                                  2 - condition: a.k = d.k
                                """)
                        .withPlan("""
                                Encode sort
                                  keys: [did, id]
                                    SelectedRecord
                                        Hash Right Outer Join Light
                                          condition: d.k=a.k
                                            Empty table
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: d
                                """)
                        .returns("""
                                id\tn\tmv\tdid
                                null\tnull\tnull\t1
                                null\tnull\tnull\t2
                                null\tnull\tnull\t3
                                """);
                assertQuery("""
                        SELECT count() FROM a
                        JOIN (SELECT k, count() n FROM t GROUP BY k) o ON a.k = o.k AND %s
                        CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                        RIGHT JOIN d ON d.k = a.k
                        WHERE a.id IS NOT NULL
                        """.formatted(conjunct))
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count
                                0
                                """);
            }
        });
    }

    @Test
    public void testJoinGateFalseLeavesLateralUnread() throws Exception {
        // While the gate of the INNER join is false, the INNER join knows that it has no rows, so the LEFT join
        // that aligns the LATERAL with it reads no row of the LATERAL, see RecordCursor.isKnownEmpty(). The
        // filter in the LATERAL counts the pairs of a row of u and a key of t that the correlation keeps:
        // 1 + 2 + 3 for the keys 1, 2 and 3 of t.
        assertMemoryLeak(() -> {
            createGateTables();
            final String query = """
                    SELECT a.id, l.mv, d.id did
                    FROM a
                    JOIN (SELECT k, count() n FROM t GROUP BY k) o ON a.k = o.k AND $1
                    CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k AND test_latched_counter()) l
                    RIGHT JOIN d ON d.k = a.k
                    """;
            bindVariableService.clear();
            bindVariableService.setBoolean(0, false);
            final String groupBy = enableParallelGroupBy ? "GroupBy vectorized: true workers: 1" : "GroupBy vectorized: false";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------------------
                            |  Id | Operation                          | Table | Workers |
                            --------------------------------------------------------------
                            |   0 | Projection                         |       |       1 |
                            |*  1 | └─Hash Right Join                  |       |       1 |
                            |*  2 |   ├─Hash Left Join                 |       |       1 |
                            |*  3 |   │ ├─Filter                       |       |       1 |
                            |*  4 |   │ │ └─Hash Join                  |       |       1 |
                            |   5 |   │ │   ├─Table Scan               | a     |       1 |
                            |   6 |   │ │   └─Hash Build               |       |       1 |
                            |   7 |   │ │     └─Shared Result #1       |       |       1 |
                            |   8 |   │ │       └─Group By             |       |       1 |
                            |   9 |   │ │         └─Table Scan         | t     |       1 |
                            |  10 |   │ └─Hash Build                   |       |       1 |
                            |  11 |   │   └─Projection                 |       |       1 |
                            |  12 |   │     └─Group By                 |       |       1 |
                            |* 13 |   │       └─Filter                 |       |       1 |
                            |* 14 |   │         └─Filter               |       |       1 |
                            |  15 |   │           └─Cross Join         |       |       1 |
                            |  16 |   │             ├─Table Scan       | u     |       1 |
                            |  17 |   │             └─Group By         |       |       1 |
                            |  18 |   │               └─Shared Read #1 |       |       1 |
                            |  19 |   └─Hash Build                     |       |       1 |
                            |  20 |     └─Table Scan                   | d     |       1 |
                            --------------------------------------------------------------
                            
                               0 - columns: [a.id, l.mv, d.id AS did]
                               1 - condition: a.k = d.k
                               2 - condition: o.k = l.__qdb_outer_ref__0_k1
                               3 - filter: $1
                               4 - condition: a.k = o.k
                               7 - rows: stored for 2 readers
                               8 - keys: [k]
                                   values: []
                              11 - columns: [mv, __qdb_outer_ref__0_k1]
                              12 - keys: [__qdb_outer_ref__0.__qdb_outer_ref__0_k1]
                                   values: [max(v) AS mv]
                              13 - filter: test_latched_counter()
                              14 - filter: k <= __qdb_outer_ref__0.__qdb_outer_ref__0_k1
                              17 - keys: [k AS __qdb_outer_ref__0_k1]
                                   values: []
                            
                            Note
                              - operation 15 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Hash Right Outer Join Light
                                  condition: d.k=a.k
                                    Hash Left Outer Join Light
                                      condition: l.__qdb_outer_ref__0_k1=o.k
                                        Filter filter: $0::boolean
                                            Hash Join Light
                                              condition: o.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: a
                                                Hash
                                                    %1$s
                                                      keys: [k]%2$s
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: t
                                        Hash
                                            SelectedRecord
                                                GroupBy vectorized: false
                                                  keys: [__qdb_outer_ref__0_k1]
                                                  values: [max(v)]
                                                    Filter filter: (__qdb_outer_ref__0.__qdb_outer_ref__0_k1>=k and test_latched_counter())
                                                        Cross Join
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: u
                                                            GroupBy vectorized: false
                                                              keys: [__qdb_outer_ref__0_k1]
                                                                SelectedRecord
                                                                    (Shared)
                                                                      source: o
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: d
                            """.formatted(groupBy, enableParallelGroupBy ? "\n                          values: [count(*)]" : ""));
            try (RecordCursorFactory factory = select(query)) {
                for (boolean flag : new boolean[]{false, true, false}) {
                    bindVariableService.setBoolean(0, flag);
                    TestLatchedCounterFunctionFactory.reset(null);
                    int rowCount = 0;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            rowCount++;
                        }
                    }
                    Assert.assertEquals("the RIGHT join returns every row of d", 3, rowCount);
                    Assert.assertEquals("the rows that the LATERAL reads", flag ? 6 : 0, TestLatchedCounterFunctionFactory.getCount());
                }
            }
        });
    }

    @Test
    public void testJoinGateFalseOverUnreadSharedGroupByOpensNothing() throws Exception {
        // The LATERAL correlates on an equality, so it reads the GROUP BY of t through a join of its own, and no
        // shared cursor reads the GROUP BY that the gate holds. While the gate is false, nothing reads the state of
        // the GROUP BY, so the gate opens nothing: the scalar sub-query in the filter of the GROUP BY does not run.
        assertMemoryLeak(() -> {
            createGateTables();
            final String query = """
                    SELECT a.id, o.n, l.mv, d.id did
                    FROM a
                    JOIN (SELECT k, count() n FROM t WHERE v < (SELECT max(v) + 1 FROM t WHERE test_latched_counter()) GROUP BY k) o
                      ON a.k = o.k AND $1
                    CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k = o.k) l
                    RIGHT JOIN d ON d.k = a.k
                    ORDER BY did
                    """;
            bindVariableService.clear();
            bindVariableService.setBoolean(0, false);
            // the gate holds the INNER join with the GROUP BY, whose filter holds the scalar sub-query
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlanContaining(
                            "Hash Right Join",
                            "Hash Left Join",
                            "Filter",
                            "filter: $1",
                            "Hash Join",
                            "Group By",
                            "Subquery #1",
                            "filter: v < (subquery #1)"
                    )
                    .assertsPlanContaining(enableParallelGroupBy
                            ? """
                            Filter filter: $0::boolean
                                                Hash Join Light
                                                  condition: o.k=a.k
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: a
                                                    Hash
                                                        Async Group By workers: 1
                                                          keys: [k]
                                                          values: [count(*)]
                                                          filter: v [thread-safe] < cursor\s
                            """
                            : """
                            Filter filter: $0::boolean
                                                Hash Join Light
                                                  condition: o.k=a.k
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: a
                                                    Hash
                                                        GroupBy vectorized: false
                                                          keys: [k]
                                                          values: [count(*)]
                                                            Async Filter workers: 1
                                                              filter: v [thread-safe] < cursor\s
                            """);
            // u and d open, a and t do not
            assertGateOpensNothingWhileFalse(
                    query,
                    """
                            id\tn\tmv\tdid
                            1\t2\t100\t1
                            2\t2\t200\t2
                            null\tnull\tnull\t3
                            """,
                    """
                            id\tn\tmv\tdid
                            null\tnull\tnull\t1
                            null\tnull\tnull\t2
                            null\tnull\tnull\t3
                            """,
                    2,
                    5
            );
        });
    }

    @Test
    public void testJoinGateNotKeyedSharedGroupBy() throws Exception {
        // The gate of a not keyed GROUP BY: in parallel, the shared cursor read a primary cursor that was never
        // opened. A serial GROUP BY opened its base for the shared cursor itself and kept it open after the
        // execution, so the next execution with true read the exhausted base and returned NULL keys instead of
        // the joined rows.
        assertMemoryLeak(() -> {
            createGateTables();
            execute("CREATE TABLE d2 (id INT, k INT)");
            execute("INSERT INTO d2 VALUES (1, 1), (2, 3), (3, 5)");
            final String query = """
                    SELECT a.id, o.k, l.mv, d2.id did
                    FROM a
                    JOIN (SELECT max(k) k, first(v) f FROM t) o ON a.k = o.k AND $1
                    CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                    RIGHT JOIN d2 ON d2.k = a.k
                    ORDER BY did, a.id
                    """;
            bindVariableService.clear();
            bindVariableService.setBoolean(0, false);
            try (RecordCursorFactory factory = select(query)) {
                for (boolean flag : new boolean[]{false, true, false, true}) {
                    bindVariableService.setBoolean(0, flag);
                    new QueryAssertion(engine, factory)
                            .withContext(sqlExecutionContext)
                            .returns(flag
                                    ? """
                                    id\tk\tmv\tdid
                                    null\tnull\tnull\t1
                                    3\t3\t300\t2
                                    null\tnull\tnull\t3
                                    """
                                    : """
                                    id\tk\tmv\tdid
                                    null\tnull\tnull\t1
                                    null\tnull\tnull\t2
                                    null\tnull\tnull\t3
                                    """
                            );
                    // the execution closed the base of the GROUP BY, which the factory outlives
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
            }
        });
    }

    @Test
    public void testJoinGateRuntimeConstantOverSharedGroupBy() throws Exception {
        // A runtime constant in an INNER join ON clause gates the GROUP BY of the joined table when a RIGHT or FULL
        // join follows it, and the LATERAL reads the same GROUP BY through a shared cursor. While the constant was
        // false, the gate did not open the GROUP BY, and the shared cursor failed with a NullPointerException.
        assertMemoryLeak(() -> {
            createGateTables();
            final String groupBy = enableParallelGroupBy ? "GroupBy vectorized: true workers: 1" : "GroupBy vectorized: false";
            final String query = """
                    SELECT a.id, o.n, l.mv, d.id did
                    FROM a
                    JOIN (SELECT k, count() n FROM t GROUP BY k) o ON a.k %s o.k AND now() %s '2000-01-01'
                    CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                    %s JOIN d ON d.k = a.k
                    ORDER BY did, a.id, o.k
                    """;
            final String expectedFalse = """
                    id\tn\tmv\tdid
                    null\tnull\tnull\t1
                    null\tnull\tnull\t2
                    null\tnull\tnull\t3
                    """;
            assertQuery(query.formatted("=", "<", "RIGHT"))
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------------------------
                            |  Id | Operation                            | Table | Workers |
                            ----------------------------------------------------------------
                            |   0 | Projection                           |       |       1 |
                            |   1 | └─Sort                               |       |       1 |
                            |   2 |   └─Projection                       |       |       1 |
                            |*  3 |     └─Hash Right Join                |       |       1 |
                            |*  4 |       ├─Hash Left Join               |       |       1 |
                            |*  5 |       │ ├─Filter                     |       |       1 |
                            |*  6 |       │ │ └─Hash Join                |       |       1 |
                            |   7 |       │ │   ├─Table Scan             | a     |       1 |
                            |   8 |       │ │   └─Hash Build             |       |       1 |
                            |   9 |       │ │     └─Shared Result #1     |       |       1 |
                            |  10 |       │ │       └─Group By           |       |       1 |
                            |  11 |       │ │         └─Table Scan       | t     |       1 |
                            |  12 |       │ └─Hash Build                 |       |       1 |
                            |  13 |       │   └─Projection               |       |       1 |
                            |  14 |       │     └─Group By               |       |       1 |
                            |* 15 |       │       └─Filter               |       |       1 |
                            |  16 |       │         └─Cross Join         |       |       1 |
                            |  17 |       │           ├─Table Scan       | u     |       1 |
                            |  18 |       │           └─Group By         |       |       1 |
                            |  19 |       │             └─Shared Read #1 |       |       1 |
                            |  20 |       └─Hash Build                   |       |       1 |
                            |  21 |         └─Table Scan                 | d     |       1 |
                            ----------------------------------------------------------------
                            
                               0 - columns: [id, n, mv, did]
                               1 - keys: [did, id, k]
                               2 - columns: [a.id, o.n, l.mv, d.id AS did, o.k]
                               3 - condition: a.k = d.k
                               4 - condition: o.k = l.__qdb_outer_ref__0_k1
                               5 - filter: now() < '2000-01-01'::TIMESTAMP
                               6 - condition: a.k = o.k
                               9 - rows: stored for 2 readers
                              10 - keys: [k]
                                   values: [count() AS n]
                              13 - columns: [mv, __qdb_outer_ref__0_k1]
                              14 - keys: [__qdb_outer_ref__0.__qdb_outer_ref__0_k1]
                                   values: [max(v) AS mv]
                              15 - filter: k <= __qdb_outer_ref__0.__qdb_outer_ref__0_k1
                              18 - keys: [k AS __qdb_outer_ref__0_k1]
                                   values: []
                            
                            Note
                              - operation 16 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            SelectedRecord
                                Encode sort
                                  keys: [did, id, k]
                                    SelectedRecord
                                        Hash Right Outer Join Light
                                          condition: d.k=a.k
                                            Hash Left Outer Join Light
                                              condition: l.__qdb_outer_ref__0_k1=o.k
                                                Filter filter: now()<2000-01-01T00:00:00.000000Z
                                                    Hash Join Light
                                                      condition: o.k=a.k
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: a
                                                        Hash
                                                            %1$s
                                                              keys: [k]
                                                              values: [count(*)]
                                                                PageFrame
                                                                    Row forward scan
                                                                    Frame forward scan on: t
                                                Hash
                                                    SelectedRecord
                                                        GroupBy vectorized: false
                                                          keys: [__qdb_outer_ref__0_k1]
                                                          values: [max(v)]
                                                            Filter filter: __qdb_outer_ref__0.__qdb_outer_ref__0_k1>=k
                                                                Cross Join
                                                                    PageFrame
                                                                        Row forward scan
                                                                        Frame forward scan on: u
                                                                    GroupBy vectorized: false
                                                                      keys: [__qdb_outer_ref__0_k1]
                                                                        SelectedRecord
                                                                            (Shared)
                                                                              source: o
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: d
                            """.formatted(groupBy))
                    .returns(expectedFalse);
            assertQuery(query.formatted("=", ">", "RIGHT"))
                    .noLeakCheck()
                    .returns("""
                            id\tn\tmv\tdid
                            1\t2\t100\t1
                            2\t2\t200\t2
                            null\tnull\tnull\t3
                            """);
            assertQuery(query.formatted("=", "<", "FULL")).noLeakCheck().returns(expectedFalse);
            assertQuery(query.formatted("=", ">", "FULL"))
                    .noLeakCheck()
                    .returns("""
                            id\tn\tmv\tdid
                            3\t1\t300\tnull
                            1\t2\t100\t1
                            2\t2\t200\t2
                            null\tnull\tnull\t3
                            """);
            // a nested loop INNER join
            assertQuery(query.formatted("<=", "<", "RIGHT")).noLeakCheck().returns(expectedFalse);
            assertQuery(query.formatted("<=", ">", "RIGHT"))
                    .noLeakCheck()
                    .returns("""
                            id\tn\tmv\tdid
                            1\t2\t100\t1
                            1\t2\t200\t1
                            1\t1\t300\t1
                            2\t2\t200\t2
                            2\t1\t300\t2
                            null\tnull\tnull\t3
                            """);
            // a LATERAL written after the RIGHT join reads the GROUP BY for each row of d while the gate is false
            assertQuery("""
                    SELECT a.id, o.n, d.id did, l.mv
                    FROM a
                    JOIN (SELECT k, count() n FROM t GROUP BY k) o ON a.k = o.k AND now() < '2000-01-01'
                    RIGHT JOIN d ON d.k = a.k
                    CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                    ORDER BY did
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tn\tdid\tmv
                            null\tnull\t1\tnull
                            null\tnull\t2\tnull
                            null\tnull\t3\tnull
                            """);
        });
    }

    @Test
    public void testKeyedGroupByOuter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (category SYMBOL, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    ('A', 10.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 20.0, '2024-01-01T01:00:00.000000Z'),
                    ('B',  5.0, '2024-01-01T02:00:00.000000Z'),
                    ('B',  3.0, '2024-01-01T03:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (10.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (25.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.category, o.total, sub.rate
                    FROM (SELECT category, sum(amount) AS total FROM orders GROUP BY category) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    ORDER BY o.category, sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\ttotal\trate
                            A\t30.0\t0.1
                            A\t30.0\t0.2
                            """);
        });
    }

    @Test
    public void testKeyedGroupByOuterAggregateBeforeKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (category SYMBOL, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    ('A', 10.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 20.0, '2024-01-01T01:00:00.000000Z'),
                    ('B',  5.0, '2024-01-01T02:00:00.000000Z'),
                    ('B',  3.0, '2024-01-01T03:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (10.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (25.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.total, o.category, sub.rate
                    FROM (SELECT sum(amount) AS total, category FROM orders GROUP BY category) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    ORDER BY o.category, sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            total\tcategory\trate
                            30.0\tA\t0.1
                            30.0\tA\t0.2
                            """);
        });
    }

    @Test
    public void testKeyedGroupByOuterEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (category SYMBOL, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO rates VALUES
                    (10.0, 0.1, '2024-01-01T00:00:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.category, o.total, sub.rate
                    FROM (SELECT category, sum(amount) AS total FROM orders GROUP BY category) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    ORDER BY o.category, sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\ttotal\trate
                            """);
        });
    }

    @Test
    public void testKeyedGroupByOuterLeftJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (category SYMBOL, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    ('A', 10.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 20.0, '2024-01-01T01:00:00.000000Z'),
                    ('B',  3.0, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (10.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (25.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.category, o.total, sub.rate
                    FROM (SELECT category, sum(amount) AS total FROM orders GROUP BY category) o
                    LEFT JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    ORDER BY o.category, sub.rate
                    """)
                    .noLeakCheck()
                    .returns("""
                            category\ttotal\trate
                            A\t30.0\t0.1
                            A\t30.0\t0.2
                            B\t3.0\tnull
                            """);
        });
    }

    @Test
    public void testKeyedGroupByOuterNullAggregatedColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (category SYMBOL, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    ('A', 10.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', null, '2024-01-01T01:00:00.000000Z'),
                    ('B', null, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (0.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (5.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.category, o.total, sub.rate
                    FROM (SELECT category, sum(amount) AS total FROM orders GROUP BY category) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    ORDER BY o.category, sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\ttotal\trate
                            A\t10.0\t0.1
                            A\t10.0\t0.2
                            """);
        });
    }

    @Test
    public void testKeyedStringAggGroupByOuter() throws Exception {
        Assume.assumeFalse(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (category SYMBOL, item STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_len INT, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    ('A', 'apple', '2024-01-01T00:00:00.000000Z'),
                    ('A', 'avocado', '2024-01-01T01:00:00.000000Z'),
                    ('B', 'banana', '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (5, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (10, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.category, o.items, sub.rate
                    FROM (
                        SELECT category, string_agg(item, ',') AS items
                        FROM orders
                        GROUP BY category
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_len <= length(o.items)
                    ) sub
                    ORDER BY o.category, sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\titems\trate
                            A\tapple,avocado\t0.1
                            A\tapple,avocado\t0.2
                            B\tbanana\t0.1
                            """);
        });
    }

    @Test
    public void testLateralUnionBranchConstantFalse() throws Exception {
        // The branches of a LATERAL UNION share the DISTINCT keys of the outer table, which the first branch
        // builds. A constant false filter empties the table of the first branch, which then reads none of the
        // keys, and the second branch still reads all of them through its shared cursor.
        assertMemoryLeak(() -> {
            createGateTables();
            execute("CREATE TABLE y (k INT, v INT)");
            execute("INSERT INTO y VALUES (1, 10), (2, 20)");
            final String expected = """
                    id\tv
                    1\t10
                    2\t10
                    2\t20
                    3\t10
                    3\t20
                    4\t10
                    4\t20
                    """;
            assertQuery("""
                    SELECT a.id, l.v
                    FROM a
                    CROSS JOIN LATERAL (
                        SELECT u.v FROM u WHERE u.k <= a.k AND 1 = 0
                        UNION ALL
                        SELECT y.v FROM y WHERE y.k <= a.k
                    ) l
                    ORDER BY a.id, l.v
                    """)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------------------
                            |  Id | Operation                      | Table | Workers |
                            ----------------------------------------------------------
                            |   0 | Sort                           |       |       1 |
                            |   1 | └─Projection                   |       |       1 |
                            |*  2 |   └─Hash Join                  |       |       1 |
                            |   3 |     ├─Table Scan               | a     |       1 |
                            |   4 |     └─Hash Build               |       |       1 |
                            |   5 |       └─Union All              |       |       1 |
                            |   6 |         ├─Projection           |       |       1 |
                            |   7 |         │ └─Cross Join         |       |       1 |
                            |   8 |         │   ├─Empty Scan       | u     |       1 |
                            |   9 |         │   └─Shared Result #1 |       |       1 |
                            |  10 |         │     └─Group By       |       |       1 |
                            |  11 |         │       └─Table Scan   | a     |       1 |
                            |  12 |         └─Projection           |       |       1 |
                            |* 13 |           └─Filter             |       |       1 |
                            |  14 |             └─Cross Join       |       |       1 |
                            |  15 |               ├─Table Scan     | y     |       1 |
                            |  16 |               └─Shared Read #1 |       |       1 |
                            ----------------------------------------------------------
                            
                               0 - keys: [id, v]
                               1 - columns: [a.id, l.v]
                               2 - condition: a.k = l.__qdb_outer_ref__0_k
                               6 - columns: [v, __qdb_outer_ref__0.__qdb_outer_ref__0_k]
                               9 - rows: stored for 2 readers
                              10 - keys: [k AS __qdb_outer_ref__0_k]
                                   values: []
                              12 - columns: [v, __qdb_outer_ref__0_1.__qdb_outer_ref__0_k]
                              13 - filter: k <= __qdb_outer_ref__0_1.__qdb_outer_ref__0_k
                            
                            Note
                              - operation 7 builds the input that reports fewer rows when it executes and probes the other
                              - operation 14 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [id, v]
                                SelectedRecord
                                    Hash Join
                                      condition: l.__qdb_outer_ref__0_k=a.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: a
                                        Hash
                                            Union All
                                                SelectedRecord
                                                    Cross Join
                                                        Empty table
                                                        %1$s
                                                          keys: [%2$s]%3$s
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: a
                                                SelectedRecord
                                                    Filter filter: __qdb_outer_ref__0_1.__qdb_outer_ref__0_k>=k
                                                        Cross Join
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: y
                                                            SelectedRecord
                                                                (Shared)
                                                                    %1$s
                                                                      keys: [%2$s]%4$s
                                                                        PageFrame
                                                                            Row forward scan
                                                                            Frame forward scan on: a
                            """.formatted(
                            enableParallelGroupBy ? "GroupBy vectorized: true workers: 1" : "GroupBy vectorized: false",
                            enableParallelGroupBy ? "k" : "__qdb_outer_ref__0_k",
                            enableParallelGroupBy ? "\n                              values: [count(*)]" : "",
                            enableParallelGroupBy ? "\n                                          values: [count(*)]" : ""
                    ))
                    .expectSize()
                    .returns(expected);
            // a constant false INNER join condition in the first branch
            assertQuery("""
                    SELECT a.id, l.v
                    FROM a
                    CROSS JOIN LATERAL (
                        SELECT u.v FROM u JOIN d ON u.k = d.k AND 1 = 0 WHERE u.k <= a.k
                        UNION ALL
                        SELECT y.v FROM y WHERE y.k <= a.k
                    ) l
                    ORDER BY a.id, l.v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testLeftJoinConstantFalseOverSharedGroupBy() throws Exception {
        // A constant false ON conjunct of a LEFT join drops the joined GROUP BY. The LATERAL reads the rows that the
        // LEFT join returns, whose o.k is NULL, from a copy of that join, which holds no GROUP BY either.
        assertMemoryLeak(() -> {
            createGateTables();
            assertQuery("""
                    SELECT a.id, o.n, l.mv
                    FROM a
                    LEFT JOIN (SELECT k, count() n FROM t GROUP BY k) o ON a.k = o.k AND 1 = 0
                    CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------------------
                            |  Id | Operation                        | Table | Workers |
                            ------------------------------------------------------------
                            |   0 | Sort                             |       |       1 |
                            |   1 | └─Projection                     |       |       1 |
                            |*  2 |   └─Hash Left Join               |       |       1 |
                            |*  3 |     ├─Hash Left Join             |       |       1 |
                            |   4 |     │ ├─Table Scan               | a     |       1 |
                            |   5 |     │ └─Hash Build               |       |       1 |
                            |   6 |     │   └─Empty Scan             |       |       1 |
                            |   7 |     └─Hash Build                 |       |       1 |
                            |   8 |       └─Projection               |       |       1 |
                            |   9 |         └─Group By               |       |       1 |
                            |* 10 |           └─Filter               |       |       1 |
                            |  11 |             └─Cross Join         |       |       1 |
                            |  12 |               ├─Table Scan       | u     |       1 |
                            |  13 |               └─Group By         |       |       1 |
                            |* 14 |                 └─Hash Left Join |       |       1 |
                            |  15 |                   ├─Table Scan   | a     |       1 |
                            |  16 |                   └─Hash Build   |       |       1 |
                            |  17 |                     └─Empty Scan |       |       1 |
                            ------------------------------------------------------------
                            
                               0 - keys: [id]
                               1 - columns: [a.id, o.n, l.mv]
                               2 - condition: o.k = l.__qdb_outer_ref__0_k1
                               3 - condition: a.k = o.k
                                   filter: false
                               8 - columns: [mv, __qdb_outer_ref__0_k1]
                               9 - keys: [__qdb_outer_ref__0.__qdb_outer_ref__0_k1]
                                   values: [max(v) AS mv]
                              10 - filter: k <= __qdb_outer_ref__0.__qdb_outer_ref__0_k1
                              13 - keys: [o.k AS __qdb_outer_ref__0_k1]
                                   values: []
                                   groups: by build row where join keys are unique and far apart
                              14 - condition: a.k = o.k
                                   filter: false
                            
                            Note
                              - operation 11 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [id]
                                SelectedRecord
                                    Hash Left Outer Join Light
                                      condition: l.__qdb_outer_ref__0_k1=o.k
                                        Hash Left Outer Join Light
                                          condition: o.k=a.k
                                          filter: false
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                                            Hash
                                                Empty table
                                        Hash
                                            SelectedRecord
                                                GroupBy vectorized: false
                                                  keys: [__qdb_outer_ref__0_k1]
                                                  values: [max(v)]
                                                    Filter filter: __qdb_outer_ref__0.__qdb_outer_ref__0_k1>=k
                                                        Cross Join
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: u
                                                            GroupBy vectorized: false
                                                              keys: [__qdb_outer_ref__0_k1]
                                                                Hash Left Outer Join Light
                                                                  condition: o.k=a.k
                                                                  filter: false
                                                                    PageFrame
                                                                        Row forward scan
                                                                        Frame forward scan on: a
                                                                    Hash
                                                                        Empty table
                            """)
                    .returns("""
                            id\tn\tmv
                            1\tnull\tnull
                            2\tnull\tnull
                            3\tnull\tnull
                            4\tnull\tnull
                            """);
        });
    }

    @Test
    public void testMultipleLateralJoinsSharingOuter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (category SYMBOL, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE discounts (min_amount DOUBLE, discount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    ('A', 10.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 20.0, '2024-01-01T01:00:00.000000Z'),
                    ('B',  5.0, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (10.0, 0.1, '2024-01-01T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO discounts VALUES
                    (10.0, 0.05, '2024-01-01T00:00:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.category, o.total, r.rate, d.discount
                    FROM (SELECT category, sum(amount) AS total FROM orders GROUP BY category) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) r
                    JOIN LATERAL (
                        SELECT discount FROM discounts WHERE min_amount <= o.total
                    ) d
                    ORDER BY o.category
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\ttotal\trate\tdiscount
                            A\t30.0\t0.1\t0.05
                            """);
        });
    }

    @Test
    public void testNotKeyedDrainedBeforeClaimCachedWindowDistinct() throws Exception {
        // The outer hash join opens the LATERAL slave before the primary GroupByNotKeyed cursor.
        // CachedWindow.of() calls Distinct.size(), which eagerly builds its map and drains the
        // shared GroupByNotKeyed cursor before primary getCursor() runs. Primary getCursor() must
        // claim and return the cursor as-is instead of re-running cursor.of() on the drained base.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (2, 20), (2, 21), (3, 30)");
            execute("CREATE TABLE w (k INT, v INT)");
            execute("INSERT INTO w VALUES (1, 1), (2, 2), (3, 3)");
            execute("CREATE TABLE u (k INT, v INT)");
            execute("INSERT INTO u VALUES (1, 100), (2, 200), (3, 350), (3, 350), (3, 150)");

            final String leftSql = """
                    SELECT o.k, o.n, o.s, l.v
                    FROM (SELECT max(k) k, count(*) n, string_agg(v::string, ',') s FROM t) o
                    LEFT JOIN LATERAL (
                        SELECT DISTINCT u.v, row_number() OVER (ORDER BY u.v DESC) r1
                        FROM u WHERE u.k BETWEEN o.k AND o.k AND u.v > o.k ORDER BY u.v DESC LIMIT 1
                    ) l ON true
                    """;
            assertQuery(leftSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Group By", "Shared Result", "Shared Read", "Cached Window")
                    .withPlanContaining("GroupBy vectorized: false", "(Shared)", "CachedWindow", "Distinct")
                    .returns("""
                            k\tn\ts\tv
                            3\t4\t10,20,21,30\t350
                            """);

            assertQuery("""
                    SELECT o.k, o.n, o.s, l.v
                    FROM (SELECT max(k) k, count(*) n, string_agg(v::string, ',') s FROM t) o
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT u.v, row_number() OVER (ORDER BY u.v DESC) r1
                        FROM u WHERE u.k BETWEEN o.k AND o.k AND u.v > o.k ORDER BY u.v DESC LIMIT 1
                    ) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Group By", "Shared Result", "Shared Read", "Cached Window")
                    .withPlanContaining("GroupBy vectorized: false", "(Shared)", "CachedWindow", "Distinct")
                    .returns("""
                            k\tn\ts\tv
                            3\t4\t10,20,21,30\t350
                            """);

            // Minimal trigger without user window functions or string_agg:
            // JOIN forces serial GroupByNotKeyed; LATERAL LIMIT 1 synthesizes CachedWindow over Distinct.
            assertQuery("""
                    SELECT o.k, l.sv
                    FROM (SELECT max(t.k) k FROM t JOIN w ON t.k = w.k) o
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT sum(u.v) sv FROM u WHERE u.v > o.k GROUP BY u.k ORDER BY sv DESC LIMIT 1
                    ) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Group By", "Shared Result", "Shared Read", "Cached Window")
                    .withPlanContaining("GroupBy vectorized: false", "(Shared)", "CachedWindow", "Distinct")
                    .returns("""
                            k\tsv
                            3\t850
                            """);

            assertQuery("""
                    SELECT o.k, l.sv
                    FROM (SELECT max(t.k) k FROM t JOIN w ON t.k = w.k) o
                    LEFT JOIN LATERAL (
                        SELECT DISTINCT sum(u.v) sv FROM u WHERE u.v > o.k GROUP BY u.k ORDER BY sv DESC LIMIT 1
                    ) l ON true
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Group By", "Shared Result", "Shared Read", "Cached Window")
                    .withPlanContaining("GroupBy vectorized: false", "(Shared)", "CachedWindow", "Distinct")
                    .returns("""
                            k\tsv
                            3\t850
                            """);

            // Cached factory reuse must still read newly inserted rows after closing the first cursor.
            try (RecordCursorFactory factory = select(leftSql)) {
                new QueryAssertion(engine, factory)
                        .withContext(sqlExecutionContext)
                        .noRandomAccess()
                        .returns("""
                                k\tn\ts\tv
                                3\t4\t10,20,21,30\t350
                                """);
                execute("INSERT INTO t VALUES (4, 40)");
                execute("INSERT INTO u VALUES (4, 450)");
                new QueryAssertion(engine, factory)
                        .withContext(sqlExecutionContext)
                        .noRandomAccess()
                        .returns("""
                                k\tn\ts\tv
                                4\t5\t10,20,21,30,40\t450
                                """);
            }
        });
    }

    @Test
    public void testNotKeyedDrainedBeforeClaimEarlyExit() throws Exception {
        // EarlyExitGroupByNotKeyedRecordCursor (chosen for count_distinct(symbol)) stops scanning
        // as soon as all known symbols are seen. Re-running cursor.of() after a pre-claim drain
        // either hit EOF (returning 0) or scanned only the unread tail rows (returning 1 instead of 2).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ts1 (s SYMBOL)");
            execute("INSERT INTO ts1 VALUES ('a')");
            execute("CREATE TABLE ts2 (s SYMBOL)");
            execute("INSERT INTO ts2 VALUES ('a'), ('b')");
            execute("CREATE TABLE ts3 (s SYMBOL)");
            execute("INSERT INTO ts3 VALUES ('a'), ('b'), ('a')");
            execute("CREATE TABLE u (k LONG, v INT)");
            execute("INSERT INTO u VALUES (1, 100), (2, 200), (2, 200), (2, 50)");

            assertQuery("""
                    SELECT o.c, l.v
                    FROM (SELECT count_distinct(s) c FROM ts1) o
                    LEFT JOIN LATERAL (
                        SELECT DISTINCT u.v, row_number() OVER (ORDER BY u.v DESC) r1
                        FROM u WHERE u.k BETWEEN o.c AND o.c AND u.v > o.c ORDER BY u.v DESC LIMIT 1
                    ) l ON true
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Group By", "Shared Result", "Shared Read", "Cached Window")
                    .withPlanContaining("GroupBy vectorized: false", "(Shared)", "CachedWindow", "Distinct")
                    .returns("""
                            c\tv
                            1\t100
                            """);

            assertQuery("""
                    SELECT o.c, l.v
                    FROM (SELECT count_distinct(s) c FROM ts2) o
                    LEFT JOIN LATERAL (
                        SELECT DISTINCT u.v, row_number() OVER (ORDER BY u.v DESC) r1
                        FROM u WHERE u.k BETWEEN o.c AND o.c AND u.v > o.c ORDER BY u.v DESC LIMIT 1
                    ) l ON true
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Group By", "Shared Result", "Shared Read", "Cached Window")
                    .withPlanContaining("GroupBy vectorized: false", "(Shared)", "CachedWindow", "Distinct")
                    .returns("""
                            c\tv
                            2\t200
                            """);

            assertQuery("""
                    SELECT o.c, l.v
                    FROM (SELECT count_distinct(s) c FROM ts3) o
                    LEFT JOIN LATERAL (
                        SELECT DISTINCT u.v, row_number() OVER (ORDER BY u.v DESC) r1
                        FROM u WHERE u.k BETWEEN o.c AND o.c AND u.v > o.c ORDER BY u.v DESC LIMIT 1
                    ) l ON true
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Group By", "Shared Result", "Shared Read", "Cached Window")
                    .withPlanContaining("GroupBy vectorized: false", "(Shared)", "CachedWindow", "Distinct")
                    .returns("""
                            c\tv
                            2\t200
                            """);
        });
    }

    @Test
    public void testNotKeyedDrainedBeforeClaimFullHashJoin() throws Exception {
        // Full-fat HashJoinRecordCursor.size() also drains its slave cursor during CachedWindow.of(),
        // even with no DISTINCT anywhere in the query.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (2, 20), (2, 21), (3, 30)");
            execute("CREATE TABLE w (k INT, v INT)");
            execute("INSERT INTO w VALUES (1, 1), (2, 2), (3, 3)");
            execute("CREATE TABLE u (k INT, v INT)");
            execute("INSERT INTO u VALUES (1, 100), (2, 200), (3, 350), (3, 150)");

            assertQuery("""
                    SELECT o.k, o.n, l.v
                    FROM (SELECT max(t.k) k, count(*) n FROM t JOIN w ON t.k = w.k) o
                    LEFT JOIN LATERAL (
                        SELECT u.v
                        FROM u
                        JOIN (SELECT w.k FROM w CROSS JOIN (SELECT 1 x) z WHERE w.v > o.k - 10 LIMIT 100) g ON u.k = g.k
                        WHERE u.k = o.k ORDER BY u.v DESC LIMIT 1
                    ) l ON true
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Group By", "Shared Result", "Shared Read", "Cached Window", "Hash Join")
                    .withPlanContaining("GroupBy vectorized: false", "(Shared)", "CachedWindow", "Hash Join\n")
                    .returns("""
                            k\tn\tv
                            3\t4\t350
                            """);
        });
    }

    @Test
    public void testNotKeyedDrainedBeforeClaimHashJoinLightSizeSwap() throws Exception {
        // Even with no window function and no LIMIT anywhere in the query, an inner HashJoinLight
        // calls slaveCursor.size() -> EncodeSort.size() -> Distinct.size() during outer slave open,
        // draining the shared GroupByNotKeyed cursor before primary getCursor() runs.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (2, 20), (2, 21), (3, 30)");
            execute("CREATE TABLE w (k INT, v INT)");
            execute("INSERT INTO w VALUES (1, 1), (2, 2), (3, 3)");
            execute("CREATE TABLE u (k INT, v INT)");
            execute("INSERT INTO u VALUES (1, 100), (2, 200), (3, 350), (3, 150)");

            assertQuery("""
                    SELECT o.k, o.n, l.v
                    FROM (SELECT max(t.k) k, count(*) n FROM t JOIN w ON t.k = w.k) o
                    LEFT JOIN LATERAL (
                        SELECT u.v
                        FROM u
                        JOIN (
                            SELECT DISTINCT w.k, sum(w.v) sv
                            FROM w WHERE w.v > o.k - 10 GROUP BY w.k ORDER BY w.k
                        ) d ON u.k = d.k
                    ) l ON true
                    ORDER BY l.v
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Group By", "Shared Result", "Shared Read", "Hash Join", "Sort")
                    .withBatchPlanNotContaining("Cached Window")
                    .withPlanContaining("GroupBy vectorized: false", "(Shared)", "Hash Join Light", "Encode sort", "Distinct")
                    .withPlanNotContaining("CachedWindow")
                    .returns("""
                            k\tn\tv
                            3\t4\t100
                            3\t4\t150
                            3\t4\t200
                            3\t4\t350
                            """);
        });
    }

    @Test
    public void testNotKeyedDrainedBeforeClaimRightJoinInLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (2, 20), (2, 21), (3, 30)");
            execute("CREATE TABLE w (k INT, v INT)");
            execute("INSERT INTO w VALUES (1, 1), (2, 2), (3, 3)");
            execute("CREATE TABLE u (k INT, v INT)");
            execute("INSERT INTO u VALUES (1, 100), (2, 200), (3, 350), (3, 350), (3, 150)");

            assertQuery("""
                    SELECT o.k, o.n, l.v
                    FROM (SELECT max(t.k) k, count(*) n FROM t JOIN w ON t.k = w.k) o
                    LEFT JOIN LATERAL (
                        SELECT DISTINCT u.v, row_number() OVER (ORDER BY u.v DESC) r1
                        FROM w RIGHT JOIN u ON w.k = u.k AND u.v > o.k
                        WHERE u.v > o.k ORDER BY u.v DESC LIMIT 1
                    ) l ON true
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Group By", "Shared Result", "Shared Read", "Hash Right Join", "Cached Window")
                    .withPlanContaining("GroupBy vectorized: false", "(Shared)", "Hash Right Outer Join", "CachedWindow", "Distinct")
                    .returns("""
                            k\tn\tv
                            3\t4\t350
                            """);
        });
    }

    @Test
    public void testNotKeyedGroupByOuter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 10.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 20.0, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (10.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (25.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.total, sub.rate
                    FROM (SELECT sum(amount) AS total FROM orders) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    ORDER BY sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            total\trate
                            30.0\t0.1
                            30.0\t0.2
                            """);
        });
    }

    @Test
    public void testNotKeyedGroupByOuterLeftJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1.0, '2024-01-01T00:00:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.total, sub.rate
                    FROM (SELECT sum(amount) AS total FROM orders) o
                    LEFT JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            total\trate
                            1.0\tnull
                            """);
        });
    }

    @Test
    public void testNotKeyedGroupByOuterLeftJoinCountArithmetic() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1.0, '2024-01-01T00:00:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.total, sub.arithmetic
                    FROM (SELECT sum(amount) AS total FROM orders) o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM rates
                        WHERE min_amount = o.total
                    ) sub
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            total\tarithmetic
                            1.0\t2
                            """);

            execute("""
                    INSERT INTO rates VALUES
                    (1.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (1.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.total, sub.arithmetic
                    FROM (SELECT sum(amount) AS total FROM orders) o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM rates
                        WHERE min_amount = o.total
                    ) sub
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            total\tarithmetic
                            1.0\t4
                            """);
        });
    }

    @Test
    public void testNotKeyedStringAggGroupByOuter() throws Exception {
        Assume.assumeFalse(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (item STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_len INT, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    ('apple', '2024-01-01T00:00:00.000000Z'),
                    ('avocado', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (5, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (10, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.all_items, sub.rate
                    FROM (SELECT string_agg(item, ',') AS all_items FROM orders) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_len <= length(o.all_items)
                    ) sub
                    ORDER BY sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            all_items\trate
                            apple,avocado\t0.1
                            apple,avocado\t0.2
                            """);
        });
    }

    @Test
    public void testRightJoinConstantFalseBeforeLateral() throws Exception {
        // A constant false ON conjunct of a RIGHT join drops the joins before it, which hold a GROUP BY. A LATERAL
        // written after the RIGHT join reads the rows of that join, whose o.k is NULL, from a copy of it.
        assertMemoryLeak(() -> {
            createGateTables();
            assertQuery("""
                    SELECT a.id, d.id did, l.mv
                    FROM a
                    JOIN (SELECT k, count() n FROM t GROUP BY k) o ON a.k = o.k
                    RIGHT JOIN d ON d.k = a.k AND 1 = 0
                    CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                    ORDER BY did
                    """)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------------------------
                            |  Id | Operation                         | Table | Workers |
                            -------------------------------------------------------------
                            |   0 | Sort                              |       |       1 |
                            |   1 | └─Projection                      |       |       1 |
                            |*  2 |   └─Hash Left Join                |       |       1 |
                            |*  3 |     ├─Hash Right Join             |       |       1 |
                            |   4 |     │ ├─Empty Scan                |       |       1 |
                            |   5 |     │ └─Hash Build                |       |       1 |
                            |   6 |     │   └─Table Scan              | d     |       1 |
                            |   7 |     └─Hash Build                  |       |       1 |
                            |   8 |       └─Projection                |       |       1 |
                            |   9 |         └─Group By                |       |       1 |
                            |* 10 |           └─Filter                |       |       1 |
                            |  11 |             └─Cross Join          |       |       1 |
                            |  12 |               ├─Table Scan        | u     |       1 |
                            |  13 |               └─Group By          |       |       1 |
                            |* 14 |                 └─Hash Right Join |       |       1 |
                            |  15 |                   ├─Empty Scan    |       |       1 |
                            |  16 |                   └─Hash Build    |       |       1 |
                            |  17 |                     └─Table Scan  | d     |       1 |
                            -------------------------------------------------------------
                            
                               0 - keys: [did]
                               1 - columns: [a.id, d.id AS did, l.mv]
                               2 - condition: o.k = l.__qdb_outer_ref__0_k1
                               3 - condition: a.k = d.k
                                   filter: false
                               8 - columns: [mv, __qdb_outer_ref__0_k1]
                               9 - keys: [__qdb_outer_ref__0.__qdb_outer_ref__0_k1]
                                   values: [max(v) AS mv]
                              10 - filter: k <= __qdb_outer_ref__0.__qdb_outer_ref__0_k1
                              13 - keys: [o.k AS __qdb_outer_ref__0_k1]
                                   values: []
                              14 - condition: a.k = d.k
                                   filter: false
                            
                            Note
                              - operation 11 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [did]
                                SelectedRecord
                                    Hash Left Outer Join Light
                                      condition: l.__qdb_outer_ref__0_k1=o.k
                                        Hash Right Outer Join Light
                                          condition: d.k=a.k
                                          filter: false
                                            Empty table
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: d
                                        Hash
                                            SelectedRecord
                                                GroupBy vectorized: false
                                                  keys: [__qdb_outer_ref__0_k1]
                                                  values: [max(v)]
                                                    Filter filter: __qdb_outer_ref__0.__qdb_outer_ref__0_k1>=k
                                                        Cross Join
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: u
                                                            GroupBy vectorized: false
                                                              keys: [__qdb_outer_ref__0_k1]
                                                                Hash Right Outer Join Light
                                                                  condition: d.k=a.k
                                                                  filter: false
                                                                    Empty table
                                                                    Hash
                                                                        PageFrame
                                                                            Row forward scan
                                                                            Frame forward scan on: d
                            """)
                    .returns("""
                            id\tdid\tmv
                            null\t1\tnull
                            null\t2\tnull
                            null\t3\tnull
                            """);
        });
    }

    @Test
    public void testSharedApproxPercentile() throws Exception {
        Assume.assumeFalse(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items (lval LONG, dval DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_val DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO items VALUES
                    (10, 10.0, '2024-01-01T00:00:00.000000Z'),
                    (20, 20.0, '2024-01-01T01:00:00.000000Z'),
                    (30, 30.0, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (10.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (25.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);
            // approx_percentile(lval, 0.5) ≈ 20, approx_percentile(dval, 0.5) ≈ 20.0
            // approx_percentile(lval, 0.5, 3) ≈ 20, approx_percentile(dval, 0.5, 3) ≈ 20.0
            assertQuery("""
                    SELECT o.p_long, o.p_double, o.p_long3, o.p_double3, sub.rate
                    FROM (
                        SELECT approx_percentile(lval, 0.5) AS p_long,
                               approx_percentile(dval, 0.5) AS p_double,
                               approx_percentile(lval, 0.5, 3) AS p_long3,
                               approx_percentile(dval, 0.5, 3) AS p_double3
                        FROM items
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_val <= o.p_double
                    ) sub
                    ORDER BY sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            p_long	p_double	p_long3	p_double3	rate
                            20.0	20.5	20.0	20.0078125	0.1
                            """);
        });
    }

    @Test
    public void testSharedMultiApproxPercentile() throws Exception {
        // The lateral subquery reads o.p through a shared copy of the GROUP BY functions. The
        // histograms live on the heap of the computing instance, so the shared copy must adopt them
        // in initSharedFrom(); otherwise o.p[1] reads as null and the join drops every row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items (lval LONG, dval DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_val DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO items VALUES
                    (10, 10.0, '2024-01-01T00:00:00.000000Z'),
                    (20, 20.0, '2024-01-01T01:00:00.000000Z'),
                    (30, 30.0, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (10.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (25.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);
            // p_double and p_long use the default precision, p_double4 and p_long4 the packed histograms
            assertQuery("""
                    SELECT o.p_double, o.p_double4, o.p_long, o.p_long4, sub.rate
                    FROM (
                        SELECT approx_percentile(dval, ARRAY[0.5, 0.9]) AS p_double,
                               approx_percentile(dval, ARRAY[0.5, 0.9], 4) AS p_double4,
                               approx_percentile(lval, ARRAY[0.5, 0.9]) AS p_long,
                               approx_percentile(lval, ARRAY[0.5, 0.9], 4) AS p_long4
                        FROM items
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates
                        WHERE min_val <= o.p_double[1] AND min_val <= o.p_double4[1]
                          AND min_val <= o.p_long[1] AND min_val <= o.p_long4[1]
                    ) sub
                    ORDER BY sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            p_double\tp_double4\tp_long\tp_long4\trate
                            [20.5,30.5]\t[20.00048828125,30.00048828125]\t[20.0,30.0]\t[20.0,30.0]\t0.1
                            """);
        });
    }

    @Test
    public void testSharedMultiApproxPercentileFromSubquery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items (lval LONG, dval DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_val DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO items VALUES
                    (10, 10.0, '2024-01-01T00:00:00.000000Z'),
                    (20, 20.0, '2024-01-01T01:00:00.000000Z'),
                    (30, 30.0, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (10.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (25.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);
            assertQuery("""
                    SELECT o.p_double, o.p_double4, o.p_long, o.p_long4, sub.rate
                    FROM (
                        SELECT approx_percentile(dval, ARRAY[0.5, CASE WHEN (SELECT max(rate) > 0.15 FROM rates) THEN 0.9 ELSE 0.1 END]) AS p_double,
                               approx_percentile(dval, ARRAY[0.5, CASE WHEN (SELECT max(rate) > 0.15 FROM rates) THEN 0.9 ELSE 0.1 END], 4) AS p_double4,
                               approx_percentile(lval, ARRAY[0.5, CASE WHEN (SELECT max(rate) > 0.15 FROM rates) THEN 0.9 ELSE 0.1 END]) AS p_long,
                               approx_percentile(lval, ARRAY[0.5, CASE WHEN (SELECT max(rate) > 0.15 FROM rates) THEN 0.9 ELSE 0.1 END], 4) AS p_long4
                        FROM items
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates
                        WHERE min_val <= o.p_double[1] AND min_val <= o.p_double4[1]
                          AND min_val <= o.p_long[1] AND min_val <= o.p_long4[1]
                    ) sub
                    ORDER BY sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Shared Result", "Shared Read", "rows: stored for 2 readers")
                    .withPlanContaining("[state-shared]")
                    .returns("""
                            p_double\tp_double4\tp_long\tp_long4\trate
                            [20.5,30.5]\t[20.00048828125,30.00048828125]\t[20.0,30.0]\t[20.0,30.0]\t0.1
                            """);
        });
    }

    @Test
    public void testSharedPercentile() throws Exception {
        // percentile_disc() and percentile_cont() keep their values in the GROUP BY allocator, which
        // the shared copy reads through the map value it shares with the computing instance
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items (lval LONG, dval DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_val DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO items VALUES
                    (10, 10.0, '2024-01-01T00:00:00.000000Z'),
                    (20, 20.0, '2024-01-01T01:00:00.000000Z'),
                    (30, 30.0, '2024-01-01T02:00:00.000000Z'),
                    (40, 40.0, '2024-01-01T03:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (10.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (25.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);
            assertQuery("""
                    SELECT o.pd, o.pc, o.pl, o.pdm, o.pcm, sub.rate
                    FROM (
                        SELECT percentile_disc(dval, 0.5) AS pd,
                               percentile_cont(dval, 0.5) AS pc,
                               percentile_disc(lval, 0.5) AS pl,
                               percentile_disc(dval, ARRAY[0.25, 0.75]) AS pdm,
                               percentile_cont(dval, ARRAY[0.25, 0.75]) AS pcm
                        FROM items
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates
                        WHERE min_val <= o.pd AND min_val < o.pc AND min_val <= o.pl
                          AND min_val <= o.pdm[1] AND min_val < o.pcm[1]
                    ) sub
                    ORDER BY sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            pd\tpc\tpl\tpdm\tpcm\trate
                            20.0\t25.0\t20\t[10.0,30.0]\t[17.5,32.5]\t0.1
                            """);
        });
    }

    @Test
    public void testSharedArrayAgg() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_count INT, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO items VALUES
                    (1.0, '2024-01-01T00:00:00.000000Z'),
                    (2.0, '2024-01-01T01:00:00.000000Z'),
                    (3.0, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (1, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (3, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);
            // The outer query reads o.arr both for projection and through
            // array_count(o.arr) in the lateral filter. The lateral subquery
            // runs as a SharedRecordCursorFactory backed by the inner Group By,
            // so the shared GroupByFunction flyweight must serve both reads
            // from the same MapValue without corrupting the rendered array.
            assertQuery("""
                    SELECT o.arr, sub.rate
                    FROM (SELECT array_agg(val) AS arr FROM items) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_count <= array_count(o.arr)
                    ) sub
                    ORDER BY sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            arr\trate
                            [1.0,2.0,3.0]\t0.1
                            [1.0,2.0,3.0]\t0.2
                            """);
        });
    }

    @Test
    public void testSharedArrayAggKeyed() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items (category SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_count INT, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO items VALUES
                    ('A',  1.0, '2024-01-01T00:00:00.000000Z'),
                    ('A',  2.0, '2024-01-01T01:00:00.000000Z'),
                    ('A',  3.0, '2024-01-01T02:00:00.000000Z'),
                    ('B', 10.0, '2024-01-01T03:00:00.000000Z'),
                    ('B', 20.0, '2024-01-01T04:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (2, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (3, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);
            // Keyed variant: each group's array is rendered through the shared
            // cursor's GroupByFunction flyweight, then re-read in the lateral
            // subquery's filter. The per-instance render cache holds one slot,
            // so iterating across categories cache-misses on every group and
            // verifies that each render is computed correctly from a clean
            // build buffer.
            assertQuery("""
                    SELECT o.category, o.arr, sub.rate
                    FROM (
                        SELECT category, array_agg(val) AS arr
                        FROM items
                        GROUP BY category
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_count <= array_count(o.arr)
                    ) sub
                    ORDER BY o.category, sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\tarr\trate
                            A\t[1.0,2.0,3.0]\t0.1
                            A\t[1.0,2.0,3.0]\t0.2
                            B\t[10.0,20.0]\t0.1
                            """);
        });
    }

    @Test
    public void testSharedArrayAggReusedFactory() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items (category SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_count INT, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO rates VALUES
                    (1, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (5, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);
            // Hold a single factory across multiple getCursor() calls and grow the
            // input table between calls. The shared GroupByFunction instance for the
            // keyed group-by survives across executions; AbstractArrayAggDoubleGroupByFunction
            // overrides cursorClosed() to reset cachedSrcPtr to 0 on every instance
            // (primary and shared). Without that reset, build-buffer address recycling
            // between executions could short-circuit getArray() to a stale cachedSrcPtr
            // match and return stale rendered bytes from a previous run. Different
            // counts per iteration ensure that any stale render would leak visibly.
            final String query = """
                    SELECT o.category, o.arr, sub.rate
                    FROM (
                        SELECT category, array_agg(val) AS arr
                        FROM items
                        GROUP BY category
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_count <= array_count(o.arr)
                    ) sub
                    ORDER BY o.category, sub.rate
                    """;
            final int ROW_CNT = 5;
            final ObjList<MutationStep> steps = new ObjList<>();
            for (int i = 1; i <= ROW_CNT; i++) {
                final StringBuilder arr = new StringBuilder("[");
                for (int j = 1; j <= i; j++) {
                    if (j > 1) arr.append(',');
                    arr.append(j).append(".0");
                }
                arr.append(']');
                final String expected;
                if (i == ROW_CNT) {
                    expected = "category\tarr\trate\nA\t" + arr + "\t0.1\nA\t" + arr + "\t0.2\n";
                } else {
                    expected = "category\tarr\trate\nA\t" + arr + "\t0.1\n";
                }
                steps.add(MutationStep.of(
                        "INSERT INTO items VALUES ('A', " + i + ".0, '2024-01-01T0" + i + ":00:00.000000Z')",
                        expected));
            }
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .mutateStepwise(steps);
        });
    }

    @Test
    public void testSharedCountDistinct() throws Exception {
        Assume.assumeFalse(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items (name STRING, vname VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_cnt INT, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO items VALUES
                    ('a', 'x', '2024-01-01T00:00:00.000000Z'),
                    ('b', 'x', '2024-01-01T01:00:00.000000Z'),
                    ('a', 'y', '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (1, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (2, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);
            assertQuery("""
                    SELECT o.cd_str, o.cd_var, sub.rate
                    FROM (
                        SELECT count_distinct(name) AS cd_str, count_distinct(vname) AS cd_var
                        FROM items
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_cnt <= o.cd_str
                    ) sub
                    ORDER BY sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            cd_str\tcd_var\trate
                            2\t2\t0.1
                            2\t2\t0.2
                            """);
        });
    }

    @Test
    public void testSharedCursorCrossedColumnOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (category SYMBOL, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    ('A', 10.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 20.0, '2024-01-01T01:00:00.000000Z'),
                    ('B',  5.0, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (10.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (25.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.total, o.category, sub.rate
                    FROM (select total,category  from (SELECT category, sum(amount) AS total FROM orders GROUP BY category)) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    ORDER BY o.category, sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            total\tcategory\trate
                            30.0\tA\t0.1
                            30.0\tA\t0.2
                            """);

            assertQuery("""
                    SELECT o.total, o.category, sub.rate
                    FROM (select total, category, category as category1  from (SELECT category, sum(amount) AS total FROM orders GROUP BY category)) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    ORDER BY o.category, sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            total\tcategory\trate
                            30.0\tA\t0.1
                            30.0\tA\t0.2
                            """);
        });
    }

    @Test
    public void testSharedCursorLongTopK() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (category SYMBOL, id LONG, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_id LONG, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    ('A', 1, 10.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 2, 20.0, '2024-01-01T01:00:00.000000Z'),
                    ('B', 3,  5.0, '2024-01-01T02:00:00.000000Z'),
                    ('B', 4,  3.0, '2024-01-01T03:00:00.000000Z'),
                    ('C', 5, 50.0, '2024-01-01T04:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (1, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (3, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.category, o.max_id, sub.rate
                    FROM (
                        SELECT category, max(id) AS max_id
                        FROM orders
                        GROUP BY category
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_id <= o.max_id
                    ) sub
                    ORDER BY o.max_id DESC
                    LIMIT 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\tmax_id\trate
                            C\t5\t0.1
                            C\t5\t0.2
                            """);
        });
    }

    @Test
    public void testSharedCursorSymbolKeyedDomain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE items (sym SYMBOL, id INT)");
            execute("""
                    INSERT INTO trades VALUES
                    ('a', 1, '2024-01-01T00:00:00.000000Z'),
                    ('b', 2, '2024-01-01T01:00:00.000000Z'),
                    ('a', 3, '2024-01-02T00:00:00.000000Z')
                    """);
            execute("INSERT INTO items VALUES ('a', 1), ('a', 2), ('a', 3), ('b', 1), ('b', 2)");
            assertQuery("""
                    SELECT g.s, g.c, l.id
                    FROM (SELECT sym s, count() c FROM trades GROUP BY sym) g
                    CROSS JOIN LATERAL (
                        SELECT i.id FROM items i WHERE i.sym = g.s AND i.id > g.c ORDER BY i.id LIMIT 1
                    ) l
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            s\tc\tid
                            a\t2\t3
                            b\t1\t2
                            """);
            assertQuery("""
                    SELECT g.sym, g.c, l.id
                    FROM (SELECT sym, count() c FROM trades GROUP BY sym) g
                    CROSS JOIN LATERAL (
                        SELECT i.id FROM items i WHERE i.sym = g.sym AND i.id > g.c ORDER BY i.id LIMIT 1
                    ) l
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            sym\tc\tid
                            a\t2\t3
                            b\t1\t2
                            """);
            assertQuery("""
                    SELECT g.ts, g.sym, g.c, l.id
                    FROM (SELECT ts, sym, count() c FROM trades SAMPLE BY 1d) g
                    CROSS JOIN LATERAL (
                        SELECT i.id FROM items i WHERE i.sym = g.sym AND i.id > g.c ORDER BY i.id LIMIT 1
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tc\tid
                            2024-01-01T00:00:00.000000Z\ta\t1\t2
                            2024-01-01T00:00:00.000000Z\tb\t1\t2
                            2024-01-02T00:00:00.000000Z\ta\t1\t2
                            """);
            assertQuery("""
                    SELECT g.sym, g.c, l.id
                    FROM (SELECT sym, first(id) c FROM trades GROUP BY sym) g
                    CROSS JOIN LATERAL (
                        SELECT i.id FROM items i WHERE i.sym = g.sym AND i.id > g.c ORDER BY i.id LIMIT 1
                    ) l
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            sym\tc\tid
                            a\t1\t2
                            """);
            assertQuery("""
                    SELECT g.k, g.s, l.id
                    FROM (SELECT id k, last(sym) s FROM trades GROUP BY id) g
                    CROSS JOIN LATERAL (
                        SELECT i.id FROM items i WHERE i.sym = g.s AND i.id > g.k ORDER BY i.id LIMIT 1
                    ) l
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\ts\tid
                            1\ta\t2
                            """);
            assertQuery("""
                    SELECT g.s, g.c, l.id
                    FROM (SELECT last(sym) s, count() c FROM trades) g
                    CROSS JOIN LATERAL (
                        SELECT i.id FROM items i WHERE i.sym = g.s AND i.id >= g.c ORDER BY i.id LIMIT 1
                    ) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            s\tc\tid
                            a\t3\t3
                            """);
        });
    }

    @Test
    public void testSharedCursorSymbolKeyedDomainConsumerOpenFails() throws Exception {
        assertMemoryLeak(() -> {
            assertConsumerOpenFails("SELECT sym, count() c FROM trades GROUP BY sym", """
                    sym\tc\tid
                    a\t1\t1
                    b\t1\t3
                    c\t1\t4
                    """);
            assertConsumerOpenFails("SELECT sym, first(id) c FROM trades GROUP BY sym", """
                    sym\tc\tid
                    a\t1\t1
                    b\t2\t3
                    c\t1\t4
                    """);
            assertConsumerOpenFails("SELECT last(sym) sym, count() c FROM trades", """
                    sym\tc\tid
                    c\t3\t4
                    """);
        });
    }

    @Test
    public void testSharedCursorSymbolTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (category SYMBOL, status SYMBOL, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    ('A', 'open', 10.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 'open', 20.0, '2024-01-01T01:00:00.000000Z'),
                    ('B', 'closed', 5.0, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (10.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (25.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.category, o.status, o.total, sub.rate
                    FROM (
                        SELECT category, last(status) AS status, sum(amount) AS total
                        FROM orders
                        GROUP BY category
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    ORDER BY o.category, sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\tstatus\ttotal\trate
                            A\topen\t30.0\t0.1
                            A\topen\t30.0\t0.2
                            """);
        });
    }

    // #8068: a keyed GROUP BY outer source is shared, and the outer-ref DISTINCT reads its SYMBOL key
    // through the shared cursor, whose record functions are never initialized. Fails on master too.
    @Test
    public void testSharedCursorSymbolKeyOfGroupByOuter() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolOuterRefTables();
            assertQuery("""
                    SELECT o.sym, o.f, l.c
                    FROM (SELECT sym, first(id) f FROM orders GROUP BY sym) o
                    JOIN LATERAL (SELECT count(*) c FROM quotes q WHERE q.sym = o.sym AND q.px > o.f) l
                    ORDER BY o.sym
                    """)
                    .noLeakCheck()
                    .returns("""
                            sym\tf\tc
                            AAPL\t1\t1
                            MSFT\t2\t1
                            """);
        });
    }

    // The outer non-keyed GROUP BY is shared, and its consumer sits on the build side of a hash join,
    // which opens before the primary: the consumer binds last(sym) to the owner's symbol tables.
    @Test
    public void testSharedCursorSymbolKeyOfNotKeyedGroupByOuter() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolOuterRefTables();
            assertQuery("""
                    SELECT o.s, o.m, l.c
                    FROM (SELECT last(sym) s, max(id) m FROM orders) o
                    JOIN LATERAL (SELECT count(*) c FROM quotes q WHERE q.sym = o.s AND q.px > o.m) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            s\tm\tc
                            AAPL\t3\t1
                            """);
        });
    }

    // The outer vectorized GROUP BY is shared, and its consumer serves the owner's symbol tables to a
    // parent that opens before the primary.
    @Test
    public void testSharedCursorSymbolKeyOfVectorizedGroupByOuter() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolOuterRefTables();
            assertQuery("""
                    SELECT o.sym, o.n, l.c
                    FROM (SELECT sym, count() n FROM orders GROUP BY sym) o
                    JOIN LATERAL (SELECT count(*) c FROM quotes q WHERE q.sym = o.sym AND q.px > o.n) l
                    ORDER BY o.sym
                    """)
                    .noLeakCheck()
                    .returns("""
                            sym\tn\tc
                            AAPL\t2\t1
                            MSFT\t1\t1
                            """);
        });
    }

    // The consumer opens the owner state before the primary; executing the cached factory again must
    // reopen it for the new execution rather than serve the previous one.
    @Test
    public void testSharedCursorSymbolKeyReexecution() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolOuterRefTables();
            final String query = """
                    SELECT o.sym, o.f, l.c
                    FROM (SELECT sym, first(id) f FROM orders GROUP BY sym) o
                    JOIN LATERAL (SELECT count(*) c FROM quotes q WHERE q.sym = o.sym AND q.px > o.f) l
                    ORDER BY o.sym
                    """;
            try (RecordCursorFactory factory = select(query)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor("""
                            sym\tf\tc
                            AAPL\t1\t1
                            MSFT\t2\t1
                            """, cursor, factory.getMetadata(), true);
                }
                execute("INSERT INTO orders VALUES (4, 'IBM', '2024-01-01T00:00:07Z')");
                execute("INSERT INTO quotes VALUES ('IBM', 31.0, '2024-01-01T00:00:08Z')");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor("""
                            sym\tf\tc
                            AAPL\t1\t1
                            IBM\t4\t2
                            MSFT\t2\t1
                            """, cursor, factory.getMetadata(), true);
                }
            }
        });
    }

    // #8064: the RIGHT/FULL join rewrite shares the outer-ref GROUP BY as the build side of a
    // symbol-translating hash join. Master answers these; the branch fails with a NullPointerException.
    @Test
    public void testSharedCursorSymbolKeyOuterRefFullJoinProjection() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolOuterRefTables();
            assertQuery("""
                    SELECT o.id, l.qty, l.px
                    FROM orders o
                    JOIN LATERAL (
                        SELECT f.qty, q.px FROM fills f FULL JOIN quotes q ON q.sym = o.sym WHERE f.order_id = o.id
                    ) l
                    ORDER BY o.id, l.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tpx
                            1\t50\t10.0
                            1\t100\t10.0
                            3\t10\t10.0
                            """);
        });
    }

    @Test
    public void testSharedCursorSymbolKeyOuterRefRightJoinCount() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolOuterRefTables();
            assertQuery("""
                    SELECT o.id, l.n
                    FROM orders o
                    JOIN LATERAL (
                        SELECT count(*) n FROM fills f RIGHT JOIN quotes q ON q.sym = o.sym WHERE f.order_id = o.id
                    ) l
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tn
                            1\t2
                            2\t0
                            3\t1
                            """);
        });
    }

    @Test
    public void testSharedCursorSymbolKeyOuterRefRightJoinTopN() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolOuterRefTables();
            assertQuery("""
                    SELECT o.id, l.qty, l.px
                    FROM orders o
                    JOIN LATERAL (
                        SELECT f.qty, q.px FROM fills f RIGHT JOIN quotes q ON q.sym = o.sym WHERE f.order_id = o.id
                        ORDER BY f.qty LIMIT 1
                    ) l
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty\tpx
                            1\t50\t10.0
                            3\t10\t10.0
                            """);
        });
    }

    // #8068: the second UNION ALL branch reads the outer-ref DISTINCT through a shared cursor. Fails on master too.
    @Test
    public void testSharedCursorSymbolKeyUnionAllBody() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x SYMBOL)");
            execute("CREATE TABLE a (id INT, x SYMBOL)");
            execute("CREATE TABLE b (id INT, k SYMBOL)");
            execute("INSERT INTO o VALUES (1, '1'), (2, NULL), (3, '3')");
            execute("INSERT INTO a VALUES (10, '1'), (11, '3'), (12, NULL), (0, '1')");
            execute("INSERT INTO b VALUES (20, '5'), (21, '1'), (22, '7'), (23, '1'), (24, '3')");
            assertQuery("""
                    SELECT o.id, l.v FROM o JOIN LATERAL (
                        SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.k = o.x AND b.id > o.id
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv
                            1\t10
                            1\t21
                            1\t23
                            2\t12
                            3\t11
                            3\t24
                            """);
        });
    }

    @Test
    public void testSharedCursorUnordered8Map() throws Exception {
        Assume.assumeFalse(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id LONG, item STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_len INT, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 'apple', '2024-01-01T00:00:00.000000Z'),
                    (1, 'avocado', '2024-01-01T01:00:00.000000Z'),
                    (2, 'banana', '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (5, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (10, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            String query = """
                    SELECT o.id, o.items, sub.rate
                    FROM (
                        SELECT id, string_agg(item, ',') AS items
                        FROM orders
                        GROUP BY id
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_len <= length(o.items)
                    ) sub
                    ORDER BY o.id, sub.rate
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\titems\trate
                            1\tapple,avocado\t0.1
                            1\tapple,avocado\t0.2
                            2\tbanana\t0.1
                            """);

            execute("INSERT INTO orders VALUES (0, 'cherry', '2024-01-01T03:00:00.000000Z')");
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\titems\trate
                            0\tcherry\t0.1
                            1\tapple,avocado\t0.1
                            1\tapple,avocado\t0.2
                            2\tbanana\t0.1
                            """);
        });
    }

    @Test
    public void testSharedCursorUnorderedVarcharMap() throws Exception {
        Assume.assumeFalse(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (name VARCHAR, item STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_len INT, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    ('alice', 'apple', '2024-01-01T00:00:00.000000Z'),
                    ('alice', 'avocado', '2024-01-01T01:00:00.000000Z'),
                    ('bob', 'banana', '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (5, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (10, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.name, o.items, sub.rate
                    FROM (
                        SELECT name, string_agg(item, ',') AS items
                        FROM orders
                        GROUP BY name
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_len <= length(o.items)
                    ) sub
                    ORDER BY o.name, sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            name\titems\trate
                            alice\tapple,avocado\t0.1
                            alice\tapple,avocado\t0.2
                            bob\tbanana\t0.1
                            """);
        });
    }

    @Test
    public void testSharedGroupByLifecycleAndFailureUnwinding() throws Exception {
        Overrides.assumeLegacyEngine("Tests legacy GroupByUtils and GroupByRecordCursorFactory shared-cursor internals");
        Assume.assumeFalse(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            // 1. GroupByUtils.initSharedFunctions rollback invokes cursorClosedShared() on
            // GroupByFunction entries and cursorClosed() on non-GroupByFunction entries up to
            // initializedCount (never touching unreached trailing entries), folding rollback
            // close failures as suppressed exceptions without masking the init failure.
            final int[] gbf0ClosedShared = {0};
            final int[] gbf0ClosedNormal = {0};
            final int[] nonGbf1Closed = {0};
            final int[] nonGbf1Init = {0};
            final int[] nonGbf1Offered = {0};
            final int[] gbf2ClosedShared = {0};
            final int[] gbf3InitShared = {0};
            final int[] gbf3ClosedShared = {0};
            final boolean[] isGbf0ThrowOnClose = {false};

            final GroupByFunction gbf0 = new ProbeGroupByFunction() {
                @Override
                public void cursorClosed() {
                    gbf0ClosedNormal[0]++;
                }

                @Override
                public void cursorClosedShared() {
                    gbf0ClosedShared[0]++;
                    if (isGbf0ThrowOnClose[0]) {
                        throw new RuntimeException("rollback close boom");
                    }
                }
            };
            final Function nonGbf1Shared = new DoubleFunction() {
                @Override
                public void cursorClosed() {
                    nonGbf1Closed[0]++;
                }

                @Override
                public double getDouble(Record rec) {
                    return 0.0;
                }

                @Override
                public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                    Assert.assertEquals(1, nonGbf1Offered[0]);
                    nonGbf1Init[0]++;
                }
            };
            final Function nonGbf1Owner = new DoubleFunction() {
                @Override
                public double getDouble(Record rec) {
                    return 0.0;
                }

                @Override
                public void offerStateTo(Function that) {
                    Assert.assertSame(nonGbf1Shared, that);
                    Assert.assertEquals(0, nonGbf1Init[0]);
                    nonGbf1Offered[0]++;
                }
            };
            final GroupByFunction gbf2Failing = new ProbeGroupByFunction() {
                @Override
                public void cursorClosedShared() {
                    gbf2ClosedShared[0]++;
                }

                @Override
                public void initShared(GroupByFunction primary, SymbolTableSource source, SqlExecutionContext ctx) {
                    throw CairoException.nonCritical().put("injected initShared failure");
                }
            };
            final GroupByFunction gbf3NotReached = new ProbeGroupByFunction() {
                @Override
                public void cursorClosedShared() {
                    gbf3ClosedShared[0]++;
                }

                @Override
                public void initShared(GroupByFunction primary, SymbolTableSource source, SqlExecutionContext ctx) {
                    gbf3InitShared[0]++;
                }
            };

            final ObjList<Function> owners = new ObjList<>();
            owners.add(gbf0);
            owners.add(nonGbf1Owner);
            owners.add(gbf2Failing);
            owners.add(gbf3NotReached);
            final ObjList<Function> shareds = new ObjList<>();
            shareds.add(gbf0);
            shareds.add(nonGbf1Shared);
            shareds.add(gbf2Failing);
            shareds.add(gbf3NotReached);
            final SymbolTableSource dummySource = new SymbolTableSource() {
                @Override
                public SymbolTable getSymbolTable(int columnIndex) {
                    return null;
                }

                @Override
                public SymbolTable newSymbolTable(int columnIndex) {
                    return null;
                }
            };

            isGbf0ThrowOnClose[0] = true;
            try {
                GroupByUtils.initSharedFunctions(owners, shareds, dummySource, sqlExecutionContext);
                Assert.fail("expected initShared failure");
            } catch (CairoException e) {
                Assert.assertTrue(e.getMessage().contains("injected initShared failure"));
                Assert.assertEquals(1, e.getSuppressed().length);
                Assert.assertEquals("rollback close boom", e.getSuppressed()[0].getMessage());
            }
            Assert.assertEquals(1, nonGbf1Offered[0]);
            Assert.assertEquals(1, nonGbf1Init[0]);
            Assert.assertEquals(1, gbf0ClosedShared[0]);
            Assert.assertEquals(0, gbf0ClosedNormal[0]);
            Assert.assertEquals(1, nonGbf1Closed[0]);
            Assert.assertEquals(1, gbf2ClosedShared[0]);
            Assert.assertEquals(0, gbf3InitShared[0]);
            Assert.assertEquals(0, gbf3ClosedShared[0]);

            // 2. GroupByUtils.closeSharedFunctions runs cursorClosedShared/cursorClosed + clear
            // in a single best-effort pass, preserving any incoming cleanupFailure; and
            // GroupByUtils.toTopSharedFunctions dispatches GroupByFunction -> toTopShared()
            // and non-GroupByFunction -> toTop().
            final int[] clearCounts = {0, 0};
            final int[] toTopCounts = {0, 0, 0};
            final ObjList<Function> closeList = new ObjList<>();
            closeList.add(new ProbeGroupByFunction() {
                @Override
                public void clear() {
                    clearCounts[0]++;
                    throw new RuntimeException("clear boom 0");
                }

                @Override
                public void cursorClosedShared() {
                    throw new RuntimeException("close boom 0");
                }

                @Override
                public void toTop() {
                    toTopCounts[0]++;
                }

                @Override
                public void toTopShared() {
                    toTopCounts[1]++;
                }
            });
            closeList.add(new DoubleFunction() {
                @Override
                public void clear() {
                    clearCounts[1]++;
                }

                @Override
                public void cursorClosed() {
                    throw new RuntimeException("close boom 1");
                }

                @Override
                public double getDouble(Record rec) {
                    return 0.0;
                }

                @Override
                public void toTop() {
                    toTopCounts[2]++;
                }
            });
            GroupByUtils.toTopSharedFunctions(closeList);
            Assert.assertEquals(0, toTopCounts[0]);
            Assert.assertEquals(1, toTopCounts[1]);
            Assert.assertEquals(1, toTopCounts[2]);

            final Throwable folded = GroupByUtils.closeSharedFunctions(null, closeList);
            Assert.assertNotNull(folded);
            Assert.assertEquals("close boom 0", folded.getMessage());
            Assert.assertEquals(2, folded.getSuppressed().length);
            Assert.assertEquals(1, clearCounts[0]);
            Assert.assertEquals(1, clearCounts[1]);

            final RuntimeException incoming = new RuntimeException("incoming failure");
            final Throwable foldedWithIncoming = GroupByUtils.closeSharedFunctions(incoming, closeList);
            Assert.assertSame(incoming, foldedWithIncoming);
            Assert.assertEquals(3, incoming.getSuppressed().length);

            // Direct lifecycle & cleanup-folding check across all four shared GROUP BY cursor
            // factories: initShared failure rollback, toTopShared dispatch, and closeSharedCursor
            // folding both function cleanup failures and ownerHolder.release() failures.
            execute("CREATE TABLE probe_t (k LONG, v LONG)");
            execute("INSERT INTO probe_t VALUES (1, 10), (2, 20)");
            assertAllFourSharedFactoriesLifecycle();

            // 3. FirstSymbolGroupByFunction & ModeSymbolGroupByFunction shared view lifecycle:
            // reuse on CastToSymbolTable, view != effectiveArg/owner guard, field cleared before
            // throwing newSymbolTable(), close() freeing symbolTable even if arg.close() throws,
            // and toTopShared()/cursorClosedShared() skipping uninitialized clone arg.
            final int[] argCursorClosedCalls = {0};
            final int[] argToTopCalls = {0};
            final boolean[] isThrowArgClose = {false};
            final boolean[] isThrowViewClose = {false};
            final int[] closeableViewCloseCalls = {0};
            final int[] selfReturningSourceCloseCalls = {0};
            final boolean[] isThrowNewView = {false};
            final boolean[] isReturnCloseableView = {false};
            final CastToSymbolDictionary castDict = new CastToSymbolDictionary(false);
            final SymbolTable closeableView = new CloseableSymbolTable() {
                @Override
                public void close() {
                    closeableViewCloseCalls[0]++;
                    if (isThrowViewClose[0]) {
                        throw new RuntimeException("view close boom");
                    }
                }

                @Override
                public CharSequence valueBOf(int key) {
                    return "B";
                }

                @Override
                public CharSequence valueOf(int key) {
                    return "A";
                }
            };
            final SymbolFunction dynamicSource = new SymbolFunction() {
                @Override
                public int getInt(Record rec) {
                    return 0;
                }

                @Override
                public CharSequence getSymbol(Record rec) {
                    return "X";
                }

                @Override
                public CharSequence getSymbolB(Record rec) {
                    return "X";
                }

                @Override
                public boolean isSymbolTableStatic() {
                    return false;
                }

                @Override
                public SymbolTable newSymbolTable() {
                    if (isThrowNewView[0]) {
                        throw new RuntimeException("newSymbolTable boom");
                    }
                    return isReturnCloseableView[0] ? closeableView : new CastToSymbolTable(castDict);
                }

                @Override
                public CharSequence valueBOf(int key) {
                    return "X";
                }

                @Override
                public CharSequence valueOf(int key) {
                    return "X";
                }
            };
            final SymbolFunction unusedCloneArg = new SymbolFunction() {
                @Override
                public void close() {
                    if (isThrowArgClose[0]) {
                        throw new RuntimeException("arg close boom");
                    }
                }

                @Override
                public void cursorClosed() {
                    argCursorClosedCalls[0]++;
                }

                @Override
                public int getInt(Record rec) {
                    return VALUE_IS_NULL;
                }

                @Override
                public CharSequence getSymbol(Record rec) {
                    return null;
                }

                @Override
                public CharSequence getSymbolB(Record rec) {
                    return null;
                }

                @Override
                public boolean isSymbolTableStatic() {
                    return false;
                }

                @Override
                public void toTop() {
                    argToTopCalls[0]++;
                }

                @Override
                public CharSequence valueBOf(int key) {
                    return null;
                }

                @Override
                public CharSequence valueOf(int key) {
                    return null;
                }
            };
            final SymbolFunction selfReturningSource = new SymbolFunction() {
                @Override
                public void close() {
                    selfReturningSourceCloseCalls[0]++;
                }

                @Override
                public int getInt(Record rec) {
                    return 0;
                }

                @Override
                public CharSequence getSymbol(Record rec) {
                    return "SELF";
                }

                @Override
                public CharSequence getSymbolB(Record rec) {
                    return "SELF";
                }

                @Override
                public boolean isSymbolTableStatic() {
                    return false;
                }

                @Override
                public SymbolTable newSymbolTable() {
                    return this;
                }

                @Override
                public CharSequence valueBOf(int key) {
                    return "SELF";
                }

                @Override
                public CharSequence valueOf(int key) {
                    return "SELF";
                }
            };

            try (FirstSymbolGroupByFunction firstPrimary = new FirstSymbolGroupByFunction(dynamicSource);
                 FirstSymbolGroupByFunction firstShared = new FirstSymbolGroupByFunction(unusedCloneArg);
                 ModeSymbolGroupByFunction modePrimary = new ModeSymbolGroupByFunction(configuration, dynamicSource);
                 ModeSymbolGroupByFunction modeShared = new ModeSymbolGroupByFunction(configuration, unusedCloneArg)) {
                firstShared.initSharedFrom(firstPrimary);
                modeShared.initSharedFrom(modePrimary);

                // FirstSymbol and ModeSymbol reuse dynamic CastToSymbolTable views across re-executions.
                firstShared.initShared(firstPrimary, dummySource, sqlExecutionContext);
                final SymbolTable firstView1 = firstShared.getOwnSymbolTable();
                Assert.assertTrue(firstView1 instanceof CastToSymbolTable);
                firstShared.initShared(firstPrimary, dummySource, sqlExecutionContext);
                Assert.assertSame(firstView1, firstShared.getOwnSymbolTable());

                modeShared.initShared(modePrimary, dummySource, sqlExecutionContext);
                final SymbolTable modeView1 = modeShared.getOwnSymbolTable();
                Assert.assertTrue(modeView1 instanceof CastToSymbolTable);
                modeShared.initShared(modePrimary, dummySource, sqlExecutionContext);
                Assert.assertSame(modeView1, modeShared.getOwnSymbolTable());

                // Shared toTopShared() and cursorClosedShared() skip unused clone arg while
                // primary toTop() and cursorClosed() reach arg.
                firstShared.toTopShared();
                modeShared.toTopShared();
                Assert.assertEquals(0, argToTopCalls[0]);
                firstShared.cursorClosedShared();
                modeShared.cursorClosedShared();
                Assert.assertEquals(0, argCursorClosedCalls[0]);

                try (FirstSymbolGroupByFunction primaryWithToTop = new FirstSymbolGroupByFunction(unusedCloneArg);
                     ModeSymbolGroupByFunction modePrimaryWithToTop = new ModeSymbolGroupByFunction(configuration, unusedCloneArg)) {
                    primaryWithToTop.toTop();
                    modePrimaryWithToTop.toTop();
                    Assert.assertEquals(2, argToTopCalls[0]);
                    primaryWithToTop.cursorClosed();
                    modePrimaryWithToTop.cursorClosed();
                    Assert.assertEquals(2, argCursorClosedCalls[0]);
                }

                // FirstSymbol and ModeSymbol both free closeable views once even when a subsequent
                // newSymbolTable() throws, fall back to effectiveArg, and still free symbolTable
                // when arg.close() throws.
                isReturnCloseableView[0] = true;
                for (int kind = 0; kind < 2; kind++) {
                    final boolean isMode = kind == 1;
                    closeableViewCloseCalls[0] = 0;
                    if (isMode) {
                        modeShared.close();
                        modeShared.initShared(modePrimary, dummySource, sqlExecutionContext);
                        Assert.assertSame(closeableView, modeShared.getOwnSymbolTable());
                        Assert.assertEquals("A", modeShared.valueOf(0));
                        Assert.assertEquals("B", modeShared.valueBOf(0));
                    } else {
                        firstShared.close();
                        firstShared.initShared(firstPrimary, dummySource, sqlExecutionContext);
                        Assert.assertSame(closeableView, firstShared.getOwnSymbolTable());
                        Assert.assertEquals("A", firstShared.valueOf(0));
                        Assert.assertEquals("B", firstShared.valueBOf(0));
                    }
                    isThrowNewView[0] = true;
                    try {
                        if (isMode) {
                            modeShared.initShared(modePrimary, dummySource, sqlExecutionContext);
                        } else {
                            firstShared.initShared(firstPrimary, dummySource, sqlExecutionContext);
                        }
                        Assert.fail("expected newSymbolTable failure");
                    } catch (RuntimeException e) {
                        Assert.assertEquals("newSymbolTable boom", e.getMessage());
                    } finally {
                        isThrowNewView[0] = false;
                    }
                    Assert.assertNull(isMode ? modeShared.getOwnSymbolTable() : firstShared.getOwnSymbolTable());
                    Assert.assertEquals("X", isMode ? modeShared.valueOf(0) : firstShared.valueOf(0));
                    Assert.assertEquals(1, closeableViewCloseCalls[0]);
                    if (isMode) {
                        modeShared.close();
                    } else {
                        firstShared.close();
                    }
                    Assert.assertEquals(1, closeableViewCloseCalls[0]);

                    // Re-attach closeable view and verify initShared() clears symbolTable before
                    // freeing prev so a throwing prev.close() never leaves a dangling view.
                    if (isMode) {
                        modeShared.initShared(modePrimary, dummySource, sqlExecutionContext);
                        Assert.assertSame(closeableView, modeShared.getOwnSymbolTable());
                    } else {
                        firstShared.initShared(firstPrimary, dummySource, sqlExecutionContext);
                        Assert.assertSame(closeableView, firstShared.getOwnSymbolTable());
                    }
                    isThrowViewClose[0] = true;
                    try {
                        if (isMode) {
                            modeShared.initShared(modePrimary, dummySource, sqlExecutionContext);
                        } else {
                            firstShared.initShared(firstPrimary, dummySource, sqlExecutionContext);
                        }
                        Assert.fail("expected initShared prev view close failure");
                    } catch (RuntimeException e) {
                        Assert.assertEquals("view close boom", e.getMessage());
                    } finally {
                        isThrowViewClose[0] = false;
                    }
                    Assert.assertNull(isMode ? modeShared.getOwnSymbolTable() : firstShared.getOwnSymbolTable());
                    Assert.assertEquals(2, closeableViewCloseCalls[0]);
                    if (isMode) {
                        modeShared.close();
                    } else {
                        firstShared.close();
                    }
                    Assert.assertEquals(2, closeableViewCloseCalls[0]);

                    // Re-attach closeable view and verify close() frees it even if arg.close() throws.
                    if (isMode) {
                        modeShared.initShared(modePrimary, dummySource, sqlExecutionContext);
                    } else {
                        firstShared.initShared(firstPrimary, dummySource, sqlExecutionContext);
                    }
                    isThrowArgClose[0] = true;
                    try {
                        if (isMode) {
                            modeShared.close();
                        } else {
                            firstShared.close();
                        }
                        Assert.fail("expected arg close failure");
                    } catch (RuntimeException e) {
                        Assert.assertEquals("arg close boom", e.getMessage());
                    } finally {
                        isThrowArgClose[0] = false;
                    }
                    Assert.assertNull(isMode ? modeShared.getOwnSymbolTable() : firstShared.getOwnSymbolTable());
                    Assert.assertEquals("X", isMode ? modeShared.valueOf(0) : firstShared.valueOf(0));
                    Assert.assertEquals(3, closeableViewCloseCalls[0]);

                    // Re-attach closeable view and verify close() rethrows view close error when
                    // arg.close() succeeds.
                    if (isMode) {
                        modeShared.initShared(modePrimary, dummySource, sqlExecutionContext);
                    } else {
                        firstShared.initShared(firstPrimary, dummySource, sqlExecutionContext);
                    }
                    isThrowViewClose[0] = true;
                    try {
                        if (isMode) {
                            modeShared.close();
                        } else {
                            firstShared.close();
                        }
                        Assert.fail("expected view close failure");
                    } catch (RuntimeException e) {
                        Assert.assertEquals("view close boom", e.getMessage());
                        Assert.assertEquals(0, e.getSuppressed().length);
                    } finally {
                        isThrowViewClose[0] = false;
                    }
                    Assert.assertNull(isMode ? modeShared.getOwnSymbolTable() : firstShared.getOwnSymbolTable());
                    Assert.assertEquals(4, closeableViewCloseCalls[0]);

                    // Re-attach closeable view and verify close() suppresses view close error onto
                    // arg close error when both throw.
                    if (isMode) {
                        modeShared.initShared(modePrimary, dummySource, sqlExecutionContext);
                    } else {
                        firstShared.initShared(firstPrimary, dummySource, sqlExecutionContext);
                    }
                    isThrowArgClose[0] = true;
                    isThrowViewClose[0] = true;
                    try {
                        if (isMode) {
                            modeShared.close();
                        } else {
                            firstShared.close();
                        }
                        Assert.fail("expected arg+view close failure");
                    } catch (RuntimeException e) {
                        Assert.assertEquals("arg close boom", e.getMessage());
                        Assert.assertEquals(1, e.getSuppressed().length);
                        Assert.assertEquals("view close boom", e.getSuppressed()[0].getMessage());
                    } finally {
                        isThrowArgClose[0] = false;
                        isThrowViewClose[0] = false;
                    }
                    Assert.assertNull(isMode ? modeShared.getOwnSymbolTable() : firstShared.getOwnSymbolTable());
                    Assert.assertEquals(5, closeableViewCloseCalls[0]);
                }
                isReturnCloseableView[0] = false;
            }

            // Primary FirstSymbolGroupByFunction.init() clears symbolTable before freeing the
            // prior view so a failing close does not leave a dangling view for subsequent close().
            final SymbolFunction staticCloseableSource = new SymbolFunction() {
                @Override
                public int getInt(Record rec) {
                    return 0;
                }

                @Override
                public CharSequence getSymbol(Record rec) {
                    return "S";
                }

                @Override
                public CharSequence getSymbolB(Record rec) {
                    return "S";
                }

                @Override
                public boolean isSymbolTableStatic() {
                    return true;
                }

                @Override
                public SymbolTable newSymbolTable() {
                    return closeableView;
                }

                @Override
                public CharSequence valueBOf(int key) {
                    return "S";
                }

                @Override
                public CharSequence valueOf(int key) {
                    return "S";
                }
            };
            closeableViewCloseCalls[0] = 0;
            try (FirstSymbolGroupByFunction staticPrimary = new FirstSymbolGroupByFunction(staticCloseableSource)) {
                staticPrimary.init(dummySource, sqlExecutionContext);
                Assert.assertSame(closeableView, staticPrimary.getOwnSymbolTable());
                isThrowViewClose[0] = true;
                try {
                    staticPrimary.init(dummySource, sqlExecutionContext);
                    Assert.fail("expected static view close failure");
                } catch (RuntimeException e) {
                    Assert.assertEquals("view close boom", e.getMessage());
                } finally {
                    isThrowViewClose[0] = false;
                }
                Assert.assertNull(staticPrimary.getOwnSymbolTable());
                Assert.assertEquals(1, closeableViewCloseCalls[0]);
            }
            Assert.assertEquals(1, closeableViewCloseCalls[0]);

            // Multi-level SymbolColumn dynamic CastToSymbolTable reuse: null owner must not
            // falsely match, same non-null owner reuses, and switching owners refreshes the view.
            final CastToSymbolDictionary castDict2 = new CastToSymbolDictionary(false);
            final ObjList<SymbolTable> currentSourceOwner = new ObjList<>();
            currentSourceOwner.add(null);
            final ObjList<CastToSymbolDictionary> currentSourceDict = new ObjList<>();
            currentSourceDict.add(castDict);
            final SymbolTableSource dynamicColumnSource = new SymbolTableSource() {
                @Override
                public SymbolTable getSymbolTable(int columnIndex) {
                    return currentSourceOwner.getQuick(0);
                }

                @Override
                public SymbolTable newSymbolTable(int columnIndex) {
                    return new CastToSymbolTable(currentSourceDict.getQuick(0));
                }
            };
            final SymbolColumn dynCol = new SymbolColumn(0, false);
            final SymbolTableSource outerDynColSource = new SymbolTableSource() {
                @Override
                public SymbolTable getSymbolTable(int columnIndex) {
                    return dynCol;
                }

                @Override
                public SymbolTable newSymbolTable(int columnIndex) {
                    return dynCol.newSymbolTable();
                }
            };
            final SymbolColumn outerDynCol = new SymbolColumn(0, false);
            try (FirstSymbolGroupByFunction colPrimary = new FirstSymbolGroupByFunction(outerDynCol);
                 FirstSymbolGroupByFunction colShared = new FirstSymbolGroupByFunction(unusedCloneArg)) {
                colShared.initSharedFrom(colPrimary);
                // Null source owner: never reuse even when returning CastToSymbolTable through 2 SymbolColumns.
                dynCol.init(dynamicColumnSource, sqlExecutionContext);
                outerDynCol.init(outerDynColSource, sqlExecutionContext);
                colShared.initShared(colPrimary, outerDynColSource, sqlExecutionContext);
                final SymbolTable nullOwnerView1 = colShared.getOwnSymbolTable();
                Assert.assertTrue(nullOwnerView1 instanceof CastToSymbolTable);
                colShared.initShared(colPrimary, outerDynColSource, sqlExecutionContext);
                Assert.assertNotSame(nullOwnerView1, colShared.getOwnSymbolTable());

                // Non-null source owner: same owner reuses; different owner refreshes.
                currentSourceOwner.setQuick(0, new CastToSymbolTable(castDict));
                dynCol.init(dynamicColumnSource, sqlExecutionContext);
                outerDynCol.init(outerDynColSource, sqlExecutionContext);
                colShared.initShared(colPrimary, outerDynColSource, sqlExecutionContext);
                final SymbolTable ownedView1 = colShared.getOwnSymbolTable();
                colShared.initShared(colPrimary, outerDynColSource, sqlExecutionContext);
                Assert.assertSame(ownedView1, colShared.getOwnSymbolTable());

                currentSourceOwner.setQuick(0, new CastToSymbolTable(castDict2));
                currentSourceDict.setQuick(0, castDict2);
                dynCol.init(dynamicColumnSource, sqlExecutionContext);
                outerDynCol.init(outerDynColSource, sqlExecutionContext);
                colShared.initShared(colPrimary, outerDynColSource, sqlExecutionContext);
                Assert.assertNotSame(ownedView1, colShared.getOwnSymbolTable());
            }

            // view == effectiveArg AND view == unwrapped owner (through nested SymbolColumn,
            // MapSymbolColumn, FirstSymbolGroupByFunction, ModeSymbolGroupByFunction, and
            // SymbolFunctionMemoizer) must never alias symbolTable or close the live source.
            final SymbolTableSource selfColumnSource = new SymbolTableSource() {
                @Override
                public SymbolTable getSymbolTable(int columnIndex) {
                    return selfReturningSource;
                }

                @Override
                public SymbolTable newSymbolTable(int columnIndex) {
                    return selfReturningSource.newSymbolTable();
                }
            };
            final SymbolColumn wrappedSelfCol = new SymbolColumn(0, false);
            wrappedSelfCol.init(selfColumnSource, sqlExecutionContext);
            final SymbolTableSource outerSelfColumnSource = new SymbolTableSource() {
                @Override
                public SymbolTable getSymbolTable(int columnIndex) {
                    return wrappedSelfCol;
                }

                @Override
                public SymbolTable newSymbolTable(int columnIndex) {
                    return wrappedSelfCol.newSymbolTable();
                }
            };
            final SymbolColumn wrappedSelfCol2 = new SymbolColumn(0, false);
            wrappedSelfCol2.init(outerSelfColumnSource, sqlExecutionContext);
            final MapSymbolColumn mapSelfCol = new MapSymbolColumn(0, 0, false);
            mapSelfCol.init(selfColumnSource, sqlExecutionContext);
            final SymbolFunctionMemoizer memoSelf = new SymbolFunctionMemoizer(selfReturningSource);
            final SymbolFunctionMemoizer memoNonSymbol = new SymbolFunctionMemoizer(new DoubleFunction() {
                @Override
                public double getDouble(Record rec) {
                    return 0.0;
                }
            });
            final SymbolTableSource memoNonSymSource = new SymbolTableSource() {
                @Override
                public SymbolTable getSymbolTable(int columnIndex) {
                    return memoNonSymbol;
                }

                @Override
                public SymbolTable newSymbolTable(int columnIndex) {
                    return new CastToSymbolTable(castDict);
                }
            };
            final SymbolColumn memoNonSymCol = new SymbolColumn(0, false);
            memoNonSymCol.init(memoNonSymSource, sqlExecutionContext);
            try (FirstSymbolGroupByFunction firstSelfPrimary = new FirstSymbolGroupByFunction(selfReturningSource);
                 FirstSymbolGroupByFunction firstSelfShared = new FirstSymbolGroupByFunction(unusedCloneArg);
                 ModeSymbolGroupByFunction modeSelfPrimary = new ModeSymbolGroupByFunction(configuration, selfReturningSource);
                 ModeSymbolGroupByFunction modeSelfShared = new ModeSymbolGroupByFunction(configuration, unusedCloneArg);
                 FirstSymbolGroupByFunction wrappedFirstPrimary = new FirstSymbolGroupByFunction(wrappedSelfCol2);
                 FirstSymbolGroupByFunction wrappedFirstShared = new FirstSymbolGroupByFunction(unusedCloneArg);
                 ModeSymbolGroupByFunction wrappedModePrimary = new ModeSymbolGroupByFunction(configuration, wrappedSelfCol2);
                 ModeSymbolGroupByFunction wrappedModeShared = new ModeSymbolGroupByFunction(configuration, unusedCloneArg);
                 FirstSymbolGroupByFunction mapFirstPrimary = new FirstSymbolGroupByFunction(mapSelfCol);
                 FirstSymbolGroupByFunction mapFirstShared = new FirstSymbolGroupByFunction(unusedCloneArg);
                 FirstSymbolGroupByFunction nestedFirstPrimary = new FirstSymbolGroupByFunction(firstSelfShared);
                 FirstSymbolGroupByFunction nestedFirstShared = new FirstSymbolGroupByFunction(unusedCloneArg);
                 FirstSymbolGroupByFunction nestedModePrimary = new FirstSymbolGroupByFunction(modeSelfShared);
                 FirstSymbolGroupByFunction nestedModeShared = new FirstSymbolGroupByFunction(unusedCloneArg);
                 FirstSymbolGroupByFunction memoFirstPrimary = new FirstSymbolGroupByFunction(memoSelf);
                 FirstSymbolGroupByFunction memoFirstShared = new FirstSymbolGroupByFunction(unusedCloneArg);
                 FirstSymbolGroupByFunction memoNonSymPrimary = new FirstSymbolGroupByFunction(memoNonSymCol);
                 FirstSymbolGroupByFunction memoNonSymShared = new FirstSymbolGroupByFunction(unusedCloneArg)) {
                firstSelfShared.initSharedFrom(firstSelfPrimary);
                firstSelfShared.initShared(firstSelfPrimary, dummySource, sqlExecutionContext);
                Assert.assertNull(firstSelfShared.getOwnSymbolTable());
                Assert.assertEquals("SELF", firstSelfShared.valueOf(0));
                Assert.assertEquals("SELF", firstSelfShared.valueBOf(0));

                modeSelfShared.initSharedFrom(modeSelfPrimary);
                modeSelfShared.initShared(modeSelfPrimary, dummySource, sqlExecutionContext);
                Assert.assertNull(modeSelfShared.getOwnSymbolTable());
                Assert.assertEquals("SELF", modeSelfShared.valueOf(0));
                Assert.assertEquals("SELF", modeSelfShared.valueBOf(0));

                wrappedFirstShared.initSharedFrom(wrappedFirstPrimary);
                wrappedFirstShared.initShared(wrappedFirstPrimary, outerSelfColumnSource, sqlExecutionContext);
                Assert.assertNull(wrappedFirstShared.getOwnSymbolTable());
                Assert.assertEquals("SELF", wrappedFirstShared.valueOf(0));
                wrappedFirstShared.initShared(wrappedFirstPrimary, outerSelfColumnSource, sqlExecutionContext);

                wrappedModeShared.initSharedFrom(wrappedModePrimary);
                wrappedModeShared.initShared(wrappedModePrimary, outerSelfColumnSource, sqlExecutionContext);
                Assert.assertNull(wrappedModeShared.getOwnSymbolTable());
                Assert.assertEquals("SELF", wrappedModeShared.valueOf(0));
                wrappedModeShared.initShared(wrappedModePrimary, outerSelfColumnSource, sqlExecutionContext);

                mapFirstShared.initSharedFrom(mapFirstPrimary);
                mapFirstShared.initShared(mapFirstPrimary, selfColumnSource, sqlExecutionContext);
                Assert.assertNull(mapFirstShared.getOwnSymbolTable());
                Assert.assertEquals("SELF", mapFirstShared.valueOf(0));

                // Wrap shared FirstSymbol/ModeSymbol instances (where arg == unusedCloneArg !=
                // effectiveArg == selfReturningSource) to prove sharedSymbolTableOwner unwraps
                // effectiveArg rather than arg.
                nestedFirstShared.initSharedFrom(nestedFirstPrimary);
                nestedFirstShared.initShared(nestedFirstPrimary, dummySource, sqlExecutionContext);
                Assert.assertNull(nestedFirstShared.getOwnSymbolTable());
                Assert.assertEquals("SELF", nestedFirstShared.valueOf(0));

                nestedModeShared.initSharedFrom(nestedModePrimary);
                nestedModeShared.initShared(nestedModePrimary, dummySource, sqlExecutionContext);
                Assert.assertNull(nestedModeShared.getOwnSymbolTable());
                Assert.assertEquals("SELF", nestedModeShared.valueOf(0));

                memoFirstShared.initSharedFrom(memoFirstPrimary);
                memoFirstShared.initShared(memoFirstPrimary, dummySource, sqlExecutionContext);
                Assert.assertNull(memoFirstShared.getOwnSymbolTable());
                Assert.assertEquals("SELF", memoFirstShared.valueOf(0));

                // SymbolFunctionMemoizer wrapping a non-SymbolTable unwraps to null owner, so
                // CastToSymbolTable views must not falsely reuse across initShared() calls.
                memoNonSymShared.initSharedFrom(memoNonSymPrimary);
                memoNonSymShared.initShared(memoNonSymPrimary, memoNonSymSource, sqlExecutionContext);
                final SymbolTable memoNonSymView1 = memoNonSymShared.getOwnSymbolTable();
                Assert.assertTrue(memoNonSymView1 instanceof CastToSymbolTable);
                memoNonSymShared.initShared(memoNonSymPrimary, memoNonSymSource, sqlExecutionContext);
                Assert.assertNotSame(memoNonSymView1, memoNonSymShared.getOwnSymbolTable());

                firstSelfShared.close();
                modeSelfShared.close();
                wrappedFirstShared.close();
                wrappedModeShared.close();
                mapFirstShared.close();
                nestedFirstShared.close();
                nestedModeShared.close();
                memoFirstShared.close();
                memoNonSymShared.close();
                Assert.assertEquals(0, selfReturningSourceCloseCalls[0]);
            }

            // 4. Percentile GroupByFunction offerStateTo() rejects mismatched UnaryFunction,
            // donates arg -> clone.arg and percentileFunc -> clone.percentileFunc (distinct
            // instances catch swapped args), cursorClosed() closes both, and
            // cursorClosedShared()/toTopShared() touch only percentileFunc.
            final int[] argOffers = {0};
            final int[] argClosed = {0};
            final int[] argToTop = {0};
            final int[] pctOffers = {0};
            final int[] pctClosed = {0};
            final int[] pctToTop = {0};
            final Function cloneArg = new DoubleFunction() {
                @Override
                public double getDouble(Record rec) {
                    return 0.0;
                }
            };
            final Function clonePct = new DoubleFunction() {
                @Override
                public double getDouble(Record rec) {
                    return 0.5;
                }
            };
            final Function probeArg = new DoubleFunction() {
                @Override
                public void cursorClosed() {
                    argClosed[0]++;
                }

                @Override
                public double getDouble(Record rec) {
                    return 0.0;
                }

                @Override
                public void offerStateTo(Function that) {
                    Assert.assertSame(cloneArg, that);
                    argOffers[0]++;
                }

                @Override
                public void toTop() {
                    argToTop[0]++;
                }
            };
            final Function probePct = new DoubleFunction() {
                @Override
                public void cursorClosed() {
                    pctClosed[0]++;
                }

                @Override
                public double getDouble(Record rec) {
                    return 0.5;
                }

                @Override
                public void offerStateTo(Function that) {
                    Assert.assertSame(clonePct, that);
                    pctOffers[0]++;
                }

                @Override
                public void toTop() {
                    pctToTop[0]++;
                }
            };
            final UnaryFunction mismatchedUnary = new MismatchedUnaryProbe(probeArg);
            final BinaryFunction mismatchedBinary = new MismatchedBinaryProbe(probeArg, probePct);
            final Function constArg = new DoubleFunction() {
                @Override
                public double getDouble(Record rec) {
                    return 1.0;
                }

                @Override
                public boolean isConstant() {
                    return true;
                }
            };
            final Function runtimeConstNonParallelPct = new DoubleFunction() {
                @Override
                public double getDouble(Record rec) {
                    return 0.5;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }

                @Override
                public boolean supportsParallelism() {
                    return false;
                }
            };

            final ObjList<GroupByFunction> parallelPercentiles = new ObjList<>();
            parallelPercentiles.add(new PercentileDiscLongGroupByFunction(configuration, probeArg, probePct, 0));
            parallelPercentiles.add(new PercentileDiscDoubleGroupByFunction(configuration, probeArg, probePct, 0));
            parallelPercentiles.add(new PercentileContDoubleGroupByFunction(configuration, probeArg, probePct, 0));
            parallelPercentiles.add(new MultiPercentileDiscDoubleGroupByFunction(configuration, probeArg, probePct, 0));
            parallelPercentiles.add(new MultiPercentileContDoubleGroupByFunction(configuration, probeArg, probePct, 0));

            final ObjList<GroupByFunction> nonParallelArgPercentiles = new ObjList<>();
            nonParallelArgPercentiles.add(new PercentileDiscLongGroupByFunction(configuration, constArg, runtimeConstNonParallelPct, 0));
            nonParallelArgPercentiles.add(new PercentileDiscDoubleGroupByFunction(configuration, constArg, runtimeConstNonParallelPct, 0));
            nonParallelArgPercentiles.add(new PercentileContDoubleGroupByFunction(configuration, constArg, runtimeConstNonParallelPct, 0));
            nonParallelArgPercentiles.add(new MultiPercentileDiscDoubleGroupByFunction(configuration, constArg, runtimeConstNonParallelPct, 0));
            nonParallelArgPercentiles.add(new MultiPercentileContDoubleGroupByFunction(configuration, constArg, runtimeConstNonParallelPct, 0));

            final ObjList<GroupByFunction> parallelPercentileClones = new ObjList<>();
            parallelPercentileClones.add(new PercentileDiscLongGroupByFunction(configuration, cloneArg, clonePct, 0));
            parallelPercentileClones.add(new PercentileDiscDoubleGroupByFunction(configuration, cloneArg, clonePct, 0));
            parallelPercentileClones.add(new PercentileContDoubleGroupByFunction(configuration, cloneArg, clonePct, 0));
            parallelPercentileClones.add(new MultiPercentileDiscDoubleGroupByFunction(configuration, cloneArg, clonePct, 0));
            parallelPercentileClones.add(new MultiPercentileContDoubleGroupByFunction(configuration, cloneArg, clonePct, 0));

            final ObjList<GroupByFunction> nonParallelPercentiles = new ObjList<>();
            nonParallelPercentiles.add(new MultiApproxPercentileLongGroupByFunction(probeArg, probePct, 1, 0));
            nonParallelPercentiles.add(new MultiApproxPercentileDoubleGroupByFunction(probeArg, probePct, 1, 0));
            nonParallelPercentiles.add(new MultiApproxPercentileLongPackedGroupByFunction(probeArg, probePct, 1, 0));
            nonParallelPercentiles.add(new MultiApproxPercentileDoublePackedGroupByFunction(probeArg, probePct, 1, 0));

            try {
                for (int i = 0, n = parallelPercentiles.size(); i < n; i++) {
                    final GroupByFunction fn = parallelPercentiles.getQuick(i);
                    Assert.assertTrue(fn instanceof BinaryFunction);
                    final BinaryFunction binary = (BinaryFunction) fn;
                    Assert.assertSame(probeArg, binary.getLeft());
                    Assert.assertSame(probePct, binary.getRight());
                    Assert.assertFalse(fn.isConstant());
                    Assert.assertFalse(fn.isRuntimeConstant());
                    Assert.assertTrue(fn.supportsParallelism());
                    // Mismatched UnaryFunction and BinaryFunction must NOT receive state (fails if override is removed).
                    fn.offerStateTo(mismatchedUnary);
                    fn.offerStateTo(mismatchedBinary);
                }
                for (int i = 0, n = nonParallelArgPercentiles.size(); i < n; i++) {
                    final GroupByFunction fn = nonParallelArgPercentiles.getQuick(i);
                    Assert.assertFalse(fn.isConstant());
                    Assert.assertFalse(fn.isRuntimeConstant());
                    Assert.assertFalse(fn.supportsParallelism());
                }
                Assert.assertEquals(0, argOffers[0]);
                Assert.assertEquals(0, pctOffers[0]);

                for (int i = 0, n = parallelPercentiles.size(); i < n; i++) {
                    final GroupByFunction fn = parallelPercentiles.getQuick(i);
                    fn.offerStateTo(parallelPercentileClones.getQuick(i));
                    fn.cursorClosed();
                    fn.cursorClosedShared();
                    fn.toTopShared();
                }
                Assert.assertEquals(parallelPercentiles.size(), argOffers[0]);
                Assert.assertEquals(parallelPercentiles.size(), pctOffers[0]);
                Assert.assertEquals(parallelPercentiles.size(), argClosed[0]);
                Assert.assertEquals(parallelPercentiles.size() * 2, pctClosed[0]);
                Assert.assertEquals(0, argToTop[0]);
                Assert.assertEquals(parallelPercentiles.size(), pctToTop[0]);

                for (int i = 0, n = parallelPercentiles.size(); i < n; i++) {
                    parallelPercentiles.getQuick(i).toTop();
                }
                Assert.assertEquals(parallelPercentiles.size(), argToTop[0]);
                Assert.assertEquals(parallelPercentiles.size() * 2, pctToTop[0]);

                argClosed[0] = 0;
                argToTop[0] = 0;
                pctClosed[0] = 0;
                pctToTop[0] = 0;
                for (int i = 0, n = nonParallelPercentiles.size(); i < n; i++) {
                    final GroupByFunction fn = nonParallelPercentiles.getQuick(i);
                    fn.cursorClosed();
                    fn.cursorClosedShared();
                    fn.toTopShared();
                }
                Assert.assertEquals(nonParallelPercentiles.size(), argClosed[0]);
                Assert.assertEquals(nonParallelPercentiles.size() * 2, pctClosed[0]);
                Assert.assertEquals(0, argToTop[0]);
                Assert.assertEquals(nonParallelPercentiles.size(), pctToTop[0]);
            } finally {
                Misc.freeObjList(parallelPercentiles);
                Misc.freeObjList(nonParallelArgPercentiles);
                Misc.freeObjList(parallelPercentileClones);
                Misc.freeObjList(nonParallelPercentiles);
            }

            // 5. AbstractArrayAggDoubleGroupByFunction.cursorClosedShared() invalidates
            // primary.cachedSrcPtr without calling cursorClosed() on the shared clone's arg.
            final double[] sampleVal = {1.0};
            final int[] arrayAggArgClosed = {0};
            final Function arrayAggPrimaryArg = new DoubleFunction() {
                @Override
                public double getDouble(Record rec) {
                    return sampleVal[0];
                }
            };
            final Function arrayAggSharedArg = new DoubleFunction() {
                @Override
                public void cursorClosed() {
                    arrayAggArgClosed[0]++;
                }

                @Override
                public double getDouble(Record rec) {
                    return Double.NaN;
                }
            };
            final ArrayColumnTypes aggTypes = new ArrayColumnTypes();
            try (ArrayAggDoubleGroupByFunction aggPrimary = new ArrayAggDoubleGroupByFunction(arrayAggPrimaryArg, configuration);
                 ArrayAggDoubleGroupByFunction aggShared = new ArrayAggDoubleGroupByFunction(arrayAggSharedArg, configuration);
                 GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1MB) {
                     private long buffer;

                     // Reuses the first buffer for each value, as an allocator may after clear().
                     @Override
                     public long malloc(long size) {
                         if (buffer == 0) {
                             buffer = super.malloc(size);
                         }
                         return buffer;
                     }
                 };
                 SimpleMapValue mapValue = new SimpleMapValue(5)) {
                aggPrimary.initValueTypes(aggTypes);
                aggPrimary.initValueIndex(0);
                aggShared.initSharedFrom(aggPrimary);
                aggPrimary.setAllocator(allocator);
                aggPrimary.setEmpty(mapValue);

                aggPrimary.computeFirst(mapValue, null, 0);
                final long firstPtr = mapValue.getLong(0);
                final ArrayView firstView = aggShared.getArray(mapValue);
                Assert.assertEquals(1.0, firstView.getDouble(0), 0.0);

                // A new value at the address of the cached one, without aggPrimary.clear(), reads stale.
                sampleVal[0] = 99.0;
                aggPrimary.computeFirst(mapValue, null, 0);
                Assert.assertEquals(firstPtr, mapValue.getLong(0));
                Assert.assertEquals(1.0, aggShared.getArray(mapValue).getDouble(0), 0.0);

                aggShared.cursorClosedShared();
                Assert.assertEquals(0, arrayAggArgClosed[0]);
                Assert.assertEquals(99.0, aggShared.getArray(mapValue).getDouble(0), 0.0);
            }
        });
    }

    @Test
    public void testSharedGroupByToTopDoesNotTouchUninitializedCloneArgs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT)");
            execute("CREATE TABLE orders (grp INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_ts TIMESTAMP, rate DOUBLE)");
            execute("INSERT INTO a VALUES (1), (2)");
            execute("""
                    INSERT INTO orders VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("INSERT INTO rates VALUES ('2023-01-01T00:00:00.000000Z', 0.1)");

            // Non-keyed outer GROUP BY whose shared cursor sits on the slave side of a nested-loop
            // LEFT JOIN (causing slaveCursor.toTop() during execution). timestamp_shuffle() throws
            // NPE if toTop() reaches its uninitialized clone arg.
            assertQuery("""
                    SELECT a.id, sub.rate
                    FROM a
                    LEFT JOIN (
                        SELECT max(timestamp_shuffle('2024-01-01T00:00:00.000000Z'::timestamp, '2024-01-02T00:00:00.000000Z'::timestamp)) AS mx
                        FROM orders
                    ) o ON o.mx > dateadd('d', a.id, '2020-01-01T00:00:00.000000Z'::timestamp)
                    LEFT JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_ts <= o.mx AND rate > a.id * 0.01
                    ) sub
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read", "Nested Loop Left Join")
                    .withPlanContaining("(Shared)", "Nested Loop Left Join")
                    .returns("""
                            id\trate
                            1\t0.1
                            2\t0.1
                            """);

            // Keyed outer GROUP BY covering both regular aggregates and percentile aggregates
            // whose arguments wrap timestamp_shuffle().
            assertQuery("""
                    SELECT a.id, o.grp, sub.rate
                    FROM a
                    LEFT JOIN (
                        SELECT grp,
                               max(timestamp_shuffle('2024-01-01T00:00:00.000000Z'::timestamp, '2024-01-02T00:00:00.000000Z'::timestamp)) AS mx,
                               percentile_disc(timestamp_shuffle('2024-01-01T00:00:00.000000Z'::timestamp, '2024-01-02T00:00:00.000000Z'::timestamp)::double, 0.5) AS pd,
                               approx_percentile(timestamp_shuffle('2024-01-01T00:00:00.000000Z'::timestamp, '2024-01-02T00:00:00.000000Z'::timestamp)::double, 0.5) AS ap
                        FROM orders
                        GROUP BY grp
                    ) o ON o.mx > dateadd('d', a.id, '2020-01-01T00:00:00.000000Z'::timestamp)
                    LEFT JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_ts <= o.mx AND o.pd > 0.0 AND o.ap > 0.0 AND rate > a.id * 0.01
                    ) sub
                    ORDER BY a.id, o.grp
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read", "Nested Loop Left Join")
                    .withPlanContaining("(Shared)", "Nested Loop Left Join")
                    .returns("""
                            id\tgrp\trate
                            1\t1\t0.1
                            1\t2\t0.1
                            2\t1\t0.1
                            2\t2\t0.1
                            """);
        });
    }

    @Test
    public void testSharedKeyedGroupByApproxPercentileAndMedian() throws Exception {
        assertMemoryLeak(() -> {
            createSharedGroupByAggTables();
            execute("CREATE TABLE thresholds (min_val DOUBLE, label STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO thresholds VALUES
                    (  5.0, 'T5',   '2024-01-01T00:00:01.000000Z'),
                    ( 12.0, 'T12',  '2024-01-01T00:00:02.000000Z'),
                    ( 50.0, 'T50',  '2024-01-01T00:00:03.000000Z'),
                    (500.0, 'T500', '2024-01-01T00:00:04.000000Z')
                    """);
            execute("CREATE TABLE orders_cross (grp INT, v_long LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders_cross VALUES
                    (1,  1, '2024-01-01T00:00:01.000000Z'),
                    (1, 10, '2024-01-01T00:00:02.000000Z'),
                    (1, 10, '2024-01-01T00:00:03.000000Z'),
                    (1, 10, '2024-01-01T00:00:04.000000Z'),
                    (2, 10, '2024-01-01T00:01:01.000000Z'),
                    (2, 15, '2024-01-01T00:01:02.000000Z'),
                    (2, 15, '2024-01-01T00:01:03.000000Z'),
                    (2, 15, '2024-01-01T00:01:04.000000Z')
                    """);

            assertQuery("""
                    SELECT o.grp, o.p90_l, o.p90_d, o.med_l, o.med_d, l.qty, l.op90_l, l.op90_d, l.omed_l, l.omed_d
                    FROM (
                        SELECT grp,
                               approx_percentile(v_long, 0.9) AS p90_l,
                               approx_percentile(v_double, 0.9) AS p90_d,
                               approx_median(v_long) AS med_l,
                               approx_median(v_double) AS med_d
                        FROM orders
                        GROUP BY grp
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty, o.p90_l AS op90_l, o.p90_d AS op90_d, o.med_l AS omed_l, o.med_d AS omed_d
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp
                    ) l
                    ORDER BY o.grp, l.qty
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            grp\tp90_l\tp90_d\tmed_l\tmed_d\tqty\top90_l\top90_d\tomed_l\tomed_d
                            1\t91.0\t91.5\t51.0\t51.5\t50\t91.0\t91.5\t51.0\t51.5
                            1\t91.0\t91.5\t51.0\t51.5\t200\t91.0\t91.5\t51.0\t51.5
                            2\t927.0\t924.0\t511.0\t508.0\t100\t927.0\t924.0\t511.0\t508.0
                            3\t10.0\t10.0\t10.0\t10.0\tnull\tnull\tnull\tnull\tnull
                            """);

            // Positional ORDER BY 3 over both default and high-precision packed approx_percentile
            final String highPrecisionLateralSql = """
                    SELECT o.grp, o.p90_l, o.p90_d, l.op90_l, l.op90_d, l.qty
                    FROM (
                        SELECT grp,
                               approx_percentile(v_long, 0.9, 3) AS p90_l,
                               approx_percentile(v_double, 0.9, 3) AS p90_d
                        FROM orders
                        GROUP BY grp
                    ) o
                    JOIN LATERAL (
                        SELECT o.p90_l + 1.0 AS op90_l, o.p90_d + 1.0 AS op90_d, f.qty
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp
                        ORDER BY 3
                    ) l
                    ORDER BY o.grp, l.qty
                    """;
            assertQuery(highPrecisionLateralSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            grp\tp90_l\tp90_d\top90_l\top90_d\tqty
                            1\t90.0\t90.0546875\t91.0\t91.0546875\t50
                            1\t90.0\t90.0546875\t91.0\t91.0546875\t200
                            2\t900.0\t900.4375\t901.0\t901.4375\t100
                            """);
            assertSqlCursors(
                    """
                            SELECT o.grp, o.p90_l, o.p90_d, o.p90_l + 1.0 AS op90_l, o.p90_d + 1.0 AS op90_d, f.qty
                            FROM (
                                SELECT grp,
                                       approx_percentile(v_long, 0.9, 3) AS p90_l,
                                       approx_percentile(v_double, 0.9, 3) AS p90_d
                                FROM orders
                                GROUP BY grp
                            ) o
                            JOIN fills f ON f.order_id = o.grp
                            ORDER BY o.grp, f.qty
                            """,
                    highPrecisionLateralSql
            );

            // Cross-group check: p0(grp=2) == p90(grp=1); an uninitialized shared clone evaluates p0
            // and falsely joins grp=1 to grp=2 while dropping grp=2.
            assertQuery("""
                    SELECT o.grp, o.p90, l.inner_p90, l.label
                    FROM (SELECT grp, approx_percentile(v_long, 0.9) AS p90 FROM orders_cross GROUP BY grp) o
                    JOIN LATERAL (SELECT o.p90 AS inner_p90, label FROM thresholds WHERE min_val <= o.p90) l
                    ORDER BY o.grp, l.label
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .expectSize()
                    .returns("""
                            grp\tp90\tinner_p90\tlabel
                            1\t10.0\t10.0\tT5
                            2\t15.0\t15.0\tT12
                            2\t15.0\t15.0\tT5
                            """);

            // Cached factory re-execution with changing bind-variable percentile across both
            // default (non-packed) and precision-3 (packed) approx_percentile variants.
            final String bindSql = """
                    SELECT o.grp, o.pl, o.pd, o.plp, o.pdp, l.qty, l.opl, l.opd, l.oplp, l.opdp
                    FROM (
                        SELECT grp,
                               approx_percentile(v_long, $1) AS pl,
                               approx_percentile(v_double, $1) AS pd,
                               approx_percentile(v_long, $1, 3) AS plp,
                               approx_percentile(v_double, $1, 3) AS pdp
                        FROM orders
                        GROUP BY grp
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty, o.pl AS opl, o.pd AS opd, o.plp AS oplp, o.pdp AS opdp
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp
                    ) l
                    ORDER BY o.grp, l.qty
                    """;
            bindVariableService.clear();
            bindVariableService.setDouble(0, 0.9);
            assertQuery(bindSql).noLeakCheck().withBatchPlanContaining("Shared Result", "Shared Read").assertsPlanContaining("(Shared)");
            try (RecordCursorFactory factory = select(bindSql)) {
                new QueryAssertion(engine, factory)
                        .withContext(sqlExecutionContext)
                        .returns("""
                                grp\tpl\tpd\tplp\tpdp\tqty\topl\topd\toplp\topdp
                                1\t91.0\t91.5\t90.0\t90.0546875\t50\t91.0\t91.5\t90.0\t90.0546875
                                1\t91.0\t91.5\t90.0\t90.0546875\t200\t91.0\t91.5\t90.0\t90.0546875
                                2\t927.0\t924.0\t900.0\t900.4375\t100\t927.0\t924.0\t900.0\t900.4375
                                3\t10.0\t10.0\t10.0\t10.0\tnull\tnull\tnull\tnull\tnull
                                """);
                bindVariableService.setDouble(0, 0.1);
                new QueryAssertion(engine, factory)
                        .withContext(sqlExecutionContext)
                        .returns("""
                                grp\tpl\tpd\tplp\tpdp\tqty\topl\topd\toplp\topdp
                                1\t10.0\t10.0\t10.0\t10.0\t50\t10.0\t10.0\t10.0\t10.0
                                1\t10.0\t10.0\t10.0\t10.0\t200\t10.0\t10.0\t10.0\t10.0
                                2\t103.0\t100.0\t100.0\t100.0\t100\t103.0\t100.0\t100.0\t100.0
                                3\t10.0\t10.0\t10.0\t10.0\tnull\tnull\tnull\tnull\tnull
                                """);
                assertSqlCursors(
                        """
                                SELECT o.grp, o.pl, o.pd, o.plp, o.pdp, f.qty,
                                       CASE WHEN f.qty IS NOT NULL THEN o.pl END AS opl,
                                       CASE WHEN f.qty IS NOT NULL THEN o.pd END AS opd,
                                       CASE WHEN f.qty IS NOT NULL THEN o.plp END AS oplp,
                                       CASE WHEN f.qty IS NOT NULL THEN o.pdp END AS opdp
                                FROM (
                                    SELECT grp,
                                           approx_percentile(v_long, $1) AS pl,
                                           approx_percentile(v_double, $1) AS pd,
                                           approx_percentile(v_long, $1, 3) AS plp,
                                           approx_percentile(v_double, $1, 3) AS pdp
                                    FROM orders
                                    GROUP BY grp
                                ) o
                                LEFT JOIN fills f ON f.order_id = o.grp
                                ORDER BY o.grp, f.qty
                                """,
                        bindSql
                );
            }

            // Empty input table on both keyed and non-keyed shared approx_percentile
            assertQuery("""
                    SELECT o.grp, l.qty, l.op
                    FROM (SELECT grp, approx_percentile(v_long, 0.9) AS p FROM orders WHERE grp = 999 GROUP BY grp) o
                    LEFT JOIN LATERAL (SELECT f.qty, o.p AS op FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp) l
                    ORDER BY o.grp
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            grp\tqty\top
                            """);
            assertQuery("""
                    SELECT o.p, l.qty, l.op
                    FROM (SELECT approx_percentile(v_long, 0.9) AS p FROM orders WHERE grp = 999) o
                    LEFT JOIN LATERAL (SELECT f.qty, o.p AS op FROM fills f WHERE f.qty = 50) l
                    ORDER BY l.qty
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            p\tqty\top
                            null\t50\tnull
                            """);
        });
    }

    @Test
    public void testSharedKeyedGroupByInitFailureCleansUpAndRemainsReusable() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createSharedGroupByAggTables();
            final String sql = """
                    SELECT o.grp, o.fs, o.s, l.qty, l.ofs, l.os
                    FROM (
                        SELECT grp,
                               first(sym) AS fs,
                               sum(CASE WHEN test_fault() THEN v_long ELSE 0 END) AS s
                        FROM orders
                        GROUP BY grp
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty, o.fs AS ofs, o.s AS os
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp
                    ) l
                    ORDER BY o.grp, l.qty
                    """;
            final String expected = """
                    grp\tfs\ts\tqty\tofs\tos
                    1\tAAPL\t550\t50\tAAPL\t550
                    1\tAAPL\t550\t200\tAAPL\t550
                    2\tMSFT\t5500\t100\tMSFT\t5500
                    3\tNVDA\t10\tnull\t\tnull
                    """;
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read", "Group By")
                    .assertsPlanContaining("(Shared)", enableParallelGroupBy ? "Async Group By" : "GroupBy vectorized: false");
            // Batch initializes the shared host UDF once on the query context rather than per legacy worker clone.
            final int expectedInits = isBatchEngine() ? 1 : (enableParallelGroupBy ? 1 + sqlExecutionContext.getSharedQueryWorkerCount() : 1);
            try (RecordCursorFactory factory = select(sql)) {
                int failureCount = 0;
                for (int failAfter = 0; ; failAfter++) {
                    TestFaultFunctionFactory.armToFailAfterInits(failAfter);
                    try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                        // Confirms shared sum() skips unused argument initialization in both
                        // serial (1 owner init) and parallel (1 owner + workerCount worker inits).
                        Assert.assertEquals(expectedInits, failAfter);
                        break;
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getMessage().contains("test_fault: injected init failure"));
                        Assert.assertEquals(1, TestFaultFunctionFactory.faultsTriggered());
                        failureCount++;
                    } finally {
                        TestFaultFunctionFactory.disarm();
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                Assert.assertEquals(expectedInits, failureCount);

                // The cached factory must remain clean and reusable after the init failures.
                new QueryAssertion(engine, factory)
                        .withContext(sqlExecutionContext)
                        .returns(expected);
            }

            // Same exact init-count check on non-keyed shared GROUP BY (GroupByNotKeyed / AsyncGroupByNotKeyed).
            final String nonKeyedSql = """
                    SELECT o.s, l.qty, l.os
                    FROM (
                        SELECT sum(CASE WHEN test_fault() THEN v_long ELSE 0 END) AS s
                        FROM orders
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty, o.s AS os
                        FROM fills f
                        WHERE f.qty <= o.s
                    ) l
                    ORDER BY l.qty
                    """;
            assertQuery(nonKeyedSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read", "Group By")
                    .assertsPlanContaining("(Shared)", enableParallelGroupBy ? "Async Group By" : "GroupBy vectorized: false");
            try (RecordCursorFactory factory = select(nonKeyedSql)) {
                int failureCount = 0;
                for (int failAfter = 0; ; failAfter++) {
                    TestFaultFunctionFactory.armToFailAfterInits(failAfter);
                    try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(expectedInits, failAfter);
                        break;
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getMessage().contains("test_fault: injected init failure"));
                        Assert.assertEquals(1, TestFaultFunctionFactory.faultsTriggered());
                        failureCount++;
                    } finally {
                        TestFaultFunctionFactory.disarm();
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                Assert.assertEquals(expectedInits, failureCount);

                new QueryAssertion(engine, factory)
                        .withContext(sqlExecutionContext)
                        .returns("""
                                s\tqty\tos
                                6060\t50\t6060
                                6060\t100\t6060
                                6060\t200\t6060
                                """);
            }
        });
    }

    @Test
    public void testSharedKeyedGroupByNonStaticAndConstantSymbolAggregates() throws Exception {
        assertMemoryLeak(() -> {
            createSharedGroupByAggTables();

            // Non-static dynamic cast SYMBOL on keyed GROUP BY (first, last, mode)
            assertQuery("""
                    SELECT o.grp, o.fs, o.ls, o.ms, l.qty, l.ofs, l.ols, l.oms, l.same_fs, l.same_ms
                    FROM (
                        SELECT grp,
                               first(label::SYMBOL) AS fs,
                               last(label::SYMBOL) AS ls,
                               mode(label::SYMBOL) AS ms
                        FROM orders
                        GROUP BY grp
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty,
                               concat(o.fs, '_ok') AS ofs,
                               o.ls AS ols,
                               concat(o.ms, '_m') AS oms,
                               nullif(o.fs, o.ms) AS same_fs,
                               o.fs = o.ls AS same_ms
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp
                    ) l
                    ORDER BY o.grp, l.qty
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            grp\tfs\tls\tms\tqty\tofs\tols\toms\tsame_fs\tsame_ms
                            1\tAAPL\tGOOG\tMSFT\t50\tAAPL_ok\tGOOG\tMSFT_m\tAAPL\tfalse
                            1\tAAPL\tGOOG\tMSFT\t200\tAAPL_ok\tGOOG\tMSFT_m\tAAPL\tfalse
                            2\tMSFT\tIBM\tAAPL\t100\tMSFT_ok\tIBM\tAAPL_m\tMSFT\tfalse
                            3\tNVDA\tNVDA\tNVDA\tnull\t\t\t\t\tfalse
                            """);

            // Non-static dynamic cast SYMBOL on non-keyed GROUP BY
            assertQuery("""
                    SELECT o.fs, o.ms, l.qty, l.ofs, l.oms
                    FROM (
                        SELECT first(label::SYMBOL) AS fs, mode(label::SYMBOL) AS ms
                        FROM orders
                        WHERE grp = 2
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty, concat(o.fs, '_ok') AS ofs, concat(o.ms, '_m') AS oms
                        FROM fills f
                        WHERE f.qty >= 100
                    ) l
                    ORDER BY l.qty
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            fs\tms\tqty\tofs\toms
                            MSFT\tAAPL\t100\tMSFT_ok\tAAPL_m
                            MSFT\tAAPL\t200\tMSFT_ok\tAAPL_m
                            """);

            // Static SYMBOL on non-keyed GROUP BY (exercises AsyncGroupByNotKeyedRecordCursorFactory
            // when parallel = true for both first(sym) and mode(sym))
            assertQuery("""
                    SELECT o.fs, o.ms, l.qty, l.ofs, l.oms
                    FROM (
                        SELECT first(sym) AS fs, mode(sym) AS ms
                        FROM orders
                        WHERE grp = 2
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty, o.fs AS ofs, o.ms AS oms
                        FROM fills f
                        WHERE f.qty >= 100
                    ) l
                    ORDER BY l.qty
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read", "Group By")
                    .withPlanContaining("(Shared)", enableParallelGroupBy ? "Async JIT Group By" : "GroupBy vectorized: false")
                    .returns("""
                            fs\tms\tqty\tofs\toms
                            MSFT\tAAPL\t100\tMSFT\tAAPL
                            MSFT\tAAPL\t200\tMSFT\tAAPL
                            """);

            // Dynamic SYMBOL column from an inner subquery
            assertQuery("""
                    SELECT o.grp, l.qty, l.ofs, l.oms
                    FROM (
                        SELECT grp, first(s) AS fs, mode(s) AS ms
                        FROM (SELECT grp, label::SYMBOL AS s FROM orders)
                        GROUP BY grp
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty, o.fs AS ofs, o.ms AS oms
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp
                    ) l
                    ORDER BY o.grp, l.qty
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            grp\tqty\tofs\toms
                            1\t50\tAAPL\tMSFT
                            1\t200\tAAPL\tMSFT
                            2\t100\tMSFT\tAAPL
                            3\tnull\t\t
                            """);

            // Constant SYMBOL alone (runs on AsyncGroupByRecordCursorFactory when parallel = true)
            assertQuery("""
                    SELECT o.grp, l.qty, l.fc, l.mc
                    FROM (
                        SELECT grp, first('CONST'::SYMBOL) AS fc, mode('CONST'::SYMBOL) AS mc
                        FROM orders
                        GROUP BY grp
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty, o.fc AS fc, o.mc AS mc
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp
                    ) l
                    ORDER BY o.grp, l.qty
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read", "Group By")
                    .withPlanContaining("(Shared)", enableParallelGroupBy ? "Async Group By" : "GroupBy vectorized: false")
                    .returns("""
                            grp\tqty\tfc\tmc
                            1\t50\tCONST\tCONST
                            1\t200\tCONST\tCONST
                            2\t100\tCONST\tCONST
                            3\tnull\t\t
                            """);

            // list() (newSymbolTable() returns null; valueOf/valueBOf resolve through effectiveArg)
            final String list = """
                    SELECT o.grp, l.qty, l.fl, l.ml, l.eq_fm, l.eq_mf
                    FROM (
                        SELECT grp,
                               first(list('X', 'Y')) AS fl,
                               mode(list('Y', 'Y', 'X')) AS ml
                        FROM orders
                        GROUP BY grp
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty,
                               concat(o.fl, '_v') AS fl,
                               concat(o.ml, '_m') AS ml,
                               o.fl::STRING = o.ml::STRING AS eq_fm,
                               o.ml::STRING = o.fl::STRING AS eq_mf
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp
                    ) l
                    ORDER BY o.grp, l.qty
                    """;
            // list() returns its next value at each call, so the values follow the calls an engine makes
            if (!isBatchEngine()) {
                assertQuery(list)
                        .noLeakCheck()
                        .withPlanContaining("(Shared)")
                        .returns("""
                                grp\tqty\tfl\tml\teq_fm\teq_mf
                                1\t50\tX_v\tY_m\tfalse\tfalse
                                1\t200\tX_v\tY_m\tfalse\tfalse
                                2\t100\tY_v\tY_m\ttrue\ttrue
                                3\tnull\t\t\tfalse\tfalse
                                """);
            } else {
                // BATCH calls it once a row: the first rows of the groups are the rows 1, 11 and 21, where a list of two is at
                // X, and among the ten rows of a group two of each three are Y in the list of three
                assertQuery(list)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanContaining("Shared Result", "Shared Read")
                        .returns("""
                                grp\tqty\tfl\tml\teq_fm\teq_mf
                                1\t50\tX_v\tY_m\tfalse\tfalse
                                1\t200\tX_v\tY_m\tfalse\tfalse
                                2\t100\tX_v\tY_m\tfalse\tfalse
                                3\tnull\t\t\tfalse\tfalse
                                """);
            }
        });
    }

    @Test
    public void testSharedKeyedGroupByPercentileBindVarAndSubqueryDonation() throws Exception {
        assertMemoryLeak(() -> {
            createSharedGroupByAggTables();
            execute("CREATE TABLE params (p DOUBLE, v LONG)");
            execute("INSERT INTO params VALUES (0.9, 50)");

            // Bind-variable percentile_disc and percentile_cont re-execution on shared keyed GROUP BY
            final String bindSql = """
                    SELECT o.grp, o.pdl, o.pdd, o.pcd, l.qty, l.opdl, l.opdd, l.opcd
                    FROM (
                        SELECT grp,
                               percentile_disc(v_long, $1) AS pdl,
                               percentile_disc(v_double, $1) AS pdd,
                               percentile_cont(v_double, $1) AS pcd
                        FROM orders
                        GROUP BY grp
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty, o.pdl AS opdl, o.pdd AS opdd, o.pcd AS opcd
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp
                    ) l
                    ORDER BY o.grp, l.qty
                    """;
            bindVariableService.clear();
            bindVariableService.setDouble(0, 0.9);
            assertQuery(bindSql).noLeakCheck().withBatchPlanContaining("Shared Result", "Shared Read").assertsPlanContaining("(Shared)");
            try (RecordCursorFactory factory = select(bindSql)) {
                new QueryAssertion(engine, factory)
                        .withContext(sqlExecutionContext)
                        .returns("""
                                grp\tpdl\tpdd\tpcd\tqty\topdl\topdd\topcd
                                1\t90\t90.0\t91.0\t50\t90\t90.0\t91.0
                                1\t90\t90.0\t91.0\t200\t90\t90.0\t91.0
                                2\t900\t900.0\t910.0\t100\t900\t900.0\t910.0
                                3\t10\t10.0\t10.0\tnull\tnull\tnull\tnull
                                """);
                bindVariableService.setDouble(0, 0.1);
                new QueryAssertion(engine, factory)
                        .withContext(sqlExecutionContext)
                        .returns("""
                                grp\tpdl\tpdd\tpcd\tqty\topdl\topdd\topcd
                                1\t10\t10.0\t19.0\t50\t10\t10.0\t19.0
                                1\t10\t10.0\t19.0\t200\t10\t10.0\t19.0
                                2\t100\t100.0\t190.0\t100\t100\t100.0\t190.0
                                3\t10\t10.0\t10.0\tnull\tnull\tnull\tnull
                                """);
            }

            // DOUBLE[] bind-variable re-execution across all six array-percentile functions
            // (exercises percentileFunc.init() on shared clones for MultiPercentileDisc/Cont and
            // all four MultiApproxPercentile variants).
            final String arrayBindSql = """
                    SELECT o.grp, o.pdd, o.pcd, o.apl, o.apd, o.aplp, o.apdp,
                           l.qty, l.opdd, l.opcd, l.oapl, l.oapd, l.oaplp, l.oapdp
                    FROM (
                        SELECT grp,
                               percentile_disc(v_double, $1) AS pdd,
                               percentile_cont(v_double, $1) AS pcd,
                               approx_percentile(v_long, $1) AS apl,
                               approx_percentile(v_double, $1) AS apd,
                               approx_percentile(v_long, $1, 4) AS aplp,
                               approx_percentile(v_double, $1, 4) AS apdp
                        FROM orders
                        GROUP BY grp
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty,
                               o.pdd AS opdd,
                               o.pcd AS opcd,
                               o.apl AS oapl,
                               o.apd AS oapd,
                               o.aplp AS oaplp,
                               o.apdp AS oapdp
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp
                    ) l
                    ORDER BY o.grp, l.qty
                    """;
            final String arrayBindOracleSql = """
                    SELECT o.grp, o.pdd, o.pcd, o.apl, o.apd, o.aplp, o.apdp, f.qty,
                           CASE WHEN f.qty IS NOT NULL THEN o.pdd END AS opdd,
                           CASE WHEN f.qty IS NOT NULL THEN o.pcd END AS opcd,
                           CASE WHEN f.qty IS NOT NULL THEN o.apl END AS oapl,
                           CASE WHEN f.qty IS NOT NULL THEN o.apd END AS oapd,
                           CASE WHEN f.qty IS NOT NULL THEN o.aplp END AS oaplp,
                           CASE WHEN f.qty IS NOT NULL THEN o.apdp END AS oapdp
                    FROM (
                        SELECT grp,
                               percentile_disc(v_double, $1) AS pdd,
                               percentile_cont(v_double, $1) AS pcd,
                               approx_percentile(v_long, $1) AS apl,
                               approx_percentile(v_double, $1) AS apd,
                               approx_percentile(v_long, $1, 4) AS aplp,
                               approx_percentile(v_double, $1, 4) AS apdp
                        FROM orders
                        GROUP BY grp
                    ) o
                    LEFT JOIN fills f ON f.order_id = o.grp
                    ORDER BY o.grp, f.qty
                    """;
            try (DirectArray percentiles = new DirectArray()) {
                percentiles.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
                percentiles.setDimLen(0, 2);
                percentiles.applyShape();
                percentiles.putDouble(0, 0.5);
                percentiles.putDouble(1, 0.9);
                bindVariableService.clear();
                bindVariableService.setArray(0, percentiles);
                assertQuery(arrayBindSql).noLeakCheck().withBatchPlanContaining("Shared Result", "Shared Read").assertsPlanContaining("(Shared)");
                try (RecordCursorFactory factory = select(arrayBindSql)) {
                    new QueryAssertion(engine, factory)
                            .withContext(sqlExecutionContext)
                            .returns("""
                                    grp\tpdd\tpcd\tapl\tapd\taplp\tapdp\tqty\topdd\topcd\toapl\toapd\toaplp\toapdp
                                    1\t[50.0,90.0]\t[55.0,91.0]\t[51.0,91.0]\t[51.5,91.5]\t[50.0,90.0]\t[50.00146484375,90.00341796875]\t50\t[50.0,90.0]\t[55.0,91.0]\t[51.0,91.0]\t[51.5,91.5]\t[50.0,90.0]\t[50.00146484375,90.00341796875]
                                    1\t[50.0,90.0]\t[55.0,91.0]\t[51.0,91.0]\t[51.5,91.5]\t[50.0,90.0]\t[50.00146484375,90.00341796875]\t200\t[50.0,90.0]\t[55.0,91.0]\t[51.0,91.0]\t[51.5,91.5]\t[50.0,90.0]\t[50.00146484375,90.00341796875]
                                    2\t[500.0,900.0]\t[550.0,910.0]\t[511.0,927.0]\t[508.0,924.0]\t[500.0,900.0]\t[500.01171875,900.02734375]\t100\t[500.0,900.0]\t[550.0,910.0]\t[511.0,927.0]\t[508.0,924.0]\t[500.0,900.0]\t[500.01171875,900.02734375]
                                    3\t[10.0,10.0]\t[10.0,10.0]\t[10.0,10.0]\t[10.0,10.0]\t[10.0,10.0]\t[10.0,10.0]\tnull\tnull\tnull\tnull\tnull\tnull\tnull
                                    """);

                    percentiles.putDouble(0, 0.1);
                    percentiles.putDouble(1, 0.2);
                    new QueryAssertion(engine, factory)
                            .withContext(sqlExecutionContext)
                            .returns("""
                                    grp\tpdd\tpcd\tapl\tapd\taplp\tapdp\tqty\topdd\topcd\toapl\toapd\toaplp\toapdp
                                    1\t[10.0,20.0]\t[19.0,28.0]\t[10.0,20.0]\t[10.0,20.5]\t[10.0,20.0]\t[10.0,20.00048828125]\t50\t[10.0,20.0]\t[19.0,28.0]\t[10.0,20.0]\t[10.0,20.5]\t[10.0,20.0]\t[10.0,20.00048828125]
                                    1\t[10.0,20.0]\t[19.0,28.0]\t[10.0,20.0]\t[10.0,20.5]\t[10.0,20.0]\t[10.0,20.00048828125]\t200\t[10.0,20.0]\t[19.0,28.0]\t[10.0,20.0]\t[10.0,20.5]\t[10.0,20.0]\t[10.0,20.00048828125]
                                    2\t[100.0,200.0]\t[190.0,280.0]\t[103.0,207.0]\t[100.0,204.0]\t[100.0,200.0]\t[100.0,200.00390625]\t100\t[100.0,200.0]\t[190.0,280.0]\t[103.0,207.0]\t[100.0,204.0]\t[100.0,200.0]\t[100.0,200.00390625]
                                    3\t[10.0,10.0]\t[10.0,10.0]\t[10.0,10.0]\t[10.0,10.0]\t[10.0,10.0]\t[10.0,10.0]\tnull\tnull\tnull\tnull\tnull\tnull\tnull
                                    """);
                    assertSqlCursors(arrayBindOracleSql, arrayBindSql);
                }
            }

            // Scalar sub-queries in percentileFunc and aggregate args must execute once per query
            // (donated to shared clones via initShared / skipped for unused aggregate args).
            record SubQueryCase(String sql, String expected) {
            }
            final ObjList<SubQueryCase> subQueryCases = new ObjList<>();
            subQueryCases.add(new SubQueryCase(
                    """
                            SELECT o.grp, o.val, l.qty, l.oval
                            FROM (SELECT grp, percentile_disc(v_long, CASE WHEN (SELECT count() = 1 FROM params WHERE test_latched_counter()) AND true THEN 0.9 ELSE 0.1 END) AS val FROM orders GROUP BY grp) o
                            LEFT JOIN LATERAL (SELECT f.qty, o.val AS oval FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp) l
                            ORDER BY o.grp, l.qty
                            """,
                    """
                            grp\tval\tqty\toval
                            1\t90\t50\t90
                            1\t90\t200\t90
                            2\t900\t100\t900
                            3\t10\tnull\tnull
                            """
            ));
            subQueryCases.add(new SubQueryCase(
                    """
                            SELECT o.grp, o.val, l.qty, l.oval
                            FROM (SELECT grp, percentile_disc(v_double, CASE WHEN (SELECT count() = 1 FROM params WHERE test_latched_counter()) AND true THEN 0.9 ELSE 0.1 END) AS val FROM orders GROUP BY grp) o
                            LEFT JOIN LATERAL (SELECT f.qty, o.val AS oval FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp) l
                            ORDER BY o.grp, l.qty
                            """,
                    """
                            grp\tval\tqty\toval
                            1\t90.0\t50\t90.0
                            1\t90.0\t200\t90.0
                            2\t900.0\t100\t900.0
                            3\t10.0\tnull\tnull
                            """
            ));
            subQueryCases.add(new SubQueryCase(
                    """
                            SELECT o.grp, o.val, l.qty, l.oval
                            FROM (SELECT grp, percentile_cont(v_double, CASE WHEN (SELECT count() = 1 FROM params WHERE test_latched_counter()) AND true THEN 0.9 ELSE 0.1 END) AS val FROM orders GROUP BY grp) o
                            LEFT JOIN LATERAL (SELECT f.qty, o.val AS oval FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp) l
                            ORDER BY o.grp, l.qty
                            """,
                    """
                            grp\tval\tqty\toval
                            1\t91.0\t50\t91.0
                            1\t91.0\t200\t91.0
                            2\t910.0\t100\t910.0
                            3\t10.0\tnull\tnull
                            """
            ));
            subQueryCases.add(new SubQueryCase(
                    """
                            SELECT o.grp, o.val, l.qty, l.oval
                            FROM (SELECT grp, percentile_disc(v_double, CASE WHEN (SELECT count() = 1 FROM params WHERE test_latched_counter()) AND true THEN ARRAY[0.5, 0.9] ELSE ARRAY[0.1, 0.2] END) AS val FROM orders GROUP BY grp) o
                            LEFT JOIN LATERAL (SELECT f.qty, o.val AS oval FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp) l
                            ORDER BY o.grp, l.qty
                            """,
                    """
                            grp\tval\tqty\toval
                            1\t[50.0,90.0]\t50\t[50.0,90.0]
                            1\t[50.0,90.0]\t200\t[50.0,90.0]
                            2\t[500.0,900.0]\t100\t[500.0,900.0]
                            3\t[10.0,10.0]\tnull\tnull
                            """
            ));
            subQueryCases.add(new SubQueryCase(
                    """
                            SELECT o.grp, o.val, l.qty, l.oval
                            FROM (SELECT grp, percentile_cont(v_double, CASE WHEN (SELECT count() = 1 FROM params WHERE test_latched_counter()) AND true THEN ARRAY[0.5, 0.9] ELSE ARRAY[0.1, 0.2] END) AS val FROM orders GROUP BY grp) o
                            LEFT JOIN LATERAL (SELECT f.qty, o.val AS oval FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp) l
                            ORDER BY o.grp, l.qty
                            """,
                    """
                            grp\tval\tqty\toval
                            1\t[55.0,91.0]\t50\t[55.0,91.0]
                            1\t[55.0,91.0]\t200\t[55.0,91.0]
                            2\t[550.0,910.0]\t100\t[550.0,910.0]
                            3\t[10.0,10.0]\tnull\tnull
                            """
            ));
            subQueryCases.add(new SubQueryCase(
                    """
                            SELECT o.grp, o.val, l.qty, l.oval
                            FROM (SELECT grp, approx_percentile(v_long, CASE WHEN (SELECT count() = 1 FROM params WHERE test_latched_counter()) AND true THEN ARRAY[0.5, 0.9] ELSE ARRAY[0.1, 0.2] END) AS val FROM orders GROUP BY grp) o
                            LEFT JOIN LATERAL (SELECT f.qty, o.val AS oval FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp) l
                            ORDER BY o.grp, l.qty
                            """,
                    """
                            grp\tval\tqty\toval
                            1\t[51.0,91.0]\t50\t[51.0,91.0]
                            1\t[51.0,91.0]\t200\t[51.0,91.0]
                            2\t[511.0,927.0]\t100\t[511.0,927.0]
                            3\t[10.0,10.0]\tnull\tnull
                            """
            ));
            subQueryCases.add(new SubQueryCase(
                    """
                            SELECT o.grp, o.val, l.qty, l.oval
                            FROM (SELECT grp, approx_percentile(v_double, CASE WHEN (SELECT count() = 1 FROM params WHERE test_latched_counter()) AND true THEN ARRAY[0.5, 0.9] ELSE ARRAY[0.1, 0.2] END) AS val FROM orders GROUP BY grp) o
                            LEFT JOIN LATERAL (SELECT f.qty, o.val AS oval FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp) l
                            ORDER BY o.grp, l.qty
                            """,
                    """
                            grp\tval\tqty\toval
                            1\t[51.5,91.5]\t50\t[51.5,91.5]
                            1\t[51.5,91.5]\t200\t[51.5,91.5]
                            2\t[508.0,924.0]\t100\t[508.0,924.0]
                            3\t[10.0,10.0]\tnull\tnull
                            """
            ));
            subQueryCases.add(new SubQueryCase(
                    """
                            SELECT o.grp, o.val, l.qty, l.oval
                            FROM (SELECT grp, approx_percentile(v_long, CASE WHEN (SELECT count() = 1 FROM params WHERE test_latched_counter()) AND true THEN ARRAY[0.5, 0.9] ELSE ARRAY[0.1, 0.2] END, 4) AS val FROM orders GROUP BY grp) o
                            LEFT JOIN LATERAL (SELECT f.qty, o.val AS oval FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp) l
                            ORDER BY o.grp, l.qty
                            """,
                    """
                            grp\tval\tqty\toval
                            1\t[50.0,90.0]\t50\t[50.0,90.0]
                            1\t[50.0,90.0]\t200\t[50.0,90.0]
                            2\t[500.0,900.0]\t100\t[500.0,900.0]
                            3\t[10.0,10.0]\tnull\tnull
                            """
            ));
            subQueryCases.add(new SubQueryCase(
                    """
                            SELECT o.grp, o.val, l.qty, l.oval
                            FROM (SELECT grp, approx_percentile(v_double, CASE WHEN (SELECT count() = 1 FROM params WHERE test_latched_counter()) AND true THEN ARRAY[0.5, 0.9] ELSE ARRAY[0.1, 0.2] END, 4) AS val FROM orders GROUP BY grp) o
                            LEFT JOIN LATERAL (SELECT f.qty, o.val AS oval FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp) l
                            ORDER BY o.grp, l.qty
                            """,
                    """
                            grp\tval\tqty\toval
                            1\t[50.00146484375,90.00341796875]\t50\t[50.00146484375,90.00341796875]
                            1\t[50.00146484375,90.00341796875]\t200\t[50.00146484375,90.00341796875]
                            2\t[500.01171875,900.02734375]\t100\t[500.01171875,900.02734375]
                            3\t[10.0,10.0]\tnull\tnull
                            """
            ));
            subQueryCases.add(new SubQueryCase(
                    """
                            SELECT o.grp, o.val, l.qty, l.oval
                            FROM (
                                SELECT grp, sum(CASE WHEN v_long >= (SELECT max(v) FROM params WHERE test_latched_counter()) THEN v_long ELSE 0 END) AS val
                                FROM orders
                                GROUP BY grp
                            ) o
                            LEFT JOIN LATERAL (SELECT f.qty, o.val AS oval FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp) l
                            ORDER BY o.grp, l.qty
                            """,
                    """
                            grp\tval\tqty\toval
                            1\t450\t50\t450
                            1\t450\t200\t450
                            2\t5500\t100\t5500
                            3\t0\tnull\tnull
                            """
            ));
            for (int i = 0, n = subQueryCases.size(); i < n; i++) {
                final SubQueryCase tc = subQueryCases.getQuick(i);
                assertQuery(tc.sql()).noLeakCheck().withBatchPlanContaining("Shared Result", "Shared Read").assertsPlanContaining("(Shared)");
                try (RecordCursorFactory factory = select(tc.sql())) {
                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor(tc.expected(), cursor, factory.getMetadata(), true);
                    }
                    Assert.assertEquals("scalar sub-query must execute once: " + tc.sql(), 1, TestLatchedCounterFunctionFactory.getCount());
                    new QueryAssertion(engine, factory)
                            .withContext(sqlExecutionContext)
                            .returns(tc.expected());
                }
            }

            // Non-keyed shared GROUP BY with scalar sub-query in percentileFunc: owner must
            // initialize before donating state to shared consumers, including across cached
            // re-executions when the sub-query table changes.
            final String nonKeyedSubQuerySql = """
                    SELECT o.val, l.qty, l.oval
                    FROM (SELECT percentile_disc(v_long, CASE WHEN (SELECT count() = 1 FROM params WHERE test_latched_counter()) AND true THEN 0.9 ELSE 0.1 END) AS val FROM orders WHERE grp = 1) o
                    JOIN LATERAL (SELECT f.qty, o.val AS oval FROM fills f WHERE f.qty >= o.val) l
                    ORDER BY l.qty
                    """;
            assertQuery(nonKeyedSubQuerySql).noLeakCheck().withBatchPlanContaining("Shared Result", "Shared Read").assertsPlanContaining("(Shared)");
            try (RecordCursorFactory factory = select(nonKeyedSubQuerySql)) {
                TestLatchedCounterFunctionFactory.reset(null);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor("""
                            val\tqty\toval
                            90\t100\t90
                            90\t200\t90
                            """, cursor, factory.getMetadata(), true);
                }
                Assert.assertEquals(1, TestLatchedCounterFunctionFactory.getCount());
                new QueryAssertion(engine, factory)
                        .withContext(sqlExecutionContext)
                        .expectSize()
                        .returns("""
                                val\tqty\toval
                                90\t100\t90
                                90\t200\t90
                                """);

                execute("INSERT INTO params VALUES (0.1, 50)");
                TestLatchedCounterFunctionFactory.reset(null);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor("""
                            val\tqty\toval
                            10\t50\t10
                            10\t100\t10
                            10\t200\t10
                            """, cursor, factory.getMetadata(), true);
                }
                Assert.assertEquals(2, TestLatchedCounterFunctionFactory.getCount());
                new QueryAssertion(engine, factory)
                        .withContext(sqlExecutionContext)
                        .expectSize()
                        .returns("""
                                val\tqty\toval
                                10\t50\t10
                                10\t100\t10
                                10\t200\t10
                                """);
            }

            // Shared array_agg(DOUBLE) and sparkline(D)/(Dddi) across cached re-executions
            // (exercises AbstractArrayAggDoubleGroupByFunction.cursorClosedShared() and confirms
            // sparkline constant-bound rendering stays intact across shared cursor closes).
            final String arrayAggReexecSql = """
                    SELECT o.grp, o.sp1, o.sp4, o.arr, l.qty, l.osp1, l.osp4, l.oarr
                    FROM (
                        SELECT grp,
                               sparkline(v_double) AS sp1,
                               sparkline(v_double, 0.0, 100.0, 2) AS sp4,
                               array_agg(v_double) AS arr
                        FROM orders
                        GROUP BY grp
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty, o.sp1 AS osp1, o.sp4 AS osp4, o.arr AS oarr
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp
                    ) l
                    ORDER BY o.grp, l.qty
                    """;
            assertQuery(arrayAggReexecSql).noLeakCheck().withBatchPlanContaining("Shared Result", "Shared Read").assertsPlanContaining("(Shared)");
            try (RecordCursorFactory factory = select(arrayAggReexecSql)) {
                final String expected = """
                        grp\tsp1\tsp4\tarr\tqty\tosp1\tosp4\toarr
                        1\t▁▁▂▃▄▄▅▆▇█\t▃▆\t[10.0,20.0,30.0,40.0,50.0,60.0,70.0,80.0,90.0,100.0]\t50\t▁▁▂▃▄▄▅▆▇█\t▃▆\t[10.0,20.0,30.0,40.0,50.0,60.0,70.0,80.0,90.0,100.0]
                        1\t▁▁▂▃▄▄▅▆▇█\t▃▆\t[10.0,20.0,30.0,40.0,50.0,60.0,70.0,80.0,90.0,100.0]\t200\t▁▁▂▃▄▄▅▆▇█\t▃▆\t[10.0,20.0,30.0,40.0,50.0,60.0,70.0,80.0,90.0,100.0]
                        2\t▁▁▂▃▄▄▅▆▇█\t██\t[100.0,200.0,300.0,400.0,500.0,600.0,700.0,800.0,900.0,1000.0]\t100\t▁▁▂▃▄▄▅▆▇█\t██\t[100.0,200.0,300.0,400.0,500.0,600.0,700.0,800.0,900.0,1000.0]
                        3\t█\t▁\t[10.0]\tnull\t\t\tnull
                        """;
                new QueryAssertion(engine, factory).withContext(sqlExecutionContext).returns(expected);
                execute("INSERT INTO orders VALUES (3, 'NVDA', NULL, 'NVDA', 100, 100.0, '2024-01-01T00:02:02.000000Z')");
                new QueryAssertion(engine, factory)
                        .withContext(sqlExecutionContext)
                        .returns("""
                                grp\tsp1\tsp4\tarr\tqty\tosp1\tosp4\toarr
                                1\t▁▁▂▃▄▄▅▆▇█\t▃▆\t[10.0,20.0,30.0,40.0,50.0,60.0,70.0,80.0,90.0,100.0]\t50\t▁▁▂▃▄▄▅▆▇█\t▃▆\t[10.0,20.0,30.0,40.0,50.0,60.0,70.0,80.0,90.0,100.0]
                                1\t▁▁▂▃▄▄▅▆▇█\t▃▆\t[10.0,20.0,30.0,40.0,50.0,60.0,70.0,80.0,90.0,100.0]\t200\t▁▁▂▃▄▄▅▆▇█\t▃▆\t[10.0,20.0,30.0,40.0,50.0,60.0,70.0,80.0,90.0,100.0]
                                2\t▁▁▂▃▄▄▅▆▇█\t██\t[100.0,200.0,300.0,400.0,500.0,600.0,700.0,800.0,900.0,1000.0]\t100\t▁▁▂▃▄▄▅▆▇█\t██\t[100.0,200.0,300.0,400.0,500.0,600.0,700.0,800.0,900.0,1000.0]
                                3\t▁█\t▁█\t[10.0,100.0]\tnull\t\t\tnull
                                """);
            }
        });
    }

    @Test
    public void testSharedKeyedGroupBySymbolAggregateReexecutionAndTruncate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (grp INT, sym SYMBOL, label STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE fills (order_id INT, qty INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 'AAPL', 'AAPL', '2024-01-01T00:00:01.000000Z'),
                    (1, 'MSFT', 'MSFT', '2024-01-01T00:00:02.000000Z'),
                    (1, 'MSFT', 'MSFT', '2024-01-01T00:00:03.000000Z')
                    """);
            execute("INSERT INTO fills VALUES (1, 50, '2024-01-01T00:00:01.000000Z'), (2, 100, '2024-01-01T00:00:02.000000Z')");

            final String staticSql = """
                    SELECT o.grp, l.qty, l.ofs, l.oms
                    FROM (SELECT grp, first(sym) AS fs, mode(sym) AS ms FROM orders GROUP BY grp) o
                    LEFT JOIN LATERAL (SELECT f.qty, o.fs AS ofs, o.ms AS oms FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp) l
                    ORDER BY o.grp, l.qty
                    """;
            final String dynamicSql = """
                    SELECT o.grp, l.qty, l.ofs, l.oms
                    FROM (SELECT grp, first(label::SYMBOL) AS fs, mode(label::SYMBOL) AS ms FROM orders GROUP BY grp) o
                    LEFT JOIN LATERAL (SELECT f.qty, o.fs AS ofs, o.ms AS oms FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp) l
                    ORDER BY o.grp, l.qty
                    """;
            assertQuery(staticSql).noLeakCheck().withBatchPlanContaining("Shared Result", "Shared Read").assertsPlanContaining("(Shared)");
            assertQuery(dynamicSql).noLeakCheck().withBatchPlanContaining("Shared Result", "Shared Read").assertsPlanContaining("(Shared)");
            try (RecordCursorFactory staticFactory = select(staticSql);
                 RecordCursorFactory dynamicFactory = select(dynamicSql)) {
                final String expected1 = """
                        grp\tqty\tofs\toms
                        1\t50\tAAPL\tMSFT
                        """;
                new QueryAssertion(engine, staticFactory).withContext(sqlExecutionContext).returns(expected1);
                new QueryAssertion(engine, dynamicFactory).withContext(sqlExecutionContext).returns(expected1);

                // Append new symbol on the same reader (reuses static view via isViewOfSameReader)
                execute("INSERT INTO orders VALUES (2, 'IBM', 'IBM', '2024-01-01T00:01:01.000000Z')");
                final String expected2 = """
                        grp\tqty\tofs\toms
                        1\t50\tAAPL\tMSFT
                        2\t100\tIBM\tIBM
                        """;
                new QueryAssertion(engine, staticFactory).withContext(sqlExecutionContext).returns(expected2);
                new QueryAssertion(engine, dynamicFactory).withContext(sqlExecutionContext).returns(expected2);

                // Truncate + release readers forces a new SymbolMapReaderImpl on re-execution
                execute("TRUNCATE TABLE orders");
                engine.releaseAllReaders();
                execute("INSERT INTO orders VALUES (1, 'NVDA', 'NVDA', '2024-01-02T00:00:01.000000Z'), (2, 'AMD', 'AMD', '2024-01-02T00:00:02.000000Z')");
                final String expected3 = """
                        grp\tqty\tofs\toms
                        1\t50\tNVDA\tNVDA
                        2\t100\tAMD\tAMD
                        """;
                new QueryAssertion(engine, staticFactory).withContext(sqlExecutionContext).returns(expected3);
                new QueryAssertion(engine, dynamicFactory).withContext(sqlExecutionContext).returns(expected3);
            }

            // Direct static view identity and flyweight-isolation check exercises legacy
            // FirstSymbolGroupByFunction/ModeSymbolGroupByFunction against a legacy TableReader cursor.
            if (!isBatchEngine()) {
                try (RecordCursorFactory baseFactory = select("orders")) {
                    try (RecordCursor cursor1 = baseFactory.getCursor(sqlExecutionContext);
                         FirstSymbolGroupByFunction firstPrimary = new FirstSymbolGroupByFunction(new SymbolColumn(1, true));
                         FirstSymbolGroupByFunction firstShared = new FirstSymbolGroupByFunction(new SymbolColumn(1, false));
                         FirstSymbolGroupByFunction firstShared2 = new FirstSymbolGroupByFunction(new SymbolColumn(1, false));
                         ModeSymbolGroupByFunction modePrimary = new ModeSymbolGroupByFunction(configuration, new SymbolColumn(1, true));
                         ModeSymbolGroupByFunction modeShared = new ModeSymbolGroupByFunction(configuration, new SymbolColumn(1, false))) {
                        firstShared.initSharedFrom(firstPrimary);
                        firstShared2.initSharedFrom(firstPrimary);
                        modeShared.initSharedFrom(modePrimary);
                        firstPrimary.init(cursor1, sqlExecutionContext);
                        modePrimary.init(cursor1, sqlExecutionContext);
                        firstShared.initShared(firstPrimary, cursor1, sqlExecutionContext);
                        firstShared2.initShared(firstPrimary, cursor1, sqlExecutionContext);
                        modeShared.initShared(modePrimary, cursor1, sqlExecutionContext);

                        final SymbolTable firstView1 = firstShared.getOwnSymbolTable();
                        final SymbolTable modeView1 = modeShared.getOwnSymbolTable();
                        Assert.assertTrue(firstShared.isSymbolTableStatic());
                        Assert.assertTrue(modeShared.isSymbolTableStatic());
                        Assert.assertSame(((NullIncludingSymbolTable) firstPrimary.getStaticSymbolTable()).getDelegate(), ((NullIncludingSymbolTable) firstShared.getStaticSymbolTable()).getDelegate());
                        Assert.assertSame(((NullIncludingSymbolTable) modePrimary.getStaticSymbolTable()).getDelegate(), ((NullIncludingSymbolTable) modeShared.getStaticSymbolTable()).getDelegate());
                        Assert.assertTrue(SymbolMapReaderImpl.isViewOfSameReader(firstView1, firstPrimary.getStaticSymbolTable()));
                        Assert.assertTrue(SymbolMapReaderImpl.isViewOfSameReader(modeView1, modePrimary.getStaticSymbolTable()));

                        // Independent views prevent flyweight clobbering in BOTH FirstSymbol and ModeSymbol
                        // (reverting view allocation in either class alone overwrites the first flyweight).
                        final CharSequence firstSharedVal1 = firstShared.valueOf(0);
                        final CharSequence firstSharedVal2 = firstShared2.valueOf(1);
                        Assert.assertEquals("NVDA", firstSharedVal1.toString());
                        Assert.assertEquals("AMD", firstSharedVal2.toString());
                        final CharSequence modePrimaryVal = modePrimary.valueOf(0);
                        final CharSequence modeSharedVal = modeShared.valueOf(1);
                        Assert.assertEquals("NVDA", modePrimaryVal.toString());
                        Assert.assertEquals("AMD", modeSharedVal.toString());

                        // Re-init against the same reader reuses the exact view instance.
                        firstShared.initShared(firstPrimary, cursor1, sqlExecutionContext);
                        modeShared.initShared(modePrimary, cursor1, sqlExecutionContext);
                        Assert.assertSame(firstView1, firstShared.getOwnSymbolTable());
                        Assert.assertSame(modeView1, modeShared.getOwnSymbolTable());
                        cursor1.close();

                        // Truncate + release readers replaces the reader, forcing fresh views.
                        execute("TRUNCATE TABLE orders");
                        engine.releaseAllReaders();
                        execute("INSERT INTO orders VALUES (1, 'INTC', 'INTC', '2024-01-03T00:00:01.000000Z')");
                        try (RecordCursor cursor2 = baseFactory.getCursor(sqlExecutionContext)) {
                            firstPrimary.init(cursor2, sqlExecutionContext);
                            modePrimary.init(cursor2, sqlExecutionContext);
                            firstShared.initShared(firstPrimary, cursor2, sqlExecutionContext);
                            firstShared2.initShared(firstPrimary, cursor2, sqlExecutionContext);
                            modeShared.initShared(modePrimary, cursor2, sqlExecutionContext);
                            Assert.assertNotSame(firstView1, firstShared.getOwnSymbolTable());
                            Assert.assertNotSame(modeView1, modeShared.getOwnSymbolTable());
                            Assert.assertEquals("INTC", firstShared.valueOf(0).toString());
                            Assert.assertEquals("INTC", modeShared.valueOf(0).toString());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testSharedKeyedGroupBySymbolAggregatesLeftJoinAndOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            createSharedGroupByAggTables();
            execute("CREATE TABLE quotes (sym SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO quotes VALUES
                    ('AAPL',  15.0, '2024-01-01T00:00:01.000000Z'),
                    ('MSFT', 150.0, '2024-01-01T00:00:02.000000Z'),
                    ('GOOG',  25.0, '2024-01-01T00:00:03.000000Z'),
                    ('IBM',  250.0, '2024-01-01T00:00:04.000000Z')
                    """);

            // All 5 static SYMBOL aggregates via LEFT JOIN LATERAL (matched + unmatched outer group)
            assertQuery("""
                    SELECT o.grp, l.qty, l.ofs, l.ols, l.ofnn, l.olnn, l.oms
                    FROM (
                        SELECT grp,
                               first(sym) AS fs,
                               last(sym) AS ls,
                               first_not_null(sym_null) AS fnn,
                               last_not_null(sym_null) AS lnn,
                               mode(sym) AS ms
                        FROM orders
                        GROUP BY grp
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty, o.fs AS ofs, o.ls AS ols, o.fnn AS ofnn, o.lnn AS olnn, o.ms AS oms
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp
                    ) l
                    ORDER BY o.grp, l.qty
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            grp\tqty\tofs\tols\tofnn\tolnn\toms
                            1\t50\tAAPL\tGOOG\tMSFT\tMSFT\tMSFT
                            1\t200\tAAPL\tGOOG\tMSFT\tMSFT\tMSFT
                            2\t100\tMSFT\tIBM\tAAPL\tAAPL\tAAPL
                            3\tnull\t\t\t\t\t
                            """);

            // Matched LATERAL row with NULL shared SYMBOL aggregates (first_not_null/last_not_null/mode on all-NULL group)
            // and empty-table non-keyed shared SYMBOL aggregates.
            assertQuery("""
                    SELECT o.grp, l.qty, l.ofnn, l.olnn, l.omsn
                    FROM (
                        SELECT grp,
                               first_not_null(sym_null) AS fnn,
                               last_not_null(sym_null) AS lnn,
                               mode(sym_null) AS msn
                        FROM orders
                        GROUP BY grp
                    ) o
                    JOIN LATERAL (
                        SELECT f.qty, o.fnn AS ofnn, o.lnn AS olnn, o.msn AS omsn
                        FROM fills f
                        WHERE f.order_id = 1 OR (o.grp = 3 AND f.qty = 50)
                    ) l
                    WHERE o.grp = 3
                    ORDER BY l.qty
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .expectSize()
                    .returns("""
                            grp\tqty\tofnn\tolnn\tomsn
                            3\t50\t\t\t
                            3\t200\t\t\t
                            """);
            assertQuery("""
                    SELECT o.fs, o.ms, l.qty, l.ofs, l.oms
                    FROM (SELECT first(sym) AS fs, mode(sym) AS ms FROM orders WHERE grp = 999) o
                    LEFT JOIN LATERAL (SELECT f.qty, o.fs AS ofs, o.ms AS oms FROM fills f WHERE f.qty = 50) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            fs\tms\tqty\tofs\toms
                            \t\t50\t\t
                            """);

            // Positional ORDER BY 3 and ORDER BY 1 over keyed GROUP BY with SYMBOL aggregates
            assertQuery("""
                    SELECT o.grp, l.ofs, l.oms, l.qty
                    FROM (SELECT grp, first(sym) AS fs, mode(sym) AS ms FROM orders GROUP BY grp) o
                    JOIN LATERAL (
                        SELECT concat(o.fs, '_f') AS ofs, concat(o.ms, '_m') AS oms, f.qty
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp
                        ORDER BY 3
                    ) l
                    ORDER BY o.grp, l.qty
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            grp\tofs\toms\tqty
                            1\tAAPL_f\tMSFT_m\t50
                            1\tAAPL_f\tMSFT_m\t200
                            2\tMSFT_f\tAAPL_m\t100
                            """);
            assertQuery("""
                    SELECT o.grp, l.ofs, l.oms, l.qty
                    FROM (SELECT grp, first(sym) AS fs, mode(sym) AS ms FROM orders GROUP BY grp) o
                    JOIN LATERAL (
                        SELECT concat(o.fs, '_f') AS ofs, concat(o.ms, '_m') AS oms, f.qty
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp
                        ORDER BY 1, 3
                    ) l
                    ORDER BY o.grp, l.qty
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            grp\tofs\toms\tqty
                            1\tAAPL_f\tMSFT_m\t50
                            1\tAAPL_f\tMSFT_m\t200
                            2\tMSFT_f\tAAPL_m\t100
                            """);

            // Two sibling LEFT JOIN LATERAL consumers sharing one keyed GROUP BY CTE across
            // first/last and mode aggregates, verifying non-null nullif across distinct sibling
            // shared views (first vs last and mode vs first).
            assertQuery("""
                    WITH o AS (
                        SELECT grp,
                               first(sym) AS fs,
                               last(sym) AS ls,
                               mode(sym) AS ms
                        FROM orders
                        GROUP BY grp
                    )
                    SELECT o.grp, o.fs, l1.qty,
                           nullif(l1.ofs, l2.ols) AS diff_fl,
                           nullif(l1.oms, l2.ofs2) AS diff_mf,
                           l1.inner_eq_fl,
                           l1.inner_eq_mf
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT f.qty,
                               o.fs AS ofs,
                               o.ms AS oms,
                               o.fs::STRING = o.ls::STRING AS inner_eq_fl,
                               o.ms::STRING = o.fs::STRING AS inner_eq_mf
                        FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp
                    ) l1
                    LEFT JOIN LATERAL (
                        SELECT f.qty, o.ls AS ols, o.fs AS ofs2
                        FROM fills f WHERE f.order_id BETWEEN o.grp AND o.grp
                    ) l2
                    ORDER BY o.grp, l1.qty, l2.ols
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            grp\tfs\tqty\tdiff_fl\tdiff_mf\tinner_eq_fl\tinner_eq_mf
                            1\tAAPL\t50\tAAPL\tMSFT\tfalse\tfalse
                            1\tAAPL\t50\tAAPL\tMSFT\tfalse\tfalse
                            1\tAAPL\t200\tAAPL\tMSFT\tfalse\tfalse
                            1\tAAPL\t200\tAAPL\tMSFT\tfalse\tfalse
                            2\tMSFT\t100\tMSFT\tAAPL\tfalse\tfalse
                            3\tNVDA\tnull\t\t\tfalse\tfalse
                            """);

            // Non-equality lateral filter referencing outer SYMBOL aggregates
            assertQuery("""
                    SELECT o.grp, o.fs, o.ms, l.c
                    FROM (SELECT grp, first(sym) AS fs, mode(sym) AS ms, max(v_long) AS mv FROM orders GROUP BY grp) o
                    JOIN LATERAL (SELECT count(*) AS c FROM quotes q WHERE (q.sym = o.fs OR q.sym = o.ms) AND q.px < o.mv) l
                    ORDER BY o.grp
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            grp\tfs\tms\tc
                            1\tAAPL\tMSFT\t1
                            2\tMSFT\tAAPL\t2
                            3\tNVDA\tNVDA\t0
                            """);

            // Lateral predicate comparing shared SYMBOL aggregates directly to string literals
            // (exercises getStaticSymbolTable() lookup on both FirstSymbol and ModeSymbol clones).
            assertQuery("""
                    SELECT o.grp, l.qty, l.ofs, l.oms
                    FROM (SELECT grp, first(sym) AS fs, mode(sym) AS ms FROM orders GROUP BY grp) o
                    LEFT JOIN LATERAL (
                        SELECT f.qty, o.fs AS ofs, o.ms AS oms
                        FROM fills f
                        WHERE f.order_id BETWEEN o.grp AND o.grp AND (o.fs = 'AAPL' OR o.ms = 'AAPL')
                    ) l
                    ORDER BY o.grp, l.qty
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            grp\tqty\tofs\toms
                            1\t50\tAAPL\tMSFT
                            1\t200\tAAPL\tMSFT
                            2\t100\tMSFT\tAAPL
                            3\tnull\t\t
                            """);
        });
    }

    @Test
    public void testSharedDomainConsumerOpenFails() throws Exception {
        assertMemoryLeak(() -> {
            createSharedDomainTables();
            assertSharedDomainOpenFails("""
                    SELECT o.id, l.v FROM o JOIN LATERAL (
                        SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id AND b.s ~ $1
                    ) l ORDER BY 1, 2
                    """, "INSERT INTO o VALUES (4, 1, 'p')", "p|q", """
                    id\tv
                    1\t10
                    1\t21
                    1\t23
                    2\t12
                    3\t11
                    3\t24
                    4\t10
                    4\t21
                    4\t23
                    """);
            execute("DROP TABLE o");
            execute("DROP TABLE a");
            execute("DROP TABLE b");
            createRightJoinTables();
            assertRightJoinOpenFails("""
                    SELECT o.id, l.aid, l.bid, l.cid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid, c.id cid
                        FROM a JOIN b ON a.k = b.x AND b.s = o.s AND a.t ~ $1
                        RIGHT JOIN c ON b.k = c.k
                        WHERE c.id > o.id
                    ) l ORDER BY 1, 2, 3, 4
                    """, "u|v");
        });
    }

    @Test
    public void testSharedDomainCopied() throws Exception {
        assertMemoryLeak(() -> {
            createSharedDomainTables();
            execute("CREATE TABLE c (id INT, x INT)");
            execute("CREATE TABLE z (k INT)");
            execute("INSERT INTO c VALUES (30, 1), (31, 2)");
            execute("INSERT INTO z VALUES (0)");
            final String m = """
                    (
                        SELECT o.id, o.x, l.v FROM o JOIN LATERAL (
                            SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id
                            UNION ALL
                            SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                        ) l
                    ) m""";
            final String rows = """
                    id\tv\tw
                    1\t10\t1
                    1\t21\t1
                    1\t23\t1
                    2\t12\t1
                    3\t11\t0
                    3\t24\t0
                    """;
            assertQuery("SELECT m.id, m.v, l2.w FROM " + m + " JOIN LATERAL (SELECT count() w FROM c WHERE c.x = m.x AND c.id > m.v) l2 ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result #2", "rows: stored for 2 readers", "Shared Read #2")
                    .withPlanContaining(" ".repeat(8) + "Materialize\n", " ".repeat(44) + "(Shared)\n" + " ".repeat(46) + "source: m\n")
                    .returns(rows);
            // the domain reads columns of m and z, so it reads the join of both, and it reads m, which holds a
            // LATERAL join, through a shared read instead of a copy
            assertQuery("SELECT m.id, m.v, l2.w FROM " + m + " CROSS JOIN z JOIN LATERAL (SELECT count() w FROM c WHERE c.x = m.x AND c.id > m.v + z.k) l2 ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result #2", "rows: stored for 2 readers", "Shared Read #2")
                    .withPlanContaining(" ".repeat(48) + "(Shared)\n" + " ".repeat(50) + "source: m\n")
                    .returns(rows);
            // an ASOF step keeps the domain from reading the inputs of the join, so it copies m, the shared domain
            // read of m included
            execute("CREATE TABLE ot (id INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE zt (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ot VALUES (1, 1, '2024-01-01'), (2, 2, '2024-01-02'), (3, 3, '2024-01-03')");
            execute("INSERT INTO zt VALUES (0, '2024-01-01')");
            final String mt = """
                    (
                        SELECT ot.id, ot.x, ot.ts, l.v FROM ot JOIN LATERAL (
                            SELECT a.id v FROM a WHERE a.x = ot.x AND a.id > ot.id
                            UNION ALL
                            SELECT b.id v FROM b WHERE b.x = ot.x AND b.id > ot.id
                        ) l
                    ) m""";
            assertQuery("SELECT m.id, m.v, l2.w FROM " + mt + " ASOF JOIN zt JOIN LATERAL (SELECT count() w FROM c WHERE c.x = m.x AND c.id > m.v + zt.k) l2 ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .withBatchPlanContaining("Asof Join Frame Lookup", "Shared Result #1", "Shared Result #2")
                    .withBatchPlanNotContaining("rows: stored for 2 readers")
                    .withPlanContaining(" ".repeat(76) + "SelectedRecord\n" + " ".repeat(80) + "(Shared)")
                    .withPlanNotContaining("source: m")
                    .returns(rows);
        });
    }

    @Test
    public void testSharedDomainDiscarded() throws Exception {
        assertMemoryLeak(() -> {
            createDiscardTables();
            final String bRows = """
                    id\tv
                    1\t21
                    1\t23
                    3\t24
                    """;
            final String cAndBRows = """
                    id\tv
                    1\t21
                    1\t23
                    1\t30
                    1\t31
                    2\t30
                    2\t31
                    3\t24
                    3\t30
                    3\t31
                    """;
            assertDiscardedDomain(DISCARDED_BY_FILTER, "(Shared)", bRows);
            assertDiscardedDomain(DISCARDED_BY_JOIN_FILTER, "(Shared)", bRows);
            assertDiscardedDomain(DISCARDED_BY_EMPTIED_SLAVE, "(Shared)", cAndBRows);
            assertDiscardedDomain(DISCARDED_BY_EMPTIED_MASTER, "(Shared)", cAndBRows);
            assertDiscardedDomain(DISCARDED_BY_EMPTY_WINDOW_JOIN, "(Shared)", bRows);
        });
    }

    @Test
    public void testSharedDomainDiscardedOpenFails() throws Exception {
        assertMemoryLeak(() -> {
            createSharedDomainTables();
            assertSharedDomainOpenFails("""
                    SELECT o.id, l.v FROM (SELECT x, min(id) id FROM o WHERE s ~ $1 GROUP BY x) o JOIN LATERAL (
                        SELECT v FROM (SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id) WHERE false
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                    ) l ORDER BY 1, 2
                    """, "INSERT INTO o VALUES (4, 5, 'q')", "p|q", """
                    id\tv
                    1\t21
                    1\t23
                    3\t24
                    4\t20
                    """);
        });
    }

    @Test
    public void testSharedDomainDiscardedSharedSource() throws Exception {
        assertMemoryLeak(() -> {
            createDiscardTables();
            final String bRows = """
                    id\tv
                    1\t21
                    1\t21
                    1\t23
                    1\t23
                    3\t24
                    3\t24
                    """;
            final String sharedRead = " ".repeat(40) + "(Shared)\n" + " ".repeat(44) + "GroupBy vectorized: false\n"
                    + " ".repeat(46) + "keys: [__qdb_outer_ref__0_x,__qdb_outer_ref__0_id]";
            final String cAndBRows = """
                    id\tv
                    1\t21
                    1\t21
                    1\t23
                    1\t23
                    1\t30
                    1\t31
                    2\t30
                    2\t31
                    3\t24
                    3\t24
                    3\t30
                    3\t31
                    """;
            assertDiscardedDomain("""
                    SELECT o.id, l.v FROM (SELECT x, min(id) id FROM o GROUP BY x) o JOIN LATERAL (
                        SELECT v FROM (SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id) WHERE false
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                    ) l ORDER BY 1, 2
                    """, sharedRead, bRows);
            assertDiscardedDomain("""
                    SELECT o.id, l.v FROM (SELECT x, min(id) id FROM o GROUP BY x) o JOIN LATERAL (
                        SELECT a.id v FROM a JOIN c ON a.id = c.id WHERE a.x = o.x AND a.id > o.id AND false
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                    ) l ORDER BY 1, 2
                    """, sharedRead, bRows);
            assertDiscardedDomain("""
                    SELECT o.id, l.v FROM (SELECT x, min(id) id FROM o GROUP BY x) o JOIN LATERAL (
                        SELECT c.id v FROM c LEFT JOIN (SELECT a.id, a.x FROM a WHERE a.x = o.x AND a.id > o.id) aa ON c.id = aa.id AND false
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                    ) l ORDER BY 1, 2
                    """, sharedRead, cAndBRows);
            assertDiscardedDomain("""
                    SELECT o.id, l.v FROM (SELECT x, min(id) id FROM o GROUP BY x) o JOIN LATERAL (
                        SELECT c.id v FROM (SELECT a.id, a.x FROM a WHERE a.x = o.x AND a.id > o.id) aa RIGHT JOIN c ON c.id = aa.id AND false
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                    ) l ORDER BY 1, 2
                    """, sharedRead, cAndBRows);
        });
    }

    @Test
    public void testSharedDomainFullJoin() throws Exception {
        assertMemoryLeak(() -> {
            createRightJoinTables();
            assertQuery("""
                    SELECT o.id, l.aid, l.bid, l.cid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid, c.id cid
                        FROM a RIGHT JOIN b ON a.k = b.k AND b.id > o.id
                        FULL JOIN c ON b.k = c.k AND c.s = o.s
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            id\taid\tbid\tcid
                            1\tnull\tnull\t31
                            1\tnull\tnull\t32
                            1\t10\t20\t30
                            1\t11\t21\tnull
                            2\tnull\tnull\t30
                            2\tnull\tnull\t32
                            2\t10\t20\tnull
                            2\t11\t21\t31
                            """);
        });
    }

    @Test
    public void testSharedDomainIntKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x INT)");
            execute("CREATE TABLE a (id INT, x INT)");
            execute("CREATE TABLE b (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, NULL), (3, 3)");
            execute("INSERT INTO a VALUES (10, 1), (11, 3), (12, NULL), (0, 1)");
            execute("INSERT INTO b VALUES (20, 5), (21, 1), (22, 7), (23, 1), (24, 3)");
            assertSharedDomainRows();
        });
    }

    @Test
    public void testSharedDomainNarrowed() throws Exception {
        assertMemoryLeak(() -> {
            createSharedDomainTables();
            execute("CREATE TABLE c (id INT, x INT)");
            execute("INSERT INTO c VALUES (30, 1), (31, 2)");
            assertQuery("""
                    SELECT o.id, l.v FROM o JOIN LATERAL (
                        SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id AND o.id > 1
                        UNION ALL
                        SELECT c.id v FROM c WHERE c.x = o.x AND c.id > o.id
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            id\tv
                            1\t10
                            1\t30
                            2\t12
                            2\t31
                            3\t11
                            3\t24
                            """);
            assertQuery("""
                    SELECT o.id, l.v FROM o JOIN LATERAL (
                        SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                        UNION ALL
                        SELECT c.id v FROM c WHERE c.x = o.x AND c.x = 1 AND c.id > o.id
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            id\tv
                            1\t10
                            1\t21
                            1\t23
                            1\t30
                            2\t12
                            3\t11
                            3\t24
                            """);
            assertQuery("""
                    SELECT o.id, l.v FROM o JOIN LATERAL (
                        SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id AND o.id > 1
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            id\tv
                            1\t21
                            1\t23
                            2\t12
                            3\t11
                            3\t24
                            """);
        });
    }

    @Test
    public void testSharedDomainNarrowedEqually() throws Exception {
        assertMemoryLeak(() -> {
            createSharedDomainTables();
            assertQuery("""
                    SELECT o.id, l.v FROM o JOIN LATERAL (
                        SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id AND o.id > 1
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id AND o.id > 1
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            id\tv
                            2\t12
                            3\t11
                            3\t24
                            """);
        });
    }

    @Test
    public void testSharedDomainOuterJoinFalseResidual() throws Exception {
        assertMemoryLeak(() -> {
            createTradesItemsTables();
            final String outerGroupBy = enableParallelGroupBy ? "GroupBy vectorized: true workers: 1" : "GroupBy vectorized: false";
            assertQuery("""
                    SELECT g.s, l.id FROM (SELECT sym s, count() c FROM trades GROUP BY sym) g
                    CROSS JOIN LATERAL (
                        SELECT i.id FROM items i LEFT JOIN items j ON j.id = i.id AND false WHERE i.sym = g.s AND i.id > g.c
                        UNION ALL
                        SELECT k.id FROM items k WHERE k.sym = g.s AND k.id > g.c
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            -----------------------------------------------------------------------
                            |  Id | Operation                                  | Table  | Workers |
                            -----------------------------------------------------------------------
                            |   0 | Sort                                       |        |       1 |
                            |   1 | └─Projection                               |        |       1 |
                            |*  2 |   └─Hash Join                              |        |       1 |
                            |   3 |     ├─Shared Result #1                     |        |       1 |
                            |   4 |     │ └─Projection                         |        |       1 |
                            |   5 |     │   └─Group By                         |        |       1 |
                            |   6 |     │     └─Table Scan                     | trades |       1 |
                            |   7 |     └─Hash Build                           |        |       1 |
                            |   8 |       └─Projection                         |        |       1 |
                            |   9 |         └─Union All                        |        |       1 |
                            |  10 |           ├─Projection                     |        |       1 |
                            |  11 |           │ └─Projection                   |        |       1 |
                            |* 12 |           │   └─Hash Left Join             |        |       1 |
                            |* 13 |           │     ├─Filter                   |        |       1 |
                            |* 14 |           │     │ └─Hash Join              |        |       1 |
                            |  15 |           │     │   ├─Table Scan           | items  |       1 |
                            |  16 |           │     │   └─Hash Build           |        |       1 |
                            |  17 |           │     │     └─Shared Result #2   |        |       1 |
                            |  18 |           │     │       └─Group By         |        |       1 |
                            |  19 |           │     │         └─Shared Read #1 |        |       1 |
                            |  20 |           │     └─Hash Build               |        |       1 |
                            |  21 |           │       └─Empty Scan             |        |       1 |
                            |  22 |           └─Projection                     |        |       1 |
                            |  23 |             └─Projection                   |        |       1 |
                            |* 24 |               └─Filter                     |        |       1 |
                            |* 25 |                 └─Hash Join                |        |       1 |
                            |  26 |                   ├─Table Scan             | items  |       1 |
                            |  27 |                   └─Hash Build             |        |       1 |
                            |  28 |                     └─Shared Read #2       |        |       1 |
                            -----------------------------------------------------------------------
                            
                               0 - keys: [s, id]
                               1 - columns: [g.s, l.id]
                               2 - condition: g.s = l.__qdb_outer_ref__0_s::SYMBOL AND g.c = l.__qdb_outer_ref__0_c
                               3 - rows: stored for 2 readers
                               4 - columns: [sym AS s, c]
                               5 - keys: [sym]
                                   values: [count() AS c]
                               8 - columns: [l.id, l.__qdb_outer_ref__0_s::SYMBOL AS __qdb_outer_ref__0_s, l.__qdb_outer_ref__0_c]
                              10 - columns: [id, __qdb_outer_ref__0_s::STRING, __qdb_outer_ref__0_c]
                              11 - columns: [i.id, i.__qdb_outer_ref__0_s, i.__qdb_outer_ref__0_c]
                              12 - condition: i.id = j.id
                                   filter: false
                              13 - filter: i.id > i.__qdb_outer_ref__0_c
                              14 - condition: sym = i.__qdb_outer_ref__0_s
                              17 - rows: handed out to 2 readers
                              18 - keys: [s AS __qdb_outer_ref__0_s, c AS __qdb_outer_ref__0_c]
                                   values: []
                              22 - columns: [id, __qdb_outer_ref__0_s::STRING, __qdb_outer_ref__0_c]
                              23 - columns: [id, __qdb_outer_ref__0_1.__qdb_outer_ref__0_s, __qdb_outer_ref__0_1.__qdb_outer_ref__0_c]
                              24 - filter: id > __qdb_outer_ref__0_1.__qdb_outer_ref__0_c
                              25 - condition: sym = __qdb_outer_ref__0_1.__qdb_outer_ref__0_s
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [s, id]
                                SelectedRecord
                                    Hash Join
                                      condition: l.__qdb_outer_ref__0_s=g.s and l.__qdb_outer_ref__0_c=g.c
                                        SelectedRecord
                                            %1$s
                                              keys: [sym]
                                              values: [count(*)]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: trades
                                        Hash
                                            VirtualRecord
                                              functions: [id,__qdb_outer_ref__0_s::symbol,__qdb_outer_ref__0_c]
                                                Union All
                                                    SelectedRecord
                                                        Hash Left Outer Join Light
                                                          condition: j.id=i.id
                                                          filter: false
                                                            Filter filter: __qdb_outer_ref__0.__qdb_outer_ref__0_c<id
                                                                Hash Join Light
                                                                  condition: __qdb_outer_ref__0_s=sym
                                                                  symbolKeyJoin: true
                                                                    PageFrame
                                                                        Row forward scan
                                                                        Frame forward scan on: items
                                                                    Hash
                                                                        GroupBy vectorized: false
                                                                          keys: [__qdb_outer_ref__0_s,__qdb_outer_ref__0_c]
                                                                            SelectedRecord
                                                                                (Shared)
                                                                                  source: g
                                                            Hash
                                                                Empty table
                                                    SelectedRecord
                                                        Filter filter: __qdb_outer_ref__0_1.__qdb_outer_ref__0_c<id
                                                            Hash Join Light
                                                              condition: __qdb_outer_ref__0_s=sym
                                                              symbolKeyJoin: true
                                                                PageFrame
                                                                    Row forward scan
                                                                    Frame forward scan on: items
                                                                Hash
                                                                    SelectedRecord
                                                                        (Shared)
                                                                            GroupBy vectorized: false
                                                                              keys: [__qdb_outer_ref__0_s,__qdb_outer_ref__0_c]
                                                                                SelectedRecord
                                                                                    (Shared)
                                                                                      source: g
                            """.formatted(outerGroupBy))
                    .returns("""
                            s\tid
                            a\t3
                            a\t3
                            b\t2
                            b\t2
                            """);
        });
    }

    @Test
    public void testSharedDomainOuterJoinFalseResidualNested() throws Exception {
        assertMemoryLeak(() -> {
            createTradesItemsTables();
            assertQuery("""
                    SELECT m.s, m.id, l2.w FROM (
                        SELECT g.s, l.id FROM (SELECT sym s, count() c FROM trades GROUP BY sym) g
                        CROSS JOIN LATERAL (
                            SELECT i.id FROM items i WHERE i.sym = g.s AND i.id > g.c
                            UNION ALL
                            SELECT k.id FROM items k WHERE k.sym = g.s AND k.id > g.c
                        ) l
                    ) m CROSS JOIN LATERAL (
                        SELECT i.id w FROM items i LEFT JOIN items j ON j.id = i.id AND false WHERE i.sym = m.s AND i.id < m.id
                        UNION ALL
                        SELECT k.id w FROM items k WHERE k.sym = m.s AND k.id < m.id
                    ) l2 ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Shared Result #4", "keys: [s AS __qdb_outer_ref__1_s, id AS __qdb_outer_ref__1_id]", "Shared Read #4")
                    .withPlanContaining(" ".repeat(44) + "(Shared)\n" + " ".repeat(48) + "GroupBy vectorized: false\n"
                            + " ".repeat(50) + "keys: [__qdb_outer_ref__1_s,__qdb_outer_ref__1_id]")
                    .returns("""
                            s\tid\tw
                            a\t3\t1
                            a\t3\t1
                            a\t3\t1
                            a\t3\t1
                            a\t3\t2
                            a\t3\t2
                            a\t3\t2
                            a\t3\t2
                            b\t2\t1
                            b\t2\t1
                            b\t2\t1
                            b\t2\t1
                            """);
        });
    }

    @Test
    public void testSharedDomainPrimaryOpenFails() throws Exception {
        assertMemoryLeak(() -> {
            createSharedDomainTables();
            assertSharedDomainOpenFails("""
                    SELECT o.id, l.v FROM (SELECT id, x FROM o WHERE s ~ $1) o JOIN LATERAL (
                        SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                    ) l ORDER BY 1, 2
                    """, "INSERT INTO o VALUES (4, 1, 'p')", "p|q", """
                    id\tv
                    1\t10
                    1\t21
                    1\t23
                    2\t12
                    3\t11
                    3\t24
                    4\t10
                    4\t21
                    4\t23
                    """);
            execute("DROP TABLE o");
            execute("DROP TABLE a");
            execute("DROP TABLE b");
            createRightJoinTables();
            assertRightJoinOpenFails("""
                    SELECT o.id, l.aid, l.bid, l.cid FROM (SELECT id, k, s FROM o WHERE s ~ $1) o JOIN LATERAL (
                        SELECT a.id aid, b.id bid, c.id cid
                        FROM a JOIN b ON a.k = b.x AND b.s = o.s
                        RIGHT JOIN c ON b.k = c.k
                        WHERE c.id > o.id
                    ) l ORDER BY 1, 2, 3, 4
                    """, "x|y");
        });
    }

    @Test
    public void testSharedDomainReadBeforeDomain() throws Exception {
        assertMemoryLeak(() -> {
            createSharedDomainTables();
            assertQuery("""
                    SELECT o.id, l.v FROM o JOIN LATERAL (
                        SELECT t.v FROM (
                            SELECT a.id v FROM a WHERE a.x = o.x
                            UNION ALL
                            SELECT b.id v FROM b WHERE b.id > o.id
                        ) t
                        JOIN (SELECT b.id w FROM b WHERE b.x <= o.x AND b.id > o.id) u ON u.w = t.v
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            ----------------------------------------------------------------
                            |  Id | Operation                            | Table | Workers |
                            ----------------------------------------------------------------
                            |   0 | Sort                                 |       |       1 |
                            |   1 | └─Projection                         |       |       1 |
                            |*  2 |   └─Hash Join                        |       |       1 |
                            |   3 |     ├─Table Scan                     | o     |       1 |
                            |   4 |     └─Hash Build                     |       |       1 |
                            |   5 |       └─Projection                   |       |       1 |
                            |*  6 |         └─Hash Join                  |       |       1 |
                            |   7 |           ├─Union All                |       |       1 |
                            |   8 |           │ ├─Projection             |       |       1 |
                            |*  9 |           │ │ └─Hash Join            |       |       1 |
                            |  10 |           │ │   ├─Table Scan         | a     |       1 |
                            |  11 |           │ │   └─Hash Build         |       |       1 |
                            |  12 |           │ │     └─Shared Result #1 |       |       1 |
                            |  13 |           │ │       └─Group By       |       |       1 |
                            |  14 |           │ │         └─Table Scan   | o     |       1 |
                            |  15 |           │ └─Projection             |       |       1 |
                            |* 16 |           │   └─Hash Join            |       |       1 |
                            |  17 |           │     ├─Projection         |       |       1 |
                            |* 18 |           │     │ └─Filter           |       |       1 |
                            |  19 |           │     │   └─Cross Join     |       |       1 |
                            |  20 |           │     │     ├─Table Scan   | b     |       1 |
                            |  21 |           │     │     └─Group By     |       |       1 |
                            |  22 |           │     │       └─Table Scan | o     |       1 |
                            |  23 |           │     └─Hash Build         |       |       1 |
                            |  24 |           │       └─Shared Read #1   |       |       1 |
                            |  25 |           └─Hash Build               |       |       1 |
                            |  26 |             └─Projection             |       |       1 |
                            |* 27 |               └─Filter               |       |       1 |
                            |  28 |                 └─Cross Join         |       |       1 |
                            |  29 |                   ├─Table Scan       | b     |       1 |
                            |  30 |                   └─Shared Read #1   |       |       1 |
                            ----------------------------------------------------------------
                            
                               0 - keys: [id, v]
                               1 - columns: [o.id, l.v]
                               2 - condition: o.x = l.__qdb_outer_ref__0_x AND o.id = l.__qdb_outer_ref__0_id
                               5 - columns: [t.v, t.__qdb_outer_ref__0_x, t.__qdb_outer_ref__0_id]
                               6 - condition: t.v = u.w AND t.__qdb_outer_ref__0_x = u.__qdb_outer_ref__0_x AND t.__qdb_outer_ref__0_id = u.__qdb_outer_ref__0_id
                               8 - columns: [id AS v, __qdb_outer_ref__0.__qdb_outer_ref__0_x, __qdb_outer_ref__0.__qdb_outer_ref__0_id]
                               9 - condition: x = __qdb_outer_ref__0.__qdb_outer_ref__0_x
                              12 - rows: stored for 3 readers
                              13 - keys: [x AS __qdb_outer_ref__0_x, id AS __qdb_outer_ref__0_id]
                                   values: []
                              15 - columns: [v, __qdb_outer_ref__0_2.__qdb_outer_ref__0_x, __qdb_outer_ref__0_id]
                              16 - condition: __qdb_outer_ref__0_id = __qdb_outer_ref__0_2.__qdb_outer_ref__0_id
                              17 - columns: [id AS v, __qdb_outer_ref__0_1.__qdb_outer_ref__0_id]
                              18 - filter: id > __qdb_outer_ref__0_1.__qdb_outer_ref__0_id
                              21 - keys: [id AS __qdb_outer_ref__0_id]
                                   values: []
                              26 - columns: [id AS w, __qdb_outer_ref__0_3.__qdb_outer_ref__0_x, __qdb_outer_ref__0_3.__qdb_outer_ref__0_id]
                              27 - filter: x <= __qdb_outer_ref__0_3.__qdb_outer_ref__0_x AND id > __qdb_outer_ref__0_3.__qdb_outer_ref__0_id
                            
                            Note
                              - operation 19 builds the input that reports fewer rows when it executes and probes the other
                              - operation 28 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan(enableParallelGroupBy ? """
                            Encode sort
                              keys: [id, v]
                                SelectedRecord
                                    Hash Join
                                      condition: l.__qdb_outer_ref__0_x=o.x and l.__qdb_outer_ref__0_id=o.id
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: o
                                        Hash
                                            SelectedRecord
                                                Hash Join
                                                  condition: u.w=t.v and __qdb_outer_ref__0_x=__qdb_outer_ref__0_x and __qdb_outer_ref__0_id=__qdb_outer_ref__0_id
                                                    Union All
                                                        SelectedRecord
                                                            Hash Join Light
                                                              condition: __qdb_outer_ref__0_x=x
                                                                PageFrame
                                                                    Row forward scan
                                                                    Frame forward scan on: a
                                                                Hash
                                                                    Async Group By workers: 1
                                                                      keys: [__qdb_outer_ref__0_x,__qdb_outer_ref__0_id]
                                                                      filter: null
                                                                        PageFrame
                                                                            Row forward scan
                                                                            Frame forward scan on: o
                                                        SelectedRecord
                                                            Hash Join Light
                                                              condition: __qdb_outer_ref__0_id=__qdb_outer_ref__0_id
                                                                SelectedRecord
                                                                    Filter filter: __qdb_outer_ref__0_1.__qdb_outer_ref__0_id<id
                                                                        Cross Join
                                                                            PageFrame
                                                                                Row forward scan
                                                                                Frame forward scan on: b
                                                                            GroupBy vectorized: true workers: 1
                                                                              keys: [id]
                                                                              values: [count(*)]
                                                                                PageFrame
                                                                                    Row forward scan
                                                                                    Frame forward scan on: o
                                                                Hash
                                                                    SelectedRecord
                                                                        (Shared)
                                                                            Async Group By workers: 1
                                                                              keys: [__qdb_outer_ref__0_x,__qdb_outer_ref__0_id]
                                                                              filter: null
                                                                                PageFrame
                                                                                    Row forward scan
                                                                                    Frame forward scan on: o
                                                    Hash
                                                        SelectedRecord
                                                            Filter filter: (__qdb_outer_ref__0_3.__qdb_outer_ref__0_x>=x and __qdb_outer_ref__0_3.__qdb_outer_ref__0_id<id)
                                                                Cross Join
                                                                    PageFrame
                                                                        Row forward scan
                                                                        Frame forward scan on: b
                                                                    SelectedRecord
                                                                        (Shared)
                                                                            Async Group By workers: 1
                                                                              keys: [__qdb_outer_ref__0_x,__qdb_outer_ref__0_id]
                                                                              filter: null
                                                                                PageFrame
                                                                                    Row forward scan
                                                                                    Frame forward scan on: o
                            """ : """
                            Encode sort
                              keys: [id, v]
                                SelectedRecord
                                    Hash Join
                                      condition: l.__qdb_outer_ref__0_x=o.x and l.__qdb_outer_ref__0_id=o.id
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: o
                                        Hash
                                            SelectedRecord
                                                Hash Join
                                                  condition: u.w=t.v and __qdb_outer_ref__0_x=__qdb_outer_ref__0_x and __qdb_outer_ref__0_id=__qdb_outer_ref__0_id
                                                    Union All
                                                        SelectedRecord
                                                            Hash Join Light
                                                              condition: __qdb_outer_ref__0_x=x
                                                                PageFrame
                                                                    Row forward scan
                                                                    Frame forward scan on: a
                                                                Hash
                                                                    GroupBy vectorized: false
                                                                      keys: [__qdb_outer_ref__0_x,__qdb_outer_ref__0_id]
                                                                        PageFrame
                                                                            Row forward scan
                                                                            Frame forward scan on: o
                                                        SelectedRecord
                                                            Hash Join Light
                                                              condition: __qdb_outer_ref__0_id=__qdb_outer_ref__0_id
                                                                SelectedRecord
                                                                    Filter filter: __qdb_outer_ref__0_1.__qdb_outer_ref__0_id<id
                                                                        Cross Join
                                                                            PageFrame
                                                                                Row forward scan
                                                                                Frame forward scan on: b
                                                                            GroupBy vectorized: false
                                                                              keys: [__qdb_outer_ref__0_id]
                                                                                PageFrame
                                                                                    Row forward scan
                                                                                    Frame forward scan on: o
                                                                Hash
                                                                    SelectedRecord
                                                                        (Shared)
                                                                            GroupBy vectorized: false
                                                                              keys: [__qdb_outer_ref__0_x,__qdb_outer_ref__0_id]
                                                                                PageFrame
                                                                                    Row forward scan
                                                                                    Frame forward scan on: o
                                                    Hash
                                                        SelectedRecord
                                                            Filter filter: (__qdb_outer_ref__0_3.__qdb_outer_ref__0_x>=x and __qdb_outer_ref__0_3.__qdb_outer_ref__0_id<id)
                                                                Cross Join
                                                                    PageFrame
                                                                        Row forward scan
                                                                        Frame forward scan on: b
                                                                    SelectedRecord
                                                                        (Shared)
                                                                            GroupBy vectorized: false
                                                                              keys: [__qdb_outer_ref__0_x,__qdb_outer_ref__0_id]
                                                                                PageFrame
                                                                                    Row forward scan
                                                                                    Frame forward scan on: o
                            """)
                    .returns("""
                            id\tv
                            1\t21
                            1\t23
                            2\t21
                            2\t23
                            3\t21
                            3\t23
                            3\t24
                            """);
        });
    }

    @Test
    public void testSharedDomainRegenerated() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (id INT, s SYMBOL INDEX TYPE POSTING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE pa (id INT, s SYMBOL)");
            execute("CREATE TABLE pb (id INT, s SYMBOL)");
            execute("INSERT INTO p VALUES (1, 'a', '2024-01-01'), (2, 'b', '2024-01-01'), (3, 'a', '2024-01-02')");
            execute("INSERT INTO pa VALUES (10, 'a'), (11, 'b'), (12, 'c')");
            execute("INSERT INTO pb VALUES (20, 'a'), (21, 'a'), (22, 'b')");
            assertQuery("""
                    SELECT o.id, l.v FROM p o JOIN LATERAL (
                        SELECT pa.id v FROM pa WHERE pa.s = o.s
                        UNION ALL
                        SELECT pb.id v FROM pb WHERE pb.s = o.s
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------------------------------------
                            |  Id | Operation                                 | Table | Workers |
                            ---------------------------------------------------------------------
                            |   0 | Sort                                      |       |       1 |
                            |   1 | └─Projection                              |       |       1 |
                            |*  2 |   └─Hash Join                             |       |       1 |
                            |   3 |     ├─Table Scan                          | p     |       1 |
                            |   4 |     └─Hash Build                          |       |       1 |
                            |   5 |       └─Projection                        |       |       1 |
                            |   6 |         └─Union All                       |       |       1 |
                            |   7 |           ├─Projection                    |       |       1 |
                            |   8 |           │ └─Projection                  |       |       1 |
                            |*  9 |           │   └─Hash Join                 |       |       1 |
                            |  10 |           │     ├─Table Scan              | pa    |       1 |
                            |  11 |           │     └─Hash Build              |       |       1 |
                            |  12 |           │       └─Shared Result #1      |       |       1 |
                            |  13 |           │         └─Distinct Index Scan | p     |       1 |
                            |  14 |           └─Projection                    |       |       1 |
                            |  15 |             └─Projection                  |       |       1 |
                            |* 16 |               └─Hash Join                 |       |       1 |
                            |  17 |                 ├─Table Scan              | pb    |       1 |
                            |  18 |                 └─Hash Build              |       |       1 |
                            |  19 |                   └─Shared Read #1        |       |       1 |
                            ---------------------------------------------------------------------
                            
                               0 - keys: [id, v]
                               1 - columns: [o.id, l.v]
                               2 - condition: o.s = l.__qdb_outer_ref__0_s::SYMBOL
                               5 - columns: [l.v, l.__qdb_outer_ref__0_s::SYMBOL AS __qdb_outer_ref__0_s]
                               7 - columns: [v, __qdb_outer_ref__0_s::STRING]
                               8 - columns: [id AS v, __qdb_outer_ref__0.__qdb_outer_ref__0_s]
                               9 - condition: s = __qdb_outer_ref__0.__qdb_outer_ref__0_s
                              12 - rows: handed out to 2 readers
                              13 - keys: [s AS __qdb_outer_ref__0_s]
                              14 - columns: [v, __qdb_outer_ref__0_s::STRING]
                              15 - columns: [id AS v, __qdb_outer_ref__0_1.__qdb_outer_ref__0_s]
                              16 - condition: s = __qdb_outer_ref__0_1.__qdb_outer_ref__0_s
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [id, v]
                                SelectedRecord
                                    Hash Join
                                      condition: l.__qdb_outer_ref__0_s=o.s
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: p
                                        Hash
                                            VirtualRecord
                                              functions: [v,__qdb_outer_ref__0_s::symbol]
                                                Union All
                                                    SelectedRecord
                                                        Hash Join
                                                          condition: __qdb_outer_ref__0_s=s
                                                          symbolKeyJoin: true
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: pa
                                                            Hash
                                                                PostingIndex op: distinct on: __qdb_outer_ref__0_s
                                                                    Frame forward scan on: p
                                                    SelectedRecord
                                                        Hash Join
                                                          condition: __qdb_outer_ref__0_s=s
                                                          symbolKeyJoin: true
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: pb
                                                            Hash
                                                                SelectedRecord
                                                                    PostingIndex op: distinct on: __qdb_outer_ref__0_s
                                                                        Frame forward scan on: p
                            """)
                    .returns("""
                            id\tv
                            1\t10
                            1\t20
                            1\t21
                            2\t11
                            2\t22
                            3\t10
                            3\t20
                            3\t21
                            """);
        });
    }

    @Test
    public void testSharedDomainReorderedOuterColumns() throws Exception {
        assertMemoryLeak(() -> {
            createSharedDomainTables();
            assertQuery("""
                    SELECT o.id, l.v FROM o JOIN LATERAL (
                        SELECT a.id v FROM a WHERE a.id > o.id AND a.x = o.x
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            id\tv
                            1\t10
                            1\t21
                            1\t23
                            2\t12
                            3\t11
                            3\t24
                            """);
        });
    }

    @Test
    public void testSharedDomainRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            createRightJoinTables();
            assertQuery("""
                    SELECT o.id, l.aid, l.bid, l.cid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid, c.id cid
                        FROM a JOIN b ON a.k = b.x AND b.s = o.s
                        RIGHT JOIN c ON b.k = c.k
                        WHERE a.k <= o.k
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            id\taid\tbid\tcid
                            1\t10\t20\t30
                            2\t11\t21\t31
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.bid, l.cid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid, c.id cid
                        FROM a JOIN b ON a.k = b.x AND b.s = o.s
                        RIGHT JOIN c ON b.k = c.k
                        WHERE c.id > o.id
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            id\taid\tbid\tcid
                            1\tnull\tnull\t31
                            1\tnull\tnull\t32
                            1\t10\t20\t30
                            2\tnull\tnull\t30
                            2\tnull\tnull\t32
                            2\t11\t21\t31
                            """);
            execute("INSERT INTO o VALUES (3, NULL, NULL)");
            assertQuery("""
                    SELECT o.id, l.aid, l.bid, l.cid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid, c.id cid
                        FROM a JOIN b ON a.k = b.x AND b.s = o.s
                        RIGHT JOIN c ON b.k = c.k
                        WHERE a.k <= o.k
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            id\taid\tbid\tcid
                            1\t10\t20\t30
                            2\t11\t21\t31
                            3\tnull\tnull\t30
                            3\tnull\tnull\t31
                            3\tnull\tnull\t32
                            """);
        });
    }

    @Test
    public void testSharedDomainSetOperations() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x INT)");
            execute("CREATE TABLE a (id INT, x INT)");
            execute("CREATE TABLE b (id INT, x INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2), (3, 3)");
            execute("INSERT INTO a VALUES (10, 1), (11, 3), (12, 2), (0, 1), (20, 1)");
            execute("INSERT INTO b VALUES (20, 1), (21, 1), (11, 3), (12, 5)");
            assertSetOperation("UNION", """
                    id\tv
                    1\t10
                    1\t20
                    1\t21
                    2\t12
                    3\t11
                    """);
            assertSetOperation("INTERSECT", """
                    id\tv
                    1\t20
                    3\t11
                    """);
            assertSetOperation("EXCEPT", """
                    id\tv
                    1\t10
                    2\t12
                    """);
        });
    }

    @Test
    public void testSharedDomainSymbolKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x SYMBOL)");
            execute("CREATE TABLE a (id INT, x SYMBOL)");
            execute("CREATE TABLE b (id INT, k SYMBOL)");
            execute("INSERT INTO o VALUES (1, '1'), (2, NULL), (3, '3')");
            execute("INSERT INTO a VALUES (10, '1'), (11, '3'), (12, NULL), (0, '1')");
            execute("INSERT INTO b VALUES (20, '5'), (21, '1'), (22, '7'), (23, '1'), (24, '3')");
            assertSharedDomainRows();
        });
    }

    @Test
    public void testSharedDomainSymbolKeysThreeBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x SYMBOL)");
            execute("CREATE TABLE a (id INT, x SYMBOL)");
            execute("CREATE TABLE b (id INT, k SYMBOL)");
            execute("CREATE TABLE c (id INT, k SYMBOL)");
            execute("INSERT INTO o VALUES (1, '1'), (2, NULL), (3, '3')");
            execute("INSERT INTO a VALUES (10, '1'), (11, '3'), (12, NULL), (0, '1')");
            execute("INSERT INTO b VALUES (20, '5'), (21, '1'), (22, '7'), (23, '1'), (24, '3')");
            execute("INSERT INTO c VALUES (30, '1'), (31, NULL), (32, '3'), (1, '3')");
            assertQuery("""
                    SELECT o.id, l.v FROM o JOIN LATERAL (
                        SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.k = o.x AND b.id > o.id
                        UNION ALL
                        SELECT c.id v FROM c WHERE c.k = o.x AND c.id > o.id
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            id\tv
                            1\t10
                            1\t21
                            1\t23
                            1\t30
                            2\t12
                            2\t31
                            3\t11
                            3\t24
                            3\t32
                            """);
        });
    }

    @Test
    public void testSharedDomainThreeBranches() throws Exception {
        assertMemoryLeak(() -> {
            createSharedDomainTables();
            execute("CREATE TABLE c (id INT, x INT)");
            execute("INSERT INTO c VALUES (30, 1), (31, 2)");
            assertQuery("""
                    SELECT o.id, l.v FROM o JOIN LATERAL (
                        SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                        UNION ALL
                        SELECT c.id v FROM c WHERE c.x = o.x AND c.id > o.id
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            id\tv
                            1\t10
                            1\t21
                            1\t23
                            1\t30
                            2\t12
                            2\t31
                            3\t11
                            3\t24
                            """);
        });
    }

    @Test
    public void testSharedDomainUnstablePrefixInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT)");
            execute("CREATE TABLE orders (grp INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_ts TIMESTAMP, rate DOUBLE)");
            execute("INSERT INTO a VALUES (1), (2), (3)");
            execute("""
                    INSERT INTO orders VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("INSERT INTO rates VALUES ('2023-01-01T00:00:00.000000Z', 0.1), ('2023-06-01T00:00:00.000000Z', 0.025)");
            final String expected = """
                    id\trate
                    1\t0.025
                    1\t0.1
                    2\t0.025
                    2\t0.1
                    3\t0.1
                    """;
            assertQuery("""
                    SELECT a.id, sub.rate
                    FROM a
                    LEFT JOIN (
                        SELECT grp, max(rnd_double()) AS mx
                        FROM orders
                        GROUP BY grp
                    ) o ON o.grp = 1 AND o.mx >= 0
                    LEFT JOIN LATERAL (
                        SELECT rate FROM rates WHERE rate < o.mx + 1 AND rate > a.id * 0.01
                    ) sub
                    ORDER BY a.id, sub.rate
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns(expected);
            assertQuery("""
                    SELECT a.id, sub.rate
                    FROM a
                    LEFT JOIN (
                        SELECT max(timestamp_shuffle('2024-01-01T00:00:00.000000Z'::TIMESTAMP, '2024-01-02T00:00:00.000000Z'::TIMESTAMP)) AS mx
                        FROM orders
                    ) o ON o.mx > dateadd('d', a.id, '2020-01-01T00:00:00.000000Z'::TIMESTAMP)
                    LEFT JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_ts <= o.mx AND rate > a.id * 0.01
                    ) sub
                    ORDER BY a.id, sub.rate
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns(expected);
        });
    }

    @Test
    public void testSharedGroupByCastSymbolAggregates() throws Exception {
        assertMemoryLeak(() -> {
            createCastSymbolTables();
            assertQuery(CAST_SYMBOL_AGGREGATES)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            grp\tqty\tf\tfnn\tla\tlnn\tm\tfs\tms
                            1\t50\tAAPL\tAAPL\tGOOG\tGOOG\tMSFT\tAAPL\tMSFT
                            1\t200\tAAPL\tAAPL\tGOOG\tGOOG\tMSFT\tAAPL\tMSFT
                            2\t100\t\tIBM\t\tAMD\tAMD\t\tAMD
                            3\tnull\t\t\t\t\t\t\t
                            """);
            assertQuery("""
                    SELECT o.grp, l.qty, l.f, l.m
                    FROM (
                        SELECT grp, first(s) AS f, mode(s) AS m
                        FROM (SELECT grp, label::SYMBOL AS s FROM orders)
                        GROUP BY grp
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT fl.qty, o.f, o.m FROM fills fl WHERE fl.order_id BETWEEN o.grp AND o.grp
                    ) l
                    ORDER BY o.grp, l.qty
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            grp\tqty\tf\tm
                            1\t50\tAAPL\tMSFT
                            1\t200\tAAPL\tMSFT
                            2\t100\t\tAMD
                            3\tnull\t\t
                            """);
            assertQuery("""
                    SELECT o.fnn, o.lnn, l.qty, l.f, l.m
                    FROM (
                        SELECT first_not_null(label::SYMBOL) AS fnn, last_not_null(label::SYMBOL) AS lnn,
                               first(label::SYMBOL) AS f, mode(label::SYMBOL) AS m
                        FROM orders
                        WHERE grp = 2
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT fl.qty, concat(o.fnn, '_', o.lnn) AS f, o.m FROM fills fl WHERE fl.qty >= 100 AND o.f IS NULL
                    ) l
                    ORDER BY l.qty
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result", "Shared Read")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            fnn\tlnn\tqty\tf\tm
                            IBM\tAMD\t100\tIBM_AMD\tAMD
                            IBM\tAMD\t200\tIBM_AMD\tAMD
                            """);
            assertQuery("""
                    SELECT o.grp, l.qty, l.same, l.nm, l.nf
                    FROM (
                        SELECT grp, first(label::SYMBOL) AS f, last_not_null(label::SYMBOL) AS lnn, mode(label::SYMBOL) AS m,
                               first(sym) AS fs
                        FROM orders
                        GROUP BY grp
                    ) o
                    LEFT JOIN LATERAL (
                        SELECT fl.qty, o.lnn = o.m AS same, nullif(o.f, o.m) AS nm, nullif(o.f, o.fs) AS nf
                        FROM fills fl
                        WHERE fl.order_id BETWEEN o.grp AND o.grp
                    ) l
                    ORDER BY o.grp, l.qty
                    """)
                    .noLeakCheck()
                    .returns("""
                            grp\tqty\tsame\tnm\tnf
                            1\t50\tfalse\tAAPL\t
                            1\t200\tfalse\tAAPL\t
                            2\t100\ttrue\t\t
                            3\tnull\tfalse\t\t
                            """);
        });
    }

    @Test
    public void testSharedGroupByCastSymbolAggregatesReexecuted() throws Exception {
        assertMemoryLeak(() -> {
            createCastSymbolTables();
            final ObjList<MutationStep> steps = new ObjList<>();
            steps.add(MutationStep.of(
                    """
                            INSERT INTO orders VALUES
                            (2, 'TSLA', 'TSLA', '2024-01-01T00:00:12.000000Z'),
                            (2, 'TSLA', 'TSLA', '2024-01-01T00:00:13.000000Z'),
                            (2, 'TSLA', 'TSLA', '2024-01-01T00:00:14.000000Z'),
                            (3, 'NVDA', 'NVDA', '2024-01-01T00:00:15.000000Z')
                            """,
                    """
                            grp\tqty\tf\tfnn\tla\tlnn\tm\tfs\tms
                            1\t50\tAAPL\tAAPL\tGOOG\tGOOG\tMSFT\tAAPL\tMSFT
                            1\t200\tAAPL\tAAPL\tGOOG\tGOOG\tMSFT\tAAPL\tMSFT
                            2\t100\t\tIBM\tTSLA\tTSLA\tTSLA\t\tTSLA
                            3\tnull\t\t\t\t\t\t\t
                            """
            ));
            steps.add(MutationStep.of(
                    "INSERT INTO fills VALUES (3, 70, '2024-01-01T00:00:04.000000Z')",
                    """
                            grp\tqty\tf\tfnn\tla\tlnn\tm\tfs\tms
                            1\t50\tAAPL\tAAPL\tGOOG\tGOOG\tMSFT\tAAPL\tMSFT
                            1\t200\tAAPL\tAAPL\tGOOG\tGOOG\tMSFT\tAAPL\tMSFT
                            2\t100\t\tIBM\tTSLA\tTSLA\tTSLA\t\tTSLA
                            3\t70\t\tNVDA\tNVDA\tNVDA\tNVDA\t\tNVDA
                            """
            ));
            steps.add(MutationStep.of(
                    "TRUNCATE TABLE orders",
                    "grp\tqty\tf\tfnn\tla\tlnn\tm\tfs\tms\n"
            ));
            steps.add(MutationStep.of(
                    """
                            INSERT INTO orders VALUES
                            (1, 'ORCL', 'ORCL', '2024-01-02T00:00:01.000000Z'),
                            (1, NULL, NULL, '2024-01-02T00:00:02.000000Z'),
                            (3, 'SAP', 'SAP', '2024-01-02T00:00:03.000000Z'),
                            (3, 'SAP', 'SAP', '2024-01-02T00:00:04.000000Z'),
                            (3, 'ADBE', 'ADBE', '2024-01-02T00:00:05.000000Z')
                            """,
                    """
                            grp\tqty\tf\tfnn\tla\tlnn\tm\tfs\tms
                            1\t50\tORCL\tORCL\t\tORCL\tORCL\tORCL\tORCL
                            1\t200\tORCL\tORCL\t\tORCL\tORCL\tORCL\tORCL
                            3\t70\tSAP\tSAP\tADBE\tADBE\tSAP\tSAP\tSAP
                            """
            ));
            assertQuery(CAST_SYMBOL_AGGREGATES)
                    .noLeakCheck()
                    .mutateStepwise(steps);
        });
    }

    @Test
    public void testSharedGroupByUnderPrunedComputedColumn() throws Exception {
        // Column pruning drops n1 after source read inlining, so the read reaches the serial GROUP BY of m under column
        // projections only, which then serves it a shared cursor instead of a copy of its rows
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v INT)");
            execute("CREATE TABLE u (k INT, y INT)");
            execute("INSERT INTO t VALUES (1, 1), (2, 2), (2, 3)");
            execute("INSERT INTO u VALUES (1, 10), (2, 20), (2, 1)");
            assertQuery("""
                    SELECT m.k, l.c
                    FROM (
                        SELECT k, n, n + 1 n1
                        FROM (SELECT t.k, count() n FROM t CROSS JOIN LATERAL (SELECT max(y) my FROM u WHERE u.k = t.k) l0 GROUP BY t.k)
                    ) m
                    CROSS JOIN LATERAL (SELECT count() c FROM u WHERE u.y > m.n) l
                    ORDER BY m.k
                    """)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------------------
                            |  Id | Operation                        | Table | Workers |
                            ------------------------------------------------------------
                            |   0 | Sort                             |       |       1 |
                            |   1 | └─Projection                     |       |       1 |
                            |*  2 |   └─Hash Left Join               |       |       1 |
                            |   3 |     ├─Shared Result #1           |       |       1 |
                            |   4 |     │ └─Group By                 |       |       1 |
                            |*  5 |     │   └─Hash Left Join         |       |       1 |
                            |   6 |     │     ├─Table Scan           | t     |       1 |
                            |   7 |     │     └─Hash Build           |       |       1 |
                            |   8 |     │       └─Group By           |       |       1 |
                            |   9 |     │         └─Table Scan       | u     |       1 |
                            |  10 |     └─Hash Build                 |       |       1 |
                            |  11 |       └─Projection               |       |       1 |
                            |  12 |         └─Group By               |       |       1 |
                            |* 13 |           └─Filter               |       |       1 |
                            |  14 |             └─Cross Join         |       |       1 |
                            |  15 |               ├─Table Scan       | u     |       1 |
                            |  16 |               └─Group By         |       |       1 |
                            |  17 |                 └─Shared Read #1 |       |       1 |
                            ------------------------------------------------------------
                            
                               0 - keys: [k]
                               1 - columns: [m.k, coalesce(l.c, 0) AS c]
                               2 - condition: m.n = l.__qdb_outer_ref__1_n
                               3 - rows: stored for 2 readers
                               4 - keys: [t.k]
                                   values: [count() AS n]
                               5 - condition: t.k = l0.__qdb_outer_ref__0_k
                               8 - keys: [k AS __qdb_outer_ref__0_k]
                                   values: []
                              11 - columns: [c, __qdb_outer_ref__1_n]
                              12 - keys: [__qdb_outer_ref__1.__qdb_outer_ref__1_n]
                                   values: [count() AS c]
                              13 - filter: y > __qdb_outer_ref__1.__qdb_outer_ref__1_n
                              16 - keys: [n AS __qdb_outer_ref__1_n]
                                   values: []
                            
                            Note
                              - operation 14 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan(enableParallelGroupBy ? """
                            Encode sort
                              keys: [k]
                                VirtualRecord
                                  functions: [m.k,coalesce(l.c,0L)]
                                    Hash Left Outer Join Light
                                      condition: l.__qdb_outer_ref__1_n=m.n
                                        GroupBy vectorized: false
                                          keys: [k]
                                          values: [count(*)]
                                            Hash Left Outer Join Light
                                              condition: l0.__qdb_outer_ref__0_k=t.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t
                                                Hash
                                                    GroupBy vectorized: true workers: 1
                                                      keys: [k]
                                                      values: [count(*)]
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: u
                                        Hash
                                            SelectedRecord
                                                GroupBy vectorized: false
                                                  keys: [__qdb_outer_ref__1_n]
                                                  values: [count(*)]
                                                    Filter filter: __qdb_outer_ref__1.__qdb_outer_ref__1_n<y
                                                        Cross Join
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: u
                                                            GroupBy vectorized: false
                                                              keys: [__qdb_outer_ref__1_n]
                                                                SelectedRecord
                                                                    (Shared)
                                                                      source: m
                            """ : """
                            Encode sort
                              keys: [k]
                                VirtualRecord
                                  functions: [m.k,coalesce(l.c,0L)]
                                    Hash Left Outer Join Light
                                      condition: l.__qdb_outer_ref__1_n=m.n
                                        GroupBy vectorized: false
                                          keys: [k]
                                          values: [count(*)]
                                            Hash Left Outer Join Light
                                              condition: l0.__qdb_outer_ref__0_k=t.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t
                                                Hash
                                                    GroupBy vectorized: false
                                                      keys: [__qdb_outer_ref__0_k]
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: u
                                        Hash
                                            SelectedRecord
                                                GroupBy vectorized: false
                                                  keys: [__qdb_outer_ref__1_n]
                                                  values: [count(*)]
                                                    Filter filter: __qdb_outer_ref__1.__qdb_outer_ref__1_n<y
                                                        Cross Join
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: u
                                                            GroupBy vectorized: false
                                                              keys: [__qdb_outer_ref__1_n]
                                                                SelectedRecord
                                                                    (Shared)
                                                                      source: m
                            """)
                    .returns("""
                            k\tc
                            1\t2
                            2\t2
                            """);
        });
    }

    @Test
    public void testSharedSourceUnderInnerOnFalse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, k INT)");
            execute("INSERT INTO a VALUES (1, 1), (2, 2), (3, 3), (4, 4)");
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (1, 11), (2, 20), (2, 21), (3, 30)");
            execute("CREATE TABLE u (k INT, v INT)");
            execute("INSERT INTO u VALUES (1, 100), (2, 200), (3, 300)");
            execute("CREATE TABLE d (id INT, k INT)");
            execute("INSERT INTO d VALUES (1, 1), (2, 2), (3, 5)");
            final String unmatched = """
                    id\tn\tmv\tdid
                    null\tnull\tnull\t1
                    null\tnull\tnull\t2
                    null\tnull\tnull\t3
                    """;
            for (String falseConjunct : new String[]{"1 = 0", "false"}) {
                for (String outerJoin : new String[]{"RIGHT", "FULL"}) {
                    assertQuery("""
                            SELECT a.id, o.n, l.mv, d.id did
                            FROM a
                            JOIN (SELECT k, count() n FROM t GROUP BY k) o ON a.k = o.k AND %s
                            CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                            %s JOIN d ON d.k = a.k
                            ORDER BY did, a.id
                            """.formatted(falseConjunct, outerJoin))
                            .noLeakCheck()
                            .withBatchPlan(outerJoin.equals("RIGHT")
                                    ? """
                                    ----------------------------------------------
                                    | Id | Operation           | Table | Workers |
                                    ----------------------------------------------
                                    |  0 | Sort                |       |       1 |
                                    |  1 | └─Projection        |       |       1 |
                                    |* 2 |   └─Hash Right Join |       |       1 |
                                    |  3 |     ├─Empty Scan    |       |       1 |
                                    |  4 |     └─Hash Build    |       |       1 |
                                    |  5 |       └─Table Scan  | d     |       1 |
                                    ----------------------------------------------
                                    
                                      0 - keys: [did, id]
                                      1 - columns: [a.id, o.n, l.mv, d.id AS did]
                                      2 - condition: a.k = d.k
                                    """
                                    : """
                                    ---------------------------------------------
                                    | Id | Operation          | Table | Workers |
                                    ---------------------------------------------
                                    |  0 | Sort               |       |       1 |
                                    |  1 | └─Projection       |       |       1 |
                                    |* 2 |   └─Hash Full Join |       |       1 |
                                    |  3 |     ├─Empty Scan   |       |       1 |
                                    |  4 |     └─Hash Build   |       |       1 |
                                    |  5 |       └─Table Scan | d     |       1 |
                                    ---------------------------------------------
                                    
                                      0 - keys: [did, id]
                                      1 - columns: [a.id, o.n, l.mv, d.id AS did]
                                      2 - condition: a.k = d.k
                                    """)
                            .withPlan("""
                                    Encode sort
                                      keys: [did, id]
                                        SelectedRecord
                                            Hash %s Outer Join Light
                                              condition: d.k=a.k
                                                Empty table
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: d
                                    """.formatted(outerJoin.equals("RIGHT") ? "Right" : "Full"))
                            .returns(unmatched);
                }
            }
            assertQuery("""
                    SELECT a.id, o.n, u.v mv, d.id did
                    FROM a
                    JOIN (SELECT k, count() n FROM t GROUP BY k) o ON a.k = o.k AND 1 = 0
                    LEFT JOIN u ON u.k = o.k
                    RIGHT JOIN d ON d.k = a.k
                    ORDER BY did, a.id
                    """)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Sort                |       |       1 |
                            |  1 | └─Projection        |       |       1 |
                            |* 2 |   └─Hash Right Join |       |       1 |
                            |  3 |     ├─Empty Scan    |       |       1 |
                            |  4 |     └─Hash Build    |       |       1 |
                            |  5 |       └─Table Scan  | d     |       1 |
                            ----------------------------------------------
                            
                              0 - keys: [did, id]
                              1 - columns: [a.id, o.n, u.v AS mv, d.id AS did]
                              2 - condition: a.k = d.k
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [did, id]
                                SelectedRecord
                                    Hash Right Outer Join Light
                                      condition: d.k=a.k
                                        Empty table
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: d
                            """)
                    .returns(unmatched);
            assertQuery("""
                    SELECT a.id, o.n, l.mv, d.id did
                    FROM a
                    LEFT JOIN (SELECT k, count() n FROM t GROUP BY k) o ON a.k = o.k AND 1 = 0
                    CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                    RIGHT JOIN d ON d.k = a.k
                    ORDER BY did, a.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tn\tmv\tdid
                            1\tnull\tnull\t1
                            2\tnull\tnull\t2
                            null\tnull\tnull\t3
                            """);
            assertQuery("""
                    SELECT a.id, o.n, l.mv, d.id did
                    FROM a
                    JOIN (SELECT k, count() n FROM t GROUP BY k) o ON a.k = o.k
                    RIGHT JOIN d ON d.k = a.k AND 1 = 0
                    CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                    ORDER BY did
                    """)
                    .noLeakCheck()
                    .returns(unmatched);
            final String gated = """
                    SELECT a.id, o.n, l.mv, d.id did
                    FROM a
                    JOIN (SELECT k, count() n FROM t GROUP BY k) o ON a.k = o.k AND $1
                    CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                    RIGHT JOIN d ON d.k = a.k
                    ORDER BY did, a.id
                    """;
            bindVariableService.clear();
            bindVariableService.setBoolean(0, false);
            assertQuery(gated)
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: $1", "Shared Result", "Shared Read")
                    .withPlanContaining("Filter filter: $0::boolean")
                    .returns(unmatched);
            try (RecordCursorFactory factory = select(gated)) {
                for (boolean flag : new boolean[]{true, false, true}) {
                    bindVariableService.setBoolean(0, flag);
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .returns(flag ? """
                                    id\tn\tmv\tdid
                                    1\t2\t100\t1
                                    2\t2\t200\t2
                                    null\tnull\tnull\t3
                                    """ : unmatched);
                }
            }
        });
    }

    @Test
    public void testSharedStringAggVarchar() throws Exception {
        Assume.assumeFalse(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items (name VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_len INT, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO items VALUES
                    ('abc', '2024-01-01T00:00:00.000000Z'),
                    ('defgh', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (5, 0.1, '2024-01-01T00:00:00.000000Z')
                    """);
            assertQuery("""
                    SELECT o.all_names, sub.rate
                    FROM (SELECT string_agg(name, ',') AS all_names FROM items) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_len <= length(o.all_names)
                    ) sub
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            all_names\trate
                            abc,defgh\t0.1
                            """);
        });
    }

    @Test
    public void testSharedStringDistinctAgg() throws Exception {
        Assume.assumeFalse(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items (name STRING, vname VARCHAR, sname SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_len INT, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO items VALUES
                    ('a', 'x', 'p', '2024-01-01T00:00:00.000000Z'),
                    ('b', 'y', 'q', '2024-01-01T01:00:00.000000Z'),
                    ('a', 'x', 'p', '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (1, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (3, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);
            assertQuery("""
                    SELECT o.sd_str, o.sd_var, o.sd_sym, sub.rate
                    FROM (
                        SELECT string_distinct_agg(name, ',') AS sd_str,
                               string_distinct_agg(vname, ',') AS sd_var,
                               string_distinct_agg(sname, ',') AS sd_sym
                        FROM items
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_len <= length(o.sd_str)
                    ) sub
                    ORDER BY sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sd_str\tsd_var\tsd_sym\trate
                            a,b\tx,y\tp,q\t0.1
                            a,b\tx,y\tp,q\t0.2
                            """);
        });
    }

    @Test
    public void testVectorizedKeyedGroupByOuter() throws Exception {
        Assume.assumeFalse(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (group_id INT, qty LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_qty LONG, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 100, '2024-01-01T00:00:00.000000Z'),
                    (1, 200, '2024-01-01T01:00:00.000000Z'),
                    (2,  50, '2024-01-01T02:00:00.000000Z'),
                    (2,  30, '2024-01-01T03:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (100, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (250, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.group_id, o.total, sub.rate
                    FROM (SELECT group_id, sum(qty) AS total FROM orders GROUP BY group_id) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_qty <= o.total
                    ) sub
                    ORDER BY o.group_id, sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            group_id\ttotal\trate
                            1\t300\t0.1
                            1\t300\t0.2
                            """);
        });
    }

    @Test
    public void testVectorizedNotKeyedGroupByOuter() throws Exception {
        Assume.assumeFalse(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (qty LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_qty LONG, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (100, '2024-01-01T00:00:00.000000Z'),
                    (200, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (100, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (250, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            assertQuery("""
                    SELECT o.total, sub.rate
                    FROM (SELECT sum(qty) AS total FROM orders) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_qty <= o.total
                    ) sub
                    ORDER BY sub.rate
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            total\trate
                            300\t0.1
                            300\t0.2
                            """);
        });
    }

    @Test
    public void testWhereGateFalseOverLateralOpensNothing() throws Exception {
        // WHERE $1 gates the whole join level, which holds both the GROUP BY of t and the LATERAL that reads it
        // through a shared cursor. While $1 is false, nothing reads the state of the GROUP BY, so the gate opens
        // nothing, as it does for a query without a LATERAL: no table opens, and the scalar sub-query of the
        // level does not run.
        assertMemoryLeak(() -> {
            createGateTables();
            final String query = """
                    SELECT a.id, o.n, l.mv
                    FROM a
                    JOIN (SELECT k, count() n FROM t GROUP BY k) o ON a.k = o.k
                    CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                    WHERE $1 AND a.k <= (SELECT max(k) FROM t WHERE test_latched_counter())
                    ORDER BY a.id
                    """;
            bindVariableService.clear();
            bindVariableService.setBoolean(0, false);
            // the gate holds the join level, whose filter of a holds the scalar sub-query
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlanContaining(
                            "Filter",
                            "filter: $1",
                            "Hash Left Join",
                            "Hash Join",
                            "Subquery #1",
                            "filter: a.k <= (subquery #1)",
                            "Shared Result #1",
                            "Shared Read #1"
                    )
                    .assertsPlanContaining("""
                            Filter filter: $0::boolean
                                        Hash Left Outer Join Light
                                          condition: l.__qdb_outer_ref__0_k1=o.k
                                            Hash Join Light
                                              condition: o.k=a.k
                                                Async Filter workers: 1
                                                  filter: k [thread-safe] <= cursor\s
                            """);
            final String expectedTrue = """
                    id\tn\tmv
                    1\t2\t100
                    2\t2\t200
                    3\t1\t300
                    """;
            assertGateOpensNothingWhileFalse(query, expectedTrue, "id\tn\tmv\n", 0, 5);
            // the gate of a query over the LATERAL query
            assertGateOpensNothingWhileFalse(
                    """
                            SELECT * FROM (
                                SELECT a.id, o.n, l.mv
                                FROM a
                                JOIN (SELECT k, count() n FROM t GROUP BY k) o ON a.k = o.k
                                CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l
                            ) WHERE $1
                            ORDER BY id
                            """,
                    expectedTrue,
                    "id\tn\tmv\n",
                    0,
                    0
            );
        });
    }

    private static void assertAllFourSharedFactoriesLifecycle() throws Exception {
        // 1. GroupByNotKeyedRecordCursorFactory
        {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("p", ColumnType.DOUBLE));
            final SharedLifecycleProbeGroupByFunction primary = new SharedLifecycleProbeGroupByFunction();
            final SharedLifecycleProbeGroupByFunction shared = new SharedLifecycleProbeGroupByFunction();
            primary.initValueIndex(0);
            shared.initSharedFrom(primary);
            final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
            groupByFunctions.add(primary);
            final ObjList<Function> sharedFuncs = new ObjList<>();
            sharedFuncs.add(shared);
            final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
            sharedRecordFunctions.add(sharedFuncs);
            final ThrowingCloseBaseFactory base = new ThrowingCloseBaseFactory(select("SELECT k, v FROM probe_t"));
            try (GroupByNotKeyedRecordCursorFactory factory = new GroupByNotKeyedRecordCursorFactory(
                    new BytecodeAssembler(),
                    configuration,
                    base,
                    metadata,
                    groupByFunctions,
                    1,
                    sharedRecordFunctions
            )) {
                assertSharedCursorFactoryLifecycle(factory, base, primary, shared, 1, true);
            }
        }

        // 2. AsyncGroupByNotKeyedRecordCursorFactory
        {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("p", ColumnType.DOUBLE));
            final SharedLifecycleProbeGroupByFunction primary = new SharedLifecycleProbeGroupByFunction();
            final SharedLifecycleProbeGroupByFunction shared = new SharedLifecycleProbeGroupByFunction();
            primary.initValueIndex(0);
            shared.initSharedFrom(primary);
            final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
            groupByFunctions.add(primary);
            final ObjList<Function> sharedFuncs = new ObjList<>();
            sharedFuncs.add(shared);
            final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
            sharedRecordFunctions.add(sharedFuncs);
            final ThrowingCloseBaseFactory base = new ThrowingCloseBaseFactory(select("SELECT k, v FROM probe_t"));
            try (AsyncGroupByNotKeyedRecordCursorFactory factory = new AsyncGroupByNotKeyedRecordCursorFactory(
                    engine,
                    new BytecodeAssembler(),
                    configuration,
                    engine.getMessageBus(),
                    base,
                    metadata,
                    groupByFunctions,
                    null,
                    1,
                    new AsyncFilterResources(null, null, null, null, null, null, null),
                    1,
                    sharedRecordFunctions
            )) {
                assertSharedCursorFactoryLifecycle(factory, base, primary, shared, 1, false);
            }
        }

        // 3. GroupByRecordCursorFactory (keyed)
        {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("k", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("p", ColumnType.DOUBLE));
            final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
            keyTypes.add(ColumnType.LONG);
            final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
            final SharedLifecycleProbeGroupByFunction primary = new SharedLifecycleProbeGroupByFunction();
            primary.initValueTypes(valueTypes);
            final SharedLifecycleProbeGroupByFunction shared = new SharedLifecycleProbeGroupByFunction();
            shared.initSharedFrom(primary);
            final ListColumnFilter keyFilter = new ListColumnFilter();
            keyFilter.add(1);
            final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
            groupByFunctions.add(primary);
            final ObjList<Function> keyFunctions = new ObjList<>();
            keyFunctions.add(LongColumn.newInstance(0));
            final ObjList<Function> recordFunctions = new ObjList<>();
            recordFunctions.add(LongColumn.newInstance(1));
            recordFunctions.add(primary);
            final ObjList<Function> sharedFuncs = new ObjList<>();
            sharedFuncs.add(LongColumn.newInstance(1));
            sharedFuncs.add(shared);
            final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
            sharedRecordFunctions.add(sharedFuncs);
            final ThrowingCloseBaseFactory base = new ThrowingCloseBaseFactory(select("SELECT k, v FROM probe_t"));
            try (GroupByRecordCursorFactory factory = new GroupByRecordCursorFactory(
                    new BytecodeAssembler(),
                    configuration,
                    base,
                    keyFilter,
                    keyTypes,
                    valueTypes,
                    metadata,
                    groupByFunctions,
                    keyFunctions,
                    recordFunctions,
                    sharedRecordFunctions
            )) {
                assertSharedCursorFactoryLifecycle(factory, base, primary, shared, 2, true);
            }
        }

        // 4. AsyncGroupByRecordCursorFactory (keyed)
        {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("k", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("p", ColumnType.DOUBLE));
            final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
            keyTypes.add(ColumnType.LONG);
            final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
            final SharedLifecycleProbeGroupByFunction primary = new SharedLifecycleProbeGroupByFunction();
            primary.initValueTypes(valueTypes);
            final SharedLifecycleProbeGroupByFunction shared = new SharedLifecycleProbeGroupByFunction();
            shared.initSharedFrom(primary);
            final ListColumnFilter keyFilter = new ListColumnFilter();
            keyFilter.add(1);
            final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
            groupByFunctions.add(primary);
            final ObjList<Function> keyFunctions = new ObjList<>();
            keyFunctions.add(LongColumn.newInstance(0));
            final ObjList<Function> recordFunctions = new ObjList<>();
            recordFunctions.add(LongColumn.newInstance(1));
            recordFunctions.add(primary);
            final ObjList<Function> sharedFuncs = new ObjList<>();
            sharedFuncs.add(LongColumn.newInstance(1));
            sharedFuncs.add(shared);
            final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
            sharedRecordFunctions.add(sharedFuncs);
            final ThrowingCloseBaseFactory base = new ThrowingCloseBaseFactory(select("SELECT k, v FROM probe_t"));
            try (AsyncGroupByRecordCursorFactory factory = new AsyncGroupByRecordCursorFactory(
                    engine,
                    new BytecodeAssembler(),
                    configuration,
                    engine.getMessageBus(),
                    base,
                    metadata,
                    keyFilter,
                    keyTypes,
                    valueTypes,
                    groupByFunctions,
                    null,
                    keyFunctions,
                    null,
                    recordFunctions,
                    new AsyncFilterResources(null, null, null, null, null, null, null),
                    1,
                    sharedRecordFunctions
            )) {
                assertSharedCursorFactoryLifecycle(factory, base, primary, shared, 2, false);
            }
        }

        // 5. Unshared keyed factories (sharedRecordFunctions == null) report supportsSharedCursors() == false
        // and reject getSharedCursor() with UnsupportedOperationException without mutating factory state.
        {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("k", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("p", ColumnType.DOUBLE));
            final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
            keyTypes.add(ColumnType.LONG);
            final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
            final SharedLifecycleProbeGroupByFunction primary = new SharedLifecycleProbeGroupByFunction();
            primary.initValueTypes(valueTypes);
            final ListColumnFilter keyFilter = new ListColumnFilter();
            keyFilter.add(1);
            final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
            groupByFunctions.add(primary);
            final ObjList<Function> keyFunctions = new ObjList<>();
            keyFunctions.add(LongColumn.newInstance(0));
            final ObjList<Function> recordFunctions = new ObjList<>();
            recordFunctions.add(LongColumn.newInstance(1));
            recordFunctions.add(primary);
            try (GroupByRecordCursorFactory unsharedKeyed = new GroupByRecordCursorFactory(
                    new BytecodeAssembler(),
                    configuration,
                    select("SELECT k, v FROM probe_t"),
                    keyFilter,
                    keyTypes,
                    valueTypes,
                    metadata,
                    groupByFunctions,
                    keyFunctions,
                    recordFunctions,
                    null
            )) {
                Assert.assertFalse(unsharedKeyed.supportsSharedCursors());
                try {
                    unsharedKeyed.getSharedCursor(sqlExecutionContext, 1);
                    Assert.fail("expected UnsupportedOperationException");
                } catch (UnsupportedOperationException expected) {
                    // expected
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
                try (RecordCursor cursor = unsharedKeyed.getCursor(sqlExecutionContext)) {
                    int rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(2, rows);
                }
            }
        }
        {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("k", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("p", ColumnType.DOUBLE));
            final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
            keyTypes.add(ColumnType.LONG);
            final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
            final SharedLifecycleProbeGroupByFunction primary = new SharedLifecycleProbeGroupByFunction();
            primary.initValueTypes(valueTypes);
            final ListColumnFilter keyFilter = new ListColumnFilter();
            keyFilter.add(1);
            final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
            groupByFunctions.add(primary);
            final ObjList<Function> keyFunctions = new ObjList<>();
            keyFunctions.add(LongColumn.newInstance(0));
            final ObjList<Function> recordFunctions = new ObjList<>();
            recordFunctions.add(LongColumn.newInstance(1));
            recordFunctions.add(primary);
            try (AsyncGroupByRecordCursorFactory unsharedAsyncKeyed = new AsyncGroupByRecordCursorFactory(
                    engine,
                    new BytecodeAssembler(),
                    configuration,
                    engine.getMessageBus(),
                    select("SELECT k, v FROM probe_t"),
                    metadata,
                    keyFilter,
                    keyTypes,
                    valueTypes,
                    groupByFunctions,
                    null,
                    keyFunctions,
                    null,
                    recordFunctions,
                    new AsyncFilterResources(null, null, null, null, null, null, null),
                    1,
                    null
            )) {
                Assert.assertFalse(unsharedAsyncKeyed.supportsSharedCursors());
                try {
                    unsharedAsyncKeyed.getSharedCursor(sqlExecutionContext, 1);
                    Assert.fail("expected UnsupportedOperationException");
                } catch (UnsupportedOperationException expected) {
                    // expected
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
                try (RecordCursor cursor = unsharedAsyncKeyed.getCursor(sqlExecutionContext)) {
                    int rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(2, rows);
                }
            }
        }
    }

    // Runs one factory of the query with $1 false, true, false and true. While $1 is false, the execution opens only
    // the tables outside the gate, falseTableCount of them, and reads no row of test_latched_counter(); while it is
    // true, it reads trueCounterRows of them.
    private static void assertGateOpensNothingWhileFalse(
            String query,
            String expectedTrue,
            String expectedFalse,
            int falseTableCount,
            int trueCounterRows
    ) throws Exception {
        bindVariableService.clear();
        bindVariableService.setBoolean(0, false);
        try (RecordCursorFactory factory = select(query)) {
            for (boolean flag : new boolean[]{false, true, false, true}) {
                bindVariableService.setBoolean(0, flag);
                TestLatchedCounterFunctionFactory.reset(null);
                final String expected = flag ? expectedTrue : expectedFalse;
                int rowCount = 0;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // Batch eagerly opens table readers during cursor creation even when the runtime-constant gate is false.
                    if (!flag && !isBatchEngine()) {
                        Assert.assertEquals("tables that the execution opened", falseTableCount, engine.getBusyReaderCount());
                    }
                    while (cursor.hasNext()) {
                        rowCount++;
                    }
                }
                Assert.assertEquals(expected.split("\n").length - 1, rowCount);
                // Batch optimization gap: batch evaluates the uncorrelated scalar subquery eagerly even when the runtime-constant gate is false.
                if (flag || !isBatchEngine()) {
                    Assert.assertEquals("rows of test_latched_counter() that the execution read", flag ? trueCounterRows : 0, TestLatchedCounterFunctionFactory.getCount());
                }
                new QueryAssertion(engine, factory)
                        .withContext(sqlExecutionContext)
                        .returns(expected);
            }
        }
    }

    private static void assertSharedCursorFactoryLifecycle(
            RecordCursorFactory factory,
            ThrowingCloseBaseFactory base,
            SharedLifecycleProbeGroupByFunction primary,
            SharedLifecycleProbeGroupByFunction shared,
            int expectedRows,
            boolean isAllocatorClosedOnCursorClose
    ) throws Exception {
        // 1. Failure inside initSharedFunctions when isOwnerOpenedHere == true rolls back
        // the owner cleanly, suppressing any owner close failure without masking the init failure,
        // freeing allocator memory and clearing primary group-by functions even when base close throws.
        Assert.assertTrue(factory.supportsSharedCursors());
        final long memBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
        final int clearBeforeStep1 = primary.clearCount;
        shared.isThrowOnInitShared = true;
        base.isThrowOnCursorClose = true;
        try {
            factory.getSharedCursor(sqlExecutionContext, 1);
            Assert.fail("expected initShared failure");
        } catch (CairoException e) {
            Assert.assertTrue(e.getMessage().contains("factory initShared boom"));
            Assert.assertEquals(1, e.getSuppressed().length);
            Assert.assertEquals("owner close boom", e.getSuppressed()[0].getMessage());
        } finally {
            shared.isThrowOnInitShared = false;
            base.isThrowOnCursorClose = false;
        }
        Assert.assertEquals(1, shared.cursorClosedSharedCount);
        Assert.assertEquals(0, shared.cursorClosedCount);
        Assert.assertEquals(0, engine.getBusyReaderCount());
        if (isAllocatorClosedOnCursorClose) {
            Assert.assertEquals(memBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
        }
        Assert.assertTrue(primary.clearCount > clearBeforeStep1);
        if (primary.allocator != null) {
            Assert.assertEquals(0, primary.allocator.allocated());
        }

        // 2. Normal read + toTop() dispatches toTopShared() (never toTop()), and close()
        // runs cursorClosedShared(), still releases ownerHolder even when closeSharedFunctions
        // fails, and folds any ownerHolder.release() failure onto cleanupFailure while freeing
        // native allocator memory and clearing primary group-by functions.
        final RecordCursor cursor = factory.getSharedCursor(sqlExecutionContext, 1);
        int rows = 0;
        while (cursor.hasNext()) {
            rows++;
        }
        Assert.assertEquals(expectedRows, rows);
        if (primary.allocator != null) {
            Assert.assertTrue(primary.allocator.allocated() > 0);
        }

        cursor.toTop();
        Assert.assertEquals(1, shared.toTopSharedCount);
        Assert.assertEquals(0, shared.toTopCount);
        rows = 0;
        while (cursor.hasNext()) {
            rows++;
        }
        Assert.assertEquals(expectedRows, rows);

        final int clearBeforeStep2 = primary.clearCount;
        shared.isThrowOnCursorClosedShared = true;
        base.isThrowOnCursorClose = true;
        try {
            cursor.close();
            Assert.fail("expected close cleanup failure");
        } catch (RuntimeException e) {
            Assert.assertEquals("shared close boom", e.getMessage());
            Assert.assertEquals(1, e.getSuppressed().length);
            Assert.assertEquals("owner close boom", e.getSuppressed()[0].getMessage());
        } finally {
            shared.isThrowOnCursorClosedShared = false;
            base.isThrowOnCursorClose = false;
        }
        Assert.assertEquals(2, shared.cursorClosedSharedCount);
        Assert.assertEquals(0, shared.cursorClosedCount);
        Assert.assertEquals(0, engine.getBusyReaderCount());
        if (isAllocatorClosedOnCursorClose) {
            Assert.assertEquals(memBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
        }
        Assert.assertTrue(primary.clearCount > clearBeforeStep2);
        if (primary.allocator != null) {
            Assert.assertEquals(0, primary.allocator.allocated());
        }

        // 3. Factory remains clean and reusable after both init and close failures.
        try (RecordCursor reused = factory.getSharedCursor(sqlExecutionContext, 1)) {
            rows = 0;
            while (reused.hasNext()) {
                rows++;
            }
            Assert.assertEquals(expectedRows, rows);
        }
        Assert.assertEquals(0, engine.getBusyReaderCount());
        if (isAllocatorClosedOnCursorClose) {
            Assert.assertEquals(memBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
        }
    }

    // a INNER joins the GROUP BY of t, the LATERAL reads u for each key of t, and d is the side that a later
    // RIGHT or FULL join keeps
    private static void createGateTables() throws Exception {
        execute("CREATE TABLE a (id INT, k INT)");
        execute("INSERT INTO a VALUES (1, 1), (2, 2), (3, 3), (4, 4)");
        execute("CREATE TABLE t (k INT, v INT)");
        execute("INSERT INTO t VALUES (1, 10), (1, 11), (2, 20), (2, 21), (3, 30)");
        execute("CREATE TABLE u (k INT, v INT)");
        execute("INSERT INTO u VALUES (1, 100), (2, 200), (3, 300)");
        execute("CREATE TABLE d (id INT, k INT)");
        execute("INSERT INTO d VALUES (1, 1), (2, 2), (3, 5)");
    }

    private static void createSharedGroupByAggTables() throws Exception {
        execute("CREATE TABLE orders (grp INT, sym SYMBOL, sym_null SYMBOL, label STRING, v_long LONG, v_double DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE fills (order_id INT, qty INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO orders VALUES
                (1, 'AAPL', NULL,   'AAPL',   10,   10.0, '2024-01-01T00:00:01.000000Z'),
                (1, 'MSFT', 'MSFT', 'MSFT',   20,   20.0, '2024-01-01T00:00:02.000000Z'),
                (1, 'MSFT', 'MSFT', 'MSFT',   30,   30.0, '2024-01-01T00:00:03.000000Z'),
                (1, 'MSFT', 'MSFT', 'MSFT',   40,   40.0, '2024-01-01T00:00:04.000000Z'),
                (1, 'MSFT', 'MSFT', 'MSFT',   50,   50.0, '2024-01-01T00:00:05.000000Z'),
                (1, 'MSFT', 'MSFT', 'MSFT',   60,   60.0, '2024-01-01T00:00:06.000000Z'),
                (1, 'MSFT', 'MSFT', 'MSFT',   70,   70.0, '2024-01-01T00:00:07.000000Z'),
                (1, 'MSFT', 'MSFT', 'MSFT',   80,   80.0, '2024-01-01T00:00:08.000000Z'),
                (1, 'MSFT', 'MSFT', 'MSFT',   90,   90.0, '2024-01-01T00:00:09.000000Z'),
                (1, 'GOOG', NULL,   'GOOG',  100,  100.0, '2024-01-01T00:00:10.000000Z'),
                (2, 'MSFT', NULL,   'MSFT',  100,  100.0, '2024-01-01T00:01:01.000000Z'),
                (2, 'AAPL', 'AAPL', 'AAPL',  200,  200.0, '2024-01-01T00:01:02.000000Z'),
                (2, 'AAPL', 'AAPL', 'AAPL',  300,  300.0, '2024-01-01T00:01:03.000000Z'),
                (2, 'AAPL', 'AAPL', 'AAPL',  400,  400.0, '2024-01-01T00:01:04.000000Z'),
                (2, 'AAPL', 'AAPL', 'AAPL',  500,  500.0, '2024-01-01T00:01:05.000000Z'),
                (2, 'AAPL', 'AAPL', 'AAPL',  600,  600.0, '2024-01-01T00:01:06.000000Z'),
                (2, 'AAPL', 'AAPL', 'AAPL',  700,  700.0, '2024-01-01T00:01:07.000000Z'),
                (2, 'AAPL', 'AAPL', 'AAPL',  800,  800.0, '2024-01-01T00:01:08.000000Z'),
                (2, 'AAPL', 'AAPL', 'AAPL',  900,  900.0, '2024-01-01T00:01:09.000000Z'),
                (2, 'IBM',  NULL,   'IBM',  1000, 1000.0, '2024-01-01T00:01:10.000000Z'),
                (3, 'NVDA', NULL,   'NVDA',   10,   10.0, '2024-01-01T00:02:01.000000Z')
                """);
        execute("""
                INSERT INTO fills VALUES
                (1,  50, '2024-01-01T00:00:01.000000Z'),
                (1, 200, '2024-01-01T00:00:02.000000Z'),
                (2, 100, '2024-01-01T00:00:03.000000Z')
                """);
    }

    private static void createSymbolOuterRefTables() throws Exception {
        execute("CREATE TABLE orders (id INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE fills (order_id INT, qty INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE quotes (sym SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO orders VALUES (1, 'AAPL', '2024-01-01T00:00:01Z'), (2, 'MSFT', '2024-01-01T00:00:02Z'), (3, 'AAPL', '2024-01-01T00:00:03Z')");
        execute("INSERT INTO fills VALUES (1, 100, '2024-01-01T00:00:04Z'), (1, 50, '2024-01-01T00:00:05Z'), (3, 10, '2024-01-01T00:00:06Z')");
        execute("INSERT INTO quotes VALUES ('AAPL', 10.0, '2024-01-01T00:00:01Z'), ('MSFT', 20.0, '2024-01-01T00:00:02Z'), ('IBM', 30.0, '2024-01-01T00:00:03Z')");
    }

    private interface CloseableSymbolTable extends SymbolTable, Closeable {
        @Override
        void close();
    }

    private static final class MismatchedBinaryProbe extends DoubleFunction implements BinaryFunction {
        private final Function left;
        private final Function right;

        private MismatchedBinaryProbe(Function left, Function right) {
            this.left = left;
            this.right = right;
        }

        @Override
        public double getDouble(Record rec) {
            return 0.0;
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public Function getRight() {
            return right;
        }
    }

    private static final class MismatchedUnaryProbe extends DoubleFunction implements UnaryFunction {
        private final Function arg;

        private MismatchedUnaryProbe(Function arg) {
            this.arg = arg;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public double getDouble(Record rec) {
            return 0.0;
        }
    }

    private static abstract class ProbeGroupByFunction extends DoubleFunction implements GroupByFunction {
        @Override
        public void computeFirst(MapValue mapValue, Record record, long rowId) {
        }

        @Override
        public void computeNext(MapValue mapValue, Record record, long rowId) {
        }

        @Override
        public double getDouble(Record rec) {
            return 0.0;
        }

        @Override
        public int getValueIndex() {
            return 0;
        }

        @Override
        public void initValueIndex(int valueIndex) {
        }

        @Override
        public void initValueTypes(ArrayColumnTypes columnTypes) {
        }

        @Override
        public void setNull(MapValue mapValue) {
        }
    }

    private static final class SharedLifecycleProbeGroupByFunction extends ProbeGroupByFunction {
        GroupByAllocator allocator;
        int clearCount;
        int cursorClosedCount;
        int cursorClosedSharedCount;
        boolean isThrowOnCursorClosedShared;
        boolean isThrowOnInitShared;
        int toTopCount;
        int toTopSharedCount;
        private int valueIndex;

        @Override
        public void clear() {
            clearCount++;
        }

        @Override
        public void computeFirst(MapValue mapValue, Record record, long rowId) {
            if (allocator != null) {
                allocator.malloc(64);
            }
        }

        @Override
        public void cursorClosed() {
            cursorClosedCount++;
        }

        @Override
        public void cursorClosedShared() {
            cursorClosedSharedCount++;
            if (isThrowOnCursorClosedShared) {
                throw new RuntimeException("shared close boom");
            }
        }

        @Override
        public int getValueIndex() {
            return valueIndex;
        }

        @Override
        public void initShared(
                GroupByFunction primary,
                SymbolTableSource symbolTableSource,
                SqlExecutionContext executionContext
        ) {
            if (isThrowOnInitShared) {
                throw CairoException.nonCritical().put("factory initShared boom");
            }
        }

        @Override
        public void initValueIndex(int valueIndex) {
            this.valueIndex = valueIndex;
        }

        @Override
        public void initValueTypes(ArrayColumnTypes columnTypes) {
            this.valueIndex = columnTypes.getColumnCount();
            columnTypes.add(ColumnType.DOUBLE);
        }

        @Override
        public boolean isThreadSafe() {
            return true;
        }

        @Override
        public void setAllocator(GroupByAllocator allocator) {
            this.allocator = allocator;
        }

        @Override
        public boolean supportsParallelism() {
            return true;
        }

        @Override
        public void toTop() {
            toTopCount++;
        }

        @Override
        public void toTopShared() {
            toTopSharedCount++;
        }
    }

    private static final class ThrowingCloseBaseFactory extends AbstractRecordCursorFactory {
        private final RecordCursorFactory delegate;
        boolean isThrowOnCursorClose;

        private ThrowingCloseBaseFactory(RecordCursorFactory delegate) {
            super(delegate.getMetadata());
            this.delegate = delegate;
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            final RecordCursor inner = delegate.getCursor(executionContext);
            return new RecordCursor() {
                @Override
                public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
                    inner.calculateSize(circuitBreaker, counter);
                }

                @Override
                public void close() {
                    Misc.free(inner);
                    if (isThrowOnCursorClose) {
                        throw new RuntimeException("owner close boom");
                    }
                }

                @Override
                public Record getRecord() {
                    return inner.getRecord();
                }

                @Override
                public Record getRecordB() {
                    return inner.getRecordB();
                }

                @Override
                public SymbolTable getSymbolTable(int columnIndex) {
                    return inner.getSymbolTable(columnIndex);
                }

                @Override
                public boolean hasNext() {
                    return inner.hasNext();
                }

                @Override
                public SymbolTable newSymbolTable(int columnIndex) {
                    return inner.newSymbolTable(columnIndex);
                }

                @Override
                public long preComputedStateSize() {
                    return inner.preComputedStateSize();
                }

                @Override
                public void recordAt(Record record, long atRowId) {
                    inner.recordAt(record, atRowId);
                }

                @Override
                public long size() {
                    return inner.size();
                }

                @Override
                public void toTop() {
                    inner.toTop();
                }
            };
        }

        @Override
        public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
            final PageFrameCursor inner = delegate.getPageFrameCursor(executionContext, order);
            return new PageFrameCursor() {
                @Override
                public void calculateSize(RecordCursor.Counter counter) {
                    inner.calculateSize(counter);
                }

                @Override
                public void close() {
                    Misc.free(inner);
                    if (isThrowOnCursorClose) {
                        throw new RuntimeException("owner close boom");
                    }
                }

                @Override
                public ColumnMapping getColumnMapping() {
                    return inner.getColumnMapping();
                }

                @Override
                public long getRemainingRowsInInterval() {
                    return inner.getRemainingRowsInInterval();
                }

                @Override
                public StaticSymbolTable getSymbolTable(int columnIndex) {
                    return inner.getSymbolTable(columnIndex);
                }

                @Override
                public boolean isExternal() {
                    return inner.isExternal();
                }

                @Override
                public SymbolTable newSymbolTable(int columnIndex) {
                    return inner.newSymbolTable(columnIndex);
                }

                @Override
                public PageFrame next(long skipTarget) {
                    return inner.next(skipTarget);
                }

                @Override
                public long size() {
                    return inner.size();
                }

                @Override
                public boolean supportsSizeCalculation() {
                    return inner.supportsSizeCalculation();
                }

                @Override
                public void toTop() {
                    inner.toTop();
                }
            };
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return delegate.recordCursorSupportsRandomAccess();
        }

        @Override
        public boolean supportsPageFrameCursor() {
            return delegate.supportsPageFrameCursor();
        }

        @Override
        protected void _close() {
            Misc.free(delegate);
        }
    }

    private static void createCastSymbolTables() throws SqlException {
        execute("CREATE TABLE orders (grp INT, sym SYMBOL, label STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE fills (order_id INT, qty INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO orders VALUES
                (1, 'AAPL', 'AAPL', '2024-01-01T00:00:01.000000Z'),
                (1, 'MSFT', 'MSFT', '2024-01-01T00:00:02.000000Z'),
                (1, 'MSFT', 'MSFT', '2024-01-01T00:00:03.000000Z'),
                (1, NULL, NULL, '2024-01-01T00:00:04.000000Z'),
                (1, 'GOOG', 'GOOG', '2024-01-01T00:00:05.000000Z'),
                (2, NULL, NULL, '2024-01-01T00:00:06.000000Z'),
                (2, 'IBM', 'IBM', '2024-01-01T00:00:07.000000Z'),
                (2, 'AMD', 'AMD', '2024-01-01T00:00:08.000000Z'),
                (2, 'AMD', 'AMD', '2024-01-01T00:00:09.000000Z'),
                (2, NULL, NULL, '2024-01-01T00:00:10.000000Z'),
                (3, NULL, NULL, '2024-01-01T00:00:11.000000Z')
                """);
        execute("""
                INSERT INTO fills VALUES
                (1, 50, '2024-01-01T00:00:01.000000Z'),
                (2, 100, '2024-01-01T00:00:02.000000Z'),
                (1, 200, '2024-01-01T00:00:03.000000Z')
                """);
    }

    private static void createDiscardTables() throws SqlException {
        createSharedDomainTables();
        execute("CREATE TABLE c (id INT, x INT)");
        execute("CREATE TABLE t (id INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE p (x INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO c VALUES (30, 1), (31, 2)");
        execute("""
                INSERT INTO t VALUES
                (10, 1, '2024-01-01T00:00:00.000000Z'),
                (11, 3, '2024-01-01T00:01:00.000000Z'),
                (12, 2, '2024-01-01T00:02:00.000000Z')
                """);
        execute("INSERT INTO p VALUES (1, 1.5, '2024-01-01T00:00:30.000000Z'), (2, 2.5, '2024-01-01T00:01:30.000000Z')");
    }

    private static void createRightJoinTables() throws SqlException {
        execute("CREATE TABLE o (id INT, k INT, s SYMBOL)");
        execute("CREATE TABLE a (id INT, k INT, t VARCHAR)");
        execute("CREATE TABLE b (id INT, k INT, x INT, s SYMBOL)");
        execute("CREATE TABLE c (id INT, k INT, s SYMBOL)");
        execute("INSERT INTO o VALUES (1, 1, 'x'), (2, 2, 'y')");
        execute("INSERT INTO a VALUES (10, 1, 'u'), (11, 2, 'v')");
        execute("INSERT INTO b VALUES (20, 1, 1, 'x'), (21, 2, 2, 'y')");
        execute("INSERT INTO c VALUES (30, 1, 'x'), (31, 2, 'y'), (32, 3, 'x')");
    }

    private static void createSharedDomainTables() throws SqlException {
        execute("CREATE TABLE o (id INT, x INT, s SYMBOL)");
        execute("CREATE TABLE a (id INT, x INT)");
        execute("CREATE TABLE b (id INT, x INT, s SYMBOL)");
        execute("INSERT INTO o VALUES (1, 1, 'p'), (2, 2, 'q'), (3, 3, 'p')");
        execute("INSERT INTO a VALUES (10, 1), (11, 3), (12, 2), (0, 1)");
        execute("INSERT INTO b VALUES (20, 5, 'p'), (21, 1, 'p'), (22, 7, 'q'), (23, 1, 'q'), (24, 3, 'p')");
    }

    private static void createTradesItemsTables() throws SqlException {
        execute("CREATE TABLE trades (sym SYMBOL, id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE items (sym SYMBOL, id INT)");
        execute("""
                INSERT INTO trades VALUES
                ('a', 1, '2024-01-01T00:00:00.000000Z'),
                ('b', 2, '2024-01-01T01:00:00.000000Z'),
                ('a', 3, '2024-01-02T00:00:00.000000Z')
                """);
        execute("INSERT INTO items VALUES ('a', 1), ('a', 2), ('a', 3), ('b', 1), ('b', 2)");
    }

    private void assertConsumerOpenFails(String source, String expected) throws Exception {
        execute("CREATE TABLE trades (sym SYMBOL, id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE items (sym SYMBOL, id INT)");
        execute("""
                INSERT INTO trades VALUES
                ('a', 1, '2024-01-01T00:00:00.000000Z'),
                ('b', 2, '2024-01-01T01:00:00.000000Z')
                """);
        execute("INSERT INTO items VALUES ('a', 1), ('a', 2), ('b', 3), ('c', 4)");
        final String sql = "SELECT g.sym, g.c, l.id FROM (" + source + ") g CROSS JOIN LATERAL ("
                + "SELECT i.id FROM items i WHERE i.sym = g.sym AND i.id >= g.c AND i.sym ~ $1 ORDER BY i.id LIMIT 1"
                + ") l ORDER BY 1";
        bindVariableService.clear();
        bindVariableService.setStr(0, "(");
        try (RecordCursorFactory factory = select(sql)) {
            try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                Assert.fail("expected an invalid regex");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "Unclosed group");
            }
            execute("INSERT INTO trades VALUES ('c', 1, '2024-01-02T00:00:00.000000Z')");
            bindVariableService.setStr(0, "a|b|c");
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
            }
        }
        execute("DROP TABLE trades");
        execute("DROP TABLE items");
    }

    private void assertDiscardedDomain(String sql, CharSequence sharedRead, String expected) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .expectSize()
                .withBatchPlanContaining("Empty Scan", "Shared Read")
                .withPlanContaining("Empty table", sharedRead)
                .returns(expected);
    }

    private void assertRightJoinOpenFails(String sql, String pattern) throws Exception {
        assertSharedDomainOpenFails(sql, "INSERT INTO o VALUES (3, 1, 'x')", pattern, """
                id\taid\tbid\tcid
                1\tnull\tnull\t31
                1\tnull\tnull\t32
                1\t10\t20\t30
                2\tnull\tnull\t30
                2\tnull\tnull\t32
                2\t11\t21\t31
                3\tnull\tnull\t31
                3\tnull\tnull\t32
                3\t10\t20\t30
                """);
    }

    private void assertSetOperation(String operation, String expected) throws Exception {
        assertQuery("SELECT o.id, l.v FROM o JOIN LATERAL (SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id "
                + operation + " SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id) l ORDER BY 1, 2")
                .noLeakCheck()
                .expectSize()
                .withBatchPlanContaining("Shared Result", "Shared Read")
                .withPlanContaining("(Shared)")
                .returns(expected);
    }

    private void assertSharedDomainOpenFails(String sql, String insert, String pattern, String expected) throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, "(");
        try (RecordCursorFactory factory = select(sql)) {
            // Batch EXPLAIN prints shared domain consumers as Shared Read instead of (Shared).
            TestUtils.assertContains(planText(factory), isBatchEngine() ? "Shared Read" : "(Shared)");
            try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                Assert.fail("expected an invalid regex");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "Unclosed group");
            }
            execute(insert);
            bindVariableService.setStr(0, pattern);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
            }
        }
    }

    private void assertSharedDomainRows() throws Exception {
        assertQuery("""
                SELECT o.id, l.v FROM o JOIN LATERAL (
                    SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id
                    UNION ALL
                    SELECT b.id v FROM b WHERE b.k = o.x AND b.id > o.id
                ) l ORDER BY 1, 2
                """)
                .noLeakCheck()
                .expectSize()
                .withBatchPlanContaining("Shared Result", "Shared Read")
                .withPlanContaining("(Shared)")
                .returns("""
                        id\tv
                        1\t10
                        1\t21
                        1\t23
                        2\t12
                        3\t11
                        3\t24
                        """);
    }
}
