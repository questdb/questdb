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

package io.questdb.test.griffin.engine.functions.conditional;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.columns.DecimalColumn;
import io.questdb.griffin.engine.functions.conditional.CaseFunctionFactory;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.regex.Pattern;

public class CaseFunctionFactoryTest extends AbstractCairoTest {
    // NULL, a value with one NULL half, zero, negative, and the extremes of each half
    private static final String LONG128_ROWS = """
            INSERT INTO t VALUES
                (1, 'x', to_long128(1, 2), to_long128(3, 4), '2024-01-01T00:00:01Z'),
                (2, 'y', to_long128(-1, -2), NULL, '2024-01-01T00:00:02Z'),
                (3, 'x', NULL, to_long128(9_223_372_036_854_775_807, -9_223_372_036_854_775_807), '2024-01-01T00:00:03Z'),
                (4, 'y', to_long128(NULL, 5), to_long128(-9_223_372_036_854_775_807, NULL), '2024-01-01T00:00:04Z'),
                (NULL, 'z', to_long128(0, 0), to_long128(5, 6), '2024-01-01T00:00:05Z')
            """;
    private static final String LONG128_TABLE = "CREATE TABLE t (k INT, s SYMBOL, a LONG128, b LONG128, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY";
    // The all-NULL CASE: every THEN and ELSE value is NULL, so it is NULL on every row. A query
    // template spells it as a marker, #NC# for (CASE WHEN x > 0 THEN NULL END) and #NC(col)# for the
    // same CASE over another column. withCase() writes the CASE; withNullLiteral() writes the NULL
    // literal, the reference spelling that runs no CASE code.
    private static final Pattern NULL_CASE_MARKER = Pattern.compile("#NC(?:\\(([^)#]+)\\))?#");
    private static final String NULL_ROWS_OF_T = """
            x\tv
            1\tnull
            -1\tnull
            null\tnull
            3\tnull
            """;
    // A scalar sub-query whose keyed GROUP BY allocates native memory when its factory is built, so
    // a CASE condition over it that nothing closes leaks that memory.
    private static final String SUB_QUERY_HOLDING_MEMORY = "(SELECT k FROM (SELECT x k, count() c FROM t) ORDER BY k LIMIT 1)";

    @Test
    public void testAllNullCaseBindVariableAsOperand() throws Exception {
        // The parent's other operand is a bind variable, bound to a value and then to NULL.
        assertMemoryLeak(() -> {
            createAllNullCaseTable();
            final String template = "SELECT x, #NC# + $1 a, $1 - #NC# b, #NC# = $1 c FROM t";
            final String added = withCase("SELECT x, #NC# + $1 v FROM t");
            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            assertAsNullLiteral(template);
            assertQuery(added).noLeakCheck().expectSize().returns(NULL_ROWS_OF_T);

            bindVariableService.clear();
            bindVariableService.setInt(0, Numbers.INT_NULL);
            assertAsNullLiteral(template);
            assertQuery(added).noLeakCheck().expectSize().returns(NULL_ROWS_OF_T);
        });
    }

    @Test
    public void testAllNullCaseBindVariableInCondition() throws Exception {
        // The CASE frees its condition, the bind variable included, when it folds; a new bind value
        // for the compiled query still gives NULL rows.
        assertMemoryLeak(() -> {
            createAllNullCaseTable();
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok("$1 = 0", NULL_ROWS_OF_T, binds -> binds.setInt(0, 0)));
            cases.add(BindVarTuple.ok("$1 = 5", NULL_ROWS_OF_T, binds -> binds.setInt(0, 5)));
            assertQuery("SELECT x, (CASE WHEN x > $1 THEN NULL END)::int v FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .assertBinds(cases);
        });
    }

    @Test
    public void testAllNullCaseCastToEveryType() throws Exception {
        // (CASE ... END)::T is the follow-up the NULL-column hint suggests. The cast binds the NULL
        // literal's cast and yields the typed NULL that NULL::T yields, for every T, INTERVAL included.
        // The typed spelling CASE WHEN ... THEN NULL::T END runs the typed CASE over the typed NULL
        // constant and gives the same values; no typed CASE of INTERVAL exists.
        assertMemoryLeak(() -> {
            createAllNullCaseTable();
            final String[] types = {
                    "boolean", "byte", "short", "char", "int", "long", "float4", "float", "double", "date",
                    "timestamp", "timestamp_ns", "string", "varchar", "symbol", "uuid", "ipv4", "long256",
                    "binary", "interval", "double[]", "double[][]", "decimal(2,0)", "decimal(4,0)",
                    "decimal(9,0)", "decimal(18,3)", "decimal(38,0)", "decimal(76,0)"
            };
            for (String type : types) {
                final String template = "SELECT x, #NC#::" + type + " v FROM t";
                assertAsNullLiteral(template);
                if (!"interval".equals(type)) {
                    assertSameResult("SELECT x, CASE WHEN x > 0 THEN NULL::" + type + " END v FROM t", withCase(template), false);
                }
            }
            // cast(... AS float) is FLOAT, while ::float is PostgreSQL's double precision
            final String[] castTypes = {"float", "geohash(1c)", "geohash(2c)", "geohash(5c)", "geohash(8c)"};
            for (String type : castTypes) {
                final String template = "SELECT x, cast(#NC# AS " + type + ") v FROM t";
                assertAsNullLiteral(template);
                assertSameResult("SELECT x, CASE WHEN x > 0 THEN cast(NULL AS " + type + ") END v FROM t", withCase(template), false);
            }
            // BOOLEAN NULL is false, SHORT NULL is 0, CHAR NULL is empty
            assertQuery(withCase("SELECT x, #NC#::boolean a, #NC#::short b, #NC#::char c, #NC#::int d, #NC#::string e FROM t"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ta\tb\tc\td\te
                            1\tfalse\t0\t\tnull\t
                            -1\tfalse\t0\t\tnull\t
                            null\tfalse\t0\t\tnull\t
                            3\tfalse\t0\t\tnull\t
                            """);
            assertTypedRows(
                    withCase("SELECT x, #NC#::interval v FROM t"),
                    """
                            x:INT\tv:INTERVAL
                            1\t
                            -1\t
                            null\t
                            3\t
                            """
            );
        });
    }

    @Test
    public void testAllNullCaseComparedWithEveryColumnType() throws Exception {
        // Each column type resolves = to its own function, each with its own constant-NULL branch.
        // The CASE takes the literal's branch in each: NULL = NULL is true in QuestDB.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ct (
                      k INT, c_char CHAR, c_uuid UUID, c_ipv4 IPv4, c_long256 LONG256, c_geohash GEOHASH(5c),
                      c_decimal DECIMAL(18,3), c_varchar VARCHAR, c_string STRING, c_long LONG, c_double DOUBLE,
                      c_float FLOAT, c_date DATE, c_timestamp TIMESTAMP
                    )""");
            execute("""
                    INSERT INTO ct VALUES
                      (1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                      (2, 'a', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '1.2.3.4', 0x01, #u33d8, 1.5::decimal(18,3),
                       'v', 's', 7, 1.5, 2.5, '2026-04-01T00:00:00.000Z', '2026-04-01T00:00:00.000000Z')""");
            final String[] columns = {
                    "c_char", "c_uuid", "c_ipv4", "c_long256", "c_geohash", "c_decimal", "c_varchar", "c_string",
                    "c_long", "c_double", "c_float", "c_date", "c_timestamp"
            };
            for (String column : columns) {
                final String template = "SELECT k, #NC(k)# = " + column + " a, " + column + " = #NC(k)# b, #NC(k)# != " + column + " d FROM ct";
                assertAsNullLiteral(template);
                // CHAR has no NULL value distinct from the empty char, so it answers as the literal does
                if (!"c_char".equals(column)) {
                    assertQuery(withCase(template))
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    k\ta\tb\td
                                    1\ttrue\ttrue\tfalse
                                    2\tfalse\tfalse\ttrue
                                    """);
                }
            }
        });
    }

    @Test
    public void testAllNullCaseComparedWithNonNullableTypes() throws Exception {
        // BOOLEAN, BYTE and SHORT have no NULL value, so their = answers false for a NULL operand. The
        // CASE answers as the NULL literal does, and as the same CASE read through a sub-query column
        // does. The typed spelling NULL::short = 0::short is true instead: SHORT NULL is 0.
        assertMemoryLeak(() -> {
            createAllNullCaseTable();
            final String template = "SELECT x, #NC# = 0::short a, #NC# = 0::byte b, #NC# = false c FROM t";
            assertAsNullLiteral(template);
            assertSameResult(
                    withCase("SELECT x, v = 0::short a, v = 0::byte b, v = false c FROM (SELECT x, #NC# v FROM t)"),
                    withCase(template),
                    true
            );
            assertQuery(withCase(template))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ta\tb\tc
                            1\tfalse\tfalse\tfalse
                            -1\tfalse\tfalse\tfalse
                            null\tfalse\tfalse\tfalse
                            3\tfalse\tfalse\tfalse
                            """);
        });
    }

    @Test
    public void testAllNullCaseConditionErrors() throws Exception {
        // The CASE is NULL whatever its conditions say, so it never evaluates them: a scalar sub-query
        // that returns several rows and a per-row conversion failure raise nothing, as NULL + (CASE
        // ... END) raises nothing for the operand it never reads. The typed spelling, whose THEN value
        // is not of the NULL type, evaluates its condition and raises both errors.
        assertMemoryLeak(() -> {
            createAllNullCaseTable();
            assertQuery("SELECT x, (CASE WHEN x = (SELECT x FROM t) THEN NULL END)::int v FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns(NULL_ROWS_OF_T);
            assertQuery("SELECT x, (CASE WHEN ts = sym::string THEN NULL END)::int v FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns(NULL_ROWS_OF_T);
            assertQuery("SELECT x, CASE WHEN x = (SELECT x FROM t) THEN NULL::int END v FROM t")
                    .noLeakCheck()
                    .fails(25, "scalar sub-query returned more than one row");
            assertQuery("SELECT x, CASE WHEN ts = sym::string THEN NULL::int END v FROM t")
                    .noLeakCheck()
                    .failsWith("inconvertible value: `A` [STRING -> TIMESTAMP");
            // A condition that fails to compile fails before the CASE exists, with either spelling.
            assertQuery("SELECT x, (CASE WHEN ts = 'garbage' THEN NULL END)::int v FROM t")
                    .noLeakCheck()
                    .failsWith("inconvertible value: `garbage` [STRING -> TIMESTAMP");
            assertQuery("SELECT x, CASE WHEN ts = 'garbage' THEN NULL::int END v FROM t")
                    .noLeakCheck()
                    .failsWith("inconvertible value: `garbage` [STRING -> TIMESTAMP");
        });
    }

    @Test
    public void testAllNullCaseFreesItsArguments() throws Exception {
        // The CASE frees its conditions when it folds, here a condition holding native memory. Before
        // the fold, coalesce(), greatest() and a simple CASE value replaced a NULL-typed argument with
        // a typed NULL and dropped the CASE unclosed. Parents whose constant-NULL branch drops their
        // OTHER operand (=, substring(), l2price(), IN over a NULL-typed sub-query) leak that operand
        // with the NULL literal as well, so they stay out of this test: see the pre-existing bug
        // "Constant-NULL shortcuts in function factories drop an operand without closing it".
        assertMemoryLeak(() -> {
            createAllNullCaseTable();
            final String held = "(CASE WHEN x = " + SUB_QUERY_HOLDING_MEMORY + " THEN NULL END)";
            final String[][] referenceAndActual = {
                    {"SELECT x, NULL v FROM t", "SELECT x, " + held + " v FROM t"},
                    {"SELECT x, NULL::int v FROM t", "SELECT x, " + held + "::int v FROM t"},
                    {"SELECT x, coalesce(NULL, 7) v FROM t", "SELECT x, coalesce(" + held + ", 7) v FROM t"},
                    {"SELECT x, greatest(NULL) v FROM t", "SELECT x, greatest(" + held + ") v FROM t"},
                    {"SELECT x, CASE x WHEN 1 THEN NULL ELSE 5 END v FROM t", "SELECT x, CASE x WHEN 1 THEN " + held + " ELSE 5 END v FROM t"},
                    {"SELECT x, CASE WHEN x > 1 THEN NULL ELSE 5 END v FROM t", "SELECT x, CASE WHEN x > 1 THEN " + held + " ELSE 5 END v FROM t"}
            };
            for (String[] pair : referenceAndActual) {
                // compiled and run twice
                assertSameResult(pair[0], pair[1], true);
                assertSameResult(pair[0], pair[1], true);
            }
        });
    }

    @Test
    public void testAllNullCaseInFilters() throws Exception {
        // Several page frames, so the parallel filter and GROUP BY split the scan into tasks: that is
        // where reading the CASE surfaced as "unexpected filter error" and "unexpected reduce error".
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertMemoryLeak(() -> {
            final String[] filters = {"#NC# = 1", "#NC# IS NULL", "#NC# = NULL", "sym = #NC#", "x > 0 AND #NC# IS NULL"};
            final String[] groupBys = {
                    "SELECT #NC#::int k, sum(#NC#::double) s, count() c FROM f",
                    "SELECT sym, #NC#::int k, sum(#NC#::double) s, count() c FROM f ORDER BY sym",
                    "SELECT ts, #NC#::int k, sum(#NC#::double) s, count() c FROM f SAMPLE BY 1h"
            };
            for (String walMode : new String[]{"WAL", "BYPASS WAL"}) {
                for (String index : new String[]{"", " INDEX"}) {
                    execute("CREATE TABLE f (ts TIMESTAMP, sym SYMBOL" + index + ", x INT) TIMESTAMP(ts) PARTITION BY HOUR " + walMode);
                    // 1_000 rows over 3 hours; sym is NULL where x % 3 = 2, x is NULL where x % 7 = 0
                    execute("""
                            INSERT INTO f
                            SELECT (x * 10_000_000)::timestamp, CASE WHEN x % 3 = 0 THEN 'sa' WHEN x % 3 = 1 THEN 'sb' END,
                              CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 5)::int - 2 END
                            FROM long_sequence(1_000)""");
                    drainWalQueue();
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        for (boolean isParallel : new boolean[]{true, false}) {
                            sqlExecutionContext.setJitMode(jitMode);
                            sqlExecutionContext.setParallelFilterEnabled(isParallel);
                            sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                            for (String filter : filters) {
                                assertAsNullLiteral("SELECT ts, sym, x FROM f WHERE " + filter);
                            }
                            assertCount(0, withCase("SELECT count() FROM f WHERE #NC# = 1"));
                            assertCount(1_000, withCase("SELECT count() FROM f WHERE #NC# IS NULL"));
                            assertCount(1_000, withCase("SELECT count() FROM f WHERE #NC# = NULL"));
                            assertCount(333, withCase("SELECT count() FROM f WHERE sym = #NC#"));
                            assertSameResult("SELECT count() FROM f WHERE x > 0", withCase("SELECT count() FROM f WHERE x > 0 AND #NC# IS NULL"), true);
                            for (String groupBy : groupBys) {
                                assertAsNullLiteral(groupBy);
                            }
                        }
                    }
                    execute("DROP TABLE f");
                }
            }
        });
    }

    @Test
    public void testAllNullCaseInJoinConditions() throws Exception {
        // In a join condition the folded CASE is a constant: RIGHT and FULL JOIN take their
        // constant-filter branches and WINDOW JOIN its no-match branch, which the CASE never reached
        // before the fold. The ON condition is never true (PostgreSQL and DuckDB agree), so every row
        // stays unmatched.
        assertMemoryLeak(() -> {
            createAllNullCaseTable();
            final String rightJoin = "SELECT * FROM (SELECT a.x, b.x bx FROM t a RIGHT JOIN t b ON a.x = b.x AND #NC(a.x)# = 1) ORDER BY x, bx";
            assertAsNullLiteral(rightJoin);
            assertQuery(withCase(rightJoin))
                    .noLeakCheck()
                    .returns("""
                            x\tbx
                            null\tnull
                            null\t-1
                            null\t1
                            null\t3
                            """);
            final String fullJoin = "SELECT * FROM (SELECT a.x, b.x bx FROM t a FULL JOIN t b ON a.x = b.x AND #NC(a.x)# = 1) ORDER BY x, bx";
            assertAsNullLiteral(fullJoin);
            assertQuery(withCase(fullJoin))
                    .noLeakCheck()
                    .returns("""
                            x\tbx
                            null\tnull
                            null\tnull
                            null\t-1
                            null\t1
                            null\t3
                            -1\tnull
                            1\tnull
                            3\tnull
                            """);
            // a condition that is true on every row keeps the rows the join gives without it
            final String[] joins = {
                    "SELECT a.x, b.x bx FROM t a CROSS JOIN t b",
                    "SELECT a.x, b.x bx FROM t a LT JOIN t b ON (sym)",
                    "SELECT a.x, b.x bx FROM t a SPLICE JOIN t b ON (sym)"
            };
            for (String join : joins) {
                assertAsNullLiteral(join + " WHERE #NC(b.x)# IS NULL");
                assertSameResult(join, withCase(join + " WHERE #NC(b.x)# IS NULL"), true);
            }
            final String horizonJoin = "SELECT a.sym, count() c FROM t a HORIZON JOIN t b ON (sym) LIST (0s) AS h";
            assertAsNullLiteral(horizonJoin + " WHERE #NC(a.x)# IS NULL ORDER BY a.sym");
            assertSameResult(horizonJoin + " ORDER BY a.sym", withCase(horizonJoin + " WHERE #NC(a.x)# IS NULL ORDER BY a.sym"), true);

            // WINDOW JOIN over a native and then a parquet master partition
            execute("CREATE TABLE m (ts TIMESTAMP, sym SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO m VALUES
                      ('2026-04-01T00:10:00.000000Z', 'A', 10),
                      ('2026-04-01T01:10:00.000000Z', 'B', 20),
                      ('2026-04-02T00:10:00.000000Z', 'A', 30)""");
            final String windowJoin = "SELECT m.ts, m.sym, sum(p.x) s, count(p.x) c FROM m WINDOW JOIN t p ON (%s) RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW";
            for (int i = 0; i < 2; i++) {
                if (i == 1) {
                    // only a partition that is not the last one converts
                    execute("ALTER TABLE m CONVERT PARTITION TO PARQUET WHERE ts = '2026-04-01'");
                }
                final String template = String.format(windowJoin, "m.sym = p.sym AND #NC(p.x)# = 1");
                assertAsNullLiteral(template);
                assertSameResult(String.format(windowJoin, "0 = 1"), withCase(template), true);
            }
        });
    }

    @Test
    public void testAllNullCaseInQueryContexts() throws Exception {
        assertMemoryLeak(() -> {
            createAllNullCaseTable();
            final String[] templates = {
                    // sub-query and CTE
                    "SELECT x, v FROM (SELECT x, #NC#::int v FROM t) WHERE x > 0",
                    "WITH c AS (SELECT x, #NC#::int v FROM t) SELECT x, v FROM c",
                    // joins
                    "SELECT a.x, b.x bx FROM t a JOIN t b ON a.x = b.x WHERE #NC(a.x)# = b.x",
                    "SELECT a.x, b.x bx FROM t a LEFT JOIN t b ON a.x = b.x AND #NC(a.x)# = 1",
                    "SELECT a.x, b.x bx FROM t a LEFT JOIN t b ON a.x = b.x AND #NC(b.x)# = 1",
                    "SELECT a.x, b.x bx FROM t a LEFT JOIN t b ON a.x = b.x AND #NC(b.x)# IS NULL",
                    "SELECT a.x, b.x bx FROM t a ASOF JOIN t b ON (sym) WHERE #NC(b.x)# IS NULL",
                    // GROUP BY keys and aggregates
                    "SELECT #NC# k, count() c FROM t",
                    "SELECT #NC#::int k, count() c FROM t",
                    "SELECT sym, #NC# k, count() c FROM t ORDER BY sym",
                    "SELECT count(#NC#) a, sum(#NC#) b, max(#NC#) c, sum(#NC#::double) d FROM t",
                    // SAMPLE BY
                    "SELECT ts, #NC#::int k, count() c FROM t SAMPLE BY 1h",
                    "SELECT ts, #NC#::int k, count() c FROM t SAMPLE BY 30m FILL(NULL)",
                    // LATEST ON
                    "SELECT ts, sym, #NC#::int k FROM t LATEST ON ts PARTITION BY sym",
                    // window functions
                    "SELECT x, sum(#NC#::double) OVER () s FROM t",
                    "SELECT x, sum(#NC#::double) OVER (PARTITION BY sym ORDER BY ts) s FROM t",
                    "SELECT x, sum(x) OVER (PARTITION BY #NC# ORDER BY ts) s FROM t",
                    // ORDER BY and LIMIT
                    "SELECT x, #NC#::int v FROM t ORDER BY #NC#::int, x LIMIT 2",
                    "SELECT x, #NC#::int v FROM t ORDER BY #NC#::int, x LIMIT -2",
                    // set operations
                    "SELECT #NC# v FROM t UNION ALL SELECT 1 v FROM t",
                    "SELECT #NC# v FROM t UNION SELECT 1 v FROM t",
                    "SELECT #NC#::int v FROM t EXCEPT SELECT 1 v FROM t",
                    "SELECT #NC#::int v FROM t INTERSECT SELECT NULL::int v FROM t"
            };
            for (String template : templates) {
                assertAsNullLiteral(template);
            }
            assertQuery(withCase("SELECT a.x, b.x bx FROM t a LEFT JOIN t b ON a.x = b.x AND #NC(a.x)# = 1"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x\tbx
                            1\tnull
                            -1\tnull
                            null\tnull
                            3\tnull
                            """);
            // the key reads x, so it stays a key though it folds to NULL: one group of the whole table, no group
            // over no rows
            assertQuery(withCase("SELECT #NC#::int k, count() c FROM t"))
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [null AS k]
                                  values: [count() AS c]
                            """)
                    .withPlan("""
                            Async Group By workers: 1
                              keys: [k]
                              keyFunctions: [null]
                              values: [count(*)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """)
                    .returns("""
                            k\tc
                            null\t4
                            """);
            assertQuery(withCase("SELECT #NC# v FROM t UNION ALL SELECT 1 v FROM t"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            v
                            null
                            null
                            null
                            null
                            1
                            1
                            1
                            1
                            """);
        });
    }

    @Test
    public void testAllNullCaseInView() throws Exception {
        // A view stores its SQL and compiles it again on every read.
        assertMemoryLeak(() -> {
            createAllNullCaseTable();
            execute(withCase("CREATE VIEW v AS (SELECT ts, #NC#::int c FROM t)"));
            assertSameResult("SELECT ts, NULL::int c FROM t", "SELECT * FROM v", true);
            assertTypedRows(
                    "SELECT * FROM v",
                    """
                            ts:TIMESTAMP\tc:INT
                            2026-04-01T00:00:00.000000Z\tnull
                            2026-04-01T00:30:00.000000Z\tnull
                            2026-04-01T01:00:00.000000Z\tnull
                            2026-04-01T01:30:00.000000Z\tnull
                            """
            );
        });
    }

    @Test
    public void testAllNullCaseMisuse() throws Exception {
        // The CASE keeps the NULL type, so the refusals of an untyped NULL stay, with the literal's
        // message, at the position of the CASE where the literal's points at the NULL.
        assertMemoryLeak(() -> {
            createAllNullCaseTable();
            final String untypedWindowArgument = "window function first_value does not support an untyped NULL argument; cast it to a concrete type, e.g. null::double";
            assertExceptionNoLeakCheck("SELECT x, first_value(NULL) OVER () v FROM t", 10, untypedWindowArgument);
            assertExceptionNoLeakCheck(withCase("SELECT x, first_value(#NC#) OVER () v FROM t"), 10, untypedWindowArgument);
            assertExceptionNoLeakCheck("SELECT x FROM t WHERE NULL", 22, "boolean expression expected");
            assertExceptionNoLeakCheck(withCase("SELECT x FROM t WHERE #NC#"), 23, "boolean expression expected");
        });
    }

    @Test
    public void testAllNullCaseNextToIndexedSymbol() throws Exception {
        // Next to an indexed symbol key the folded CASE is a constant residual filter, which the index
        // scan and LATEST ON either drop or answer with no rows; the CASE never reached those branches
        // before the fold.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ti (ts TIMESTAMP, sym SYMBOL INDEX, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO ti VALUES
                      ('2026-04-01T00:00:00.000000Z', 'A', 1),
                      ('2026-04-01T00:30:00.000000Z', 'B', -1),
                      ('2026-04-01T01:00:00.000000Z', NULL, NULL),
                      ('2026-04-01T01:30:00.000000Z', 'A', 3),
                      ('2026-04-02T00:00:00.000000Z', 'C', 5),
                      ('2026-04-02T00:30:00.000000Z', 'A', -5)""");
            drainWalQueue();
            for (String latestOn : new String[]{"", " LATEST ON ts PARTITION BY sym"}) {
                final String noRows = "SELECT ts, sym, x FROM ti WHERE sym = 'A' AND #NC# = 1" + latestOn;
                assertAsNullLiteral(noRows);
                assertTypedRows(withCase(noRows), "ts:TIMESTAMP\tsym:SYMBOL\tx:INT\n");
                final String keyed = "SELECT ts, sym, x FROM ti WHERE sym = 'A'" + latestOn;
                assertAsNullLiteral("SELECT ts, sym, x FROM ti WHERE sym = 'A' AND #NC# IS NULL" + latestOn);
                assertSameResult(keyed, withCase("SELECT ts, sym, x FROM ti WHERE sym = 'A' AND #NC# IS NULL" + latestOn), true);
                final String excluded = "SELECT ts, sym, x FROM ti WHERE sym != 'B'" + latestOn;
                assertAsNullLiteral("SELECT ts, sym, x FROM ti WHERE sym != 'B' AND #NC# IS NULL" + latestOn);
                assertSameResult(excluded, withCase("SELECT ts, sym, x FROM ti WHERE sym != 'B' AND #NC# IS NULL" + latestOn), true);
            }
        });
    }

    @Test
    public void testAllNullCasePlan() throws Exception {
        // The CASE does not survive into execution: the plan is the NULL literal's.
        assertMemoryLeak(() -> {
            createAllNullCaseTable();
            final String[] templates = {
                    "SELECT ts, #NC# v FROM t",
                    "SELECT ts, #NC#::int v FROM t",
                    "SELECT x FROM t WHERE #NC# = 1",
                    "SELECT x FROM t WHERE #NC# IS NULL"
            };
            for (String template : templates) {
                assertSameResult("EXPLAIN " + withNullLiteral(template), "EXPLAIN " + withCase(template), false);
            }
            assertQuery(withCase(templates[0]))
                    .noLeakCheck()
                    .withBatchPlanContaining("columns: [ts, null AS v]")
                    .assertsPlanContaining("functions: [ts,null]");
            assertQuery(withCase(templates[1]))
                    .noLeakCheck()
                    .withBatchPlanContaining("columns: [ts, null AS v]")
                    .assertsPlanContaining("functions: [ts,null]");
            assertQuery(withCase(templates[2]))
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------
                            | Id | Operation  | Table | Workers |
                            -------------------------------------
                            |  0 | Empty Scan | t     |       1 |
                            -------------------------------------
                            """)
                    .assertsPlan("Empty table\n");
            assertQuery(withCase(templates[3]))
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Filter", "case")
                    .assertsPlanNotContaining("Filter", "case");
        });
    }

    @Test
    public void testAllNullCaseReadByFunctions() throws Exception {
        // Every parent reads the CASE as it reads the NULL literal. Before the fold each one read a
        // function whose getters threw UnsupportedOperationException.
        assertMemoryLeak(() -> {
            createAllNullCaseTable();
            final String projection = """
                    SELECT x,
                      #NC# + 1 a1, 1 - #NC# a2, #NC# * 2.5 a3, #NC# / 2 a4, #NC# % 2 a5, #NC# + x a6, #NC# * x a7,
                      #NC# + 1.5::decimal(18,3) a8,
                      #NC# = 1 b1, #NC# != 1 b2, #NC# < 1 b3, #NC# IS NULL b4, #NC# IS NOT NULL b5, #NC# = NULL b6,
                      #NC# BETWEEN 1 AND 2 b7, #NC# IN ('A', 'B') b8, #NC# IN (SELECT sym FROM t) b9, #NC# = sym b10,
                      sym = #NC# b11,
                      length(#NC#) s1, upper(#NC#) s2, substring(#NC#, 1, 2) s3, concat(#NC#, 'a') s4, #NC# || 'a' s5,
                      coalesce(#NC#, 7) f1, nullif(#NC#, 1) f2, abs(#NC#) f3
                    FROM""";
            assertAsNullLiteral(projection + " t");
            // a CASE nested in the CASE is the same NULL
            assertSameResult(
                    "SELECT x, NULL::int v FROM t",
                    "SELECT x, (CASE WHEN x > 0 THEN CASE WHEN x > 1 THEN NULL END END)::int v FROM t",
                    true
            );
            // NULL + 1 is NULL, length(NULL) is -1, NULL = NULL is true, t has a NULL symbol
            assertQuery(withCase("""
                    SELECT x, #NC# + 1 a, length(#NC#) b, #NC# IS NULL c, #NC# = NULL d, coalesce(#NC#, 7) e,
                      #NC# IN (SELECT sym FROM t) f, #NC# = sym g
                    FROM t"""))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ta\tb\tc\td\te\tf\tg
                            1\tnull\t-1\ttrue\ttrue\t7\ttrue\tfalse
                            -1\tnull\t-1\ttrue\ttrue\t7\ttrue\tfalse
                            null\tnull\t-1\ttrue\ttrue\t7\ttrue\ttrue
                            3\tnull\t-1\ttrue\ttrue\t7\ttrue\tfalse
                            """);

            // the smallest and the largest INT
            execute("CREATE TABLE edges (x INT)");
            execute("INSERT INTO edges VALUES (-2_147_483_647), (2_147_483_647)");
            assertQuery(withCase("SELECT x, #NC# + x a, #NC# * x b FROM edges"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ta\tb
                            -2147483647\tnull\tnull
                            2147483647\tnull\tnull
                            """);

            // an empty table
            execute("CREATE TABLE empty (ts TIMESTAMP, sym SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            assertAsNullLiteral(projection + " empty");
            assertTypedRows(withCase("SELECT x, #NC# + 1 a, length(#NC#) b FROM empty"), "x:INT\ta:INT\tb:INT\n");
        });
    }

    @Test
    public void testAllNullCaseWithConstantConditions() throws Exception {
        // With constant conditions the parent is a constant the compiler folds, so it read the CASE
        // while compiling the query.
        assertMemoryLeak(() -> {
            createAllNullCaseTable();
            assertQuery("SELECT (CASE WHEN true THEN NULL END) + 1 a, (CASE WHEN true THEN NULL END)::int b, length(CASE WHEN 1 = 1 THEN NULL END) c")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tc
                            null\tnull\t-1
                            """);
            final String symbolFilter = "SELECT x FROM t WHERE sym = (CASE WHEN true THEN NULL END)";
            assertSameResult("SELECT x FROM t WHERE sym = NULL", symbolFilter, true);
            assertTypedRows(symbolFilter, "x:INT\nnull\n");
        });
    }

    @Test
    public void testAllNullBranchesCast() throws Exception {
        // a CASE whose every branch is NULL has the NULL type; a cast reads it through a
        // getter, which must return NULL
        assertQuery("""
                SELECT
                    x,
                    (CASE WHEN x > 1 THEN null END)::SYMBOL a,
                    (CASE x WHEN 2 THEN null END)::VARCHAR b,
                    (CASE WHEN x > 1 THEN null ELSE null END)::STRING c,
                    (CASE WHEN x > 1 THEN null END)::INT d,
                    (CASE WHEN x > 1 THEN null END)::LONG e,
                    (CASE WHEN x > 1 THEN null END)::DOUBLE f,
                    (CASE WHEN x > 1 THEN null END)::TIMESTAMP g,
                    (CASE WHEN x > 1 THEN null END)::SYMBOL <= '5' h
                FROM long_sequence(2)
                """)
                .expectSize()
                .returns("""
                        x\ta\tb\tc\td\te\tf\tg\th
                        1\t\t\t\tnull\tnull\tnull\t\tfalse
                        2\t\t\t\tnull\tnull\tnull\t\tfalse
                        """);
    }

    @Test
    public void testAllNullBranchValueClosedTwiceOnError() throws Exception {
        // The SYMBOL branch has no cast to IPv4, so the CASE fails after the cast to the common type
        // closed the all-NULL branch, and FunctionParser closes that branch again.
        assertQuery("""
                SELECT CASE
                    WHEN x > 1 THEN (CASE WHEN trim(v) = 'a' THEN null END)
                    WHEN x > 2 THEN 'a'::SYMBOL
                    WHEN x > 3 THEN 'b'::STRING
                    ELSE '1.1.1.1'::IPv4
                END FROM tab
                """)
                .ddl("CREATE TABLE tab AS (SELECT x, ' a'::VARCHAR v FROM long_sequence(2))")
                .fails(95, "inconvertible types: SYMBOL -> IPv4 [from=SYMBOL, to=IPv4]");
    }

    @Test
    public void testAllNullBranchValueIsClosed() throws Exception {
        // The cast to the common type replaces a branch whose every value is NULL with a NULL
        // constant. The replaced CASE still owns trim(), whose buffers are native memory.
        assertQuery("""
                SELECT
                    x,
                    CASE WHEN x > 1 THEN (CASE WHEN trim(v) = 'a' THEN null END) ELSE 1 END t,
                    CASE WHEN x > 1 THEN 1 ELSE (CASE WHEN trim(v) = 'a' THEN null END) END e,
                    CASE x WHEN 2 THEN (CASE WHEN trim(v) = 'a' THEN null END) ELSE 1 END s,
                    coalesce((CASE WHEN trim(v) = 'a' THEN null END), 1) c
                FROM tab
                """)
                .ddl("CREATE TABLE tab AS (SELECT x, ' a'::VARCHAR v FROM long_sequence(2))")
                .expectSize()
                .returns("""
                        x\tt\te\ts\tc
                        1\t1\tnull\t1\t1
                        2\tnull\t1\tnull\t1
                        """);
    }

    @Test
    public void testBinary() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_bin() a," +
                        " rnd_bin() b," +
                        " rnd_bin() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t00000000 ee 41 1d 15 55 8a 17 fa d8 cc 14 ce f1 59 88 c4
                        00000010 91 3b 72 db f3 04 1b c7 88 de a0 79 3c 77 15 68
                        -352\t00000000 e2 4b b1 3e e3 f1 f1 1e ca 9c 1d 06 ac 37 c8 cd
                        00000010 82 89 2b 4d 5f f6 46 90 c3 b3 59 8e e5 61 2f 64
                        -743\t00000000 14 58 63 b7 c2 9f 29 8e 29 5e 69 c6 eb ea c3 c9
                        00000010 73 93 46 fe c2 d3 68 79 8b 43 1d 57 34 04 23 8d
                        -601\t00000000 ae 7c 9f 77 04 e9 0c ea 4e ea 8b f5 0f 2d b3 14
                        00000010 33 80 c9 eb a3 67 7a 1a 79 e4 35 e4 3a dc 5c 65
                        -398\t00000000 f5 6e 8f 80 e3 54 b8 07 b1 32 57 ff 9a ef 88 cb
                        00000010 4b a1 cf cf 41 7d a6 d1 3e b4 48 d4 41 9d fb 49
                        437\t
                        -231\t00000000 19 ca f2 bf 84 5a 6f 38 35 15 29 83 1f c3 2f ed
                        00000010 b0 ba 08 e0 2c ee 41 de b6 81 df b7 6c 4b fb 2d
                        19\t
                        215\t
                        819\t
                        15\t
                        -307\t00000000 25 07 db 62 44 33 6e 00 8e 93 bd 27 42 f8 25 2a
                        00000010 42 71 a3 7a 58 e5 78 b8 1c d6 fc 7a ac 4c 11 9e
                        -272\t00000000 71 ea 20 7e 43 97 27 1f 5c d9 ee 04 5b 9c 17 f2
                        00000010 8c bf 95 30 57 1d 91 72 30 04 b7 02 cb 03 23 61
                        -559\t00000000 6c 3e 51 d7 eb b1 07 71 32 1f af 40 4e 8c 47 84
                        00000010 e9 c0 55 12 44 dc 4b c0 d9 1c 71 cf 5a 8f 21 06
                        560\t
                        687\t
                        629\t
                        -592\t00000000 7d f4 03 ed c9 2a 4e 91 c5 e4 39 b2 dd 0d a7 bb
                        00000010 d5 71 72 ba 9c ac 89 76 dd e7 1f eb 30 58 15 38
                        -228\t00000000 1c dd fc d2 8e 79 ec 02 b2 31 9c 69 be 74 9a ad
                        00000010 cc cf b8 e4 d1 7a 4f fb 16 fa 19 a2 df 43 81 a2
                        625\t
                        """);
    }

    @Test
    public void testBinaryOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_bin() a," +
                        " rnd_bin() b," +
                        " rnd_bin() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t00000000 ee 41 1d 15 55 8a 17 fa d8 cc 14 ce f1 59 88 c4
                        00000010 91 3b 72 db f3 04 1b c7 88 de a0 79 3c 77 15 68
                        -352\t00000000 e2 4b b1 3e e3 f1 f1 1e ca 9c 1d 06 ac 37 c8 cd
                        00000010 82 89 2b 4d 5f f6 46 90 c3 b3 59 8e e5 61 2f 64
                        -743\t00000000 14 58 63 b7 c2 9f 29 8e 29 5e 69 c6 eb ea c3 c9
                        00000010 73 93 46 fe c2 d3 68 79 8b 43 1d 57 34 04 23 8d
                        -601\t00000000 ae 7c 9f 77 04 e9 0c ea 4e ea 8b f5 0f 2d b3 14
                        00000010 33 80 c9 eb a3 67 7a 1a 79 e4 35 e4 3a dc 5c 65
                        -398\t00000000 f5 6e 8f 80 e3 54 b8 07 b1 32 57 ff 9a ef 88 cb
                        00000010 4b a1 cf cf 41 7d a6 d1 3e b4 48 d4 41 9d fb 49
                        437\t00000000 3b 47 3c e1 72 3b 9d ef c4 4a c9 cf fb 9d 63 ca
                        00000010 94 00 6b dd 18 fe 71 76 bc 45 24 cd 13 00 7c fb
                        -231\t00000000 19 ca f2 bf 84 5a 6f 38 35 15 29 83 1f c3 2f ed
                        00000010 b0 ba 08 e0 2c ee 41 de b6 81 df b7 6c 4b fb 2d
                        19\t00000000 f5 4b ea 01 c9 63 b4 fc 92 60 1f df 41 ec 2c 38
                        00000010 88 88 e7 59 40 10 20 81 c6 3d bc b5 05 2b 73 51
                        215\t00000000 f7 fe 9a 9e 1b fd a9 d7 0e 39 5a 28 ed 97 99 d8
                        00000010 77 33 3f b2 67 da 98 47 47 bf 4f ea 5f 48 ed f6
                        819\t00000000 01 b1 55 38 ad b2 4a 4e 7d 85 f9 39 25 42 67 78
                        00000010 47 b3 80 69 b9 14 d6 fc ee 03 22 81 b8 06 c4 06
                        15\t00000000 44 54 13 3f ff b6 7e cd 04 27 66 94 89 db 3c 1a
                        00000010 23 f3 88 83 73 1c 04 63 f9 ac 3d 61 6b 04 33 2b
                        -307\t00000000 25 07 db 62 44 33 6e 00 8e 93 bd 27 42 f8 25 2a
                        00000010 42 71 a3 7a 58 e5 78 b8 1c d6 fc 7a ac 4c 11 9e
                        -272\t00000000 71 ea 20 7e 43 97 27 1f 5c d9 ee 04 5b 9c 17 f2
                        00000010 8c bf 95 30 57 1d 91 72 30 04 b7 02 cb 03 23 61
                        -559\t00000000 6c 3e 51 d7 eb b1 07 71 32 1f af 40 4e 8c 47 84
                        00000010 e9 c0 55 12 44 dc 4b c0 d9 1c 71 cf 5a 8f 21 06
                        560\t00000000 15 3e 0c 7f 3f 8f e4 b5 ab 34 21 29 23 e8 17 ca
                        00000010 f4 c0 8e e1 15 9c aa 69 48 c3 a0 d6 14 8b 7f 03
                        687\t00000000 75 95 fa 1f 92 24 b1 b8 67 65 08 b7 f8 41 00 33
                        00000010 ac 30 77 91 b2 de 58 45 d0 1b 58 be 33 92 cd 5c
                        629\t00000000 49 10 e7 7c 3f d6 88 3a 93 ef 24 a5 e2 bc 86 f9
                        00000010 92 a3 f1 92 08 f1 96 7f a0 cf 00 74 7c 32 16 38
                        -592\t00000000 7d f4 03 ed c9 2a 4e 91 c5 e4 39 b2 dd 0d a7 bb
                        00000010 d5 71 72 ba 9c ac 89 76 dd e7 1f eb 30 58 15 38
                        -228\t00000000 1c dd fc d2 8e 79 ec 02 b2 31 9c 69 be 74 9a ad
                        00000010 cc cf b8 e4 d1 7a 4f fb 16 fa 19 a2 df 43 81 a2
                        625\t00000000 e4 85 f1 13 06 f2 27 0f 0c ae 8c 49 a1 ce bf 46
                        00000010 36 0d 5b 7f 48 92 ff 37 63 be 5f b7 70 a0 07 8f
                        """);
    }

    @Test
    public void testBindVar() throws Exception {
        assertQuery("""
                select\s
                    a,
                    case
                        when a > 10 then $1
                        else $2
                    end k
                from test""")
                .ddl("create table test as (select cast(x as long) a, timestamp_sequence(0, 1000000) ts from long_sequence(5))")
                .fails(49, "CASE values cannot be bind variables");
    }

    @Test
    public void testBindVarInElse() throws Exception {
        assertQuery("""
                select\s
                    a,
                    case
                        when a > 10 then '>10'
                        else $2
                    end k
                from test""")
                .ddl("create table test as (select cast(x as long) a, timestamp_sequence(0, 1000000) ts from long_sequence(5))")
                .fails(68, "CASE values cannot be bind variables");
    }

    @Test
    public void testBoolean() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_boolean() a," +
                        " rnd_boolean() b," +
                        " rnd_boolean() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\tfalse
                        701\tfalse
                        706\tfalse
                        -714\ttrue
                        116\tfalse
                        67\tfalse
                        207\tfalse
                        -55\tfalse
                        -104\ttrue
                        -127\tfalse
                        790\tfalse
                        881\tfalse
                        -535\tfalse
                        -973\tfalse
                        -463\tfalse
                        -667\ttrue
                        578\tfalse
                        940\tfalse
                        -54\tfalse
                        -393\tfalse
                        """);
    }

    @Test
    public void testBooleanOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_boolean() a," +
                        " rnd_boolean() b," +
                        " rnd_boolean() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\tfalse
                        701\ttrue
                        706\tfalse
                        -714\ttrue
                        116\tfalse
                        67\tfalse
                        207\ttrue
                        -55\tfalse
                        -104\ttrue
                        -127\tfalse
                        790\ttrue
                        881\tfalse
                        -535\tfalse
                        -973\tfalse
                        -463\tfalse
                        -667\ttrue
                        578\ttrue
                        940\ttrue
                        -54\tfalse
                        -393\tfalse
                        """);
    }

    @Test
    public void testByte() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_byte() a," +
                        " rnd_byte() b," +
                        " rnd_byte() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t102
                        701\t0
                        706\t0
                        -714\t55
                        116\t91
                        67\t0
                        207\t0
                        -55\t84
                        -104\t35
                        -127\t56
                        790\t0
                        881\t0
                        -535\t26
                        -973\t34
                        -463\t103
                        -667\t44
                        578\t0
                        940\t0
                        -54\t112
                        -393\t55
                        """);
    }

    @Test
    public void testByteOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_byte() a," +
                        " rnd_byte() b," +
                        " rnd_byte() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t102
                        701\t83
                        706\t84
                        -714\t55
                        116\t91
                        67\t45
                        207\t60
                        -55\t84
                        -104\t35
                        -127\t56
                        790\t32
                        881\t24
                        -535\t26
                        -973\t34
                        -463\t103
                        -667\t44
                        578\t28
                        940\t43
                        -54\t112
                        -393\t55
                        """);
    }

    @Test
    public void testByteToVarcharCast() throws Exception {
        execute(
                "create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_varchar() a," +
                        " rnd_varchar() b," +
                        " rnd_varchar() c" +
                        " from long_sequence(5)" +
                        ")"
        );
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else 3::byte\
                    end\s
                from tanc""")
                .fails(104, "inconvertible types: BYTE -> VARCHAR [from=BYTE, to=VARCHAR]");
    }

    @Test
    public void testCaseEmptyOperand() throws Exception {
        // an empty bracket after CASE is an operand that delivers no value
        assertQuery("select case () when 1 then 2 end from long_sequence(1)")
                .fails(15, "missing arguments");
        assertQuery("select 10 - case () when 1 then 2 end from long_sequence(1)")
                .fails(20, "missing arguments");
        assertQuery("select case ( ) when true then 2 end from long_sequence(1)")
                .fails(16, "missing arguments");
    }

    @Test
    public void testCaseErrors() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select case from long_sequence(1)")
                    .noLeakCheck()
                    .fails(17, "'when' expected");
            assertQuery("select case end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(12, "'when' expected");
            assertQuery("select case x end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(14, "'when' expected");
            assertQuery("select case 1 end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(14, "'when' expected");
            assertQuery("select case false end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(18, "'when' expected");
            assertQuery("select case x/2 end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(16, "'when' expected");
            assertQuery("select case x/2 z end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(16, "'when' expected");
            assertQuery("select case 1+5 end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(16, "'when' expected");
            assertQuery("select case rnd_double() end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(25, "'when' expected");
            assertQuery("select case x else 2 end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(14, "'when' expected");
            assertQuery("select case x when else 2 end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(19, "missing arguments");
            assertQuery("select case x when 1 end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(21, "'then' expected");
            assertQuery("select case x when 1 else 2 end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(21, "'then' expected");
            assertQuery("select case x when 1 then else 2 end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(26, "missing arguments");
            assertQuery("select case x when 1 then 1 else else end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(33, "missing arguments");
            assertQuery("select case x when 1 then 1 when else 2 end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(33, "missing arguments");
            assertQuery("select case x when 1 then 1 when 2 else 2 end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(35, "'then' expected");
            assertQuery("select case when end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(17, "missing arguments");
            assertQuery("select case when then else end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(17, "missing arguments");
            assertQuery("select case when else end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(17, "missing arguments");
            assertQuery("select case when x end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(19, "'then' expected");
            assertQuery("select case when x else end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(19, "'then' expected");
            assertQuery("select case when x else 2 end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(19, "'then' expected");
            assertQuery("select case when x then end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(24, "missing arguments");
            assertQuery("select case when x then else end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(24, "missing arguments");
            assertQuery("select case when x then x else end from long_sequence(1)")
                    .noLeakCheck()
                    .fails(31, "missing arguments");
        });
    }

    @Test
    public void testCaseMalformedKeywordOrder() throws Exception {
        // these ran before: ELSE 2 THEN 'two' as WHEN 2, and WHEN 20 END as ELSE 20
        assertQuery("select x, case x when 1 then 'one' else 2 then 'two' end from long_sequence(3)")
                .fails(42, "'end' expected");
        assertQuery("select x, case when x > 2 then 10 when 20 end from long_sequence(3)")
                .fails(42, "'then' expected");
    }

    @Test
    public void testCaseMissingEnd() throws Exception {
        assertQuery("select case when x > 1 then 'a' from long_sequence(1)")
                .fails(32, "'when', 'else' or 'end' expected");
        assertQuery("select case when x > 1 then 'a' else 'b' from long_sequence(1)")
                .fails(41, "'end' expected");
        assertQuery("select case when x > 1 from long_sequence(1)")
                .fails(23, "'then' expected");
        assertQuery("select case x when 1 then 'a' end k, case x when 2 then 'b' k from long_sequence(1)")
                .fails(60, "'when', 'else' or 'end' expected");
    }

    @Test
    public void testCaseWithNoElseInSelectClause() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select case x when 1 then 0 end c from long_sequence(3)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("c\n0\nnull\nnull\n");
            assertQuery("select case x when -1 then 0 end c from long_sequence(3)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("c\nnull\nnull\nnull\n");
            assertQuery("select case when x<5 then 0 end c from long_sequence(3)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("c\n0\n0\n0\n");
            assertQuery("select case when x<2 then 0 end c from long_sequence(3)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("c\n0\nnull\nnull\n");
            assertQuery("select case when true then 1 end c")
                    .noLeakCheck()
                    .expectSize()
                    .returns("c\n1\n");
            assertQuery("select case when false then 2 end c")
                    .noLeakCheck()
                    .expectSize()
                    .returns("c\nnull\n");
        });
    }

    @Test
    public void testCaseWithNoElseInWhereClause() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select x from long_sequence(3) where case x when 1 then 0 end")
                    .fails(37, "boolean expression expected");

            assertQuery("select x from long_sequence(3) where case when x<2 then true end")
                    .noLeakCheck()
                    .returns("x\n1\n");
            assertQuery("select x from long_sequence(3) where case when x<3 then true else false end")
                    .noLeakCheck()
                    .returns("x\n1\n2\n");
            assertQuery("select x from long_sequence(3) where case when x<2 then true when x<3 then false end")
                    .noLeakCheck()
                    .returns("x\n1\n");
            assertQuery("select x from long_sequence(3) where case when false then true end")
                    .noLeakCheck()
                    .returns("x\n");
        });
    }

    @Test
    public void testCastWithMultiWordTypeInBranches() throws Exception {
        assertQuery("""
                SELECT
                    x,
                    CASE WHEN x > 1 THEN cast(x AS double precision) END a,
                    CASE WHEN cast(x AS double precision) > 1 THEN 'big' ELSE 'small' END b,
                    CASE WHEN x > 1 THEN cast('2021-12-31T15:15:51.663Z' AS timestamp with time zone) END c,
                    CASE WHEN x > 1 THEN '2021-12-31T15:15:51.663Z'::timestamp with time zone END d
                FROM long_sequence(2)
                """)
                .expectSize()
                .returns("""
                        x\ta\tb\tc\td
                        1\tnull\tsmall\t\t
                        2\t2.0\tbig\t2021-12-31T15:15:51.663000Z\t2021-12-31T15:15:51.663000Z
                        """);
    }

    @Test
    public void testChar() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_char() a," +
                        " rnd_char() b," +
                        " rnd_char() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\tT
                        701\t
                        706\t
                        -714\tE
                        116\tG
                        67\t
                        207\t
                        -55\tP
                        -104\tF
                        -127\tE
                        790\t
                        881\t
                        -535\tP
                        -973\tS
                        -463\tU
                        -667\tH
                        578\t
                        940\t
                        -54\tJ
                        -393\tJ
                        """);
    }

    @Test
    public void testCharAndSymbolBranchesInEitherOrder() throws Exception {
        // CHAR and SYMBOL branches give a STRING result in both orders
        assertQuery("""
                SELECT k,
                    CASE WHEN k < 1 THEN ch ELSE sym_ip END a,
                    CASE WHEN k < 1 THEN sym_ip ELSE ch END b
                FROM t""")
                .ddl(
                        "CREATE TABLE t (k INT, ch CHAR, sym_ip SYMBOL)",
                        "INSERT INTO t VALUES (0, 'a', '9.9.9.9'), (1, 'b', null), (2, 'c', '8.8.8.8')"
                )
                .expectSize()
                .returns("""
                        k\ta\tb
                        0\ta\t9.9.9.9
                        1\t\tb
                        2\t8.8.8.8\tc
                        """);
    }

    @Test
    public void testCharOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_char() a," +
                        " rnd_char() b," +
                        " rnd_char() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\tT
                        701\tW
                        706\tX
                        -714\tE
                        116\tG
                        67\tX
                        207\tT
                        -55\tP
                        -104\tF
                        -127\tE
                        790\tB
                        881\tW
                        -535\tP
                        -973\tS
                        -463\tU
                        -667\tH
                        578\tQ
                        940\tO
                        -54\tJ
                        -393\tJ
                        """);
    }

    @Test
    public void testCharOrSymbolBeforeUuidOrIPv4() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, 'a'::char c, 'abc' s, 'abc'::symbol sym, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid u, '1.2.3.4'::ipv4 ip
                        FROM long_sequence(1)
                    )""");
            assertQuery("SELECT CASE WHEN x > 0 THEN c WHEN x > 1 THEN s ELSE u END FROM t")
                    .noLeakCheck()
                    .fails(28, "inconvertible types: CHAR -> UUID [from=CHAR, to=UUID]");
            assertQuery("SELECT CASE WHEN x > 0 THEN sym WHEN x > 1 THEN s ELSE ip END FROM t")
                    .noLeakCheck()
                    .fails(28, "inconvertible types: SYMBOL -> IPv4 [from=SYMBOL, to=IPv4]");
        });
    }

    @Test
    public void testCharOrSymbolBranchWithIPv4OrUuidResult() throws Exception {
        // a STRING branch takes the result type of a CHAR or SYMBOL branch to IPv4 or UUID, which
        // the CHAR or SYMBOL branch cannot be read as: the query fails to compile in any order,
        // and an explicit cast of the CHAR or SYMBOL branch makes it work
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, ch CHAR, sym_ip SYMBOL, sym_uid SYMBOL, ip IPv4, uid UUID)");
            execute("""
                    INSERT INTO t VALUES
                        (0, 'a', '9.9.9.9', '11111111-1111-1111-1111-111111111111', '1.2.3.4', '22222222-2222-2222-2222-222222222222'),
                        (1, 'b', null, null, null, null),
                        (2, 'c', '8.8.8.8', '33333333-3333-3333-3333-333333333333', '4.3.2.1', '44444444-4444-4444-4444-444444444444')
                    """);
            assertQuery("SELECT CASE WHEN k < 1 THEN sym_ip WHEN k < 2 THEN '5.6.7.8' ELSE ip END FROM t")
                    .noLeakCheck()
                    .fails(28, "inconvertible types: SYMBOL -> IPv4 [from=SYMBOL, to=IPv4]");
            assertQuery("SELECT CASE WHEN k < 1 THEN ch WHEN k < 2 THEN sym_ip ELSE ip END FROM t")
                    .noLeakCheck()
                    .fails(28, "inconvertible types: CHAR -> IPv4 [from=CHAR, to=IPv4]");
            assertQuery("SELECT CASE WHEN k < 1 THEN sym_ip WHEN k < 2 THEN ch ELSE ip END FROM t")
                    .noLeakCheck()
                    .fails(28, "inconvertible types: SYMBOL -> IPv4 [from=SYMBOL, to=IPv4]");
            assertQuery("SELECT CASE WHEN k < 1 THEN ch WHEN k < 2 THEN '55555555-5555-5555-5555-555555555555' ELSE uid END FROM t")
                    .noLeakCheck()
                    .fails(28, "inconvertible types: CHAR -> UUID [from=CHAR, to=UUID]");
            assertQuery("SELECT CASE WHEN k < 1 THEN sym_uid WHEN k < 2 THEN '55555555-5555-5555-5555-555555555555' ELSE uid END FROM t")
                    .noLeakCheck()
                    .fails(28, "inconvertible types: SYMBOL -> UUID [from=SYMBOL, to=UUID]");
            assertQuery("""
                    SELECT k,
                        CASE WHEN k < 1 THEN sym_ip::IPv4 WHEN k < 2 THEN '5.6.7.8' ELSE ip END a,
                        CASE WHEN k < 1 THEN ch::IPv4 WHEN k < 2 THEN '5.6.7.8' ELSE ip END b,
                        CASE WHEN k < 1 THEN sym_uid::UUID WHEN k < 2 THEN '55555555-5555-5555-5555-555555555555' ELSE uid END c,
                        CASE WHEN k < 1 THEN ch::UUID WHEN k < 2 THEN '55555555-5555-5555-5555-555555555555' ELSE uid END d
                    FROM t""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\ta\tb\tc\td
                            0\t9.9.9.9\t\t11111111-1111-1111-1111-111111111111\t
                            1\t5.6.7.8\t5.6.7.8\t55555555-5555-5555-5555-555555555555\t55555555-5555-5555-5555-555555555555
                            2\t4.3.2.1\t4.3.2.1\t44444444-4444-4444-4444-444444444444\t44444444-4444-4444-4444-444444444444
                            """);
        });
    }

    @Test
    public void testCharToVarcharCast() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else 'f'::char\
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_varchar() a," +
                        " rnd_varchar() b," +
                        " rnd_varchar() c" +
                        " from long_sequence(5)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t&BT+
                        363\tf
                        367\tf
                        895\tf
                        -6\t1W씌䒙\uD8F2\uDE8E>
                        """);
    }

    @Test
    public void testCommonTypeErrorPointsAtFirstInconvertibleValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (b BOOLEAN, c CHAR, s SYMBOL, ip IPv4, u UUID)");
            execute("""
                    INSERT INTO t VALUES
                        (true, 'x', 'sym', '1.2.3.4', '11111111-1111-1111-1111-111111111111'),
                        (false, 'y', 'abc', '1.2.3.4', '11111111-1111-1111-1111-111111111111')
                    """);
            assertQuery("SELECT CASE WHEN b THEN c WHEN NOT b THEN s ELSE ip END r FROM t")
                    .noLeakCheck()
                    .fails(24, "inconvertible types: CHAR -> IPv4 [from=CHAR, to=IPv4]");
            assertQuery("SELECT CASE WHEN b THEN s WHEN NOT b THEN c ELSE ip END r FROM t")
                    .noLeakCheck()
                    .fails(24, "inconvertible types: SYMBOL -> IPv4 [from=SYMBOL, to=IPv4]");
            assertQuery("SELECT CASE WHEN b THEN c WHEN NOT b THEN s ELSE u END r FROM t")
                    .noLeakCheck()
                    .fails(24, "inconvertible types: CHAR -> UUID [from=CHAR, to=UUID]");
            assertQuery("SELECT CASE WHEN b THEN s WHEN NOT b THEN c ELSE u END r FROM t")
                    .noLeakCheck()
                    .fails(24, "inconvertible types: SYMBOL -> UUID [from=SYMBOL, to=UUID]");
            assertQuery("SELECT CASE WHEN b THEN c ELSE s END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            r
                            x
                            abc
                            """);
            assertQuery("SELECT CASE WHEN b THEN s ELSE c END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            r
                            sym
                            y
                            """);
        });
    }

    @Test
    public void testDate() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_date() a," +
                        " rnd_date() b," +
                        " rnd_date() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t1970-01-01T02:29:52.366Z
                        701\t
                        706\t
                        -714\t1970-01-01T01:29:21.807Z
                        116\t1970-01-01T00:07:58.011Z
                        67\t
                        207\t
                        -55\t1970-01-01T01:19:45.212Z
                        -104\t1970-01-01T01:06:13.663Z
                        -127\t1970-01-01T01:59:29.860Z
                        790\t
                        881\t
                        -535\t1970-01-01T01:35:56.830Z
                        -973\t1970-01-01T00:16:27.550Z
                        -463\t1970-01-01T01:14:59.209Z
                        -667\t1970-01-01T00:32:33.360Z
                        578\t
                        940\t
                        -54\t1970-01-01T02:29:09.756Z
                        -393\t1970-01-01T02:34:54.347Z
                        """);
    }

    @Test
    public void testDateOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_date() a," +
                        " rnd_date() b," +
                        " rnd_date() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t1970-01-01T02:29:52.366Z
                        701\t1970-01-01T02:14:51.881Z
                        706\t1970-01-01T00:01:52.276Z
                        -714\t1970-01-01T01:29:21.807Z
                        116\t1970-01-01T00:07:58.011Z
                        67\t1970-01-01T02:04:33.051Z
                        207\t1970-01-01T00:04:23.904Z
                        -55\t1970-01-01T01:19:45.212Z
                        -104\t1970-01-01T01:06:13.663Z
                        -127\t1970-01-01T01:59:29.860Z
                        790\t1970-01-01T01:46:42.508Z
                        881\t1970-01-01T02:35:38.504Z
                        -535\t1970-01-01T01:35:56.830Z
                        -973\t1970-01-01T00:16:27.550Z
                        -463\t1970-01-01T01:14:59.209Z
                        -667\t1970-01-01T00:32:33.360Z
                        578\t1970-01-01T01:08:40.476Z
                        940\t1970-01-01T00:34:14.137Z
                        -54\t1970-01-01T02:29:09.756Z
                        -393\t1970-01-01T02:34:54.347Z
                        """);
    }

    @Test
    public void testDecimal128() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select x," +
                        " cast(123456789012345678.123456789012345678 as DECIMAL(36,18)) a," +
                        " cast(987654321098765432.987654321098765432 as DECIMAL(36,18)) b," +
                        " cast(111111111111111111.111111111111111111 as DECIMAL(36,18)) c" +
                        " from (select -10 x union all select 0 union all select 50 union all select 150 union all select 250)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -10\t123456789012345678.123456789012345678
                        0\t
                        50\t
                        150\t987654321098765432.987654321098765432
                        250\t
                        """);
    }

    @Test
    public void testDecimal128OrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select x," +
                        " cast(123456789012345678.123456789012345678 as DECIMAL(36,18)) a," +
                        " cast(987654321098765432.987654321098765432 as DECIMAL(36,18)) b," +
                        " cast(111111111111111111.111111111111111111 as DECIMAL(36,18)) c" +
                        " from (select -10 x union all select 0 union all select 50 union all select 150 union all select 250)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -10\t123456789012345678.123456789012345678
                        0\t111111111111111111.111111111111111111
                        50\t111111111111111111.111111111111111111
                        150\t987654321098765432.987654321098765432
                        250\t111111111111111111.111111111111111111
                        """);
    }

    @Test
    public void testDecimal16() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select x," +
                        " cast(12.34 as DECIMAL(4,2)) a," +
                        " cast(56.78 as DECIMAL(4,2)) b," +
                        " cast(99.99 as DECIMAL(4,2)) c" +
                        " from (select -10 x union all select 0 union all select 50 union all select 150 union all select 250)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -10\t12.34
                        0\t
                        50\t
                        150\t56.78
                        250\t
                        """);
    }

    @Test
    public void testDecimal16OrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select x," +
                        " cast(12.34 as DECIMAL(4,2)) a," +
                        " cast(56.78 as DECIMAL(4,2)) b," +
                        " cast(99.99 as DECIMAL(4,2)) c" +
                        " from (select -10 x union all select 0 union all select 50 union all select 150 union all select 250)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -10\t12.34
                        0\t99.99
                        50\t99.99
                        150\t56.78
                        250\t99.99
                        """);
    }

    @Test
    public void testDecimal256() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select x," +
                        " cast(1234567890123456789012345678901234567890.12345678901234567890123456789012345 as DECIMAL(76,35)) a," +
                        " cast(9876543210987654321098765432109876543210.98765432109876543210987654321098765 as DECIMAL(76,35)) b," +
                        " cast(1111111111111111111111111111111111111111.11111111111111111111111111111111111 as DECIMAL(76,35)) c" +
                        " from (select -10 x union all select 0 union all select 50 union all select 150 union all select 250)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -10\t1234567890123456789012345678901234567890.12345678901234567890123456789012345
                        0\t
                        50\t
                        150\t9876543210987654321098765432109876543210.98765432109876543210987654321098765
                        250\t
                        """);
    }

    @Test
    public void testDecimal256OrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select x," +
                        " cast(1234567890123456789012345678901234567890.12345678901234567890123456789012345 as DECIMAL(76,35)) a," +
                        " cast(9876543210987654321098765432109876543210.98765432109876543210987654321098765 as DECIMAL(76,35)) b," +
                        " cast(1111111111111111111111111111111111111111.11111111111111111111111111111111111 as DECIMAL(76,35)) c" +
                        " from (select -10 x union all select 0 union all select 50 union all select 150 union all select 250)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -10\t1234567890123456789012345678901234567890.12345678901234567890123456789012345
                        0\t1111111111111111111111111111111111111111.11111111111111111111111111111111111
                        50\t1111111111111111111111111111111111111111.11111111111111111111111111111111111
                        150\t9876543210987654321098765432109876543210.98765432109876543210987654321098765
                        250\t1111111111111111111111111111111111111111.11111111111111111111111111111111111
                        """);
    }

    @Test
    public void testDecimal32() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select x," +
                        " cast(12345.6789 as DECIMAL(9,4)) a," +
                        " cast(98765.4321 as DECIMAL(9,4)) b," +
                        " cast(11111.1111 as DECIMAL(9,4)) c" +
                        " from (select -10 x union all select 0 union all select 50 union all select 150 union all select 250)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -10\t12345.6789
                        0\t
                        50\t
                        150\t98765.4321
                        250\t
                        """);
    }

    @Test
    public void testDecimal32OrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select x," +
                        " cast(12345.6789 as DECIMAL(9,4)) a," +
                        " cast(98765.4321 as DECIMAL(9,4)) b," +
                        " cast(11111.1111 as DECIMAL(9,4)) c" +
                        " from (select -10 x union all select 0 union all select 50 union all select 150 union all select 250)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -10\t12345.6789
                        0\t11111.1111
                        50\t11111.1111
                        150\t98765.4321
                        250\t11111.1111
                        """);
    }

    @Test
    public void testDecimal64() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select x," +
                        " cast(1234567890.12345678 as DECIMAL(18,8)) a," +
                        " cast(9876543210.98765432 as DECIMAL(18,8)) b," +
                        " cast(1111111111.11111111 as DECIMAL(18,8)) c" +
                        " from (select -10 x union all select 0 union all select 50 union all select 150 union all select 250)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -10\t1234567890.12345678
                        0\t
                        50\t
                        150\t9876543210.98765432
                        250\t
                        """);
    }

    @Test
    public void testDecimal64OrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select x," +
                        " cast(1234567890.12345678 as DECIMAL(18,8)) a," +
                        " cast(9876543210.98765432 as DECIMAL(18,8)) b," +
                        " cast(1111111111.11111111 as DECIMAL(18,8)) c" +
                        " from (select -10 x union all select 0 union all select 50 union all select 150 union all select 250)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -10\t1234567890.12345678
                        0\t1111111111.11111111
                        50\t1111111111.11111111
                        150\t9876543210.98765432
                        250\t1111111111.11111111
                        """);
    }

    @Test
    public void testDecimal8() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select x," +
                        " cast(1.2 as DECIMAL(2,1)) a," +
                        " cast(5.6 as DECIMAL(2,1)) b," +
                        " cast(9.9 as DECIMAL(2,1)) c" +
                        " from (select -10 x union all select 0 union all select 50 union all select 150 union all select 250)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -10\t1.2
                        0\t
                        50\t
                        150\t5.6
                        250\t
                        """);
    }

    @Test
    public void testDecimal8OrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select x," +
                        " cast(1.2 as DECIMAL(2,1)) a," +
                        " cast(5.6 as DECIMAL(2,1)) b," +
                        " cast(9.9 as DECIMAL(2,1)) c" +
                        " from (select -10 x union all select 0 union all select 50 union all select 150 union all select 250)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -10\t1.2
                        0\t9.9
                        50\t9.9
                        150\t5.6
                        250\t9.9
                        """);
    }

    @Test
    public void testDecimalValueCastIsReportedNotThreadSafe() throws Exception {
        // CASE casts a DECIMAL value of another type to the common type, and a decimal cast keeps
        // a scratch value. A CASE that claims to be thread-safe over such a cast is shared between
        // the workers of a parallel GROUP BY, which race on the scratch value and lose groups.
        // the factory replaces the cast value in args, so the test keeps the values itself
        final Function value = DecimalColumn.newInstance(0, ColumnType.getDecimalType(30, 2));
        final Function elseValue = DecimalColumn.newInstance(1, ColumnType.getDecimalType(30, 4));
        final ObjList<Function> args = new ObjList<>();
        args.add(BooleanConstant.TRUE);
        args.add(value);
        args.add(elseValue);
        final IntList argPositions = new IntList();
        argPositions.add(0);
        argPositions.add(0);
        argPositions.add(0);
        try (Function caseFunction = new CaseFunctionFactory().newInstance(0, args, argPositions, configuration, sqlExecutionContext)) {
            Assert.assertTrue(value.isThreadSafe());
            Assert.assertTrue(elseValue.isThreadSafe());
            Assert.assertFalse(caseFunction.isThreadSafe());
        }
    }

    @Test
    public void testDecimalValueOfCommonTypeIsNotCast() throws Exception {
        // a value that already has the common type needs no cast, so the CASE stays thread-safe
        final ObjList<Function> args = new ObjList<>();
        args.add(BooleanConstant.TRUE);
        args.add(DecimalColumn.newInstance(0, ColumnType.getDecimalType(30, 2)));
        final IntList argPositions = new IntList();
        argPositions.add(0);
        argPositions.add(0);
        try (Function caseFunction = new CaseFunctionFactory().newInstance(0, args, argPositions, configuration, sqlExecutionContext)) {
            Assert.assertTrue(caseFunction.isThreadSafe());
        }
    }

    @Test
    public void testDouble() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_double() a," +
                        " rnd_double() b," +
                        " rnd_double() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t0.8043224099968393
                        671\tnull
                        481\tnull
                        147\t0.5243722859289777
                        -55\t0.7261136209823622
                        -769\t0.3100545983862456
                        -831\t0.5249321062686694
                        -914\t0.6217326707853098
                        -463\t0.12503042190293423
                        -194\t0.6761934857077543
                        -835\t0.7883065830055033
                        -933\t0.5522494170511608
                        416\tnull
                        380\tnull
                        -574\t0.7997733229967019
                        -722\t0.40455469747939254
                        -128\t0.8828228366697741
                        -842\t0.9566236549439661
                        -123\t0.9269068519549879
                        535\tnull
                        """);
    }

    @Test
    public void testDoubleOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_double() a," +
                        " rnd_double() b," +
                        " rnd_double() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t0.8043224099968393
                        671\t0.8423410920883345
                        481\t0.3491070363730514
                        147\t0.5243722859289777
                        -55\t0.7261136209823622
                        -769\t0.3100545983862456
                        -831\t0.5249321062686694
                        -914\t0.6217326707853098
                        -463\t0.12503042190293423
                        -194\t0.6761934857077543
                        -835\t0.7883065830055033
                        -933\t0.5522494170511608
                        416\t0.4900510449885239
                        380\t0.38642336707855873
                        -574\t0.7997733229967019
                        -722\t0.40455469747939254
                        -128\t0.8828228366697741
                        -842\t0.9566236549439661
                        -123\t0.9269068519549879
                        535\t0.49428905119584543
                        """);
    }

    @Test
    public void testDoubleToVarcharCast() throws Exception {
        execute(
                "create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_varchar() a," +
                        " rnd_varchar() b," +
                        " rnd_varchar() c" +
                        " from long_sequence(5)" +
                        ")"
        );
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else 3.5::double\
                    end\s
                from tanc""")
                .fails(106, "inconvertible types: DOUBLE -> VARCHAR [from=DOUBLE, to=VARCHAR]");
    }

    @Test
    public void testEverythingIsNull() throws Exception {
        assertQuery("select case when null is null then null else null end")
                .expectSize()
                .returns("""
                        case
                        null
                        """);
    }

    @Test
    public void testEverythingIsNullInEveryClause() throws Exception {
        assertMemoryLeak(() -> {
            createNullTable();
            assertQuery("SELECT lo FROM tnull WHERE (CASE WHEN lo IS NULL THEN NULL END) IS NULL")
                    .noLeakCheck()
                    .expectSize()
                    .returns("lo\n1\nnull\n");
            assertQuery("SELECT CASE WHEN lo IS NULL THEN NULL END k, count() n FROM tnull")
                    .noLeakCheck()
                    .expectSize()
                    .returns("k\tn\nnull\t2\n");
            assertQuery("SELECT (CASE WHEN sum(lo) > 0 THEN NULL END) IS NULL v FROM tnull")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("v\ntrue\n");
            assertQuery("SELECT (CASE WHEN row_number() OVER () > 1 THEN NULL END) IS NULL v FROM tnull")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\ntrue\ntrue\n");
            assertQuery("SELECT (CASE WHEN (SELECT count() FROM tnull) > 1 THEN NULL END) IS NULL v FROM tnull")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\ntrue\ntrue\n");
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery("SELECT (CASE WHEN lo = $1 THEN NULL END) = 1 v FROM tnull")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\nfalse\nfalse\n");
            assertQuery("SELECT (CASE lo WHEN 1 THEN NULL END) = 1 v FROM tnull")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\nfalse\nfalse\n");
        });
    }

    @Test
    public void testEverythingIsNullReadByItsConsumers() throws Exception {
        assertMemoryLeak(() -> {
            createNullTable();
            final String[] values = {
                    "1", "1::SHORT", "1::BYTE", "1L", "1.5", "1.5::FLOAT", "true", "false", "'a'", "'ab'", "'ab'::VARCHAR",
                    "'ab'::SYMBOL", "'2020-01-01'::TIMESTAMP", "'2020-01-01'::TIMESTAMP_NS", "'2020-01-01'::DATE",
                    "'11111111-1111-1111-1111-111111111111'::UUID", "'1.2.3.4'::IPv4", "'0x01'::LONG256", "#sp",
                    "interval('2020-01-01', '2020-01-02')", "1.5m"
            };
            for (String value : values) {
                assertEverythingIsNull("%1$s = " + value + " eq, %1$s <> " + value + " ne", """
                        eq\tne
                        false\ttrue
                        false\ttrue
                        """);
            }
            final String[] columns = {"i", "l", "d", "s", "v", "sym", "ts", "dt", "u", "ip", "interval(ts, ts)"};
            for (String column : columns) {
                assertEverythingIsNull("%1$s = " + column + " eq, %1$s <> " + column + " ne", """
                        eq\tne
                        false\ttrue
                        true\tfalse
                        """);
            }
            assertEverythingIsNull(
                    "%1$s IS NULL a, %1$s IS NOT NULL b, coalesce(%1$s, 7) k, %1$s + 1 sum, %1$s::INT i, length(%1$s) len, nullif(%1$s, 1) n",
                    """
                            a\tb\tk\tsum\ti\tlen\tn
                            true\tfalse\t7\tnull\tnull\t-1\tnull
                            true\tfalse\t7\tnull\tnull\t-1\tnull
                            """
            );
        });
    }

    @Test
    public void testFloat() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_float() a," +
                        " rnd_float() b," +
                        " rnd_float() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t0.80432236
                        701\tnull
                        706\tnull
                        -714\t0.7905675
                        116\t0.50938267
                        67\tnull
                        207\tnull
                        -55\t0.7261136
                        -104\t0.6693837
                        -127\t0.87567717
                        790\tnull
                        881\tnull
                        -535\t0.21583223
                        -973\t0.81468076
                        -463\t0.1250304
                        -667\t0.9687423
                        578\tnull
                        940\tnull
                        -54\t0.81016123
                        -393\t0.37625015
                        """);
    }

    @Test
    public void testFloatOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_float() a," +
                        " rnd_float() b," +
                        " rnd_float() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t0.80432236
                        701\t0.08438319
                        706\t0.13123357
                        -714\t0.7905675
                        116\t0.50938267
                        67\t0.46218354
                        207\t0.8072372
                        -55\t0.7261136
                        -104\t0.6693837
                        -127\t0.87567717
                        790\t0.5249321
                        881\t0.021651804
                        -535\t0.21583223
                        -973\t0.81468076
                        -463\t0.1250304
                        -667\t0.9687423
                        578\t0.48820508
                        940\t0.78830653
                        -54\t0.81016123
                        -393\t0.37625015
                        """);
    }

    @Test
    public void testFloatToVarcharCast() throws Exception {
        execute(
                "create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_varchar() a," +
                        " rnd_varchar() b," +
                        " rnd_varchar() c" +
                        " from long_sequence(5)" +
                        ")"
        );

        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else 3.5::float\
                    end\s
                from tanc""")
                .fails(106, "inconvertible types: DOUBLE -> VARCHAR [from=DOUBLE, to=VARCHAR]");
    }

    @Test
    public void testGeoHashValuesOfOneType() throws Exception {
        assertQuery("""
                SELECT x,
                    CASE WHEN x = 1 THEN g1 ELSE h1 END c1,
                    CASE WHEN x = 1 THEN g2 ELSE h2 END c2,
                    CASE WHEN x = 1 THEN g5 ELSE h5 END c5,
                    CASE WHEN x = 1 THEN g10 ELSE h10 END c10
                FROM geo ORDER BY x
                """)
                .ddl("CREATE TABLE geo (x INT, g1 GEOHASH(1c), h1 GEOHASH(1c), g2 GEOHASH(2c), h2 GEOHASH(2c), "
                                + "g5 GEOHASH(5c), h5 GEOHASH(5c), g10 GEOHASH(10c), h10 GEOHASH(10c))",
                        """
                                INSERT INTO geo VALUES
                                (1, #u, #v, #u3, #v3, #u33d8, #v33d8, #u33d8b1234, #v33d8b1234),
                                (2, #u, #v, #u3, #v3, #u33d8, #v33d8, #u33d8b1234, #v33d8b1234)
                                """)
                .expectSize()
                .returns("""
                        x\tc1\tc2\tc5\tc10
                        1\tu\tu3\tu33d8\tu33d8b1234
                        2\tv\tv3\tv33d8\tv33d8b1234
                        """);
    }

    @Test
    public void testGeoHashValuesOfTwoWidths() throws Exception {
        assertQuery("SELECT x, CASE WHEN x = 1 THEN g1 ELSE g2 END c FROM geo")
                .ddl("CREATE TABLE geo (x INT, g1 GEOHASH(1c), g2 GEOHASH(2c))")
                .fails(31, "inconvertible types: GEOHASH(1c) -> GEOHASH(2c)");
    }

    @Test
    public void testIntervalValues() throws Exception {
        assertQuery("""
                SELECT x, CASE WHEN x = 1
                    THEN interval('2024-01-01'::timestamp, '2024-01-02'::timestamp)
                    ELSE interval('2024-02-01'::timestamp, '2024-02-02'::timestamp)
                END c FROM long_sequence(2)
                """)
                .expectSize()
                .returns("""
                        x\tc
                        1\t('2024-01-01T00:00:00.000Z', '2024-01-02T00:00:00.000Z')
                        2\t('2024-02-01T00:00:00.000Z', '2024-02-02T00:00:00.000Z')
                        """);
    }

    @Test
    public void testIPv4ToVarcharCast() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table tanc as (" +
                            "select rnd_int() % 1000 x," +
                            " rnd_varchar() a," +
                            " rnd_varchar() b," +
                            " rnd_varchar() c" +
                            " from long_sequence(20)" +
                            ")"
            );

            assertQuery("""
                    select\s
                        x,
                        case
                            when x < 0 then a
                            when x > 100 and x < 200 then b
                            else '127.0.0.1'::ipv4\
                        end\s
                    from tanc""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tcase
                            -920\t
                            363\t127.0.0.1
                            367\t127.0.0.1
                            895\t127.0.0.1
                            -6\t
                            -440\t
                            905\t127.0.0.1
                            -212\t
                            569\t127.0.0.1
                            204\t127.0.0.1
                            -845\t
                            768\t127.0.0.1
                            343\t127.0.0.1
                            797\t127.0.0.1
                            34\t127.0.0.1
                            -365\t
                            895\t127.0.0.1
                            416\t127.0.0.1
                            -765\t
                            754\t127.0.0.1
                            """);
        });
    }

    @Test
    public void testInt() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t315515118
                        701\tnull
                        706\tnull
                        -714\t-1575378703
                        116\t339631474
                        67\tnull
                        207\tnull
                        -55\t-1792928964
                        -104\t-1153445279
                        -127\t1631244228
                        790\tnull
                        881\tnull
                        -535\t-938514914
                        -973\t-342047842
                        -463\t-27395319
                        -667\t2137969456
                        578\tnull
                        940\tnull
                        -54\t-1162267908
                        -393\t-296610933
                        """);
    }

    @Test
    public void testIntOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then c
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t315515118
                        701\t592859671
                        706\t-2041844972
                        -714\t-1575378703
                        116\t339631474
                        67\t-1458132197
                        207\t426455968
                        -55\t-1792928964
                        -104\t-1153445279
                        -127\t1631244228
                        790\t-212807500
                        881\t-113506296
                        -535\t-938514914
                        -973\t-342047842
                        -463\t-27395319
                        -667\t2137969456
                        578\t44173540
                        940\t1978144263
                        -54\t-1162267908
                        -393\t-296610933
                        """);
    }

    @Test
    public void testIntOrElseMalformedBinaryOperator() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then c
                        else +125
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .fails(103, "too few arguments for '+' [found=1,expected=2]");
    }

    @Test
    public void testIntOrElseUnaryNeg() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then c
                        else -125
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t315515118
                        701\t-125
                        706\t-125
                        -714\t-1575378703
                        116\t339631474
                        67\t-125
                        207\t-125
                        -55\t-1792928964
                        -104\t-1153445279
                        -127\t1631244228
                        790\t-125
                        881\t-125
                        -535\t-938514914
                        -973\t-342047842
                        -463\t-27395319
                        -667\t2137969456
                        578\t-125
                        940\t-125
                        -54\t-1162267908
                        -393\t-296610933
                        """);
    }

    @Test
    public void testIntToStringCast() throws Exception {
        execute(
                "create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_str() a," +
                        " rnd_str() b," +
                        " rnd_str() c" +
                        " from long_sequence(20)" +
                        ")"
        );
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else 5\
                    end\s
                from tanc""")
                .fails(103, "inconvertible types: INT -> STRING [from=INT, to=STRING]");
    }

    @Test
    public void testIntToStringCastOnBranch() throws Exception {
        execute(
                "create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_str() a," +
                        " rnd_str() b," +
                        " rnd_str() c" +
                        " from long_sequence(20)" +
                        ")"
        );
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 500 then 10
                    end\s
                from tanc""")
                .fails(88, "inconvertible types: INT -> STRING [from=INT, to=STRING]");
    }

    @Test
    public void testIntToVarcharCast() throws Exception {
        execute(
                "create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_varchar() a," +
                        " rnd_varchar() b," +
                        " rnd_varchar() c" +
                        " from long_sequence(5)" +
                        ")"
        );

        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else 3\
                    end\s
                from tanc""")
                .fails(103, "inconvertible types: INT -> VARCHAR [from=INT, to=VARCHAR]");
    }

    @Test
    public void testIntToVarcharCastOnBranch() throws Exception {
        execute(
                "create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_varchar() a," +
                        " rnd_varchar() b," +
                        " rnd_varchar() c" +
                        " from long_sequence(20)" +
                        ")"
        );

        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 500 then 10
                    end\s
                from tanc""")
                .fails(88, "inconvertible types: INT -> VARCHAR [from=INT, to=VARCHAR]");
    }

    @Test
    public void testKeyedFunctionVarArgumentNumeric() throws Exception {
        assertMemoryLeak(() -> {
            String[] types = {"INT", "LONG", "SHORT", "STRING", "TIMESTAMP", "BOOLEAN", "TIMESTAMP_NS"};

            for (String type : types) {
                execute("create table tt as (" +
                        "select cast(x as TIMESTAMP_NS) as ts, cast(x as " + type + ") as x from long_sequence(10)" +
                        ") timestamp(ts)");

                // this is a bit confusing. for booleans, every value x != 0 will evaluate to 1
                // however, for int etc, only the value 1 will evaluate to 1
                assertQuery("select sum(case x when CAST(1 as " + type + ") then 1 else 0 end) " +
                        "from tt")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("sum\n" +
                                (type.equals("BOOLEAN") ? "10\n" : "1\n"));

                execute("drop table tt");
            }
        });
    }

    @Test
    public void testLong() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_long() a," +
                        " rnd_long() b," +
                        " rnd_long() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t4729996258992366
                        701\tnull
                        706\tnull
                        -714\t-7489826605295361807
                        116\t3394168647660478011
                        67\tnull
                        207\tnull
                        -55\t5539350449504785212
                        -104\t-4100339045953973663
                        -127\t2811900023577169860
                        790\tnull
                        881\tnull
                        -535\t7199909180655756830
                        -973\t6404066507400987550
                        -463\t8573481508564499209
                        -667\t-8480005421611953360
                        578\tnull
                        940\tnull
                        -54\t3152466304308949756
                        -393\t6179044593759294347
                        """);
    }

    @Test
    public void testLong128() throws Exception {
        assertMemoryLeak(() -> {
            execute(LONG128_TABLE + " BYPASS WAL");
            execute(LONG128_ROWS);
            assertQuery("SELECT k, CASE WHEN k > 2 THEN a END c FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t
                            2\t
                            3\t
                            4\t00000000-0000-0005-8000-000000000000
                            null\t
                            """);
            assertQuery("SELECT k, CASE WHEN k < 2 THEN a ELSE b END c FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t00000000-0000-0002-0000-000000000001
                            2\t
                            3\t80000000-0000-0001-7fff-ffffffffffff
                            4\t80000000-0000-0000-8000-000000000001
                            null\t00000000-0000-0006-0000-000000000005
                            """);
            assertQuery("SELECT k, CASE WHEN k < 2 THEN a WHEN k < 3 THEN b WHEN k < 4 THEN to_long128(7, 8) ELSE NULL END c FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t00000000-0000-0002-0000-000000000001
                            2\t
                            3\t00000000-0000-0008-0000-000000000007
                            4\t
                            null\t
                            """);
            assertQuery("SELECT k, CASE WHEN k < 2 THEN NULL WHEN k < 4 THEN a ELSE b END c FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t
                            2\tffffffff-ffff-fffe-ffff-ffffffffffff
                            3\t
                            4\t80000000-0000-0000-8000-000000000001
                            null\t00000000-0000-0006-0000-000000000005
                            """);
            assertQuery("SELECT k, CASE WHEN k = 1 THEN a WHEN k = 4 THEN b END c FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t00000000-0000-0002-0000-000000000001
                            2\t
                            3\t
                            4\t80000000-0000-0000-8000-000000000001
                            null\t
                            """);
            bindVariableService.clear();
            bindVariableService.setInt(0, 3);
            bindVariableService.setLong(1, -7);
            bindVariableService.setLong(2, Long.MAX_VALUE);
            assertQuery("SELECT k, CASE WHEN k < $1 THEN a ELSE to_long128($2, $3) END c FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t00000000-0000-0002-0000-000000000001
                            2\tffffffff-ffff-fffe-ffff-ffffffffffff
                            3\t7fffffff-ffff-ffff-ffff-fffffffffff9
                            4\t7fffffff-ffff-ffff-ffff-fffffffffff9
                            null\t7fffffff-ffff-ffff-ffff-fffffffffff9
                            """);
            bindVariableService.setInt(0, 2);
            bindVariableService.setLong(1, 0);
            bindVariableService.setLong(2, Numbers.LONG_NULL);
            assertQuery("SELECT k, CASE WHEN k < $1 THEN a ELSE to_long128($2, $3) END c FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t00000000-0000-0002-0000-000000000001
                            2\t80000000-0000-0000-0000-000000000000
                            3\t80000000-0000-0000-0000-000000000000
                            4\t80000000-0000-0000-0000-000000000000
                            null\t80000000-0000-0000-0000-000000000000
                            """);
        });
    }

    @Test
    public void testLong128FoldsConstant() throws Exception {
        assertQuery("SELECT CASE WHEN true THEN to_long128(1, 2) ELSE to_long128(3, 4) END c FROM long_sequence(1)")
                .withBatchPlan("""
                        --------------------------------------------------
                        | Id | Operation       | Table         | Workers |
                        --------------------------------------------------
                        |  0 | Projection      |               |       1 |
                        |  1 | └─Function Scan | long_sequence |       1 |
                        --------------------------------------------------
                        
                          0 - columns: [LONG128 constant AS c]
                          1 - count: 1
                        """)
                .withPlan("""
                        VirtualRecord
                          functions: [00000000-0000-0002-0000-000000000001]
                            long_sequence count: 1
                        """)
                .expectSize()
                .returns("""
                        c
                        00000000-0000-0002-0000-000000000001
                        """);
    }

    @Test
    public void testLong128InQueryContexts() throws Exception {
        assertMemoryLeak(() -> {
            execute(LONG128_TABLE + " BYPASS WAL");
            execute(LONG128_ROWS);
            assertQuery("SELECT k FROM t WHERE CASE WHEN k < 2 THEN a ELSE b END = to_long128(-9_223_372_036_854_775_807, NULL)")
                    .noLeakCheck()
                    .returns("""
                            k
                            4
                            """);
            assertQuery("SELECT k FROM t WHERE CASE WHEN k < 2 THEN a ELSE b END IS NULL")
                    .noLeakCheck()
                    .returns("""
                            k
                            2
                            """);
            assertQuery("SELECT CASE WHEN k % 2 = 0 THEN a ELSE to_long128(1, 2) END g, count() c FROM t ORDER BY g")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            g\tc
                            ffffffff-ffff-fffe-ffff-ffffffffffff\t1
                            00000000-0000-0002-0000-000000000001\t3
                            00000000-0000-0005-8000-000000000000\t1
                            """);
            assertQuery("SELECT k FROM t ORDER BY CASE WHEN k < 2 THEN a ELSE b END")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k
                            2
                            4
                            3
                            1
                            null
                            """);
            assertQuery("SELECT k FROM t ORDER BY CASE WHEN k < 2 THEN a ELSE b END DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k
                            null
                            1
                            3
                            4
                            2
                            """);
            assertQuery("SELECT k FROM (SELECT k, CASE WHEN k < 2 THEN a ELSE b END c FROM t) WHERE c IS NOT NULL")
                    .noLeakCheck()
                    .returns("""
                            k
                            1
                            3
                            4
                            null
                            """);
            assertQuery("WITH q AS (SELECT k, CASE WHEN k < 2 THEN a ELSE b END c FROM t) SELECT c FROM q WHERE k > 2")
                    .noLeakCheck()
                    .returns("""
                            c
                            80000000-0000-0001-7fff-ffffffffffff
                            80000000-0000-0000-8000-000000000001
                            """);
            assertQuery("SELECT CASE WHEN k < 2 THEN a ELSE b END c FROM t WHERE k < 3 UNION ALL SELECT a FROM t WHERE k > 3")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            c
                            00000000-0000-0002-0000-000000000001
                            
                            00000000-0000-0005-8000-000000000000
                            """);
            assertQuery("SELECT c FROM (SELECT CASE WHEN k < 2 THEN a ELSE b END c FROM t UNION SELECT a FROM t) ORDER BY c")
                    .noLeakCheck()
                    .returns("""
                            c
                            
                            80000000-0000-0000-8000-000000000001
                            80000000-0000-0001-7fff-ffffffffffff
                            ffffffff-ffff-fffe-ffff-ffffffffffff
                            00000000-0000-0000-0000-000000000000
                            00000000-0000-0002-0000-000000000001
                            00000000-0000-0005-8000-000000000000
                            00000000-0000-0006-0000-000000000005
                            """);
            assertQuery("SELECT t1.k, t2.c FROM t t1 JOIN (SELECT ts, CASE WHEN k < 2 THEN a ELSE b END c FROM t) t2 ON t1.ts = t2.ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k\tc
                            1\t00000000-0000-0002-0000-000000000001
                            2\t
                            3\t80000000-0000-0001-7fff-ffffffffffff
                            4\t80000000-0000-0000-8000-000000000001
                            null\t00000000-0000-0006-0000-000000000005
                            """);
            assertQuery("SELECT t1.k, CASE WHEN t1.k < 2 THEN t2.a ELSE t1.b END c FROM t t1 JOIN t t2 ON t1.ts = t2.ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k\tc
                            1\t00000000-0000-0002-0000-000000000001
                            2\t
                            3\t80000000-0000-0001-7fff-ffffffffffff
                            4\t80000000-0000-0000-8000-000000000001
                            null\t00000000-0000-0006-0000-000000000005
                            """);
            assertQuery("SELECT s, CASE WHEN k < 2 THEN a ELSE b END c FROM t LATEST ON ts PARTITION BY s")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tc
                            x\t80000000-0000-0001-7fff-ffffffffffff
                            y\t80000000-0000-0000-8000-000000000001
                            z\t00000000-0000-0006-0000-000000000005
                            """);
            assertQuery("SELECT k, row_number() OVER (PARTITION BY CASE WHEN k % 2 = 0 THEN a ELSE to_long128(1, 2) END ORDER BY ts) rn FROM t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            k\trn
                            1\t1
                            2\t1
                            3\t2
                            4\t1
                            null\t3
                            """);
            assertQuery("SELECT g, c FROM (SELECT ts, CASE WHEN k % 2 = 0 THEN a ELSE to_long128(1, 2) END g, count() c FROM t SAMPLE BY 1d) ORDER BY g")
                    .noLeakCheck()
                    .returns("""
                            g\tc
                            ffffffff-ffff-fffe-ffff-ffffffffffff\t1
                            00000000-0000-0002-0000-000000000001\t3
                            00000000-0000-0005-8000-000000000000\t1
                            """);
        });
    }

    @Test
    public void testLong128OverPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE big AS (
                        SELECT x k, to_long128(x % 5_000, 1) a, to_long128(-(x % 3_000), x % 7) b, (x * 1_000_000)::timestamp ts
                        FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            long matches = 0;
            final Set<String> keys = new HashSet<>();
            for (long x = 1; x <= 200_000; x++) {
                if (x % 3 == 0) {
                    matches += x % 5_000 == 7 ? 1 : 0;
                    keys.add((x % 5_000) + ":1");
                } else {
                    matches += x % 3_000 == 7 && x % 7 == 0 ? 1 : 0;
                    keys.add(-(x % 3_000) + ":" + x % 7);
                }
            }
            final String filter = "SELECT k FROM (SELECT k, CASE WHEN k % 3 = 0 THEN a ELSE b END c FROM big) WHERE c = to_long128(7, 1) OR c = to_long128(-7, 0)";
            assertQuery("SELECT count() FROM (" + filter + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n" + matches + "\n");
            assertSqlCursors(
                    "SELECT k FROM big WHERE k % 3 = 0 AND a = to_long128(7, 1) OR k % 3 <> 0 AND b = to_long128(-7, 0)",
                    filter
            );
            final String groups = "SELECT CASE WHEN k % 3 = 0 THEN a ELSE b END g, count() c FROM big ORDER BY g";
            assertQuery("SELECT count() FROM (" + groups + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n" + keys.size() + "\n");
            assertSqlCursors(
                    "SELECT g, count() c FROM (SELECT a g FROM big WHERE k % 3 = 0 UNION ALL SELECT b FROM big WHERE k % 3 <> 0) ORDER BY g",
                    groups
            );
        });
    }

    @Test
    public void testLong128WithOtherTypes() throws Exception {
        // LONG128 converts to no other type, and no other type converts to LONG128: the CASE fails at the
        // first value that does not convert to the type of the values before it
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, a LONG128, u UUID, l LONG256, v VARCHAR, lg LONG)");
            final String[][] valueAndType = {
                    {"'abc'", "STRING"},
                    {"v", "VARCHAR"},
                    {"u", "UUID"},
                    {"l", "LONG256"},
                    {"1", "INT"},
                    {"lg", "LONG"},
                    {"1.5", "DOUBLE"},
            };
            for (String[] row : valueAndType) {
                final String longFirst = "SELECT CASE WHEN k < 2 THEN a ELSE " + row[0] + " END FROM t";
                assertQuery(longFirst)
                        .noLeakCheck()
                        .fails(longFirst.indexOf(row[0] + " END"), "inconvertible types: " + row[1] + " -> LONG128 [from=" + row[1] + ", to=LONG128]");
                final String longLast = "SELECT CASE WHEN k < 2 THEN " + row[0] + " ELSE a END FROM t";
                assertQuery(longLast)
                        .noLeakCheck()
                        .fails(longLast.indexOf("a END"), "inconvertible types: LONG128 -> " + row[1] + " [from=LONG128, to=" + row[1] + "]");
            }
        });
    }

    @Test
    public void testLong128Written() throws Exception {
        assertMemoryLeak(() -> {
            execute(LONG128_TABLE + " WAL");
            execute(LONG128_ROWS);
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, CASE WHEN k % 2 = 0 THEN a ELSE to_long128(1, 2) END g, count() c FROM t SAMPLE BY 1d)");
            drainWalAndMatViewQueues();
            assertQuery("SELECT g, c FROM mv ORDER BY g")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            g\tc
                            ffffffff-ffff-fffe-ffff-ffffffffffff\t1
                            00000000-0000-0002-0000-000000000001\t3
                            00000000-0000-0005-8000-000000000000\t1
                            """);
            execute("INSERT INTO t VALUES (6, 'x', to_long128(-1, -2), NULL, '2024-01-01T00:00:06Z')");
            drainWalAndMatViewQueues();
            assertQuery("SELECT g, c FROM mv ORDER BY g")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            g\tc
                            ffffffff-ffff-fffe-ffff-ffffffffffff\t2
                            00000000-0000-0002-0000-000000000001\t3
                            00000000-0000-0005-8000-000000000000\t1
                            """);

            execute("CREATE TABLE w AS (SELECT k, CASE WHEN k < 2 THEN a ELSE b END c FROM t WHERE k < 6 OR k IS NULL)");
            assertQuery("SELECT \"column\", type FROM table_columns('w')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            column\ttype
                            k\tINT
                            c\tLONG128
                            """);
            execute("INSERT INTO w SELECT k + 10, CASE WHEN k < 4 THEN b ELSE a END FROM t WHERE k < 6 OR k IS NULL");
            execute("UPDATE w SET c = CASE WHEN k % 10 = 2 THEN to_long128(100, 200) ELSE c END");
            assertQuery("SELECT * FROM w")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t00000000-0000-0002-0000-000000000001
                            2\t00000000-0000-00c8-0000-000000000064
                            3\t80000000-0000-0001-7fff-ffffffffffff
                            4\t80000000-0000-0000-8000-000000000001
                            null\t00000000-0000-0006-0000-000000000005
                            11\t00000000-0000-0004-0000-000000000003
                            12\t00000000-0000-00c8-0000-000000000064
                            13\t80000000-0000-0001-7fff-ffffffffffff
                            14\t00000000-0000-0005-8000-000000000000
                            null\t00000000-0000-0000-0000-000000000000
                            """);
        });
    }

    @Test
    public void testLong256() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_long256() a," +
                        " rnd_long256() b," +
                        " rnd_long256() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t0x72a215ba0462ad159f9b2131d49fcd1d6b8139815c50d3410010cde812ce60ee
                        -703\t0x716de3d25dcc2d919fa2397a5d8c84c4c1e631285c1ab288c72bfc5230158059
                        -50\t0x38b73d329210d2774cdfb9e29522133c87aa0968faec6879a0d8cea7196b33a0
                        -348\t0x8a538661f350d0b46f06560981acb5496adc00ebd29fdd5373dee145497c5436
                        -973\t0xacea66fbe47c5e39bccb30ed7795ebc85f20a35e80e154f458dfd08eeb9cc39e
                        2\t
                        841\t
                        380\t
                        401\t
                        -819\t0xd364c241dde2cf90a7a8f4e549997e46516e1efd8bbcecf637b4f6e41fbfd55f
                        -330\t0xaa7dc4eccb68146fb37f1ec82752c7d784646fead466b67f39d5534da00d272c
                        -446\t0xc6dfacdd3f3c52b88b4e4831499fc2a526567f4430b46b7f78c594c496995885
                        782\t
                        -67\t0x61a4be9e1b8dcc3c84572da78228e0f2af44c40a67ef5e1c5b3ef21223ee8849
                        613\t
                        988\t
                        -478\t0x7f24de22c77acf93e983e65f5551d0738678dc0e1718f0c950d5a76fa806bdc3
                        -499\t0x4fc01e2b9fd116236359c71782852d0489661af328d0e234d7eb56647bc4ff57
                        259\t
                        -532\t0x8d5c4bed8432de9862a2f11e8510a3e99cb8fc6467028eb0a07934b2a15de8e0
                        """);
    }

    @Test
    public void testLong256OrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_long256() a," +
                        " rnd_long256() b," +
                        " rnd_long256() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t0x72a215ba0462ad159f9b2131d49fcd1d6b8139815c50d3410010cde812ce60ee
                        -703\t0x716de3d25dcc2d919fa2397a5d8c84c4c1e631285c1ab288c72bfc5230158059
                        -50\t0x38b73d329210d2774cdfb9e29522133c87aa0968faec6879a0d8cea7196b33a0
                        -348\t0x8a538661f350d0b46f06560981acb5496adc00ebd29fdd5373dee145497c5436
                        -973\t0xacea66fbe47c5e39bccb30ed7795ebc85f20a35e80e154f458dfd08eeb9cc39e
                        2\t0x55c06051ee52138b655f87a3a21d575f610f69efe063fe79336dc434790ed331
                        841\t0x5277ee62a5a6e9fb9ff97d73fc0c62d069440048957ae05360802a2ca499f211
                        380\t0xc736a8b67656c4f159d574d2ff5fb1e3687a84abb7bfac3ebedf29efb28cdcb1
                        401\t0x6cecb916a1ad092b997918f622d62989c009aea26fdde482ba37e200ad5b17cd
                        -819\t0xd364c241dde2cf90a7a8f4e549997e46516e1efd8bbcecf637b4f6e41fbfd55f
                        -330\t0xaa7dc4eccb68146fb37f1ec82752c7d784646fead466b67f39d5534da00d272c
                        -446\t0xc6dfacdd3f3c52b88b4e4831499fc2a526567f4430b46b7f78c594c496995885
                        782\t0xd25adf928386cdd2d992946a26184664ba453d761efcf9bb7ee6a03f4f930fa3
                        -67\t0x61a4be9e1b8dcc3c84572da78228e0f2af44c40a67ef5e1c5b3ef21223ee8849
                        613\t0xbb56ab77cffe0a894aed11c72256a80c7b5dd2b8513b31e7b20e1900caff819a
                        988\t0x867f8923b4422debb63b32ce71b869c64068fde7370b826954c6fb68b1d6235e
                        -478\t0x7f24de22c77acf93e983e65f5551d0738678dc0e1718f0c950d5a76fa806bdc3
                        -499\t0x4fc01e2b9fd116236359c71782852d0489661af328d0e234d7eb56647bc4ff57
                        259\t0x8692bc8c04e4bb71d24b84c08ea7606a70061ac6a4115ca72121bcf90e438244
                        -532\t0x8d5c4bed8432de9862a2f11e8510a3e99cb8fc6467028eb0a07934b2a15de8e0
                        """);
    }

    @Test
    public void testLongOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_long() a," +
                        " rnd_long() b," +
                        " rnd_long() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t4729996258992366
                        701\t-5354193255228091881
                        706\t3614738589890112276
                        -714\t-7489826605295361807
                        116\t3394168647660478011
                        67\t8336855953317473051
                        207\t-6856503215590263904
                        -55\t5539350449504785212
                        -104\t-4100339045953973663
                        -127\t2811900023577169860
                        790\t-8479285918156402508
                        881\t8942747579519338504
                        -535\t7199909180655756830
                        -973\t6404066507400987550
                        -463\t8573481508564499209
                        -667\t-8480005421611953360
                        578\t-6186964045554120476
                        940\t-6253307669002054137
                        -54\t3152466304308949756
                        -393\t6179044593759294347
                        """);
    }

    @Test
    public void testLongToVarcharCast() throws Exception {
        execute(
                "create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_varchar() a," +
                        " rnd_varchar() b," +
                        " rnd_varchar() c" +
                        " from long_sequence(5)" +
                        ")"
        );
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else 3::long\
                    end\s
                from tanc""")
                .fails(104, "inconvertible types: LONG -> VARCHAR [from=LONG, to=VARCHAR]");
    }

    @Test
    public void testNoArgs() throws Exception {
        assertQuery("select " +
                "    x " +
                "    case end c " +
                "from long_sequence(1);")
                .fails(17, "table and column names that are SQL keywords have to be enclosed in double quotes, such as \"case\"");
    }

    @Test
    public void testNonBooleanWhen() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_date() a," +
                        " rnd_date() b," +
                        " rnd_date() c" +
                        " from long_sequence(20)" +
                        ")")
                .fails(37, "BOOLEAN expected, found INT");
    }

    @Test
    public void testNullTimestampBranchInPlan() throws Exception {
        // EXPLAIN prints a NULL TIMESTAMP branch as null, as it prints a NULL DATE or INT branch
        assertQuery("""
                SELECT
                    CASE WHEN v < 3 THEN null ELSE ts END a,
                    CASE WHEN v < 3 THEN ts ELSE null END b,
                    CASE v WHEN 1 THEN null ELSE tn END c
                FROM tt
                """)
                .ddl("CREATE TABLE tt (v INT, ts TIMESTAMP, tn TIMESTAMP_NS)")
                .withBatchPlan("""
                        -----------------------------------------
                        | Id | Operation      | Table | Workers |
                        -----------------------------------------
                        |  0 | Projection     |       |       1 |
                        |  1 | └─Projection   |       |       1 |
                        |  2 |   └─Table Scan | tt    |       1 |
                        -----------------------------------------
                        
                          0 - columns: [case(cse, null, ts) AS a, case(cse, ts, null) AS b, switch(v, 1, null, tn) AS c]
                          1 - columns: [v, ts, tn, v < 3 AS cse]
                        """)
                .assertsPlan("""
                        VirtualRecord
                          functions: [case([v<3,null,ts]),case([v<3,ts,null]),case([null,tn,v])]
                            PageFrame
                                Row forward scan
                                Frame forward scan on: tt
                        """);
    }

    @Test
    public void testShort() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_short() a," +
                        " rnd_short() b," +
                        " rnd_short() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t24814
                        701\t0
                        706\t0
                        -714\t-24335
                        116\t7739
                        67\t0
                        207\t0
                        -55\t4924
                        -104\t-11679
                        -127\t-12348
                        790\t0
                        881\t0
                        -535\t26142
                        -973\t-15458
                        -463\t-1271
                        -667\t-11472
                        578\t0
                        940\t0
                        -54\t13052
                        -393\t5003
                        """);
    }

    @Test
    public void testShortOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_short() a," +
                        " rnd_short() b," +
                        " rnd_short() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t24814
                        701\t21015
                        706\t-5356
                        -714\t-24335
                        116\t7739
                        67\t-21733
                        207\t13216
                        -55\t4924
                        -104\t-11679
                        -127\t-12348
                        790\t-12108
                        881\t2056
                        -535\t26142
                        -973\t-15458
                        -463\t-1271
                        -667\t-11472
                        578\t2276
                        940\t5639
                        -54\t13052
                        -393\t5003
                        """);
    }

    @Test
    public void testShortToVarcharCast() throws Exception {
        execute(
                "create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_varchar() a," +
                        " rnd_varchar() b," +
                        " rnd_varchar() c" +
                        " from long_sequence(5)" +
                        ")"
        );
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else '42'::short\
                    end\s
                from tanc""")
                .fails(107, "inconvertible types: SHORT -> VARCHAR [from=SHORT, to=VARCHAR]");
    }

    @Test
    public void testSimpleCaseWithFunctionOperand() throws Exception {
        assertQuery("""
                SELECT
                    x,
                    CASE abs(x - 2) WHEN 1 THEN 'one' WHEN 0 THEN 'zero' ELSE 'other' END a,
                    CASE (abs(x - 2)) WHEN 1 THEN 'one' ELSE 'other' END b,
                    CASE cast(x AS int) WHEN 2 THEN 'two' END c,
                    CASE (x) WHEN 3 THEN 'three' END d,
                    CASE concat('v', x) WHEN 'v1' THEN 'first' ELSE 'rest' END e,
                    CASE nullif(x, 2) WHEN 2 THEN 'two' WHEN 1 THEN 'one' ELSE 'none' END f
                FROM long_sequence(4)
                """)
                .expectSize()
                .returns("""
                        x\ta\tb\tc\td\te\tf
                        1\tone\tone\t\t\tfirst\tone
                        2\tzero\tother\ttwo\t\trest\tnone
                        3\tone\tone\t\tthree\trest\tnone
                        4\tother\tother\t\t\trest\tnone
                        """);
    }

    @Test
    public void testSimpleCaseWithUnaryOperand() throws Exception {
        assertQuery("""
                SELECT
                    x,
                    CASE -x WHEN -1 THEN 'minus one' WHEN -3 THEN 'minus three' ELSE 'other' END a,
                    10 - CASE -x WHEN -2 THEN 1 ELSE 0 END b,
                    CASE ~x WHEN -3 THEN 'two' END c
                FROM long_sequence(4)
                """)
                .expectSize()
                .returns("""
                        x\ta\tb\tc
                        1\tminus one\t10\t
                        2\tother\t9\ttwo
                        3\tminus three\t10\t
                        4\tother\t10\t
                        """);
    }

    @Test
    public void testSingleCharSymbol() throws Exception {
        assertQuery("""
                SELECT category,\s
                  CASE
                    WHEN category = 'W' THEN true
                    ELSE false
                  END AS res
                FROM tab""")
                .ddl("create table tab as (" +
                        "select rnd_char()::symbol as category" +
                        " from long_sequence(10)" +
                        ")")
                .expectSize()
                .returns("""
                        category\tres
                        V\tfalse
                        T\tfalse
                        J\tfalse
                        W\ttrue
                        C\tfalse
                        P\tfalse
                        S\tfalse
                        W\ttrue
                        H\tfalse
                        Y\tfalse
                        """);
    }

    @Test
    public void testStr() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_str() a," +
                        " rnd_str() b," +
                        " rnd_str() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\tWCPS
                        474\t
                        454\t
                        -666\tULOFJGE
                        -574\tYICCXZOUIC
                        -303\tYCTGQO
                        355\t
                        692\t
                        -743\tLJU
                        36\t
                        0\t
                        799\t
                        650\t
                        -760\tGXHFVWSWSR
                        -605\tUKL
                        -554\tNPH
                        -201\tTNLE
                        623\t
                        -341\tXBHYSBQYMI
                        386\t
                        """);
    }

    @Test
    public void testStrOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_str() a," +
                        " rnd_str() b," +
                        " rnd_str() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\tWCPS
                        474\tYQEHBH
                        454\tUED
                        -666\tULOFJGE
                        -574\tYICCXZOUIC
                        -303\tYCTGQO
                        355\tSMSSUQ
                        692\tIHVL
                        -743\tLJU
                        36\tRGIIHYH
                        0\tIFOUSZM
                        799\tWNWIFFLR
                        650\tFKWZ
                        -760\tGXHFVWSWSR
                        -605\tUKL
                        -554\tNPH
                        -201\tTNLE
                        623\tZSLQVFGPP
                        -341\tXBHYSBQYMI
                        386\tDVRVNGS
                        """);
    }

    @Test
    public void testStringToVarcharCast() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else 'foo'::string\
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_varchar() a," +
                        " rnd_varchar() b," +
                        " rnd_varchar() c" +
                        " from long_sequence(5)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t&BT+
                        363\tfoo
                        367\tfoo
                        895\tfoo
                        -6\t1W씌䒙\uD8F2\uDE8E>
                        """);
    }

    @Test
    public void testTimestamp() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " timestamp_sequence(0, 10) a," +
                        " timestamp_sequence_ns(3000, 100000) b," +
                        " timestamp_sequence(6, 100) c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t1970-01-01T00:00:00.000000000Z
                        118\t1970-01-01T00:00:00.000103000Z
                        833\t
                        -771\t1970-01-01T00:00:00.000030000Z
                        701\t
                        -339\t1970-01-01T00:00:00.000050000Z
                        242\t
                        671\t
                        706\t
                        -48\t1970-01-01T00:00:00.000090000Z
                        -516\t1970-01-01T00:00:00.000100000Z
                        -972\t1970-01-01T00:00:00.000110000Z
                        -714\t1970-01-01T00:00:00.000120000Z
                        -703\t1970-01-01T00:00:00.000130000Z
                        481\t
                        512\t
                        116\t1970-01-01T00:00:00.001603000Z
                        97\t
                        -405\t1970-01-01T00:00:00.000180000Z
                        474\t
                        """);
    }

    @Test
    public void testTimestampOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x < 0 then a
                        when x > 100 and x < 200 then b
                        else c
                    end\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " timestamp_sequence_ns(0, 10000) a," +
                        " timestamp_sequence(3, 100) b," +
                        " timestamp_sequence_ns(6000, 100000) c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tcase
                        -920\t1970-01-01T00:00:00.000000000Z
                        118\t1970-01-01T00:00:00.000103000Z
                        833\t1970-01-01T00:00:00.000206000Z
                        -771\t1970-01-01T00:00:00.000030000Z
                        701\t1970-01-01T00:00:00.000406000Z
                        -339\t1970-01-01T00:00:00.000050000Z
                        242\t1970-01-01T00:00:00.000606000Z
                        671\t1970-01-01T00:00:00.000706000Z
                        706\t1970-01-01T00:00:00.000806000Z
                        -48\t1970-01-01T00:00:00.000090000Z
                        -516\t1970-01-01T00:00:00.000100000Z
                        -972\t1970-01-01T00:00:00.000110000Z
                        -714\t1970-01-01T00:00:00.000120000Z
                        -703\t1970-01-01T00:00:00.000130000Z
                        481\t1970-01-01T00:00:00.001406000Z
                        512\t1970-01-01T00:00:00.001506000Z
                        116\t1970-01-01T00:00:00.001603000Z
                        97\t1970-01-01T00:00:00.001706000Z
                        -405\t1970-01-01T00:00:00.000180000Z
                        474\t1970-01-01T00:00:00.001906000Z
                        """);
    }

    @Test
    public void testUuidToVarcharCast() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table tanc as (" +
                            "select rnd_int() % 1000 x," +
                            " rnd_varchar() a," +
                            " rnd_varchar() b," +
                            " rnd_varchar() c" +
                            " from long_sequence(5)" +
                            ")"
            );

            assertQuery("""
                    select\s
                        x,
                        case
                            when x < 0 then a
                            when x > 100 and x < 200 then b
                            else 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid\
                        end\s
                    from tanc""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tcase
                            -920\t
                            363\ta0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11
                            367\ta0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11
                            895\ta0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11
                            -6\t
                            """);
        });
    }

    @Test
    public void testVarcharCast() throws Exception {
        assertQuery("""
                select\s
                    x,
                    case
                        when x = 97 then a
                        else ''\
                    end\s
                from x""")
                .ddl("create table x as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_varchar() a" +
                        " from long_sequence(5)" +
                        ")")
                .expectSize()
                .returns("""
                        x\tswitch
                        -920\t
                        706\t
                        -104\t
                        940\t
                        841\t
                        """);
    }

    @Test
    public void testWhenScalarBooleanSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("""
                    SELECT x FROM long_sequence(3)
                    WHERE x >= CASE WHEN (SELECT max(x) = 3 FROM long_sequence(3)) THEN 2 ELSE 1 END
                    """)
                    .noLeakCheck()
                    .returns("""
                            x
                            2
                            3
                            """);
            assertQuery("SELECT CASE WHEN (SELECT x > 1 FROM long_sequence(1)) THEN 1 WHEN (SELECT true) THEN 2 ELSE 3 END c")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            c
                            2
                            """);
            assertQuery("SELECT x, CASE WHEN (SELECT false) THEN 'a' ELSE 'b' END c FROM long_sequence(2)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tc
                            1\tb
                            2\tb
                            """);
            assertQuery("SELECT CASE WHEN (SELECT x FROM long_sequence(1)) THEN 1 ELSE 2 END c")
                    .noLeakCheck()
                    .fails(18, "BOOLEAN expected, found CURSOR");
        });
    }

    private void assertEverythingIsNull(String projection, String expected) throws Exception {
        assertQuery("SELECT " + String.format(projection, "(CASE WHEN lo IS NULL THEN NULL END)") + " FROM tnull")
                .noLeakCheck()
                .expectSize()
                .returns(expected);
        assertQuery("SELECT " + String.format(projection, "NULL") + " FROM tnull")
                .noLeakCheck()
                .expectSize()
                .returns(expected);
    }

    private void createNullTable() throws Exception {
        execute("""
                CREATE TABLE tnull (
                    lo INT, i INT, l LONG, d DOUBLE, s STRING, v VARCHAR, sym SYMBOL,
                    ts TIMESTAMP, dt DATE, u UUID, ip IPv4
                )""");
        execute("""
                INSERT INTO tnull VALUES
                    (1, 1, 1, 1.5, 'ab', 'ab', 'ab', '2020-01-01', '2020-01-01', '11111111-1111-1111-1111-111111111111', '1.2.3.4'),
                    (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
                """);
    }

    // Compares the query with the same query spelling each all-NULL CASE as the NULL literal: the
    // rows, each column's name and type.
    private static void assertAsNullLiteral(String template) throws SqlException {
        assertSameResult(withNullLiteral(template), withCase(template), true);
    }

    private static void assertCount(long expected, String countSql) throws SqlException {
        assertTypedRows(countSql, "count:LONG\n" + expected + "\n");
    }

    private static void assertSameResult(String expectedSql, String actualSql, boolean isTypeCompared) throws SqlException {
        final StringSink expected = new StringSink();
        final StringSink actual = new StringSink();
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            if (isTypeCompared) {
                printTypedRows(compiler, expectedSql, expected);
                printTypedRows(compiler, actualSql, actual);
            } else {
                TestUtils.printSql(compiler, sqlExecutionContext, expectedSql, expected);
                TestUtils.printSql(compiler, sqlExecutionContext, actualSql, actual);
            }
        }
        TestUtils.assertEquals(actualSql, expected, actual);
    }

    // Asserts rows of types the cursor comparison does not handle (NULL, INTERVAL) and of empty
    // results, whose column types a printed header alone does not show.
    private static void assertTypedRows(String sql, String expected) throws SqlException {
        final StringSink actual = new StringSink();
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            printTypedRows(compiler, sql, actual);
        }
        TestUtils.assertEquals(sql, expected, actual);
    }

    private static void createAllNullCaseTable() throws SqlException {
        // x is positive, negative and NULL, so the CASE condition is TRUE, FALSE and NULL on some row
        execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO t VALUES
                  ('2026-04-01T00:00:00.000000Z', 'A', 1),
                  ('2026-04-01T00:30:00.000000Z', 'B', -1),
                  ('2026-04-01T01:00:00.000000Z', NULL, NULL),
                  ('2026-04-01T01:30:00.000000Z', 'A', 3)""");
        drainWalQueue();
    }

    // Prints the header as name:TYPE and the rows as CursorPrinter prints them.
    private static void printTypedRows(SqlCompiler compiler, String sql, StringSink sink) throws SqlException {
        sink.clear();
        try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            final RecordMetadata metadata = factory.getMetadata();
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                if (i > 0) {
                    sink.put('\t');
                }
                sink.put(metadata.getColumnName(i)).put(':').put(ColumnType.nameOf(metadata.getColumnType(i)));
            }
            sink.put('\n');
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final Record record = cursor.getRecord();
                while (cursor.hasNext()) {
                    CursorPrinter.println(record, metadata, sink);
                }
            }
        }
    }

    private static String withCase(String template) {
        return NULL_CASE_MARKER.matcher(template).replaceAll(
                match -> "(CASE WHEN " + (match.group(1) != null ? match.group(1) : "x") + " > 0 THEN NULL END)"
        );
    }

    private static String withNullLiteral(String template) {
        return NULL_CASE_MARKER.matcher(template).replaceAll("NULL");
    }
}
