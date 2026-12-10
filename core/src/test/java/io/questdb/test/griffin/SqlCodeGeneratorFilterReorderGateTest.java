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

import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.regex.MatchSymbolFunctionFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinAtom;
import io.questdb.griffin.engine.join.AsyncWindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilterContext;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncStreamGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncTopKRecordCursorFactory;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.function.IntFunction;

/**
 * SqlCodeGenerator lets BooleanFilterReorderer move a conjunct ahead of the ones written before it
 * only in a filter whose records are rows of page frames: a table scan, a filter over one, or a join
 * of two such inputs. Their columns hold stored values, so a conjunct that cannot fail on a stored
 * value cannot fail there. A subquery, a projection, GROUP BY, a window function, LIMIT or UNNEST
 * compute a column when a filter reads it, and the computation can fail on a row that a conjunct
 * written before it rejects: a filter over such records keeps the order the user wrote. A worker
 * copy of a filter compiles to the order of its owner, whose per-execution state it takes by
 * position.
 */
public class SqlCodeGeneratorFilterReorderGateTest extends AbstractCairoTest {
    // Each of the two symbol regexes moves ahead of the VARCHAR regex, which costs more. The symbol
    // regexes scan the dictionary when the cursor opens; a copy whose conjuncts sit at the owner's
    // positions takes the owner's keys and scans nothing.
    private static final String FILTER = "v ~ 'x' AND sym ~ 'a' AND sym2 ~ 'b'";
    private static final int WORKER_COUNT = 4;

    @Test
    public void testGuardedThrowerInWindowJoinFilterOverComputedMaster() throws Exception {
        assertMemoryLeak(() -> {
            createGuardedTable();
            // The WINDOW JOIN's master computes y = s + 1, which fails on row 2's 'abc'. The guard
            // admits a master row only next to a b row whose tags concatenate to a text that starts
            // with 'ok': row 1 with any b, and row 4, whose tag is NULL, with b = 1. Written order
            // never computes y on row 2. Counts by hand: a = 1 (y = 13) sees b = 1 and b = 2 in both
            // windows, and only b = 2 (x = 1) has x < 13; row 4's y is NULL, which no x is below.
            // A fixed window and one whose lower bound a master column sets compile the join filter
            // at two sites.
            final String[][] ranges = {
                    {"90 MINUTE PRECEDING AND 90 MINUTE FOLLOWING", "window lo: 5400000000 preceding"},
                    {"a.id HOURS PRECEDING AND 90 MINUTE FOLLOWING", "window lo: dynamic"}
            };
            for (String[] range : ranges) {
                final String from = "SELECT a.id, count() c FROM (SELECT id, tag, s + 1 y, ts FROM t LIMIT 10) a WINDOW JOIN t b ON ";
                final String window = " RANGE BETWEEN " + range[0] + " EXCLUDE PREVAILING";
                final String query = from + "(concat(a.tag, b.tag) ~ '^ok' AND a.y > b.x)" + window;
                // The join returns a row per row of its master, whose LIMIT knows its size.
                assertQuery(query)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(range[1], "join filter: (concat([a.tag,b.tag]) ~ ^ok and b.x<a.y)")
                        .returns("""
                                id\tc
                                1\t1
                                2\t0
                                3\t0
                                4\t0
                                """);
                assertSqlCursors(from + "(CASE WHEN concat(a.tag, b.tag) ~ '^ok' THEN a.y > b.x ELSE false END)" + window, query);
            }
        });
    }

    @Test
    public void testGuardedThrowerOverComputedJoinMaster() throws Exception {
        assertMemoryLeak(() -> {
            createGuardedTable();
            // The join's master computes y = s + 1, which fails on row 2's 'abc'. The ON guard
            // a.tag = 'ok' rejects row 2 before y is read, so written order never computes it there.
            // For a = 1 (y = 13) only b = 2 (x = 1) has x < 13; the other rows of a match nothing.
            final String query = """
                    SELECT a.id, b.id FROM (SELECT id, tag, s + 1 y FROM t LIMIT 10) a
                    LEFT JOIN t b ON a.tag = 'ok' AND a.y > b.x
                    """;
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: (a.tag='ok' and b.x<a.y)")
                    .returns("""
                            id\tid1
                            1\t2
                            2\tnull
                            3\tnull
                            4\tnull
                            """);
            assertSqlCursors(
                    """
                            SELECT a.id, b.id FROM (SELECT id, tag, s + 1 y FROM t LIMIT 10) a
                            LEFT JOIN t b ON CASE WHEN a.tag = 'ok' THEN a.y > b.x ELSE false END
                            """,
                    query
            );
        });
    }

    @Test
    public void testGuardedThrowerOverFilteredComputedJoinMaster() throws Exception {
        assertMemoryLeak(() -> {
            createGuardedTable();
            // The join's master is a Filter, but over the LIMIT subquery that computes y = s + 1,
            // not over page frames, so the ON clause keeps written order: the guard a.tag = 'ok'
            // rejects row 2 before y fails on its 'abc'. id > 0 keeps every row of t; for a = 1
            // (y = 13) only b = 2 (x = 1) has x < 13.
            final String query = """
                    SELECT a.id, b.id FROM (SELECT * FROM (SELECT id, tag, s + 1 y FROM t LIMIT 10) WHERE id > 0) a
                    LEFT JOIN t b ON a.tag = 'ok' AND a.y > b.x
                    """;
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: (a.tag='ok' and b.x<a.y)", "Filter filter: 0<id")
                    .returns("""
                            id\tid1
                            1\t2
                            2\tnull
                            3\tnull
                            4\tnull
                            """);
            assertSqlCursors(
                    """
                            SELECT a.id, b.id FROM (SELECT * FROM (SELECT id, tag, s + 1 y FROM t LIMIT 10) WHERE id > 0) a
                            LEFT JOIN t b ON CASE WHEN a.tag = 'ok' THEN a.y > b.x ELSE false END
                            """,
                    query
            );
        });
    }

    @Test
    public void testGuardedThrowerOverTemporalJoins() throws Exception {
        assertMemoryLeak(() -> {
            createGuardedTable();
            // LT JOIN pairs each row with the latest row before it: (1, null), (2, 1), (3, 2), (4, 3).
            // The guard rejects b = 2's 'abc' before b.s is read as a number; of the other pairs only
            // b = 1's 12 is greater than 5.
            assertQuery("SELECT a.id, b.id FROM t a LT JOIN t b WHERE b.s ~ '^[0-9]+$' AND b.s > 5")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: (b.s ~ ^[0-9]+$ and 5<b.s)")
                    .returns("""
                            id\tid1
                            2\t1
                            """);
            // SPLICE JOIN of a table with itself pairs each row with itself: one row per timestamp.
            assertQuery("SELECT a.id, b.id FROM t a SPLICE JOIN t b WHERE b.s ~ '^[0-9]+$' AND b.s > 5")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: (b.s ~ ^[0-9]+$ and 5<b.s)")
                    .returns("""
                            id\tid1
                            1\t1
                            """);
        });
    }

    @Test
    public void testParquetColumnsConvertedByAlterKeepCostOrder() throws Exception {
        assertMemoryLeak(() -> {
            // A Parquet partition keeps the VARCHAR values; the record converts them to the new
            // type when a filter reads them and reads a value that does not convert as NULL. So
            // 5 < c cannot fail on any row and moves ahead of the regex.
            // Each row: the new type, values 2 to 5 for ids 2 to 5 (ids 1 and 6 hold 'abc' and 'xyz'),
            // the bound and its rendering. ids 1, 2, 4, 5 and 6 match ^v; c is NULL for 'abc' and
            // 'xyz', and of the rest only ids 2 and 5 hold a value above the bound.
            final String[][] types = {
                    {"INT", "7", "9", "3", "8", "5", "5<c"},
                    {"LONG", "7", "9", "3", "8", "5", "5<c"},
                    {"DOUBLE", "7.5", "9.5", "3.5", "8.5", "5", "5<c"},
                    {"TIMESTAMP", "2024-06-01", "2024-07-01", "2024-01-01", "2024-05-01", "'2024-03-01'", "2024-03-01T00:00:00.000000Z<c"}
            };
            for (String[] type : types) {
                execute("CREATE TABLE tp (id INT, tag VARCHAR, c VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute(
                        "INSERT INTO tp VALUES " +
                                "(1, 'valid', 'abc', '2024-01-01T00:00:00.000000Z'), " +
                                "(2, 'valid', '" + type[1] + "', '2024-01-01T01:00:00.000000Z'), " +
                                "(3, 'other', '" + type[2] + "', '2024-01-01T02:00:00.000000Z'), " +
                                "(4, 'v2', '" + type[3] + "', '2024-01-01T03:00:00.000000Z'), " +
                                "(5, 'valid', '" + type[4] + "', '2024-01-02T00:00:00.000000Z'), " +
                                "(6, 'valid', 'xyz', '2024-01-02T01:00:00.000000Z')"
                );
                execute("ALTER TABLE tp CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
                execute("ALTER TABLE tp ALTER COLUMN c TYPE " + type[0]);
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    assertQuery("SELECT id FROM tp WHERE tag ~ '^v' AND c > " + type[5])
                            .noLeakCheck()
                            .withPlanContaining("filter: (" + type[6] + " and tag ~ ^v)")
                            .returns("""
                                    id
                                    2
                                    5
                                    """);
                }
                execute("DROP TABLE tp");
            }
        });
    }

    @Test
    public void testReorderGateAllowsPageFrameInputs() throws Exception {
        assertMemoryLeak(() -> {
            createGuardedTable();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            // Rows by hand: tag ~ 'o' holds for id 1 ('ok'), tag ~ 'a' for 2 ('bad') and 3 ('valid'),
            // tag ~ 'v' for 3 alone; row 4 is NULL in every column but id and ts.
            assertQuery("SELECT id FROM t WHERE tag ~ 'o' AND id > 0")
                    .noLeakCheck()
                    .withPlanContaining("Async Filter", "filter: (0<id and tag ~ o)")
                    .returns("id\n1\n");
            assertQuery("SELECT id FROM t WHERE tag ~ 'a' AND id > 0 LATEST ON ts PARTITION BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("filter: (0<id and tag ~ a)")
                    .returns("id\n2\n3\n");
            assertQuery("SELECT sym, count() c FROM t WHERE tag ~ 'a' AND id > 0 GROUP BY sym ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("filter: (0<id and tag ~ a)")
                    .returns("sym\tc\na\t1\nb\t1\n");
            assertQuery("SELECT id FROM t WHERE tag ~ 'a' AND id > 0 ORDER BY x DESC LIMIT 2")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async Top K", "filter: (0<id and tag ~ a)")
                    .returns("id\n3\n2\n");

            // JIT compiles the written expression and the Java filter beside it runs in cost order.
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            assertQuery("SELECT id FROM t WHERE x * 2 > 0 AND id > 0")
                    .noLeakCheck()
                    .withPlanContaining("Async JIT Filter", "filter: (0<id and 0<x*2)")
                    .returns("id\n1\n2\n3\n");
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);

            // An index scan of a table.
            execute("CREATE TABLE ti AS (SELECT id, tag, sym isym, ts FROM t) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE ti ALTER COLUMN isym ADD INDEX");
            assertQuery("SELECT id FROM ti WHERE isym = 'a' AND tag ~ 'a' AND id > 0")
                    .noLeakCheck()
                    .withPlanContaining("filter: (0<id and tag ~ a)")
                    .returns("id\n3\n");

            // A table with a Parquet partition.
            execute("CREATE TABLE tq AS (SELECT * FROM t) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tq (id, tag, ts) VALUES (5, 'vat', '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE tq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            assertQuery("SELECT id FROM tq WHERE tag ~ 'a' AND id > 0")
                    .noLeakCheck()
                    .withPlanContaining("filter: (0<id and tag ~ a)")
                    .returns("id\n2\n3\n5\n");

            // A Parquet file that read_parquet() scans: t's only partition, rows 1 to 4.
            execute("CREATE TABLE tr AS (SELECT id, tag, ts FROM t) TIMESTAMP(ts) PARTITION BY DAY");
            encodeTable("tr", "tr.parquet");
            final String savedInputRoot = inputRoot;
            // read_parquet() reads files under the input root only
            inputRoot = root;
            try {
                assertQuery("SELECT id FROM read_parquet('tr.parquet') WHERE tag ~ 'a' AND id > 0")
                        .noLeakCheck()
                        .withPlanContaining("filter: (0<id and tag ~ a)", "parquet page frame scan")
                        .returns("id\n2\n3\n");
            } finally {
                inputRoot = savedInputRoot;
            }

            // Join filters over two tables: a nested loop LEFT, RIGHT and FULL join, the residual ON
            // of a hash LEFT, RIGHT and FULL join, and a filter after a LEFT, CROSS and ASOF join.
            assertQuery("SELECT a.id, b.id FROM t a LEFT JOIN t b ON a.tag ~ 'v' AND a.id >= b.id")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Nested Loop Left Join", "filter: (a.id>=b.id and a.tag ~ v)")
                    .returns("id\tid1\n1\tnull\n2\tnull\n3\t1\n3\t2\n3\t3\n4\tnull\n");
            assertQuery("SELECT a.id, b.id FROM t a RIGHT JOIN t b ON b.tag ~ 'v' AND a.id >= b.id ORDER BY b.id, a.id")
                    .noLeakCheck()
                    .withPlanContaining("Nested Loop Right Join", "filter: (a.id>=b.id and b.tag ~ v)")
                    .returns("id\tid1\nnull\t1\nnull\t2\n3\t3\n4\t3\nnull\t4\n");
            assertQuery("SELECT a.id, b.id FROM t a FULL JOIN t b ON a.tag ~ 'v' AND a.id >= b.id ORDER BY a.id, b.id")
                    .noLeakCheck()
                    .withPlanContaining("Nested Loop Full Join", "filter: (a.id>=b.id and a.tag ~ v)")
                    .returns("id\tid1\nnull\t4\n1\tnull\n2\tnull\n3\t1\n3\t2\n3\t3\n4\tnull\n");
            assertQuery("SELECT a.id, b.id FROM t a LEFT JOIN t b ON a.id = b.id AND a.tag ~ 'v' AND a.x >= b.x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: (a.x>=b.x and a.tag ~ v)")
                    .returns("id\tid1\n1\tnull\n2\tnull\n3\t3\n4\tnull\n");
            assertQuery("SELECT a.id, b.id FROM t a RIGHT JOIN t b ON a.id = b.id AND b.tag ~ 'v' AND a.x >= b.x ORDER BY b.id")
                    .noLeakCheck()
                    .withPlanContaining("filter: (a.x>=b.x and b.tag ~ v)")
                    .returns("id\tid1\nnull\t1\nnull\t2\n3\t3\nnull\t4\n");
            assertQuery("SELECT a.id, b.id FROM t a FULL JOIN t b ON a.id = b.id AND a.tag ~ 'v' AND a.x >= b.x ORDER BY a.id, b.id")
                    .noLeakCheck()
                    .withPlanContaining("filter: (a.x>=b.x and a.tag ~ v)")
                    .returns("id\tid1\nnull\t1\nnull\t2\nnull\t4\n1\tnull\n2\tnull\n3\t3\n4\tnull\n");
            assertQuery("SELECT a.id, b.id FROM t a LEFT JOIN t b ON a.id = b.id WHERE b.tag ~ 'v' AND b.x > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: (0<b.x and b.tag ~ v)")
                    .returns("id\tid1\n3\t3\n");
            // 'idv' occurs only in 'validvalid'.
            assertQuery("SELECT a.id, b.id FROM t a CROSS JOIN t b WHERE concat(a.tag, b.tag) ~ 'idv' AND a.id >= b.id")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: (a.id>=b.id and concat([a.tag,b.tag]) ~ idv)")
                    .returns("id\tid1\n3\t3\n");
            assertQuery("SELECT a.id, b.id FROM t a ASOF JOIN t b WHERE concat(a.tag, b.tag) ~ 'idv' AND a.id >= b.id")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: (a.id>=b.id and concat([a.tag,b.tag]) ~ idv)")
                    .returns("id\tid1\n3\t3\n");

            // The same join over two filtered tables, Async Filter inputs, then serial ones. The query
            // reads every column of each input, so no projection sits between the join and a filter.
            execute("CREATE TABLE tf AS (SELECT id, tag, x FROM t)");
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelFilterEnabled(isParallel);
                assertQuery(
                        """
                                SELECT * FROM (SELECT * FROM tf WHERE x > 0) a
                                LEFT JOIN (SELECT * FROM tf WHERE x > 0) b ON a.tag ~ 'v' AND a.id >= b.id
                                """
                )
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("filter: (a.id>=b.id and a.tag ~ v)", isParallel ? "Async Filter" : "Filter filter: 0<x")
                        .returns("""
                                id\ttag\tx\tid1\ttag1\tx1
                                1\tok\t7288\tnull\t\tnull
                                2\tbad\t1\tnull\t\tnull
                                3\tvalid\t50\t1\tok\t7288
                                3\tvalid\t50\t2\tbad\t1
                                3\tvalid\t50\t3\tvalid\t50
                                """);
                assertQuery("SELECT id FROM t WHERE tag ~ 'o' AND id > 0")
                        .noLeakCheck()
                        .withPlanContaining("filter: (0<id and tag ~ o)")
                        .returns("id\n1\n");
            }
            sqlExecutionContext.setParallelFilterEnabled(true);

            // A WINDOW JOIN's join filter reads the master's and the slave's rows. Counts by hand
            // over b's rows with tag ~ 'a' (2 at 01:00 and 3 at 02:00) within 90 minutes.
            assertQuery(
                    """
                            SELECT a.id, count() c FROM t a
                            WINDOW JOIN t b ON (b.tag ~ 'a' AND b.x > 0)
                            RANGE BETWEEN 90 MINUTE PRECEDING AND 90 MINUTE FOLLOWING EXCLUDE PREVAILING
                            """
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("join filter: (0<b.x and b.tag ~ a)")
                    .returns("id\tc\n1\t1\n2\t2\n3\t2\n4\t1\n");
            // A window whose bound a master column sets: a.id hours back to the current row.
            assertQuery(
                    """
                            SELECT a.id, count() c FROM t a
                            WINDOW JOIN t b ON (b.tag ~ 'a' AND b.x > 0)
                            RANGE BETWEEN a.id HOURS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                            """
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("window lo: dynamic", "join filter: (0<b.x and b.tag ~ a)")
                    .returns("id\tc\n1\t0\n2\t1\n3\t2\n4\t2\n");

            // The fused hash join GROUP BY reads the page frames of both inputs: the ON condition over
            // the build and the WHERE after the join run in cost order. vc <> 'xa' and v > 15 keep
            // b's ids 2, 3 and 4. r holds ids 0 to 4 eight times each, g the parity of the row
            // number, so each id of b joins four rows of each g.
            execute("CREATE TABLE p (id INT, k INT)");
            execute("INSERT INTO p VALUES (1, 1), (2, 1), (3, 2), (4, 2)");
            execute("CREATE TABLE b (id INT, vc VARCHAR, v DOUBLE)");
            execute("INSERT INTO b VALUES (1, 'xa', 10.0), (2, 'xb', 20.0), (3, 'ya', 30.0), (4, 'xc', 40.0)");
            execute("CREATE TABLE r AS (SELECT (x % 5)::INT id, (x % 2)::INT g FROM long_sequence(40))");
            try (SqlExecutionContextImpl context = workerContext()) {
                context.setParallelGroupByEnabled(true);
                context.setParallelHashJoinGroupByEnabled(true);
                assertQuery("SELECT p.k, count(*) c, count(b.id) m FROM p LEFT JOIN b ON p.id = b.id AND b.vc <> 'xa' AND b.v > 15 ORDER BY k")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("Async Hash Join Group By", "buildOnFilter: (15<v and vc!='xa')")
                        .returns("k\tc\tm\n1\t2\t1\n2\t2\t2\n");
                // Of b's values only '20.0' holds a 2, so the WHERE keeps the rows that join b's id 2.
                assertQuery("SELECT r.g, count() n FROM r LEFT JOIN b ON r.id = b.id WHERE b.v::VARCHAR ~ '2' AND b.v > 15 ORDER BY r.g")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("Async Hash Join Group By", "postJoinFilter: (15<b.v and b.v::varchar ~ 2)")
                        .returns("g\tn\n0\t4\n1\t4\n");
            }
        });
    }

    @Test
    public void testReorderGateOverJoinOutputsWithoutColumns() throws Exception {
        assertMemoryLeak(() -> {
            createGuardedTable();
            execute("CREATE TABLE tw AS (SELECT id, sym, x, ts FROM t WHERE id < 4) TIMESTAMP(ts) PARTITION BY DAY");
            // A WHERE that compiles to a constant over a join keeps the join or empties it.
            assertQuery("SELECT a.id FROM tw a JOIN tw b ON a.id = b.id WHERE 1 = 0")
                    .noLeakCheck()
                    .withPlanContaining("Empty table")
                    .returns("id\n");
            assertQuery("SELECT a.id FROM tw a JOIN tw b ON a.id = b.id WHERE 2 > 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns("id\n1\n2\n3\n");

            // Conditions over bind variables alone run after the last join. A WINDOW JOIN outputs
            // aggregates over its slave, which no page frame holds, so they keep written order there,
            // while after a join of two page-frame inputs they run in cost order. Each row of tw joins
            // itself, the only row of its sym within 90 minutes.
            bindVariableService.clear();
            bindVariableService.setStr(0, "x");
            bindVariableService.setInt(1, 3);
            assertQuery(
                    """
                            SELECT a.id, count() c FROM tw a
                            WINDOW JOIN tw b ON (a.sym = b.sym)
                            RANGE BETWEEN 90 MINUTE PRECEDING AND 90 MINUTE FOLLOWING EXCLUDE PREVAILING
                            WHERE $1 ~ 'x' AND $2 > 0
                            """
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: ($0::string ~ x and 0<$1::int)")
                    .returns("id\tc\n1\t1\n2\t1\n3\t1\n");
            assertQuery("SELECT a.id, b.id FROM tw a JOIN tw b ON a.id = b.id WHERE $1 ~ 'x' AND $2 > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: (0<$1::int and $0::string ~ x)")
                    .returns("id\tid1\n1\t1\n2\t2\n3\t3\n");
            // A WINDOW JOIN whose ON is constantly false adds NULL aggregates to the master's page
            // frames, so the conditions after it run in cost order.
            assertQuery(
                    """
                            SELECT a.*, first(b.x) f FROM tw a
                            WINDOW JOIN tw b ON (1 = 0)
                            RANGE BETWEEN 90 MINUTE PRECEDING AND 90 MINUTE FOLLOWING EXCLUDE PREVAILING
                            WHERE $1 ~ 'x' AND $2 > 0
                            """
            )
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlanContaining("ExtraNullColumnRecord", "filter: (0<$1::int and $0::string ~ x)")
                    .returns("""
                            id\tsym\tx\tts\tf
                            1\ta\t7288\t2024-01-01T00:00:00.000000Z\tnull
                            2\tb\t1\t2024-01-01T01:00:00.000000Z\tnull
                            3\ta\t50\t2024-01-01T02:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testReorderGateKeepsWrittenOrderOverComputedRecords() throws Exception {
        assertMemoryLeak(() -> {
            createGuardedTable();
            // Each query reads a column that a subquery computes from a row of t: a[idx], which fails
            // on row 2's index 0, or s + 1, which fails on row 2's 'abc'. The guard written before the
            // conjunct over that column rejects row 2, so written order never computes it there.
            // Expected rows by hand; the CASE spelling of the pair is the independent reference.
            final String[][] cases = {
                    {
                            "SELECT id FROM (SELECT id, tag, a[idx] x FROM t LIMIT 10) WHERE tag = 'valid' AND x > 5",
                            "filter: (tag='valid' and 5<x)",
                            "SELECT id FROM (SELECT id, tag, a[idx] x FROM t LIMIT 10) WHERE CASE WHEN tag = 'valid' THEN x > 5 ELSE false END",
                            "id\n3\n"
                    },
                    {
                            "SELECT id FROM (SELECT id, tag, s + 1 y FROM t LIMIT 10) WHERE tag = 'ok' AND y > 5",
                            "filter: (tag='ok' and 5<y)",
                            "SELECT id FROM (SELECT id, tag, s + 1 y FROM t LIMIT 10) WHERE CASE WHEN tag = 'ok' THEN y > 5 ELSE false END",
                            "id\n1\n"
                    },
                    {
                            "WITH q AS (SELECT id, tag, s + 1 y FROM t LIMIT 10) SELECT id FROM q WHERE tag LIKE '%o%' AND y > 5",
                            "filter: (tag like %o% and 5<y)",
                            "WITH q AS (SELECT id, tag, s + 1 y FROM t LIMIT 10) SELECT id FROM q WHERE CASE WHEN tag LIKE '%o%' THEN y > 5 ELSE false END",
                            "id\n1\n"
                    },
                    {
                            "SELECT id FROM (SELECT id, tag, s + 1 y, row_number() OVER () rn FROM t) WHERE tag = 'ok' AND y > 5",
                            "filter: (tag='ok' and 5<y)",
                            "SELECT id FROM (SELECT id, tag, s + 1 y, row_number() OVER () rn FROM t) WHERE CASE WHEN tag = 'ok' THEN y > 5 ELSE false END",
                            "id\n1\n"
                    },
                    {
                            "SELECT id FROM (SELECT id, tag, s + 1 y FROM t ORDER BY id LIMIT 10) WHERE tag = 'ok' AND y > 5",
                            "filter: (tag='ok' and 5<y)",
                            "SELECT id FROM (SELECT id, tag, s + 1 y FROM t ORDER BY id LIMIT 10) WHERE CASE WHEN tag = 'ok' THEN y > 5 ELSE false END",
                            "id\n1\n"
                    },
                    {
                            "SELECT t1.id FROM t t1 JOIN (SELECT id, tag, s + 1 y FROM t LIMIT 10) t2 ON t1.id = t2.id WHERE t2.tag = 'ok' AND t2.y > 5",
                            "filter: (tag='ok' and 5<y)",
                            "SELECT t1.id FROM t t1 JOIN (SELECT id, tag, s + 1 y FROM t LIMIT 10) t2 ON t1.id = t2.id WHERE CASE WHEN t2.tag = 'ok' THEN t2.y > 5 ELSE false END",
                            "id\n1\n"
                    },
                    {
                            "SELECT t1.id FROM t t1 LEFT JOIN (SELECT id, tag, s + 1 y FROM t LIMIT 10) t2 ON t1.id = t2.id AND t2.tag = 'ok' AND t2.y > 5",
                            "filter: (t2.tag='ok' and 5<t2.y)",
                            "SELECT t1.id FROM t t1 LEFT JOIN (SELECT id, tag, s + 1 y FROM t LIMIT 10) t2 ON t1.id = t2.id AND CASE WHEN t2.tag = 'ok' THEN t2.y > 5 ELSE false END",
                            "id\n1\n2\n3\n4\n"
                    }
            };
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                for (String[] c : cases) {
                    assertQuery(c[0])
                            .noLeakCheck()
                            .inferRandomAccess()
                            .withPlanContaining(c[1])
                            .returns(c[3]);
                    assertSqlCursors(c[2], c[0]);
                }
            }

            // A filter that the optimizer pushes into the scan of the subquery still runs in cost
            // order there; the filter over the computed y above the scan is alone.
            assertQuery("SELECT id FROM (SELECT id, tag, s + 1 y FROM t) WHERE tag ~ 'o' AND id > 0 AND y > 5")
                    .noLeakCheck()
                    .withPlanContaining("filter: (0<id and tag ~ o)")
                    .returns("id\n1\n");

            // GROUP BY output: max(tag) is 'valid' for a, 'bad' for b, NULL for the NULL key.
            assertQuery("SELECT * FROM (SELECT sym, max(tag) mt, count() c FROM t GROUP BY sym) WHERE mt ~ 'a' AND c > 0 ORDER BY sym")
                    .noLeakCheck()
                    .withPlanContaining("filter: (mt ~ a and 0<c)")
                    .returns("sym\tmt\tc\na\tvalid\t2\nb\tbad\t1\n");

            // UNNEST rows: (1, 1.0), (1, 7.0), (2, 1.0), (3, 9.0).
            assertQuery("SELECT t.id, u.val FROM t, UNNEST(t.a) u(val) WHERE u.val::VARCHAR ~ '7' AND u.val > 5")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: (u.val::varchar ~ 7 and 5<u.val)")
                    .returns("id\tval\n1\t7.0\n");

            // A third table joins the output of a join, which no page frame holds.
            assertQuery(
                    """
                            SELECT a.id FROM t a JOIN t b ON a.id = b.id JOIN t c ON b.id = c.id
                            WHERE concat(a.tag, c.tag) ~ 'oko' AND a.x <= c.x
                            """
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: (concat([a.tag,c.tag]) ~ oko and c.x>=a.x)")
                    .returns("id\n1\n");
        });
    }

    @Test
    public void testWorkerFilterCopiesTakeOwnerOrder() throws Exception {
        assertMemoryLeak(() -> {
            createWorkerTables();
            try (SqlExecutionContextImpl context = workerContext()) {
                // ids 30 and 60 pass FILTER: v = 'x' for multiples of 5, sym = 'a' of 2, sym2 = 'b' of 3.
                context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                try (RecordCursorFactory factory = select("SELECT id FROM w WHERE " + FILTER, context)) {
                    final AsyncFilteredRecordCursorFactory filtered = unwrap(factory, AsyncFilteredRecordCursorFactory.class);
                    assertCopies("Async Filter", filtered.getFilter(), filtered.getAtom()::getFilter);
                    assertRowsAndScans(factory, context, "id\n30\n60\n", 2);
                }
                // A JIT filter that cannot run concurrently, so it gets copies: sym = 'a' and id > 0
                // move ahead of the arithmetic.
                context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                try (RecordCursorFactory factory = select("SELECT id FROM w WHERE x * 2 > 0 AND sym = 'a' AND id > 58", context)) {
                    final AsyncJitFilteredRecordCursorFactory filtered = unwrap(factory, AsyncJitFilteredRecordCursorFactory.class);
                    Assert.assertEquals("(sym='a' and 58<id and 0<x*2)", planOf(filtered.getFilter(), filtered));
                    assertCopies("Async JIT Filter", filtered.getFilter(), filtered.getAtom()::getFilter);
                    assertRowsAndScans(factory, context, "id\n60\n", 0);
                }
                context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);

                // Filters that a factory takes over from the Async Filter below it.
                try (RecordCursorFactory factory = select("SELECT id FROM w WHERE " + FILTER + " ORDER BY x DESC LIMIT 1", context)) {
                    final AsyncFilterContext filterContext = unwrap(factory, AsyncTopKRecordCursorFactory.class).getAtom().getFilterContext();
                    assertCopies("Top K", filterContext.getFilter(-1), filterContext::getFilter);
                    assertRowsAndScans(factory, context, "id\n60\n", 2);
                }
                try (RecordCursorFactory factory = select("SELECT sym, count() c FROM w WHERE " + FILTER + " GROUP BY sym", context)) {
                    final AsyncFilterContext filterContext = unwrap(factory, AsyncGroupByRecordCursorFactory.class).getAtom().getFilterContext();
                    assertCopies("Group By", filterContext.getFilter(-1), filterContext::getFilter);
                    assertRowsAndScans(factory, context, "sym\tc\na\t2\n", 2);
                }
                try (RecordCursorFactory factory = select("SELECT sum(x) s FROM w WHERE " + FILTER, context)) {
                    final AsyncFilterContext filterContext = unwrap(factory, AsyncGroupByNotKeyedRecordCursorFactory.class).getAtom().getFilterContext();
                    assertCopies("Group By not keyed", filterContext.getFilter(-1), filterContext::getFilter);
                    assertRowsAndScans(factory, context, "s\n90\n", 2);
                }
                try (RecordCursorFactory factory = select("SELECT ts, count() c FROM w WHERE " + FILTER, context)) {
                    final AsyncFilterContext filterContext = unwrap(factory, AsyncStreamGroupByRecordCursorFactory.class).getAtom().getFilterContext();
                    assertCopies("Stream Group By", filterContext.getFilter(-1), filterContext::getFilter);
                    assertRowsAndScans(factory, context, "ts\tc\n2024-01-01T14:30:00.000000Z\t1\n2024-01-02T05:30:00.000000Z\t1\n", 2);
                }
                // SAMPLE BY FILL(LINEAR) over the stream GROUP BY: 30 at 14:00 and 60 at 05:00 the next
                // day, and the linear fill steps by 2 per hour between them.
                final StringSink linear = new StringSink();
                linear.put("ts\ta\n");
                for (int hour = 0; hour < 16; hour++) {
                    linear.put("2024-01-0").put(hour < 10 ? 1 : 2).put('T');
                    final int clock = (14 + hour) % 24;
                    linear.put(clock < 10 ? "0" : "").put(clock).put(":00:00.000000Z\t").put(30 + 2 * hour).put(".0\n");
                }
                try (RecordCursorFactory factory = select("SELECT ts, avg(x) a FROM w WHERE " + FILTER + " SAMPLE BY 1h FILL(LINEAR)", context)) {
                    final AsyncFilterContext filterContext = unwrap(factory, AsyncStreamGroupByRecordCursorFactory.class).getAtom().getFilterContext();
                    assertCopies("SAMPLE BY FILL(LINEAR)", filterContext.getFilter(-1), filterContext::getFilter);
                    assertRowsAndScans(factory, context, linear.toString(), 2);
                }
                try (RecordCursorFactory factory = select("SELECT sym, count() c FROM w WHERE " + FILTER + " GROUP BY GROUPING SETS ((sym), ()) ORDER BY sym", context)) {
                    TestUtils.assertContains(plan(factory, context), "Async Group By workers: 4");
                    assertRowsAndScans(factory, context, "sym\tc\n\t2\na\t2\n", 2);
                }

                // A WINDOW JOIN takes over its master's filter, and compiles its own join filter.
                context.setParallelWindowJoinEnabled(true);
                for (String on : new String[]{"t.sym = p.sym AND p.v ~ 'x' AND p.x > 0", "p.v ~ 'x' AND p.x > 0"}) {
                    final String sql = "SELECT t.id, count() c FROM w t " +
                            "WINDOW JOIN w2 p ON (" + on + ") RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING EXCLUDE PREVAILING " +
                            "WHERE t.v ~ 'x' AND t.sym ~ 'a' AND t.sym2 ~ 'b'";
                    try (RecordCursorFactory factory = select(sql, context)) {
                        final AsyncWindowJoinAtom atom = on.startsWith("t.sym")
                                ? unwrap(factory, AsyncWindowJoinFastRecordCursorFactory.class).getAtom()
                                : unwrap(factory, AsyncWindowJoinRecordCursorFactory.class).getAtom();
                        assertCopies("window join filter " + on, atom.getJoinFilter(-1), atom::getJoinFilter);
                        // p.x > 0 moves ahead of the regex; the columns print by their index in the join.
                        final String joinFilter = planOf(atom.getJoinFilter(-1), null);
                        Assert.assertTrue(joinFilter, joinFilter.matches("\\(0<\\[column \\d+] and \\[column \\d+] ~ x\\)"));
                        assertCopies("window join master " + on, atom.getMasterFilter(-1), atom::getMasterFilter);
                        assertRowsAndScans(factory, context, "id\tc\n30\t1\n60\t1\n", 2);
                    }
                }

                // A HORIZON JOIN takes over the filters of its master and of each slave.
                context.setParallelHorizonJoinEnabled(true);
                final String horizon = "SELECT count() c FROM w t " +
                        "HORIZON JOIN (SELECT * FROM w2 WHERE " + FILTER + ") q ON (sym) LIST (0s, 1s) AS h " +
                        "WHERE t.v ~ 'x' AND t.sym ~ 'a' AND t.sym2 ~ 'b'";
                try (RecordCursorFactory factory = select(horizon, context)) {
                    TestUtils.assertContains(plan(factory, context), "Async Horizon Join workers: 4");
                    assertRowsAndScans(factory, context, "c\n4\n", 4);
                }
                final String multiHorizon = "SELECT count() c FROM w t " +
                        "HORIZON JOIN (SELECT * FROM w2 WHERE " + FILTER + ") q ON (sym) " +
                        "HORIZON JOIN (SELECT * FROM w2 WHERE " + FILTER + ") r ON (sym) LIST (0s, 1s) AS h " +
                        "WHERE t.v ~ 'x' AND t.sym ~ 'a' AND t.sym2 ~ 'b'";
                try (RecordCursorFactory factory = select(multiHorizon, context)) {
                    TestUtils.assertContains(plan(factory, context), "Async Multi Horizon Join workers: 4");
                    assertRowsAndScans(factory, context, "c\n4\n", 6);
                }
                // Without aggregates the HORIZON JOIN projects a row per master row and offset; q is
                // the row of w2 at the same timestamp, which carries the master's sym.
                final String projection = "SELECT t.ts, h.offset, q.x FROM w t " +
                        "HORIZON JOIN w2 q ON (sym) LIST (0s, 1s) AS h " +
                        "WHERE t.v ~ 'x' AND t.sym ~ 'a' AND t.sym2 ~ 'b'";
                try (RecordCursorFactory factory = select(projection, context)) {
                    TestUtils.assertContains(plan(factory, context), "Async Horizon Join Projection workers: 4");
                    assertRowsAndScans(factory, context, """
                            ts\toffset\tx
                            2024-01-01T14:30:00.000000Z\t0\t30
                            2024-01-01T14:30:00.000000Z\t1000000\t30
                            2024-01-02T05:30:00.000000Z\t0\t60
                            2024-01-02T05:30:00.000000Z\t1000000\t60
                            """, 2);
                }

                // The fused hash join GROUP BY takes over the filters of its probe and its build.
                context.setParallelGroupByEnabled(true);
                context.setParallelHashJoinGroupByEnabled(true);
                final String fused = "SELECT p.sym, count() c FROM (SELECT * FROM w WHERE " + FILTER + ") p " +
                        "JOIN (SELECT * FROM w2 WHERE " + FILTER + ") b ON p.id = b.id GROUP BY p.sym";
                try (RecordCursorFactory factory = select(fused, context)) {
                    TestUtils.assertContains(plan(factory, context), "Async Hash Join Group By workers: 4");
                    assertRowsAndScans(factory, context, "sym\tc\na\t2\n", 4);
                }

                // An indexed symbol scan, whose filter the table query compiles.
                try (RecordCursorFactory factory = select("SELECT id FROM wi WHERE isym LIKE 'a%' AND " + FILTER, context)) {
                    final AsyncFilteredRecordCursorFactory filtered = unwrap(factory, AsyncFilteredRecordCursorFactory.class);
                    assertCopies("indexed symbol scan", filtered.getFilter(), filtered.getAtom()::getFilter);
                    assertRowsAndScans(factory, context, "id\n30\n60\n", 2);
                }
                // A covering index serves the keys of a symbol pattern, and the residual filter, which
                // the workers cannot share, holds the rest: txt LIKE 'xx%' moves ahead of the regex.
                execute("CREATE TABLE wp (isym SYMBOL INDEX TYPE POSTING INCLUDE (txt), txt STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute(
                        """
                                INSERT INTO wp VALUES
                                    ('aa', 'xxaZbyy', 0),
                                    ('ab', 'nomatch', 1),
                                    ('ba', 'xxaZbyy', 2),
                                    ('aa', null, 3),
                                    (null, 'xxaZbyy', 4)
                                """
                );
                execute("INSERT INTO wp SELECT 'zz', 'nomatch', timestamp_sequence(5, 1) FROM long_sequence(200)");
                try (RecordCursorFactory factory = select("SELECT isym, txt FROM wp WHERE isym LIKE 'a%' AND txt ~ 'Z' AND txt LIKE 'xx%'", context)) {
                    TestUtils.assertContains(plan(factory, context), "AdaptiveSymbolPattern");
                    final AsyncFilteredRecordCursorFactory filtered = unwrap(factory, AsyncFilteredRecordCursorFactory.class);
                    final String ownerPlan = planOf(filtered.getFilter(), filtered);
                    Assert.assertTrue(ownerPlan, ownerPlan.endsWith(" and (txt like xx% and txt ~ Z)"));
                    assertCopies("symbol pattern residual", filtered.getFilter(), filtered.getAtom()::getFilter);
                    assertRowsAndScans(factory, context, "isym\ttxt\naa\txxaZbyy\n", 0);
                }
                // The residual joins the conjuncts other than the pattern last-first: the query above
                // reaches the reorderer in cost order already, and this one as
                // (txt ~ Z and txt like xx%), so only cost ordering puts txt LIKE 'xx%' first, in the
                // owner and in each copy.
                try (RecordCursorFactory factory = select("SELECT isym, txt FROM wp WHERE isym LIKE 'a%' AND txt LIKE 'xx%' AND txt ~ 'Z'", context)) {
                    TestUtils.assertContains(plan(factory, context), "AdaptiveSymbolPattern");
                    final AsyncFilteredRecordCursorFactory filtered = unwrap(factory, AsyncFilteredRecordCursorFactory.class);
                    final String ownerPlan = planOf(filtered.getFilter(), filtered);
                    Assert.assertTrue(ownerPlan, ownerPlan.endsWith(" and (txt like xx% and txt ~ Z)"));
                    assertCopies("symbol pattern residual written cheap first", filtered.getFilter(), filtered.getAtom()::getFilter);
                    assertRowsAndScans(factory, context, "isym\ttxt\naa\txxaZbyy\n", 0);
                }
            }
        });
    }

    private static void assertCopies(String label, Function owner, IntFunction<Function> copyAt) {
        Assert.assertNotNull(label, owner);
        final String ownerPlan = planOf(owner, null);
        for (int i = 0; i < WORKER_COUNT; i++) {
            final Function copy = copyAt.apply(i);
            Assert.assertNotNull(label + " copy " + i, copy);
            Assert.assertNotSame(label + " copy " + i, owner, copy);
            Assert.assertEquals(label + " copy " + i, ownerPlan, planOf(copy, null));
        }
    }

    // Opens the cursor once and counts the dictionary scans of the symbol regexes: the owner scans
    // once per regex, and each copy that takes the owner's keys by position scans nothing.
    private static void assertRowsAndScans(RecordCursorFactory factory, SqlExecutionContextImpl context, String expectedRows, long expectedScans) throws Exception {
        MatchSymbolFunctionFactory.testSymbolKeyScans.set(0);
        MatchSymbolFunctionFactory.isSymbolKeyScanCounterEnabled = true;
        final StringSink rows = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), rows);
        } finally {
            MatchSymbolFunctionFactory.isSymbolKeyScanCounterEnabled = false;
        }
        TestUtils.assertEquals(expectedRows, rows);
        Assert.assertEquals(expectedRows, expectedScans, MatchSymbolFunctionFactory.testSymbolKeyScans.get());
    }

    // Row 2 holds the values that fail a guarded conjunct, row 4 NULL in every column but id and ts.
    private static void createGuardedTable() throws Exception {
        execute(
                """
                        CREATE TABLE t (
                            id INT, s VARCHAR, tag VARCHAR, a DOUBLE[], idx INT, x INT, sym SYMBOL, ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """
        );
        execute(
                """
                        INSERT INTO t VALUES
                            (1, '12', 'ok', ARRAY[1.0, 7.0], 2, 7288, 'a', '2024-01-01T00:00:00.000000Z'),
                            (2, 'abc', 'bad', ARRAY[1.0], 0, 1, 'b', '2024-01-01T01:00:00.000000Z'),
                            (3, '3', 'valid', ARRAY[9.0], 1, 50, 'a', '2024-01-01T02:00:00.000000Z'),
                            (4, NULL, NULL, NULL, NULL, NULL, NULL, '2024-01-01T03:00:00.000000Z')
                        """
        );
    }

    // w and w2 hold ids 1 to 60 over two days, 30 minutes apart. v is 'x' for multiples of 5, sym 'a'
    // for multiples of 2 and sym2 'b' for multiples of 3, so FILTER passes ids 30 and 60.
    private static void createWorkerTables() throws Exception {
        execute("CREATE TABLE w (id INT, v VARCHAR, sym SYMBOL, sym2 SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute(
                """
                        INSERT INTO w
                        SELECT x::INT id,
                            CASE WHEN x % 5 = 0 THEN 'x' ELSE 'y' END::VARCHAR v,
                            CASE WHEN x % 2 = 0 THEN 'a' ELSE 'c' END::SYMBOL sym,
                            CASE WHEN x % 3 = 0 THEN 'b' ELSE 'd' END::SYMBOL sym2,
                            x::INT x,
                            timestamp_sequence('2024-01-01', 1_800_000_000L) ts
                        FROM long_sequence(60)
                        """
        );
        execute("CREATE TABLE w2 AS (SELECT * FROM w) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE wi AS (SELECT id, v, sym, sym2, sym isym, x, ts FROM w) TIMESTAMP(ts) PARTITION BY DAY");
        execute("ALTER TABLE wi ALTER COLUMN isym ADD INDEX");
    }

    private static String plan(RecordCursorFactory factory, SqlExecutionContextImpl context) {
        final TextPlanSink sink = new TextPlanSink();
        sink.of(factory, context);
        return sink.getSink().toString();
    }

    private static String planOf(Function filter, RecordCursorFactory factory) {
        final TextPlanSink sink = new TextPlanSink();
        if (factory != null) {
            sink.val(filter, factory);
        } else {
            sink.val(filter);
        }
        return sink.getSink().toString();
    }

    // Peels the wrappers the compiler puts over the factory under test, such as QueryProgress.
    private static <T extends RecordCursorFactory> T unwrap(RecordCursorFactory factory, Class<T> type) {
        final StringBuilder chain = new StringBuilder();
        RecordCursorFactory current = factory;
        while (!type.isInstance(current)) {
            chain.append(current.getClass().getSimpleName()).append(' ');
            Assert.assertNotNull(type.getSimpleName() + " not found in " + chain, current.getBaseFactory());
            current = current.getBaseFactory();
        }
        return type.cast(current);
    }

    private static SqlExecutionContextImpl workerContext() {
        final SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, WORKER_COUNT);
        context.with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, null);
        return context;
    }
}
