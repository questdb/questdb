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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.test.TestWorkerCloneFunctionFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinProjectionRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonTimestampIterator;
import io.questdb.griffin.engine.table.AsyncMultiHorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncMultiHorizonJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.HorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.HorizonJoinProjectionRecordCursorFactory;
import io.questdb.griffin.engine.table.HorizonJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.MultiHorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.MultiHorizonJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.SymbolTranslatingRecord;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.TestTimestampType;
import io.questdb.test.cairo.Overrides;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

public class HorizonJoinTest extends AbstractCairoTest {
    private static final Log LOG = LogFactory.getLog(HorizonJoinTest.class);
    // the keys of createSharedKeyTypeTables() whose two left-hand columns share q.k
    private static final String SHARED_KEY_ON = "t.k1 = q.k AND t.k2 = q.k";
    private final boolean isCompositePartitionEnabled;
    private final TestTimestampType leftTableTimestampType;
    private final boolean parallelHorizonJoinEnabled;
    private final TestTimestampType rightTableTimestampType;

    public HorizonJoinTest() {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        this.leftTableTimestampType = TestUtils.getTimestampType(rnd);
        this.rightTableTimestampType = TestUtils.getTimestampType(rnd);
        this.parallelHorizonJoinEnabled = rnd.nextBoolean();
        this.isCompositePartitionEnabled = rnd.nextBoolean();
    }

    @Override
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HORIZON_JOIN_ENABLED, String.valueOf(parallelHorizonJoinEnabled));
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        super.setUp();
        if (isCompositePartitionEnabled) {
            enableCompositePartitionRandomisation();
        }
    }

    @Test
    public void testAsOfJoinMatchesNullHorizonSlaveSymbol() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hn_trades (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO hn_trades VALUES ('2024-01-01T00:00:00Z', 'A'), ('2024-01-01T00:00:02Z', 'B')");
            execute("CREATE TABLE hn_quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO hn_quotes VALUES ('2024-01-01T00:00:01Z', 'A', 1.0)");
            execute("CREATE TABLE hn_probes (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO hn_probes VALUES ('2024-01-01T00:00:05Z', NULL), ('2024-01-01T00:00:06Z', 'A'), ('2024-01-01T00:00:07Z', 'B')");
            // no quote precedes the trade at 00:00:00, so its horizon reads NULL from the quote's symbol column, whose
            // own table holds no NULL; the probe with a NULL symbol matches that row
            final String[] horizons = {
                    "SELECT h.timestamp ts, q.sym, count() cnt FROM hn_trades t HORIZON JOIN hn_quotes q LIST (0s) AS h ORDER BY ts",
                    "SELECT h.timestamp ts, q.sym, count() cnt FROM hn_trades t HORIZON JOIN hn_quotes q HORIZON JOIN hn_quotes r LIST (0s) AS h ORDER BY ts",
                    "SELECT h.timestamp ts, q.sym, 1L cnt FROM hn_trades t HORIZON JOIN hn_quotes q LIST (0s) AS h ORDER BY ts",
                    "SELECT h.timestamp ts, q.sym, 1L cnt FROM hn_trades t HORIZON JOIN hn_quotes q HORIZON JOIN hn_quotes r LIST (0s) AS h ORDER BY ts"
            };
            final String expected = """
                    ts\tsym\tcnt
                    2024-01-01T00:00:05.000000Z\t\t1
                    2024-01-01T00:00:06.000000Z\tA\t1
                    2024-01-01T00:00:07.000000Z\tB\tnull
                    """;
            for (String horizon : horizons) {
                execute("CREATE TABLE hn_ref AS (" + horizon + ") TIMESTAMP(ts)");
                for (boolean isParallel : new boolean[]{false, true}) {
                    sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                    final String sql = "SELECT p.ts, p.sym, s.cnt FROM hn_probes p ASOF JOIN ((" + horizon + ") TIMESTAMP(ts)) s ON (sym)";
                    assertQuery(sql).noLeakCheck().noRandomAccess().expectSize().timestamp("ts").returns(expected);
                    assertSqlCursors("SELECT p.ts, p.sym, s.cnt FROM hn_probes p ASOF JOIN hn_ref s ON (sym)", sql);
                }
                execute("DROP TABLE hn_ref");
            }
        });
    }

    @Test
    public void testAsyncHorizonTimestampOverflowDuringInitialization() throws Exception {
        assertAsyncHorizonTimestampOverflow(Long.MAX_VALUE, 1, false);
    }

    @Test
    public void testAsyncHorizonTimestampOverflowDuringIteration() throws Exception {
        assertAsyncHorizonTimestampOverflow(Long.MAX_VALUE, 1, true);
    }

    @Test
    public void testAsyncHorizonTimestampUnderflowDuringInitialization() throws Exception {
        assertAsyncHorizonTimestampOverflow(Long.MIN_VALUE + 1, -2, false);
    }

    @Test
    public void testHorizonJoinNestedHorizonJoinSubquery() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO trades VALUES
                        ('2024-01-01T00:00:10.000000Z', 'A', 10),
                        ('2024-01-01T00:00:20.000000Z', 'B', 20)
                    """);
            execute("""
                    INSERT INTO prices VALUES
                        ('2024-01-01T00:00:00.000000Z', 'A', 100.0),
                        ('2024-01-01T00:00:00.000000Z', 'B', 200.0)
                    """);
            assertQuery("""
                    SELECT t.sym,
                           sum(CASE WHEN t.sym IN (
                               SELECT sym FROM (
                                   SELECT t2.sym, sum(p2.price) AS inner_sum
                                   FROM trades t2
                                   HORIZON JOIN prices p2 ON (t2.sym = p2.sym)
                                   RANGE FROM 0s TO 0s STEP 1s AS h2
                               )
                           ) THEN p.price ELSE 0.0 END) AS total
                    FROM trades t
                    HORIZON JOIN prices p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\ttotal
                            A\t100.0
                            B\t200.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinAsOfMatchAcrossPartitions() throws Exception {
        // Tests that findAsOfRow correctly finds ASOF matches in later partitions
        // when the bookmarked frame is entirely before the target timestamp.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2000-01-01T00:00:01.000000Z', 'A', 10),
                                ('2000-01-02T00:00:01.000000Z', 'B', 20)
                            """
            );

            // Prices in two partitions (days):
            // Day 1: 100 at 0.5s, 200 at 2s
            // Day 2: 300 at 0.5s
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2000-01-01T00:00:00.500000Z', 100.0),
                                ('2000-01-01T00:00:02.000000Z', 200.0),
                                ('2000-01-02T00:00:00.500000Z', 300.0)
                            """
            );

            // With offset 0 (no ON clause → ASOF matches any slave row):
            // Trade A at day1 00:00:01 → ASOF to latest price <= 00:00:01 → 100.0 (at day1 00:00:00.5)
            // Trade B at day2 00:00:01 → ASOF to latest price <= day2 00:00:01 → 300.0 (at day2 00:00:00.5)
            // Bug: bookmark from trade A's lookup causes trade B to return 200.0 (last row of day1)
            assertQuery("""
                    SELECT t.sym, avg(p.price)
                    FROM trades AS t
                    HORIZON JOIN prices AS p
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tavg
                            A\t100.0
                            B\t300.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinBindVariableInSelectList() throws Exception {
        // A bind variable is constant per query, so the binder evaluates it in the projection above the
        // horizon join instead of making it a grouping key, unless GROUP BY names it, as with a regular
        // GROUP BY. It used to sit in a virtual model under the horizon model, which hid the join columns
        // from the horizon model: compilation failed an assertion (an ArrayIndexOutOfBoundsException with
        // assertions disabled) and leaked native memory.
        assertMemoryLeak(() -> {
            createHorizonTradesAndQuoteTables();
            executeWithRewriteTimestamp(
                    "CREATE TABLE empty_trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            bindVariableService.clear();
            bindVariableService.setStr(0, "x");
            bindVariableService.setDouble(1, 0.5);

            final String expectedCount = """
                    tag\tc
                    x\t8
                    """;
            assertQuery("SELECT $1 tag, count() c FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Projection", "columns: [$1 AS tag, c]", "Horizon Join")
                    .withPlanContaining("functions: [$0::string,c]")
                    .returns(expectedCount);
            assertQuery("SELECT $1 tag, count() c FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h GROUP BY tag")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedCount);
            assertQuery("SELECT $1 tag, count() c FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h GROUP BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedCount);
            // the master is a sub-query, but its SelectedRecord factory still supports page frames, so, as
            // with FROM trades t, the horizon join factory follows the randomly chosen parallel flag
            assertQuery("SELECT $1 tag, count() c FROM (SELECT * FROM trades) t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expectedCount);
            assertQuery("""
                    SELECT count() c, $1 tag, sum(q.bid) + $2 s
                    FROM trades t
                    HORIZON JOIN quotes q ON (sym)
                        LIST (0s, 1s) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c\ttag\ts
                            8\tx\t280.5
                            """);
            // the bind variable isn't a key, so an empty master still gives one row, as with a regular GROUP BY
            assertQuery("SELECT $1 tag, count() c FROM empty_trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            tag\tc
                            x\t0
                            """);

            final String oneSecond = String.valueOf(getSecondsDivisor());
            assertQuery("""
                    SELECT $1 tag, t.sym, h.offset, avg(q.bid) a
                    FROM trades t
                    HORIZON JOIN quotes q ON (sym)
                        LIST (0s, 1s) AS h
                    ORDER BY sym, offset
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("keys: [t.sym, h.offset]", "Horizon Join")
                    .withPlanContaining("keys: [sym,offset]")
                    .returns("""
                            tag\tsym\toffset\ta
                            x\tA\t0\t20.0
                            x\tA\t#1s\t40.0
                            x\tB\t0\t20.0
                            x\tB\t#1s\t60.0
                            x\tC\t0\t40.0
                            x\tC\t#1s\t40.0
                            """.replace("#1s", oneSecond));
            assertQuery("""
                    SELECT $1 tag, t.sym, count() c
                    FROM trades t
                    HORIZON JOIN bids b ON (sym)
                    HORIZON JOIN asks k ON (sym)
                        LIST (0s, 1s) AS h
                    ORDER BY sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            tag\tsym\tc
                            x\tA\t4
                            x\tB\t2
                            x\tC\t2
                            """);
            assertQuery("""
                    SELECT DISTINCT $1 tag, t.sym
                    FROM trades t
                    HORIZON JOIN quotes q ON (sym)
                        LIST (0s, 1s) AS h
                    ORDER BY sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            tag\tsym
                            x\tA
                            x\tB
                            x\tC
                            """);

            // sub-queries
            assertQuery("""
                    SELECT count() n
                    FROM (
                        SELECT $1 tag, count() c
                        FROM trades t
                        HORIZON JOIN quotes q ON (sym)
                            LIST (0s, 1s) AS h
                    )
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            n
                            1
                            """);
            assertQuery("""
                    SELECT tag, sym, c
                    FROM (
                        SELECT $1 tag, t.sym, count() c
                        FROM trades t
                        HORIZON JOIN quotes q ON (sym)
                            LIST (0s, 1s) AS h
                    )
                    ORDER BY sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            tag\tsym\tc
                            x\tA\t4
                            x\tB\t2
                            x\tC\t2
                            """);

            // an undefined bind variable becomes a STRING, as in any projection
            bindVariableService.clear();
            assertQuery("SELECT $1 tag, count() c FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            tag\tc
                            \t8
                            """);
        });
    }

    @Test
    public void testHorizonJoinBothTablesEmpty() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 2s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            """);
        });
    }

    @Test
    public void testHorizonJoinBothTablesEmptyNotKeyed() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            String sql = """
                    SELECT avg(p.price), sum(t.qty)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg\tsum
                            null\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinBothTablesEmptyWithList() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0s, 1s, 2s) AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg
                            """);
        });
    }

    @Test
    public void testHorizonJoinCannotBeCombinedWithOtherJoins() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE other (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());

            // HORIZON JOIN after another join
            assertQuery("SELECT h.offset, avg(p.price) " +
                    "FROM trades AS t " +
                    "JOIN other AS o ON (t.sym = o.sym) " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM -10s TO 10s STEP 1s AS h")
                    .noLeakCheck()
                    .fails(82, "horizon join cannot be combined with other joins");

            // Another (non-horizon) join after HORIZON JOIN
            assertQuery("SELECT h.offset, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM -10s TO 10s STEP 1s AS h " +
                    "JOIN other AS o ON (t.sym = o.sym)")
                    .noLeakCheck()
                    .fails(127, "only horizon joins can follow a horizon join");
        });
    }

    @Test
    public void testHorizonJoinConstantArgumentAggregates() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("""
                    SELECT count() c, bit_xor(5) x, bool_or(false) o, geomean(4.0) g
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c\tx\to\tg
                            0\tnull\tfalse\tnull
                            """);

            execute("""
                    INSERT INTO prices VALUES
                        ('1970-01-01T00:00:00.000000Z', 'a', 1.0),
                        ('1970-01-01T00:00:00.000000Z', 'b', 2.0)
                    """);
            execute("""
                    INSERT INTO trades VALUES
                        ('1970-01-01T00:00:01.000000Z', 'a', 1.0),
                        ('1970-01-01T00:00:02.000000Z', 'a', 2.0),
                        ('1970-01-01T00:00:03.000000Z', 'b', 3.0)
                    """);

            assertQuery("""
                    SELECT t.sym, count() c, bit_xor(5) x, bool_or(false) o, geomean(4.0) g
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tc\tx\to\tg
                            a\t2\t0\tfalse\t4.0
                            b\t1\t5\tfalse\t4.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinConstantWhereFalse() throws Exception {
        // WHERE FALSE should produce an empty result set, even with HORIZON JOIN.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 10)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 5)
                            """
            );

            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "WHERE FALSE";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            """);
        });
    }

    @Test
    public void testHorizonJoinRejectsFilterOverSortedRightSide() throws Exception {
        // A filter over a sorted sub-query is not a table with an optional filter: the factory under it, a sort, serves
        // no time frames, so the right-hand side is rejected, on one thread and in parallel.
        assertMemoryLeak(() -> {
            createRowIdJoinTables();
            final String query = "SELECT h.offset, t.sym, count() c, avg(q.bid) ab FROM trades t HORIZON JOIN " +
                    "(SELECT * FROM (SELECT ts, sym, bid FROM quotes ORDER BY ts) WHERE bid > 101) q ON (t.sym = q.sym) " +
                    "LIST (0s, 1s) AS h ORDER BY 1, 2";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                if (!isBatchEngine()) {
                    assertExceptionNoLeakCheck(query, query.indexOf("HORIZON JOIN"), "right-hand side of HORIZON JOIN can only be a table with an optional filter");
                } else {
                    // BATCH supports filtered sorted subqueries on the right-hand side of HORIZON JOIN.
                    assertQuery(query)
                            .noLeakCheck()
                            .expectSize()
                            .withBatchPlanContaining("Horizon Join", "filter: bid > 101")
                            .returns(queryLegacyResult("SELECT h.offset, t.sym, count() c, avg(q.bid) ab FROM trades t HORIZON JOIN (quotes WHERE bid > 101) q ON (t.sym = q.sym) LIST (0s, 1s) AS h ORDER BY 1, 2"));
                }
            }
        });
    }

    @Test
    public void testHorizonJoinProjectionOverCoveringIndexMasterKeepsParallelReaders() throws Exception {
        // A HORIZON JOIN that projects its rows reads, run in parallel, the page frames of a covering-index scan under
        // the ORDER BY of its master, as one that aggregates does, so the ORDER BY skips its sort. Run on one thread,
        // it reads the master by row id, which the covering-index scan does not offer, and the sort supplies it.
        assertMemoryLeak(() -> {
            createRowIdJoinTables();
            final String horizon = "SELECT h.offset, w.ts, w.sym, w.price, q.bid FROM %s w " +
                    "HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h ORDER BY 1, 2";
            final String sorted = "(SELECT ts, sym, price FROM %s WHERE sym = 'A' ORDER BY ts)";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                final String query = horizon.formatted(sorted.formatted("ci"));
                assertQuery(query)
                        .noLeakCheck()
                        .withBatchPlanContaining("Horizon Join", "covering index: sym")
                        .assertsPlanContaining(isParallel ? "Async Horizon Join" : "Encode sort\n", "CoveringIndex");
                assertQuery(query)
                        .noLeakCheck()
                        .withBatchPlanNotContaining("keys: [ts]")
                        .assertsPlanNotContaining(isParallel ? "keys: [ts]" : "Async Horizon Join");
                assertSqlCursors(horizon.formatted(sorted.formatted("trades")), query);
            }
        });
    }

    @Test
    public void testHorizonJoinCoveringIndexMasterKeepsParallelReaders() throws Exception {
        // A covering-index scan offers page frames but no random access. A parallel filter above the ORDER BY reads
        // those page frames and supplies the random access, and the parallel HORIZON JOIN reads them itself, taking
        // the filter over to apply it, so ORDER BY keeps skipping its sort under both.
        assertMemoryLeak(() -> {
            createRowIdJoinTables();
            final String horizon = "SELECT h.offset, w.sym, count() c, sum(w.price) sp, avg(q.bid) ab FROM %s w " +
                    "HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h ORDER BY 1, 2";
            // The trades of A cost 1.0, 3.0 and 5.0 and see the quotes 100, 102 and 104 at offset 0, one more at 1s.
            final String expected = "offset\tsym\tc\tsp\tab\n" +
                    "0\tA\t3\t9.0\t102.0\n" +
                    oneSecondOffset() + "\tA\t3\t9.0\t103.0\n";
            final String filtered = "(SELECT * FROM (SELECT ts, sym, price FROM %s WHERE sym = 'A' ORDER BY ts) WHERE rnd_double() < 2)";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery(horizon.formatted(filtered.formatted("ci")))
                        .noLeakCheck()
                        .sizeMayVary()
                        .withBatchPlanContaining("Horizon Join", "filter: rnd_double() < 2", "covering index: sym")
                        .withBatchPlanNotContaining("keys: [ts]")
                        .withPlanContaining(isParallel ? "Async Horizon Join" : "Horizon Join", isParallel ? "filter: rnd_double()<2" : "Async Filter", "CoveringIndex")
                        .withPlanNotContaining(isParallel ? "Async Filter" : "Async Horizon Join", "keys: [ts]")
                        .returns(expected);
                assertSqlCursors(horizon.formatted(filtered.formatted("trades")), horizon.formatted(filtered.formatted("ci")));
            }
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            final String sorted = "(SELECT ts, sym, price FROM %s WHERE sym = 'A' ORDER BY ts)";
            assertQuery(horizon.formatted(sorted.formatted("ci")))
                    .noLeakCheck()
                    .sizeMayVary()
                    .withBatchPlanContaining("Horizon Join", "covering index: sym")
                    .withBatchPlanNotContaining("keys: [ts]")
                    .withPlanContaining("Async Horizon Join", "CoveringIndex")
                    .withPlanNotContaining("keys: [ts]")
                    .returns(expected);
            assertSqlCursors(horizon.formatted(sorted.formatted("trades")), horizon.formatted(sorted.formatted("ci")));
        });
    }

    @Test
    public void testHorizonJoinCoveringIndexMasterSortedByTimestamp() throws Exception {
        // Without a reader of its page frames, the covering-index scan reaches the single-threaded HORIZON JOIN
        // without random access, so ORDER BY keeps its sort. With parallel filters off a filter above the ORDER BY
        // runs serially and reads no page frames, so ORDER BY keeps its sort under the parallel HORIZON JOIN as
        // well, which takes the single-threaded path over the sorted rows.
        assertMemoryLeak(() -> {
            createRowIdJoinTables();
            final String horizon = "SELECT h.offset, w.sym, count() c, sum(w.price) sp, avg(q.bid) ab FROM %s w " +
                    "HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h ORDER BY 1, 2";
            final String expected = "offset\tsym\tc\tsp\tab\n" +
                    "0\tA\t3\t9.0\t102.0\n" +
                    oneSecondOffset() + "\tA\t3\t9.0\t103.0\n";
            final String sorted = "(SELECT ts, sym, price FROM %s WHERE sym = 'A' ORDER BY ts)";
            sqlExecutionContext.setParallelHorizonJoinEnabled(false);
            assertQuery(horizon.formatted(sorted.formatted("ci")))
                    .noLeakCheck()
                    .sizeMayVary()
                    .withBatchPlanContaining("Horizon Join", "covering index: sym")
                    .withBatchPlanNotContaining("keys: [ts]")
                    .withPlanContaining("Horizon Join", "Encode sort\n", "keys: [ts]", "CoveringIndex")
                    .withPlanNotContaining("Async Horizon Join")
                    .returns(expected);
            assertSqlCursors(horizon.formatted(sorted.formatted("trades")), horizon.formatted(sorted.formatted("ci")));
            sqlExecutionContext.setParallelFilterEnabled(false);
            final String filtered = "(SELECT * FROM (SELECT ts, sym, price FROM %s WHERE sym = 'A' ORDER BY ts) WHERE rnd_double() < 2)";
            assertQuery(horizon.formatted(filtered.formatted("ci")))
                    .noLeakCheck()
                    .sizeMayVary()
                    .withBatchPlanContaining("Horizon Join", "filter: rnd_double() < 2", "covering index: sym")
                    .withBatchPlanNotContaining("keys: [ts]")
                    .withPlanContaining("Horizon Join", "Filter filter: rnd_double()<2", "Encode sort\n", "keys: [ts]", "CoveringIndex")
                    .withPlanNotContaining("Async Horizon Join")
                    .returns(expected);
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            assertQuery(horizon.formatted(filtered.formatted("ci")))
                    .noLeakCheck()
                    .sizeMayVary()
                    .withBatchPlanContaining("Horizon Join", "filter: rnd_double() < 2", "covering index: sym")
                    .withBatchPlanNotContaining("keys: [ts]")
                    .withPlanContaining("Horizon Join", "Filter filter: rnd_double()<2", "Encode sort\n", "keys: [ts]", "CoveringIndex")
                    .withPlanNotContaining("Async Horizon Join")
                    .returns(expected);
        });
    }

    @Test
    public void testHorizonJoinEmptyList() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT h.offset, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST () AS h")
                    .noLeakCheck()
                    .fails(97, "at least one offset expression expected");
        });
    }

    @Test
    public void testHorizonJoinEmptyMaster() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            // Slave has data, but master is empty
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 30)
                            """
            );

            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 2s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            """);
        });
    }

    @Test
    public void testHorizonJoinEmptyMasterNotKeyed() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20)
                            """
            );

            String sql = """
                    SELECT avg(p.price), sum(t.qty)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg\tsum
                            null\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinEmptyMasterWithFilter() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20)
                            """
            );
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 100),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 200)
                            """
            );

            // Filter eliminates all master rows
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "WHERE t.qty > 10_000 " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg
                            """);
        });
    }

    @Test
    public void testHorizonJoinEmptySlave() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            // Master has data, but slave is empty
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 100),
                                ('1970-01-01T00:00:02.000000Z', 'BX', 200)
                            """
            );

            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\tnull\t300.0
                            1\tnull\t300.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinEmptySlaveNotKeyed() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 100),
                                ('1970-01-01T00:00:02.000000Z', 'BX', 200)
                            """
            );

            String sql = """
                    SELECT avg(p.price), sum(t.qty)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg\tsum
                            null\t300.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinEmptySlaveWithArrayColumn() throws Exception {
        // Reproduces NPE in DoubleArrayAccessFunctionFactory when the slave
        // record is null (no ASOF match) and the query accesses array elements.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, arr DOUBLE[]) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 100),
                                ('1970-01-01T00:00:02.000000Z', 'BX', 200)
                            """
            );

            // Slave table is empty, so ASOF JOIN will not find a match.
            // Accessing arr[1] on a null slave record should return NaN, not NPE.
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.arr[1]), sum(t.qty) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\tnull\t300.0
                            1\tnull\t300.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinFilterNotAllowedPositionOnOffsetColumn() throws Exception {
        // The error points at the first offset pseudo-table column of the rejected predicate,
        // wherever the optimiser routes it: the offset model's own WHERE (a predicate on the
        // offset alone) or its post-join WHERE (a predicate that also reads another table).
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            final String sql = "SELECT avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "WHERE ";
            final String message = "WHERE clause of HORIZON JOIN can only reference left-hand side columns";
            assertQuery(sql + "h.offset > 0").noLeakCheck().fails(120, message);
            assertQuery(sql + "offset > 0").noLeakCheck().fails(120, message);
            assertQuery(sql + "h.timestamp IS NOT NULL").noLeakCheck().fails(120, message);
            assertQuery(sql + "abs(h.offset) > 0").noLeakCheck().fails(124, message);
            assertQuery(sql + "t.qty > 0 AND h.offset > 0").noLeakCheck().fails(134, message);
            assertQuery(sql + "t.qty + h.offset > 0").noLeakCheck().fails(128, message);
            assertQuery(sql + "h.offset < p.price").noLeakCheck().fails(120, message);
            // IN and BETWEEN keep their operands in args rather than in lhs/rhs
            assertQuery(sql + "h.offset IN (0, 1)").noLeakCheck().fails(120, message);
            assertQuery(sql + "t.qty BETWEEN 0 AND h.offset").noLeakCheck().fails(140, message);
        });
    }

    @Test
    public void testHorizonJoinFilterNotAllowedPositionOnSlaveColumn() throws Exception {
        // The error points at the first right-hand column of the rejected predicate, not at its
        // operator and not at a left-hand column that the same predicate reads.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            final String sql = "SELECT avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "WHERE ";
            final String message = "WHERE clause of HORIZON JOIN can only reference left-hand side columns";
            assertQuery(sql + "price > 10").noLeakCheck().fails(120, message);
            assertQuery(sql + "t.qty < p.price").noLeakCheck().fails(128, message);
            assertQuery(sql + "abs(p.price) > 1").noLeakCheck().fails(124, message);
            assertQuery(sql + "t.qty > 1 AND p.price > 10").noLeakCheck().fails(134, message);
            assertQuery(sql + "p.price > 10 AND p.price < 20").noLeakCheck().fails(120, message);
            assertQuery(sql + "t.qty > 1 OR p.price > 10").noLeakCheck().fails(133, message);
            assertQuery(sql + "p.price > h.offset").noLeakCheck().fails(120, message);
            // IN, BETWEEN and CASE keep their operands in args rather than in lhs/rhs
            assertQuery(sql + "p.price IN (1, 2, 3)").noLeakCheck().fails(120, message);
            assertQuery(sql + "t.qty BETWEEN 1 AND p.price").noLeakCheck().fails(140, message);
            assertQuery(sql + "CASE WHEN t.qty > 1 THEN p.price ELSE 0 END > 1").noLeakCheck().fails(145, message);
        });
    }

    @Test
    public void testHorizonJoinFilterOnOffsetColumnNotAllowed() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "WHERE h.offset > 0")
                    .noLeakCheck()
                    .fails(120, "WHERE clause of HORIZON JOIN can only reference left-hand side columns");
        });
    }

    @Test
    public void testHorizonJoinFilterOnSlaveAndMasterColumnsNotAllowed() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "WHERE t.qty + p.price > 10")
                    .noLeakCheck()
                    .fails(128, "WHERE clause of HORIZON JOIN can only reference left-hand side columns");
        });
    }

    @Test
    public void testHorizonJoinFilterOnSlaveColumnNotAllowed() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "WHERE p.price > 10")
                    .noLeakCheck()
                    .fails(120, "WHERE clause of HORIZON JOIN can only reference left-hand side columns");
        });
    }

    @Test
    public void testHorizonJoinFilterPreservedOnParallelismDowngrade() throws Exception {
        // When parallel HORIZON JOIN steals a filter from the master factory,
        // but then parallelism is downgraded (e.g., due to count_distinct(varchar)
        // not supporting parallelism), the stolen filter must still be applied.
        assertMemoryLeak(() -> {
            // Force parallel horizon join to trigger filter stealing
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);

            executeWithRewriteTimestamp(
                    "CREATE TABLE orders (order_sym SYMBOL, ts #TIMESTAMP, label VARCHAR, qty LONG) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (price_sym SYMBOL, ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('AAPL', '2000-01-01T00:00:01.000000Z', 'a1', 100),
                                ('AAPL', '2000-01-01T00:00:02.000000Z', 'a2', 200),
                                ('GOOG', '2000-01-01T00:00:03.000000Z', 'g1', 150),
                                ('MSFT', '2000-01-01T00:00:04.000000Z', 'm1', 300)
                            """
            );

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('AAPL', '2000-01-01T00:00:00.500000Z', 100.0),
                                ('AAPL', '2000-01-01T00:00:01.500000Z', 110.0),
                                ('GOOG', '2000-01-01T00:00:02.500000Z', 200.0),
                                ('MSFT', '2000-01-01T00:00:03.500000Z', 300.0)
                            """
            );

            // concat() forces a Java filter (not symbol index), creating AsyncFilteredRecordCursorFactory.
            // count_distinct(varchar) doesn't support parallelism, forcing downgrade to ST path.
            // The filter stolen for the parallel path must be preserved in the ST factory.
            assertQuery("""
                    SELECT t.order_sym, count_distinct(t.label), sum(t.qty)
                    FROM orders AS t
                    HORIZON JOIN prices AS p ON (t.order_sym = p.price_sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    WHERE concat(t.order_sym, '_0') = 'AAPL_0'
                    ORDER BY t.order_sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            order_sym\tcount_distinct\tsum
                            AAPL\t2\t300
                            """);
        });
    }

    @Test
    public void testHorizonJoinFilterTimestampFilter() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 10),
                                ('1970-01-02T00:00:01.000000Z', 'AX', 11)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 5)
                            """
            );

            // Interval filter on the slave table.
            assertQuery("SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN (prices WHERE ts IN '1970-01-01') AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 2s STEP 1s AS h " +
                    "ORDER BY sec_offs")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t10.0\t5.0
                            1\t10.0\t5.0
                            2\t10.0\t5.0
                            """);

            // Same query, but with reordered columns in the slave subquery.
            // This exercises SelectedConcurrentTimeFrameCursor.
            assertQuery("SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), avg(p.price0), sum(t.qty) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN (SELECT price, price price0, sym, ts FROM prices WHERE ts IN '1970-01-01') AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 2s STEP 1s AS h " +
                    "ORDER BY sec_offs")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tavg1\tsum
                            0\t10.0\t10.0\t5.0
                            1\t10.0\t10.0\t5.0
                            2\t10.0\t10.0\t5.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinFilterTimestampFilterSequential() throws Exception {
        // Force the sequential (non-parallel) horizon join path to exercise
        // SelectedTimeFrameCursor.getTimestampIndex(). When the slave subquery
        // reorders columns so that the timestamp is NOT at position 0, the
        // helper's binary search reads the wrong column.
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelHorizonJoinEnabled(false);
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 5)
                            """
            );

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 10),
                                ('1970-01-02T00:00:01.000000Z', 'AX', 11)
                            """
            );

            // Reordered columns: timestamp moves from position 0 to position 3.
            // With the bug, the binary search reads the price column as a timestamp.
            assertQuery("SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), avg(p.price0), sum(t.qty) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN (SELECT price, price price0, sym, ts FROM prices WHERE ts IN '1970-01-01') AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 2s STEP 1s AS h " +
                    "ORDER BY sec_offs")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tavg1\tsum
                            0\t10.0\t10.0\t5.0
                            1\t10.0\t10.0\t5.0
                            2\t10.0\t10.0\t5.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinFilterUnresolvedColumn() throws Exception {
        // A WHERE column that no input of the join has, or that several inputs have, fails as in any
        // WHERE clause, before the check that the clause reads only left-hand side columns.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            for (String select : new String[]{"SELECT avg(p.price)", "SELECT h.offset, p.price"}) {
                final String sql = select + " FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) RANGE FROM 0s TO 0s STEP 1s AS h WHERE ";
                final int where = sql.length();
                assertQuery(sql + "t.qty > 0 AND nope > 1").noLeakCheck().fails(where + 14, "Invalid column: nope");
                assertQuery(sql + "nope > 1 AND p.price > 10").noLeakCheck().fails(where, "Invalid column: nope");
                assertQuery(sql + "p.price > 10 AND nope > 1").noLeakCheck().fails(where + 17, "Invalid column: nope");
                assertQuery(sql + "t.nope > 1").noLeakCheck().fails(where, "Invalid column: t.nope");
                assertQuery(sql + "p.nope > 1").noLeakCheck().fails(where, "Invalid column: p.nope");
                assertQuery(sql + "h.nope > 1").noLeakCheck().fails(where, "Invalid column: h.nope");
                assertQuery(sql + "x.qty > 1").noLeakCheck().fails(where, "Invalid table name or alias");
                assertQuery(sql + "sym = 'A'").noLeakCheck().fails(where, "Ambiguous column [name=sym]");
                assertQuery(sql + "t.qty > 0 AND p.price > 10").noLeakCheck()
                        .fails(where + 14, "WHERE clause of HORIZON JOIN can only reference left-hand side columns");
            }
        });
    }

    @Test
    public void testHorizonJoinKeyFunctionsFreedOnClose() throws Exception {
        // alloc() allocates native memory that is freed in close().
        // If keyFunctions are not freed in factory._close(), assertMemoryLeak() detects the leak.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 10)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 5)
                            """
            );

            // alloc(1024) always returns 42, so all rows group under the same key.
            // The important thing is that alloc() allocates tracked native memory
            // that must be freed via Function.close() in the factory's _close().
            assertQuery("""
                    SELECT alloc(1024) AS key, avg(p.price) AS avg_price
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    GROUP BY alloc(1024)
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            key\tavg_price
                            42\t10.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinKeyedAdaptiveScanModesMatchAsOfJoin() throws Exception {
        // The keyed ASOF lookup scans backward for a key at every ASOF position until the scans
        // cost more than the gaps between the positions. It then scans every later gap forward
        // into the key cache. The row-preserving factories also sum runs of gaps below the min
        // gap for that check; the aggregating ones don't. The trades below drive one walk through
        // a dense burst, a sparse stretch, a second burst and a second sparse stretch. The scan
        // mode is not observable from SQL, so the test runs every query shape with thresholds
        // that keep the lookup in backward-only mode, that check most gaps and that switch at the
        // second position, and compares each run with ASOF JOINs of the shifted trades, which
        // share no code with the lookup.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE quotes (ts #TIMESTAMP, sym SYMBOL, bid LONG) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE marks (ts #TIMESTAMP, sym SYMBOL, mark LONG) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, id LONG, sym SYMBOL) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );

            // 30,000 quotes 1ms apart over two hourly partitions: 40 symbols in round-robin order,
            // a NULL symbol in every 53rd row, and LATE in the last 100 rows only, so a lookup of
            // LATE before them finds no match although the symbol exists.
            execute(
                    """
                            INSERT INTO quotes
                            SELECT dateadd('T', x::INT, '2024-01-01T00:59:50.000000Z'),
                                   CASE
                                       WHEN x > 29_900 AND x % 2 = 0 THEN 'LATE'
                                       WHEN x % 53 = 0 THEN NULL
                                       ELSE 'S' || (x % 40)
                                   END,
                                   x
                            FROM long_sequence(30_000)
                            """
            );
            // A second, sparser right-hand table: 3,000 marks 10ms apart, 12 symbols.
            execute(
                    """
                            INSERT INTO marks
                            SELECT dateadd('T', (10 * x)::INT, '2024-01-01T00:59:50.000000Z'),
                                   'S' || (x % 12),
                                   x
                            FROM long_sequence(3_000)
                            """
            );
            // 40 trades 4ms apart, 12 trades 1.5s apart, 30 trades 3ms apart, 4 trades 1.2s apart.
            // Most trades are S7; ZZ has no quotes at all, and some trades carry a NULL symbol.
            execute(
                    """
                            INSERT INTO trades
                            SELECT dateadd(
                                       'T',
                                       CASE
                                           WHEN x <= 40 THEN 5_000 + 4 * x
                                           WHEN x <= 52 THEN 5_160 + 1_500 * (x - 40)
                                           WHEN x <= 82 THEN 23_160 + 3 * (x - 52)
                                           ELSE 23_250 + 1_200 * (x - 82)
                                       END::INT,
                                       '2024-01-01T00:59:50.000000Z'
                                   ),
                                   x,
                                   CASE
                                       WHEN x % 11 = 0 THEN 'ZZ'
                                       WHEN x % 13 = 0 THEN NULL
                                       WHEN x % 17 = 0 THEN 'LATE'
                                       WHEN x % 5 = 0 THEN 'S9'
                                       ELSE 'S7'
                                   END
                            FROM long_sequence(86)
                            """
            );

            assertHorizonJoinScanModesMatchAsOfJoin();

            // The same walk over a Parquet partition of each right-hand table.
            execute("ALTER TABLE quotes CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T01:00:00.000000Z'");
            execute("ALTER TABLE marks CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T01:00:00.000000Z'");
            assertQuery("SELECT name, count() c FROM (SELECT 'quotes' name, isParquet FROM table_partitions('quotes') UNION ALL SELECT 'marks' name, isParquet FROM table_partitions('marks')) WHERE isParquet ORDER BY name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            name	c
                            marks	1
                            quotes	1
                            """);
            assertHorizonJoinScanModesMatchAsOfJoin();
        });
    }

    @Test
    public void testHorizonJoinKeyedAdaptiveScanSwitch() throws Exception {
        // Tests that the adaptive backward-to-forward scan switch produces correct results.
        // Slave has a rare key ("RARE") that appears only once at the beginning.
        // Master alternates between common ("A") and rare keys with gaps > MIN_GAP (1,024).
        // After several expensive backward scans for the rare key, the algorithm
        // switches to forward scan mode for the rest of the frame.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );

            // 20,000 price rows: RARE at row 0, A everywhere else.
            // Timestamps 1us apart so row IDs map directly to microsecond offsets.
            execute(
                    """
                            INSERT INTO prices
                            SELECT dateadd('u', (x - 1)::int, '2024-01-01T00:00:00.000000Z'),
                                   CASE WHEN x = 1 THEN 'RARE' ELSE 'A' END,
                                   CASE WHEN x = 1 THEN 100.0 ELSE 1.0 END
                            FROM long_sequence(20_000)
                            """
            );

            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );

            // 13 trades alternating A/RARE, spaced 1,500us apart.
            // Gap between ASOF positions ~ 1,500 rows (above MIN_GAP=1,024).
            // RARE key triggers deep backward scans that eventually cause
            // the adaptive switch to forward scan mode.
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:00.001500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.003000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.004500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.006000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.007500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.009000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.010500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.012000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.013500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.015000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.016500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.018000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.019500Z', 'A', 1.0)
                            """
            );

            String sql = "SELECT t.sym, count() AS n, avg(p.price) AS avg_price " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0) AS h " +
                    "GROUP BY t.sym " +
                    "ORDER BY t.sym";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tn\tavg_price
                            A\t7\t1.0
                            RARE\t6\t100.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinKeyedAdaptiveScanSwitchAcrossSmallGaps() throws Exception {
        // Runs the keyed lookup over ASOF positions that sit closer than MIN_GAP (1,024). No single
        // gap qualifies for the relative check. The row-preserving factories sum the gaps and the
        // backward scan cost of the run and check the totals once they cover more than MIN_GAP:
        // the rare key makes every other lookup scan back to row 0, which switches them to forward
        // scan mode at the second window. The aggregating factories don't sum the gaps and stay
        // in backward-only mode. Both scan modes return the same rows, so this test pins the
        // results with and without the switch; HorizonJoinTimeFrameHelperForwardScanTest observes
        // the modes, e.g. testWindowSwitchOverSmallGapsOnlyWhenEnabled().
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );

            // 20,000 price rows 1us apart: RARE at row 0, A everywhere else.
            execute(
                    """
                            INSERT INTO prices
                            SELECT dateadd('u', (x - 1)::INT, '2024-01-01T00:00:00.000000Z'),
                                   CASE WHEN x = 1 THEN 'RARE' ELSE 'A' END,
                                   CASE WHEN x = 1 THEN 100.0 ELSE 1.0 END
                            FROM long_sequence(20_000)
                            """
            );

            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );

            // 150 trades alternating A/RARE, 100us apart: the gap between ASOF positions is 100 rows.
            execute(
                    """
                            INSERT INTO trades
                            SELECT dateadd('u', (x * 100)::INT, '2024-01-01T00:00:00.000000Z'),
                                   CASE WHEN x % 2 = 0 THEN 'RARE' ELSE 'A' END,
                                   1.0
                            FROM long_sequence(150)
                            """
            );

            String sql = """
                    SELECT t.sym, count() AS n, avg(p.price) AS avg_price
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    LIST (0) AS h
                    GROUP BY t.sym
                    ORDER BY t.sym
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tn\tavg_price
                            A\t75\t1.0
                            RARE\t75\t100.0
                            """);

            // The same run of positions through the row-preserving factories.
            assertQuery("""
                    SELECT sym, count() AS n, avg(price) AS avg_price FROM (
                        SELECT t.sym, p.price FROM trades AS t
                        HORIZON JOIN prices AS p ON (t.sym = p.sym) LIST (0) AS h
                    ) ORDER BY sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tn\tavg_price
                            A\t75\t1.0
                            RARE\t75\t100.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinKeyedAdaptiveScanSwitchCrossPartition() throws Exception {
        // Tests the absolute threshold path that triggers the adaptive switch
        // when ASOF positions cross partition boundaries. When prevAsOfRowId and
        // asOfRowId are in different partitions, the gap overestimates (>=2^44),
        // so the relative check (bwdScanCost > gap * SWITCH_FACTOR) won't trigger.
        // The absolute threshold (bwdScanCost > BWD_SCAN_ABSOLUTE_THRESHOLD) handles
        // this case.
        assertMemoryLeak(() -> {
            // Set a low absolute threshold so it triggers with modest backward scan cost.
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_ABSOLUTE_THRESHOLD, 64);
            // Set high min gap and switch factor so the relative check won't trigger.
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_MIN_GAP, Long.MAX_VALUE);
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_SWITCH_FACTOR, Long.MAX_VALUE);

            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );

            // 500 price rows per hour across 3 hours (1,500 total).
            // RARE key appears only once at the very beginning; A everywhere else.
            // Timestamps 1s apart within each hour partition.
            execute(
                    """
                            INSERT INTO prices
                            SELECT dateadd('s', ((x - 1) % 500)::int, dateadd('h', ((x - 1) / 500)::int, '2024-01-01T00:00:00.000000Z')),
                                   CASE WHEN x = 1 THEN 'RARE' ELSE 'A' END,
                                   CASE WHEN x = 1 THEN 100.0 ELSE 1.0 END
                            FROM long_sequence(1500)
                            """
            );

            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );

            // Trades span across partition boundaries.
            // The RARE key lookups trigger expensive backward scans that accumulate
            // cost across partitions, eventually exceeding the absolute threshold.
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:04:00.000000Z', 'A', 1.0),
                                ('2024-01-01T00:08:00.000000Z', 'RARE', 1.0),
                                ('2024-01-01T01:04:00.000000Z', 'A', 1.0),
                                ('2024-01-01T01:08:00.000000Z', 'RARE', 1.0),
                                ('2024-01-01T02:04:00.000000Z', 'A', 1.0),
                                ('2024-01-01T02:08:00.000000Z', 'RARE', 1.0)
                            """
            );

            String sql = "SELECT t.sym, count() AS n, avg(p.price) AS avg_price " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0) AS h " +
                    "GROUP BY t.sym " +
                    "ORDER BY t.sym";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tn\tavg_price
                            A\t3\t1.0
                            RARE\t3\t100.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinKeyedAllMasterSymbolsMissing() throws Exception {
        // All master symbols have no match in the slave table.
        // Exercises the hasNonExistentKey() fast path in backwardScanForKeyMatch.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'B', 20.0),
                                ('2024-01-01T00:00:03.000000Z', 'A', 30.0)
                            """
            );

            // Slave has only symbol C — no overlap with master
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2024-01-01T00:00:00.500000Z', 'C', 100.0),
                                ('2024-01-01T00:00:02.500000Z', 'C', 200.0)
                            """
            );

            String sql = "SELECT t.sym, h.offset / " + getSecondsDivisor() + " AS sec_offs, count() AS n, avg(p.price) AS avg_price " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0, 5s) AS h " +
                    "GROUP BY t.sym, sec_offs " +
                    "ORDER BY t.sym, h.offset";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tsec_offs\tn\tavg_price
                            A\t0\t2\tnull
                            A\t5\t2\tnull
                            B\t0\t1\tnull
                            B\t5\t1\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinKeyedLong256AggregatesOnMissingSymbol() throws Exception {
        // A keyed HORIZON JOIN that aggregates a LONG256 slave column for a master
        // symbol with no ASOF match used to NPE in the reduce path: the combined
        // HorizonJoinRecord returned a Java-null Long256 for the absent slave row,
        // so count(p.val) tripped Long256Impl.isNull(null) (NULL_LONG256.equals(null)
        // dereferencing the null arg), and first/last(p.val) dereferenced the same
        // Java-null Long256. The record now returns the
        // NULL_LONG256 sentinel, matching the contract a real record honours, so the
        // absent slave LONG256 reads as null. Run both the parallel and the
        // single-threaded factories explicitly so the fix is pinned on both paths.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, val LONG256) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'B', 20.0),
                                ('2024-01-01T00:00:03.000000Z', 'A', 30.0),
                                ('2024-01-01T00:00:04.000000Z', 'C', 40.0)
                            """
            );

            // Slave has A and C but not B, so B's master row has no ASOF match
            // and its LONG256 aggregates read an absent slave record.
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 0x10),
                                ('2024-01-01T00:00:00.500000Z', 'C', 0x30),
                                ('2024-01-01T00:00:02.500000Z', 'A', 0x15),
                                ('2024-01-01T00:00:03.500000Z', 'C', 0x35)
                            """
            );

            String sql = "SELECT t.sym, count(p.val) AS n, first(p.val) AS fst, last(p.val) AS lst, sum(p.val) AS s " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0) AS h " +
                    "GROUP BY t.sym " +
                    "ORDER BY t.sym";

            for (boolean parallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(parallel);
                assertQuery(sql)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                sym\tn\tfst\tlst\ts
                                A\t2\t0x10\t0x15\t0x25
                                B\t0\t\t\t
                                C\t1\t0x35\t0x35\t0x35
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinKeyedMissingSymbolsMultipleOffsets() throws Exception {
        // Mixed existing and missing symbols with multiple horizon offsets.
        // Ensures forward/backward scan state isn't corrupted by missing symbols.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:01.500000Z', 'B', 15.0),
                                ('2024-01-01T00:00:02.000000Z', 'A', 20.0),
                                ('2024-01-01T00:00:03.000000Z', 'C', 30.0),
                                ('2024-01-01T00:00:04.000000Z', 'A', 40.0)
                            """
            );

            // Slave has only A — B and C are missing
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T00:00:02.500000Z', 'A', 200.0),
                                ('2024-01-01T00:00:06.500000Z', 'A', 300.0)
                            """
            );

            String sql = "SELECT t.sym, h.offset / " + getSecondsDivisor() + " AS sec_offs, count() AS n, avg(p.price) AS avg_price " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 5s STEP 5s AS h " +
                    "GROUP BY t.sym, sec_offs " +
                    "ORDER BY t.sym, h.offset";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tsec_offs\tn\tavg_price
                            A\t0\t3\t133.33333333333334
                            A\t5\t3\t266.6666666666667
                            B\t0\t1\tnull
                            B\t5\t1\tnull
                            C\t0\t1\tnull
                            C\t5\t1\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinKeyedMultipleSlavePartitions() throws Exception {
        // Tests seekEstimate with keyed ASOF and multiple slave partitions.
        // Catches the timestamp scaling bug where seekEstimate overshoots to the
        // last frame when master=NANO and slave=MICRO, missing correct matches
        // in middle partitions.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );

            // Each day has one trade with a distinct symbol
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T12:00:00.000000Z', 'A', 10),
                                ('2024-01-02T12:00:00.000000Z', 'B', 20),
                                ('2024-01-03T12:00:00.000000Z', 'C', 30)
                            """
            );

            // Prices in 3 partitions (days) with matching symbols
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2024-01-01T06:00:00.000000Z', 'A', 100.0),
                                ('2024-01-02T06:00:00.000000Z', 'B', 200.0),
                                ('2024-01-03T06:00:00.000000Z', 'C', 300.0)
                            """
            );

            // Each trade matches the latest price <= its timestamp with matching key.
            // Trade A (day1 12:00) → price 100.0 (day1 06:00, sym A)
            // Trade B (day2 12:00) → price 200.0 (day2 06:00, sym B)
            // Trade C (day3 12:00) → price 300.0 (day3 06:00, sym C)
            assertQuery("""
                    SELECT t.sym, avg(p.price)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tavg
                            A\t100.0
                            B\t200.0
                            C\t300.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinKeyedOnQuoteProtectedAlias() throws Exception {
        // The master join key is a dotted alias the compiler wraps in protective quotes;
        // the composed reference m."k.b" must resolve against the projection metadata,
        // which stores the name unquoted.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE src (k INT, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE ref (k INT, v DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO src VALUES
                                (1, '2000-01-01T00:00:01.000000Z'),
                                (2, '2000-01-01T00:00:01.000000Z')
                            """
            );
            execute(
                    """
                            INSERT INTO ref VALUES
                                (1, 100.0, '2000-01-01T00:00:00.500000Z'),
                                (2, 200.0, '2000-01-01T00:00:00.500000Z')
                            """
            );

            assertQuery("""
                    SELECT m."k.b", avg(r.v)
                    FROM (SELECT k AS "k.b", ts FROM src) m
                    HORIZON JOIN ref AS r ON (m."k.b" = r.k)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY m."k.b"
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k.b\tavg
                            1\t100.0
                            2\t200.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinKeyedSomeMasterSymbolsMissing() throws Exception {
        // Some master symbols exist in slave, some don't.
        // Matching symbols produce results, non-matching produce NULLs.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'B', 20.0),
                                ('2024-01-01T00:00:03.000000Z', 'A', 30.0),
                                ('2024-01-01T00:00:04.000000Z', 'C', 40.0)
                            """
            );

            // Slave has A and C but not B
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T00:00:00.500000Z', 'C', 300.0),
                                ('2024-01-01T00:00:02.500000Z', 'A', 150.0),
                                ('2024-01-01T00:00:03.500000Z', 'C', 350.0)
                            """
            );

            String sql = "SELECT t.sym, h.offset / " + getSecondsDivisor() + " AS sec_offs, count() AS n, avg(p.price) AS avg_price " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0) AS h " +
                    "GROUP BY t.sym, sec_offs " +
                    "ORDER BY t.sym, h.offset";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tsec_offs\tn\tavg_price
                            A\t0\t2\t125.0
                            B\t0\t1\tnull
                            C\t0\t1\t350.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinListNotMonotonicallyIncreasing() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT h.offset, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0s, 2s, 1s) AS h")
                    .noLeakCheck()
                    .fails(105, "LIST offsets must be monotonically increasing");
        });
    }

    @Test
    public void testHorizonJoinListTooManyOffsets() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_MAX_OFFSETS, 4);
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT h.offset, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0s, 1s, 2s, 3s, 4s) AS h")
                    .noLeakCheck()
                    .fails(120, "LIST has too many offsets [count=5, max=4]");
        });
    }

    @Test
    public void testHorizonJoinLoopingRecordSink() throws Exception {
        // RecordSinkFactory.getInstanceClass() returns null when the looping sink is forced, or for a
        // key too large for bytecode with chunked copiers disabled. The horizon generators used to
        // read a null class as "no join key": the join silently matched the latest right-hand row
        // of any key, and the single-threaded multi-slave factories failed with an NPE instead.
        // Each of the eight horizon factories must keep the key with the LoopingRecordSink fallback.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, RecordSinkFactory.SINK_TYPE_LOOPING);
            createHorizonTradesAndQuoteTables();

            final String oneSecond = String.valueOf(getSecondsDivisor());
            final String keyedResult = """
                    sym\toffset\ta
                    A\t0\t20.0
                    A\t#1s\t40.0
                    B\t0\t20.0
                    B\t#1s\t60.0
                    C\t0\t40.0
                    C\t#1s\t40.0
                    """.replace("#1s", oneSecond);
            final String multiKeyedResult = """
                    sym\toffset\ta\tk
                    A\t0\t20.0\t21.0
                    A\t#1s\t40.0\t41.0
                    B\t0\t20.0\t21.0
                    B\t#1s\t60.0\t61.0
                    C\t0\t40.0\t41.0
                    C\t#1s\t40.0\t41.0
                    """.replace("#1s", oneSecond);
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                final String singlePlan = isParallel ? "Async Horizon Join workers: 1 offsets: 2" : "Horizon Join offsets: 2";
                final String multiPlan = isParallel ? "Async Multi Horizon Join workers: 1 offsets: 2" : "Multi Horizon Join offsets: 2";

                assertQuery("""
                        SELECT t.sym, h.offset, avg(q.bid) a
                        FROM trades t
                        HORIZON JOIN quotes q ON (sym)
                            LIST (0s, 1s) AS h
                        ORDER BY sym, offset
                        """)
                        .noLeakCheck()
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]")
                        .withPlanContaining(singlePlan)
                        .returns(keyedResult);
                assertQuery("SELECT avg(q.bid) a, count() c FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]")
                        .withPlanContaining(singlePlan)
                        .returns("""
                                a\tc
                                35.0\t8
                                """);
                assertQuery("""
                        SELECT t.sym, h.offset, avg(b.bid) a, avg(k.ask) k
                        FROM trades t
                        HORIZON JOIN bids b ON (sym)
                        HORIZON JOIN asks k ON (sym)
                            LIST (0s, 1s) AS h
                        ORDER BY sym, offset
                        """)
                        .noLeakCheck()
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]", "bids", "asks")
                        .withPlanContaining(multiPlan)
                        .returns(multiKeyedResult);
                assertQuery("""
                        SELECT avg(b.bid) a, avg(k.ask) k
                        FROM trades t
                        HORIZON JOIN bids b ON (sym)
                        HORIZON JOIN asks k ON (sym)
                            LIST (0s, 1s) AS h
                        """)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]", "bids", "asks")
                        .withPlanContaining(multiPlan)
                        .returns("""
                                a\tk
                                35.0\t36.0
                                """);
                // a keyed slave next to a slave without a join key
                assertQuery("""
                        SELECT t.sym, h.offset, avg(b.bid) a, avg(k.ask) k
                        FROM trades t
                        HORIZON JOIN bids b ON (sym)
                        HORIZON JOIN asks k
                            LIST (0s, 1s) AS h
                        ORDER BY sym, offset
                        """)
                        .noLeakCheck()
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]", "bids", "asks")
                        .withPlanContaining(multiPlan)
                        .returns("""
                                sym\toffset\ta\tk
                                A\t0\t20.0\t51.0
                                A\t#1s\t40.0\t56.0
                                B\t0\t20.0\t51.0
                                B\t#1s\t60.0\t61.0
                                C\t0\t40.0\t61.0
                                C\t#1s\t40.0\t61.0
                                """.replace("#1s", oneSecond));
            }
        });
    }

    @Test
    public void testHorizonJoinLoopingRecordSinkMixedKeyTypes() throws Exception {
        // The LoopingRecordSink fallback must write the key the same way on both sides, so it needs
        // the per-side write flags of the generated sinks: symbol as string (SYMBOL vs STRING),
        // string as varchar (VARCHAR vs SYMBOL), and timestamp as nanos (TIMESTAMP_NS vs TIMESTAMP).
        // A missing or swapped flag makes the key bytes differ, and the row doesn't match.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, RecordSinkFactory.SINK_TYPE_LOOPING);
            executeWithRewriteTimestamp(
                    "CREATE TABLE orders (ts #TIMESTAMP, sym SYMBOL, region SYMBOL, venue VARCHAR, k TIMESTAMP_NS, qty LONG) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, region STRING, venue SYMBOL, k TIMESTAMP, price DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE mids (ts #TIMESTAMP, sym SYMBOL, mid DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            // TSLA goes first, so the two tables assign different symbol keys to AAPL. The rows at
            // 0.5s and 1.6s differ from the orders in one key column each; the last one is the
            // latest row overall at both horizon timestamps.
            execute("""
                    INSERT INTO prices VALUES
                        ('1970-01-01T00:00:00.100000Z', 'TSLA', 'US', 'X', '2000-01-01T00:00:00.000000Z', 1.0),
                        ('1970-01-01T00:00:00.500000Z', 'AAPL', 'US', 'X', '2000-01-01T00:00:00.000000Z', 100.0),
                        ('1970-01-01T00:00:00.500000Z', 'AAPL', 'EU', 'X', '2000-01-01T00:00:00.000000Z', 105.0),
                        ('1970-01-01T00:00:00.500000Z', 'AAPL', 'US', 'Y', '2000-01-01T00:00:00.000000Z', 120.0),
                        ('1970-01-01T00:00:00.500000Z', 'AAPL', 'US', 'X', '2000-01-02T00:00:00.000000Z', 130.0),
                        ('1970-01-01T00:00:01.500000Z', 'AAPL', 'US', 'X', '2000-01-01T00:00:00.000000Z', 110.0),
                        ('1970-01-01T00:00:01.500000Z', 'AAPL', 'EU', 'X', '2000-01-01T00:00:00.000000Z', 115.0),
                        ('1970-01-01T00:00:01.600000Z', 'AAPL', 'EU', 'Y', '2000-01-01T00:00:00.000000Z', 999.0)
                    """);
            execute("""
                    INSERT INTO mids VALUES
                        ('1970-01-01T00:00:00.500000Z', 'AAPL', 1.0),
                        ('1970-01-01T00:00:01.500000Z', 'AAPL', 2.0),
                        ('1970-01-01T00:00:01.600000Z', 'TSLA', 9.0)
                    """);
            execute("""
                    INSERT INTO orders VALUES
                        ('1970-01-01T00:00:01.000000Z', 'AAPL', 'US', 'X', '2000-01-01T00:00:00.000000000Z', 100),
                        ('1970-01-01T00:00:01.000000Z', 'AAPL', 'EU', 'X', '2000-01-01T00:00:00.000000000Z', 200)
                    """);

            final String on = "ON (t.sym = p.sym AND t.region = p.region AND t.venue = p.venue AND t.k = p.k)";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                // At offset 0 (1s): US -> 100.0, EU -> 105.0. At offset 1s (2s): US -> 110.0, EU -> 115.0.
                assertQuery("SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, t.region, avg(p.price) " +
                        "FROM orders t HORIZON JOIN prices p " + on + " LIST (0, 1s) AS h " +
                        "ORDER BY sec_offs, t.region")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                sec_offs\tregion\tavg
                                0\tEU\t105.0
                                0\tUS\t100.0
                                1\tEU\t115.0
                                1\tUS\t110.0
                                """);
                assertQuery("SELECT avg(p.price), sum(t.qty) FROM orders t HORIZON JOIN prices p " + on + " LIST (0, 1s) AS h")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                avg\tsum
                                107.5\t600
                                """);
                assertQuery("SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, t.region, avg(p.price), avg(m.mid) " +
                        "FROM orders t HORIZON JOIN prices p " + on + " HORIZON JOIN mids m ON (t.sym = m.sym) LIST (0, 1s) AS h " +
                        "ORDER BY sec_offs, t.region")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                sec_offs\tregion\tavg\tavg1
                                0\tEU\t105.0\t1.0
                                0\tUS\t100.0\t1.0
                                1\tEU\t115.0\t2.0
                                1\tUS\t110.0\t2.0
                                """);
                assertQuery("SELECT avg(p.price), avg(m.mid) FROM orders t HORIZON JOIN prices p " + on +
                        " HORIZON JOIN mids m ON (t.sym = m.sym) LIST (0, 1s) AS h")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                avg\tavg1
                                107.5\t1.5
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinLoopingRecordSinkWorkerPool() throws Exception {
        // Workers use their own ASOF join key sinks, built from the same template as the owner's.
        // Each trade's price equals its quote's bid, so a match on the right key gives d = 0.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10);
            setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, RecordSinkFactory.SINK_TYPE_LOOPING);

            final int workerCount = 4;
            WorkerPool pool = new TestWorkerPool(workerCount, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            executeWithPool(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        sqlExecutionContext.setParallelHorizonJoinEnabled(true);
                        engine.execute(
                                """
                                        CREATE TABLE quotes AS (
                                            SELECT ('S' || (x % 5))::SYMBOL sym, (x % 5)::DOUBLE bid,
                                                   timestamp_sequence('2000-01-01', 1_000_000) ts
                                            FROM long_sequence(1_000)
                                        ) TIMESTAMP(ts) PARTITION BY HOUR
                                        """,
                                sqlExecutionContext
                        );
                        // Drain quotes before copying it: with composite randomisation on, tables are WAL.
                        randomiseCompositePartitions(engine, sqlExecutionContext);
                        engine.execute("CREATE TABLE bids AS (SELECT * FROM quotes) TIMESTAMP(ts) PARTITION BY HOUR", sqlExecutionContext);
                        engine.execute("CREATE TABLE asks AS (SELECT sym, bid + 1 ask, ts FROM quotes) TIMESTAMP(ts) PARTITION BY HOUR", sqlExecutionContext);
                        engine.execute(
                                """
                                        CREATE TABLE trades AS (
                                            SELECT ('S' || (x % 5))::SYMBOL sym, (x % 5)::DOUBLE price,
                                                   timestamp_sequence('2000-01-01T00:00:10', 100_000) ts
                                            FROM long_sequence(5_000)
                                        ) TIMESTAMP(ts) PARTITION BY HOUR
                                        """,
                                sqlExecutionContext
                        );
                        randomiseCompositePartitions(engine, sqlExecutionContext);

                        assertQuery("""
                                SELECT t.sym, count() c, count(q.bid) m, sum(abs(q.bid - t.price)) d
                                FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY sym
                                """)
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .expectSize()
                                .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]", "condition: t.sym = q.sym")
                                .withPlanContaining("Async Horizon Join workers: " + workerCount)
                                .returns("""
                                        sym\tc\tm\td
                                        S0\t2000\t2000\t0.0
                                        S1\t2000\t2000\t0.0
                                        S2\t2000\t2000\t0.0
                                        S3\t2000\t2000\t0.0
                                        S4\t2000\t2000\t0.0
                                        """);
                        assertQuery("""
                                SELECT count() c, count(q.bid) m, sum(abs(q.bid - t.price)) d
                                FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h
                                """)
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]", "condition: t.sym = q.sym")
                                .withPlanContaining("Async Horizon Join workers: " + workerCount)
                                .returns("""
                                        c\tm\td
                                        10000\t10000\t0.0
                                        """);
                        assertQuery("""
                                SELECT t.sym, count(b.bid) m, sum(abs(b.bid - t.price)) d, sum(abs(k.ask - t.price - 1)) e
                                FROM trades t HORIZON JOIN bids b ON (sym) HORIZON JOIN asks k ON (sym) LIST (0s, 1s) AS h ORDER BY sym
                                """)
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .expectSize()
                                .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]", "bids", "asks")
                                .withPlanContaining("Async Multi Horizon Join workers: " + workerCount)
                                .returns("""
                                        sym\tm\td\te
                                        S0\t2000\t0.0\t0.0
                                        S1\t2000\t0.0\t0.0
                                        S2\t2000\t0.0\t0.0
                                        S3\t2000\t0.0\t0.0
                                        S4\t2000\t0.0\t0.0
                                        """);
                        assertQuery("""
                                SELECT count(b.bid) m, sum(abs(b.bid - t.price)) d, sum(abs(k.ask - t.price - 1)) e
                                FROM trades t HORIZON JOIN bids b ON (sym) HORIZON JOIN asks k ON (sym) LIST (0s, 1s) AS h
                                """)
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]", "bids", "asks")
                                .withPlanContaining("Async Multi Horizon Join workers: " + workerCount)
                                .returns("""
                                        m\td\te
                                        10000\t0.0\t0.0
                                        """);
                    }
            );
        });
    }

    @Test
    public void testHorizonJoinMasterKeySharedBySymbolAndVarcharKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE hv (v VARCHAR, sym SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO hv VALUES ('X', 'X', 1, '2024-01-01T00:00:01')");
            execute("INSERT INTO m VALUES ('X', '2024-01-01T00:00:10')");
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery("""
                        SELECT h.offset, avg(q.px)
                        FROM m
                        HORIZON JOIN hv q ON (m.s = q.v AND m.s = q.sym)
                        LIST (0s) AS h
                        GROUP BY h.offset
                        """)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                offset\tavg
                                0\t1.0
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinMasterKeySharedBySlaveColumnsOfMixedTypes() throws Exception {
        // A HORIZON JOIN that pairs one master column with a slave column of its type and one of another type keys on
        // the first pair and filters the slave on the equality of the two slave columns, in either order. With no
        // slave column of a type it can key, it fails at the last pair.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (x INT, l LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                        (1, 1, '2024-01-01T00:00:02Z'),
                        (2, 5, '2024-01-01T00:00:04Z'),
                        (3, 3, '2024-01-01T00:00:06Z'),
                        (NULL, NULL, '2024-01-01T00:00:08Z')
                    """);
            execute("CREATE TABLE s (x INT, l LONG, d DATE, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                        (1, 1, NULL, 1.0, '2024-01-01T00:00:01Z'),
                        (2, 2, NULL, 2.0, '2024-01-01T00:00:03Z'),
                        (3, 7, NULL, 3.0, '2024-01-01T00:00:05Z'),
                        (NULL, NULL, NULL, 4.0, '2024-01-01T00:00:07Z')
                    """);
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                for (String condition : new String[]{"s.l = m.x AND s.x = m.x", "s.x = m.x AND s.l = m.x"}) {
                    assertQuery("SELECT m.ts, s.v FROM m HORIZON JOIN s ON (" + condition + ") LIST (0s) AS h ORDER BY 1, 2")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .withBatchPlanContaining("Horizon Join", "filter: s.x = s.l")
                            .withPlanContaining("slave filter: x=l")
                            .returns("""
                                    ts\tv
                                    2024-01-01T00:00:02.000000Z\t1.0
                                    2024-01-01T00:00:04.000000Z\t2.0
                                    2024-01-01T00:00:06.000000Z\tnull
                                    2024-01-01T00:00:08.000000Z\t4.0
                                    """);
                }
                final String select = "SELECT avg(s.v) FROM m HORIZON JOIN s ON (";
                assertQuery(select + "s.l = m.x AND s.d = m.x) LIST (0s) AS h").noLeakCheck()
                        .fails(select.length() + "s.l = m.x AND ".length(), "join column type mismatch");
                assertQuery(select + "s.d = m.x AND s.l = m.x) LIST (0s) AS h").noLeakCheck()
                        .fails(select.length() + "s.d = m.x AND ".length(), "join column type mismatch");
            }
        });
    }

    @Test
    public void testHorizonJoinMasterKeySharedBySymbolKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE h (a SYMBOL, b SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO h VALUES
                        ('X', 'yy', 7, '2024-01-01T00:00:00'),
                        ('zz', 'X', 8, '2024-01-01T00:00:00'),
                        ('X', 'X', 1, '2024-01-01T00:00:01')
                    """);
            execute("INSERT INTO m VALUES ('X', '2024-01-01T00:00:10')");
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery("""
                        SELECT h.offset, avg(q.px)
                        FROM m
                        HORIZON JOIN h q ON (m.s = q.a AND m.s = q.b)
                        LIST (0s) AS h
                        GROUP BY h.offset
                        """)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                offset\tavg
                                0\t1.0
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinMasterKeySharedBySymbolKeysFiltersSlave() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (a SYMBOL, c SYMBOL, cv VARCHAR, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                        ('X', 'X', 'X', 1.0, '2024-01-01T00:00:01Z'),
                        ('X', 'Y', 'Y', 2.0, '2024-01-01T00:00:02Z'),
                        (NULL, NULL, NULL, 3.0, '2024-01-01T00:00:03Z'),
                        ('Y', 'Y', 'Y', 4.0, '2024-01-01T00:00:04Z'),
                        ('Y', NULL, NULL, 5.0, '2024-01-01T00:00:05Z'),
                        (NULL, 'Y', 'Y', 6.0, '2024-01-01T00:00:06Z')
                    """);
            execute("CREATE TABLE m (mx SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                        ('X', '2024-01-01T00:00:02Z'),
                        (NULL, '2024-01-01T00:00:04Z'),
                        ('Y', '2024-01-01T00:00:06Z'),
                        ('Z', '2024-01-01T00:00:06Z')
                    """);
            final String rows = """
                    ts\toffset\tv
                    2024-01-01T00:00:02.000000Z\t0\t1.0
                    2024-01-01T00:00:02.000000Z\t1000000\t1.0
                    2024-01-01T00:00:04.000000Z\t0\t3.0
                    2024-01-01T00:00:04.000000Z\t1000000\t3.0
                    2024-01-01T00:00:06.000000Z\t0\t4.0
                    2024-01-01T00:00:06.000000Z\t0\tnull
                    2024-01-01T00:00:06.000000Z\t1000000\t4.0
                    2024-01-01T00:00:06.000000Z\t1000000\tnull
                    """;
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery("SELECT m.ts, h.offset, s.v FROM m HORIZON JOIN s ON (s.a = m.mx AND s.c = m.mx) LIST (0s, 1s) AS h ORDER BY 1, 2")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "filter: s.a = s.c")
                        .withPlanContaining("slave filter: a=c")
                        .returns(rows);
                assertQuery("SELECT m.ts, h.offset, s.v FROM m HORIZON JOIN s ON (s.a = m.mx AND s.cv = m.mx) LIST (0s, 1s) AS h ORDER BY 1, 2")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "filter: s.a = s.cv")
                        .withPlanContaining("slave filter: a=cv")
                        .returns(rows);
                assertQuery("SELECT count(*), count(s.v), sum(s.v) FROM m HORIZON JOIN s ON (s.a = m.mx AND s.c = m.mx) LIST (0s, 1s) AS h")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "filter: s.a = s.c")
                        .withPlanContaining("slave filter: a=c")
                        .returns("""
                                count\tcount1\tsum
                                8\t6\t16.0
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinMasterKeysShareSlaveColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (s SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p VALUES
                        ('A', 1.0, '2024-01-01T00:00:01Z'),
                        ('B', 2.0, '2024-01-01T00:00:02Z'),
                        (NULL, 3.0, '2024-01-01T00:00:03Z'),
                        ('A', 4.0, '2024-01-01T00:00:04Z')
                    """);
            execute("CREATE TABLE t (s1 SYMBOL, s2 SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('A', 'A', 'A', '2024-01-01T00:00:02Z'),
                        ('A', 'B', 'A', '2024-01-01T00:00:03Z'),
                        ('B', 'B', 'B', '2024-01-01T00:00:04Z'),
                        (NULL, NULL, NULL, '2024-01-01T00:00:05Z'),
                        ('C', 'C', 'C', '2024-01-01T00:00:06Z'),
                        (NULL, 'A', '', '2024-01-01T00:00:07Z')
                    """);
            final String q = "HORIZON JOIN p q ON (t.s1 = q.s AND t.s2 = q.s)";
            final String r = "HORIZON JOIN p r ON (t.s1 = r.s AND t.v = r.s)";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery("SELECT count(*), count(q.price), sum(q.price) FROM t " + q + " LIST (0s, 1s) AS h")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "condition: t.s1 = q.s AND t.s2 = q.s")
                        .withPlanContaining("keyCheck: s1=s2")
                        .returns("""
                                count\tcount1\tsum
                                12\t6\t12.0
                                """);
                assertQuery("SELECT count(*), count(r.price), sum(r.price) FROM t " + r + " LIST (0s, 1s) AS h")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "condition: t.s1 = r.s AND t.v = r.s")
                        .withPlanContaining("keyCheck: s1=v")
                        .returns("""
                                count\tcount1\tsum
                                12\t8\t17.0
                                """);
                assertQuery("SELECT h.offset, count(q.price), sum(q.price) FROM t " + q + " LIST (0s, 1s) AS h ORDER BY 1")
                        .noLeakCheck()
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "condition: t.s1 = q.s AND t.s2 = q.s")
                        .withPlanContaining("keyCheck: s1=s2")
                        .returns("""
                                offset\tcount\tsum
                                0\t3\t6.0
                                1000000\t3\t6.0
                                """);
                assertQuery("SELECT h.offset, count(q.price), sum(q.price), count(r.price), sum(r.price) FROM t " + q + " " + r
                        + " LIST (0s, 1s) AS h ORDER BY 1")
                        .noLeakCheck()
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "condition: t.s1 = q.s AND t.s2 = q.s", "condition: t.s1 = r.s AND t.v = r.s")
                        .withPlanContaining("keyCheck: s1=s2", "keyCheck: s1=v")
                        .returns("""
                                offset\tcount\tsum\tcount1\tsum1
                                0\t3\t6.0\t4\t7.0
                                1000000\t3\t6.0\t4\t10.0
                                """);
                assertQuery("SELECT count(q.price), sum(q.price), count(r.price), sum(r.price) FROM t " + q + " " + r + " LIST (0s, 1s) AS h")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "condition: t.s1 = q.s AND t.s2 = q.s", "condition: t.s1 = r.s AND t.v = r.s")
                        .withPlanContaining("keyCheck: s1=s2", "keyCheck: s1=v")
                        .returns("""
                                count\tsum\tcount1\tsum1
                                6\t12.0\t8\t17.0
                                """);
                assertQuery("SELECT t.ts, h.offset, q.price, r.price r_price FROM t " + q + " " + r + " LIST (0s, 1s) AS h ORDER BY 1, 2")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "condition: t.s1 = q.s AND t.s2 = q.s", "condition: t.s1 = r.s AND t.v = r.s")
                        .withPlanContaining("keyCheck: s1=s2", "keyCheck: s1=v")
                        .returns("""
                                ts\toffset\tprice\tr_price
                                2024-01-01T00:00:02.000000Z\t0\t1.0\t1.0
                                2024-01-01T00:00:02.000000Z\t1000000\t1.0\t1.0
                                2024-01-01T00:00:03.000000Z\t0\tnull\t1.0
                                2024-01-01T00:00:03.000000Z\t1000000\tnull\t4.0
                                2024-01-01T00:00:04.000000Z\t0\t2.0\t2.0
                                2024-01-01T00:00:04.000000Z\t1000000\t2.0\t2.0
                                2024-01-01T00:00:05.000000Z\t0\t3.0\t3.0
                                2024-01-01T00:00:05.000000Z\t1000000\t3.0\t3.0
                                2024-01-01T00:00:06.000000Z\t0\tnull\tnull
                                2024-01-01T00:00:06.000000Z\t1000000\tnull\tnull
                                2024-01-01T00:00:07.000000Z\t0\tnull\tnull
                                2024-01-01T00:00:07.000000Z\t1000000\tnull\tnull
                                """);
                assertQuery("SELECT t.ts, h.offset, q.price FROM t " + q + " LIST (0s, 1s) AS h ORDER BY 1, 2")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "condition: t.s1 = q.s AND t.s2 = q.s")
                        .withPlanContaining("keyCheck: s1=s2")
                        .returns("""
                                ts\toffset\tprice
                                2024-01-01T00:00:02.000000Z\t0\t1.0
                                2024-01-01T00:00:02.000000Z\t1000000\t1.0
                                2024-01-01T00:00:03.000000Z\t0\tnull
                                2024-01-01T00:00:03.000000Z\t1000000\tnull
                                2024-01-01T00:00:04.000000Z\t0\t2.0
                                2024-01-01T00:00:04.000000Z\t1000000\t2.0
                                2024-01-01T00:00:05.000000Z\t0\t3.0
                                2024-01-01T00:00:05.000000Z\t1000000\t3.0
                                2024-01-01T00:00:06.000000Z\t0\tnull
                                2024-01-01T00:00:06.000000Z\t1000000\tnull
                                2024-01-01T00:00:07.000000Z\t0\tnull
                                2024-01-01T00:00:07.000000Z\t1000000\tnull
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinMasterKeysShareSlaveColumnAcrossWorkers() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 16);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
            setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 16);
            setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 16);
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            executeWithPool(pool, (engine, compiler, context) -> {
                // s2 differs from s1 on every third trade, and both are NULL on every seventh, which the key check pairs.
                engine.execute("""
                        CREATE TABLE trades AS (
                            SELECT timestamp_sequence('2000-01-01T00:00:01Z'::TIMESTAMP, 1_000_000) ts,
                                   CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 8)::SYMBOL END s1,
                                   CASE WHEN x % 7 = 0 THEN NULL WHEN x % 3 = 0 THEN ((x + 1) % 8)::SYMBOL ELSE (x % 8)::SYMBOL END s2
                            FROM long_sequence(512)
                        ) TIMESTAMP(ts)
                        """, context);
                engine.execute("""
                        CREATE TABLE quotes AS (
                            SELECT timestamp_sequence('2000-01-01T00:00:00.5Z'::TIMESTAMP, 100_000) ts,
                                   CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 8)::SYMBOL END s,
                                   x::DOUBLE price
                            FROM long_sequence(5_120)
                        ) TIMESTAMP(ts)
                        """, context);
                // Each query against a join keyed on s1 that drops the quote of a trade whose s1 and s2 differ.
                final String q = "CASE WHEN t.s1 = t.s2 THEN q.price END";
                final String r = "CASE WHEN t.s1 = t.s2 THEN r.price END";
                final String shared = "HORIZON JOIN quotes q ON (t.s1 = q.s AND t.s2 = q.s) ";
                final String sharedR = "HORIZON JOIN quotes r ON (t.s2 = r.s AND t.s1 = r.s) ";
                final String range = "RANGE FROM -2s TO 2s STEP 1s AS h";
                final String[] queries = {
                        "SELECT t.s1, count(q.price) c, sum(q.price) s FROM trades t " + shared + range + " ORDER BY 1",
                        "SELECT t.s1, count(" + q + ") c, sum(" + q + ") s FROM trades t HORIZON JOIN quotes q ON (t.s1 = q.s) " + range + " ORDER BY 1",
                        "SELECT count(q.price) c, sum(q.price) s FROM trades t " + shared + range,
                        "SELECT count(" + q + ") c, sum(" + q + ") s FROM trades t HORIZON JOIN quotes q ON (t.s1 = q.s) " + range,
                        "SELECT t.s1, sum(q.price) s, sum(r.price) s1 FROM trades t " + shared + sharedR + range + " ORDER BY 1",
                        "SELECT t.s1, sum(" + q + ") s, sum(" + r + ") s1 FROM trades t HORIZON JOIN quotes q ON (t.s1 = q.s) "
                                + "HORIZON JOIN quotes r ON (t.s2 = r.s) " + range + " ORDER BY 1",
                        "SELECT t.ts, h.offset, q.price FROM trades t " + shared + "LIST (-1s, 0s, 1s) AS h ORDER BY 1, 2",
                        "SELECT t.ts, h.offset, " + q + " price FROM trades t HORIZON JOIN quotes q ON (t.s1 = q.s) "
                                + "LIST (-1s, 0s, 1s) AS h ORDER BY 1, 2"
                };
                final Class<?>[] parallelFactories = {
                        AsyncHorizonJoinRecordCursorFactory.class,
                        AsyncHorizonJoinNotKeyedRecordCursorFactory.class,
                        AsyncMultiHorizonJoinRecordCursorFactory.class,
                        AsyncHorizonJoinProjectionRecordCursorFactory.class
                };
                final StringSink expected = new StringSink();
                for (boolean isParallel : new boolean[]{false, true}) {
                    context.setParallelHorizonJoinEnabled(isParallel);
                    for (int i = 0; i < queries.length; i += 2) {
                        TestUtils.printSql(compiler, context, "EXPLAIN " + queries[i], expected);
                        if (isBatchEngine()) {
                            // BATCH preserves shared-key equalities in Horizon Join condition: instead of LEGACY keyCheck:.
                            TestUtils.assertContains(expected, "Horizon Join");
                            TestUtils.assertContains(expected, "condition: t.s1 = q.s AND t.s2 = q.s");
                        } else {
                            TestUtils.assertContains(expected, "keyCheck: s1=s2");
                        }
                        TestUtils.printSql(compiler, context, queries[i + 1], expected);
                        try (RecordCursorFactory factory = engine.select(queries[i], context)) {
                            if (isParallel && !isBatchEngine()) {
                                // LEGACY verifies exact AsyncHorizonJoin* factory classes; BATCH uses Horizon Join above.
                                TestUtils.assertFactoryInTree(factory, parallelFactories[i / 2]);
                            }
                            new QueryAssertion(engine, factory).withContext(context).inferTimestamp().inferRandomAccess().expectSize()
                                    .returns(expected);
                        }
                    }
                }
            });
        });
    }

    @Test
    public void testHorizonJoinMasterNoDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades_nots (ts TIMESTAMP, sym SYMBOL, qty DOUBLE)");
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(p.price) " +
                    "FROM trades_nots AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0s) AS h")
                    .noLeakCheck()
                    .fails(42, "left side of time series join has no timestamp");
        });
    }

    @Test
    public void testHorizonJoinMasterSortedByTimestampWithoutRandomAccess() throws Exception {
        // ASOF JOIN and hash join sub-queries keep the timestamp order of their left-hand side but offer no random
        // access, so ORDER BY on that timestamp keeps its sort for the single-threaded HORIZON JOIN. Without the
        // ORDER BY the HORIZON JOIN rejects them.
        assertMemoryLeak(() -> {
            createRowIdJoinTables();
            final String horizon = "SELECT h.offset, w.sym, count() c, sum(w.pp) spp, avg(q.bid) ab FROM %s w " +
                    "HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h ORDER BY 1, 2";
            final String asOf = "SELECT t.ts, t.sym, x.price pp FROM trades t ASOF JOIN prices x ON (sym)";
            execute("CREATE TABLE asof_ref AS (" + asOf + " ORDER BY t.ts) TIMESTAMP(ts) PARTITION BY DAY");
            final String oneSecond = oneSecondOffset();
            // ASOF JOIN pairs the trades of A with the prices 2.0, 4.0 and 3.0, those of B with 6.0 twice; at offset 0
            // the trades of A see the quotes 100, 102 and 104, those of B 200 and 202, at 1s each quote is one higher.
            final String asOfExpected = "offset\tsym\tc\tspp\tab\n" +
                    "0\tA\t3\t9.0\t102.0\n" +
                    "0\tB\t2\t12.0\t201.0\n" +
                    oneSecond + "\tA\t3\t9.0\t103.0\n" +
                    oneSecond + "\tB\t2\t12.0\t202.0\n";
            // the symbol index scan of ti reads the trades of A
            final String indexScanAsOf = "(SELECT t.ts, t.sym, x.price pp FROM ti t ASOF JOIN prices x ON (sym) WHERE t.sym = 'A' ORDER BY t.ts)";
            // the weights of A and B are 10.0 and 20.0
            final String hashJoin = "(SELECT t.ts, t.sym, x.w pp FROM trades t JOIN weights x ON (sym) ORDER BY t.ts)";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery(horizon.formatted("(" + asOf + " ORDER BY t.ts)"))
                        .noLeakCheck()
                        .sizeMayVary()
                        .withBatchPlanContaining("Horizon Join", "Asof Join Frame Lookup")
                        .withPlanContaining("Horizon Join", "Encode sort\n", "keys: [ts]", "AsOf Join")
                        .withPlanNotContaining("Async Horizon Join")
                        .returns(asOfExpected);
                assertSqlCursors(horizon.formatted("asof_ref"), horizon.formatted("(" + asOf + " ORDER BY t.ts)"));
                assertQuery(horizon.formatted(indexScanAsOf))
                        .noLeakCheck()
                        .sizeMayVary()
                        .withBatchPlanContaining("Horizon Join", "Asof Join Frame Lookup")
                        .withPlanContaining("Horizon Join", "Encode sort\n", "keys: [ts]", "AsOf Join")
                        .withPlanNotContaining("Async Horizon Join")
                        .returns("offset\tsym\tc\tspp\tab\n" +
                                "0\tA\t3\t9.0\t102.0\n" +
                                oneSecond + "\tA\t3\t9.0\t103.0\n");
                assertQuery(horizon.formatted(hashJoin))
                        .noLeakCheck()
                        .sizeMayVary()
                        .withBatchPlanContaining("Horizon Join", "Hash Join")
                        .withPlanContaining("Horizon Join", "Encode sort\n", "keys: [ts]", "Hash Join")
                        .withPlanNotContaining("Async Horizon Join")
                        .returns("offset\tsym\tc\tspp\tab\n" +
                                "0\tA\t3\t30.0\t102.0\n" +
                                "0\tB\t2\t40.0\t201.0\n" +
                                oneSecond + "\tA\t3\t30.0\t103.0\n" +
                                oneSecond + "\tB\t2\t40.0\t202.0\n");
                final String unsorted = horizon.formatted("(" + asOf + ")");
                if (!isBatchEngine()) {
                    assertExceptionNoLeakCheck(unsorted, unsorted.indexOf("HORIZON"), "left-hand side of HORIZON JOIN can only be a table with an optional filter");
                } else {
                    // The batch engine reads timestamp-ordered ASOF JOIN subqueries as the HORIZON JOIN master without requiring random access.
                    assertQuery(unsorted)
                            .noLeakCheck()
                            .sizeMayVary()
                            .withBatchPlanContaining("Horizon Join", "Asof Join Frame Lookup")
                            .returns(asOfExpected);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinMissingRangeOrList() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT h.offset, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "AS h")
                    .noLeakCheck()
                    .fails(// Missing RANGE or LIST
                            91, "unexpected token [AS]");
        });
    }

    @Test
    public void testHorizonJoinNestedWindowFunctionNotAllowed() throws Exception {
        // A window function nested in a select expression used to skip the HORIZON JOIN window check.
        // The column went to a window model that pre-empted the horizon model, and code generation
        // failed with "Invalid column" at position 0. A window function next to an aggregate reached
        // the horizon model as a plain aggregate: sum(q.bid) - sum(q.bid) OVER () returned 0.
        assertMemoryLeak(() -> {
            createHorizonTradesAndQuoteTables();

            final String hj = " FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h";
            final String[][] queries = {
                    {"SELECT h.offset, row_number() OVER () + 1 rn" + hj, "row_number"},
                    {"SELECT h.offset, avg(q.bid) a, row_number() OVER () + 1 rn" + hj, "row_number"},
                    {"SELECT t.sym, h.offset, (row_number() OVER ())::string rn" + hj, "row_number"},
                    {"SELECT h.offset, CASE WHEN h.offset > 0 THEN 1 WHEN row_number() OVER () > 1 THEN 2 ELSE rank() OVER () END x" + hj, "row_number"},
                    {"SELECT h.offset, coalesce(q.bid, lag(q.bid) OVER (), 0) x" + hj, "lag"},
                    {"SELECT h.offset, avg(q.bid) OVER () + 1 x" + hj, "avg"},
                    {"SELECT h.offset, max(avg(q.bid) OVER ()) x" + hj, "avg"},
                    {"SELECT h.offset, sum(q.bid) - sum(q.bid) OVER () x" + hj, "sum(q.bid) OVER"},
                    {"SELECT h.offset, avg(q.bid) a, row_number() OVER () + 1 rn" + hj + " GROUP BY h.offset", "row_number"},
                    {"SELECT DISTINCT h.offset, row_number() OVER () + 1 rn" + hj, "row_number"},
                    {"SELECT h.offset, avg(q.bid) a, row_number() OVER w + 1 rn" + hj + " WINDOW w AS ()", "row_number"},
                    {"SELECT h.offset, avg(q.bid) a" + hj + " ORDER BY row_number() OVER ()", "row_number"},
                    {"SELECT h.offset, avg(b.bid) a, row_number() OVER () + 1 rn FROM trades t HORIZON JOIN bids b ON (sym) HORIZON JOIN asks k ON (sym) LIST (0s, 1s) AS h", "row_number"},
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final int position = sql.indexOf(query[1]);
                final String message = "WINDOW functions are not allowed in HORIZON JOIN queries";
                assertQuery(sql)
                        .noLeakCheck()
                        .fails(position, message);

                final String outerPrefix = "SELECT count() FROM (";
                assertQuery(outerPrefix + sql + ")")
                        .noLeakCheck()
                        .fails(outerPrefix.length() + position, message);
            }

            final String oneSecond = String.valueOf(getSecondsDivisor());
            // a window function over a HORIZON JOIN sub-query is allowed
            assertQuery(
                    "SELECT offset, a, row_number() OVER (ORDER BY a DESC) + 1 rn " +
                            "FROM (SELECT h.offset, avg(q.bid) a" + hj + ") ORDER BY a"
            )
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            offset\ta\trn
                            0\t25.0\t3
                            #1s\t45.0\t2
                            """.replace("#1s", oneSecond));
        });
    }

    @Test
    public void testHorizonJoinNonKeyedConstantWhereFalse() throws Exception {
        // A non-keyed HORIZON JOIN aggregate with a compile-time constant-FALSE WHERE must still emit
        // exactly one row with null aggregates, just like a plain non-keyed aggregate over empty input.
        // On HEAD without the fix the constant-fold path in JoinFactoryGenerator replaced the whole HORIZON
        // JOIN factory with an EmptyTableRecordCursorFactory and dropped the mandatory single row, so
        // it returned 0 rows. The runtime-constant (bind-variable) variant stays a runtime no-op and
        // returned the single row, so the query fuzzer's bind pass flagged the divergence.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 10)
                            """
            );
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 5)
                            """
            );

            // Non-keyed: a single null-aggregate row regardless of the constant-false WHERE.
            String notKeyed = "SELECT avg(p.price) AS a0, sum(t.qty) AS a1 " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "WHERE FALSE";
            assertQuery(notKeyed)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a0\ta1
                            null\tnull
                            """);

            // The runtime-constant (bind-variable) form must agree with the literal form.
            bindVariableService.clear();
            bindVariableService.setBoolean("b0", false);
            String notKeyedBind = "SELECT avg(p.price) AS a0, sum(t.qty) AS a1 " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "WHERE :b0::BOOLEAN";
            assertSqlCursors(notKeyed, notKeyedBind);

            // Keyed shape is unchanged: an empty grouping key set yields 0 rows.
            String keyed = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price) AS a0 " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "WHERE FALSE";
            assertQuery(keyed)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\ta0
                            """);
        });
    }

    @Test
    public void testHorizonJoinNotKeyedAdaptiveScanSwitch() throws Exception {
        // Not-keyed counterpart of testHorizonJoinKeyedAdaptiveScanSwitch.
        // No GROUP BY keys, so the not-keyed factory (single output row) is used.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO prices
                            SELECT dateadd('u', (x - 1)::int, '2024-01-01T00:00:00.000000Z'),
                                   CASE WHEN x = 1 THEN 'RARE' ELSE 'A' END,
                                   CASE WHEN x = 1 THEN 100.0 ELSE 1.0 END
                            FROM long_sequence(20_000)
                            """
            );

            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:00.001500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.003000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.004500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.006000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.007500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.009000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.010500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.012000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.013500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.015000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.016500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.018000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.019500Z', 'A', 1.0)
                            """
            );

            // avg across all symbols: 7 A trades at 1.0 + 6 RARE at 100.0
            // = (7*1.0 + 6*100.0) / 13 = 607/13 ≈ 46.692...
            assertQuery("""
                    SELECT avg(p.price) AS avg_price
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_price
                            46.69230769230769
                            """);
        });
    }

    @Test
    public void testHorizonJoinNotKeyedAdaptiveScanSwitchCrossPartition() throws Exception {
        // Not-keyed counterpart of testHorizonJoinKeyedAdaptiveScanSwitchCrossPartition.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_ABSOLUTE_THRESHOLD, 64);
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_MIN_GAP, Long.MAX_VALUE);
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_SWITCH_FACTOR, Long.MAX_VALUE);

            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO prices
                            SELECT dateadd('s', ((x - 1) % 500)::int, dateadd('h', ((x - 1) / 500)::int, '2024-01-01T00:00:00.000000Z')),
                                   CASE WHEN x = 1 THEN 'RARE' ELSE 'A' END,
                                   CASE WHEN x = 1 THEN 100.0 ELSE 1.0 END
                            FROM long_sequence(1500)
                            """
            );

            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:04:00.000000Z', 'A', 1.0),
                                ('2024-01-01T00:08:00.000000Z', 'RARE', 1.0),
                                ('2024-01-01T01:04:00.000000Z', 'A', 1.0),
                                ('2024-01-01T01:08:00.000000Z', 'RARE', 1.0),
                                ('2024-01-01T02:04:00.000000Z', 'A', 1.0),
                                ('2024-01-01T02:08:00.000000Z', 'RARE', 1.0)
                            """
            );

            // avg across all: 3 A at 1.0 + 3 RARE at 100.0 = 303/6 = 50.5
            assertQuery("""
                    SELECT avg(p.price) AS avg_price
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_price
                            50.5
                            """);
        });
    }

    @Test
    public void testHorizonJoinNotKeyedAllColumnTypes() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE prices (
                                ts #TIMESTAMP,
                                sym SYMBOL,
                                col_bool BOOLEAN,
                                col_byte BYTE,
                                col_short SHORT,
                                col_char CHAR,
                                col_int INT,
                                col_long LONG,
                                col_float FLOAT,
                                col_double DOUBLE,
                                col_date DATE,
                                col_str STRING,
                                col_varchar VARCHAR,
                                col_ipv4 IPv4,
                                col_uuid UUID,
                                col_geo GEOHASH(4c),
                                col_arr DOUBLE[],
                                col_dec DECIMAL(10, 2)
                            ) TIMESTAMP(ts)
                            """,
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX')
                            """
            );

            execute(
                    """
                            INSERT INTO prices
                                SELECT '1970-01-01T00:00:01.000000Z'::timestamp, 'AX', true, 1::byte, 2::short, 'X', 42, 100000L, 1.5::float, 3.14,
                                 '2000-01-01T00:00:00.000Z'::date, 'hello', 'world'::varchar, '1.2.3.4'::ipv4,
                                 '11111111-1111-1111-1111-111111111111'::uuid, #sp05, ARRAY[1.0, 2.0], 42.50::decimal(10,2)
                            """
            );

            String sql = """
                    SELECT
                        first(p.col_bool) as fb,
                        first(p.col_byte) as fby,
                        first(p.col_short) as fsh,
                        first(p.col_char) as fch,
                        first(p.col_int) as fi,
                        first(p.col_long) as fl,
                        first(p.col_float) as ff,
                        first(p.col_double) as fd,
                        first(p.col_date) as fdt,
                        first(p.col_str) as fs,
                        first(p.col_varchar) as fvc,
                        first(p.col_ipv4) as fip,
                        first(p.col_uuid) as fu,
                        first(p.col_geo) as fg,
                        first(p.col_arr) as fa,
                        first(p.col_dec) as fdc
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            fb\tfby\tfsh\tfch\tfi\tfl\tff\tfd\tfdt\tfs\tfvc\tfip\tfu\tfg\tfa\tfdc
                            true\t1\t2\tX\t42\t100000\t1.5\t3.14\t2000-01-01T00:00:00.000Z\thello\tworld\t1.2.3.4\t11111111-1111-1111-1111-111111111111\tsp05\t[1.0,2.0]\t42.50
                            """);
        });
    }

    @Test
    public void testHorizonJoinNotKeyedBasic() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:00.000000Z', 'BX', 100),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:01.000000Z', 'BX', 200),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 30)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'BX', 20)
                            """
            );

            // Non-keyed query: no GROUP BY keys, only aggregates
            // For AX trade at 1s with offset 0: ASOF to AX price at 1s -> 20
            // For BX trade at 1s with offset 0: ASOF to BX price at 1s -> 200
            // avg price: (20+200)/2 = 110, sum qty: 10+20 = 30
            String sql = """
                    SELECT avg(p.price), sum(t.qty)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg\tsum
                            110.0\t30.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinNotKeyedCountOnly() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t (sym SYMBOL, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE p (sym SYMBOL, px DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute(
                    """
                            INSERT INTO p VALUES
                                ('AX', 10, '1970-01-01T00:00:00.000000Z'),
                                ('BX', 100, '1970-01-01T00:00:01.000000Z')
                            """
            );
            execute(
                    """
                            INSERT INTO t VALUES
                                ('AX', '1970-01-01T00:00:01.000000Z'),
                                ('BX', '1970-01-01T00:00:02.000000Z'),
                                ('CX', '1970-01-01T00:00:03.000000Z')
                            """
            );
            assertQuery("SELECT count() FROM t HORIZON JOIN p ON (t.sym = p.sym) LIST (0s, 5s) AS h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            6
                            """);
        });
    }

    @Test
    public void testHorizonJoinNotKeyedFirstLastSymbol() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (order_sym SYMBOL, ts #TIMESTAMP, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (price_sym SYMBOL, exchange SYMBOL, ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('AAPL', '2000-01-01T00:00:01.000000Z', 100),
                                ('GOOG', '2000-01-01T00:00:02.000000Z', 200)
                            """
            );

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('AAPL', 'NYSE', '2000-01-01T00:00:00.500000Z', 100.0),
                                ('GOOG', 'NASDAQ', '2000-01-01T00:00:01.500000Z', 200.0)
                            """
            );

            // Order at 1s matches NYSE, order at 2s matches NASDAQ
            String sql = """
                    SELECT first(p.exchange), last(p.exchange), sum(t.qty)
                    FROM orders AS t
                    HORIZON JOIN prices AS p ON (t.order_sym = p.price_sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            first\tlast\tsum
                            NYSE\tNASDAQ\t300
                            """);
        });
    }

    @Test
    public void testHorizonJoinNotKeyedMultipleAggregates() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 30)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 100),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 200)
                            """
            );

            // For trade at 1s with offset 0: price = 20
            // For trade at 2s with offset 0: price = 30
            String sql = """
                    SELECT min(p.price), max(p.price), avg(p.price), sum(p.price), count(*)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            min\tmax\tavg\tsum\tcount
                            20.0\t30.0\t25.0\t50.0\t2
                            """);
        });
    }

    @Test
    public void testHorizonJoinNotKeyedMultipleOffsets() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 30),
                                ('1970-01-01T00:00:03.000000Z', 'AX', 40)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 100)
                            """
            );

            // For trade at 1s: offset=0 -> 20, offset=1s -> 30, offset=2s -> 40
            // sum: 90, avg: 30, count: 3
            String sql = """
                    SELECT sum(p.price), avg(p.price), count(*)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 2s STEP 1s AS h
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            sum\tavg\tcount
                            90.0\t30.0\t3
                            """);
        });
    }

    @Test
    public void testHorizonJoinNotKeyedMultipleSlavePartitions() throws Exception {
        // Tests seekEstimate with multiple slave partitions (not-keyed path).
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );

            // Trades span 3 days
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T12:00:00.000000Z', 'A', 10),
                                ('2024-01-02T12:00:00.000000Z', 'B', 20),
                                ('2024-01-03T12:00:00.000000Z', 'C', 30)
                            """
            );

            // Prices in 3 partitions (days)
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2024-01-01T06:00:00.000000Z', 100.0),
                                ('2024-01-02T06:00:00.000000Z', 200.0),
                                ('2024-01-03T06:00:00.000000Z', 300.0)
                            """
            );

            // Each trade matches the latest price <= its timestamp.
            // Trade A (day1 12:00) → price 100.0 (day1 06:00)
            // Trade B (day2 12:00) → price 200.0 (day2 06:00)
            // Trade C (day3 12:00) → price 300.0 (day3 06:00)
            assertQuery("""
                    SELECT t.sym, avg(p.price)
                    FROM trades AS t
                    HORIZON JOIN prices AS p
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tavg
                            A\t100.0
                            B\t200.0
                            C\t300.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinNotKeyedQueryPlan() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("""
                    SELECT avg(p.price), sum(t.qty)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 1s STEP 1s AS h
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Group By", "values: [avg(p.price), sum(t.qty)]", "Horizon Join", "offsets: [0s, 1s]", "condition: t.sym = p.sym")
                    .assertsPlan(getHorizonJoinPlanType() + " offsets: 2\n" +
                            "  values: [avg(p.price),sum(t.qty)]\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: trades\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: prices\n");
        });
    }

    @Test
    public void testHorizonJoinNotKeyedWithFilter() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:02.000000Z', 'BX', 100),
                                ('1970-01-01T00:00:03.000000Z', 'BX', 200)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:03.000000Z', 'BX', 30)
                            """
            );

            // Filter to only AX trades
            String sql = """
                    SELECT avg(p.price), sum(t.qty)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    WHERE t.sym = 'AX'
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg\tsum
                            20.0\t30.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinNotKeyedWithSingleListOffset() throws Exception {
        // Test single offset via LIST syntax in non-keyed variant
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:00.000000Z', 'BX', 100),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:01.000000Z', 'BX', 200)
                            """
            );
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'BX', 20)
                            """
            );

            // LIST (0) - single offset, non-keyed query
            // AX at 1s -> 20, BX at 1s -> 200, avg: 110, sum qty: 30
            String sql = """
                    SELECT avg(p.price), sum(t.qty)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    LIST (0) AS h
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg\tsum
                            110.0\t30.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinNotKeyedWithSymbolMasterStringSlaveKey() throws Exception {
        // Non-keyed (no GROUP BY keys) variant with SYMBOL master + STRING slave key.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (ts #TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym STRING, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.500000Z', 'AAPL', 100.0),
                                ('1970-01-01T00:00:00.500000Z', 'GOOG', 150.0),
                                ('1970-01-01T00:00:01.500000Z', 'AAPL', 110.0),
                                ('1970-01-01T00:00:01.500000Z', 'GOOG', 160.0)
                            """
            );

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AAPL', 100),
                                ('1970-01-01T00:00:01.000000Z', 'GOOG', 200)
                            """
            );

            // Non-keyed: no GROUP BY keys, only aggregates
            // At offset 0: AAPL->100, GOOG->150, avg=125, sum=300
            String sql = """
                    SELECT avg(p.price), sum(t.qty)
                    FROM orders AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg\tsum
                            125.0\t300
                            """);
        });
    }

    @Test
    public void testHorizonJoinNotKeyedWithoutOnClause() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 10),
                                ('1970-01-01T00:00:01.000000Z', 20),
                                ('1970-01-01T00:00:02.000000Z', 30),
                                ('1970-01-01T00:00:03.000000Z', 40)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 100),
                                ('1970-01-01T00:00:02.000000Z', 200)
                            """
            );

            // For trade at 1s: offset 0 -> 20, offset 1s -> 30
            // For trade at 2s: offset 0 -> 30, offset 1s -> 40
            // sum prices: 120, avg: 30, sum qty: 600
            String sql = """
                    SELECT sum(p.price), avg(p.price), sum(t.qty)
                    FROM trades AS t
                    HORIZON JOIN prices AS p
                    RANGE FROM 0s TO 1s STEP 1s AS h
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            sum\tavg\tsum1
                            120.0\t30.0\t600.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnKeysSharingColumn() throws Exception {
        // Two ON keys that share a column (t.x = p.k AND t.k = p.k) imply t.x = t.k, but only
        // for rows that match. Pushing that implied equality into the master scan dropped
        // trades that the HORIZON JOIN must keep with a null price.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (id INT, x INT, k INT, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (k INT, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO prices VALUES
                        (1, 1.0, '1970-01-01T00:00:00.000001Z'),
                        (5, 2.0, '1970-01-01T00:00:00.000002Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                        (1, 1, 1, '1970-01-01T00:00:00.000010Z'),
                        (2, 1, 2, '1970-01-01T00:00:00.000020Z'),
                        (3, 3, 3, '1970-01-01T00:00:00.000030Z')
                    """);

            assertQuery("""
                    SELECT t.id, avg(p.price)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.x = p.k AND t.k = p.k)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg
                            1\t1.0
                            2\tnull
                            3\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnKeysSharingSlaveColumnChecksMasterKey() throws Exception {
        // t.s1 = p.s AND t.s2 = p.s keeps both key pairs, see testHorizonJoinOnKeysSharingColumn(). A
        // right row writes one value at both key positions, so only a left row whose s1 and s2 are
        // equal, NULL included, can match. As ASOF JOIN does (keyCheck), the aggregating HORIZON
        // JOINs must check that before they look the key up. Without the check, the lookup of a left
        // row whose values differ scans the right-hand table back to its first row, at every ASOF
        // position until one scan passes cairo.sql.horizon.join.bwd.scan.absolute.threshold. With the
        // single offset 0, HORIZON JOIN matches as ASOF JOIN does, so the rows are those of
        // AsOfJoinTest#testAsOfJoinOnKeysSharingSlaveColumnChecksMasterKey: rows 2 and 3 disagree, and
        // 'C' of row 5 does not occur in prices. INT keys give the same rows, and so does a SYMBOL key
        // next to a VARCHAR key, whose pairs compare strings.
        assertMemoryLeak(() -> {
            createKeysSharingSlaveColumnTables();
            final String[][] onClauses = {
                    {"t.s1 = p.s AND t.s2 = p.s", "keyCheck: s1=s2"},
                    {"t.k1 = p.k AND t.k2 = p.k", "keyCheck: k1=k2"},
                    {"t.s1 = p.s AND t.v2 = p.s", "keyCheck: s1=v2"}
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                final String plan = isParallel ? "Async Horizon Join workers: 1 offsets: 1" : "Horizon Join offsets: 1";
                for (String[] onClause : onClauses) {
                    assertQuery("SELECT t.id, max(p.id) pid FROM trades t HORIZON JOIN prices p ON (" + onClause[0] + ") LIST (0s) AS h ORDER BY t.id")
                            .noLeakCheck()
                            .expectSize()
                            .withBatchPlanContaining("Horizon Join", "offsets: [0s]", "condition: " + onClause[0])
                            .withPlanContaining(plan, onClause[1])
                            .returns("""
                                    id\tpid
                                    1\t30
                                    2\tnull
                                    3\tnull
                                    4\t20
                                    5\tnull
                                    6\t40
                                    """);
                    assertQuery("SELECT count(*) c, count(p.id) n, sum(p.id) s FROM trades t HORIZON JOIN prices p ON (" + onClause[0] + ") LIST (0s) AS h")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withBatchPlanContaining("Horizon Join", "offsets: [0s]", "condition: " + onClause[0])
                            .withPlanContaining(plan, onClause[1])
                            .returns("""
                                    c\tn\ts
                                    6\t3\t90
                                    """);
                }
                // keys that share no right-hand column need no check
                assertQuery("SELECT t.id, max(p.id) pid FROM trades t HORIZON JOIN prices p ON (t.s1 = p.s) LIST (0s) AS h ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "offsets: [0s]", "condition: t.s1 = p.s")
                        .withPlanContaining(plan)
                        .withPlanNotContaining("keyCheck")
                        .returns("""
                                id\tpid
                                1\t30
                                2\t30
                                3\t40
                                4\t20
                                5\tnull
                                6\t40
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinOnKeysSharingSlaveColumnChecksMasterKeyMultiSlave() throws Exception {
        // The multi-slave HORIZON JOINs must check the left key as the single-slave ones do, see
        // testHorizonJoinOnKeysSharingSlaveColumnChecksMasterKey(), for a right-hand table whose column
        // two keys share: both when it comes first, and the code generator parks its slave before it
        // reaches the last HORIZON JOIN, and when it comes last. q, keyed by s1 or k1 alone, needs no
        // check and matches every row whose key occurs in prices.
        assertMemoryLeak(() -> {
            createKeysSharingSlaveColumnTables();
            final String[][] joins = {
                    {"HORIZON JOIN prices p ON (t.s1 = p.s AND t.s2 = p.s) HORIZON JOIN prices q ON (t.s1 = q.s)", "keyCheck: s1=s2"},
                    {"HORIZON JOIN prices q ON (t.s1 = q.s) HORIZON JOIN prices p ON (t.s1 = p.s AND t.s2 = p.s)", "keyCheck: s1=s2"},
                    {"HORIZON JOIN prices p ON (t.k1 = p.k AND t.k2 = p.k) HORIZON JOIN prices q ON (t.k1 = q.k)", "keyCheck: k1=k2"},
                    {"HORIZON JOIN prices q ON (t.k1 = q.k) HORIZON JOIN prices p ON (t.k1 = p.k AND t.k2 = p.k)", "keyCheck: k1=k2"}
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                final String plan = isParallel ? "Async Multi Horizon Join workers: 1 offsets: 1" : "Multi Horizon Join offsets: 1";
                for (String[] join : joins) {
                    assertQuery("SELECT t.id, max(p.id) pid, max(q.id) qid FROM trades t " + join[0] + " LIST (0s) AS h ORDER BY t.id")
                            .noLeakCheck()
                            .expectSize()
                            .withBatchPlanContaining("Horizon Join", "offsets: [0s]")
                            .withPlanContaining(plan, join[1])
                            .returns("""
                                    id\tpid\tqid
                                    1\t30\t30
                                    2\tnull\t30
                                    3\tnull\t40
                                    4\t20\t20
                                    5\tnull\tnull
                                    6\t40\t40
                                    """);
                    assertQuery("SELECT count(*) c, count(p.id) pn, sum(p.id) ps, count(q.id) qn, sum(q.id) qs FROM trades t " + join[0] + " LIST (0s) AS h")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withBatchPlanContaining("Horizon Join", "offsets: [0s]")
                            .withPlanContaining(plan, join[1])
                            .returns("""
                                    c\tpn\tps\tqn\tqs
                                    6\t3\t90\t5\t160
                                    """);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinOnKeysSharingSlaveColumnCheckNeedsNoMemory() throws Exception {
        // The check compares the left-hand columns that share a right-hand column on the row itself. It
        // copies no key value, so it runs within a hash join value budget of 8 bytes, which the 44 bytes
        // of a STRING key of 20 characters exceed.
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 8);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 1);
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades AS (SELECT x id, rnd_str(20, 20, 0) k1, rnd_str(20, 20, 0) k2, "
                            + "timestamp_sequence(1_000_000, 1_000_000)::#TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices AS (SELECT x id, rnd_str(20, 20, 0) k, "
                            + "timestamp_sequence(0, 1_000_000)::#TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                for (String[] on : new String[][]{{"t.k1 = p.k AND t.k2 = p.k", "keyCheck: k1=k2"}, {"t.k1 = p.k", "Horizon Join"}}) {
                    assertQuery("SELECT count() c, count(p.id) n FROM trades t HORIZON JOIN prices p ON (" + on[0] + ") LIST (0s) AS h")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withBatchPlanContaining("Horizon Join", "condition: " + on[0])
                            .withPlanContaining(on[1])
                            .returns("""
                                    c\tn
                                    10\t0
                                    """);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinOnKeysSharingSlaveColumnMatchesAsOfJoin() throws Exception {
        // Every HORIZON JOIN factory over keys that share a right-hand column returns the rows of one
        // full-fat ASOF JOIN of the shifted left-hand rows per offset, an independent implementation.
        // The key types cover each encoding that the key loops pick: fixed-size keys, DOUBLE keys whose
        // bits differ for 0.0 and -0.0, TIMESTAMP next to TIMESTAMP_NS, which compare nanoseconds, and
        // every combination of SYMBOL, STRING and VARCHAR, which compare symbol ids or strings. About a
        // quarter of the keys are NULL, which matches NULL, and about half of the left-hand rows hold
        // two keys that differ. A filtered right-hand table runs the lookups that remember key misses.
        assertMemoryLeak(() -> {
            final ObjList<String[]> keyTypes = new ObjList<>();
            keyTypes.add(new String[]{"INT", "INT", "INT"});
            keyTypes.add(new String[]{"LONG", "LONG", "LONG"});
            keyTypes.add(new String[]{"DOUBLE", "DOUBLE", "DOUBLE"});
            keyTypes.add(new String[]{"TIMESTAMP", "TIMESTAMP_NS", "TIMESTAMP"});
            keyTypes.add(new String[]{"TIMESTAMP_NS", "TIMESTAMP", "TIMESTAMP_NS"});
            // every combination of the string types, so a mixed pair comes in either order
            final String[] stringTypes = {"SYMBOL", "STRING", "VARCHAR"};
            for (String masterType : stringTypes) {
                for (String otherMasterType : stringTypes) {
                    for (String slaveType : stringTypes) {
                        keyTypes.add(new String[]{masterType, otherMasterType, slaveType});
                    }
                }
            }
            for (int i = 0, n = keyTypes.size(); i < n; i++) {
                final String[] types = keyTypes.getQuick(i);
                createSharedKeyTypeTables(types);
                assertSharedKeyHorizonJoinsMatchAsOfJoin(SHARED_KEY_ON, sharedKeyCheck(types), true, "key types: " + String.join(", ", types));
            }
        });
    }

    @Test
    public void testHorizonJoinOnKeysSharingSlaveColumnMatchesAsOfJoinInEveryScanMode() throws Exception {
        // As testHorizonJoinOnKeysSharingSlaveColumnMatchesAsOfJoin(), in each scan mode of the lookup:
        // backward-only, where a key cache miss scans down to the first row, the relative switch, and a
        // switch to forward scans at every position, after which a miss only reads the key cache.
        assertMemoryLeak(() -> {
            final String[][] keyTypes = {
                    {"INT", "INT", "INT"},
                    {"SYMBOL", "SYMBOL", "SYMBOL"},
                    {"SYMBOL", "VARCHAR", "SYMBOL"}
            };
            // absolute threshold, min gap, switch factor
            final long[][] thresholds = {
                    {Long.MAX_VALUE, Long.MAX_VALUE, 2},
                    {Long.MAX_VALUE, 16, 2},
                    {0, 0, 1}
            };
            for (String[] types : keyTypes) {
                createSharedKeyTypeTables(types);
                for (long[] threshold : thresholds) {
                    setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_ABSOLUTE_THRESHOLD, threshold[0]);
                    setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_MIN_GAP, threshold[1]);
                    setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_SWITCH_FACTOR, threshold[2]);
                    assertSharedKeyHorizonJoinsMatchAsOfJoin(SHARED_KEY_ON, sharedKeyCheck(types), true, "key types: " + String.join(", ", types)
                            + ", thresholds: " + threshold[0] + ", " + threshold[1] + ", " + threshold[2]);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinOnThreeKeysSharingSlaveColumnsMatchesAsOfJoin() throws Exception {
        // Three key pairs: all three left-hand keys share q.k, two share q.k and k3 compares q.j alone,
        // or k1 compares q.k alone and two share q.j. The check compares each left-hand key with the
        // earliest left-hand key of its right-hand column, so it compares every group of keys at once.
        // In the last ON clause k1 compares both q.k and q.j: the keys of k2 and k1 share q.j, so the join
        // checks k2 = k1 and looks up q.k and q.j.
        assertMemoryLeak(() -> {
            final String[][] keyTypes = {
                    {"INT", "INT", "INT"},
                    {"SYMBOL", "SYMBOL", "SYMBOL"},
                    {"SYMBOL", "VARCHAR", "SYMBOL"}
            };
            final String[][] onClauses = {
                    {"t.k1 = q.k AND t.k2 = q.k AND t.k3 = q.k", "keyCheck: (k1=k2 and k1=k3)"},
                    {"t.k1 = q.k AND t.k2 = q.k AND t.k3 = q.j", "keyCheck: k1=k2"},
                    {"t.k1 = q.k AND t.k2 = q.j AND t.k3 = q.j", "keyCheck: k2=k3"},
                    {"t.k1 = q.k AND t.k2 = q.j AND t.k1 = q.j", "keyCheck: k2=k1"}
            };
            for (String[] types : keyTypes) {
                createSharedKeyTypeTables(types);
                for (String[] on : onClauses) {
                    assertSharedKeyHorizonJoinsMatchAsOfJoin(on[0], types[0].equals(types[1]) ? on[1] : "keyCheck: ", false, "key types: " + String.join(", ", types) + ", ON " + on[0]);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinOnKeysSharingSlaveSymbolColumnComparesSymbolIds() throws Exception {
        // A right-hand SYMBOL column that two left-hand SYMBOL columns share compares symbol ids, as a
        // single SYMBOL key does: SymbolTranslatingRecord translates each left-hand column into the
        // symbol table of that right-hand column, and a left-hand symbol that the right-hand column
        // lacks skips the lookup. The lookup reads one key of a right-hand SYMBOL column that a SYMBOL and
        // a VARCHAR column share, the first one, and checks the other against it on the left-hand row: it
        // compares symbol ids when the first one is the SYMBOL column, and strings otherwise. A left-hand SYMBOL
        // column that two right-hand columns share keeps one key pair, and the implied right-hand
        // equality filters the right-hand rows, see testHorizonJoinOnMasterSymbolSharedBySlaveColumns().
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (id INT, s1 SYMBOL, s2 SYMBOL, v VARCHAR, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (id INT, s SYMBOL, a SYMBOL, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            assertSymbolIdKeys("t.s1 = p.s AND t.s2 = p.s", true);
            assertSymbolIdKeys("t.s1 = p.s", true);
            assertSymbolIdKeys("t.s1 = p.s AND t.s2 = p.a", true);
            assertSymbolIdKeys("t.s1 = p.s AND t.v = p.s", true);
            assertSymbolIdKeys("t.v = p.s AND t.s1 = p.s", false);
            assertSymbolIdKeys("t.s1 = p.s AND t.s1 = p.a", true);
            assertQuery("SELECT count() FROM trades t HORIZON JOIN prices p ON (t.s1 = p.s AND t.s1 = p.a) LIST (0s) AS h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Horizon Join", "filter: p.s = p.a")
                    .withPlanContaining("slave filter: s=a")
                    .withPlanNotContaining("keyCheck")
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnBindVariableFilter() throws Exception {
        // the filter reads the bound value: TRUE keeps every right row, FALSE keeps none
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            bindVariableService.clear();
            bindVariableService.setBoolean("b0", true);
            assertHorizonJoinOnFilterNoLeakCheck("t.k = p.k AND :b0", """
                    id\tavg
                    1\t1.0
                    2\t2.0
                    """);
            bindVariableService.setBoolean("b0", false);
            assertHorizonJoinOnFilterNoLeakCheck("t.k = p.k AND :b0", """
                    id\tavg
                    1\tnull
                    2\tnull
                    """);
        });
    }

    @Test
    public void testHorizonJoinOnCastToSymbolKey() throws Exception {
        // A master key cast to SYMBOL has no static symbol table, so SymbolTranslatingRecord resolves
        // each master key through the view the cast hands out, taken at the first cache miss, while
        // the scan keeps minting keys. Only a serial horizon join takes such a master, in every shape:
        // keyed and not keyed, with one and two right-hand tables, and the projection.
        assertMemoryLeak(() -> {
            createHorizonTradesAndQuoteTables();
            execute("INSERT INTO trades VALUES ('2000-01-01T00:00:04.000000Z', NULL, 50.0)");
            // the same data keyed by an INT, whose cast gives '1', '2' and '3' for A, B and C
            executeWithRewriteTimestamp("CREATE TABLE trades_id (ts #TIMESTAMP, id INT, sym_id SYMBOL) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE quotes_id (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids_id (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO trades_id
                    SELECT ts, id, id::string
                    FROM (SELECT ts, CASE sym WHEN 'A' THEN 1 WHEN 'B' THEN 2 WHEN 'C' THEN 3 END id FROM trades)
                    """);
            execute("""
                    INSERT INTO quotes_id
                    SELECT ts, (CASE sym WHEN 'A' THEN 1 WHEN 'B' THEN 2 WHEN 'C' THEN 3 END)::string, bid
                    FROM quotes
                    """);
            execute("INSERT INTO bids_id SELECT ts, sym, bid FROM quotes_id");

            final String oneSecond = String.valueOf(getSecondsDivisor());
            // the NULL key matches no quote
            final String keyedOneTable = """
                    k\toffset\ta
                    \t0\tnull
                    \t#1s\tnull
                    #A\t0\t20.0
                    #A\t#1s\t40.0
                    #B\t0\t20.0
                    #B\t#1s\t60.0
                    #C\t0\t40.0
                    #C\t#1s\t40.0
                    """;
            final String keyedTwoTables = """
                    k\toffset\ta\tb
                    \t0\tnull\tnull
                    \t#1s\tnull\tnull
                    #A\t0\t20.0\t20.0
                    #A\t#1s\t40.0\t40.0
                    #B\t0\t20.0\t20.0
                    #B\t#1s\t60.0\t60.0
                    #C\t0\t40.0\t40.0
                    #C\t#1s\t40.0\t40.0
                    """;
            // one row per trade and offset, in trade order and then offset order
            final String projection = """
                    k\toffset\ta
                    #A\t0\t10.0
                    #A\t#1s\t50.0
                    #B\t0\t20.0
                    #B\t#1s\t60.0
                    #A\t0\t30.0
                    #A\t#1s\t30.0
                    #C\t0\t40.0
                    #C\t#1s\t40.0
                    \t0\tnull
                    \t#1s\tnull
                    """;
            final String[][] keys = {
                    // the cast key, the SYMBOL column holding the same text, the master table, the two
                    // right-hand tables, and the keys of A, B and C
                    {"sym::varchar::symbol", "sym", "trades", "quotes", "bids", "A", "B", "C"},
                    {"sym::string::symbol", "sym", "trades", "quotes", "bids", "A", "B", "C"},
                    {"id::symbol", "sym_id", "trades_id", "quotes_id", "bids_id", "1", "2", "3"},
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                for (String[] key : keys) {
                    final String master = "(SELECT ts, " + key[0] + " k FROM " + key[2] + ") t";
                    final String symbolMaster = "(SELECT ts, " + key[1] + " k FROM " + key[2] + ") t";
                    final String oneTable = " HORIZON JOIN " + key[3] + " q ON (t.k = q.sym) LIST (0s, 1s) AS h";
                    final String twoTables = " HORIZON JOIN " + key[3] + " q ON (t.k = q.sym) HORIZON JOIN "
                            + key[4] + " b ON (t.k = b.sym) LIST (0s, 1s) AS h";

                    assertHorizonJoinOnCastToSymbolKey(
                            "SELECT t.k, h.offset, avg(q.bid) a FROM #M" + oneTable + " ORDER BY t.k, h.offset",
                            master,
                            symbolMaster,
                            "Horizon Join offsets: 2",
                            keyedOneTable.replace("#1s", oneSecond).replace("#A", key[5]).replace("#B", key[6]).replace("#C", key[7]),
                            true
                    );
                    assertHorizonJoinOnCastToSymbolKey(
                            "SELECT t.k, h.offset, avg(q.bid) a, avg(b.bid) b FROM #M" + twoTables + " ORDER BY t.k, h.offset",
                            master,
                            symbolMaster,
                            "Multi Horizon Join offsets: 2",
                            keyedTwoTables.replace("#1s", oneSecond).replace("#A", key[5]).replace("#B", key[6]).replace("#C", key[7]),
                            true
                    );
                    // 280 / 8: the NULL key matches no quote, and avg() skips its NULL bids
                    assertHorizonJoinOnCastToSymbolKey(
                            "SELECT avg(q.bid) a FROM #M" + oneTable,
                            master,
                            symbolMaster,
                            "Horizon Join offsets: 2",
                            "a\n35.0\n",
                            false
                    );
                    assertHorizonJoinOnCastToSymbolKey(
                            "SELECT avg(q.bid) a, avg(b.bid) b FROM #M" + twoTables,
                            master,
                            symbolMaster,
                            "Multi Horizon Join offsets: 2",
                            "a\tb\n35.0\t35.0\n",
                            false
                    );
                    assertHorizonJoinOnCastToSymbolKey(
                            "SELECT t.k, h.offset, q.bid a FROM #M" + oneTable,
                            master,
                            symbolMaster,
                            "Horizon Join Projection offsets: 2",
                            projection.replace("#1s", oneSecond).replace("#A", key[5]).replace("#B", key[6]).replace("#C", key[7]),
                            false
                    );
                }
            }
        });
    }

    @Test
    public void testHorizonJoinOnConstantFalse() throws Exception {
        // unlike a constant TRUE, a constant FALSE conjunct changes the result: no right row matches
        assertHorizonJoinOnFilter("t.k = p.k AND 1 = 0", """
                id\tavg
                1\tnull
                2\tnull
                """);
    }

    @Test
    public void testHorizonJoinOnConstantTrueAllowed() throws Exception {
        // a conjunct that folds to TRUE keeps every right row, so the join runs as if it were absent:
        // the plan and the rows are those of ON (t.k = p.k)
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            for (String onClause : new String[]{
                    "t.k = p.k AND 1 = 1",
                    "1 = 1 AND t.k = p.k",
                    "t.k = p.k AND true",
                    "t.k = p.k AND NOT false",
                    "t.k = p.k AND 'a' = 'a' AND 1 < 2",
                    "t.k = p.k AND 1 BETWEEN 0 AND 2"
            }) {
                assertQuery("SELECT t.id, avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (" + onClause + ") " +
                        "RANGE FROM 0s TO 0s STEP 1s AS h " +
                        "ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .withBatchPlanContaining("Sort", "Group By", "Horizon Join", "offsets: [0s]", "condition: t.k = p.k")
                        .withPlan("Encode sort light\n" +
                                "  keys: [id]\n" +
                                "    " + getHorizonJoinPlanType() + " offsets: 1\n" +
                                "      keys: [id]\n" +
                                "      values: [avg(p.price)]\n" +
                                "        PageFrame\n" +
                                "            Row forward scan\n" +
                                "            Frame forward scan on: trades\n" +
                                "        PageFrame\n" +
                                "            Row forward scan\n" +
                                "            Frame forward scan on: prices\n")
                        .returns("""
                                id\tavg
                                1\t1.0
                                2\t2.0
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinOnConstantTrueAllowedMultiSlave() throws Exception {
        // the code generator parks the slave of a non-last HORIZON JOIN before it reaches the last one
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            for (String[] conjuncts : new String[][]{{" AND 1 = 1", ""}, {"", " AND true"}, {" AND true", " AND 1 = 1"}}) {
                assertQuery("SELECT t.id, avg(p.price), avg(p2.price) " +
                        "FROM trades AS t " +
                        "HORIZON JOIN prices AS p ON (t.k = p.k" + conjuncts[0] + ") " +
                        "HORIZON JOIN prices AS p2 ON (t.k = p2.k" + conjuncts[1] + ") " +
                        "LIST (0) AS h " +
                        "ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                id\tavg\tavg1
                                1\t1.0\t1.0
                                2\t2.0\t2.0
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinOnConstantTrueOnly() throws Exception {
        // without a key, a constant TRUE ON clause gives the rows of a HORIZON JOIN without ON: both
        // trades match the latest price, 2.0
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            for (String on : new String[]{" ON (1 = 1)", " ON true", ""}) {
                assertQuery("SELECT t.id, avg(p.price) FROM trades AS t HORIZON JOIN prices AS p" + on + " " +
                        "RANGE FROM 0s TO 0s STEP 1s AS h " +
                        "ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                id\tavg
                                1\t2.0
                                2\t2.0
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinOnCrossSlavePredicateNotAllowed() throws Exception {
        // the conjunct compares the right rows of two HORIZON JOINs
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            assertQuery("SELECT t.id, avg(p.price), avg(p2.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.k = p.k) " +
                    "HORIZON JOIN prices AS p2 ON (t.k = p2.k AND p2.price > p.price) " +
                    "LIST (0) AS h " +
                    "ORDER BY t.id")
                    .noLeakCheck()
                    .fails(152, "unsupported HORIZON join expression [expr='p2.price > p.price']");
        });
    }

    @Test
    public void testHorizonJoinOnExpressionKeyNotAllowed() throws Exception {
        assertHorizonJoinOnPredicateRejected("t.k = p.k + 0", 76, "t.k = p.k + 0");
    }

    @Test
    public void testHorizonJoinOnImpliedPredicateNotAllowed() throws Exception {
        // the key implies the first conjunct and the ASOF lookup the other two, p.ts <= t.ts because
        // the only offset is 0, but each conjunct reads a left-hand or offset column without being a key
        // equality, so the check rejects it
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            assertHorizonJoinOnPredicateRejectedNoLeakCheck("t.k = p.k AND t.k::long = p.k::long", 96, "t.k::long = p.k::long");
            assertHorizonJoinOnPredicateRejectedNoLeakCheck("t.k = p.k AND p.ts <= h.timestamp", 91, "p.ts <= h.timestamp");
            assertHorizonJoinOnPredicateRejectedNoLeakCheck("t.k = p.k AND p.ts <= t.ts", 91, "p.ts <= t.ts");
        });
    }

    @Test
    public void testHorizonJoinOnMasterFilterNotAllowed() throws Exception {
        assertHorizonJoinOnPredicateRejected("t.k = p.k AND t.id > 1", 91, "t.id > 1");
    }

    @Test
    public void testHorizonJoinOnMasterKeySharedByDifferentlyEncodedSlaveColumns() throws Exception {
        // One key copier cannot write a master column for two key encodings. The implied right-hand
        // equality filters the right-hand rows instead, so one key pair remains. Trade 1 matches price
        // row 3 on each pair, and no price row has both columns equal to trade 2's key.
        assertMemoryLeak(() -> {
            createMasterSymbolSharedBySlaveColumnsTables();
            executeWithRewriteTimestamp("CREATE TABLE tn (id INT, t TIMESTAMP, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE pn (t1 TIMESTAMP, t2 TIMESTAMP_NS, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO pn VALUES
                        ('2024-01-01T00:00:00.000000Z', '2024-01-02T00:00:00.000000000Z', 1.0, '1970-01-01T00:00:00.000001Z'),
                        ('2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000000Z', 2.0, '1970-01-01T00:00:00.000002Z'),
                        ('2024-01-02T00:00:00.000000Z', '2024-01-01T00:00:00.000000000Z', 3.0, '1970-01-01T00:00:00.000003Z'),
                        ('2500-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000000Z', 4.0, '1970-01-01T00:00:00.000004Z')
                    """);
            execute("""
                    INSERT INTO tn VALUES
                        (1, '2024-01-01T00:00:00.000000Z', '1970-01-01T00:00:00.000010Z'),
                        (2, '2024-01-02T00:00:00.000000Z', '1970-01-01T00:00:00.000020Z')
                    """);

            final String expected = """
                    id\tavg
                    1\t3.0
                    2\tnull
                    """;
            for (String onClause : new String[]{"t.s = p.a AND t.s = p.v", "p.v = t.s AND p.a = t.s"}) {
                for (String offsets : new String[]{"RANGE FROM 0s TO 0s STEP 1s", "LIST (0)"}) {
                    assertQuery("SELECT t.id, avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (" + onClause + ") " +
                            offsets + " AS h ORDER BY t.id")
                            .noLeakCheck()
                            .expectSize()
                            .withBatchPlanContaining("Horizon Join", "filter:")
                            .withPlanContaining("slave filter: a=v")
                            .returns(expected);
                }
            }
            // a STRING key next to a VARCHAR key: trade 2 matches price row 1, where str = v = 'B'
            executeWithRewriteTimestamp("CREATE TABLE st (id INT, s STRING, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            execute("INSERT INTO st SELECT id, s, ts FROM trades");
            assertQuery("SELECT t.id, avg(p.price) FROM st AS t HORIZON JOIN prices AS p ON (t.s = p.str AND t.s = p.v) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Horizon Join", "filter: p.str = p.v")
                    .withPlanContaining("slave filter: str=v")
                    .returns("""
                            id\tavg
                            1\t3.0
                            2\t1.0
                            """);
            // a TIMESTAMP key next to a TIMESTAMP_NS key; pn row 4 holds an out-of-range TIMESTAMP
            // that __timestamp_key_eq rejects without throwing ImplicitCastException
            assertQuery("SELECT t.id, avg(p.price) FROM tn AS t HORIZON JOIN pn AS p ON (t.t = p.t1 AND t.t = p.t2) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Horizon Join", "filter: __timestamp_key_eq(p.t1, p.t2)")
                    .withPlanContaining("slave filter: __timestamp_key_eq(t1,t2)")
                    .returns("""
                            id\tavg
                            1\t2.0
                            2\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnMasterKeySharedByDifferentlyEncodedSlaveColumnsInAnyCase() throws Exception {
        // Column names compare case-insensitively, so p.v = t.st AND p.st = t.ST shares t.st as it does in one
        // case: the join looks up one key pair, and the equality of p.v and p.st, or of p.tn and p.tm, which
        // compares nanoseconds, filters the right-hand rows. Trade 2 matches one pair of price row 2 only. A
        // query with two right-hand tables builds the key copiers of each of them. Rows checked with DuckDB.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (id INT, st STRING, tm TIMESTAMP, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (st STRING, v VARCHAR, tm TIMESTAMP, tn TIMESTAMP_NS, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO prices VALUES
                        ('A', 'A', 5::TIMESTAMP, 5_000::TIMESTAMP_NS, 1.0, '1970-01-01T00:00:00.000001Z'),
                        ('C', 'B', 7::TIMESTAMP, 7_500::TIMESTAMP_NS, 2.0, '1970-01-01T00:00:00.000002Z'),
                        (NULL, NULL, NULL, NULL, 3.0, '1970-01-01T00:00:00.000003Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                        (1, 'A', 5::TIMESTAMP, '1970-01-01T00:00:00.000010Z'),
                        (2, 'B', 7::TIMESTAMP, '1970-01-01T00:00:00.000020Z'),
                        (3, NULL, NULL, '1970-01-01T00:00:00.000030Z')
                    """);

            for (String[] onClause : new String[][]{
                    {"p.v = t.st AND p.st = t.ST", "slave filter: st=v", "filter: p.v = p.st"},
                    {"p.tn = t.tm AND p.tm = t.TM", "slave filter: __timestamp_key_eq(tn,tm)", "filter: __timestamp_key_eq(p.tn, p.tm)"}
            }) {
                for (String offsets : new String[]{"RANGE FROM 0s TO 0s STEP 1s", "LIST (0)"}) {
                    assertQuery("SELECT t.id, avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (" + onClause[0] + ") " +
                            offsets + " AS h ORDER BY t.id")
                            .noLeakCheck()
                            .expectSize()
                            .withBatchPlanContaining("Horizon Join", onClause[2])
                            .withPlanContaining(onClause[1])
                            .returns("""
                                    id\tavg
                                    1\t1.0
                                    2\tnull
                                    3\t3.0
                                    """);
                }
            }
            assertQuery("""
                    SELECT t.id, avg(p.price), avg(q.price)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (p.v = t.st AND p.st = t.ST)
                    HORIZON JOIN prices AS q ON (q.tn = t.tm AND q.tm = t.TM)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Horizon Join", "filter: p.v = p.st", "filter: __timestamp_key_eq(q.tn, q.tm)")
                    .withPlanContaining("Multi Horizon Join", "slave filter: st=v", "slave filter: __timestamp_key_eq(tn,tm)")
                    .returns("""
                            id\tavg\tavg1
                            1\t1.0\t1.0
                            2\tnull\tnull
                            3\t3.0\t3.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnMasterKeySharedByDifferentlyEncodedSlaveColumnsMultiSlave() throws Exception {
        assertMemoryLeak(() -> {
            createMasterSymbolSharedBySlaveColumnsTables();

            assertQuery("""
                    SELECT t.id, avg(p.price), avg(q.price)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.s = p.a AND t.s = p.v)
                    HORIZON JOIN prices AS q ON (t.s = q.a)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Horizon Join", "filter: p.a = p.v")
                    .withPlanContaining("slave filter: a=v")
                    .returns("""
                            id\tavg\tavg1
                            1\t3.0\t3.0
                            2\tnull\t2.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnMasterKeySharedBySlaveColumns() throws Exception {
        // t.k = p.k AND t.k = p.m implies p.k = p.m, which filters the right-hand rows like
        // the explicit conjunct of testHorizonJoinOnSlaveColumnEqualityFilter. One key pair remains.
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            assertQuery("""
                    SELECT t.id, avg(p.price)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.k = p.k AND t.k = p.m)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg
                            1\t1.0
                            2\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnMasterSlaveComparisonNotAllowed() throws Exception {
        assertHorizonJoinOnPredicateRejected("t.k = p.k AND p.price > t.id", 94, "p.price > t.id");
    }

    @Test
    public void testHorizonJoinOnMasterSymbolInTwoLetterCases() throws Exception {
        // mergeContexts() compares column names as written, so t.s1 and t.S1 leave one left-hand column at
        // two key positions. Against two right-hand columns, HORIZON JOIN assigns t.S1 its own column index
        // past the master column count so SymbolTranslatingRecord translates t.s1 through each right-hand
        // symbol table independently. Against one right-hand column twice, both positions share one
        // translation. Next to t.s2 and t.S2, which compare strings with a STRING and a VARCHAR column, the
        // separate key t.s1 = p.s compares symbol ids. Rows checked with DuckDB.
        assertMemoryLeak(() -> {
            createSymbolIdKeyTables();
            final String twoPartnerExpected = """
                    id\tavg
                    1\tnull
                    2\t5.0
                    3\t6.0
                    4\t7.0
                    5\t5.0
                    6\t4.0
                    7\tnull
                    """;
            assertSymbolIdKeyRows("t.s1 = p.s AND t.S1 = p.a", twoPartnerExpected);
            assertSymbolIdKeyRows("t.s1 = p.s AND t.S1 = p.s", """
                    id\tavg
                    1\t3.0
                    2\t8.0
                    3\t6.0
                    4\t7.0
                    5\t8.0
                    6\t4.0
                    7\tnull
                    """);
            assertSymbolIdKeyRows("t.s2 = p.pst AND t.S2 = p.pv AND t.s1 = p.s", """
                    id\tavg
                    1\t3.0
                    2\t5.0
                    3\t1.0
                    4\t7.0
                    5\t8.0
                    6\t4.0
                    7\tnull
                    """);
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            assertSymbolIdKeys("t.s1 = p.s AND t.S1 = p.a", true);
            assertSymbolIdKeys("t.s1 = p.s AND t.S1 = p.s", true);
            assertSymbolIdKeys("t.s2 = p.pst AND t.S2 = p.pv AND t.s1 = p.s", true);

            // LoopingRecordSink handles synthetic master column indices (>= masterColumnCount) too.
            setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, RecordSinkFactory.SINK_TYPE_LOOPING);
            assertSymbolIdKeyRows("t.s1 = p.s AND t.S1 = p.a", twoPartnerExpected);
            assertSymbolIdKeys("t.s1 = p.s AND t.S1 = p.a", true);
        });
    }

    @Test
    public void testHorizonJoinWideMultiPartnerSymbolKeys() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 2);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2);
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(
                    pool,
                    (poolEngine, _, poolCtx) -> {
                        poolEngine.execute(
                                "CREATE TABLE t_wide_hz (ts " + leftTableTimestampType.getTypeName() + ", sym SYMBOL, other_sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY",
                                poolCtx
                        );
                        // Row 0 assigns sym('x')=0 and other_sym('y')=0 so rows 1..2 hold 'y' with differing raw IDs (1 vs 0).
                        poolEngine.execute(
                                """
                                        INSERT INTO t_wide_hz VALUES
                                            ('2025-01-01T00:00:00.000000Z', 'x', 'y'),
                                            ('2025-01-01T00:01:00.000000Z', 'y', 'y'),
                                            ('2025-01-01T00:02:00.000000Z', 'y', 'y'),
                                            ('2025-01-01T00:03:00.000000Z', NULL, NULL),
                                            ('2025-01-01T00:04:00.000000Z', 'y', 'y'),
                                            ('2025-01-01T00:05:00.000000Z', 'x', 'y'),
                                            ('2025-01-01T00:06:00.000000Z', 'y', 'y'),
                                            ('2025-01-01T00:07:00.000000Z', NULL, NULL)
                                        """,
                                poolCtx
                        );
                        drainWalQueue(poolEngine);

                        final String expected = """
                                matched\ttotal\tx
                                6\t8\ty
                                """;
                        // C=2_000, P=33 (old sparse index 65_999 -> +463) and P=43 (85_999 -> +20_463, SIGSEGV without -ea).
                        for (int p : new int[]{33, 43}) {
                            final StringBuilder sql = new StringBuilder("SELECT count(s0.ts) matched, count() total, first(coalesce(m.c1");
                            for (int i = 2; i < 1998; i++) {
                                sql.append(", m.c").append(i);
                            }
                            sql.append(")) x FROM (SELECT ts");
                            for (int i = 1; i < 1998; i++) {
                                sql.append(", other_sym c").append(i);
                            }
                            sql.append(", other_sym, sym symkeyname FROM t_wide_hz) m HORIZON JOIN (SELECT ts");
                            for (int i = 0; i < p; i++) {
                                sql.append(", sym s").append(i);
                            }
                            sql.append(" FROM t_wide_hz) s0 ON (");
                            for (int i = 0; i < p; i++) {
                                if (i > 0) {
                                    sql.append(" AND ");
                                }
                                final char[] chars = "symkeyname".toCharArray();
                                for (int b = 0; b < chars.length; b++) {
                                    if (((i >>> b) & 1) != 0) {
                                        chars[b] = Character.toUpperCase(chars[b]);
                                    }
                                }
                                if (i == 0) {
                                    sql.append("m.").append(chars).append(" = s0.s0 AND m.other_sym = s0.s0");
                                } else {
                                    sql.append("m.").append(chars).append(" = s0.s").append(i);
                                }
                            }
                            sql.append(") LIST (0s) AS h");
                            final String query = sql.toString();

                            for (boolean isParallel : new boolean[]{false, true}) {
                                poolCtx.setParallelHorizonJoinEnabled(isParallel);
                                assertQuery(query)
                                        .noLeakCheck()
                                        .withEngine(poolEngine)
                                        .withContext(poolCtx)
                                        .noRandomAccess()
                                        .expectSize()
                                        .withBatchPlanContaining("Horizon Join", "t_wide_hz")
                                        .withPlanContaining("keyCheck: symkeyname=other_sym")
                                        .returns(expected);
                            }

                            // LEGACY inspects AsyncHorizonJoin* factory class directly under the worker pool; BATCH plan is checked above.
                            if (!isBatchEngine()) {
                                poolCtx.setParallelHorizonJoinEnabled(true);
                                try (
                                        SqlCompiler compiler = poolEngine.getSqlCompiler();
                                        RecordCursorFactory factory = compiler.compile(query, poolCtx).getRecordCursorFactory()
                                ) {
                                    final AsyncHorizonJoinNotKeyedRecordCursorFactory horizon =
                                            findFactoryInTree(factory, AsyncHorizonJoinNotKeyedRecordCursorFactory.class);
                                    Assert.assertEquals(2_000, horizon.getBaseFactory().getMetadata().getColumnCount());
                                    Assert.assertTrue(horizon.getAtom().getMasterKeyRecord(-1, null) instanceof SymbolTranslatingRecord);
                                    Assert.assertTrue(horizon.getAtom().getMasterKeyRecord(0, null) instanceof SymbolTranslatingRecord);
                                }
                            }
                        }

                        // Multi-slave parallel HORIZON with one keyed slave (shared mapping across 4 workers)
                        // and one unkeyed slave (exercises both null and non-null ownerRecord branches).
                        final StringBuilder multiSql = new StringBuilder("SELECT count(s0.ts) matched, count(s1.ts) unkeyed, first(coalesce(m.c1");
                        for (int i = 2; i < 498; i++) {
                            multiSql.append(", m.c").append(i);
                        }
                        multiSql.append(")) x FROM (SELECT ts");
                        for (int i = 1; i < 498; i++) {
                            multiSql.append(", other_sym c").append(i);
                        }
                        multiSql.append(", other_sym, sym symkeyname FROM t_wide_hz) m HORIZON JOIN (SELECT ts");
                        for (int i = 0; i < 17; i++) {
                            multiSql.append(", sym s").append(i);
                        }
                        multiSql.append(" FROM t_wide_hz) s0 ON (");
                        for (int i = 0; i < 17; i++) {
                            if (i > 0) {
                                multiSql.append(" AND ");
                            }
                            final char[] chars = "symkeyname".toCharArray();
                            for (int b = 0; b < chars.length; b++) {
                                if (((i >>> b) & 1) != 0) {
                                    chars[b] = Character.toUpperCase(chars[b]);
                                }
                            }
                            if (i == 0) {
                                multiSql.append("m.").append(chars).append(" = s0.s0 AND m.other_sym = s0.s0");
                            } else {
                                multiSql.append("m.").append(chars).append(" = s0.s").append(i);
                            }
                        }
                        multiSql.append(") HORIZON JOIN t_wide_hz s1 LIST (0s) AS h");
                        poolCtx.setParallelHorizonJoinEnabled(true);
                        assertQuery(multiSql.toString())
                                .noLeakCheck()
                                .withEngine(poolEngine)
                                .withContext(poolCtx)
                                .noRandomAccess()
                                .expectSize()
                                .returns("""
                                        matched\tunkeyed\tx
                                        6\t8\ty
                                        """);
                    }
            );
        });
    }

    @Test
    public void testHorizonJoinKeepsSymbolIdKeysForUnsharedComponents() throws Exception {
        // Per-component symbol-id filtering keeps integer symbol-id keys for static SYMBOL = SYMBOL
        // components even when another component compares mixed SYMBOL/VARCHAR columns or combines
        // a multi-partner master column with a shared slave column.
        assertMemoryLeak(() -> {
            createSymbolIdKeyTables();
            final String sharedAExpected = """
                    id\tavg
                    1\tnull
                    2\t5.0
                    3\t6.0
                    4\t7.0
                    5\tnull
                    6\t4.0
                    7\tnull
                    """;
            final String sharedSExpected = """
                    id\tavg
                    1\tnull
                    2\t5.0
                    3\t6.0
                    4\t7.0
                    5\t8.0
                    6\t4.0
                    7\tnull
                    """;
            // 1. Mixed SYMBOL/VARCHAR shared slave column plus unshared static SYMBOL pair.
            for (String[] on : new String[][]{
                    {"t.s1 = p.a AND t.v = p.a AND t.s2 = p.s", "keyCheck: s1=v"},
                    {"t.v = p.a AND t.s1 = p.a AND t.s2 = p.s", "keyCheck: s1=v"},
                    {"t.s2 = p.a AND t.v = p.a AND t.s1 = p.s", "keyCheck: s2=v"}
            }) {
                assertSymbolIdKeyRows(on[0], sharedAExpected, on[1]);
                sqlExecutionContext.setParallelHorizonJoinEnabled(true);
                assertSymbolIdKeys(on[0], true);
            }
            for (String on : new String[]{
                    "t.s1 = p.s AND t.v = p.s AND t.s2 = p.a",
                    "t.v = p.s AND t.s1 = p.s AND t.s2 = p.a"
            }) {
                assertSymbolIdKeyRows(on, sharedSExpected, "keyCheck: s1=v");
                sqlExecutionContext.setParallelHorizonJoinEnabled(true);
                assertSymbolIdKeys(on, true);
            }

            // 2. Combined multi-partner master (t.s1 -> p.s, t.S1 -> p.a) and shared slave (t.S1, t.s2 -> p.a):
            // exercises the key check with synthetic master column indices.
            for (int copierType : new int[]{RecordSinkFactory.SINK_TYPE_SINGLE_METHOD, RecordSinkFactory.SINK_TYPE_LOOPING}) {
                setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, copierType);
                for (String on : new String[]{
                        "t.s1 = p.s AND t.S1 = p.a AND t.s2 = p.a",
                        "t.s2 = p.a AND t.S1 = p.a AND t.s1 = p.s"
                }) {
                    assertSymbolIdKeyRows(on, sharedAExpected, "slave filter: ", "keyCheck: s");
                    sqlExecutionContext.setParallelHorizonJoinEnabled(true);
                    assertSymbolIdKeys(on, true);
                }
            }
            setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, 0);

            // 3. Transitive mixed chain {s1=s, S1=a, v=a} plus separate unshared static SYMBOL pair s3 = b.
            executeWithRewriteTimestamp("CREATE TABLE trades3 (id INT, s1 SYMBOL, s3 SYMBOL, v VARCHAR, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices3 (id INT, s SYMBOL, a SYMBOL, b SYMBOL, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO prices3 VALUES
                        (1, 'B', 'A', 'K2', 1.0, '1970-01-01T00:00:00.000001Z'),
                        (2, 'A', 'A', 'K1', 2.0, '1970-01-01T00:00:00.000002Z'),
                        (3, 'C', 'C', 'K3', 3.0, '1970-01-01T00:00:00.000003Z'),
                        (4, NULL, NULL, NULL, 4.0, '1970-01-01T00:00:00.000004Z'),
                        (5, 'A', 'B', 'K1', 5.0, '1970-01-01T00:00:00.000005Z')
                    """);
            execute("""
                    INSERT INTO trades3 VALUES
                        (1, 'C', 'K3', 'C', '1970-01-01T00:00:00.000010Z'),
                        (2, 'A', 'K1', 'A', '1970-01-01T00:00:00.000020Z'),
                        (3, 'A', 'K1', 'B', '1970-01-01T00:00:00.000030Z'),
                        (4, NULL, NULL, NULL, '1970-01-01T00:00:00.000040Z'),
                        (5, 'D', 'K9', 'D', '1970-01-01T00:00:00.000050Z')
                    """);
            final String transitiveExpected = """
                    id\tavg
                    1\t3.0
                    2\t2.0
                    3\tnull
                    4\t4.0
                    5\tnull
                    """;
            for (String on : new String[]{
                    "t.s1 = p.s AND t.S1 = p.a AND t.v = p.a AND t.s3 = p.b",
                    "t.v = p.a AND t.S1 = p.a AND t.s1 = p.s AND t.s3 = p.b"
            }) {
                for (boolean isParallel : new boolean[]{false, true}) {
                    sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                    assertQuery("SELECT t.id, avg(p.price) FROM trades3 t HORIZON JOIN prices3 p ON (" + on + ") RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id")
                            .noLeakCheck()
                            .expectSize()
                            .withBatchPlanContaining("Horizon Join", "filter:")
                            .withPlanContaining("keyCheck: ")
                            .returns(transitiveExpected);
                    assertQuery("SELECT t.id, avg(p.price) FROM trades3 t HORIZON JOIN prices3 p ON (" + on + ") HORIZON JOIN prices3 r ON (t.s3 = r.b) LIST (0s) AS h ORDER BY t.id")
                            .noLeakCheck()
                            .expectSize()
                            .returns(transitiveExpected);
                }
                // LEGACY white-box check on AsyncHorizonJoinNotKeyedRecordCursorFactory atom's SymbolTranslatingRecord.
                if (!isBatchEngine()) {
                    sqlExecutionContext.setParallelHorizonJoinEnabled(true);
                    try (RecordCursorFactory factory = select("SELECT count() FROM trades3 t HORIZON JOIN prices3 p ON (" + on + ") LIST (0s) AS h")) {
                        final AsyncHorizonJoinNotKeyedRecordCursorFactory horizon = findFactoryInTree(factory, AsyncHorizonJoinNotKeyedRecordCursorFactory.class);
                        Assert.assertTrue(on, horizon.getAtom().getMasterKeyRecord(-1, null) instanceof SymbolTranslatingRecord);
                    }
                    try (RecordCursorFactory factory = select("SELECT count() FROM trades3 t HORIZON JOIN prices3 p ON (" + on + ") HORIZON JOIN prices3 r ON (t.s3 = r.b) LIST (0s) AS h")) {
                        final AsyncMultiHorizonJoinNotKeyedRecordCursorFactory horizon = findFactoryInTree(factory, AsyncMultiHorizonJoinNotKeyedRecordCursorFactory.class);
                        Assert.assertTrue(on, horizon.getAtom().getMasterKeyRecord(-1, 0, null) instanceof SymbolTranslatingRecord);
                    }
                }
            }

            // 4. Non-static master SYMBOL column (computed via cast) stays on string comparison while
            // a separate static SYMBOL = SYMBOL pair still compares symbol ids.
            // Note: NULL || '' evaluates to '' in QuestDB, so trade 6 (NULL) does not match price 4 (NULL).
            sqlExecutionContext.setParallelHorizonJoinEnabled(false);
            assertQuery("""
                    SELECT t.id, avg(p.price)
                    FROM (SELECT id, (s1 || '')::SYMBOL s1, s2, ts FROM trades) t
                    HORIZON JOIN prices p ON (t.s1 = p.a AND t.s2 = p.s)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg
                            1\tnull
                            2\t5.0
                            3\t6.0
                            4\t7.0
                            5\tnull
                            6\tnull
                            7\tnull
                            """);

            // 5. All-disqualified HORIZON keys (single and multi-slave), mixed STRING/SYMBOL, INT,
            // mixed TIMESTAMP/TIMESTAMP_NS, and key type mismatches in prepareHorizonJoinKeys().
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            assertSymbolIdKeys("t.v = p.a AND t.s1 = p.a", false);
            assertSymbolIdKeyRows("t.st = p.a AND t.s1 = p.s", sharedSExpected);
            assertSymbolIdKeys("t.st = p.a AND t.s1 = p.s", true);
            assertQuery("SELECT t.id, avg(p.price) FROM trades t HORIZON JOIN prices p ON (t.st = p.pst AND t.id = p.id) RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg
                            1\tnull
                            2\t2.0
                            3\tnull
                            4\tnull
                            5\tnull
                            6\tnull
                            7\tnull
                            """);
            execute("CREATE TABLE trades_ts (id INT, k_ts TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO trades_ts VALUES (1, '1970-01-01T00:00:00.000001000Z'::TIMESTAMP_NS, '1970-01-01T00:00:00.000010Z')");
            execute("CREATE TABLE prices_ts (k_ts TIMESTAMP, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO prices_ts VALUES ('1970-01-01T00:00:00.000001Z'::TIMESTAMP, 42.0, '1970-01-01T00:00:00.000005Z')");
            assertQuery("SELECT t.id, avg(p.price) FROM trades_ts t HORIZON JOIN prices_ts p ON (t.k_ts = p.k_ts) RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg
                            1\t42.0
                            """);
            assertQuery("SELECT t.id, avg(p.price) FROM trades t HORIZON JOIN prices p ON (t.s1 = p.i) RANGE FROM 0s TO 0s STEP 1s AS h")
                    .noLeakCheck()
                    .fails(73, "join column type mismatch");
            assertQuery("SELECT t.id, avg(p.price) FROM trades t HORIZON JOIN prices p ON (t.ts = p.i) RANGE FROM 0s TO 0s STEP 1s AS h")
                    .noLeakCheck()
                    .fails(73, "join column type mismatch");
        });
    }

    @Test
    public void testHorizonJoinOnMasterSymbolSharedBySlaveColumns() throws Exception {
        // t.s = p.a AND t.s = p.b implies p.a = p.b, which filters the right-hand rows, so one
        // SYMBOL key pair remains.
        assertMemoryLeak(() -> {
            createMasterSymbolSharedBySlaveColumnsTables();

            assertQuery("""
                    SELECT t.id, avg(p.price)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.s = p.a AND t.s = p.b)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Horizon Join", "filter: p.a = p.b")
                    .withPlanContaining("slave filter: a=b")
                    .returns("""
                            id\tavg
                            1\t3.0
                            2\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnMasterSymbolSharedBySlaveColumnsInAnyOrder() throws Exception {
        // The third key pair of t.s1 = p.s AND t.s2 = p.a AND t.s1 = p.a shares p.a with the second pair
        // and t.s1 with the first. A pair whose right-hand column an earlier pair compares checks the two
        // left-hand columns, and any other pair whose left-hand column an earlier pair compares filters the
        // right-hand rows on p.s = p.a, after which a pair on either column checks the left-hand columns too.
        // The remaining keys compare symbol ids. With the STRING column t.st in place of t.s2, the
        // same rows come back. Rows checked with DuckDB.
        assertMemoryLeak(() -> {
            createSymbolIdKeyTables();
            final String expected = """
                    id\tavg
                    1\tnull
                    2\t5.0
                    3\t6.0
                    4\t7.0
                    5\tnull
                    6\t4.0
                    7\tnull
                    """;
            for (String column : new String[]{"t.s2", "t.st"}) {
                final String sharedSlave = column + " = p.a";
                final String[][] onClauses = {
                        {"t.s1 = p.s AND " + sharedSlave + " AND t.s1 = p.a", "keyCheck: "},
                        {"t.s1 = p.s AND t.s1 = p.a AND " + sharedSlave, "slave filter: s=a", "keyCheck: "},
                        {sharedSlave + " AND t.s1 = p.s AND t.s1 = p.a", "keyCheck: "},
                        {sharedSlave + " AND t.s1 = p.a AND t.s1 = p.s", "slave filter: a=s", "keyCheck: "},
                        {"t.s1 = p.a AND t.s1 = p.s AND " + sharedSlave, "slave filter: a=s", "keyCheck: "},
                        {"t.s1 = p.a AND " + sharedSlave + " AND t.s1 = p.s", "slave filter: a=s", "keyCheck: "},
                        {"p.s = t.s1 AND p.a = " + column + " AND p.a = t.s1", "keyCheck: "}
                };
                for (String[] onClause : onClauses) {
                    assertSymbolIdKeyRows(onClause[0], expected, Arrays.copyOfRange(onClause, 1, onClause.length));
                    if ("t.s2".equals(column)) {
                        sqlExecutionContext.setParallelHorizonJoinEnabled(true);
                        assertSymbolIdKeys(onClause[0], true);
                    }
                }
            }
        });
    }

    @Test
    public void testHorizonJoinOnMasterSymbolSharedBySlaveColumnsKeyTypeMismatch() throws Exception {
        // The INT column p.i can key neither the STRING column t.st nor the SYMBOL column t.s1. The error points
        // at p.i in the second conjunct, the first one that compares it.
        assertMemoryLeak(() -> {
            createSymbolIdKeyTables();
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery("SELECT t.id, avg(p.price) FROM trades t HORIZON JOIN prices p ON (t.s1 = p.s AND t.st = p.i AND t.s1 = p.i) " +
                        "RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id")
                        .noLeakCheck()
                        .fails(88, "join column type mismatch");
                assertQuery("SELECT t.id, avg(p.price) FROM trades t HORIZON JOIN prices r ON (t.s1 = r.s) " +
                        "HORIZON JOIN prices p ON (t.s1 = p.s AND t.st = p.i AND t.s1 = p.i) RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id")
                        .noLeakCheck()
                        .fails(126, "join column type mismatch");
            }
        });
    }

    @Test
    public void testHorizonJoinOnMasterSymbolSharedBySlaveColumnsMultiSlave() throws Exception {
        assertMemoryLeak(() -> {
            createMasterSymbolSharedBySlaveColumnsTables();

            assertQuery("""
                    SELECT t.id, avg(p.price), avg(q.price)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.s = p.a AND t.s = p.b)
                    HORIZON JOIN prices AS q ON (t.s = q.a)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg\tavg1
                            1\t3.0\t3.0
                            2\tnull\t2.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnMasterSymbolSharedBySlaveColumnsWithSecondKey() throws Exception {
        // A master SYMBOL key shared by two slave columns next to a separate SYMBOL key pair
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (s SYMBOL, s2 SYMBOL, id INT, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (c SYMBOL, a SYMBOL, b SYMBOL, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO prices VALUES
                        ('Y', 'A', 'B', 1.0, '1970-01-01T00:00:00.000001Z'),
                        ('X', 'B', 'A', 2.0, '1970-01-01T00:00:00.000002Z'),
                        ('X', 'A', 'A', 3.0, '1970-01-01T00:00:00.000003Z'),
                        ('Y', 'B', 'B', 4.0, '1970-01-01T00:00:00.000004Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                        ('A', 'X', 1, '1970-01-01T00:00:00.000010Z'),
                        ('B', 'Y', 2, '1970-01-01T00:00:00.000020Z'),
                        ('A', 'Y', 3, '1970-01-01T00:00:00.000030Z')
                    """);

            assertQuery("""
                    SELECT t.id, avg(p.price)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.s = p.a AND t.s = p.b AND t.s2 = p.c)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg
                            1\t3.0
                            2\t4.0
                            3\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnMasterSymbolSharedBySymbolAndStringColumns() throws Exception {
        // t.s = p.a AND t.s = p.str implies p.a = p.str, which filters the right-hand rows, so one
        // key pair remains.
        assertMemoryLeak(() -> {
            createMasterSymbolSharedBySlaveColumnsTables();

            assertQuery("""
                    SELECT t.id, avg(p.price)
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.s = p.a AND t.s = p.str)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg
                            1\t3.0
                            2\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnMixedSymbolKeysWithCrossedColumnIndexes() throws Exception {
        // ht.s (master index 2) pairs with hp.s by symbol id, and ht.x (master index 3) pairs with
        // hp.st (slave index 2) as a string. Each key copier must decide the encoding of its own
        // columns, or ht.s is written as a string where its pair expects a symbol id.
        assertMemoryLeak(() -> {
            createMixedSymbolKeysWithCrossedColumnIndexesTables();

            assertQuery("""
                    SELECT avg(hp.price)
                    FROM ht
                    HORIZON JOIN hp ON (ht.s = hp.s AND ht.x = hp.st)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg
                            5.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnMixedSymbolKeysWithCrossedColumnIndexesMultiSlave() throws Exception {
        assertMemoryLeak(() -> {
            createMixedSymbolKeysWithCrossedColumnIndexesTables();

            assertQuery("""
                    SELECT avg(hp.price), avg(hq.price)
                    FROM ht
                    HORIZON JOIN hp ON (ht.s = hp.s AND ht.x = hp.st)
                    HORIZON JOIN hp AS hq ON (ht.s = hq.s)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg\tavg1
                            5.0\t5.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnOrOfKeysNotAllowed() throws Exception {
        // a disjunction is not a key equality, so the whole ON clause is left over
        assertHorizonJoinOnPredicateRejected("t.k = p.k OR t.id = p.k", 82, "t.k = p.k or t.id = p.k");
    }

    @Test
    public void testHorizonJoinOnPredicateTrueForAllRows() throws Exception {
        // every price is positive and the only offset is 0, so each conjunct holds for every row here.
        // The right-hand filter keeps the rows of ON (t.k = p.k), but the check can't rely on the data
        // and still rejects the conjunct that reads the offset.
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            assertHorizonJoinOnFilterNoLeakCheck("t.k = p.k AND p.price > 0", """
                    id\tavg
                    1\t1.0
                    2\t2.0
                    """);
            assertHorizonJoinOnPredicateRejectedNoLeakCheck("t.k = p.k AND h.offset = 0", 95, "h.offset = 0");
        });
    }

    @Test
    public void testHorizonJoinOnPredicateWithoutSlaveColumns() throws Exception {
        // the query reads no right-hand column, so a right-hand filter can't change its rows: HORIZON JOIN
        // keeps every left row. The check still rejects a left-hand conjunct.
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            for (String onClause : new String[]{"t.k = p.k", "t.k = p.k AND p.price > 1.5"}) {
                assertQuery("SELECT t.id, count(*) FROM trades AS t HORIZON JOIN prices AS p ON (" + onClause + ") " +
                        "RANGE FROM 0s TO 0s STEP 1s AS h " +
                        "ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                id\tcount
                                1\t1
                                2\t1
                                """);
            }
            assertQuery("SELECT t.id, count(*) FROM trades AS t HORIZON JOIN prices AS p ON (t.k = p.k AND t.id > 1) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "ORDER BY t.id")
                    .noLeakCheck()
                    .fails(87, "unsupported HORIZON join expression [expr='t.id > 1']");
        });
    }

    @Test
    public void testHorizonJoinOnRedundantKeyAllowed() throws Exception {
        // a reversed or repeated key equality is a key, not a leftover conjunct, so the join returns
        // the rows of ON (t.k = p.k); the NULL key of trade 3 matches the price with a NULL key
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            execute("INSERT INTO prices VALUES (null, 9, 9.0, '1970-01-01T00:00:00.000003Z')");
            execute("INSERT INTO trades VALUES (3, null, '1970-01-01T00:00:00.000030Z')");
            for (String onClause : new String[]{
                    "t.k = p.k",
                    "p.k = t.k",
                    "t.k = p.k AND p.k = t.k",
                    "t.k = p.k AND t.k = p.k"
            }) {
                assertQuery("SELECT t.id, avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (" + onClause + ") " +
                        "RANGE FROM 0s TO 0s STEP 1s AS h " +
                        "ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                id\tavg
                                1\t1.0
                                2\t2.0
                                3\t9.0
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinOnRuntimeConstantFilter() throws Exception {
        // now() is a runtime constant, so the filter evaluates it on each run: the clock is past 2000
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            assertHorizonJoinOnFilterNoLeakCheck("t.k = p.k AND now() > '2000-01-01'", """
                    id\tavg
                    1\t1.0
                    2\t2.0
                    """);
            assertHorizonJoinOnFilterNoLeakCheck("t.k = p.k AND now() < '2000-01-01'", """
                    id\tavg
                    1\tnull
                    2\tnull
                    """);
        });
    }

    @Test
    public void testHorizonJoinOnSelfJoinMasterSymbolSharedByTwoKeys() throws Exception {
        // In a self-join t.s = p.s AND t.s = p.a implies p.s = p.a, which filters the right-hand rows.
        assertMemoryLeak(() -> {
            createSelfJoinSymbolSharedTable();

            assertQuery("""
                    SELECT t.id, avg(p.price)
                    FROM x AS t
                    HORIZON JOIN x AS p ON (t.s = p.s AND t.s = p.a)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg
                            0\tnull
                            1\tnull
                            2\t3.0
                            3\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnSelfJoinMasterSymbolSharedByTwoKeysMultiSlave() throws Exception {
        assertMemoryLeak(() -> {
            createSelfJoinSymbolSharedTable();

            assertQuery("""
                    SELECT t.id, avg(p.price), avg(q.price)
                    FROM x AS t
                    HORIZON JOIN x AS p ON (t.s = p.s AND t.s = p.a)
                    HORIZON JOIN x AS q ON (t.s = q.s)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg\tavg1
                            0\tnull\t1.0
                            1\tnull\t2.0
                            2\t3.0\t3.0
                            3\tnull\t4.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnSelfJoinSlaveSymbolSharedByTwoKeys() throws Exception {
        assertMemoryLeak(() -> {
            createSelfJoinSymbolSharedTable();

            assertQuery("""
                    SELECT t.id, avg(p.price)
                    FROM x AS t
                    HORIZON JOIN x AS p ON (t.s = p.s AND t.a = p.s)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg
                            0\tnull
                            1\tnull
                            2\t3.0
                            3\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnSlaveColumnEqualityFilter() throws Exception {
        // an equality of two right-hand columns is a filter, not a key: only price 1.0 has k = m
        assertHorizonJoinOnFilter("t.k = p.k AND p.k = p.m", """
                id\tavg
                1\t1.0
                2\tnull
                """);
    }

    @Test
    public void testHorizonJoinOnSlaveConstantFilter() throws Exception {
        assertHorizonJoinOnFilter("t.k = p.k AND p.m = 3", """
                id\tavg
                1\tnull
                2\t2.0
                """);
    }

    @Test
    public void testHorizonJoinOnSlaveConstantFilterMultiSlave() throws Exception {
        // The filter sits on the non-last HORIZON JOIN, whose slave the code generator
        // parks before it reaches the last HORIZON JOIN.
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            assertQuery("SELECT t.id, avg(p.price), avg(p2.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.k = p.k AND p.m = 3) " +
                    "HORIZON JOIN prices AS p2 ON (t.k = p2.k) " +
                    "LIST (0) AS h " +
                    "ORDER BY t.id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg\tavg1
                            1\tnull\t1.0
                            2\t2.0\t2.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnSlaveFilter() throws Exception {
        assertHorizonJoinOnFilter("t.k = p.k AND p.price > 1.5", """
                id\tavg
                1\tnull
                2\t2.0
                """);
    }

    @Test
    public void testHorizonJoinOnSlaveFilterMultiSlave() throws Exception {
        // the filter sits on the last HORIZON JOIN, which builds the multi-slave factory
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            assertQuery("SELECT t.id, avg(p.price), avg(p2.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.k = p.k) " +
                    "HORIZON JOIN prices AS p2 ON (t.k = p2.k AND p2.price > 1.5) " +
                    "LIST (0) AS h " +
                    "ORDER BY t.id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg\tavg1
                            1\t1.0\tnull
                            2\t2.0\t2.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnSlaveInListFilter() throws Exception {
        assertHorizonJoinOnFilter("t.k = p.k AND p.m IN (1, 2)", """
                id\tavg
                1\t1.0
                2\tnull
                """);
    }

    @Test
    public void testHorizonJoinOnSlaveKeySharedByDifferentlyEncodedMasterColumns() throws Exception {
        // t.a = p.s AND t.v = p.s implies t.a = t.v, which must not filter the left-hand rows that
        // HORIZON JOIN keeps, so both key pairs remain. The slave key copier writes p.s once, so both
        // pairs compare VARCHAR values, and only a trade whose a and v are equal matches.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE tv (id INT, a SYMBOL, v VARCHAR, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE ps (s SYMBOL, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO ps VALUES
                        ('A', 1.0, '1970-01-01T00:00:00.000001Z'),
                        ('B', 2.0, '1970-01-01T00:00:00.000002Z')
                    """);
            execute("""
                    INSERT INTO tv VALUES
                        (1, 'A', 'A', '1970-01-01T00:00:00.000010Z'),
                        (2, 'B', 'A', '1970-01-01T00:00:00.000020Z'),
                        (3, 'B', 'B', '1970-01-01T00:00:00.000030Z')
                    """);

            assertQuery("SELECT t.id, avg(p.price) FROM tv AS t HORIZON JOIN ps AS p ON (t.a = p.s AND t.v = p.s) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg
                            1\t1.0
                            2\tnull
                            3\t2.0
                            """);
            assertQuery("SELECT t.id, avg(p.price), avg(q.price) FROM tv AS t HORIZON JOIN ps AS p ON (t.a = p.s) " +
                    "HORIZON JOIN ps AS q ON (t.a = q.s AND t.v = q.s) RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg\tavg1
                            1\t1.0\t1.0
                            2\t2.0\tnull
                            3\t2.0\t2.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnSlaveKeySharedByMixedTimestampColumnsKeepsNull() throws Exception {
        // p.a is compared with the TIMESTAMP_NS t.n and the TIMESTAMP t.m, so both key positions compare
        // nanoseconds, and the key copiers convert t.m and p.a. A NULL TIMESTAMP must stay NULL rather
        // than turn into 1970-01-01: t1 matches the NULL row of p, t2 its 1970-01-01 row, and t3 and t4,
        // whose two columns disagree, match nothing. t6 is 500 nanoseconds off the 1 microsecond row of
        // p, and t7 compares a TIMESTAMP outside the TIMESTAMP_NS range, which must not fail the query.
        assertMemoryLeak(() -> {
            createMixedTimestampKeyTables();
            assertMixedTimestampKeyHorizonJoins(
                    new String[]{"t.n = p.a AND t.m = p.a", "t.m = p.a AND t.n = p.a", "p.a = t.n AND p.a = t.m"},
                    """
                            id\tavg
                            1\t11.0
                            2\t10.0
                            3\tnull
                            4\tnull
                            5\t12.0
                            6\tnull
                            7\tnull
                            """
            );
        });
    }

    @Test
    public void testHorizonJoinOnSlaveSymbolSharedBySymbolAndStringColumns() throws Exception {
        // The slave key copier writes p.s once, so the SYMBOL pair and the STRING pair must
        // both compare strings.
        assertMemoryLeak(() -> {
            createSlaveSymbolSharedByMasterColumnsTables();

            assertQuery("""
                    SELECT t.id, avg(p.price)
                    FROM tm AS t
                    HORIZON JOIN ps AS p ON (t.a = p.s AND t.str = p.s)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg
                            1\t1.0
                            2\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnSlaveSymbolSharedBySymbolAndStringColumnsMultiSlave() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveSymbolSharedByMasterColumnsTables();

            assertQuery("""
                    SELECT t.id, avg(p.price), avg(q.price)
                    FROM tm AS t
                    HORIZON JOIN ps AS p ON (t.a = p.s)
                    HORIZON JOIN ps AS q ON (t.a = q.s AND t.str = q.s)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg\tavg1
                            1\t1.0\t1.0
                            2\t2.0\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnSlaveSymbolSharedBySymbolColumns() throws Exception {
        // A slave SYMBOL key matched against two master SYMBOL columns compares strings.
        assertMemoryLeak(() -> {
            createSlaveSymbolSharedByMasterColumnsTables();

            assertQuery("""
                    SELECT t.id, avg(p.price)
                    FROM tm AS t
                    HORIZON JOIN ps AS p ON (t.a = p.s AND t.b = p.s)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tavg
                            1\t1.0
                            2\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinOnSubQueryNotAllowed() throws Exception {
        // the parser rejects the sub-query before the code generator sees the conjunct
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            assertQuery("SELECT t.id, avg(p.price) FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.k = p.k AND p.price > (SELECT min(price) FROM prices)) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "ORDER BY t.id")
                    .noLeakCheck()
                    .fails(97, "query is not allowed here");
        });
    }

    @Test
    public void testHorizonJoinOnSymbolKeyBesideStringKeysComparesSymbolIds() throws Exception {
        // p.a, a SYMBOL column, is a key of the STRING column t.st and of the VARCHAR column t.v, so both of
        // those keys compare strings. The separate key t.s1 = p.s shares no column with them, and compares
        // symbol ids as it would alone. Rows checked with DuckDB.
        assertMemoryLeak(() -> {
            createSymbolIdKeyTables();
            assertSymbolIdKeyRows("t.st = p.a AND t.v = p.a AND t.s1 = p.s", """
                    id\tavg
                    1\tnull
                    2\t5.0
                    3\t6.0
                    4\t7.0
                    5\tnull
                    6\t4.0
                    7\tnull
                    """);
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            assertSymbolIdKeys("t.st = p.a AND t.v = p.a AND t.s1 = p.s", true);
        });
    }

    @Test
    public void testHorizonJoinOnTautology() throws Exception {
        // each conjunct holds for every row: a right-hand one keeps every right row, as p.price = p.price
        // does for a NULL price too, because NULL = NULL is TRUE. The check still rejects the left-hand one.
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            for (String onClause : new String[]{
                    "t.k = p.k AND p.k = p.k",
                    "t.k = p.k AND p.price = p.price",
                    "t.k = p.k AND (p.price < 1.5 OR true)"
            }) {
                assertHorizonJoinOnFilterNoLeakCheck(onClause, """
                        id\tavg
                        1\t1.0
                        2\t2.0
                        """);
            }
            assertHorizonJoinOnPredicateRejectedNoLeakCheck("t.k = p.k AND t.id = t.id", 91, "t.id = t.id");
        });
    }

    @Test
    public void testHorizonJoinOnTautologyMultiSlave() throws Exception {
        // a right-hand tautology keeps every right row on either HORIZON JOIN of the chain
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            for (String[] conjuncts : new String[][]{{" AND p.k = p.k", ""}, {"", " AND p2.k = p2.k"}}) {
                assertQuery("SELECT t.id, avg(p.price), avg(p2.price) " +
                        "FROM trades AS t " +
                        "HORIZON JOIN prices AS p ON (t.k = p.k" + conjuncts[0] + ") " +
                        "HORIZON JOIN prices AS p2 ON (t.k = p2.k" + conjuncts[1] + ") " +
                        "LIST (0) AS h " +
                        "ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                id\tavg\tavg1
                                1\t1.0\t1.0
                                2\t2.0\t2.0
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinOrderByExpressionOverNonSelectedColumn() throws Exception {
        // ORDER BY an expression over a column that the select list does not output, such as
        // t.price * 2, adds the expression to the horizon model as a hidden key, so the groups split
        // by it, as they do with a plain GROUP BY, and the query returns 8 rows. The projection above
        // the horizon model used to reference that key as a regular column, so the query, and SELECT *
        // over it, returned an extra column named "column". A count(), a UNION ALL or a re-sort over
        // the query drops its ORDER BY, and then nothing above the horizon model references the hidden
        // key. Top-down column pruning must keep the key in the horizon keys; otherwise the horizon
        // join regroups by (sym, offset) and the outer query sees 6 merged rows.
        assertMemoryLeak(() -> {
            createHorizonTradesAndQuoteTables();

            final String oneSecond = String.valueOf(getSecondsDivisor());
            final String expected = """
                    sym\toffset\ta
                    A\t0\t10.0
                    A\t#1s\t50.0
                    B\t0\t20.0
                    B\t#1s\t60.0
                    A\t0\t30.0
                    A\t#1s\t30.0
                    C\t0\t40.0
                    C\t#1s\t40.0
                    """.replace("#1s", oneSecond);
            final String expectedResorted = """
                    sym\toffset\ta
                    A\t0\t10.0
                    A\t0\t30.0
                    A\t#1s\t30.0
                    A\t#1s\t50.0
                    B\t0\t20.0
                    B\t#1s\t60.0
                    C\t0\t40.0
                    C\t#1s\t40.0
                    """.replace("#1s", oneSecond);
            final String[] queries = {
                    "SELECT t.sym, h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY t.price * 2, h.offset",
                    "SELECT t.sym, h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY abs(t.price), h.offset",
                    "SELECT t.sym, h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) RANGE FROM 0s TO 1s STEP 1s AS h ORDER BY t.price * 2, h.offset",
                    "SELECT t.sym, h.offset, avg(b.bid) a FROM trades t HORIZON JOIN bids b ON (sym) HORIZON JOIN asks k ON (sym) LIST (0s, 1s) AS h ORDER BY t.price * 2, h.offset",
            };
            for (String sql : queries) {
                assertOrderByHiddenKeyNoLeakCheck(sql, expected, true);
                assertHorizonOrderByHiddenKeyResorted(sql, "sym, offset, a", expectedResorted);
            }
            // DISTINCT rejects an ORDER BY expression that the selected columns cannot compute
            assertExceptionNoLeakCheck(
                    "SELECT DISTINCT t.sym, h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY t.price * 2, h.offset",
                    119,
                    "ORDER BY expressions must appear in select list"
            );

            // the sort still reads the hidden key
            assertQuery(queries[0])
                    .noLeakCheck()
                    .withBatchPlanContaining("Projection", "Sort", "keys: [column, offset]", "keys: [t.sym, h.offset, t.price * 2 AS column]", "Horizon Join")
                    .assertsPlan(
                            "SelectedRecord\n" +
                                    "    Encode sort light\n" +
                                    "      keys: [column, offset]\n" +
                                    "        " + getHorizonJoinPlanType() + " offsets: 2\n" +
                                    "          keys: [sym,offset,column]\n" +
                                    "          values: [avg(q.bid)]\n" +
                                    "            PageFrame\n" +
                                    "                Row forward scan\n" +
                                    "                Frame forward scan on: trades\n" +
                                    "            PageFrame\n" +
                                    "                Row forward scan\n" +
                                    "                Frame forward scan on: quotes\n"
                    );

            // ORDER BY t.price * 2, t.sym leaves the order of the two offsets of each trade open, so
            // only the wrappers and the re-sort assert this query
            final String tieOnOffset = "SELECT t.sym, h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY t.price * 2, t.sym";
            assertRowCountInWrappersNoLeakCheck(tieOnOffset, 8);
            assertHorizonOrderByHiddenKeyResorted(tieOnOffset, "sym, offset, a", expectedResorted);

            // a filter on a selected column keeps the groups split as well
            assertQuery("SELECT count() FROM (" + tieOnOffset + ") WHERE sym = 'A'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            // the horizon model keeps the hidden key, while count() prunes the selected columns above it
            assertQuery("SELECT count() FROM (" + tieOnOffset + ")")
                    .noLeakCheck()
                    .withBatchPlanContaining("Group By", "values: [count()]", "keys: [t.sym, h.offset, t.price * 2 AS column]", "Horizon Join")
                    .assertsPlan(
                            "Count\n" +
                                    "    " + getHorizonJoinPlanType() + " offsets: 2\n" +
                                    "      keys: [sym,offset,column]\n" +
                                    "        PageFrame\n" +
                                    "            Row forward scan\n" +
                                    "            Frame forward scan on: trades\n" +
                                    "        PageFrame\n" +
                                    "            Row forward scan\n" +
                                    "            Frame forward scan on: quotes\n"
                    );

            // without aggregates
            final String noAggregates = "SELECT t.sym, h.offset FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY t.price * 2, h.offset";
            final String expectedNoAggregates = """
                    sym\toffset
                    A\t0
                    A\t#1s
                    B\t0
                    B\t#1s
                    A\t0
                    A\t#1s
                    C\t0
                    C\t#1s
                    """.replace("#1s", oneSecond);
            assertOrderByHiddenKeyNoLeakCheck(noAggregates, expectedNoAggregates, true);
            assertHorizonOrderByHiddenKeyResorted(
                    noAggregates,
                    "sym, offset",
                    """
                            sym\toffset
                            A\t0
                            A\t0
                            A\t#1s
                            A\t#1s
                            B\t0
                            B\t#1s
                            C\t0
                            C\t#1s
                            """.replace("#1s", oneSecond)
            );

            // a select expression over an aggregate
            final String aggregateExpression = "SELECT t.sym, h.offset, avg(q.bid) + 1 a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY t.price * 2, h.offset";
            final String expectedAggregateExpression = """
                    sym\toffset\ta
                    A\t0\t11.0
                    A\t#1s\t51.0
                    B\t0\t21.0
                    B\t#1s\t61.0
                    A\t0\t31.0
                    A\t#1s\t31.0
                    C\t0\t41.0
                    C\t#1s\t41.0
                    """.replace("#1s", oneSecond);
            assertOrderByHiddenKeyNoLeakCheck(aggregateExpression, expectedAggregateExpression, true);
            assertHorizonOrderByHiddenKeyResorted(
                    aggregateExpression,
                    "sym, offset, a",
                    """
                            sym\toffset\ta
                            A\t0\t11.0
                            A\t0\t31.0
                            A\t#1s\t31.0
                            A\t#1s\t51.0
                            B\t0\t21.0
                            B\t#1s\t61.0
                            C\t0\t41.0
                            C\t#1s\t41.0
                            """.replace("#1s", oneSecond)
            );

            // an expression over the offset, which the select list does not output either
            final String offsetExpression = "SELECT t.sym, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY h.offset * 2, t.sym";
            final String expectedOffsetExpression = """
                    sym\ta
                    A\t20.0
                    B\t20.0
                    C\t40.0
                    A\t40.0
                    B\t60.0
                    C\t40.0
                    """;
            assertOrderByHiddenKeyNoLeakCheck(offsetExpression, expectedOffsetExpression, true);
            assertHorizonOrderByHiddenKeyResorted(
                    offsetExpression,
                    "sym, a",
                    """
                            sym\ta
                            A\t20.0
                            A\t40.0
                            B\t20.0
                            B\t60.0
                            C\t40.0
                            C\t40.0
                            """
            );
        });
    }

    @Test
    public void testHorizonJoinOrderByNonSelectedColumn() throws Exception {
        // A HORIZON JOIN with aggregates, GROUP BY or DISTINCT groups by its non-aggregate columns,
        // so, as with a regular GROUP BY, ORDER BY can reference only the columns it outputs. The
        // optimizer used to append the ORDER BY column to the horizon model, and code generation
        // failed at position 0, or crashed and leaked when the query was a sub-query.
        assertMemoryLeak(() -> {
            createHorizonTradesAndQuoteTables();

            final String[][] queries = {
                    {"SELECT t.sym, h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY t.ts", "t.ts"},
                    {"SELECT h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY t.sym", "t.sym"},
                    {"SELECT h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY a, q.bid DESC", "q.bid"},
                    // the output alias collides with the right-hand table column
                    {"SELECT h.offset, avg(t.price) bid FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY q.bid DESC", "q.bid"},
                    {"SELECT h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY h.timestamp", "h.timestamp"},
                    {"SELECT t.sym, h.offset FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h GROUP BY t.sym, h.offset ORDER BY t.ts", "t.ts"},
                    {"SELECT DISTINCT t.sym, h.offset FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY t.ts", "t.ts"},
                    {"SELECT t.sym, h.offset, avg(b.bid) a FROM trades t HORIZON JOIN bids b ON (sym) HORIZON JOIN asks k ON (sym) LIST (0s, 1s) AS h ORDER BY k.ask", "k.ask"},
                    // an expression column puts a virtual model on top of the horizon model
                    {"SELECT upper(t.sym) u, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY t.price", "t.price"},
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final int position = sql.lastIndexOf(query[1]);
                final String message = "ORDER BY expressions must appear in select list. Invalid column: " + query[1];
                assertQuery(sql)
                        .noLeakCheck()
                        .fails(position, message);

                final String outerPrefix = "SELECT count() FROM (";
                assertQuery(outerPrefix + sql + ")")
                        .noLeakCheck()
                        .fails(outerPrefix.length() + position, message);
            }

            // the column feeds a select expression and is also selected
            assertQuery("""
                    SELECT upper(t.sym) u, t.sym, sum(t.price) s
                    FROM trades t
                    HORIZON JOIN quotes q ON (sym)
                        LIST (0s, 1s) AS h
                    ORDER BY t.sym DESC
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            u\tsym\ts
                            C\tC\t80.0
                            B\tB\t40.0
                            A\tA\t80.0
                            """);
            assertQuery("""
                    SELECT t.sym = 'A' AS is_a, avg(q.bid) a
                    FROM trades t
                    HORIZON JOIN quotes q ON (sym)
                        LIST (0s, 1s) AS h
                    ORDER BY is_a
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            is_a\ta
                            false\t40.0
                            true\t30.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinOrderInsensitiveAggregateOverDescendingInput() throws Exception {
        assertMemoryLeak(() -> {
            createTradesAndQuotes();
            execute("CREATE VIEW trades_desc AS (SELECT * FROM trades ORDER BY ts DESC)");
            drainWalAndViewQueues();
            final String total = """
                    sum
                    270
                    """;
            final String keyed = """
                    sym\tcount\tsum
                    A\t4\t100
                    B\t4\t130
                    """;
            final String range = "RANGE FROM 0s TO 1s STEP 1s AS h";
            assertQuery("SELECT sum(q.bid) FROM (SELECT * FROM trades ORDER BY ts DESC) t HORIZON JOIN quotes q " + range)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(total);
            assertQuery("SELECT sum(q.bid) FROM trades t HORIZON JOIN (SELECT * FROM quotes ORDER BY ts DESC) q " + range)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(total);
            assertQuery("SELECT sum(q.bid) FROM trades t HORIZON JOIN quotes q " + range)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(total);
            assertQuery("SELECT t.sym, count(), sum(q.bid) FROM trades_desc t HORIZON JOIN quotes q ON (t.sym = q.sym) " + range + " ORDER BY t.sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns(keyed);
            assertQuery("SELECT t.sym, count(), sum(q.bid) FROM trades t HORIZON JOIN quotes q ON (t.sym = q.sym) " + range + " ORDER BY t.sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns(keyed);
            assertBatchSortsJoinSide(
                    "SELECT first(t.qty) FROM trades_desc t HORIZON JOIN quotes q " + range,
                    39,
                    "left side of time series join doesn't have ASC timestamp order",
                    "SELECT first(t.qty) FROM trades t HORIZON JOIN quotes q " + range
            );
        });
    }

    @Test
    public void testHorizonJoinOrderInsensitiveAggregateOverNonTimestampOrder() throws Exception {
        assertMemoryLeak(() -> {
            createTradesAndQuotes();
            final String range = "RANGE FROM 0s TO 1s STEP 1s AS h";
            final String keyed = """
                    sym\tcount\tsum
                    A\t4\t100
                    B\t4\t130
                    """;
            assertQuery("SELECT sum(q.bid) FROM (SELECT * FROM trades ORDER BY qty DESC) t HORIZON JOIN quotes q " + range)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            sum
                            270
                            """);
            assertQuery("SELECT t.sym, count(), sum(q.bid) FROM (SELECT ts, sym FROM trades ORDER BY sym DESC) t HORIZON JOIN quotes q ON (t.sym = q.sym) " + range + " ORDER BY t.sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns(keyed);
            assertQuery("SELECT t.sym, count(), sum(q.bid) FROM (SELECT ts, sym FROM trades) t HORIZON JOIN quotes q ON (t.sym = q.sym) " + range + " ORDER BY t.sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns(keyed);
            assertQuery("SELECT first(t.qty) FROM (SELECT * FROM trades ORDER BY qty DESC) t HORIZON JOIN quotes q " + range)
                    .noLeakCheck()
                    .fails(68, "left side of time series join has no timestamp");
        });
    }

    @Test
    public void testHorizonJoinOverInputThatFollowedOrderByAdvice() throws Exception {
        // An index scan of a table without row ids follows the ORDER BY advice, so its rows arrive in timestamp
        // order without random access or page frames, and so do those of a hash join over it. ORDER BY keeps the
        // sort for the HORIZON JOIN, which runs single-threaded over it.
        assertMemoryLeak(() -> {
            createRowIdJoinTables();
            final String horizon = "SELECT h.offset, w.sym, count() c, sum(w.price) sp, avg(q.bid) ab FROM %s w " +
                    "HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h ORDER BY 1, 2";
            final String oneSecond = oneSecondOffset();
            final String indexScan = "(SELECT ts, sym, price FROM '*!*ti' WHERE sym = 'A' ORDER BY ts)";
            final String hashJoin = "SELECT t.ts, t.sym, t.price * x.w price FROM ti t JOIN weights x ON (sym) WHERE t.sym = 'A' ORDER BY t.ts";
            execute("CREATE TABLE hash_join_ref AS (" + hashJoin + ") TIMESTAMP(ts) PARTITION BY DAY");
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                // the trades of A cost 1.0, 3.0 and 5.0
                assertQuery(horizon.formatted(indexScan))
                        .noLeakCheck()
                        .sizeMayVary()
                        .withBatchPlanContaining("Horizon Join", "Frame Scan", "filter: sym = 'A'")
                        .withPlanContaining("Horizon Join", "Encode sort\n", "keys: [ts]", "DeferredSingleSymbolFilterPageFrame")
                        .withPlanNotContaining("Async Horizon Join")
                        .returns("offset\tsym\tc\tsp\tab\n" +
                                "0\tA\t3\t9.0\t102.0\n" +
                                oneSecond + "\tA\t3\t9.0\t103.0\n");
                assertSqlCursors(horizon.formatted("(SELECT ts, sym, price FROM trades WHERE sym = 'A')"), horizon.formatted(indexScan));
                // the weight of A is 10.0
                assertQuery(horizon.formatted("(" + hashJoin + ")"))
                        .noLeakCheck()
                        .sizeMayVary()
                        .withBatchPlanContaining("Horizon Join", "Hash Join")
                        .withPlanContaining("Horizon Join", "Encode sort\n", "keys: [ts]", "Hash Join")
                        .withPlanNotContaining("Async Horizon Join")
                        .returns("offset\tsym\tc\tsp\tab\n" +
                                "0\tA\t3\t90.0\t102.0\n" +
                                oneSecond + "\tA\t3\t90.0\t103.0\n");
                assertSqlCursors(horizon.formatted("hash_join_ref"), horizon.formatted("(" + hashJoin + ")"));
            }
        });
    }

    @Test
    public void testHorizonJoinParallelExecution() throws Exception {
        assertMemoryLeak(() -> {
            // Test parallel execution of HORIZON JOIN GROUP BY with larger dataset
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HORIZON_JOIN_ENABLED, "true");
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10);

            final int workerCount = 4;
            WorkerPool pool = new TestWorkerPool(workerCount, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            executeWithPool(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        String symbolGen = "rnd_symbol_zipf(1000, 2.0)";

                        // Create prices table with enough data points
                        engine.execute(
                                """
                                        CREATE TABLE prices (
                                            price_ts TIMESTAMP,
                                            sym SYMBOL,
                                            price DOUBLE)
                                        TIMESTAMP(price_ts) PARTITION BY HOUR
                                        """,
                                sqlExecutionContext
                        );

                        engine.execute(
                                String.format(
                                        """
                                                INSERT INTO prices SELECT
                                                    generate_series,
                                                    %s,
                                                    9.0 + 2.0 * rnd_double()
                                                FROM generate_series('2025-12-01', '2025-12-01T02', '200u');
                                                """,
                                        symbolGen
                                ),
                                sqlExecutionContext
                        );

                        // Create orders table with integer amount to avoid floating-point precision issues
                        engine.execute(
                                """
                                        CREATE TABLE orders (
                                            order_ts TIMESTAMP,
                                            sym SYMBOL,
                                            amount LONG
                                        ) TIMESTAMP(order_ts);
                                        """,
                                sqlExecutionContext
                        );

                        engine.execute(
                                String.format(
                                        """
                                                INSERT INTO orders SELECT
                                                  generate_series,
                                                  %s,
                                                  90 + rnd_long(0, 20, 0)
                                                FROM generate_series('2025-12-01', '2025-12-01T00:05', '1s');
                                                """,
                                        symbolGen
                                ),
                                sqlExecutionContext
                        );

                        // HORIZON JOIN query with RANGE -600s to 600s step 1s (1201 offsets)
                        randomiseCompositePartitions(engine, sqlExecutionContext);

                        final String sql = """
                                SELECT
                                    h.offset / 1000000 AS sec_offs,
                                    sum(amount),
                                    count(*)
                                FROM orders AS t
                                HORIZON JOIN prices AS p ON (t.sym = p.sym)
                                RANGE FROM -600s TO 600s STEP 1s AS h
                                ORDER BY h.offset
                                """;

                        final StringSink planSink = new StringSink();
                        try (
                                RecordCursorFactory planFactory = engine.select("EXPLAIN " + sql, sqlExecutionContext);
                                RecordCursor cursor = planFactory.getCursor(sqlExecutionContext)
                        ) {
                            CursorPrinter.println(cursor, planFactory.getMetadata(), planSink);
                        }
                        TestUtils.assertContains(planSink, isBatchEngine() ? "Horizon Join" : "Async Horizon Join");

                        // Execute the query to verify it runs successfully
                        StringSink result = new StringSink();
                        engine.print(sql, result, sqlExecutionContext);
                        // Verify we got results (1201 offset values)
                        TestUtils.assertContains(result, "sec_offs");
                    }
            );
        });
    }

    @Test
    public void testHorizonJoinParallelPlanShowsLeftFilter() throws Exception {
        assertMemoryLeak(() -> {
            createHorizonTradesAndQuoteTables();
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            final String oneSecond = String.valueOf(getSecondsDivisor());
            final String single = "FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h WHERE ";
            final String multi = "FROM trades t HORIZON JOIN bids b ON (sym) HORIZON JOIN asks k ON (sym) LIST (0s, 1s) AS h WHERE ";

            assertQuery("SELECT t.sym, h.offset, avg(q.bid) a " + single + "t.price > 15 ORDER BY sym, offset")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]", "filter: t.price > 15")
                    .withPlanContaining("""
                                Async JIT Horizon Join workers: 1 offsets: 2
                                  keys: [sym,offset]
                                  values: [avg(q.bid)]
                                  filter: 15<price
                            """)
                    .returns("""
                            sym\toffset\ta
                            A\t0\t30.0
                            A\t#1s\t30.0
                            B\t0\t20.0
                            B\t#1s\t60.0
                            C\t0\t40.0
                            C\t#1s\t40.0
                            """.replace("#1s", oneSecond));
            assertQuery("SELECT sum(q.bid) s, count() c " + single + "t.price > 15")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]", "filter: t.price > 15")
                    .withPlanContaining("""
                            Async JIT Horizon Join workers: 1 offsets: 2
                              values: [sum(q.bid),count(*)]
                              filter: 15<price
                            """)
                    .returns("""
                            s\tc
                            220.0\t6
                            """);
            assertQuery("SELECT t.sym, h.offset, avg(b.bid) a, avg(k.ask) k " + multi + "concat(t.sym, '') != 'B' ORDER BY sym, offset")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]", "bids", "asks", "filter: concat(t.sym, '') != 'B'")
                    .withPlanContaining("""
                                Async Multi Horizon Join workers: 1 offsets: 2 tables: 2
                                  keys: [sym,offset]
                                  values: [avg(b.bid),avg(k.ask)]
                                  filter: concat([sym,''])!='B'
                            """)
                    .returns("""
                            sym\toffset\ta\tk
                            A\t0\t20.0\t21.0
                            A\t#1s\t40.0\t41.0
                            C\t0\t40.0\t41.0
                            C\t#1s\t40.0\t41.0
                            """.replace("#1s", oneSecond));
            assertQuery("SELECT sum(b.bid) s, sum(k.ask) k " + multi + "concat(t.sym, '') != 'B'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]", "bids", "asks", "filter: concat(t.sym, '') != 'B'")
                    .withPlanContaining("""
                            Async Multi Horizon Join workers: 1 offsets: 2 tables: 2
                              values: [sum(b.bid),sum(k.ask)]
                              filter: concat([sym,''])!='B'
                            """)
                    .returns("""
                            s\tk
                            200.0\t206.0
                            """);
            assertQuery("SELECT sum(q.bid) s " + single + "concat(t.sym, '') != 'B'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]", "filter: concat(t.sym, '') != 'B'")
                    .withPlanContaining("""
                            Async Horizon Join workers: 1 offsets: 2
                              values: [sum(q.bid)]
                              filter: concat([sym,''])!='B'
                            """)
                    .returns("""
                            s
                            200.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinQueryPlan() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (sym SYMBOL, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY;", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (sym SYMBOL, bid DOUBLE, ask DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", rightTableTimestampType.getTypeName());

            assertQuery("SELECT h.offset / " + getSecondsDivisor() + " AS sec_off, avg(p.bid), avg(p.ask) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h")
                    .noLeakCheck()
                    .withBatchPlanContaining("Group By", "Horizon Join", "offsets: [0s, 1s]", "condition: t.sym = p.sym")
                    .assertsPlan(getHorizonJoinPlanType() + " offsets: 2\n" +
                            "  keys: [sec_off]\n" +
                            "  values: [avg(p.bid),avg(p.ask)]\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: trades\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: prices\n");
        });
    }

    @Test
    public void testHorizonJoinRangeFromGreaterThanTo() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 5s TO 2s STEP 1s AS h")
                    .noLeakCheck()
                    .fails(92, "FROM must be less than or equal to TO");
        });
    }

    @Test
    public void testHorizonJoinRangeSpanOverflow() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_MAX_OFFSETS, 3);
            for (TestTimestampType timestampType : TestTimestampType.values()) {
                final String unit = timestampType == TestTimestampType.MICRO ? "U" : "n";
                execute("CREATE TABLE trades (ts " + timestampType.getTypeName() + ") TIMESTAMP(ts)");
                execute("CREATE TABLE prices (ts " + timestampType.getTypeName() + ", price DOUBLE) TIMESTAMP(ts)");
                execute("INSERT INTO trades VALUES ('1970-01-01T00:00:00Z')");
                execute("INSERT INTO prices VALUES ('1970-01-01T00:00:00Z', 10)");

                for (boolean isParallel : new boolean[]{false, true}) {
                    sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                    for (boolean hasMultipleSlaves : new boolean[]{false, true}) {
                        final String query = "SELECT h.offset, count(p.price) FROM trades t HORIZON JOIN prices p "
                                + (hasMultipleSlaves ? "HORIZON JOIN prices q " : "")
                                + "RANGE FROM -9000000000000000000" + unit
                                + " TO 9000000000000000000" + unit + " STEP ";
                        assertQuery(query + "9000000000000000000" + unit + " AS h ORDER BY h.offset")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        offset\tcount
                                        -9000000000000000000\t0
                                        0\t1
                                        9000000000000000000\t1
                                        """);
                        assertQuery(query + "8000000000000000000" + unit + " AS h ORDER BY h.offset")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        offset\tcount
                                        -9000000000000000000\t0
                                        -1000000000000000000\t0
                                        7000000000000000000\t1
                                        """);
                    }
                }
                execute("DROP TABLE trades");
                execute("DROP TABLE prices");
            }
        });
    }

    @Test
    public void testHorizonJoinRangeStepNotPositive() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 2s STEP 0s AS h")
                    .noLeakCheck()
                    .fails(106, "STEP must be positive");
        });
    }

    @Test
    public void testHorizonJoinRangeTooManyOffsets() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_MAX_OFFSETS, 3);
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT h.offset, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 5s STEP 1s AS h")
                    .noLeakCheck()
                    .fails(102, "RANGE generates too many offsets [count=6, max=3]");
        });
    }

    @Test
    public void testHorizonJoinRangeTooManyOffsetsOverflow() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_MAX_OFFSETS, 3);
            execute("CREATE TABLE trades (ts TIMESTAMP_NS) TIMESTAMP(ts)");
            execute("CREATE TABLE prices (ts TIMESTAMP_NS, price DOUBLE) TIMESTAMP(ts)");
            final String query = "SELECT h.offset, count(p.price) FROM trades t HORIZON JOIN prices p RANGE FROM ";
            assertQuery(query + "0s TO 3s STEP 1s AS h")
                    .noLeakCheck()
                    .fails(query.length(), "RANGE generates too many offsets [count=4, max=3]");
            assertQuery(query + "-9000000000000000000n TO 9000000000000000000n STEP 3000000000000000000n AS h")
                    .noLeakCheck()
                    .fails(query.length(), "RANGE generates too many offsets [count=7, max=3]");

            // Cover count = 2^63, 2^64 - 1 and 2^64, including the +1 wrapping to zero.
            for (String from : new String[]{"0", "-9223372036854775807", "-9223372036854775808"}) {
                assertQuery(query + from + "n TO 9223372036854775807n STEP 1n AS h")
                        .noLeakCheck()
                        .fails(query.length(), "RANGE generates too many offsets [count>9223372036854775807, max=3]");
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterBindReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)");
            execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, venue SYMBOL, price DOUBLE) TIMESTAMP(ts)");
            execute("INSERT INTO trades VALUES ('2000-01-01T00:00:02Z', 'X')");
            execute("""
                    INSERT INTO quotes VALUES
                        ('2000-01-01T00:00:00Z', 'X', 'A', 10.0),
                        ('2000-01-01T00:00:01Z', 'X', 'B', 999.0)
                    """);
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                for (boolean hasJoinKeys : new boolean[]{false, true}) {
                    for (boolean hasMultipleSlaves : new boolean[]{false, true}) {
                        final String query = "SELECT avg(q.price) a" + (hasMultipleSlaves ? ", avg(r.price) b" : "")
                                + " FROM trades t HORIZON JOIN quotes q ON ("
                                + (hasJoinKeys ? "t.sym = q.sym AND " : "") + "q.venue = $1)"
                                + (hasMultipleSlaves ? " HORIZON JOIN (quotes WHERE venue = $1) r" : "")
                                + " LIST (0s) AS h";
                        bindVariableService.setStr(0, "A");
                        try (RecordCursorFactory factory = select(query)) {
                            final ObjList<String> venueValues = new ObjList<>("A", "ZZZ", "B", "A");
                            for (int venueIndex = 0; venueIndex < venueValues.size(); venueIndex++) {
                                final String venue = venueValues.getQuick(venueIndex);
                                bindVariableService.setStr(0, venue);
                                final String value = venue.equals("A") ? "10.0" : venue.equals("B") ? "999.0" : "null";
                                new QueryAssertion(engine, factory).withContext(sqlExecutionContext)
                                        .inferRandomAccess().expectSize()
                                        .returns("a" + (hasMultipleSlaves ? "\tb" : "") + "\n" + value
                                                + (hasMultipleSlaves ? "\t" + value : "") + "\n");
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterCachedHitReopen() throws Exception {
        testHorizonJoinRightFilterCacheReopen(false, true);
    }

    @Test
    public void testHorizonJoinRightFilterCachedHitReopenParallel() throws Exception {
        testHorizonJoinRightFilterCacheReopen(true, true);
    }

    @Test
    public void testHorizonJoinRightFilterCachedMissReopen() throws Exception {
        testHorizonJoinRightFilterCacheReopen(false, false);
    }

    @Test
    public void testHorizonJoinRightFilterCachedMissReopenParallel() throws Exception {
        testHorizonJoinRightFilterCacheReopen(true, false);
    }

    @Test
    public void testHorizonJoinRightFilterCompilationRollback() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)");
            execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)");
            execute("INSERT INTO trades VALUES (20, 'A'), (40, 'A')");
            execute("INSERT INTO quotes VALUES (10, 'A', 40), (20, 'A', 50), (30, 'A', 41), (35, 'A', 60)");
            for (boolean hasMultipleSlaves : new boolean[]{false, true}) {
                // alloc() owns native memory. The UNION ALL master rejects random access
                // after code generation has stolen the slave filters and assembled aggregates.
                final String query = "SELECT avg(q.price) FROM ((SELECT * FROM trades UNION ALL SELECT * FROM trades) TIMESTAMP(ts)) t "
                        + "HORIZON JOIN quotes q ON (q.price > alloc(32)) "
                        + (hasMultipleSlaves ? "HORIZON JOIN (quotes WHERE price > alloc(64)) r " : "")
                        + "LIST (0s) AS h";
                if (!isBatchEngine()) {
                    assertQuery(query).fails(query.indexOf("HORIZON"), "left-hand side of HORIZON JOIN can only be a table with an optional filter");
                } else {
                    // The batch engine sorts the master. alloc() returns 42, so the trades at 20 read the price 50 and those
                    // at 40 the price 60.
                    assertQuery(query).noRandomAccess().expectSize().returns("""
                            avg
                            55.0
                            """);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterConjunction() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)");
            execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, venue SYMBOL INDEX, price DOUBLE) TIMESTAMP(ts)");
            execute("INSERT INTO trades VALUES ('2000-01-01T00:00:03Z', 'X')");
            execute("""
                    INSERT INTO quotes VALUES
                        ('2000-01-01T00:00:00Z', 'X', 'A', 10.0),
                        ('2000-01-01T00:00:01Z', 'X', 'A', 999.0),
                        ('2000-01-01T00:00:02Z', 'X', 'B', 20.0)
                    """);
            for (boolean isParallelFilter : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelFilterEnabled(isParallelFilter);
                for (boolean isParallelHorizon : new boolean[]{false, true}) {
                    sqlExecutionContext.setParallelHorizonJoinEnabled(isParallelHorizon);
                    for (boolean hasJoinKeys : new boolean[]{false, true}) {
                        for (boolean hasGroupKeys : new boolean[]{false, true}) {
                            final String query = "SELECT " + (hasGroupKeys ? "h.offset, " : "")
                                    + "avg(q.price) FROM trades t HORIZON JOIN (quotes WHERE price < 50) q ON ("
                                    + (hasJoinKeys ? "t.sym = q.sym AND " : "") + "q.venue = 'A') LIST (0s) AS h";
                            final Class<?> factoryClass = isParallelHorizon
                                    ? (hasGroupKeys ? AsyncHorizonJoinRecordCursorFactory.class : AsyncHorizonJoinNotKeyedRecordCursorFactory.class)
                                    : (hasGroupKeys ? HorizonJoinRecordCursorFactory.class : HorizonJoinNotKeyedRecordCursorFactory.class);
                            final QueryAssertion assertion = assertQuery(query)
                                    .inferRandomAccess()
                                    .expectSize()
                                    .withPlanContaining("slave filter")
                                    .withBatchPlanContaining("Horizon Join", "filter: price < 50 AND venue = 'A'");
                            if (!isBatchEngine()) {
                                // LEGACY pins the exact HorizonJoin* factory class; BATCH plan is pinned via withBatchPlanContaining above.
                                assertion.withBaseFactoryClass(factoryClass);
                            }
                            assertion.returns(hasGroupKeys ? "offset\tavg\n0\t10.0\n" : "avg\n10.0\n");
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterCursorClose() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16 * 1024 * 1024L);
            executeWithPool(null, (engine, _, context) -> {
                engine.execute("CREATE TABLE trades (ts TIMESTAMP) TIMESTAMP(ts)", context);
                engine.execute("CREATE TABLE quotes (ts TIMESTAMP, stamp STRING, price DOUBLE) TIMESTAMP(ts)", context);
                engine.execute("INSERT INTO trades VALUES ('2000-01-01T00:00:02Z')", context);
                engine.execute("INSERT INTO quotes VALUES ('2000-01-01T00:00:00Z', '2000-01-01', 10.0), ('2000-01-01T00:00:01Z', '2000-01-02', 999.0)", context);
                randomiseCompositePartitions(engine, context);
                for (boolean isParallel : new boolean[]{false, true}) {
                    context.setParallelHorizonJoinEnabled(isParallel);
                    for (boolean hasMultipleSlaves : new boolean[]{false, true}) {
                        for (boolean hasGroupKeys : new boolean[]{false, true}) {
                            final String query = "SELECT " + (hasGroupKeys ? "h.offset, " : "") + "avg(q.price) FROM trades t "
                                    + "HORIZON JOIN quotes q ON (q.stamp::SYMBOL = '2000-01-01'::TIMESTAMP) "
                                    + (hasMultipleSlaves ? "HORIZON JOIN quotes r ON (r.stamp::SYMBOL = '2000-01-01'::TIMESTAMP) " : "")
                                    + "LIST (0s) AS h";
                            try (RecordCursorFactory factory = engine.select(query, context)) {
                                Assert.assertTrue(factory instanceof QueryProgress);
                                if (!isBatchEngine()) {
                                    // LEGACY verifies exact serial/async HorizonJoin*RecordCursorFactory subclass name.
                                    Assert.assertEquals((isParallel ? "Async" : "") + (hasMultipleSlaves ? "Multi" : "")
                                                    + "HorizonJoin" + (hasGroupKeys ? "" : "NotKeyed") + "RecordCursorFactory",
                                            factory.getBaseFactory().getClass().getSimpleName());
                                }
                                for (int i = 0; i < 2; i++) {
                                    final MemoryTracker tracker;
                                    try (RecordCursor cursor = factory.getCursor(context)) {
                                        tracker = context.getMemoryTracker();
                                        Assert.assertNotNull(tracker);
                                        Assert.assertTrue(cursor.hasNext());
                                        Assert.assertEquals(10.0, cursor.getRecord().getDouble(hasGroupKeys ? 1 : 0), 0.0);
                                        Assert.assertFalse(cursor.hasNext());
                                    }
                                    Assert.assertEquals(query, 0, tracker.getUsed());
                                }
                                new QueryAssertion(engine, factory).withContext(context).inferRandomAccess().expectSize()
                                        .returns(hasGroupKeys ? "offset\tavg\n0\t10.0\n" : "avg\n10.0\n");
                            }
                        }
                    }
                }
            });
        });
    }

    @Test
    public void testHorizonJoinRightFilterFactoryMatrix() throws Exception {
        assertMemoryLeak(() -> {
            for (TestTimestampType leftType : TestTimestampType.values()) {
                for (TestTimestampType rightType : TestTimestampType.values()) {
                    execute("CREATE TABLE trades (ts " + leftType.getTypeName() + ", sym SYMBOL) TIMESTAMP(ts)");
                    execute("CREATE TABLE quotes (ts " + rightType.getTypeName()
                            + ", sym SYMBOL, venue SYMBOL INDEX, price DOUBLE, bid DOUBLE, ask DOUBLE, tag VARCHAR) TIMESTAMP(ts)");
                    execute("INSERT INTO trades VALUES ('2000-01-01T00:00:02Z', 'X')");
                    execute("""
                            INSERT INTO quotes VALUES
                                ('2000-01-01T00:00:00Z', 'X', 'A', 10.0, 1.0, 2.0, 'valid'),
                                ('2000-01-01T00:00:01Z', 'X', 'B', 999.0, 3.0, 2.0, 'bad')
                            """);
                    for (boolean isParallel : new boolean[]{false, true}) {
                        sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                        for (boolean hasGroupKeys : new boolean[]{false, true}) {
                            for (boolean hasJoinKeys : new boolean[]{false, true}) {
                                for (boolean hasMultipleSlaves : new boolean[]{false, true}) {
                                    final ObjList<String> predicateValues = new ObjList<>(
                                            "q.venue = 'A'",
                                            "q.venue IN ('A')",
                                            "q.venue ~ '^A$'",
                                            "length(q.tag) > 3 AND q.price < 50",
                                            "(q.venue = 'A' AND q.bid < q.ask) OR q.price < 0",
                                            "q.bid < q.ask",
                                            "q.bid = q.ask - 1",
                                            "q.venue != 'B'",
                                            "q.ts < timestamp_shuffle('2000-01-01T00:00:00.5Z'::TIMESTAMP, '2000-01-01T00:00:00.9Z'::TIMESTAMP)");
                                    for (int predicateIndex = 0; predicateIndex < predicateValues.size(); predicateIndex++) {
                                        final String predicate = predicateValues.getQuick(predicateIndex);
                                        final String query = "SELECT " + (hasGroupKeys ? "t.sym, " : "")
                                                + "avg(q.price) a" + (hasMultipleSlaves ? ", avg(r.price) b" : "")
                                                + " FROM trades t HORIZON JOIN quotes q ON ("
                                                + (hasJoinKeys ? "t.sym = q.sym AND (" + predicate + ")" : predicate) + ")"
                                                + (hasMultipleSlaves ? " HORIZON JOIN (quotes WHERE venue = 'A') r"
                                                                       + (hasJoinKeys ? " ON (t.sym = r.sym)" : "") : "")
                                                + " LIST (0s) AS h" + (hasGroupKeys ? " GROUP BY t.sym" : "");
                                        final String expected = (hasGroupKeys ? "sym\t" : "") + "a"
                                                + (hasMultipleSlaves ? "\tb" : "") + "\n"
                                                + (hasGroupKeys ? "X\t" : "") + "10.0"
                                                + (hasMultipleSlaves ? "\t10.0" : "") + "\n";
                                        assertQuery(query)
                                                .inferRandomAccess()
                                                .expectSize()
                                                .withPlanContaining((isParallel ? "Async " : "")
                                                        + (hasMultipleSlaves ? "Multi " : "") + "Horizon Join", "slave filter")
                                                .withBatchPlanContaining("Horizon Join", "filter:")
                                                .returns(expected);
                                    }
                                }
                            }
                        }
                    }
                    execute("DROP TABLE trades");
                    execute("DROP TABLE quotes");
                }
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterInitFailureReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)");
            execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, tag VARCHAR, price DOUBLE) TIMESTAMP(ts)");
            execute("INSERT INTO trades VALUES ('2000-01-01T00:00:02Z', 'X')");
            execute("INSERT INTO quotes VALUES ('2000-01-01T00:00:00Z', 'X', 'pass', 10.0), ('2000-01-01T00:00:01Z', 'X', 'reject', 999.0)");
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                for (boolean hasMultipleSlaves : new boolean[]{false, true}) {
                    for (boolean hasGroupKeys : new boolean[]{false, true}) {
                        final String query = "SELECT " + (hasGroupKeys ? "h.offset, " : "") + "avg(q.price) FROM trades t "
                                + "HORIZON JOIN quotes q ON (q.tag ~ $1) "
                                + (hasMultipleSlaves ? "HORIZON JOIN (quotes WHERE tag ~ $1) r " : "")
                                + "LIST (0s) AS h";
                        final String header = hasGroupKeys ? "offset\tavg\n0\t" : "avg\n";
                        final ObjList<BindVarTuple> cases = new ObjList<>();
                        cases.add(BindVarTuple.ok("initial match", header + "10.0\n", b -> b.setStr(0, "^pass$")));
                        cases.add(BindVarTuple.fails("invalid regex at init", "Unclosed character class", b -> b.setStr(0, "[")));
                        cases.add(BindVarTuple.ok("reopen after failed init", header + "999.0\n", b -> b.setStr(0, "^reject$")));
                        assertQuery(query).inferRandomAccess().expectSize().assertBinds(cases);
                    }
                }
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterKeyMissAcrossMasterFrames() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16 * 1024 * 1024L);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 16);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
            setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 16);
            setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 16);
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            executeWithPool(pool, (engine, _, context) -> {
                // Every 'B' quote fails the filter, so 'B' trades never match in any master frame.
                engine.execute("""
                        CREATE TABLE trades AS (
                            SELECT timestamp_sequence('2000-01-01T00:00:01Z'::TIMESTAMP, 1_000_000) ts,
                                   (CASE WHEN x % 2 = 1 THEN 'A' ELSE 'B' END)::SYMBOL sym
                            FROM long_sequence(256)
                        ) TIMESTAMP(ts)
                        """, context);
                engine.execute("""
                        CREATE TABLE quotes AS (
                            SELECT timestamp_sequence('2000-01-01T00:00:00.5Z'::TIMESTAMP, 500_000) ts,
                                   (CASE WHEN x % 2 = 1 THEN 'A' ELSE 'B' END)::SYMBOL sym,
                                   (CASE WHEN x % 2 = 1 THEN 'X' ELSE 'Y' END)::SYMBOL venue,
                                   x::DOUBLE price
                            FROM long_sequence(512)
                        ) TIMESTAMP(ts)
                        """, context);
                randomiseCompositePartitions(engine, context);
                for (boolean isParallel : new boolean[]{false, true}) {
                    context.setParallelHorizonJoinEnabled(isParallel);
                    for (boolean hasMultipleSlaves : new boolean[]{false, true}) {
                        for (boolean hasGroupKeys : new boolean[]{false, true}) {
                            final String query = "SELECT " + (hasGroupKeys ? "h.offset, " : "") + "count(q.price) c, sum(q.price) s FROM trades t "
                                    + "HORIZON JOIN quotes q ON (t.sym = q.sym AND q.venue = 'X') "
                                    + (hasMultipleSlaves ? "HORIZON JOIN quotes r ON (t.sym = r.sym AND r.venue = 'X') " : "")
                                    + "LIST (0s) AS h";
                            try (RecordCursorFactory factory = engine.select(query, context)) {
                                if (!isBatchEngine()) {
                                    // LEGACY verifies exact serial/async HorizonJoin*RecordCursorFactory subclass name.
                                    Assert.assertEquals((isParallel ? "Async" : "") + (hasMultipleSlaves ? "Multi" : "")
                                                    + "HorizonJoin" + (hasGroupKeys ? "" : "NotKeyed") + "RecordCursorFactory",
                                            factory.getBaseFactory().getClass().getSimpleName());
                                }
                                for (int i = 0; i < 2; i++) {
                                    final MemoryTracker tracker;
                                    try (RecordCursor cursor = factory.getCursor(context)) {
                                        tracker = context.getMemoryTracker();
                                        Assert.assertNotNull(tracker);
                                        Assert.assertTrue(cursor.hasNext());
                                        Assert.assertEquals(128, cursor.getRecord().getLong(hasGroupKeys ? 1 : 0));
                                        Assert.assertFalse(cursor.hasNext());
                                    }
                                    Assert.assertEquals(query, 0, tracker.getUsed());
                                }
                                new QueryAssertion(engine, factory).withContext(context).inferRandomAccess().expectSize()
                                        .returns(hasGroupKeys ? "offset\tc\ts\n0\t128\t32640.0\n" : "c\ts\n128\t32640.0\n");
                            }
                        }
                    }
                }
            });
        });
    }

    @Test
    public void testHorizonJoinRightFilterKeyMissThenMatch() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 16);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
            setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 16);
            setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 16);
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            executeWithPool(pool, (engine, _, context) -> {
                // 'B' quotes pass the filter only in the second half, so 'B' trades miss
                // in the early master frames and must match in the later ones, in a
                // later quotes partition than the recorded misses.
                engine.execute("""
                        CREATE TABLE trades AS (
                            SELECT timestamp_sequence('2000-01-01T00:01:00Z'::TIMESTAMP, 60_000_000) ts,
                                   (CASE WHEN x % 2 = 1 THEN 'A' ELSE 'B' END)::SYMBOL sym
                            FROM long_sequence(256)
                        ) TIMESTAMP(ts)
                        """, context);
                engine.execute("""
                        CREATE TABLE quotes AS (
                            SELECT timestamp_sequence('2000-01-01T00:00:30Z'::TIMESTAMP, 30_000_000) ts,
                                   (CASE WHEN x % 2 = 1 THEN 'A' ELSE 'B' END)::SYMBOL sym,
                                   (CASE WHEN x % 2 = 1 OR x > 256 THEN 'X' ELSE 'Y' END)::SYMBOL venue,
                                   x::DOUBLE price
                            FROM long_sequence(512)
                        ) TIMESTAMP(ts) PARTITION BY HOUR
                        """, context);
                randomiseCompositePartitions(engine, context);
                for (boolean isParallel : new boolean[]{false, true}) {
                    context.setParallelHorizonJoinEnabled(isParallel);
                    for (boolean hasMultipleSlaves : new boolean[]{false, true}) {
                        for (boolean hasGroupKeys : new boolean[]{false, true}) {
                            final String values = "count(q.price) c, sum(q.price) s" + (hasMultipleSlaves ? ", sum(r.price) rs" : "");
                            final String query = "SELECT " + (hasGroupKeys ? "t.sym, " : "") + values + " FROM trades t "
                                    + "HORIZON JOIN quotes q ON (t.sym = q.sym AND q.venue = 'X') "
                                    + (hasMultipleSlaves ? "HORIZON JOIN quotes r ON (t.sym = r.sym AND r.venue = 'X') " : "")
                                    + "LIST (0s) AS h" + (hasGroupKeys ? " ORDER BY sym" : "");
                            final String reference = "SELECT " + (hasGroupKeys ? "t.sym, " : "") + values + " FROM trades t "
                                    + "ASOF JOIN (quotes WHERE venue = 'X') q ON (t.sym = q.sym) "
                                    + (hasMultipleSlaves ? "ASOF JOIN (quotes WHERE venue = 'X') r ON (t.sym = r.sym) " : "")
                                    + (hasGroupKeys ? "ORDER BY sym" : "");
                            final String expected = hasGroupKeys
                                    ? (hasMultipleSlaves
                                       ? "sym\tc\ts\trs\nA\t128\t32640.0\t32640.0\nB\t64\t24704.0\t24704.0\n"
                                       : "sym\tc\ts\nA\t128\t32640.0\nB\t64\t24704.0\n")
                                    : (hasMultipleSlaves ? "c\ts\trs\n192\t57344.0\t57344.0\n" : "c\ts\n192\t57344.0\n");
                            final StringSink referenceSink = new StringSink();
                            engine.print(reference, referenceSink, context);
                            TestUtils.assertEquals(expected, referenceSink);
                            assertQuery(query).withEngine(engine).withContext(context).noLeakCheck()
                                    .inferRandomAccess().expectSize().withPlanContaining((isParallel ? "Async " : "")
                                            + (hasMultipleSlaves ? "Multi " : "") + "Horizon Join", "slave filter")
                                    .withBatchPlanContaining("Horizon Join", "filter: q.venue = 'X'")
                                    .returns(expected);
                        }
                    }
                }
            });
        });
    }

    @Test
    public void testHorizonJoinRightFilterNullProjection() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)");
            execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)");
            execute("INSERT INTO trades VALUES (20, 'A'), (40, 'B')");
            execute("INSERT INTO quotes VALUES (10, 'A', 1), (30, 'B', 2)");
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                final String query = "SELECT count() c, count(q.sym) matches, sum(q.price) FROM trades t HORIZON JOIN "
                        + "(SELECT a.ts, a.sym, first(b.price) price FROM (quotes WHERE price > 0) a "
                        + "WINDOW JOIN quotes b ON (1=0) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW) q "
                        + "ON (t.sym = q.sym) LIST (0s) AS h";
                if (!isBatchEngine()) {
                    // LEGACY rejects non-table HORIZON JOIN right-hand sides; BATCH supports arbitrary timestamped subqueries.
                    assertQuery(query).fails(query.indexOf("HORIZON"), "right-hand side of HORIZON JOIN can only be a table with an optional filter");
                } else {
                    // The batch engine reads any right-hand side. Each trade finds its quote, whose price is NULL as the
                    // window of the WINDOW JOIN is empty.
                    assertQuery(query).noRandomAccess().expectSize().returns("""
                            c\tmatches\tsum
                            2\t2\tnull
                            """);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterProjectionHiddenColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, side SYMBOL) TIMESTAMP(ts)");
            execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, side SYMBOL, \"offset\" LONG, price DOUBLE) TIMESTAMP(ts)");
            execute("INSERT INTO trades VALUES ('2000-01-01T00:00:02Z', 'X', 'buy')");
            execute("""
                    INSERT INTO quotes VALUES
                        ('2000-01-01T00:00:00Z', 'X', 'bid', 7, 10.0),
                        ('2000-01-01T00:00:01Z', 'X', 'ask', 7, 999.0)
                    """);
            // The subquery projects away quotes.side and quotes.offset, so they must not
            // shadow the unqualified trades.side and h.offset, nor resolve through the alias.
            final String slave = "HORIZON JOIN (SELECT ts, sym, price FROM quotes WHERE side = 'bid' AND \"offset\" = 7) ";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                for (boolean hasMultipleSlaves : new boolean[]{false, true}) {
                    final String from = " FROM trades t " + slave + "q ON (t.sym = q.sym) "
                            + (hasMultipleSlaves ? slave + "r ON (t.sym = r.sym) " : "") + "LIST (0s) AS h";
                    assertQuery("SELECT side, offset, avg(q.price) avg_q" + (hasMultipleSlaves ? ", avg(r.price) avg_r" : "") + from)
                            .inferRandomAccess().expectSize()
                            .withPlanContaining((isParallel ? "Async " : "") + (hasMultipleSlaves ? "Multi " : "") + "Horizon Join", "slave filter")
                            .withBatchPlanContaining("Horizon Join", "filter: side = 'bid' AND offset = 7")
                            .returns("side\toffset\tavg_q" + (hasMultipleSlaves ? "\tavg_r" : "") + "\nbuy\t0\t10.0" + (hasMultipleSlaves ? "\t10.0" : "") + "\n");
                    assertQuery("SELECT q.side, avg(q.price)" + from).fails(7, "Invalid column: q.side");
                }
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterProjectionTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE quotes (ts TIMESTAMP, ts2 TIMESTAMP, price DOUBLE, tag VARCHAR) TIMESTAMP(ts)");
            execute("INSERT INTO trades VALUES (15)");
            execute("INSERT INTO quotes VALUES (0, 10, 10, 'pass'), (1, 20, 999, 'pass')");
            final String query = "SELECT avg(q.price), count(q.ts), max(q.ts2) FROM trades t HORIZON JOIN "
                    + "((SELECT ts, ts2, price FROM quotes WHERE tag = 'pass') TIMESTAMP(ts2)) q LIST (0s) AS h";
            final ObjList<String> projections = new ObjList<>("ts, ts2, price", "price, ts2, ts");
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                if (!isBatchEngine()) {
                    // LEGACY rejects non-table HORIZON JOIN right-hand sides; BATCH supports arbitrary timestamped subqueries.
                    assertQuery(query).fails(query.indexOf("HORIZON"), "right-hand side of HORIZON JOIN can only be a table with an optional filter");
                } else {
                    // The batch engine sorts the quotes by ts2, so the trade at 15 reads the quote at 10.
                    assertQuery(query).noRandomAccess().expectSize().returns("""
                            avg\tcount\tmax
                            10.0\t1\t1970-01-01T00:00:00.000010Z
                            """);
                }
                for (int i = 0; i < projections.size(); i++) {
                    assertQuery("SELECT avg(q.price) avg_price, count(q.ts) quote_count, max(q.ts2) quote_ts2 "
                            + "FROM trades t HORIZON JOIN ((SELECT " + projections.getQuick(i)
                            + " FROM quotes WHERE tag = 'pass') TIMESTAMP(ts)) q LIST (0s) AS h")
                            .inferRandomAccess().expectSize().returns("""
                                    avg_price\tquote_count\tquote_ts2
                                    999.0\t1\t1970-01-01T00:00:00.000020Z
                                    """);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterRejectedExpressions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts)");
            execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)");
            final ObjList<String> predicateValues = new ObjList<>("t.qty > 0", "t.qty > q.price", "q.price > t.qty", "h.offset > 0");
            for (int predicateIndex = 0; predicateIndex < predicateValues.size(); predicateIndex++) {
                final String predicate = predicateValues.getQuick(predicateIndex);
                for (int slave = 0; slave < 3; slave++) {
                    final String query = "SELECT avg(q.price) FROM trades t "
                            + (slave == 2 ? "HORIZON JOIN quotes r ON (t.sym = r.sym) " : "")
                            + "HORIZON JOIN quotes q ON (t.sym = q.sym AND " + predicate + ") "
                            + (slave == 1 ? "HORIZON JOIN quotes r ON (t.sym = r.sym) " : "")
                            + "LIST (0s) AS h";
                    assertQuery(query).fails(query.indexOf('>'), "unsupported HORIZON join expression");
                }
            }
            final String otherSlavePredicate = "SELECT avg(q.price) FROM trades t HORIZON JOIN quotes r ON (t.sym = r.sym) "
                    + "HORIZON JOIN quotes q ON (t.sym = q.sym AND r.price > 0) LIST (0s) AS h";
            assertQuery(otherSlavePredicate).fails(otherSlavePredicate.indexOf('>'), "unsupported HORIZON join expression");
            final String inSubquery = "SELECT avg(q.price) FROM trades t HORIZON JOIN quotes q "
                    + "ON (q.sym IN (SELECT sym FROM trades)) LIST (0s) AS h";
            assertQuery(inSubquery).fails(inSubquery.indexOf("SELECT sym"), "query is not allowed here");
            execute("INSERT INTO trades VALUES (20, 'A', 1), (40, 'A', 1)");
            execute("INSERT INTO quotes VALUES (5, 'A', -1), (10, 'A', 1), (30, 'A', 2)");
            // a computed column and a LIMIT keep the right-hand side of legacy from reading time frames; a projection
            // that only renames columns does not, see testHorizonJoinRightFilterRenamedColumns. The batch engine joins
            // the rows of any side, prices 1 and 2 doubled, and price 1 for both trades.
            final ObjList<String> rhsValues = new ObjList<>(
                    "(SELECT ts, sym, price * 2 AS p FROM quotes WHERE price > 0)",
                    "(SELECT ts, sym, price AS p FROM quotes WHERE price > 0 LIMIT 1)");
            final ObjList<String> averages = new ObjList<>("3.0", "1.0");
            for (int rhsIndex = 0; rhsIndex < rhsValues.size(); rhsIndex++) {
                final String rhs = rhsValues.getQuick(rhsIndex);
                final String query = "SELECT avg(q.p) FROM trades t HORIZON JOIN " + rhs + " q LIST (0s) AS h";
                if (!isBatchEngine()) {
                    // LEGACY rejects non-table HORIZON JOIN right-hand sides; BATCH supports arbitrary timestamped subqueries.
                    assertQuery(query).fails(query.indexOf("HORIZON"), "right-hand side of HORIZON JOIN can only be a table with an optional filter");
                } else {
                    assertQuery(query).noRandomAccess().expectSize()
                            .returns("avg\n" + averages.getQuick(rhsIndex) + "\n");
                }
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterRenamedColumns() throws Exception {
        // A right-hand sub-query that renames columns: the right-hand filter, whether two keys imply it,
        // ON holds it or the sub-query's WHERE does, filters the table under the projection, and the
        // join reads the table's columns under their projected names. Each query runs on the serial and
        // on the parallel factory. Rows checked with DuckDB.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (id INT, s SYMBOL, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (a SYMBOL, b SYMBOL, v VARCHAR, price DOUBLE, venue SYMBOL, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO prices VALUES
                        ('A', 'B', 'B', 1.0, 'X', '1970-01-01T00:00:00.000001Z'),
                        ('B', 'A', 'A', 2.0, 'Y', '1970-01-01T00:00:00.000002Z'),
                        ('A', 'A', 'A', 3.0, 'X', '1970-01-01T00:00:00.000003Z'),
                        ('B', 'B', 'B', 0.5, 'Y', '1970-01-01T00:00:00.000004Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                        (1, 'A', '1970-01-01T00:00:00.000010Z'),
                        (2, 'B', '1970-01-01T00:00:00.000020Z')
                    """);
            final String[][] cases = {
                    // keys on two renamed columns imply a = b
                    {"(SELECT a AS x, b AS y, price, ts FROM prices) p ON (t.s = p.x AND t.s = p.y)", "slave filter: a=b", "1\t3.0\n2\t0.5\n"},
                    {"(SELECT a AS x, v AS y, price, ts FROM prices) p ON (t.s = p.x AND t.s = p.y)", "slave filter: a=v", "1\t3.0\n2\t0.5\n"},
                    // ON holds the right-hand filter
                    {"(SELECT a AS x, b AS y, price, ts FROM prices) p ON (t.s = p.x AND p.price > 1)", "slave filter: 1<price", "1\t3.0\n2\t2.0\n"},
                    // the sub-query's WHERE holds the filter, also on a column the projection drops
                    {"(SELECT a AS x, b AS y, price, ts FROM prices WHERE a = b) p ON (t.s = p.x)", "slave filter: a=b", "1\t3.0\n2\t0.5\n"},
                    {"(SELECT a AS x, price, ts FROM prices WHERE venue = 'X') p ON (t.s = p.x)", "slave filter: venue='X'", "1\t3.0\n2\tnull\n"},
                    // swapped names, and a dropped column whose name a projected column takes
                    {"(SELECT a AS b, b AS a, price, ts FROM prices) p ON (t.s = p.a AND p.price > 1)", "slave filter: 1<price", "1\t3.0\n2\tnull\n"},
                    {"(SELECT a AS b, price, ts FROM prices WHERE b = 'A') p ON (t.s = p.b)", "slave filter: b='A'", "1\t3.0\n2\t2.0\n"},
                    // stacked projections, and a renamed designated timestamp
                    {"(SELECT x, y, price, ts FROM (SELECT a AS x, b AS y, price, ts FROM prices)) p ON (t.s = p.x AND t.s = p.y)", "slave filter: a=b", "1\t3.0\n2\t0.5\n"},
                    {"(SELECT x AS z, price, ts FROM (SELECT a AS x, b AS y, price, ts FROM prices WHERE a = b)) p ON (t.s = p.z)", "slave filter: a=b", "1\t3.0\n2\t0.5\n"},
                    {"(SELECT a AS x, price, ts AS pts FROM prices) p ON (t.s = p.x AND p.price > 1)", "slave filter: 1<price", "1\t3.0\n2\t2.0\n"},
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                final String horizonJoin = (isParallel ? "Async " : "") + "Horizon Join";
                final String multiHorizonJoin = (isParallel ? "Async " : "") + "Multi Horizon Join";
                for (String[] c : cases) {
                    assertQuery("SELECT t.id, avg(p.price) FROM trades AS t HORIZON JOIN " + c[0] + " RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id")
                            .noLeakCheck()
                            .expectSize()
                            .withPlanContaining(horizonJoin, c[1])
                            .withBatchPlanContaining("Horizon Join", "filter:")
                            .returns("id\tavg\n" + c[2]);
                }
                assertQuery("WITH q AS (SELECT a AS x, b AS y, price, ts FROM prices) " +
                        "SELECT t.id, avg(p.price) FROM trades AS t HORIZON JOIN q AS p ON (t.s = p.x AND t.s = p.y) " +
                        "RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining(horizonJoin, "slave filter: a=b")
                        .withBatchPlanContaining("Horizon Join", "filter: a = b")
                        .returns("id\tavg\n1\t3.0\n2\t0.5\n");
                assertQuery("SELECT t.id, avg(p.px) FROM trades AS t HORIZON JOIN (SELECT a, b, price AS px, ts FROM prices) AS p " +
                        "ON (t.s = p.a AND t.s = p.b) RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining(horizonJoin, "slave filter: a=b")
                        .withBatchPlanContaining("Horizon Join", "filter: a = b")
                        .returns("id\tavg\n1\t3.0\n2\t0.5\n");
                // a projected column takes the name of the dropped column b, and price takes b#2, the name
                // that renameHorizonSlaveColumns() tries first for b, at index 2 of the peeled slave's
                // columns price, a, b, ts
                assertQuery("SELECT t.id, avg(p.\"b#2\") FROM trades AS t HORIZON JOIN (SELECT a AS b, price AS \"b#2\", ts FROM prices WHERE b = 'A') AS p " +
                        "ON (t.s = p.b) RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining(horizonJoin, "slave filter: b='A'")
                        .withBatchPlanContaining("Horizon Join", "filter: b = 'A'")
                        .returns("id\tavg\n1\t3.0\n2\t2.0\n");
                assertQuery("SELECT t.id, avg(p.price), avg(q.price) FROM trades AS t " +
                        "HORIZON JOIN (SELECT a AS x, b AS y, price, ts FROM prices) AS p ON (t.s = p.x AND t.s = p.y) " +
                        "HORIZON JOIN (SELECT a AS z, price, ts FROM prices WHERE b = 'A') AS q ON (t.s = q.z) " +
                        "LIST (0) AS h ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining(multiHorizonJoin, "slave filter: a=b", "slave filter: b='A'")
                        .withBatchPlanContaining("Horizon Join", "filter: a = b", "filter: b = 'A'")
                        .returns("id\tavg\tavg1\n1\t3.0\t3.0\n2\t0.5\t2.0\n");
                // a slave that renames columns after one that renames none: each slave reads its own metadata
                assertQuery("SELECT t.id, avg(q.price), avg(p.price) FROM trades AS t " +
                        "HORIZON JOIN (prices WHERE b = 'A') AS q ON (t.s = q.a) " +
                        "HORIZON JOIN (SELECT a AS x, b AS y, price, ts FROM prices) AS p ON (t.s = p.x AND t.s = p.y) " +
                        "LIST (0) AS h ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining(multiHorizonJoin, "slave filter: b='A'", "slave filter: a=b")
                        .withBatchPlanContaining("Horizon Join", "filter: b = 'A'", "filter: a = b")
                        .returns("id\tavg\tavg1\n1\t3.0\t3.0\n2\t2.0\t0.5\n");
                // one base column under two names, see testHorizonJoinRightSubQueryDuplicatedColumns()
                assertQuery("SELECT t.id, avg(p.price), count(p.y) FROM trades AS t HORIZON JOIN (SELECT a AS x, a AS y, price, ts FROM prices WHERE b = 'A') AS p " +
                        "ON (t.s = p.x) RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining(horizonJoin, "slave filter: b='A'")
                        .withBatchPlanContaining("Horizon Join", "filter: b = 'A'")
                        .returns("id\tavg\tcount\n1\t3.0\t1\n2\t2.0\t1\n");
                // a column that the projection drops stays unreadable by name
                final String sql = "SELECT t.id, avg(p.price) FROM trades AS t HORIZON JOIN (SELECT a AS x, price, ts FROM prices WHERE venue = 'X') AS p " +
                        "ON (t.s = p.x AND p.venue = 'X') RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id";
                assertQuery(sql)
                        .noLeakCheck()
                        .fails(sql.indexOf("p.venue"), "Invalid column: p.venue");
            }
        });
    }

    @Test
    public void testHorizonJoinRightSubQueryDuplicatedColumns() throws Exception {
        // A right-hand sub-query that exposes one column under several names: the key column, a value column, a
        // SYMBOL the query reads as text, and the designated timestamp; and a left-hand one that exposes its key
        // column twice. The join reads the prices table itself, where the names are one column that two keys of
        // different encodings share. The reference is the same query over a table that holds the rows of the
        // sub-query.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (id INT, s SYMBOL, v VARCHAR, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (a SYMBOL, b SYMBOL, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO prices VALUES
                        ('A', 'B', 1.0, '1970-01-01T00:00:00.000001Z'),
                        ('B', 'A', 2.0, '1970-01-01T00:00:00.000002Z'),
                        ('A', 'A', 3.0, '1970-01-01T00:00:00.000003Z'),
                        (NULL, 'B', NULL, '1970-01-01T00:00:00.000004Z'),
                        ('B', 'B', 0.5, '1970-01-01T00:00:00.000025Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                        (1, 'A', 'A', '1970-01-01T00:00:00.000010Z'),
                        (2, 'B', 'B', '1970-01-01T00:00:00.000020Z'),
                        (3, NULL, NULL, '1970-01-01T00:00:00.000030Z'),
                        (4, 'C', 'C', '1970-01-01T00:00:00.000040Z'),
                        (5, 'B', 'A', '1970-01-01T00:00:00.000050Z')
                    """);
            final String[] projections = {
                    "a AS x, a AS y, b, price, price AS px, ts",
                    "a AS x, b, a AS y, price AS px, price, ts, ts AS ts2",
                    "price, a AS y, a AS x, b, price AS px, ts AS ts2, ts"
            };
            final String[] keys = {
                    "t.s = p.x",
                    "t.s = p.y",
                    "t.s = p.x AND t.s = p.y",
                    "t.s = p.x AND t.v = p.y",
                    "t.v = p.x AND t.s = p.y",
                    "t.s = p.x AND t.s = p.b",
                    "t.s = p.x AND t.s = p.b AND t.v = p.y",
                    "t.s = p.x AND t.s2 = p.y",
                    "t.s = p.x AND t.s2 = p.b",
                    "t.s2 = p.y AND t.v = p.x"
            };
            final String[] selects = {
                    "SELECT t.id, avg(p.price) a1, sum(p.px) a2, first(p.x) f1, first(p.y) f2, count() c",
                    "SELECT avg(p.price) a1, sum(p.px) a2, first(p.y) f2, count(p.x) c",
                    "SELECT t.id, p.x, p.y, p.px, p.price, p.ts"
            };
            for (String projection : projections) {
                execute("DROP TABLE IF EXISTS ref");
                execute("CREATE TABLE ref AS (SELECT " + projection + " FROM prices) TIMESTAMP(ts)");
                for (String key : keys) {
                    for (String select : selects) {
                        for (String filter : new String[]{"", " WHERE price > 0.75"}) {
                            final String on = " p ON (" + key + ") LIST (0) AS h" + (select.contains("t.id") ? " ORDER BY t.id" : "");
                            final String reference = select + " FROM (SELECT id, s, v, s AS s2, ts FROM trades) t HORIZON JOIN (ref" + filter + ")" + on;
                            final String query = select + " FROM (SELECT id, s, v, s AS s2, ts FROM trades) t HORIZON JOIN (SELECT " + projection + " FROM prices" + filter + ")" + on;
                            for (boolean isParallel : new boolean[]{false, true}) {
                                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                                assertSqlCursors(reference, query);
                            }
                        }
                    }
                }
            }
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery("SELECT t.id, p.x, p.y, p.px, p.price FROM trades t HORIZON JOIN (SELECT a AS x, a AS y, price, price AS px, ts FROM prices) p "
                        + "ON (t.s = p.x AND t.s = p.y) LIST (0) AS h ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("Horizon Join Projection")
                        .withPlanNotContaining("slave filter", "keyCheck")
                        .withBatchPlanContaining("Horizon Join", "condition: t.s = p.x AND t.s = p.x")
                        .withBatchPlanNotContaining("filter:")
                        .returns("""
                                id\tx\ty\tpx\tprice
                                1\tA\tA\t3.0\t3.0
                                2\tB\tB\t2.0\t2.0
                                3\t\t\tnull\tnull
                                4\t\t\tnull\tnull
                                5\tB\tB\t0.5\t0.5
                                """);
                assertQuery("SELECT t.id, p.x, p.y FROM trades t HORIZON JOIN (SELECT a AS x, a AS y, ts FROM prices) p "
                        + "ON (t.s = p.x AND t.v = p.y) LIST (0) AS h ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("Horizon Join Projection", "keyCheck: s=v")
                        .withBatchPlanContaining("Horizon Join", "condition: t.s = p.x AND t.v = p.x")
                        .returns("""
                                id\tx\ty
                                1\tA\tA
                                2\tB\tB
                                3\t\t
                                4\t\t
                                5\t\t
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterShapes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)");
            execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, venue SYMBOL INDEX, price DOUBLE) TIMESTAMP(ts)");
            execute("INSERT INTO trades VALUES ('2000-01-01T00:00:02Z', 'X')");
            execute("""
                    INSERT INTO quotes VALUES
                        ('2000-01-01T00:00:00Z', 'X', 'A', 10.0),
                        ('2000-01-01T00:00:01Z', 'X', 'B', 999.0)
                    """);
            for (boolean isParallelFilter : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelFilterEnabled(isParallelFilter);
                for (boolean isParallelHorizon : new boolean[]{false, true}) {
                    sqlExecutionContext.setParallelHorizonJoinEnabled(isParallelHorizon);
                    final ObjList<String> rhsValues = new ObjList<>(
                            "quotes q ON (t.sym = q.sym AND q.venue = 'A')",
                            "(quotes WHERE venue = 'A') q ON (t.sym = q.sym)",
                            "(quotes WHERE price < 50) q ON (t.sym = q.sym AND q.venue = 'A')",
                            "quotes q ON (q.venue IN ('A'))",
                            "(quotes WHERE venue ~ '^A$') q");
                    for (int rhsIndex = 0; rhsIndex < rhsValues.size(); rhsIndex++) {
                        final String rhs = rhsValues.getQuick(rhsIndex);
                        assertQuery("SELECT avg(q.price) FROM trades t HORIZON JOIN " + rhs + " LIST (0s) AS h")
                                .inferRandomAccess()
                                .expectSize()
                                .withPlanContaining(isParallelHorizon ? "Async Horizon Join" : "Horizon Join", "slave filter")
                                .withBatchPlanContaining("Horizon Join", "filter:")
                                .returns("avg\n10.0\n");
                    }
                    final ObjList<String> predicateValues = new ObjList<>("false", "1 = 0", "venue = 'ZZZ'", "price > 1000");
                    for (int predicateIndex = 0; predicateIndex < predicateValues.size(); predicateIndex++) {
                        final String predicate = predicateValues.getQuick(predicateIndex);
                        assertQuery("SELECT count(q.price), avg(q.price) FROM trades t HORIZON JOIN (quotes WHERE "
                                + predicate + ") q LIST (0s) AS h")
                                .inferRandomAccess()
                                .expectSize()
                                .returns("count\tavg\n0\tnull\n");
                    }
                    final ObjList<String> constantOnValues = new ObjList<>("t.sym = q.sym AND true", "t.sym = q.sym AND 1 = 1", "1 = 1",
                            "t.sym = q.sym AND false", "t.sym = q.sym AND 1 = 0", "1 = 0");
                    for (int onIndex = 0; onIndex < constantOnValues.size(); onIndex++) {
                        final boolean isTrue = onIndex < 3;
                        final QueryAssertion assertion = assertQuery("SELECT count(q.price), avg(q.price) FROM trades t HORIZON JOIN quotes q ON ("
                                + constantOnValues.getQuick(onIndex) + ") LIST (0s) AS h")
                                .inferRandomAccess()
                                .expectSize();
                        if (isTrue) {
                            assertion.withPlanNotContaining("slave filter")
                                    .withBatchPlanContaining("Horizon Join")
                                    .withBatchPlanNotContaining("filter:")
                                    .returns("count\tavg\n1\t999.0\n");
                        } else {
                            assertion.withPlanContaining("slave filter: false")
                                    .withBatchPlanContaining("Horizon Join", "Empty Scan")
                                    .returns("count\tavg\n0\tnull\n");
                        }
                    }
                    final ObjList<BindVarTuple> boolCases = new ObjList<>();
                    boolCases.add(BindVarTuple.ok("false", "count\tavg\n0\tnull\n", b -> b.setBoolean(0, false)));
                    boolCases.add(BindVarTuple.ok("true", "count\tavg\n1\t999.0\n", b -> b.setBoolean(0, true)));
                    boolCases.add(BindVarTuple.ok("false again", "count\tavg\n0\tnull\n", b -> b.setBoolean(0, false)));
                    assertQuery("SELECT count(q.price), avg(q.price) FROM trades t HORIZON JOIN quotes q ON (t.sym = q.sym AND $1) LIST (0s) AS h")
                            .inferRandomAccess()
                            .expectSize()
                            .assertBinds(boolCases);
                    // A constant predicate filters only the right-hand table whose ON clause holds it.
                    assertQuery("SELECT count(q.price), avg(r.price) FROM trades t HORIZON JOIN quotes q ON (t.sym = q.sym AND 1 = 0) "
                            + "HORIZON JOIN quotes r ON (t.sym = r.sym AND 1 = 1) LIST (0s) AS h")
                            .inferRandomAccess()
                            .expectSize()
                            .returns("count\tavg\n0\t999.0\n");
                }
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterSparseParallelDifferential() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 16);
            setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 16);
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_ABSOLUTE_THRESHOLD, 1);
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_MIN_GAP, 0);
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            executeWithPool(pool, (engine, _, context) -> {
                engine.execute("CREATE TABLE trades AS (SELECT (x % 3)::SYMBOL sym, "
                        + "timestamp_sequence('2000-01-01'::TIMESTAMP, 21_600_000_000L) ts "
                        + "FROM long_sequence(512)) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("CREATE TABLE quotes AS (SELECT (x % 3)::SYMBOL sym, x::DOUBLE price, "
                        + "CASE WHEN x <= 3 THEN 'pass' ELSE 'reject' END::VARCHAR tag, "
                        + "timestamp_sequence('2000-01-01'::TIMESTAMP, 3_600_000_000L) ts "
                        + "FROM long_sequence(4_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
                // The shifted copies below read trades, so its WAL must be applied first.
                randomiseCompositePartitions(engine, context);
                for (int offset = -1; offset <= 1; offset++) {
                    engine.execute("CREATE TABLE shifted" + (offset + 1) + " AS (SELECT sym, dateadd('h', "
                            + offset + ", ts) ts FROM trades) TIMESTAMP(ts)", context);
                }
                randomiseCompositePartitions(engine, context);
                for (boolean isParallel : new boolean[]{false, true}) {
                    context.setParallelHorizonJoinEnabled(isParallel);
                    for (boolean hasJoinKeys : new boolean[]{false, true}) {
                        for (boolean hasMultipleSlaves : new boolean[]{false, true}) {
                            for (boolean hasGroupKeys : new boolean[]{false, true}) {
                                for (boolean hasMatches : new boolean[]{false, true}) {
                                    final String predicate = hasMatches ? "tag ~ '^pass$'" : "tag ~ '^absent$'";
                                    final String slaves = " (quotes WHERE " + predicate + ") q"
                                            + (hasJoinKeys ? " ON (t.sym = q.sym)" : "");
                                    final String moreSlaves = hasMultipleSlaves
                                            ? " (quotes WHERE " + predicate + ") r" + (hasJoinKeys ? " ON (t.sym = r.sym)" : "") : "";
                                    final String values = "sum(q.price) a" + (hasMultipleSlaves ? ", sum(r.price) b" : "");
                                    final String query = "SELECT " + (hasGroupKeys ? "h.offset / 3_600_000_000L off, " : "") + values
                                            + " FROM trades t HORIZON JOIN" + slaves
                                            + (hasMultipleSlaves ? " HORIZON JOIN" + moreSlaves : "")
                                            + " RANGE FROM -1h TO 1h STEP 1h AS h" + (hasGroupKeys ? " ORDER BY off" : "");
                                    final StringBuilder reference = new StringBuilder();
                                    for (int offset = -1; offset <= 1; offset++) {
                                        if (offset > -1) {
                                            reference.append(" UNION ALL ");
                                        }
                                        reference.append("SELECT ").append(offset).append("L off, ").append(values)
                                                .append(" FROM shifted").append(offset + 1).append(" t ASOF JOIN").append(slaves)
                                                .append(hasMultipleSlaves ? " ASOF JOIN" + moreSlaves : "");
                                    }
                                    final StringSink expected = new StringSink();
                                    final String referenceQuery = hasGroupKeys ? reference + " ORDER BY off"
                                            : "SELECT sum(a) a" + (hasMultipleSlaves ? ", sum(b) b" : "") + " FROM (" + reference + ")";
                                    engine.print(referenceQuery, expected, context);
                                    assertQuery(query).withEngine(engine).withContext(context).noLeakCheck()
                                            .inferRandomAccess().expectSize().withPlanContaining((isParallel ? "Async " : "")
                                                    + (hasMultipleSlaves ? "Multi " : "") + "Horizon Join", "slave filter")
                                            .withBatchPlanContaining("Horizon Join", "filter: tag ~")
                                            .returns(expected);
                                }
                            }
                        }
                    }
                }
            });
        });
    }

    @Test
    public void testHorizonJoinRightFilterSubqueryIntervalAndFallback() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, label VARCHAR) TIMESTAMP(ts)");
            execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, venue SYMBOL INDEX, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE allowed (venue SYMBOL INDEX)");
            execute("INSERT INTO allowed VALUES ('A'), ('C')");
            execute("INSERT INTO trades VALUES ('2000-01-03T00:00:02Z', 'X', 'label')");
            execute("""
                    INSERT INTO quotes VALUES
                        ('2000-01-01T00:00:00Z', 'X', 'A', 1.0),
                        ('2000-01-02T00:00:00Z', 'X', 'A', 10.0),
                        ('2000-01-03T00:00:00Z', 'X', 'A', 50.0),
                        ('2000-01-03T00:00:01Z', 'X', 'B', 999.0)
                    """);
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery("""
                        SELECT avg(q.price) FROM trades t
                        HORIZON JOIN (quotes WHERE ts IN '2000-01-02' AND venue = 'A') q
                        LIST (-1s, 0s, 1s) AS h
                        """).noRandomAccess().expectSize()
                        .withPlanContaining("Interval forward scan", "slave filter")
                        .withBatchPlanContaining("Horizon Join", "Interval Scan", "filter: venue = 'A'")
                        .returns("avg\n10.0\n");
                assertQuery("""
                        SELECT count(), count(q.price), avg(q.price) FROM trades t
                        HORIZON JOIN (quotes WHERE ts IN '2000-01-02' AND ts IN '2000-01-03') q
                        LIST (0s) AS h
                        """).noRandomAccess().expectSize()
                        .withPlanContaining("slave filter: false")
                        .withBatchPlanContaining("Horizon Join", "Empty Scan")
                        .returns("count\tcount1\tavg\n1\t0\tnull\n");
                assertQuery("""
                        SELECT avg(q.price) FROM trades t
                        HORIZON JOIN (quotes WHERE venue IN (SELECT venue FROM allowed WHERE venue = 'A')) q
                        LIST (0s) AS h
                        """).noRandomAccess().expectSize().returns("avg\n50.0\n");
                assertQuery("""
                        SELECT avg(q.price) a, avg(r.price) b FROM trades t
                        HORIZON JOIN quotes q ON (q.venue = 'A')
                        HORIZON JOIN quotes r LIST (0s) AS h
                        """).noRandomAccess().expectSize().returns("a\tb\n50.0\t999.0\n");
                // count_distinct(VARCHAR) forces a serial aggregate after the slave filter is stolen.
                assertQuery("""
                        SELECT count_distinct(t.label), avg(q.price) FROM trades t
                        HORIZON JOIN quotes q ON (q.venue = 'A') LIST (0s) AS h
                        """).noRandomAccess().expectSize()
                        .withPlanContaining("Horizon Join").withPlanNotContaining("Async")
                        .withBatchPlanContaining("Horizon Join", "filter: q.venue = 'A'")
                        .returns("count_distinct\tavg\n1\t50.0\n");
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterWorkerCursorClose() throws Exception {
        Overrides.assumeLegacyEngine("tests legacy AsyncHorizonJoin per-worker Java filter cloning of non-thread-safe functions via TestWorkerCloneFunctionFactory; batch runs non-thread-safe host functions single-threaded");
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16 * 1024 * 1024L);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 16);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
            setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 16);
            setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 16);
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            executeWithPool(pool, (engine, _, context) -> {
                context.setParallelHorizonJoinEnabled(true);
                engine.execute("CREATE TABLE trades AS (SELECT timestamp_sequence('2000-01-01T00:00:02Z'::TIMESTAMP, 1) ts "
                        + "FROM long_sequence(256)) TIMESTAMP(ts)", context);
                engine.execute("CREATE TABLE quotes (ts TIMESTAMP, stamp STRING, price DOUBLE) TIMESTAMP(ts)", context);
                engine.execute("INSERT INTO quotes VALUES ('2000-01-01T00:00:00Z', '2000-01-01', 10.0), ('2000-01-01T00:00:01Z', '2000-01-02', 999.0)", context);
                randomiseCompositePartitions(engine, context);
                for (boolean hasMultipleSlaves : new boolean[]{false, true}) {
                    for (boolean hasGroupKeys : new boolean[]{false, true}) {
                        final String query = "SELECT " + (hasGroupKeys ? "h.offset, " : "") + "avg(q.price) FROM trades t "
                                + "HORIZON JOIN quotes q ON (test_worker_clone(q.stamp::SYMBOL = '2000-01-01'::TIMESTAMP, -q.price)) "
                                + (hasMultipleSlaves ? "HORIZON JOIN quotes r ON (test_worker_clone(r.stamp::SYMBOL = '2000-01-01'::TIMESTAMP, -r.price)) " : "")
                                + "LIST (0s) AS h";
                        TestWorkerCloneFunctionFactory.arm(-500);
                        try (RecordCursorFactory factory = engine.select(query, context)) {
                            Assert.assertEquals(hasMultipleSlaves ? 10 : 5, TestWorkerCloneFunctionFactory.created());
                            final MemoryTracker tracker;
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                tracker = context.getMemoryTracker();
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(10.0, cursor.getRecord().getDouble(hasGroupKeys ? 1 : 0), 0.0);
                                Assert.assertFalse(cursor.hasNext());
                            }
                            Assert.assertTrue(TestWorkerCloneFunctionFactory.workerEvaluations() > 0);
                            Assert.assertEquals(0, TestWorkerCloneFunctionFactory.mismatches());
                            Assert.assertEquals(0, tracker.getUsed());
                            new QueryAssertion(engine, factory).withContext(context).inferRandomAccess().expectSize()
                                    .returns(hasGroupKeys ? "offset\tavg\n0\t10.0\n" : "avg\n10.0\n");
                        } finally {
                            TestWorkerCloneFunctionFactory.disarm();
                        }
                    }
                }
            });
        });
    }

    @Test
    public void testHorizonJoinRightOnFilter() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE quotes (ts #TIMESTAMP, sym SYMBOL, venue SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("INSERT INTO trades VALUES ('2000-01-01T00:00:02Z', 'X')");
            execute("""
                    INSERT INTO quotes VALUES
                        ('2000-01-01T00:00:00Z', 'X', 'A', 10.0),
                        ('2000-01-01T00:00:01Z', 'X', 'B', 999.0)
                    """);
            assertQuery("""
                    SELECT h.offset, avg(q.price)
                    FROM trades t
                    HORIZON JOIN quotes q ON (t.sym = q.sym AND q.venue = 'A')
                    LIST (0s) AS h
                    GROUP BY h.offset
                    """)
                    .expectSize()
                    .returns("offset\tavg\n0\t10.0\n");
        });
    }

    @Test
    public void testHorizonJoinRightRedesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT x v, (x * 43_200_000_000)::TIMESTAMP ts, (x * 43_200_000_000 + 172_800_000_000)::TIMESTAMP ts2 FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS (SELECT x l, (x * 43_200_000_000 + 100_000_000_000)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s2 AS (SELECT v, ts, ts2 FROM s) TIMESTAMP(ts2) PARTITION BY DAY");
            final String sql = "SELECT h.offset, count(x.v) n FROM m HORIZON JOIN (s TIMESTAMP(ts2)) x LIST (0s, 12h) AS h";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                // the batch engine sorts s by ts2, and legacy joins its rows stored by ts2
                assertBatchSortsJoinSide(
                        sql,
                        sql.indexOf("HORIZON"),
                        "right-hand side of HORIZON JOIN can only be a table with an optional filter",
                        "SELECT h.offset, count(x.v) n FROM m HORIZON JOIN s2 x LIST (0s, 12h) AS h"
                );
            }
        });
    }

    @Test
    public void testHorizonJoinRuntimeConstantWhere() throws Exception {
        // A runtime-constant WHERE term (e.g. a bind variable behind a cast, as the query fuzzer's
        // bind-variant oracle produces) references no columns, so it becomes a join constant
        // filter. It must land on the master source rather than the
        // synthetic offset pseudo-table, which rejects any WHERE clause. The compile-time-constant
        // literal variant (true IS NOT NULL) folds away and never exercised this path; the
        // bind-variant did, and tripped "WHERE clause of HORIZON JOIN can only reference left-hand
        // side columns" on HEAD without the fix. With b0 set to true the term is a runtime no-op,
        // so the bind-variant must match the same query without it.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:00.000000Z', 'BX', 30),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20)
                            """
            );
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 100),
                                ('1970-01-01T00:00:01.000000Z', 'BX', 200),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 5)
                            """
            );

            bindVariableService.clear();
            bindVariableService.setBoolean("b0", true);

            // Keyed (GROUP BY) shape with both a runtime-constant term and a master-only predicate,
            // mirroring the fuzzer repro.
            String keyedBind = "SELECT t.sym AS s, h.offset / " + getSecondsDivisor() + " AS sec_offs, sum(p.price) AS a0 " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "WHERE (:b0::BOOLEAN IS NOT NULL AND t.qty > 10) " +
                    "GROUP BY s, sec_offs " +
                    "ORDER BY s, sec_offs";
            String keyedRef = "SELECT t.sym AS s, h.offset / " + getSecondsDivisor() + " AS sec_offs, sum(p.price) AS a0 " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "WHERE t.qty > 10 " +
                    "GROUP BY s, sec_offs " +
                    "ORDER BY s, sec_offs";
            assertSqlCursors(keyedRef, keyedBind);

            // Sanity check the reference output is non-empty, so the comparison above is meaningful.
            assertQuery(keyedRef)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tsec_offs\ta0
                            AX\t0\t20.0
                            AX\t1\t20.0
                            BX\t0\t30.0
                            BX\t1\t30.0
                            """);

            // Non-keyed shape exercises the implicit single-row aggregate path.
            String notKeyedBind = "SELECT sum(p.price) AS a0 " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "WHERE (:b0::BOOLEAN IS NOT NULL AND t.qty > 10)";
            String notKeyedRef = "SELECT sum(p.price) AS a0 " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "WHERE t.qty > 10";
            assertSqlCursors(notKeyedRef, notKeyedBind);

            // Sanity check the reference output is non-empty, so the comparison above is meaningful.
            assertQuery(notKeyedRef)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a0
                            50.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinSampleByNotAllowed() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0s, 1s) AS h " +
                    "SAMPLE BY 1s")
                    .noLeakCheck()
                    .fails(110, "SAMPLE BY cannot be used with HORIZON JOIN");
        });
    }

    @Test
    public void testHorizonJoinSlaveFilterBesideKeyFilter() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveKeyFilterTables();
            final String select = "SELECT m.ts, v FROM m HORIZON JOIN s ON (";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                for (String keys : new String[]{"m.x = s.a AND m.x = s.b AND ", "m.x = s.a AND m.x = s.l AND "}) {
                    assertQuery(select + keys + "NULL) LIST (0s) AS h ORDER BY 1, 2")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns("""
                                    ts\tv
                                    2024-01-01T00:00:02.000000Z\tnull
                                    2024-01-01T00:00:04.000000Z\tnull
                                    """);
                    assertQuery(select + keys + "s.v) LIST (0s) AS h").noLeakCheck()
                            .fails(select.length() + keys.length(), "expression type mismatch, expected: BOOLEAN, actual: DOUBLE");
                }
                assertQuery(select + "m.x = s.a AND NULL) LIST (0s) AS h").noLeakCheck()
                        .fails(select.length() + "m.x = s.a AND ".length(), "boolean expression expected");
                assertQuery(select + "m.x = s.a AND s.v) LIST (0s) AS h").noLeakCheck()
                        .fails(select.length() + "m.x = s.a AND ".length(), "boolean expression expected");
            }
        });
    }

    @Test
    public void testHorizonJoinSlaveKeyFilterUnderAnyAlias() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveKeyFilterTables();
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                for (String alias : new String[]{"s", "\"\"\"c\"\"\"", "\"c\"\"d\"", "\"c.d\"", "\"Select\""}) {
                    final String join = "SELECT m.ts, v FROM m HORIZON JOIN s " + alias + " ON (m.x = " + alias + ".a AND m.x = " + alias;
                    assertQuery(join + ".b) LIST (0s) AS h ORDER BY 1, 2")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns("""
                                    ts\tv
                                    2024-01-01T00:00:02.000000Z\t1.0
                                    2024-01-01T00:00:04.000000Z\tnull
                                    """);
                    assertQuery(join + ".l) LIST (0s) AS h ORDER BY 1, 2")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns("""
                                    ts\tv
                                    2024-01-01T00:00:02.000000Z\t1.0
                                    2024-01-01T00:00:04.000000Z\t2.0
                                    """);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinSlaveNoDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            execute("CREATE TABLE prices_nots (ts TIMESTAMP, sym SYMBOL, price DOUBLE)");

            assertQuery("SELECT avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices_nots AS p ON (t.sym = p.sym) " +
                    "LIST (0s) AS h")
                    .noLeakCheck()
                    .fails(37, "right side of time series join has no timestamp");
        });
    }

    @Test
    public void testHorizonJoinSlaveNoDesignatedTimestampDeclared() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT x v, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(10))");
            execute("CREATE TABLE sd AS (SELECT * FROM s) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE sn AS (SELECT x v, ((x - 6) * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(10))");
            execute("CREATE TABLE m AS (SELECT x l, (x * 3_600_000_000 + 1_800_000_000)::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE VIEW s_view AS (SELECT * FROM s TIMESTAMP(ts))");
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                for (String slave : new String[]{"sd", "(s TIMESTAMP(ts))", "(s TIMESTAMP(ts) WHERE v > 1)", "(SELECT * FROM s TIMESTAMP(ts))", "s_view"}) {
                    assertQuery("SELECT h.offset, count(x.v) n, sum(x.v) sv FROM m HORIZON JOIN " + slave + " x LIST (0s, 1h) AS h ORDER BY h.offset")
                            .noLeakCheck()
                            .expectSize()
                            .returns(slave.contains("WHERE") ? """
                                    offset\tn\tsv
                                    0\t4\t14
                                    3600000000\t5\t20
                                    """ : """
                                    offset\tn\tsv
                                    0\t5\t15
                                    3600000000\t5\t20
                                    """);
                }
                assertQuery("SELECT h.offset, count(x.v) n, sum(x.v) sv FROM m HORIZON JOIN (sn TIMESTAMP(ts)) x LIST (-3h, 0s) AS h ORDER BY h.offset")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                offset\tn\tsv
                                -10800000000\t5\t30
                                0\t5\t44
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinSlaveNoTimeFrameWithFilter() throws Exception {
        // Slave subquery doesn't support time frames, error after filter stealing — verifies no resource leak
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute("INSERT INTO trades VALUES ('2024-01-01T00:00:02Z', 'A', 1), ('2024-01-01T00:00:03Z', 'A', 0), ('2024-01-01T00:00:04Z', 'B', 2)");
            execute("INSERT INTO prices VALUES ('2024-01-01T00:00:01Z', 'A', 10), ('2024-01-01T00:00:01Z', 'B', 30), ('2024-01-01T00:00:05Z', 'A', 50)");
            final String query = "SELECT avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN %s AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "WHERE t.qty > 0";
            // the LIMIT keeps every price, so the batch engine, which joins any right-hand side, returns the join of the tables
            assertBatchSortsJoinSide(
                    query.formatted("(SELECT * FROM prices LIMIT 100)"),
                    37,
                    "right-hand side of HORIZON JOIN can only be a table with an optional filter",
                    query.formatted("prices")
            );
        });
    }

    @Test
    public void testHorizonJoinSlaveRowFilter() throws Exception {
        // HORIZON JOIN takes the row filter off its right-hand side, whether a sub-query or the
        // (table WHERE ...) form carries it, which keeps the time frame cursor it needs
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            for (String slave : new String[]{"(SELECT * FROM prices WHERE price > 1.5)", "(prices WHERE m = 3)"}) {
                assertQuery("SELECT t.id, avg(p.price) FROM trades AS t HORIZON JOIN " + slave + " AS p ON (t.k = p.k) " +
                        "RANGE FROM 0s TO 0s STEP 1s AS h " +
                        "ORDER BY t.id")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                id\tavg
                                1\tnull
                                2\t2.0
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinSmoke() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE prices (
                                price_ts #TIMESTAMP,
                                sym SYMBOL,
                                price DOUBLE)
                            TIMESTAMP(price_ts) PARTITION BY HOUR
                            """,
                    rightTableTimestampType.getTypeName()
            );
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 2),
                                ('1970-01-01T00:00:01.100000Z', 'AX', 4),
                                ('1970-01-01T00:00:03.100000Z', 'AX', 8)
                            """
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE orders (
                                order_ts #TIMESTAMP,
                                sym SYMBOL,
                                qty DOUBLE
                            ) TIMESTAMP(order_ts)
                            """,
                    leftTableTimestampType.getTypeName()
            );
            execute(
                    """
                            INSERT INTO orders VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 100),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 200),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 300)
                            """
            );

            // Query with HORIZON JOIN
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 2s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            // Verify the query plan contains the Async Markout GroupBy factory
            StringSink planSink = new StringSink();
            try (
                    RecordCursorFactory planFactory = select("EXPLAIN " + sql);
                    RecordCursor cursor = planFactory.getCursor(sqlExecutionContext)
            ) {
                planSink.clear();
                CursorPrinter.println(cursor, planFactory.getMetadata(), planSink);
            }
            TestUtils.assertContains(planSink, isBatchEngine() ? "Horizon Join" : getHorizonJoinPlanType());

            // Verify results
            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg
                            0\t2.6666666666666665
                            1\t3.3333333333333335
                            2\t5.333333333333333
                            """);
        });
    }

    @Test
    public void testHorizonJoinSubQueryDateaddFilter() throws Exception {
        // The optimiser matched a dateadd() over the master timestamp by name against the master table,
        // so it wrapped a filter on the dateadd() column in and_offset and pushed the wrapper down. The
        // pushdown stops at the horizon join, so the wrapper reached the function compiler and failed
        // with "unknown function name: and_offset". It now becomes a dateadd() filter above the join.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("INSERT INTO trades SELECT timestamp_sequence('2024-01-01', 1_000_000), 'S' || (x % 5), 100 + (x % 7) FROM long_sequence(20)");
            execute("INSERT INTO bids SELECT timestamp_sequence('2023-12-31T23:59', 370_000), 'S' || (x % 5), 99 + (x % 3) FROM long_sequence(600)");
            execute("INSERT INTO asks SELECT ts, sym, bid + 2 FROM bids");

            final String firstFourSeconds = replaceExpectedMasterTimestamp("""
                    x
                    2024-01-01T00:00:01.000000Z
                    2024-01-01T00:00:02.000000Z
                    2024-01-01T00:00:03.000000Z
                    2024-01-01T00:00:04.000000Z
                    """);
            assertQuery("""
                    SELECT * FROM (
                        SELECT dateadd('s', 1, ts) x
                        FROM (SELECT t.ts, avg(b.bid) a FROM trades t HORIZON JOIN bids b ON (sym) LIST (0s, 1s) AS h)
                    )
                    WHERE x < '2024-01-01T00:00:05'
                    ORDER BY x
                    """)
                    .noLeakCheck()
                    .timestamp("x")
                    .withPlanContaining("Filter filter: dateadd('s',1,ts)<2024-01-01T00:00:05", getHorizonJoinPlanType())
                    .withBatchPlanContaining("Filter", "filter: dateadd('s', 1, ts) < '2024-01-01T00:00:05'::", "Horizon Join")
                    .returns(firstFourSeconds);
            assertQuery("""
                    SELECT * FROM (
                        SELECT dateadd('s', 1, ts) x
                        FROM (
                            SELECT t.ts, avg(b.bid) b, avg(a.ask) a
                            FROM trades t
                            HORIZON JOIN bids b ON (sym)
                            HORIZON JOIN asks a ON (sym)
                            LIST (0s, 1s) AS h
                        )
                    )
                    WHERE x < '2024-01-01T00:00:05'
                    ORDER BY x
                    """)
                    .noLeakCheck()
                    .timestamp("x")
                    .withPlanContaining("Filter filter: dateadd('s',1,ts)<2024-01-01T00:00:05", getMultiHorizonJoinPlanType())
                    .withBatchPlanContaining("Filter", "filter: dateadd('s', 1, ts) < '2024-01-01T00:00:05'::", "Horizon Join")
                    .returns(firstFourSeconds);
            // the horizon timestamp as the key
            assertQuery("""
                    SELECT * FROM (
                        SELECT dateadd('s', 1, ts) x
                        FROM (SELECT h.timestamp ts, avg(b.bid) a FROM trades t HORIZON JOIN bids b ON (sym) LIST (0s, 1s) AS h)
                    )
                    WHERE x < '2024-01-01T00:00:05'
                    ORDER BY x
                    """)
                    .noLeakCheck()
                    .timestamp("x")
                    .returns(firstFourSeconds);
            // a filter pushed into the master scan would change max(t.ts) and let all five symbols in
            assertQuery("""
                    SELECT * FROM (
                        SELECT dateadd('s', 1, ts) x, sym
                        FROM (SELECT max(t.ts) ts, t.sym FROM trades t HORIZON JOIN bids b ON (sym) LIST (0s, 1s) AS h)
                    )
                    WHERE x < '2024-01-01T00:00:18'
                    ORDER BY x
                    """)
                    .noLeakCheck()
                    .timestamp("x")
                    .returns(replaceExpectedMasterTimestamp("""
                            x\tsym
                            2024-01-01T00:00:16.000000Z\tS1
                            2024-01-01T00:00:17.000000Z\tS2
                            """));
        });
    }

    @Test
    public void testHorizonJoinSubQueryDateaddIsNotDesignatedTimestamp() throws Exception {
        // A keyed horizon join emits its groups in hash order. The optimiser matched a dateadd() over
        // the master timestamp by name against the master table, and the projection above the horizon
        // join made it its designated timestamp: ORDER BY skipped the sort and SAMPLE BY bucketed
        // unordered rows without an error.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("INSERT INTO trades SELECT timestamp_sequence('2024-01-01', 1_000_000), 'S' || (x % 5), 100 + (x % 7) FROM long_sequence(2_000)");
            execute("INSERT INTO bids SELECT timestamp_sequence('2023-12-31T23:59', 370_000), 'S' || (x % 5), 99 + (x % 3) FROM long_sequence(6_000)");
            execute("INSERT INTO asks SELECT ts, sym, bid + 2 FROM bids");

            final String[] horizonQueries = {
                    "SELECT t.ts, avg(b.bid) a FROM trades t HORIZON JOIN bids b ON (sym) LIST (0s, 1s) AS h",
                    "SELECT t.ts, avg(b.bid) b, avg(a.ask) a FROM trades t HORIZON JOIN bids b ON (sym) HORIZON JOIN asks a ON (sym) LIST (0s, 1s) AS h",
            };
            for (String horizon : horizonQueries) {
                assertQuery("SELECT dateadd('s', 1, ts) x FROM (" + horizon + ") ORDER BY x LIMIT 3")
                        .noLeakCheck()
                        .timestamp("x")
                        .sizeMayVary()
                        .returns(replaceExpectedMasterTimestamp("""
                                x
                                2024-01-01T00:00:01.000000Z
                                2024-01-01T00:00:02.000000Z
                                2024-01-01T00:00:03.000000Z
                                """));
                assertExceptionNoLeakCheck(
                        "SELECT x, count() FROM (SELECT dateadd('s', 1, ts) x FROM (" + horizon + ")) SAMPLE BY 10m",
                        0,
                        "base query does not provide designated TIMESTAMP column"
                );
                assertQuery("SELECT x, count() FROM (SELECT dateadd('s', 1, ts) x FROM (" + horizon + ") ORDER BY x) SAMPLE BY 10m")
                        .noLeakCheck()
                        .timestamp("x")
                        .noRandomAccess()
                        .returns(replaceExpectedMasterTimestamp("""
                                x\tcount
                                2024-01-01T00:00:00.000000Z\t599
                                2024-01-01T00:10:00.000000Z\t600
                                2024-01-01T00:20:00.000000Z\t600
                                2024-01-01T00:30:00.000000Z\t201
                                """));
                // control: the bare master timestamp keeps its sort
                assertQuery("SELECT ts x FROM (" + horizon + ") ORDER BY x LIMIT 1")
                        .noLeakCheck()
                        .timestamp("x")
                        .sizeMayVary()
                        .returns(replaceExpectedMasterTimestamp("""
                                x
                                2024-01-01T00:00:00.000000Z
                                """));
            }
        });
    }

    @Test
    public void testHorizonJoinSubQueryPrunesTimestampInUnion() throws Exception {
        // A horizon join without aggregates selects the designated timestamp as t.ts, and the
        // outer query references other columns only. Column pruning removes ts from every
        // UNION ALL branch. Nothing above the union needs a timestamp, so the horizon branch must
        // not add ts back as a hidden column, or the branches end up with different column counts.
        assertMemoryLeak(() -> {
            createHorizonSubQueryTables();

            final String projection = "SELECT t.ts, t.sym, q.bid a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h";
            final String other = "SELECT '2026-01-01T00:00:00'::TIMESTAMP ts, 'X' sym, 0.0 a FROM long_sequence(1)";
            // one row per trade and offset, in trade order and then offset order
            final String projectionRows = """
                    10.0
                    50.0
                    20.0
                    60.0
                    30.0
                    30.0
                    40.0
                    40.0
                    """;
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                final String plan = isParallel ? "Horizon Join Projection workers: 1 offsets: 2" : "Horizon Join Projection offsets: 2";
                // the horizon join as the first, the last and a middle branch
                assertQuery("SELECT a FROM (" + projection + " UNION ALL " + other + ")")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(plan)
                        .withBatchPlanContaining("Horizon Join", "Union All")
                        .returns("a\n" + projectionRows + "0.0\n");
                assertQuery("SELECT a FROM (" + other + " UNION ALL " + projection + ")")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(plan)
                        .withBatchPlanContaining("Horizon Join", "Union All")
                        .returns("a\n0.0\n" + projectionRows);
                assertQuery("SELECT a FROM (" + other + " UNION ALL " + projection + " UNION ALL " + other + ")")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(plan)
                        .withBatchPlanContaining("Horizon Join", "Union All")
                        .returns("a\n0.0\n" + projectionRows + "0.0\n");
                // an outer aggregate, with and without a key and a filter
                for (String union : new String[]{projection + " UNION ALL " + other, other + " UNION ALL " + projection}) {
                    assertQuery("SELECT count() c, sum(a) s FROM (" + union + ")")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining(plan)
                            .withBatchPlanContaining("Horizon Join", "Union All")
                            .returns("""
                                    c\ts
                                    9\t280.0
                                    """);
                    assertQuery("SELECT sym, sum(a) s FROM (" + union + ") ORDER BY sym")
                            .noLeakCheck()
                            .expectSize()
                            .withPlanContaining(plan)
                            .withBatchPlanContaining("Horizon Join", "Union All")
                            .returns("""
                                    sym\ts
                                    A\t120.0
                                    B\t80.0
                                    C\t80.0
                                    X\t0.0
                                    """);
                    assertQuery("SELECT sum(a) s FROM (" + union + ") WHERE sym = 'A'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining(plan)
                            .withBatchPlanContaining("Horizon Join", "Union All")
                            .returns("""
                                    s
                                    120.0
                                    """);
                    // a CTE
                    assertQuery("WITH x AS (" + union + ") SELECT count() c, sum(a) s FROM x")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining(plan)
                            .withBatchPlanContaining("Horizon Join", "Union All")
                            .returns("""
                                    c\ts
                                    9\t280.0
                                    """);
                }
                // other shapes of the horizon branch: an aliased timestamp, RANGE and multiple
                // right-hand tables
                final String[] projections = {
                        "SELECT t.ts AS trade_ts, t.sym, q.bid a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h",
                        "SELECT t.ts, t.sym, q.bid a FROM trades t HORIZON JOIN quotes q ON (sym) RANGE FROM 0s TO 1s STEP 1s AS h",
                        "SELECT t.ts, t.sym, b.bid a FROM trades t HORIZON JOIN bids b ON (sym) HORIZON JOIN asks k ON (sym) LIST (0s, 1s) AS h",
                };
                for (String shape : projections) {
                    for (String union : new String[]{shape + " UNION ALL " + other, other + " UNION ALL " + shape}) {
                        assertQuery("SELECT count() c, sum(a) s FROM (" + union + ")")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .withPlanContaining(plan)
                                .withBatchPlanContaining("Horizon Join", "Union All")
                                .returns("""
                                        c\ts
                                        9\t280.0
                                        """);
                    }
                }
            }
        });
    }

    @Test
    public void testHorizonJoinSubQueryRetainsExpressionKeys() throws Exception {
        // An expression key is evaluated inside the horizon join, which adds a helper column for
        // every literal it references. Only the expression is a key; the helper must stay pruned.
        assertMemoryLeak(() -> {
            createHorizonSubQueryTables();

            final String inner = "SELECT h.offset / " + getSecondsDivisor() + " AS s, t.sym, avg(q.bid) a " +
                    "FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h";
            assertQuery("SELECT s, count() n FROM (" + inner + ") ORDER BY s")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            0\t3
                            1\t3
                            """);
            assertQuery("SELECT count() c, sum(a) s FROM (" + inner + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("keys: [s,sym]")
                    .withBatchPlanContaining("Group By", "AS s, t.sym", "Horizon Join")
                    .returns("""
                            c\ts
                            6\t220.0
                            """);

            // is_a is the only key besides offset; the helper sym column is not a key
            assertQuery(
                    """
                            SELECT count() c, sum(a) s FROM (
                                SELECT t.sym = 'A' AS is_a, h.offset, avg(q.bid) a
                                FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h
                            )"""
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c\ts
                            4\t140.0
                            """);

            // a column referenced outside an aggregate is an implicit key
            assertQuery(
                    "SELECT offset / " + getSecondsDivisor() + " AS s, count() n FROM (" +
                            "SELECT h.offset, max(q.bid) + t.price v " +
                            "FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h" +
                            ") ORDER BY s"
            )
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            0\t4
                            1\t4
                            """);
        });
    }

    @Test
    public void testHorizonJoinSubQueryRetainsKeys() throws Exception {
        // The outer query references only some of the sub-query's columns. Column pruning must not
        // drop the grouping keys (sym, offset), or the horizon join collapses the groups.
        assertMemoryLeak(() -> {
            createHorizonSubQueryTables();

            final String inner = "SELECT t.sym, h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h";
            assertQuery("SELECT count() c, sum(a) s FROM (" + inner + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("keys: [sym,offset]")
                    .withBatchPlanContaining("Group By", "keys: [t.sym, h.offset]", "Horizon Join")
                    .returns("""
                            c\ts
                            6\t220.0
                            """);
            assertQuery("SELECT offset / " + getSecondsDivisor() + " AS s, count() n FROM (" + inner + ") ORDER BY s")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            0\t3
                            1\t3
                            """);
            assertQuery("SELECT sym, count() n FROM (" + inner + ") ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tn
                            A\t2
                            B\t2
                            C\t2
                            """);
            assertQuery("SELECT offset / " + getSecondsDivisor() + " AS s FROM (" + inner + ") ORDER BY s")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s
                            0
                            0
                            0
                            1
                            1
                            1
                            """);
            assertQuery("SELECT a FROM (" + inner + ") ORDER BY a")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a
                            20.0
                            20.0
                            40.0
                            40.0
                            40.0
                            60.0
                            """);
            assertQuery("SELECT count() FROM (" + inner + ") WHERE offset > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            3
                            """);
        });
    }

    @Test
    public void testHorizonJoinSubQueryRetainsKeysAcrossInnerShapes() throws Exception {
        assertMemoryLeak(() -> {
            createHorizonSubQueryTables();

            final String[] inners = {
                    // explicit GROUP BY, with and without aggregates
                    "SELECT t.sym, h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h GROUP BY t.sym, h.offset",
                    "SELECT t.sym, h.offset FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h GROUP BY t.sym, h.offset",
                    // DISTINCT
                    "SELECT DISTINCT t.sym, h.offset FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h",
                    // RANGE
                    "SELECT t.sym, h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) RANGE FROM 0s TO 1s STEP 1s AS h",
                    // multiple right-hand tables
                    "SELECT t.sym, h.offset, avg(b.bid) a, avg(k.ask) ak FROM trades t HORIZON JOIN bids b ON (sym) HORIZON JOIN asks k ON (sym) LIST (0s, 1s) AS h",
                    // ORDER BY and LIMIT
                    "SELECT t.sym, h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY a DESC LIMIT 10",
            };
            for (String inner : inners) {
                assertQuery("SELECT offset / " + getSecondsDivisor() + " AS s, count() n FROM (" + inner + ") ORDER BY s")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                s\tn
                                0\t3
                                1\t3
                                """);
                assertQuery("WITH x AS (" + inner + ") SELECT sym, count() n FROM x ORDER BY sym")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                sym\tn
                                A\t2
                                B\t2
                                C\t2
                                """);
                assertQuery("SELECT count() FROM (" + inner + ") WHERE offset > 0")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count
                                3
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinSubQueryRetainsKeysInMultiArgFunction() throws Exception {
        // A column referenced outside an aggregate is an implicit key, also as one of three or
        // more arguments of a function. The outer query does not read the function, and column
        // pruning must not drop the key (price), or the horizon join collapses the four prices
        // of an offset into one group.
        assertMemoryLeak(() -> {
            createHorizonSubQueryTables();

            assertQuery(
                    "SELECT offset / " + getSecondsDivisor() + " AS s, count() n FROM (" +
                            "SELECT h.offset, coalesce(max(q.bid), t.price, 0.0) v " +
                            "FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h" +
                            ") ORDER BY s"
            )
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            0\t4
                            1\t4
                            """);
        });
    }

    @Test
    public void testHorizonJoinSubQueryRetainsKeysInUnion() throws Exception {
        // When the horizon join is itself a UNION ALL branch, its keys must be kept at the same
        // positions in every branch, or the branches end up with different column counts.
        assertMemoryLeak(() -> {
            createHorizonSubQueryTables();

            final String inner = "SELECT t.sym, h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h";
            final String other = "SELECT 'X' sym, 0L offset, 0.0 a FROM long_sequence(1)";
            // the outer query references no key, with the horizon join as the first, the last
            // and a middle branch
            final String[] unions = {
                    inner + " UNION ALL " + other,
                    other + " UNION ALL " + inner,
                    other + " UNION ALL " + inner + " UNION ALL " + other,
            };
            for (int i = 0, n = unions.length; i < n; i++) {
                assertQuery("SELECT count() c, sum(a) s FROM (" + unions[i] + ")")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("c\ts\n" + (i < 2 ? 7 : 8) + "\t220.0\n");
            }
            assertQuery("SELECT offset / " + getSecondsDivisor() + " AS s, count() n FROM (" + inner + " UNION ALL " + other + ") ORDER BY s")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            0\t4
                            1\t3
                            """);
            assertQuery("SELECT a FROM (" + inner + " UNION ALL " + inner + ") ORDER BY a")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a
                            20.0
                            20.0
                            20.0
                            20.0
                            40.0
                            40.0
                            40.0
                            40.0
                            40.0
                            40.0
                            60.0
                            60.0
                            """);

            // other keyed shapes of the horizon branch, on either side of the UNION ALL
            final String otherTwoAggregates = "SELECT 'X' sym, 0L offset, 0.0 a, 0.0 ak FROM long_sequence(1)";
            final String[][] branches = {
                    // explicit GROUP BY
                    {inner + " GROUP BY t.sym, h.offset", other},
                    // RANGE
                    {"SELECT t.sym, h.offset, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) RANGE FROM 0s TO 1s STEP 1s AS h", other},
                    // multiple right-hand tables
                    {"SELECT t.sym, h.offset, avg(b.bid) a, avg(k.ask) ak FROM trades t HORIZON JOIN bids b ON (sym) HORIZON JOIN asks k ON (sym) LIST (0s, 1s) AS h", otherTwoAggregates},
                    // an expression key puts a virtual model on top of the horizon join
                    {
                            "SELECT h.offset / " + getSecondsDivisor() + " AS s, t.sym, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h",
                            "SELECT 0L s, 'X' sym, 0.0 a FROM long_sequence(1)"
                    },
            };
            for (String[] branch : branches) {
                for (String union : new String[]{branch[0] + " UNION ALL " + branch[1], branch[1] + " UNION ALL " + branch[0]}) {
                    assertQuery("SELECT count() c, sum(a) s FROM (" + union + ")")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    c\ts
                                    7\t220.0
                                    """);
                }
            }

            // DISTINCT groups above the horizon join
            final String distinct = "SELECT DISTINCT t.sym, h.offset FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h";
            final String otherNoAggregate = "SELECT 'X' sym, 0L offset FROM long_sequence(1)";
            for (String union : new String[]{distinct + " UNION ALL " + otherNoAggregate, otherNoAggregate + " UNION ALL " + distinct}) {
                assertQuery("SELECT count() FROM (" + union + ")")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count
                                7
                                """);
            }

            // a horizon join without aggregates has no keys to keep: it returns one row per
            // trade and offset whichever columns the outer query references
            final String projection = "SELECT t.sym, h.offset, q.bid a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h";
            assertQuery("SELECT count() c, sum(a) s FROM (" + projection + " UNION ALL " + other + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c\ts
                            9\t280.0
                            """);
            assertQuery("SELECT count() c, sum(a) s FROM (" + other + " UNION ALL " + projection + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c\ts
                            9\t280.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinSubQueryRetainsTimestampForAsOfJoin() throws Exception {
        // The outer query references no timestamp, so column pruning removes t.ts from the select
        // list of the horizon join. The ASOF JOIN still needs the designated timestamp of its
        // left-hand side, so the horizon join must keep ts as a hidden column.
        assertMemoryLeak(() -> {
            createHorizonSubQueryTables();

            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery(
                        """
                                SELECT m.a, x.price
                                FROM (
                                    SELECT t.ts, t.sym, q.bid a FROM trades t
                                    HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h
                                ) m
                                ASOF JOIN trades x ON (sym)"""
                )
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(isParallel ? "Horizon Join Projection workers: 1 offsets: 2" : "Horizon Join Projection offsets: 2")
                        .withBatchPlanContaining("Asof Join Frame Lookup", "Horizon Join")
                        .returns("""
                                a\tprice
                                10.0\t10.0
                                50.0\t10.0
                                20.0\t20.0
                                60.0\t20.0
                                30.0\t30.0
                                30.0\t30.0
                                40.0\t40.0
                                40.0\t40.0
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinSymbolAggregateInProjection() throws Exception {
        // A SYMBOL-typed aggregate (first over a symbol column) that a parent projection or sort
        // reads. The parallel horizon join must bind the aggregate's args at getCursor() time so
        // the parent can resolve the output column's static symbol table; it used to bind them
        // lazily, on the first read, when it built the slave time-frame cache. With the args still
        // unbound, SymbolColumn.init tripped its static-symbol-table assert, and the sort resolved
        // a null table and threw NullPointerException - the latter without assertions enabled, so
        // it reached production builds too. Cross-checked against the single-threaded path.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2000-01-01T00:00:00.000000Z', 'A'),
                                ('2000-01-01T00:01:00.000000Z', 'B')
                            """
            );
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2000-01-01T00:00:00.000000Z', 'A', 1.0),
                                ('2000-01-01T00:01:00.000000Z', 'B', 2.0),
                                ('2000-01-01T00:02:00.000000Z', 'A', 3.0)
                            """
            );

            // A projection over the join. The literal forces a VirtualRecord over the join, whose
            // SymbolColumn for the aggregate resolves at getCursor() time. Keys and offsets stay
            // out of the projection so it does not depend on the parameterized timestamp unit.
            final String projected = "SELECT 'U' AS lit, t.sym AS k, first(p.sym) AS s, count(*) AS n " +
                    "FROM trades t HORIZON JOIN prices p LIST (0m, 1m) AS h ORDER BY k";
            // A sort keyed directly on the SYMBOL aggregate, on the keyed (ON clause) path.
            final String sorted = "SELECT t.sym AS k, first(p.sym) AS s, count(*) AS n " +
                    "FROM trades t HORIZON JOIN prices p ON (t.sym = p.sym) LIST (0m, 1m) AS h ORDER BY s, k";

            for (boolean parallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(parallel);
                assertQuery(projected)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                lit\tk\ts\tn
                                U\tA\tA\t2
                                U\tB\tB\t2
                                """);
                assertQuery(sorted)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\ts\tn
                                A\tA\t2
                                B\tB\t2
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinSymbolAndStringKeyIndexCollision() throws Exception {
        assertMemoryLeak(() -> {
            createHorizonSymbolAndStringKeyTables();
            // At offset 0: AAPL/US -> 100.0, AAPL/EU -> 105.0, avg = 102.5
            assertQuery("""
                    SELECT avg(p.price)
                    FROM orders AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym AND t.region = p.region)
                    LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining(getHorizonJoinPlanType())
                    .withBatchPlanContaining("Horizon Join", "condition: t.sym = p.sym AND t.region = p.region")
                    .returns("""
                            avg
                            102.5
                            """);
        });
    }

    @Test
    public void testHorizonJoinSymbolAndStringKeyIndexCollisionKeyed() throws Exception {
        assertMemoryLeak(() -> {
            createHorizonSymbolAndStringKeyTables();
            // At offset 0 (1s): AAPL/US -> 100.0, AAPL/EU -> 105.0
            // At offset 1s (2s): AAPL/US -> 110.0, AAPL/EU -> 115.0
            assertQuery("SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, t.region, avg(p.price) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym AND t.region = p.region) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs, t.region")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining(getHorizonJoinPlanType())
                    .withBatchPlanContaining("Horizon Join", "condition: t.sym = p.sym AND t.region = p.region")
                    .returns("""
                            sec_offs\tregion\tavg
                            0\tEU\t105.0
                            0\tUS\t100.0
                            1\tEU\t115.0
                            1\tUS\t110.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinTimestampAndTimestampNsNullKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ma (id INT, x TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO ma VALUES (1, NULL, '2024-01-02T00:00:00.000000Z'), (2, '2024-01-01T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z')");
            execute("CREATE TABLE mb (k TIMESTAMP_NS, v INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO mb VALUES
                        (NULL, 10, '2024-01-01T00:00:00.000000Z'),
                        ('2024-01-01T00:00:00.000000000Z', 20, '2024-01-01T00:00:00.000000Z'),
                        ('1970-01-01T00:00:00.000000000Z', 30, '2024-01-01T00:00:00.000000Z')
                    """);
            execute("CREATE TABLE mc (id INT, k TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO mc VALUES (1, NULL, '2024-01-02T00:00:00.000000Z'), (2, '2024-01-01T00:00:00.000000000Z', '2024-01-02T00:00:00.000000Z')");
            execute("CREATE TABLE md (x TIMESTAMP, v INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO md VALUES
                        (NULL, 10, '2024-01-01T00:00:00.000000Z'),
                        ('2024-01-01T00:00:00.000000Z', 20, '2024-01-01T00:00:00.000000Z'),
                        ('1970-01-01T00:00:00.000000Z', 30, '2024-01-01T00:00:00.000000Z')
                    """);
            for (int copierType = 0; copierType <= RecordSinkFactory.SINK_TYPE_LOOPING; copierType++) {
                setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, copierType);
                assertQuery("SELECT ma.id, sum(mb.v) v FROM ma HORIZON JOIN mb ON (ma.x = mb.k) LIST (0s) AS h GROUP BY ma.id ORDER BY ma.id")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .expectSize()
                        .returns("""
                                id\tv
                                1\t10
                                2\t20
                                """);
                assertQuery("SELECT sum(mb.v) v FROM ma HORIZON JOIN mb ON (ma.x = mb.k) LIST (0s) AS h")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .expectSize()
                        .returns("""
                                v
                                30
                                """);
                assertQuery("SELECT mc.id, sum(md.v) v FROM mc HORIZON JOIN md ON (mc.k = md.x) LIST (0s) AS h GROUP BY mc.id ORDER BY mc.id")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .expectSize()
                        .returns("""
                                id\tv
                                1\t10
                                2\t20
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinTimestampKeysAllSinkTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k1 TIMESTAMP, k2 TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO t VALUES
                        (1, '2024-01-01T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z', '2024-01-03T00:00:00.000000Z'),
                        (2, '2024-01-02T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z', '2024-01-03T00:00:00.000000Z')
                    """);
            execute("CREATE TABLE p (k1 TIMESTAMP, k2 TIMESTAMP, v INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO p VALUES
                        ('2024-01-01T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z', 10, '2024-01-01T00:00:00.000000Z'),
                        ('2024-01-02T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z', 20, '2024-01-01T12:00:00.000000Z'),
                        ('2024-01-03T00:00:00.000000Z', '2024-01-03T00:00:00.000000Z', 30, '2024-01-02T00:00:00.000000Z')
                    """);
            execute("CREATE TABLE q (k1 TIMESTAMP, k2 TIMESTAMP, w INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO q VALUES
                        ('2024-01-02T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z', 200, '2024-01-01T00:00:00.000000Z'),
                        ('2024-01-01T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z', 100, '2024-01-01T12:00:00.000000Z'),
                        ('2024-01-03T00:00:00.000000Z', '2024-01-03T00:00:00.000000Z', 300, '2024-01-02T00:00:00.000000Z')
                    """);
            for (int parallel = 0; parallel < 2; parallel++) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HORIZON_JOIN_ENABLED, String.valueOf(parallel == 1));
                for (int copierType = 0; copierType <= RecordSinkFactory.SINK_TYPE_LOOPING; copierType++) {
                    setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, copierType);
                    assertQuery("SELECT t.id, sum(p.v) v FROM t HORIZON JOIN p ON (t.k1 = p.k1 AND t.k2 = p.k2) LIST (0s) AS h GROUP BY t.id ORDER BY t.id")
                            .noLeakCheck()
                            .inferRandomAccess()
                            .expectSize()
                            .returns("""
                                    id\tv
                                    1\t10
                                    2\t20
                                    """);
                    assertQuery("SELECT sum(p.v) v FROM t HORIZON JOIN p ON (t.k1 = p.k1 AND t.k2 = p.k2) LIST (0s) AS h")
                            .noLeakCheck()
                            .inferRandomAccess()
                            .expectSize()
                            .returns("""
                                    v
                                    30
                                    """);
                    assertQuery("""
                            SELECT t.id, sum(p.v) v, sum(q.w) w
                            FROM t
                            HORIZON JOIN p ON (t.k1 = p.k1 AND t.k2 = p.k2)
                            HORIZON JOIN q ON (t.k1 = q.k1 AND t.k2 = q.k2)
                                LIST (0s) AS h
                            GROUP BY t.id
                            ORDER BY t.id
                            """)
                            .noLeakCheck()
                            .inferRandomAccess()
                            .expectSize()
                            .returns("""
                                    id\tv\tw
                                    1\t10\t100
                                    2\t20\t200
                                    """);
                    assertQuery("""
                            SELECT sum(p.v) v, sum(q.w) w
                            FROM t
                            HORIZON JOIN p ON (t.k1 = p.k1 AND t.k2 = p.k2)
                            HORIZON JOIN q ON (t.k1 = q.k1 AND t.k2 = q.k2)
                                LIST (0s) AS h
                            """)
                            .noLeakCheck()
                            .inferRandomAccess()
                            .expectSize()
                            .returns("""
                                    v\tw
                                    30\t300
                                    """);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinTimestampOverflow() throws Exception {
        // The year 9999 timestamp is 253_402_300_799_999_999 micros, and the offset of
        // 9_000_000_000_000s is 9e18 micros, so their sum exceeds Long.MAX_VALUE. The first offset
        // (0s) is fine; the second one overflows while the join iterates the horizon timestamps.
        // The parallel aggregations add the offsets on the workers and must report the same
        // error as the serial ones, with and without GROUP BY keys and right-hand tables. The
        // offsets of a LIST take no underscore separators.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)");
            execute("CREATE TABLE prices (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)");
            execute("INSERT INTO trades VALUES ('9999-12-31T23:59:59.999999Z', 'AX', 100)");
            execute("INSERT INTO prices VALUES ('9999-12-31T23:59:59.999999Z', 'AX', 10)");

            final String oneTable = " FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) LIST (0s, 9000000000000s) AS h";
            final String twoTables = " FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym)"
                    + " HORIZON JOIN prices AS r ON (t.sym = r.sym) LIST (0s, 9000000000000s) AS h";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertHorizonJoinTimestampOverflow(
                        "SELECT avg(p.price)" + oneTable,
                        isParallel ? AsyncHorizonJoinNotKeyedRecordCursorFactory.class : HorizonJoinNotKeyedRecordCursorFactory.class
                );
                assertHorizonJoinTimestampOverflow(
                        "SELECT h.offset, avg(p.price)" + oneTable,
                        isParallel ? AsyncHorizonJoinRecordCursorFactory.class : HorizonJoinRecordCursorFactory.class
                );
                assertHorizonJoinTimestampOverflow(
                        "SELECT avg(p.price), avg(r.price)" + twoTables,
                        isParallel ? AsyncMultiHorizonJoinNotKeyedRecordCursorFactory.class : MultiHorizonJoinNotKeyedRecordCursorFactory.class
                );
                assertHorizonJoinTimestampOverflow(
                        "SELECT h.offset, avg(p.price), avg(r.price)" + twoTables,
                        isParallel ? AsyncMultiHorizonJoinRecordCursorFactory.class : MultiHorizonJoinRecordCursorFactory.class
                );
            }
        });
    }

    @Test
    public void testHorizonJoinTypeMismatchIntVsDouble() throws Exception {
        assertHorizonJoinTypeMismatch("INT", "DOUBLE");
    }

    @Test
    public void testHorizonJoinTypeMismatchIntVsDoubleWithFilter() throws Exception {
        // Type mismatch after filter stealing — verifies no resource leak
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE orders (ts #TIMESTAMP, k INT, qty LONG) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, k DOUBLE, price DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            assertQuery("SELECT avg(p.price) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.k = p.k) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "WHERE t.qty > 0")
                    .noLeakCheck()
                    .fails(72, "join column type mismatch");
        });
    }

    @Test
    public void testHorizonJoinTypeMismatchLongVsSymbol() throws Exception {
        assertHorizonJoinTypeMismatch("LONG", "SYMBOL");
    }

    @Test
    public void testHorizonJoinUnknownHorizonColumn() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT h.typo, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY h.typo")
                    .noLeakCheck()
                    .fails(7, "Invalid column: h.typo");
        });
    }

    @Test
    public void testHorizonJoinUnqualifiedTimestamp() throws Exception {
        // Unqualified 'timestamp' should resolve to the horizon pseudo-table,
        // same as 'offset' does.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 5)
                            """
            );

            // Use unqualified 'offset' and 'timestamp' — both should resolve
            // to the horizon pseudo-table columns
            String sql = "SELECT offset / " + getSecondsDivisor() + " AS sec_offs, timestamp, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY offset / " + getSecondsDivisor() + ", timestamp " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns(replaceExpectedMasterTimestamp(
                            """
                                    sec_offs\ttimestamp\tavg
                                    0\t1970-01-01T00:00:01.000000Z\t20.0
                                    1\t1970-01-01T00:00:02.000000Z\t20.0
                                    """
                    ));
        });
    }

    @Test
    public void testHorizonJoinUnsupportedTimeUnit() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0s, 1w) AS h")
                    .noLeakCheck()
                    .fails(91, "unsupported HORIZON time unit");
        });
    }

    @Test
    public void testHorizonJoinWideKeyLoopingSink() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_COPIER_CHUNKED, "false");
        assertMemoryLeak(() -> {
            final int keyCount = 600;
            final StringBuilder columns = new StringBuilder();
            final StringBuilder on = new StringBuilder();
            for (int i = 0; i < keyCount; i++) {
                columns.append("c").append(i).append(" INT, ");
                if (i > 0) {
                    on.append(" AND ");
                }
                on.append("t.c").append(i).append(" = p.c").append(i);
            }
            execute("CREATE TABLE t (" + columns + "id INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE p (" + columns + "v INT, ts TIMESTAMP) TIMESTAMP(ts)");
            final String keys = "x::INT, ".repeat(keyCount);
            execute("INSERT INTO t SELECT " + keys + "x::INT, '2024-01-03T00:00:00.000000Z'::TIMESTAMP FROM long_sequence(2)");
            execute("INSERT INTO p SELECT " + keys + "(x * 10)::INT, dateadd('h', x::INT, '2024-01-01T00:00:00.000000Z'::TIMESTAMP) FROM long_sequence(3)");
            for (int parallel = 0; parallel < 2; parallel++) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HORIZON_JOIN_ENABLED, String.valueOf(parallel == 1));
                assertQuery("SELECT t.id, sum(p.v) v FROM t HORIZON JOIN p ON (" + on + ") LIST (0s) AS h GROUP BY t.id ORDER BY t.id")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .expectSize()
                        .returns("""
                                id\tv
                                1\t10
                                2\t20
                                """);
                assertQuery("SELECT sum(p.v) v FROM t HORIZON JOIN p ON (" + on + ") LIST (0s) AS h")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .expectSize()
                        .returns("""
                                v
                                30
                                """);
            }
        });
    }

    @Test
    public void testHorizonJoinWindowFunctionNotAllowed() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT row_number() OVER (), avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0s, 1s) AS h")
                    .noLeakCheck()
                    .fails(7, "WINDOW functions are not allowed in HORIZON JOIN queries");
        });
    }

    @Test
    public void testHorizonJoinWithByteKey() throws Exception {
        assertHorizonJoinWithTypedKey("BYTE", "BYTE", "1", "2");
    }

    @Test
    public void testHorizonJoinWithDateKey() throws Exception {
        assertHorizonJoinWithTypedKey("DATE", "DATE",
                "'2000-01-01T00:00:00.000Z'", "'2000-01-02T00:00:00.000Z'");
    }

    @Test
    public void testHorizonJoinWithDecimal128Key() throws Exception {
        // DECIMAL(20, 5) has precision 20, which maps to DECIMAL128 internally
        assertHorizonJoinWithTypedKey("DECIMAL(20, 5)", "DECIMAL(20, 5)",
                "1.00000::DECIMAL(20,5)", "2.00000::DECIMAL(20,5)");
    }

    @Test
    public void testHorizonJoinWithDecimal256Key() throws Exception {
        // DECIMAL(40, 5) has precision 40, which maps to DECIMAL256 internally
        assertHorizonJoinWithTypedKey("DECIMAL(40, 5)", "DECIMAL(40, 5)",
                "1.00000::DECIMAL(40,5)", "2.00000::DECIMAL(40,5)");
    }

    @Test
    public void testHorizonJoinWithDoubleKey() throws Exception {
        assertHorizonJoinWithTypedKey("DOUBLE", "DOUBLE", "1.0", "2.0");
    }

    @Test
    public void testHorizonJoinWithExplicitGroupBy() throws Exception {
        // Explicit GROUP BY is allowed with HORIZON JOIN as validation-only (no-op)
        // since HORIZON JOIN always assumes aggregation
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:00.000000Z', 'BX', 100),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:01.000000Z', 'BX', 200),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 30),
                                ('1970-01-01T00:00:02.000000Z', 'BX', 300)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'BX', 20)
                            """
            );

            // Query with explicit GROUP BY (validation-only, same result as without GROUP BY)
            // At offset 0: AX -> 20, BX -> 200
            // At offset 1s: AX -> 30, BX -> 300
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, t.sym, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY h.offset / " + getSecondsDivisor() + ", t.sym " +
                    "ORDER BY sec_offs, t.sym";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tsym\tavg
                            0\tAX\t20.0
                            0\tBX\t200.0
                            1\tAX\t30.0
                            1\tBX\t300.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithExplicitGroupByColumnPrefixAsymmetry() throws Exception {
        // Test that GROUP BY without table prefix matches SELECT with table prefix and vice versa
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 10)
                            """
            );

            // SELECT uses t.sym (prefixed) but GROUP BY uses sym (unprefixed)
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, t.sym, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "GROUP BY sec_offs, sym " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tsym\tavg
                            0\tAX\t20.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithExplicitGroupByUsingIndexes() throws Exception {
        // Test GROUP BY with column indexes (e.g., GROUP BY 1, 2)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 10)
                            """
            );

            // GROUP BY using column indexes (1 = sec_offs, 2 = sym)
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, t.sym, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "GROUP BY 1, 2 " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tsym\tavg
                            0\tAX\t20.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithExpressionKeyAndGroupBy() throws Exception {
        // Test with a single expression key involving LHS (t), RHS (p), and offsets virtual table (h)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:00.000000Z', 'BXX', 100),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:01.000000Z', 'BXX', 200)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 5),
                                ('1970-01-01T00:00:01.000000Z', 'BXX', 3)
                            """
            );

            // Single expression key combining all three tables:
            // t.qty + h.offset / divisor + length(p.sym)
            //   - t.qty: from LHS
            //   - h.offset / divisor: from offsets virtual table
            //   - length(p.sym): from RHS (p.sym is join key)
            //
            // For trade AX (qty=5, sym length=2) at 1s:
            //   Offset 0: key = 5 + 0 + 2 = 7, avg(price) = 20
            //   Offset 1s: key = 5 + 1 + 2 = 8, avg(price) = 20
            // For trade BXX (qty=3, sym length=3) at 1s:
            //   Offset 0: key = 3 + 0 + 3 = 6, avg(price) = 200
            //   Offset 1s: key = 3 + 1 + 3 = 7, avg(price) = 200
            String sql = "SELECT t.qty + h.offset / " + getSecondsDivisor() + " + length(p.sym) AS combined_key, " +
                    "avg(p.price) AS avg_price " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY t.qty + h.offset / " + getSecondsDivisor() + " + length(p.sym) " +
                    "ORDER BY combined_key";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            combined_key\tavg_price
                            6\t200.0
                            7\t110.0
                            8\t20.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithGroupByAfterJoinError() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            final String unsupportedOn = "SELECT t.sym, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym AND t.qty > p.price) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY t.qty";
            assertQuery(unsupportedOn)
                    .noLeakCheck()
                    .fails(unsupportedOn.indexOf('>'), "unsupported HORIZON join expression [expr='t.qty > p.price']");
            assertQuery("SELECT t.sym, h.nope, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY t.qty")
                    .noLeakCheck()
                    .fails(14, "Invalid column: h.nope");
        });
    }

    @Test
    public void testHorizonJoinWithGroupByAggregateExpression() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            final String prefix = "SELECT t.qty + sum(p.price) x, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h ";
            assertQuery(prefix + "GROUP BY t.qty + sum(p.price)")
                    .noLeakCheck()
                    .fails(155, "aggregate functions are not allowed in GROUP BY");
            assertQuery(prefix + "GROUP BY x")
                    .noLeakCheck()
                    .fails(147, "aggregate functions are not allowed in GROUP BY");
            assertQuery(prefix + "GROUP BY 1")
                    .noLeakCheck()
                    .fails(147, "aggregate functions are not allowed in GROUP BY");
            assertQuery("SELECT t.sym, abs(sum(p.price)) x, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY t.sym, abs(sum(p.price))")
                    .noLeakCheck()
                    .fails(162, "aggregate functions are not allowed in GROUP BY");
            assertQuery("SELECT avg(p.price) a, t.sym " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY a, t.sym")
                    .noLeakCheck()
                    .fails(132, "aggregate functions are not allowed in GROUP BY");
        });
    }

    @Test
    public void testHorizonJoinWithGroupByAmbiguousColumn() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            final String join = " FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) RANGE FROM 0s TO 1s STEP 1s AS h GROUP BY ";
            final String ambiguousKey = "SELECT t.sym s, avg(p.price)" + join + "sym";
            assertQuery(ambiguousKey)
                    .noLeakCheck()
                    .fails(ambiguousKey.length() - 3, "Ambiguous column [name=sym]");
            assertQuery("SELECT sym, avg(p.price)" + join + "t.sym")
                    .noLeakCheck()
                    .fails(7, "Ambiguous column [name=sym]");
            assertQuery("SELECT upper(sym) u, avg(p.price)" + join + "upper(t.sym)")
                    .noLeakCheck()
                    .fails(13, "Ambiguous column [name=sym]");
        });
    }

    @Test
    public void testHorizonJoinWithGroupByColumnNotInSelect() throws Exception {
        // GROUP BY with a column not referenced in any SELECT column should fail
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            // GROUP BY has h.offset, p.sym but SELECT has h.offset, t.sym - p.sym doesn't match t.sym
            assertQuery("SELECT h.offset, t.sym, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY h.offset, p.sym")
                    .noLeakCheck()
                    .fails(150, "HORIZON JOIN GROUP BY column must match a non-aggregate SELECT column");
        });
    }

    @Test
    public void testHorizonJoinWithGroupByExtraColumn() throws Exception {
        // GROUP BY with extra column not in SELECT should fail
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            // GROUP BY has h.offset, t.sym, t.qty but SELECT only has h.offset, t.sym as non-aggregates
            assertQuery("SELECT h.offset, t.sym, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY h.offset, t.sym, t.qty")
                    .noLeakCheck()
                    .fails(157, "HORIZON JOIN GROUP BY column must match a non-aggregate SELECT column");
        });
    }

    @Test
    public void testHorizonJoinWithGroupByIndexOnAggregate() throws Exception {
        // GROUP BY with index pointing to aggregate column should fail
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            // GROUP BY 1, 3 where column 3 is avg(p.price) - an aggregate
            assertQuery("SELECT h.offset, t.sym, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY 1, 3")
                    .noLeakCheck()
                    .fails(143, "aggregate functions are not allowed in GROUP BY");
        });
    }

    @Test
    public void testHorizonJoinWithGroupByKeyAliasShadowingColumn() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT t.qty sym, t.sym s, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY sym")
                    .noLeakCheck()
                    .fails(18, "non-aggregate column must be included in HORIZON JOIN GROUP BY clause");
        });
    }

    @Test
    public void testHorizonJoinWithGroupByMissingColumn() throws Exception {
        // GROUP BY missing a non-aggregate SELECT column should fail
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            // GROUP BY only has h.offset but SELECT has h.offset, t.sym as non-aggregates
            assertQuery("SELECT h.offset, t.sym, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY h.offset")
                    .noLeakCheck()
                    .fails(17, "non-aggregate column must be included in HORIZON JOIN GROUP BY clause");
        });
    }

    @Test
    public void testHorizonJoinWithGroupByPartialExpressionCoverage() throws Exception {
        // GROUP BY covers only one literal in a multi-literal expression — should fail.
        // SELECT has "t.qty + p.price" but GROUP BY only has t.qty which doesn't
        // exactly match any non-aggregate SELECT expression.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT t.qty + p.price, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY t.qty")
                    .noLeakCheck()
                    .fails(140, "HORIZON JOIN GROUP BY column must match a non-aggregate SELECT column");
        });
    }

    @Test
    public void testHorizonJoinWithGroupByPartialExpressionCoverage2() throws Exception {
        // SELECT has "t.qty + h.offset" but GROUP BY only has h.offset which doesn't
        // exactly match any non-aggregate SELECT expression.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT t.qty + h.offset, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY h.offset")
                    .noLeakCheck()
                    .fails(141, "HORIZON JOIN GROUP BY column must match a non-aggregate SELECT column");
        });
    }

    @Test
    public void testHorizonJoinWithGroupByPositionOfRepeatedColumn() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO prices VALUES
                        ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                        ('1970-01-01T00:00:01.000000Z', 'AX', 20)
                    """);
            execute("INSERT INTO trades VALUES ('1970-01-01T00:00:01.000000Z', 'AX', 10)");

            assertQuery("SELECT t.sym, t.sym s, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "GROUP BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\ts\tavg
                            AX\tAX\t20.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithGroupByPositionZero() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            final String query = "SELECT h.offset, t.sym, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY 0, t.sym";
            assertQuery(query)
                    .noLeakCheck()
                    .fails(query.indexOf("GROUP BY 0") + "GROUP BY ".length(), "GROUP BY position 0 is not in select list");
        });
    }

    @Test
    public void testHorizonJoinWithGroupByQuotedDottedColumnNotInSelect() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, side SYMBOL) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            final String query = "SELECT b, avg(p.price) " +
                    "FROM (SELECT ts, sym \"a.b\", side b, sym FROM trades) t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY \"a.b\"";
            assertQuery(query)
                    .noLeakCheck()
                    .fails(query.lastIndexOf("\"a.b\""), "HORIZON JOIN GROUP BY column must match a non-aggregate SELECT column");
        });
    }

    @Test
    public void testHorizonJoinWithGroupBySubqueryNotInSelect() throws Exception {
        // SELECT compares t.qty with one sub-query, GROUP BY with another
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT h.offset, t.qty = (SELECT 1.0) k, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY h.offset, t.qty = (SELECT 2.0)")
                    .noLeakCheck()
                    .fails(173, "HORIZON JOIN GROUP BY column must match a non-aggregate SELECT column");
        });
    }

    @Test
    public void testHorizonJoinWithHorizonOffsetExpressionKey() throws Exception {
        // Test with an expression involving only h.offset (h.offset / divisor + constant)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:00.000000Z', 'BX', 100),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:01.000000Z', 'BX', 200)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 5),
                                ('1970-01-01T00:00:01.000000Z', 'BX', 3)
                            """
            );

            // Using h.offset / divisor + 100 as the key
            // At offset 0s (key=100): avg=(20+200)/2=110
            // At offset 1s (key=101): avg=110
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " + 100 AS offset_key, " +
                    "avg(p.price) AS avg_price " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY h.offset / " + getSecondsDivisor() + " + 100 " +
                    "ORDER BY offset_key";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            offset_key\tavg_price
                            100\t110.0
                            101\t110.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithHorizonOffsetKey() throws Exception {
        // Test with h.offset as the only GROUP BY key (tests the preserveQualifiedNames flag)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:00.000000Z', 'BX', 100),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:01.000000Z', 'BX', 200)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 5),
                                ('1970-01-01T00:00:01.000000Z', 'BX', 3)
                            """
            );

            // Using h.offset / divisor as the key
            // At offset 0s (key=0): AX avg=20, BX avg=200 -> combined avg=(20+200)/2=110
            // At offset 1s (key=1): AX avg=20, BX avg=200 -> combined avg=110
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, " +
                    "avg(p.price) AS avg_price " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY h.offset / " + getSecondsDivisor() + " " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg_price
                            0\t110.0
                            1\t110.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithHorizonTimestampKey() throws Exception {
        // Test with h.timestamp as the GROUP BY key
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:00.000000Z', 'BX', 100),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:01.000000Z', 'BX', 200)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 5),
                                ('1970-01-01T00:00:01.000000Z', 'BX', 3)
                            """
            );

            // Using h.timestamp as the key (horizon timestamp = trade timestamp + offset)
            // Trade at 1s:
            //   Offset 0s -> h.timestamp = 1s, avg(price) = 110
            //   Offset 1s -> h.timestamp = 2s, avg(price) = 110
            String sql = "SELECT h.timestamp AS hts, " +
                    "avg(p.price) AS avg_price " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY h.timestamp " +
                    "ORDER BY hts";

            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("hts")
                    .expectSize()
                    .returns(replaceExpectedMasterTimestamp(
                            """
                                    hts\tavg_price
                                    1970-01-01T00:00:01.000000Z\t110.0
                                    1970-01-01T00:00:02.000000Z\t110.0
                                    """
                    ));
        });
    }

    @Test
    public void testHorizonJoinWithIntKey() throws Exception {
        assertHorizonJoinWithTypedKey("INT", "INT", "1", "2");
    }

    @Test
    public void testHorizonJoinWithIpv4Key() throws Exception {
        assertHorizonJoinWithTypedKey("IPv4", "IPv4", "'1.0.0.1'", "'1.0.0.2'");
    }

    @Test
    public void testHorizonJoinWithListBasic() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            // Insert test data
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 30)
                            """
            );
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 100)
                            """
            );

            // LIST with interval offsets: 0s, 1s
            // For trade at 1s:
            //   offset=0: look at 1s+0=1s -> ASOF to price at 1s -> 20
            //   offset=1s: look at 1s+1s=2s -> ASOF to price at 2s -> 30
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0s, 1s) AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg
                            0\t20.0
                            1\t30.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithLongKey() throws Exception {
        // Test HORIZON JOIN with LONG column as ASOF JOIN key
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (ts #TIMESTAMP, account_id LONG, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, account_id LONG, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.500000Z', 1, 100.0),
                                ('1970-01-01T00:00:00.500000Z', 2, 200.0),
                                ('1970-01-01T00:00:01.500000Z', 1, 110.0),
                                ('1970-01-01T00:00:01.500000Z', 2, 210.0)
                            """
            );

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('1970-01-01T00:00:01.000000Z', 1, 100),
                                ('1970-01-01T00:00:01.000000Z', 2, 200)
                            """
            );

            // At offset 0: account 1->100, account 2->200, avg=150
            // At offset 1s: account 1->110, account 2->210, avg=160
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.account_id = p.account_id) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t150.0\t300
                            1\t160.0\t300
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithMasterJavaFilter() throws Exception {
        // Test filter with concat() on master table (Java implementation, symbol table matters)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (order_sym SYMBOL, ts #TIMESTAMP, qty LONG) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (price_sym SYMBOL, ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('AAPL', '2000-01-01T00:00:01.000000Z', 100),
                                ('AAPL', '2000-01-01T00:00:02.000000Z', 200),
                                ('GOOG', '2000-01-01T00:00:03.000000Z', 150),
                                ('MSFT', '2000-01-01T00:00:04.000000Z', 300)
                            """
            );

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('AAPL', '2000-01-01T00:00:00.500000Z', 100.0),
                                ('AAPL', '2000-01-01T00:00:01.500000Z', 110.0),
                                ('GOOG', '2000-01-01T00:00:02.500000Z', 200.0),
                                ('MSFT', '2000-01-01T00:00:03.500000Z', 300.0)
                            """
            );

            // Filter using concat() - uses Java filter implementation
            assertQuery("""
                    SELECT t.order_sym, sum(t.qty), avg(p.price)
                    FROM orders AS t
                    HORIZON JOIN prices AS p ON (t.order_sym = p.price_sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    WHERE concat(t.order_sym, '_0') = 'AAPL_0'
                    ORDER BY t.order_sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            order_sym\tsum\tavg
                            AAPL\t300\t105.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithMasterJitFilter() throws Exception {
        // Test simple symbol filter on master table (JIT compiled)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (order_sym SYMBOL, ts #TIMESTAMP, qty LONG) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (price_sym SYMBOL, ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('AAPL', '2000-01-01T00:00:01.000000Z', 100),
                                ('AAPL', '2000-01-01T00:00:02.000000Z', 200),
                                ('GOOG', '2000-01-01T00:00:03.000000Z', 150),
                                ('MSFT', '2000-01-01T00:00:04.000000Z', 300)
                            """
            );

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('AAPL', '2000-01-01T00:00:00.500000Z', 100.0),
                                ('AAPL', '2000-01-01T00:00:01.500000Z', 110.0),
                                ('GOOG', '2000-01-01T00:00:02.500000Z', 200.0),
                                ('MSFT', '2000-01-01T00:00:03.500000Z', 300.0)
                            """
            );

            // Filter to only AAPL orders
            assertQuery("""
                    SELECT t.order_sym, sum(t.qty), avg(p.price)
                    FROM orders AS t
                    HORIZON JOIN prices AS p ON (t.order_sym = p.price_sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    WHERE t.order_sym = 'AAPL'
                    ORDER BY t.order_sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            order_sym\tsum\tavg
                            AAPL\t300\t105.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithMicrosecondUnit() throws Exception {
        // Test HORIZON JOIN with microsecond (U suffix) offset unit
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 30)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 5)
                            """
            );

            // Offsets in microseconds: 0U and 1_000_000U (= 1 second)
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0U, 1000000U) AS h " +
                    "GROUP BY sec_offs " +
                    "ORDER BY h.offset";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg
                            0\t20.0
                            1\t30.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithMixedTimestampKey() throws Exception {
        // Test HORIZON JOIN with TIMESTAMP_NS key on master and TIMESTAMP key on slave.
        // The coercion logic should convert both to TIMESTAMP_NANO for comparison.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE orders (ts #TIMESTAMP, k TIMESTAMP_NS, qty LONG) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, k TIMESTAMP, price DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.500000Z', '2000-01-01T00:00:00.000000Z', 100.0),
                                ('1970-01-01T00:00:00.500000Z', '2000-01-02T00:00:00.000000Z', 200.0),
                                ('1970-01-01T00:00:01.500000Z', '2000-01-01T00:00:00.000000Z', 110.0),
                                ('1970-01-01T00:00:01.500000Z', '2000-01-02T00:00:00.000000Z', 210.0)
                            """
            );

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('1970-01-01T00:00:01.000000Z', '2000-01-01T00:00:00.000000000Z', 100),
                                ('1970-01-01T00:00:01.000000Z', '2000-01-02T00:00:00.000000000Z', 200)
                            """
            );

            // At offset 0: key1->100.0, key2->200.0, avg=150.0, sum(qty)=300
            // At offset 1s: key1->110.0, key2->210.0, avg=160.0, sum(qty)=300
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.k = p.k) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t150.0\t300
                            1\t160.0\t300
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithMixedTimestampKeyKeepsNull() throws Exception {
        // A key of the TIMESTAMP_NS t.n and the TIMESTAMP p.a compares nanoseconds, and the key copier
        // converts p.a. NULL matches NULL and 1970-01-01 matches 1970-01-01, as in a key of two TIMESTAMP
        // columns (#7757).
        assertMemoryLeak(() -> {
            createMixedTimestampKeyTables();
            assertMixedTimestampKeyHorizonJoins(
                    new String[]{"t.n = p.a", "p.a = t.n"},
                    """
                            id\tavg
                            1\t11.0
                            2\t10.0
                            3\t10.0
                            4\t11.0
                            5\t12.0
                            6\tnull
                            7\tnull
                            """
            );
        });
    }

    @Test
    public void testHorizonJoinWithMultiColumnMixedSymbolAndStringKey() throws Exception {
        // Test multi-column key where one column pair is SYMBOL+SYMBOL (uses integer optimization)
        // and another column pair is SYMBOL+STRING (falls back to string comparison).
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (ts #TIMESTAMP, sym SYMBOL, region SYMBOL, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            // Note: region is STRING on slave side, sym is SYMBOL on both sides
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, region STRING, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.500000Z', 'AAPL', 'US', 100.0),
                                ('1970-01-01T00:00:00.500000Z', 'AAPL', 'EU', 105.0),
                                ('1970-01-01T00:00:01.500000Z', 'AAPL', 'US', 110.0),
                                ('1970-01-01T00:00:01.500000Z', 'AAPL', 'EU', 115.0)
                            """
            );

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AAPL', 'US', 100),
                                ('1970-01-01T00:00:01.000000Z', 'AAPL', 'EU', 200)
                            """
            );

            // At offset 0: AAPL/US->100, AAPL/EU->105, avg=102.5
            // At offset 1s: AAPL/US->110, AAPL/EU->115, avg=112.5
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym AND t.region = p.region) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t102.5\t300
                            1\t112.5\t300
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithMultiColumnMixedTypeKey() throws Exception {
        // Test HORIZON JOIN with mixed-type multi-column key (SYMBOL + LONG)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (ts #TIMESTAMP, sym SYMBOL, region LONG, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, region LONG, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.500000Z', 'AAPL', 1, 100.0),
                                ('1970-01-01T00:00:00.500000Z', 'AAPL', 2, 105.0),
                                ('1970-01-01T00:00:01.500000Z', 'AAPL', 1, 110.0),
                                ('1970-01-01T00:00:01.500000Z', 'AAPL', 2, 115.0)
                            """
            );

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AAPL', 1, 100),
                                ('1970-01-01T00:00:01.000000Z', 'AAPL', 2, 200)
                            """
            );

            // At offset 0: AAPL/1->100, AAPL/2->105, avg=102.5
            // At offset 1s: AAPL/1->110, AAPL/2->115, avg=112.5
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym AND t.region = p.region) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t102.5\t300
                            1\t112.5\t300
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithMultiColumnSymbolAndNullKey() throws Exception {
        // Test multi-column SYMBOL+SYMBOL key where some rows have null symbol values.
        // Verifies that null symbol IDs are handled correctly in the translation cache.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (ts #TIMESTAMP, sym SYMBOL, exchange SYMBOL, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, exchange SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.500000Z', 'AAPL', 'NYSE', 100.0),
                                ('1970-01-01T00:00:00.500000Z', 'AAPL', null, 105.0),
                                ('1970-01-01T00:00:01.500000Z', 'AAPL', 'NYSE', 110.0),
                                ('1970-01-01T00:00:01.500000Z', null, 'NASDAQ', 200.0)
                            """
            );

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AAPL', 'NYSE', 100),
                                ('1970-01-01T00:00:01.000000Z', 'AAPL', null, 200),
                                ('1970-01-01T00:00:02.000000Z', null, 'NASDAQ', 300)
                            """
            );

            // At offset 0:
            //   AAPL/NYSE at 1s -> ASOF to 0.5s -> 100
            //   AAPL/null at 1s -> ASOF to 0.5s -> 105
            //   null/NASDAQ at 2s -> ASOF to 1.5s -> 200
            // avg: (100+105+200)/3 = 135, sum qty: 600
            // At offset 1s:
            //   AAPL/NYSE at 1s -> ASOF to 2s -> latest AAPL/NYSE 1.5s -> 110
            //   AAPL/null at 1s -> ASOF to 2s -> latest AAPL/null 0.5s -> 105
            //   null/NASDAQ at 2s -> ASOF to 3s -> latest null/NASDAQ 1.5s -> 200
            // avg: (110+105+200)/3 = 138.33..., sum qty: 600
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym AND t.exchange = p.exchange) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t135.0\t600
                            1\t138.33333333333334\t600
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithMultiColumnSymbolKey() throws Exception {
        // Test HORIZON JOIN with two-column ASOF JOIN key (sym + exchange)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (ts #TIMESTAMP, sym SYMBOL, exchange SYMBOL, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, exchange SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.500000Z', 'AAPL', 'NYSE', 100.0),
                                ('1970-01-01T00:00:00.500000Z', 'AAPL', 'NASDAQ', 101.0),
                                ('1970-01-01T00:00:01.500000Z', 'AAPL', 'NYSE', 110.0),
                                ('1970-01-01T00:00:01.500000Z', 'AAPL', 'NASDAQ', 111.0),
                                ('1970-01-01T00:00:02.500000Z', 'GOOG', 'NASDAQ', 200.0)
                            """
            );

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AAPL', 'NYSE', 100),
                                ('1970-01-01T00:00:01.000000Z', 'AAPL', 'NASDAQ', 200),
                                ('1970-01-01T00:00:02.000000Z', 'AAPL', 'NYSE', 150),
                                ('1970-01-01T00:00:03.000000Z', 'GOOG', 'NASDAQ', 300)
                            """
            );

            // At offset 0:
            //   AAPL/NYSE at 1s -> ASOF to 0.5s -> 100
            //   AAPL/NASDAQ at 1s -> ASOF to 0.5s -> 101
            //   AAPL/NYSE at 2s -> ASOF to 1.5s -> 110
            //   GOOG/NASDAQ at 3s -> ASOF to 2.5s -> 200
            // avg: (100+101+110+200)/4 = 127.75, sum qty: 750
            // At offset 1s:
            //   AAPL/NYSE at 1s -> ASOF to 2s -> latest AAPL/NYSE is 1.5s -> 110
            //   AAPL/NASDAQ at 1s -> ASOF to 2s -> latest AAPL/NASDAQ is 1.5s -> 111
            //   AAPL/NYSE at 2s -> ASOF to 3s -> latest AAPL/NYSE is 1.5s -> 110
            //   GOOG/NASDAQ at 3s -> ASOF to 4s -> latest GOOG/NASDAQ is 2.5s -> 200
            // avg: (110+111+110+200)/4 = 132.75, sum qty: 750
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym AND t.exchange = p.exchange) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t127.75\t750
                            1\t132.75\t750
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithNanosecondUnit() throws Exception {
        // Test HORIZON JOIN with nanosecond (n suffix) offset unit
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 30)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 5)
                            """
            );

            // Offsets in nanoseconds: 0n and 1_000_000_000n (= 1 second)
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0n, 1000000000n) AS h " +
                    "GROUP BY sec_offs " +
                    "ORDER BY h.offset";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg
                            0\t20.0
                            1\t30.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithRangeBasic() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            // Insert test data
            // Prices at 0s, 1s, 2s, 3s for sym 'AX'
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 30),
                                ('1970-01-01T00:00:03.000000Z', 'AX', 40)
                            """
            );

            // Trade at 1s for sym 'AX'
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 100)
                            """
            );

            // RANGE FROM 0s TO 2s STEP 1s gives offsets: 0, 1000000, 2000000 microseconds
            // For trade at 1s:
            //   offset=0: look at 1s+0=1s -> ASOF to price at 1s -> 20
            //   offset=1s: look at 1s+1s=2s -> ASOF to price at 2s -> 30
            //   offset=2s: look at 1s+2s=3s -> ASOF to price at 3s -> 40
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 2s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            // Verify results
            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("Encode sort light\n" +
                            "  keys: [sec_offs]\n" +
                            "    " + getHorizonJoinPlanType() + " offsets: 3\n" +
                            "      keys: [sec_offs]\n" +
                            "      values: [avg(p.price)]\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining("Sort", "Group By", "Horizon Join", "offsets: [0s, 1s, 2s]", "condition: t.sym = p.sym")
                    .returns("""
                            sec_offs\tavg
                            0\t20.0
                            1\t30.0
                            2\t40.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithRangeMinuteUnits() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            // Insert test data with minute-level timestamps
            // Prices at 0m, 1m, 2m, 3m for sym 'AX'
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:01:00.000000Z', 'AX', 20),
                                ('1970-01-01T00:02:00.000000Z', 'AX', 30),
                                ('1970-01-01T00:03:00.000000Z', 'AX', 40)
                            """
            );

            // Trade at 1m for sym 'AX'
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:01:00.000000Z', 'AX', 100)
                            """
            );

            // RANGE FROM 0m TO 2m STEP 1m gives offsets: 0, 60000000, 120000000 microseconds
            // For trade at 1m (60s):
            //   offset=0m: look at 1m+0=1m -> ASOF to price at 1m -> 20
            //   offset=1m: look at 1m+1m=2m -> ASOF to price at 2m -> 30
            //   offset=2m: look at 1m+2m=3m -> ASOF to price at 3m -> 40
            String sql = "SELECT h.offset / " + getMinutesDivisor() + " AS min_offs, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0m TO 2m STEP 1m AS h " +
                    "ORDER BY min_offs";

            // Verify results
            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            min_offs\tavg
                            0\t20.0
                            1\t30.0
                            2\t40.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithShortKey() throws Exception {
        assertHorizonJoinWithTypedKey("SHORT", "SHORT", "1", "2");
    }

    @Test
    public void testHorizonJoinWithSingleListNonZeroOffset() throws Exception {
        // Test single non-zero offset via LIST syntax
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 30),
                                ('1970-01-01T00:00:03.000000Z', 'AX', 40)
                            """
            );
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 100),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 200)
                            """
            );

            // LIST (1s) - single offset of 1 second
            // For trade at 1s: offset=1s -> ASOF to 2s -> 30
            // For trade at 2s: offset=1s -> ASOF to 3s -> 40
            // avg: (30+40)/2 = 35
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (1s) AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg
                            1\t35.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithSingleListOffset() throws Exception {
        // Test single offset via LIST syntax - exercises SingleOffsetHorizonTimestampIterator
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 30)
                            """
            );
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 100)
                            """
            );

            // LIST (0) - single zero offset
            // For trade at 1s: offset=0 -> ASOF to 1s -> 20
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0) AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg
                            0\t20.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithSingleNegativeListOffset() throws Exception {
        // Test single negative offset via LIST syntax
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 10),
                                ('1970-01-01T00:00:01.000000Z', 20),
                                ('1970-01-01T00:00:02.000000Z', 30),
                                ('1970-01-01T00:00:03.000000Z', 40)
                            """
            );
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:02.000000Z', 100),
                                ('1970-01-01T00:00:03.000000Z', 200)
                            """
            );

            // LIST (-1s) - single negative offset of -1 second
            // For trade at 2s: offset=-1s -> ASOF to 1s -> 20
            // For trade at 3s: offset=-1s -> ASOF to 2s -> 30
            // avg: 25, sum qty: 300
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p " +
                    "LIST (-1s) AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            -1\t25.0\t300.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithSingleOffsetAndFilter() throws Exception {
        // Test single offset with master table filter (exercises filtered path in SingleOffsetHorizonTimestampIterator)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:01.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:02.000000Z', 'BX', 100),
                                ('1970-01-01T00:00:03.000000Z', 'BX', 200)
                            """
            );
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 10),
                                ('1970-01-01T00:00:02.000000Z', 'AX', 20),
                                ('1970-01-01T00:00:03.000000Z', 'BX', 30)
                            """
            );

            // Single offset via LIST (0) with filter on AX
            // AX at 1s -> 20, AX at 2s -> 20 (still 20, no AX price at 2s)
            // avg: 20, sum qty: 30
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "LIST (0) AS h " +
                    "WHERE t.sym = 'AX' " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t20.0\t30.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithSingleOffsetWithoutOnClause() throws Exception {
        // Test single offset without ON clause
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 10),
                                ('1970-01-01T00:00:01.000000Z', 20),
                                ('1970-01-01T00:00:02.000000Z', 30)
                            """
            );
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 100),
                                ('1970-01-01T00:00:02.000000Z', 200)
                            """
            );

            // Single offset via LIST (0), no ON clause
            // For trade at 1s: offset=0 -> ASOF to 1s -> 20
            // For trade at 2s: offset=0 -> ASOF to 2s -> 30
            // avg: 25, sum qty: 300
            String sql = """
                    SELECT avg(p.price), sum(t.qty)
                    FROM trades AS t
                    HORIZON JOIN prices AS p
                    LIST (0) AS h
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg\tsum
                            25.0\t300.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithSlaveSymbolAsKey() throws Exception {
        // Test using a slave symbol as a grouping key
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (order_sym SYMBOL, ts #TIMESTAMP, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (price_sym SYMBOL, exchange SYMBOL, ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            // Insert orders for multiple symbols
            execute(
                    """
                            INSERT INTO orders VALUES
                                ('AAPL', '2000-01-01T00:00:01.000000Z', 100),
                                ('AAPL', '2000-01-01T00:00:02.000000Z', 200),
                                ('GOOG', '2000-01-01T00:00:03.000000Z', 150),
                                ('MSFT', '2000-01-01T00:00:04.000000Z', 300)
                            """
            );

            // Insert prices - different symbols on different exchanges
            // AAPL: NYSE at 0.5s, NASDAQ at 1.5s
            // GOOG: NASDAQ at 2.5s
            // MSFT: NYSE at 3.5s
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('AAPL', 'NYSE', '2000-01-01T00:00:00.500000Z', 100.0),
                                ('AAPL', 'NASDAQ', '2000-01-01T00:00:01.500000Z', 110.0),
                                ('GOOG', 'NASDAQ', '2000-01-01T00:00:02.500000Z', 200.0),
                                ('MSFT', 'NYSE', '2000-01-01T00:00:03.500000Z', 300.0)
                            """
            );

            // Group by slave symbol (p.exchange)
            // NYSE: AAPL order at 1s (price 100) + MSFT order at 4s (price 300) -> avg = 200, sum(qty) = 400
            // NASDAQ: AAPL order at 2s (price 110) + GOOG order at 3s (price 200) -> avg = 155, sum(qty) = 350
            assertQuery("""
                    SELECT p.exchange, sum(t.qty), avg(p.price)
                    FROM orders AS t
                    HORIZON JOIN prices AS p ON (t.order_sym = p.price_sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY p.exchange
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            exchange\tsum\tavg
                            NASDAQ\t350\t155.0
                            NYSE\t400\t200.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithStringKey() throws Exception {
        assertHorizonJoinWithTypedKey("STRING", "STRING", "'AAPL'", "'GOOG'");
    }

    @Test
    public void testHorizonJoinWithStringMasterSymbolSlaveKey() throws Exception {
        // Test HORIZON JOIN where master key column is STRING and slave key column is SYMBOL.
        // This should fall back to string-based comparison (no integer optimization).
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (ts #TIMESTAMP, sym STRING, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.500000Z', 'AAPL', 100.0),
                                ('1970-01-01T00:00:00.500000Z', 'GOOG', 150.0),
                                ('1970-01-01T00:00:01.500000Z', 'AAPL', 110.0),
                                ('1970-01-01T00:00:01.500000Z', 'GOOG', 160.0)
                            """
            );

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AAPL', 100),
                                ('1970-01-01T00:00:01.000000Z', 'GOOG', 200)
                            """
            );

            // At offset 0: AAPL->100, GOOG->150, avg=125
            // At offset 1s: AAPL->110, GOOG->160, avg=135
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t125.0\t300
                            1\t135.0\t300
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithStringMasterVarcharSlaveKey() throws Exception {
        assertHorizonJoinWithTypedKey("STRING", "VARCHAR", "'AAPL'", "'GOOG'");
    }

    @Test
    public void testHorizonJoinWithSymbolExpressionKey() throws Exception {
        // Test with an expression key that uses symbols from both LHS and RHS tables
        // This verifies that symbol table sources are properly initialized for key functions
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, category SYMBOL) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, region SYMBOL, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 'A', 'US', 10),
                                ('1970-01-01T00:00:00.000000Z', 'B', 'EU', 100),
                                ('1970-01-01T00:00:01.000000Z', 'A', 'US', 20),
                                ('1970-01-01T00:00:01.000000Z', 'B', 'EU', 200)
                            """
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'A', 'X'),
                                ('1970-01-01T00:00:01.000000Z', 'B', 'Y')
                            """
            );

            // Expression key combining symbols from LHS (t.category) and RHS (p.region):
            // concat(t.category, '-', p.region)
            //
            // For trade A (category='X') matching price (region='US') at offset 0s:
            //   key = 'X-US', avg(price) = 20
            // For trade A (category='X') matching price (region='US') at offset 1s:
            //   key = 'X-US', avg(price) = 20
            // For trade B (category='Y') matching price (region='EU') at offset 0s:
            //   key = 'Y-EU', avg(price) = 200
            // For trade B (category='Y') matching price (region='EU') at offset 1s:
            //   key = 'Y-EU', avg(price) = 200
            //
            // After aggregation:
            //   'X-US' -> avg(20, 20) = 20.0
            //   'Y-EU' -> avg(200, 200) = 200.0
            String sql = "SELECT concat(t.category, '-', p.region) AS combined_key, " +
                    "avg(p.price) AS avg_price " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "GROUP BY concat(t.category, '-', p.region) " +
                    "ORDER BY combined_key";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            combined_key\tavg_price
                            X-US\t20.0
                            Y-EU\t200.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithSymbolKey() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (sym SYMBOL, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY;", leftTableTimestampType.getTypeName());
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('sym1', '2000-01-01T00:00:00.000000Z'),
                                ('sym2', '2000-01-01T00:00:05.000000Z'),
                                ('sym3', '2000-01-01T00:00:10.000000Z')
                            """
            );
            executeWithRewriteTimestamp("CREATE TABLE prices (sym SYMBOL, bid DOUBLE, ask DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", rightTableTimestampType.getTypeName());
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('sym1', 1, 2, '2000-01-01T00:00:00.000000Z'),
                                ('sym2', 3, 4, '2000-01-01T00:00:05.000000Z'),
                                ('sym3', 5, 6, '2000-01-01T00:00:10.000000Z')
                            """
            );

            assertQuery("SELECT h.offset / " + getSecondsDivisor() + " AS sec_off, avg(p.bid), avg(p.ask) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_off")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_off\tavg\tavg1
                            0\t3.0\t4.0
                            1\t3.0\t4.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithSymbolMasterStringSlaveKey() throws Exception {
        // Test HORIZON JOIN where master key column is SYMBOL and slave key column is STRING.
        // This should fall back to string-based comparison (no integer optimization).
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (ts #TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym STRING, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.500000Z', 'AAPL', 100.0),
                                ('1970-01-01T00:00:00.500000Z', 'GOOG', 150.0),
                                ('1970-01-01T00:00:01.500000Z', 'AAPL', 110.0),
                                ('1970-01-01T00:00:01.500000Z', 'GOOG', 160.0)
                            """
            );

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AAPL', 100),
                                ('1970-01-01T00:00:01.000000Z', 'GOOG', 200)
                            """
            );

            // At offset 0: AAPL->100, GOOG->150, avg=125
            // At offset 1s: AAPL->110, GOOG->160, avg=135
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t125.0\t300
                            1\t135.0\t300
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithSymbolMasterVarcharSlaveKey() throws Exception {
        // Test HORIZON JOIN where master key column is SYMBOL and slave key column is VARCHAR.
        // This should fall back to varchar-based comparison (no integer optimization).
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (ts #TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym VARCHAR, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.500000Z', 'AAPL', 100.0),
                                ('1970-01-01T00:00:00.500000Z', 'GOOG', 150.0),
                                ('1970-01-01T00:00:01.500000Z', 'AAPL', 110.0),
                                ('1970-01-01T00:00:01.500000Z', 'GOOG', 160.0)
                            """
            );

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AAPL', 100),
                                ('1970-01-01T00:00:01.000000Z', 'GOOG', 200)
                            """
            );

            // At offset 0: AAPL->100, GOOG->150, avg=125
            // At offset 1s: AAPL->110, GOOG->160, avg=135
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t125.0\t300
                            1\t135.0\t300
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithSymbolTableSources() throws Exception {
        // Test that symbol tables from both left (master) and right (slave) tables
        // are correctly resolved when used as keys and in aggregate functions
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (order_sym SYMBOL, category SYMBOL, ts #TIMESTAMP, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (price_sym SYMBOL, exchange SYMBOL, ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            // Insert data with distinct symbol values
            execute(
                    """
                            INSERT INTO orders VALUES
                                ('AAPL', 'TECH', '2000-01-01T00:00:01.000000Z', 100),
                                ('AAPL', 'TECH', '2000-01-01T00:00:02.000000Z', 200),
                                ('GOOG', 'TECH', '2000-01-01T00:00:03.000000Z', 150),
                                ('MSFT', 'SOFT', '2000-01-01T00:00:04.000000Z', 300)
                            """
            );

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('AAPL', 'NYSE', '2000-01-01T00:00:00.500000Z', 100.0),
                                ('AAPL', 'NYSE', '2000-01-01T00:00:01.500000Z', 110.0),
                                ('AAPL', 'NASDAQ', '2000-01-01T00:00:02.500000Z', 120.0),
                                ('GOOG', 'NASDAQ', '2000-01-01T00:00:02.500000Z', 200.0),
                                ('MSFT', 'NYSE', '2000-01-01T00:00:03.500000Z', 300.0)
                            """
            );

            // Test 1: Left-hand symbol (order_sym) used as a grouping key
            // Right-hand symbol (exchange) used via first() aggregate
            assertQuery("""
                    SELECT t.order_sym, first(p.exchange), avg(p.price)
                    FROM orders AS t
                    HORIZON JOIN prices AS p ON (t.order_sym = p.price_sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.order_sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            order_sym\tfirst\tavg
                            AAPL\tNYSE\t105.0
                            GOOG\tNASDAQ\t200.0
                            MSFT\tNYSE\t300.0
                            """);

            // Test 2: Both left and right symbols in SELECT
            assertQuery("""
                    SELECT t.order_sym, t.category, first(p.exchange), avg(p.price)
                    FROM orders AS t
                    HORIZON JOIN prices AS p ON (t.order_sym = p.price_sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.order_sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            order_sym\tcategory\tfirst\tavg
                            AAPL\tTECH\tNYSE\t105.0
                            GOOG\tTECH\tNASDAQ\t200.0
                            MSFT\tSOFT\tNYSE\t300.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithSymbolTableSourcesFirstLast() throws Exception {
        // Test first() and last() aggregates on slave symbols
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (order_sym SYMBOL, ts #TIMESTAMP, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (price_sym SYMBOL, exchange SYMBOL, ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            // Insert orders - two orders for AAPL at different times
            execute(
                    """
                            INSERT INTO orders VALUES
                                ('AAPL', '2000-01-01T00:00:01.000000Z', 100),
                                ('AAPL', '2000-01-01T00:00:02.000000Z', 200)
                            """
            );

            // Insert prices - AAPL has NYSE then NASDAQ
            // Order at 1s will ASOF to price at 0.5s (NYSE)
            // Order at 2s will ASOF to price at 1.5s (NASDAQ)
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('AAPL', 'NYSE', '2000-01-01T00:00:00.500000Z', 100.0),
                                ('AAPL', 'NASDAQ', '2000-01-01T00:00:01.500000Z', 110.0)
                            """
            );

            // first() should return NYSE (from order at 1s)
            // last() should return NASDAQ (from order at 2s)
            assertQuery("""
                    SELECT t.order_sym, first(p.exchange), last(p.exchange)
                    FROM orders AS t
                    HORIZON JOIN prices AS p ON (t.order_sym = p.price_sym)
                    RANGE FROM 0s TO 0s STEP 1s AS h
                    ORDER BY t.order_sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            order_sym\tfirst\tlast
                            AAPL\tNYSE\tNASDAQ
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithUuidKey() throws Exception {
        assertHorizonJoinWithTypedKey("UUID", "UUID",
                "'11111111-1111-1111-1111-111111111111'", "'22222222-2222-2222-2222-222222222222'");
    }

    @Test
    public void testHorizonJoinWithVarcharKey() throws Exception {
        // Test HORIZON JOIN with VARCHAR column as ASOF JOIN key
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (ts #TIMESTAMP, sym VARCHAR, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym VARCHAR, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.500000Z', 'AAPL', 100.0),
                                ('1970-01-01T00:00:00.500000Z', 'GOOG', 200.0),
                                ('1970-01-01T00:00:01.500000Z', 'AAPL', 110.0),
                                ('1970-01-01T00:00:01.500000Z', 'GOOG', 210.0)
                            """
            );

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AAPL', 100),
                                ('1970-01-01T00:00:01.000000Z', 'GOOG', 200)
                            """
            );

            // At offset 0: AAPL->100, GOOG->200, avg=150
            // At offset 1s: AAPL->110, GOOG->210, avg=160
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t150.0\t300
                            1\t160.0\t300
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithVarcharMasterStringSlaveKey() throws Exception {
        assertHorizonJoinWithTypedKey("VARCHAR", "STRING", "'AAPL'", "'GOOG'");
    }

    @Test
    public void testHorizonJoinWithoutOnClause() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            // Insert test data
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 10),
                                ('1970-01-01T00:00:01.000000Z', 20),
                                ('1970-01-01T00:00:02.000000Z', 30),
                                ('1970-01-01T00:00:03.000000Z', 40)
                            """
            );
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 100)
                            """
            );

            // HORIZON JOIN without ON clause - ASOF by timestamp only
            // RANGE FROM 0s TO 2s STEP 1s gives offsets: 0, 1000000, 2000000 microseconds
            // For trade at 1s:
            //   offset=0: look at 1s+0=1s -> ASOF to price at 1s -> 20
            //   offset=1s: look at 1s+1s=2s -> ASOF to price at 2s -> 30
            //   offset=2s: look at 1s+2s=3s -> ASOF to price at 3s -> 40
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p " +
                    "RANGE FROM 0s TO 2s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg
                            0\t20.0
                            1\t30.0
                            2\t40.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithoutOnClauseMultipleMasterRows() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            // Prices at 0s, 1s, 2s, 3s, 4s
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 10),
                                ('1970-01-01T00:00:01.000000Z', 20),
                                ('1970-01-01T00:00:02.000000Z', 30),
                                ('1970-01-01T00:00:03.000000Z', 40),
                                ('1970-01-01T00:00:04.000000Z', 50)
                            """
            );
            // Trades at 1s and 2s
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 100),
                                ('1970-01-01T00:00:02.000000Z', 200)
                            """
            );

            // HORIZON JOIN without ON clause with multiple master rows
            // For trade at 1s with offset 0: ASOF to 1s -> 20
            // For trade at 1s with offset 1s: ASOF to 2s -> 30
            // For trade at 2s with offset 0: ASOF to 2s -> 30
            // For trade at 2s with offset 1s: ASOF to 3s -> 40
            // avg at offset 0: (20+30)/2 = 25
            // avg at offset 1s: (30+40)/2 = 35
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t25.0\t300.0
                            1\t35.0\t300.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithoutOnClauseNegativeOffsets() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            // Prices at 0s, 1s, 2s, 3s
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 10),
                                ('1970-01-01T00:00:01.000000Z', 20),
                                ('1970-01-01T00:00:02.000000Z', 30),
                                ('1970-01-01T00:00:03.000000Z', 40)
                            """
            );
            // Trade at 2s
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:02.000000Z', 100)
                            """
            );

            // HORIZON JOIN without ON clause with negative offsets
            // For trade at 2s:
            //   offset=-1s: look at 2s-1s=1s -> ASOF to price at 1s -> 20
            //   offset=0: look at 2s -> ASOF to price at 2s -> 30
            //   offset=1s: look at 2s+1s=3s -> ASOF to price at 3s -> 40
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p " +
                    "RANGE FROM -1s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg
                            -1\t20.0
                            0\t30.0
                            1\t40.0
                            """);
        });
    }

    @Test
    public void testHorizonJoinWithoutOnClauseWithFilter() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            // Prices at 0s, 1s, 2s, 3s, 4s
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:00.000000Z', 10),
                                ('1970-01-01T00:00:01.000000Z', 20),
                                ('1970-01-01T00:00:02.000000Z', 30),
                                ('1970-01-01T00:00:03.000000Z', 40),
                                ('1970-01-01T00:00:04.000000Z', 50)
                            """
            );
            // Trades at 1s (qty=100), 2s (qty=200), 3s (qty=150)
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 100),
                                ('1970-01-01T00:00:02.000000Z', 200),
                                ('1970-01-01T00:00:03.000000Z', 150)
                            """
            );

            // Filter to only trades with qty > 100 (2s and 3s)
            // For trade at 2s with offset 0: ASOF to 2s -> 30
            // For trade at 3s with offset 0: ASOF to 3s -> 40
            // avg at offset 0: (30+40)/2 = 35
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h " +
                    "WHERE t.qty > 100 " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t35.0\t350.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinAllSymbolsMissing() throws Exception {
        // All master symbols have no match in either slave → NULL aggregates per symbol
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'B', 20.0)
                            """
            );
            // Slaves have only symbol C — no overlap with master
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'C', 100.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 'C', 101.0)
                            """
            );

            assertQuery("SELECT t.sym, avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "LIST (0) AS h " +
                    "GROUP BY t.sym " +
                    "ORDER BY t.sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tavg_bid\tavg_ask
                            A\tnull\tnull
                            B\tnull\tnull
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinArrayColumnWithNullSlave() throws Exception {
        // Multi-slave counterpart of testHorizonJoinEmptySlaveWithArrayColumn.
        // Verifies that accessing array elements on a null slave record returns NaN.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, arr DOUBLE[]) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:01.000000Z', 'AX', 100)
                            """
            );
            // bids is empty — ASOF JOIN will not find a match
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('1970-01-01T00:00:00.500000Z', 'AX', 50.0)
                            """
            );

            assertQuery("""
                    SELECT avg(b.arr[1]), avg(a.ask), sum(t.qty)
                    FROM trades AS t
                    HORIZON JOIN bids AS b ON (t.sym = b.sym)
                    HORIZON JOIN asks AS a ON (t.sym = a.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg\tavg1\tsum
                            null\t50.0\t100.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinBasic() throws Exception {
        // Two slaves with same ON key, LIST offsets
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'A', 20.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T00:00:01.500000Z', 'A', 150.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 101.0),
                                ('2024-01-01T00:00:01.500000Z', 'A', 151.0)
                            """
            );

            // At offset 0:
            //   Trade 1 (ts=1s): bid ASOF = 100.0, ask ASOF = 101.0
            //   Trade 2 (ts=2s): bid ASOF = 150.0, ask ASOF = 151.0
            // avg(bid) = (100+150)/2 = 125, avg(ask) = (101+151)/2 = 126
            String sql = """
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask
                    FROM trades AS t
                    HORIZON JOIN bids AS b ON (t.sym = b.sym)
                    HORIZON JOIN asks AS a ON (t.sym = a.sym)
                        LIST (0) AS h
                    """;

            StringSink planSink = new StringSink();
            try (
                    RecordCursorFactory planFactory = select("EXPLAIN " + sql);
                    RecordCursor cursor = planFactory.getCursor(sqlExecutionContext)
            ) {
                CursorPrinter.println(cursor, planFactory.getMetadata(), planSink);
            }
            if (isBatchEngine()) {
                // BATCH renders multi-slave Horizon Join in tabular format referencing both bids and asks.
                TestUtils.assertContains(planSink, "Horizon Join");
                TestUtils.assertContains(planSink, "bids");
                TestUtils.assertContains(planSink, "asks");
            } else {
                TestUtils.assertContains(planSink, getMultiHorizonJoinPlanType());
                TestUtils.assertContains(planSink, "tables: 2");
            }

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_bid\tavg_ask
                            125.0\t126.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinBothNotKeyed() throws Exception {
        // Both slaves are non-keyed (no ON clause) → timestamp-only ASOF
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 20.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 100.0),
                                ('2024-01-01T00:00:01.500000Z', 150.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 101.0),
                                ('2024-01-01T00:00:01.500000Z', 151.0)
                            """
            );

            // At offset 0:
            //   Trade at 1s: bid ASOF = 100.0, ask ASOF = 101.0
            //   Trade at 2s: bid ASOF = 150.0, ask ASOF = 151.0
            // avg(bid) = 125, avg(ask) = 126
            String sql = """
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask
                    FROM trades AS t
                    HORIZON JOIN bids AS b
                    HORIZON JOIN asks AS a
                        LIST (0) AS h
                    """;

            StringSink planSink = new StringSink();
            try (
                    RecordCursorFactory planFactory = select("EXPLAIN " + sql);
                    RecordCursor cursor = planFactory.getCursor(sqlExecutionContext)
            ) {
                CursorPrinter.println(cursor, planFactory.getMetadata(), planSink);
            }
            if (isBatchEngine()) {
                // BATCH renders multi-slave Horizon Join in tabular format referencing both bids and asks.
                TestUtils.assertContains(planSink, "Horizon Join");
                TestUtils.assertContains(planSink, "bids");
                TestUtils.assertContains(planSink, "asks");
            } else {
                TestUtils.assertContains(planSink, getMultiHorizonJoinPlanType());
                TestUtils.assertContains(planSink, "tables: 2");
            }

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_bid\tavg_ask
                            125.0\t126.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinBothSlavesEmpty() throws Exception {
        // Both slaves empty, keyed → slave aggregates are NULL
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'B', 20.0)
                            """
            );

            assertQuery("SELECT t.sym, avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask, sum(t.qty) AS sum_qty " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "LIST (0) AS h " +
                    "GROUP BY t.sym " +
                    "ORDER BY t.sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tavg_bid\tavg_ask\tsum_qty
                            A\tnull\tnull\t10.0
                            B\tnull\tnull\t20.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinBothSlavesEmptyNotKeyed() throws Exception {
        // Both slaves empty, non-keyed → single row with NULL slave aggregates
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 10.0)
                            """
            );

            assertQuery("""
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask, sum(t.qty) AS sum_qty
                    FROM trades AS t
                    HORIZON JOIN bids AS b
                    HORIZON JOIN asks AS a
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_bid\tavg_ask\tsum_qty
                            null\tnull\t10.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinCrossSlaveExpression() throws Exception {
        // Aggregate expression combining columns from different slaves: avg(a.ask + b.bid).
        // Also verifies NULL propagation when one slave has no match (NaN + value = NaN,
        // which avg() skips).
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'B', 20.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T00:00:01.500000Z', 'B', 200.0)
                            """
            );
            // Asks has only symbol A — B has no ask match
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 50.0)
                            """
            );

            // At offset 0:
            //   Trade A (ts=1s): bid=100.0, ask=50.0 → bid+ask = 150.0
            //   Trade B (ts=2s): bid=200.0, ask=NaN  → bid+ask = NaN (skipped by avg)
            // avg(b.bid + a.ask) = 150.0 / 1 = 150.0
            // avg(b.bid) = (100+200)/2 = 150.0
            assertQuery("""
                    SELECT avg(b.bid + a.ask) AS avg_spread, avg(b.bid) AS avg_bid
                    FROM trades AS t
                    HORIZON JOIN bids AS b ON (t.sym = b.sym)
                    HORIZON JOIN asks AS a ON (t.sym = a.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_spread\tavg_bid
                            150.0\t150.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinDifferentKeyColumns() throws Exception {
        // Each slave uses a different ON key column from the master
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, exchange SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE fees (ts #TIMESTAMP, exchange SYMBOL, fee DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 'NYSE', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'B', 'LSE', 20.0)
                            """
            );
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T00:00:00.500000Z', 'B', 200.0)
                            """
            );
            execute(
                    """
                            INSERT INTO fees VALUES
                                ('2024-01-01T00:00:00.500000Z', 'NYSE', 0.01),
                                ('2024-01-01T00:00:00.500000Z', 'LSE', 0.02)
                            """
            );

            // At offset 0:
            //   Trade 1 (sym=A, exchange=NYSE): price=100.0, fee=0.01
            //   Trade 2 (sym=B, exchange=LSE):  price=200.0, fee=0.02
            // avg(price)=150, avg(fee)=0.015
            assertQuery("""
                    SELECT avg(p.price) AS avg_price, avg(f.fee) AS avg_fee
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    HORIZON JOIN fees AS f ON (t.exchange = f.exchange)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_price\tavg_fee
                            150.0\t0.015
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinDifferentSlaveTimestampTypes() throws Exception {
        // Each source has a distinct timestamp type: master=TIMESTAMP_NS, slave0=TIMESTAMP, slave1=TIMESTAMP_NS.
        // This exercises per-slave timestamp scaling where each slave has a different scale factor.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP_NS, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)");
            execute("CREATE TABLE bids (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)");
            execute("CREATE TABLE asks (ts TIMESTAMP_NS, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)");

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'A', 20.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T00:00:01.500000Z', 'A', 150.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 101.0),
                                ('2024-01-01T00:00:01.500000Z', 'A', 151.0)
                            """
            );

            // At offset 0:
            //   Trade 1 (ts=1s): bid ASOF = 100.0, ask ASOF = 101.0
            //   Trade 2 (ts=2s): bid ASOF = 150.0, ask ASOF = 151.0
            // avg(bid) = 125, avg(ask) = 126
            assertQuery("""
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask
                    FROM trades AS t
                    HORIZON JOIN bids AS b ON (t.sym = b.sym)
                    HORIZON JOIN asks AS a ON (t.sym = a.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_bid\tavg_ask
                            125.0\t126.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinDifferentTimestampTypes() throws Exception {
        // Slaves with different timestamp types exercise per-slave timestamp scaling
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)");
            execute("CREATE TABLE bids (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)");
            execute("CREATE TABLE asks (ts TIMESTAMP_NS, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)");

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'A', 20.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T00:00:01.500000Z', 'A', 150.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 101.0),
                                ('2024-01-01T00:00:01.500000Z', 'A', 151.0)
                            """
            );

            // At offset 0:
            //   Trade 1 (ts=1s): bid ASOF = 100.0, ask ASOF = 101.0
            //   Trade 2 (ts=2s): bid ASOF = 150.0, ask ASOF = 151.0
            // avg(bid) = 125, avg(ask) = 126
            assertQuery("""
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask
                    FROM trades AS t
                    HORIZON JOIN bids AS b ON (t.sym = b.sym)
                    HORIZON JOIN asks AS a ON (t.sym = a.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_bid\tavg_ask
                            125.0\t126.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinEmptyMasterKeyed() throws Exception {
        // Empty master table with two keyed slaves → no output rows
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 100.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 101.0)
                            """
            );

            assertQuery("SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "LIST (0, 1s) AS h " +
                    "GROUP BY sec_offs " +
                    "ORDER BY sec_offs")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg_bid\tavg_ask
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinEmptyMasterNotKeyed() throws Exception {
        // Empty master table, non-keyed multi-slave → single row of NULLs
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:01.000000Z', 100.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:01.000000Z', 101.0)
                            """
            );

            assertQuery("""
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask
                    FROM trades AS t
                    HORIZON JOIN bids AS b
                    HORIZON JOIN asks AS a
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_bid\tavg_ask
                            null\tnull
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinExpressionKey() throws Exception {
        // GROUP BY expression involving columns from master and horizon pseudo-table
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:05.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:05.000000Z', 'B', 20.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:04.000000Z', 'A', 100.0),
                                ('2024-01-01T00:00:04.000000Z', 'B', 200.0),
                                ('2024-01-01T00:00:06.000000Z', 'A', 110.0),
                                ('2024-01-01T00:00:06.000000Z', 'B', 210.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:04.000000Z', 'A', 101.0),
                                ('2024-01-01T00:00:04.000000Z', 'B', 201.0),
                                ('2024-01-01T00:00:06.000000Z', 'A', 111.0),
                                ('2024-01-01T00:00:06.000000Z', 'B', 211.0)
                            """
            );

            // GROUP BY expression: t.sym || '_' || (h.offset / divisor)
            // offsets: 0, 2s
            // At offset 0 (horizon=5s):
            //   A: bid=100, ask=101; B: bid=200, ask=201
            // At offset 2s (horizon=7s):
            //   A: bid=110, ask=111; B: bid=210, ask=211
            // Keys: A_0, A_2, B_0, B_2
            assertQuery("SELECT t.sym || '_' || (h.offset / " + getSecondsDivisor() + ") AS k, " +
                    "avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "LIST (0, 2s) AS h " +
                    "GROUP BY k " +
                    "ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tavg_bid\tavg_ask
                            A_0\t100.0\t101.0
                            A_2\t110.0\t111.0
                            B_0\t200.0\t201.0
                            B_2\t210.0\t211.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinFilterPreservedOnParallelismDowngrade() throws Exception {
        // Multi-slave counterpart of testHorizonJoinFilterPreservedOnParallelismDowngrade.
        // When the multi-slave parallel path steals a filter but parallelism is
        // downgraded (e.g., count_distinct(varchar)), the filter must still be applied.
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);

            executeWithRewriteTimestamp(
                    "CREATE TABLE orders (order_sym SYMBOL, ts #TIMESTAMP, label VARCHAR, qty LONG) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE bids (bid_sym SYMBOL, ts #TIMESTAMP, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE asks (ask_sym SYMBOL, ts #TIMESTAMP, ask DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO orders VALUES
                                ('AAPL', '2000-01-01T00:00:01.000000Z', 'a1', 100),
                                ('AAPL', '2000-01-01T00:00:02.000000Z', 'a2', 200),
                                ('GOOG', '2000-01-01T00:00:03.000000Z', 'g1', 150)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('AAPL', '2000-01-01T00:00:00.500000Z', 100.0),
                                ('AAPL', '2000-01-01T00:00:01.500000Z', 110.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('AAPL', '2000-01-01T00:00:00.500000Z', 101.0),
                                ('AAPL', '2000-01-01T00:00:01.500000Z', 111.0)
                            """
            );

            // concat() forces a Java filter, count_distinct(varchar) forces ST path.
            // Only AAPL orders pass the filter.
            assertQuery("""
                    SELECT t.order_sym, count_distinct(t.label), sum(t.qty)
                    FROM orders AS t
                    HORIZON JOIN bids AS b ON (t.order_sym = b.bid_sym)
                    HORIZON JOIN asks AS a ON (t.order_sym = a.ask_sym)
                        RANGE FROM 0s TO 0s STEP 1s AS h
                    WHERE concat(t.order_sym, '_0') = 'AAPL_0'
                    ORDER BY t.order_sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            order_sym\tcount_distinct\tsum
                            AAPL\t2\t300
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinHorizonTimestamp() throws Exception {
        // Verifies that h.timestamp resolves correctly through TemporalJoinBinder.bindHorizonJoin.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 101.0)
                            """
            );

            // Use h.timestamp in the SELECT to verify it resolves
            assertQuery("""
                    SELECT min(h.timestamp), max(h.timestamp), avg(b.bid) AS avg_bid
                    FROM trades AS t
                    HORIZON JOIN bids AS b ON (t.sym = b.sym)
                    HORIZON JOIN asks AS a ON (t.sym = a.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceExpectedMasterTimestamp(
                            """
                                    min\tmax\tavg_bid
                                    2024-01-01T00:00:01.000000Z\t2024-01-01T00:00:01.000000Z\t100.0
                                    """
                    ));
        });
    }

    @Test
    public void testMultiHorizonJoinKeyedAdaptiveScanSwitch() throws Exception {
        // Multi-slave counterpart of testHorizonJoinKeyedAdaptiveScanSwitch.
        // Tests that the per-slave adaptive backward-to-forward scan switch
        // produces correct results with two slaves sharing the same key pattern.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE volumes (ts #TIMESTAMP, sym SYMBOL, vol DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );

            // 20,000 rows each: RARE at row 0, A everywhere else.
            execute(
                    """
                            INSERT INTO prices
                            SELECT dateadd('u', (x - 1)::int, '2024-01-01T00:00:00.000000Z'),
                                   CASE WHEN x = 1 THEN 'RARE' ELSE 'A' END,
                                   CASE WHEN x = 1 THEN 100.0 ELSE 1.0 END
                            FROM long_sequence(20_000)
                            """
            );
            execute(
                    """
                            INSERT INTO volumes
                            SELECT dateadd('u', (x - 1)::int, '2024-01-01T00:00:00.000000Z'),
                                   CASE WHEN x = 1 THEN 'RARE' ELSE 'A' END,
                                   CASE WHEN x = 1 THEN 500.0 ELSE 10.0 END
                            FROM long_sequence(20_000)
                            """
            );

            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );

            // 13 trades alternating A/RARE, spaced 1,500us apart.
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:00.001500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.003000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.004500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.006000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.007500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.009000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.010500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.012000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.013500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.015000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.016500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.018000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.019500Z', 'A', 1.0)
                            """
            );

            assertQuery("""
                    SELECT t.sym, count() AS n, avg(p.price) AS avg_price, avg(v.vol) AS avg_vol
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    HORIZON JOIN volumes AS v ON (t.sym = v.sym)
                        LIST (0) AS h
                    GROUP BY t.sym
                    ORDER BY t.sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tn\tavg_price\tavg_vol
                            A\t7\t1.0\t10.0
                            RARE\t6\t100.0\t500.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinKeyedAdaptiveScanSwitchCrossPartition() throws Exception {
        // Multi-slave counterpart of testHorizonJoinKeyedAdaptiveScanSwitchCrossPartition.
        // Tests the absolute threshold path for adaptive scan switch with two slaves
        // when ASOF positions cross partition boundaries.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_ABSOLUTE_THRESHOLD, 64);
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_MIN_GAP, Long.MAX_VALUE);
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_SWITCH_FACTOR, Long.MAX_VALUE);

            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE volumes (ts #TIMESTAMP, sym SYMBOL, vol DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );

            // 1,500 rows across 3 hours. RARE at row 0, A everywhere else.
            execute(
                    """
                            INSERT INTO prices
                            SELECT dateadd('s', ((x - 1) % 500)::int, dateadd('h', ((x - 1) / 500)::int, '2024-01-01T00:00:00.000000Z')),
                                   CASE WHEN x = 1 THEN 'RARE' ELSE 'A' END,
                                   CASE WHEN x = 1 THEN 100.0 ELSE 1.0 END
                            FROM long_sequence(1500)
                            """
            );
            execute(
                    """
                            INSERT INTO volumes
                            SELECT dateadd('s', ((x - 1) % 500)::int, dateadd('h', ((x - 1) / 500)::int, '2024-01-01T00:00:00.000000Z')),
                                   CASE WHEN x = 1 THEN 'RARE' ELSE 'A' END,
                                   CASE WHEN x = 1 THEN 500.0 ELSE 10.0 END
                            FROM long_sequence(1500)
                            """
            );

            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );

            // Trades span across partition boundaries.
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:04:00.000000Z', 'A', 1.0),
                                ('2024-01-01T00:08:00.000000Z', 'RARE', 1.0),
                                ('2024-01-01T01:04:00.000000Z', 'A', 1.0),
                                ('2024-01-01T01:08:00.000000Z', 'RARE', 1.0),
                                ('2024-01-01T02:04:00.000000Z', 'A', 1.0),
                                ('2024-01-01T02:08:00.000000Z', 'RARE', 1.0)
                            """
            );

            assertQuery("""
                    SELECT t.sym, count() AS n, avg(p.price) AS avg_price, avg(v.vol) AS avg_vol
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    HORIZON JOIN volumes AS v ON (t.sym = v.sym)
                        LIST (0) AS h
                    GROUP BY t.sym
                    ORDER BY t.sym
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tn\tavg_price\tavg_vol
                            A\t3\t1.0\t10.0
                            RARE\t3\t100.0\t500.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinKeyedLong256AggregatesOnMissingSymbol() throws Exception {
        // Multi-slave counterpart of testHorizonJoinKeyedLong256AggregatesOnMissingSymbol:
        // two HORIZON JOIN clauses route to MultiHorizonJoinRecord, whose getLong256A/B must
        // return the NULL_LONG256 sentinel (not Java null) for a master symbol with no slave
        // match, or the LONG256 aggregate reduce path NPEs. Symbol B is absent from both slaves.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, val LONG256) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE quotes (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'B', 20.0),
                                ('2024-01-01T00:00:03.000000Z', 'A', 30.0),
                                ('2024-01-01T00:00:04.000000Z', 'C', 40.0)
                            """
            );
            // Neither slave carries B, so B's master row has no ASOF match and its
            // LONG256 aggregates read an absent slave record on the multi-slave path.
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 0x10),
                                ('2024-01-01T00:00:00.500000Z', 'C', 0x30),
                                ('2024-01-01T00:00:02.500000Z', 'A', 0x15),
                                ('2024-01-01T00:00:03.500000Z', 'C', 0x35)
                            """
            );
            execute(
                    """
                            INSERT INTO quotes VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.500000Z', 'C', 3.0),
                                ('2024-01-01T00:00:02.500000Z', 'A', 1.5),
                                ('2024-01-01T00:00:03.500000Z', 'C', 3.5)
                            """
            );

            String sql = "SELECT t.sym, count(p.val) AS n, first(p.val) AS fst, last(p.val) AS lst, sum(p.val) AS s, sum(q.bid) AS qb " +
                    "FROM trades AS t " +
                    "HORIZON JOIN prices AS p ON (t.sym = p.sym) " +
                    "HORIZON JOIN quotes AS q ON (t.sym = q.sym) " +
                    "LIST (0) AS h " +
                    "GROUP BY t.sym " +
                    "ORDER BY t.sym";

            for (boolean parallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(parallel);
                assertQuery(sql)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                sym\tn\tfst\tlst\ts\tqb
                                A\t2\t0x10\t0x15\t0x25\t2.5
                                B\t0\t\t\t\tnull
                                C\t1\t0x35\t0x35\t0x35\t3.5
                                """);
            }
        });
    }

    @Test
    public void testMultiHorizonJoinKeyedWithMultipleOffsets() throws Exception {
        // Two slaves, keyed, with multiple offsets
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:05.000000Z', 'A', 10.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:04.000000Z', 'A', 100.0),
                                ('2024-01-01T00:00:06.000000Z', 'A', 200.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:04.000000Z', 'A', 101.0),
                                ('2024-01-01T00:00:06.000000Z', 'A', 201.0)
                            """
            );

            // offsets: -2s, 0, 2s
            // Trade at ts=5s:
            //   offset -2s (horizon=3s): bid ASOF=null, ask ASOF=null
            //   offset  0s (horizon=5s): bid ASOF=100.0 (at 4s), ask ASOF=101.0 (at 4s)
            //   offset  2s (horizon=7s): bid ASOF=200.0 (at 6s), ask ASOF=201.0 (at 6s)
            assertQuery("SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "LIST (-2s, 0, 2s) AS h " +
                    "GROUP BY sec_offs " +
                    "ORDER BY sec_offs")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg_bid\tavg_ask
                            -2\tnull\tnull
                            0\t100.0\t101.0
                            2\t200.0\t201.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinLimitOnMaster() throws Exception {
        // LIMIT on master forces the ST path (no page frames)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'A', 20.0),
                                ('2024-01-01T00:00:03.000000Z', 'A', 30.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T00:00:01.500000Z', 'A', 150.0),
                                ('2024-01-01T00:00:02.500000Z', 'A', 200.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 101.0),
                                ('2024-01-01T00:00:01.500000Z', 'A', 151.0),
                                ('2024-01-01T00:00:02.500000Z', 'A', 201.0)
                            """
            );

            // LIMIT 2 on master → only first 2 trades processed (ST path)
            // At offset 0:
            //   Trade 1 (ts=1s): bid=100.0, ask=101.0
            //   Trade 2 (ts=2s): bid=150.0, ask=151.0
            // avg(bid) = 125, avg(ask) = 126
            assertQuery("""
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask
                    FROM (SELECT * FROM trades LIMIT 2) AS t
                    HORIZON JOIN bids AS b ON (t.sym = b.sym)
                    HORIZON JOIN asks AS a ON (t.sym = a.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_bid\tavg_ask
                            125.0\t126.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinLimitOnMasterNotKeyed() throws Exception {
        // LIMIT on master forces the ST path; no ON clause exercises MultiHorizonJoinNotKeyedRecordCursorFactory
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE bids (ts #TIMESTAMP, bid DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE asks (ts #TIMESTAMP, ask DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'A', 20.0),
                                ('2024-01-01T00:00:03.000000Z', 'A', 30.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 100.0),
                                ('2024-01-01T00:00:01.500000Z', 150.0),
                                ('2024-01-01T00:00:02.500000Z', 200.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 101.0),
                                ('2024-01-01T00:00:01.500000Z', 151.0),
                                ('2024-01-01T00:00:02.500000Z', 201.0)
                            """
            );

            // LIMIT 2 on master → only first 2 trades processed (ST path, not-keyed)
            // At offset 0:
            //   Trade 1 (ts=1s): bid=100.0, ask=101.0
            //   Trade 2 (ts=2s): bid=150.0, ask=151.0
            // avg(bid) = 125, avg(ask) = 126
            assertQuery("""
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask
                    FROM (SELECT * FROM trades LIMIT 2) AS t
                    HORIZON JOIN bids AS b
                    HORIZON JOIN asks AS a
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_bid\tavg_ask
                            125.0\t126.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinMasterKeySharedByTwoKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE h (a SYMBOL, b SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE hv (v VARCHAR, sym SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO h VALUES
                        ('X', 'yy', 7, '2024-01-01T00:00:00'),
                        ('zz', 'X', 8, '2024-01-01T00:00:00'),
                        ('X', 'X', 1, '2024-01-01T00:00:01')
                    """);
            execute("INSERT INTO hv VALUES ('X', 'X', 2, '2024-01-01T00:00:01')");
            execute("INSERT INTO m VALUES ('X', '2024-01-01T00:00:10')");
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery("""
                        SELECT h.offset, avg(q.px) q_px, avg(r.px) r_px
                        FROM m
                        HORIZON JOIN h q ON (m.s = q.a AND m.s = q.b)
                        HORIZON JOIN hv r ON (m.s = r.v AND m.s = r.sym)
                        LIST (0s) AS h
                        GROUP BY h.offset
                        """)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                offset\tq_px\tr_px
                                0\t1.0\t2.0
                                """);
            }
        });
    }

    @Test
    public void testMultiHorizonJoinMasterNoDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades_nots (ts TIMESTAMP, sym SYMBOL, qty DOUBLE)");
            executeWithRewriteTimestamp(
                    "CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            assertQuery("""
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask
                    FROM trades_nots AS t
                    HORIZON JOIN bids AS b ON (t.sym = b.sym)
                    HORIZON JOIN asks AS a ON (t.sym = a.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .fails(74, "left side of time series join has no timestamp");
        });
    }

    @Test
    public void testMultiHorizonJoinMissingRangeOrList() throws Exception {
        // Multiple HORIZON JOINs without RANGE/LIST on any of them
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE t3 (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(t2.sym) " +
                    "FROM t1 " +
                    "HORIZON JOIN t2 ON (t1.sym = t2.sym) " +
                    "HORIZON JOIN t3 ON (t1.sym = t3.sym)")
                    .noLeakCheck()
                    .fails(27, "HORIZON JOIN requires offset configuration (RANGE or LIST)");
        });
    }

    @Test
    public void testMultiHorizonJoinMixedKeyedAndNotKeyed() throws Exception {
        // One keyed slave, one not-keyed (timestamp-only ASOF)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE rates (ts #TIMESTAMP, rate DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0)
                            """
            );
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0)
                            """
            );
            execute(
                    """
                            INSERT INTO rates VALUES
                                ('2024-01-01T00:00:00.500000Z', 1.5)
                            """
            );

            // prices is keyed (ON sym), rates is not keyed (timestamp-only ASOF)
            assertQuery("""
                    SELECT avg(p.price) AS avg_price, avg(r.rate) AS avg_rate
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    HORIZON JOIN rates AS r
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_price\tavg_rate
                            100.0\t1.5
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinMixedKeyedAndNotKeyedThreeSlaves() throws Exception {
        // Three slaves: two keyed (ON sym), one not-keyed (timestamp-only ASOF)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE rates (ts #TIMESTAMP, rate DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'B', 20.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T00:00:01.500000Z', 'B', 150.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 101.0),
                                ('2024-01-01T00:00:01.500000Z', 'B', 151.0)
                            """
            );
            execute(
                    """
                            INSERT INTO rates VALUES
                                ('2024-01-01T00:00:00.500000Z', 1.5),
                                ('2024-01-01T00:00:01.500000Z', 2.5)
                            """
            );

            // bids and asks are keyed (ON sym), rates is not-keyed (timestamp-only ASOF)
            // At offset 0:
            //   Trade A (ts=1s): bid=100.0, ask=101.0, rate=1.5
            //   Trade B (ts=2s): bid=150.0, ask=151.0, rate=2.5
            // avg(bid) = 125, avg(ask) = 126, avg(rate) = 2.0
            assertQuery("""
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask, avg(r.rate) AS avg_rate
                    FROM trades AS t
                    HORIZON JOIN bids AS b ON (t.sym = b.sym)
                    HORIZON JOIN asks AS a ON (t.sym = a.sym)
                    HORIZON JOIN rates AS r
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_bid\tavg_ask\tavg_rate
                            125.0\t126.0\t2.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinMultiPartition() throws Exception {
        // Slaves span multiple partitions; ASOF lookups cross partition boundaries
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );

            // Master: trades on day 1 and day 2
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-02T00:00:01.000000Z', 'A', 20.0)
                            """
            );
            // Bids: data in both partitions
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T12:00:00.000000Z', 'A', 150.0),
                                ('2024-01-02T00:00:00.500000Z', 'A', 200.0)
                            """
            );
            // Asks: only day 1 data — day 2 trade must ASOF back to day 1
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 101.0),
                                ('2024-01-01T12:00:00.000000Z', 'A', 151.0)
                            """
            );

            // At offset 0:
            //   Trade day1 (1s): bid ASOF=100.0 (day1 0.5s), ask ASOF=101.0 (day1 0.5s)
            //   Trade day2 (1s): bid ASOF=200.0 (day2 0.5s), ask ASOF=151.0 (day1 12h, cross-partition)
            // avg(bid) = (100+200)/2 = 150, avg(ask) = (101+151)/2 = 126
            assertQuery("""
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask
                    FROM trades AS t
                    HORIZON JOIN bids AS b ON (t.sym = b.sym)
                    HORIZON JOIN asks AS a ON (t.sym = a.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_bid\tavg_ask
                            150.0\t126.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinMultipleAggregates() throws Exception {
        // Multiple aggregate functions across multiple slaves
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'A', 20.0),
                                ('2024-01-01T00:00:03.000000Z', 'A', 30.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T00:00:01.500000Z', 'A', 200.0),
                                ('2024-01-01T00:00:02.500000Z', 'A', 300.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 101.0),
                                ('2024-01-01T00:00:01.500000Z', 'A', 201.0),
                                ('2024-01-01T00:00:02.500000Z', 'A', 301.0)
                            """
            );

            // At offset 0:
            //   Trade at 1s: bid=100, ask=101
            //   Trade at 2s: bid=200, ask=201
            //   Trade at 3s: bid=300, ask=301
            // min(bid)=100, max(bid)=300, sum(bid)=600
            // min(ask)=101, max(ask)=301, count=3
            assertQuery("""
                    SELECT min(b.bid) AS min_bid, max(b.bid) AS max_bid, sum(b.bid) AS sum_bid,
                           min(a.ask) AS min_ask, max(a.ask) AS max_ask, count() AS n
                    FROM trades AS t
                    HORIZON JOIN bids AS b ON (t.sym = b.sym)
                    HORIZON JOIN asks AS a ON (t.sym = a.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            min_bid\tmax_bid\tsum_bid\tmin_ask\tmax_ask\tn
                            100.0\t300.0\t600.0\t101.0\t301.0\t3
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinMultipleSymbols() throws Exception {
        // Multiple distinct symbols across master and slaves with GROUP BY sym
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'B', 20.0),
                                ('2024-01-01T00:00:03.000000Z', 'A', 30.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T00:00:01.500000Z', 'B', 200.0),
                                ('2024-01-01T00:00:02.500000Z', 'A', 300.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 101.0),
                                ('2024-01-01T00:00:01.500000Z', 'B', 201.0),
                                ('2024-01-01T00:00:02.500000Z', 'A', 301.0)
                            """
            );

            // At offset 0:
            //   Trade A (ts=1s): bid ASOF = 100.0, ask ASOF = 101.0
            //   Trade B (ts=2s): bid ASOF = 200.0, ask ASOF = 201.0
            //   Trade A (ts=3s): bid ASOF = 300.0, ask ASOF = 301.0
            // GROUP BY sym:
            //   A: avg(bid) = (100+300)/2 = 200.0, avg(ask) = (101+301)/2 = 201.0, count = 2
            //   B: avg(bid) = 200.0, avg(ask) = 201.0, count = 1
            assertQuery("SELECT t.sym, avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask, count() AS n " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "LIST (0) AS h " +
                    "GROUP BY t.sym " +
                    "ORDER BY t.sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tavg_bid\tavg_ask\tn
                            A\t200.0\t201.0\t2
                            B\t200.0\t201.0\t1
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinNonHorizonAfterHorizon() throws Exception {
        // Non-horizon join after horizon join should be rejected
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE t3 (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(t2.sym) " +
                    "FROM t1 " +
                    "HORIZON JOIN t2 ON (t1.sym = t2.sym) " +
                    "JOIN t3 ON (t1.sym = t3.sym) " +
                    "LIST (0) AS h")
                    .noLeakCheck()
                    .fails(64, "only horizon joins can follow a horizon join");
        });
    }

    @Test
    public void testMultiHorizonJoinNonHorizonBeforeHorizon() throws Exception {
        // Non-horizon join before horizon join should be rejected
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE t3 (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(t3.sym) " +
                    "FROM t1 " +
                    "JOIN t2 ON (t1.sym = t2.sym) " +
                    "HORIZON JOIN t3 ON (t1.sym = t3.sym) " +
                    "LIST (0) AS h")
                    .noLeakCheck()
                    .fails(56, "horizon join cannot be combined with other joins");
        });
    }

    @Test
    public void testMultiHorizonJoinNotKeyedAdaptiveScanSwitch() throws Exception {
        // Multi-slave not-keyed counterpart of testHorizonJoinKeyedAdaptiveScanSwitch.
        // No GROUP BY keys → not-keyed factory (single output row).
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE volumes (ts #TIMESTAMP, sym SYMBOL, vol DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO prices
                            SELECT dateadd('u', (x - 1)::int, '2024-01-01T00:00:00.000000Z'),
                                   CASE WHEN x = 1 THEN 'RARE' ELSE 'A' END,
                                   CASE WHEN x = 1 THEN 100.0 ELSE 1.0 END
                            FROM long_sequence(20_000)
                            """
            );
            execute(
                    """
                            INSERT INTO volumes
                            SELECT dateadd('u', (x - 1)::int, '2024-01-01T00:00:00.000000Z'),
                                   CASE WHEN x = 1 THEN 'RARE' ELSE 'A' END,
                                   CASE WHEN x = 1 THEN 500.0 ELSE 10.0 END
                            FROM long_sequence(20_000)
                            """
            );

            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:00.001500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.003000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.004500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.006000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.007500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.009000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.010500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.012000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.013500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.015000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.016500Z', 'A', 1.0),
                                ('2024-01-01T00:00:00.018000Z', 'RARE', 1.0),
                                ('2024-01-01T00:00:00.019500Z', 'A', 1.0)
                            """
            );

            // avg price: (7*1.0 + 6*100.0) / 13 = 607/13 ≈ 46.692...
            // avg vol: (7*10.0 + 6*500.0) / 13 = 3070/13 ≈ 236.153...
            assertQuery("""
                    SELECT avg(p.price) AS avg_price, avg(v.vol) AS avg_vol
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    HORIZON JOIN volumes AS v ON (t.sym = v.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_price\tavg_vol
                            46.69230769230769\t236.15384615384616
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinNotKeyedAdaptiveScanSwitchCrossPartition() throws Exception {
        // Multi-slave not-keyed counterpart of testHorizonJoinKeyedAdaptiveScanSwitchCrossPartition.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_ABSOLUTE_THRESHOLD, 64);
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_MIN_GAP, Long.MAX_VALUE);
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_SWITCH_FACTOR, Long.MAX_VALUE);

            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE volumes (ts #TIMESTAMP, sym SYMBOL, vol DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO prices
                            SELECT dateadd('s', ((x - 1) % 500)::int, dateadd('h', ((x - 1) / 500)::int, '2024-01-01T00:00:00.000000Z')),
                                   CASE WHEN x = 1 THEN 'RARE' ELSE 'A' END,
                                   CASE WHEN x = 1 THEN 100.0 ELSE 1.0 END
                            FROM long_sequence(1500)
                            """
            );
            execute(
                    """
                            INSERT INTO volumes
                            SELECT dateadd('s', ((x - 1) % 500)::int, dateadd('h', ((x - 1) / 500)::int, '2024-01-01T00:00:00.000000Z')),
                                   CASE WHEN x = 1 THEN 'RARE' ELSE 'A' END,
                                   CASE WHEN x = 1 THEN 500.0 ELSE 10.0 END
                            FROM long_sequence(1500)
                            """
            );

            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR",
                    leftTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:04:00.000000Z', 'A', 1.0),
                                ('2024-01-01T00:08:00.000000Z', 'RARE', 1.0),
                                ('2024-01-01T01:04:00.000000Z', 'A', 1.0),
                                ('2024-01-01T01:08:00.000000Z', 'RARE', 1.0),
                                ('2024-01-01T02:04:00.000000Z', 'A', 1.0),
                                ('2024-01-01T02:08:00.000000Z', 'RARE', 1.0)
                            """
            );

            // avg price: (3*1.0 + 3*100.0) / 6 = 303/6 = 50.5
            // avg vol: (3*10.0 + 3*500.0) / 6 = 1530/6 = 255.0
            assertQuery("""
                    SELECT avg(p.price) AS avg_price, avg(v.vol) AS avg_vol
                    FROM trades AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym)
                    HORIZON JOIN volumes AS v ON (t.sym = v.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_price\tavg_vol
                            50.5\t255.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinOneSlaveEmpty() throws Exception {
        // One slave has data, other is empty → partial NULLs in aggregates
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0)
                            """
            );
            // Only bids has data; asks is empty
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0)
                            """
            );

            assertQuery("""
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask
                    FROM trades AS t
                    HORIZON JOIN bids AS b ON (t.sym = b.sym)
                    HORIZON JOIN asks AS a ON (t.sym = a.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_bid\tavg_ask
                            100.0\tnull
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinPartialSymbolOverlap() throws Exception {
        // Master has symbols A, B. Bids has A, B. Asks has only B.
        // Slave1 matches both symbols; slave2 matches only B.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'B', 20.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T00:00:01.500000Z', 'B', 200.0)
                            """
            );
            // Asks has only B
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:01.500000Z', 'B', 301.0)
                            """
            );

            // At offset 0:
            //   Trade A (ts=1s): bid ASOF = 100.0, ask ASOF = null (no A in asks)
            //   Trade B (ts=2s): bid ASOF = 200.0, ask ASOF = 301.0
            assertQuery("SELECT t.sym, avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "LIST (0) AS h " +
                    "GROUP BY t.sym " +
                    "ORDER BY t.sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tavg_bid\tavg_ask
                            A\t100.0\tnull
                            B\t200.0\t301.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinRangeOnAllJoins() throws Exception {
        // RANGE/LIST on every HORIZON JOIN must be rejected
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, sym SYMBOL, val DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, sym SYMBOL, val DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE t3 (ts #TIMESTAMP, sym SYMBOL, val DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(t2.val) " +
                    "FROM t1 " +
                    "HORIZON JOIN t2 ON (t1.sym = t2.sym) LIST (0) AS h1 " +
                    "HORIZON JOIN t3 ON (t1.sym = t3.sym) LIST (0) AS h2")
                    .noLeakCheck()
                    .fails(79, "RANGE or LIST must only appear on the last HORIZON JOIN");
        });
    }

    @Test
    public void testMultiHorizonJoinRangeOnNonLastJoin() throws Exception {
        // RANGE/LIST on a non-last HORIZON JOIN must be rejected
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, sym SYMBOL, val DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, sym SYMBOL, val DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE t3 (ts #TIMESTAMP, sym SYMBOL, val DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(t2.val) " +
                    "FROM t1 " +
                    "HORIZON JOIN t2 ON (t1.sym = t2.sym) LIST (0) AS h " +
                    "HORIZON JOIN t3 ON (t1.sym = t3.sym)")
                    .noLeakCheck()
                    .fails(78, "RANGE or LIST must only appear on the last HORIZON JOIN");
        });
    }

    @Test
    public void testMultiHorizonJoinSlaveNoTimeFrameCursor() throws Exception {
        // One slave is a subquery with LIMIT which doesn't support time frame cursors
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute("INSERT INTO trades VALUES ('2024-01-01T00:00:02Z', 'A', 1), ('2024-01-01T00:00:04Z', 'B', 2)");
            execute("INSERT INTO bids VALUES ('2024-01-01T00:00:01Z', 'A', 10), ('2024-01-01T00:00:01Z', 'B', 30)");
            execute("INSERT INTO asks VALUES ('2024-01-01T00:00:01Z', 'A', 12), ('2024-01-01T00:00:03Z', 'B', 34), ('2024-01-01T00:00:05Z', 'A', 50)");
            final String query = "SELECT avg(b.bid), avg(a.ask) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN %s AS a ON (t.sym = a.sym) " +
                    "LIST (0) AS h";
            // the LIMIT keeps every ask, so the batch engine, which joins any right-hand side, returns the join of the tables
            assertBatchSortsJoinSide(
                    query.formatted("(SELECT * FROM asks LIMIT 100)"),
                    89,
                    "right-hand side of HORIZON JOIN can only be a table with an optional filter",
                    query.formatted("asks")
            );
        });
    }

    @Test
    public void testMultiHorizonJoinSlaveWithoutTimestamp() throws Exception {
        // Slave table without designated timestamp should be rejected
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("CREATE TABLE asks (sym SYMBOL, ask DOUBLE)"); // No timestamp

            assertQuery("SELECT avg(b.bid), avg(a.ask) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "LIST (0) AS h")
                    .noLeakCheck()
                    .fails(89, "right side of time series join has no timestamp");
        });
    }

    @Test
    public void testMultiHorizonJoinStringKey() throws Exception {
        // Multi-slave with STRING ON key (non-SYMBOL type)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, name STRING, qty DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE bids (ts #TIMESTAMP, name STRING, bid DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE asks (ts #TIMESTAMP, name STRING, ask DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'Alice', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'Bob', 20.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'Alice', 100.0),
                                ('2024-01-01T00:00:00.500000Z', 'Bob', 200.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 'Alice', 101.0),
                                ('2024-01-01T00:00:00.500000Z', 'Bob', 201.0)
                            """
            );

            // At offset 0:
            //   Trade Alice (ts=1s): bid=100.0, ask=101.0
            //   Trade Bob   (ts=2s): bid=200.0, ask=201.0
            // avg(bid) = 150, avg(ask) = 151
            assertQuery("""
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask
                    FROM trades AS t
                    HORIZON JOIN bids AS b ON (t.name = b.name)
                    HORIZON JOIN asks AS a ON (t.name = a.name)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_bid\tavg_ask
                            150.0\t151.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinSymbolAggregateInProjection() throws Exception {
        // The multi-slave counterpart of testHorizonJoinSymbolAggregateInProjection: the parallel
        // multi horizon join must bind the owner group by and key functions at getCursor() time, so
        // a parent projection or sort over a SYMBOL aggregate can resolve the output column's
        // static symbol table. Cross-checked against the single-threaded path.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE quotes (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2000-01-01T00:00:00.000000Z', 'A'),
                                ('2000-01-01T00:01:00.000000Z', 'B')
                            """
            );
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2000-01-01T00:00:00.000000Z', 'A', 1.0),
                                ('2000-01-01T00:01:00.000000Z', 'B', 2.0)
                            """
            );
            execute(
                    """
                            INSERT INTO quotes VALUES
                                ('2000-01-01T00:00:00.000000Z', 'A', 3.0),
                                ('2000-01-01T00:01:00.000000Z', 'B', 4.0)
                            """
            );

            // The literal forces a VirtualRecord over the join, whose SymbolColumn for the
            // aggregate resolves at getCursor() time.
            final String projected = "SELECT 'U' AS lit, t.sym AS k, first(p.sym) AS s, count(*) AS n " +
                    "FROM trades t HORIZON JOIN prices p ON (t.sym = p.sym) " +
                    "HORIZON JOIN quotes q ON (t.sym = q.sym) LIST (0m) AS h ORDER BY k";
            // A sort keyed directly on the SYMBOL aggregate.
            final String sorted = "SELECT t.sym AS k, first(q.sym) AS s " +
                    "FROM trades t HORIZON JOIN prices p ON (t.sym = p.sym) " +
                    "HORIZON JOIN quotes q ON (t.sym = q.sym) LIST (0m) AS h ORDER BY s, k";

            for (boolean parallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(parallel);
                assertQuery(projected)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                lit\tk\ts\tn
                                U\tA\tA\t1
                                U\tB\tB\t1
                                """);
                assertQuery(sorted)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\ts
                                A\tA
                                B\tB
                                """);
            }
        });
    }

    @Test
    public void testMultiHorizonJoinSymbolAndStringKeyIndexCollision() throws Exception {
        assertMemoryLeak(() -> {
            createHorizonSymbolAndStringKeyTables();
            // At offset 0: AAPL/US -> 100.0, AAPL/EU -> 105.0, avg = 102.5; both mids -> 1.0
            assertQuery("""
                    SELECT avg(p.price), avg(m.mid)
                    FROM orders AS t
                    HORIZON JOIN prices AS p ON (t.sym = p.sym AND t.region = p.region)
                    HORIZON JOIN mids AS m ON (t.sym = m.sym)
                    LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining(getMultiHorizonJoinPlanType())
                    .withBatchPlanContaining("Horizon Join", "condition: t.sym = p.sym AND t.region = p.region", "condition: t.sym = m.sym")
                    .returns("""
                            avg\tavg1
                            102.5\t1.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinSymbolAndStringKeyIndexCollisionSecondSlave() throws Exception {
        assertMemoryLeak(() -> {
            createHorizonSymbolAndStringKeyTables();
            assertQuery("""
                    SELECT t.region, avg(m.mid), avg(p.price)
                    FROM orders AS t
                    HORIZON JOIN mids AS m ON (t.sym = m.sym)
                    HORIZON JOIN prices AS p ON (t.sym = p.sym AND t.region = p.region)
                    LIST (0) AS h
                    ORDER BY t.region
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining(getMultiHorizonJoinPlanType())
                    .withBatchPlanContaining("Horizon Join", "condition: t.sym = m.sym", "condition: t.sym = p.sym AND t.region = p.region")
                    .returns("""
                            region\tavg\tavg1
                            EU\t1.0\t105.0
                            US\t1.0\t100.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinThreeSlaves() throws Exception {
        // Validates multi-horizon join with more than 2 slaves
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE mids (ts #TIMESTAMP, sym SYMBOL, mid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'A', 20.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T00:00:01.500000Z', 'A', 150.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 101.0),
                                ('2024-01-01T00:00:01.500000Z', 'A', 151.0)
                            """
            );
            execute(
                    """
                            INSERT INTO mids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.5),
                                ('2024-01-01T00:00:01.500000Z', 'A', 150.5)
                            """
            );

            // At offset 0:
            //   Trade 1 (ts=1s): bid=100.0, ask=101.0, mid=100.5
            //   Trade 2 (ts=2s): bid=150.0, ask=151.0, mid=150.5
            // avg(bid) = 125, avg(ask) = 126, avg(mid) = 125.5
            assertQuery("""
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask, avg(m.mid) AS avg_mid
                    FROM trades AS t
                    HORIZON JOIN bids AS b ON (t.sym = b.sym)
                    HORIZON JOIN asks AS a ON (t.sym = a.sym)
                    HORIZON JOIN mids AS m ON (t.sym = m.sym)
                        LIST (0) AS h
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_bid\tavg_ask\tavg_mid
                            125.0\t126.0\t125.5
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinThreeSlavesWithoutRangeOrList() throws Exception {
        // Three HORIZON JOINs without RANGE/LIST on any of them
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE t3 (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE t4 (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(t2.sym) " +
                    "FROM t1 " +
                    "HORIZON JOIN t2 ON (t1.sym = t2.sym) " +
                    "HORIZON JOIN t3 ON (t1.sym = t3.sym) " +
                    "HORIZON JOIN t4 ON (t1.sym = t4.sym)")
                    .noLeakCheck()
                    .fails(27, "HORIZON JOIN requires offset configuration (RANGE or LIST)");
        });
    }

    @Test
    public void testMultiHorizonJoinTimestampOverflow() throws Exception {
        // Multi-slave counterpart of testHorizonJoinTimestampOverflow.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)");
            execute("CREATE TABLE bids (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)");
            execute("CREATE TABLE asks (ts TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)");

            execute("INSERT INTO trades VALUES ('9999-12-31T23:59:59.999999Z', 'AX', 100)");
            execute("INSERT INTO bids VALUES ('9999-12-31T23:59:59.999999Z', 'AX', 10)");
            execute("INSERT INTO asks VALUES ('9999-12-31T23:59:59.999999Z', 'AX', 20)");

            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                CairoException e = Assert.assertThrows(CairoException.class, () -> assertExceptionNoLeakCheck(
                        "SELECT avg(b.bid) " +
                                "FROM trades AS t " +
                                "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                                "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                                "LIST (0s, 9000000000000s) AS h"
                ));
                Assert.assertFalse(e.isCritical());
                TestUtils.assertEquals(
                        "horizon timestamp overflow [timestamp=253402300799999999, offset=9000000000000000000]",
                        e.getFlyweightMessage()
                );
            }
        });
    }

    @Test
    public void testMultiHorizonJoinTypeMismatch() throws Exception {
        // ON clause key type mismatch on a non-last slave
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, k INT, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(b.bid), avg(a.ask) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.k) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "LIST (0) AS h")
                    .noLeakCheck()
                    .fails(82, "join column type mismatch");
        });
    }

    @Test
    public void testMultiHorizonJoinUnknownHorizonColumn() throws Exception {
        // Referencing a non-existent horizon pseudo-column (e.g. h.typo)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT h.typo, avg(b.bid) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "LIST (0) AS h " +
                    "GROUP BY h.typo")
                    .noLeakCheck()
                    .fails(7, "Invalid column: h.typo");
        });
    }

    @Test
    public void testMultiHorizonJoinUnresolvedColumn() throws Exception {
        // Referencing a column that doesn't exist in any slave table
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(b.nonexistent) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "LIST (0) AS h")
                    .noLeakCheck()
                    .fails(11, "Invalid column: b.nonexistent");
        });
    }

    @Test
    public void testMultiHorizonJoinWhereOnLastSlaveColumn() throws Exception {
        // WHERE referencing the last slave's column should also be rejected
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(b.bid), avg(a.ask) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "LIST (0) AS h " +
                    "WHERE a.ask > 0")
                    .noLeakCheck()
                    .fails(151, "WHERE clause of HORIZON JOIN can only reference left-hand side columns");
        });
    }

    @Test
    public void testMultiHorizonJoinWhereOnNonLastSlave() throws Exception {
        // WHERE referencing a non-last slave column should be rejected
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(b.bid), avg(a.ask) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "LIST (0) AS h " +
                    "WHERE b.bid > 0")
                    .noLeakCheck()
                    .fails(151, "WHERE clause of HORIZON JOIN can only reference left-hand side columns");
        });
    }

    @Test
    public void testMultiHorizonJoinWhereOnOffsetColumn() throws Exception {
        // WHERE referencing offset pseudo-table column in multi-slave context
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            assertQuery("SELECT avg(b.bid), avg(a.ask) " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "LIST (0, 1s) AS h " +
                    "WHERE h.offset > 0")
                    .noLeakCheck()
                    .fails(155, "WHERE clause of HORIZON JOIN can only reference left-hand side columns");
        });
    }

    @Test
    public void testMultiHorizonJoinWithMasterFilter() throws Exception {
        // WHERE clause filters master rows; multi-slave should still work correctly
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:01.000000Z', 'A', 10.0),
                                ('2024-01-01T00:00:02.000000Z', 'B', 20.0),
                                ('2024-01-01T00:00:03.000000Z', 'A', 30.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 100.0),
                                ('2024-01-01T00:00:01.500000Z', 'B', 200.0),
                                ('2024-01-01T00:00:02.500000Z', 'A', 300.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:00.500000Z', 'A', 101.0),
                                ('2024-01-01T00:00:01.500000Z', 'B', 201.0),
                                ('2024-01-01T00:00:02.500000Z', 'A', 301.0)
                            """
            );

            // WHERE t.sym = 'A' filters out B trade
            // At offset 0:
            //   Trade A at 1s: bid=100.0, ask=101.0
            //   Trade A at 3s: bid=300.0, ask=301.0
            // avg(bid) = 200, avg(ask) = 201
            assertQuery("""
                    SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask
                    FROM trades AS t
                    HORIZON JOIN bids AS b ON (t.sym = b.sym)
                    HORIZON JOIN asks AS a ON (t.sym = a.sym)
                        LIST (0) AS h
                    WHERE t.sym = 'A'
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg_bid\tavg_ask
                            200.0\t201.0
                            """);
        });
    }

    @Test
    public void testMultiHorizonJoinWithRange() throws Exception {
        // Multi-slave with RANGE syntax (existing tests only use LIST)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-01T00:00:05.000000Z', 'A', 10.0)
                            """
            );
            execute(
                    """
                            INSERT INTO bids VALUES
                                ('2024-01-01T00:00:04.000000Z', 'A', 100.0),
                                ('2024-01-01T00:00:06.000000Z', 'A', 200.0)
                            """
            );
            execute(
                    """
                            INSERT INTO asks VALUES
                                ('2024-01-01T00:00:04.000000Z', 'A', 101.0),
                                ('2024-01-01T00:00:06.000000Z', 'A', 201.0)
                            """
            );

            // RANGE FROM -2s TO 2s STEP 2s → offsets: -2s, 0, 2s
            // Trade at ts=5s:
            //   offset -2s (horizon=3s): bid=null, ask=null
            //   offset  0s (horizon=5s): bid=100.0 (at 4s), ask=101.0 (at 4s)
            //   offset  2s (horizon=7s): bid=200.0 (at 6s), ask=201.0 (at 6s)
            assertQuery("SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask " +
                    "FROM trades AS t " +
                    "HORIZON JOIN bids AS b ON (t.sym = b.sym) " +
                    "HORIZON JOIN asks AS a ON (t.sym = a.sym) " +
                    "RANGE FROM -2s TO 2s STEP 2s AS h " +
                    "GROUP BY sec_offs " +
                    "ORDER BY sec_offs")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg_bid\tavg_ask
                            -2\tnull\tnull
                            0\t100.0\t101.0
                            2\t200.0\t201.0
                            """);
        });
    }

    @Test
    public void testRowIdJoinReaderCutAboveCoveringIndexOrderBy() throws Exception {
        // A WHERE above the ORDER BY of a covering-index scan runs as a parallel filter over its page frames and
        // supplies the random access SPLICE JOIN needs, even with a LIMIT or a set operation above the WHERE. A
        // LIMIT or a VIRTUAL projection between the ORDER BY and its reader offers no page frames, so ORDER BY
        // keeps its sort there, and so it does without parallel filters.
        assertMemoryLeak(() -> {
            createRowIdJoinTables();
            final String splice = "SELECT * FROM %s w SPLICE JOIN quotes q ON (w.sym = q.sym)";
            final String limited = "(SELECT * FROM (SELECT ts, sym, price FROM %s WHERE sym = 'A' ORDER BY ts) WHERE rnd_double() < 2 LIMIT 2)";
            final String excepted = "(SELECT * FROM (SELECT ts, sym, price FROM %s WHERE sym = 'A' ORDER BY ts) WHERE rnd_double() < 2 " +
                    "EXCEPT SELECT ts, sym, price FROM trades WHERE price > 4.5)";
            final String limitedRows = queryResult(splice.formatted(limited.formatted("trades")));
            final String exceptedRows = queryResult(splice.formatted(excepted.formatted("trades")));
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                assertQuery(splice.formatted(limited.formatted("ci")))
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlan("""
                                SelectedRecord
                                    Splice Join
                                      condition: q.sym=w.sym
                                        Async Filter workers: 1
                                          limit: 2
                                          filter: rnd_double()<2
                                            CoveringIndex on: sym with: ts, price
                                              filter: sym='A'
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: quotes
                                """)
                        .withBatchPlanContaining("Splice Join", "Limit", "Filter", "Index Scan", "covering index: sym")
                        .withBatchPlanNotContaining("Sort")
                        .returns(limitedRows);
                // A negative LIMIT over a multi-key covering index stays outside Async Filter, since multi-key
                // covering indexes serve no reverse page frames.
                final String multiKeyNegLimited = "(SELECT * FROM (SELECT ts, sym, price FROM %s WHERE sym IN ('A', 'B') ORDER BY ts) WHERE rnd_double() < 2 LIMIT -2)";
                assertQuery(splice.formatted(multiKeyNegLimited.formatted("ci")))
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Limit value: -2", "Async Filter workers: 1", "CoveringIndex on: sym")
                        .withBatchPlanContaining("Splice Join", "Limit", "limit: -2", "Filter", "Index Scan", "covering index: sym")
                        .withBatchPlanNotContaining("Sort")
                        .returns(queryResult(splice.formatted(multiKeyNegLimited.formatted("trades"))));
                assertQuery(splice.formatted(excepted.formatted("ci")))
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Except", "Async Filter workers: 1\n              filter: rnd_double()<2\n                CoveringIndex")
                        .withPlanNotContaining("keys: [ts]")
                        .withBatchPlanContaining("Splice Join", "Hash Anti Join", "Filter", "Index Scan", "covering index: sym")
                        .withBatchPlanNotContaining("Sort")
                        .returns(exceptedRows);
            }
            sqlExecutionContext.setParallelFilterEnabled(false);
            assertQuery(splice.formatted(limited.formatted("ci")))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Limit", "Filter filter: rnd_double()<2", "Encode sort\n", "keys: [ts]", "CoveringIndex")
                    .withBatchPlanContaining("Splice Join", "Limit", "Filter", "Index Scan", "covering index: sym")
                    .withBatchPlanNotContaining("Sort")
                    .returns(limitedRows);
            assertQuery(splice.formatted(excepted.formatted("ci")))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Except", "Filter filter: rnd_double()<2", "Encode sort\n", "keys: [ts]", "CoveringIndex")
                    .withBatchPlanContaining("Splice Join", "Hash Anti Join", "Filter", "Index Scan", "covering index: sym")
                    .withBatchPlanNotContaining("Sort")
                    .returns(exceptedRows);
            sqlExecutionContext.setParallelFilterEnabled(true);

            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            final String horizon = "SELECT h.offset, w.sym, count() c, sum(w.%s) sp, avg(q.bid) ab FROM %s w " +
                    "HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h ORDER BY 1, 2";
            final String sorted = "(SELECT ts, sym, price FROM %s WHERE sym = 'A' ORDER BY ts)";
            final String oneSecond = oneSecondOffset();
            final String[][] masters = {
                    // the trades of A cost 1.0, 3.0 and 5.0
                    {"price", "(SELECT * FROM %s LIMIT 100)", "Limit", "9.0"},
                    {"p2", "(SELECT ts, sym, price * 2 p2 FROM %s)", "VirtualRecord", "18.0"}
            };
            for (String[] master : masters) {
                final String query = horizon.formatted(master[0], master[1].formatted(sorted.formatted("ci")));
                assertQuery(query)
                        .noLeakCheck()
                        .sizeMayVary()
                        .withPlanContaining("Horizon Join", master[2], "Encode sort\n", "keys: [ts]", "CoveringIndex")
                        .withPlanNotContaining("Async Horizon Join")
                        .withBatchPlanContaining("Horizon Join", "Index Scan", "covering index: sym")
                        .withBatchPlanNotContaining("keys: [ts]")
                        .returns("offset\tsym\tc\tsp\tab\n" +
                                "0\tA\t3\t" + master[3] + "\t102.0\n" +
                                oneSecond + "\tA\t3\t" + master[3] + "\t103.0\n");
                assertSqlCursors(horizon.formatted(master[0], master[1].formatted(sorted.formatted("trades"))), query);
            }
        });
    }

    /**
     * Builds the rows a HORIZON JOIN over the given offsets, in seconds, must produce: one ASOF
     * JOIN per offset over the trades shifted by that offset. Column {@code o} holds the index of
     * the offset.
     */
    private static String asOfJoinReference(int[] offsetsSeconds, boolean isMulti) {
        final StringSink sink = new StringSink();
        for (int i = 0; i < offsetsSeconds.length; i++) {
            if (i > 0) {
                sink.put(" UNION ALL ");
            }
            sink.put("SELECT ").put(i).put(" o, t.id, t.sym, q.bid");
            if (isMulti) {
                sink.put(", m.mark");
            }
            sink.put(" FROM (SELECT * FROM (SELECT dateadd('s', ").put(offsetsSeconds[i])
                    .put(", ts) ts, id, sym FROM trades) TIMESTAMP(ts)) t ASOF JOIN quotes q ON (t.sym = q.sym)");
            if (isMulti) {
                sink.put(" ASOF JOIN marks m ON (t.sym = m.sym)");
            }
        }
        return sink.toString();
    }

    private static void assertAsyncHorizonTimestampOverflow(long timestamp, long offset, boolean isDuringIteration) throws Exception {
        for (boolean isFiltered : new boolean[]{false, true}) {
            TestUtils.assertMemoryLeak(() -> {
                try (
                        DirectLongList timestamps = new DirectLongList(3, MemoryTag.NATIVE_DEFAULT);
                        DirectLongList filteredRows = new DirectLongList(2, MemoryTag.NATIVE_DEFAULT);
                        AsyncHorizonTimestampIterator iterator = new AsyncHorizonTimestampIterator(new long[]{0, offset})
                ) {
                    timestamps.add(Long.MIN_VALUE + 1);
                    if (isDuringIteration) {
                        timestamps.add(timestamp - 2);
                    }
                    timestamps.add(timestamp);
                    for (long row = 1, n = timestamps.size(); row < n; row++) {
                        filteredRows.add(row);
                    }

                    Runnable initialize = () -> {
                        if (isFiltered) {
                            iterator.ofFiltered(timestamps.getAddress(), filteredRows);
                        } else {
                            iterator.of(timestamps.getAddress(), 1, timestamps.size() - 1);
                        }
                    };
                    CairoException e;
                    if (isDuringIteration) {
                        initialize.run();
                        e = Assert.assertThrows(CairoException.class, () -> {
                            while (iterator.next()) {
                            }
                        });
                    } else {
                        e = Assert.assertThrows(CairoException.class, initialize::run);
                    }
                    Assert.assertFalse(e.isCritical());
                    TestUtils.assertEquals(
                            "horizon timestamp overflow [timestamp=" + timestamp + ", offset=" + offset + ']',
                            e.getFlyweightMessage()
                    );
                }
            });
        }
    }

    private static <T> T findFactoryInTree(RecordCursorFactory factory, Class<T> type) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (type.isInstance(f)) {
                return type.cast(f);
            }
        }
        throw new AssertionError("expected " + type.getSimpleName() + " in the factory tree, but top was " + factory.getClass().getSimpleName());
    }

    // The rows of the HORIZON JOIN of t and right q ON (on) LIST (-2m, 0m, 1m), and with isMulti of a
    // second HORIZON JOIN of q r ON (t.k1 = r.k), as one ASOF JOIN of the shifted rows of t per
    // offset. Column o holds the index of the offset.
    private static String sharedKeyAsOfJoinReference(String right, String on, boolean isMulti) {
        final int[] offsetsMinutes = {-2, 0, 1};
        final StringSink sql = new StringSink();
        for (int i = 0; i < offsetsMinutes.length; i++) {
            if (i > 0) {
                sql.put(" UNION ALL ");
            }
            sql.put("SELECT ").put(i).put(" o, t.id, q.id qid");
            if (isMulti) {
                sql.put(", r.id rid");
            }
            sql.put(" FROM (SELECT * FROM (SELECT dateadd('m', ").put(offsetsMinutes[i])
                    .put(", ts) ts, id, k1, k2, k3 FROM t) TIMESTAMP(ts)) t ASOF JOIN ").put(right)
                    .put(" q ON (").put(on).put(')');
            if (isMulti) {
                sql.put(" ASOF JOIN q r ON (t.k1 = r.k)");
            }
        }
        return sql.toString();
    }

    // A value of the key type from a few values, NULL in about a quarter of the rows. TIMESTAMP and
    // TIMESTAMP_NS draw the same instants, and DOUBLE draws 0.0 and -0.0, which a key map tells apart.

    /**
     * The plan text of the check of t.k1 and t.k2, whose types are the first two, when both key one column.
     */
    private static String sharedKeyCheck(String[] types) {
        if (types[0].startsWith("TIMESTAMP")) {
            return "keyCheck: __timestamp_key_eq(k1,k2)";
        }
        if (types[0].equals("DOUBLE")) {
            return "keyCheck: __double_key_eq(k1,k2)";
        }
        // the equality of two text types prints in the order its function reads them
        return types[0].equals(types[1]) ? "keyCheck: k1=k2" : "keyCheck: ";
    }

    private static String sharedKeyValue(String type) {
        final String value = switch (type) {
            case "SYMBOL" -> "rnd_str('A', 'B', '\u00e9')";
            case "INT" -> "rnd_int(1, 3, 0)";
            case "LONG" -> "rnd_long(1, 3, 0)";
            case "DOUBLE" -> "CASE WHEN rnd_boolean() THEN 1.5 WHEN rnd_boolean() THEN 0.0 ELSE -0.0 END";
            case "TIMESTAMP" -> "rnd_long(0, 2, 0)::TIMESTAMP";
            case "TIMESTAMP_NS" -> "(rnd_long(0, 2, 0) * 1_000)::TIMESTAMP_NS";
            case "STRING", "VARCHAR" -> "rnd_str('A', 'B', '\u00e9', '')";
            default -> throw new IllegalArgumentException("unsupported key type: " + type);
        };
        return "(CASE WHEN rnd_int(0, 3, 0) = 0 THEN NULL ELSE " + value + " END)::" + type;
    }

    private void assertHorizonJoinFactory(String sql, Class<? extends RecordCursorFactory> factoryClass) throws Exception {
        if (!isBatchEngine()) {
            // LEGACY checks the exact HorizonJoin* RecordCursorFactory class; BATCH verifies Horizon Join in EXPLAIN.
            try (RecordCursorFactory factory = select(sql)) {
                TestUtils.assertFactoryInTree(factory, factoryClass, sql);
            }
        } else {
            assertQuery(sql).noLeakCheck().assertsPlanContaining("Horizon Join");
        }
    }

    // Runs the query over the master that casts its key to SYMBOL, pinned to the serial factory, and
    // checks it against the expected rows and against the same query over the master's SYMBOL column.
    private void assertHorizonJoinOnCastToSymbolKey(
            String query,
            String castMaster,
            String symbolMaster,
            String serialPlan,
            String expected,
            boolean hasRandomAccess
    ) throws Exception {
        final String sql = query.replace("#M", castMaster);
        assertQuery(sql)
                .noLeakCheck()
                .supportsRandomAccess(hasRandomAccess)
                .expectSize()
                .withPlanContaining(serialPlan)
                .withPlanNotContaining("Async", "workers:")
                .withBatchPlanContaining("Horizon Join", "condition: t.k = q.sym")
                .returns(expected);
        assertSqlCursors(query.replace("#M", symbolMaster), sql);
    }

    private void assertHorizonJoinOnFilter(String onClause, String expected) throws Exception {
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            assertHorizonJoinOnFilterNoLeakCheck(onClause, expected);
        });
    }

    private void assertHorizonJoinOnFilterNoLeakCheck(String onClause, String expected) throws Exception {
        // a conjunct that reads only right-hand columns, or no column, filters the right-hand rows
        // that the ASOF lookup can match
        assertQuery("SELECT t.id, avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (" + onClause + ") " +
                "RANGE FROM 0s TO 0s STEP 1s AS h " +
                "ORDER BY t.id")
                .noLeakCheck()
                .expectSize()
                .returns(expected);
    }

    private void assertHorizonJoinOnPredicateRejected(String onClause, int position, String rejectedExpr) throws Exception {
        // HORIZON JOIN ON accepts key equalities between left and right columns, and conjuncts that read
        // only right-hand columns or no column
        assertMemoryLeak(() -> {
            createHorizonJoinOnPredicateTables();
            assertHorizonJoinOnPredicateRejectedNoLeakCheck(onClause, position, rejectedExpr);
        });
    }

    private void assertHorizonJoinOnPredicateRejectedNoLeakCheck(String onClause, int position, String rejectedExpr) throws Exception {
        assertQuery("SELECT t.id, avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (" + onClause + ") " +
                "RANGE FROM 0s TO 0s STEP 1s AS h " +
                "ORDER BY t.id")
                .noLeakCheck()
                .fails(position, "unsupported HORIZON join expression [expr='" + rejectedExpr + "']");
    }

    private void assertHorizonJoinScanModesMatchAsOfJoin() throws Exception {
        final String list = "LIST (-2s, 0, 1s) AS h";
        final int[] listOffsets = {-2, 0, 1};
        final String range = "RANGE FROM -1s TO 1s STEP 1s AS h";
        final int[] rangeOffsets = {-1, 0, 1};
        final String oneSlave = "FROM trades t HORIZON JOIN quotes q ON (sym) ";
        final String twoSlaves = "FROM trades t HORIZON JOIN quotes q ON (sym) HORIZON JOIN marks m ON (sym) ";

        // Reference results: one ASOF JOIN of the shifted trades per offset.
        final StringSink keyedExpected = new StringSink();
        printSql("SELECT sym, count() c, count(bid) n, sum(bid) s FROM (" + asOfJoinReference(listOffsets, false) + ") ORDER BY sym", keyedExpected);
        final StringSink notKeyedExpected = new StringSink();
        printSql("SELECT count() c, count(bid) n, sum(bid) s FROM (" + asOfJoinReference(rangeOffsets, false) + ")", notKeyedExpected);
        final StringSink rowsExpected = new StringSink();
        printSql("SELECT id, sym, bid FROM (" + asOfJoinReference(listOffsets, false) + ") ORDER BY id, o", rowsExpected);
        final StringSink multiKeyedExpected = new StringSink();
        printSql("SELECT sym, count() c, sum(bid) s, sum(mark) k FROM (" + asOfJoinReference(listOffsets, true) + ") ORDER BY sym", multiKeyedExpected);
        final StringSink multiNotKeyedExpected = new StringSink();
        printSql("SELECT count() c, sum(bid) s, sum(mark) k FROM (" + asOfJoinReference(rangeOffsets, true) + ")", multiNotKeyedExpected);
        final StringSink multiRowsExpected = new StringSink();
        printSql("SELECT id, sym, bid, mark FROM (" + asOfJoinReference(rangeOffsets, true) + ") ORDER BY id, o", multiRowsExpected);

        // absolute threshold, min gap, switch factor
        final long[][] thresholds = {
                // backward-only: neither check can pass
                {Long.MAX_VALUE, Long.MAX_VALUE, 2},
                // most gaps get the relative check; the row-preserving factories also sum the bursts' gaps
                {Long.MAX_VALUE, 16, 2},
                // every backward scan switches at the next position
                {0, 0, 1},
        };
        for (long[] threshold : thresholds) {
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_ABSOLUTE_THRESHOLD, threshold[0]);
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_MIN_GAP, threshold[1]);
            setProperty(PropertyKey.CAIRO_SQL_HORIZON_JOIN_BWD_SCAN_SWITCH_FACTOR, threshold[2]);
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                // Every serial plan node name is part of a parallel or a multi-slave one, so the
                // factory class tells which factory runs the query.
                final String keyed = "SELECT t.sym, count() c, count(q.bid) n, sum(q.bid) s " + oneSlave + list + " ORDER BY t.sym";
                assertHorizonJoinFactory(keyed, isParallel ? AsyncHorizonJoinRecordCursorFactory.class : HorizonJoinRecordCursorFactory.class);
                assertQuery(keyed)
                        .noLeakCheck()
                        .expectSize()
                        .returns(keyedExpected);
                final String notKeyed = "SELECT count() c, count(q.bid) n, sum(q.bid) s " + oneSlave + range;
                assertHorizonJoinFactory(notKeyed, isParallel ? AsyncHorizonJoinNotKeyedRecordCursorFactory.class : HorizonJoinNotKeyedRecordCursorFactory.class);
                assertQuery(notKeyed)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(notKeyedExpected);
                final String rows = "SELECT t.id, t.sym, q.bid " + oneSlave + list;
                assertHorizonJoinFactory(rows, isParallel ? AsyncHorizonJoinProjectionRecordCursorFactory.class : HorizonJoinProjectionRecordCursorFactory.class);
                assertQuery(rows)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(rowsExpected);
                final String multiKeyed = "SELECT t.sym, count() c, sum(q.bid) s, sum(m.mark) k " + twoSlaves + list + " ORDER BY t.sym";
                assertHorizonJoinFactory(multiKeyed, isParallel ? AsyncMultiHorizonJoinRecordCursorFactory.class : MultiHorizonJoinRecordCursorFactory.class);
                assertQuery(multiKeyed)
                        .noLeakCheck()
                        .expectSize()
                        .returns(multiKeyedExpected);
                final String multiNotKeyed = "SELECT count() c, sum(q.bid) s, sum(m.mark) k " + twoSlaves + range;
                assertHorizonJoinFactory(multiNotKeyed, isParallel ? AsyncMultiHorizonJoinNotKeyedRecordCursorFactory.class : MultiHorizonJoinNotKeyedRecordCursorFactory.class);
                assertQuery(multiNotKeyed)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(multiNotKeyedExpected);
                final String multiRows = "SELECT t.id, t.sym, q.bid, m.mark " + twoSlaves + range;
                assertHorizonJoinFactory(multiRows, isParallel ? AsyncHorizonJoinProjectionRecordCursorFactory.class : HorizonJoinProjectionRecordCursorFactory.class);
                assertQuery(multiRows)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(multiRowsExpected);
            }
        }
    }

    private void assertHorizonJoinTimestampOverflow(String sql, Class<? extends RecordCursorFactory> factoryClass) throws Exception {
        assertHorizonJoinFactory(sql, factoryClass);
        final CairoException e = Assert.assertThrows(CairoException.class, () -> assertExceptionNoLeakCheck(sql));
        Assert.assertFalse(e.isCritical());
        Assert.assertEquals(0, e.getPosition());
        TestUtils.assertEquals(
                "horizon timestamp overflow [timestamp=253402300799999999, offset=9000000000000000000]",
                e.getFlyweightMessage()
        );
    }

    private void assertHorizonJoinTypeMismatch(String masterKeyType, String slaveKeyType) throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE orders (ts #TIMESTAMP, k " + masterKeyType + ", qty LONG) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, k " + slaveKeyType + ", price DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            assertQuery("SELECT avg(p.price) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.k = p.k) " +
                    "RANGE FROM 0s TO 0s STEP 1s AS h")
                    .noLeakCheck()
                    .fails(72, "join column type mismatch");
        });
    }

    private void assertHorizonJoinWithTypedKey(String masterKeyType, String slaveKeyType, String keyVal1, String keyVal2) throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE orders (ts #TIMESTAMP, k " + masterKeyType + ", qty LONG) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, k " + slaveKeyType + ", price DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    "INSERT INTO prices VALUES " +
                            "('1970-01-01T00:00:00.500000Z', " + keyVal1 + ", 100.0), " +
                            "('1970-01-01T00:00:00.500000Z', " + keyVal2 + ", 200.0), " +
                            "('1970-01-01T00:00:01.500000Z', " + keyVal1 + ", 110.0), " +
                            "('1970-01-01T00:00:01.500000Z', " + keyVal2 + ", 210.0)"
            );

            execute(
                    "INSERT INTO orders VALUES " +
                            "('1970-01-01T00:00:01.000000Z', " + keyVal1 + ", 100), " +
                            "('1970-01-01T00:00:01.000000Z', " + keyVal2 + ", 200)"
            );

            // At offset 0: key1->100.0, key2->200.0, avg=150.0, sum(qty)=300
            // At offset 1s: key1->110.0, key2->210.0, avg=160.0, sum(qty)=300
            String sql = "SELECT h.offset / " + getSecondsDivisor() + " AS sec_offs, avg(p.price), sum(t.qty) " +
                    "FROM orders AS t " +
                    "HORIZON JOIN prices AS p ON (t.k = p.k) " +
                    "RANGE FROM 0s TO 1s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs\tavg\tsum
                            0\t150.0\t300
                            1\t160.0\t300
                            """);
        });
    }

    // Asserts that a re-sort, which drops the ORDER BY of a HORIZON JOIN query with a hidden ORDER BY key,
    // still sees the query's rows, as assertRowCountInWrappersNoLeakCheck() does for count() and UNION ALL.

    // Asserts that a re-sort, which drops the ORDER BY of a HORIZON JOIN query with a hidden ORDER BY key,
    // still sees the query's rows, as assertRowCountInWrappersNoLeakCheck() does for count() and UNION ALL.
    private void assertHorizonOrderByHiddenKeyResorted(String sql, String sortKeys, String expectedResorted) throws Exception {
        assertQuery("SELECT * FROM (" + sql + ") ORDER BY " + sortKeys)
                .noLeakCheck()
                .expectSize()
                .returns(expectedResorted);
    }

    // Runs one HORIZON JOIN of t and p, and two, serial and parallel, on each ON clause. Every HORIZON
    // JOIN of the two returns the rows of the one.
    private void assertMixedTimestampKeyHorizonJoins(String[] onClauses, String expected) throws Exception {
        final StringBuilder expectedTwoJoins = new StringBuilder("id\tavg\tavg1\n");
        final String[] lines = expected.split("\n");
        for (int i = 1; i < lines.length; i++) {
            expectedTwoJoins.append(lines[i]).append('\t').append(lines[i].substring(lines[i].indexOf('\t') + 1)).append('\n');
        }
        for (boolean parallel : new boolean[]{false, true}) {
            sqlExecutionContext.setParallelHorizonJoinEnabled(parallel);
            for (String on : onClauses) {
                final QueryAssertion oneJoin = assertQuery(
                        "SELECT t.id, avg(p.pid) FROM t HORIZON JOIN p ON (" + on + ") RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id"
                ).noLeakCheck().expectSize();
                (parallel ? oneJoin.withPlanContaining("Async Horizon Join") : oneJoin.withPlanNotContaining("Async"))
                        .withBatchPlanContaining("Horizon Join")
                        .returns(expected);
                final QueryAssertion twoJoins = assertQuery(
                        "SELECT t.id, avg(p.pid), avg(q.pid) FROM t HORIZON JOIN p ON (" + on + ") HORIZON JOIN p AS q ON ("
                                + on.replace("p.", "q.") + ") RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id"
                ).noLeakCheck().expectSize();
                (parallel ? twoJoins.withPlanContaining("Async Multi Horizon Join") : twoJoins.withPlanContaining("Multi Horizon Join").withPlanNotContaining("Async"))
                        .withBatchPlanContaining("Horizon Join")
                        .returns(expectedTwoJoins.toString());
            }
        }
    }

    // Runs the HORIZON JOIN factories over t and q of createSharedKeyTypeTables() ON (on), serially and
    // in parallel, against one full-fat ASOF JOIN per offset. Without isEveryFactory, only the
    // aggregating factories without GROUP BY keys and the row-preserving ones run.
    private void assertSharedKeyHorizonJoinsMatchAsOfJoin(String on, String keyCheck, boolean isEveryFactory, String message) throws Exception {
        final String reference = sharedKeyAsOfJoinReference("q", on, false);
        printSql("SELECT id, qid FROM (" + reference + ") ORDER BY id, o", true);
        final String rowsExpected = sink.toString();
        printSql("SELECT count() c, count(qid) n, sum(qid) s FROM (" + reference + ")", true);
        final String notKeyedExpected = sink.toString();
        final String multiReference = sharedKeyAsOfJoinReference("q", on, true);
        printSql("SELECT id, qid, rid FROM (" + multiReference + ") ORDER BY id, o", true);
        final String multiRowsExpected = sink.toString();
        printSql("SELECT id, count() c, count(qid) n, sum(qid) s FROM (" + reference + ") ORDER BY id", true);
        final String keyedExpected = sink.toString();
        printSql("SELECT count() c, count(qid) n, sum(qid) s FROM (" + sharedKeyAsOfJoinReference("(q WHERE id % 3 <> 0)", on, false) + ")", true);
        final String filteredExpected = sink.toString();
        printSql("SELECT id, count() c, sum(qid) s, sum(rid) r FROM (" + multiReference + ") ORDER BY id", true);
        final String multiExpected = sink.toString();

        final String list = " LIST (-2m, 0m, 1m) AS h";
        final String join = " FROM t HORIZON JOIN q ON (" + on + ')';
        final String rows = "SELECT t.id, q.id qid" + join + list;
        final String notKeyed = "SELECT count() c, count(q.id) n, sum(q.id) s" + join + list;
        // r has no key that shares a right-hand column, so it has no check
        final String multiJoin = join + " HORIZON JOIN q r ON (t.k1 = r.k)";
        final String multiRows = "SELECT t.id, q.id qid, r.id rid" + multiJoin + list;
        final String keyed = "SELECT t.id, count() c, count(q.id) n, sum(q.id) s" + join + list + " ORDER BY t.id";
        final String filtered = "SELECT count() c, count(q.id) n, sum(q.id) s FROM t HORIZON JOIN (q WHERE id % 3 <> 0) q ON (" + on + ')' + list;
        final String multi = "SELECT t.id, count() c, sum(q.id) s, sum(r.id) r" + multiJoin + list + " ORDER BY t.id";
        for (boolean isParallel : new boolean[]{false, true}) {
            sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
            try {
                final Class<? extends RecordCursorFactory> projectionClass = isParallel
                        ? AsyncHorizonJoinProjectionRecordCursorFactory.class
                        : HorizonJoinProjectionRecordCursorFactory.class;
                final Class<? extends RecordCursorFactory> notKeyedClass = isParallel
                        ? AsyncHorizonJoinNotKeyedRecordCursorFactory.class
                        : HorizonJoinNotKeyedRecordCursorFactory.class;
                assertHorizonJoinFactory(rows, projectionClass);
                assertQuery(rows)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(keyCheck)
                        .withBatchPlanContaining("Horizon Join", "offsets: [-2m, 0s, 1m]")
                        .returns(rowsExpected);
                assertHorizonJoinFactory(notKeyed, notKeyedClass);
                assertQuery(notKeyed)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(keyCheck)
                        .withBatchPlanContaining("Horizon Join", "offsets: [-2m, 0s, 1m]")
                        .returns(notKeyedExpected);
                if (!isEveryFactory) {
                    continue;
                }
                assertHorizonJoinFactory(multiRows, projectionClass);
                assertQuery(multiRows)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(keyCheck)
                        .withBatchPlanContaining("Horizon Join", "offsets: [-2m, 0s, 1m]")
                        .returns(multiRowsExpected);
                assertHorizonJoinFactory(keyed, isParallel ? AsyncHorizonJoinRecordCursorFactory.class : HorizonJoinRecordCursorFactory.class);
                assertQuery(keyed)
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining(keyCheck)
                        .withBatchPlanContaining("Horizon Join", "offsets: [-2m, 0s, 1m]")
                        .returns(keyedExpected);
                assertHorizonJoinFactory(filtered, notKeyedClass);
                assertQuery(filtered)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("slave filter", keyCheck)
                        .withBatchPlanContaining("Horizon Join", "offsets: [-2m, 0s, 1m]", "filter:")
                        .returns(filteredExpected);
                assertHorizonJoinFactory(multi, isParallel ? AsyncMultiHorizonJoinRecordCursorFactory.class : MultiHorizonJoinRecordCursorFactory.class);
                assertQuery(multi)
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining(keyCheck)
                        .withBatchPlanContaining("Horizon Join", "offsets: [-2m, 0s, 1m]")
                        .returns(multiExpected);
            } catch (AssertionError e) {
                throw new AssertionError(message + (isParallel ? ", parallel" : ", serial") + ": " + e.getMessage(), e);
            }
        }
    }

    // Asserts the rows of HORIZON JOIN prices p ON (onClause) over the tables of createSymbolIdKeyTables(),
    // serial and parallel, alone and as the first and the last of two HORIZON JOINs, with the plan fragments.
    private void assertSymbolIdKeyRows(String onClause, String expected, String... planFragments) throws Exception {
        final String[] queries = {
                "SELECT t.id, avg(p.price) FROM trades t HORIZON JOIN prices p ON (" + onClause + ") RANGE FROM 0s TO 0s STEP 1s AS h ORDER BY t.id",
                "SELECT t.id, avg(p.price) FROM trades t HORIZON JOIN prices p ON (" + onClause + ") HORIZON JOIN prices r ON (t.s1 = r.s) "
                        + "LIST (0s) AS h ORDER BY t.id",
                "SELECT t.id, avg(p.price) FROM trades t HORIZON JOIN prices r ON (t.s1 = r.s) HORIZON JOIN prices p ON (" + onClause + ") "
                        + "LIST (0s) AS h ORDER BY t.id"
        };
        for (boolean isParallel : new boolean[]{false, true}) {
            sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
            for (String sql : queries) {
                try {
                    final QueryAssertion assertion = assertQuery(sql).noLeakCheck().expectSize();
                    if (planFragments.length > 0) {
                        assertion.withPlanContaining(planFragments)
                                .withBatchPlanContaining("Horizon Join");
                    }
                    assertion.returns(expected);
                } catch (AssertionError e) {
                    throw new AssertionError(sql + (isParallel ? ", parallel" : ", serial") + ": " + e.getMessage(), e);
                }
            }
        }
    }

    // Tells from the atoms of the parallel factories whether the key of prices p compares symbol ids:
    // only then do the lookups copy the left-hand key from a SymbolTranslatingRecord.
    private void assertSymbolIdKeys(String onClause, boolean isSymbolId) throws Exception {
        if (isBatchEngine()) {
            // Legacy-only internal atom inspection (AsyncHorizonJoinNotKeyedRecordCursorFactory / SymbolTranslatingRecord).
            return;
        }
        final String single = "SELECT count() FROM trades t HORIZON JOIN prices p ON (" + onClause + ") LIST (0s) AS h";
        try (RecordCursorFactory factory = select(single)) {
            final AsyncHorizonJoinNotKeyedRecordCursorFactory horizon = findFactoryInTree(factory, AsyncHorizonJoinNotKeyedRecordCursorFactory.class);
            Assert.assertEquals(single, isSymbolId, horizon.getAtom().getMasterKeyRecord(-1, null) instanceof SymbolTranslatingRecord);
        }
        // p first, so the code generator parks its slave, and p last
        final String[] multiSlaveQueries = {
                "SELECT count() FROM trades t HORIZON JOIN prices p ON (" + onClause + ") HORIZON JOIN prices r ON (t.s1 = r.s) LIST (0s) AS h",
                "SELECT count() FROM trades t HORIZON JOIN prices r ON (t.s1 = r.s) HORIZON JOIN prices p ON (" + onClause + ") LIST (0s) AS h"
        };
        for (int slaveIndex = 0; slaveIndex < multiSlaveQueries.length; slaveIndex++) {
            final String sql = multiSlaveQueries[slaveIndex];
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncMultiHorizonJoinNotKeyedRecordCursorFactory horizon = findFactoryInTree(factory, AsyncMultiHorizonJoinNotKeyedRecordCursorFactory.class);
                Assert.assertEquals(sql, isSymbolId, horizon.getAtom().getMasterKeyRecord(-1, slaveIndex, null) instanceof SymbolTranslatingRecord);
            }
        }
    }

    private void createHorizonJoinOnPredicateTables() throws Exception {
        executeWithRewriteTimestamp("CREATE TABLE trades (id INT, k INT, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
        executeWithRewriteTimestamp("CREATE TABLE prices (k INT, m INT, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        execute("""
                INSERT INTO prices VALUES
                    (1, 1, 1.0, '1970-01-01T00:00:00.000001Z'),
                    (2, 3, 2.0, '1970-01-01T00:00:00.000002Z')
                """);
        execute("""
                INSERT INTO trades VALUES
                    (1, 1, '1970-01-01T00:00:00.000010Z'),
                    (2, 2, '1970-01-01T00:00:00.000020Z')
                """);
    }

    private void createHorizonSubQueryTables() throws Exception {
        executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
        executeWithRewriteTimestamp("CREATE TABLE quotes (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        execute(
                """
                        INSERT INTO trades VALUES
                            ('2000-01-01T00:00:00.000000Z', 'A', 10.0),
                            ('2000-01-01T00:00:01.000000Z', 'B', 20.0),
                            ('2000-01-01T00:00:02.000000Z', 'A', 30.0),
                            ('2000-01-01T00:00:03.000000Z', 'C', 40.0)
                        """
        );
        // avg(bid) per (sym, offset) at LIST (0s, 1s): A 20/40, B 20/60, C 40/40
        execute(
                """
                        INSERT INTO quotes VALUES
                            ('2000-01-01T00:00:00.000000Z', 'A', 10.0),
                            ('2000-01-01T00:00:00.000000Z', 'B', 20.0),
                            ('2000-01-01T00:00:00.000000Z', 'C', 40.0),
                            ('2000-01-01T00:00:01.000000Z', 'A', 50.0),
                            ('2000-01-01T00:00:02.000000Z', 'A', 30.0),
                            ('2000-01-01T00:00:02.000000Z', 'B', 60.0)
                        """
        );
        execute("INSERT INTO bids SELECT ts, sym, bid FROM quotes");
        execute("INSERT INTO asks SELECT ts, sym, bid + 1 FROM quotes");
    }

    /**
     * Creates orders (master) with SYMBOL sym and region, prices with SYMBOL sym and STRING region,
     * and mids with SYMBOL sym. HORIZON JOIN compares t.sym = p.sym as int symbol keys and
     * t.region = p.region as strings. AggregateFactoryGenerator keeps one
     * asOfWriteSymbolAsString BitSet for master and slave
     * column indexes, so the region bit of one side can land on the index of the other side's sym
     * column. That side then writes sym as a string while the other side writes it as an int.
     */
    private void createHorizonSymbolAndStringKeyTables() throws Exception {
        executeWithRewriteTimestamp("CREATE TABLE orders (ts #TIMESTAMP, sym SYMBOL, region SYMBOL, qty LONG) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
        executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, region STRING, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        executeWithRewriteTimestamp("CREATE TABLE mids (ts #TIMESTAMP, sym SYMBOL, mid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        // TSLA goes first, so prices and orders assign different symbol keys to AAPL
        execute("""
                INSERT INTO prices VALUES
                    ('1970-01-01T00:00:00.100000Z', 'TSLA', 'US', 1.0),
                    ('1970-01-01T00:00:00.500000Z', 'AAPL', 'US', 100.0),
                    ('1970-01-01T00:00:00.500000Z', 'AAPL', 'EU', 105.0),
                    ('1970-01-01T00:00:01.500000Z', 'AAPL', 'US', 110.0),
                    ('1970-01-01T00:00:01.500000Z', 'AAPL', 'EU', 115.0)
                """);
        execute("""
                INSERT INTO mids VALUES
                    ('1970-01-01T00:00:00.500000Z', 'AAPL', 1.0),
                    ('1970-01-01T00:00:01.500000Z', 'AAPL', 2.0)
                """);
        execute("""
                INSERT INTO orders VALUES
                    ('1970-01-01T00:00:01.000000Z', 'AAPL', 'US', 100),
                    ('1970-01-01T00:00:01.000000Z', 'AAPL', 'EU', 200)
                """);
    }

    private void createHorizonTradesAndQuoteTables() throws Exception {
        executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
        executeWithRewriteTimestamp("CREATE TABLE quotes (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        executeWithRewriteTimestamp("CREATE TABLE bids (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        executeWithRewriteTimestamp("CREATE TABLE asks (ts #TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        execute(
                """
                        INSERT INTO trades VALUES
                            ('2000-01-01T00:00:00.000000Z', 'A', 10.0),
                            ('2000-01-01T00:00:01.000000Z', 'B', 20.0),
                            ('2000-01-01T00:00:02.000000Z', 'A', 30.0),
                            ('2000-01-01T00:00:03.000000Z', 'C', 40.0)
                        """
        );
        // avg(bid) per (sym, offset) at LIST (0s, 1s): A 20/40, B 20/60, C 40/40
        execute(
                """
                        INSERT INTO quotes VALUES
                            ('2000-01-01T00:00:00.000000Z', 'A', 10.0),
                            ('2000-01-01T00:00:00.000000Z', 'B', 20.0),
                            ('2000-01-01T00:00:00.000000Z', 'C', 40.0),
                            ('2000-01-01T00:00:01.000000Z', 'A', 50.0),
                            ('2000-01-01T00:00:02.000000Z', 'A', 30.0),
                            ('2000-01-01T00:00:02.000000Z', 'B', 60.0)
                        """
        );
        execute("INSERT INTO bids SELECT ts, sym, bid FROM quotes");
        execute("INSERT INTO asks SELECT ts, sym, bid + 1 FROM quotes");
    }

    // The SYMBOL, INT and VARCHAR columns of trades hold the same pairs: 'A' is 1, 'B' is 2 and 'C' is
    // 3. The two keys of a pair agree in rows 1, 4, 5 and 6, row 4 being NULL in both. 'C' occurs only
    // in trades, and every row of prices precedes every row of trades.
    private void createKeysSharingSlaveColumnTables() throws Exception {
        executeWithRewriteTimestamp("CREATE TABLE trades (id INT, s1 SYMBOL, s2 SYMBOL, v2 VARCHAR, k1 INT, k2 INT, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
        executeWithRewriteTimestamp("CREATE TABLE prices (id INT, s SYMBOL, k INT, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        execute("""
                INSERT INTO prices VALUES
                    (10, 'A', 1, '1970-01-01T00:00:00.000001Z'),
                    (20, NULL, NULL, '1970-01-01T00:00:00.000002Z'),
                    (30, 'A', 1, '1970-01-01T00:00:00.000005Z'),
                    (40, 'B', 2, '1970-01-01T00:00:00.000006Z')
                """);
        execute("""
                INSERT INTO trades VALUES
                    (1, 'A', 'A', 'A', 1, 1, '1970-01-01T00:00:00.000010Z'),
                    (2, 'A', 'B', 'B', 1, 2, '1970-01-01T00:00:00.000020Z'),
                    (3, 'B', NULL, NULL, 2, NULL, '1970-01-01T00:00:00.000030Z'),
                    (4, NULL, NULL, NULL, NULL, NULL, '1970-01-01T00:00:00.000040Z'),
                    (5, 'C', 'C', 'C', 3, 3, '1970-01-01T00:00:00.000050Z'),
                    (6, 'B', 'B', 'B', 2, 2, '1970-01-01T00:00:00.000060Z')
                """);
    }

    private void createMasterSymbolSharedBySlaveColumnsTables() throws Exception {
        executeWithRewriteTimestamp("CREATE TABLE trades (id INT, s SYMBOL, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
        executeWithRewriteTimestamp("CREATE TABLE prices (a SYMBOL, b SYMBOL, str STRING, v VARCHAR, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        execute("""
                INSERT INTO prices VALUES
                    ('A', 'B', 'B', 'B', 1.0, '1970-01-01T00:00:00.000001Z'),
                    ('B', 'A', 'A', 'A', 2.0, '1970-01-01T00:00:00.000002Z'),
                    ('A', 'A', 'A', 'A', 3.0, '1970-01-01T00:00:00.000003Z')
                """);
        execute("""
                INSERT INTO trades VALUES
                    (1, 'A', '1970-01-01T00:00:00.000010Z'),
                    (2, 'B', '1970-01-01T00:00:00.000020Z')
                """);
    }

    private void createMixedSymbolKeysWithCrossedColumnIndexesTables() throws Exception {
        executeWithRewriteTimestamp("CREATE TABLE ht (ts #TIMESTAMP, a INT, s SYMBOL, x SYMBOL) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
        executeWithRewriteTimestamp("CREATE TABLE hp (ts #TIMESTAMP, s SYMBOL, st STRING, price DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        execute("INSERT INTO hp VALUES ('1970-01-01T00:00:01.000000Z', 'k', 'q', 5.0)");
        execute("INSERT INTO ht VALUES ('1970-01-01T00:00:02.000000Z', 1, 'k', 'q')");
    }

    // p.a holds 1970-01-01, NULL, 1 microsecond and 9999-12-31, a TIMESTAMP outside the TIMESTAMP_NS
    // range. Each row of t pairs a TIMESTAMP m with a TIMESTAMP_NS n: both NULL, both 1970-01-01, NULL
    // next to 1970-01-01 and the reverse, 1 microsecond in both units, 1 microsecond next to 1,500
    // nanoseconds, and 9999-12-31 next to the last TIMESTAMP_NS value. The rows of p precede every row
    // of t.
    private void createMixedTimestampKeyTables() throws Exception {
        executeWithRewriteTimestamp("CREATE TABLE p (pid INT, a TIMESTAMP, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        execute("""
                INSERT INTO p VALUES
                    (10, 0::TIMESTAMP, '2024-01-01T00:00:00.000000Z'),
                    (11, NULL, '2024-01-01T00:00:01.000000Z'),
                    (12, 1::TIMESTAMP, '2024-01-01T00:00:02.000000Z'),
                    (13, '9999-12-31T23:59:59.999999Z', '2024-01-01T00:00:03.000000Z')
                """);
        executeWithRewriteTimestamp("CREATE TABLE t (id INT, m TIMESTAMP, n TIMESTAMP_NS, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
        execute("""
                INSERT INTO t VALUES
                    (1, NULL, NULL, '2024-01-01T00:00:05.000000Z'),
                    (2, 0::TIMESTAMP, 0::TIMESTAMP_NS, '2024-01-01T00:00:06.000000Z'),
                    (3, NULL, 0::TIMESTAMP_NS, '2024-01-01T00:00:07.000000Z'),
                    (4, 0::TIMESTAMP, NULL, '2024-01-01T00:00:08.000000Z'),
                    (5, 1::TIMESTAMP, 1_000::TIMESTAMP_NS, '2024-01-01T00:00:09.000000Z'),
                    (6, 1::TIMESTAMP, 1_500::TIMESTAMP_NS, '2024-01-01T00:00:10.000000Z'),
                    (7, '9999-12-31T23:59:59.999999Z', '2262-04-11T23:47:16.854775807Z', '2024-01-01T00:00:11.000000Z')
                """);
    }

    private void createTradesAndQuotes() throws Exception {
        executeWithRewriteTimestamp(
                "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts) PARTITION BY DAY",
                leftTableTimestampType.getTypeName()
        );
        executeWithRewriteTimestamp(
                "CREATE TABLE quotes (ts #TIMESTAMP, sym SYMBOL, bid LONG) TIMESTAMP(ts) PARTITION BY DAY",
                rightTableTimestampType.getTypeName()
        );
        execute("""
                INSERT INTO trades VALUES
                    ('2024-01-01T00:00:01.000000Z', 'A', 1),
                    ('2024-01-01T00:00:02.000000Z', 'B', 2),
                    ('2024-01-01T00:00:03.000000Z', 'A', 3),
                    ('2024-01-01T00:00:04.000000Z', 'B', 4)
                """);
        execute("""
                INSERT INTO quotes VALUES
                    ('2024-01-01T00:00:00.500000Z', 'A', 10),
                    ('2024-01-01T00:00:01.500000Z', 'B', 20),
                    ('2024-01-01T00:00:02.000000Z', 'B', 25),
                    ('2024-01-01T00:00:02.500000Z', 'A', 30),
                    ('2024-01-01T00:00:03.500000Z', 'B', 40),
                    ('2024-01-01T00:00:03.800000Z', 'A', 50)
                """);
    }

    private void createSlaveKeyFilterTables() throws Exception {
        execute("CREATE TABLE m (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO m VALUES (1, '2024-01-01T00:00:02Z'), (2, '2024-01-01T00:00:04Z')");
        execute("CREATE TABLE s (a INT, b INT, l LONG, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO s VALUES (1, 1, 1, 1.0, '2024-01-01T00:00:01Z'), (2, 9, 2, 2.0, '2024-01-01T00:00:03Z')");
    }

    // Trades of symbols B and A at distinct timestamps, ti and ci as copies with a symbol index and a covering
    // index, prices for an ASOF JOIN, quotes of each trade's symbol 0s and 1s after the trade, and a weight for
    // each symbol. The trades take the left-hand timestamp type, prices and quotes the right-hand one.
    private void createRowIdJoinTables() throws Exception {
        final String leftType = leftTableTimestampType.getTypeName();
        final String rightType = rightTableTimestampType.getTypeName();
        executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", leftType);
        executeWithRewriteTimestamp("CREATE TABLE ti (ts #TIMESTAMP, sym SYMBOL INDEX, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", leftType);
        executeWithRewriteTimestamp(
                "CREATE TABLE ci (ts #TIMESTAMP, sym SYMBOL INDEX TYPE POSTING EF INCLUDE (price), price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                leftType
        );
        executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", rightType);
        executeWithRewriteTimestamp("CREATE TABLE quotes (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", rightType);
        execute("CREATE TABLE weights (sym SYMBOL, w DOUBLE)");
        final String trades = """
                ('2024-01-01T08:00:00.000000Z', 'B', 2.0),
                ('2024-01-01T08:00:05.000000Z', 'B', 4.0),
                ('2024-01-01T09:00:00.000000Z', 'A', 1.0),
                ('2024-01-01T09:00:10.000000Z', 'A', 3.0),
                ('2024-01-02T09:00:00.000000Z', 'A', 5.0)""";
        execute("INSERT INTO trades VALUES " + trades);
        execute("INSERT INTO ti VALUES " + trades);
        execute("INSERT INTO ci VALUES " + trades);
        execute("""
                INSERT INTO prices VALUES
                    ('2024-01-01T07:59:50.000000Z', 'B', 6.0),
                    ('2024-01-01T08:59:30.000000Z', 'A', 2.0),
                    ('2024-01-01T09:00:05.000000Z', 'A', 4.0),
                    ('2024-01-02T08:59:30.000000Z', 'A', 3.0)""");
        execute("""
                INSERT INTO quotes VALUES
                    ('2024-01-01T08:00:00.000000Z', 'B', 200.0),
                    ('2024-01-01T08:00:01.000000Z', 'B', 201.0),
                    ('2024-01-01T08:00:05.000000Z', 'B', 202.0),
                    ('2024-01-01T08:00:06.000000Z', 'B', 203.0),
                    ('2024-01-01T09:00:00.000000Z', 'A', 100.0),
                    ('2024-01-01T09:00:01.000000Z', 'A', 101.0),
                    ('2024-01-01T09:00:10.000000Z', 'A', 102.0),
                    ('2024-01-01T09:00:11.000000Z', 'A', 103.0),
                    ('2024-01-02T09:00:00.000000Z', 'A', 104.0),
                    ('2024-01-02T09:00:01.000000Z', 'A', 105.0)""");
        execute("INSERT INTO weights VALUES ('A', 10.0), ('B', 20.0)");
        drainWalQueue();
    }

    private void createSelfJoinSymbolSharedTable() throws Exception {
        executeWithRewriteTimestamp("CREATE TABLE x (id INT, s SYMBOL, a SYMBOL, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
        execute("""
                INSERT INTO x VALUES
                    (0, 'A', 'B', 1.0, '1970-01-01T00:00:00.000001Z'),
                    (1, 'B', 'A', 2.0, '1970-01-01T00:00:00.000002Z'),
                    (2, 'A', 'A', 3.0, '1970-01-01T00:00:00.000003Z'),
                    (3, 'B', 'C', 4.0, '1970-01-01T00:00:00.000004Z')
                """);
    }

    // q holds 300 rows a minute apart, over 5 hourly partitions, and t 300 rows between them. k1 and k3
    // of t take the first key type, k2 the second, and q.k and q.j the third.
    private void createSharedKeyTypeTables(String[] types) throws Exception {
        execute("DROP TABLE IF EXISTS t");
        execute("DROP TABLE IF EXISTS q");
        executeWithRewriteTimestamp(
                "CREATE TABLE q AS (SELECT x id, " + sharedKeyValue(types[2]) + " k, " + sharedKeyValue(types[2]) + " j, "
                        + "timestamp_sequence(0, 60_000_000)::#TIMESTAMP ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY HOUR",
                rightTableTimestampType.getTypeName()
        );
        executeWithRewriteTimestamp(
                "CREATE TABLE t AS (SELECT x id, " + sharedKeyValue(types[0]) + " k1, " + sharedKeyValue(types[1]) + " k2, "
                        + sharedKeyValue(types[0]) + " k3, "
                        + "timestamp_sequence(30_000_000, 60_000_000)::#TIMESTAMP ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY HOUR",
                leftTableTimestampType.getTypeName()
        );
    }

    private void createSlaveSymbolSharedByMasterColumnsTables() throws Exception {
        executeWithRewriteTimestamp("CREATE TABLE tm (id INT, a SYMBOL, str STRING, b SYMBOL, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
        executeWithRewriteTimestamp("CREATE TABLE ps (s SYMBOL, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        execute("""
                INSERT INTO ps VALUES
                    ('A', 1.0, '1970-01-01T00:00:00.000001Z'),
                    ('B', 2.0, '1970-01-01T00:00:00.000002Z')
                """);
        execute("""
                INSERT INTO tm VALUES
                    (1, 'A', 'A', 'A', '1970-01-01T00:00:00.000010Z'),
                    (2, 'B', 'A', 'A', '1970-01-01T00:00:00.000020Z')
                """);
    }

    // Each symbol table orders its symbol ids differently: trades.s1 and trades.s2 hold C=0, A=1, B=2 and D=3,
    // prices.s B=0, A=1 and C=2, and prices.a B=0, C=1 and A=2, so a key that compares symbol ids through
    // the wrong symbol table matches the wrong rows. Trade 6 holds NULL keys, which match price 4, trade 7
    // holds D, which no price holds, and trade 1 comes before the price that trade 4 matches.
    private void createSymbolIdKeyTables() throws Exception {
        executeWithRewriteTimestamp("CREATE TABLE trades (id INT, s1 SYMBOL, s2 SYMBOL, st STRING, v VARCHAR, ts #TIMESTAMP) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
        executeWithRewriteTimestamp("CREATE TABLE prices (id INT, s SYMBOL, a SYMBOL, pst STRING, pv VARCHAR, i INT, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
        execute("""
                INSERT INTO prices VALUES
                    (1, 'B', 'B', 'B', 'B', 1, 1.0, '1970-01-01T00:00:00.000001Z'),
                    (2, 'A', 'C', 'A', 'C', 2, 2.0, '1970-01-01T00:00:00.000002Z'),
                    (3, 'C', 'A', 'C', 'C', 3, 3.0, '1970-01-01T00:00:00.000003Z'),
                    (4, NULL, NULL, NULL, NULL, 4, 4.0, '1970-01-01T00:00:00.000004Z'),
                    (5, 'A', 'A', 'A', 'A', 5, 5.0, '1970-01-01T00:00:00.000005Z'),
                    (6, 'B', 'B', 'B', 'A', 6, 6.0, '1970-01-01T00:00:00.000006Z'),
                    (7, 'C', 'C', 'C', 'C', 7, 7.0, '1970-01-01T00:00:00.000007Z'),
                    (8, 'A', 'B', 'B', 'B', 8, 8.0, '1970-01-01T00:00:00.000008Z')
                """);
        execute("""
                INSERT INTO trades VALUES
                    (1, 'C', 'C', 'C', 'C', '1970-01-01T00:00:00.000005Z'),
                    (2, 'A', 'A', 'A', 'A', '1970-01-01T00:00:00.000010Z'),
                    (3, 'B', 'B', 'B', 'B', '1970-01-01T00:00:00.000020Z'),
                    (4, 'C', 'C', 'C', 'C', '1970-01-01T00:00:00.000030Z'),
                    (5, 'A', 'B', 'B', 'A', '1970-01-01T00:00:00.000040Z'),
                    (6, NULL, NULL, NULL, NULL, '1970-01-01T00:00:00.000050Z'),
                    (7, 'D', 'D', 'D', 'D', '1970-01-01T00:00:00.000060Z')
                """);
    }

    private String getHorizonJoinPlanType() {
        return parallelHorizonJoinEnabled ? "Async Horizon Join workers: 1" : "Horizon Join";
    }

    private long getMinutesDivisor() {
        return leftTableTimestampType == TestTimestampType.MICRO ? 60_000_000L : 60_000_000_000L;
    }

    private String getMultiHorizonJoinPlanType() {
        return parallelHorizonJoinEnabled ? "Async Multi Horizon Join workers: 1" : "Multi Horizon Join";
    }

    private long getSecondsDivisor() {
        return leftTableTimestampType == TestTimestampType.MICRO ? 1_000_000L : 1_000_000_000L;
    }

    private String replaceExpectedMasterTimestamp(String expected) {
        return leftTableTimestampType == TestTimestampType.MICRO ? expected : expected.replace(".000000Z", ".000000000Z");
    }

    // One second in the unit of the master's timestamp, the unit HORIZON JOIN reports its offsets in.
    private String oneSecondOffset() {
        return String.valueOf(getSecondsDivisor());
    }

    private String queryLegacyResult(String query) throws SqlException {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try {
            return queryResult(query);
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private String queryResult(String query) throws SqlException {
        final StringSink result = new StringSink();
        printSql(query, result);
        return result.toString();
    }

    private void testHorizonJoinRightFilterCacheReopen(boolean isParallel, boolean isCachedHit) throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
            execute("CREATE TABLE trades (ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE quotes (ts TIMESTAMP, stamp STRING, price DOUBLE) TIMESTAMP(ts)");
            execute("INSERT INTO trades VALUES ('2000-01-01T00:00:02Z')");
            for (boolean hasMultipleSlaves : new boolean[]{false, true}) {
                for (boolean hasGroupKeys : new boolean[]{false, true}) {
                    for (boolean isNegated : new boolean[]{false, true}) {
                        for (boolean isNano : new boolean[]{false, true}) {
                            execute("TRUNCATE TABLE quotes");
                            final String matchingStamp = isNegated ? "2000-01-02" : "2000-01-01";
                            final String rejectedStamp = isNegated ? "2000-01-01" : "2000-01-02";
                            execute("INSERT INTO quotes VALUES ('2000-01-01T00:00:00Z', '"
                                    + (isCachedHit ? matchingStamp : rejectedStamp) + "', " + (isCachedHit ? 10 : 999) + ")");
                            final String filter = "stamp::SYMBOL " + (isNegated ? "!=" : "=")
                                    + " '2000-01-01'::" + (isNano ? "TIMESTAMP_NS" : "TIMESTAMP");
                            final String query = "SELECT " + (hasGroupKeys ? "h.offset, " : "")
                                    + "avg(q.price)" + (hasMultipleSlaves ? ", avg(r.price)" : "")
                                    + " FROM trades t HORIZON JOIN (quotes WHERE " + filter + ") q "
                                    + (hasMultipleSlaves ? "HORIZON JOIN (quotes WHERE " + filter + ") r " : "")
                                    + "LIST (0s) AS h";
                            final String header = (hasGroupKeys ? "offset\t" : "")
                                    + "avg" + (hasMultipleSlaves ? "\tavg1" : "") + "\n";
                            final String prefix = hasGroupKeys ? "0\t" : "";
                            final String expected = header + prefix + "10.0" + (hasMultipleSlaves ? "\t10.0" : "") + "\n";
                            try (RecordCursorFactory factory = select(query)) {
                                if (!isBatchEngine()) {
                                    // LEGACY verifies exact serial/async HorizonJoin*RecordCursorFactory subclass name.
                                    Assert.assertEquals((isParallel ? "Async" : "") + (hasMultipleSlaves ? "Multi" : "")
                                                    + "HorizonJoin" + (hasGroupKeys ? "" : "NotKeyed") + "RecordCursorFactory",
                                            factory.getBaseFactory().getClass().getSimpleName());
                                }
                                new QueryAssertion(engine, factory).withContext(sqlExecutionContext).inferRandomAccess().expectSize()
                                        .returns(isCachedHit ? expected
                                                : header + prefix + "null" + (hasMultipleSlaves ? "\tnull" : "") + "\n");
                                execute("INSERT INTO quotes VALUES ('2000-01-01T00:00:01Z', '"
                                        + (isCachedHit ? rejectedStamp : matchingStamp) + "', " + (isCachedHit ? 999 : 10) + ")");
                                assertQuery(query).inferRandomAccess().expectSize().returns(expected);
                                new QueryAssertion(engine, factory).withContext(sqlExecutionContext).inferRandomAccess().expectSize()
                                        .returns(expected);
                            }
                        }
                    }
                }
            }
        });
    }
}
