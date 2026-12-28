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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestMatchFunctionFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinAtom;
import io.questdb.griffin.engine.join.AsyncWindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.WindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.WindowJoinRecordCursorFactory;
import io.questdb.mp.WorkerPool;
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
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@RunWith(Parameterized.class)
public class WindowJoinTest extends AbstractCairoTest {
    // The WINDOW JOIN whose rows SPLICE JOIN and the single-threaded HORIZON JOIN read by row id. It averages the
    // prices of each trade's symbol over the minute up to the trade, and its projection reorders the master
    // columns, so the WINDOW JOIN designates projection slot 2.
    private static final String ROW_ID_JOIN_WINDOW_JOIN = "SELECT t.sym, avg(p.price) ap, t.ts FROM trades t " +
            "WINDOW JOIN prices p ON (t.sym = p.sym) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
    // ROW_ID_JOIN_WINDOW_JOIN restricted to the trades of symbol A, so that a keyed SPLICE JOIN reads one key on
    // that side.
    private static final String SORTED_SYMBOL_A_WINDOW_JOIN = "(" + ROW_ID_JOIN_WINDOW_JOIN + " WHERE t.sym = 'A' ORDER BY t.ts)";
    // ROW_ID_JOIN_WINDOW_JOIN sorted by the master's designated timestamp. Its rows already arrive in that order.
    private static final String SORTED_WINDOW_JOIN = "(" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts)";
    private final TestTimestampType leftTableTimestampType;
    private final TestTimestampType rightTableTimestampType;
    private final StringSink sink = new StringSink();
    private boolean includePrevailing;
    private boolean leftConvertParquet;
    private boolean rightConvertParquet;

    public WindowJoinTest(TestTimestampType leftTimestampType, TestTimestampType rightTimestampType) {
        this.leftTableTimestampType = leftTimestampType;
        this.rightTableTimestampType = rightTimestampType;
    }

    @Parameterized.Parameters(name = "{0}-{1}")
    public static Collection<Object[]> testParams() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO, TestTimestampType.MICRO}, {TestTimestampType.MICRO, TestTimestampType.NANO},
                {TestTimestampType.NANO, TestTimestampType.MICRO}, {TestTimestampType.NANO, TestTimestampType.NANO}
        });
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 4);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 8);
        final Rnd rnd = TestUtils.generateRandom(LOG);
        AsyncWindowJoinAtom.GROUP_BY_VALUE_USE_COMPACT_DIRECT_MAP = rnd.nextBoolean();
        sink.clear();
        includePrevailing = rnd.nextBoolean();
        leftConvertParquet = rnd.nextBoolean();
        rightConvertParquet = rnd.nextBoolean();
        enableCompositePartitionRandomisation(rnd);
    }

    @Test
    public void testAggregateNotTrivialColumn() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price + 1) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, sum(price1 + 1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }

            assertQuery("select t.sym, t.price, t.ts, sum(p.price + 1) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      symbol: sym=sym\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "Window Join",
                            "keys: [ts, sym]",
                            "range: between 1m preceding and 1m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym",
                            "values: [sum(price + 1) AS window_price]"
                    )
                    .timestamp("ts")
                    .returns(sink);

            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price + 1) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, sum(price1 + 1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from trades t
                                            left join prices p
                                            on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, sum(p.price + 1) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "Window Join",
                            "keys: [ts, sym]",
                            "range: between 1m preceding and 1m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "values: [sum(price + 1) AS window_price]"
                    )
                    .timestamp("ts")
                    .returns(sink);

            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, count(p.ts)  " +
                        "from trades t " +
                        "left join prices p " +
                        "on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, count(pts) from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1, ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }

            assertQuery("select t.sym, t.price, t.ts, count() " +
                    "from trades t " +
                    "window join prices p " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "Window Join",
                            "keys: [ts, sym]",
                            "range: between 1m preceding and 1m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "values: [count()]"
                    )
                    .timestamp("ts")
                    .returns(sink);
        });
    }

    @Test
    public void testAggregateNotTrivialColumnCastRequired() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute(
                    "create table x (" +
                            "  s symbol," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );
            execute(
                    "create table y (" +
                            "  s symbol," +
                            "  x long," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );

            execute(
                    "insert into x values " +
                            "('sym0', '2023-01-01T09:00:00.000000Z');"
            );
            execute(
                    "insert into y values " +
                            "('sym0', null, '2023-01-01T08:59:58.000000Z')," +
                            "('sym0', null, '2023-01-01T08:59:59.000000Z')," +
                            "('sym0', 1, '2023-01-01T09:00:00.000000Z')," +
                            "('sym0', 2, '2023-01-01T09:00:01.000000Z')," +
                            "('sym0', 3, '2023-01-01T09:00:02.000000Z');"
            );

            assertQuery("select x.*, avg(y.x) as avg_y " +
                    "from x " +
                    "window join y " +
                    "on (x.s = y.s) " +
                    " range between 1 second preceding and 1 second following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by x.ts, x.s;")
                    .withPlan("""
                            Encode sort
                              keys: [ts, s]
                                Async Window Fast Join workers: 1
                                  vectorized: true
                                  symbol: s=s
                            """ +
                            "      window lo: 1000000 preceding" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n")
                            +
                            """
                                          window hi: 1000000 following
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: x
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: y
                                    """)
                    .withBatchPlanContaining(
                            "Sort",
                            "Window Join",
                            "keys: [ts, s]",
                            "range: between 1s preceding and 1s following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: s = s",
                            "values: [avg(x) AS avg_y]"
                    )
                    .timestamp("ts")
                    .returns("""
                            s\tts\tavg_y
                            sym0\t2023-01-01T09:00:00.000000Z\t1.5
                            """);
        });
    }

    @Test
    public void testAsOfJoinMatchesNullSymbolOfEmptyWindow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wn_trades (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO wn_trades VALUES ('2024-01-01T00:00:00Z', 'A'), ('2024-01-01T00:00:02Z', 'B')");
            execute("CREATE TABLE wn_quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO wn_quotes VALUES ('2024-01-01T00:00:01Z', 'A', 1.0)");
            execute("CREATE TABLE wn_probes (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO wn_probes VALUES ('2024-01-01T00:00:05Z', NULL), ('2024-01-01T00:00:06Z', 'A'), ('2024-01-01T00:00:07Z', 'B')");
            // a window join that matches no row reads NULL from first(sym) in every row; the probe with a NULL symbol
            // matches the latest of them
            final String window = "SELECT t.ts, count() c, first(q.sym) sym FROM wn_trades t WINDOW JOIN wn_quotes q ON (1 = 0) "
                    + "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW";
            execute("CREATE TABLE wn_ref AS (" + window + ") TIMESTAMP(ts)");
            final String expected = """
                    ts\tsym\tc
                    2024-01-01T00:00:05.000000Z\t\t0
                    2024-01-01T00:00:06.000000Z\tA\tnull
                    2024-01-01T00:00:07.000000Z\tB\tnull
                    """;
            final String reference = "SELECT p.ts, p.sym, s.c FROM wn_probes p ASOF JOIN wn_ref s ON (sym)";
            final String fast = "SELECT p.ts, p.sym, s.c FROM wn_probes p ASOF JOIN (" + window + ") s ON (sym)";
            assertQuery(fast).noRandomAccess().expectSize().timestamp("ts")
                    .withPlanContaining("AsOf Join Fast")
                    .withBatchPlanContaining("Asof Join Sweep", "Window Join", "filter: false")
                    .withBatchPlanNotContaining("wn_quotes")
                    .returns(expected);
            assertSqlCursors(reference, fast);
            final String light = "SELECT p.ts, p.sym, s.c FROM wn_probes p ASOF JOIN ((" + window + ") WHERE c >= 0) s ON (sym)";
            assertQuery(light).noRandomAccess().expectSize().timestamp("ts")
                    .withPlanContaining("AsOf Join Light")
                    .withBatchPlanContaining("Asof Join Sweep", "Filter", "Window Join", "filter: c >= 0", "filter: false")
                    .withBatchPlanNotContaining("wn_quotes")
                    .returns(expected);
            assertSqlCursors(reference, light);
        });
    }

    @Test
    public void testBasicWindowJoin() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            // window around current row
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      symbol: sym=sym\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "Window Join",
                            "keys: [ts, sym]",
                            "range: between 1m preceding and 1m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym",
                            "values: [sum(price) AS window_price]"
                    )
                    .timestamp("ts")
                    .returns(sink);

            // window in the past
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                        "from trades t " +
                        "window join prices p " +
                        "on (t.sym = p.sym) " +
                        " range between 2 minute preceding and 1 minute preceding " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', -1, t.ts)
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -2, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 2 minute preceding and 1 minute preceding " +
                    "order by t.ts, t.sym;")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(sink.toString());

            // window in the future
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', 1, t.ts) AND p.ts <= dateadd('m', 2, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', 1, t.ts) AND p.ts <= dateadd('m', 2, t.ts)
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', 1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }

            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute following and 2 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(sink);
        });
    }

    @Test
    public void testBindVariableInSelectList() throws Exception {
        // The optimizer used to put the bind variable in a virtual model under the window join model,
        // which hid the join from the window join model and failed code generation. It now lifts the
        // bind variable to the projection above the join, as it does for a constant.
        assertMemoryLeak(() -> {
            prepareTable();
            bindVariableService.clear();
            bindVariableService.setStr(0, "x");

            final String windowJoin = "FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING" + (includePrevailing ? " INCLUDE PREVAILING" : " EXCLUDE PREVAILING");
            assertQuery("SELECT $1 tag, count() c " + windowJoin)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("functions: [$0::string,c]")
                    .withBatchPlanContaining("Projection", "Window Join", "columns: [$1 AS tag, c]")
                    .returns("""
                            tag\tc
                            x\t3
                            x\t3
                            x\t3
                            x\t3
                            x\t3
                            x\t3
                            x\t3
                            x\t3
                            x\t2
                            x\t1
                            x\t2
                            x\t1
                            x\t2
                            x\t1
                            x\t2
                            x\t1
                            x\t1
                            x\t1
                            x\t1
                            x\t1
                            """);
            assertQuery("SELECT tag, count() n, sum(c) c FROM (SELECT count() c, $1 tag " + windowJoin + ")")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            tag\tn\tc
                            x\t20\t40
                            """);
        });
    }

    @Test
    public void testCalcSize() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            assertSkipToAndCalculateSize(
                    "select t.sym, t.price, t.ts, sum(t.price) as window_price " +
                            "from trades t " +
                            "window join prices p " +
                            "on (t.sym = p.sym) " +
                            " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                            "order by t.ts, t.sym",
                    20
            );
            assertSkipToAndCalculateSize(
                    "select t.sym, t.price, t.ts, sum(t.price) as window_price " +
                            "from trades t " +
                            "window join prices p " +
                            " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                            "order by t.ts, t.sym",
                    20
            );
            assertSkipToAndCalculateSize(
                    "select t.sym, t.price, t.ts, sum(t.price) as window_price " +
                            "from trades t " +
                            "window join prices p " +
                            "on t.sym = p.sym " +
                            " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                            " where t.price < 450 " +
                            "order by t.ts, t.sym",
                    3
            );
            assertSkipToAndCalculateSize(
                    "select t.sym, t.price, t.ts, sum(t.price) as window_price " +
                            "from trades t " +
                            "window join prices p " +
                            " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                            " where t.price < 450 " +
                            "order by t.ts, t.sym",
                    3
            );
        });
    }

    @Test
    public void testConsecutiveWindowJoinsOfAliasNamedAfterAggregate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, tag SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes (ts TIMESTAMP, tag SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    ('2024-01-01T00:00:03.000000Z', 'a', 100.0),
                    ('2024-01-01T00:00:05.000000Z', 'b', 200.0)
                    """);
            execute("""
                    INSERT INTO quotes VALUES
                    ('2024-01-01T00:00:01.000000Z', 'a', 1.0),
                    ('2024-01-01T00:00:02.000000Z', 'a', 2.0),
                    ('2024-01-01T00:00:03.000000Z', 'b', 4.0),
                    ('2024-01-01T00:00:04.000000Z', 'a', 8.0),
                    ('2024-01-01T00:00:05.000000Z', 'b', 16.0)
                    """);
            // the alias of the first aggregate names a group-by function, and the second join still sums its slave in batches:
            // a over [1s, 3s] holds 1 + 2 and over [2s, 4s] holds 2 + 8; b over [3s, 5s] holds 4 + 16 and over [4s, 6s] holds 16
            assertQuery("""
                    SELECT t.ts, sum(q.price), sum(q1.price) FROM trades t
                    WINDOW JOIN quotes q ON tag RANGE BETWEEN 2 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                    WINDOW JOIN quotes q1 ON tag RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING EXCLUDE PREVAILING
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Window Fast Join", "vectorized: true")
                    .withBatchPlanContaining("Window Join", "condition: tag = tag", "values: [sum(price) AS sum1]")
                    .timestamp("ts")
                    .returns("""
                            ts	sum	sum1
                            2024-01-01T00:00:03.000000Z	3.0	10.0
                            2024-01-01T00:00:05.000000Z	20.0	16.0
                            """);
        });
    }

    @Test
    public void testConstantArgumentAggregates() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ca_trades (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE ca_prices (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ca_trades VALUES
                        ('a', '2024-01-01T09:00:00.000000Z'),
                        ('a', '2024-01-01T09:01:00.000000Z'),
                        ('b', '2024-01-01T09:02:00.000000Z')""");
            execute("""
                    INSERT INTO ca_prices VALUES
                        ('a', 1.0, '2024-01-01T08:59:30.000000Z'),
                        ('a', 2.0, '2024-01-01T09:00:30.000000Z'),
                        ('b', 3.0, '2024-01-01T09:01:30.000000Z')""");

            assertQuery("SELECT t.ts, bool_or(false) b, count() c FROM ca_trades t WINDOW JOIN ca_prices p ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tb\tc
                            2024-01-01T09:00:00.000000Z\tfalse\t1
                            2024-01-01T09:01:00.000000Z\tfalse\t1
                            2024-01-01T09:02:00.000000Z\tfalse\t1
                            """);

            assertQuery("SELECT t.ts, count() c, bit_or(5) o, bit_xor(5) x FROM ca_trades t WINDOW JOIN ca_prices p ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW INCLUDE PREVAILING")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tc\to\tx
                            2024-01-01T09:00:00.000000Z\t1\t5\t5
                            2024-01-01T09:01:00.000000Z\t2\t5\t0
                            2024-01-01T09:02:00.000000Z\t1\t5\t5
                            """);

            assertQuery("SELECT t.ts, bool_or(false) b, count() c, sum(p.price) s, t.sym FROM ca_trades t WINDOW JOIN ca_prices p ON (t.sym = p.sym AND 1 = 0) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tb\tc\ts\tsym
                            2024-01-01T09:00:00.000000Z\tfalse\t0\tnull\ta
                            2024-01-01T09:01:00.000000Z\tfalse\t0\tnull\ta
                            2024-01-01T09:02:00.000000Z\tfalse\t0\tnull\tb
                            """);
        });
    }

    @Test
    public void testConstantFalseFilterAggregatesReadEmptyWindowValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cz_trades (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE cz_prices (sym SYMBOL, price DOUBLE, qty INT, s STRING, d DECIMAL(18, 2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO cz_trades VALUES
                        ('a', '2024-01-01T09:00:00.000000Z'),
                        ('a', '2024-01-01T09:01:00.000000Z'),
                        ('b', '2024-01-01T09:02:00.000000Z')""");
            execute("""
                    INSERT INTO cz_prices VALUES
                        ('a', 1.0, 1, 'x', 1.25m, '2024-01-01T08:59:30.000000Z'),
                        ('a', 2.0, 2, 'y', 2.25m, '2024-01-01T09:00:30.000000Z'),
                        ('b', 3.0, 3, 'z', 3.25m, '2024-01-01T09:01:30.000000Z')""");
            final String aggregates = "count() c, count(p.price) cp, count_distinct(p.qty) cd, count_distinct(p.sym) cs, " +
                    "approx_count_distinct(p.qty) acd, sum(p.price) s, bool_or(p.price > 0) b, string_agg(p.s, ',') sa, sum(p.d) sd, first(p.sym) fs";
            final String expected = """
                    ts\tc\tcp\tcd\tcs\tacd\ts\tb\tsa\tsd\tfs
                    2024-01-01T09:00:00.000000Z\t0\t0\t0\t0\t0\tnull\tfalse\t\t\t
                    2024-01-01T09:01:00.000000Z\t0\t0\t0\t0\t0\tnull\tfalse\t\t\t
                    2024-01-01T09:02:00.000000Z\t0\t0\t0\t0\t0\tnull\tfalse\t\t\t
                    """;
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                assertQuery("SELECT t.ts, " + aggregates + " FROM cz_trades t WINDOW JOIN cz_prices p ON (t.sym = p.sym AND p.price < 0) " +
                        "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                assertQuery("SELECT t.ts, " + aggregates + " FROM cz_trades t WINDOW JOIN cz_prices p ON (t.sym = p.sym AND 1 = 0) " +
                        "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW")
                        .noLeakCheck()
                        .withPlan("""
                                ExtraEmptyValueColumnRecord
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cz_trades
                                """)
                        .withBatchPlanContaining("Window Join", "Table Scan", "cz_trades", "filter: false")
                        .withBatchPlanNotContaining("cz_prices")
                        .timestamp("ts")
                        .expectSize()
                        .returns(expected);
                assertQuery("SELECT sum(c) c, sum(cd) cd, sum(acd) acd, count(s) s FROM (" +
                        "SELECT t.ts, count() c, count_distinct(p.qty) cd, approx_count_distinct(p.qty) acd, sum(p.price) s " +
                        "FROM cz_trades t WINDOW JOIN cz_prices p ON (1 = 0) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW)")
                        .noLeakCheck()
                        .withPlan("""
                                GroupBy vectorized: false
                                  values: [sum(c),sum(cd),sum(acd),count(s)]
                                    SelectedRecord
                                        ExtraEmptyValueColumnRecord
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: cz_trades
                                """)
                        .withBatchPlanContaining("Group By", "Window Join", "cz_trades", "filter: false")
                        .withBatchPlanNotContaining("cz_prices")
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                c\tcd\tacd\ts
                                0\t0\t0\t0
                                """);
                assertQuery("SELECT t.ts, count() c, sum(p2.price) s2 FROM cz_trades t " +
                        "WINDOW JOIN cz_prices p ON (1 = 0) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW " +
                        "WINDOW JOIN cz_prices p2 ON (t.sym = p2.sym) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW")
                        .noLeakCheck()
                        .withPlan("""
                                Window Fast Join
                                  vectorized: true
                                  symbol: t.sym=sym
                                  window lo: 60000000 preceding (include prevailing)
                                  window hi: current row
                                    ExtraEmptyValueColumnRecord
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cz_trades
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cz_prices
                                """)
                        .withBatchPlanContaining("Window Join", "cz_trades", "cz_prices", "condition: sym = sym", "filter: false")
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                ts\tc\ts2
                                2024-01-01T09:00:00.000000Z\t0\t1.0
                                2024-01-01T09:01:00.000000Z\t0\t3.0
                                2024-01-01T09:02:00.000000Z\t0\t3.0
                                """);
            }
            assertQuery("SELECT t.ts, t.sym, count() c, first(p.sym) fs FROM cz_trades t WINDOW JOIN cz_prices p ON (1 = 0) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW ORDER BY t.ts DESC LIMIT 2")
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort light lo: 2
                              keys: [ts desc]
                                ExtraEmptyValueColumnRecord
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cz_trades
                            """)
                    .withBatchPlanContaining("Top K", "limit: 2", "keys: [ts desc]", "Window Join", "filter: false")
                    .withBatchPlanNotContaining("cz_prices")
                    .timestampDesc("ts")
                    .expectSize()
                    .returns("""
                            ts\tsym\tc\tfs
                            2024-01-01T09:02:00.000000Z\tb\t0\t
                            2024-01-01T09:01:00.000000Z\ta\t0\t
                            """);
            assertQuery("SELECT t.ts, sum(p2.price) s2, count(p.price) c FROM cz_trades t " +
                    "WINDOW JOIN cz_prices p2 ON (t.sym = p2.sym) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW " +
                    "WINDOW JOIN cz_prices p ON (1 = 0) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW")
                    .noLeakCheck()
                    .withPlanContaining("ExtraEmptyValueColumnRecord")
                    .withBatchPlanContaining("Window Join", "filter: false", "values: [count(price) AS c]")
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\ts2\tc
                            2024-01-01T09:00:00.000000Z\t1.0\t0
                            2024-01-01T09:01:00.000000Z\t3.0\t0
                            2024-01-01T09:02:00.000000Z\t3.0\t0
                            """);
            assertQuery("SELECT fs, sum(c) c, count() n FROM (SELECT t.ts, count() c, first(p.sym) fs FROM cz_trades t " +
                    "WINDOW JOIN cz_prices p ON (1 = 0) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            fs\tc\tn
                            \t0\t3
                            """);
        });
    }

    @Test
    public void testConstantFalseFilterAsyncAggregateOverSplicedColumns() throws Exception {
        // Aggregating a spliced null column drives the query through the parallel group-by, which asks
        // ExtraNullColumnCursorFactory for a PAGE FRAME cursor rather than a record cursor. That cursor
        // used to hand out the master's column mapping verbatim - one entry per master column, none for
        // the spliced ones - while reporting the full spliced column count everywhere else, so every
        // consumer that indexes the mapping by query column read past its end.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cfa_trades (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE cfa_prices (sym SYMBOL, l LONG, l256 LONG256, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO cfa_trades VALUES ('a', '2024-01-01T00:00:00.000000Z'), ('a', '2024-01-01T00:01:00.000000Z')");
            execute("INSERT INTO cfa_prices VALUES ('a', 7, '0x01', '2024-01-01T00:00:00.000000Z')");

            // SelectedRecordCursorFactory.wrap projects the mapping through columnCrossIndex, so a
            // projection that keeps a spliced column reads the out-of-range entry first.
            assertQuery("""
                    SELECT sum(x), count(x), min(x), max(x) FROM (
                      SELECT t.ts, sum(p.l) x
                      FROM cfa_trades t WINDOW JOIN cfa_prices p ON (0 = 1)
                      RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW
                    )""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            sum\tcount\tmin\tmax
                            null\t0\tnull\tnull
                            """);

            // count() over a spliced LONG256 reaches CountLong256GroupByFunction, whose
            // Long256Impl.isNull does an unchecked cast - the sibling defect in ExtraNullColumnRecord.
            // It is only reachable from SQL once the page frame cursor stops throwing.
            assertQuery("""
                    SELECT count(s) FROM (
                      SELECT t.ts, sum(p.l256) s
                      FROM cfa_trades t WINDOW JOIN cfa_prices p ON (0 = 1)
                      RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW
                    )""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);

            // EXPLAIN builds the same cursor, so the plan was not inspectable either.
            final String explainSql = """
                    SELECT count(x) FROM (
                      SELECT t.ts, sum(p.l) x
                      FROM cfa_trades t WINDOW JOIN cfa_prices p ON (0 = 1)
                      RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW
                    )""";
            if (!isBatchEngine()) {
                // LEGACY folds constant-false WINDOW JOIN to ExtraNullColumnRecord under Async Group By.
                assertQuery("EXPLAIN " + explainSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                QUERY PLAN
                                Async Group By workers: 1
                                  vectorized: true
                                  values: [count(x)]
                                  filter: null
                                    SelectedRecord
                                        ExtraNullColumnRecord
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: cfa_trades
                                """);
            } else {
                // BATCH folds constant-false WINDOW JOIN to Window Join (filter: false) and elides cfa_prices.
                assertQuery(explainSql)
                        .noLeakCheck()
                        .withPlanNotContaining("cfa_prices")
                        .assertsPlanContaining("Group By", "Window Join", "cfa_trades", "filter: false", "values: [count(x)]");
            }
        });
    }

    @Test
    public void testConstantFalseFilterNullPadsDecimalAndVarSizeColumns() throws Exception {
        // A WINDOW JOIN whose ON filter folds to constant false drops the join entirely and wraps the
        // master in ExtraNullColumnCursorFactory, which splices one null column per window aggregate.
        // The spliced columns carry the group-by functions' return types, so a DECIMAL aggregate fell
        // through to Record's defaults - all six getDecimal* throw UnsupportedOperationException. The
        // sibling HorizonJoinRecord was audited for exactly this gap; this record was missed.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cf_trades (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    CREATE TABLE cf_prices (
                      sym SYMBOL,
                      d8 DECIMAL(2,1), d16 DECIMAL(4,1), d32 DECIMAL(9,2),
                      d64 DECIMAL(18,2), d128 DECIMAL(38,2), d256 DECIMAL(76,2),
                      s STRING, v VARCHAR, b BINARY,
                      ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("INSERT INTO cf_trades VALUES ('a', '2024-01-01T00:00:00.000000Z'), ('a', '2024-01-01T00:01:00.000000Z')");
            execute("""
                    INSERT INTO cf_prices VALUES ('a', 1.5::decimal(2,1), 2.5::decimal(4,1), 3.25::decimal(9,2),
                      4.25::decimal(18,2), 5.25::decimal(38,2), 6.25::decimal(76,2), 'str', 'vch', null,
                      '2024-01-01T00:00:00.000000Z')""");

            // Every DECIMAL width reaches a different getter; all six used to throw.
            assertQuery("SELECT t.ts, first(p.d8) f8, first(p.d16) f16, first(p.d32) f32, first(p.d64) f64, " +
                    "first(p.d128) f128, first(p.d256) f256 FROM cf_trades t WINDOW JOIN cf_prices p ON (0 = 1) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tf8\tf16\tf32\tf64\tf128\tf256
                            2024-01-01T00:00:00.000000Z\t\t\t\t\t\t
                            2024-01-01T00:01:00.000000Z\t\t\t\t\t\t
                            """);

            // sum/avg widen the DECIMAL, so they land on getDecimal128 / getDecimal64 where first()
            // on the same column would not.
            assertQuery("SELECT t.ts, sum(p.d64) s64, avg(p.d64) a64, min(p.d64) m64, max(p.d64) x64 " +
                    "FROM cf_trades t WINDOW JOIN cf_prices p ON (0 = 1) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ts64\ta64\tm64\tx64
                            2024-01-01T00:00:00.000000Z\t\t\t\t
                            2024-01-01T00:01:00.000000Z\t\t\t\t
                            """);

            // length() reads getStrLen straight off the record, so it pins the NULL_LEN contract the
            // spliced columns used to break by answering 0.
            assertQuery("SELECT t.ts, first(p.s) fs, first(p.v) fv, length(first(p.s)) ls " +
                    "FROM cf_trades t WINDOW JOIN cf_prices p ON (0 = 1) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tfs\tfv\tls
                            2024-01-01T00:00:00.000000Z\t\t\t-1
                            2024-01-01T00:01:00.000000Z\t\t\t-1
                            """);

            // EqVarcharFunctionFactory decides IS NULL by comparing getVarcharSize against
            // TableUtils.NULL_LEN, so answering 0 made a spliced NULL varchar test as NOT NULL - a
            // wrong result rather than an exception.
            assertQuery("SELECT ts, fv FROM (SELECT t.ts, first(p.v) fv FROM cf_trades t " +
                    "WINDOW JOIN cf_prices p ON (0 = 1) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW) " +
                    "WHERE fv IS NULL")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tfv
                            2024-01-01T00:00:00.000000Z\t
                            2024-01-01T00:01:00.000000Z\t
                            """);
        });
    }

    @Test
    public void testConstantFalseFilterPadsAggregatesByTheirEmptyResult() throws Exception {
        // A WINDOW JOIN whose filter is constant false aggregates no rows: it pads the aggregates that return NULL
        // over no rows with NULL and computes the others, a count and isOrdered(), which is true over no rows.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES ('2021-01-01T00:00:00', 1), ('2021-01-01T00:00:01', 2)");
            execute("CREATE TABLE p (ts TIMESTAMP, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO p VALUES ('2021-01-01T00:00:00', 1.0)");
            final String[][] cases = {
                    {"max(p.v)", "ExtraNullColumnRecord\n", "null"},
                    {"stddev_samp(p.v)", "ExtraNullColumnRecord\n", "null"},
                    {"string_agg(p.v::STRING, ',')", "ExtraNullColumnRecord\n", ""},
                    {"count(p.v)", "ExtraEmptyValueColumnRecord\n", "0"},
                    {"isOrdered(p.v::LONG)", "ExtraEmptyValueColumnRecord\n", "true"}
            };
            for (String[] c : cases) {
                assertQuery("SELECT m.x, " + c[0] + " a FROM m WINDOW JOIN p ON (1 = 2) RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING EXCLUDE PREVAILING")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining(c[1])
                        .withBatchPlanContaining("Window Join", "Table Scan", "filter: false")
                        .withBatchPlanNotContaining("| p")
                        .returns("x\ta\n1\t" + c[2] + "\n2\t" + c[2] + "\n");
            }
        });
    }

    @Test
    public void testConstantFalseFilterParquetMasterSplicedColumnsReadNull() throws Exception {
        // The same truncated column mapping is what PageFrameMemoryPool.resolveParquetColumn consults
        // to map a query column onto a parquet column. Reading past the mapping picked up a stale slot
        // that decoded as writer index 0, so on a parquet master partition the spliced NULL column
        // silently served an unrelated master column's values instead of failing.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cfp_trades (a LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE cfp_prices (l LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO cfp_trades VALUES
                      (111, '2024-01-01T00:00:00.000000Z'),
                      (222, '2024-01-01T00:01:00.000000Z'),
                      (333, '2024-01-02T00:00:00.000000Z')""");
            execute("INSERT INTO cfp_prices VALUES (1, '2024-01-01T00:00:00.000000Z')");
            // Only a non-active partition converts, hence the second day.
            execute("ALTER TABLE cfp_trades CONVERT PARTITION TO PARQUET WHERE ts = '2024-01-01'");
            assertQuery("SELECT name, isParquet FROM table_partitions('cfp_trades')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            name\tisParquet
                            2024-01-01\ttrue
                            2024-01-02\tfalse
                            """);

            // Every x is NULL - the join was dropped. Before the fix the two parquet rows answered
            // cfp_trades.a instead, giving sum=333, count=2, min=111, max=222.
            assertQuery("""
                    SELECT sum(x), count(x), min(x), max(x) FROM (
                      SELECT t.ts, sum(p.l) x
                      FROM cfp_trades t WINDOW JOIN cfp_prices p ON (0 = 1)
                      RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW
                    )""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            sum\tcount\tmin\tmax
                            null\t0\tnull\tnull
                            """);
        });
    }

    @Test
    public void testConstantFalseJoinFilterCountsEmptyWindowAsZero() throws Exception {
        // An ON clause that matches no row leaves every window empty. The regular path reports each
        // aggregate's empty value, set by GroupByFunction.setEmpty(): 0 for count(), NULL for sum().
        // An ON clause that folds to constant false has to report the same values. A tick expression
        // that holds no instant, such as '2024-01-06#workday' (a Saturday), folds to constant false.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String[] conditions = {
                    "t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND p.pts2 IN '2024-01-06#workday'",
                    "t.ts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND 1 = 0",
                    "t.sym = p.sym AND false"
            };
            final String leftType = leftTableTimestampType.getTypeName();
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String prevailing : new String[]{"EXCLUDE PREVAILING", "INCLUDE PREVAILING"}) {
                    for (String condition : conditions) {
                        final String windowJoin = "FROM cz_trades t WINDOW JOIN cz_prices p ON (" + condition + ") " +
                                "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW " + prevailing;
                        assertQuery("SELECT t.ts, count() c, count(p.price) cp, sum(p.price) s " + windowJoin)
                                .noLeakCheck()
                                .timestamp("ts")
                                .supportsRandomAccess(true)
                                .expectSize()
                                .withPlan("""
                                        ExtraEmptyValueColumnRecord
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: cz_trades
                                        """)
                                .withBatchPlanContaining("Window Join", "cz_trades", "filter: false")
                                .withBatchPlanNotContaining("cz_prices")
                                .returns(replaceTimestampSuffix("""
                                        ts\tc\tcp\ts
                                        2024-01-01T09:00:00.000000Z\t0\t0\tnull
                                        2024-01-01T09:01:00.000000Z\t0\t0\tnull
                                        2024-01-01T09:02:00.000000Z\t0\t0\tnull
                                        """, leftType));

                        // A master column follows the aggregates, so the projection reorders the columns.
                        assertQuery("SELECT t.ts, count() c, sum(p.price) s, t.sym " + windowJoin)
                                .noLeakCheck()
                                .timestamp("ts")
                                .supportsRandomAccess(true)
                                .expectSize()
                                .withPlan("""
                                        SelectedRecord
                                            ExtraEmptyValueColumnRecord
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: cz_trades
                                        """)
                                .withBatchPlanContaining("Projection", "Window Join", "cz_trades", "filter: false")
                                .withBatchPlanNotContaining("cz_prices")
                                .returns(replaceTimestampSuffix("""
                                        ts\tc\ts\tsym
                                        2024-01-01T09:00:00.000000Z\t0\tnull\ta
                                        2024-01-01T09:01:00.000000Z\t0\tnull\ta
                                        2024-01-01T09:02:00.000000Z\t0\tnull\tb
                                        """, leftType));

                        // The splice offers no page frames once it reports count() as 0, so the
                        // GROUP BY over it runs serially on records.
                        assertQuery("SELECT count() n, sum(c) sc, sum(s) ss FROM (" +
                                "SELECT t.ts, count() c, sum(p.price) s " + windowJoin + ")")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .withPlan("""
                                        GroupBy vectorized: false
                                          values: [count(*),sum(c),sum(s)]
                                            SelectedRecord
                                                ExtraEmptyValueColumnRecord
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: cz_trades
                                        """)
                                .withBatchPlanContaining("Group By", "Window Join", "cz_trades", "filter: false")
                                .withBatchPlanNotContaining("cz_prices")
                                .returns("""
                                        n\tsc\tss
                                        3\t0\tnull
                                        """);
                    }
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterCountsEmptyWindowAsZeroAfterNullEmptyAggregate() throws Exception {
        // sum() comes before count() in the projection, so count() is the second aggregate column.
        // The first query keeps every master column in table order, so the WINDOW JOIN appends
        // the aggregates without a reordering projection. In the second query the WINDOW JOIN is
        // not the last one. The per-row false filter runs the regular path.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            // The per-row false filter comes first, so it checks the expected output before the
            // constant-false conditions run.
            final String[] conditions = {
                    "t.sym = p.sym AND t.k < 0",
                    "t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND 1 = 0"
            };
            final String range = " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String condition : conditions) {
                    final boolean isConstantFalse = !condition.endsWith("t.k < 0");
                    assertQuery("SELECT t.sym, t.k, t.ts2, t.ts, sum(p.price) s, count() c FROM cz_trades t " +
                            "WINDOW JOIN cz_prices p ON (" + condition + ")" + range)
                            .noLeakCheck()
                            .timestamp("ts")
                            .supportsRandomAccess(isConstantFalse)
                            .expectSize(isConstantFalse)
                            .sizeMayVary(!isConstantFalse)
                            .withPlan(isConstantFalse
                                    ? """
                                    ExtraEmptyValueColumnRecord
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cz_trades
                                    """
                                    : null)
                            .withBatchPlanContaining(isConstantFalse ? "Window Join" : null, isConstantFalse ? "filter: false" : null)
                            .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                            .returns("""
                                    sym\tk\tts2\tts\ts\tc
                                    a\t1\t2024-01-08T10:00:00.000000Z\t%s\tnull\t0
                                    a\t2\t2024-01-08T10:00:00.000000Z\t%s\tnull\t0
                                    b\t3\t2024-01-08T10:00:00.000000Z\t%s\tnull\t0
                                    """.formatted(
                                    replaceTimestampSuffix("2024-01-01T09:00:00.000000Z", leftType),
                                    replaceTimestampSuffix("2024-01-01T09:01:00.000000Z", leftType),
                                    replaceTimestampSuffix("2024-01-01T09:02:00.000000Z", leftType)
                            ));

                    // The next WINDOW JOIN reads the splice through records, so it runs serially.
                    assertQuery("SELECT t.ts, sum(p.price) s, count() c, sum(p1.price) s1 FROM cz_trades t " +
                            "WINDOW JOIN cz_prices p ON (" + condition + ")" + range +
                            " WINDOW JOIN cz_prices p1 ON (t.sym = p1.sym)" + range)
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .sizeMayVary()
                            .withPlanContaining(
                                    isConstantFalse ? "Window Fast Join\n" : null,
                                    isConstantFalse ? "ExtraEmptyValueColumnRecord" : null
                            )
                            .withBatchPlanContaining(
                                    isConstantFalse ? "Window Join" : null,
                                    isConstantFalse ? "condition: sym = sym" : null,
                                    isConstantFalse ? "filter: false" : null
                            )
                            .returns(replaceTimestampSuffix("""
                                    ts\ts\tc\ts1
                                    2024-01-01T09:00:00.000000Z\tnull\t0\t1.0
                                    2024-01-01T09:01:00.000000Z\tnull\t0\t2.0
                                    2024-01-01T09:02:00.000000Z\tnull\t0\t3.0
                                    """, leftType));
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterCountsEmptyWindowAsZeroAsHorizonJoinMaster() throws Exception {
        // A constant-false WINDOW JOIN with a designated timestamp can be the left side of a HORIZON
        // JOIN. The splice offers no page frames, so the HORIZON JOIN reads it through records and
        // runs serially even when parallel HORIZON JOIN is enabled.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            // The per-row false filter cannot serve as the oracle: HORIZON JOIN reads a regular WINDOW JOIN
            // master only through the sort of an ORDER BY on its timestamp, which this TIMESTAMP(ts) form lacks,
            // so the expected rows come from the ASOF prices at offset 0.
            final String[] conditions = {
                    "t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND 1 = 0"
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                for (String condition : conditions) {
                    assertQuery("SELECT m.sym, m.c, count() n, sum(m.c) sc, sum(m.s) ss, avg(q.price) qp " +
                            "FROM ((SELECT t.ts, t.sym, count() c, sum(p.price) s FROM cz_trades t " +
                            "WINDOW JOIN cz_prices p ON (" + condition + ") " +
                            "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING) TIMESTAMP(ts)) m " +
                            "HORIZON JOIN cz_prices q ON (m.sym = q.sym) LIST (0s) AS h " +
                            "ORDER BY m.sym")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .withPlanContaining("Horizon Join", "ExtraEmptyValueColumnRecord")
                            .withPlanNotContaining("Async Horizon Join", "Async JIT Horizon Join")
                            .withBatchPlanContaining("Horizon Join", "Window Join", "filter: false")
                            .returns("""
                                    sym\tc\tn\tsc\tss\tqp
                                    a\t0\t2\t0\tnull\t1.5
                                    b\t0\t1\t0\tnull\t3.0
                                    """);
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterCountsEmptyWindowAsZeroAsParallelTimeFrameSlave() throws Exception {
        // The parallel twin of testConstantFalseJoinFilterCountsEmptyWindowAsZeroAsTimeFrameSlave. A parallel
        // WINDOW or HORIZON JOIN must report the rows the serial join reports for a constant-false WINDOW JOIN
        // right side, whether or not the pooled reader has the right table's partitions open.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String[] conditions = {
                    "p.sym = p2.sym AND p.pts2 IN '2024-01-06#workday'",
                    "p.sym = p2.sym AND 1 = 0"
            };
            final String leftType = leftTableTimestampType.getTypeName();
            sqlExecutionContext.setParallelWindowJoinEnabled(true);
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            for (String condition : conditions) {
                final String windowJoin = " FROM cz_prices p WINDOW JOIN cz_prices p2 ON (" + condition + ") " +
                        "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                // The first projection keeps the master columns in order, the second reorders them.
                final String[] slaves = {
                        "((SELECT p.sym, p.price, p.pts2, p.ts, count() c, sum(p2.price) s2" + windowJoin + ") TIMESTAMP(ts))",
                        "((SELECT p.ts, p.sym, count() c, sum(p2.price) s2" + windowJoin + ") TIMESTAMP(ts))"
                };
                for (String slave : slaves) {
                    // Unopened partitions first, then open ones.
                    for (boolean isPartitionOpen : new boolean[]{false, true}) {
                        prepareReaderPartitions(isPartitionOpen);
                        assertQuery("SELECT t.ts, count(q.c) n, sum(q.c) sc, sum(q.s2) ss FROM cz_trades t " +
                                "WINDOW JOIN " + slave + " q ON (t.sym = q.sym) " +
                                "RANGE BETWEEN 2 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING")
                                .noLeakCheck()
                                .timestamp("ts")
                                .noRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining("Window Fast Join", "ExtraEmptyValueColumnRecord")
                                .withPlanNotContaining("Async")
                                .withBatchPlanContaining("Window Join", "Ordered Build", "filter: false")
                                .returns(replaceTimestampSuffix("""
                                        ts\tn\tsc\tss
                                        2024-01-01T09:00:00.000000Z\t1\t0\tnull
                                        2024-01-01T09:01:00.000000Z\t2\t0\tnull
                                        2024-01-01T09:02:00.000000Z\t1\t0\tnull
                                        """, leftType));

                        // Without a symbol key, the WINDOW JOIN takes its general, non-fast form.
                        prepareReaderPartitions(isPartitionOpen);
                        assertQuery("SELECT t.ts, count(q.c) n, sum(q.c) sc FROM cz_trades t " +
                                "WINDOW JOIN " + slave + " q " +
                                "RANGE BETWEEN 2 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING")
                                .noLeakCheck()
                                .timestamp("ts")
                                .noRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining("Window Join", "ExtraEmptyValueColumnRecord")
                                .withPlanNotContaining("Async")
                                .withBatchPlanContaining("Window Join", "Ordered Build", "filter: false")
                                .returns(replaceTimestampSuffix("""
                                        ts\tn\tsc
                                        2024-01-01T09:00:00.000000Z\t1\t0
                                        2024-01-01T09:01:00.000000Z\t2\t0
                                        2024-01-01T09:02:00.000000Z\t2\t0
                                        """, leftType));

                        prepareReaderPartitions(isPartitionOpen);
                        assertQuery("SELECT count(q.c) n, sum(q.c) sc, sum(q.s2) ss FROM cz_trades t " +
                                "HORIZON JOIN " + slave + " q ON (t.sym = q.sym) LIST (0s) AS h")
                                .noLeakCheck()
                                .noRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining("Horizon Join", "ExtraEmptyValueColumnRecord")
                                .withPlanNotContaining("Async")
                                .withBatchPlanContaining("Horizon Join", "Ordered Build", "Window Join", "filter: false")
                                .returns("""
                                        n\tsc\tss
                                        3\t0\tnull
                                        """);

                        // A HORIZON JOIN with a second right side takes the multi-slave form.
                        prepareReaderPartitions(isPartitionOpen);
                        assertQuery("SELECT count(q.c) n, sum(q.c) sc, sum(q.s2) ss, count(r.price) nr FROM cz_trades t " +
                                "HORIZON JOIN " + slave + " q ON (t.sym = q.sym) " +
                                "HORIZON JOIN cz_prices r ON (t.sym = r.sym) LIST (0s) AS h")
                                .noLeakCheck()
                                .noRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining("Multi Horizon Join", "ExtraEmptyValueColumnRecord")
                                .withPlanNotContaining("Async")
                                .withBatchPlanContaining("Horizon Join", "Ordered Build", "Window Join", "filter: false")
                                .returns("""
                                        n\tsc\tss\tnr
                                        3\t0\tnull\t3
                                        """);

                        // A HORIZON JOIN without aggregates takes the projection form.
                        prepareReaderPartitions(isPartitionOpen);
                        assertQuery("SELECT t.ts, h.offset, q.c, q.s2 FROM cz_trades t " +
                                "HORIZON JOIN " + slave + " q ON (t.sym = q.sym) LIST (0s) AS h")
                                .noLeakCheck()
                                .timestamp("ts")
                                .noRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining("Horizon Join Projection", "ExtraEmptyValueColumnRecord")
                                .withPlanNotContaining("Async")
                                .withBatchPlanContaining("Horizon Join", "Ordered Build", "Window Join", "filter: false")
                                .returns(replaceTimestampSuffix("""
                                        ts\toffset\tc\ts2
                                        2024-01-01T09:00:00.000000Z\t0\t0\tnull
                                        2024-01-01T09:01:00.000000Z\t0\t0\tnull
                                        2024-01-01T09:02:00.000000Z\t0\t0\tnull
                                        """, leftType));
                    }
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterCountsEmptyWindowAsZeroAsTimeFrameSlave() throws Exception {
        // A constant-false WINDOW JOIN with a designated timestamp can be the right side of a WINDOW,
        // HORIZON or ASOF JOIN, which reads it through its time-frame cursor. The serial joins below
        // run on that cursor. Every q row exists, and its c holds 0 and its s2 holds NULL.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String[] conditions = {
                    "p.sym = p2.sym AND p.pts2 IN '2024-01-06#workday'",
                    "p.sym = p2.sym AND 1 = 0"
            };
            final String leftType = leftTableTimestampType.getTypeName();
            sqlExecutionContext.setParallelWindowJoinEnabled(false);
            sqlExecutionContext.setParallelHorizonJoinEnabled(false);
            for (String condition : conditions) {
                final String windowJoin = " FROM cz_prices p WINDOW JOIN cz_prices p2 ON (" + condition + ") " +
                        "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                // The first projection keeps the master columns in order, the second reorders them.
                final String[] slaves = {
                        "((SELECT p.sym, p.price, p.pts2, p.ts, count() c, sum(p2.price) s2" + windowJoin + ") TIMESTAMP(ts))",
                        "((SELECT p.ts, p.sym, count() c, sum(p2.price) s2" + windowJoin + ") TIMESTAMP(ts))"
                };
                for (String slave : slaves) {
                    assertQuery("SELECT t.ts, count(q.c) n, sum(q.c) sc, sum(q.s2) ss FROM cz_trades t " +
                            "WINDOW JOIN " + slave + " q ON (t.sym = q.sym) " +
                            "RANGE BETWEEN 2 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .sizeMayVary()
                            .withPlanContaining("Window Fast Join", "ExtraEmptyValueColumnRecord")
                            .withBatchPlanContaining("Window Join", "Ordered Build", "filter: false")
                            .returns(replaceTimestampSuffix("""
                                    ts\tn\tsc\tss
                                    2024-01-01T09:00:00.000000Z\t1\t0\tnull
                                    2024-01-01T09:01:00.000000Z\t2\t0\tnull
                                    2024-01-01T09:02:00.000000Z\t1\t0\tnull
                                    """, leftType));

                    assertQuery("SELECT count(q.c) n, sum(q.c) sc, sum(q.s2) ss FROM cz_trades t " +
                            "HORIZON JOIN " + slave + " q ON (t.sym = q.sym) LIST (0s) AS h")
                            .noLeakCheck()
                            .noRandomAccess()
                            .sizeMayVary()
                            .withPlanContaining("Horizon Join", "ExtraEmptyValueColumnRecord")
                            .withBatchPlanContaining("Horizon Join", "Ordered Build", "Window Join", "filter: false")
                            .returns("""
                                    n\tsc\tss
                                    3\t0\tnull
                                    """);

                    assertQuery("SELECT t.ts, q.c, q.s2 FROM cz_trades t ASOF JOIN " + slave + " q ON (sym)")
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .sizeMayVary()
                            .withPlanContaining("AsOf Join Fast", "ExtraEmptyValueColumnRecord")
                            .withBatchPlanContaining("Asof Join Sweep", "Window Join", "filter: false")
                            .returns(replaceTimestampSuffix("""
                                    ts\tc\ts2
                                    2024-01-01T09:00:00.000000Z\t0\tnull
                                    2024-01-01T09:01:00.000000Z\t0\tnull
                                    2024-01-01T09:02:00.000000Z\t0\tnull
                                    """, leftType));
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterCountsEmptyWindowAsZeroInChain() throws Exception {
        // A constant-false WINDOW JOIN followed by another WINDOW JOIN becomes the master of the
        // second join, which reads it through page frames when it runs in parallel. A constant-false
        // WINDOW JOIN that follows another one wraps the first join instead.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String[] conditions = {
                    "t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND p.pts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND 1 = 0"
            };
            final String leftType = leftTableTimestampType.getTypeName();
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String prevailing : new String[]{"EXCLUDE PREVAILING", "INCLUDE PREVAILING"}) {
                    final boolean isInclude = prevailing.startsWith("INCLUDE");
                    final String range = "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW " + prevailing + " ";
                    for (String condition : conditions) {
                        // count() resolves to the first slave, p.
                        assertQuery("SELECT t.ts, count() c, sum(p.price) s, sum(p1.price) s1 " +
                                "FROM cz_trades t " +
                                "WINDOW JOIN cz_prices p ON (" + condition + ") " + range +
                                "WINDOW JOIN cz_prices p1 ON (t.sym = p1.sym) " + range)
                                .noLeakCheck()
                                .timestamp("ts")
                                .noRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining("Window Fast Join\n", "ExtraEmptyValueColumnRecord")
                                .withBatchPlanContaining("Window Join", "condition: sym = sym", "filter: false")
                                .returns(replaceTimestampSuffix(isInclude
                                        ? """
                                        ts\tc\ts\ts1
                                        2024-01-01T09:00:00.000000Z\t0\tnull\t1.0
                                        2024-01-01T09:01:00.000000Z\t0\tnull\t3.0
                                        2024-01-01T09:02:00.000000Z\t0\tnull\t3.0
                                        """
                                        : """
                                        ts\tc\ts\ts1
                                        2024-01-01T09:00:00.000000Z\t0\tnull\t1.0
                                        2024-01-01T09:01:00.000000Z\t0\tnull\t2.0
                                        2024-01-01T09:02:00.000000Z\t0\tnull\t3.0
                                        """, leftType));

                        assertQuery("SELECT t.ts, count(p.price) cp, sum(p.price) s, count(p1.price) cp1, sum(p1.price) s1 " +
                                "FROM cz_trades t " +
                                "WINDOW JOIN cz_prices p ON (t.sym = p.sym) " + range +
                                "WINDOW JOIN cz_prices p1 ON (" + condition.replace("p.", "p1.") + ") " + range)
                                .noLeakCheck()
                                .timestamp("ts")
                                .noRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining("ExtraEmptyValueColumnRecord")
                                .withBatchPlanContaining("Window Join", "filter: false", "values: [count(price) AS cp1, sum(price) AS s1]")
                                .returns(replaceTimestampSuffix(isInclude
                                        ? """
                                        ts\tcp\ts\tcp1\ts1
                                        2024-01-01T09:00:00.000000Z\t1\t1.0\t0\tnull
                                        2024-01-01T09:01:00.000000Z\t2\t3.0\t0\tnull
                                        2024-01-01T09:02:00.000000Z\t1\t3.0\t0\tnull
                                        """
                                        : """
                                        ts\tcp\ts\tcp1\ts1
                                        2024-01-01T09:00:00.000000Z\t1\t1.0\t0\tnull
                                        2024-01-01T09:01:00.000000Z\t1\t2.0\t0\tnull
                                        2024-01-01T09:02:00.000000Z\t1\t3.0\t0\tnull
                                        """, leftType));
                    }
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterCountsEmptyWindowAsZeroOverParquetPartition() throws Exception {
        // A parallel GROUP BY over the WINDOW JOIN reads a parquet master partition through page
        // frames, where the spliced columns carry no data.

        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);

        assertMemoryLeak(() -> {
            execute("CREATE TABLE czp_trades (a LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE czp_prices (l LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO czp_trades VALUES
                      (111, '2024-01-01T00:00:00.000000Z'),
                      (222, '2024-01-01T00:01:00.000000Z'),
                      (333, '2024-01-02T00:00:00.000000Z')""");
            execute("INSERT INTO czp_prices VALUES (1, '2024-01-01T00:00:00.000000Z')");
            // Only a non-active partition converts, hence the second day.
            execute("ALTER TABLE czp_trades CONVERT PARTITION TO PARQUET WHERE ts = '2024-01-01'");
            final String windowJoin = "FROM czp_trades t WINDOW JOIN czp_prices p ON (0 = 1) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW";

            assertQuery("SELECT t.a, t.ts, count() c, sum(p.l) s " + windowJoin)
                    .noLeakCheck()
                    .timestamp("ts")
                    .supportsRandomAccess(true)
                    .expectSize()
                    .withPlanContaining("ExtraEmptyValueColumnRecord")
                    .withBatchPlanContaining("Window Join", "czp_trades", "filter: false")
                    .withBatchPlanNotContaining("czp_prices")
                    .returns("""
                            a\tts\tc\ts
                            111\t2024-01-01T00:00:00.000000Z\t0\tnull
                            222\t2024-01-01T00:01:00.000000Z\t0\tnull
                            333\t2024-01-02T00:00:00.000000Z\t0\tnull
                            """);

            assertQuery("SELECT sum(c) sc, count(c) cc, sum(s) ss FROM (SELECT t.ts, count() c, sum(p.l) s " + windowJoin + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("GroupBy vectorized: false", "ExtraEmptyValueColumnRecord")
                    .withBatchPlanContaining("Group By", "Window Join", "czp_trades", "filter: false")
                    .withBatchPlanNotContaining("czp_prices")
                    .returns("""
                            sc\tcc\tss
                            0\t3\tnull
                            """);
        });
    }

    @Test
    public void testConstantFalseJoinFilterCountsEmptyWindowAsZeroThroughFilterAndTopK() throws Exception {
        // A filter and a top-K over the WINDOW JOIN read the spliced count column too. Both run in
        // parallel over page frames when the splice offers them.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            for (String condition : new String[]{"t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'", "t.sym = p.sym AND 1 = 0"}) {
                final String windowJoin = "SELECT t.ts, t.sym, count() c, sum(p.price) s FROM cz_trades t " +
                        "WINDOW JOIN cz_prices p ON (" + condition + ") RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW";
                // The splice offers no page frames once it reports count() as 0, so the filter
                // runs serially on records.
                assertQuery("SELECT * FROM (" + windowJoin + ") WHERE c = 0")
                        .noLeakCheck()
                        .timestamp("ts")
                        .supportsRandomAccess(true)
                        .sizeMayVary()
                        .withPlanContaining("Filter filter: c=0\n", "ExtraEmptyValueColumnRecord")
                        .withBatchPlanContaining("Filter", "filter: c = 0", "Window Join", "filter: false")
                        .withBatchPlanNotContaining("cz_prices")
                        .returns(replaceTimestampSuffix("""
                                ts\tsym\tc\ts
                                2024-01-01T09:00:00.000000Z\ta\t0\tnull
                                2024-01-01T09:01:00.000000Z\ta\t0\tnull
                                2024-01-01T09:02:00.000000Z\tb\t0\tnull
                                """, leftType));

                assertQuery("SELECT * FROM (" + windowJoin + ") ORDER BY ts DESC LIMIT 2")
                        .noLeakCheck()
                        .timestampDesc("ts")
                        .supportsRandomAccess(true)
                        .sizeMayVary()
                        .withPlanContaining("Encode sort light", "ExtraEmptyValueColumnRecord")
                        .withBatchPlanContaining("Top K", "keys: [ts desc]", "limit: 2", "Window Join", "filter: false")
                        .withBatchPlanNotContaining("cz_prices")
                        .returns(replaceTimestampSuffix("""
                                ts\tsym\tc\ts
                                2024-01-01T09:02:00.000000Z\tb\t0\tnull
                                2024-01-01T09:01:00.000000Z\ta\t0\tnull
                                """, leftType));
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterCountsEmptyWindowAsZeroThroughSort() throws Exception {
        // A sort over the WINDOW JOIN reads count() as a sort key and re-reads every row by its row
        // id. The per-row false filter runs the regular path.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            // The per-row false filter comes first, so it checks the expected output before the
            // constant-false conditions run.
            final String[] conditions = {
                    "t.sym = p.sym AND t.k < 0",
                    "t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND 1 = 0"
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String condition : conditions) {
                    // 1 = 0 keeps the projection in the splice, the tick expression adds a SelectedRecord.
                    final String plan;
                    if (condition.endsWith("t.k < 0")) {
                        plan = null;
                    } else if (condition.endsWith("1 = 0")) {
                        plan = """
                                Encode sort light
                                  keys: [sym desc, c, ts]
                                    ExtraEmptyValueColumnRecord
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cz_trades
                                """;
                    } else {
                        plan = """
                                Encode sort light
                                  keys: [sym desc, c, ts]
                                    ExtraEmptyValueColumnRecord
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cz_trades
                                """;
                    }
                    assertQuery("SELECT * FROM (SELECT t.ts, t.sym, count() c, sum(p.price) s FROM cz_trades t " +
                            "WINDOW JOIN cz_prices p ON (" + condition + ") RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW) " +
                            "ORDER BY sym DESC, c, ts")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .withPlan(plan)
                            .withBatchPlanContaining(
                                    plan != null ? "Sort" : null,
                                    plan != null ? "keys: [sym desc, c, ts]" : null,
                                    plan != null ? "Window Join" : null,
                                    plan != null ? "filter: false" : null
                            )
                            .withBatchPlanNotContaining(plan != null ? "cz_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\tsym\tc\ts
                                    2024-01-01T09:02:00.000000Z\tb\t0\tnull
                                    2024-01-01T09:00:00.000000Z\ta\t0\tnull
                                    2024-01-01T09:01:00.000000Z\ta\t0\tnull
                                    """, leftType));
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterCountsEmptyWindowAsZeroWithDynamicBounds() throws Exception {
        // A window bound that reads a master column compiles the whole ON clause into the join filter.
        // That filter folds to constant false as well.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String prevailing : new String[]{"EXCLUDE PREVAILING", "INCLUDE PREVAILING"}) {
                    for (String condition : new String[]{"t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'", "t.sym = p.sym AND 1 = 0"}) {
                        assertQuery("SELECT t.ts, count() c, count(p.price) cp, sum(p.price) s FROM cz_trades t " +
                                "WINDOW JOIN cz_prices p ON (" + condition + ") " +
                                "RANGE BETWEEN t.k MINUTES PRECEDING AND CURRENT ROW " + prevailing)
                                .noLeakCheck()
                                .timestamp("ts")
                                .supportsRandomAccess(true)
                                .expectSize()
                                .withPlanContaining("ExtraEmptyValueColumnRecord")
                                .withBatchPlanContaining("Window Join", "cz_trades", "filter: false")
                                .withBatchPlanNotContaining("cz_prices")
                                .returns(replaceTimestampSuffix("""
                                        ts\tc\tcp\ts
                                        2024-01-01T09:00:00.000000Z\t0\t0\tnull
                                        2024-01-01T09:01:00.000000Z\t0\t0\tnull
                                        2024-01-01T09:02:00.000000Z\t0\t0\tnull
                                        """, leftType));
                    }
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterKeepsLongTopKOnMasterColumn() throws Exception {
        // A hash GROUP BY master runs the Long Top K loop on its LONG columns. The constant-false splice
        // keeps that loop for a master column and reads the aggregates from its own records. A stream
        // GROUP BY master offers no random access, which Long Top K needs, so the splice keeps the
        // copying Top K. A table master offers no Long Top K loop, so the splice keeps its sort and its
        // parallel Top K. The per-row false filter runs the regular path.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            final String range = " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final String groupByMaster = "((SELECT ts, max(k::long) mk FROM cz_trades GROUP BY ts) TIMESTAMP(ts)) t";
            final String[] groupByMasterConditions = {
                    "t.mk < 0",
                    "1 = 0",
                    "t.ts IN '2024-01-06#workday'",
                    "p.pts2 IN '2024-01-06#workday'"
            };
            final String[] tableMasterConditions = {
                    "t.k < 0",
                    "1 = 0",
                    "t.ts2 IN '2024-01-06#workday'",
                    "p.pts2 IN '2024-01-06#workday'"
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (boolean isStreamGroupBy : new boolean[]{false, true}) {
                    sqlExecutionContext.setStreamGroupByEnabled(isStreamGroupBy);
                    final String topK = isStreamGroupBy ? "Encode sort lo: 2\n" : "Long Top K lo: 2\n";
                    for (String condition : groupByMasterConditions) {
                        final boolean isConstantFalse = !condition.equals("t.mk < 0");
                        final String windowJoin = " FROM " + groupByMaster + " WINDOW JOIN cz_prices p ON (" + condition + ")" + range;
                        assertQuery("SELECT t.*, count() n" + windowJoin + " ORDER BY mk DESC LIMIT 2")
                                .noLeakCheck()
                                .supportsRandomAccess(true)
                                .sizeMayVary()
                                .withPlanContaining(isConstantFalse ? topK + """
                                          keys: [mk desc]
                                            ExtraEmptyValueColumnRecord
                                        """ : null)
                                .withBatchPlanContaining(
                                        isConstantFalse ? "Top K" : null,
                                        isConstantFalse ? "keys: [mk desc]" : null,
                                        isConstantFalse ? "limit: 2" : null,
                                        isConstantFalse ? "Window Join" : null,
                                        isConstantFalse ? "filter: false" : null
                                )
                                .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                                .returns(replaceTimestampSuffix("""
                                        ts\tmk\tn
                                        2024-01-01T09:02:00.000000Z\t3\t0
                                        2024-01-01T09:01:00.000000Z\t2\t0
                                        """, leftType));

                        assertQuery("SELECT t.*, max(p.ts) mx" + windowJoin + " ORDER BY mk DESC LIMIT 2")
                                .noLeakCheck()
                                .supportsRandomAccess(true)
                                .sizeMayVary()
                                .withPlanContaining(isConstantFalse ? topK + """
                                          keys: [mk desc]
                                            ExtraNullColumnRecord
                                        """ : null)
                                .withBatchPlanContaining(
                                        isConstantFalse ? "Top K" : null,
                                        isConstantFalse ? "keys: [mk desc]" : null,
                                        isConstantFalse ? "limit: 2" : null,
                                        isConstantFalse ? "Window Join" : null,
                                        isConstantFalse ? "filter: false" : null
                                )
                                .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                                .returns(replaceTimestampSuffix("""
                                        ts\tmk\tmx
                                        2024-01-01T09:02:00.000000Z\t3\t
                                        2024-01-01T09:01:00.000000Z\t2\t
                                        """, leftType));

                        // A reordering projection over the splice resolves the sort key through its cross
                        // index, which maps it to the master column.
                        assertQuery("SELECT t.mk, count() n, t.ts" + windowJoin + " ORDER BY mk DESC LIMIT 2")
                                .noLeakCheck()
                                .supportsRandomAccess(true)
                                .sizeMayVary()
                                .withPlanContaining(isConstantFalse ? topK + """
                                          keys: [mk desc]
                                            SelectedRecord
                                                ExtraEmptyValueColumnRecord
                                        """ : null)
                                .withBatchPlanContaining(
                                        isConstantFalse ? "Top K" : null,
                                        isConstantFalse ? "keys: [mk desc]" : null,
                                        isConstantFalse ? "limit: 2" : null,
                                        isConstantFalse ? "Window Join" : null,
                                        isConstantFalse ? "filter: false" : null
                                )
                                .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                                .returns(replaceTimestampSuffix("""
                                        mk\tn\tts
                                        3\t0\t2024-01-01T09:02:00.000000Z
                                        2\t0\t2024-01-01T09:01:00.000000Z
                                        """, leftType));
                    }
                }

                for (String condition : tableMasterConditions) {
                    final boolean isConstantFalse = !condition.equals("t.k < 0");
                    final String windowJoin = " FROM cz_trades t WINDOW JOIN cz_prices p ON (" + condition + ")" + range;
                    assertQuery("SELECT t.ts, count() n" + windowJoin + " ORDER BY n DESC LIMIT 2")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .withPlanContaining(isConstantFalse ? "Encode sort light lo: 2\n" : null, isConstantFalse ? "ExtraEmptyValueColumnRecord\n" : null)
                            .withPlanNotContaining("Long Top K")
                            .withBatchPlanContaining("Top K", "keys: [n desc]", "limit: 2", "Window Join", isConstantFalse ? "filter: false" : null)
                            .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\tn
                                    2024-01-01T09:00:00.000000Z\t0
                                    2024-01-01T09:01:00.000000Z\t0
                                    """, leftType));

                    assertQuery("SELECT t.ts, max(p.ts) mx" + windowJoin + " ORDER BY mx DESC LIMIT 2")
                            .noLeakCheck()
                            .timestampDesc("mx")
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .withPlanContaining(isConstantFalse ? "Async Top K lo: 2 " : null, isConstantFalse ? "ExtraNullColumnRecord\n" : null)
                            .withPlanNotContaining("Long Top K")
                            .withBatchPlanContaining("Top K", "keys: [mx desc]", "limit: 2", "Window Join", isConstantFalse ? "filter: false" : null)
                            .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\tmx
                                    2024-01-01T09:00:00.000000Z\t
                                    2024-01-01T09:01:00.000000Z\t
                                    """, leftType));
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterKeepsNullAggregatesAsParallelTimeFrameSlave() throws Exception {
        // A constant-false WINDOW JOIN whose aggregates are all NULL over an empty window, read as the right
        // side of a parallel WINDOW or HORIZON JOIN, which reads its NULL-padded page frames. Every q row exists,
        // and its c and s2 hold NULL.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String[] conditions = {
                    "p.sym = p2.sym AND p.pts2 IN '2024-01-06#workday'",
                    "p.sym = p2.sym AND 1 = 0"
            };
            final String leftType = leftTableTimestampType.getTypeName();
            sqlExecutionContext.setParallelWindowJoinEnabled(true);
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            for (String condition : conditions) {
                final String windowJoin = " FROM cz_prices p WINDOW JOIN cz_prices p2 ON (" + condition + ") " +
                        "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                // The first projection keeps the master columns in order, the second reorders them.
                final String[] slaves = {
                        "((SELECT p.sym, p.price, p.pts2, p.ts, max(p2.price) c, sum(p2.price) s2" + windowJoin + ") TIMESTAMP(ts))",
                        "((SELECT p.ts, p.sym, max(p2.price) c, sum(p2.price) s2" + windowJoin + ") TIMESTAMP(ts))"
                };
                for (String slave : slaves) {
                    // Unopened partitions first, then open ones.
                    for (boolean isPartitionOpen : new boolean[]{false, true}) {
                        prepareReaderPartitions(isPartitionOpen);
                        assertQuery("SELECT t.ts, count(q.c) n, sum(q.c) sc, sum(q.s2) ss FROM cz_trades t " +
                                "WINDOW JOIN " + slave + " q ON (t.sym = q.sym) " +
                                "RANGE BETWEEN 2 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING")
                                .noLeakCheck()
                                .timestamp("ts")
                                .noRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining("Async Window Fast Join", "ExtraNullColumnRecord")
                                .withBatchPlanContaining("Window Join", "Ordered Build", "filter: false")
                                .returns(replaceTimestampSuffix("""
                                        ts\tn\tsc\tss
                                        2024-01-01T09:00:00.000000Z\t0\tnull\tnull
                                        2024-01-01T09:01:00.000000Z\t0\tnull\tnull
                                        2024-01-01T09:02:00.000000Z\t0\tnull\tnull
                                        """, leftType));

                        prepareReaderPartitions(isPartitionOpen);
                        assertQuery("SELECT count(q.c) n, sum(q.c) sc, sum(q.s2) ss FROM cz_trades t " +
                                "HORIZON JOIN " + slave + " q ON (t.sym = q.sym) LIST (0s) AS h")
                                .noLeakCheck()
                                .noRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining("Async Horizon Join", "ExtraNullColumnRecord")
                                .withBatchPlanContaining("Horizon Join", "Ordered Build", "Window Join", "filter: false")
                                .returns("""
                                        n\tsc\tss
                                        0\tnull\tnull
                                        """);
                    }
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterReadsEmptyValuesNextToConstantAggregates() throws Exception {
        // bool_or() and bit_or() over a constant stay group-by functions, so each aggregate column reads the value its
        // function reports over an empty window, as on the regular path, where a per-row false filter leaves every
        // window empty: count() reads 0, bool_or(false) false and bit_or(5) NULL. Master folds those aggregates to
        // constants and keeps every aggregate column NULL instead (#8124). The queries keep the master columns in
        // table order, reorder them, sort the rows with a LIMIT, and put the WINDOW JOIN before another one.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            final String range = " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final String regular = " FROM cz_trades t WINDOW JOIN cz_prices p ON (t.sym = p.sym AND t.k < 0)" + range;
            final String[] queries = {
                    "SELECT t.sym, t.k, t.ts2, t.ts, bool_or(false) b, count() c%s",
                    "SELECT t.sym, t.k, t.ts2, t.ts, count() c, bit_or(5) b%s",
                    "SELECT t.ts, bool_or(false) b, count() c, t.sym%s",
                    "SELECT t.ts, count() c, bit_or(5) b, t.k%s",
                    "SELECT t.sym, t.k, t.ts2, t.ts, bool_or(false) b%s ORDER BY b, ts DESC LIMIT 2",
                    "SELECT t.ts, bool_or(false) b, t.sym%s ORDER BY b, ts DESC LIMIT 2",
                    "SELECT t.ts, bool_or(false) b, count() c, sum(p1.price) s1%s WINDOW JOIN cz_prices p1 ON (t.sym = p1.sym)" + range
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String condition : new String[]{"t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'", "t.sym = p.sym AND 1 = 0"}) {
                    final String windowJoin = " FROM cz_trades t WINDOW JOIN cz_prices p ON (" + condition + ")" + range;
                    assertQuery("SELECT t.ts, bool_or(false) b, count() c, bit_or(5) bo, t.sym" + windowJoin)
                            .noLeakCheck()
                            .timestamp("ts")
                            .supportsRandomAccess(true)
                            .expectSize()
                            .withPlanContaining("ExtraEmptyValueColumnRecord")
                            .withBatchPlanContaining("Window Join", "cz_trades", "filter: false")
                            .withBatchPlanNotContaining("cz_prices")
                            .returns(replaceTimestampSuffix("""
                                    ts\tb\tc\tbo\tsym
                                    2024-01-01T09:00:00.000000Z\tfalse\t0\tnull\ta
                                    2024-01-01T09:01:00.000000Z\tfalse\t0\tnull\ta
                                    2024-01-01T09:02:00.000000Z\tfalse\t0\tnull\tb
                                    """, leftType));
                    for (String query : queries) {
                        assertSqlCursors(query.formatted(regular), query.formatted(windowJoin));
                    }
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterKeepsNullEmptyValuesNextToCount() throws Exception {
        // count() reports 0 over an empty window, while DECIMAL, STRING, VARCHAR and LONG256
        // aggregates stay NULL in the same query; first() over LONG256 is a LONG256, whose NULL prints
        // empty. The per-row false filter runs the regular path.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            executeWithRewriteTimestamp(
                    "CREATE TABLE czn_prices (sym SYMBOL, d DECIMAL(18,2), s STRING, v VARCHAR, l256 LONG256, ts #TIMESTAMP) " +
                            "TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO czn_prices VALUES
                      ('a', 1.25::decimal(18,2), 'str', 'vch', '0x01', '2024-01-01T08:59:30.000000Z'),
                      ('b', 2.50::decimal(18,2), 'str', 'vch', '0x02', '2024-01-01T09:01:30.000000Z')""");
            final String leftType = leftTableTimestampType.getTypeName();
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String condition : new String[]{"t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'", "t.sym = p.sym AND 1 = 0", "t.sym = p.sym AND t.k < 0"}) {
                    final String windowJoin = "SELECT t.ts, count() c, first(p.d) fd, sum(p.d) sd, first(p.s) fs, " +
                            "length(first(p.s)) ls, first(p.v) fv, first(p.l256) fl FROM cz_trades t " +
                            "WINDOW JOIN czn_prices p ON (" + condition + ") RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW";
                    final boolean isConstantFalse = !condition.endsWith("t.k < 0");
                    assertQuery(windowJoin)
                            .noLeakCheck()
                            .timestamp("ts")
                            .supportsRandomAccess(isConstantFalse)
                            .expectSize(isConstantFalse)
                            .sizeMayVary(!isConstantFalse)
                            .withPlanContaining(isConstantFalse ? "ExtraEmptyValueColumnRecord" : null)
                            .withBatchPlanContaining(isConstantFalse ? "Window Join" : null, isConstantFalse ? "filter: false" : null)
                            .withBatchPlanNotContaining(isConstantFalse ? "czn_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\tc\tfd\tsd\tfs\tls\tfv\tfl
                                    2024-01-01T09:00:00.000000Z\t0\t\t\t\t-1\t\t
                                    2024-01-01T09:01:00.000000Z\t0\t\t\t\t-1\t\t
                                    2024-01-01T09:02:00.000000Z\t0\t\t\t\t-1\t\t
                                    """, leftType));

                    assertQuery("SELECT ts, c FROM (" + windowJoin + ") " +
                            "WHERE fd IS NULL AND sd IS NULL AND fs IS NULL AND fv IS NULL AND fl IS NULL")
                            .noLeakCheck()
                            .timestamp("ts")
                            .supportsRandomAccess(isConstantFalse)
                            .sizeMayVary()
                            .returns(replaceTimestampSuffix("""
                                    ts\tc
                                    2024-01-01T09:00:00.000000Z\t0
                                    2024-01-01T09:01:00.000000Z\t0
                                    2024-01-01T09:02:00.000000Z\t0
                                    """, leftType));
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterReadsNonNullEmptyValuesNextToConstantAggregate() throws Exception {
        // bool_or(false) stays a group-by function next to isOrdered() and haversine_dist_deg(), so each column reads
        // the value its function reports over an empty window, as on the regular path: isOrdered() reads true and
        // haversine_dist_deg() 0.0. Master folds bool_or(false) to a constant and keeps every aggregate column NULL
        // instead (#8124).
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            createNonNullEmptyValueTable();
            final String leftType = leftTableTimestampType.getTypeName();
            final String projection = "SELECT t.ts, bool_or(false) b, isOrdered(p.l) ol, haversine_dist_deg(p.lat, p.lon, p.ts) hd, t.sym " +
                    "FROM cz_trades t WINDOW JOIN czo_prices p ON (%s) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String condition : new String[]{"t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'", "t.sym = p.sym AND 1 = 0"}) {
                    assertQuery(projection.formatted(condition))
                            .noLeakCheck()
                            .timestamp("ts")
                            .supportsRandomAccess(true)
                            .expectSize()
                            .withPlanContaining("ExtraEmptyValueColumnRecord")
                            .withBatchPlanContaining("Window Join", "cz_trades", "filter: false")
                            .withBatchPlanNotContaining("czo_prices")
                            .returns(replaceTimestampSuffix("""
                                    ts\tb\tol\thd\tsym
                                    2024-01-01T09:00:00.000000Z\tfalse\ttrue\t0.0\ta
                                    2024-01-01T09:01:00.000000Z\tfalse\ttrue\t0.0\ta
                                    2024-01-01T09:02:00.000000Z\tfalse\ttrue\t0.0\tb
                                    """, leftType));
                    assertSqlCursors(projection.formatted("t.sym = p.sym AND t.k < 0"), projection.formatted(condition));
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterMatchesRegularPathForEveryAggregate() throws Exception {
        // The constant-false WINDOW JOIN reports each aggregate's empty-window value without running the
        // aggregate, so every group-by function has to report the same value there as on the regular
        // path, where a per-row false filter leaves every window empty. The test walks every registered
        // group-by function signature and calls it with a czw_prices column for each argument type.
        // The first argument is always a column: an aggregate over constants folds to a constant, a
        // separate defect, #8124, in which the regular path fails. Where the result type allows it,
        // IS NULL tells a NULL from an empty value that prints the same.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            executeWithRewriteTimestamp(
                    "CREATE TABLE czw_prices (" + GroupByCallSweep.PRICES_COLUMNS + ", ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );
            execute("INSERT INTO czw_prices SELECT " + GroupByCallSweep.PRICES_VALUES
                    + ", timestamp_sequence('2024-01-01T08:59:30', 30_000_000) FROM long_sequence(3)");

            final TreeSet<String> calls = new TreeSet<>();
            final TreeSet<String> functionNames = new TreeSet<>();
            GroupByCallSweep.collectCalls(engine.getFunctionFactoryCache(), "p.", FunctionFactory::isGroupBy, calls, functionNames);

            final String[] constantFalseConditions = {
                    "t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND 1 = 0"
            };
            final TreeSet<String> comparedFunctionNames = new TreeSet<>();
            final StringSink expected = new StringSink();
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String prevailing : new String[]{"EXCLUDE PREVAILING", "INCLUDE PREVAILING"}) {
                    final String range = ") RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW " + prevailing;
                    for (String call : calls) {
                        final String windowJoin = "SELECT t.ts, " + call + " a FROM cz_trades t WINDOW JOIN czw_prices p ON (";
                        String outerPrefix = "SELECT ts, a, a IS NULL n FROM (";
                        String outerSuffix = ")";
                        final String regularPath = windowJoin + "t.sym = p.sym AND t.k < 0" + range;
                        try {
                            expected.clear();
                            try {
                                printSql(outerPrefix + regularPath + outerSuffix, expected);
                            } catch (SqlException e) {
                                outerPrefix = "";
                                outerSuffix = "";
                                expected.clear();
                                printSql(regularPath, expected);
                            }
                        } catch (SqlException e) {
                            // The regular path rejects these arguments, e.g. a non-constant percentile.
                            continue;
                        }
                        comparedFunctionNames.add(call.substring(0, call.indexOf('(')));
                        for (String condition : constantFalseConditions) {
                            final QueryAssertion assertion = assertQuery(outerPrefix + windowJoin + condition + range + outerSuffix)
                                    .noLeakCheck()
                                    .timestamp("ts")
                                    .inferRandomAccess()
                                    .sizeMayVary();
                            // the batch engine has no kernel for sum_t(S), a function of the tests alone
                            if (!call.equals("sum_t(p.s)") || !isBatchEngine()) {
                                assertion.returns(expected);
                            }
                        }
                    }
                }
            }
            // WINDOW JOIN rejects these: grouping() and grouping_id() need GROUPING SETS, ROLLUP or CUBE,
            // and sparkline() and twap() need the designated timestamp of their own base query.
            functionNames.removeAll(comparedFunctionNames);
            Assert.assertEquals("[grouping, grouping_id, sparkline, twap]", functionNames.toString());
        });
    }

    @Test
    public void testConstantFalseJoinFilterOrdersVirtualMasterByAggregateWithLimit() throws Exception {
        // ORDER BY one column with a positive LIMIT asks the factory whether its cursor runs the Long
        // Top K loop on that column. The constant-false splice serves the aggregates from its own
        // records, so the master has no column for them. Here the master is a virtual projection,
        // which looks the column up in its own function list. The splice sorts its aggregates the way
        // the regular path does. The per-row false filter runs the regular path.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            // The casts make the master a virtual projection. ts2 takes the master's timestamp type,
            // so every timestamp in the output has the same precision.
            final String master = "(SELECT sym, k::long k1, ts2::" + leftType + " ts2, ts FROM cz_trades) t";
            final String[] conditions = {
                    "t.k1 < 0",
                    "1 = 0",
                    "t.ts2 IN '2024-01-06#workday'",
                    "p.pts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'"
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String condition : conditions) {
                    final boolean isConstantFalse = !condition.equals("t.k1 < 0");
                    final String windowJoin = " FROM " + master + " WINDOW JOIN cz_prices p ON (" + condition + ")" +
                            " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                    // count() reports its empty value 0 from the splice's records.
                    assertSortOverSplicedColumn(
                            "SELECT t.*, count() n" + windowJoin + " ORDER BY n DESC LIMIT 2",
                            isConstantFalse,
                            "ExtraEmptyValueColumnRecord",
                            null,
                            """
                                    sym\tk1\tts2\tts\tn
                                    a\t1\t2024-01-08T10:00:00.000000Z\t2024-01-01T09:00:00.000000Z\t0
                                    a\t2\t2024-01-08T10:00:00.000000Z\t2024-01-01T09:01:00.000000Z\t0
                                    """
                    );
                    // max() of a TIMESTAMP is NULL over an empty window.
                    assertSortOverSplicedColumn(
                            "SELECT t.*, max(p.ts) mx" + windowJoin + " ORDER BY mx DESC LIMIT 2",
                            isConstantFalse,
                            "ExtraNullColumnRecord",
                            "mx",
                            """
                                    sym\tk1\tts2\tts\tmx
                                    a\t1\t2024-01-08T10:00:00.000000Z\t2024-01-01T09:00:00.000000Z\t
                                    a\t2\t2024-01-08T10:00:00.000000Z\t2024-01-01T09:01:00.000000Z\t
                                    """
                    );
                    // The factory answers for a DOUBLE column too.
                    assertSortOverSplicedColumn(
                            "SELECT t.*, sum(p.price) s" + windowJoin + " ORDER BY s LIMIT 2",
                            isConstantFalse,
                            "ExtraNullColumnRecord",
                            null,
                            """
                                    sym\tk1\tts2\tts\ts
                                    a\t1\t2024-01-08T10:00:00.000000Z\t2024-01-01T09:00:00.000000Z\tnull
                                    a\t2\t2024-01-08T10:00:00.000000Z\t2024-01-01T09:01:00.000000Z\tnull
                                    """
                    );
                    // A projection that narrows the master.
                    assertSortOverSplicedColumn(
                            "SELECT t.ts, count() n" + windowJoin + " ORDER BY n DESC LIMIT 2",
                            isConstantFalse,
                            "ExtraEmptyValueColumnRecord",
                            null,
                            """
                                    ts\tn
                                    2024-01-01T09:00:00.000000Z\t0
                                    2024-01-01T09:01:00.000000Z\t0
                                    """
                    );
                    // The aggregate alias k1 repeats the name of the master column that the projection
                    // renames to kk.
                    assertSortOverSplicedColumn(
                            "SELECT t.ts, t.k1 kk, count() k1" + windowJoin + " ORDER BY k1 LIMIT 2",
                            isConstantFalse,
                            "ExtraEmptyValueColumnRecord",
                            null,
                            """
                                    ts\tkk\tk1
                                    2024-01-01T09:00:00.000000Z\t1\t0
                                    2024-01-01T09:01:00.000000Z\t2\t0
                                    """
                    );
                    // A virtual projection over the WINDOW JOIN resolves the sort key to the splice.
                    assertSortOverSplicedColumn(
                            "SELECT *, n + 1 n1 FROM (SELECT t.*, count() n" + windowJoin + ") ORDER BY n DESC LIMIT 2",
                            isConstantFalse,
                            "ExtraEmptyValueColumnRecord",
                            null,
                            """
                                    sym\tk1\tts2\tts\tn\tn1
                                    a\t1\t2024-01-08T10:00:00.000000Z\t2024-01-01T09:00:00.000000Z\t0\t1
                                    a\t2\t2024-01-08T10:00:00.000000Z\t2024-01-01T09:01:00.000000Z\t0\t1
                                    """
                    );
                    // A second constant-false WINDOW JOIN wraps the first splice in another one. The
                    // sort key is the first join's aggregate, which the outer splice hands to the
                    // inner one as a column below its split.
                    assertSortOverSplicedColumn(
                            "SELECT t.*, count() n, count(p1.price) n1" + windowJoin +
                                    " WINDOW JOIN cz_prices p1 ON (" + condition.replace("p.", "p1.") + ")" +
                                    " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING" +
                                    " ORDER BY n DESC LIMIT 2",
                            isConstantFalse,
                            "ExtraEmptyValueColumnRecord",
                            null,
                            """
                                    sym\tk1\tts2\tts\tn\tn1
                                    a\t1\t2024-01-08T10:00:00.000000Z\t2024-01-01T09:00:00.000000Z\t0\t0
                                    a\t2\t2024-01-08T10:00:00.000000Z\t2024-01-01T09:01:00.000000Z\t0\t0
                                    """
                    );
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterRejectsGroupingFunctions() throws Exception {
        // WINDOW JOIN has no GROUPING SETS, so it rejects GROUPING() and GROUPING_ID(). The
        // constant-false path has to report the regular path's error:
        // testConstantFalseJoinFilterMatchesRegularPathForEveryAggregate() skips a call the regular
        // path rejects and never runs its constant-false queries. The per-row false filter runs the
        // regular path.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            executeWithRewriteTimestamp(
                    "CREATE TABLE czw_prices (sym SYMBOL, i INT, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO czw_prices VALUES
                      ('a', 1, '2024-01-01T08:59:30.000000Z'),
                      ('a', 2, '2024-01-01T09:00:00.000000Z'),
                      ('b', 3, '2024-01-01T09:00:30.000000Z')""");
            final String[] conditions = {
                    "t.sym = p.sym AND t.k < 0",
                    "t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND 1 = 0"
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String prevailing : new String[]{"EXCLUDE PREVAILING", "INCLUDE PREVAILING"}) {
                    for (String call : new String[]{"grouping(p.i)", "grouping_id(p.i)"}) {
                        for (String condition : conditions) {
                            assertQuery("SELECT t.ts, " + call + " a FROM cz_trades t WINDOW JOIN czw_prices p ON (" + condition +
                                    ") RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW " + prevailing)
                                    .noLeakCheck()
                                    .fails(13, "GROUPING() / GROUPING_ID() can only be used with GROUPING SETS, ROLLUP, or CUBE");
                        }
                    }
                }
                // After the rejections, the same constant-false join runs with an aggregate WINDOW JOIN accepts.
                assertQuery("SELECT t.ts, sum(p.i) a FROM cz_trades t WINDOW JOIN czw_prices p ON (t.sym = p.sym AND 1 = 0) " +
                        "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING")
                        .noLeakCheck()
                        .timestamp("ts")
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(replaceTimestampSuffix("""
                                ts\ta
                                2024-01-01T09:00:00.000000Z\tnull
                                2024-01-01T09:01:00.000000Z\tnull
                                2024-01-01T09:02:00.000000Z\tnull
                                """, leftTableTimestampType.getTypeName()));
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterReorderedProjectionAsHorizonJoinSlave() throws Exception {
        // A reordering projection over the constant-false splice, read as the right side of a HORIZON
        // JOIN. The WINDOW JOIN's filtered master has no time frames, so neither the splice nor the
        // regular WINDOW JOIN can serve the HORIZON JOIN, and both report the same error. Before that
        // check, the HORIZON JOIN peels a projection whose column names and types match its base.
        // The per-row false filter runs the regular path.

        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);

        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String[] conditions = {
                    "a.sym = b.sym AND a.k < 0",
                    "a.sym = b.sym AND a.ts2 IN '2024-01-06#workday'",
                    "a.sym = b.sym AND 1 = 0"
            };
            final String range = " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                for (String condition : conditions) {
                    final String windowJoin = " FROM (cz_trades WHERE k > 0) a WINDOW JOIN cz_prices b ON (" + condition + ")" + range;
                    final String symbolQuery = "SELECT count() n, count(q.f) nf FROM cz_trades t HORIZON JOIN " +
                            "((SELECT a.ts, first(b.sym) f, a.sym" + windowJoin + ") TIMESTAMP(ts)) q " +
                            "ON (t.sym = q.sym) LIST (0s) AS h";
                    if (!isBatchEngine()) {
                        assertQuery(symbolQuery).fails(
                                symbolQuery.indexOf("HORIZON"),
                                "right-hand side of HORIZON JOIN can only be a table with an optional filter"
                        );
                    } else {
                        // The batch engine joins the rows of any right-hand side. Every trade finds the row of itself, whose
                        // aggregates over an empty window are NULL.
                        assertQuery(symbolQuery).noRandomAccess().expectSize().returns("""
                                n\tnf
                                3\t0
                                """);
                    }

                    // The aggregate alias k repeats the name of the master column that the
                    // projection renames to kk.
                    final String renameQuery = "SELECT count() n, max(q.kk) mkk, max(q.k) mk FROM cz_trades t HORIZON JOIN " +
                            "((SELECT a.ts, a.sym, a.k kk, first(b.price) k" + windowJoin + ") TIMESTAMP(ts)) q " +
                            "ON (t.sym = q.sym) LIST (0s) AS h";
                    if (!isBatchEngine()) {
                        assertQuery(renameQuery).fails(
                                renameQuery.indexOf("HORIZON"),
                                "right-hand side of HORIZON JOIN can only be a table with an optional filter"
                        );
                    } else {
                        assertQuery(renameQuery).noRandomAccess().expectSize().returns("""
                                n\tmkk\tmk
                                3\t3\tnull
                                """);
                    }
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterReorderedProjectionFeedsParallelTopK() throws Exception {
        // With no count(), the constant-false splice offers page frames, so ORDER BY ... LIMIT over a
        // reordering projection peels the SelectedRecord and runs a parallel Top K over the splice,
        // with the splice's own metadata. The Top K plan prints the sort keys by the splice's column
        // names, so those names must be ones the query spells: a master column whose name the
        // projection gives to another column takes its alias. The per-row false filter runs the
        // regular path.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            // The per-row false filter comes first, so it checks the expected output before the
            // constant-false conditions run.
            final String[] conditions = {
                    "t.sym = p.sym AND t.k < 0",
                    "t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND p.pts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND 1 = 0"
            };
            final String range = " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String condition : conditions) {
                    final boolean isConstantFalse = !condition.endsWith("t.k < 0");
                    final String windowJoin = " FROM cz_trades t WINDOW JOIN cz_prices p ON (" + condition + ")" + range;
                    // Every master column in table order: the Top K reads the splice with the
                    // projection metadata, and no SelectedRecord sits above it.
                    assertQuery("SELECT t.sym, t.k, t.ts2, t.ts, first(p.sym) f" + windowJoin + " ORDER BY f, ts DESC LIMIT 2")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .withPlan(isConstantFalse
                                    ? """
                                    Async Top K lo: 2 workers: 1
                                      filter: null
                                      keys: [f, ts desc]
                                        ExtraNullColumnRecord
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: cz_trades
                                    """
                                    : null)
                            .withBatchPlanContaining(
                                    isConstantFalse ? "Top K" : null,
                                    isConstantFalse ? "keys: [f, ts desc]" : null,
                                    isConstantFalse ? "limit: 2" : null,
                                    isConstantFalse ? "Window Join" : null,
                                    isConstantFalse ? "filter: false" : null
                            )
                            .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                            .returns("""
                                    sym\tk\tts2\tts\tf
                                    b\t3\t2024-01-08T10:00:00.000000Z\t%s\t
                                    a\t2\t2024-01-08T10:00:00.000000Z\t%s\t
                                    """.formatted(
                                    replaceTimestampSuffix("2024-01-01T09:02:00.000000Z", leftType),
                                    replaceTimestampSuffix("2024-01-01T09:01:00.000000Z", leftType)
                            ));

                    // A master column under an alias that no other column takes keeps its name.
                    assertQuery("SELECT t.ts, t.k kk, sum(p.price) s" + windowJoin + " ORDER BY kk DESC, ts LIMIT 2")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .withPlan(isConstantFalse
                                    ? """
                                    Async Top K lo: 2 workers: 1
                                      filter: null
                                      keys: [kk desc, ts]
                                        ExtraNullColumnRecord
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: cz_trades
                                    """
                                    : null)
                            .withBatchPlanContaining(
                                    isConstantFalse ? "Top K" : null,
                                    isConstantFalse ? "keys: [kk desc, ts]" : null,
                                    isConstantFalse ? "limit: 2" : null,
                                    isConstantFalse ? "Window Join" : null,
                                    isConstantFalse ? "filter: false" : null
                            )
                            .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\tkk\ts
                                    2024-01-01T09:02:00.000000Z\t3\tnull
                                    2024-01-01T09:01:00.000000Z\t2\tnull
                                    """, leftType));

                    assertQuery("SELECT t.ts, first(p.sym) f, t.sym" + windowJoin + " ORDER BY f, ts DESC LIMIT 2")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .withPlan(isConstantFalse
                                    ? """
                                    Async Top K lo: 2 workers: 1
                                      filter: null
                                      keys: [f, ts desc]
                                        SelectedRecord
                                            ExtraNullColumnRecord
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: cz_trades
                                    """
                                    : null)
                            .withBatchPlanContaining(
                                    isConstantFalse ? "Top K" : null,
                                    isConstantFalse ? "keys: [f, ts desc]" : null,
                                    isConstantFalse ? "limit: 2" : null,
                                    isConstantFalse ? "Window Join" : null,
                                    isConstantFalse ? "filter: false" : null
                            )
                            .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\tf\tsym
                                    2024-01-01T09:02:00.000000Z\t\tb
                                    2024-01-01T09:01:00.000000Z\t\ta
                                    """, leftType));

                    // The aggregate alias sym repeats the name of the master column that only the
                    // ON clause reads.
                    assertQuery("SELECT t.ts, first(p.sym) sym, t.k" + windowJoin + " ORDER BY sym, ts DESC LIMIT 2")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .withPlan(isConstantFalse
                                    ? """
                                    Async Top K lo: 2 workers: 1
                                      filter: null
                                      keys: [sym, ts desc]
                                        SelectedRecord
                                            ExtraNullColumnRecord
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: cz_trades
                                    """
                                    : null)
                            .withPlanNotContaining("sym_1")
                            .withBatchPlanContaining("Top K", "keys: [sym, ts desc]", "limit: 2", "Window Join", isConstantFalse ? "filter: false" : null)
                            .withBatchPlanNotContaining("sym_1", isConstantFalse ? "cz_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\tsym\tk
                                    2024-01-01T09:02:00.000000Z\t\t3
                                    2024-01-01T09:01:00.000000Z\t\t2
                                    """, leftType));

                    // The aggregate alias sym repeats the name of the master column that the
                    // projection renames to s.
                    assertQuery("SELECT t.ts, t.sym s, first(p.price) sym" + windowJoin + " ORDER BY s DESC, sym, ts DESC LIMIT 2")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .withPlanContaining(isConstantFalse ? "keys: [s desc, sym, ts desc]" : null)
                            .withPlanNotContaining("sym_1")
                            .withBatchPlanContaining("Top K", "keys: [s desc, sym, ts desc]", "limit: 2", "Window Join", isConstantFalse ? "filter: false" : null)
                            .withBatchPlanNotContaining("sym_1", isConstantFalse ? "cz_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\ts\tsym
                                    2024-01-01T09:02:00.000000Z\tb\tnull
                                    2024-01-01T09:01:00.000000Z\ta\tnull
                                    """, leftType));

                    // Each master column takes the name of the other one.
                    assertQuery("SELECT t.ts, t.k sym, t.sym k, first(p.price) s" + windowJoin + " ORDER BY sym DESC, k LIMIT 2")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .withPlanContaining(isConstantFalse ? "keys: [sym desc, k]" : null)
                            .withBatchPlanContaining(
                                    isConstantFalse ? "Top K" : null,
                                    isConstantFalse ? "keys: [sym desc, k]" : null,
                                    isConstantFalse ? "limit: 2" : null,
                                    isConstantFalse ? "filter: false" : null
                            )
                            .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\tsym\tk\ts
                                    2024-01-01T09:02:00.000000Z\t3\tb\tnull
                                    2024-01-01T09:01:00.000000Z\t2\ta\tnull
                                    """, leftType));

                    // The master column k takes its alias kk, since the projection gives the name k
                    // to ts2.
                    assertQuery("SELECT t.ts, t.ts2 k, t.k kk, sum(p.price) s" + windowJoin + " ORDER BY kk LIMIT 2")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .withPlanContaining(isConstantFalse ? "keys: [kk]" : null)
                            .withBatchPlanContaining(
                                    isConstantFalse ? "Top K" : null,
                                    isConstantFalse ? "keys: [kk]" : null,
                                    isConstantFalse ? "limit: 2" : null,
                                    isConstantFalse ? "filter: false" : null
                            )
                            .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                            .returns("""
                                    ts\tk\tkk\ts
                                    %s\t2024-01-08T10:00:00.000000Z\t1\tnull
                                    %s\t2024-01-08T10:00:00.000000Z\t2\tnull
                                    """.formatted(
                                    replaceTimestampSuffix("2024-01-01T09:00:00.000000Z", leftType),
                                    replaceTimestampSuffix("2024-01-01T09:01:00.000000Z", leftType)
                            ));
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterReorderedProjectionReportsNullSymbolAggregates() throws Exception {
        // A projection that does not list every master column in table order puts a SelectedRecord
        // over the constant-false splice, and the splice then builds its own metadata for the
        // aggregate columns. SYMBOL aggregates report NULL over an empty window, count() reports 0,
        // and the queries above the splice read the NULL symbol like any other. The per-row false
        // filter runs the regular path.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            // The per-row false filter comes first, so it checks the expected output before the
            // constant-false conditions run.
            final String[] conditions = {
                    "t.sym = p.sym AND t.k < 0",
                    "t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND p.pts2 IN '2024-01-06#workday'",
                    "t.ts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND 1 = 0"
            };
            final String range = " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String condition : conditions) {
                    final boolean isConstantFalse = !condition.endsWith("t.k < 0");
                    final String windowJoin = " FROM cz_trades t WINDOW JOIN cz_prices p ON (" + condition + ")" + range;
                    // Every master column in table order: the splice takes the projection metadata
                    // as it is, with no SelectedRecord above it.
                    assertQuery("SELECT t.sym, t.k, t.ts2, t.ts, first(p.sym) f, mode(p.sym) m" + windowJoin)
                            .noLeakCheck()
                            .timestamp("ts")
                            .supportsRandomAccess(isConstantFalse)
                            .expectSize(isConstantFalse)
                            .sizeMayVary(!isConstantFalse)
                            .withPlan(isConstantFalse
                                    ? """
                                    ExtraNullColumnRecord
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cz_trades
                                    """
                                    : null)
                            .withBatchPlanContaining(isConstantFalse ? "Window Join" : null, isConstantFalse ? "filter: false" : null)
                            .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                            .returns("""
                                    sym\tk\tts2\tts\tf\tm
                                    a\t1\t2024-01-08T10:00:00.000000Z\t%s\t\t
                                    a\t2\t2024-01-08T10:00:00.000000Z\t%s\t\t
                                    b\t3\t2024-01-08T10:00:00.000000Z\t%s\t\t
                                    """.formatted(
                                    replaceTimestampSuffix("2024-01-01T09:00:00.000000Z", leftType),
                                    replaceTimestampSuffix("2024-01-01T09:01:00.000000Z", leftType),
                                    replaceTimestampSuffix("2024-01-01T09:02:00.000000Z", leftType)
                            ));

                    assertQuery("SELECT t.ts, first(p.sym) f, last(p.sym) l, first_not_null(p.sym) fn, " +
                            "last_not_null(p.sym) ln, mode(p.sym) m, t.sym" + windowJoin)
                            .noLeakCheck()
                            .timestamp("ts")
                            .supportsRandomAccess(isConstantFalse)
                            .expectSize(isConstantFalse)
                            .sizeMayVary(!isConstantFalse)
                            .withPlan(isConstantFalse
                                    ? """
                                    SelectedRecord
                                        ExtraNullColumnRecord
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: cz_trades
                                    """
                                    : null)
                            .withBatchPlanContaining(isConstantFalse ? "Window Join" : null, isConstantFalse ? "filter: false" : null)
                            .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\tf\tl\tfn\tln\tm\tsym
                                    2024-01-01T09:00:00.000000Z\t\t\t\t\t\ta
                                    2024-01-01T09:01:00.000000Z\t\t\t\t\t\ta
                                    2024-01-01T09:02:00.000000Z\t\t\t\t\t\tb
                                    """, leftType));

                    assertQuery("SELECT t.ts, t.sym, count() c, first(p.sym) f, t.k" + windowJoin)
                            .noLeakCheck()
                            .timestamp("ts")
                            .supportsRandomAccess(isConstantFalse)
                            .expectSize(isConstantFalse)
                            .sizeMayVary(!isConstantFalse)
                            .withPlan(isConstantFalse
                                    ? """
                                    SelectedRecord
                                        ExtraEmptyValueColumnRecord
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: cz_trades
                                    """
                                    : null)
                            .withBatchPlanContaining(isConstantFalse ? "Window Join" : null, isConstantFalse ? "filter: false" : null)
                            .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\tsym\tc\tf\tk
                                    2024-01-01T09:00:00.000000Z\ta\t0\t\t1
                                    2024-01-01T09:01:00.000000Z\ta\t0\t\t2
                                    2024-01-01T09:02:00.000000Z\tb\t0\t\t3
                                    """, leftType));

                    final String windowJoinQuery = "SELECT t.ts, first(p.sym) f, t.sym" + windowJoin;
                    assertQuery("SELECT f, count() n FROM (" + windowJoinQuery + ")")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .returns("""
                                    f\tn
                                    \t3
                                    """);

                    assertQuery("SELECT DISTINCT f FROM (" + windowJoinQuery + ")")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .returns("""
                                    f
                                    
                                    """);

                    assertQuery("SELECT * FROM (" + windowJoinQuery + ") ORDER BY f, ts DESC")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .returns(replaceTimestampSuffix("""
                                    ts\tf\tsym
                                    2024-01-01T09:02:00.000000Z\t\tb
                                    2024-01-01T09:01:00.000000Z\t\ta
                                    2024-01-01T09:00:00.000000Z\t\ta
                                    """, leftType));

                    final int callerJitMode = sqlExecutionContext.getJitMode();
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        assertQuery("SELECT ts, sym FROM (" + windowJoinQuery + ") WHERE f IS NULL")
                                .noLeakCheck()
                                .timestamp("ts")
                                .supportsRandomAccess(isConstantFalse)
                                .sizeMayVary()
                                .returns(replaceTimestampSuffix("""
                                        ts\tsym
                                        2024-01-01T09:00:00.000000Z\ta
                                        2024-01-01T09:01:00.000000Z\ta
                                        2024-01-01T09:02:00.000000Z\tb
                                        """, leftType));

                        assertQuery("SELECT ts, sym FROM (" + windowJoinQuery + ") WHERE f = 'a'")
                                .noLeakCheck()
                                .timestamp("ts")
                                .supportsRandomAccess(isConstantFalse)
                                .sizeMayVary()
                                .returns("ts\tsym\n");
                    }
                    sqlExecutionContext.setJitMode(callerJitMode);

                    assertQuery("SELECT x.ts, x.f, y.k FROM (" + windowJoinQuery + ") x LEFT JOIN cz_trades y ON (x.f = y.sym)")
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .sizeMayVary()
                            .returns(replaceTimestampSuffix("""
                                    ts\tf\tk
                                    2024-01-01T09:00:00.000000Z\t\tnull
                                    2024-01-01T09:01:00.000000Z\t\tnull
                                    2024-01-01T09:02:00.000000Z\t\tnull
                                    """, leftType));

                    assertQuery("SELECT ts, f, f::STRING s FROM (" + windowJoinQuery + ")")
                            .noLeakCheck()
                            .timestamp("ts")
                            .supportsRandomAccess(isConstantFalse)
                            .sizeMayVary()
                            .returns(replaceTimestampSuffix("""
                                    ts\tf\ts
                                    2024-01-01T09:00:00.000000Z\t\t
                                    2024-01-01T09:01:00.000000Z\t\t
                                    2024-01-01T09:02:00.000000Z\t\t
                                    """, leftType));

                    // The outer query keeps only f, so the optimizer narrows a projection that
                    // lists every master column in table order down to a reordering one.
                    assertQuery("SELECT f, count() n FROM (SELECT t.sym, t.k, t.ts2, t.ts, first(p.sym) f" + windowJoin + ")")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .returns("""
                                    f\tn
                                    \t3
                                    """);
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterReorderedProjectionReusesMasterColumnNames() throws Exception {
        // An aggregate alias may repeat the name of a master column that the projection leaves out
        // or renames. A reordering projection puts a SelectedRecord over the constant-false splice,
        // which holds every master column next to the aggregate columns, so the splice has to keep
        // the names of its master columns apart from the aliases. The result and any query above it
        // see the projection's aliases. The per-row false filter runs the regular path.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            // The per-row false filter comes first, so it checks the expected output before the
            // constant-false conditions run.
            final String[] conditions = {
                    "t.sym = p.sym AND t.k < 0",
                    "t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND p.pts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND 1 = 0"
            };
            final String range = " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String condition : conditions) {
                    final boolean isConstantFalse = !condition.endsWith("t.k < 0");
                    final String windowJoin = " FROM cz_trades t WINDOW JOIN cz_prices p ON (" + condition + ")" + range;
                    // k and sym name master columns. sym_1 also names an aggregate, so the unprojected
                    // master column sym cannot take it.
                    assertQuery("SELECT t.ts, t.k kk, sum(p.price) k, first(p.sym) sym, count() sym_1" + windowJoin)
                            .noLeakCheck()
                            .timestamp("ts")
                            .supportsRandomAccess(isConstantFalse)
                            .expectSize(isConstantFalse)
                            .sizeMayVary(!isConstantFalse)
                            .withPlan(isConstantFalse
                                    ? """
                                    ExtraEmptyValueColumnRecord
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cz_trades
                                    """
                                    : null)
                            .withBatchPlanContaining(isConstantFalse ? "Window Join" : null, isConstantFalse ? "filter: false" : null)
                            .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\tkk\tk\tsym\tsym_1
                                    2024-01-01T09:00:00.000000Z\t1\tnull\t\t0
                                    2024-01-01T09:01:00.000000Z\t2\tnull\t\t0
                                    2024-01-01T09:02:00.000000Z\t3\tnull\t\t0
                                    """, leftType));

                    // The outer query resolves sym and k to the aggregates, not to the master columns.
                    assertQuery("SELECT sym, k, count() n FROM (SELECT t.ts, first(p.price) sym, count() k" + windowJoin + ")")
                            .noLeakCheck()
                            .supportsRandomAccess(true)
                            .sizeMayVary()
                            .returns("""
                                    sym\tk\tn
                                    null\t0\t3
                                    """);
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterReorderedProjectionSkipsMasterSuffixedColumnName() throws Exception {
        // The master holds both sym and sym_1, and the aggregate alias sym repeats the name of the
        // unprojected master column sym. The splice renames master sym with a suffix that neither the
        // projection nor the master uses, so it skips sym_1 whenever the master factory carries sym_1,
        // either for the projection or for the ON clause. The per-row false filter runs the regular path.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE czs_trades (sym SYMBOL, sym_1 INT, k INT, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE czs_prices (sym SYMBOL, k INT, price DOUBLE, pts2 TIMESTAMP, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO czs_trades VALUES
                      ('a', 10, 1, '2024-01-01T09:00:00.000000Z'),
                      ('a', 20, 2, '2024-01-01T09:01:00.000000Z'),
                      ('b', 30, 1, '2024-01-01T09:02:00.000000Z')""");
            execute("""
                    INSERT INTO czs_prices VALUES
                      ('a', 1, 1.0, '2024-01-08T10:00:00.000000Z', '2024-01-01T08:59:30.000000Z'),
                      ('a', 2, 2.0, '2024-01-08T10:00:00.000000Z', '2024-01-01T09:00:30.000000Z'),
                      ('b', 1, 3.0, '2024-01-08T10:00:00.000000Z', '2024-01-01T09:01:30.000000Z')""");
            final String leftType = leftTableTimestampType.getTypeName();
            // The per-row false filter comes first, so it checks the expected output before the
            // constant-false conditions run.
            final String[] falseConditions = {
                    "t.k < 0",
                    "p.pts2 IN '2024-01-06#workday'",
                    "1 = 0"
            };
            final String range = " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String falseCondition : falseConditions) {
                    final boolean isConstantFalse = !falseCondition.equals("t.k < 0");
                    // The projection reads master sym_1 under the alias s1.
                    assertQuery("SELECT t.ts, t.sym_1 s1, first(p.price) sym FROM czs_trades t WINDOW JOIN czs_prices p " +
                            "ON (t.sym = p.sym AND " + falseCondition + ")" + range)
                            .noLeakCheck()
                            .timestamp("ts")
                            .supportsRandomAccess(isConstantFalse)
                            .expectSize(isConstantFalse)
                            .sizeMayVary(!isConstantFalse)
                            .withPlan(isConstantFalse
                                    ? """
                                    ExtraNullColumnRecord
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: czs_trades
                                    """
                                    : null)
                            .withPlanNotContaining("sym_2")
                            .withBatchPlanContaining("Window Join", "czs_trades", isConstantFalse ? "filter: false" : null)
                            .withBatchPlanNotContaining("sym_2", isConstantFalse ? "czs_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\ts1\tsym
                                    2024-01-01T09:00:00.000000Z\t10\tnull
                                    2024-01-01T09:01:00.000000Z\t20\tnull
                                    2024-01-01T09:02:00.000000Z\t30\tnull
                                    """, leftType));

                    // Only the ON clause reads master sym_1.
                    assertQuery("SELECT t.ts, count() sym FROM czs_trades t WINDOW JOIN czs_prices p " +
                            "ON (t.sym = p.sym AND t.sym_1 = p.k AND " + falseCondition + ")" + range)
                            .noLeakCheck()
                            .timestamp("ts")
                            .supportsRandomAccess(isConstantFalse)
                            .expectSize(isConstantFalse)
                            .sizeMayVary(!isConstantFalse)
                            .withPlan(isConstantFalse
                                    ? """
                                    ExtraEmptyValueColumnRecord
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: czs_trades
                                    """
                                    : null)
                            .withPlanNotContaining("sym_2")
                            .withBatchPlanContaining("Window Join", "czs_trades", isConstantFalse ? "filter: false" : null)
                            .withBatchPlanNotContaining("sym_2", isConstantFalse ? "czs_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\tsym
                                    2024-01-01T09:00:00.000000Z\t0
                                    2024-01-01T09:01:00.000000Z\t0
                                    2024-01-01T09:02:00.000000Z\t0
                                    """, leftType));
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterReorderedTimestampAsTimeFrameSlave() throws Exception {
        // A constant-false WINDOW JOIN that a projection over it narrows so that its designated timestamp
        // moves to another position, read as the right side of a serial WINDOW JOIN without the fast path:
        // no symbol key, or a dynamic window. Every q row exists, so each window holds the same q rows as
        // it does over cz_prices itself, and c is 0 in each of them.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String[] conditions = {
                    "p.sym = p2.sym AND p.pts2 IN '2024-01-06#workday'",
                    "p.sym = p2.sym AND 1 = 0"
            };
            final String leftType = leftTableTimestampType.getTypeName();
            sqlExecutionContext.setParallelWindowJoinEnabled(false);
            for (String condition : conditions) {
                final String slave = "((SELECT p.ts, p.sym, count() c, sum(p2.price) s2 FROM cz_prices p " +
                        "WINDOW JOIN cz_prices p2 ON (" + condition + ") " +
                        "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING) TIMESTAMP(ts))";
                assertQuery("SELECT t.ts, count(q.c) n, sum(q.c) sc FROM cz_trades t " +
                        "WINDOW JOIN " + slave + " q " +
                        "RANGE BETWEEN 2 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .sizeMayVary()
                        .withPlanContaining("Window Join", "ExtraEmptyValueColumnRecord")
                        .withBatchPlanContaining("Window Join", "Ordered Build", "filter: false")
                        .returns(replaceTimestampSuffix("""
                                ts\tn\tsc
                                2024-01-01T09:00:00.000000Z\t1\t0
                                2024-01-01T09:01:00.000000Z\t2\t0
                                2024-01-01T09:02:00.000000Z\t2\t0
                                """, leftType));

                assertQuery("SELECT t.ts, count(q.c) n, sum(q.c) sc FROM cz_trades t " +
                        "WINDOW JOIN " + slave + " q ON (t.sym = q.sym) " +
                        "RANGE BETWEEN t.k MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .sizeMayVary()
                        .withPlanContaining("Window Join", "ExtraEmptyValueColumnRecord")
                        .withBatchPlanContaining("Window Join", "Ordered Build", "filter: false")
                        .returns(replaceTimestampSuffix("""
                                ts\tn\tsc
                                2024-01-01T09:00:00.000000Z\t1\t0
                                2024-01-01T09:01:00.000000Z\t2\t0
                                2024-01-01T09:02:00.000000Z\t1\t0
                                """, leftType));
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterReportsEmptyValueOfEachAggregate() throws Exception {
        // count(*), count(column), count_distinct() and approx_count_distinct() report 0 over an
        // empty window, sum() and first() report NULL, as on the regular path.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            final String[] conditions = {
                    "t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND 1 = 0",
                    "t.sym = p.sym AND t.k < 0"
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String prevailing : new String[]{"EXCLUDE PREVAILING", "INCLUDE PREVAILING"}) {
                    for (String condition : conditions) {
                        final boolean isConstantFalse = !condition.endsWith("t.k < 0");
                        assertQuery("SELECT t.ts, count(*) n, count(p.sym) cs, count_distinct(p.sym) cd, " +
                                "approx_count_distinct(p.price::long) acd, sum(p.price) s, first(p.price) f " +
                                "FROM cz_trades t WINDOW JOIN cz_prices p ON (" + condition + ") " +
                                "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW " + prevailing)
                                .noLeakCheck()
                                .timestamp("ts")
                                .supportsRandomAccess(isConstantFalse)
                                .expectSize(isConstantFalse)
                                .sizeMayVary(!isConstantFalse)
                                .withPlanContaining(isConstantFalse ? "ExtraEmptyValueColumnRecord" : null)
                                .withBatchPlanContaining(isConstantFalse ? "Window Join" : null, isConstantFalse ? "filter: false" : null)
                                .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                                .returns(replaceTimestampSuffix("""
                                        ts\tn\tcs\tcd\tacd\ts\tf
                                        2024-01-01T09:00:00.000000Z\t0\t0\t0\t0\tnull\tnull
                                        2024-01-01T09:01:00.000000Z\t0\t0\t0\t0\tnull\tnull
                                        2024-01-01T09:02:00.000000Z\t0\t0\t0\t0\tnull\tnull
                                        """, leftType));
                    }
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterReportsNonNullBooleanAndDoubleEmptyValues() throws Exception {
        // isOrdered() reports true and haversine_dist_deg() reports 0.0 over an empty window: their
        // setEmpty() falls back to setNull(), which stores those values. The constant-false WINDOW JOIN
        // has to report the same values as the regular path, next to count() (0) and sum() (NULL).
        // The per-row false filter runs the regular path and comes first, so it checks the expected
        // output before the constant-false conditions run.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            createNonNullEmptyValueTable();
            final String leftType = leftTableTimestampType.getTypeName();
            final String[] conditions = {
                    "t.sym = p.sym AND t.k < 0",
                    "t.sym = p.sym AND t.ts2 IN '2024-01-06#workday'",
                    "t.ts2 IN '2024-01-06#workday'",
                    "t.sym = p.sym AND 1 = 0"
            };
            final String row0Ts = replaceTimestampSuffix("2024-01-01T09:00:00.000000Z", leftType);
            final String row1Ts = replaceTimestampSuffix("2024-01-01T09:01:00.000000Z", leftType);
            final String row2Ts = replaceTimestampSuffix("2024-01-01T09:02:00.000000Z", leftType);
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String prevailing : new String[]{"EXCLUDE PREVAILING", "INCLUDE PREVAILING"}) {
                    for (String condition : conditions) {
                        final boolean isConstantFalse = !condition.endsWith("t.k < 0");
                        final String windowJoin = " FROM cz_trades t WINDOW JOIN czo_prices p ON (" + condition + ") " +
                                "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW " + prevailing;
                        // The projection keeps every master column in table order, so the splice is the
                        // top factory.
                        assertQuery("SELECT t.sym, t.k, t.ts2, t.ts, count() c, isOrdered(p.l) ol, isOrdered(p.ip) oi, " +
                                "haversine_dist_deg(p.lat, p.lon, p.ts) hd, sum(p.lat) s" + windowJoin)
                                .noLeakCheck()
                                .timestamp("ts")
                                .supportsRandomAccess(isConstantFalse)
                                .expectSize(isConstantFalse)
                                .sizeMayVary(!isConstantFalse)
                                .withPlanContaining(isConstantFalse ? "ExtraEmptyValueColumnRecord" : null)
                                .withBatchPlanContaining(isConstantFalse ? "Window Join" : null, isConstantFalse ? "filter: false" : null)
                                .withBatchPlanNotContaining(isConstantFalse ? "czo_prices" : null)
                                .returns("""
                                        sym\tk\tts2\tts\tc\tol\toi\thd\ts
                                        a\t1\t2024-01-08T10:00:00.000000Z\t%s\t0\ttrue\ttrue\t0.0\tnull
                                        a\t2\t2024-01-08T10:00:00.000000Z\t%s\t0\ttrue\ttrue\t0.0\tnull
                                        b\t3\t2024-01-08T10:00:00.000000Z\t%s\t0\ttrue\ttrue\t0.0\tnull
                                        """.formatted(row0Ts, row1Ts, row2Ts));

                        // With no count(), these aggregates alone decide whether the splice reports
                        // empty values. A master column follows the aggregates, so a SelectedRecord
                        // reorders the columns over the splice.
                        final String reordered = "SELECT t.ts, isOrdered(p.ip) oi, haversine_dist_deg(p.lat, p.lon, p.ts) hd, " +
                                "t.sym, isOrdered(p.l) ol" + windowJoin;
                        assertQuery(reordered)
                                .noLeakCheck()
                                .timestamp("ts")
                                .supportsRandomAccess(isConstantFalse)
                                .expectSize(isConstantFalse)
                                .sizeMayVary(!isConstantFalse)
                                .withPlanContaining(isConstantFalse ? "ExtraEmptyValueColumnRecord" : null)
                                .withBatchPlanContaining(isConstantFalse ? "Window Join" : null, isConstantFalse ? "filter: false" : null)
                                .withBatchPlanNotContaining(isConstantFalse ? "czo_prices" : null)
                                .returns(replaceTimestampSuffix("""
                                        ts\toi\thd\tsym\tol
                                        2024-01-01T09:00:00.000000Z\ttrue\t0.0\ta\ttrue
                                        2024-01-01T09:01:00.000000Z\ttrue\t0.0\ta\ttrue
                                        2024-01-01T09:02:00.000000Z\ttrue\t0.0\tb\ttrue
                                        """, leftType));

                        // A filter and a GROUP BY over the splice read the values the records report.
                        // Page frames carry no memory for the spliced columns, so the splice must not
                        // offer them once it reports a non-NULL empty value.
                        assertQuery("SELECT count() n, sum(hd) shd FROM (" + reordered + ") WHERE ol AND oi")
                                .noLeakCheck()
                                .noRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining(isConstantFalse ? "ExtraEmptyValueColumnRecord" : null)
                                .withBatchPlanContaining(isConstantFalse ? "Group By" : null, isConstantFalse ? "Window Join" : null, isConstantFalse ? "filter: false" : null)
                                .withBatchPlanNotContaining(isConstantFalse ? "czo_prices" : null)
                                .returns("""
                                        n\tshd
                                        3\t0.0
                                        """);

                        // ORDER BY ... LIMIT over the splice with every master column in table order:
                        // with no page frames, no parallel Top K reads NULL for the spliced columns.
                        assertQuery("SELECT t.sym, t.k, t.ts2, t.ts, isOrdered(p.l) ol, haversine_dist_deg(p.lat, p.lon, p.ts) hd" +
                                windowJoin + " ORDER BY hd DESC, ts LIMIT 2")
                                .noLeakCheck()
                                .supportsRandomAccess(true)
                                .sizeMayVary()
                                .withPlanContaining(isConstantFalse ? "ExtraEmptyValueColumnRecord" : null)
                                .withBatchPlanContaining(isConstantFalse ? "Top K" : null, isConstantFalse ? "Window Join" : null, isConstantFalse ? "filter: false" : null)
                                .withBatchPlanNotContaining(isConstantFalse ? "czo_prices" : null)
                                .returns("""
                                        sym\tk\tts2\tts\tol\thd
                                        a\t1\t2024-01-08T10:00:00.000000Z\t%s\ttrue\t0.0
                                        a\t2\t2024-01-08T10:00:00.000000Z\t%s\ttrue\t0.0
                                        """.formatted(row0Ts, row1Ts));

                        // A window bound that reads a master column compiles the whole ON clause into
                        // the join filter, which folds to constant false as well.
                        assertQuery("SELECT t.*, isOrdered(p.l) ol, isOrdered(p.ip) oi, haversine_dist_deg(p.lat, p.lon, p.ts) hd " +
                                "FROM cz_trades t WINDOW JOIN czo_prices p ON (" + condition + ") " +
                                "RANGE BETWEEN t.k MINUTES PRECEDING AND CURRENT ROW " + prevailing)
                                .noLeakCheck()
                                .timestamp("ts")
                                .supportsRandomAccess(isConstantFalse)
                                .expectSize(isConstantFalse)
                                .sizeMayVary(!isConstantFalse)
                                .withPlanContaining(isConstantFalse ? "ExtraEmptyValueColumnRecord" : null)
                                .withBatchPlanContaining(isConstantFalse ? "Window Join" : null, isConstantFalse ? "filter: false" : null)
                                .withBatchPlanNotContaining(isConstantFalse ? "czo_prices" : null)
                                .returns("""
                                        sym\tk\tts2\tts\tol\toi\thd
                                        a\t1\t2024-01-08T10:00:00.000000Z\t%s\ttrue\ttrue\t0.0
                                        a\t2\t2024-01-08T10:00:00.000000Z\t%s\ttrue\ttrue\t0.0
                                        b\t3\t2024-01-08T10:00:00.000000Z\t%s\ttrue\ttrue\t0.0
                                        """.formatted(row0Ts, row1Ts, row2Ts));
                    }
                }

                // The constant-false WINDOW JOIN is not the last one in the chain.
                for (String condition : conditions) {
                    final boolean isConstantFalse = !condition.endsWith("t.k < 0");
                    final String range = " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                    assertQuery("SELECT t.ts, isOrdered(p.l) ol, haversine_dist_deg(p.lat, p.lon, p.ts) hd, sum(p1.price) s1 " +
                            "FROM cz_trades t WINDOW JOIN czo_prices p ON (" + condition + ")" + range +
                            " WINDOW JOIN cz_prices p1 ON (t.sym = p1.sym)" + range)
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .sizeMayVary()
                            .withPlanContaining(isConstantFalse ? "ExtraEmptyValueColumnRecord" : null)
                            .withBatchPlanContaining(isConstantFalse ? "Window Join" : null, isConstantFalse ? "filter: false" : null)
                            .withBatchPlanNotContaining(isConstantFalse ? "czo_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\tol\thd\ts1
                                    2024-01-01T09:00:00.000000Z\ttrue\t0.0\t1.0
                                    2024-01-01T09:01:00.000000Z\ttrue\t0.0\t2.0
                                    2024-01-01T09:02:00.000000Z\ttrue\t0.0\t3.0
                                    """, leftType));
                }

                // The constant-false WINDOW JOIN is the right side of another WINDOW JOIN, which reads it
                // through its time-frame cursor. Each master row's window holds the q rows of its symbol,
                // and every q row reports ol = true and hd = 0.0, as the regular path does above. The
                // regular WINDOW JOIN offers no time frames, so it cannot be the right side.
                for (String condition : new String[]{"p.sym = p2.sym AND p.pts2 IN '2024-01-06#workday'", "p.sym = p2.sym AND 1 = 0"}) {
                    assertQuery("SELECT t.ts, count(q.hd) n, sum(q.hd) shd FROM cz_trades t WINDOW JOIN " +
                            "((SELECT p.sym, p.ts, isOrdered(p.l) ol, haversine_dist_deg(p.lat, p.lon, p.ts) hd " +
                            "FROM czo_prices p WINDOW JOIN czo_prices p2 ON (" + condition + ") " +
                            "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING) TIMESTAMP(ts)) q " +
                            "ON (t.sym = q.sym AND q.ol) RANGE BETWEEN 2 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .sizeMayVary()
                            .withPlanContaining("ExtraEmptyValueColumnRecord")
                            .withBatchPlanContaining("Window Join", "Ordered Build", "filter: false")
                            .returns(replaceTimestampSuffix("""
                                    ts\tn\tshd
                                    2024-01-01T09:00:00.000000Z\t1\t0.0
                                    2024-01-01T09:01:00.000000Z\t2\t0.0
                                    2024-01-01T09:02:00.000000Z\t1\t0.0
                                    """, leftType));
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterSpliceAsAsOfJoinSlave() throws Exception {
        // The splice is the right side of an ASOF JOIN. An ASOF JOIN steals the filter of a slave that
        // is a pure projection over a filtered table, and reads the slave's columns through the
        // projection's cross index. The splice adds aggregate columns that the filtered table lacks, so
        // the ASOF JOIN reads the splice's records instead. The per-row false filter runs the regular path.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            final String range = " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final String[] conditions = {
                    "t.k < 0",
                    "1 = 0",
                    "t.ts IN '2024-01-06#workday'",
                    "p.pts2 IN '2024-01-06#workday'"
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String condition : conditions) {
                    final boolean isConstantFalse = !condition.equals("t.k < 0");
                    final String filteredWindowJoin = " FROM (SELECT k, ts FROM cz_trades WHERE k > 0) t " +
                            "WINDOW JOIN cz_prices p ON (" + condition + ")" + range;
                    for (String on : new String[]{"", " ON (k)"}) {
                        assertQuery("SELECT x.ts, q.* FROM cz_trades x ASOF JOIN (SELECT t.*, count() n" + filteredWindowJoin + ") q" + on)
                                .noLeakCheck()
                                .timestamp("ts")
                                .noRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining(isConstantFalse ? "ExtraEmptyValueColumnRecord\n" : null)
                                .withPlanNotContaining("Filtered AsOf Join")
                                .withBatchPlanContaining("Asof Join Sweep", "Window Join", isConstantFalse ? "filter: false" : null)
                                .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                                .returns(replaceTimestampSuffix("""
                                        ts\tk\tts1\tn
                                        2024-01-01T09:00:00.000000Z\t1\t2024-01-01T09:00:00.000000Z\t0
                                        2024-01-01T09:01:00.000000Z\t2\t2024-01-01T09:01:00.000000Z\t0
                                        2024-01-01T09:02:00.000000Z\t3\t2024-01-01T09:02:00.000000Z\t0
                                        """, leftType));

                        assertQuery("SELECT x.ts, q.* FROM cz_trades x ASOF JOIN (SELECT t.*, max(p.ts) mx" + filteredWindowJoin + ") q" + on)
                                .noLeakCheck()
                                .timestamp("ts")
                                .noRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining(isConstantFalse ? "ExtraNullColumnRecord\n" : null)
                                .withPlanNotContaining("Filtered AsOf Join")
                                .withBatchPlanContaining("Asof Join Sweep", "Window Join", isConstantFalse ? "filter: false" : null)
                                .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                                .returns(replaceTimestampSuffix("""
                                        ts\tk\tts1\tmx
                                        2024-01-01T09:00:00.000000Z\t1\t2024-01-01T09:00:00.000000Z\t
                                        2024-01-01T09:01:00.000000Z\t2\t2024-01-01T09:01:00.000000Z\t
                                        2024-01-01T09:02:00.000000Z\t3\t2024-01-01T09:02:00.000000Z\t
                                        """, leftType));
                    }
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinFilterSpliceAsTimeSeriesJoinSlave() throws Exception {
        // The splice is the right side of an LT, ASOF, SPLICE or HORIZON JOIN that reads the splice
        // itself or rejects it. The per-row false filter runs the regular path.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            final String range = " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final String[] conditions = {
                    "t.k < 0",
                    "1 = 0",
                    "t.ts IN '2024-01-06#workday'",
                    "p.pts2 IN '2024-01-06#workday'"
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String condition : conditions) {
                    final boolean isConstantFalse = !condition.equals("t.k < 0");
                    final String filteredWindowJoin = " FROM (SELECT k, ts FROM cz_trades WHERE k > 0) t " +
                            "WINDOW JOIN cz_prices p ON (" + condition + ")" + range;
                    // An LT JOIN never steals the filter of a projected slave.
                    assertQuery("SELECT x.ts, q.* FROM cz_trades x LT JOIN (SELECT t.*, count() n" + filteredWindowJoin + ") q")
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .sizeMayVary()
                            .withPlanContaining(isConstantFalse ? "ExtraEmptyValueColumnRecord\n" : null)
                            .withBatchPlanContaining("Lt Join Sweep", "Window Join", isConstantFalse ? "filter: false" : null)
                            .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null)
                            .returns(replaceTimestampSuffix("""
                                    ts\tk\tts1\tn
                                    2024-01-01T09:00:00.000000Z\tnull\t\tnull
                                    2024-01-01T09:01:00.000000Z\t1\t2024-01-01T09:00:00.000000Z\t0
                                    2024-01-01T09:02:00.000000Z\t2\t2024-01-01T09:01:00.000000Z\t0
                                    """, leftType));
                }
            }

            // A master without a filter offers time frames, so the time-series joins read the splice
            // directly.
            for (String condition : new String[]{"1 = 0", "t.ts IN '2024-01-06#workday'", "p.pts2 IN '2024-01-06#workday'"}) {
                final String windowJoin = "(SELECT t.*, count() n FROM (SELECT sym, k, ts FROM cz_trades) t " +
                        "WINDOW JOIN cz_prices p ON (" + condition + ")" + range + ") q";
                final String matchedRows = """
                        ts\tsym\tk\tts1\tn
                        2024-01-01T09:00:00.000000Z\ta\t1\t2024-01-01T09:00:00.000000Z\t0
                        2024-01-01T09:01:00.000000Z\ta\t2\t2024-01-01T09:01:00.000000Z\t0
                        2024-01-01T09:02:00.000000Z\tb\t3\t2024-01-01T09:02:00.000000Z\t0
                        """;
                final String joinInputsPlan = """
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cz_trades
                                ExtraEmptyValueColumnRecord
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cz_trades
                        """;
                // Each join key with the condition line it adds to the plan.
                final String[][] asOfJoinKeys = {
                        {"", ""},
                        {" ON (k)", "      condition: q.k=x.k\n"},
                        {" ON (sym)", "      condition: q.sym=x.sym\n"}
                };
                for (String[] asOfJoinKey : asOfJoinKeys) {
                    assertQuery("SELECT x.ts, q.* FROM cz_trades x ASOF JOIN " + windowJoin + asOfJoinKey[0])
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .expectSize()
                            .withPlan("SelectedRecord\n    AsOf Join Fast\n" + asOfJoinKey[1] + joinInputsPlan)
                            .withBatchPlanContaining("Asof Join Sweep", "Window Join", "filter: false")
                            .withBatchPlanNotContaining("cz_prices")
                            .returns(replaceTimestampSuffix(matchedRows, leftType));
                }

                assertQuery("SELECT x.ts, q.* FROM cz_trades x LT JOIN " + windowJoin)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .withPlan("SelectedRecord\n    Lt Join Fast\n" + joinInputsPlan)
                        .withBatchPlanContaining("Lt Join Sweep", "Window Join", "filter: false")
                        .withBatchPlanNotContaining("cz_prices")
                        .returns(replaceTimestampSuffix("""
                                ts\tsym\tk\tts1\tn
                                2024-01-01T09:00:00.000000Z\t\tnull\t\tnull
                                2024-01-01T09:01:00.000000Z\ta\t1\t2024-01-01T09:00:00.000000Z\t0
                                2024-01-01T09:02:00.000000Z\ta\t2\t2024-01-01T09:01:00.000000Z\t0
                                """, leftType));

                assertQuery("SELECT x.ts, q.* FROM cz_trades x SPLICE JOIN " + windowJoin)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlan("SelectedRecord\n    Splice Join\n" + joinInputsPlan)
                        .withBatchPlanContaining("Splice Join", "Window Join", "filter: false")
                        .withBatchPlanNotContaining("cz_prices")
                        .returns(replaceTimestampSuffix(matchedRows, leftType));
            }

            // A HORIZON JOIN peels a slave projection only through its cross index. Neither the splice
            // nor the regular WINDOW JOIN over a filtered master can serve the HORIZON JOIN.
            for (String condition : new String[]{"a.k < 0", "1 = 0", "a.ts2 IN '2024-01-06#workday'"}) {
                final String horizonJoin = "SELECT count() n FROM cz_trades t HORIZON JOIN " +
                        "((SELECT a.*, count() c FROM (cz_trades WHERE k > 0) a WINDOW JOIN cz_prices b ON (" + condition + ")" +
                        range + ") TIMESTAMP(ts)) q ON (t.sym = q.sym) LIST (0s) AS h";
                if (!isBatchEngine()) {
                    assertQuery(horizonJoin).fails(
                            horizonJoin.indexOf("HORIZON"),
                            "right-hand side of HORIZON JOIN can only be a table with an optional filter"
                    );
                } else {
                    // the batch engine joins the rows of any right-hand side
                    assertQuery(horizonJoin).noRandomAccess().expectSize().returns("n\n3\n");
                }
            }
        });
    }

    @Test
    public void testConstantFalseOrNullResidualAfterSymbolKeyMatchesNoRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cr_trades (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE cr_prices (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO cr_trades VALUES
                        ('a', '2024-01-01T09:00:00.000000Z'),
                        ('a', '2024-01-01T09:01:00.000000Z'),
                        ('b', '2024-01-01T09:02:00.000000Z')""");
            execute("""
                    INSERT INTO cr_prices VALUES
                        ('a', 1.0, '2024-01-01T08:59:30.000000Z'),
                        ('a', 2.0, '2024-01-01T09:00:30.000000Z'),
                        ('b', 3.0, '2024-01-01T09:01:30.000000Z')""");
            // Each residual left after the symbol key is false or NULL, so no price row matches a trade.
            final String[] residuals = {
                    "NULL", "NULL::BOOLEAN", "NOT true", "(NULL OR false)", "NULL AND p.price > 0", "1 IN (2, 3)",
                    "'a' = 'b'", "1 BETWEEN 2 AND 3", "CASE WHEN 1 = 1 THEN false ELSE true END", "coalesce(NULL, false)",
                    "NULL IS NOT NULL", "(p.price > 0 OR 1 = 0) AND 2 > 3"
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String residual : residuals) {
                    assertQuery("SELECT t.ts, count() c, sum(p.price) s FROM cr_trades t WINDOW JOIN cr_prices p " +
                            "ON (t.sym = p.sym AND " + residual + ") RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns("""
                                    ts\tc\ts
                                    2024-01-01T09:00:00.000000Z\t0\tnull
                                    2024-01-01T09:01:00.000000Z\t0\tnull
                                    2024-01-01T09:02:00.000000Z\t0\tnull
                                    """);
                }
            }
        });
    }

    @Test
    public void testConstantFalseWindowJoinOverPageFrameMasterSortedByTimestamp() throws Exception {
        // A WINDOW JOIN whose ON clause folds to false splices NULL aggregates onto its master and passes the
        // master's page frames on, so over a covering-index scan its rows arrive with page frames but without
        // random access. ORDER BY on its timestamp keeps the sort for SPLICE JOIN and the single-threaded
        // HORIZON JOIN unless a parallel filter above it, or the parallel HORIZON JOIN, reads those page frames
        // instead. A VIRTUAL projection, a LIMIT or a set operation offers no page frames, so a filter above
        // one runs serially and the sort stays. The sort is decided before the WHERE above it compiles, so a
        // WHERE that folds to a constant or a runtime constant counts as a reader of the page frames too.
        assertMemoryLeak(() -> {
            createSpliceOverWindowJoinTables();
            final String range = " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final String constantFalseOverCoveringIndex = "SELECT t.sym, avg(p.price) ap, t.ts FROM (SELECT ts, sym, price FROM ci WHERE sym = 'A') t " +
                    "WINDOW JOIN prices p ON (t.sym = p.sym AND 1 = 0)" + range + " ORDER BY t.ts";
            final String zCi = "(" + constantFalseOverCoveringIndex + ")";
            execute("CREATE TABLE z_ref AS (" + constantFalseOverCoveringIndex + ") TIMESTAMP(ts) PARTITION BY DAY");
            final String nullAggregateRows = spliceOfSymbolARows("null", "null", "null", false);

            // No reader of the page frames sits above the ORDER BY.
            final String[] sortedOperands = {
                    zCi,
                    // count() reports 0 for the empty window, so this splice offers no page frames
                    "(SELECT t.sym, count() c, avg(p.price) ap, t.ts FROM (SELECT ts, sym, price FROM ci WHERE sym = 'A') t " +
                            "WINDOW JOIN prices p ON (t.sym = p.sym AND 1 = 0)" + range + " ORDER BY t.ts)",
                    // a VIRTUAL projection hides the page frames from the filter above it
                    "(SELECT * FROM (SELECT sym, ap * 2 ap, ts FROM " + zCi + ") WHERE rnd_double() < 2)",
                    // so does a LIMIT, also one with an upper bound alone
                    "(SELECT * FROM (SELECT * FROM " + zCi + " LIMIT 10) WHERE rnd_double() < 2)",
                    "(SELECT * FROM (SELECT * FROM " + zCi + " LIMIT ,10) WHERE rnd_double() < 2)"
            };
            for (String operand : sortedOperands) {
                assertQuery(spliceOverOperand(operand))
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Splice Join", "Encode sort\n", "keys: [ts]", "CoveringIndex")
                        // Batch engine streams Window Join directly into Splice Join without a redundant timestamp Sort.
                        .withBatchPlanContaining("Splice Join", "Window Join", "Index Scan", "covering index: sym", "filter: false")
                        .withBatchPlanNotContaining("Sort", "prices")
                        .returns(nullAggregateRows);
            }
            assertSqlCursors(spliceOverOperand("z_ref"), spliceOverOperand(zCi));

            // The regular WINDOW JOIN over the same master offers no page frames.
            assertQuery(spliceOverOperand("(SELECT t.sym, avg(p.price) ap, t.ts FROM (SELECT ts, sym, price FROM ci WHERE sym = 'A') t " +
                    "WINDOW JOIN prices p ON (t.sym = p.sym)" + range + " ORDER BY t.ts)"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Splice Join", "Encode sort\n", "keys: [ts]", "CoveringIndex")
                    .withBatchPlanContaining("Splice Join", "Window Join", "Index Scan", "covering index: sym")
                    .withBatchPlanNotContaining("Sort")
                    .returns(spliceOfSymbolARows("2.0", "3.0", "3.0", false));

            // A set operation hides the page frames from the filter above it, and so does a LIMIT of the ORDER BY
            // model itself, which the sort takes as its top-K bound. Both leave the trades of 09:00:00 and 09:00:10.
            final String twoTradeRows = spliceOfSymbolARows("null", "null", "null", true);
            final String laterTradeExcluded = "(SELECT sym, ap, ts FROM z_ref WHERE ts = '2024-01-02T09:00:00.000000Z')";
            assertQuery(spliceOverOperand("(SELECT * FROM (" + zCi + " EXCEPT " + laterTradeExcluded + ") WHERE rnd_double() < 2)"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Except", "Encode sort\n", "keys: [ts]")
                    .withBatchPlanContaining("Splice Join", "Hash Anti Join", "Window Join", "Index Scan", "covering index: sym")
                    .withBatchPlanNotContaining("Sort")
                    .returns(twoTradeRows);
            assertSqlCursors(
                    spliceOverOperand("(SELECT * FROM ((SELECT sym, ap, ts FROM z_ref) EXCEPT " + laterTradeExcluded + ") WHERE rnd_double() < 2)"),
                    spliceOverOperand("(SELECT * FROM (" + zCi + " EXCEPT " + laterTradeExcluded + ") WHERE rnd_double() < 2)")
            );
            assertQuery(spliceOverOperand("(SELECT * FROM (" + constantFalseOverCoveringIndex + " LIMIT 2) WHERE rnd_double() < 2)"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Encode sort lo: 2 partiallySorted: true\n", "keys: [ts]")
                    .withBatchPlanContaining("Splice Join", "Limit", "limit: 2", "Window Join", "Index Scan", "covering index: sym")
                    .withBatchPlanNotContaining("Sort")
                    .returns(twoTradeRows);

            // Over a no-row-id master the splice reports neither random access nor its master's row ids.
            final String constantFalseOverNoRowIdMaster = "SELECT t.sym, avg(p.price) ap, t.ts FROM '*!*trades' t " +
                    "WINDOW JOIN prices p ON (t.sym = p.sym AND 1 = 0)" + range + " ORDER BY t.ts";
            execute("CREATE TABLE z_no_row_id_ref AS (" + constantFalseOverNoRowIdMaster + ") TIMESTAMP(ts) PARTITION BY DAY");
            final String noRowIdSplice = "SELECT * FROM (" + constantFalseOverNoRowIdMaster + ") w SPLICE JOIN quotes q";
            assertQuery(noRowIdSplice)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Splice Join", "Encode sort\n", "keys: [ts]")
                    .withBatchPlanContaining("Splice Join", "Window Join", "filter: false")
                    .withBatchPlanNotContaining("Sort", "prices")
                    .returns(queryResult("SELECT * FROM z_no_row_id_ref w SPLICE JOIN quotes q"));

            // A parallel filter above the ORDER BY reads the page frames and supplies the random access itself.
            final String filteredOperand = "(SELECT * FROM " + zCi + " WHERE rnd_double() < 2)";
            assertQuery(spliceOverOperand(filteredOperand))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Async Filter", "CoveringIndex")
                    .withPlanNotContaining("keys: [ts]")
                    .withBatchPlanContaining("Splice Join", "Filter", "Window Join", "Index Scan", "covering index: sym")
                    .withBatchPlanNotContaining("Sort")
                    .returns(nullAggregateRows);
            // With parallel filters off the filter runs serially over the sort.
            sqlExecutionContext.setParallelFilterEnabled(false);
            assertQuery(spliceOverOperand(filteredOperand))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Filter filter: rnd_double()<2", "Encode sort\n", "keys: [ts]")
                    .withPlanNotContaining("Async Filter")
                    .withBatchPlanContaining("Splice Join", "Filter", "filter: rnd_double() < 2", "Window Join", "Index Scan", "covering index: sym")
                    .withBatchPlanNotContaining("Sort")
                    .returns(nullAggregateRows);
            sqlExecutionContext.setParallelFilterEnabled(true);

            // The parallel HORIZON JOIN reads the page frames of its master, the single-threaded one reads the sort.
            final String oneSecond = oneSecondOffset();
            final String horizonRows = "offset\tsym\tc\tsap\tab\n" +
                    "0\tA\t3\tnull\t102.0\n" +
                    oneSecond + "\tA\t3\tnull\t103.0\n";
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            assertQuery(horizonOverMaster(zCi))
                    .noLeakCheck()
                    .sizeMayVary()
                    .withPlanContaining("Async Horizon Join", "CoveringIndex")
                    .withPlanNotContaining("keys: [ts]")
                    .withBatchPlanContaining("Horizon Join", "Window Join", "Index Scan", "covering index: sym", "keys: [offset, sym]")
                    .withBatchPlanNotContaining("keys: [ts]")
                    .returns(horizonRows);
            sqlExecutionContext.setParallelHorizonJoinEnabled(false);
            assertQuery(horizonOverMaster(zCi))
                    .noLeakCheck()
                    .sizeMayVary()
                    .withPlanContaining("Horizon Join", "Encode sort\n", "keys: [ts]")
                    .withPlanNotContaining("Async Horizon Join")
                    .withBatchPlanContaining("Horizon Join", "Window Join", "Index Scan", "covering index: sym", "keys: [offset, sym]")
                    .withBatchPlanNotContaining("keys: [ts]")
                    .returns(horizonRows);
            // approx_percentile() has no parallel form, so with parallel HORIZON JOIN off the join reads the sort.
            final String percentile = "SELECT h.offset, w.sym, count() c, sum(w.ap) sap, approx_percentile(q.bid, 0.5) pq FROM %s w " +
                    "HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h ORDER BY 1, 2";
            assertQuery(percentile.formatted(zCi))
                    .noLeakCheck()
                    .sizeMayVary()
                    .withPlanContaining("Horizon Join", "Encode sort\n", "keys: [ts]")
                    .withPlanNotContaining("Async Horizon Join")
                    .withBatchPlanContaining("Horizon Join", "Window Join", "Index Scan", "covering index: sym", "keys: [offset, sym]")
                    .withBatchPlanNotContaining("keys: [ts]")
                    .returns(queryResult(percentile.formatted("z_ref")));
        });
    }

    @Test
    public void testConstantFalseWindowJoinUnderFilteredVirtualProjectionSortedByTimestamp() throws Exception {
        // A WHERE on a column that a VIRTUAL projection computes stays on that projection and filters its rows,
        // which offer no page frames. So, with parallel filters on, the filter still runs serially and cannot read
        // the page frames that the constant-false WINDOW JOIN passes on from its covering-index master, and ORDER BY
        // keeps the sort that gives SPLICE JOIN random access.
        assertMemoryLeak(() -> {
            createSpliceOverWindowJoinTables();
            final String zCi = "(SELECT t.sym, avg(p.price) ap, t.ts FROM (SELECT ts, sym, price FROM ci WHERE sym = 'A') t " +
                    "WINDOW JOIN prices p ON (t.sym = p.sym AND 1 = 0) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW " +
                    "EXCLUDE PREVAILING ORDER BY t.ts)";
            // Twice the NULL average of an empty window is NULL, so the filter keeps every trade.
            assertQuery(spliceOverOperand("(SELECT * FROM (SELECT sym, ap * 2 ap, ts FROM " + zCi + ") WHERE ap IS NULL)"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining(
                            "Splice Join",
                            "Filter filter: ap is null\n" +
                                    "            VirtualRecord\n" +
                                    "              functions: [sym,ap*2,ts]\n" +
                                    "                Encode sort\n" +
                                    "                  keys: [ts]\n",
                            "CoveringIndex"
                    )
                    .withPlanNotContaining("Async Filter", "Async JIT Filter")
                    .withBatchPlanContaining("Splice Join", "Filter", "filter: ap * 2 IS NULL", "Window Join", "Index Scan", "covering index: sym")
                    .withBatchPlanNotContaining("Sort")
                    .returns(spliceOfSymbolARows("null", "null", "null", false));
        });
    }

    @Test
    public void testCountOnlyWindowJoin() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("select count() " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following" + (includePrevailing ? " include prevailing" : " exclude prevailing"))
                    .withPlan("Async Window Fast Join workers: 1\n" +
                            "  vectorized: true\n" +
                            "  symbol: sym=sym\n" +
                            "  window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "  window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: trades\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between 1m preceding and 1m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym",
                            "values: [count()]"
                    )
                    .noRandomAccess()
                    .returns("""
                            count
                            3
                            3
                            3
                            3
                            3
                            3
                            3
                            3
                            2
                            1
                            2
                            1
                            2
                            1
                            2
                            1
                            1
                            1
                            1
                            1
                            """);
        });
    }

    @Test
    public void testDistinctRemovesDuplicateRows() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE quotes (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO trades VALUES
                        ('2000-01-01T00:00:00.000000Z', 'A', 10.0),
                        ('2000-01-01T00:00:00.000000Z', 'A', 10.0),
                        ('2000-01-01T00:00:01.000000Z', 'B', 20.0)
                    """);
            execute("""
                    INSERT INTO quotes VALUES
                        ('2000-01-01T00:00:00.000000Z', 'A', 10.0),
                        ('2000-01-01T00:00:01.000000Z', 'B', 20.0)
                    """);
            final String windowJoin = " FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) " +
                    "RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING" + (includePrevailing ? " INCLUDE PREVAILING" : " EXCLUDE PREVAILING");
            final String expected = """
                    sym\ta
                    A\t10.0
                    B\t20.0
                    """;
            assertQuery("SELECT DISTINCT t.sym, avg(q.bid) a" + windowJoin + " ORDER BY t.sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT count() FROM (SELECT DISTINCT t.sym, avg(q.bid) a" + windowJoin + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            2
                            """);
        });
    }

    @Test
    public void testDynamicWindowBothBoundsDynamic() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p " +
                    " RANGE BETWEEN price::long seconds PRECEDING AND price::long seconds FOLLOWING " +
                    (includePrevailing ? " INCLUDE PREVAILING " : " EXCLUDE PREVAILING ") +
                    "ORDER BY t.ts;")
                    .noLeakCheck()
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between price::LONGs preceding and price::LONGs following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "values: [sum(price) AS window_price]"
                    )
                    .assertsPlan("Async Window Join workers: 1\n" +
                            "  vectorized: false\n" +
                            "  window lo: dynamic" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n") +
                            "  window hi: dynamic\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: trades\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: prices\n");
        });
    }

    @Test
    public void testDynamicWindowBothBoundsDynamicDataCorrectness() throws Exception {
        // Data correctness test where both lo and hi are dynamic column references,
        // varying independently per master row.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (lo_bound INT, hi_bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(lo_bound, hi_bound, ts) VALUES
                    (1, 1, '2023-01-01T09:00:00.000000Z'),
                    (0, 2, '2023-01-01T09:01:00.000000Z'),
                    (2, 0, '2023-01-01T09:02:00.000000Z'),
                    (3, 3, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:58:00.000000Z'),
                    (2.0, '2023-01-01T08:59:00.000000Z'),
                    (3.0, '2023-01-01T09:00:00.000000Z'),
                    (4.0, '2023-01-01T09:01:00.000000Z'),
                    (5.0, '2023-01-01T09:02:00.000000Z'),
                    (6.0, '2023-01-01T09:03:00.000000Z'),
                    (7.0, '2023-01-01T09:04:00.000000Z'),
                    (8.0, '2023-01-01T09:05:00.000000Z'),
                    (9.0, '2023-01-01T09:06:00.000000Z')
                    """);

            // Reference: lo = lo_bound minutes PRECEDING, hi = hi_bound minutes FOLLOWING
            printSql("""
                    SELECT m.ts, m.lo_bound, m.hi_bound, sum(s.val) AS agg
                    FROM master m
                    LEFT JOIN slave s
                    ON s.ts >= dateadd('m', -m.lo_bound, m.ts) AND s.ts <= dateadd('m', m.hi_bound, m.ts)
                    ORDER BY m.ts
                    """, sink);

            // Async General path
            assertQuery("""
                    SELECT m.ts, m.lo_bound, m.hi_bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN lo_bound minutes PRECEDING AND hi_bound minutes FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, m.lo_bound, m.hi_bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN lo_bound minutes PRECEDING AND hi_bound minutes FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowBothBoundsDynamicDataCorrectnessWithPrevailing() throws Exception {
        // Data correctness test where both lo and hi are dynamic column references
        // with INCLUDE PREVAILING. This exercises the aggregateDynamicWithPrevailing
        // reducer with the widest variation in window bounds.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (lo_bound INT, hi_bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(lo_bound, hi_bound, ts) VALUES
                    (1, 1, '2023-01-01T09:00:00.000000Z'),
                    (0, 2, '2023-01-01T09:01:00.000000Z'),
                    (2, 0, '2023-01-01T09:02:00.000000Z'),
                    (3, 3, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:58:00.000000Z'),
                    (2.0, '2023-01-01T08:59:00.000000Z'),
                    (3.0, '2023-01-01T09:00:00.000000Z'),
                    (4.0, '2023-01-01T09:01:00.000000Z'),
                    (5.0, '2023-01-01T09:02:00.000000Z'),
                    (6.0, '2023-01-01T09:03:00.000000Z'),
                    (7.0, '2023-01-01T09:04:00.000000Z'),
                    (8.0, '2023-01-01T09:05:00.000000Z'),
                    (9.0, '2023-01-01T09:06:00.000000Z')
                    """);

            // Reference: prevailing adds the latest slave row strictly before the window.
            printSql("""
                    SELECT ts, lo_bound, hi_bound, sum(val) AS agg FROM
                    (
                        SELECT * FROM (
                            SELECT m.ts, m.lo_bound, m.hi_bound, s.val
                            FROM master m
                            LEFT JOIN slave s
                            ON s.ts >= dateadd('m', -m.lo_bound, m.ts) AND s.ts <= dateadd('m', m.hi_bound, m.ts)
                        UNION
                            SELECT ts, lo_bound, hi_bound, val FROM (
                                SELECT m.ts, m.lo_bound, m.hi_bound, s.val, s.ts AS ts1
                                FROM master m
                                JOIN slave s ON s.ts <= dateadd('m', -m.lo_bound, m.ts)
                            ) LATEST ON ts1 PARTITION BY ts
                        ) ORDER BY ts
                    )
                    ORDER BY ts
                    """, sink);

            // Async General path
            assertQuery("""
                    SELECT m.ts, m.lo_bound, m.hi_bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN lo_bound minutes PRECEDING AND hi_bound minutes FOLLOWING
                    INCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, m.lo_bound, m.hi_bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN lo_bound minutes PRECEDING AND hi_bound minutes FOLLOWING
                    INCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowBoundColumnNotInSelect() throws Exception {
        // Verifies that the optimizer propagates dynamic bound columns as
        // top-down columns even when they aren't in the SELECT list.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(bound, ts) VALUES
                    (1, '2023-01-01T09:00:00.000000Z'),
                    (0, '2023-01-01T09:01:00.000000Z'),
                    (3, '2023-01-01T09:02:00.000000Z'),
                    (1, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:58:00.000000Z'),
                    (2.0, '2023-01-01T08:59:00.000000Z'),
                    (3.0, '2023-01-01T08:59:30.000000Z'),
                    (4.0, '2023-01-01T09:00:00.000000Z'),
                    (5.0, '2023-01-01T09:00:30.000000Z'),
                    (6.0, '2023-01-01T09:01:00.000000Z'),
                    (7.0, '2023-01-01T09:01:30.000000Z'),
                    (8.0, '2023-01-01T09:02:00.000000Z'),
                    (9.0, '2023-01-01T09:02:30.000000Z'),
                    (10.0, '2023-01-01T09:03:00.000000Z')
                    """);

            // Reference query: bound column NOT in SELECT
            printSql("""
                    SELECT m.ts, sum(s.val) AS agg
                    FROM master m
                    LEFT JOIN slave s
                    ON s.ts >= dateadd('m', -m.bound, m.ts) AND s.ts <= m.ts
                    ORDER BY m.ts
                    """, sink);

            // Async General path
            assertQuery("""
                    SELECT m.ts, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND 0 seconds FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND 0 seconds FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowBoundColumnNotInSelectWithPrevailing() throws Exception {
        // Same as testDynamicWindowBoundColumnNotInSelect but with INCLUDE PREVAILING.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(bound, ts) VALUES
                    (1, '2023-01-01T09:00:00.000000Z'),
                    (0, '2023-01-01T09:01:00.000000Z'),
                    (3, '2023-01-01T09:02:00.000000Z'),
                    (1, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:58:00.000000Z'),
                    (2.0, '2023-01-01T08:59:00.000000Z'),
                    (3.0, '2023-01-01T08:59:30.000000Z'),
                    (4.0, '2023-01-01T09:00:00.000000Z'),
                    (5.0, '2023-01-01T09:00:30.000000Z'),
                    (6.0, '2023-01-01T09:01:00.000000Z'),
                    (7.0, '2023-01-01T09:01:30.000000Z'),
                    (8.0, '2023-01-01T09:02:00.000000Z'),
                    (9.0, '2023-01-01T09:02:30.000000Z'),
                    (10.0, '2023-01-01T09:03:00.000000Z')
                    """);

            // Reference query with prevailing
            printSql("""
                    SELECT ts, sum(val) AS agg FROM
                    (
                        SELECT * FROM (
                            SELECT m.ts, s.val
                            FROM master m
                            LEFT JOIN slave s
                            ON s.ts >= dateadd('m', -m.bound, m.ts) AND s.ts <= m.ts
                        UNION
                            SELECT ts, val FROM (
                                SELECT m.ts, s.val, s.ts AS ts1
                                FROM master m
                                JOIN slave s ON s.ts <= dateadd('m', -m.bound, m.ts)
                            ) LATEST ON ts1 PARTITION BY ts
                        ) ORDER BY ts
                    )
                    ORDER BY ts
                    """, sink);

            // Async General path
            assertQuery("""
                    SELECT m.ts, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND 0 seconds FOLLOWING
                    INCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND 0 seconds FOLLOWING
                    INCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowBoundFallsBackFromFastPath() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            // With symbol ON key but dynamic bound, should use General path not Fast path.
            assertQuery("SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p " +
                    "ON (t.sym = p.sym) " +
                    " RANGE BETWEEN price::long seconds PRECEDING AND 1 minute FOLLOWING " +
                    (includePrevailing ? " INCLUDE PREVAILING " : " EXCLUDE PREVAILING ") +
                    "ORDER BY t.ts, t.sym;")
                    .noLeakCheck()
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "range: between price::LONGs preceding and 1m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym",
                            "values: [sum(price) AS window_price]"
                    )
                    .assertsPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Join workers: 1\n" +
                            "      vectorized: false\n" +
                            "      join filter: t.sym=p.sym\n" +
                            "      window lo: dynamic" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n") +
                            "      window hi: 60000000 following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n");
        });
    }

    @Test
    public void testDynamicWindowBoundOnSymbolKeyDataCorrectness() throws Exception {
        // Data correctness test for dynamic bound with ON key equality.
        // The fast path is bypassed and the sym equality becomes a join filter.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (sym SYMBOL, bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (sym SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(sym, bound, ts) VALUES
                    ('A', 1, '2023-01-01T09:00:00.000000Z'),
                    ('B', 2, '2023-01-01T09:01:00.000000Z'),
                    ('A', 0, '2023-01-01T09:02:00.000000Z'),
                    ('B', 1, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(sym, val, ts) VALUES
                    ('A', 1.0, '2023-01-01T08:59:00.000000Z'),
                    ('B', 2.0, '2023-01-01T08:59:00.000000Z'),
                    ('A', 3.0, '2023-01-01T09:00:00.000000Z'),
                    ('B', 4.0, '2023-01-01T09:00:00.000000Z'),
                    ('A', 5.0, '2023-01-01T09:01:00.000000Z'),
                    ('B', 6.0, '2023-01-01T09:01:00.000000Z'),
                    ('A', 7.0, '2023-01-01T09:02:00.000000Z'),
                    ('B', 8.0, '2023-01-01T09:02:00.000000Z'),
                    ('A', 9.0, '2023-01-01T09:03:00.000000Z'),
                    ('B', 10.0, '2023-01-01T09:03:00.000000Z')
                    """);

            // Reference: sym equality + dynamic lo bound
            printSql("""
                    SELECT m.ts, m.sym, m.bound, sum(s.val) AS agg
                    FROM master m
                    LEFT JOIN slave s
                    ON m.sym = s.sym AND s.ts >= dateadd('m', -m.bound, m.ts) AND s.ts <= m.ts
                    ORDER BY m.ts
                    """, sink);

            // Async General path (ON key + dynamic bound)
            assertQuery("""
                    SELECT m.ts, m.sym, m.bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    ON (m.sym = s.sym)
                    RANGE BETWEEN bound minutes PRECEDING AND CURRENT ROW
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, m.sym, m.bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    ON (m.sym = s.sym)
                    RANGE BETWEEN bound minutes PRECEDING AND CURRENT ROW
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowBoundOnSymbolKeyWithPrevailing() throws Exception {
        // Data correctness test for dynamic bound with ON key equality and
        // INCLUDE PREVAILING. This exercises the aggregateDynamicWithPrevailingJoinFiltered
        // reducer which does backward scan through slaveRowIds with filter checks,
        // then falls back to findPrevailingForMasterRow.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (sym SYMBOL, bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (sym SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(sym, bound, ts) VALUES
                    ('A', 1, '2023-01-01T09:00:00.000000Z'),
                    ('B', 2, '2023-01-01T09:01:00.000000Z'),
                    ('A', 0, '2023-01-01T09:02:00.000000Z'),
                    ('B', 1, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(sym, val, ts) VALUES
                    ('A', 1.0, '2023-01-01T08:59:00.000000Z'),
                    ('B', 2.0, '2023-01-01T08:59:00.000000Z'),
                    ('A', 3.0, '2023-01-01T09:00:00.000000Z'),
                    ('B', 4.0, '2023-01-01T09:00:00.000000Z'),
                    ('A', 5.0, '2023-01-01T09:01:00.000000Z'),
                    ('B', 6.0, '2023-01-01T09:01:00.000000Z'),
                    ('A', 7.0, '2023-01-01T09:02:00.000000Z'),
                    ('B', 8.0, '2023-01-01T09:02:00.000000Z'),
                    ('A', 9.0, '2023-01-01T09:03:00.000000Z'),
                    ('B', 10.0, '2023-01-01T09:03:00.000000Z')
                    """);

            // Reference: sym equality + dynamic lo bound + prevailing
            printSql("""
                    SELECT ts, sym, bound, sum(val) AS agg FROM
                    (
                        SELECT * FROM (
                            SELECT m.ts, m.sym, m.bound, s.val
                            FROM master m
                            LEFT JOIN slave s
                            ON m.sym = s.sym AND s.ts >= dateadd('m', -m.bound, m.ts) AND s.ts <= m.ts
                        UNION
                            SELECT ts, sym, bound, val FROM (
                                SELECT m.ts, m.sym, m.bound, s.val, s.ts AS ts1
                                FROM master m
                                JOIN slave s ON m.sym = s.sym AND s.ts <= dateadd('m', -m.bound, m.ts)
                            ) LATEST ON ts1 PARTITION BY ts
                        ) ORDER BY ts
                    )
                    ORDER BY ts
                    """, sink);

            // Async General path (ON key + dynamic bound + prevailing)
            assertQuery("""
                    SELECT m.ts, m.sym, m.bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    ON (m.sym = s.sym)
                    RANGE BETWEEN bound minutes PRECEDING AND CURRENT ROW
                    INCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, m.sym, m.bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    ON (m.sym = s.sym)
                    RANGE BETWEEN bound minutes PRECEDING AND CURRENT ROW
                    INCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowBoundWithTimeUnit() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            // Dynamic bound with time unit in the plan.
            assertQuery("SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p " +
                    " RANGE BETWEEN t.price::long minutes PRECEDING AND 1 minute FOLLOWING " +
                    (includePrevailing ? " INCLUDE PREVAILING " : " EXCLUDE PREVAILING ") +
                    "ORDER BY t.ts;")
                    .noLeakCheck()
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between price::LONGm preceding and 1m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "values: [sum(price) AS window_price]"
                    )
                    .assertsPlan("Async Window Join workers: 1\n" +
                            "  vectorized: false\n" +
                            "  window lo: dynamic" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n") +
                            "  window hi: 60000000 following\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: trades\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: prices\n");
        });
    }

    @Test
    public void testDynamicWindowBoundWithoutTimeUnit() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            // Dynamic bound without time unit (raw microseconds).
            assertQuery("SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p " +
                    " RANGE BETWEEN t.price::long PRECEDING AND 60_000_000 FOLLOWING " +
                    (includePrevailing ? " INCLUDE PREVAILING " : " EXCLUDE PREVAILING ") +
                    "ORDER BY t.ts;")
                    .noLeakCheck()
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between price::LONG preceding and 60000000 following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "values: [sum(price) AS window_price]"
                    )
                    .assertsPlan("Async Window Join workers: 1\n" +
                            "  vectorized: false\n" +
                            "  window lo: dynamic" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n") +
                            "  window hi: 60000000 following\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: trades\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: prices\n");
        });
    }

    @Test
    public void testDynamicWindowCoalesceBound() throws Exception {
        // Tests that coalesce (paramCount >= 3) works as a dynamic bound,
        // exercising the args-based tree walking in TemporalJoinBinder.
        // The master table prefix inside a nested expression within coalesce
        // must be stripped for the bound function to compile correctly.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(bound, ts) VALUES
                    (1, '2023-01-01T09:00:00.000000Z'),
                    (NULL, '2023-01-01T09:01:00.000000Z'),
                    (3, '2023-01-01T09:02:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:58:00.000000Z'),
                    (2.0, '2023-01-01T08:59:00.000000Z'),
                    (3.0, '2023-01-01T09:00:00.000000Z'),
                    (4.0, '2023-01-01T09:01:00.000000Z'),
                    (5.0, '2023-01-01T09:02:00.000000Z'),
                    (6.0, '2023-01-01T09:03:00.000000Z'),
                    (7.0, '2023-01-01T09:04:00.000000Z')
                    """);

            // Reference query: lo = coalesce(m.bound, 0, 0) minutes.
            // When bound is NULL, coalesce returns 0 (CURRENT ROW equivalent).
            // When bound is 1 or 3, the window extends that many minutes back.
            printSql("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    LEFT JOIN slave s
                    ON s.ts >= dateadd('m', -coalesce(m.bound, 0, 0), m.ts) AND s.ts <= m.ts
                    ORDER BY m.ts
                    """, sink);

            // Async General path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN coalesce(m.bound, 0, 0) minutes PRECEDING AND CURRENT ROW
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 3) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN coalesce(m.bound, 0, 0) minutes PRECEDING AND CURRENT ROW
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowConstantLoAndDynamicHi() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p " +
                    " RANGE BETWEEN 1 minute PRECEDING AND t.price::long seconds FOLLOWING " +
                    (includePrevailing ? " INCLUDE PREVAILING " : " EXCLUDE PREVAILING ") +
                    "ORDER BY t.ts;")
                    .noLeakCheck()
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between 1m preceding and price::LONGs following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "values: [sum(price) AS window_price]"
                    )
                    .assertsPlan("Async Window Join workers: 1\n" +
                            "  vectorized: false\n" +
                            "  window lo: 60000000 preceding" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n") +
                            "  window hi: dynamic\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: trades\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: prices\n");
        });
    }

    @Test
    public void testDynamicWindowDynamicLoAndConstantHi() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p " +
                    " RANGE BETWEEN price::long seconds PRECEDING AND 1 minute FOLLOWING " +
                    (includePrevailing ? " INCLUDE PREVAILING " : " EXCLUDE PREVAILING ") +
                    "ORDER BY t.ts;")
                    .noLeakCheck()
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between price::LONGs preceding and 1m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "values: [sum(price) AS window_price]"
                    )
                    .assertsPlan("Async Window Join workers: 1\n" +
                            "  vectorized: false\n" +
                            "  window lo: dynamic" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n") +
                            "  window hi: 60000000 following\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: trades\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: prices\n");
        });
    }

    @Test
    public void testDynamicWindowExpressionBound() throws Exception {
        // Tests that computed expressions (not bare columns) work as dynamic
        // bounds, exercising the expression tree walking in
        // TemporalJoinBinder for both lo and hi.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (lo_bound INT, hi_bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(lo_bound, hi_bound, ts) VALUES
                    (0, 0, '2023-01-01T09:00:00.000000Z'),
                    (1, 0, '2023-01-01T09:01:00.000000Z'),
                    (0, 1, '2023-01-01T09:02:00.000000Z'),
                    (2, 1, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:58:00.000000Z'),
                    (2.0, '2023-01-01T08:59:00.000000Z'),
                    (3.0, '2023-01-01T09:00:00.000000Z'),
                    (4.0, '2023-01-01T09:01:00.000000Z'),
                    (5.0, '2023-01-01T09:02:00.000000Z'),
                    (6.0, '2023-01-01T09:03:00.000000Z'),
                    (7.0, '2023-01-01T09:04:00.000000Z')
                    """);

            // Reference query: lo = (lo_bound + 1) minutes, hi = (hi_bound * 2) minutes.
            printSql("""
                    SELECT m.ts, m.lo_bound, m.hi_bound, sum(s.val) AS agg
                    FROM master m
                    LEFT JOIN slave s
                    ON s.ts >= dateadd('m', -(m.lo_bound + 1), m.ts) AND s.ts <= dateadd('m', m.hi_bound * 2, m.ts)
                    ORDER BY m.ts
                    """, sink);

            // Async General path: the INT expressions are evaluated at INT width and accepted.
            assertQuery("""
                    SELECT m.ts, m.lo_bound, m.hi_bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN (lo_bound + 1) minutes PRECEDING AND (hi_bound * 2) minutes FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, m.lo_bound, m.hi_bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN (lo_bound + 1) minutes PRECEDING AND (hi_bound * 2) minutes FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowFailsOnInvalidFunctionInHiBound() throws Exception {
        // Verifies that a broken hi bound expression (unknown function, no column refs)
        // propagates the parse error instead of silently treating the bound as dynamic.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("SELECT t.ts, sum(p.price) AS agg " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p " +
                    " RANGE BETWEEN 1 minute PRECEDING AND nonexistent_func(1) seconds FOLLOWING;")
                    .noLeakCheck()
                    .fails(106, "unknown function name");
        });
    }

    @Test
    public void testDynamicWindowFailsOnInvalidFunctionInLoBound() throws Exception {
        // Verifies that a broken lo bound expression (unknown function, no column refs)
        // propagates the parse error instead of silently treating the bound as dynamic.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("SELECT t.ts, sum(p.price) AS agg " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p " +
                    " RANGE BETWEEN nonexistent_func(1) seconds PRECEDING AND 1 minute FOLLOWING;")
                    .noLeakCheck()
                    .fails(83, "unknown function name");
        });
    }

    @Test
    public void testDynamicWindowFailsOnNonIntegerBound() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p " +
                    " RANGE BETWEEN 'invalid' PRECEDING AND 1 minute FOLLOWING;")
                    .noLeakCheck()
                    .fails(108, "integer expression expected");
        });
    }

    @Test
    public void testDynamicWindowFailsOnSlaveColumnInBound() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p " +
                    "ON (t.sym = p.sym) " +
                    " RANGE BETWEEN p.price::long PRECEDING AND 1 minute FOLLOWING;")
                    .noLeakCheck()
                    .fails(127, "RANGE BETWEEN expression must not reference right table columns");
        });
    }

    @Test
    public void testDynamicWindowFailsOnSlaveColumnInCoalesceBound() throws Exception {
        // Tests that a slave column reference nested inside coalesce (paramCount >= 3)
        // is properly rejected by TemporalJoinBinder.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p " +
                    "ON (t.sym = p.sym) " +
                    " RANGE BETWEEN coalesce(p.price::long, 0, 0) PRECEDING AND 1 minute FOLLOWING;")
                    .noLeakCheck()
                    .fails(136, "RANGE BETWEEN expression must not reference right table columns");
        });
    }

    @Test
    public void testDynamicWindowHiBound() throws Exception {
        // Tests data correctness with a static lo bound and a dynamic hi bound.
        // The hi bound varies per master row, widening or narrowing the window end.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(bound, ts) VALUES
                    (0, '2023-01-01T09:00:00.000000Z'),
                    (1, '2023-01-01T09:01:00.000000Z'),
                    (0, '2023-01-01T09:02:00.000000Z'),
                    (2, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:58:00.000000Z'),
                    (2.0, '2023-01-01T08:59:00.000000Z'),
                    (3.0, '2023-01-01T09:00:00.000000Z'),
                    (4.0, '2023-01-01T09:01:00.000000Z'),
                    (5.0, '2023-01-01T09:02:00.000000Z'),
                    (6.0, '2023-01-01T09:03:00.000000Z'),
                    (7.0, '2023-01-01T09:04:00.000000Z')
                    """);

            // Reference query: static 1 minute preceding, dynamic hi following.
            printSql("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    LEFT JOIN slave s
                    ON s.ts >= dateadd('m', -1, m.ts) AND s.ts <= dateadd('m', m.bound, m.ts)
                    ORDER BY m.ts
                    """, sink);

            // Async General path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN 1 minute PRECEDING AND bound minutes FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN 1 minute PRECEDING AND bound minutes FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowHiBoundWithPrevailing() throws Exception {
        // Same scenario as testDynamicWindowHiBound but with INCLUDE PREVAILING.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(bound, ts) VALUES
                    (0, '2023-01-01T09:00:00.000000Z'),
                    (1, '2023-01-01T09:01:00.000000Z'),
                    (0, '2023-01-01T09:02:00.000000Z'),
                    (2, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:58:00.000000Z'),
                    (2.0, '2023-01-01T08:59:00.000000Z'),
                    (3.0, '2023-01-01T09:00:00.000000Z'),
                    (4.0, '2023-01-01T09:01:00.000000Z'),
                    (5.0, '2023-01-01T09:02:00.000000Z'),
                    (6.0, '2023-01-01T09:03:00.000000Z'),
                    (7.0, '2023-01-01T09:04:00.000000Z')
                    """);

            // Reference query with LEFT JOIN + UNION for prevailing.
            printSql("""
                    SELECT ts, bound, sum(val) AS agg FROM
                    (
                        SELECT * FROM (
                            SELECT m.ts, m.bound, s.val
                            FROM master m
                            LEFT JOIN slave s
                            ON s.ts >= dateadd('m', -1, m.ts) AND s.ts <= dateadd('m', m.bound, m.ts)
                        UNION
                            SELECT ts, bound, val FROM (
                                SELECT m.ts, m.bound, s.val, s.ts AS ts1
                                FROM master m
                                JOIN slave s ON s.ts <= dateadd('m', -1, m.ts)
                            ) LATEST ON ts1 PARTITION BY ts
                        ) ORDER BY ts
                    )
                    ORDER BY ts
                    """, sink);

            // Async General path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN 1 minute PRECEDING AND bound minutes FOLLOWING
                    INCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN 1 minute PRECEDING AND bound minutes FOLLOWING
                    INCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowMasterFilter() throws Exception {
        // Exercises the FILTER_AND_AGGREGATE_DYNAMIC reducer which handles
        // a master WHERE clause combined with dynamic window bounds.
        // The WHERE must be on a non-timestamp column to create a real masterFilter
        // (timestamp conditions get pushed down as page frame interval restrictions).
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(bound, ts) VALUES
                    (1, '2023-01-01T09:00:00.000000Z'),
                    (2, '2023-01-01T09:01:00.000000Z'),
                    (1, '2023-01-01T09:02:00.000000Z'),
                    (3, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:58:00.000000Z'),
                    (2.0, '2023-01-01T08:59:00.000000Z'),
                    (3.0, '2023-01-01T09:00:00.000000Z'),
                    (4.0, '2023-01-01T09:01:00.000000Z'),
                    (5.0, '2023-01-01T09:02:00.000000Z'),
                    (6.0, '2023-01-01T09:03:00.000000Z')
                    """);

            // Reference: non-timestamp master filter + dynamic lo bound.
            // m.bound > 1 selects rows at 09:01 (bound=2) and 09:03 (bound=3).
            printSql("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    LEFT JOIN slave s
                    ON s.ts >= dateadd('m', -m.bound, m.ts) AND s.ts <= m.ts
                    WHERE m.bound > 1
                    ORDER BY m.ts
                    """, sink);

            // Async General path (master filter + dynamic bound).
            // No ST path here: LIMIT on master prevents the WHERE from becoming
            // a masterFilter in the reducer, so the ST path is not useful for
            // exercising FILTER_AND_AGGREGATE_DYNAMIC.
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND CURRENT ROW
                    EXCLUDE PREVAILING
                    WHERE m.bound > 1
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowMixedNullBounds() throws Exception {
        // Tests that when both lo and hi are dynamic with different NULL patterns,
        // a NULL in either bound causes the entire row to be skipped (NULL aggregate).
        // Row 1: NULL lo / non-NULL hi -> NULL agg
        // Row 2: non-NULL lo / NULL hi -> NULL agg
        // Row 3: non-NULL lo / non-NULL hi -> computed agg
        // Row 4: NULL lo / NULL hi -> NULL agg
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (lo_bound INT, hi_bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(lo_bound, hi_bound, ts) VALUES
                    (NULL, 1, '2023-01-01T09:00:00.000000Z'),
                    (1, NULL, '2023-01-01T09:01:00.000000Z'),
                    (1, 1, '2023-01-01T09:02:00.000000Z'),
                    (NULL, NULL, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:59:00.000000Z'),
                    (2.0, '2023-01-01T09:00:00.000000Z'),
                    (3.0, '2023-01-01T09:01:00.000000Z'),
                    (4.0, '2023-01-01T09:02:00.000000Z'),
                    (5.0, '2023-01-01T09:03:00.000000Z')
                    """);

            // Reference: NULL in either bound -> dateadd returns NULL -> ON fails -> NULL agg
            // Only row 3 (lo_bound=1, hi_bound=1) produces a result: [09:01, 09:03] -> 3+4+5=12
            printSql("""
                    SELECT m.ts, m.lo_bound, m.hi_bound, sum(s.val) AS agg
                    FROM master m
                    LEFT JOIN slave s
                    ON s.ts >= dateadd('m', -m.lo_bound, m.ts) AND s.ts <= dateadd('m', m.hi_bound, m.ts)
                    ORDER BY m.ts
                    """, sink);

            // Async General path
            assertQuery("""
                    SELECT m.ts, m.lo_bound, m.hi_bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN lo_bound minutes PRECEDING AND hi_bound minutes FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, m.lo_bound, m.hi_bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN lo_bound minutes PRECEDING AND hi_bound minutes FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowNegativeBound() throws Exception {
        // Tests that negative dynamic bound values are clamped to 0 by
        // computeEffectiveBound, making the window start/end equal to the
        // master timestamp (equivalent to CURRENT ROW).
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(bound, ts) VALUES
                    (1, '2023-01-01T09:00:00.000000Z'),
                    (-5, '2023-01-01T09:01:00.000000Z'),
                    (2, '2023-01-01T09:02:00.000000Z'),
                    (-1, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:59:00.000000Z'),
                    (2.0, '2023-01-01T09:00:00.000000Z'),
                    (3.0, '2023-01-01T09:01:00.000000Z'),
                    (4.0, '2023-01-01T09:02:00.000000Z'),
                    (5.0, '2023-01-01T09:03:00.000000Z')
                    """);

            // Reference query: negative bounds clamp to 0, so use greatest(m.bound, 0).
            printSql("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    LEFT JOIN slave s
                    ON s.ts >= dateadd('m', -greatest(m.bound, 0), m.ts) AND s.ts <= m.ts
                    ORDER BY m.ts
                    """, sink);

            // Async General path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND 0 seconds FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND 0 seconds FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowNonMonotonicLoBound() throws Exception {
        // Tests that dynamic lo bound works correctly when the window start
        // jumps backwards in time between master rows, exercising the bookmark
        // logic in WindowJoinTimeFrameHelper.
        //
        // Master rows:
        //   ts=09:00, bound=1 → window [08:59, 09:00]
        //   ts=09:01, bound=0 → window [09:01, 09:01] (narrow)
        //   ts=09:02, bound=3 → window [08:59, 09:02] (jumps BACK past row 0)
        //   ts=09:03, bound=1 → window [09:02, 09:03]
        //
        // The key scenario: row 2's window starts at 08:59, which is earlier
        // than row 1's window start (09:01). The bookmark from row 1 should not
        // cause row 2 to miss slave data before 09:01.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(bound, ts) VALUES
                    (1, '2023-01-01T09:00:00.000000Z'),
                    (0, '2023-01-01T09:01:00.000000Z'),
                    (3, '2023-01-01T09:02:00.000000Z'),
                    (1, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:58:00.000000Z'),
                    (2.0, '2023-01-01T08:59:00.000000Z'),
                    (3.0, '2023-01-01T08:59:30.000000Z'),
                    (4.0, '2023-01-01T09:00:00.000000Z'),
                    (5.0, '2023-01-01T09:00:30.000000Z'),
                    (6.0, '2023-01-01T09:01:00.000000Z'),
                    (7.0, '2023-01-01T09:01:30.000000Z'),
                    (8.0, '2023-01-01T09:02:00.000000Z'),
                    (9.0, '2023-01-01T09:02:30.000000Z'),
                    (10.0, '2023-01-01T09:03:00.000000Z')
                    """);

            // Reference query with LEFT JOIN (exclude prevailing)
            printSql("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    LEFT JOIN slave s
                    ON s.ts >= dateadd('m', -m.bound, m.ts) AND s.ts <= m.ts
                    ORDER BY m.ts
                    """, sink);

            // Async General path (no ON key, dynamic bound)
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND 0 seconds FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path (LIMIT on master forces non-async)
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND 0 seconds FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowNonMonotonicLoBoundWithPrevailing() throws Exception {
        // Same scenario as testDynamicWindowNonMonotonicLoBound but with
        // INCLUDE PREVAILING to exercise findRowLoWithPrevailing bookmark logic.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(bound, ts) VALUES
                    (1, '2023-01-01T09:00:00.000000Z'),
                    (0, '2023-01-01T09:01:00.000000Z'),
                    (3, '2023-01-01T09:02:00.000000Z'),
                    (1, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:58:00.000000Z'),
                    (2.0, '2023-01-01T08:59:00.000000Z'),
                    (3.0, '2023-01-01T08:59:30.000000Z'),
                    (4.0, '2023-01-01T09:00:00.000000Z'),
                    (5.0, '2023-01-01T09:00:30.000000Z'),
                    (6.0, '2023-01-01T09:01:00.000000Z'),
                    (7.0, '2023-01-01T09:01:30.000000Z'),
                    (8.0, '2023-01-01T09:02:00.000000Z'),
                    (9.0, '2023-01-01T09:02:30.000000Z'),
                    (10.0, '2023-01-01T09:03:00.000000Z')
                    """);

            // Reference query with LEFT JOIN + UNION for prevailing.
            // Prevailing uses ASOF semantics: last slave row with ts <= window lo.
            printSql("""
                    SELECT ts, bound, sum(val) AS agg FROM
                    (
                        SELECT * FROM (
                            SELECT m.ts, m.bound, s.val
                            FROM master m
                            LEFT JOIN slave s
                            ON s.ts >= dateadd('m', -m.bound, m.ts) AND s.ts <= m.ts
                        UNION
                            SELECT ts, bound, val FROM (
                                SELECT m.ts, m.bound, s.val, s.ts AS ts1
                                FROM master m
                                JOIN slave s ON s.ts <= dateadd('m', -m.bound, m.ts)
                            ) LATEST ON ts1 PARTITION BY ts
                        ) ORDER BY ts
                    )
                    ORDER BY ts
                    """, sink);

            // Async General path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND 0 seconds FOLLOWING
                    INCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND 0 seconds FOLLOWING
                    INCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowNullBound() throws Exception {
        // Tests that rows with NULL dynamic bounds produce NULL aggregates.
        // When computeEffectiveBound receives NULL, it returns Long.MIN_VALUE,
        // and the row skips aggregation (empty/NULL result).
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(bound, ts) VALUES
                    (1, '2023-01-01T09:00:00.000000Z'),
                    (NULL, '2023-01-01T09:01:00.000000Z'),
                    (2, '2023-01-01T09:02:00.000000Z'),
                    (NULL, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:58:00.000000Z'),
                    (2.0, '2023-01-01T08:59:00.000000Z'),
                    (3.0, '2023-01-01T09:00:00.000000Z'),
                    (4.0, '2023-01-01T09:01:00.000000Z'),
                    (5.0, '2023-01-01T09:02:00.000000Z')
                    """);

            // Reference query with LEFT JOIN.
            // When m.bound is NULL, dateadd returns NULL, ON condition fails,
            // and sum(s.val) is NULL for that row.
            printSql("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    LEFT JOIN slave s
                    ON s.ts >= dateadd('m', -m.bound, m.ts) AND s.ts <= m.ts
                    ORDER BY m.ts
                    """, sink);

            // Async General path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND 0 seconds FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path (LIMIT on master forces non-async)
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND 0 seconds FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowNullBoundWithPrevailing() throws Exception {
        // Same scenario as testDynamicWindowNullBound but with INCLUDE PREVAILING.
        // NULL bound rows should still produce NULL aggregates.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(bound, ts) VALUES
                    (1, '2023-01-01T09:00:00.000000Z'),
                    (NULL, '2023-01-01T09:01:00.000000Z'),
                    (2, '2023-01-01T09:02:00.000000Z'),
                    (NULL, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:58:00.000000Z'),
                    (2.0, '2023-01-01T08:59:00.000000Z'),
                    (3.0, '2023-01-01T09:00:00.000000Z'),
                    (4.0, '2023-01-01T09:01:00.000000Z'),
                    (5.0, '2023-01-01T09:02:00.000000Z')
                    """);

            // Reference query with LEFT JOIN + UNION for prevailing.
            printSql("""
                    SELECT ts, bound, sum(val) AS agg FROM
                    (
                        SELECT * FROM (
                            SELECT m.ts, m.bound, s.val
                            FROM master m
                            LEFT JOIN slave s
                            ON s.ts >= dateadd('m', -m.bound, m.ts) AND s.ts <= m.ts
                        UNION
                            SELECT ts, bound, val FROM (
                                SELECT m.ts, m.bound, s.val, s.ts AS ts1
                                FROM master m
                                JOIN slave s ON s.ts <= dateadd('m', -m.bound, m.ts)
                            ) LATEST ON ts1 PARTITION BY ts
                        ) ORDER BY ts
                    )
                    ORDER BY ts
                    """, sink);

            // Async General path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND 0 seconds FOLLOWING
                    INCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound minutes PRECEDING AND 0 seconds FOLLOWING
                    INCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowNullHiBound() throws Exception {
        // Tests that rows with a NULL dynamic hi bound produce NULL aggregates,
        // mirroring testDynamicWindowNullBound which only tests NULL lo bounds.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO master(bound, ts) VALUES
                    (1, '2023-01-01T09:00:00.000000Z'),
                    (NULL, '2023-01-01T09:01:00.000000Z'),
                    (2, '2023-01-01T09:02:00.000000Z'),
                    (NULL, '2023-01-01T09:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:59:00.000000Z'),
                    (2.0, '2023-01-01T09:00:00.000000Z'),
                    (3.0, '2023-01-01T09:01:00.000000Z'),
                    (4.0, '2023-01-01T09:02:00.000000Z'),
                    (5.0, '2023-01-01T09:03:00.000000Z')
                    """);

            // Reference query: when m.bound is NULL, dateadd returns NULL,
            // ON condition fails, and sum(s.val) is NULL for that row.
            printSql("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    LEFT JOIN slave s
                    ON s.ts >= m.ts AND s.ts <= dateadd('m', m.bound, m.ts)
                    ORDER BY m.ts
                    """, sink);

            // Async General path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN 0 seconds PRECEDING AND bound minutes FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());

            // ST path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 4) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN 0 seconds PRECEDING AND bound minutes FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(sink.toString());
        });
    }

    @Test
    public void testDynamicWindowOverflowHiBound() throws Exception {
        // Tests that a dynamic hi bound large enough to overflow driver.from()
        // (point A) and addSaturating (point B) produces a window that extends
        // to the end of the slave table rather than wrapping to a bogus value.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (bound LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            // 9_223_372_036_855 seconds overflows MicrosTimestampDriver.fromSeconds
            // (9_223_372_036_855 * 1_000_000 > Long.MAX_VALUE).
            execute("""
                    INSERT INTO master(bound, ts) VALUES
                    (1, '2023-01-01T09:00:00.000000Z'),
                    (9_223_372_036_855, '2023-01-01T09:01:00.000000Z'),
                    (0, '2023-01-01T09:02:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:59:00.000000Z'),
                    (2.0, '2023-01-01T09:00:00.000000Z'),
                    (3.0, '2023-01-01T09:01:00.000000Z'),
                    (4.0, '2023-01-01T09:02:00.000000Z'),
                    (5.0, '2023-01-01T09:03:00.000000Z')
                    """);

            // Row 1 (bound=1): [09:00, 09:00:01] → only slave at 09:00 (val=2)
            // Row 2 (bound=overflow): [09:01, end of time] → slaves at 09:01..09:03 (3+4+5=12)
            // Row 3 (bound=0): [09:02, 09:02] → only slave at 09:02 (val=4)
            String expected = """
                    ts\tbound\tagg
                    2023-01-01T09:00:00.000000Z\t1\t2.0
                    2023-01-01T09:01:00.000000Z\t9223372036855\t12.0
                    2023-01-01T09:02:00.000000Z\t0\t4.0
                    """;

            // Async General path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN 0 seconds PRECEDING AND bound seconds FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(expected);

            // ST path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 3) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN 0 seconds PRECEDING AND bound seconds FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(expected);
        });
    }

    @Test
    public void testDynamicWindowOverflowLoBound() throws Exception {
        // Tests that a dynamic lo bound large enough to overflow driver.from()
        // (point A) and subtractSaturating (point B) produces a window that extends
        // to the beginning of the slave table rather than wrapping to a bogus value.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (bound LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            // 9_223_372_036_855 seconds overflows MicrosTimestampDriver.fromSeconds
            // (9_223_372_036_855 * 1_000_000 > Long.MAX_VALUE).
            execute("""
                    INSERT INTO master(bound, ts) VALUES
                    (1, '2023-01-01T09:00:00.000000Z'),
                    (9_223_372_036_855, '2023-01-01T09:01:00.000000Z'),
                    (0, '2023-01-01T09:02:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave(val, ts) VALUES
                    (1.0, '2023-01-01T08:59:00.000000Z'),
                    (2.0, '2023-01-01T09:00:00.000000Z'),
                    (3.0, '2023-01-01T09:01:00.000000Z'),
                    (4.0, '2023-01-01T09:02:00.000000Z'),
                    (5.0, '2023-01-01T09:03:00.000000Z')
                    """);

            // Row 1 (bound=1): [08:59:59, 09:00] → only slave at 09:00 (val=2)
            // Row 2 (bound=overflow): [start of time, 09:01] → slaves at 08:59..09:01 (1+2+3=6)
            // Row 3 (bound=0): [09:02, 09:02] → only slave at 09:02 (val=4)
            String expected = """
                    ts\tbound\tagg
                    2023-01-01T09:00:00.000000Z\t1\t2.0
                    2023-01-01T09:01:00.000000Z\t9223372036855\t6.0
                    2023-01-01T09:02:00.000000Z\t0\t4.0
                    """;

            // Async General path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound seconds PRECEDING AND 0 seconds FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(expected);

            // ST path
            assertQuery("""
                    SELECT m.ts, m.bound, sum(s.val) AS agg
                    FROM (SELECT * FROM master LIMIT 3) m
                    WINDOW JOIN slave s
                    RANGE BETWEEN bound seconds PRECEDING AND 0 seconds FOLLOWING
                    EXCLUDE PREVAILING
                    ORDER BY m.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns(expected);
        });
    }

    @Test
    public void testFastJoinWithJoinFilter() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            final boolean isMixedTimestampPrecision = leftTableTimestampType.getTimestampType() != rightTableTimestampType.getTimestampType();
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, avg(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym = p.sym)" +
                        " and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', 2, t.ts) and p.price < 300 " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, avg(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', 2, t.ts) AND p.price < 300
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -2, t.ts) and p.price < 300) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, avg(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) and p.price < 300 " +
                    " range between 2 minute preceding and 2 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: false\n" +
                            "      symbol: sym=sym\n" +
                            "      join filter: p.price<300\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "range: between 2m preceding and 2m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym",
                            "filter: price < 300"
                    )
                    .timestamp("ts")
                    .returns(sink);

            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, avg(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym = p.sym)" +
                        " and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', 2, t.ts)  " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, avg(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', 2, t.ts)
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -2, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, avg(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 2 minute preceding and 2 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      symbol: sym=sym\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "range: between 2m preceding and 2m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym",
                            "values: [avg(price) AS window_price]"
                    )
                    .timestamp("ts")
                    .returns(sink);

            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, avg(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym = p.sym)" +
                        " and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', 2, t.ts) and (p.price < 200 or p.price > 300 ) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, avg(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', 2, t.ts) and (p.price < 200 or p.price > 300 )
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -2, t.ts) and (p.price < 200 or p.price > 300)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, avg(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (p.price < 200 or p.price > 300 ) AND (t.sym = p.sym) " +
                    " range between 2 minute preceding and 2 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: false\n" +
                            "      symbol: sym=sym\n" +
                            "      join filter: (p.price<200 or 300<p.price)\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "range: between 2m preceding and 2m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym",
                            "filter: price < 200 OR price > 300"
                    )
                    .timestamp("ts")
                    .returns(sink);

            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, avg(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym = p.sym)" +
                        " and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', 2, t.ts) and (p.price < 200 and p.price > 300 ) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, avg(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', 2, t.ts) and (p.price < 200 and p.price > 300 )
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -2, t.ts) and (p.price < 200 and p.price > 300)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, avg(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on p.price < 200 and p.price > 300 AND (t.sym = p.sym) " +
                    " range between 2 minute preceding and 2 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: false\n" +
                            "      symbol: sym=sym\n" +
                            "      join filter: (p.price<200 and 300<p.price)\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "range: between 2m preceding and 2m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym",
                            "filter: price < 200 AND price > 300"
                    )
                    .timestamp("ts")
                    .returns(sink);

            // with join filter and master filter
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, avg(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on t.ts > 1000 and p.ts > 1000 AND (t.sym = p.sym) and p.price < 300 and p.sym != 'AAAAAA'" +
                        " and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', 2, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, avg(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', 2, t.ts) and (t.ts > 1000 and p.ts > 1000 AND (t.sym = p.sym) and p.price < 300 and p.sym != 'AAAAAA' )
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -2, t.ts) and (t.ts > 1000 and p.ts > 1000 AND (t.sym = p.sym) and p.price < 300 and p.sym != 'AAAAAA')) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, avg(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on p.ts > 1000 AND (t.sym = p.sym) and p.price < 300 and p.sym != 'AAAAAA'" +
                    " range between 2 minute preceding and 2 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    " where t.ts > 1000 " +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: false\n" +
                            "      symbol: sym=sym\n" +
                            "      join filter: (1000<p.ts and p.price<300 and p.sym!='AAAAAA')\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Interval forward scan on: trades\n" +
                            "              intervals: [(\"" + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "1970-01-01T00:00:00.001001Z" : "1970-01-01T00:00:00.000001001Z") + "\",\"MAX\")]\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            (includePrevailing || isMixedTimestampPrecision ? "            Frame forward scan on: prices\n" :
                                    "            Interval forward scan on: prices\n" +
                                    "              intervals: [(\"" + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? (ColumnType.isTimestampMicro(rightTableTimestampType.getTimestampType()) ? "1969-12-31T23:58:00.001001Z" : "1969-12-31T23:58:00.001001000Z")
                                                                       : (ColumnType.isTimestampMicro(rightTableTimestampType.getTimestampType()) ? "1969-12-31T23:58:00.000001Z" : "1969-12-31T23:58:00.000001001Z")) + "\",\"MAX\")]\n"))
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "Interval Scan | trades",
                            (includePrevailing || isMixedTimestampPrecision) ? "Table Scan    | prices" : "Interval Scan | prices",
                            "condition: sym = sym",
                            "filter: ts > 1000 AND price < 300 AND sym != 'AAAAAA'"
                    )
                    .timestamp("ts")
                    .returns(sink);
        });
    }

    @Test
    public void testFastJoinWithMasterFilter() throws Exception {
        Assume.assumeTrue(leftTableTimestampType.getTimestampType() == rightTableTimestampType.getTimestampType());
        assertMemoryLeak(() -> {
            prepareTable();
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, avg(p.price) window_price " +
                        "from (select * from trades where price < 300) t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', 2, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, avg(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from (select * from trades where price < 300) t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', 2, t.ts) AND p.price < 300
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from (select * from trades where price < 300) t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -2, t.ts) and p.price < 300) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, avg(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 2 minute preceding and 2 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    " where t.price < 300 " +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      symbol: sym=sym\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " following\n" +
                            "      master filter: price<300\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "condition: sym = sym",
                            "filter: price < 300"
                    )
                    .timestamp("ts")
                    // price is NULL before the ADD COLUMN top and >= 400 after it, so the master
                    // filter matches no row: there is no frame to reduce and so nothing that could
                    // consult the circuit breaker.
                    .noCircuitBreakerCheck()
                    .returns(sink);

            if (!includePrevailing) {
                printSql("select t.sym, t.ts, count(), max(p.ts) " +
                        "from (select * from trades where price < 300) t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', 2, t.ts) " +
                        "order by t.ts;", sink);
            } else {
                printSql("""
                                select sym,ts, count(), max(pts) from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from (select * from trades where price < 300) t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', 2, t.ts) AND p.price < 300
                                        union
                                            select sym,price,ts,price1, ts1 pts   from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from (select * from trades where price < 300) t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -2, t.ts) and p.price < 300) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.ts, count(), max(p.ts) " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 2 minute preceding and 2 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    " where t.price < 300 " +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      symbol: sym=sym\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " following\n" +
                            "      master filter: price<300\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "condition: sym = sym",
                            "filter: price < 300"
                    )
                    .timestamp("ts")
                    // Same zero-row master filter as above.
                    .noCircuitBreakerCheck()
                    .returns(sink);
        });
    }

    /**
     * Verifies INCLUDE PREVAILING with the non-vectorized fast (symbol-keyed) variant.
     * Uses max(concat(...)) to force the non-vectorized code path.
     * When no right row matches the window start exactly, the prevailing row
     * (strictly before the window) is included as an extra row.
     */
    @Test
    public void testFastNonVectorizedPrevailingWithWindowMatches() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);

        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelWindowJoinEnabled(false);

            execute("""
                    CREATE TABLE left_t (
                        ts TIMESTAMP,
                        sym SYMBOL
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    CREATE TABLE right_t (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        val INT
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);

            // Left row at 09:05 with sym=A. Window = [09:03, 09:07].
            execute("INSERT INTO left_t VALUES ('2023-01-01T09:05:00.000000Z', 'A')");

            // Right rows for sym=A: 09:01 (before window), 09:04 (in window), 09:06 (in window).
            // No row at 09:03 (window start), so prevailing = 09:01 (strictly before window).
            // Prevailing val=99 is the max; without prevailing, max would be "30".
            execute("""
                    INSERT INTO right_t VALUES
                    ('2023-01-01T09:01:00.000000Z', 'A', 99),
                    ('2023-01-01T09:04:00.000000Z', 'A', 20),
                    ('2023-01-01T09:06:00.000000Z', 'A', 30)
                    """);

            // max(concat(r.val, '')) forces non-vectorized path.
            // With prevailing: vals are 99, 20, 30 -> max("99") = "99".
            // Without prevailing (bug): vals are 20, 30 -> max("30") = "30".
            assertQuery("""
                    SELECT l.ts, l.sym, max(concat(r.val, '')) AS f
                    FROM left_t l
                    WINDOW JOIN right_t r ON (l.sym = r.sym)
                    RANGE BETWEEN 2 MINUTES PRECEDING AND 2 MINUTES FOLLOWING
                    INCLUDE PREVAILING
                    """)
                    .withPlan("""
                            Window Fast Join
                              vectorized: false
                              symbol: sym=sym
                              window lo: 120000000 preceding (include prevailing)
                              window hi: 120000000 following
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: left_t
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: right_t
                            """)
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between 2m preceding and 2m following",
                            "prevailing: include",
                            "condition: sym = sym",
                            "values: [max(concat(val, '')) AS f]"
                    )
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts\tsym\tf
                            2023-01-01T09:05:00.000000Z\tA\t99
                            """);

            // Cross-check with vectorized count(*): 3 rows (prevailing + 2 window).
            assertQuery("""
                    SELECT l.ts, l.sym, count(*) AS cnt
                    FROM left_t l
                    WINDOW JOIN right_t r ON (l.sym = r.sym)
                    RANGE BETWEEN 2 MINUTES PRECEDING AND 2 MINUTES FOLLOWING
                    INCLUDE PREVAILING
                    """)
                    .withPlan("""
                            Window Fast Join
                              vectorized: true
                              symbol: sym=sym
                              window lo: 120000000 preceding (include prevailing)
                              window hi: 120000000 following
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: left_t
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: right_t
                            """)
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between 2m preceding and 2m following",
                            "prevailing: include",
                            "condition: sym = sym",
                            "values: [count() AS cnt]"
                    )
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts\tsym\tcnt
                            2023-01-01T09:05:00.000000Z\tA\t3
                            """);
        });
    }

    @Test
    public void testFrameNoIntersection() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute(
                    "create table trades (" +
                            "  sym symbol," +
                            "  price double," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );
            execute(
                    "create table prices (" +
                            "  sym symbol," +
                            "  bid double," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );

            execute(
                    "insert into trades values " +
                            "('sym0', 1.0, '2023-01-01T08:59:56.000000Z')," +
                            "('sym0', 2.0, '2023-01-01T08:59:57.000000Z')," +
                            "('sym0', 3.0, '2023-01-03T08:59:58.000000Z')," +
                            "('sym0', 4.0, '2023-01-03T08:59:59.000000Z')," +
                            "('sym0', 5.0, '2023-01-05T09:00:00.000000Z')," +
                            "('sym0', 6.0, '2023-01-05T09:00:01.000000Z')," +
                            "('sym0', 7.0, '2023-01-07T09:00:02.000000Z')," +
                            "('sym0', 8.0, '2023-01-07T09:00:03.000000Z')," +
                            "('sym0', 9.0, '2023-01-09T09:00:04.000000Z');"
            );

            execute(
                    "insert into prices values " +
                            "('sym0', 1.0, '2023-01-02T08:59:56.000000Z')," +
                            "('sym0', 2.0, '2023-01-02T08:59:57.000000Z')," +
                            "('sym0', 3.0, '2023-01-02T08:59:58.000000Z')," +
                            "('sym0', 4.0, '2023-01-04T08:59:59.000000Z')," +
                            "('sym0', 5.0, '2023-01-04T09:00:00.000000Z')," +
                            "('sym0', 6.0, '2023-01-04T09:00:01.000000Z')," +
                            "('sym0', 7.0, '2023-01-06T09:00:02.000000Z')," +
                            "('sym0', 8.0, '2023-01-06T09:00:03.000000Z')," +
                            "('sym0', 9.0, '2023-01-08T09:00:04.000000Z');"
            );

            assertQuery("select t.sym, t.price, t.ts, first(p.bid) as first, avg(p.bid) as avg " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("""
                            Encode sort
                              keys: [ts, sym]
                                Async Window Fast Join workers: 1
                                  vectorized: true
                                  symbol: sym=sym
                            """ +
                            "      window lo: 60000000 preceding" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n") +
                            """
                                          window hi: 60000000 following
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: trades
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: prices
                                    """)
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "range: between 1m preceding and 1m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym",
                            "values: [first(bid), avg(bid)]"
                    )
                    .timestamp("ts")
                    .returns(includePrevailing ? """
                            sym	price	ts	first	avg
                            sym0	1.0	2023-01-01T08:59:56.000000Z	null	null
                            sym0	2.0	2023-01-01T08:59:57.000000Z	null	null
                            sym0	3.0	2023-01-03T08:59:58.000000Z	3.0	3.0
                            sym0	4.0	2023-01-03T08:59:59.000000Z	3.0	3.0
                            sym0	5.0	2023-01-05T09:00:00.000000Z	6.0	6.0
                            sym0	6.0	2023-01-05T09:00:01.000000Z	6.0	6.0
                            sym0	7.0	2023-01-07T09:00:02.000000Z	8.0	8.0
                            sym0	8.0	2023-01-07T09:00:03.000000Z	8.0	8.0
                            sym0	9.0	2023-01-09T09:00:04.000000Z	9.0	9.0
                            """
                            : """
                            sym	price	ts	first	avg
                            sym0	1.0	2023-01-01T08:59:56.000000Z	null	null
                            sym0	2.0	2023-01-01T08:59:57.000000Z	null	null
                            sym0	3.0	2023-01-03T08:59:58.000000Z	null	null
                            sym0	4.0	2023-01-03T08:59:59.000000Z	null	null
                            sym0	5.0	2023-01-05T09:00:00.000000Z	null	null
                            sym0	6.0	2023-01-05T09:00:01.000000Z	null	null
                            sym0	7.0	2023-01-07T09:00:02.000000Z	null	null
                            sym0	8.0	2023-01-07T09:00:03.000000Z	null	null
                            sym0	9.0	2023-01-09T09:00:04.000000Z	null	null
                            """);
        });
    }

    @Test
    public void testHasJoinFilterWithDuplicatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
            Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
            execute(
                    "create table trades (" +
                            "  ts timestamp, " +
                            "  sym symbol, " +
                            "  price double " +
                            ") timestamp(ts) partition by day;"
            );
            execute(
                    "create table prices (" +
                            "  ts timestamp, " +
                            "  sym symbol, " +
                            "  price double" +
                            ") timestamp(ts) partition by day;"
            );

            execute(
                    "insert into trades(sym, price, ts) values " +
                            "('TSLA', 400.0, cast('2023-01-01T09:10:00.000000Z' as TIMESTAMP))," +
                            "('TSLA', 401.0, cast('2023-01-01T09:11:00.000000Z' as TIMESTAMP))," +
                            "('AMZN', 500.0, cast('2023-01-01T09:12:00.000000Z' as TIMESTAMP))," +
                            "('AMZN', 501.0, cast('2023-01-01T09:12:00.000000Z' as TIMESTAMP))," +
                            "('META', 600.0, cast('2023-01-01T09:15:00.000000Z' as TIMESTAMP))," +
                            "('META', 601.0, cast('2023-01-01T09:15:00.000000Z' as TIMESTAMP))," +
                            "('TSLA', 402.0, cast('2023-01-01T09:15:00.000000Z' as TIMESTAMP))," +
                            "('AMZN', 502.0, cast('2023-01-01T09:16:00.000000Z' as TIMESTAMP))," +
                            "('META', 602.0, cast('2023-01-01T09:17:00.000000Z' as TIMESTAMP));"
            );
            execute(
                    "insert into prices(sym, price, ts) values " +
                            "('TSLA', 399.5, cast('2023-01-01T09:09:00.000000Z' as TIMESTAMP))," +
                            "('TSLA', 400.5, cast('2023-01-01T09:10:00.000000Z' as TIMESTAMP))," +
                            "('AMZN', 499.5, cast('2023-01-01T09:11:00.000000Z' as TIMESTAMP))," +
                            "('AMZN', 500.5, cast('2023-01-01T09:11:00.000000Z' as TIMESTAMP))," +
                            "('META', 599.5, cast('2023-01-01T09:14:00.000000Z' as TIMESTAMP))," +
                            "('META', 600.5, cast('2023-01-01T09:14:00.000000Z' as TIMESTAMP))," +
                            "('TSLA', 401.5, cast('2023-01-01T09:14:00.000000Z' as TIMESTAMP))," +
                            "('AMZN', 501.5, cast('2023-01-01T09:15:00.000000Z' as TIMESTAMP))," +
                            "('META', 601.5, cast('2023-01-01T09:16:00.000000Z' as TIMESTAMP));"
            );

            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, count(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        " on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) AND p.price > 0 " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, count(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) and p.price > 0
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on p.ts <= dateadd('m', 1, t.ts) and p.price > 0) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }

            assertQuery(String.format("""
                            SELECT t.sym, t.price, t.ts, count(p.price) AS window_price
                            FROM trades t
                            WINDOW JOIN prices p
                            ON p.price > 0
                               RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING %s PREVAILING
                            ORDER BY t.ts, t.sym
                            """,
                    includePrevailing ? "include" : "exclude"))
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(sink);
        });
    }

    @Test
    public void testHasMaterAndJoinFilterWithDuplicatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
            Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
            execute(
                    "create table trades (" +
                            "  ts timestamp, " +
                            "  sym symbol, " +
                            "  price double " +
                            ") timestamp(ts) partition by day;"
            );
            execute(
                    "create table prices (" +
                            "  ts timestamp, " +
                            "  sym symbol, " +
                            "  price double" +
                            ") timestamp(ts) partition by day;"
            );

            execute(
                    "insert into trades(sym, price, ts) values " +
                            "('TSLA', 400.0, cast('2023-01-01T09:10:00.000000Z' as TIMESTAMP))," +
                            "('TSLA', 401.0, cast('2023-01-01T09:11:00.000000Z' as TIMESTAMP))," +
                            "('AMZN', 500.0, cast('2023-01-01T09:12:00.000000Z' as TIMESTAMP))," +
                            "('AMZN', 501.0, cast('2023-01-01T09:12:00.000000Z' as TIMESTAMP))," +
                            "('META', 600.0, cast('2023-01-01T09:15:00.000000Z' as TIMESTAMP))," +
                            "('META', 601.0, cast('2023-01-01T09:15:00.000000Z' as TIMESTAMP))," +
                            "('TSLA', 402.0, cast('2023-01-01T09:15:00.000000Z' as TIMESTAMP))," +
                            "('AMZN', 502.0, cast('2023-01-01T09:16:00.000000Z' as TIMESTAMP))," +
                            "('META', 602.0, cast('2023-01-01T09:17:00.000000Z' as TIMESTAMP));"
            );
            execute(
                    "insert into prices(sym, price, ts) values " +
                            "('TSLA', 399.5, cast('2023-01-01T09:09:00.000000Z' as TIMESTAMP))," +
                            "('TSLA', 400.5, cast('2023-01-01T09:10:00.000000Z' as TIMESTAMP))," +
                            "('AMZN', 499.5, cast('2023-01-01T09:11:00.000000Z' as TIMESTAMP))," +
                            "('AMZN', 500.5, cast('2023-01-01T09:11:00.000000Z' as TIMESTAMP))," +
                            "('META', 599.5, cast('2023-01-01T09:14:00.000000Z' as TIMESTAMP))," +
                            "('META', 600.5, cast('2023-01-01T09:14:00.000000Z' as TIMESTAMP))," +
                            "('TSLA', 401.5, cast('2023-01-01T09:14:00.000000Z' as TIMESTAMP))," +
                            "('AMZN', 501.5, cast('2023-01-01T09:15:00.000000Z' as TIMESTAMP))," +
                            "('META', 601.5, cast('2023-01-01T09:16:00.000000Z' as TIMESTAMP));"
            );

            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, count(p.price) window_price " +
                        "from (select * from trades where price > 0) t " +
                        "left join prices p " +
                        " on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) AND p.price > 0 " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, count(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from (select * from trades where price > 0) t
                                            left join prices p
                                            on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) and p.price > 0
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from (select * from trades where price > 0) t
                                            join prices p
                                            on p.ts <= dateadd('m', 1, t.ts) and p.price > 0) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }

            assertQuery(String.format("""
                            SELECT t.sym, t.price, t.ts, count(p.price) AS window_price
                            FROM (select * from trades where price > 0) t
                            WINDOW JOIN prices p
                            ON p.price > 0
                               RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING %s PREVAILING
                            ORDER BY t.ts, t.sym
                            """,
                    includePrevailing ? "include" : "exclude"))
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(sink);
        });
    }

    @Test
    public void testHorizonAndSpliceJoinOverWindowJoinSortedByTimestampDataShapes() throws Exception {
        // The kept sort over more rows than a page frame holds, over partitions from the epoch to 2200, trades of
        // five symbols at equal timestamps, trades without a symbol and windows without a price, whose average is
        // NULL. The expected rows come from the same joins over the sorted WINDOW JOIN materialised into a table.
        // Designated timestamps before 1970 are rejected on insert, so the epoch is the earliest one.
        for (boolean isWal : new boolean[]{false, true}) {
            for (boolean isParquet : new boolean[]{false, true}) {
                assertMemoryLeak(() -> assertRowIdJoinDataShapes(isWal, isParquet));
            }
        }
    }

    @Test
    public void testHorizonAndSpliceJoinOverWindowJoinSortedByTimestampSortLimits() throws Exception {
        // The kept sort applies the sort memory limits. A TIMESTAMP key takes 8 bytes and the row id 8 more, so
        // sorting the five trades takes 80 bytes of keys. The sort takes the LIMIT as its top-K bound, and the
        // top-K reports the bytes of the whole entries a key limit holds.
        assertMemoryLeak(() -> {
            createSpliceOverWindowJoinTables();
            execute("CREATE TABLE w_ref AS (" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts) TIMESTAMP(ts) PARTITION BY DAY");
            // At offset 0 the trades see the quotes 200, 202, 100, 102 and 104, at 1s each quote is one higher. The
            // LIMIT keeps the ORDER BY of the sub-query under the aggregations, which do not need its order.
            final String horizon = "SELECT avg(q.bid) ab, sum(w.ap) sap FROM %s w HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h";
            final String sortedWindowJoin = "(" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts LIMIT 1_000_000)";
            final String horizonRows = "ab\tsap\n142.1\t40.0\n";
            final String splice = "SELECT count() c, count(ts) t, sum(ap) sap, sum(bid) sb FROM (SELECT * FROM %s w SPLICE JOIN quotes q)";
            final String spliceRows = queryResult(splice.formatted("w_ref"));
            if (!isBatchEngine()) {
                // LEGACY pins EncodedSort key/data max-byte limits; BATCH elides the intermediate sort and uses CAIRO_QUERY_MEMORY_LIMIT_BYTES.
                for (long keyLimit : new long[]{1, 79}) {
                    setProperty(PropertyKey.CAIRO_SQL_SORT_KEY_MAX_BYTES, keyLimit);
                    final long entryBytes = keyLimit / 16 * 16;
                    final String keyLimitError = "limit of " + entryBytes + " memory exceeded in EncodedSort (raise cairo.sql.sort.key.max.bytes)";
                    assertExceptionNoLeakCheck(horizon.formatted(sortedWindowJoin), -1, keyLimitError);
                    assertExceptionNoLeakCheck(splice.formatted(sortedWindowJoin), -1, keyLimitError);
                }
                setProperty(PropertyKey.CAIRO_SQL_SORT_KEY_MAX_BYTES, 80);
                assertQuery(horizon.formatted(sortedWindowJoin)).noLeakCheck().noRandomAccess().expectSize().returns(horizonRows);
                assertQuery(splice.formatted(sortedWindowJoin)).noLeakCheck().noRandomAccess().expectSize().returns(spliceRows);
                setProperty(PropertyKey.CAIRO_SQL_SORT_KEY_MAX_BYTES, (String) null);

                // One page of sorted records holds the five trades, but not 2_000.
                setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_PAGE_SIZE, 1024);
                setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_MAX_BYTES, 1024);
                assertQuery(horizon.formatted(sortedWindowJoin)).noLeakCheck().noRandomAccess().expectSize().returns(horizonRows);
                assertQuery(splice.formatted(sortedWindowJoin)).noLeakCheck().noRandomAccess().expectSize().returns(spliceRows);
                execute("INSERT INTO trades SELECT ('2024-01-03T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000)::TIMESTAMP, ('s' || (x % 3))::SYMBOL, x::DOUBLE " +
                        "FROM long_sequence(1_995)");
                drainWalQueue();
                final String valueLimitError = "Maximum number of pages (1) breached in VirtualMemory (raise cairo.sql.sort.value.max.bytes)";
                assertExceptionNoLeakCheck(horizon.formatted(sortedWindowJoin), -1, valueLimitError);
                assertExceptionNoLeakCheck(splice.formatted(sortedWindowJoin), -1, valueLimitError);

                // With the default limits the same queries return the rows of the materialised WINDOW JOIN.
                setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_PAGE_SIZE, (String) null);
                setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_MAX_BYTES, (String) null);
            } else {
                // Batch engine elides the redundant timestamp sort and enforces CAIRO_QUERY_MEMORY_LIMIT_BYTES instead.
                assertQuery(horizon.formatted(sortedWindowJoin))
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Horizon Join", "Window Join")
                        .withBatchPlanNotContaining("Sort")
                        .returns(horizonRows);
                assertQuery(splice.formatted(sortedWindowJoin))
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Splice Join", "Window Join")
                        .withBatchPlanNotContaining("Sort")
                        .returns(spliceRows);
                execute("INSERT INTO trades SELECT ('2024-01-03T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000)::TIMESTAMP, ('s' || (x % 3))::SYMBOL, x::DOUBLE " +
                        "FROM long_sequence(1_995)");
                drainWalQueue();
                assertBatchMemoryLimit(horizon.formatted(sortedWindowJoin), 1024);
                assertBatchMemoryLimit(splice.formatted(sortedWindowJoin), 1024);
            }
            execute("DROP TABLE w_ref");
            execute("CREATE TABLE w_ref AS (" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts) TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery(horizon.formatted(sortedWindowJoin))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(queryResult(horizon.formatted("w_ref")));
            assertQuery(splice.formatted(sortedWindowJoin))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(queryResult(splice.formatted("w_ref")));
        });
    }

    @Test
    public void testHorizonJoinOverWindowJoinSortedByTimestamp() throws Exception {
        // The single-threaded HORIZON JOIN reads its left-hand side by row id. A WINDOW JOIN offers neither random
        // access nor page frames, so ORDER BY on the master's designated timestamp keeps its sort for the HORIZON
        // JOIN, although the rows already arrive in that order, and the join runs single-threaded whether parallel
        // HORIZON JOIN is on or off.
        assertMemoryLeak(() -> {
            createHorizonOverWindowJoinTables();
            execute("CREATE TABLE w_ref AS (" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE VIEW wv AS (" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts)");
            drainWalAndViewQueues();
            final String oneSecond = oneSecondOffset();
            // Trades of A average 2.0, 3.0 and 3.0, trades of B 6.0 and 6.0. At offset 0 the trades of A see the
            // quotes 100, 102 and 104 and those of B 200 and 202; at 1s each quote is one higher.
            final String expected = "offset\tsym\tc\tsap\tab\n" +
                    "0\tA\t3\t8.0\t102.0\n" +
                    "0\tB\t2\t12.0\t201.0\n" +
                    oneSecond + "\tA\t3\t8.0\t103.0\n" +
                    oneSecond + "\tB\t2\t12.0\t202.0\n";
            final String symbolAExpected = "offset\tsym\tc\tsap\tab\n" +
                    "0\tA\t3\t8.0\t102.0\n" +
                    oneSecond + "\tA\t3\t8.0\t103.0\n";
            final String reference = horizonOverMaster("w_ref");
            final String[] queries = {
                    horizonOverMaster(SORTED_WINDOW_JOIN),
                    // the projection in table order
                    horizonOverMaster("(SELECT t.ts, t.sym, avg(p.price) ap FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                            "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING ORDER BY t.ts)"),
                    "WITH w AS " + SORTED_WINDOW_JOIN + " SELECT h.offset, w.sym, count() c, sum(w.ap) sap, avg(q.bid) ab " +
                            "FROM w HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h ORDER BY 1, 2",
                    horizonOverMaster("wv")
            };
            // The symbol index scan of ti gives a single-threaded WINDOW JOIN.
            final String indexScanQuery = horizonOverMaster("(SELECT t.sym, avg(p.price) ap, t.ts FROM ti t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING WHERE t.sym = 'A' ORDER BY t.ts)");
            for (int mode = 0; mode < 4; mode++) {
                sqlExecutionContext.setParallelHorizonJoinEnabled((mode & 1) != 0);
                sqlExecutionContext.setParallelWindowJoinEnabled((mode & 2) != 0);
                for (String query : queries) {
                    assertQuery(query)
                            .noLeakCheck()
                            .sizeMayVary()
                            .withPlanContaining("Horizon Join", "Encode sort\n", "keys: [ts]")
                            .withPlanNotContaining("Async Horizon Join", "Async JIT Horizon Join")
                            .withBatchPlanContaining("Horizon Join", "Window Join", "keys: [offset, sym]")
                            .withBatchPlanNotContaining("keys: [ts]")
                            .returns(expected);
                    assertSqlCursors(reference, query);
                }
                assertQuery(indexScanQuery)
                        .noLeakCheck()
                        .sizeMayVary()
                        .withPlanContaining("Horizon Join", "Encode sort\n", "keys: [ts]")
                        .withPlanNotContaining("Async Horizon Join", "Async JIT Horizon Join")
                        .withBatchPlanContaining("Horizon Join", "Window Join", "Frame Scan", "keys: [offset, sym]")
                        .withBatchPlanNotContaining("keys: [ts]")
                        .returns(symbolAExpected);
                assertSqlCursors(horizonOverMaster("(SELECT * FROM w_ref WHERE sym = 'A')"), indexScanQuery);
            }
        });
    }

    @Test
    public void testHorizonJoinOverWindowJoinSortedByTimestampWithLimit() throws Exception {
        // The kept sort takes LIMIT as its top-K bound, so the HORIZON JOIN reads the first or the last trades
        // in timestamp order, also when one compiled query runs again with another bound.
        assertMemoryLeak(() -> {
            createHorizonOverWindowJoinTables();
            execute("CREATE TABLE w_ref AS (" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts) TIMESTAMP(ts) PARTITION BY DAY");
            // The first three trades, the two of 09:00:00 among them, average 2.0, 6.0 and 3.0 and see the quotes
            // 100, 200 and 102 at offset 0 and one more at 1s. The last two average 3.0 and 6.0 and see 104 and 202.
            final String firstThree = "ab\tsap\n134.5\t22.0\n";
            final String lastTwo = "ab\tsap\n153.5\t18.0\n";
            final String horizon = "SELECT avg(q.bid) ab, sum(w.ap) sap FROM (%s) w HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String limit : new String[]{"3", "-2"}) {
                    final String query = horizon.formatted(ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts LIMIT " + limit);
                    assertQuery(query)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Horizon Join", "Encode sort lo: " + limit + " partiallySorted: true\n", "keys: [ts]")
                            .withPlanNotContaining("Async Horizon Join", "Async JIT Horizon Join")
                            .withBatchPlanContaining("Horizon Join", "Limit", "limit: " + limit, "Window Join")
                            .withBatchPlanNotContaining("Sort")
                            .returns("3".equals(limit) ? firstThree : lastTwo);
                    assertSqlCursors(horizon.formatted("SELECT * FROM w_ref LIMIT " + limit), query);
                }
                final ObjList<BindVarTuple> cases = new ObjList<>();
                cases.add(BindVarTuple.ok("first three trades", firstThree, bindVariables -> bindVariables.setLong("lim", 3)));
                cases.add(BindVarTuple.ok("last two trades", lastTwo, bindVariables -> bindVariables.setLong("lim", -2)));
                cases.add(BindVarTuple.ok("first three trades again", firstThree, bindVariables -> bindVariables.setLong("lim", 3)));
                assertQuery(horizon.formatted(ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts LIMIT :lim"))
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases);
            }
        });
    }

    @Test
    public void testHorizonJoinOverWindowJoinSortedByTimestampWithoutEncodedSort() throws Exception {
        // With the encoded sort off, ORDER BY keeps the sort that copies whole records.
        setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, "false");
        assertMemoryLeak(() -> {
            createSpliceOverWindowJoinTables();
            final String oneSecond = oneSecondOffset();
            // Trades of A average 2.0, 3.0 and 3.0 and see the quotes 100, 102 and 104 at offset 0, trades of B
            // average 6.0 and 6.0 and see 200 and 202; at 1s each quote is one higher.
            assertQuery(horizonOverMaster(SORTED_WINDOW_JOIN))
                    .noLeakCheck()
                    .sizeMayVary()
                    .withPlanContaining("Horizon Join", "Sort\n", "keys: [ts]")
                    .withPlanNotContaining("Encode sort", "Async Horizon Join")
                    .withBatchPlanContaining("Horizon Join", "Window Join", "keys: [offset, sym]")
                    .withBatchPlanNotContaining("keys: [ts]")
                    .returns("offset\tsym\tc\tsap\tab\n" +
                            "0\tA\t3\t8.0\t102.0\n" +
                            "0\tB\t2\t12.0\t201.0\n" +
                            oneSecond + "\tA\t3\t8.0\t103.0\n" +
                            oneSecond + "\tB\t2\t12.0\t202.0\n");
            // A UNION ALL of two timestamp-ordered branches merges them in timestamp order.
            execute("CREATE TABLE w_ref AS (" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts) TIMESTAMP(ts) PARTITION BY DAY");
            final String symbolB = "(SELECT sym, ap, ts FROM w_ref WHERE sym = 'B')";
            execute("CREATE TABLE u_ref AS (SELECT * FROM ((SELECT sym, ap, ts FROM w_ref) UNION ALL " + symbolB + ") ORDER BY ts) TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery("SELECT * FROM (SELECT * FROM (" + SORTED_WINDOW_JOIN + " UNION ALL " + symbolB + ") ORDER BY ts) w SPLICE JOIN quotes q")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Sort\n", "keys: [ts]", "UnionSymbolCast", "Union All\n")
                    .withPlanNotContaining("Encode sort")
                    .withBatchPlanContaining("Splice Join", "Merge Union All", "Window Join")
                    .withBatchPlanNotContaining("Sort")
                    .returns(queryResult("SELECT * FROM u_ref w SPLICE JOIN quotes q"));
        });
    }

    @Test
    public void testHorizonJoinProjectionCarriesColumnTypesThroughSort() throws Exception {
        // The kept sort copies every column of the WINDOW JOIN into its record chain, so each column type reaches
        // the HORIZON JOIN projection and the SPLICE JOIN through it, with NULL, empty, multi-byte and extreme
        // values and a column added after the first rows.
        assertMemoryLeak(() -> {
            createSpliceOverWindowJoinTables();
            executeWithRewriteTimestamp("""
                    CREATE TABLE typed_trades (
                        ts #TIMESTAMP, sym SYMBOL, price DOUBLE, b BOOLEAN, bt BYTE, sh SHORT, ch CHAR, i INT, l LONG,
                        f FLOAT, d DOUBLE, dt DATE, ts2 TIMESTAMP, st STRING, vc VARCHAR, u UUID, ip IPv4, l256 LONG256,
                        g GEOHASH(5c), d8 DECIMAL(2,1), d16 DECIMAL(4,2), d32 DECIMAL(9,3), d64 DECIMAL(18,4),
                        d128 DECIMAL(38,5), d256 DECIMAL(76,6), arr DOUBLE[], arr2 DOUBLE[][], bin BINARY
                    ) TIMESTAMP(ts) PARTITION BY DAY""", leftTableTimestampType.getTypeName());
            // The trade price picks each row's values: 1.0 gives NULLs, 2.0 the extremes, the rest ordinary values.
            execute("INSERT INTO typed_trades SELECT ts, sym, price, " +
                    "price > 2.5, " +
                    "(price - 3)::BYTE, " +
                    "CASE WHEN price = 2.0 THEN (-32768)::SHORT ELSE (price * 1000)::SHORT END, " +
                    "CASE WHEN price = 1.0 THEN 'a' WHEN price = 2.0 THEN '\u8000' ELSE '\u00e9' END, " +
                    "CASE WHEN price = 1.0 THEN NULL WHEN price = 2.0 THEN -2147483647 ELSE (price * 10)::INT END, " +
                    "CASE WHEN price = 1.0 THEN NULL WHEN price = 2.0 THEN 9223372036854775807L ELSE (price * 10)::LONG END, " +
                    "CASE WHEN price = 1.0 THEN NULL ELSE (price / 3)::FLOAT END, " +
                    "CASE WHEN price = 1.0 THEN NULL WHEN price = 2.0 THEN -0.0 WHEN price = 3.0 THEN 1.0 / 0.0 ELSE price / 7 END, " +
                    "CASE WHEN price = 1.0 THEN NULL ELSE '1969-07-20T20:17:40.000Z'::DATE END, " +
                    "CASE WHEN price = 1.0 THEN NULL WHEN price = 2.0 THEN '1960-01-01T00:00:00.000001Z'::TIMESTAMP ELSE ts::TIMESTAMP END, " +
                    "CASE WHEN price = 1.0 THEN NULL WHEN price = 2.0 THEN '' ELSE 'ascii ' || price END, " +
                    "CASE WHEN price = 1.0 THEN NULL WHEN price = 2.0 THEN '' WHEN price = 3.0 THEN '\uD83D\uDE00 four bytes' " +
                    "ELSE '\u00e4\u00f6\u00fc ' || price END::VARCHAR, " +
                    "CASE WHEN price = 1.0 THEN NULL ELSE rnd_uuid4() END, " +
                    "CASE WHEN price = 1.0 THEN NULL WHEN price = 2.0 THEN '255.255.255.255' ELSE '10.0.0.' || price::INT END::IPv4, " +
                    "CASE WHEN price = 1.0 THEN NULL ELSE rnd_long256() END, " +
                    "CASE WHEN price = 1.0 THEN NULL ELSE 'sp05' || price::INT END::GEOHASH(5c), " +
                    decimalOfRow(2, 1, "-0.") + ", " +
                    decimalOfRow(4, 2, "-1.0") + ", " +
                    decimalOfRow(9, 3, "-12.00") + ", " +
                    decimalOfRow(18, 4, "-123.000") + ", " +
                    decimalOfRow(38, 5, "-1234.0000") + ", " +
                    decimalOfRow(76, 6, "-12345.00000") + ", " +
                    "CASE WHEN price = 1.0 THEN NULL ELSE ARRAY[price, -price] END, " +
                    "CASE WHEN price = 1.0 THEN NULL ELSE ARRAY[[price, 1.0], [-0.0, price / 3]] END, " +
                    "rnd_bin(1, 16, 2) " +
                    "FROM trades");
            // a column added after the rows exist reads NULL for them
            execute("ALTER TABLE typed_trades ADD COLUMN late VARCHAR");
            execute("INSERT INTO typed_trades (ts, sym, price, late) VALUES ('2024-01-02T09:00:05.000000Z', 'A', 6.0, 'late')");
            drainWalQueue();
            final String typedWindowJoin = "SELECT t.*, avg(p.price) ap FROM typed_trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING ORDER BY t.ts";
            execute("CREATE TABLE typed_ref AS (" + typedWindowJoin + ") TIMESTAMP(ts) PARTITION BY DAY");
            final String projection = "SELECT h.offset, w.*, q.bid FROM %s w HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery(projection.formatted("(" + typedWindowJoin + ")"))
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .sizeMayVary()
                        .withPlanContaining("Horizon Join Projection", "Encode sort\n", "keys: [ts]")
                        .withPlanNotContaining("Async Horizon Join Projection", "Async JIT Horizon Join Projection")
                        .withBatchPlanContaining("Horizon Join", "Window Join", "typed_trades")
                        .withBatchPlanNotContaining("Sort")
                        .returns(queryResult(projection.formatted("typed_ref")));
            }
            assertQuery("SELECT * FROM (" + typedWindowJoin + ") w SPLICE JOIN quotes q")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Splice Join", "Encode sort\n", "keys: [ts]")
                    .withBatchPlanContaining("Splice Join", "Window Join", "typed_trades")
                    .withBatchPlanNotContaining("Sort")
                    .returns(queryResult("SELECT * FROM typed_ref w SPLICE JOIN quotes q"));
        });
    }

    @Test
    public void testJoinFilterMiddleRowMatchesAtBoundary() throws Exception {
        // Tests join filter with multiple rows where only a middle row matches.

        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);

        assertMemoryLeak(() -> {
            execute(
                    "create table x (" +
                            "  ts timestamp," +
                            "  sym symbol" +
                            ") timestamp(ts) partition by day;"
            );
            execute(
                    "create table y (" +
                            "  ts timestamp," +
                            "  sym symbol," +
                            "  val int" +
                            ") timestamp(ts) partition by day;"
            );

            execute("insert into x values ('2023-01-01T09:01:00.000000Z', 'A');");

            // Three rows at the boundary timestamp: only the middle one (val=5) matches the filter
            execute(
                    "insert into y values " +
                            "('2023-01-01T09:00:00.000000Z', 'A', 1)," +
                            "('2023-01-01T09:00:00.000000Z', 'A', 5)," +
                            "('2023-01-01T09:00:00.000000Z', 'A', 2)," +
                            "('2023-01-01T09:01:00.000000Z', 'A', 5);"
            );

            assertQuery("select x.ts, x.sym, sum(y.val) " +
                    "from x " +
                    "window join y on (x.sym = y.sym and y.val = 5) " +
                    "range between 1 minute preceding and 1 minute following " +
                    (includePrevailing ? "include prevailing" : "exclude prevailing"))
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2023-01-01T09:01:00.000000Z\tA\t10
                            """);
        });
    }

    @Test
    public void testJoinFilterWithMultipleRowsAtSameTimestamp() throws Exception {
        // Tests join filter with multiple rows at the same timestamp boundary.
        // The fix ensures all rows at slaveTimestampLo are checked against the join filter,
        // not just the first one.

        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);

        assertMemoryLeak(() -> {
            execute(
                    "create table x (" +
                            "  ts timestamp," +
                            "  sym symbol" +
                            ") timestamp(ts) partition by day;"
            );
            execute(
                    "create table y (" +
                            "  ts timestamp," +
                            "  sym symbol," +
                            "  val int" +
                            ") timestamp(ts) partition by day;"
            );

            // Insert x row
            execute("insert into x values ('2023-01-01T09:01:00.000000Z', 'A');");

            // Insert multiple y rows at the same timestamp (the window boundary).
            // The join filter will exclude the first row (val=1) but match the second (val=2).
            execute(
                    "insert into y values " +
                            "('2023-01-01T09:00:00.000000Z', 'A', 1)," +
                            "('2023-01-01T09:00:00.000000Z', 'A', 2)," +
                            "('2023-01-01T09:01:00.000000Z', 'A', 3);"
            );

            assertQuery("select x.ts, x.sym, sum(y.val) " +
                    "from x " +
                    "window join y on (x.sym = y.sym and y.val > 1) " +
                    "range between 1 minute preceding and 1 minute following " +
                    (includePrevailing ? "include prevailing" : "exclude prevailing"))
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2023-01-01T09:01:00.000000Z\tA\t5
                            """);
        });
    }

    @Test
    public void testJoinFilterWithMultipleRowsAtSameTimestampNoSymbol() throws Exception {
        // Tests join filter with multiple rows at the same timestamp boundary
        // when using the non-fast path (no symbol equality).

        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);

        assertMemoryLeak(() -> {
            execute(
                    "create table x (" +
                            "  ts timestamp," +
                            "  id int" +
                            ") timestamp(ts) partition by day;"
            );
            execute(
                    "create table y (" +
                            "  ts timestamp," +
                            "  id int," +
                            "  val int" +
                            ") timestamp(ts) partition by day;"
            );

            // Insert x row
            execute("insert into x values ('2023-01-01T09:01:00.000000Z', 1);");

            // Insert multiple y rows at the same timestamp.
            // First row at the boundary doesn't match the filter, second one does.
            execute(
                    "insert into y values " +
                            "('2023-01-01T09:00:00.000000Z', 1, 10)," +
                            "('2023-01-01T09:00:00.000000Z', 1, 20)," +
                            "('2023-01-01T09:01:00.000000Z', 1, 30);"
            );

            assertQuery("select x.ts, x.id, sum(y.val) " +
                    "from x " +
                    "window join y on (x.id = y.id and y.val > 10) " +
                    "range between 1 minute preceding and 1 minute following " +
                    (includePrevailing ? "include prevailing" : "exclude prevailing"))
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tid\tsum
                            2023-01-01T09:01:00.000000Z\t1\t50
                            """);
        });
    }

    @Test
    public void testKeyedMultipleSlavePartitions() throws Exception {
        // Tests seekEstimate with keyed WINDOW JOIN and multiple slave partitions.
        // Trades start from day 3, forcing seekEstimate to skip slave's day 1-2 partitions.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) timestamp(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) timestamp(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-03T12:00:00.000000Z', 'TSLA', 100.0),
                                ('2024-01-03T18:00:00.000000Z', 'AMZN', 200.0)
                            """
            );

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2024-01-01T06:00:00.000000Z', 'TSLA', 10.0),
                                ('2024-01-02T06:00:00.000000Z', 'AMZN', 20.0),
                                ('2024-01-03T06:00:00.000000Z', 'TSLA', 30.0),
                                ('2024-01-03T15:00:00.000000Z', 'AMZN', 40.0)
                            """
            );

            // Window covers all data, so prevailing has no effect.
            // TSLA at day3 12:00: window matches TSLA in [~Dec30, day3 12:00+1s] → 10.0 + 30.0 = 40.0
            // AMZN at day3 18:00: window matches AMZN in [~Dec30, day3 18:00+1s] → 20.0 + 40.0 = 60.0
            assertQuery("SELECT t.sym, t.price, sum(p.price) AS window_price " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 100 hour PRECEDING AND 1 second FOLLOWING " +
                    (includePrevailing ? "INCLUDE PREVAILING " : "EXCLUDE PREVAILING ") +
                    "ORDER BY t.ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            sym\tprice\twindow_price
                            TSLA\t100.0\t40.0
                            AMZN\t200.0\t60.0
                            """);
        });
    }

    @Test
    public void testMasterErrorsBeforeSlaveErrors() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            final String window = " WINDOW JOIN nope2 p ON (t.sym = p.sym) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW";
            assertQuery("SELECT t.sym, sum(p.price) FROM nope1 t" + window)
                    .noLeakCheck()
                    .fails(32, "table does not exist [table=nope1]");
            assertQuery("SELECT t.sym, sum(p.price) FROM trades t" + window)
                    .noLeakCheck()
                    .fails(53, "table does not exist [table=nope2]");
            assertQuery("SELECT t.sym, sum(p.price) FROM nope1 t JOIN nope3 u ON t.sym = u.sym" + window)
                    .noLeakCheck()
                    .fails(32, "table does not exist [table=nope1]");
            assertQuery("SELECT * FROM nope1 t" + window + " PIVOT (sum(price) FOR sym IN ('A', 'B'))")
                    .noLeakCheck()
                    .fails(14, "table does not exist [table=nope1]");
            assertQuery("""
                    SELECT t.sym, sum(p.price) FROM (SELECT nope1 FROM trades) t
                    WINDOW JOIN (SELECT nope2 FROM prices) p ON (t.sym = p.sym) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW
                    """)
                    .noLeakCheck()
                    .fails(40, "Invalid column: nope1");
            assertQuery("""
                    SELECT t.sym, sum(p.price) FROM trades t
                    WINDOW JOIN (SELECT nope2 FROM prices) p ON (t.sym = p.sym) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW
                    """)
                    .noLeakCheck()
                    .fails(61, "Invalid column: nope2");
        });
    }

    @Test
    public void testMasterFilterLimit() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute(
                    "create table trades (" +
                            "  sym symbol," +
                            "  price double," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );
            execute(
                    "create table prices (" +
                            "  sym symbol," +
                            "  bid double," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );

            execute(
                    "insert into trades values " +
                            "('sym0', 1.0, '2023-01-01T08:59:56.000000Z')," +
                            "('sym0', 2.0, '2023-01-01T08:59:57.000000Z')," +
                            "('sym0', 3.0, '2023-01-01T08:59:58.000000Z')," +
                            "('sym0', 4.0, '2023-01-01T08:59:59.000000Z')," +
                            "('sym0', 5.0, '2023-01-01T09:00:00.000000Z')," +
                            "('sym0', 6.0, '2023-01-01T09:00:01.000000Z')," +
                            "('sym0', 7.0, '2023-01-01T09:00:02.000000Z')," +
                            "('sym0', 8.0, '2023-01-01T09:00:03.000000Z')," +
                            "('sym0', 9.0, '2023-01-01T09:00:04.000000Z');"
            );

            execute(
                    "insert into prices values " +
                            "('sym0', 1.0, '2023-01-01T08:59:56.000000Z')," +
                            "('sym0', 2.0, '2023-01-01T08:59:57.000000Z')," +
                            "('sym0', 3.0, '2023-01-01T08:59:58.000000Z')," +
                            "('sym0', 4.0, '2023-01-01T08:59:59.000000Z')," +
                            "('sym0', 5.0, '2023-01-01T09:00:00.000000Z')," +
                            "('sym0', 6.0, '2023-01-01T09:00:01.000000Z')," +
                            "('sym0', 7.0, '2023-01-01T09:00:02.000000Z')," +
                            "('sym0', 8.0, '2023-01-01T09:00:03.000000Z')," +
                            "('sym0', 9.0, '2023-01-01T09:00:04.000000Z');"
            );

            String whatToDoWithPrevailing = includePrevailing ? "include" : "exclude";
            assertQuery(String.format("""
                            SELECT t.sym, t.price, t.ts, first(p.bid) AS first, avg(p.bid) AS avg
                            FROM (trades WHERE price > 5 LIMIT 5, 9) t
                            WINDOW JOIN prices p
                            ON (t.sym = p.sym)
                                RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING %s PREVAILING
                            ORDER BY t.ts, t.sym
                            """,
                    whatToDoWithPrevailing))
                    .withPlan(String.format("""
                            Encode sort
                              keys: [ts, sym]
                                Window Fast Join
                                  vectorized: true
                                  symbol: sym=sym
                                  window lo: 60000000 preceding (%s prevailing)
                                  window hi: 60000000 following
                                    Limit left: 5 right: 9 skip-rows-max: 5 take-rows-max: 4
                                        Async JIT Filter workers: 1
                                          filter: 5<price
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: trades
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: prices
                            """, whatToDoWithPrevailing))
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "Limit",
                            "prevailing: " + whatToDoWithPrevailing,
                            "condition: sym = sym",
                            "filter: price > 5"
                    )
                    .timestamp("ts")
                    .returns("""
                            sym\tprice\tts\tfirst\tavg
                            """);
        });

    }

    @Test
    public void testMasterFilterRewindsOnToTop() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        TestMatchFunctionFactory.clear();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO master VALUES
                    (1, '2023-01-01T09:00:00.000000Z'),
                    (2, '2023-01-01T09:01:00.000000Z')
                    """);
            execute("""
                    INSERT INTO slave VALUES
                    (1.0, '2023-01-01T08:59:00.000000Z'),
                    (2.0, '2023-01-01T09:00:00.000000Z'),
                    (3.0, '2023-01-01T09:01:00.000000Z')
                    """);
            final String sql = """
                    SELECT m.ts, m.v, sum(s.val) agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN 1 minute PRECEDING AND CURRENT ROW
                    EXCLUDE PREVAILING
                    WHERE test_match()
                    """;
            assertQuery(sql).noLeakCheck()
                    .withBatchPlanContaining("Window Join", "Table Scan", "master", "filter: test_match()")
                    .assertsPlanContaining("master filter: test_match()");
            TestMatchFunctionFactory.clear();
            try (RecordCursorFactory factory = select(sql)) {
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .timestamp("ts")
                        .noRandomAccess()
                        .returns("""
                                ts\tv\tagg
                                2023-01-01T09:00:00.000000Z\t1\t3.0
                                2023-01-01T09:01:00.000000Z\t2\t5.0
                                """);
            }
            if (isBatchEngine()) {
                // TestMatchFunctionFactory.assertAPI() requires LEGACY counters > 0; on single-engine
                // BATCH assert the documented BATCH lifecycle (opened per execution, never rewound,
                // closed on release).
                Assert.assertTrue(TestMatchFunctionFactory.getOpenCounter() >= 2);
                Assert.assertEquals(1, TestMatchFunctionFactory.getCloseCount());
                Assert.assertEquals(0, TestMatchFunctionFactory.getTopCounter());
            } else {
                Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
            }
        });
    }

    @Test
    public void testMasterHasIntervalFilter() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            final boolean isMixedTimestampPrecision = leftTableTimestampType.getTimestampType() != rightTableTimestampType.getTimestampType();
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price) window_price " +
                        "from (select * from trades where ts <= '2023-01-01T09:04:00.000000Z') t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                with t as (select * from trades where ts <= '2023-01-01T09:04:00.000000Z')
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    " where t.ts <= '2023-01-01T09:04:00.000000Z' " +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      symbol: sym=sym\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Interval forward scan on: trades\n" +
                            "              intervals: [(\"MIN\",\"2023-01-01T09:04:00." + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "000000Z" : "000000000Z") + "\")]\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            (isMixedTimestampPrecision
                                    ? "            Frame forward scan on: prices\n"
                                    : "            Interval forward scan on: prices\n" +
                                      "              intervals: [(\"MIN\",\"" + (ColumnType.isTimestampMicro(rightTableTimestampType.getTimestampType()) ? "2023-01-01T09:05:00.000000Z" : "2023-01-01T09:05:00.000000000Z") + "\")]\n"))
                    .withBatchPlanContaining(
                            "Sort",
                            "Window Join",
                            "Interval Scan | trades",
                            isMixedTimestampPrecision ? "Table Scan    | prices" : "Interval Scan | prices",
                            "condition: sym = sym"
                    )
                    .timestamp("ts")
                    .returns(sink);

            assertQuery("declare @x := '2023-01-01T09:04:00.000000Z' select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym)  " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    " where t.ts <= @x " +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      symbol: sym=sym\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Interval forward scan on: trades\n" +
                            "              intervals: [(\"MIN\",\"2023-01-01T09:04:00." + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "000000Z" : "000000000Z") + "\")]\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            (isMixedTimestampPrecision
                                    ? "            Frame forward scan on: prices\n"
                                    : "            Interval forward scan on: prices\n" +
                                      "              intervals: [(\"MIN\",\"" + (ColumnType.isTimestampMicro(rightTableTimestampType.getTimestampType()) ? "2023-01-01T09:05:00.000000Z" : "2023-01-01T09:05:00.000000000Z") + "\")]\n"))
                    .withBatchPlanContaining(
                            "Sort",
                            "Window Join",
                            "Interval Scan | trades",
                            isMixedTimestampPrecision ? "Table Scan    | prices" : "Interval Scan | prices",
                            "condition: sym = sym"
                    )
                    .timestamp("ts")
                    .returns(sink);

            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price) window_price " +
                        "from (select * from trades where ts > '2023-01-01T09:04:00.000000Z') t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                with t as (select * from trades where ts > '2023-01-01T09:04:00.000000Z')
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym)  " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    " where t.ts > '2023-01-01T09:04:00.000000Z'" +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      symbol: sym=sym\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Interval forward scan on: trades\n" +
                            "              intervals: [(\"2023-01-01T09:04:00." + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "000001Z" : "000000001Z") + "\",\"MAX\")]\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            (includePrevailing || isMixedTimestampPrecision ?
                                    "            Frame forward scan on: prices\n"
                                    : "            Interval forward scan on: prices\n" +
                                      "              intervals: [(\"" + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? (ColumnType.isTimestampMicro(rightTableTimestampType.getTimestampType()) ? "2023-01-01T09:03:00.000001Z" : "2023-01-01T09:03:00.000001000Z")
                                                                         : (ColumnType.isTimestampMicro(rightTableTimestampType.getTimestampType()) ? "2023-01-01T09:03:00.000000Z" : "2023-01-01T09:03:00.000000001Z")) + "\",\"MAX\")]\n"))
                    .withBatchPlanContaining(
                            "Sort",
                            "Window Join",
                            "Interval Scan | trades",
                            (includePrevailing || isMixedTimestampPrecision) ? "Table Scan    | prices" : "Interval Scan | prices",
                            "condition: sym = sym"
                    )
                    .timestamp("ts")
                    .returns(sink);
        });
    }

    @Test
    public void testMasterHasIntervalFilterHiOverflowKeepsSlaveRows() throws Exception {
        // A master designated-timestamp filter pushes a finite interval hi into the slave's
        // page-frame scan, shifted by the window's hi offset. When that shift overflows (a master
        // bound near Long.MAX plus a FOLLOWING offset) the slave interval used to wrap to an early
        // bound and drop real slave rows. offsetIntervalHi now clamps to the open sentinel, so the
        // slave is fully scanned and the window keeps its rows.
        //
        // The rows live at a modest date (so the per-row window hi does not overflow); only the
        // filter bound sits near the nano max, isolating the interval-pushdown overflow.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.NANO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.NANO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (val DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");

            execute("INSERT INTO master(val, ts) VALUES (1.0, '2020-01-01T00:00:05.000000000Z'::TIMESTAMP_NS)");
            execute("INSERT INTO slave(val, ts) VALUES (3.0, '2020-01-01T00:00:08.000000000Z'::TIMESTAMP_NS)");

            // The bound at :12 sits ~4.85s below the nano max (2262-04-11T23:47:16.854775807Z), so
            // the 10s FOLLOWING offset overflows it. The slave at :08 falls in the master row's
            // window [:05, :15], so the aggregate is 3.0. Before the clamp the slave interval wrapped
            // to a year-1677 bound and dropped the row, so agg came back null.
            assertQuery("""
                    SELECT m.ts, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN 0 seconds PRECEDING AND 10 seconds FOLLOWING
                    EXCLUDE PREVAILING
                    WHERE m.ts <= '2262-04-11T23:47:12.000000000Z'::TIMESTAMP_NS
                    ORDER BY m.ts
                    """)
                    .withPlanContaining("Frame forward scan on: slave")
                    .withBatchPlanContaining("Window Join", "Interval Scan | master", "Table Scan    | slave")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns("ts\tagg\n2020-01-01T00:00:05.000000000Z\t3.0\n");
        });
    }

    @Test
    public void testMasterHasIntervalFilterLoUnderflowKeepsSlaveRows() throws Exception {
        // Mirror of testMasterHasIntervalFilterHiOverflowKeepsSlaveRows for the PRECEDING/lo side.
        // A master designated-timestamp lower-bound filter pushes a finite interval lo into the
        // slave's page-frame scan, shifted back by the window's PRECEDING offset. When that subtract
        // underflows (a master bound near Long.MIN minus a PRECEDING offset) the slave interval used
        // to wrap to a late bound and drop real slave rows. offsetIntervalLo now clamps to the open
        // lower sentinel (LONG_NULL), so the slave is fully scanned and the window keeps its rows.
        //
        // The rows live at a modest date (so the per-row window lo does not underflow); only the
        // filter bound sits near the nano min, isolating the interval-pushdown underflow.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.NANO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.NANO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (val DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");

            execute("INSERT INTO master(val, ts) VALUES (1.0, '2020-01-01T00:00:15.000000000Z'::TIMESTAMP_NS)");
            execute("INSERT INTO slave(val, ts) VALUES (3.0, '2020-01-01T00:00:08.000000000Z'::TIMESTAMP_NS)");

            // The bound is a raw nano count ~6.85s above Long.MIN (it renders as 1677-01-01T00:12:50Z);
            // a date-string literal that low rounds away from the boundary, so the cast pins it exactly.
            // The 10s PRECEDING offset underflows it. The slave at :08 falls in the master row's window
            // [:05, :15], so the aggregate is 3.0. Before the clamp the slave interval wrapped to a
            // year-2262 bound and dropped the row, so agg came back null.
            assertQuery("""
                    SELECT m.ts, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN 10 seconds PRECEDING AND 0 seconds FOLLOWING
                    EXCLUDE PREVAILING
                    WHERE m.ts >= (-9_223_372_030_000_000_000L)::TIMESTAMP_NS
                    ORDER BY m.ts
                    """)
                    .withPlanContaining("Frame forward scan on: slave")
                    .withBatchPlanContaining("Window Join", "Interval Scan | master", "Table Scan    | slave")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns("ts\tagg\n2020-01-01T00:00:15.000000000Z\t3.0\n");
        });
    }

    @Test
    public void testMixedColumnReused() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute(
                    "create table x (" +
                            "  s symbol," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );
            execute(
                    "create table y (" +
                            "  s symbol," +
                            "  x float," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );

            execute(
                    "insert into x values " +
                            "('sym0', '2023-01-01T09:00:00.000000Z');"
            );
            execute(
                    "insert into y values " +
                            "('sym0', 1.0f, '2023-01-01T08:59:58.000000Z')," +
                            "('sym0', 2.0f, '2023-01-01T08:59:59.000000Z')," +
                            "('sym0', 3.0f, '2023-01-01T09:00:00.000000Z')," +
                            "('sym0', 4.0f, '2023-01-01T09:00:01.000000Z')," +
                            "('sym0', 5.0f, '2023-01-01T09:00:02.000000Z');"
            );

            assertQuery("select x.*, first(y.x) as first, avg(y.x) as avg " +
                    "from x " +
                    "window join y " +
                    "on (x.s = y.s) " +
                    " range between 1 second preceding and 1 second following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by x.ts, x.s;")
                    .withPlan("""
                            Encode sort
                              keys: [ts, s]
                                Async Window Fast Join workers: 1
                                  vectorized: true
                                  symbol: s=s
                            """ +
                            "      window lo: 1000000 preceding" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n")
                            +
                            """
                                          window hi: 1000000 following
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: x
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: y
                                    """)
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, s]",
                            "Window Join",
                            "range: between 1s preceding and 1s following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: s = s",
                            "values: [first(x), avg(x)]"
                    )
                    .timestamp("ts")
                    .returns("""
                            s\tts\tfirst\tavg
                            sym0\t2023-01-01T09:00:00.000000Z\t2.0\t3.0
                            """);
        });
    }

    @Test
    public void testMultiAggregateColumns() throws Exception {
        assertMemoryLeak(() -> {
            Assume.assumeTrue(leftTableTimestampType.getTimestampType() == rightTableTimestampType.getTimestampType());
            prepareTable();
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price), max(p.ts), avg(p.price), min(p.ts) " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, sum(price1),max(pts), avg(price1), min(pts) from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, sum(p.price), max(p.ts), avg(p.price), min(p.ts) " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      symbol: sym=sym\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "condition: sym = sym",
                            "values: [sum(price), max(ts), avg(price), min(ts)]"
                    )
                    .timestamp("ts")
                    .returns(sink);

            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, max(p.ts), sum(p.price), avg(p.price), count(p.price), min(p.ts) " +
                        "from trades t " +
                        "left join prices p " +
                        " on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, max(pts), sum(price1), avg(price1), count(price1), min(pts) from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }

            assertQuery("select t.sym, t.price, t.ts, max(p.ts), sum(p.price), avg(p.price), count(p.price), min(p.ts) " +
                    "from trades t " +
                    "window join prices p " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "values: [max(ts), sum(price), avg(price), count(price), min(ts)]"
                    )
                    .timestamp("ts")
                    .returns(sink);

            printSql("select t.sym, t.price, t.ts, max(p.ts), sum(p.price + 100), avg(p.price + 100), min(p.ts), avg(p.price + 101) " +
                    "from trades t " +
                    "left join prices p " +
                    " on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                    "order by t.ts, t.sym;", sink);
            assertQuery("select t.sym, t.price, t.ts, max(p.ts), sum(p.price + 100), avg(p.price + 100), min(p.ts), avg(p.price + 101) " +
                    "from trades t " +
                    "window join prices p " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "values: [max(ts), sum(price + 100), avg(price + 100), min(ts), avg(price + 101) AS avg1]"
                    )
                    .timestamp("ts")
                    .returns(sink);
        });
    }

    @Test
    public void testMultiHorizonJoinOverWindowJoinSortedByTimestamp() throws Exception {
        // The multi-slave and the projection forms of the single-threaded HORIZON JOIN read their left-hand side by
        // row id too.
        assertMemoryLeak(() -> {
            createHorizonOverWindowJoinTables();
            execute("CREATE TABLE w_ref AS (" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts) TIMESTAMP(ts) PARTITION BY DAY");
            final String leftType = leftTableTimestampType.getTypeName();
            final String oneSecond = oneSecondOffset();
            final String multi = "SELECT h.offset, w.sym, count() c, sum(w.ap) sap, avg(q.bid) ab, avg(q2.bid) ab2 FROM %s w " +
                    "HORIZON JOIN quotes q ON (w.sym = q.sym) HORIZON JOIN quotes q2 ON (w.sym = q2.sym) LIST (0s, 1s) AS h ORDER BY 1, 2";
            // without a left-hand aggregate
            final String multiCount = "SELECT h.offset, w.sym, count() c, avg(q.bid) ab, avg(q2.bid) ab2 FROM %s w " +
                    "HORIZON JOIN quotes q ON (w.sym = q.sym) HORIZON JOIN quotes q2 ON (w.sym = q2.sym) LIST (0s, 1s) AS h ORDER BY 1, 2";
            final String projection = "SELECT h.offset, w.sym, w.ap, w.ts, q.bid FROM %s w " +
                    "HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h ORDER BY w.ts, h.offset, w.sym";
            final String d1 = replaceTimestampSuffix("2024-01-01T09:00:00.000000Z", leftType);
            final String d1Later = replaceTimestampSuffix("2024-01-01T09:00:10.000000Z", leftType);
            final String d2 = replaceTimestampSuffix("2024-01-02T09:00:00.000000Z", leftType);
            final String d2Later = replaceTimestampSuffix("2024-01-02T09:00:05.000000Z", leftType);
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery(multi.formatted(SORTED_WINDOW_JOIN))
                        .noLeakCheck()
                        .sizeMayVary()
                        .withPlanContaining("Multi Horizon Join", "Encode sort\n", "keys: [ts]")
                        .withPlanNotContaining("Async Multi Horizon Join")
                        .withBatchPlanContaining("Horizon Join", "Window Join", "keys: [offset, sym]")
                        .withBatchPlanNotContaining("keys: [ts]")
                        .returns("offset\tsym\tc\tsap\tab\tab2\n" +
                                "0\tA\t3\t8.0\t102.0\t102.0\n" +
                                "0\tB\t2\t12.0\t201.0\t201.0\n" +
                                oneSecond + "\tA\t3\t8.0\t103.0\t103.0\n" +
                                oneSecond + "\tB\t2\t12.0\t202.0\t202.0\n");
                assertSqlCursors(multi.formatted("w_ref"), multi.formatted(SORTED_WINDOW_JOIN));
                assertQuery(multiCount.formatted(SORTED_WINDOW_JOIN))
                        .noLeakCheck()
                        .sizeMayVary()
                        .withPlanContaining("Multi Horizon Join", "Encode sort\n", "keys: [ts]")
                        .withPlanNotContaining("Async Multi Horizon Join")
                        .withBatchPlanContaining("Horizon Join", "Window Join", "keys: [offset, sym]")
                        .withBatchPlanNotContaining("keys: [ts]")
                        .returns("offset\tsym\tc\tab\tab2\n" +
                                "0\tA\t3\t102.0\t102.0\n" +
                                "0\tB\t2\t201.0\t201.0\n" +
                                oneSecond + "\tA\t3\t103.0\t103.0\n" +
                                oneSecond + "\tB\t2\t202.0\t202.0\n");
                // One row per trade and offset, each with the quote of the trade's symbol that prevails at the
                // trade's timestamp plus the offset.
                assertQuery(projection.formatted(SORTED_WINDOW_JOIN))
                        .noLeakCheck()
                        .timestamp("ts")
                        .sizeMayVary()
                        .withPlanContaining("Horizon Join Projection", "keys: [ts]")
                        .withPlanNotContaining("Async Horizon Join Projection", "Async JIT Horizon Join Projection")
                        .withBatchPlanContaining("Sort", "Horizon Join", "Window Join", "keys: [w.ts, h.offset, w.sym]")
                        .withBatchPlanNotContaining("keys: [ts]")
                        .returns("offset\tsym\tap\tts\tbid\n" +
                                "0\tA\t2.0\t" + d1 + "\t100.0\n" +
                                "0\tB\t6.0\t" + d1 + "\t200.0\n" +
                                oneSecond + "\tA\t2.0\t" + d1 + "\t101.0\n" +
                                oneSecond + "\tB\t6.0\t" + d1 + "\t201.0\n" +
                                "0\tA\t3.0\t" + d1Later + "\t102.0\n" +
                                oneSecond + "\tA\t3.0\t" + d1Later + "\t103.0\n" +
                                "0\tA\t3.0\t" + d2 + "\t104.0\n" +
                                oneSecond + "\tA\t3.0\t" + d2 + "\t105.0\n" +
                                "0\tB\t6.0\t" + d2Later + "\t202.0\n" +
                                oneSecond + "\tB\t6.0\t" + d2Later + "\t203.0\n");
                assertSqlCursors(projection.formatted("w_ref"), projection.formatted(SORTED_WINDOW_JOIN));
                // BATCH streams WINDOW JOIN output directly into HORIZON JOIN without LEGACY's row-id sort.
                Assert.assertEquals(isBatchEngine() ? 0 : 1, countTimestampSorts(projection.formatted(SORTED_WINDOW_JOIN)));
            }
        });
    }

    @Test
    public void testMultipleSlavePartitions() throws Exception {
        // Tests seekEstimate with no-key WINDOW JOIN and multiple slave partitions.
        // Trades start from day 3, forcing seekEstimate to skip slave's day 1-2 partitions.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, price DOUBLE) timestamp(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (ts #TIMESTAMP, price DOUBLE) timestamp(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-03T12:00:00.000000Z', 100.0),
                                ('2024-01-03T18:00:00.000000Z', 200.0)
                            """
            );

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2024-01-01T06:00:00.000000Z', 10.0),
                                ('2024-01-02T06:00:00.000000Z', 20.0),
                                ('2024-01-03T06:00:00.000000Z', 30.0),
                                ('2024-01-03T15:00:00.000000Z', 40.0)
                            """
            );

            // Window covers all data, so prevailing has no effect.
            // Trade at day3 12:00: prices in [~Dec30, day3 12:00+1s] → 10.0 + 20.0 + 30.0 = 60.0
            // Trade at day3 18:00: prices in [~Dec30, day3 18:00+1s] → 10.0 + 20.0 + 30.0 + 40.0 = 100.0
            assertQuery("SELECT t.price, sum(p.price) AS window_price " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p " +
                    "RANGE BETWEEN 100 hour PRECEDING AND 1 second FOLLOWING " +
                    (includePrevailing ? "INCLUDE PREVAILING " : "EXCLUDE PREVAILING ") +
                    "ORDER BY t.ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            price\twindow_price
                            100.0\t60.0
                            200.0\t100.0
                            """);
        });
    }

    @Test
    public void testNestedWindowFunctionNotAllowed() throws Exception {
        // A window function nested in a select expression used to skip the WINDOW JOIN window check.
        // Compilation failed with a NullPointerException or "expected window join model" at position 0,
        // and next to an aggregate the window function ran as a plain aggregate: sum(p.price) -
        // sum(p.price) OVER () returned 0.
        assertMemoryLeak(() -> {
            prepareTable();

            final String windowJoin = " FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING" + (includePrevailing ? " INCLUDE PREVAILING" : " EXCLUDE PREVAILING");
            final String[][] queries = {
                    {"SELECT t.sym, row_number() OVER () + 1 rn, avg(p.price) a" + windowJoin, "row_number"},
                    {"SELECT t.sym, (row_number() OVER ())::string rn, avg(p.price) a" + windowJoin, "row_number"},
                    {"SELECT t.sym, avg(p.price) OVER () + 1 x, avg(p.price) a" + windowJoin, "avg"},
                    {"SELECT t.sym, max(avg(p.price) OVER ()) x" + windowJoin, "avg"},
                    {"SELECT t.sym, sum(p.price) - sum(p.price) OVER () x" + windowJoin, "sum(p.price) OVER"},
                    {"SELECT t.sym, avg(p.price) a, row_number() OVER w + 1 rn" + windowJoin + " WINDOW w AS ()", "row_number"},
                    {"SELECT t.sym, avg(p.price) a" + windowJoin + " ORDER BY row_number() OVER ()", "row_number"},
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final int position = sql.indexOf(query[1]);
                final String message = "WINDOW functions are not allowed in WINDOW JOIN queries";
                assertQuery(sql)
                        .noLeakCheck()
                        .fails(position, message);

                final String outerPrefix = "SELECT count() FROM (";
                assertQuery(outerPrefix + sql + ")")
                        .noLeakCheck()
                        .fails(outerPrefix.length() + position, message);
            }
        });
    }

    @Test
    public void testNonParallelAggregateWindowJoinDowngradesToSerial() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            // these aggregates report supportsParallelism() == false
            final String query = """
                    SELECT t.sym, t.ts, %s
                    FROM trades t
                    WINDOW JOIN prices p
                    %s
                    RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            final String[] aggregates = {
                    "string_agg(p.sym::string, ',')",
                    "string_distinct_agg(p.price::string, ',')",
                    "approx_percentile(p.price, 0.5)",
                    "count_distinct(p.price::string)"
            };
            for (String aggregate : aggregates) {
                for (String onClause : new String[]{"", "ON (t.sym = p.sym)"}) {
                    try (RecordCursorFactory factory = select(query.formatted(aggregate, onClause))) {
                        Assert.assertFalse(
                                aggregate,
                                containsFactory(factory, AsyncWindowJoinFastRecordCursorFactory.class)
                                        || containsFactory(factory, AsyncWindowJoinRecordCursorFactory.class)
                        );
                    }
                }
            }
            assertQuery("""
                    SELECT t.price, string_agg(p.price::string, ',') agg, count_distinct(p.price::string) cd
                    FROM trades t
                    WINDOW JOIN prices p
                    ON (t.sym = p.sym)
                    RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                    EXCLUDE PREVAILING
                    WHERE t.sym = 'TSLA'
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            price\tagg\tcd
                            400.0\t399.5,400.5\t2
                            401.0\t400.5\t1
                            402.0\t401.5\t1
                            """);
            assertQuery("""
                    SELECT t.price, string_distinct_agg(p.sym::string, ',') agg, approx_percentile(p.price, 0.5) ap
                    FROM trades t
                    WINDOW JOIN prices p
                    RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                    EXCLUDE PREVAILING
                    WHERE t.sym = 'TSLA'
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            price\tagg\tap
                            400.0\tTSLA,AMZN\t400.0
                            401.0\tTSLA,AMZN\t496.0
                            402.0\tTSLA,AMZN,META\t496.0
                            """);
        });
    }

    @Test
    public void testNonParallelApproxPercentileEmptyWindowReturnsNull() throws Exception {
        // The double and packed approx_percentile() variants keep their histograms in a list and
        // store a histogram index in the map value. The serial WINDOW JOIN calls setEmpty() for
        // every master row and computeFirst() only when the window has rows, so a master row with
        // an empty window reads whatever setEmpty() wrote. Index 0 belongs to another master row's
        // histogram, so setEmpty() has to write NULL. The precision-2 LONG variant stores a
        // histogram pointer instead and serves as the control.
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (ts TIMESTAMP, sym SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                    ('2021-01-01T00:00:00.000000Z', 'A', 1),
                    ('2021-01-01T05:00:00.000000Z', 'A', 2)
                    """);
            execute("CREATE TABLE p (ts TIMESTAMP, sym SYMBOL, price DOUBLE, l LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO p VALUES ('2021-01-01T00:00:30.000000Z', 'A', 10.0, 10)");
            // The plain join runs on the serial Window Join, the symbol-keyed one on the serial
            // Window Fast Join; approx_percentile() keeps both off the async factories.
            final String[][] variants = {{"", "Window Join\n"}, {"ON (m.sym = p.sym)", "Window Fast Join\n"}};
            for (String[] variant : variants) {
                assertQuery("""
                        SELECT m.x,
                            approx_percentile(p.price, 0.5) ap,
                            approx_percentile(p.price, 0.5, 3) app,
                            approx_percentile(p.l, 0.5, 3) alp,
                            approx_percentile(p.l, 0.5, 2) al,
                            count() c
                        FROM m
                        WINDOW JOIN p
                        %s
                        RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                        EXCLUDE PREVAILING
                        """.formatted(variant[0]))
                        .withPlanContaining(variant[1])
                        .withBatchPlanContaining("Window Join", variant[0].isEmpty() ? null : "condition: sym = sym")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                x\tap\tapp\talp\tal\tc
                                1\t10.0\t10.0\t10.0\t10.0\t1
                                2\tnull\tnull\tnull\tnull\t0
                                """);
            }
        });
    }

    @Test
    public void testNonParallelStringAggSurvivesAllocatorClear() throws Exception {
        // toTop() clears the join's GROUP BY allocator. string_agg() keeps a pool of sinks over that
        // allocator, so the second pass of returns(...) must not write the sinks of the first one.
        // The first pass fits one chunk, which the system allocator hands back for the first chunk of
        // the second pass, so the fresh memory that max() takes for a master row lands on the old sinks.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        setProperty(PropertyKey.CAIRO_SQL_GROUPBY_ALLOCATOR_DEFAULT_CHUNK_SIZE, 32 * 1024L);
        assertMemoryLeak(() -> {
            final int masterRows = 400;
            final int slaveRows = 4_000;
            execute("CREATE TABLE m (ts TIMESTAMP, sym SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m SELECT dateadd('s', 10 * x::INT, '2021-01-01'), 'A', x::INT FROM long_sequence(" + masterRows + ")");
            execute("CREATE TABLE p (ts TIMESTAMP, sym SYMBOL, s STRING, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO p SELECT dateadd('s', x::INT, '2021-01-01'), 'A', 'v' || x, 'w' || x FROM long_sequence(" + slaveRows + ")");

            final StringBuilder expected = new StringBuilder("x\tsa\tva\tms\tc\n");
            for (int x = 1; x <= masterRows; x++) {
                final StringBuilder sa = new StringBuilder();
                final StringBuilder va = new StringBuilder();
                String max = null;
                int count = 0;
                for (int y = Math.max(1, 10 * x - 30); y <= Math.min(slaveRows, 10 * x); y++) {
                    if (count++ > 0) {
                        sa.append(',');
                        va.append(',');
                    }
                    sa.append('v').append(y);
                    va.append('w').append(y);
                    final String s = "v" + y;
                    if (max == null || s.compareTo(max) > 0) {
                        max = s;
                    }
                }
                expected.append(x).append('\t').append(sa).append('\t').append(va).append('\t')
                        .append(max).append('\t').append(count).append('\n');
            }

            final String[][] variants = {{"", "Window Join\n"}, {"ON (m.sym = p.sym)", "Window Fast Join\n"}};
            for (String[] variant : variants) {
                assertQuery("""
                        SELECT m.x, string_agg(p.s, ',') sa, string_agg(p.v, ',') va, max(p.s) ms, count() c
                        FROM m
                        WINDOW JOIN p
                        %s
                        RANGE BETWEEN 30 SECONDS PRECEDING AND CURRENT ROW
                        EXCLUDE PREVAILING
                        """.formatted(variant[0]))
                        .withPlanContaining(variant[1])
                        .withBatchPlanContaining("Window Join", variant[0].isEmpty() ? null : "condition: sym = sym")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testNonParallelWindowJoinFilterStaysAsync() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            final String query = """
                    SELECT t.sym, t.ts, sum(p.price)
                    FROM trades t
                    WINDOW JOIN prices p
                    ON (t.sym = p.sym AND %s)
                    RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            if (!isBatchEngine()) {
                // LEGACY verifies AsyncWindowJoin* factory selection for parallel filters; BATCH uses Window Join.
                try (RecordCursorFactory factory = select(query.formatted("t.price > 0"))) {
                    Assert.assertTrue(
                            containsFactory(factory, AsyncWindowJoinFastRecordCursorFactory.class)
                                    || containsFactory(factory, AsyncWindowJoinRecordCursorFactory.class)
                    );
                }
                // A supportsParallelism() == false filter is also thread-unsafe, so per-worker
                // clones keep the async join valid; the planner must not downgrade to serial.
                try (
                        RecordCursorFactory factory = select(
                                query.formatted("length((t.sym::STRING)::SYMBOL) > 0")
                        )
                ) {
                    Assert.assertTrue(
                            containsFactory(factory, AsyncWindowJoinFastRecordCursorFactory.class)
                                    || containsFactory(factory, AsyncWindowJoinRecordCursorFactory.class)
                    );
                }
            } else {
                assertQuery(query.formatted("t.price > 0"))
                        .noLeakCheck()
                        .assertsPlanContaining("Window Join", "condition: sym = sym");
                assertQuery(query.formatted("length((t.sym::STRING)::SYMBOL) > 0"))
                        .noLeakCheck()
                        .assertsPlanContaining("Window Join", "condition: sym = sym");
            }
        });
    }

    @Test
    public void testNotThreadSafeFunction() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            if (!includePrevailing) {
                printSql(" SELECT t.ts, t.price price, t.sym, max(cast(concat(p.price, '0') as double)) max_price, count(p.ts) cnt " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('s', -1, t.ts) AND p.ts <= dateadd('s', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select ts, price, sym, max(cast(concat(price1, '0') as double)) max_price, count(pts) cnt from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('s', -1, t.ts) AND p.ts <= dateadd('s', 1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('s', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }

            assertQuery("  SELECT t.ts, t.price price,t.sym, max(cast(concat(p.price, '0') as double)) max_price, count() cnt " +
                    "  FROM trades t " +
                    "  WINDOW JOIN prices p ON t.sym = p.sym " +
                    "  RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING " + (includePrevailing ? " INCLUDE PREVAILING " : " EXCLUDE PREVAILING "))
                    .withPlan("""
                            Async Window Fast Join workers: 1
                              vectorized: true
                              symbol: sym=sym
                            """ +
                            "  window lo: 1000000 preceding" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n")
                            +
                            """
                                      window hi: 1000000 following
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: prices
                                    """)
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between 1s preceding and 1s following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym",
                            "values: [max(concat(price, '0')::DOUBLE) AS max_price, count() AS cnt]"
                    )
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(sink);

            if (!includePrevailing) {
                printSql(" SELECT t.ts, t.price price, t.sym, max(cast(concat(p.price, '2') as double)) max_price, count(p.ts) cnt " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('s', -1, t.ts) AND p.ts <= dateadd('s', 1, t.ts) " +
                        " where cast(concat(t.price, '2') as double) > 200 " +
                        " order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                with t as (select * from trades where cast(concat(price, '2') as double) > 200)
                                select ts, price, sym, max(cast(concat(price1, '2') as double)) max_price, count(pts) cnt from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('s', -1, t.ts) AND p.ts <= dateadd('s', 1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('s', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }

            assertQuery("  SELECT t.ts, t.price, t.sym, max(cast(concat(p.price, '2') as double)) max_price, count() cnt " +
                    "  FROM trades t " +
                    "  WINDOW JOIN prices p ON t.sym = p.sym " +
                    "  RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING " + (includePrevailing ? " INCLUDE PREVAILING " : " EXCLUDE PREVAILING ") +
                    "  WHERE cast(concat(t.price, '2') as double) > 200")
                    .withPlan("""
                            Async Window Fast Join workers: 1
                              vectorized: true
                              symbol: sym=sym
                            """ +
                            "  window lo: 1000000 preceding" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n")
                            +
                            """
                                      window hi: 1000000 following
                                      master filter: 200<concat([price,'2'])::double
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: prices
                                    """)
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between 1s preceding and 1s following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym",
                            "filter: concat(price, '2')::DOUBLE > 200"
                    )
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(sink);
        });
    }

    @Test
    public void testOrderByExpressionOverNonSelectedColumn() throws Exception {
        // ORDER BY an expression over a column that the select list does not output, such as
        // t.price * 2, sorts by a hidden column. DISTINCT rejects it: the selected columns do not
        // determine t.price, so the hidden column would split the DISTINCT tuple.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE quotes (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2000-01-01T00:00:00.000000Z', 'A', 10.0),
                                ('2000-01-01T00:00:01.000000Z', 'B', 20.0),
                                ('2000-01-01T00:00:02.000000Z', 'A', 30.0),
                                ('2000-01-01T00:00:03.000000Z', 'C', 40.0)
                            """
            );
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

            final String windowJoin = " FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) " +
                    "RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING INCLUDE PREVAILING ORDER BY t.price * 2, t.sym";
            final String expected = """
                    sym\ta
                    A\t30.0
                    B\t40.0
                    A\t40.0
                    C\t40.0
                    """;
            final String expectedPlusOne = """
                    sym\ta
                    A\t31.0
                    B\t41.0
                    A\t41.0
                    C\t41.0
                    """;
            final String[][] queries = {
                    {"SELECT t.sym, avg(q.bid) a" + windowJoin, expected},
                    {"SELECT t.sym, avg(q.bid) + 1 a" + windowJoin, expectedPlusOne},
            };
            for (String[] query : queries) {
                assertOrderByHiddenKeyNoLeakCheck(query[0], query[1], false);
            }

            final String distinct = "SELECT DISTINCT t.sym, avg(q.bid) a" + windowJoin;
            assertExceptionNoLeakCheck(
                    distinct,
                    distinct.indexOf("t.price"),
                    "ORDER BY expressions must appear in select list"
            );

            // a re-sort over the query drops its ORDER BY
            assertQuery("SELECT * FROM (" + queries[0][0] + ") ORDER BY sym, a")
                    .noLeakCheck()
                    .returns("""
                            sym\ta
                            A\t30.0
                            A\t40.0
                            B\t40.0
                            C\t40.0
                            """);
        });
    }

    @Test
    public void testParallelWindowJoinOverAlwaysFalseWindowJoin() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (sym SYMBOL, k INT, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (sym SYMBOL, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO trades VALUES
                        ('a', 1, '2024-01-01T09:00:00.000000Z'),
                        ('a', 2, '2024-01-01T09:01:00.000000Z'),
                        ('b', 3, '2024-01-01T09:02:00.000000Z')""");
            execute("""
                    INSERT INTO prices VALUES
                        ('a', 1.0, '2024-01-01T08:59:30.000000Z'),
                        ('a', 2.0, '2024-01-01T09:00:30.000000Z'),
                        ('b', 3.0, '2024-01-01T09:01:30.000000Z')""");
            final String fraction = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "000000Z" : "000000000Z";
            final String expected = "ts\tn\tss\tsp\n"
                    + "2024-01-01T09:00:00." + fraction + "\t0\tnull\t1.0\n"
                    + "2024-01-01T09:01:00." + fraction + "\t0\tnull\t3.0\n"
                    + "2024-01-01T09:02:00." + fraction + "\t0\tnull\t3.0\n";
            for (String projection : new String[]{
                    "p.sym, p.price, p.ts, max(p2.price) c, sum(p2.price) s2",
                    "max(p2.price) c, p.ts, p.sym, sum(p2.price) s2, p.price"
            }) {
                final String query = "SELECT t.ts, count(q.c) n, sum(q.s2) ss, sum(q.price) sp FROM trades t WINDOW JOIN ((SELECT " + projection
                        + " FROM prices p WINDOW JOIN prices p2 ON (p.sym = p2.sym AND 1 = 0) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW)"
                        + " TIMESTAMP(ts)) q ON (t.sym = q.sym) RANGE BETWEEN 2 MINUTE PRECEDING AND CURRENT ROW";
                engine.releaseAllReaders();
                assertQuery(query)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Async Window Fast Join")
                        .withBatchPlanContaining("Window Join", "Ordered Build", "filter: false")
                        .returns(expected);
            }
        });
    }

    @Test
    public void testPrevailingWithFilterAfterFrameBoundary() throws Exception {
        // The slave row on the window's lower bound is the last row of its partition and fails the join
        // filter, so the serial cursor walks into the next partition before it scans back for the
        // prevailing row.
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE m (ts #TIMESTAMP, id INT) TIMESTAMP(ts) PARTITION BY DAY"
                            .replace("#TIMESTAMP", leftTableTimestampType.getTypeName())
            );
            execute(
                    "CREATE TABLE sl (ts #TIMESTAMP, id INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY"
                            .replace("#TIMESTAMP", rightTableTimestampType.getTypeName())
            );
            execute("INSERT INTO m VALUES ('2023-01-02T00:00:59.000000Z', 1)");
            execute("""
                    INSERT INTO sl VALUES
                        ('2023-01-01T23:59:00.000000Z', 1, 100),
                        ('2023-01-01T23:59:59.000000Z', 2, 200),
                        ('2023-01-02T00:00:30.000000Z', 1, 300)
                    """);
            final String fraction = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "000000Z" : "000000000Z";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                final QueryAssertion assertion = assertQuery("""
                        SELECT m.ts, m.id, sum(sl.v) s, count() c
                        FROM m
                        WINDOW JOIN sl ON m.id = sl.id
                        RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING
                        INCLUDE PREVAILING
                        """)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize(!isParallel);
                if (!isBatchEngine()) {
                    // LEGACY checks exact serial/async WindowJoinRecordCursorFactory; BATCH checks Window Join plan.
                    assertion.withBaseFactoryClass(isParallel ? AsyncWindowJoinRecordCursorFactory.class : WindowJoinRecordCursorFactory.class);
                } else {
                    assertion.withBatchPlanContaining("Window Join", "prevailing: include");
                }
                assertion.returns("ts\tid\ts\tc\n" +
                        "2023-01-02T00:00:59." + fraction + "\t1\t400\t2\n");
            }
        });
    }

    @Test
    public void testPrevailingWithFilterAfterFrameBoundaryManyPartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE m (ts #TIMESTAMP, id INT) TIMESTAMP(ts) PARTITION BY HOUR"
                            .replace("#TIMESTAMP", leftTableTimestampType.getTypeName())
            );
            execute(
                    "CREATE TABLE sl (ts #TIMESTAMP, id INT, v LONG) TIMESTAMP(ts) PARTITION BY HOUR"
                            .replace("#TIMESTAMP", rightTableTimestampType.getTypeName())
            );
            execute("INSERT INTO m SELECT timestamp_sequence('2023-01-01', 10_000_000), (x % 3)::INT FROM long_sequence(2_000)");
            execute("INSERT INTO sl SELECT timestamp_sequence('2023-01-01', 10_000_000), (x % 5)::INT, x FROM long_sequence(2_000)");
            final String query = """
                    SELECT m.ts, m.id, sum(sl.v) s, count() c, first(sl.v) f, last(sl.v) l
                    FROM m
                    WINDOW JOIN sl ON m.id = sl.id
                    RANGE BETWEEN 20 seconds PRECEDING AND 20 seconds FOLLOWING
                    INCLUDE PREVAILING
                    """;
            printSql(query, sink);
            final String expected = sink.toString();
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                final QueryAssertion assertion = assertQuery(query)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize(!isParallel);
                if (!isBatchEngine()) {
                    // LEGACY checks exact serial/async WindowJoinRecordCursorFactory; BATCH checks Window Join plan.
                    assertion.withBaseFactoryClass(isParallel ? AsyncWindowJoinRecordCursorFactory.class : WindowJoinRecordCursorFactory.class);
                } else {
                    assertion.withBatchPlanContaining("Window Join", "prevailing: include");
                }
                assertion.returns(expected);
            }
        });
    }

    @Test
    public void testParallelWindowAndHorizonJoinsReadTableTimeFrameSlavesInParallel() throws Exception {
        // Controls for the constant-false WINDOW JOIN right sides of parallel WINDOW and HORIZON JOINs
        // (testConstantFalseJoinFilterCountsEmptyWindowAsZeroAsParallelTimeFrameSlave). A table and a
        // projection over a table stay on the parallel joins, whether or not their partitions are open.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            sqlExecutionContext.setParallelWindowJoinEnabled(true);
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            final String[] slaves = {
                    "cz_prices",
                    "((SELECT ts, price, sym FROM cz_prices) TIMESTAMP(ts))"
            };
            for (String slave : slaves) {
                for (boolean isPartitionOpen : new boolean[]{false, true}) {
                    prepareReaderPartitions(isPartitionOpen);
                    assertQuery("SELECT t.ts, count(q.price) n, sum(q.price) sp FROM cz_trades t " +
                            "WINDOW JOIN " + slave + " q ON (t.sym = q.sym) " +
                            "RANGE BETWEEN 2 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .sizeMayVary()
                            .withPlanContaining("Async Window Fast Join")
                            .withBatchPlanContaining("Window Join", "cz_trades", "cz_prices", "condition: sym = sym")
                            .returns(replaceTimestampSuffix("""
                                    ts\tn\tsp
                                    2024-01-01T09:00:00.000000Z\t1\t1.0
                                    2024-01-01T09:01:00.000000Z\t2\t3.0
                                    2024-01-01T09:02:00.000000Z\t1\t3.0
                                    """, leftType));

                    prepareReaderPartitions(isPartitionOpen);
                    assertQuery("SELECT count(q.price) n, sum(q.price) sp FROM cz_trades t " +
                            "HORIZON JOIN " + slave + " q ON (t.sym = q.sym) LIST (0s) AS h")
                            .noLeakCheck()
                            .noRandomAccess()
                            .sizeMayVary()
                            .withPlanContaining("Async Horizon Join")
                            .withBatchPlanContaining("Horizon Join", "cz_trades", "cz_prices", "condition: t.sym = q.sym")
                            .returns("""
                                    n\tsp
                                    3\t6.0
                                    """);
                }
            }
        });
    }

    @Test
    public void testPerRowFalseJoinFilterCountsEmptyWindowAsZero() throws Exception {
        // Controls for testConstantFalseJoinFilterCountsEmptyWindowAsZero. A join filter that is false
        // on every row runs the regular path, which reports 0 for count() over an empty window. A
        // constant-true filter keeps the matching rows, and a WHERE clause that folds to constant
        // false leaves no master row.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            final String leftType = leftTableTimestampType.getTypeName();
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (String prevailing : new String[]{"EXCLUDE PREVAILING", "INCLUDE PREVAILING"}) {
                    final boolean isInclude = prevailing.startsWith("INCLUDE");
                    final String range = " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW " + prevailing;
                    for (String condition : new String[]{"t.sym = p.sym AND t.k < 0", "t.sym = p.sym AND p.price < 0"}) {
                        final String query = "SELECT t.ts, count() c, count(p.price) cp, sum(p.price) s " +
                                "FROM cz_trades t WINDOW JOIN cz_prices p ON (" + condition + ")" + range;
                        assertWindowJoinParallelism(query, isParallel);
                        assertQuery(query)
                                .noLeakCheck()
                                .timestamp("ts")
                                .noRandomAccess()
                                .sizeMayVary()
                                .returns(replaceTimestampSuffix("""
                                        ts\tc\tcp\ts
                                        2024-01-01T09:00:00.000000Z\t0\t0\tnull
                                        2024-01-01T09:01:00.000000Z\t0\t0\tnull
                                        2024-01-01T09:02:00.000000Z\t0\t0\tnull
                                        """, leftType));
                    }

                    // A window bound that reads a master column takes the general join path.
                    final String dynamicQuery = "SELECT t.ts, count() c, count(p.price) cp, sum(p.price) s " +
                            "FROM cz_trades t WINDOW JOIN cz_prices p ON (t.sym = p.sym AND t.k < 0) " +
                            "RANGE BETWEEN t.k MINUTES PRECEDING AND CURRENT ROW " + prevailing;
                    assertWindowJoinParallelism(dynamicQuery, isParallel);
                    assertQuery(dynamicQuery)
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .sizeMayVary()
                            .returns(replaceTimestampSuffix("""
                                    ts\tc\tcp\ts
                                    2024-01-01T09:00:00.000000Z\t0\t0\tnull
                                    2024-01-01T09:01:00.000000Z\t0\t0\tnull
                                    2024-01-01T09:02:00.000000Z\t0\t0\tnull
                                    """, leftType));

                    assertQuery("SELECT t.ts, count() c, count(p.price) cp, sum(p.price) s " +
                            "FROM cz_trades t WINDOW JOIN cz_prices p ON (t.sym = p.sym AND 1 = 1)" + range)
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .sizeMayVary()
                            .returns(replaceTimestampSuffix(isInclude
                                    ? """
                                    ts\tc\tcp\ts
                                    2024-01-01T09:00:00.000000Z\t1\t1\t1.0
                                    2024-01-01T09:01:00.000000Z\t2\t2\t3.0
                                    2024-01-01T09:02:00.000000Z\t1\t1\t3.0
                                    """
                                    : """
                                    ts\tc\tcp\ts
                                    2024-01-01T09:00:00.000000Z\t1\t1\t1.0
                                    2024-01-01T09:01:00.000000Z\t1\t1\t2.0
                                    2024-01-01T09:02:00.000000Z\t1\t1\t3.0
                                    """, leftType));

                    // The WHERE folds to the constant false, so the plan reads no row.
                    assertQuery("SELECT t.ts, count() c, count(p.price) cp, sum(p.price) s " +
                            "FROM cz_trades t WINDOW JOIN cz_prices p ON (t.sym = p.sym)" + range +
                            " WHERE t.ts2 IN '2024-01-06#workday'")
                            .noLeakCheck()
                            .timestamp("ts")
                            .sizeMayVary()
                            .returns("ts\tc\tcp\ts\n");
                }
            }
        });
    }

    @Test
    public void testPrevailingWithFilterCrossPartition() throws Exception {
        // Regression test: WindowJoinWithPrevailingAndJoinFilterRecordCursor
        // failed to find prevailing rows from a previous partition when the
        // bookmarked frame's first row was at the window boundary.
        // The bug was in WindowJoinTimeFrameHelper.findRowLo(lo, hi, true)
        // not setting prevailing candidates when reusing a bookmarked frame.
        Assume.assumeTrue("Non-fast cursor needs same timestamp types",
                leftTableTimestampType == rightTableTimestampType);
        assertMemoryLeak(() -> {
            // Disable parallel window join to force the sync WindowJoinRecordCursorFactory
            // code path where the bug exists.
            sqlExecutionContext.setParallelWindowJoinEnabled(false);
            // Tables WITHOUT symbol columns to force non-fast WindowJoinRecordCursorFactory.
            // Join filter on id column triggers WindowJoinWithPrevailingAndJoinFilterRecordCursor.
            execute(
                    "CREATE TABLE master (ts #TIMESTAMP, id INT, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL"
                            .replace("#TIMESTAMP", leftTableTimestampType.getTypeName())
            );
            execute(
                    "CREATE TABLE slave (ts #TIMESTAMP, id INT, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL"
                            .replace("#TIMESTAMP", rightTableTimestampType.getTypeName())
            );

            // Master: rows on day 2 only.
            execute("""
                    INSERT INTO master VALUES
                    ('2023-01-02T00:00:00.000000Z'::timestamp, 1, 10),
                    ('2023-01-02T00:00:01.000000Z'::timestamp, 1, 20),
                    ('2023-01-02T00:00:02.000000Z'::timestamp, 1, 30)
                    """);

            // Slave: rows on day 1 (prevailing source) and day 2 (window matches).
            execute("""
                    INSERT INTO slave VALUES
                    ('2023-01-01T23:59:50.000000Z'::timestamp, 1, 100),
                    ('2023-01-01T23:59:55.000000Z'::timestamp, 2, 200),
                    ('2023-01-02T00:00:00.500000Z'::timestamp, 1, 300),
                    ('2023-01-02T00:00:01.500000Z'::timestamp, 1, 400)
                    """);

            drainWalQueue();

            // Window: 1 second each side. For master row at 00:00:01:
            // - Window: [00:00:00, 00:00:02]
            // - Window matches with id=1: slave rows at 00:00:00.5 and 00:00:01.5 -> count=2
            // - Prevailing (id=1, ts < 00:00:00): slave row at 23:59:50 (id=1, day 1) -> +1
            // - Total: 3
            // Before the fix, the engine returned 2 (missed the cross-partition prevailing).
            String tsFormat = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType())
                    ? "000000Z" : "000000000Z";
            assertQuery("SELECT m.ts, m.id, m.val, count(*) cnt " +
                    "FROM master m " +
                    "WINDOW JOIN slave s " +
                    "ON m.id = s.id " +
                    "RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING " +
                    "INCLUDE PREVAILING")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("ts\tid\tval\tcnt\n" +
                            "2023-01-02T00:00:00." + tsFormat + "\t1\t10\t2\n" +
                            "2023-01-02T00:00:01." + tsFormat + "\t1\t20\t3\n" +
                            "2023-01-02T00:00:02." + tsFormat + "\t1\t30\t2\n");
        });
    }

    @Test
    public void testPrevailingWithFilterCrossPartitionFast() throws Exception {
        // Similar test as testPrevailingWithFilterCrossPartition but with symbol columns to use the fast WindowJoinRecordCursorFactory.
        assertMemoryLeak(() -> {
            // Disable parallel window join to force the sync WindowJoinFastRecordCursorFactory
            // code path where the bug exists.
            sqlExecutionContext.setParallelWindowJoinEnabled(false);
            execute(
                    "CREATE TABLE master (ts #TIMESTAMP, sym SYMBOL, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL"
                            .replace("#TIMESTAMP", leftTableTimestampType.getTypeName())
            );
            execute(
                    "CREATE TABLE slave (ts #TIMESTAMP, sym SYMBOL, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL"
                            .replace("#TIMESTAMP", rightTableTimestampType.getTypeName())
            );

            // Master: rows on day 2 only.
            execute("""
                    INSERT INTO master VALUES
                    ('2023-01-02T00:00:00.000000Z'::timestamp, '1', 10),
                    ('2023-01-02T00:00:01.000000Z'::timestamp, '1', 20),
                    ('2023-01-02T00:00:02.000000Z'::timestamp, '1', 30)
                    """);

            // Slave: rows on day 1 (prevailing source) and day 2 (window matches).
            execute("""
                    INSERT INTO slave VALUES
                    ('2023-01-01T23:59:50.000000Z'::timestamp, '1', 100),
                    ('2023-01-01T23:59:55.000000Z'::timestamp, '2', 200),
                    ('2023-01-02T00:00:00.500000Z'::timestamp, '1', 300),
                    ('2023-01-02T00:00:01.500000Z'::timestamp, '1', 400)
                    """);

            drainWalQueue();

            // Window: 1 second each side. For master row at 00:00:01:
            // - Window: [00:00:00, 00:00:02]
            // - Window matches with sym=1: slave rows at 00:00:00.5 and 00:00:01.5 -> count=2
            // - Prevailing (sym=1, ts < 00:00:00): slave row at 23:59:50 (sym=1, day 1) -> +1
            // - Total: 3
            // Before the fix, the engine returned 2 (missed the cross-partition prevailing).
            String tsFormat = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType())
                    ? "000000Z" : "000000000Z";
            assertQuery("SELECT m.ts, m.sym, m.val, count(*) cnt " +
                    "FROM master m " +
                    "WINDOW JOIN slave s " +
                    "ON m.sym = s.sym " +
                    "RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING " +
                    "INCLUDE PREVAILING")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("ts\tsym\tval\tcnt\n" +
                            "2023-01-02T00:00:00." + tsFormat + "\t1\t10\t2\n" +
                            "2023-01-02T00:00:01." + tsFormat + "\t1\t20\t3\n" +
                            "2023-01-02T00:00:02." + tsFormat + "\t1\t30\t2\n");
        });
    }

    @Test
    public void testProjectionKeepsMasterTimestampReadAfterAggregates() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (sym SYMBOL, k INT, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE prices (sym SYMBOL, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO trades VALUES
                        ('a', 1, '2024-01-01T09:00:00.000000Z'),
                        ('a', 2, '2024-01-01T09:01:00.000000Z'),
                        ('b', 3, '2024-01-01T09:02:00.000000Z')""");
            execute("""
                    INSERT INTO prices VALUES
                        ('a', 1.0, '2024-01-01T08:59:30.000000Z'),
                        ('a', 2.0, '2024-01-01T09:00:30.000000Z'),
                        ('a', 4.0, '2024-01-01T09:00:45.000000Z'),
                        ('b', 3.0, '2024-01-01T09:01:30.000000Z')""");
            final String fraction = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "000000Z" : "000000000Z";
            final String windowJoin = " FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym)"
                    + " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final String aggregateFirst = "SELECT count() c, t.ts, sum(p.price) s, t.sym" + windowJoin;
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                assertQuery(aggregateFirst)
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .timestamp("ts")
                        .returns("c\tts\ts\tsym\n"
                                + "1\t2024-01-01T09:00:00." + fraction + "\t1.0\ta\n"
                                + "2\t2024-01-01T09:01:00." + fraction + "\t6.0\ta\n"
                                + "1\t2024-01-01T09:02:00." + fraction + "\t3.0\tb\n");
                assertQuery("SELECT count() c, t.ts, t.k + 1 k1" + windowJoin)
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .timestamp("ts")
                        .returns("c\tts\tk1\n"
                                + "1\t2024-01-01T09:00:00." + fraction + "\t2\n"
                                + "2\t2024-01-01T09:01:00." + fraction + "\t3\n"
                                + "1\t2024-01-01T09:02:00." + fraction + "\t4\n");
                assertQuery("SELECT c FROM (" + aggregateFirst + ") ORDER BY c")
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("""
                                c
                                1
                                1
                                2
                                """);
                assertQuery("SELECT ts, sum(c) c FROM (" + aggregateFirst + ") SAMPLE BY 1m")
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .timestamp("ts")
                        .returns("ts\tc\n"
                                + "2024-01-01T09:00:00." + fraction + "\t1\n"
                                + "2024-01-01T09:01:00." + fraction + "\t2\n"
                                + "2024-01-01T09:02:00." + fraction + "\t1\n");
                final String asOfRows = "c\tts\tk\n"
                        + "1\t2024-01-01T09:00:00." + fraction + "\t1\n"
                        + "2\t2024-01-01T09:01:00." + fraction + "\t2\n"
                        + "1\t2024-01-01T09:02:00." + fraction + "\t3\n";
                assertQuery("SELECT q.c, q.ts, t.k FROM trades t ASOF JOIN (" + aggregateFirst + ") q ON (sym)")
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .returns(asOfRows);
                assertQuery("SELECT q.c, q.ts, t.k FROM trades t ASOF JOIN (SELECT t.ts, count() c, sum(p.price) s, t.sym" + windowJoin + ") q ON (sym)")
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .returns(asOfRows);
            }
        });
    }

    @Test
    public void testProjectionKeepsMasterTimestampReadBeforeAggregates() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (sym SYMBOL, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE quotes (sym SYMBOL, bid DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts)",
                    rightTableTimestampType.getTypeName()
            );
            execute("INSERT INTO trades VALUES ('A', 10.0, '2000-01-01T00:00:00'), ('B', 20.0, '2000-01-01T00:00:01'), ('A', 30.0, '2000-01-01T00:00:02')");
            execute("INSERT INTO quotes VALUES ('A', 1.0, '2000-01-01T00:00:00'), ('A', 2.0, '2000-01-01T00:00:01'), ('B', 3.0, '2000-01-01T00:00:01')");
            final String fraction = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "000000Z" : "000000000Z";
            final String windowJoin = " FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING";
            assertQuery("SELECT 1 c, t.ts, count() n" + windowJoin)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("c\tts\tn\n"
                            + "1\t2000-01-01T00:00:00." + fraction + "\t2\n"
                            + "1\t2000-01-01T00:00:01." + fraction + "\t1\n"
                            + "1\t2000-01-01T00:00:02." + fraction + "\t1\n");
            assertQuery("SELECT t.price, t.ts, count() n" + windowJoin)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("price\tts\tn\n"
                            + "10.0\t2000-01-01T00:00:00." + fraction + "\t2\n"
                            + "20.0\t2000-01-01T00:00:01." + fraction + "\t1\n"
                            + "30.0\t2000-01-01T00:00:02." + fraction + "\t1\n");
            assertQuery("SELECT 1 c, t.ts, count() n" + windowJoin + " ORDER BY t.ts LIMIT 2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("c\tts\tn\n"
                            + "1\t2000-01-01T00:00:00." + fraction + "\t2\n"
                            + "1\t2000-01-01T00:00:01." + fraction + "\t1\n");
            assertQuery("SELECT count() n, t.ts, 1 c" + windowJoin)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("n\tts\tc\n"
                            + "2\t2000-01-01T00:00:00." + fraction + "\t1\n"
                            + "1\t2000-01-01T00:00:01." + fraction + "\t1\n"
                            + "1\t2000-01-01T00:00:02." + fraction + "\t1\n");
        });
    }

    @Test
    public void testVectorizedAggregatesKeepDistinctArgumentExpressions() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (x INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (sym SYMBOL, a INT, b INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                        (1, 'A', '2024-01-01T00:00:01.000000Z'),
                        (2, 'B', '2024-01-01T00:00:02.000000Z')
                    """);
            execute("""
                    INSERT INTO s VALUES
                        ('A', 1, 2, 1.0, '2024-01-01T00:00:00.000000Z'),
                        ('B', 3, 2, 2.0, '2024-01-01T00:00:01.000000Z'),
                        ('A', NULL, 2, 4.0, '2024-01-01T00:00:02.000000Z'),
                        ('B', 2, 2, 8.0, '2024-01-01T00:00:03.000000Z')
                    """);
            final String select = """
                    SELECT m.x, sum((s.a < s.b)::int) lt, sum((NOT (s.a < s.b))::int) nlt, sum((s.a >= s.b)::int) ge,
                        sum((s.a = s.b)::int) eq, sum((s.a != s.b)::int) ne, sum(s.v + 1) plus, sum(s.v - 1) minus
                    FROM m WINDOW JOIN s
                    """;
            final String window = " RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING EXCLUDE PREVAILING ORDER BY m.x";
            assertQuery(select + window)
                    .noLeakCheck()
                    .withPlanContaining("vectorized: true")
                    .withBatchPlanContaining("Sort", "Window Join", "keys: [x]")
                    .sizeMayVary()
                    .returns("""
                            x	lt	nlt	ge	eq	ne	plus	minus
                            1	1	2	1	0	3	10.0	4.0
                            2	0	3	2	1	2	17.0	11.0
                            """);
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                assertQuery(select + "ON (m.sym = s.sym)" + window)
                        .noLeakCheck()
                        .withPlanContaining("vectorized: true")
                        .withBatchPlanContaining("Sort", "Window Join", "keys: [x]", "condition: sym = sym")
                        .sizeMayVary()
                        .returns("""
                                x	lt	nlt	ge	eq	ne	plus	minus
                                1	1	1	0	0	2	7.0	3.0
                                2	0	2	2	1	1	12.0	8.0
                                """);
            }
        });
    }

    @Test
    public void testVectorizedAggregatesNeverShareArgumentsDifferingInConstants() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (x INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (sym SYMBOL, a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                        (1, 'A', '2024-01-01T00:00:01.000000Z'),
                        (2, 'B', '2024-01-01T00:00:02.000000Z')
                    """);
            execute("""
                    INSERT INTO s VALUES
                        ('A', 3, '2024-01-01T00:00:00.000000Z'),
                        ('B', 7, '2024-01-01T00:00:01.000000Z'),
                        ('A', 10, '2024-01-01T00:00:02.000000Z'),
                        ('B', 8, '2024-01-01T00:00:03.000000Z')
                    """);
            final String select = """
                    SELECT m.x, sum((s.sym = 'A')::int) sa, sum((s.sym = 'B')::int) sb, sum((s.a IN (3, 7))::int) i37,
                        sum((s.a IN (8, 9))::int) i89, max(timestamp_floor('s', s.ts)) fs, max(timestamp_floor('d', s.ts)) fd
                    FROM m WINDOW JOIN s
                    """;
            final String window = " RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING EXCLUDE PREVAILING ORDER BY m.x";
            assertQuery(select + window)
                    .noLeakCheck()
                    .withPlanContaining("vectorized: true")
                    .withBatchPlanContaining("Sort", "Window Join", "keys: [x]")
                    .sizeMayVary()
                    .returns("""
                            x	sa	sb	i37	i89	fs	fd
                            1	2	1	2	0	2024-01-01T00:00:02.000000Z	2024-01-01T00:00:00.000000Z
                            2	1	2	1	1	2024-01-01T00:00:03.000000Z	2024-01-01T00:00:00.000000Z
                            """);
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                assertQuery(select + "ON (m.sym = s.sym)" + window)
                        .noLeakCheck()
                        .withPlanContaining("vectorized: true")
                        .withBatchPlanContaining("Sort", "Window Join", "keys: [x]", "condition: sym = sym")
                        .sizeMayVary()
                        .returns("""
                                x	sa	sb	i37	i89	fs	fd
                                1	2	0	1	0	2024-01-01T00:00:02.000000Z	2024-01-01T00:00:00.000000Z
                                2	0	2	1	1	2024-01-01T00:00:03.000000Z	2024-01-01T00:00:00.000000Z
                                """);
            }

            sqlExecutionContext.setParallelWindowJoinEnabled(true);
            final String shared = """
                    SELECT m.x, sum(s.a) s1, max(s.a) m1, sum(s.a + 1) s2, max(s.a + 1) m2, sum(s.a - 1) s3, count() c,
                        sum((s.sym = 'A')::int) sa, sum((s.sym = 'B')::int) sb
                    FROM m WINDOW JOIN s
                    """;
            assertQuery(shared + window)
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            x	s1	m1	s2	m2	s3	c	sa	sb
                            1	20	10	23	11	17	3	2	1
                            2	25	10	28	11	22	3	1	2
                            """);
            for (String on : new String[]{"", "ON (m.sym = s.sym)"}) {
                final String sharedQuery = shared + on + " RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING EXCLUDE PREVAILING";
                if (!isBatchEngine()) {
                    // LEGACY inspects AsyncWindowJoinAtom column dedup mapping; BATCH verifies Window Join plan.
                    try (RecordCursorFactory factory = select(sharedQuery)) {
                        RecordCursorFactory base = factory;
                        while (!(base instanceof AsyncWindowJoinRecordCursorFactory) && !(base instanceof AsyncWindowJoinFastRecordCursorFactory)) {
                            base = base.getBaseFactory();
                        }
                        final AsyncWindowJoinAtom atom = base instanceof AsyncWindowJoinRecordCursorFactory general
                                ? general.getAtom() : ((AsyncWindowJoinFastRecordCursorFactory) base).getAtom();
                        Assert.assertEquals(on, "[0,0,1,1,2,3,4,5]", atom.getGroupByFunctionToColumnIndex().toString());
                    }
                } else {
                    assertQuery(sharedQuery)
                            .noLeakCheck()
                            .assertsPlanContaining("Window Join", on.isEmpty() ? null : "condition: sym = sym");
                }
            }
        });
    }

    @Test
    public void testReorderedProjectionDesignatesTimestampPosition() throws Exception {
        // A WINDOW JOIN projection that moves the master timestamp away from its table position must
        // designate the projection position of ts, serial or parallel. A projection that repeats ts
        // designates its first occurrence. ORDER BY on the column that takes the master timestamp's
        // table position must sort: that column is not the designated timestamp.
        assertMemoryLeak(() -> {
            createEmptyWindowCountTables();
            executeWithRewriteTimestamp(
                    "CREATE TABLE ow_trades (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    "CREATE TABLE ow_prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                    rightTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO ow_trades VALUES
                      ('2024-01-03T12:00:00.000000Z', 'a'),
                      ('2024-01-03T18:00:00.000000Z', 'a'),
                      ('2024-01-03T19:00:00.000000Z', 'a')""");
            execute("""
                    INSERT INTO ow_prices VALUES
                      ('2024-01-03T11:30:00.000000Z', 'a', 50.0),
                      ('2024-01-03T17:30:00.000000Z', 'a', 10.0),
                      ('2024-01-03T18:30:00.000000Z', 'a', 30.0)""");
            final String leftType = leftTableTimestampType.getTypeName();
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                // The serial plans must not name an async factory.
                final CharSequence[] absentPlanFragments = isParallel ? new CharSequence[0] : new CharSequence[]{"Async"};
                assertQuery("SELECT count() c, t.ts FROM cz_trades t WINDOW JOIN cz_prices p ON (t.sym = p.sym) " +
                        "RANGE BETWEEN 2 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .sizeMayVary()
                        .withPlanContaining(isParallel ? "Async Window Fast Join" : "Window Fast Join")
                        .withPlanNotContaining(absentPlanFragments)
                        .withBatchPlanContaining("Projection", "Window Join", "columns: [c, ts]", "condition: sym = sym")
                        .returns(replaceTimestampSuffix("""
                                c\tts
                                1\t2024-01-01T09:00:00.000000Z
                                2\t2024-01-01T09:01:00.000000Z
                                1\t2024-01-01T09:02:00.000000Z
                                """, leftType));

                assertQuery("SELECT count() c, t.ts FROM cz_trades t WINDOW JOIN cz_prices p " +
                        "RANGE BETWEEN 2 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .sizeMayVary()
                        .withPlanContaining(isParallel ? "Async Window Join" : "Window Join")
                        .withPlanNotContaining(absentPlanFragments)
                        .withBatchPlanContaining("Projection", "Window Join", "columns: [c, ts]")
                        .returns(replaceTimestampSuffix("""
                                c\tts
                                1\t2024-01-01T09:00:00.000000Z
                                2\t2024-01-01T09:01:00.000000Z
                                2\t2024-01-01T09:02:00.000000Z
                                """, leftType));

                assertQuery("SELECT count() c, t.ts, t.ts ts2 FROM cz_trades t WINDOW JOIN cz_prices p ON (t.sym = p.sym) " +
                        "RANGE BETWEEN 2 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .sizeMayVary()
                        .withPlanContaining(isParallel ? "Async Window Fast Join" : "Window Fast Join")
                        .withPlanNotContaining(absentPlanFragments)
                        .withBatchPlanContaining("Projection", "Window Join", "columns: [c, ts, ts AS ts2]", "condition: sym = sym")
                        .returns(replaceTimestampSuffix("""
                                c\tts\tts2
                                1\t2024-01-01T09:00:00.000000Z\t2024-01-01T09:00:00.000000Z
                                2\t2024-01-01T09:01:00.000000Z\t2024-01-01T09:01:00.000000Z
                                1\t2024-01-01T09:02:00.000000Z\t2024-01-01T09:02:00.000000Z
                                """, leftType));

                for (String joinKey : new String[]{"", "ON (t.sym = p.sym) "}) {
                    assertQuery("SELECT sum(p.price) w, t.ts FROM ow_trades t WINDOW JOIN ow_prices p " + joinKey +
                            "RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW EXCLUDE PREVAILING ORDER BY w")
                            .noLeakCheck()
                            .sizeMayVary()
                            .withPlanContaining("keys: [w]")
                            .withPlanNotContaining(absentPlanFragments)
                            .withBatchPlanContaining("Sort", "keys: [w]", "Window Join")
                            .returns(replaceTimestampSuffix("""
                                    w\tts
                                    10.0\t2024-01-03T18:00:00.000000Z
                                    30.0\t2024-01-03T19:00:00.000000Z
                                    50.0\t2024-01-03T12:00:00.000000Z
                                    """, leftType));
                }
            }
        });
    }

    @Test
    public void testSetOperationOverWindowJoinSortedByTimestamp() throws Exception {
        // EXCEPT and INTERSECT keep the random access, the designated timestamp and the order of their first branch,
        // so a SPLICE JOIN or single-threaded HORIZON JOIN over them reads the sort of that branch. A UNION ALL of
        // two timestamp-ordered branches merges them in order without random access, so ORDER BY over it keeps its
        // sort for those joins too.
        assertMemoryLeak(() -> {
            createSpliceOverWindowJoinTables();
            execute("CREATE TABLE w_ref AS (" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts) TIMESTAMP(ts) PARTITION BY DAY");
            final String referenceBranch = "(SELECT sym, ap, ts FROM w_ref)";
            final String symbolA = "(SELECT sym, ap, ts FROM w_ref WHERE sym = 'A')";
            final String symbolB = "(SELECT sym, ap, ts FROM w_ref WHERE sym = 'B')";
            final String oneSecond = oneSecondOffset();
            // Every operation below leaves the three trades of A, which average 2.0, 3.0 and 3.0.
            final String symbolAHorizonRows = "offset\tsym\tc\tsap\tab\n" +
                    "0\tA\t3\t8.0\t102.0\n" +
                    oneSecond + "\tA\t3\t8.0\t103.0\n";
            final String[][] operations = {
                    {"EXCEPT", symbolB, "Except\n", "Hash Anti Join"},
                    {"EXCEPT ALL", symbolB, "Except All\n", "Hash Anti Join"},
                    {"INTERSECT", symbolA, "Intersect\n", "Hash Semi Join"},
                    {"INTERSECT ALL", symbolA, "Intersect All\n", "Hash Semi Join"}
            };
            for (String[] operation : operations) {
                final String operand = "(" + SORTED_WINDOW_JOIN + ' ' + operation[0] + ' ' + operation[1] + ')';
                final String reference = "(" + referenceBranch + ' ' + operation[0] + ' ' + operation[1] + ')';
                assertQuery("SELECT * FROM " + operand + " w SPLICE JOIN quotes q")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Splice Join", operation[2], "Encode sort\n", "keys: [ts]")
                        .withBatchPlanContaining("Splice Join", operation[3], "Window Join")
                        .withBatchPlanNotContaining("Sort")
                        .returns(queryResult("SELECT * FROM " + reference + " w SPLICE JOIN quotes q"));
                for (boolean isParallel : new boolean[]{false, true}) {
                    sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                    assertQuery(horizonOverMaster(operand))
                            .noLeakCheck()
                            .sizeMayVary()
                            .withPlanContaining("Horizon Join", operation[2], "Encode sort\n", "keys: [ts]")
                            .withPlanNotContaining("Async Horizon Join")
                            .withBatchPlanContaining("Horizon Join", operation[3], "Window Join", "keys: [offset, sym]")
                            .withBatchPlanNotContaining("keys: [ts]")
                            .returns(symbolAHorizonRows);
                    assertSqlCursors(horizonOverMaster(reference), horizonOverMaster(operand));
                }
                // ORDER BY above the set operation sorts its rows
                final String sortedAbove = "(SELECT * FROM ((" + ROW_ID_JOIN_WINDOW_JOIN + ") " + operation[0] + ' ' + operation[1] + ") ORDER BY ts)";
                assertQuery("SELECT * FROM " + sortedAbove + " w SPLICE JOIN quotes q")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Splice Join", operation[2], "Encode sort\n", "keys: [ts]")
                        .withBatchPlanContaining("Splice Join", operation[3], "Window Join")
                        .withBatchPlanNotContaining("Sort")
                        .returns(queryResult("SELECT * FROM " + reference + " w SPLICE JOIN quotes q"));
            }

            // ORDER BY over a merged UNION ALL
            final String union = "(SELECT * FROM (" + SORTED_WINDOW_JOIN + " UNION ALL " + symbolB + ") ORDER BY ts)";
            final String tableUnion = "(SELECT * FROM (" + referenceBranch + " UNION ALL " + symbolB + ") ORDER BY ts)";
            execute("CREATE TABLE u_ref AS " + tableUnion + " TIMESTAMP(ts) PARTITION BY DAY");
            final String unionSpliceRows = queryResult("SELECT * FROM u_ref w SPLICE JOIN quotes q");
            assertQuery("SELECT * FROM " + union + " w SPLICE JOIN quotes q")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Splice Join", "Encode sort\n", "keys: [ts]", "UnionSymbolCast", "Union All\n")
                    .withBatchPlanContaining("Splice Join", "Merge Union All", "Window Join")
                    .withBatchPlanNotContaining("Sort")
                    .returns(unionSpliceRows);
            // the same over two table branches
            assertQuery("SELECT * FROM " + tableUnion + " w SPLICE JOIN quotes q")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Splice Join", "Encode sort\n", "keys: [ts]", "Union All\n")
                    .withBatchPlanContaining("Splice Join", "Merge Union All", "w_ref")
                    .withBatchPlanNotContaining("Sort")
                    .returns(unionSpliceRows);
            // The trades of B count twice.
            sqlExecutionContext.setParallelHorizonJoinEnabled(false);
            assertQuery(horizonOverMaster(union))
                    .noLeakCheck()
                    .sizeMayVary()
                    .withPlanContaining("Horizon Join", "Encode sort\n", "keys: [ts]")
                    .withBatchPlanContaining("Horizon Join", "Merge Union All", "Window Join", "keys: [offset, sym]")
                    .withBatchPlanNotContaining("keys: [ts]")
                    .returns("offset\tsym\tc\tsap\tab\n" +
                            "0\tA\t3\t8.0\t102.0\n" +
                            "0\tB\t4\t24.0\t201.0\n" +
                            oneSecond + "\tA\t3\t8.0\t103.0\n" +
                            oneSecond + "\tB\t4\t24.0\t202.0\n");
            // EXCEPT over the sorted union removes the trade of B at 08:00:05 and the duplicate of the other one.
            final String laterTradeOfB = "(SELECT sym, ap, ts FROM w_ref WHERE ts = '2024-01-01T08:00:05.000000Z')";
            final String exceptOverUnion = "(" + union + " EXCEPT " + laterTradeOfB + ")";
            execute("CREATE TABLE e_ref AS (SELECT * FROM (" + tableUnion + " EXCEPT " + laterTradeOfB + ") ORDER BY ts) TIMESTAMP(ts) PARTITION BY DAY");
            for (String operand : new String[]{exceptOverUnion, "(" + tableUnion + " EXCEPT " + laterTradeOfB + ")"}) {
                assertQuery("SELECT * FROM " + operand + " w SPLICE JOIN quotes q")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Splice Join", "Except\n", "Encode sort\n", "keys: [ts]", "Union All\n")
                        .withBatchPlanContaining("Splice Join", "Hash Anti Join", "Merge Union All")
                        .withBatchPlanNotContaining("Sort")
                        .returns(queryResult("SELECT * FROM e_ref w SPLICE JOIN quotes q"));
            }
            assertQuery(horizonOverMaster(exceptOverUnion))
                    .noLeakCheck()
                    .sizeMayVary()
                    .withPlanContaining("Horizon Join", "Except\n", "Encode sort\n", "keys: [ts]")
                    .withBatchPlanContaining("Horizon Join", "Hash Anti Join", "Merge Union All", "keys: [offset, sym]")
                    .withBatchPlanNotContaining("keys: [ts]")
                    .returns("offset\tsym\tc\tsap\tab\n" +
                            "0\tA\t3\t8.0\t102.0\n" +
                            "0\tB\t1\t6.0\t200.0\n" +
                            oneSecond + "\tA\t3\t8.0\t103.0\n" +
                            oneSecond + "\tB\t1\t6.0\t201.0\n");
            // UNION drops the designated timestamp, so ORDER BY over it sorts in any case.
            assertQuery("SELECT * FROM (SELECT * FROM (" + SORTED_WINDOW_JOIN + " UNION " + symbolB + ") ORDER BY ts) w SPLICE JOIN quotes q")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Splice Join", "keys: [ts]", "Union\n")
                    .withBatchPlanContaining("Splice Join", "Sort", "keys: [w.ts]", "Group By", "Merge Union All")
                    .returns(queryResult("SELECT * FROM w_ref w SPLICE JOIN quotes q"));
        });
    }

    @Test
    public void testSpliceJoinOverWindowJoinSortedByTimestamp() throws Exception {
        // SPLICE JOIN reads both sides by row id, so ORDER BY on the designated timestamp of a WINDOW JOIN keeps its
        // sort on either side, although the rows already arrive in that order.
        assertMemoryLeak(() -> {
            createSpliceOverWindowJoinTables();
            execute("CREATE TABLE w_ref AS (" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts) TIMESTAMP(ts) PARTITION BY DAY");
            // Without ON, SPLICE JOIN pairs each row with the row of the other side that prevails at its timestamp.
            final String[][] queries = {
                    {"SELECT * FROM " + SORTED_WINDOW_JOIN + " w SPLICE JOIN quotes q", "SELECT * FROM w_ref w SPLICE JOIN quotes q"},
                    {"SELECT * FROM quotes q SPLICE JOIN " + SORTED_WINDOW_JOIN + " w", "SELECT * FROM quotes q SPLICE JOIN w_ref w"},
                    {"SELECT * FROM " + SORTED_WINDOW_JOIN + " w SPLICE JOIN " + SORTED_WINDOW_JOIN + " w2", "SELECT * FROM w_ref w SPLICE JOIN w_ref w2"}
            };
            for (String[] query : queries) {
                assertQuery(query[0])
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Splice Join")
                        .withBatchPlanContaining("Splice Join", "Window Join")
                        .withBatchPlanNotContaining("Sort")
                        .returns(queryResult(query[1]));
            }
            // BATCH streams WINDOW JOIN directly into SPLICE JOIN without LEGACY's row-id timestamp sorts.
            Assert.assertEquals(isBatchEngine() ? 0 : 1, countTimestampSorts(queries[0][0]));
            Assert.assertEquals(isBatchEngine() ? 0 : 1, countTimestampSorts(queries[1][0]));
            Assert.assertEquals(isBatchEngine() ? 0 : 2, countTimestampSorts(queries[2][0]));

            // The symbol index scan of ti gives a single-threaded WINDOW JOIN.
            final String indexScanWindowJoin = "(SELECT t.sym, avg(p.price) ap, t.ts FROM ti t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING WHERE t.sym = 'A' ORDER BY t.ts)";
            for (String operand : new String[]{SORTED_SYMBOL_A_WINDOW_JOIN, indexScanWindowJoin}) {
                assertQuery(spliceOverOperand(operand))
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Splice Join", "Encode sort\n", "keys: [ts]")
                        .withBatchPlanContaining("Splice Join", "Window Join")
                        .withBatchPlanNotContaining("Sort")
                        .returns(spliceOfSymbolARows("2.0", "3.0", "3.0", false));
            }
            // the index scan WINDOW JOIN on the right-hand side
            final String rightHandSide = "SELECT q.sym, q.bid, q.ts, w.sym wsym, w.ap, w.ts wts FROM (SELECT * FROM quotes WHERE sym = 'A') q " +
                    "SPLICE JOIN %s w ON (q.sym = w.sym)";
            assertQuery(rightHandSide.formatted(indexScanWindowJoin))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Splice Join", "Encode sort\n", "keys: [ts]")
                    .withBatchPlanContaining("Splice Join", "Window Join", "Frame Scan")
                    .withBatchPlanNotContaining("Sort")
                    .returns(queryResult(rightHandSide.formatted("(SELECT * FROM w_ref WHERE sym = 'A')")));
        });
    }

    @Test
    public void testSpliceJoinOverWindowJoinSortedByTimestampWithLateralJoin() throws Exception {
        // A LATERAL JOIN correlated with both sides of a keyed SPLICE JOIN repeats the SPLICE JOIN to collect the
        // outer rows, over a shared reference to the sub-query, so the sub-query is generated twice. Each
        // generation keeps the sort of a sorted WINDOW JOIN. A parallel filter above a sorted constant-false
        // WINDOW JOIN over a covering index reads its page frames in both generations, although the first one
        // consumed the filter of the shared sub-query.
        assertMemoryLeak(() -> {
            createSpliceOverWindowJoinTables();
            execute("CREATE TABLE w_ref AS (" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts) TIMESTAMP(ts) PARTITION BY DAY");
            final String leftType = leftTableTimestampType.getTypeName();
            final String d1 = replaceTimestampSuffix("2024-01-01T09:00:00.000000Z", leftType);
            final String d1Later = replaceTimestampSuffix("2024-01-01T09:00:10.000000Z", leftType);
            final String d2 = replaceTimestampSuffix("2024-01-02T09:00:00.000000Z", leftType);
            final String bothSides = "SELECT w.sym, w.ts, q.bid, l.c FROM %s w SPLICE JOIN quotes q ON (w.sym = q.sym) " +
                    "JOIN LATERAL (SELECT count() c FROM quotes x WHERE x.sym = w.sym AND x.bid >= q.bid) l ON true";
            // Each quote of A counts the quotes of A from its own bid up; the quotes of B pair with no trade.
            final String bothSidesRows = "sym\tts\tbid\tc\n" +
                    "\t\t200.0\t0\n" +
                    "\t\t201.0\t0\n" +
                    "\t\t202.0\t0\n" +
                    "\t\t203.0\t0\n" +
                    "A\t" + d1 + "\t100.0\t6\n" +
                    "A\t" + d1 + "\t101.0\t5\n" +
                    "A\t" + d1Later + "\t102.0\t4\n" +
                    "A\t" + d1Later + "\t103.0\t3\n" +
                    "A\t" + d2 + "\t104.0\t2\n" +
                    "A\t" + d2 + "\t105.0\t1\n";
            assertQuery(bothSides.formatted(SORTED_SYMBOL_A_WINDOW_JOIN))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Splice Join", "Encode sort\n", "keys: [ts]")
                    .withBatchPlanContaining("Hash Left Join", "Splice Join", "Window Join")
                    .withBatchPlanNotContaining("Sort")
                    .returns(bothSidesRows);
            assertSqlCursors(bothSides.formatted("(SELECT * FROM w_ref WHERE sym = 'A')"), bothSides.formatted(SORTED_SYMBOL_A_WINDOW_JOIN));
            // correlated with the left-hand side only
            final String leftSide = "SELECT w.sym, w.ts, q.bid, l.c FROM %s w SPLICE JOIN quotes q ON (w.sym = q.sym) " +
                    "JOIN LATERAL (SELECT count() c FROM quotes x WHERE x.sym = w.sym) l ON true";
            assertQuery(leftSide.formatted(SORTED_SYMBOL_A_WINDOW_JOIN))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Splice Join", "Encode sort\n", "keys: [ts]")
                    .withBatchPlanContaining("Hash Left Join", "Splice Join", "Window Join")
                    .withBatchPlanNotContaining("Sort")
                    .returns("sym\tts\tbid\tc\n" +
                            "\t\t200.0\t0\n" +
                            "\t\t201.0\t0\n" +
                            "\t\t202.0\t0\n" +
                            "\t\t203.0\t0\n" +
                            "A\t" + d1 + "\t100.0\t6\n" +
                            "A\t" + d1 + "\t101.0\t6\n" +
                            "A\t" + d1Later + "\t102.0\t6\n" +
                            "A\t" + d1Later + "\t103.0\t6\n" +
                            "A\t" + d2 + "\t104.0\t6\n" +
                            "A\t" + d2 + "\t105.0\t6\n");
            assertSqlCursors(leftSide.formatted("(SELECT * FROM w_ref WHERE sym = 'A')"), leftSide.formatted(SORTED_SYMBOL_A_WINDOW_JOIN));

            final String constantFalseOverCoveringIndex = "(SELECT * FROM (SELECT t.sym, avg(p.price) ap, t.ts FROM (SELECT ts, sym, price FROM ci WHERE sym = 'A') t " +
                    "WINDOW JOIN prices p ON (t.sym = p.sym AND 1 = 0) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING ORDER BY t.ts) " +
                    "WHERE rnd_double() < 2)";
            assertQuery(bothSides.formatted(constantFalseOverCoveringIndex))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Splice Join", "Async Filter", "CoveringIndex")
                    .withPlanNotContaining("keys: [ts]")
                    .withBatchPlanContaining("Hash Left Join", "Splice Join", "Filter", "Window Join", "Index Scan", "covering index: sym")
                    .withBatchPlanNotContaining("Sort")
                    .returns(bothSidesRows);
        });
    }

    @Test
    public void testSumLong256Vectorized() throws Exception {
        // sum(LONG256) opts into batch computation, so the WINDOW JOIN takes the vectorized
        // plan, which materializes the slave column through GroupByColumnSink. INCLUDE PREVAILING
        // adds the 23:58 row to the first window only: the second window starts on the 00:00 row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY"
                    .replace("#TIMESTAMP", leftTableTimestampType.getTypeName()));
            execute("CREATE TABLE p (sym SYMBOL, l LONG, l256 LONG256, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY"
                    .replace("#TIMESTAMP", rightTableTimestampType.getTypeName()));
            execute("""
                    INSERT INTO t VALUES
                    ('a', '2024-01-01T00:00:00.000000Z'),
                    ('a', '2024-01-01T00:01:00.000000Z')
                    """);
            execute("""
                    INSERT INTO p VALUES
                    ('a', 6, '0x04', '2023-12-31T23:58:00.000000Z'),
                    ('a', 7, '0x01', '2024-01-01T00:00:00.000000Z'),
                    ('a', 8, '0x02', '2024-01-01T00:00:30.000000Z')
                    """);
            final String tsFormat = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType())
                    ? "000000Z" : "000000000Z";
            final String excludePrevailing = "ts\tl\ts\n" +
                    "2024-01-01T00:00:00." + tsFormat + "\t7\t0x01\n" +
                    "2024-01-01T00:01:00." + tsFormat + "\t15\t0x03\n";
            final String includePrevailing = "ts\tl\ts\n" +
                    "2024-01-01T00:00:00." + tsFormat + "\t13\t0x05\n" +
                    "2024-01-01T00:01:00." + tsFormat + "\t15\t0x03\n";
            for (boolean parallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(parallel);
                for (String on : new String[]{"", "ON (t.sym = p.sym) "}) {
                    final boolean keyed = !on.isEmpty();
                    final String factory = parallel
                            ? (keyed ? "Async Window Fast Join" : "Async Window Join")
                            : (keyed ? "Window Fast Join" : "Window Join");
                    for (String prevailing : new String[]{"EXCLUDE", "INCLUDE"}) {
                        final String query = "SELECT t.ts, sum(p.l) l, sum(p.l256) s FROM t WINDOW JOIN p " + on +
                                "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW " + prevailing + " PREVAILING";
                        final String expected = "EXCLUDE".equals(prevailing) ? excludePrevailing : includePrevailing;
                        final QueryAssertion assertion = assertQuery(query)
                                .timestamp("ts")
                                .noRandomAccess();
                        if (parallel || keyed) {
                            assertion.withPlanContaining(factory, "vectorized: true");
                        } else {
                            assertion.withPlanContaining(factory);
                        }
                        assertion.withBatchPlanContaining(
                                "Window Join",
                                "prevailing: " + ("EXCLUDE".equals(prevailing) ? "exclude" : "include"),
                                keyed ? "condition: sym = sym" : null,
                                "values: [sum(l) AS l, sum(l256) AS s]"
                        );
                        if (!parallel) {
                            assertion.expectSize();
                        }
                        assertion.returns(expected);
                    }
                }
            }
        });
    }

    @Test
    public void testVectorizedWindowJoin() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, avg(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, avg(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, avg(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      symbol: sym=sym\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "range: between 1m preceding and 1m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym",
                            "values: [avg(price) AS window_price]"
                    )
                    .timestamp("ts")
                    .returns(sink);
        });
    }

    @Test
    public void testWindowJoinAfterCrossJoinAndAsOfJoinKeepsProjection() throws Exception {
        // A join with no dependency, written before an ASOF/LT join that precedes the WINDOW JOIN,
        // used to run after the WINDOW JOIN. The WINDOW JOIN then generated as an intermediate join
        // and the query returned every joined column instead of its SELECT list.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            createWindowJoinAfterAsOfJoinTables();
            final String windowJoin = " WINDOW JOIN td2 ON td2.k = ta.k RANGE BETWEEN 1 MINUTES PRECEDING AND 1 MINUTES FOLLOWING";

            assertQuery("SELECT ta.x, sum(td2.k) s FROM ta CROSS JOIN b ASOF JOIN td1 ON td1.k = ta.k" + windowJoin)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            x\ts
                            10\t1
                            10\t1
                            """);
            assertQuery("SELECT ta.x, sum(td2.k) s FROM ta CROSS JOIN b LT JOIN td1 ON td1.k = ta.k" + windowJoin)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            x\ts
                            10\t1
                            10\t1
                            """);
            assertQuery("SELECT ta.x, sum(td2.k) s FROM ta JOIN b ON ta.x > b.y ASOF JOIN td1 ON td1.k = ta.k" + windowJoin)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x\ts
                            10\t1
                            """);
            assertQuery("SELECT ta.x, sum(td2.k) s FROM ta LEFT JOIN b ON ta.x > b.y ASOF JOIN td1 ON td1.k = ta.k" + windowJoin)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x\ts
                            10\t1
                            """);
        });
    }

    @Test
    public void testWindowJoinAfterNonEquiRightJoinAndAsOfJoinFails() throws Exception {
        // The left side of the WINDOW join is the RIGHT/FULL join output, which has no designated
        // timestamp. The ASOF join alone is legal here: it reads ta only and runs before the outer join.
        // The optimiser used to run the WINDOW JOIN before the outer join too and return every joined
        // column instead of failing.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            createWindowJoinAfterAsOfJoinTables();
            for (String outerJoin : new String[]{"RIGHT", "FULL"}) {
                final String sql = "SELECT ta.x, td1.v, sum(td2.k) s FROM ta " + outerJoin + " JOIN b ON ta.x > b.y"
                        + " ASOF JOIN td1 ON td1.k = ta.k"
                        + " WINDOW JOIN td2 ON td2.k = td1.k RANGE BETWEEN 1 MINUTES PRECEDING AND 1 MINUTES FOLLOWING";
                assertQuery(sql)
                        .noLeakCheck()
                        .fails(sql.indexOf("WINDOW"), "left side of time series join has no timestamp");
            }
        });
    }

    @Test
    public void testWindowJoinAggregateAliasShadowsMasterColumn() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', 1, 1_000_000), ('b', 2, 2_000_000), ('a', 3, 3_000_000)");
            execute("CREATE TABLE q (sym SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO q VALUES ('a', 10, 1_000_000), ('b', 20, 2_000_000), ('a', 30, 2_500_000)");
            assertQuery("""
                    SELECT t.s, t.v, sum(px) s, count() v
                    FROM t WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            s1\tv1\ts\tv
                            a\t1\t10.0\t1
                            b\t2\t20.0\t1
                            a\t3\t40.0\t2
                            """);
        });
    }

    @Test
    public void testWindowJoinBinarySearch() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on p.ts >= dateadd('m', -15, t.ts) AND p.ts <= dateadd('m', -14, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on p.ts >= dateadd('m', -15, t.ts) AND p.ts <= dateadd('m', -14, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on p.ts <= dateadd('m', -15, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    " range between 15 minute preceding and 14 minute preceding " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts;")
                    .withPlan("Async Window Join workers: 1\n" +
                            "  vectorized: true\n" +
                            "  window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "900000000" : "900000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "  window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "840000000" : "840000000000") + " preceding\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: trades\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between 15m preceding and 14m preceding",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "values: [sum(price) AS window_price]"
                    )
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(sink);

            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on t.sym = p.sym and p.ts >= dateadd('m', -5, t.ts) AND p.ts <= dateadd('m', -4, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -5, t.ts) AND p.ts <= dateadd('m', -4, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -5, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p on t.sym = p.sym" +
                    " range between 5 minute preceding and 4 minute preceding " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts;")
                    .withPlan("Async Window Fast Join workers: 1\n" +
                            "  vectorized: true\n" +
                            "  symbol: sym=sym\n" +
                            "  window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "300000000" : "300000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "  window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "240000000" : "240000000000") + " preceding\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: trades\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between 5m preceding and 4m preceding",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym",
                            "values: [sum(price) AS window_price]"
                    )
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(sink);
        });
    }

    @Test
    public void testWindowJoinBrokenConnectionPreserved() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            sqlExecutionContext.setParallelWindowJoinEnabled(true);
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    throw CairoException.queryDisconnected(-1);
                }
            });
            try (
                    RecordCursorFactory factory = select(
                            """
                                    SELECT t.ts, sum(p.price)
                                    FROM trades t
                                    WINDOW JOIN prices p
                                    RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                                    EXCLUDE PREVAILING
                                    WHERE test_latched_counter()
                                    """
                    )
            ) {
                if (!isBatchEngine()) {
                    // LEGACY checks AsyncWindowJoinRecordCursorFactory directly; BATCH runs the same broken-connection path via Window Join.
                    Assert.assertTrue(containsFactory(factory, AsyncWindowJoinRecordCursorFactory.class));
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("query must abort when the reducer reports a broken connection");
                } catch (CairoException e) {
                    Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION, e.getInterruptionReason());
                    TestUtils.assertContains(e.getFlyweightMessage(), "remote disconnected, query aborted");
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testWindowJoinChain() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            String expect = includePrevailing ?
                    replaceTimestampSuffix("""
                            ts\tsym\twindow_price1\twindow_price2
                            2023-01-01T09:00:00.000000Z\t\tnull\tnull
                            2023-01-01T09:01:00.000000Z\t\tnull\tnull
                            2023-01-01T09:02:00.000000Z\t\tnull\tnull
                            2023-01-01T09:03:00.000000Z\t\tnull\tnull
                            2023-01-01T09:04:00.000000Z\t\tnull\tnull
                            2023-01-01T09:05:00.000000Z\t\tnull\tnull
                            2023-01-01T09:06:00.000000Z\t\tnull\tnull
                            2023-01-01T09:07:00.000000Z\t\tnull\tnull
                            2023-01-01T09:08:00.000000Z\t\tnull\tnull
                            2023-01-01T09:09:00.000000Z\t\tnull\tnull
                            2023-01-01T09:10:00.000000Z\tTSLA\t800.0\t800.0
                            2023-01-01T09:11:00.000000Z\tTSLA\t400.5\t800.0
                            2023-01-01T09:12:00.000000Z\tAMZN\t1000.0\t1000.0
                            2023-01-01T09:13:00.000000Z\tAMZN\t500.5\t1501.5
                            2023-01-01T09:14:00.000000Z\tMETA\t1200.0\t1801.5
                            2023-01-01T09:15:00.000000Z\tMETA\t600.5\t1801.5
                            2023-01-01T09:16:00.000000Z\tTSLA\t401.5\t802.0
                            2023-01-01T09:17:00.000000Z\tAMZN\t501.5\t1002.0
                            2023-01-01T09:18:00.000000Z\tMETA\t601.5\t1202.0
                            2023-01-02T09:19:00.000000Z\tNFLX\t699.5\t699.5
                            """, leftTableTimestampType.getTypeName())
                    : replaceTimestampSuffix("""
                    ts	sym	window_price1	window_price2
                    2023-01-01T09:00:00.000000Z		null	null
                    2023-01-01T09:01:00.000000Z		null	null
                    2023-01-01T09:02:00.000000Z		null	null
                    2023-01-01T09:03:00.000000Z		null	null
                    2023-01-01T09:04:00.000000Z		null	null
                    2023-01-01T09:05:00.000000Z		null	null
                    2023-01-01T09:06:00.000000Z		null	null
                    2023-01-01T09:07:00.000000Z		null	null
                    2023-01-01T09:08:00.000000Z		null	null
                    2023-01-01T09:09:00.000000Z		null	null
                    2023-01-01T09:10:00.000000Z	TSLA	800.0	800.0
                    2023-01-01T09:11:00.000000Z	TSLA	400.5	800.0
                    2023-01-01T09:12:00.000000Z	AMZN	1000.0	1000.0
                    2023-01-01T09:13:00.000000Z	AMZN	500.5	1501.5
                    2023-01-01T09:14:00.000000Z	META	1200.0	1801.5
                    2023-01-01T09:15:00.000000Z	META	600.5	1801.5
                    2023-01-01T09:16:00.000000Z	TSLA	401.5	401.5
                    2023-01-01T09:17:00.000000Z	AMZN	501.5	501.5
                    2023-01-01T09:18:00.000000Z	META	601.5	601.5
                    2023-01-02T09:19:00.000000Z	NFLX	699.5	699.5
                    """, leftTableTimestampType.getTypeName());
            assertQuery("select t.ts, t.sym, sum(p.price) as window_price1, sum(p1.price) as window_price2 " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "window join prices p1 " +
                    "on (t.sym = p1.sym) " +
                    " range between 3 minute preceding and 3 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Window Fast Join\n" +
                            "      vectorized: true\n" +
                            "      symbol: t.sym=sym\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "180000000" : "180000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "180000000" : "180000000000") + " following\n" +
                            "        Async Window Fast Join workers: 1\n" +
                            "          vectorized: true\n" +
                            "          symbol: sym=sym\n" +
                            "          window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "          window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "            PageFrame\n" +
                            "                Row forward scan\n" +
                            "                Frame forward scan on: trades\n" +
                            "            PageFrame\n" +
                            "                Row forward scan\n" +
                            "                Frame forward scan on: prices\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "range: between 3m preceding and 3m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym"
                    )
                    .timestamp("ts")
                    .returns(expect);

            expect = includePrevailing ?
                    replaceTimestampSuffix("""
                            ts\tsym\twindow_price2
                            2023-01-01T09:00:00.000000Z\t\tnull
                            2023-01-01T09:01:00.000000Z\t\tnull
                            2023-01-01T09:02:00.000000Z\t\tnull
                            2023-01-01T09:03:00.000000Z\t\tnull
                            2023-01-01T09:04:00.000000Z\t\tnull
                            2023-01-01T09:05:00.000000Z\t\tnull
                            2023-01-01T09:06:00.000000Z\t\tnull
                            2023-01-01T09:07:00.000000Z\t\tnull
                            2023-01-01T09:08:00.000000Z\t\tnull
                            2023-01-01T09:09:00.000000Z\t\tnull
                            2023-01-01T09:10:00.000000Z\tTSLA\t800.0
                            2023-01-01T09:11:00.000000Z\tTSLA\t800.0
                            2023-01-01T09:12:00.000000Z\tAMZN\t1000.0
                            2023-01-01T09:13:00.000000Z\tAMZN\t1501.5
                            2023-01-01T09:14:00.000000Z\tMETA\t1801.5
                            2023-01-01T09:15:00.000000Z\tMETA\t1801.5
                            2023-01-01T09:16:00.000000Z\tTSLA\t802.0
                            2023-01-01T09:17:00.000000Z\tAMZN\t1002.0
                            2023-01-01T09:18:00.000000Z\tMETA\t1202.0
                            2023-01-02T09:19:00.000000Z\tNFLX\t699.5
                            """, leftTableTimestampType.getTypeName())
                    : replaceTimestampSuffix("""
                    ts	sym	window_price2
                    2023-01-01T09:00:00.000000Z		null
                    2023-01-01T09:01:00.000000Z		null
                    2023-01-01T09:02:00.000000Z		null
                    2023-01-01T09:03:00.000000Z		null
                    2023-01-01T09:04:00.000000Z		null
                    2023-01-01T09:05:00.000000Z		null
                    2023-01-01T09:06:00.000000Z		null
                    2023-01-01T09:07:00.000000Z		null
                    2023-01-01T09:08:00.000000Z		null
                    2023-01-01T09:09:00.000000Z		null
                    2023-01-01T09:10:00.000000Z	TSLA	800.0
                    2023-01-01T09:11:00.000000Z	TSLA	800.0
                    2023-01-01T09:12:00.000000Z	AMZN	1000.0
                    2023-01-01T09:13:00.000000Z	AMZN	1501.5
                    2023-01-01T09:14:00.000000Z	META	1801.5
                    2023-01-01T09:15:00.000000Z	META	1801.5
                    2023-01-01T09:16:00.000000Z	TSLA	401.5
                    2023-01-01T09:17:00.000000Z	AMZN	501.5
                    2023-01-01T09:18:00.000000Z	META	601.5
                    2023-01-02T09:19:00.000000Z	NFLX	699.5
                    """, leftTableTimestampType.getTypeName());
            assertQuery("select t.ts, t.sym, sum(p1.price) as window_price2 " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "window join prices p1 " +
                    "on (t.sym = p1.sym) " +
                    " range between 3 minute preceding and 3 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Window Fast Join\n" +
                            "      vectorized: true\n" +
                            "      symbol: t.sym=sym\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "180000000" : "180000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "180000000" : "180000000000") + " following\n" +
                            "        Async Window Fast Join workers: 1\n" +
                            "          vectorized: false\n" +
                            "          symbol: sym=sym\n" +
                            "          window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "          window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "            PageFrame\n" +
                            "                Row forward scan\n" +
                            "                Frame forward scan on: trades\n" +
                            "            PageFrame\n" +
                            "                Row forward scan\n" +
                            "                Frame forward scan on: prices\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "range: between 3m preceding and 3m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym"
                    )
                    .timestamp("ts")
                    .returns(expect);

            expect = replaceTimestampSuffix("""
                    ts	sym	window_price1	window_price2
                    2023-01-01T09:00:00.000000Z		null	null
                    2023-01-01T09:01:00.000000Z		null	null
                    2023-01-01T09:02:00.000000Z		null	null
                    2023-01-01T09:03:00.000000Z		null	null
                    2023-01-01T09:04:00.000000Z		null	null
                    2023-01-01T09:05:00.000000Z		null	null
                    2023-01-01T09:06:00.000000Z		null	null
                    2023-01-01T09:07:00.000000Z		null	null
                    2023-01-01T09:08:00.000000Z		399.5	null
                    2023-01-01T09:09:00.000000Z		800.0	null
                    2023-01-01T09:10:00.000000Z	TSLA	1299.5	null
                    2023-01-01T09:11:00.000000Z	TSLA	1400.5	null
                    2023-01-01T09:12:00.000000Z	AMZN	1599.5	null
                    2023-01-01T09:13:00.000000Z	AMZN	1700.5	null
                    2023-01-01T09:14:00.000000Z	META	1601.5	null
                    2023-01-01T09:15:00.000000Z	META	1503.5	null
                    2023-01-01T09:16:00.000000Z	TSLA	1504.5	null
                    2023-01-01T09:17:00.000000Z	AMZN	1103.0	null
                    2023-01-01T09:18:00.000000Z	META	601.5	null
                    2023-01-02T09:19:00.000000Z	NFLX	699.5	null
                    """, leftTableTimestampType.getTypeName());
            assertQuery("select t.ts, t.sym, sum(p.price) window_price1, sum(p1.price) as window_price2 " +
                    "from trades t " +
                    "window join prices p " +
                    "on (1 = 1) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "window join prices p1 " +
                    "on (0 = 1) " +
                    " range between 2 minute preceding and 2 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    ExtraNullColumnRecord\n" +
                            "        Async Window Join workers: 1\n" +
                            "          vectorized: true\n" +
                            "          window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "          window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "            PageFrame\n" +
                            "                Row forward scan\n" +
                            "                Frame forward scan on: trades\n" +
                            "            PageFrame\n" +
                            "                Row forward scan\n" +
                            "                Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "filter: false",
                            "values: [sum(price) AS window_price2]"
                    )
                    .timestamp("ts")
                    .returns(expect);

            expect = includePrevailing ?
                    replaceTimestampSuffix("""
                            ts	sym	window_price1	window_price2
                            2023-01-01T09:00:00.000000Z		null	null
                            2023-01-01T09:01:00.000000Z		null	null
                            2023-01-01T09:02:00.000000Z		null	null
                            2023-01-01T09:03:00.000000Z		null	null
                            2023-01-01T09:04:00.000000Z		null	null
                            2023-01-01T09:05:00.000000Z		null	null
                            2023-01-01T09:06:00.000000Z		null	null
                            2023-01-01T09:07:00.000000Z		null	null
                            2023-01-01T09:08:00.000000Z		null	null
                            2023-01-01T09:09:00.000000Z		null	null
                            2023-01-01T09:10:00.000000Z	TSLA	null	800.0
                            2023-01-01T09:11:00.000000Z	TSLA	null	800.0
                            2023-01-01T09:12:00.000000Z	AMZN	null	1000.0
                            2023-01-01T09:13:00.000000Z	AMZN	null	1000.0
                            2023-01-01T09:14:00.000000Z	META	null	1200.0
                            2023-01-01T09:15:00.000000Z	META	null	1801.5
                            2023-01-01T09:16:00.000000Z	TSLA	null	802.0
                            2023-01-01T09:17:00.000000Z	AMZN	null	1002.0
                            2023-01-01T09:18:00.000000Z	META	null	1202.0
                            2023-01-02T09:19:00.000000Z	NFLX	null	699.5
                            """, leftTableTimestampType.getTypeName())
                    : replaceTimestampSuffix("""
                    ts	sym	window_price1	window_price2
                    2023-01-01T09:00:00.000000Z		null	null
                    2023-01-01T09:01:00.000000Z		null	null
                    2023-01-01T09:02:00.000000Z		null	null
                    2023-01-01T09:03:00.000000Z		null	null
                    2023-01-01T09:04:00.000000Z		null	null
                    2023-01-01T09:05:00.000000Z		null	null
                    2023-01-01T09:06:00.000000Z		null	null
                    2023-01-01T09:07:00.000000Z		null	null
                    2023-01-01T09:08:00.000000Z		null	null
                    2023-01-01T09:09:00.000000Z		null	null
                    2023-01-01T09:10:00.000000Z	TSLA	null	800.0
                    2023-01-01T09:11:00.000000Z	TSLA	null	800.0
                    2023-01-01T09:12:00.000000Z	AMZN	null	1000.0
                    2023-01-01T09:13:00.000000Z	AMZN	null	1000.0
                    2023-01-01T09:14:00.000000Z	META	null	1200.0
                    2023-01-01T09:15:00.000000Z	META	null	1801.5
                    2023-01-01T09:16:00.000000Z	TSLA	null	401.5
                    2023-01-01T09:17:00.000000Z	AMZN	null	501.5
                    2023-01-01T09:18:00.000000Z	META	null	601.5
                    2023-01-02T09:19:00.000000Z	NFLX	null	699.5
                    """, leftTableTimestampType.getTypeName());
            assertQuery("select t.ts, t.sym, sum(p.price) window_price1, sum(p1.price) as window_price2 " +
                    "from trades t " +
                    "window join prices p " +
                    "on (1 = 0 and t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "window join prices p1 " +
                    "on (1 = 1 and t.sym = p1.sym) " +
                    " range between 2 minute preceding and 2 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Async Window Fast Join workers: 1\n" +
                            "      vectorized: true\n" +
                            "      symbol: t.sym=sym\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " following\n" +
                            "        ExtraNullColumnRecord\n" +
                            "            PageFrame\n" +
                            "                Row forward scan\n" +
                            "                Frame forward scan on: trades\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "condition: sym = sym",
                            "filter: false"
                    )
                    .timestamp("ts")
                    .returns(expect);

            // count is resolved to the first slave
            expect = replaceTimestampSuffix(
                    """
                            ts	sym	window_price1	window_price2	cnt
                            2023-01-01T09:00:00.000000Z		null	null	3
                            2023-01-01T09:01:00.000000Z		null	null	3
                            2023-01-01T09:02:00.000000Z		null	null	3
                            2023-01-01T09:03:00.000000Z		null	null	3
                            2023-01-01T09:04:00.000000Z		null	null	3
                            2023-01-01T09:05:00.000000Z		null	null	3
                            2023-01-01T09:06:00.000000Z		null	null	3
                            2023-01-01T09:07:00.000000Z		null	null	3
                            2023-01-01T09:08:00.000000Z		null	null	2
                            2023-01-01T09:09:00.000000Z		null	null	1
                            2023-01-01T09:10:00.000000Z	TSLA	399.5	400.5	2
                            2023-01-01T09:11:00.000000Z	TSLA	400.5	400.5	1
                            2023-01-01T09:12:00.000000Z	AMZN	499.5	500.5	2
                            2023-01-01T09:13:00.000000Z	AMZN	500.5	501.5	1
                            2023-01-01T09:14:00.000000Z	META	599.5	601.5	2
                            2023-01-01T09:15:00.000000Z	META	600.5	601.5	1
                            2023-01-01T09:16:00.000000Z	TSLA	401.5	401.5	1
                            2023-01-01T09:17:00.000000Z	AMZN	501.5	501.5	1
                            2023-01-01T09:18:00.000000Z	META	601.5	601.5	1
                            2023-01-02T09:19:00.000000Z	NFLX	699.5	699.5	1
                            """,
                    leftTableTimestampType.getTypeName()
            );
            assertQuery("select t.ts, t.sym, min(p.price) window_price1, max(p1.price) as window_price2, count() as cnt " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "window join prices p1 " +
                    "on (t.sym = p1.sym) " +
                    " range between 3 minute preceding and 3 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    Window Fast Join\n" +
                            "      vectorized: true\n" +
                            "      symbol: t.sym=sym\n" +
                            "      window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "180000000" : "180000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "      window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "180000000" : "180000000000") + " following\n" +
                            "        Async Window Fast Join workers: 1\n" +
                            "          vectorized: true\n" +
                            "          symbol: sym=sym\n" +
                            "          window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "          window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "            PageFrame\n" +
                            "                Row forward scan\n" +
                            "                Frame forward scan on: trades\n" +
                            "            PageFrame\n" +
                            "                Row forward scan\n" +
                            "                Frame forward scan on: prices\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "condition: sym = sym",
                            "values: [max(price) AS window_price2]"
                    )
                    .timestamp("ts")
                    .returns(expect);

            assertQuery("select t.ts, t.sym, sum(p1.price), p.price as window_price2 " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "window join prices p1 " +
                    "on (t.sym = p1.sym) " +
                    " range between 2 minute preceding and 2 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .noLeakCheck()
                    .fails(35, "WINDOW join cannot reference right table non-aggregate column: p.price");

            assertQuery("select t.ts, t.sym, sum(p1.price + p.price) as window_price2 " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "window join prices p1 " +
                    "on (t.sym = p1.sym) " +
                    " range between 2 minute preceding and 2 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .noLeakCheck()
                    .fails(20, "WINDOW join aggregate function cannot reference columns from multiple models");
        });
    }

    @Test
    public void testWindowJoinFailsOnConstantNonBooleanJoinFilter() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("select t.sym, t.price, t.ts, sum(p.price) sum_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on t.price-p.price " +
                    " range between 1 second preceding and 1 second following" + (includePrevailing ? " include prevailing;" : " exclude prevailing;"))
                    .noLeakCheck()
                    .fails(97, "boolean expression expected");
        });
    }

    @Test
    public void testWindowJoinFailsOnInvalidBoundaries() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();

            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 2 minute preceding and 4 minute preceding;")
                    .noLeakCheck()
                    .fails(150, "WINDOW join hi value cannot be less than lo value");
        });
    }

    @Test
    public void testWindowJoinFailsOnMasterColumnAggregate() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();

            assertQuery("select t.sym, t.price, t.ts, p.price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 second preceding and 1 second following" + (includePrevailing ? " include prevailing;" : " exclude prevailing;"))
                    .noLeakCheck()
                    .fails(29, "WINDOW join cannot reference right table non-aggregate column: p.price");
        });
    }

    @Test
    public void testWindowJoinFailsOnOutOfRangeStaticBound() throws Exception {
        // TimestampDriver.from(long, char) narrows to int for m/h/d/w and multiplies unchecked,
        // so a bound wider than the designated timestamp's units can carry came back as a
        // different width and the join then evaluated a frame nobody wrote. SqlOptimiser stores a
        // WINDOW JOIN PRECEDING bound positive, so on nanoseconds 300_000 days wraps past
        // Long.MAX_VALUE to +86_496 days rather than to a negative span (the negated form, and
        // with it the negative span, belongs to the plain RANGE frame); 4_294_967_296 days
        // narrows to exactly 0.
        //
        // WindowContextImpl.toTimestampUnits already refused this for a plain RANGE frame; the
        // four WINDOW JOIN conversion sites now share that one guard rather than carrying a
        // fourth copy of the arithmetic. The interval-pruning site is the worse of the two: its
        // converted bounds feed IntervalExtractor.merge, so a wrapped bound narrows
        // the slave scan interval and drops rows before evaluation.
        //
        // 300_000 days is in range for microseconds (ceiling 106_751_991 days), so pin the
        // nanosecond pairing to keep the assertion about the bound and not the parameterisation.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.NANO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.NANO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO master VALUES ('2024-01-01T02:00:00.000000000Z')");
            execute("INSERT INTO slave VALUES (1.0, '2024-01-01T01:00:00.000000000Z')");

            assertQuery("""
                    SELECT m.ts, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN 300_000 day PRECEDING AND 0 second FOLLOWING
                    EXCLUDE PREVAILING
                    """)
                    .noLeakCheck()
                    .fails(79, "RANGE frame start is out of range for the designated timestamp [width=300000 day, max=106751 day]");

            // Without a WHERE there is no pushed interval model, so the interval-pruning
            // conversion never runs and only the join site is covered. This variant pushes one,
            // which is the site whose bounds feed IntervalExtractor.merge and so narrow the slave
            // scan. It throws first, before the join site.
            assertQuery("""
                    SELECT m.ts, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN 300_000 day PRECEDING AND 0 second FOLLOWING
                    EXCLUDE PREVAILING
                    WHERE m.ts > '2024-01-01T00:00:00.000000000Z'
                    """)
                    .noLeakCheck()
                    .fails(79, "RANGE frame start is out of range for the designated timestamp [width=300000 day, max=106751 day]");
        });
    }

    @Test
    public void testWindowJoinFailsOnSlaveColumnsInFilter() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "where p.price > 10 " +
                    "order by t.ts, t.sym;")
                    .noLeakCheck()
                    .fails(195, "Invalid column: p.price");
        });
    }

    @Test
    public void testWindowJoinFailsOnWildcard() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("SELECT * FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING")
                    .noLeakCheck()
                    .fails(7, "WINDOW join cannot reference right table non-aggregate column: p.ts");
            assertQuery("SELECT p.*, sum(p.price) FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING")
                    .noLeakCheck()
                    .fails(7, "WINDOW join cannot reference right table non-aggregate column: p.ts");
        });
    }

    @Test
    public void testWindowJoinFailsWhenSlaveDoesNotSupportTimeFrames() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();

            final String filteredPrices = "(select * from prices where ts in '2023-01-01T09:03:00.000000Z' or ts = '2023-01-01T09:07:00.000000Z' and ts = '2023-01-01T09:08:00.000000Z')";
            final String query = "select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from (trades limit 5) t " +
                    "window join %s p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;";
            // the batch engine joins the rows of any right side, legacy those of a table that holds them
            execute("create table filtered_prices as " + filteredPrices + " timestamp(ts) partition by day");
            assertBatchSortsJoinSide(
                    query.formatted(filteredPrices),
                    82,
                    "right side of window join must be a table, not sub-query",
                    query.formatted("filtered_prices")
            );
        });
    }

    @Test
    public void testWindowJoinFailsWhenSlaveRedesignatesTimestamp() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT x v, (x * 43_200_000_000)::TIMESTAMP ts, (x * 43_200_000_000 + 172_800_000_000)::TIMESTAMP ts2 FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS (SELECT x l, (x * 43_200_000_000 + 100_000_000_000)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s2 AS (SELECT v, ts, ts2 FROM s) TIMESTAMP(ts2) PARTITION BY DAY");
            final String sql = "SELECT m.l, count(x.v) c FROM m WINDOW JOIN %s x RANGE BETWEEN 12 HOUR PRECEDING AND CURRENT ROW";
            // the batch engine sorts s by ts2, and legacy joins its rows stored by ts2
            assertBatchSortsJoinSide(
                    sql.formatted("(s TIMESTAMP(ts2))"),
                    sql.indexOf("WINDOW"),
                    "right side of window join must be a table, not sub-query",
                    sql.formatted("s2")
            );
        });
    }

    @Test
    public void testWindowJoinFailsWhenUnboundedIsUsed() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();

            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on t.sym = p.sym " +
                    " range between unbounded preceding and 1 day following" + (includePrevailing ? " include prevailing;" : " exclude prevailing;"))
                    .noLeakCheck()
                    .fails(135, "unbounded preceding/following is not supported in WINDOW joins");

            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on t.sym = p.sym " +
                    " range between 1 second preceding and unbounded following" + (includePrevailing ? " include prevailing;" : " exclude prevailing;"))
                    .noLeakCheck()
                    .fails(158, "unbounded preceding/following is not supported in WINDOW joins");

            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on t.sym = p.sym " +
                    " range between unbounded preceding and unbounded following" + (includePrevailing ? " include prevailing;" : " exclude prevailing;"))
                    .noLeakCheck()
                    .fails(135, "unbounded preceding/following is not supported in WINDOW joins");
        });
    }

    @Test
    public void testWindowJoinFilterTimestampFilter() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:05.000000Z', 'AX', 100.0),
                                ('1970-01-02T00:00:05.000000Z', 'AX', 200.0)
                            """
            );
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:04.000000Z', 'AX', 10.0),
                                ('1970-01-01T00:00:06.000000Z', 'AX', 20.0),
                                ('1970-01-02T00:00:04.000000Z', 'AX', 30.0),
                                ('1970-01-02T00:00:06.000000Z', 'AX', 40.0)
                            """
            );

            // With INCLUDE PREVAILING, the "prevailing" price (last price at or before the
            // trade timestamp) is included even if outside the window range. For the day-2
            // trade, the prevailing price is 20.0 (from 1970-01-01T00:00:06Z).
            String expectedDay2Price = includePrevailing ? "20.0" : "null";

            // Interval filter on the slave table.
            assertQuery("SELECT t.sym, t.qty, t.ts, sum(p.price) AS window_price " +
                    "FROM trades t " +
                    "WINDOW JOIN (prices WHERE ts IN '1970-01-01') p " +
                    "ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 2 second PRECEDING AND 2 second FOLLOWING " +
                    (includePrevailing ? "INCLUDE PREVAILING " : "EXCLUDE PREVAILING ") +
                    "ORDER BY t.ts, t.sym")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("sym\tqty\tts\twindow_price\n" +
                            "AX\t100.0\t1970-01-01T00:00:05.000000Z\t30.0\n" +
                            "AX\t200.0\t1970-01-02T00:00:05.000000Z\t" + expectedDay2Price + "\n");

            // Same query, but with reordered columns in the slave subquery.
            // This exercises SelectedConcurrentTimeFrameCursor.
            String query = "SELECT t.sym, t.qty, t.ts, sum(p.price) AS window_price, sum(p.price0) AS window_price0 " +
                    "FROM trades t " +
                    "WINDOW JOIN (SELECT price, price price0, sym, ts FROM prices WHERE ts IN '1970-01-01') p " +
                    "ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 2 second PRECEDING AND 2 second FOLLOWING " +
                    (includePrevailing ? "INCLUDE PREVAILING " : "EXCLUDE PREVAILING ") +
                    "ORDER BY t.ts, t.sym";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("sym\tqty\tts\twindow_price\twindow_price0\n" +
                            "AX\t100.0\t1970-01-01T00:00:05.000000Z\t30.0\t30.0\n" +
                            "AX\t200.0\t1970-01-02T00:00:05.000000Z\t" + expectedDay2Price + "\t" + expectedDay2Price + "\n");
        });
    }

    @Test
    public void testWindowJoinFilterTimestampFilterSequential() throws Exception {
        // Force the sequential (non-parallel) window join path to exercise
        // SelectedTimeFrameCursor.getTimestampIndex() which returns hardcoded 0.
        // When the slave subquery reorders columns so that the timestamp is NOT
        // at position 0, the helper's binary search reads the wrong column.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelWindowJoinEnabled(false);
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:05.000000Z', 'AX', 100.0),
                                ('1970-01-02T00:00:05.000000Z', 'AX', 200.0)
                            """
            );
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:04.000000Z', 'AX', 10.0),
                                ('1970-01-01T00:00:06.000000Z', 'AX', 20.0),
                                ('1970-01-02T00:00:04.000000Z', 'AX', 30.0),
                                ('1970-01-02T00:00:06.000000Z', 'AX', 40.0)
                            """
            );

            String expectedDay2Price = includePrevailing ? "20.0" : "null";

            // The sequential SelectedTimeFrameCursor.getTimestampIndex() returns hardcoded 0,
            // but the timestamp is at position 3 in the projection (price, price0, sym, ts).
            // The binary search reads the price column as a timestamp, producing wrong results.
            // With INCLUDE PREVAILING, the second row should return 20.0 (prevailing price
            // from day 1), but the buggy binary search returns null.
            assertQuery("SELECT t.sym, t.qty, t.ts, sum(p.price) AS window_price, sum(p.price0) AS window_price0 " +
                    "FROM trades t " +
                    "WINDOW JOIN (SELECT price, price price0, sym, ts FROM prices WHERE ts IN '1970-01-01') p " +
                    "ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 2 second PRECEDING AND 2 second FOLLOWING " +
                    (includePrevailing ? "INCLUDE PREVAILING " : "EXCLUDE PREVAILING ") +
                    "ORDER BY t.ts, t.sym")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tqty\tts\twindow_price\twindow_price0\n" +
                            "AX\t100.0\t1970-01-01T00:00:05.000000Z\t30.0\t30.0\n" +
                            "AX\t200.0\t1970-01-02T00:00:05.000000Z\t" + expectedDay2Price + "\t" + expectedDay2Price + "\n");
        });
    }

    @Test
    public void testWindowJoinInUnionBranches() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    """
                            INSERT INTO trades VALUES
                                ('1970-01-01T00:00:05.000000Z', 'AX', 100.0),
                                ('1970-01-02T00:00:05.000000Z', 'AX', 200.0)
                            """
            );
            execute(
                    """
                            INSERT INTO prices VALUES
                                ('1970-01-01T00:00:04.000000Z', 'AX', 10.0),
                                ('1970-01-01T00:00:06.000000Z', 'AX', 20.0),
                                ('1970-01-02T00:00:04.000000Z', 'AX', 30.0),
                                ('1970-01-02T00:00:06.000000Z', 'AX', 40.0)
                            """
            );
            assertQuery("""
                     SELECT sym, qty, ts, window_price FROM (
                         SELECT t.sym, t.qty, t.ts, sum(p.price) AS window_price
                         FROM trades t
                         WINDOW JOIN prices p ON (sym)
                             RANGE BETWEEN 2 second PRECEDING AND 2 second FOLLOWING
                         UNION ALL
                         SELECT t.sym, t.qty, t.ts, sum(p.price) AS window_price
                         FROM trades t
                         WINDOW JOIN prices p ON (sym)
                             RANGE BETWEEN 2 second PRECEDING AND 2 second FOLLOWING
                     )
                     ORDER BY ts, sym
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            sym	qty	ts	window_price
                            AX	100.0	1970-01-01T00:00:05.000000Z	30.0
                            AX	100.0	1970-01-01T00:00:05.000000Z	30.0
                            AX	200.0	1970-01-02T00:00:05.000000Z	90.0
                            AX	200.0	1970-01-02T00:00:05.000000Z	90.0
                            """);
        });
    }

    @Test
    public void testWindowJoinKeyedBothBoundsPreceding() throws Exception {
        // RANGE BETWEEN <lo> PRECEDING AND <hi> PRECEDING puts the whole window in the
        // master row's past, so the window's upper-bound offset (windowHi) is negative. The
        // single-threaded keyed (fast) factory sized its slave-index scan upper bound as
        // windowHi * INDEX_LOOKAHEAD; for a negative windowHi that lands BELOW the window's
        // own upper bound (masterTimestamp + windowHi) and drops the window's most recent
        // slave rows from the index, undercounting every aggregate. Both native and parquet
        // slaves undercount (differently), so the differential fuzzer flagged it as a storage
        // divergence. Cross-check the keyed WINDOW JOIN against a plain LEFT JOIN reference
        // (EXCLUDE PREVAILING) and across the single-threaded and parallel paths, for native
        // and parquet slaves; it undercounts on HEAD without the fix.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (sym SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices_pq (sym SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // Master rows every 30 min; slave rows every 20 min so each [M-4h, M-2h] window
            // (2 h wide) spans several slave rows, including ones the buggy index scan dropped.
            // Integer x keeps sum() order-independent so the oracle compares exactly.
            execute("INSERT INTO trades SELECT rnd_symbol('a','b','c'), " +
                    "timestamp_sequence('2024-01-01T08:00:00.000000Z', 30 * 60 * 1_000_000L) FROM long_sequence(60)");
            execute("INSERT INTO prices SELECT rnd_symbol('a','b','c'), rnd_long(0, 1000, 0), " +
                    "timestamp_sequence('2024-01-01T00:00:00.000000Z', 20 * 60 * 1_000_000L) FROM long_sequence(180)");
            execute("INSERT INTO prices_pq SELECT * FROM prices");
            execute("ALTER TABLE prices_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            // Independent oracle: a plain LEFT JOIN over the same [M-4h, M-2h] slave window,
            // which is exactly EXCLUDE PREVAILING semantics.
            sink.clear();
            printSql("SELECT t.sym, t.ts, sum(p.x) AS a0, count(p.x) AS a1 " +
                    "FROM trades t LEFT JOIN prices p " +
                    "ON t.sym = p.sym AND p.ts >= dateadd('h', -4, t.ts) AND p.ts <= dateadd('h', -2, t.ts) " +
                    "GROUP BY t.sym, t.ts ORDER BY t.sym, t.ts", sink);
            final String expected = sink.toString();
            assertNonVacuousOracle("both bounds preceding", expected);

            for (boolean parallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(parallel);
                for (String slave : new String[]{"prices", "prices_pq"}) {
                    final String q = "SELECT t.sym, t.ts, sum(p.x) AS a0, count(p.x) AS a1 " +
                            "FROM trades t WINDOW JOIN " + slave + " p ON (t.sym = p.sym) " +
                            "RANGE BETWEEN 4 HOURS PRECEDING AND 2 HOURS PRECEDING EXCLUDE PREVAILING " +
                            "ORDER BY t.sym, t.ts";
                    assertWindowJoinParallelism(q, parallel);
                    sink.clear();
                    printSql(q, sink);
                    TestUtils.assertEquals("parallel=" + parallel + " slave=" + slave, expected, sink);
                }
            }

            // INCLUDE PREVAILING has no simple plain-SQL oracle here; cross-check the
            // single-threaded and parallel keyed paths against each other, for native and parquet
            // slaves. Parity alone is not an oracle - two implementations agreeing on an empty or
            // all-null result agree trivially - so the serial side goes through the same
            // non-vacuity guard as the EXCLUDE oracle above, and each side asserts the route it
            // actually took. testWindowJoinKeyedIncludePrevailingAbsoluteOracle pins the values.
            for (String slave : new String[]{"prices", "prices_pq"}) {
                final String incl = "SELECT t.sym, t.ts, sum(p.x) AS a0, count(p.x) AS a1 " +
                        "FROM trades t WINDOW JOIN " + slave + " p ON (t.sym = p.sym) " +
                        "RANGE BETWEEN 4 HOURS PRECEDING AND 2 HOURS PRECEDING INCLUDE PREVAILING " +
                        "ORDER BY t.sym, t.ts";
                sqlExecutionContext.setParallelWindowJoinEnabled(false);
                assertWindowJoinParallelism(incl, false);
                sink.clear();
                printSql(incl, sink);
                final String single = sink.toString();
                assertNonVacuousOracle("include prevailing slave=" + slave, single);
                sqlExecutionContext.setParallelWindowJoinEnabled(true);
                assertWindowJoinParallelism(incl, true);
                sink.clear();
                printSql(incl, sink);
                TestUtils.assertEquals("include prevailing slave=" + slave, single, sink);
            }
        });
    }

    @Test
    public void testWindowJoinKeyedIncludePrevailingAbsoluteOracle() throws Exception {
        // The serial-vs-parallel INCLUDE PREVAILING differentials elsewhere in this class cannot say
        // WHAT the right answer is, only that two routes agree on it. This pins the answer.
        //
        // A prevailing row is folded in when the window holds no slave row, or when its first slave
        // row sits strictly after the window's lower bound; the row folded in is the last one before
        // that bound, and there is at most one of them. The fixture is small enough to work out by
        // hand, and the slave values are powers of two so every subset has a distinct sum - no
        // expected total can be reached by the wrong set of rows.
        //
        // One master row at 06:00 and slave rows at 00:00 (1), 01:00 (2), 04:00 (4) and 05:30 (8):
        //   [02:00, 04:00]  holds 04:00 only, which is after the bound -> folds in 01:00
        //   [02:00, 03:00]  holds nothing                              -> folds in 01:00
        //   [01:00, 04:00]  holds 01:00 exactly ON the bound           -> folds in nothing
        //   [22:00, 23:00] of the previous day: nothing in it and nothing before it -> nothing
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (sym SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices_pq (sym SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // Two symbols, and every gap in a's timeline holds a b row, so a prevailing lookup that
            // ignored the join key would fold one of b's rows in and miss every expectation below.
            execute("""
                    INSERT INTO trades VALUES
                        ('a', '2024-01-01T06:00:00.000000Z'),
                        ('b', '2024-01-01T06:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO prices VALUES
                        ('a', 1, '2024-01-01T00:00:00.000000Z'),
                        ('a', 2, '2024-01-01T01:00:00.000000Z'),
                        ('a', 4, '2024-01-01T04:00:00.000000Z'),
                        ('a', 8, '2024-01-01T05:30:00.000000Z'),
                        ('b', 64, '2024-01-01T00:30:00.000000Z'),
                        ('b', 16, '2024-01-01T02:30:00.000000Z'),
                        ('b', 32, '2024-01-01T03:15:00.000000Z')
                    """);
            execute("INSERT INTO prices_pq SELECT * FROM prices");
            execute("ALTER TABLE prices_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            // {window, EXCLUDE PREVAILING rows, INCLUDE PREVAILING rows}. Derived by hand: a's rows
            // are 1@00:00 2@01:00 4@04:00 8@05:30, b's are 64@00:30 16@02:30 32@03:15, both master
            // rows sit at 06:00. b has a row before every window, so its prevailing fold fires where
            // a's does not, and its values are the higher powers of two so no total is ambiguous.
            final String[][] cases = {
                    {
                            // [02:00, 04:00]. a: 4 in window, first row after the bound -> folds 2.
                            //                 b: 16 and 32 in window, first after the bound -> folds 64.
                            "RANGE BETWEEN 4 HOURS PRECEDING AND 2 HOURS PRECEDING",
                            "a\t2024-01-01T06:00:00.000000Z\t4\t1\n"
                                    + "b\t2024-01-01T06:00:00.000000Z\t48\t2\n",
                            "a\t2024-01-01T06:00:00.000000Z\t6\t2\n"
                                    + "b\t2024-01-01T06:00:00.000000Z\t112\t3\n"
                    },
                    {
                            // [02:00, 03:00]. a: empty -> folds 2. b: 16 in window -> folds 64.
                            "RANGE BETWEEN 4 HOURS PRECEDING AND 3 HOURS PRECEDING",
                            "a\t2024-01-01T06:00:00.000000Z\tnull\t0\n"
                                    + "b\t2024-01-01T06:00:00.000000Z\t16\t1\n",
                            "a\t2024-01-01T06:00:00.000000Z\t2\t1\n"
                                    + "b\t2024-01-01T06:00:00.000000Z\t80\t2\n"
                    },
                    {
                            // [01:00, 04:00]. a's first row sits exactly ON the bound, so a folds
                            // nothing and INCLUDE equals EXCLUDE; b's first row is after it, so b
                            // still folds 64. One window, both branches.
                            "RANGE BETWEEN 5 HOURS PRECEDING AND 2 HOURS PRECEDING",
                            "a\t2024-01-01T06:00:00.000000Z\t6\t2\n"
                                    + "b\t2024-01-01T06:00:00.000000Z\t48\t2\n",
                            "a\t2024-01-01T06:00:00.000000Z\t6\t2\n"
                                    + "b\t2024-01-01T06:00:00.000000Z\t112\t3\n"
                    },
                    {
                            // [22:00, 23:00] of the previous day: nothing in it and nothing before it,
                            // for either symbol.
                            "RANGE BETWEEN 8 HOURS PRECEDING AND 7 HOURS PRECEDING",
                            "a\t2024-01-01T06:00:00.000000Z\tnull\t0\n"
                                    + "b\t2024-01-01T06:00:00.000000Z\tnull\t0\n",
                            "a\t2024-01-01T06:00:00.000000Z\tnull\t0\n"
                                    + "b\t2024-01-01T06:00:00.000000Z\tnull\t0\n"
                    },
            };
            final String header = "sym\tts\ta0\ta1\n";
            for (String[] c : cases) {
                for (String prevailing : new String[]{"EXCLUDE PREVAILING", "INCLUDE PREVAILING"}) {
                    final String expected = header + ("EXCLUDE PREVAILING".equals(prevailing) ? c[1] : c[2]);
                    for (String slave : new String[]{"prices", "prices_pq"}) {
                        for (boolean parallel : new boolean[]{false, true}) {
                            sqlExecutionContext.setParallelWindowJoinEnabled(parallel);
                            final String q = "SELECT t.sym, t.ts, sum(p.x) AS a0, count(p.x) AS a1 " +
                                    "FROM trades t WINDOW JOIN " + slave + " p ON (t.sym = p.sym) " +
                                    c[0] + " " + prevailing + " ORDER BY t.sym, t.ts";
                            assertWindowJoinParallelism(q, parallel);
                            // sizeMayVary: the serial keyed route reports a concrete size while the
                            // parallel one reports -1, and this loop asserts both.
                            assertQuery(q).noLeakCheck().sizeMayVary().returns(expected);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testWindowJoinKeyedIndexAmortization() throws Exception {
        // The keyed (fast) factory amortizes the slave index: indexLookaheadHi() prefetches past the
        // window so following master rows reuse the index, and INDEX_COMPLETE stops rebuilding once
        // the index spans the rest of the slave. Rows alone cannot pin any of that - a rebuild
        // re-derives the same index from the same slave rows, so dropping the amortization keeps
        // every result identical and merely turns the join quadratic. Assert the rebuild count.
        Overrides.assumeLegacyEngine("Tests legacy WindowJoinFastRecordCursorFactory slave-index rebuild counter");
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (sym SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // Slave: one row per minute over 24 h. Master: one row per minute, starting 4 h in and
            // running 4 h past the slave's last row, so the master tail exercises INDEX_COMPLETE.
            execute("INSERT INTO prices SELECT 'a', x, " +
                    "timestamp_sequence('2024-01-01T00:00:00.000000Z', 60 * 1_000_000L) FROM long_sequence(1_440)");
            execute("INSERT INTO trades SELECT 'a', " +
                    "timestamp_sequence('2024-01-01T04:00:00.000000Z', 60 * 1_000_000L) FROM long_sequence(1_440)");
            sqlExecutionContext.setParallelWindowJoinEnabled(false);

            // Vectorized cursor. A 4 h window plus the lookahead margin gives a horizon several hours
            // past the window, so the index is rebuilt a handful of times over 1_440 master rows, and
            // the master tail past the slave's last row rebuilds nothing at all. Without the margin,
            // or without INDEX_COMPLETE, this climbs towards one rebuild per master row.
            assertIndexRebuildCount(
                    "SELECT t.ts, sum(p.x) FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                            "RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    5
            );

            // INCLUDE PREVAILING routes to a different cursor carrying its own copy of the rebuild gate.
            assertIndexRebuildCount(
                    "SELECT t.ts, sum(p.x) FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                            "RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW INCLUDE PREVAILING",
                    5
            );
        });
    }

    @Test
    public void testWindowJoinKeyedIndexAmortizationNonVectorized() throws Exception {
        // Companion to testWindowJoinKeyedIndexAmortization, which pins the slave-index rebuild count
        // only for the vectorized keyed cursor (WindowJoinFastVectRecordCursor, the INDEX_COMPLETE gate
        // in WindowJoinFastRecordCursorFactory) via sum(p.x) EXCLUDE/INCLUDE PREVAILING. The other three
        // keyed cursors each carry their own copy of that gate and were unpinned:
        //   - WindowJoinFastRecordCursor                            (non-vectorized, EXCLUDE)
        //   - WindowJoinWithPrevailingFastRecordCursor              (non-vectorized, INCLUDE)
        //   - WindowJoinWithPrevailingAndJoinFilterFastRecordCursor (non-vectorized, INCLUDE + join filter)
        // The gate is identical across all four - a rebuild re-derives the same index from the same slave
        // rows over the same lookahead horizon - so with the same slave (prices, one row/min from 00:00),
        // the same master timestamps (trades, one row/min from 04:00) and the same 4 h window, every shape
        // must rebuild exactly 5 times, matching the vectorized shape. Only the cursor shape differs, which
        // the rebuild gate is deliberately blind to.
        //
        // Two levers drive the query off the vectorized cursor: sum(p.x + t.m) reads a MASTER column t.m,
        // which the aggregate-vectorization check rejects; a join filter beyond the symbol equality forces
        // non-vectorization unconditionally. EXCLUDE vs INCLUDE PREVAILING and the presence of a join filter
        // then pick the exact cursor.
        Overrides.assumeLegacyEngine("Tests legacy WindowJoinFastRecordCursorFactory slave-index rebuild counter");
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            // trades gains a LONG column m so an aggregate can read a master column; m does not affect the
            // master timestamps or the slave, so the slave-index behavior - and the rebuild count - is
            // unchanged from testWindowJoinKeyedIndexAmortization.
            execute("CREATE TABLE trades (sym SYMBOL, m LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (sym SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO prices SELECT 'a', x, " +
                    "timestamp_sequence('2024-01-01T00:00:00.000000Z', 60 * 1_000_000L) FROM long_sequence(1_440)");
            execute("INSERT INTO trades SELECT 'a', x, " +
                    "timestamp_sequence('2024-01-01T04:00:00.000000Z', 60 * 1_000_000L) FROM long_sequence(1_440)");
            sqlExecutionContext.setParallelWindowJoinEnabled(false);

            // Each shape pins the route before it pins the count. assertIndexRebuildCount() can only see
            // WindowJoinFastRecordCursorFactory, which is the factory for all four cursors, and every shape
            // expects the same count of 5 - so a routing change that collapsed these onto one cursor would
            // leave the counts green and silently drop three cursors from coverage. The factory picks the
            // cursor from exactly three fields - vectorized, includePrevailing and whether a join filter
            // survived - and toPlan() renders all three, so the plan attributes pin the cursor exactly.
            // toPlan() emits "join filter:" only when joinFilter != null, so the no-filter shapes pin its
            // ABSENCE: assertsPlanContaining is positive-only, and without the negative half a routing
            // change that attached a join filter would leave them green on a different cursor. Both plan
            // assertions are terminal on the builder, so the negative one needs its own statement.

            // Disable window join decomposition so sum(p.x + t.m) stays on the non-vectorized cursors.
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "false");
            try {
                // Non-vectorized cursor, EXCLUDE PREVAILING (WindowJoinFastRecordCursor). sum(p.x + t.m) reads
                // master column t.m -> non-vectorized; EXCLUDE + no join filter routes here.
                final String excludeNoFilter = "SELECT t.ts, sum(p.x + t.m) FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                        "RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                assertQuery(excludeNoFilter).noLeakCheck().assertsPlanContaining("vectorized: false", "(exclude prevailing)");
                assertQuery(excludeNoFilter).noLeakCheck().assertsPlanNotContaining("join filter:");
                assertIndexRebuildCount(excludeNoFilter, 5);

                // Non-vectorized cursor, INCLUDE PREVAILING, no join filter (WindowJoinWithPrevailingFastRecordCursor).
                final String includeNoFilter = "SELECT t.ts, sum(p.x + t.m) FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                        "RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW INCLUDE PREVAILING";
                assertQuery(includeNoFilter).noLeakCheck().assertsPlanContaining("vectorized: false", "(include prevailing)");
                assertQuery(includeNoFilter).noLeakCheck().assertsPlanNotContaining("join filter:");
                assertIndexRebuildCount(includeNoFilter, 5);
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "true");
            }

            // Non-vectorized cursor, INCLUDE PREVAILING, WITH a join filter
            // (WindowJoinWithPrevailingAndJoinFilterFastRecordCursor). The extra ON predicate p.x > -1 (always
            // true, non-constant) is the join filter -> non-vectorized; it keeps every slave row, so the index
            // behavior is unchanged. The plan pin also asserts the filter stayed a JOIN filter: pushing it into
            // the slave scan would route this shape to the no-filter cursor above.
            final String includeWithFilter = "SELECT t.ts, sum(p.x) FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) AND p.x > -1 " +
                    "RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW INCLUDE PREVAILING";
            assertQuery(includeWithFilter).noLeakCheck()
                    .assertsPlanContaining("vectorized: false", "(include prevailing)", "join filter:");
            assertIndexRebuildCount(includeWithFilter, 5);

            // Same join filter, EXCLUDE PREVAILING: routes back to WindowJoinFastRecordCursor, which applies
            // the join filter inline. Pins that the join-filter path shares the same gate.
            final String excludeWithFilter = "SELECT t.ts, sum(p.x) FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) AND p.x > -1 " +
                    "RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            assertQuery(excludeWithFilter).noLeakCheck()
                    .assertsPlanContaining("vectorized: false", "(exclude prevailing)", "join filter:");
            assertIndexRebuildCount(excludeWithFilter, 5);
        });
    }

    @Test
    public void testWindowJoinKeyedIndexAmortizationOverEmptyWindows() throws Exception {
        // The index scan looks for its first slave row up to the lookahead horizon, not merely up to
        // the window's own upper bound. That distinction only shows when the window itself is empty:
        // every master row here sits before the slave's first row, so its 4 h window holds nothing and
        // aggregates to null. Searching only up to the window's upper bound finds no row, leaves the
        // index empty, and rebuilds again for the next master row - all 240 of them. Searching up to
        // the horizon finds the slave's first row, indexes it once, and every later master row reuses
        // it. Both produce the same 240 null rows, so only the rebuild count can tell them apart.
        Overrides.assumeLegacyEngine("Tests legacy WindowJoinFastRecordCursorFactory slave-index rebuild counter");
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (sym SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // Master runs 00:00-03:59, the slave only starts at 04:00: every master window is empty.
            execute("INSERT INTO trades SELECT 'a', " +
                    "timestamp_sequence('2024-01-01T00:00:00.000000Z', 60 * 1_000_000L) FROM long_sequence(240)");
            execute("INSERT INTO prices SELECT 'a', x, " +
                    "timestamp_sequence('2024-01-01T04:00:00.000000Z', 60 * 1_000_000L) FROM long_sequence(240)");
            sqlExecutionContext.setParallelWindowJoinEnabled(false);

            assertIndexRebuildCount(
                    "SELECT t.ts, sum(p.x) FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                            "RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    1
            );
        });
    }

    @Test
    public void testWindowJoinKeyedIndexAmortizationOverInteriorSlaveGap() throws Exception {
        // The rebuild gate credits lastSlaveTimestamp per INDEXED ROW rather than per SEARCHED
        // horizon, so a slave gap wider than the lookahead margin defeats it. The scan searches the
        // whole horizon, finds only the row before the gap, and credits that row's timestamp; every
        // following master row then sees masterTimestampHi > lastSlaveTimestamp and re-fires the
        // gate - slaveData.clear(), slaveAllocator.clear() and a full re-scan that finds nothing
        // new - once per master row. The index is valid up to the horizon it SEARCHED, not up to
        // the last row it happened to find. Both spellings return the same rows, so only the
        // rebuild count can tell them apart.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, m LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (sym SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // One slave row on 01-01, then a two-day gap. The two master groups make the index scan
            // end in each of the ways the credit has to be sound for:
            //   01-01 04:00-07:59 - findRowLo lands on the 00:00 row, then nextFrame() reports the
            //                       01-03 frame opens past the horizon;
            //   01-02 04:00-07:59 - window AND horizon sit wholly inside the gap, so findRowLo
            //                       returns Long.MIN_VALUE and an EMPTY index is credited a horizon.
            execute("INSERT INTO prices VALUES ('a', 1, '2024-01-01T00:00:00.000000Z')");
            execute("INSERT INTO prices SELECT 'a', x, " +
                    "timestamp_sequence('2024-01-03T00:00:00.000000Z', 60 * 1_000_000L) FROM long_sequence(240)");
            execute("INSERT INTO trades SELECT 'a', x, " +
                    "timestamp_sequence('2024-01-01T04:00:00.000000Z', 60 * 1_000_000L) FROM long_sequence(240)");
            execute("INSERT INTO trades SELECT 'a', x, " +
                    "timestamp_sequence('2024-01-02T04:00:00.000000Z', 60 * 1_000_000L) FROM long_sequence(240)");
            sqlExecutionContext.setParallelWindowJoinEnabled(false);

            // Rows first: crediting the horizon must not skip a rebuild that changes a result.
            // EXCLUDE PREVAILING - only the very first master row's window reaches the 00:00 slave
            // row; every other window is inside the gap.
            assertQuery("SELECT count() n, count(a0) c, sum(a0) s FROM (" +
                    "SELECT t.ts, sum(p.x) AS a0 FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("n\tc\ts\n480\t1\t1\n");

            // INCLUDE PREVAILING - the 00:00 row is the prevailing row for ALL 480 master rows, on
            // both sides of the gap. This is the assertion that would redden if the longer index
            // retention corrupted the prevailing lookup.
            assertQuery("SELECT count() n, count(a0) c, sum(a0) s FROM (" +
                    "SELECT t.ts, sum(p.x) AS a0 FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW INCLUDE PREVAILING)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("n\tc\ts\n480\t480\t480\n");

            // All four keyed cursors carry their own copy of the gate. The levers that pick each one
            // are the ones documented on testWindowJoinKeyedIndexAmortizationNonVectorized. Two
            // rebuilds: one per master group. Crediting the last indexed row instead gives 480.
            // Every shape expects the same count of 2 and shares one factory class, so each one pins
            // its route through the plan attributes before it pins the count.

            // Vectorized, EXCLUDE PREVAILING.
            final String vectExclude = "SELECT t.ts, sum(p.x) FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            assertQuery(vectExclude).noLeakCheck()
                    .withBatchPlanContaining("Window Join", "prevailing: exclude", "condition: sym = sym")
                    .assertsPlanContaining("vectorized: true", "(exclude prevailing)");
            if (!isBatchEngine()) {
                // LEGACY white-box slave-index rebuild counter on WindowJoinFastRecordCursorFactory.
                assertIndexRebuildCount(vectExclude, 2);
            }

            // Vectorized, INCLUDE PREVAILING.
            final String vectInclude = "SELECT t.ts, sum(p.x) FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW INCLUDE PREVAILING";
            assertQuery(vectInclude).noLeakCheck()
                    .withBatchPlanContaining("Window Join", "prevailing: include", "condition: sym = sym")
                    .assertsPlanContaining("vectorized: true", "(include prevailing)");
            if (!isBatchEngine()) {
                // LEGACY white-box slave-index rebuild counter on WindowJoinFastRecordCursorFactory.
                assertIndexRebuildCount(vectInclude, 2);
            }

            // Disable window join decomposition so sum(p.x + t.m) stays on the non-vectorized cursors.
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "false");
            try {
                // Non-vectorized, EXCLUDE PREVAILING (sum reads master column t.m).
                final String excludeNoFilter = "SELECT t.ts, sum(p.x + t.m) FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                        "RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                assertQuery(excludeNoFilter).noLeakCheck()
                        .withBatchPlanContaining("Window Join", "prevailing: exclude", "condition: sym = sym")
                        .assertsPlanContaining("vectorized: false", "(exclude prevailing)");
                assertQuery(excludeNoFilter).noLeakCheck()
                        .withBatchPlanNotContaining("filter:")
                        .assertsPlanNotContaining("join filter:");
                if (!isBatchEngine()) {
                    // LEGACY white-box slave-index rebuild counter on WindowJoinFastRecordCursorFactory.
                    assertIndexRebuildCount(excludeNoFilter, 2);
                }

                // Non-vectorized, INCLUDE PREVAILING, no join filter.
                final String includeNoFilter = "SELECT t.ts, sum(p.x + t.m) FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                        "RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW INCLUDE PREVAILING";
                assertQuery(includeNoFilter).noLeakCheck()
                        .withBatchPlanContaining("Window Join", "prevailing: include", "condition: sym = sym")
                        .assertsPlanContaining("vectorized: false", "(include prevailing)");
                assertQuery(includeNoFilter).noLeakCheck()
                        .withBatchPlanNotContaining("filter:")
                        .assertsPlanNotContaining("join filter:");
                if (!isBatchEngine()) {
                    // LEGACY white-box slave-index rebuild counter on WindowJoinFastRecordCursorFactory.
                    assertIndexRebuildCount(includeNoFilter, 2);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "true");
            }

            // Non-vectorized, INCLUDE PREVAILING, with a join filter.
            final String includeWithFilter = "SELECT t.ts, sum(p.x) FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) AND p.x > -1 " +
                    "RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW INCLUDE PREVAILING";
            assertQuery(includeWithFilter).noLeakCheck()
                    .withBatchPlanContaining("Window Join", "prevailing: include", "condition: sym = sym", "filter: x > -1")
                    .assertsPlanContaining("vectorized: false", "(include prevailing)", "join filter:");
            if (!isBatchEngine()) {
                // LEGACY white-box slave-index rebuild counter on WindowJoinFastRecordCursorFactory.
                assertIndexRebuildCount(includeWithFilter, 2);
            }
        });
    }

    @Test
    public void testWindowJoinKeyedIndexReuseAcrossMasterRows() throws Exception {
        // The single-threaded keyed (fast) factory prefetches slave rows past the window so that
        // the following master rows reuse the per-symbol index instead of rebuilding it. It sized
        // that prefetch margin from windowHi alone, so a window ending at or before the current row
        // (windowHi <= 0) got no margin at all and rebuilt the index for every master row - correct,
        // but O(master rows x window rows). The margin now comes from the window's span, so these
        // shapes finally reuse the index; that reuse path was previously unreachable for them.
        // Master rows are dense relative to the window, so the index is reused many times per
        // rebuild. Cross-check against a plain LEFT JOIN oracle (EXCLUDE PREVAILING semantics),
        // for native and parquet slaves, on the single-threaded and parallel paths.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (sym SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices_pq (sym SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // Master rows every 5 min, slave rows every minute: a 4 h window holds ~240 slave rows,
            // and the index survives ~48 master rows per rebuild. Integer x keeps sum() exact.
            execute("INSERT INTO trades SELECT rnd_symbol('a','b','c'), " +
                    "timestamp_sequence('2024-01-01T08:00:00.000000Z', 5 * 60 * 1_000_000L) FROM long_sequence(400)");
            execute("INSERT INTO prices SELECT rnd_symbol('a','b','c'), rnd_long(0, 1000, 0), " +
                    "timestamp_sequence('2024-01-01T00:00:00.000000Z', 60 * 1_000_000L) FROM long_sequence(2_000)");
            execute("INSERT INTO prices_pq SELECT * FROM prices");
            execute("ALTER TABLE prices_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            // windowHi < 0 (past-only) and windowHi == 0 (ends at the current row) - the two shapes
            // that used to rebuild the index per master row.
            final String[][] windows = {
                    {"RANGE BETWEEN 4 HOURS PRECEDING AND 2 HOURS PRECEDING", "p.ts <= dateadd('h', -2, t.ts)"},
                    {"RANGE BETWEEN 4 HOURS PRECEDING AND CURRENT ROW", "p.ts <= t.ts"},
            };
            for (String[] window : windows) {
                sink.clear();
                printSql("SELECT t.sym, t.ts, sum(p.x) AS a0, count(p.x) AS a1 " +
                        "FROM trades t LEFT JOIN prices p " +
                        "ON t.sym = p.sym AND p.ts >= dateadd('h', -4, t.ts) AND " + window[1] + " " +
                        "GROUP BY t.sym, t.ts ORDER BY t.sym, t.ts", sink);
                final String expected = sink.toString();
                assertNonVacuousOracle(window[0], expected);

                for (boolean parallel : new boolean[]{false, true}) {
                    sqlExecutionContext.setParallelWindowJoinEnabled(parallel);
                    for (String slave : new String[]{"prices", "prices_pq"}) {
                        final String q = "SELECT t.sym, t.ts, sum(p.x) AS a0, count(p.x) AS a1 " +
                                "FROM trades t WINDOW JOIN " + slave + " p ON (t.sym = p.sym) " +
                                window[0] + " EXCLUDE PREVAILING " +
                                "ORDER BY t.sym, t.ts";
                        assertWindowJoinParallelism(q, parallel);
                        sink.clear();
                        printSql(q, sink);
                        TestUtils.assertEquals(
                                window[0] + " parallel=" + parallel + " slave=" + slave,
                                expected,
                                sink
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testWindowJoinKeyedIndexReuseWhenSlaveExhausted() throws Exception {
        // The single-threaded keyed (fast) factory rebuilds its per-symbol index whenever the
        // window reaches past the last slave row it has indexed. Two shapes used to defeat that
        // gate and rebuild the index for every master row:
        //   - the master runs past the end of the slave table, so the index scan runs out of slave
        //     rows and the last indexed timestamp stops advancing (the whole windowHi-wide tail);
        //   - the window holds no slave row at all - a master row before the slave's first row, or
        //     a window inside a slave gap - so the vectorized cursor, which looked no further than
        //     the window's own upper bound, indexed nothing.
        // Both now index everything up to the index horizon and mark the index complete once the
        // slave runs out, so the index is reused instead. The master here starts 6 h before the
        // slave's first row, crosses a 4 h slave gap and ends 5 h past the slave's last row, so it
        // exercises both shapes plus the gap the index scan must not mistake for the end of the
        // slave. Results must not move: cross-check against a plain LEFT JOIN oracle (EXCLUDE
        // PREVAILING semantics) and, for INCLUDE PREVAILING, against the parallel path, for native
        // and parquet slaves.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, m LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (sym SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices_pq (sym SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // Master rows every 5 min over 41 h. Slave rows every minute over 06:00-22:00 on day 1
            // and 02:00-12:00 on day 2: the 4 h gap straddles the partition boundary, so the index
            // scan also stops on "the next frame starts past the index horizon" - which does NOT
            // complete the index, and drops the whole second partition from the aggregates if it is
            // mistaken for the slave running out of rows.
            // Integer x keeps sum() order-independent so the oracle compares exactly.
            execute("INSERT INTO trades SELECT rnd_symbol('a','b','c'), rnd_long(0, 10, 0), " +
                    "timestamp_sequence('2024-01-01T00:00:00.000000Z', 5 * 60 * 1_000_000L) FROM long_sequence(500)");
            execute("INSERT INTO prices SELECT rnd_symbol('a','b','c'), rnd_long(0, 1000, 0), " +
                    "timestamp_sequence('2024-01-01T06:00:00.000000Z', 60 * 1_000_000L) FROM long_sequence(961)");
            execute("INSERT INTO prices SELECT rnd_symbol('a','b','c'), rnd_long(0, 1000, 0), " +
                    "timestamp_sequence('2024-01-02T02:00:00.000000Z', 60 * 1_000_000L) FROM long_sequence(601)");
            execute("INSERT INTO prices_pq SELECT * FROM prices");
            execute("ALTER TABLE prices_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            // window clause, and the slave interval it selects, for the LEFT JOIN oracle
            final String[][] windows = {
                    {"RANGE BETWEEN CURRENT ROW AND 4 HOURS FOLLOWING", "p.ts >= t.ts AND p.ts <= dateadd('h', 4, t.ts)"},
                    {"RANGE BETWEEN 4 HOURS PRECEDING AND 4 HOURS FOLLOWING", "p.ts >= dateadd('h', -4, t.ts) AND p.ts <= dateadd('h', 4, t.ts)"},
                    {"RANGE BETWEEN 4 HOURS PRECEDING AND 2 HOURS PRECEDING", "p.ts >= dateadd('h', -4, t.ts) AND p.ts <= dateadd('h', -2, t.ts)"},
            };
            // Aggregate and join filter, chosen to route through each of the four keyed cursors:
            // sum(p.x) is batch-computable, so it takes the vectorized cursor; sum(p.x + t.m) reads
            // a master column, which the vectorized path cannot batch; a join filter (always true
            // here, so the oracle holds) forces the join-filter cursors.
            final String[][] shapes = {
                    {"sum(p.x)", ""},
                    {"sum(p.x + t.m)", ""},
                    {"sum(p.x)", " AND p.x > -1"},
            };
            for (String[] window : windows) {
                for (String[] shape : shapes) {
                    sink.clear();
                    printSql("SELECT t.sym, t.ts, " + shape[0] + " AS a0 " +
                            "FROM trades t LEFT JOIN prices p " +
                            "ON t.sym = p.sym AND " + window[1] + shape[1] + " " +
                            "GROUP BY t.sym, t.ts ORDER BY t.sym, t.ts", sink);
                    final String expected = sink.toString();
                    assertNonVacuousOracle(window[0] + " " + shape[0], expected);

                    final String prefix = window[0] + " " + shape[0] + shape[1];
                    for (String slave : new String[]{"prices", "prices_pq"}) {
                        for (boolean parallel : new boolean[]{false, true}) {
                            sqlExecutionContext.setParallelWindowJoinEnabled(parallel);
                            final String q = "SELECT t.sym, t.ts, " + shape[0] + " AS a0 " +
                                    "FROM trades t WINDOW JOIN " + slave + " p ON (t.sym = p.sym)" + shape[1] + " " +
                                    window[0] + " EXCLUDE PREVAILING ORDER BY t.sym, t.ts";
                            assertWindowJoinParallelism(q, parallel);
                            sink.clear();
                            printSql(q, sink);
                            TestUtils.assertEquals(prefix + " parallel=" + parallel + " slave=" + slave, expected, sink);
                        }

                        // INCLUDE PREVAILING has no simple plain-SQL oracle; cross-check the
                        // single-threaded and parallel keyed paths against each other. Only the
                        // former rebuilds the index per master row, so they diverge if the index is
                        // marked complete too early. Parity alone is not an oracle, so the serial
                        // side also goes through the non-vacuity guard and each side asserts its
                        // route; testWindowJoinKeyedIncludePrevailingAbsoluteOracle pins the values.
                        final String incl = "SELECT t.sym, t.ts, " + shape[0] + " AS a0 " +
                                "FROM trades t WINDOW JOIN " + slave + " p ON (t.sym = p.sym)" + shape[1] + " " +
                                window[0] + " INCLUDE PREVAILING ORDER BY t.sym, t.ts";
                        sqlExecutionContext.setParallelWindowJoinEnabled(false);
                        assertWindowJoinParallelism(incl, false);
                        sink.clear();
                        printSql(incl, sink);
                        final String single = sink.toString();
                        assertNonVacuousOracle(prefix + " include prevailing slave=" + slave, single);
                        sqlExecutionContext.setParallelWindowJoinEnabled(true);
                        assertWindowJoinParallelism(incl, true);
                        sink.clear();
                        printSql(incl, sink);
                        TestUtils.assertEquals(prefix + " include prevailing slave=" + slave, single, sink);
                    }
                }
            }
        });
    }

    @Test
    public void testWindowJoinMasterTimestampMultiIntervalWhere() throws Exception {
        // A master designated-timestamp predicate that extracts to MULTIPLE disjoint intervals
        // (t.ts != literal, NOT BETWEEN, OR of ranges) must not collapse the slave page-frame scan
        // to a single range. The slave scan derived from the master interval is the UNION of the
        // per-master-range offsets, not their intersection; intersecting empties the slave frame and
        // returns null aggregates. Every predicate below excludes only timestamps absent from the
        // data, so it is a logical no-op and must match the predicate-free baseline. Cross-checked
        // for the keyed (fast) and non-keyed (general) shapes, parallel and single-threaded.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (sym SYMBOL, x DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO trades VALUES ('a','2024-01-01T12:00:00.000000Z'), ('a','2024-01-01T13:00:00.000000Z')");
            execute("INSERT INTO prices VALUES " +
                    "('a',10.0,'2024-01-01T10:30:00.000000Z'), ('a',20.0,'2024-01-01T11:00:00.000000Z'), " +
                    "('a',30.0,'2024-01-01T11:40:00.000000Z'), ('a',40.0,'2024-01-01T12:40:00.000000Z')");

            final String prevailing = includePrevailing ? " INCLUDE PREVAILING" : " EXCLUDE PREVAILING";
            // keyed (fast factory) and non-keyed (general factory) shapes
            final String[] onClauses = {" ON (t.sym = p.sym)", ""};
            // master-only predicates that each extract to multiple disjoint intervals while excluding
            // only timestamps that are absent from the data, so they are logical no-ops
            final String[] predicates = {
                    "t.ts != '2020-01-01T00:00:00.000000Z'::TIMESTAMP",
                    "'2020-01-01T00:00:00.000000Z'::TIMESTAMP != t.ts",
                    "t.ts NOT BETWEEN '2019-01-01T00:00:00.000000Z'::TIMESTAMP AND '2020-01-01T00:00:00.000000Z'::TIMESTAMP",
                    "t.ts < '2019-01-01T00:00:00.000000Z'::TIMESTAMP OR t.ts > '2020-01-01T00:00:00.000000Z'::TIMESTAMP",
            };
            for (boolean parallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(parallel);
                for (String on : onClauses) {
                    final String baseQuery = "SELECT t.sym, avg(p.x) AS a0 FROM trades t WINDOW JOIN prices p" + on +
                            " RANGE BETWEEN 120 MINUTES PRECEDING AND 30 MINUTES PRECEDING" + prevailing +
                            " ORDER BY t.sym, a0";
                    sink.clear();
                    printSql(baseQuery, sink);
                    final String expected = sink.toString();
                    // The baseline is itself a WINDOW JOIN, so this comparison alone is a self-check: the
                    // bug it pins produces null aggregates, and a break that nulls both arms would pass.
                    // Pin the baseline absolutely. avg over [ts-120m, ts-30m] is 15.0 for the 12:00 master
                    // row (prices at 10:30 and 11:00) and 25.0 for the 13:00 one (11:00 and 11:40).
                    // INCLUDE PREVAILING carries the 11:00 row, which is already in-window, so both
                    // prevailing modes land on the same rows.
                    TestUtils.assertEquals(
                            "baseline drifted (parallel=" + parallel + ", on='" + on + "')",
                            "sym\ta0\na\t15.0\na\t25.0\n",
                            expected
                    );
                    for (String pred : predicates) {
                        final String query = "SELECT t.sym, avg(p.x) AS a0 FROM trades t WINDOW JOIN prices p" + on +
                                " RANGE BETWEEN 120 MINUTES PRECEDING AND 30 MINUTES PRECEDING" + prevailing +
                                " WHERE " + pred + " ORDER BY t.sym, a0";
                        assertWindowJoinParallelism(query, parallel);
                        sink.clear();
                        printSql(query, sink);
                        TestUtils.assertEquals(query + " (parallel=" + parallel + ")", expected, sink);
                    }
                }
            }

        });
    }

    @Test
    public void testWindowJoinMixedPrecisionBoundSurvivesIntervalPruning() throws Exception {
        // The interval-pruning conversion used to run even when
        // RuntimeIntervalModelBuilder.merge() would discard its result, which it does whenever
        // the master model's timestamp type differs from the slave builder's. 110_000 days sits
        // inside the microsecond ceiling of 106_751_991 that governs this frame but past the
        // nanosecond one of 106_751, so range-checking the pruning site against the slave's type
        // rejected a frame the join evaluates correctly - and only when a WHERE created a pushed
        // interval model, so the very same query compiled fine without one. The block now
        // applies merge()'s own type precondition and skips instead.
        //
        // Timestamp types come from the DDL here, so run this once rather than per parameter.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO master VALUES ('2024-01-02T02:00:00.000000Z')");
            execute("INSERT INTO slave VALUES (1.5, '2024-01-02T01:00:00.000000000Z')");

            assertQuery("""
                    SELECT m.ts, sum(s.val) AS agg
                    FROM master m
                    WINDOW JOIN slave s
                    RANGE BETWEEN 110_000 day PRECEDING AND 0 second FOLLOWING
                    EXCLUDE PREVAILING
                    WHERE m.ts > '2024-01-01T00:00:00.000000Z'
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            ts\tagg
                            2024-01-02T02:00:00.000000Z\t1.5
                            """);

        });
    }

    @Test
    public void testWindowJoinNestedUnderOtherJoin() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE instruments (id INT, tag SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (instrument_id INT, price DOUBLE, tag SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes (price DOUBLE, tag SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO instruments VALUES
                    (1, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2, 'B', '2024-01-02T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 10.0, 'A', '2024-01-01T00:01:00.000000Z'),
                    (1, 11.0, 'A', '2024-01-01T00:02:00.000000Z'),
                    (2, 20.0, 'B', '2024-01-02T00:01:00.000000Z')
                    """);
            execute("""
                    INSERT INTO quotes VALUES
                    (9.5, 'A', '2024-01-01T00:00:30.000000Z'),
                    (10.5, 'A', '2024-01-01T00:01:30.000000Z'),
                    (19.0, 'B', '2024-01-02T00:00:30.000000Z')
                    """);
            assertQuery("""
                     SELECT i.id, sub.sum
                     FROM instruments i
                     JOIN (
                         SELECT sum(t.price + q.price) AS sum, t.instrument_id
                         FROM trades t
                         WINDOW JOIN quotes q ON tag
                             RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW
                     ) sub ON sub.instrument_id = i.id
                     ORDER BY i.id, sub.sum
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id	sum
                            1	19.5
                            1	42.0
                            2	39.0
                            """);
        });
    }

    @Test
    public void testWindowJoinNestedUnderOtherJoinTwoLevelsDeep() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE categories (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE instruments (id INT, category_id INT, tag SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (instrument_id INT, price DOUBLE, tag SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes (price DOUBLE, tag SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO categories VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-02T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO instruments VALUES
                    (1, 1, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2, 2, 'B', '2024-01-02T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 10.0, 'A', '2024-01-01T00:01:00.000000Z'),
                    (1, 11.0, 'A', '2024-01-01T00:02:00.000000Z'),
                    (2, 20.0, 'B', '2024-01-02T00:01:00.000000Z')
                    """);
            execute("""
                    INSERT INTO quotes VALUES
                    (9.5, 'A', '2024-01-01T00:00:30.000000Z'),
                    (10.5, 'A', '2024-01-01T00:01:30.000000Z'),
                    (19.0, 'B', '2024-01-02T00:00:30.000000Z')
                    """);
            assertQuery("""
                     SELECT c.id AS category_id, sub1.sum
                     FROM categories c
                     JOIN (
                         SELECT i.category_id, sub2.sum
                         FROM instruments i
                         JOIN (
                             SELECT sum(t.price + q.price) AS sum, t.instrument_id
                             FROM trades t
                             WINDOW JOIN quotes q ON tag
                                 RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW
                         ) sub2 ON sub2.instrument_id = i.id
                     ) sub1 ON sub1.category_id = c.id
                     ORDER BY c.id, sub1.sum
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category_id	sum
                            1	19.5
                            1	42.0
                            2	39.0
                            """);
        });
    }

    @Test
    public void testWindowJoinNoOtherCondition() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', -1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on p.ts >= dateadd('m', -2, t.ts) AND p.ts <= dateadd('m', -1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on p.ts <= dateadd('m', -2, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }

            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    " range between 2 minute preceding and 1 minute preceding " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts;")
                    .withPlan("Async Window Join workers: 1\n" +
                            "  vectorized: true\n" +
                            "  window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "  window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: trades\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between 2m preceding and 1m preceding",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "values: [sum(price) AS window_price]"
                    )
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(sink);

            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on p.ts >= dateadd('m', -3, t.ts) AND p.ts <= dateadd('m', -2, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on p.ts >= dateadd('m', -3, t.ts) AND p.ts <= dateadd('m', -2, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on p.ts <= dateadd('m', -3, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    " range between 3 minute preceding and 2 minute preceding " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts;")
                    .withPlan("Async Window Join workers: 1\n" +
                            "  vectorized: true\n" +
                            "  window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "180000000" : "180000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "  window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "120000000" : "120000000000") + " preceding\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: trades\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between 3m preceding and 2m preceding",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "values: [sum(price) AS window_price]"
                    )
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(sink);

            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price) window_price, count() as cnt " +
                        "from (select * from trades where price < 300) t " +
                        "left join prices p " +
                        "on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                with t as (select * from trades where price < 300)
                                select sym,price,ts, sum(price1) window_price,count() as cnt from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from t
                                            left join prices p
                                            on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from t
                                            join prices p
                                            on p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price, count() as cnt " +
                    "from trades t " +
                    "window join prices p " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    " where t.price < 300 " +
                    "order by t.ts;")
                    .withPlan("Async Window Join workers: 1\n" +
                            "  vectorized: true\n" +
                            "  window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "  window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "  master filter: price<300\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: trades\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Window Join",
                            "range: between 1m preceding and 1m following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "filter: price < 300"
                    )
                    .timestamp("ts")
                    .noRandomAccess()
                    // Same zero-row master filter as the two assertions above.
                    .noCircuitBreakerCheck()
                    .returns(sink);
        });
    }

    @Test
    public void testWindowJoinOrderByDescAsyncFast() throws Exception {
        // Tests AsyncWindowJoinFastRecordCursorFactory with ORDER BY ts DESC
        // Factory selection: parallel enabled (default), symbol join condition, no LIMIT
        assertMemoryLeak(() -> {
            prepareTable();
            final String nanoZeros = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "" : "000";
            final String prevailing = includePrevailing ? "include" : "exclude";

            if (!includePrevailing) {
                printSql(
                        "select t.sym, t.price, t.ts, sum(p.price) window_price " +
                                "from trades t " +
                                "left join prices p " +
                                "on (t.sym = p.sym) " +
                                " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                                "order by t.ts desc;",
                        sink
                );
            } else {
                printSql(
                        """
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts desc;
                                """,
                        sink
                );
            }
            assertQuery(String.format(
                    """
                            SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price
                            FROM trades t
                            WINDOW JOIN prices p
                            ON (t.sym = p.sym)
                              RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING %s PREVAILING
                            ORDER BY t.ts DESC
                            """,
                    prevailing
            ))
                    .withPlan(String.format("""
                                    Encode sort
                                      keys: [ts desc]
                                        Async Window Fast Join workers: 1
                                          vectorized: true
                                          symbol: sym=sym
                                          window lo: 60000000%1$s preceding (%2$s prevailing)
                                          window hi: 60000000%1$s following
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: trades
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: prices
                                    """,
                            nanoZeros,
                            prevailing
                    ))
                    .withBatchPlanContaining("Sort", "keys: [ts desc]", "Window Join", "prevailing: " + prevailing, "condition: sym = sym")
                    .timestampDesc("ts")
                    .returns(sink);
        });
    }

    @Test
    public void testWindowJoinOrderByDescAsyncNonFast() throws Exception {
        // Tests AsyncWindowJoinRecordCursorFactory with ORDER BY ts DESC
        // Factory selection: parallel enabled (default), no symbol join condition, no LIMIT
        assertMemoryLeak(() -> {
            prepareTable();
            final String nanoZeros = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "" : "000";
            final String prevailing = includePrevailing ? "include" : "exclude";

            if (!includePrevailing) {
                printSql(
                        "select t.sym, t.price, t.ts, sum(p.price) window_price " +
                                "from trades t " +
                                "left join prices p " +
                                "on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                                "order by t.ts desc;",
                        sink
                );
            } else {
                printSql(
                        """
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from trades t
                                            left join prices p
                                            on p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts
                                        ) order by ts
                                )
                                order by ts desc;
                                """,
                        sink
                );
            }
            assertQuery(String.format(
                    """
                            SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price
                            FROM trades t
                            WINDOW JOIN prices p
                              RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING %s PREVAILING
                            ORDER BY t.ts DESC, t.sym
                            """,
                    prevailing
            ))
                    .withPlan(String.format(
                            """
                                    Encode sort
                                      keys: [ts desc, sym]
                                        Async Window Join workers: 1
                                          vectorized: true
                                          window lo: 60000000%1$s preceding (%2$s prevailing)
                                          window hi: 60000000%1$s following
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: trades
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: prices
                                    """,
                            nanoZeros,
                            prevailing
                    ))
                    .withBatchPlanContaining("Sort", "keys: [ts desc, sym]", "Window Join", "prevailing: " + prevailing)
                    .timestampDesc("ts")
                    .returns(sink);
        });
    }

    @Test
    public void testWindowJoinOrderByDescNonAsyncFast() throws Exception {
        // Tests WindowJoinFastRecordCursorFactory with ORDER BY ts DESC
        // Factory selection: LIMIT on master forces non-async, symbol join condition
        assertMemoryLeak(() -> {
            prepareTable();
            final String nanoZeros = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "" : "000";
            final String prevailing = includePrevailing ? "include" : "exclude";

            if (!includePrevailing) {
                printSql(
                        "select t.sym, t.price, t.ts, sum(p.price) window_price " +
                                "from (select * from trades limit 10) t " +
                                "left join prices p " +
                                "on (t.sym = p.sym) " +
                                " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                                "order by t.ts desc;",
                        sink
                );
            } else {
                printSql(
                        """
                                with t as (select * from trades limit 10)
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts desc;
                                """,
                        sink
                );
            }
            assertQuery(String.format(
                    """
                            SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price
                            FROM (SELECT * FROM trades LIMIT 10) t
                            WINDOW JOIN prices p
                            ON (t.sym = p.sym)
                              RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING %s PREVAILING
                            ORDER BY t.ts DESC
                            """,
                    prevailing
            ))
                    .withPlan(String.format(
                            """
                                    Encode sort
                                      keys: [ts desc]
                                        Window Fast Join
                                          vectorized: true
                                          symbol: sym=sym
                                          window lo: 60000000%1$s preceding (%2$s prevailing)
                                          window hi: 60000000%1$s following
                                            Limit value: 10 skip-rows: 0 take-rows: 10
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: trades
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: prices
                                    """,
                            nanoZeros,
                            prevailing
                    ))
                    .withBatchPlanContaining("Sort", "keys: [ts desc]", "Window Join", "Limit", "prevailing: " + prevailing, "condition: sym = sym")
                    .timestampDesc("ts")
                    .expectSize()
                    .returns(sink);
        });
    }

    @Test
    public void testWindowJoinOrderByDescNonAsyncNonFast() throws Exception {
        // Tests WindowJoinRecordCursorFactory with ORDER BY DESC
        // Factory selection: LIMIT on master forces non-async, expression-based join (no symbol match)
        assertMemoryLeak(() -> {
            prepareTable();
            final String nanoZeros = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "" : "000";
            final String prevailing = includePrevailing ? "include" : "exclude";

            if (!includePrevailing) {
                printSql(
                        "select t.sym, t.price, t.ts, sum(p.price) window_price " +
                                "from (select * from trades limit 10) t " +
                                "left join prices p " +
                                "on concat(t.sym, '_0') = concat(p.sym, '_0') " +
                                " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                                "order by t.ts desc;",
                        sink
                );
            } else {
                printSql(
                        """
                                with t as (select * from trades limit 10)
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price
                                            from t
                                            left join prices p
                                            on concat(t.sym, '_0') = concat(p.sym, '_0')
                                            and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from t
                                            join prices p
                                            on concat(t.sym, '_0') = concat(p.sym, '_0') and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts desc;
                                """,
                        sink
                );
            }
            assertQuery(String.format(
                    """
                            SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price
                            FROM (SELECT * FROM trades LIMIT 10) t
                            WINDOW JOIN prices p
                            ON (concat(t.sym, '_0') = concat(p.sym, '_0'))
                              RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING %s PREVAILING
                            ORDER BY t.ts DESC
                            """,
                    prevailing
            ))
                    .withPlan(String.format(
                            """
                                    Encode sort
                                      keys: [ts desc]
                                        Window Join
                                          window lo: 60000000%1$s preceding (%2$s prevailing)
                                          window hi: 60000000%1$s following
                                          join filter: concat([t.sym,'_0'])=concat([p.sym,'_0'])
                                            Limit value: 10 skip-rows: 0 take-rows: 10
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: trades
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: prices
                                    """,
                            nanoZeros,
                            prevailing
                    ))
                    .withBatchPlanContaining("Sort", "keys: [ts desc]", "Window Join", "Limit", "prevailing: " + prevailing, "filter: concat(sym, '_0') = concat(sym, '_0')")
                    .timestampDesc("ts")
                    .expectSize()
                    .returns(sink);
        });
    }

    @Test
    public void testWindowJoinParallelMasterArrayColumnDoesNotLeak() throws Exception {
        // Reading an array column through a PARALLEL WINDOW JOIN master had no coverage at all, so
        // this closes that gap: it drives PageFrameMemoryRecord.getArray() from the async cursor's
        // master record and pins the values.
        //
        // It is deliberately NOT a leak regression test. AsyncWindowJoinRecordCursor.close() frees
        // that record, whose close() runs Misc.freeObjList(arrayBuffers), but arrayBuffers holds
        // BorrowedArray - a view over page-frame memory, not an owner - and ArrayView.close() is
        // empty, so nothing native is released there. Removing the Misc.free(masterRecord) leaves
        // this test green. The free is worth keeping (it also drops the symbol table cache), but
        // an array column is not what makes it load bearing.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (sym SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    ('a', ARRAY[1.0, 2.0], '2024-01-01T00:00:00.000000Z'),
                    ('a', ARRAY[3.0, 4.0], '2024-01-01T00:01:00.000000Z'),
                    ('a', ARRAY[5.0, 6.0], '2024-01-01T00:02:00.000000Z')
                    """);
            execute("""
                    INSERT INTO prices VALUES
                    ('a', 10, '2024-01-01T00:00:00.000000Z'),
                    ('a', 20, '2024-01-01T00:01:00.000000Z'),
                    ('a', 30, '2024-01-01T00:02:00.000000Z')
                    """);
            sqlExecutionContext.setParallelWindowJoinEnabled(true);

            final String query = "SELECT t.ts, t.arr, sum(p.x) AS a0 FROM trades t " +
                    "WINDOW JOIN prices p ON (t.sym = p.sym) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            // The leak lives only in the async cursor, so pin that this is the factory under test.
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Window Join", "condition: sym = sym", "values: [sum(x) AS a0]")
                    .assertsPlanContaining("Async Window ");
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tarr\ta0
                            2024-01-01T00:00:00.000000Z\t[1.0,2.0]\t10
                            2024-01-01T00:01:00.000000Z\t[3.0,4.0]\t30
                            2024-01-01T00:02:00.000000Z\t[5.0,6.0]\t50
                            """);
        });
    }

    @Test
    public void testWindowJoinProjection() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            if (!includePrevailing) {
                printSql("select sum(p.price) + 2 window_price, t.price + 1, t.sym, t.ts " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sum(price1) + 2 window_price, price + 1, sym, ts from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym)
                                            and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select sum(p.price) + 2 as window_price, t.price + 1, t.sym, t.ts " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    VirtualRecord\n" +
                            "      functions: [sum+2,price+1,sym,ts]\n" +
                            "        Async Window Fast Join workers: 1\n" +
                            "          vectorized: true\n" +
                            "          symbol: sym=sym\n" +
                            "          window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "          window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "            PageFrame\n" +
                            "                Row forward scan\n" +
                            "                Frame forward scan on: trades\n" +
                            "            PageFrame\n" +
                            "                Row forward scan\n" +
                            "                Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Projection",
                            "columns: [sum + 2 AS window_price, price + 1 AS column, sym, ts]",
                            "Window Join",
                            "condition: sym = sym"
                    )
                    .timestamp("ts")
                    .returns(sink);

            if (!includePrevailing) {
                printSql("select sum(p.price) + 2 window_price, t.price + 1, t.sym, t.ts " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym != p.sym and p.price > 100) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sum(price1) + 2 window_price, price + 1, sym, ts from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on (t.sym != p.sym and p.price > 100)
                                            and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym != p.sym and p.price > 100) and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select sum(p.price) + 2 as window_price, t.price + 1, t.sym, t.ts " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym != p.sym and p.price > 100) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    VirtualRecord\n" +
                            "      functions: [sum+2,price+1,sym,ts]\n" +
                            "        Async Window Join workers: 1\n" +
                            "          vectorized: false\n" +
                            "          join filter: (t.sym!=p.sym and 100<p.price)\n" +
                            "          window lo: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " preceding " + (includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n") +
                            "          window hi: " + (ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000") + " following\n" +
                            "            PageFrame\n" +
                            "                Row forward scan\n" +
                            "                Frame forward scan on: trades\n" +
                            "            PageFrame\n" +
                            "                Row forward scan\n" +
                            "                Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Projection",
                            "columns: [sum + 2 AS window_price, price + 1 AS column, sym, ts]",
                            "Window Join",
                            "filter: sym != sym AND price > 100"
                    )
                    .timestamp("ts")
                    .returns(sink);
        });
    }

    @Test
    public void testWindowJoinSelfJoinWithAggregatesInSelectAndWhere() throws Exception {
        // Reproducer for: https://demo.questdb.io error "Invalid column: price" at position 0
        // Query: SELECT t.timestamp, t.order_id, t.symbol, t.side, t.price AS fill_price,
        //        sum(w.price * w.quantity) / sum(w.quantity) AS vwap_5m, ...
        //        FROM fx_trades t WINDOW JOIN fx_trades w ON (t.symbol = w.symbol)
        //        RANGE BETWEEN 5 minutes PRECEDING AND 1 microseconds PRECEDING EXCLUDE PREVAILING
        //        WHERE t.symbol = 'EURUSD' ORDER BY t.timestamp LIMIT 100
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fx_trades (" +
                    "timestamp TIMESTAMP, " +
                    "symbol SYMBOL, " +
                    "side SYMBOL, " +
                    "price DOUBLE, " +
                    "quantity DOUBLE, " +
                    "order_id UUID" +
                    ") TIMESTAMP(timestamp) PARTITION BY DAY WAL");
            execute("INSERT INTO fx_trades VALUES " +
                    "('2025-01-01T00:00:00.000000Z', 'EURUSD', 'buy', 1.05, 1000, rnd_uuid4())," +
                    "('2025-01-01T00:01:00.000000Z', 'EURUSD', 'sell', 1.051, 500, rnd_uuid4())," +
                    "('2025-01-01T00:02:00.000000Z', 'EURUSD', 'buy', 1.052, 750, rnd_uuid4())," +
                    "('2025-01-01T00:03:00.000000Z', 'GBPUSD', 'buy', 1.25, 1000, rnd_uuid4())," +
                    "('2025-01-01T00:04:00.000000Z', 'EURUSD', 'sell', 1.053, 250, rnd_uuid4())," +
                    "('2025-01-01T00:05:00.000000Z', 'EURUSD', 'buy', 1.054, 600, rnd_uuid4())");
            drainWalQueue();

            // Self-join with aggregates and WHERE clause - this was reproducing the "Invalid column: price" error
            assertQuery("SELECT " +
                    "t.timestamp, " +
                    "t.order_id, " +
                    "t.symbol, " +
                    "t.side, " +
                    "t.price AS fill_price, " +
                    "sum(w.price * w.quantity) / sum(w.quantity) AS vwap_5m, " +
                    "(t.price - sum(w.price * w.quantity) / sum(w.quantity)) " +
                    "    / (sum(w.price * w.quantity) / sum(w.quantity)) * 10000 AS slippage_bps " +
                    "FROM fx_trades t " +
                    "WINDOW JOIN fx_trades w " +
                    "    ON (t.symbol = w.symbol) " +
                    "    RANGE BETWEEN 5 minutes PRECEDING AND 1 microseconds PRECEDING " +
                    "    EXCLUDE PREVAILING " +
                    "WHERE t.symbol = 'EURUSD' " +
                    "ORDER BY t.timestamp " +
                    "LIMIT 100")
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .noRandomAccess()
                    .returns("""
                            timestamp\torder_id\tsymbol\tside\tfill_price\tvwap_5m\tslippage_bps
                            2025-01-01T00:00:00.000000Z\t0010cde8-12ce-40ee-8010-a928bb8b9650\tEURUSD\tbuy\t1.05\tnull\tnull
                            2025-01-01T00:01:00.000000Z\t9f9b2131-d49f-4d1d-ab81-39815c50d341\tEURUSD\tsell\t1.051\t1.05\t9.523809523808474
                            2025-01-01T00:02:00.000000Z\t7bcd48d8-c77a-4655-b2a2-15ba0462ad15\tEURUSD\tbuy\t1.052\t1.0503333333333333\t15.867978419549715
                            2025-01-01T00:04:00.000000Z\te8beef38-cd7b-43d8-9b2d-34586f6275fa\tEURUSD\tsell\t1.053\t1.050888888888889\t20.088813702684046
                            2025-01-01T00:05:00.000000Z\t322a2198-864b-4b14-b97f-a69eb8fec6cc\tEURUSD\tbuy\t1.054\t1.0511\t27.590143659025067
                            """);
        });
    }

    @Test
    public void testWindowJoinSelfJoinWithVwapCalculation() throws Exception {
        // Reproduces crash from demo.questdb.io where self-join on same table
        // with EXCLUDE PREVAILING and VWAP calculation causes SIGSEGV in
        // AsyncWindowJoinFastRecordCursorFactory.filterAndAggregateVect
        // when accessing slave record via PageFrameMemoryRecord.getDouble
        // Only run for one configuration to avoid duplicate testing
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        // Configure small page frames to trigger more frame crossings like in production
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 100);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 2);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WINDOW_JOIN_ENABLED, "true");
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            executeWithPool(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        // Create fx_trades-like table
                        engine.execute(
                                "create table fx_trades (" +
                                        "  timestamp timestamp," +
                                        "  symbol symbol," +
                                        "  price double," +
                                        "  quantity double," +
                                        "  side symbol," +
                                        "  order_id uuid" +
                                        ") timestamp(timestamp) partition by day;",
                                sqlExecutionContext
                        );

                        // Insert enough data to span multiple page frames (similar to demo.questdb.io)
                        // The crash occurred with rowIndex=8947, frameIndex=6, so we need substantial data
                        // Generate 2 million rows across multiple days to create multiple partitions and page frames
                        engine.execute(
                                "insert into fx_trades " +
                                        "select " +
                                        "  dateadd('s', x::int, '2024-01-01T00:00:00.000000Z')," +
                                        "  rnd_symbol('EURUSD', 'GBPUSD', 'USDJPY')," +
                                        "  1.0 + rnd_double() * 0.1," +
                                        "  (rnd_int(1, 10, 0) * 10000)::double," +
                                        "  rnd_symbol('buy', 'sell')," +
                                        "  rnd_uuid4() " +
                                        "from long_sequence(2000000)",
                                sqlExecutionContext
                        );

                        // This is the failing query from demo.questdb.io
                        // Self-join with EXCLUDE PREVAILING and VWAP calculation
                        String query = "SELECT " +
                                "    t.timestamp," +
                                "    t.symbol," +
                                "    t.price," +
                                "    t.quantity," +
                                "    t.side," +
                                "    t.order_id," +
                                "    sum(w.price * w.quantity) / sum(w.quantity) AS vwap_5m " +
                                "FROM fx_trades t " +
                                "WINDOW JOIN fx_trades w " +
                                "    ON (t.symbol = w.symbol) " +
                                "    RANGE BETWEEN 5 minutes PRECEDING AND 0 seconds FOLLOWING " +
                                "    EXCLUDE PREVAILING " +
                                "WHERE t.symbol = 'EURUSD' " +
                                "ORDER BY t.timestamp " +
                                "LIMIT 100";

                        // Just execute the query - the crash happens during cursor iteration
                        try (RecordCursorFactory factory = engine.select(query, sqlExecutionContext);
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            TestUtils.drainCursor(cursor);
                        }
                    }
            );
        });
    }

    @Test
    public void testWindowJoinSlaveWithoutDesignatedTimestamp() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT x v, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(10))");
            execute("CREATE TABLE sd AS (SELECT * FROM s) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE sn AS (SELECT x v, ((x - 6) * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(10))");
            execute("CREATE TABLE m AS (SELECT x l, (x * 3_600_000_000 + 1_800_000_000)::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE VIEW s_view AS (SELECT * FROM s TIMESTAMP(ts))");
            for (String slave : new String[]{"sd", "(s TIMESTAMP(ts))", "(SELECT * FROM s TIMESTAMP(ts))", "s_view"}) {
                for (String prevailing : new String[]{"INCLUDE", "EXCLUDE"}) {
                    assertQuery("SELECT m.l, count(x.v) c, sum(x.v) sv FROM m WINDOW JOIN " + slave + " x "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING " + prevailing + " PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns(prevailing.equals("INCLUDE") ? """
                                    l\tc\tsv
                                    1\t2\t3
                                    2\t3\t6
                                    3\t3\t9
                                    4\t3\t12
                                    5\t3\t15
                                    """ : """
                                    l\tc\tsv
                                    1\t2\t3
                                    2\t2\t5
                                    3\t2\t7
                                    4\t2\t9
                                    5\t2\t11
                                    """);
                }
            }
            for (String prevailing : new String[]{"INCLUDE", "EXCLUDE"}) {
                assertQuery("SELECT m.l, count(x.v) c, sum(x.v) sv FROM m WINDOW JOIN (sn TIMESTAMP(ts)) x "
                        + "RANGE BETWEEN 3 HOUR PRECEDING AND 2 HOUR PRECEDING " + prevailing + " PREVAILING")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(prevailing.equals("INCLUDE") ? """
                                l\tc\tsv
                                1\t2\t9
                                2\t2\t11
                                3\t2\t13
                                4\t2\t15
                                5\t2\t17
                                """ : """
                                l\tc\tsv
                                1\t1\t5
                                2\t1\t6
                                3\t1\t7
                                4\t1\t8
                                5\t1\t9
                                """);
            }
        });
    }

    @Test
    public void testWindowJoinSortedByTimestampKeepsElisionOutsideRowIdReaders() throws Exception {
        // ORDER BY on the designated timestamp skips its sort over WINDOW JOIN rows that already arrive in that
        // order, except where SPLICE JOIN or the single-threaded HORIZON JOIN reads them by row id. Plain queries
        // and the other consumers keep skipping it. The shapes those two joins reject keep failing as before:
        // a model that builds its own cursor stands between the ORDER BY and the join, a UNION offers no random
        // access, or no ORDER BY on the timestamp is there to keep.
        assertMemoryLeak(() -> {
            createSpliceOverWindowJoinTables();
            execute("CREATE TABLE w_ref AS (" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts) TIMESTAMP(ts) PARTITION BY DAY");
            final String leftType = leftTableTimestampType.getTypeName();
            final String oneMinute = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000";
            final String symbolB = "(SELECT sym, ap, ts FROM w_ref WHERE sym = 'B')";
            final String b1 = "B\t6.0\t" + replaceTimestampSuffix("2024-01-01T08:00:00.000000Z", leftType) + '\n';
            final String b2 = "B\t6.0\t" + replaceTimestampSuffix("2024-01-01T08:00:05.000000Z", leftType) + '\n';
            final String a1 = "A\t2.0\t" + replaceTimestampSuffix("2024-01-01T09:00:00.000000Z", leftType) + '\n';
            final String a2 = "A\t3.0\t" + replaceTimestampSuffix("2024-01-01T09:00:10.000000Z", leftType) + '\n';
            final String a3 = "A\t3.0\t" + replaceTimestampSuffix("2024-01-02T09:00:00.000000Z", leftType) + '\n';
            sqlExecutionContext.setParallelWindowJoinEnabled(true);
            assertQuery(ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .sizeMayVary()
                    .withPlan("Async Window Fast Join workers: 1\n" +
                            "  vectorized: true\n" +
                            "  symbol: sym=sym\n" +
                            "  window lo: " + oneMinute + " preceding (exclude prevailing)\n" +
                            "  window hi: current row\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: trades\n" +
                            "    PageFrame\n" +
                            "        Row forward scan\n" +
                            "        Frame forward scan on: prices\n")
                    .withBatchPlanContaining("Window Join", "condition: sym = sym", "range: between 1m preceding and current row")
                    .withBatchPlanNotContaining("Sort")
                    .returns("sym\tap\tts\n" + b1 + b2 + a1 + a2 + a3);
            // a UNION ALL of timestamp-ordered branches merges them in order
            assertQuery("SELECT * FROM (" + SORTED_WINDOW_JOIN + " UNION ALL " + symbolB + ") ORDER BY ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .sizeMayVary()
                    .withPlanContaining("UnionSymbolCast", "Union All Merge", "Async Window Fast Join")
                    .withPlanNotContaining("sort", "Sort")
                    .withBatchPlanContaining("Merge Union All", "order: ts", "Window Join")
                    .withBatchPlanNotContaining("Sort")
                    .returns("sym\tap\tts\n" + b1 + b1 + b2 + b2 + a1 + a2 + a3);

            // ASOF JOIN and WINDOW JOIN read their left-hand side in order and SAMPLE BY reads its input in order.
            final String asOf = "SELECT w.sym, w.ap, w.ts, q.bid FROM %s w ASOF JOIN quotes q ON (w.sym = q.sym)";
            assertQuery(asOf.formatted(SORTED_WINDOW_JOIN))
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .sizeMayVary()
                    .withPlanContaining("AsOf Join")
                    .withPlanNotContaining("sort", "Sort")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "Window Join")
                    .withBatchPlanNotContaining("Sort")
                    .returns("sym\tap\tts\tbid\n" +
                            b1.replace("\n", "\t200.0\n") +
                            b2.replace("\n", "\t202.0\n") +
                            a1.replace("\n", "\t100.0\n") +
                            a2.replace("\n", "\t102.0\n") +
                            a3.replace("\n", "\t104.0\n"));
            assertSqlCursors(asOf.formatted("w_ref"), asOf.formatted(SORTED_WINDOW_JOIN));
            final String windowJoin = "SELECT w.sym, w.ap, w.ts, sum(q.bid) sb FROM %s w WINDOW JOIN quotes q ON (w.sym = q.sym) " +
                    "RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            assertQuery(windowJoin.formatted(SORTED_WINDOW_JOIN))
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .sizeMayVary()
                    .withPlanNotContaining("sort", "Sort")
                    .withBatchPlanContaining("Window Join")
                    .withBatchPlanNotContaining("Sort")
                    .returns("sym\tap\tts\tsb\n" +
                            b1.replace("\n", "\t200.0\n") +
                            b2.replace("\n", "\t202.0\n") +
                            a1.replace("\n", "\t100.0\n") +
                            a2.replace("\n", "\t102.0\n") +
                            a3.replace("\n", "\t104.0\n"));
            assertSqlCursors(windowJoin.formatted("w_ref"), windowJoin.formatted(SORTED_WINDOW_JOIN));
            final String sampleBy = "SELECT ts, sum(ap) s, count() c FROM %s SAMPLE BY 1d";
            assertQuery(sampleBy.formatted(SORTED_WINDOW_JOIN))
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .sizeMayVary()
                    .withPlanNotContaining("sort", "Sort")
                    .withBatchPlanContaining("Sample By", "Window Join")
                    .withBatchPlanNotContaining("Sort")
                    .returns("ts\ts\tc\n" +
                            replaceTimestampSuffix("2024-01-01T00:00:00.000000Z", leftType) + "\t17.0\t4\n" +
                            replaceTimestampSuffix("2024-01-02T00:00:00.000000Z", leftType) + "\t3.0\t1\n");
            // a hash join reads its sides in any order, so only the outer ORDER BY sorts
            final String hashJoin = "SELECT w.sym, w.ap, w.ts, q.bid FROM %s w JOIN quotes q ON (w.sym = q.sym) ORDER BY w.ts, q.bid";
            assertQuery(hashJoin.formatted(SORTED_WINDOW_JOIN))
                    .noLeakCheck()
                    .timestamp("ts")
                    .sizeMayVary()
                    .withPlanContaining("Hash Join", "keys: [ts, bid]")
                    .withPlanNotContaining("keys: [ts]\n")
                    .withBatchPlanContaining("Sort", "Hash Join", "Window Join", "keys: [ts, bid]")
                    .withBatchPlanNotContaining("keys: [ts]\n")
                    .returns(queryResult(hashJoin.formatted("w_ref")));

            // A sorted table scan has random access already.
            assertQuery("SELECT * FROM (SELECT * FROM trades ORDER BY ts) t SPLICE JOIN quotes q")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("sort", "Sort")
                    .withBatchPlanContaining("Splice Join", "trades", "quotes")
                    .withBatchPlanNotContaining("Sort")
                    .returns(queryResult("SELECT * FROM trades t SPLICE JOIN quotes q"));
            // A constant-false filter leaves no rows to sort.
            assertQuery("SELECT * FROM (SELECT * FROM " + SORTED_WINDOW_JOIN + " WHERE 1 = 0) w SPLICE JOIN quotes q")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Empty table")
                    .withPlanNotContaining("keys: [ts]")
                    .withBatchPlanContaining("Splice Join", "Empty Scan")
                    .withBatchPlanNotContaining("keys: [ts]")
                    .returns(queryResult("SELECT * FROM (SELECT * FROM w_ref WHERE 1 = 0) w SPLICE JOIN quotes q"));
            assertQuery(horizonOverMaster("(SELECT * FROM " + SORTED_WINDOW_JOIN + " WHERE 1 = 0)"))
                    .noLeakCheck()
                    .sizeMayVary()
                    .withPlanContaining("Empty table")
                    .withPlanNotContaining("keys: [ts]")
                    .withBatchPlanContaining("Horizon Join", "Empty Scan")
                    .withBatchPlanNotContaining("keys: [ts]")
                    .returns("offset\tsym\tc\tsap\tab\n");
            // A window function that orders against the scan caches its rows and offers random access.
            final String descendingWindow = "SELECT * FROM (SELECT sym, ap, ts, sum(ap) OVER (PARTITION BY sym ORDER BY ts DESC) s FROM %s) w SPLICE JOIN quotes q";
            assertQuery(descendingWindow.formatted(SORTED_WINDOW_JOIN))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("CachedWindow")
                    .withPlanNotContaining("Encode sort")
                    .withBatchPlanContaining("Splice Join", "Cached Window", "Window Join")
                    .withBatchPlanNotContaining("Sort")
                    .returns(queryResult(descendingWindow.formatted("w_ref")));

            // a SPLICE JOIN after another join reads a copy of that join, which gives the join's rows row ids
            final String spliceOverJoin = "SELECT * FROM %s w JOIN prices p ON (w.sym = p.sym) SPLICE JOIN quotes q";
            // of the join's rows of one time the SPLICE JOIN gives a quote the last, and a hash join is free in the order of
            // the matches of a row, so both engines agree only where a row has one match
            if (!isBatchEngine()) {
                assertQuery(spliceOverJoin.formatted(SORTED_WINDOW_JOIN))
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .withPlanContaining("Splice Join", "Materialize")
                        .returns(queryResult(spliceOverJoin.formatted("w_ref")));
            }
            final String spliceOverOneMatch = "SELECT * FROM %s w JOIN (SELECT sym, max(price) price FROM prices) p ON (w.sym = p.sym) SPLICE JOIN quotes q";
            assertQuery(spliceOverOneMatch.formatted(SORTED_WINDOW_JOIN))
                    .noLeakCheck()
                    .noRandomAccess()
                    .sizeMayVary()
                    .withPlanContaining("Splice Join", "Materialize")
                    .withBatchPlanContaining("Splice Join", "Hash Join", "Window Join")
                    .returns(queryResult(spliceOverOneMatch.formatted("w_ref")));

            // as does a SPLICE JOIN over a sub-query that joins
            final String spliceOverSubQueryJoin = "SELECT * FROM (SELECT * FROM %s a ASOF JOIN quotes b ON (a.sym = b.sym)) w SPLICE JOIN quotes q";
            assertQuery(spliceOverSubQueryJoin.formatted(SORTED_WINDOW_JOIN))
                    .noLeakCheck()
                    .noRandomAccess()
                    .sizeMayVary()
                    .withPlanContaining("Splice Join", "Materialize")
                    .withBatchPlanContaining("Splice Join", "Asof Join Frame Lookup", "Window Join")
                    .returns(queryResult(spliceOverSubQueryJoin.formatted("w_ref")));

            final String horizonRejection = "left-hand side of HORIZON JOIN can only be a table with an optional filter";
            final String spliceRejection = "left side of splice join doesn't support random access";
            final String noTimestamp = "left side of time series join has no timestamp";
            final String descending = "left side of time series join doesn't have ASC timestamp order";
            final String latest = "(SELECT * FROM " + SORTED_WINDOW_JOIN + " LATEST ON ts PARTITION BY sym)";
            final String laterTradesOfB = "(SELECT sym, ap, dateadd('s', 1, ts) ts FROM w_ref WHERE sym = 'B')";
            final String sortedUnion = "(SELECT * FROM (" + SORTED_WINDOW_JOIN + " UNION ALL " + symbolB + ") ORDER BY ts)";
            final String[][] failures = {
                    // SAMPLE BY and GROUP BY build their own cursors
                    {"SELECT h.offset, count() c, avg(q.bid) ab FROM (SELECT ts, sym, avg(ap) ap FROM " + SORTED_WINDOW_JOIN + " SAMPLE BY 1d) w " +
                            "HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h ORDER BY 1", "HORIZON", horizonRejection},
                    {"SELECT h.offset, count() c, avg(q.bid) ab FROM (SELECT sym, avg(ap) ap, max(ts) ts FROM " + SORTED_WINDOW_JOIN + ") w " +
                            "HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h ORDER BY 1", "HORIZON", noTimestamp},
                    // over random access LATEST ON emits rows in key order, so no sort goes below it
                    {horizonOverMaster("(SELECT sym, ap, ts FROM " + SORTED_WINDOW_JOIN + " LATEST ON ts PARTITION BY sym)"), "HORIZON", horizonRejection},
                    {"SELECT * FROM " + latest + " w SPLICE JOIN quotes q", "SPLICE", spliceRejection},
                    {horizonOverMaster("(" + latest + " TIMESTAMP(ts))"), "HORIZON", horizonRejection},
                    {"SELECT * FROM (" + latest + " TIMESTAMP(ts)) w SPLICE JOIN quotes q", "SPLICE", spliceRejection},
                    // window functions that order with the scan stream their rows
                    {"SELECT * FROM (SELECT sym, ap, ts, sum(ap) OVER (PARTITION BY sym ORDER BY ts) s FROM " + SORTED_WINDOW_JOIN + ") w " +
                            "SPLICE JOIN quotes q", "SPLICE", spliceRejection},
                    {"SELECT * FROM (SELECT sym, ap, ts, first_value(ap) OVER (PARTITION BY sym ORDER BY ts " +
                            "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) s FROM " + SORTED_WINDOW_JOIN + ") w " +
                            "SPLICE JOIN quotes q", "SPLICE", spliceRejection},
                    // UNION and UNION ALL offer no random access, and under a join that reads them by row id they merge
                    // no ordered branches, so they offer no timestamp either
                    {"SELECT * FROM (" + SORTED_WINDOW_JOIN + " UNION ALL " + symbolB + ") w SPLICE JOIN quotes q", "SPLICE", noTimestamp},
                    {"SELECT * FROM (" + sortedUnion + " UNION ALL " + laterTradesOfB + ") w SPLICE JOIN quotes q", "SPLICE", noTimestamp},
                    {horizonOverMaster("(" + sortedUnion + " UNION ALL " + laterTradesOfB + ")"), "HORIZON", noTimestamp},
                    {"SELECT * FROM ((" + SORTED_WINDOW_JOIN + " EXCEPT " + symbolB + ") UNION ALL " + laterTradesOfB + ") w SPLICE JOIN quotes q", "SPLICE", noTimestamp},
                    {"SELECT * FROM (" + SORTED_WINDOW_JOIN + " UNION " + symbolB + ") w SPLICE JOIN quotes q", "SPLICE", noTimestamp},
                    // no ORDER BY on the timestamp of the sub-query
                    {"SELECT * FROM (" + ROW_ID_JOIN_WINDOW_JOIN + ") w SPLICE JOIN quotes q ORDER BY w.ts", "SPLICE", spliceRejection},
                    {"SELECT * FROM (" + ROW_ID_JOIN_WINDOW_JOIN + ") w SPLICE JOIN quotes q", "SPLICE", spliceRejection},
                    {"SELECT * FROM ((" + ROW_ID_JOIN_WINDOW_JOIN + ") TIMESTAMP(ts)) w SPLICE JOIN quotes q", "SPLICE", spliceRejection},
                    {horizonOverMaster("((" + ROW_ID_JOIN_WINDOW_JOIN + ") TIMESTAMP(ts))"), "HORIZON", horizonRejection},
                    // a descending order
                    {"SELECT * FROM (" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts DESC) w SPLICE JOIN quotes q", "SPLICE", descending},
                    // HORIZON JOIN re-sorts no order of its master, so a descending one goes, and the WINDOW JOIN
                    // rows that arrive without random access are what it rejects
                    {horizonOverMaster("(" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts DESC)"), "HORIZON", horizonRejection},
                    {"SELECT * FROM (SELECT * FROM '*!*ti' ORDER BY ts DESC) w SPLICE JOIN quotes q", "SPLICE", descending},
                    // the right-hand side of HORIZON JOIN
                    {"SELECT h.offset, count() c, avg(w.ap) aap FROM quotes q HORIZON JOIN " + SORTED_WINDOW_JOIN + " w ON (q.sym = w.sym) " +
                            "LIST (0s, 1s) AS h ORDER BY 1", "HORIZON", "right-hand side of HORIZON JOIN can only be a table with an optional filter"},
                    // a right-hand side of HORIZON JOIN that nests a SPLICE JOIN, whose rows designate no timestamp
                    {"SELECT h.offset, count() c, avg(q.bid) ab FROM trades t HORIZON JOIN (SELECT * FROM (SELECT ts, sym, bid FROM quotes " +
                            "WHERE bid > 0 ORDER BY ts) a SPLICE JOIN quotes b ON (a.sym = b.sym)) q ON (t.sym = q.sym) LIST (0s) AS h ORDER BY 1",
                            "HORIZON", "right side of time series join has no timestamp"}
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                for (String[] failure : failures) {
                    if (isBatchEngine() && (horizonRejection.equals(failure[2])
                            || spliceRejection.equals(failure[2])
                            || descending.equals(failure[2])
                            || failure[2].startsWith("right-hand side of HORIZON JOIN"))) {
                        // BATCH lifts LEGACY's random-access, table-only, and ASC-order restrictions
                        // on HORIZON JOIN and SPLICE JOIN inputs (TimeOrder sorts descending SPLICE
                        // inputs); keep checking missing-timestamp rejections on both engines.
                        continue;
                    }
                    final String query = failure[0];
                    final int position = "(SELECT".equals(failure[1]) ? query.indexOf(failure[1]) + 1 : query.indexOf(failure[1] + " JOIN");
                    assertExceptionNoLeakCheck(query, position, failure[2]);
                }
            }
        });
    }

    @Test
    public void testWindowJoinSortedByTimestampReachesJoinThroughProjection() throws Exception {
        // Projections, filters and another ORDER BY between the HORIZON JOIN and the sorted WINDOW JOIN keep the
        // order and pass the missing random access on, so ORDER BY keeps a single sort below them. A filter above
        // the sort runs serially, since the sort offers no page frames.
        assertMemoryLeak(() -> {
            createHorizonOverWindowJoinTables();
            execute("CREATE TABLE w_ref AS (" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts) TIMESTAMP(ts) PARTITION BY DAY");
            final String oneSecond = oneSecondOffset();
            // Trades of A average 2.0, 3.0 and 3.0 and see the quotes 100, 102 and 104 at offset 0, trades of B
            // average 6.0 and 6.0 and see 200 and 202; at 1s each quote is one higher.
            final String allTrades = "offset\tsym\tc\tsap\tab\n" +
                    "0\tA\t3\t8.0\t102.0\n" +
                    "0\tB\t2\t12.0\t201.0\n" +
                    oneSecond + "\tA\t3\t8.0\t103.0\n" +
                    oneSecond + "\tB\t2\t12.0\t202.0\n";
            final String[][] masters = {
                    {"(SELECT sym, ap * 2 ap, ts FROM %1$s)", "offset\tsym\tc\tsap\tab\n" +
                            "0\tA\t3\t16.0\t102.0\n" +
                            "0\tB\t2\t24.0\t201.0\n" +
                            oneSecond + "\tA\t3\t16.0\t103.0\n" +
                            oneSecond + "\tB\t2\t24.0\t202.0\n"},
                    // the trade of A at 09:00:00 averages 2.0
                    {"(SELECT * FROM %1$s WHERE ap > 2.5)", "offset\tsym\tc\tsap\tab\n" +
                            "0\tA\t2\t6.0\t103.0\n" +
                            "0\tB\t2\t12.0\t201.0\n" +
                            oneSecond + "\tA\t2\t6.0\t104.0\n" +
                            oneSecond + "\tB\t2\t12.0\t202.0\n"},
                    {"(SELECT * FROM %1$s ORDER BY ts)", allTrades},
                    // the trades of B average the maximum, 6.0
                    {"(SELECT sym, ap, ts FROM %1$s WHERE ap < (SELECT max(ap) FROM %1$s))", "offset\tsym\tc\tsap\tab\n" +
                            "0\tA\t3\t8.0\t102.0\n" +
                            oneSecond + "\tA\t3\t8.0\t103.0\n"},
                    {"(SELECT * FROM %1$s WHERE rnd_double() < 2)", allTrades},
                    {"(SELECT * FROM %1$s WHERE now() > '2000-01-01')", allTrades}
            };
            for (String[] master : masters) {
                final String query = horizonOverMaster(master[0].formatted(SORTED_WINDOW_JOIN));
                assertQuery(query)
                        .noLeakCheck()
                        .sizeMayVary()
                        .withPlanContaining("Horizon Join", "Encode sort\n", "keys: [ts]")
                        .withPlanNotContaining("Async Horizon Join", "Async Filter", "Async JIT Filter")
                        .withBatchPlanContaining("Horizon Join", "Window Join")
                        .withBatchPlanNotContaining("keys: [ts]")
                        .returns(master[1]);
                assertSqlCursors(horizonOverMaster(master[0].formatted("w_ref")), query);
                // BATCH streams WINDOW JOIN directly into HORIZON JOIN without LEGACY's row-id timestamp sort.
                Assert.assertEquals(query, isBatchEngine() ? 0 : 1, countTimestampSorts(query));
            }
            final String renamed = "SELECT h.offset, w.s, count() c, sum(w.ap) sap, avg(q.bid) ab FROM (SELECT sym s, ap, ts FROM %s) w " +
                    "HORIZON JOIN quotes q ON (w.s = q.sym) LIST (0s, 1s) AS h ORDER BY 1, 2";
            assertQuery(renamed.formatted(SORTED_WINDOW_JOIN))
                    .noLeakCheck()
                    .sizeMayVary()
                    .withPlanContaining("Horizon Join", "Encode sort\n", "keys: [ts]")
                    .withBatchPlanContaining("Horizon Join", "Window Join")
                    .withBatchPlanNotContaining("keys: [ts]")
                    .returns(allTrades.replace("offset\tsym", "offset\ts"));
            assertSqlCursors(renamed.formatted("w_ref"), renamed.formatted(SORTED_WINDOW_JOIN));
        });
    }

    @Test
    public void testWindowJoinStaticWindowOverflow() throws Exception {
        // A static FOLLOWING bound large enough to push masterTs + windowHi past Long.MAX_VALUE. The
        // designated timestamp is never negative, so this is the only direction the frame arithmetic
        // can overflow, and the bound below is the largest one the codegen unit conversion still
        // scales without wrapping - it means "to the end of time".
        //
        // The dynamic-bound cursors already saturate here (testDynamicWindowOverflowHiBound); the
        // static-bound cursors wrapped the sum negative instead, scanned an early timestamp range and
        // reported an empty window. The sync non-keyed cursor routes its constant bounds through the
        // same saturating helpers as the dynamic ones, so before the fix the very same query answered
        // differently depending on whether it ran keyed, and whether it ran parallel.
        assertMemoryLeak(() -> {
            // Seconds that scale to just under Long.MAX_VALUE in the master's own units.
            final long bound = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType())
                    ? 9_223_372_036_854L
                    : 9_223_372_036L;
            execute(
                    "CREATE TABLE master (ts #TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY"
                            .replace("#TIMESTAMP", leftTableTimestampType.getTypeName())
            );
            execute(
                    "CREATE TABLE slave (ts #TIMESTAMP, sym SYMBOL, val INT) TIMESTAMP(ts) PARTITION BY DAY"
                            .replace("#TIMESTAMP", rightTableTimestampType.getTypeName())
            );
            execute("""
                    INSERT INTO master VALUES
                    ('2023-01-01T09:00:00.000000Z'::timestamp, 'a'),
                    ('2023-01-01T09:01:00.000000Z'::timestamp, 'a')
                    """);
            execute("""
                    INSERT INTO slave VALUES
                    ('2023-01-01T08:59:00.000000Z'::timestamp, 'a', 10),
                    ('2023-01-01T09:00:30.000000Z'::timestamp, 'a', 20),
                    ('2023-01-01T09:02:00.000000Z'::timestamp, 'a', 30),
                    ('2023-01-01T09:03:00.000000Z'::timestamp, 'b', 40)
                    """);

            final String ts = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType())
                    ? "000000Z" : "000000000Z";
            // [masterTs, end of time], and (start of time, end of time] - the latter also saturates the
            // index lookahead margin, which sums both bounds.
            final String toEndOfTime = "RANGE BETWEEN 0 seconds PRECEDING AND " + bound + " seconds FOLLOWING ";
            final String unbounded = "RANGE BETWEEN " + bound + " seconds PRECEDING AND " + bound + " seconds FOLLOWING ";

            for (boolean parallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(parallel);

                // keyed (fast) cursors
                assertQuery("SELECT m.ts, sum(s.val) AS agg, count(*) AS cnt FROM master m " +
                        "WINDOW JOIN slave s ON m.sym = s.sym " + toEndOfTime + "EXCLUDE PREVAILING")
                        .noLeakCheck().timestamp("ts").noRandomAccess().sizeMayVary()
                        .returns("ts\tagg\tcnt\n" +
                                "2023-01-01T09:00:00." + ts + "\t50\t2\n" +
                                "2023-01-01T09:01:00." + ts + "\t30\t1\n");
                assertQuery("SELECT m.ts, sum(s.val) AS agg, count(*) AS cnt FROM master m " +
                        "WINDOW JOIN slave s ON m.sym = s.sym " + toEndOfTime + "INCLUDE PREVAILING")
                        .noLeakCheck().timestamp("ts").noRandomAccess().sizeMayVary()
                        .returns("ts\tagg\tcnt\n" +
                                "2023-01-01T09:00:00." + ts + "\t60\t3\n" +
                                "2023-01-01T09:01:00." + ts + "\t50\t2\n");
                assertQuery("SELECT m.ts, sum(s.val) AS agg, count(*) AS cnt FROM master m " +
                        "WINDOW JOIN slave s ON m.sym = s.sym " + unbounded + "EXCLUDE PREVAILING")
                        .noLeakCheck().timestamp("ts").noRandomAccess().sizeMayVary()
                        .returns("ts\tagg\tcnt\n" +
                                "2023-01-01T09:00:00." + ts + "\t60\t3\n" +
                                "2023-01-01T09:01:00." + ts + "\t60\t3\n");

                // non-keyed (general) cursors
                assertQuery("SELECT m.ts, sum(s.val) AS agg, count(*) AS cnt FROM master m " +
                        "WINDOW JOIN slave s " + toEndOfTime + "EXCLUDE PREVAILING")
                        .noLeakCheck().timestamp("ts").noRandomAccess().sizeMayVary()
                        .returns("ts\tagg\tcnt\n" +
                                "2023-01-01T09:00:00." + ts + "\t90\t3\n" +
                                "2023-01-01T09:01:00." + ts + "\t70\t2\n");
                assertQuery("SELECT m.ts, sum(s.val) AS agg, count(*) AS cnt FROM master m " +
                        "WINDOW JOIN slave s " + unbounded + "EXCLUDE PREVAILING")
                        .noLeakCheck().timestamp("ts").noRandomAccess().sizeMayVary()
                        .returns("ts\tagg\tcnt\n" +
                                "2023-01-01T09:00:00." + ts + "\t100\t4\n" +
                                "2023-01-01T09:01:00." + ts + "\t100\t4\n");
            }
        });
    }

    @Test
    public void testWindowJoinSymbolAggregateInProjection() throws Exception {
        // A SYMBOL-typed aggregate (first / last over the slave symbol column) wrapped in a
        // projection plus ORDER BY / LIMIT. The parallel window join must bind the aggregate's slave
        // arg at getCursor() time so the projection can resolve the output column's static symbol
        // table; otherwise SymbolColumn.init trips on a null static symbol table. Cross-checked
        // against the single-threaded path, which binds eagerly and is unaffected.
        assertMemoryLeak(() -> {
            prepareTable();
            final String prevailing = includePrevailing ? " INCLUDE PREVAILING" : " EXCLUDE PREVAILING";
            final String[] queries = {
                    // General path (no ON clause), matching the fuzzer repro: a literal and reordered
                    // columns force a VirtualRecord projection over the join.
                    "SELECT t.sym, 'U', t.ts, max(p.price), first(p.sym), count(*) " +
                            "FROM trades t WINDOW JOIN prices p " +
                            "RANGE BETWEEN 1 MINUTE PRECEDING AND 5 MINUTES FOLLOWING" + prevailing +
                            " ORDER BY 1, 3 LIMIT 100",
                    // Fast (symbol-keyed) path: the symbol equality ON clause selects the fast factory.
                    "SELECT t.sym, 'V', t.ts, first(p.sym), last(p.sym), count(*) " +
                            "FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                            "RANGE BETWEEN 1 MINUTE PRECEDING AND 5 MINUTES FOLLOWING" + prevailing +
                            " ORDER BY 1, 3 LIMIT 100",
            };
            for (int i = 0; i < queries.length; i++) {
                final String query = queries[i];
                sqlExecutionContext.setParallelWindowJoinEnabled(false);
                // The bug is parallel-only, so the differential is worthless unless the two arms really
                // took different routes. Pin each arm's factory, or a gate change turns this into the
                // single-threaded path compared against itself.
                assertWindowJoinParallelism(query, false);
                sink.clear();
                printSql(query, sink);
                final String expected = sink.toString();
                // Guard against a vacuous comparison: the fixed bug crashes rather than returning wrong
                // rows, so a result that is empty - or all-null - on both paths would let a regression pass.
                assertNonVacuousOracle(query, expected);

                sqlExecutionContext.setParallelWindowJoinEnabled(true);
                assertWindowJoinParallelism(query, true);
                sink.clear();
                printSql(query, sink);
                TestUtils.assertEquals(query, expected, sink);
            }
        });
    }

    @Test
    public void testWindowJoinUnqualifiedColumnReads() throws Exception {
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES ('A', 1.0, '2024-01-01'), ('B', 2.0, '2024-01-02')");
            execute("CREATE TABLE s (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO s VALUES ('A', 10.0, '2024-01-01'), ('B', 20.0, '2024-01-02')");
            execute("CREATE TABLE s2 (sym SYMBOL, v DOUBLE, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE j (sym SYMBOL, z DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String range = " RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING";
            final String join = " FROM m a WINDOW JOIN s c ON (a.sym = c.sym)" + range;
            final String join2 = join + " WINDOW JOIN s d ON (a.sym = d.sym)" + range;
            final String pivot = "SELECT *" + join;

            // what the select list reads outside its aggregates, in every spelling of the select list
            assertAmbiguous("SELECT sym" + join, "sym");
            assertAmbiguous("SELECT ts" + join, "ts");
            assertAmbiguous("SELECT sym s1" + join, "sym");
            assertAmbiguous("SELECT DISTINCT sym" + join, "sym");
            assertAmbiguous("SELECT sym || 'x' y" + join, "sym");
            assertAmbiguous("SELECT ts::LONG y" + join, "ts");
            assertAmbiguous("SELECT a.sym, concat(a.sym, sym) y" + join, "sym");
            assertAmbiguous("SELECT CASE WHEN v > 0 THEN sym ELSE 'n' END y" + join, "sym");
            assertAmbiguous("SELECT a.ts, avg(c.price) + length(sym) x" + join, "sym");
            assertAmbiguous("SELECT * FROM (SELECT ts" + join + ")", "ts");
            assertAmbiguous("WITH q AS (SELECT sym" + join + ") SELECT * FROM q", "sym");
            assertAmbiguous("SELECT sym FROM m WINDOW JOIN s ON (m.sym = s.sym)" + range, "sym");

            // the filter of the master, and an order the select list does not name
            assertAmbiguous("SELECT a.ts, avg(c.price) x" + join + " WHERE sym = 'A'", "sym");
            assertAmbiguous("SELECT a.ts, avg(c.price) x" + join + " WHERE v > 0 AND ts > 0", "ts");
            assertAmbiguous("SELECT a.ts, avg(c.price) x" + join + " ORDER BY sym", "sym");
            assertAmbiguous("SELECT a.ts, avg(c.price) x" + join + " ORDER BY sym DESC, a.ts", "sym");
            assertAmbiguous("SELECT a.ts, avg(c.price) x" + join + " ORDER BY length(sym)", "sym");
            assertAmbiguous("SELECT a.sym, avg(c.price) x" + join + " ORDER BY ts", "ts");

            // several slaves, and a column of a slave other than the first the master holds as well
            assertAmbiguous("SELECT sym" + join2, "sym");
            assertAmbiguous("SELECT price" + join2, "price");
            assertAmbiguous("SELECT a.ts, avg(price) x" + join2, "price");
            assertAmbiguous("SELECT a.ts, first(price) x" + join2, "price");
            assertAmbiguous("SELECT a.ts, first(v) x" + join + " WINDOW JOIN s2 d ON (a.sym = d.sym)" + range, "v");

            // a master that joins tables of its own
            assertAmbiguous("SELECT sym, avg(c.price) x FROM m a JOIN j b ON (a.sym = b.sym) WINDOW JOIN s c ON (a.sym = c.sym)" + range, "sym");

            // PIVOT over the join
            assertAmbiguous(pivot + " PIVOT (sum(c.price) FOR sym IN ('A') GROUP BY a.ts)", "sym");
            assertAmbiguous(pivot + " PIVOT (sum(c.price) FOR a.sym IN ('A') GROUP BY ts)", "ts");
            assertAmbiguous(pivot + " WHERE sym = 'A' PIVOT (sum(c.price) FOR a.sym IN ('A') GROUP BY a.ts)", "sym");

            // a column only the slave holds is out of reach outside an aggregate
            final String slaveRead = "WINDOW join cannot reference right table non-aggregate column: ";
            assertExceptionNoLeakCheck("SELECT price" + join, 7, slaveRead + "price");
            assertExceptionNoLeakCheck("SELECT price + 1 y" + join, 7, slaveRead + "price");
            assertExceptionNoLeakCheck("SELECT a.sym, c.price + 1 y" + join, 14, slaveRead + "c.price");
            final String ordered = "SELECT a.ts, avg(c.price) x" + join + " ORDER BY ";
            assertExceptionNoLeakCheck(ordered + "price", ordered.length(), slaveRead + "price");
            assertExceptionNoLeakCheck(ordered + "c.price", ordered.length(), slaveRead + "c.price");
            assertExceptionNoLeakCheck(ordered + "c.sym", ordered.length(), slaveRead + "c.sym");
            assertExceptionNoLeakCheck(ordered + "price + 1", ordered.length(), slaveRead + "price");

            // what one model holds keeps working, whatever the spelling
            assertQuery("SELECT a.sym, v, a.v v2, avg(c.price) x, avg(price) y, avg(c.price) + v z" + join + " ORDER BY a.ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            sym\tv\tv2\tx\ty\tz
                            A\t1.0\t1.0\t10.0\t10.0\t11.0
                            B\t2.0\t2.0\t20.0\t20.0\t22.0
                            """);
            assertQuery("SELECT a.ts, a.sym, avg(c.price) x" + join + " WHERE v > 1 AND a.sym = 'B' ORDER BY sym, ts, x")
                    .noLeakCheck()
                    .returns("""
                            ts\tsym\tx
                            2024-01-02T00:00:00.000000Z\tB\t20.0
                            """);
            assertQuery("SELECT a.ts, avg(c.price) x" + join + " ORDER BY v DESC")
                    .noLeakCheck()
                    .returns("""
                            ts\tx
                            2024-01-02T00:00:00.000000Z\t20.0
                            2024-01-01T00:00:00.000000Z\t10.0
                            """);
        });
    }

    @Test
    public void testWindowJoinVectorizedAggregatesOverDistinctArguments() throws Exception {
        // A vectorized WINDOW JOIN computes the argument of two aggregates once when it finds the
        // arguments equivalent. Each pair below reads the same columns, constants and branches, yet
        // computes different values: another operation, a constant that the function holds in a
        // field rather than among its arguments, or a CASE with other keys.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES ('a', '1970-01-01T00:00:10.000000Z')");
            execute("""
                    CREATE TABLE s AS (
                        SELECT 'a'::SYMBOL sym, (x * 1_000_000)::TIMESTAMP ts, x v,
                            x::BYTE bt, x::SHORT sh, (x + 96)::CHAR ch, x::INT i, x::INT::IPv4 ip, x l, x::FLOAT f,
                            x::DOUBLE d, x::DATE dt, x::TIMESTAMP tm, x = 1 b, x::STRING str, x::VARCHAR vc,
                            x::SYMBOL sy, cast(x::STRING AS GEOHASH(1c)) g, x::DECIMAL(18,2) d64, x::DECIMAL(38,2) d128,
                            x::DECIMAL(76,2) d256, to_uuid(x, 0) u, to_long256(x, 0, 0, 0) l256, ARRAY[x::DOUBLE] a
                        FROM long_sequence(4)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            // The window of the master row holds the slave rows x = 1..4. A CASE key of value 1 picks
            // x = 1, a key of value 2 picks x = 2, and b is true at x = 1 only.
            final String[][] columnAndKeys = {
                    {"bt", "1::BYTE", "2::BYTE"},
                    {"sh", "1::SHORT", "2::SHORT"},
                    {"ch", "'a'", "'b'"},
                    {"i", "1", "2"},
                    {"ip", "'0.0.0.1'", "'0.0.0.2'"},
                    {"l", "1", "2"},
                    {"f", "1.0", "2.0"},
                    {"d", "1.0", "2.0"},
                    {"dt", "1::DATE", "2::DATE"},
                    {"tm", "1::TIMESTAMP", "2::TIMESTAMP"},
                    {"str", "'1'", "'2'"},
                    {"vc", "'1'", "'2'"},
                    {"sy", "'1'", "'2'"},
                    {"g", "#1", "#2"},
                    {"d64", "1", "2"},
                    {"d128", "1", "2"},
                    {"d256", "1", "2"},
                    {"u", "to_uuid(1, 0)", "to_uuid(2, 0)"},
                    {"l256", "to_long256(1, 0, 0, 0)", "to_long256(2, 0, 0, 0)"},
                    {"a", "ARRAY[1.0]", "ARRAY[2.0]"}
            };
            final ObjList<String[]> pairs = new ObjList<>();
            for (String[] row : columnAndKeys) {
                pairs.add(new String[]{
                        "sum(CASE s." + row[0] + " WHEN " + row[1] + " THEN s.v ELSE 0 END)",
                        "sum(CASE s." + row[0] + " WHEN " + row[2] + " THEN s.v ELSE 0 END)",
                        "1\t2"
                });
            }
            pairs.add(new String[]{"sum(CASE s.b WHEN true THEN s.v ELSE 0 END)", "sum(CASE s.b WHEN false THEN s.v ELSE 0 END)", "1\t9"});
            // the same keys and branches, each key picking the other branch
            pairs.add(new String[]{
                    "sum(CASE s.i WHEN 1 THEN s.v WHEN 2 THEN s.l * 10 ELSE 0 END)",
                    "sum(CASE s.i WHEN 2 THEN s.v WHEN 1 THEN s.l * 10 ELSE 0 END)",
                    "21\t12"
            });
            // a NULL operand picks the branch of the NULL key
            pairs.add(new String[]{
                    "sum(CASE NULL WHEN 1 THEN s.v WHEN NULL THEN s.l * 10 ELSE 0 END)",
                    "sum(CASE NULL WHEN NULL THEN s.v WHEN 1 THEN s.l * 10 ELSE 0 END)",
                    "100\t10"
            });
            pairs.add(new String[]{"sum(abs(s.v))", "sum(-s.v)", "10\t-10"});
            pairs.add(new String[]{"sum(s.v + s.l)", "sum(s.v - s.l)", "20\t0"});
            pairs.add(new String[]{"sum(round(s.d, 0))", "sum(round(s.d, -1))", "10.0\t0.0"});
            pairs.add(new String[]{
                    "max(dateadd('s', 1, s.tm))",
                    "max(dateadd('m', 1, s.tm))",
                    "1970-01-01T00:00:01.000004Z\t1970-01-01T00:01:00.000004Z"
            });
            // the WINDOW JOIN with and without a symbol to join on, run serially and in parallel
            final String[][] onAndPlans = {
                    {" ON m.sym = s.sym", "Window Fast Join\n  vectorized: true\n", "Async Window Fast Join workers: 1\n  vectorized: true\n"},
                    {"", "Window Join\n", "Async Window Join workers: 1\n  vectorized: true\n"}
            };
            for (String[] onAndPlan : onAndPlans) {
                for (int parallel = 0; parallel < 2; parallel++) {
                    sqlExecutionContext.setParallelWindowJoinEnabled(parallel == 1);
                    for (int i = 0, n = pairs.size(); i < n; i++) {
                        final String[] pair = pairs.getQuick(i);
                        assertQuery("SELECT " + pair[0] + " a, " + pair[1] + " b FROM m WINDOW JOIN s" + onAndPlan[0]
                                + " RANGE BETWEEN 10 SECONDS PRECEDING AND CURRENT ROW")
                                .noLeakCheck()
                                .noRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining(onAndPlan[1 + parallel])
                                .withBatchPlanContaining("Window Join", onAndPlan[0].isEmpty() ? null : "condition: sym = sym")
                                .returns("a\tb\n" + pair[2] + "\n");
                    }
                }
            }
        });
    }

    @Test
    public void testWindowJoinVectorizedSharedColumnAggregates() throws Exception {
        // Multiple vectorized slave aggregates where two share one slave column dedup to a single
        // column slot. The per-worker reduce path kept its function args function-indexed (an entry
        // per aggregate, null for the deduped one) while the types and column slots stayed
        // column-indexed, so a worker overran them: AssertionError in the general factory,
        // "valueIndex out of bounds" in the fast factory. Cross-checked against the single-threaded
        // result for both factories. Throws on HEAD without the fix.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 2);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WINDOW_JOIN_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_THRESHOLD, 1);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_SPIN_TIMEOUT, 2_000_000_000L);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(() -> 4);
            executeWithPool(
                    pool,
                    (engine, compiler, sqlExecutionContext) -> {
                        // v is CHAR, whose first/last are thread-unsafe, so the planner builds
                        // per-worker group-by function copies - the path the bug lives on. n is INT for
                        // the second, distinct column slot.
                        engine.execute(
                                "create table trades (ts timestamp, sym symbol, v char, n int) " +
                                        "timestamp(ts) partition by day",
                                sqlExecutionContext
                        );
                        engine.execute(
                                "create table prices (ts timestamp, sym symbol, v char, n int) " +
                                        "timestamp(ts) partition by day",
                                sqlExecutionContext
                        );
                        // 4000 master rows over small page frames fan hundreds of frames out to the 4 pool
                        // workers, so the per-worker reduce path (where the bug lives) is reliably hit.
                        engine.execute(
                                "insert into trades select " +
                                        "'2023-01-01T00:00:00.000000Z'::timestamp + (1_000_000 * x), " +
                                        "rnd_symbol('TSLA', 'AMZN', 'META'), rnd_char(), rnd_int() " +
                                        "from long_sequence(4000)",
                                sqlExecutionContext
                        );
                        engine.execute(
                                "insert into prices select " +
                                        "'2023-01-01T00:00:00.000000Z'::timestamp + (100_000 * x), " +
                                        "rnd_symbol('TSLA', 'AMZN', 'META'), rnd_char(), rnd_int() " +
                                        "from long_sequence(40_000)",
                                sqlExecutionContext
                        );
                        TestUtils.drainWalQueue(engine);

                        // first/last/count are order-independent and bit-exact, so the parallel result
                        // matches the single-threaded one (a floating-point sum/avg would diverge in the
                        // last ULP between the two paths).
                        final String prevailing = includePrevailing ? " INCLUDE PREVAILING" : " EXCLUDE PREVAILING";
                        final String[] queries = {
                                // General (non-keyed) factory: first/last over v dedup to one column slot,
                                // count over n is the second.
                                "SELECT t.sym, t.ts, first(p.v), last(p.v), count(p.n) " +
                                        "FROM trades t WINDOW JOIN prices p " +
                                        "RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING" + prevailing +
                                        " ORDER BY 1, 2",
                                // Fast (symbol-keyed) factory: same shape with a symbol equality join key.
                                "SELECT t.sym, t.ts, first(p.v), last(p.v), count(p.n) " +
                                        "FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
                                        "RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING" + prevailing +
                                        " ORDER BY 1, 2",
                        };
                        final StringSink expectedSink = new StringSink();
                        final StringSink actualSink = new StringSink();
                        for (int i = 0; i < queries.length; i++) {
                            final String query = queries[i];
                            sqlExecutionContext.setParallelWindowJoinEnabled(false);
                            TestUtils.printSql(compiler, sqlExecutionContext, query, expectedSink);
                            // The fixed bug throws rather than returning wrong rows, so a result that is
                            // empty - or all-null - on both paths would let a regression pass.
                            assertNonVacuousOracle(query, expectedSink.toString());

                            sqlExecutionContext.setParallelWindowJoinEnabled(true);
                            TestUtils.printSql(compiler, sqlExecutionContext, query, actualSink);

                            TestUtils.assertEquals(query, expectedSink, actualSink);
                        }

                        // Independent oracle for the EXCLUDE PREVAILING case: a plain LEFT JOIN over the
                        // same [M-5s, M+5s] window computes count(p.n) through a different code path than
                        // the WINDOW JOIN reduce, so a miscompute shared by the single-threaded and parallel
                        // window-join paths (which the cross-check above would not catch) is caught here.
                        // Only count is checked: first/last over CHAR are order-dependent and have no
                        // simple plain-SQL oracle. INCLUDE PREVAILING adds the carried prevailing row and
                        // has no plain-SQL oracle either, so it relies on the cross-check above.
                        if (!includePrevailing) {
                            final String[] oracleJoinKeys = {"", "t.sym = p.sym AND "};
                            final String[] windowJoinOn = {"", " ON (t.sym = p.sym)"};
                            for (int i = 0; i < oracleJoinKeys.length; i++) {
                                expectedSink.clear();
                                TestUtils.printSql(
                                        compiler,
                                        sqlExecutionContext,
                                        "SELECT t.sym, t.ts, count(p.n) AS a0 " +
                                                "FROM trades t LEFT JOIN prices p " +
                                                "ON " + oracleJoinKeys[i] +
                                                "p.ts >= dateadd('s', -5, t.ts) AND p.ts <= dateadd('s', 5, t.ts) " +
                                                "GROUP BY t.sym, t.ts ORDER BY 1, 2",
                                        expectedSink
                                );
                                for (boolean parallel : new boolean[]{false, true}) {
                                    sqlExecutionContext.setParallelWindowJoinEnabled(parallel);
                                    final String q = "SELECT t.sym, t.ts, count(p.n) AS a0 " +
                                            "FROM trades t WINDOW JOIN prices p" + windowJoinOn[i] + " " +
                                            "RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING " +
                                            "ORDER BY 1, 2";
                                    actualSink.clear();
                                    TestUtils.printSql(compiler, sqlExecutionContext, q, actualSink);
                                    TestUtils.assertEquals(
                                            "count oracle parallel=" + parallel + " keyed=" + (i == 1),
                                            expectedSink,
                                            actualSink
                                    );
                                }
                            }
                        }
                    }
            );
        });
    }

    @Test
    public void testWindowJoinWithComplicityAggFunctions() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);

        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE trades (
                                ts TIMESTAMP,
                                sym SYMBOL,
                                price DOUBLE
                            ) timestamp(ts);
                            """
            );
            execute(
                    """
                            CREATE TABLE prices (
                                ts TIMESTAMP,
                                sym SYMBOL,
                                val0 DOUBLE,
                                val1 DOUBLE
                            ) timestamp(ts);
                            """
            );

            assertQuery("""
                    SELECT t.ts, t.sym, t.price, first(val0) agg0, last(val1) agg1, sum(val1) agg2, last(val1) agg3
                    FROM trades t
                    WINDOW JOIN prices p
                    """ +
                    "RANGE BETWEEN 773 microseconds PRECEDING AND 773 microseconds FOLLOWING" + (includePrevailing ? " INCLUDE PREVAILING " : " EXCLUDE PREVAILING ") +
                    """
                            ORDER BY t.ts, t.sym
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [ts, sym]
                                SelectedRecord
                                    Async Window Join workers: 1
                                      vectorized: true
                            """ +
                            "          window lo: 773 preceding" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n") +
                            """
                                              window hi: 773 following
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: trades
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: prices
                                    """)
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "range: between 773u preceding and 773u following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "first(val0) AS agg0",
                            "last(val1) AS agg1",
                            "sum(val1) AS agg2"
                    )
                    .timestamp("ts")
                    .returns("ts\tsym\tprice\tagg0\tagg1\tagg2\tagg3\n");

            assertQuery("""
                    SELECT t.ts, t.sym, t.price, first(val0) agg0, last(val1) agg1, sum(val1) agg2, last(val1) agg3
                    FROM trades t
                    WINDOW JOIN prices p
                    """ +
                    " RANGE BETWEEN 773 microseconds PRECEDING AND 773 microseconds FOLLOWING" + (includePrevailing ? " INCLUDE PREVAILING " : " EXCLUDE PREVAILING ") +
                    """
                            ORDER BY ts, sym;""")
                    .withPlan("""
                            Encode sort
                              keys: [ts, sym]
                                SelectedRecord
                                    Async Window Join workers: 1
                                      vectorized: true
                            """ +
                            "          window lo: 773 preceding" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n") +
                            """
                                              window hi: 773 following
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: trades
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: prices
                                    """)
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Window Join",
                            "range: between 773u preceding and 773u following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "first(val0) AS agg0",
                            "last(val1) AS agg1",
                            "sum(val1) AS agg2"
                    )
                    .timestamp("ts")
                    .returns("ts\tsym\tprice\tagg0\tagg1\tagg2\tagg3\n");

            assertQuery("""
                    SELECT t.ts, t.sym, t.price, first(val0 + 1) - last(val1 + 1) agg1, sum(val1 + 2) - last(val1 + 2) agg2
                    FROM trades t
                    WINDOW JOIN prices p
                    """ +
                    "RANGE BETWEEN 773 microseconds PRECEDING AND 773 microseconds FOLLOWING" + (includePrevailing ? " INCLUDE PREVAILING " : " EXCLUDE PREVAILING ") +
                    """
                            ORDER BY t.ts, t.sym""")
                    .withPlan("""
                            Encode sort
                              keys: [ts, sym]
                                VirtualRecord
                                  functions: [ts,sym,price,first-last,sum-last1]
                                    Async Window Join workers: 1
                                      vectorized: true
                            """ +
                            "          window lo: 773 preceding" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n") +
                            """
                                              window hi: 773 following
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: trades
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: prices
                                    """)
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Projection",
                            "first - last AS agg1",
                            "sum - last1 AS agg2",
                            "Window Join",
                            "range: between 773u preceding and 773u following",
                            "prevailing: " + (includePrevailing ? "include" : "exclude")
                    )
                    .timestamp("ts")
                    .returns("ts\tsym\tprice\tagg1\tagg2\n");
        });
    }

    @Test
    public void testWindowJoinWithConstantFilter() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("select t.sym, t.price, t.ts, sum(p.price) sum_price " +
                    "from (trades limit 10, 13) t " +
                    "window join prices p " +
                    "on (t.sym=p.sym) " +
                    " range between 1 second preceding and 1 second following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "where 42=42;")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(includePrevailing ?
                            """
                                    sym	price	ts	sum_price
                                    TSLA	400.0	2023-01-01T09:10:00.000000Z	800.0
                                    TSLA	401.0	2023-01-01T09:11:00.000000Z	400.5
                                    AMZN	500.0	2023-01-01T09:12:00.000000Z	1000.0
                                    """
                            : """
                            sym	price	ts	sum_price
                            TSLA	400.0	2023-01-01T09:10:00.000000Z	400.5
                            TSLA	401.0	2023-01-01T09:11:00.000000Z	null
                            AMZN	500.0	2023-01-01T09:12:00.000000Z	500.5
                            """);

            assertQuery("select t.sym, t.price, t.ts, sum(p.price) sum_price " +
                    "from (trades limit 10, 13) t " +
                    "window join prices p " +
                    "on (t.sym=p.sym) " +
                    " range between 1 second preceding and 1 second following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "where 42=43;")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            sym	price	ts	sum_price
                            """);
        });
    }

    @Test
    public void testWindowJoinWithConstantJoinFilter() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("select t.sym, t.price, t.ts, sum(p.price) sum_price " +
                    "from (trades limit 13) t " +
                    "window join prices p " +
                    "on (42=42) " +
                    " range between 1 second preceding and 1 second following" + (includePrevailing ? " include prevailing;" : " exclude prevailing;"))
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(includePrevailing ?
                            """
                                    sym	price	ts	sum_price
                                    	null	2023-01-01T09:00:00.000000Z	null
                                    	null	2023-01-01T09:01:00.000000Z	null
                                    	null	2023-01-01T09:02:00.000000Z	null
                                    	null	2023-01-01T09:03:00.000000Z	null
                                    	null	2023-01-01T09:04:00.000000Z	null
                                    	null	2023-01-01T09:05:00.000000Z	null
                                    	null	2023-01-01T09:06:00.000000Z	null
                                    	null	2023-01-01T09:07:00.000000Z	null
                                    	null	2023-01-01T09:08:00.000000Z	null
                                    	null	2023-01-01T09:09:00.000000Z	399.5
                                    TSLA	400.0	2023-01-01T09:10:00.000000Z	800.0
                                    TSLA	401.0	2023-01-01T09:11:00.000000Z	900.0
                                    AMZN	500.0	2023-01-01T09:12:00.000000Z	1000.0
                                    """
                            : """
                            sym	price	ts	sum_price
                            	null	2023-01-01T09:00:00.000000Z	null
                            	null	2023-01-01T09:01:00.000000Z	null
                            	null	2023-01-01T09:02:00.000000Z	null
                            	null	2023-01-01T09:03:00.000000Z	null
                            	null	2023-01-01T09:04:00.000000Z	null
                            	null	2023-01-01T09:05:00.000000Z	null
                            	null	2023-01-01T09:06:00.000000Z	null
                            	null	2023-01-01T09:07:00.000000Z	null
                            	null	2023-01-01T09:08:00.000000Z	null
                            	null	2023-01-01T09:09:00.000000Z	399.5
                            TSLA	400.0	2023-01-01T09:10:00.000000Z	400.5
                            TSLA	401.0	2023-01-01T09:11:00.000000Z	499.5
                            AMZN	500.0	2023-01-01T09:12:00.000000Z	500.5
                            """);
        });
    }

    @Test
    public void testWindowJoinWithMasterLimit() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price) window_price " +
                        "from (trades limit 5) t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                with t as (select * from trades limit 5)
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from t
                                            left join prices p
                                            on t.sym = p.sym and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from t
                                            join prices p
                                            on t.sym = p.sym and p.ts <= dateadd('m', 1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            String nanoZeros = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "" : "000";
            String whatToDoWithPrevailing = includePrevailing ? "include" : "exclude";
            assertQuery(String.format("""
                            SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price
                            FROM (trades LIMIT 5) t
                            WINDOW JOIN prices p
                            ON (t.sym = p.sym)
                               RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING %s PREVAILING
                            ORDER BY t.ts, t.sym
                            """,
                    whatToDoWithPrevailing))
                    .withPlan(String.format("""
                            Encode sort
                              keys: [ts, sym]
                                Window Fast Join
                                  vectorized: true
                                  symbol: sym=sym
                                  window lo: 60000000%1$s preceding (%2$s prevailing)
                                  window hi: 60000000%1$s following
                                    Limit value: 5 skip-rows: 0 take-rows: 5
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: prices
                            """, nanoZeros, whatToDoWithPrevailing))
                    .withBatchPlanContaining("Sort", "keys: [ts, sym]", "Window Join", "Limit", "prevailing: " + whatToDoWithPrevailing, "condition: sym = sym")
                    .timestamp("ts")
                    .expectSize()
                    .returns(sink);
        });
    }

    @Test
    public void testWindowJoinWithMasterLimitOffsetFilter() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            // fast factory
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, max(concat(p.price, '000')) f " +
                        "from (trades where ts > '2023-01-01T09:00:00Z' limit 1, 4) t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                with t as (trades where ts > '2023-01-01T09:00:00Z' limit 1, 4)
                                select sym,price,ts, max(concat(price1, '000')) f from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from t
                                            left join prices p
                                            on t.sym = p.sym and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from t
                                            join prices p
                                            on t.sym = p.sym and p.ts <= dateadd('m', 1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            String whatToDoWithPrevailing = includePrevailing ? "include" : "exclude";
            String nanoZeros = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "" : "000";
            boolean isLeftMicroTs = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType());
            boolean isRightMicroTs = ColumnType.isTimestampMicro(rightTableTimestampType.getTimestampType());
            String planFragment = includePrevailing || isLeftMicroTs != isRightMicroTs
                    ? "Frame forward scan on: prices"
                    : String.format("""
                            Interval forward scan on: prices
                                          intervals: [("2023-01-01T08:59:00.00000%sZ","MAX")]""",
                    isLeftMicroTs ? (isRightMicroTs ? "1" : "1000") : (isRightMicroTs ? "0" : "0001"));
            assertQuery(String.format("""
                    SELECT t.sym, t.price, t.ts, max(concat(p.price, '000')) f
                    FROM (trades WHERE ts > '2023-01-01T09:00:00Z' LIMIT 1, 4) t
                    WINDOW JOIN prices p
                    ON (t.sym = p.sym)
                      RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING %s PREVAILING
                    ORDER BY t.ts, t.sym
                    """, whatToDoWithPrevailing))
                    .withPlan(String.format("""
                            Encode sort
                              keys: [ts, sym]
                                Window Fast Join
                                  vectorized: false
                                  symbol: sym=sym
                                  window lo: 60000000%1$s preceding (%2$s prevailing)
                                  window hi: 60000000%1$s following
                                    Limit left: 1 right: 4 skip-rows-max: 1 take-rows-max: 3
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: trades
                                              intervals: [("2023-01-01T09:00:00.%1$s000001Z","MAX")]
                                    PageFrame
                                        Row forward scan
                                        %3$s
                            """, nanoZeros, whatToDoWithPrevailing, planFragment))
                    .withBatchPlanContaining("Sort", "keys: [ts, sym]", "Window Join", "Limit", "Interval Scan", "trades", "prevailing: " + whatToDoWithPrevailing, "condition: sym = sym")
                    .timestamp("ts")
                    .returns(sink);

            // fast factory, vectorized
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price) window_price, count(p.ts) as cnt " +
                        "from (trades where ts > '2023-01-01T09:00:00Z' limit 1, 4) t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                with t as (trades where ts > '2023-01-01T09:00:00Z' limit 1, 4)
                                select sym,price,ts, sum(price1) window_price, count(pts) as cnt from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from t
                                            left join prices p
                                            on t.sym = p.sym and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from t
                                            join prices p
                                            on t.sym = p.sym and p.ts <= dateadd('m', 1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery(String.format("""
                    SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price, count() AS cnt
                    FROM (trades WHERE ts > '2023-01-01T09:00:00Z' LIMIT 1, 4) t
                    WINDOW JOIN prices p
                    ON (t.sym = p.sym)
                      RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING %s PREVAILING
                    ORDER BY t.ts, t.sym
                    """, whatToDoWithPrevailing))
                    .withPlan(String.format("""
                            Encode sort
                              keys: [ts, sym]
                                Window Fast Join
                                  vectorized: true
                                  symbol: sym=sym
                                  window lo: 60000000%1$s preceding (%2$s prevailing)
                                  window hi: 60000000%1$s following
                                    Limit left: 1 right: 4 skip-rows-max: 1 take-rows-max: 3
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: trades
                                              intervals: [("2023-01-01T09:00:00.%1$s000001Z","MAX")]
                                    PageFrame
                                        Row forward scan
                                        %3$s
                            """, nanoZeros, whatToDoWithPrevailing, planFragment))
                    .withBatchPlanContaining("Sort", "keys: [ts, sym]", "Window Join", "Limit", "Interval Scan", "trades", "prevailing: " + whatToDoWithPrevailing, "condition: sym = sym")
                    .timestamp("ts")
                    .returns(sink);

            // non-fast factory
            assertQuery(String.format("""
                    SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price, count AS cnt
                    FROM (trades WHERE ts > '2023-01-01T09:00:00Z' LIMIT 1, 4) t
                    WINDOW JOIN prices p
                    ON (concat(t.sym, '_0') = concat(p.sym, '_0'))
                     RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING %s PREVAILING
                    ORDER BY t.ts, t.sym
                    """, whatToDoWithPrevailing))
                    .withPlan(String.format("""
                            Encode sort
                              keys: [ts, sym]
                                Window Join
                                  window lo: 60000000%1$s preceding (%2$s prevailing)
                                  window hi: 60000000%1$s following
                                  join filter: concat([t.sym,'_0'])=concat([p.sym,'_0'])
                                    Limit left: 1 right: 4 skip-rows-max: 1 take-rows-max: 3
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: trades
                                              intervals: [("2023-01-01T09:00:00.00000%1$s1Z","MAX")]
                                    PageFrame
                                        Row forward scan
                                        %3$s
                            """, nanoZeros, whatToDoWithPrevailing, planFragment))
                    .withBatchPlanContaining("Sort", "keys: [ts, sym]", "Window Join", "Limit", "Interval Scan", "trades", "prevailing: " + whatToDoWithPrevailing, "filter: concat(sym, '_0') = concat(sym, '_0')")
                    .timestamp("ts")
                    .returns(sink);
        });
    }

    @Test
    public void testWindowJoinWithPostFilter() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();
            assertQuery("select t.ts, t.sym, sum(p.price) " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    " where p.price > 100;")
                    .noLeakCheck()
                    .fails(171, "Invalid column: p.price");

            assertQuery("select t.sym, t.price, sum(p.price) sum_price " +
                    "from (trades limit 12) t " +
                    "window join prices p " +
                    "on (t.sym=p.sym) " +
                    " range between 1 second preceding and 1 second following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "where 42 = 42 and t.price > 101;")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(includePrevailing ?
                            """
                                    sym	price	sum_price
                                    TSLA	400.0	800.0
                                    TSLA	401.0	400.5
                                    """ :
                            """
                                    sym	price	sum_price
                                    TSLA	400.0	400.5
                                    TSLA	401.0	null
                                    """);
        });
    }

    // Regression test for https://github.com/questdb/questdb/issues/6661
    // SIGSEGV when closing cursor while workers still access slave frame cache.
    @Test
    public void testWindowJoinWithPrevailingOnEmptyResultSetRegression() throws Exception {
        // The bug was in AsyncWindowJoinRecordCursor.close() freeing slaveTimeFrameAddressCache
        // before awaiting worker threads. With small page frames (4-8 rows), parallel execution
        // is triggered even with moderate data sizes.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);

        assertMemoryLeak(() -> {
            // Create trades table (master)
            execute(
                    "CREATE TABLE trades (" +
                            "    symbol SYMBOL," +
                            "    side SYMBOL," +
                            "    price DOUBLE," +
                            "    amount DOUBLE," +
                            "    timestamp TIMESTAMP" +
                            ") timestamp(timestamp) PARTITION BY HOUR"
            );

            // Insert trades - enough rows to create multiple page frames for parallel execution
            execute(
                    "INSERT INTO trades SELECT " +
                            "    rnd_symbol(100, 4, 4, 0) AS symbol," +
                            "    rnd_symbol('buy', 'sell') as side," +
                            "    rnd_double() * 20 + 10 AS price," +
                            "    rnd_double() * 20 + 10 AS amount," +
                            "    timestamp_sequence('2025-01-01', 10000) as timestamp " +
                            "FROM long_sequence(1000)"
            );

            // Create prices table (slave)
            execute(
                    "CREATE TABLE prices (" +
                            "    ts TIMESTAMP," +
                            "    sym SYMBOL," +
                            "    bid DOUBLE," +
                            "    ask DOUBLE" +
                            ") timestamp(ts) PARTITION BY HOUR BYPASS WAL"
            );

            // Insert prices - enough to keep workers busy during close()
            execute(
                    "INSERT INTO prices " +
                            "SELECT " +
                            "    timestamp_sequence('2024-12-31T23', 1000) as ts," +
                            "    rnd_symbol(100, 4, 4, 0)," +
                            "    rnd_double() * 10.0 + 5.0," +
                            "    rnd_double() * 10.0 + 5.0 " +
                            "FROM long_sequence(100000)"
            );

            // Query exercises the window join with parallel execution
            assertQuery("SELECT t.*, avg(p.bid) avg_bid, avg(p.ask) avg_ask " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p ON p.sym = t.symbol " +
                    "RANGE BETWEEN 1 second PRECEDING and 1 second FOLLOWING LIMIT 100")
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .noRandomAccess()
                    .returns("""
                            symbol\tside\tprice\tamount\ttimestamp\tavg_bid\tavg_ask
                            IBBT\tsell\t27.62658038426882\t25.755174211876263\t2025-01-01T00:00:00.000000Z\tnull\tnull
                            SRGO\tsell\t23.775851060898002\t10.159709099174506\t2025-01-01T00:00:00.010000Z\tnull\tnull
                            SSMP\tbuy\t11.565604136302905\t16.244392764407145\t2025-01-01T00:00:00.020000Z\tnull\tnull
                            XKUI\tsell\t10.048915397521615\t13.947353449965911\t2025-01-01T00:00:00.030000Z\tnull\tnull
                            HMLL\tsell\t14.021324739768806\t16.009749043773716\t2025-01-01T00:00:00.040000Z\tnull\tnull
                            FLPB\tbuy\t19.839800343262496\t27.863620707156855\t2025-01-01T00:00:00.050000Z\tnull\tnull
                            VLJU\tsell\t15.83019601640128\t29.917959191564314\t2025-01-01T00:00:00.060000Z\tnull\tnull
                            OUOJ\tsell\t24.934027336260215\t26.80592941625909\t2025-01-01T00:00:00.070000Z\tnull\tnull
                            IBBT\tsell\t20.61751353375695\t21.524088094210946\t2025-01-01T00:00:00.080000Z\tnull\tnull
                            CTGQ\tsell\t13.49968514450758\t11.026703113256238\t2025-01-01T00:00:00.090000Z\tnull\tnull
                            OUOJ\tbuy\t16.843632751428714\t15.84854969504557\t2025-01-01T00:00:00.100000Z\tnull\tnull
                            LTJC\tsell\t29.22396570248674\t29.09283466161919\t2025-01-01T00:00:00.110000Z\tnull\tnull
                            GSHO\tsell\t25.88504507239604\t28.117800596816146\t2025-01-01T00:00:00.120000Z\tnull\tnull
                            DOTS\tsell\t16.41868117763792\t24.86294443626393\t2025-01-01T00:00:00.130000Z\tnull\tnull
                            DYOP\tsell\t26.435305077197874\t15.413707089338455\t2025-01-01T00:00:00.140000Z\tnull\tnull
                            YSBE\tsell\t10.2792159091968\t27.31259131836934\t2025-01-01T00:00:00.150000Z\tnull\tnull
                            ZIMN\tsell\t13.384768613590621\t17.457309579815103\t2025-01-01T00:00:00.160000Z\tnull\tnull
                            SHRU\tsell\t16.3235720755334\t17.701813396489623\t2025-01-01T00:00:00.170000Z\tnull\tnull
                            HYHB\tbuy\t28.86493132935254\t22.759984186895146\t2025-01-01T00:00:00.180000Z\tnull\tnull
                            RGII\tbuy\t19.221926182810602\t18.537842800419824\t2025-01-01T00:00:00.190000Z\tnull\tnull
                            CXZO\tbuy\t10.591679371443165\t21.557635704613368\t2025-01-01T00:00:00.200000Z\tnull\tnull
                            OXPK\tbuy\t28.96576151757136\t20.050827613754144\t2025-01-01T00:00:00.210000Z\tnull\tnull
                            LTJC\tsell\t26.92242339501047\t20.899941634158836\t2025-01-01T00:00:00.220000Z\tnull\tnull
                            DEYY\tsell\t27.533817292847473\t16.116016640182213\t2025-01-01T00:00:00.230000Z\tnull\tnull
                            TJRS\tbuy\t22.959234881347033\t22.10100638570894\t2025-01-01T00:00:00.240000Z\tnull\tnull
                            CTGQ\tsell\t12.921049998677834\t25.435105535889953\t2025-01-01T00:00:00.250000Z\tnull\tnull
                            EDYY\tbuy\t16.30669914546051\t10.06503983223096\t2025-01-01T00:00:00.260000Z\tnull\tnull
                            RXGZ\tsell\t11.786917367439454\t14.001364901858706\t2025-01-01T00:00:00.270000Z\tnull\tnull
                            ZVQE\tsell\t27.791831657324227\t21.39546636906466\t2025-01-01T00:00:00.280000Z\tnull\tnull
                            WCKY\tsell\t13.198423008539908\t13.339624263396804\t2025-01-01T00:00:00.290000Z\tnull\tnull
                            TKVV\tsell\t13.688551244044207\t24.597321155459404\t2025-01-01T00:00:00.300000Z\tnull\tnull
                            LGMX\tsell\t15.941031673027107\t11.20557575211648\t2025-01-01T00:00:00.310000Z\tnull\tnull
                            EPIH\tbuy\t24.17402366454753\t12.73092931821326\t2025-01-01T00:00:00.320000Z\tnull\tnull
                            YFFD\tbuy\t10.880800171783589\t18.085020227121333\t2025-01-01T00:00:00.330000Z\tnull\tnull
                            NWIF\tsell\t20.729207504030697\t26.766120445035824\t2025-01-01T00:00:00.340000Z\tnull\tnull
                            OOZZ\tbuy\t24.795632981855434\t12.15981147992586\t2025-01-01T00:00:00.350000Z\tnull\tnull
                            VTJW\tbuy\t29.12355658415776\t10.22198531343937\t2025-01-01T00:00:00.360000Z\tnull\tnull
                            RFBV\tsell\t22.00243118985623\t24.48473748327055\t2025-01-01T00:00:00.370000Z\tnull\tnull
                            ROMN\tsell\t20.47740062300111\t20.671907152614516\t2025-01-01T00:00:00.380000Z\tnull\tnull
                            FFYU\tbuy\t17.667129080102733\t27.707351259388567\t2025-01-01T00:00:00.390000Z\tnull\tnull
                            SSMP\tsell\t24.67675977610084\t10.033065601247618\t2025-01-01T00:00:00.400000Z\tnull\tnull
                            MSSU\tbuy\t29.953792861511868\t16.978557147036504\t2025-01-01T00:00:00.410000Z\tnull\tnull
                            CTGQ\tsell\t11.476692834981783\t24.030822777492983\t2025-01-01T00:00:00.420000Z\tnull\tnull
                            EDYY\tsell\t27.796452822328803\t23.881835850296664\t2025-01-01T00:00:00.430000Z\tnull\tnull
                            RFBV\tbuy\t19.129335075801645\t12.257218521256053\t2025-01-01T00:00:00.440000Z\tnull\tnull
                            HRIP\tsell\t25.566703507780534\t20.67048768117076\t2025-01-01T00:00:00.450000Z\tnull\tnull
                            ZSRY\tbuy\t25.454640764755734\t16.248916021224627\t2025-01-01T00:00:00.460000Z\tnull\tnull
                            HYHB\tsell\t25.886371535000865\t18.84310317447792\t2025-01-01T00:00:00.470000Z\tnull\tnull
                            HYHB\tbuy\t17.30854044094422\t11.534495828195148\t2025-01-01T00:00:00.480000Z\tnull\tnull
                            QULO\tsell\t26.818160509651435\t13.024224060779295\t2025-01-01T00:00:00.490000Z\tnull\tnull
                            VDZJ\tbuy\t13.167957482341812\t23.085119757130766\t2025-01-01T00:00:00.500000Z\tnull\tnull
                            LPDX\tbuy\t13.212893502033927\t20.129161502324173\t2025-01-01T00:00:00.510000Z\tnull\tnull
                            LPDX\tbuy\t15.728020543309029\t19.826684208375337\t2025-01-01T00:00:00.520000Z\tnull\tnull
                            HRIP\tsell\t18.082032632105324\t10.407817683892535\t2025-01-01T00:00:00.530000Z\tnull\tnull
                            ZLUO\tsell\t23.888298107508575\t21.953229092823626\t2025-01-01T00:00:00.540000Z\tnull\tnull
                            NWIF\tsell\t19.52077225629195\t11.134476656172474\t2025-01-01T00:00:00.550000Z\tnull\tnull
                            ELLK\tbuy\t14.184340811274318\t15.094057822706276\t2025-01-01T00:00:00.560000Z\tnull\tnull
                            DGLO\tsell\t27.738795234919074\t11.621840472934776\t2025-01-01T00:00:00.570000Z\tnull\tnull
                            SLUQ\tbuy\t22.491335936372202\t16.485053950897814\t2025-01-01T00:00:00.580000Z\tnull\tnull
                            LNVT\tsell\t23.98781919191839\t22.137131832694806\t2025-01-01T00:00:00.590000Z\tnull\tnull
                            RXGZ\tsell\t26.29758525834465\t10.423559548894774\t2025-01-01T00:00:00.600000Z\tnull\tnull
                            TMHG\tbuy\t22.723475346083802\t19.901230470039927\t2025-01-01T00:00:00.610000Z\tnull\tnull
                            XKUI\tsell\t25.272695529329088\t20.789125031105968\t2025-01-01T00:00:00.620000Z\tnull\tnull
                            FLRB\tbuy\t15.026396384114975\t21.647820237948338\t2025-01-01T00:00:00.630000Z\tnull\tnull
                            IPHZ\tsell\t24.519935543823234\t14.916923042764703\t2025-01-01T00:00:00.640000Z\tnull\tnull
                            CTGQ\tsell\t17.84229695014247\t28.479029586850537\t2025-01-01T00:00:00.650000Z\tnull\tnull
                            ZSRY\tsell\t25.75285961005529\t14.176304090055979\t2025-01-01T00:00:00.660000Z\tnull\tnull
                            DSWU\tsell\t15.425868155389564\t15.603843765010279\t2025-01-01T00:00:00.670000Z\tnull\tnull
                            CTGQ\tsell\t12.35375275769121\t11.065736133015472\t2025-01-01T00:00:00.680000Z\tnull\tnull
                            ZFKW\tbuy\t25.201101771231546\t23.768298047455954\t2025-01-01T00:00:00.690000Z\tnull\tnull
                            HNIM\tsell\t19.42157626936415\t12.705119479615949\t2025-01-01T00:00:00.700000Z\tnull\tnull
                            MYIC\tsell\t22.493764775978917\t19.71468597797314\t2025-01-01T00:00:00.710000Z\tnull\tnull
                            GXHF\tsell\t27.775586730199752\t21.832838972867037\t2025-01-01T00:00:00.720000Z\tnull\tnull
                            LTJC\tsell\t21.725613069659403\t26.5554305057099\t2025-01-01T00:00:00.730000Z\tnull\tnull
                            GYVF\tsell\t18.092419400178116\t17.60003057461975\t2025-01-01T00:00:00.740000Z\tnull\tnull
                            OQMY\tbuy\t21.85982392034898\t13.26416715258983\t2025-01-01T00:00:00.750000Z\tnull\tnull
                            GLUO\tbuy\t14.657105656174414\t14.424549589606041\t2025-01-01T00:00:00.760000Z\tnull\tnull
                            SRGO\tbuy\t20.719868855416763\t19.693053535393567\t2025-01-01T00:00:00.770000Z\tnull\tnull
                            TJRS\tsell\t14.734617548001221\t16.456405634856537\t2025-01-01T00:00:00.780000Z\tnull\tnull
                            HFOW\tsell\t15.392189805885586\t21.571290760949427\t2025-01-01T00:00:00.790000Z\tnull\tnull
                            VTJW\tbuy\t12.64531233173071\t24.779545760438296\t2025-01-01T00:00:00.800000Z\tnull\tnull
                            FMBE\tbuy\t12.543125456431344\t17.731290506506138\t2025-01-01T00:00:00.810000Z\tnull\tnull
                            VTJW\tsell\t29.532569717902796\t11.232934355723161\t2025-01-01T00:00:00.820000Z\tnull\tnull
                            HFOW\tbuy\t27.844068772068546\t23.87333982916651\t2025-01-01T00:00:00.830000Z\tnull\tnull
                            XKUI\tbuy\t21.038381932392795\t29.348705762370983\t2025-01-01T00:00:00.840000Z\tnull\tnull
                            ZZRM\tbuy\t12.638088085987135\t16.65230824310371\t2025-01-01T00:00:00.850000Z\tnull\tnull
                            FJGE\tsell\t28.043043693990846\t16.15244013383554\t2025-01-01T00:00:00.860000Z\tnull\tnull
                            GSHO\tbuy\t25.175720049547856\t10.225270236798849\t2025-01-01T00:00:00.870000Z\tnull\tnull
                            DGLO\tbuy\t16.787019028000493\t17.96374488715091\t2025-01-01T00:00:00.880000Z\tnull\tnull
                            EDYY\tbuy\t15.648153791985521\t26.109490964090764\t2025-01-01T00:00:00.890000Z\tnull\tnull
                            GIFO\tbuy\t27.17935642395738\t27.285600063219317\t2025-01-01T00:00:00.900000Z\tnull\tnull
                            OQMY\tsell\t10.526727955566603\t27.317233833129286\t2025-01-01T00:00:00.910000Z\tnull\tnull
                            HYHB\tbuy\t10.946844747851184\t22.078349323344476\t2025-01-01T00:00:00.920000Z\tnull\tnull
                            ZSQL\tbuy\t28.53385914328215\t21.02368330902948\t2025-01-01T00:00:00.930000Z\tnull\tnull
                            OLYX\tbuy\t15.30448399238092\t26.809100994112733\t2025-01-01T00:00:00.940000Z\tnull\tnull
                            ROMN\tsell\t21.527383568112796\t20.700330943529384\t2025-01-01T00:00:00.950000Z\tnull\tnull
                            LTJC\tbuy\t11.12198693638817\t13.962977138980627\t2025-01-01T00:00:00.960000Z\tnull\tnull
                            HNZH\tbuy\t28.820793409876465\t13.814646966480208\t2025-01-01T00:00:00.970000Z\tnull\tnull
                            IPHZ\tbuy\t10.37439621579069\t16.06275240804409\t2025-01-01T00:00:00.980000Z\tnull\tnull
                            OXPK\tbuy\t25.128429718796674\t27.43678869894423\t2025-01-01T00:00:00.990000Z\tnull\tnull
                            """);
        });
    }

    @Test
    public void testWindowJoinWithRndFilter() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            prepareTable();

            assertQuery("select t.sym, sum(p.price) sum_price " +
                    "from (trades limit 3) t " +
                    "window join prices p " +
                    "on (t.sym=p.sym) " +
                    " range between 1 second preceding and 1 second following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "where rnd_long() = 42;")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            sym	sum_price
                            """);
        });
    }

    @Test
    public void testWithConstantJoinFilter() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on (0 = 1) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, sum(price1) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on (0 = 1) and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (0 = 1) and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            assertQuery("select t.sym, t.price, t.ts, sum(p.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (0 = 1) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;")
                    .withPlan("""
                            Encode sort light
                              keys: [ts, sym]
                                ExtraNullColumnRecord
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """)
                    .withBatchPlanContaining("Sort", "keys: [ts, sym]", "Window Join", "trades", "filter: false")
                    .withBatchPlanNotContaining("prices")
                    .timestamp("ts")
                    .expectSize()
                    .returns(sink);

            if (!includePrevailing) {
                printSql("select  sum(p.price), t.price t_price, avg(p.price), t.sym, t.ts " +
                        "from trades t " +
                        "left join prices p " +
                        "on (0 = 1) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.sym;", sink);
            } else {
                printSql("""
                                select sum(price1), price t_price, avg(price1), sym, ts from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on (0 = 1) and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (0 = 1) and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by sym;
                                """,
                        sink);
            }
            assertQuery("select sum(p.price), t.price t_price, avg(p.price), t.sym, t.ts " +
                    "from trades t " +
                    "window join prices p " +
                    "on (0 = 1) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.sym;")
                    .withPlan("""
                            Encode sort light
                              keys: [sym]
                                SelectedRecord
                                    ExtraNullColumnRecord
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                            """)
                    .withBatchPlanContaining("Sort", "keys: [sym]", "Window Join", "trades", "filter: false")
                    .withBatchPlanNotContaining("prices")
                    .expectSize()
                    .returns(sink);
        });
    }

    @Test
    public void testWithLimit() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, avg(p.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts limit 3;", sink);
            } else {
                printSql("""
                                select sym,price,ts, avg(price1) window_price from
                                (
                                    select * from (
                                        select t.sym, t.price, t.ts, p.price, p.ts pts
                                        from trades t
                                        left join prices p
                                        on (t.sym = p.sym) and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                    union
                                        select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                        from trades t
                                        join prices p
                                        on (t.sym = p.sym) and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                    ) order by ts
                                )
                                order by ts limit 3;
                                """,
                        sink);
            }
            String nanoZeros = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "" : "000";
            String whatToDoWithPrevailing = includePrevailing ? "include" : "exclude";
            assertQuery(String.format("""
                            SELECT t.sym, t.price, t.ts, avg(p.price) AS window_price
                            FROM trades t
                            WINDOW JOIN prices p
                            ON (t.sym = p.sym)
                                RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING %s PREVAILING
                            LIMIT 3
                            """,
                    whatToDoWithPrevailing))
                    .withPlan(String.format("""
                            Limit value: 3 skip-rows-max: 0 take-rows-max: 3
                                Async Window Fast Join workers: 1
                                  vectorized: true
                                  symbol: sym=sym
                                  window lo: 60000000%1$s preceding (%2$s prevailing)
                                  window hi: 60000000%1$s following
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: prices
                            """, nanoZeros, whatToDoWithPrevailing))
                    .withBatchPlanContaining("Limit", "limit: 3", "Window Join", "prevailing: " + whatToDoWithPrevailing, "condition: sym = sym")
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(sink);
        });
    }

    @Test
    public void testWithOnlyAggregateLeftTableColumn() throws Exception {
        assertMemoryLeak(() -> {
            prepareTable();
            if (!includePrevailing) {
                printSql("select t.sym, t.price, t.ts, sum(t.price) window_price " +
                        "from trades t " +
                        "left join prices p " +
                        "on (t.sym = p.sym) " +
                        " and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts) " +
                        "order by t.ts, t.sym;", sink);
            } else {
                printSql("""
                                select sym,price,ts, sum(price) window_price from
                                (
                                        select * from (
                                            select t.sym, t.price, t.ts, p.price, p.ts pts
                                            from trades t
                                            left join prices p
                                            on (t.sym = p.sym) and p.ts >= dateadd('m', -1, t.ts) AND p.ts <= dateadd('m', 1, t.ts)
                                        union
                                            select sym,price,ts,price1,ts1  from (select t.sym, t.price, t.ts, p.price price1, p.ts as ts1
                                            from trades t
                                            join prices p
                                            on (t.sym = p.sym) and p.ts <= dateadd('m', -1, t.ts)) LATEST ON ts1 PARTITION BY ts, sym
                                        ) order by ts
                                )
                                order by ts, sym;
                                """,
                        sink);
            }
            final String query = "select t.sym, t.price, t.ts, sum(t.price) as window_price " +
                    "from trades t " +
                    "window join prices p " +
                    "on (t.sym = p.sym) " +
                    " range between 1 minute preceding and 1 minute following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by t.ts, t.sym;";
            final String windowBound = ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "60000000" : "60000000000";
            final String prevailingText = includePrevailing ? "(include prevailing)\n" : "(exclude prevailing)\n";
            // With decomposition enabled (default), sum(t.price) decomposes into count() + outer projection.
            assertQuery(query)
                    .noLeakCheck()
                    .withPlan("Encode sort\n" +
                            "  keys: [ts, sym]\n" +
                            "    SelectedRecord\n" +
                            "        VirtualRecord\n" +
                            "          functions: [ts,sym,price,case([0L<count,price*count::double])]\n" +
                            "            Async Window Fast Join workers: 1\n" +
                            "              vectorized: true\n" +
                            "              symbol: sym=sym\n" +
                            "              window lo: " + windowBound + " preceding " + prevailingText +
                            "              window hi: " + windowBound + " following\n" +
                            "                PageFrame\n" +
                            "                    Row forward scan\n" +
                            "                    Frame forward scan on: trades\n" +
                            "                PageFrame\n" +
                            "                    Row forward scan\n" +
                            "                    Frame forward scan on: prices\n")
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, sym]",
                            "Projection",
                            "Window Join",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: sym = sym",
                            "values: [count()]"
                    )
                    .timestamp("ts")
                    .returns(sink);

            // With decomposition disabled, sum(t.price) stays inside the window join.
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "false");
            try {
                assertQuery(query)
                        .noLeakCheck()
                        .withPlan("Encode sort\n" +
                                "  keys: [ts, sym]\n" +
                                "    Async Window Fast Join workers: 1\n" +
                                "      vectorized: false\n" +
                                "      symbol: sym=sym\n" +
                                "      window lo: " + windowBound + " preceding " + prevailingText +
                                "      window hi: " + windowBound + " following\n" +
                                "        PageFrame\n" +
                                "            Row forward scan\n" +
                                "            Frame forward scan on: trades\n" +
                                "        PageFrame\n" +
                                "            Row forward scan\n" +
                                "            Frame forward scan on: prices\n")
                        .withBatchPlanContaining(
                                "Sort",
                                "keys: [ts, sym]",
                                "Window Join",
                                "prevailing: " + (includePrevailing ? "include" : "exclude"),
                                "condition: sym = sym",
                                "values: [sum(price) AS window_price]"
                        )
                        .timestamp("ts")
                        .returns(sink);
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "true");
            }
        });
    }

    @Test
    public void testWithProjectedMasterSymbol() throws Exception {
        // https://github.com/questdb/questdb/issues/7097
        // The master is a sub-select with a virtual column, which forces the master
        // factory to wrap and expose the SYMBOL column through a SymbolColumn rather
        // than a StaticSymbolTable. The fast path must unwrap to the underlying static
        // symbol table instead of crashing with a ClassCastException.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute(
                    "create table trades (" +
                            "  sym symbol," +
                            "  price double," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );
            execute(
                    "create table prices (" +
                            "  sym symbol," +
                            "  bid double," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );

            execute(
                    "insert into trades values " +
                            "('A', 1.0, '2023-01-01T09:00:00.000000Z')," +
                            "('A', 2.0, '2023-01-01T09:01:00.000000Z')," +
                            "('B', 3.0, '2023-01-01T09:00:00.000000Z')," +
                            "('B', 4.0, '2023-01-01T09:02:00.000000Z');"
            );
            execute(
                    "insert into prices values " +
                            "('A', 10.0, '2023-01-01T08:59:30.000000Z')," +
                            "('A', 20.0, '2023-01-01T09:00:30.000000Z')," +
                            "('A', 30.0, '2023-01-01T09:01:30.000000Z')," +
                            "('B', 40.0, '2023-01-01T09:00:00.000000Z')," +
                            "('B', 50.0, '2023-01-01T09:02:30.000000Z');"
            );

            // The virtual `p2` column wraps the master in a VirtualRecordCursorFactory,
            // which does not support page frames, so the single-threaded fast path is used.
            final String query = "SELECT a.sym, a.ts, a.p2, sum(p.bid) AS s " +
                    "FROM (SELECT sym, ts, price + 0 AS p2 FROM trades) a " +
                    "WINDOW JOIN prices p " +
                    "ON (a.sym = p.sym) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING EXCLUDE PREVAILING " +
                    "ORDER BY a.ts, a.sym";

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort
                              keys: [ts, sym]
                                Window Fast Join
                                  vectorized: true
                                  symbol: sym=sym
                                  window lo: 60000000 preceding (exclude prevailing)
                                  window hi: 60000000 following
                                    VirtualRecord
                                      functions: [sym,ts,price+0]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: prices
                            """)
                    .withBatchPlanContaining("Sort", "keys: [ts, sym]", "Window Join", "Projection", "trades", "prices", "prevailing: exclude", "condition: sym = sym")
                    .returns("""
                            sym\tts\tp2\ts
                            A\t2023-01-01T09:00:00.000000Z\t1.0\t30.0
                            B\t2023-01-01T09:00:00.000000Z\t3.0\t40.0
                            A\t2023-01-01T09:01:00.000000Z\t2.0\t50.0
                            B\t2023-01-01T09:02:00.000000Z\t4.0\t50.0
                            """);
        });
    }

    @Test
    public void testWithProjectedMasterSymbolAndJoinFilter() throws Exception {
        // Same projected-master scenario as testWithProjectedMasterSymbol but with an
        // extra predicate on the slave column. The symbol equality is still extracted
        // for the fast-path lookup map, while the remaining predicate is compiled as
        // a join filter that runs against the projected master.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute(
                    "create table trades (" +
                            "  sym symbol," +
                            "  price double," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );
            execute(
                    "create table prices (" +
                            "  sym symbol," +
                            "  bid double," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );

            execute(
                    "insert into trades values " +
                            "('A', 1.0, '2023-01-01T09:00:00.000000Z')," +
                            "('A', 2.0, '2023-01-01T09:01:00.000000Z')," +
                            "('B', 3.0, '2023-01-01T09:00:00.000000Z')," +
                            "('B', 4.0, '2023-01-01T09:02:00.000000Z');"
            );
            execute(
                    "insert into prices values " +
                            "('A', 10.0, '2023-01-01T08:59:30.000000Z')," +
                            "('A', 20.0, '2023-01-01T09:00:30.000000Z')," +
                            "('A', 30.0, '2023-01-01T09:01:30.000000Z')," +
                            "('B', 40.0, '2023-01-01T09:00:00.000000Z')," +
                            "('B', 50.0, '2023-01-01T09:02:30.000000Z');"
            );

            final String query = "SELECT a.sym, a.ts, a.p2, sum(p.bid) AS s " +
                    "FROM (SELECT sym, ts, price + 0 AS p2 FROM trades) a " +
                    "WINDOW JOIN prices p " +
                    "ON (a.sym = p.sym AND p.bid > 15) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING EXCLUDE PREVAILING " +
                    "ORDER BY a.ts, a.sym";

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort
                              keys: [ts, sym]
                                Window Fast Join
                                  vectorized: false
                                  symbol: sym=sym
                                  window lo: 60000000 preceding (exclude prevailing)
                                  window hi: 60000000 following
                                  join filter: 15<p.bid
                                    VirtualRecord
                                      functions: [sym,ts,price+0]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: prices
                            """)
                    .withBatchPlanContaining("Sort", "keys: [ts, sym]", "Window Join", "Projection", "trades", "prices", "prevailing: exclude", "condition: sym = sym", "filter: bid > 15")
                    .returns("""
                            sym\tts\tp2\ts
                            A\t2023-01-01T09:00:00.000000Z\t1.0\t20.0
                            B\t2023-01-01T09:00:00.000000Z\t3.0\t40.0
                            A\t2023-01-01T09:01:00.000000Z\t2.0\t50.0
                            B\t2023-01-01T09:02:00.000000Z\t4.0\t50.0
                            """);
        });
    }

    @Test
    public void testWithProjectedMasterSymbolIncludePrevailing() throws Exception {
        // INCLUDE PREVAILING variant of testWithProjectedMasterSymbol. Exercises the
        // WindowJoinWithPrevailingFastRecordCursor path, which shares setupSlaveLookupMap
        // with the EXCLUDE PREVAILING cursor and therefore relies on the same symbol-table
        // unwrap.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute(
                    "create table trades (" +
                            "  sym symbol," +
                            "  price double," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );
            execute(
                    "create table prices (" +
                            "  sym symbol," +
                            "  bid double," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );

            execute(
                    "insert into trades values " +
                            "('A', 1.0, '2023-01-01T09:00:00.000000Z')," +
                            "('A', 2.0, '2023-01-01T09:01:00.000000Z')," +
                            "('B', 3.0, '2023-01-01T09:00:00.000000Z')," +
                            "('B', 4.0, '2023-01-01T09:02:00.000000Z');"
            );
            execute(
                    "insert into prices values " +
                            "('A', 10.0, '2023-01-01T08:59:30.000000Z')," +
                            "('A', 20.0, '2023-01-01T09:00:30.000000Z')," +
                            "('A', 30.0, '2023-01-01T09:01:30.000000Z')," +
                            "('B', 40.0, '2023-01-01T09:00:00.000000Z')," +
                            "('B', 50.0, '2023-01-01T09:02:30.000000Z');"
            );

            final String query = "SELECT a.sym, a.ts, a.p2, sum(p.bid) AS s " +
                    "FROM (SELECT sym, ts, price + 0 AS p2 FROM trades) a " +
                    "WINDOW JOIN prices p " +
                    "ON (a.sym = p.sym) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING INCLUDE PREVAILING " +
                    "ORDER BY a.ts, a.sym";

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort
                              keys: [ts, sym]
                                Window Fast Join
                                  vectorized: true
                                  symbol: sym=sym
                                  window lo: 60000000 preceding (include prevailing)
                                  window hi: 60000000 following
                                    VirtualRecord
                                      functions: [sym,ts,price+0]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: prices
                            """)
                    .withBatchPlanContaining("Sort", "keys: [ts, sym]", "Window Join", "Projection", "trades", "prices", "prevailing: include", "condition: sym = sym")
                    .returns("""
                            sym\tts\tp2\ts
                            A\t2023-01-01T09:00:00.000000Z\t1.0\t30.0
                            B\t2023-01-01T09:00:00.000000Z\t3.0\t40.0
                            A\t2023-01-01T09:01:00.000000Z\t2.0\t60.0
                            B\t2023-01-01T09:02:00.000000Z\t4.0\t90.0
                            """);
        });
    }

    @Test
    public void testWithProjectedNonStaticSymbolFallsBackToWindowJoin() throws Exception {
        // Negative path of the SqlCodeGenerator gate added for issue #7097. When the
        // master projects a non-static SYMBOL (here via varchar -> symbol cast), the
        // planner must NOT pick the symbol-keyed fast path; the entire ON expression
        // becomes a join filter on the generic Window Join factory.
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute(
                    "create table quotes (" +
                            "  s varchar," +
                            "  price double," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );
            execute(
                    "create table prices (" +
                            "  sym symbol," +
                            "  bid double," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );

            execute(
                    "insert into quotes values " +
                            "('A', 1.0, '2023-01-01T09:00:00.000000Z')," +
                            "('A', 2.0, '2023-01-01T09:01:00.000000Z')," +
                            "('B', 3.0, '2023-01-01T09:00:00.000000Z')," +
                            "('B', 4.0, '2023-01-01T09:02:00.000000Z');"
            );
            execute(
                    "insert into prices values " +
                            "('A', 10.0, '2023-01-01T08:59:30.000000Z')," +
                            "('A', 20.0, '2023-01-01T09:00:30.000000Z')," +
                            "('A', 30.0, '2023-01-01T09:01:30.000000Z')," +
                            "('B', 40.0, '2023-01-01T09:00:00.000000Z')," +
                            "('B', 50.0, '2023-01-01T09:02:30.000000Z');"
            );

            final String query = "SELECT a.sym, a.ts, sum(p.bid) AS s " +
                    "FROM (SELECT s::symbol AS sym, ts FROM quotes) a " +
                    "WINDOW JOIN prices p " +
                    "ON (a.sym = p.sym) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING EXCLUDE PREVAILING " +
                    "ORDER BY a.ts, a.sym";

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort
                              keys: [ts, sym]
                                Window Join
                                  window lo: 60000000 preceding (exclude prevailing)
                                  window hi: 60000000 following
                                  join filter: a.sym=p.sym
                                    VirtualRecord
                                      functions: [s::symbol,ts]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: quotes
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: prices
                            """)
                    .withBatchPlanContaining("Sort", "keys: [ts, sym]", "Window Join", "Projection", "quotes", "prices", "prevailing: exclude", "condition: sym = sym")
                    .returns("""
                            sym\tts\ts
                            A\t2023-01-01T09:00:00.000000Z\t30.0
                            B\t2023-01-01T09:00:00.000000Z\t40.0
                            A\t2023-01-01T09:01:00.000000Z\t50.0
                            B\t2023-01-01T09:02:00.000000Z\t50.0
                            """);
        });
    }

    @Test
    public void testWithSymbolEqualConditionInSameTable() throws Exception {
        // timestamp types don't matter for this test
        Assume.assumeTrue(leftTableTimestampType == TestTimestampType.MICRO);
        Assume.assumeTrue(rightTableTimestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            execute(
                    "create table x (" +
                            "  s symbol," +
                            "  s1 symbol," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );
            execute(
                    "create table y (" +
                            "  s symbol," +
                            "  s1 symbol," +
                            "  ts timestamp" +
                            ") timestamp(ts) partition by day;"
            );

            execute(
                    "insert into x values " +
                            "('sym0', 'sym1', '2023-01-01T09:00:00.000000Z'), ('sym2', 'sym2', '2023-01-01T09:00:00.000000Z');"
            );
            execute(
                    "insert into y values " +
                            "('sym0', 'sym0', '2023-01-01T08:59:58.000000Z')," +
                            "('sym1', 'sym1', '2023-01-01T08:59:59.000000Z')," +
                            "('sym2', 'sym2', '2023-01-01T09:00:00.000000Z')," +
                            "('sym3', 'sym33', '2023-01-01T09:00:01.000000Z')," +
                            "('sym4', 'sym44', '2023-01-01T09:00:02.000000Z');"
            );

            assertQuery("select x.*, count() " +
                    "from x " +
                    "window join y " +
                    "on (x.s = x.s1 and x.s = y.s) " +
                    " range between 1 second preceding and 1 second following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by x.ts, x.s;")
                    .withPlan("""
                            Encode sort
                              keys: [ts, s]
                                Async Window Fast Join workers: 1
                                  vectorized: false
                                  symbol: s=s
                                  join filter: x.s=x.s1
                            """ +
                            "      window lo: 1000000 preceding" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n")
                            +
                            """
                                          window hi: 1000000 following
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: x
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: y
                                    """)
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, s]",
                            "Window Join",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: s = s",
                            "filter: s = s1"
                    )
                    .timestamp("ts")
                    .returns("""
                            s	s1	ts	count
                            sym0	sym1	2023-01-01T09:00:00.000000Z	0
                            sym2	sym2	2023-01-01T09:00:00.000000Z	1
                            """);

            assertQuery("select x.*, count() " +
                    "from x " +
                    "window join y " +
                    "on (x.s = y.s1 and y.s = y.s1) " +
                    " range between 1 second preceding and 1 second following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by x.ts, x.s;")
                    .withPlan("""
                            Encode sort
                              keys: [ts, s]
                                Async Window Fast Join workers: 1
                                  vectorized: false
                                  symbol: s=s1
                                  join filter: y.s=y.s1
                            """ +
                            "      window lo: 1000000 preceding" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n")
                            +
                            """
                                          window hi: 1000000 following
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: x
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: y
                                    """)
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, s]",
                            "Window Join",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: s = s1",
                            "filter: s = s1"
                    )
                    .timestamp("ts")
                    .returns(includePrevailing ? """
                            s	s1	ts	count
                            sym0	sym1	2023-01-01T09:00:00.000000Z	1
                            sym2	sym2	2023-01-01T09:00:00.000000Z	1
                            """
                            :
                            """
                                    s	s1	ts	count
                                    sym0	sym1	2023-01-01T09:00:00.000000Z	0
                                    sym2	sym2	2023-01-01T09:00:00.000000Z	1
                                    """);

            assertQuery("select x.*, count() " +
                    "from x " +
                    "window join y " +
                    "on (x.s = y.s1 and x.s1 = y.s1 and x.s1 = y.s and x.s = y.s) " +
                    " range between 1 second preceding and 1 second following " + (includePrevailing ? " include prevailing " : " exclude prevailing ") +
                    "order by x.ts, x.s;")
                    .withPlan("""
                            Encode sort
                              keys: [ts, s]
                                Async Window Fast Join workers: 1
                                  vectorized: false
                                  symbol: s=s1
                                  join filter: (x.s1=y.s1 and x.s1=y.s and x.s=y.s)
                            """ +
                            "      window lo: 1000000 preceding" + (includePrevailing ? " (include prevailing)\n" : " (exclude prevailing)\n")
                            +
                            """
                                          window hi: 1000000 following
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: x
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: y
                                    """)
                    .withBatchPlanContaining(
                            "Sort",
                            "keys: [ts, s]",
                            "Window Join",
                            "prevailing: " + (includePrevailing ? "include" : "exclude"),
                            "condition: s = s1 AND s1 = s1 AND s1 = s AND s = s"
                    )
                    .timestamp("ts")
                    .returns("""
                            s	s1	ts	count
                            sym0	sym1	2023-01-01T09:00:00.000000Z	0
                            sym2	sym2	2023-01-01T09:00:00.000000Z	1
                            """);
        });
    }

    /**
     * Asserts that the first read of the column with no qualifier fails as ambiguous.
     */
    private static void assertAmbiguous(String sql, String column) throws Exception {
        final Matcher read = Pattern.compile("(?<![.\\w])" + column + "\\b").matcher(sql);
        Assert.assertTrue(sql, read.find());
        assertExceptionNoLeakCheck(sql, read.start(), "Ambiguous column [name=" + column + ']');
    }

    // Arguments of one type for testConstantFalseJoinFilterMatchesRegularPathForEveryAggregate(): the
    // czw_prices columns of that type, then, for a constant parameter or a parameter after the first,
    // constants of that type.
    private static boolean containsFactory(RecordCursorFactory factory, Class<?> factoryClass) {
        while (factory != null) {
            if (factoryClass.isInstance(factory)) {
                return true;
            }
            factory = factory.getBaseFactory();
        }
        return false;
    }

    /**
     * Rejects a vacuous differential comparison. A LEFT JOIN oracle emits one row per master row
     * whether or not the window matched anything, so "the oracle has rows" is not enough on its own:
     * if the data ever drifted such that no window held a slave row, every aggregate would be null on
     * both arms and the comparison would assert nothing. Require a data row, and a row whose
     * aggregates are not all null.
     */
    private static void assertNonVacuousOracle(String context, String oracle) {
        final int header = oracle.indexOf('\n');
        Assert.assertTrue("expected a non-empty oracle for: " + context, header != oracle.lastIndexOf('\n'));
        boolean hasAggregate = false;
        for (String row : oracle.substring(header + 1).split("\n")) {
            if (!row.isEmpty() && !row.contains("\tnull")) {
                hasAggregate = true;
                break;
            }
        }
        Assert.assertTrue("expected at least one non-null aggregate in the oracle for: " + context, hasAggregate);
    }

    // Counts the full sorts by the designated timestamp alone in the plan of the query.
    private static int countTimestampSorts(String query) throws SqlException {
        final StringSink plan = new StringSink();
        printSql("EXPLAIN " + query, plan);
        if (isBatchEngine()) {
            // Match BATCH Sort operator ids whose detail block sorts by the designated timestamp alone.
            final Matcher sortOp = Pattern.compile("(?m)^\\|\\*?\\s*(\\d+)\\s*\\|[^|]*\\bSort\\s*\\|").matcher(plan);
            int count = 0;
            while (sortOp.find()) {
                final String id = sortOp.group(1);
                if (Pattern.compile("(?m)^\\s*" + id + "\\s*-\\s*keys:\\s*\\[(?:[a-zA-Z0-9_]+\\.)?ts]\\r?$").matcher(plan).find()) {
                    count++;
                }
            }
            return count;
        }
        final Matcher matcher = Pattern.compile("Encode sort\\n\\s*keys: \\[ts]\\n").matcher(plan);
        int count = 0;
        while (matcher.find()) {
            count++;
        }
        return count;
    }

    // A DECIMAL(precision, scale) column value for the typed_trades rows: NULL for the trade of price 1.0, the
    // largest value of the type for the trade of 2.0, and a negative value that ends in the price otherwise.
    private static String decimalOfRow(int precision, int scale, String negativePrefix) {
        final String largest = "9".repeat(precision - scale) + '.' + "9".repeat(scale);
        return "CASE WHEN price = 1.0 THEN NULL WHEN price = 2.0 THEN '" + largest + "' ELSE '" + negativePrefix +
                "' || price::INT END::DECIMAL(" + precision + ',' + scale + ')';
    }

    // A keyed HORIZON JOIN of the quotes over the given left-hand side, which carries sym, ap and ts.
    private static String horizonOverMaster(String master) {
        return "SELECT h.offset, w.sym, count() c, sum(w.ap) sap, avg(q.bid) ab FROM " + master +
                " w HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h ORDER BY 1, 2";
    }

    // A SPLICE JOIN on sym of the quotes against the given left-hand side, which carries sym, ap and ts.
    private static String spliceOverOperand(String operand) {
        return "SELECT w.sym, w.ap, w.ts, q.sym qsym, q.bid, q.ts qts FROM " + operand + " w SPLICE JOIN quotes q ON (w.sym = q.sym)";
    }

    /**
     * Pins that the parallel knob actually routed the query to the async window-join factory - and that
     * the serial arm did not. Without this, a future gate change could silently degenerate a
     * single-threaded-vs-parallel differential into comparing one path against itself.
     * <p>
     * "Async Window Join" / "Async Window Fast Join" are the async plan types; their single-threaded
     * siblings render as "Window Join" / "Window Fast Join", which are substrings of the async ones -
     * so the serial arm asserts the absence of the "Async " prefix rather than the presence of its own.
     */
    private void assertWindowJoinParallelism(String query, boolean parallel) throws Exception {
        if (parallel) {
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Window Join")
                    .assertsPlanContaining("Async Window ");
        } else {
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Window Join")
                    .assertsPlanNotContaining("Async Window ");
        }
    }

    private void assertRowIdJoinDataShapes(boolean isWal, boolean isParquet) throws Exception {
        final String leftType = leftTableTimestampType.getTypeName();
        final String rightType = rightTableTimestampType.getTypeName();
        final String wal = isWal ? " WAL" : " BYPASS WAL";
        executeWithRewriteTimestamp("CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY" + wal, leftType);
        executeWithRewriteTimestamp("CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY" + wal, rightType);
        executeWithRewriteTimestamp("CREATE TABLE quotes (ts #TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY" + wal, rightType);
        // Trades in groups of five at one timestamp, one of each symbol s0..s4, the trade of s0 of every tenth
        // group without a symbol, plus a trade at the epoch and one in 2200.
        execute("INSERT INTO trades SELECT ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x / 5) * 997_000_000)::TIMESTAMP, " +
                "CASE WHEN x % 50 = 0 THEN NULL ELSE 's' || (x % 5) END::SYMBOL, x::DOUBLE FROM long_sequence(2_000)");
        execute("INSERT INTO trades VALUES ('1970-01-01T00:00:00.000000Z', 's1', -1.0), ('2200-01-01T00:00:00.000000Z', 's2', -2.0)");
        // A price of each of seven symbols every 217s, so a trade's one-minute window holds one price of its
        // symbol or none.
        execute("INSERT INTO prices SELECT ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 31_000_000)::TIMESTAMP, " +
                "('s' || (x % 7))::SYMBOL, x::DOUBLE FROM long_sequence(13_000)");
        execute("INSERT INTO prices VALUES ('1970-01-01T00:00:00.000000Z', 's1', 7.0), ('2199-12-31T23:59:30.000000Z', 's2', 8.0)");
        execute("INSERT INTO quotes SELECT ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 47_000_000)::TIMESTAMP, " +
                "('s' || (x % 5))::SYMBOL, x::DOUBLE FROM long_sequence(8_500)");
        execute("INSERT INTO quotes VALUES ('1970-01-01T00:00:00.000000Z', 's1', -7.0), ('2200-01-01T00:00:01.000000Z', 's2', -8.0)");
        drainWalQueue();
        if (isParquet) {
            execute("ALTER TABLE trades CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01' AND ts < '2200-01-01'");
            execute("ALTER TABLE prices CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01' AND ts < '2199-12-31'");
            drainWalQueue();
        }
        final String createReference = "CREATE TABLE w_ref AS (" + ROW_ID_JOIN_WINDOW_JOIN + " ORDER BY t.ts) TIMESTAMP(ts) PARTITION BY DAY";
        execute(createReference);
        final String horizon = horizonOverMaster(SORTED_WINDOW_JOIN);
        final String horizonReference = horizonOverMaster("w_ref");
        // A keyed SPLICE JOIN reads the trades of one symbol, whose timestamps are distinct.
        final String splice = spliceOverOperand("(" + ROW_ID_JOIN_WINDOW_JOIN + " WHERE t.sym = 's1' ORDER BY t.ts)");
        final String spliceReference = spliceOverOperand("(SELECT * FROM w_ref WHERE sym = 's1')");
        assertQuery(splice)
                .noLeakCheck()
                .noRandomAccess()
                .withPlanContaining("Splice Join", "Encode sort\n", "keys: [ts]")
                .withBatchPlanContaining("Splice Join", "Window Join")
                .withBatchPlanNotContaining("Sort")
                .returns(queryResult(spliceReference));
        try (RecordCursorFactory factory = select(horizon)) {
            assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns(queryResult(horizonReference));
            // The next cursor of the same factory reads the trades inserted after it was compiled.
            execute("INSERT INTO trades SELECT ('2024-01-06T00:00:00.000000Z'::TIMESTAMP + x * 13_000_000)::TIMESTAMP, " +
                    "('s' || (x % 5))::SYMBOL, x::DOUBLE FROM long_sequence(100)");
            drainWalQueue();
            execute("DROP TABLE w_ref");
            execute(createReference);
            assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns(queryResult(horizonReference));
        }
        execute("ALTER TABLE trades ADD COLUMN extra INT");
        drainWalQueue();
        try (RecordCursorFactory factory = select(horizon)) {
            assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns(queryResult(horizonReference));
            execute("TRUNCATE TABLE trades");
            drainWalQueue();
            assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("offset\tsym\tc\tsap\tab\n");
        }
        // Without trades every quote pairs with no trade.
        execute("DROP TABLE w_ref");
        execute(createReference);
        assertQuery(splice.replace(" WHERE t.sym = 's1'", ""))
                .noLeakCheck()
                .noRandomAccess()
                .withPlanContaining("Splice Join", "Encode sort\n", "keys: [ts]")
                .withBatchPlanContaining("Splice Join", "Window Join")
                .withBatchPlanNotContaining("Sort")
                .returns(queryResult(spliceOverOperand("w_ref")));
        // a single trade
        execute("INSERT INTO trades (ts, sym, price) VALUES ('2024-01-02T00:00:20.000000Z', 's1', 1.0)");
        drainWalQueue();
        execute("DROP TABLE w_ref");
        execute(createReference);
        assertQuery(horizon)
                .noLeakCheck()
                .sizeMayVary()
                .returns(queryResult(horizonReference));
        execute("DROP TABLE w_ref");
        execute("DROP TABLE trades");
        execute("DROP TABLE prices");
        execute("DROP TABLE quotes");
    }

    /**
     * Drains the query and asserts how many times the keyed WINDOW JOIN rebuilt its slave index.
     * The index amortization is invisible in the result set - a rebuild re-derives the same index
     * from the same rows - so this counter is the only thing that can pin it.
     */
    private void assertIndexRebuildCount(String select, long expectedRebuilds) throws SqlException {
        try (RecordCursorFactory factory = select(select)) {
            RecordCursorFactory base = factory instanceof QueryProgress ? ((QueryProgress) factory).getBaseFactory() : factory;
            Assert.assertTrue(
                    "expected the keyed fast WINDOW JOIN factory, got " + base.getClass().getSimpleName(),
                    base instanceof WindowJoinFastRecordCursorFactory
            );
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                //noinspection StatementWithEmptyBody
                while (cursor.hasNext()) {
                }
            }
            Assert.assertEquals(
                    "slave index rebuilds",
                    expectedRebuilds,
                    ((WindowJoinFastRecordCursorFactory) base).getIndexRebuildCount()
            );
        }
    }

    private void assertSkipToAndCalculateSize(String select, int size) throws Exception {
        assertQuery("select count(*) from (" + select + ")")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n" + size + "\n");
        RecordCursor.Counter counter = new RecordCursor.Counter();

        try (RecordCursorFactory factory = select(select)) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                Assert.assertEquals(size, counter.get());
                for (int i = 0; i < size + 2; i++) {
                    cursor.toTop();
                    counter.set(i);
                    cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
                    Assert.assertEquals(Math.max(i - size, 0), counter.get());
                    counter.clear();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(Math.max(size - i, 0), counter.get());
                    cursor.toTop();
                    for (int j = 0; j < i; j++) {
                        if (!cursor.hasNext()) {
                            break;
                        }
                    }
                    counter.clear();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(Math.max(size - i, 0), counter.get());
                }
            }
        }
    }

    // Sorting by a spliced column runs the sort over the splice's records, never the Long Top K loop:
    // the master has no column to run it on.
    private void assertSortOverSplicedColumn(
            String query,
            boolean isConstantFalse,
            String spliceType,
            @Nullable String timestampDesc,
            String expected
    ) throws Exception {
        final QueryAssertion assertion = assertQuery(query)
                .noLeakCheck()
                .sizeMayVary()
                .withPlanContaining(isConstantFalse ? "Encode sort light lo: 2\n" : null, isConstantFalse ? spliceType + "\n" : null)
                .withPlanNotContaining("Long Top K")
                .withBatchPlanContaining("Top K", "limit: 2", "Window Join", isConstantFalse ? "filter: false" : null)
                .withBatchPlanNotContaining(isConstantFalse ? "cz_prices" : null);
        if (timestampDesc != null) {
            // ORDER BY a TIMESTAMP column reports it as the descending designated timestamp.
            assertion.timestampDesc(timestampDesc);
        }
        assertion.returns(replaceTimestampSuffix(expected, leftTableTimestampType.getTypeName()));
    }

    private void createEmptyWindowCountTables() throws SqlException {
        // ts2 and pts2 fall on a Monday. Each master row has one slave row of its symbol in its
        // one-minute window. INCLUDE PREVAILING adds the earlier 'a' row to the second master row.
        executeWithRewriteTimestamp(
                "CREATE TABLE cz_trades (sym SYMBOL, k INT, ts2 TIMESTAMP, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                leftTableTimestampType.getTypeName()
        );
        executeWithRewriteTimestamp(
                "CREATE TABLE cz_prices (sym SYMBOL, price DOUBLE, pts2 TIMESTAMP, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                rightTableTimestampType.getTypeName()
        );
        execute("""
                INSERT INTO cz_trades VALUES
                  ('a', 1, '2024-01-08T10:00:00.000000Z', '2024-01-01T09:00:00.000000Z'),
                  ('a', 2, '2024-01-08T10:00:00.000000Z', '2024-01-01T09:01:00.000000Z'),
                  ('b', 3, '2024-01-08T10:00:00.000000Z', '2024-01-01T09:02:00.000000Z')""");
        execute("""
                INSERT INTO cz_prices VALUES
                  ('a', 1.0, '2024-01-08T10:00:00.000000Z', '2024-01-01T08:59:30.000000Z'),
                  ('a', 2.0, '2024-01-08T10:00:00.000000Z', '2024-01-01T09:00:30.000000Z'),
                  ('b', 3.0, '2024-01-08T10:00:00.000000Z', '2024-01-01T09:01:30.000000Z')""");
    }

    // Trades of symbols A and B, two of them at 09:00:00, the prices their WINDOW JOIN averages to 2.0, 6.0, 3.0,
    // 3.0 and 6.0 in trade order, and quotes of each trade's symbol 0s and 1s after the trade.
    private void createHorizonOverWindowJoinTables() throws SqlException {
        createRowIdJoinTables(
                """
                        ('2024-01-01T09:00:00.000000Z', 'A', 1.0),
                        ('2024-01-01T09:00:00.000000Z', 'B', 2.0),
                        ('2024-01-01T09:00:10.000000Z', 'A', 3.0),
                        ('2024-01-02T09:00:00.000000Z', 'A', 5.0),
                        ('2024-01-02T09:00:05.000000Z', 'B', 4.0)""",
                """
                        ('2024-01-01T08:59:30.000000Z', 'A', 2.0),
                        ('2024-01-01T08:59:50.000000Z', 'B', 6.0),
                        ('2024-01-01T09:00:05.000000Z', 'A', 4.0),
                        ('2024-01-02T08:59:30.000000Z', 'A', 3.0),
                        ('2024-01-02T09:00:01.000000Z', 'B', 6.0)""",
                """
                        ('2024-01-01T09:00:00.000000Z', 'A', 100.0),
                        ('2024-01-01T09:00:00.000000Z', 'B', 200.0),
                        ('2024-01-01T09:00:01.000000Z', 'A', 101.0),
                        ('2024-01-01T09:00:01.000000Z', 'B', 201.0),
                        ('2024-01-01T09:00:10.000000Z', 'A', 102.0),
                        ('2024-01-01T09:00:11.000000Z', 'A', 103.0),
                        ('2024-01-02T09:00:00.000000Z', 'A', 104.0),
                        ('2024-01-02T09:00:01.000000Z', 'A', 105.0),
                        ('2024-01-02T09:00:05.000000Z', 'B', 202.0),
                        ('2024-01-02T09:00:06.000000Z', 'B', 203.0)"""
        );
    }

    private void createNonNullEmptyValueTable() throws SqlException {
        // Same symbols, timestamps and pts2 as cz_prices, with LONG, IPV4 and coordinate columns for
        // the aggregates whose empty window reports a non-NULL value.
        executeWithRewriteTimestamp(
                "CREATE TABLE czo_prices (sym SYMBOL, l LONG, ip IPV4, lat DOUBLE, lon DOUBLE, pts2 TIMESTAMP, ts #TIMESTAMP) " +
                        "TIMESTAMP(ts) PARTITION BY DAY",
                rightTableTimestampType.getTypeName()
        );
        execute("""
                INSERT INTO czo_prices VALUES
                  ('a', 1, '10.0.0.1', 10.0, 20.0, '2024-01-08T10:00:00.000000Z', '2024-01-01T08:59:30.000000Z'),
                  ('a', 2, '10.0.0.2', 11.0, 21.0, '2024-01-08T10:00:00.000000Z', '2024-01-01T09:00:30.000000Z'),
                  ('b', 3, '10.0.0.3', 12.0, 22.0, '2024-01-08T10:00:00.000000Z', '2024-01-01T09:01:30.000000Z')""");
    }

    // Creates trades with the given rows, ti and ci as copies of trades with a symbol index and a covering
    // index, prices and quotes. The trades take the left-hand timestamp type, prices and quotes the right-hand one.
    private void createRowIdJoinTables(String tradeRows, String priceRows, String quoteRows) throws SqlException {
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
        execute("INSERT INTO trades VALUES " + tradeRows);
        execute("INSERT INTO ti VALUES " + tradeRows);
        execute("INSERT INTO ci VALUES " + tradeRows);
        execute("INSERT INTO prices VALUES " + priceRows);
        execute("INSERT INTO quotes VALUES " + quoteRows);
        if (leftConvertParquet) {
            execute("ALTER TABLE trades CONVERT PARTITION TO PARQUET WHERE ts >= 0");
        }
        if (rightConvertParquet) {
            execute("ALTER TABLE prices CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            execute("ALTER TABLE quotes CONVERT PARTITION TO PARQUET WHERE ts >= 0");
        }
        drainWalQueue();
    }

    // Trades of symbol B before those of symbol A, at distinct timestamps, the prices their WINDOW JOIN averages to
    // 6.0, 6.0, 2.0, 3.0 and 3.0 in trade order, and quotes of each trade's symbol 0s and 1s after the trade. A
    // keyed SPLICE JOIN of these rows reads one key on its trade side: SPLICE JOIN pairs a quote that falls
    // between a trade of its symbol and a trade of another symbol with an earlier trade of its symbol.
    private void createSpliceOverWindowJoinTables() throws SqlException {
        createRowIdJoinTables(
                """
                        ('2024-01-01T08:00:00.000000Z', 'B', 2.0),
                        ('2024-01-01T08:00:05.000000Z', 'B', 4.0),
                        ('2024-01-01T09:00:00.000000Z', 'A', 1.0),
                        ('2024-01-01T09:00:10.000000Z', 'A', 3.0),
                        ('2024-01-02T09:00:00.000000Z', 'A', 5.0)""",
                """
                        ('2024-01-01T07:59:50.000000Z', 'B', 6.0),
                        ('2024-01-01T08:59:30.000000Z', 'A', 2.0),
                        ('2024-01-01T09:00:05.000000Z', 'A', 4.0),
                        ('2024-01-02T08:59:30.000000Z', 'A', 3.0)""",
                """
                        ('2024-01-01T08:00:00.000000Z', 'B', 200.0),
                        ('2024-01-01T08:00:01.000000Z', 'B', 201.0),
                        ('2024-01-01T08:00:05.000000Z', 'B', 202.0),
                        ('2024-01-01T08:00:06.000000Z', 'B', 203.0),
                        ('2024-01-01T09:00:00.000000Z', 'A', 100.0),
                        ('2024-01-01T09:00:01.000000Z', 'A', 101.0),
                        ('2024-01-01T09:00:10.000000Z', 'A', 102.0),
                        ('2024-01-01T09:00:11.000000Z', 'A', 103.0),
                        ('2024-01-02T09:00:00.000000Z', 'A', 104.0),
                        ('2024-01-02T09:00:01.000000Z', 'A', 105.0)"""
        );
    }

    // One second in the unit of the master's timestamp, the unit HORIZON JOIN reports its offsets in.
    private void createWindowJoinAfterAsOfJoinTables() throws SqlException {
        execute("CREATE TABLE ta (ts TIMESTAMP, x INT, k INT) TIMESTAMP(ts)");
        execute("INSERT INTO ta VALUES ('2024-01-01T00:00:02.000000Z', 10, 1)");
        execute("CREATE TABLE b (y INT)");
        execute("INSERT INTO b VALUES (5), (100)");
        execute("CREATE TABLE td1 (ts TIMESTAMP, k INT, v SYMBOL) TIMESTAMP(ts)");
        execute("INSERT INTO td1 VALUES ('2024-01-01T00:00:01.000000Z', 1, 'a1')");
        execute("CREATE TABLE td2 (ts TIMESTAMP, k INT, w SYMBOL) TIMESTAMP(ts)");
        execute("INSERT INTO td2 VALUES ('2024-01-01T00:00:01.500000Z', 1, 'b1')");
    }

    private String oneSecondOffset() {
        return ColumnType.isTimestampMicro(leftTableTimestampType.getTimestampType()) ? "1000000" : "1000000000";
    }

    // A parallel join lays out a right-side partition that the pooled reader has not opened from table
    // metadata, and reads the page frames of one it has opened, so the createEmptyWindowCountTables()
    // joins run in both states.
    private void prepareReaderPartitions(boolean isPartitionOpen) throws SqlException {
        engine.releaseAllReaders();
        if (isPartitionOpen) {
            printSql("cz_prices");
            printSql("cz_trades");
        }
    }

    private void prepareTable() throws SqlException {
        executeWithRewriteTimestamp(
                "create table trades (" +
                        "  ts #TIMESTAMP" +
                        ") timestamp(ts) partition by day;",
                leftTableTimestampType.getTypeName()
        );
        executeWithRewriteTimestamp(
                "create table prices (" +
                        "  ts #TIMESTAMP" +
                        ") timestamp(ts) partition by day;",
                rightTableTimestampType.getTypeName()
        );

        executeWithRewriteTimestamp(
                "insert into trades values " +
                        "(cast('2023-01-01T09:00:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:01:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:02:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:03:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:04:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:05:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:06:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:07:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:08:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:09:00.000000Z' as #TIMESTAMP));",
                leftTableTimestampType.getTypeName()
        );

        executeWithRewriteTimestamp(
                "insert into prices values " +
                        "(cast('2023-01-01T08:59:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:00:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:01:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:02:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:03:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:04:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:05:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:06:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:07:00.000000Z' as #TIMESTAMP))," +
                        "(cast('2023-01-01T09:08:00.000000Z' as #TIMESTAMP));",
                rightTableTimestampType.getTypeName()
        );

        execute("alter table trades add column sym symbol");
        execute("alter table trades add column price double");
        execute("alter table prices add column sym symbol");
        execute("alter table prices add column price double");
        executeWithRewriteTimestamp(
                "insert into trades(sym, price, ts) values " +
                        "('TSLA', 400.0, cast('2023-01-01T09:10:00.000000Z' as #TIMESTAMP))," +
                        "('TSLA', 401.0, cast('2023-01-01T09:11:00.000000Z' as #TIMESTAMP))," +
                        "('AMZN', 500.0, cast('2023-01-01T09:12:00.000000Z' as #TIMESTAMP))," +
                        "('AMZN', 501.0, cast('2023-01-01T09:13:00.000000Z' as #TIMESTAMP))," +
                        "('META', 600.0, cast('2023-01-01T09:14:00.000000Z' as #TIMESTAMP))," +
                        "('META', 601.0, cast('2023-01-01T09:15:00.000000Z' as #TIMESTAMP))," +
                        "('TSLA', 402.0, cast('2023-01-01T09:16:00.000000Z' as #TIMESTAMP))," +
                        "('AMZN', 502.0, cast('2023-01-01T09:17:00.000000Z' as #TIMESTAMP))," +
                        "('META', 602.0, cast('2023-01-01T09:18:00.000000Z' as #TIMESTAMP))," +
                        "('NFLX', 700.0, cast('2023-01-02T09:19:00.000000Z' as #TIMESTAMP));",
                leftTableTimestampType.getTypeName()
        );
        executeWithRewriteTimestamp(
                "insert into prices(sym, price, ts) values " +
                        "('TSLA', 399.5, cast('2023-01-01T09:09:00.000000Z' as #TIMESTAMP))," +
                        "('TSLA', 400.5, cast('2023-01-01T09:10:00.000000Z' as #TIMESTAMP))," +
                        "('AMZN', 499.5, cast('2023-01-01T09:11:00.000000Z' as #TIMESTAMP))," +
                        "('AMZN', 500.5, cast('2023-01-01T09:12:00.000000Z' as #TIMESTAMP))," +
                        "('META', 599.5, cast('2023-01-01T09:13:00.000000Z' as #TIMESTAMP))," +
                        "('META', 600.5, cast('2023-01-01T09:14:00.000000Z' as #TIMESTAMP))," +
                        "('TSLA', 401.5, cast('2023-01-01T09:15:00.000000Z' as #TIMESTAMP))," +
                        "('AMZN', 501.5, cast('2023-01-01T09:16:00.000000Z' as #TIMESTAMP))," +
                        "('META', 601.5, cast('2023-01-01T09:17:00.000000Z' as #TIMESTAMP))," +
                        "('NFLX', 699.5, cast('2023-01-02T09:18:00.000000Z' as #TIMESTAMP));",
                rightTableTimestampType.getTypeName()
        );
        if (leftConvertParquet) {
            execute("ALTER TABLE trades CONVERT PARTITION TO PARQUET WHERE ts >= 0");
        }
        if (rightConvertParquet) {
            execute("ALTER TABLE prices CONVERT PARTITION TO PARQUET WHERE ts >= 0");
        }
        drainWalQueue();
    }

    private String queryResult(String query) throws SqlException {
        final StringSink result = new StringSink();
        printSql(query, result);
        return result.toString();
    }

    // The rows a SPLICE JOIN on sym returns for the trades of symbol A and the quotes of
    // createSpliceOverWindowJoinTables(): each quote with the trade of its symbol that prevails at the quote, and
    // the quotes of B, which no trade of B precedes, with a NULL trade. Without the last trade, its two quotes take
    // the trade of 09:00:10.
    private String spliceOfSymbolARows(String ap0, String ap1, String ap2, boolean isLastTradeMissing) {
        final String leftType = leftTableTimestampType.getTypeName();
        final String rightType = rightTableTimestampType.getTypeName();
        final String trade0 = "A\t" + ap0 + '\t' + replaceTimestampSuffix("2024-01-01T09:00:00.000000Z", leftType);
        final String trade1 = "A\t" + ap1 + '\t' + replaceTimestampSuffix("2024-01-01T09:00:10.000000Z", leftType);
        final String trade2 = isLastTradeMissing
                ? trade1
                : "A\t" + ap2 + '\t' + replaceTimestampSuffix("2024-01-02T09:00:00.000000Z", leftType);
        final String noTrade = "\tnull\t";
        return "sym\tap\tts\tqsym\tbid\tqts\n" +
                noTrade + "\tB\t200.0\t" + replaceTimestampSuffix("2024-01-01T08:00:00.000000Z", rightType) + '\n' +
                noTrade + "\tB\t201.0\t" + replaceTimestampSuffix("2024-01-01T08:00:01.000000Z", rightType) + '\n' +
                noTrade + "\tB\t202.0\t" + replaceTimestampSuffix("2024-01-01T08:00:05.000000Z", rightType) + '\n' +
                noTrade + "\tB\t203.0\t" + replaceTimestampSuffix("2024-01-01T08:00:06.000000Z", rightType) + '\n' +
                trade0 + "\tA\t100.0\t" + replaceTimestampSuffix("2024-01-01T09:00:00.000000Z", rightType) + '\n' +
                trade0 + "\tA\t101.0\t" + replaceTimestampSuffix("2024-01-01T09:00:01.000000Z", rightType) + '\n' +
                trade1 + "\tA\t102.0\t" + replaceTimestampSuffix("2024-01-01T09:00:10.000000Z", rightType) + '\n' +
                trade1 + "\tA\t103.0\t" + replaceTimestampSuffix("2024-01-01T09:00:11.000000Z", rightType) + '\n' +
                trade2 + "\tA\t104.0\t" + replaceTimestampSuffix("2024-01-02T09:00:00.000000Z", rightType) + '\n' +
                trade2 + "\tA\t105.0\t" + replaceTimestampSuffix("2024-01-02T09:00:01.000000Z", rightType) + '\n';
    }
}
