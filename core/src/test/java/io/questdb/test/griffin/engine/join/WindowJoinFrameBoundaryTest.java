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
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.ArrayList;

/**
 * WINDOW JOIN with INCLUDE PREVAILING must find the row a window starts from when that row sits
 * next to a slave frame boundary: a page frame of a native partition, a Parquet row group, or a
 * partition.
 * <p>
 * Every test runs the non-keyed, the keyed and the filtered join through the parallel and the
 * serial factories. The slave has 1,000-row frames, so its second frame starts at row 1,001.
 */
public class WindowJoinFrameBoundaryTest extends AbstractCairoTest {
    private static final String WINDOW = " RANGE BETWEEN 0 seconds PRECEDING AND 10 seconds FOLLOWING INCLUDE PREVAILING";
    // The window is 200 ns long so that the serial keyed factory, which searches the slave up to
    // the window's end plus the window's span, stops before the next microsecond tick: the
    // nanosecond trade sits 500 ns after a tick.
    private static final String WINDOW_NS = " RANGE BETWEEN 0 seconds PRECEDING AND 200 nanoseconds FOLLOWING INCLUDE PREVAILING";
    private final ArrayList<String> failures = new ArrayList<>();

    @BeforeClass
    public static void setUpStatic() throws Exception {
        // 1,000-row page frames for the whole class. The parallel WINDOW JOIN factories restore the
        // execution context's default sizes before they open the slave, so a size that a test sets
        // on the context would leave a native slave partition in one frame.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1000);
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testExactMatchAtNextFrameStart() throws Exception {
        assertExactMatchAtNextFrameStart(false);
    }

    @Test
    public void testExactMatchAtNextParquetRowGroupStart() throws Exception {
        assertExactMatchAtNextFrameStart(true);
    }

    @Test
    public void testExactMatchAtNextPartitionStart() throws Exception {
        assertMemoryLeak(() -> {
            // the last quote of a day and the first quote of the next day are one microsecond apart
            execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO quotes VALUES
                    ('2024-01-01T23:59:59.999998Z', 'A', 1), ('2024-01-01T23:59:59.999999Z', 'A', 2),
                    ('2024-01-02T00:00:00.000000Z', 'A', 3), ('2024-01-02T00:00:00.000001Z', 'A', 4)
                    """);
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO trades VALUES ('2024-01-01T23:59:59.999999Z', 'A'), ('2024-01-02T00:00:00.000000Z', 'A')");

            // each window starts on a quote, so no earlier quote prevails
            final String expected = """
                    ts\tc\tf\tl
                    2024-01-01T23:59:59.999999Z\t3\t2.0\t4.0
                    2024-01-02T00:00:00.000000Z\t2\t3.0\t4.0
                    """;
            assertWindowJoin("trades", WINDOW, expected, expected);
            assertNoFailures();
        });
    }

    @Test
    public void testTieCoversWholeFrame() throws Exception {
        assertTie(2100, false);
    }

    @Test
    public void testTieEndsAtFrameBoundary() throws Exception {
        assertTie(1000, false);
    }

    @Test
    public void testTieEndsAtParquetRowGroupBoundary() throws Exception {
        assertTie(1000, true);
    }

    @Test
    public void testTieStraddlesFrameBoundary() throws Exception {
        assertTie(1100, false);
    }

    @Test
    public void testTieStraddlesParquetRowGroups() throws Exception {
        assertTie(1100, true);
    }

    private void assertExactMatchAtNextFrameStart(boolean isParquet) throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1000);
        assertMemoryLeak(() -> {
            // One quote per second, x = bid; A on even rows, B on odd rows. Quote 1,001, the first
            // row of the second frame, sits one microsecond after quote 1,000.
            execute("""
                    CREATE TABLE quotes AS (SELECT
                      '2024-01-01'::timestamp + (CASE WHEN x = 1001 THEN 1_000_000_001L ELSE x * 1_000_000L END) ts,
                      (CASE WHEN x % 2 = 0 THEN 'A' ELSE 'B' END)::symbol sym,
                      x::double bid
                    FROM long_sequence(3000)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            convertFirstPartition(isParquet);
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO trades VALUES
                    ('2024-01-01T00:00:10.000000Z', 'A'), ('2024-01-01T00:16:40.000001Z', 'B'), ('2024-01-01T00:41:40.000000Z', 'A')
                    """);

            // The second window starts on quote 1,001, so quote 1,000 does not prevail. The keyed
            // join sees the quotes of the trade's symbol: every other row.
            assertWindowJoin(
                    "trades",
                    WINDOW,
                    """
                            ts\tc\tf\tl
                            2024-01-01T00:00:10.000000Z\t11\t10.0\t20.0
                            2024-01-01T00:16:40.000001Z\t10\t1001.0\t1010.0
                            2024-01-01T00:41:40.000000Z\t11\t2500.0\t2510.0
                            """,
                    """
                            ts\tc\tf\tl
                            2024-01-01T00:00:10.000000Z\t6\t10.0\t20.0
                            2024-01-01T00:16:40.000001Z\t5\t1001.0\t1009.0
                            2024-01-01T00:41:40.000000Z\t6\t2500.0\t2510.0
                            """
            );
            assertNoFailures();
        });
    }

    private void assertNoFailures() {
        if (!failures.isEmpty()) {
            Assert.fail(failures.size() + " joins failed:\n\n" + String.join("\n\n", failures));
        }
    }

    private void assertTie(int tieHi, boolean isParquet) throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1000);
        assertMemoryLeak(() -> {
            // One quote per second, x = bid, except rows x = 900..tieHi, which all sit at 900 s.
            // K is quoted at x = 500 and at x = tieHi, the last row of the tie; A on the other
            // even rows, B on the other odd rows.
            execute("""
                    CREATE TABLE quotes AS (SELECT
                      '2024-01-01'::timestamp + (CASE WHEN x BETWEEN 900 AND %1$d THEN 900 ELSE x END) * 1_000_000L ts,
                      (CASE WHEN x IN (500, %1$d) THEN 'K' WHEN x %% 2 = 0 THEN 'A' ELSE 'B' END)::symbol sym,
                      x::double bid
                    FROM long_sequence(3000)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """.formatted(tieHi));
            convertFirstPartition(isParquet);

            // The second trade's window starts on the tie and holds all of it; the third trade's
            // window starts one microsecond later, so only the tie's last row prevails.
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO trades VALUES
                    ('2024-01-01T00:00:10.000000Z', 'A'), ('2024-01-01T00:15:00.000000Z', 'K'),
                    ('2024-01-01T00:15:00.000001Z', 'K'), ('2024-01-01T00:41:40.000000Z', 'A')
                    """);
            assertWindowJoin(
                    "trades",
                    WINDOW,
                    """
                            ts\tc\tf\tl
                            2024-01-01T00:00:10.000000Z\t11\t10.0\t20.0
                            2024-01-01T00:15:00.000000Z\t%2$d\t900.0\t%1$d.0
                            2024-01-01T00:15:00.000001Z\t1\t%1$d.0\t%1$d.0
                            2024-01-01T00:41:40.000000Z\t11\t2500.0\t2510.0
                            """.formatted(tieHi, tieHi - 899),
                    """
                            ts\tc\tf\tl
                            2024-01-01T00:00:10.000000Z\t6\t10.0\t20.0
                            2024-01-01T00:15:00.000000Z\t1\t%1$d.0\t%1$d.0
                            2024-01-01T00:15:00.000001Z\t1\t%1$d.0\t%1$d.0
                            2024-01-01T00:41:40.000000Z\t6\t2500.0\t2510.0
                            """.formatted(tieHi)
            );

            // A nanosecond master over the microsecond quotes: the second trade's window lies
            // between two microsecond ticks, right after the tie, so only the tie's last row
            // prevails; the other windows start on a quote.
            execute("CREATE TABLE trades_ns (ts TIMESTAMP_NS, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO trades_ns VALUES
                    ('2024-01-01T00:00:10.000000000Z', 'A'), ('2024-01-01T00:15:00.000000500Z', 'K'), ('2024-01-01T00:41:40.000000000Z', 'A')
                    """);
            final String expectedNs = """
                    ts\tc\tf\tl
                    2024-01-01T00:00:10.000000000Z\t1\t10.0\t10.0
                    2024-01-01T00:15:00.000000500Z\t1\t%1$d.0\t%1$d.0
                    2024-01-01T00:41:40.000000000Z\t1\t2500.0\t2500.0
                    """.formatted(tieHi);
            assertWindowJoin("trades_ns", WINDOW_NS, expectedNs, expectedNs);

            // The same trade alone in its table: the parallel factories search the slave once per
            // master page frame, for the span of all its windows, and here that span is the one
            // window between the two ticks.
            execute("CREATE TABLE trades_ns_one (ts TIMESTAMP_NS, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO trades_ns_one VALUES ('2024-01-01T00:15:00.000000500Z', 'K')");
            final String expectedNsOne = """
                    ts\tc\tf\tl
                    2024-01-01T00:15:00.000000500Z\t1\t%1$d.0\t%1$d.0
                    """.formatted(tieHi);
            assertWindowJoin("trades_ns_one", WINDOW_NS, expectedNsOne, expectedNsOne);
            assertNoFailures();
        });
    }

    // Runs the non-keyed, the filtered and the keyed join over the master through the parallel and
    // the serial factories. Every quote passes the filter, so the filtered join returns what the
    // non-keyed join returns.
    private void assertWindowJoin(String master, String window, String expected, String expectedKeyed) throws Exception {
        // The premise of the class: with larger frames a native slave partition is one frame, and
        // no test here would cross a frame boundary.
        Assert.assertEquals(1000, sqlExecutionContext.getPageFrameMaxRows());
        final String select = "SELECT t.ts, count(q.bid) c, first(q.bid) f, last(q.bid) l FROM " + master + " t WINDOW JOIN quotes q";
        for (boolean isParallel : new boolean[]{true, false}) {
            sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
            final String prefix = isParallel ? "Async " : "";
            assertWindowJoin(select + window + " ORDER BY t.ts", prefix + "Window Join", isParallel, expected);
            assertWindowJoin(select + " ON (q.bid > 0)" + window + " ORDER BY t.ts", prefix + "Window Join", isParallel, expected);
            assertWindowJoin(select + " ON (t.sym = q.sym)" + window + " ORDER BY t.ts", prefix + "Window Fast Join", isParallel, expectedKeyed);
        }
    }

    private void assertWindowJoin(String sql, String plan, boolean isParallel, String expected) throws Exception {
        final QueryAssertion assertion = assertQuery(sql)
                .noLeakCheck()
                .sizeMayVary()
                .inferRandomAccess()
                .inferTimestamp()
                .withPlanContaining(plan);
        if (!isParallel) {
            // the serial plan names are substrings of the parallel ones
            assertion.withPlanNotContaining("Async");
        }
        try {
            assertion.returns(expected);
        } catch (AssertionError e) {
            // collect, so that one run names every factory that fails
            failures.add((isParallel ? "parallel: " : "serial: ") + sql + "\n" + e.getMessage());
        }
    }

    private void convertFirstPartition(boolean isParquet) throws Exception {
        // a later partition, so that the first one can be converted to Parquet
        execute("INSERT INTO quotes VALUES ('2024-01-02', 'Z', -1)");
        if (isParquet) {
            execute("ALTER TABLE quotes CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
        }
        assertQuery("SELECT name, isParquet FROM table_partitions('quotes')")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        name\tisParquet
                        2024-01-01\t%b
                        2024-01-02\tfalse
                        """.formatted(isParquet));
    }
}
