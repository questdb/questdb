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

import io.questdb.cairo.ColumnType;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

/**
 * ASOF, LT and SPLICE joins whose input is a projection.
 * <p>
 * Memoized slave columns: a projection cursor shares one memoizer per projected column between
 * its record A and record B. The no-key ASOF and LT joins and the SPLICE join hold the two records
 * on different rows and read both between two cursor moves, so a memoizer must not answer record B
 * with the value it computed for record A. The optimiser memoizes a projected column once its
 * reference count exceeds one, which an unqualified reference from the join's projection produces
 * and a qualified one ({@code shifted.qts}) does not. Tests disable memoization by default, hence
 * {@link #allowFunctionMemoization()}.
 * <p>
 * Symbol key: the full-fat ASOF and LT joins serve the slave's SYMBOL key column from the master
 * key's symbol table, so the master key decides whether the join's metadata may declare the column
 * static.
 * <p>
 * The data is small enough to check by hand: one fill per second from 00:00:01 and one quote
 * every 500ms from 00:00:00 with bid 101, 102, ...
 */
public class TemporalJoinOverProjectionTest extends AbstractCairoTest {
    // quotes shifted 250ms into the future, so that no quote shares a timestamp with a fill
    private static final String SHIFTED = "WITH shifted AS ((SELECT dateadd('T', 250, timestamp) qts, bid FROM quotes) TIMESTAMP(qts))\n";
    private static final String SHIFTED_ORDERED = "WITH shifted AS ((SELECT dateadd('T', 250, timestamp) qts, bid FROM quotes ORDER BY qts) TIMESTAMP(qts))\n";
    // matched has no random access, which selects the full-fat join; flipped has a non-static symbol key
    private static final String SYMBOL_KEYS = """
            WITH matched AS (SELECT fills.ts, fills.side, quotes.bid FROM fills LT JOIN quotes),
            flipped AS ((SELECT ts mts, cast(CASE WHEN side = 'B' THEN 'S' ELSE 'B' END AS symbol) k FROM fills) TIMESTAMP(mts))
            """;

    @Test
    public void testAsOfJoinSlaveWithMemoizedTimestamp() throws Exception {
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            createTables();
            final String expected = """
                    ts\tqts\tage
                    2026-12-01T00:00:01.000000Z\t2026-12-01T00:00:00.750000Z\t250000
                    2026-12-01T00:00:02.000000Z\t2026-12-01T00:00:01.750000Z\t250000
                    2026-12-01T00:00:03.000000Z\t2026-12-01T00:00:02.750000Z\t250000
                    2026-12-01T00:00:04.000000Z\t2026-12-01T00:00:03.750000Z\t250000
                    """;

            // qualified references leave the reference count of qts at one: no memoization
            assertQuery(SHIFTED + "SELECT fills.ts, shifted.qts, fills.ts - shifted.qts age FROM fills ASOF JOIN shifted")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("memoize(")
                    .returns(expected);

            // two unqualified references memoize qts
            assertQuery(SHIFTED + "SELECT ts, qts, ts - qts age FROM fills ASOF JOIN shifted")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("memoize(dateadd('T',250,timestamp))")
                    .returns(expected);

            // ORDER BY in the subquery is the second reference
            assertQuery(SHIFTED_ORDERED + "SELECT ts, qts, bid FROM fills ASOF JOIN shifted")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("memoize(dateadd('T',250,timestamp))")
                    .returns("""
                            ts\tqts\tbid
                            2026-12-01T00:00:01.000000Z\t2026-12-01T00:00:00.750000Z\t102.0
                            2026-12-01T00:00:02.000000Z\t2026-12-01T00:00:01.750000Z\t104.0
                            2026-12-01T00:00:03.000000Z\t2026-12-01T00:00:02.750000Z\t106.0
                            2026-12-01T00:00:04.000000Z\t2026-12-01T00:00:03.750000Z\t108.0
                            """);
        });
    }

    @Test
    public void testAsOfJoinSlaveWithMemoizedTimestampAndTolerance() throws Exception {
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            createTables();
            // every match is 250ms old
            assertQuery(SHIFTED + "SELECT ts, qts, ts - qts age FROM fills ASOF JOIN shifted TOLERANCE 300T")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("memoize(dateadd('T',250,timestamp))")
                    .returns("""
                            ts\tqts\tage
                            2026-12-01T00:00:01.000000Z\t2026-12-01T00:00:00.750000Z\t250000
                            2026-12-01T00:00:02.000000Z\t2026-12-01T00:00:01.750000Z\t250000
                            2026-12-01T00:00:03.000000Z\t2026-12-01T00:00:02.750000Z\t250000
                            2026-12-01T00:00:04.000000Z\t2026-12-01T00:00:03.750000Z\t250000
                            """);

            assertQuery(SHIFTED + "SELECT ts, qts, ts - qts age FROM fills ASOF JOIN shifted TOLERANCE 200T")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("memoize(dateadd('T',250,timestamp))")
                    .returns("""
                            ts\tqts\tage
                            2026-12-01T00:00:01.000000Z\t\tnull
                            2026-12-01T00:00:02.000000Z\t\tnull
                            2026-12-01T00:00:03.000000Z\t\tnull
                            2026-12-01T00:00:04.000000Z\t\tnull
                            """);
        });
    }

    @Test
    public void testAsOfJoinSlaveWithRenamedTimestamp() throws Exception {
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            createTables();
            // a renamed column that the query references twice is memoized as well
            assertQuery("""
                    WITH renamed AS (SELECT timestamp qts, bid * 2 bid2 FROM quotes)
                    SELECT ts, qts, ts - qts age, bid2 FROM fills ASOF JOIN renamed
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("memoize(qts)")
                    .returns("""
                            ts\tqts\tage\tbid2
                            2026-12-01T00:00:01.000000Z\t2026-12-01T00:00:01.000000Z\t0\t206.0
                            2026-12-01T00:00:02.000000Z\t2026-12-01T00:00:02.000000Z\t0\t210.0
                            2026-12-01T00:00:03.000000Z\t2026-12-01T00:00:03.000000Z\t0\t214.0
                            2026-12-01T00:00:04.000000Z\t2026-12-01T00:00:04.000000Z\t0\t218.0
                            """);
        });
    }

    @Test
    public void testAsOfJoinSymbolKeyAgainstCastSymbol() throws Exception {
        assertMemoryLeak(() -> {
            createTables();

            // column-only projection: no SymbolColumn function over the join
            assertQuery(SYMBOL_KEYS + "SELECT mts, side, bid FROM flipped ASOF JOIN matched ON (k = side)")
                    .noLeakCheck()
                    .timestamp("mts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            mts\tside\tbid
                            2026-12-01T00:00:01.000000Z\t\tnull
                            2026-12-01T00:00:02.000000Z\tB\t102.0
                            2026-12-01T00:00:03.000000Z\tS\t104.0
                            2026-12-01T00:00:04.000000Z\tB\t106.0
                            """);

            // an expression in the projection wraps side in a SymbolColumn
            assertQuery(SYMBOL_KEYS + "SELECT mts, side, bid + 1 bid1 FROM flipped ASOF JOIN matched ON (k = side)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            mts\tside\tbid1
                            2026-12-01T00:00:01.000000Z\t\tnull
                            2026-12-01T00:00:02.000000Z\tB\t103.0
                            2026-12-01T00:00:03.000000Z\tS\t105.0
                            2026-12-01T00:00:04.000000Z\tB\t107.0
                            """);

            // a filter on the slave key compares symbol keys
            assertQuery(SYMBOL_KEYS + "SELECT mts, side, bid FROM flipped ASOF JOIN matched ON (k = side) WHERE side = 'B'")
                    .noLeakCheck()
                    .timestamp("mts")
                    .noRandomAccess()
                    .returns("""
                            mts\tside\tbid
                            2026-12-01T00:00:02.000000Z\tB\t102.0
                            2026-12-01T00:00:04.000000Z\tB\t106.0
                            """);

            // GROUP BY on the slave key maps symbol keys
            assertQuery(SYMBOL_KEYS + "SELECT side, count() c FROM flipped ASOF JOIN matched ON (k = side) ORDER BY side")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            side\tc
                            \t1
                            B\t2
                            S\t1
                            """);
        });
    }

    @Test
    public void testAsOfJoinSymbolKeyAgainstCastSymbolOverTable() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the slave is a table, whose symbol column has a static symbol table of its own
            assertQuery("""
                    WITH flipped AS ((SELECT ts mts, cast(CASE WHEN side = 'B' THEN 'S' ELSE 'B' END AS symbol) k FROM fills) TIMESTAMP(mts))
                    SELECT mts, side, q + 1 q1 FROM flipped ASOF JOIN fills ON (k = side)
                    """)
                    .noLeakCheck()
                    .fullFatJoins()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            mts\tside\tq1
                            2026-12-01T00:00:01.000000Z\t\tnull
                            2026-12-01T00:00:02.000000Z\tB\t2.0
                            2026-12-01T00:00:03.000000Z\tS\t3.0
                            2026-12-01T00:00:04.000000Z\tB\t4.0
                            """);
        });
    }

    @Test
    public void testAsOfJoinTableSymbolKeyAgainstCastSymbolSlave() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the reverse pairing: a table's static symbol on the master side, a cast on the slave side
            final String recast = """
                    WITH recast AS ((SELECT fills.ts, fills.side::string::symbol side2, quotes.bid FROM fills LT JOIN quotes) TIMESTAMP(ts))
                    """;
            assertQuery(recast + "SELECT f.ts, side2, bid + 1 bid1 FROM fills f ASOF JOIN recast ON (f.side = recast.side2)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts\tside2\tbid1
                            2026-12-01T00:00:01.000000Z\tB\t103.0
                            2026-12-01T00:00:02.000000Z\tS\t105.0
                            2026-12-01T00:00:03.000000Z\tB\t107.0
                            2026-12-01T00:00:04.000000Z\tS\t109.0
                            """);

            assertQuery(recast + "SELECT side2, count() c FROM fills f ASOF JOIN recast ON (f.side = recast.side2) ORDER BY side2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            side2\tc
                            B\t2
                            S\t2
                            """);
        });
    }

    @Test
    public void testFullFatAsOfJoinKeyColumnKinds() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // every fill matches itself: the key and the timestamp are equal
            final String expected = """
                    ts\tside2\tq1
                    2026-12-01T00:00:01.000000Z\tB\t2.0
                    2026-12-01T00:00:02.000000Z\tS\t3.0
                    2026-12-01T00:00:03.000000Z\tB\t4.0
                    2026-12-01T00:00:04.000000Z\tS\t5.0
                    """;

            // a table's symbol on both sides: the key column keeps its static symbol table
            assertQuery("SELECT f.ts, f2.side side2, f2.q + 1 q1 FROM fills f ASOF JOIN fills f2 ON (side)")
                    .noLeakCheck()
                    .fullFatJoins()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);

            // a key that is not a symbol
            assertQuery("SELECT f.ts, f2.side side2, f2.q + 1 q1 FROM fills f ASOF JOIN fills f2 ON (q)")
                    .noLeakCheck()
                    .fullFatJoins()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);

            // a STRING master key: the join exposes the slave's symbol key as a STRING
            assertQuery("""
                    WITH stringly AS ((SELECT ts, side::string k FROM fills) TIMESTAMP(ts))
                    SELECT stringly.ts, fills.side side2, fills.q + 1 q1 FROM stringly ASOF JOIN fills ON (k = side)
                    """)
                    .noLeakCheck()
                    .fullFatJoins()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .columnType(1, ColumnType.STRING)
                    .returns(expected);
        });
    }

    @Test
    public void testJoinsSlaveProjectingEveryMemoizedType() throws Exception {
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            createTables();
            // one column per memoizer class
            final String projection = """
                    SELECT
                        dateadd('T', 250, timestamp) qts,
                        bid * 2 c_double,
                        bid::float c_float,
                        bid::long c_long,
                        bid::int c_int,
                        bid::short c_short,
                        (bid - 100)::byte c_byte,
                        (bid::int - 36)::char c_char,
                        bid::long % 2 = 0 c_bool,
                        bid::long::date c_date,
                        ('10.0.0.' || bid::int)::ipv4 c_ipv4,
                        to_uuid(bid::long, 1) c_uuid,
                        to_long256(bid::long, 1, 2, 3) c_long256,
                        bid::long::decimal(10, 2) c_decimal,
                        concat('s', bid::string) c_str,
                        concat('v', bid::string)::varchar c_varchar,
                        concat('y', bid::string)::symbol c_symbol,
                        ARRAY[bid, bid * 2] c_array
                    FROM quotes
                    """;
            // the reference reads the same rows from a table, which involves no memoizer
            execute("CREATE TABLE shifted_table AS (" + projection + ") TIMESTAMP(qts) PARTITION BY DAY");
            // every column twice, which raises its reference count to two
            final String columns = """
                    ts, qts, qts qts_2, c_double, c_double c_double_2, c_float, c_float c_float_2, c_long, c_long c_long_2,
                    c_int, c_int c_int_2, c_short, c_short c_short_2, c_byte, c_byte c_byte_2, c_char, c_char c_char_2,
                    c_bool, c_bool c_bool_2, c_date, c_date c_date_2, c_ipv4, c_ipv4 c_ipv4_2, c_uuid, c_uuid c_uuid_2,
                    c_long256, c_long256 c_long256_2, c_decimal, c_decimal c_decimal_2, c_str, c_str c_str_2,
                    c_varchar, c_varchar c_varchar_2, c_symbol, c_symbol c_symbol_2, c_array, c_array c_array_2
                    """;
            for (String join : new String[]{"ASOF JOIN", "LT JOIN", "SPLICE JOIN"}) {
                final String actual = "WITH shifted AS ((" + projection + ") TIMESTAMP(qts))\nSELECT " + columns + "FROM fills " + join + " shifted";
                assertQuery(actual).noLeakCheck().assertsPlanContaining("memoize(dateadd('T',250,timestamp))", "memoize(bid*2)");
                assertSqlCursors("SELECT " + columns + "FROM fills " + join + " shifted_table", actual);
            }
        });
    }

    @Test
    public void testLtJoinSlaveWithMemoizedTimestamp() throws Exception {
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            createTables();
            final String expected = """
                    ts\tbid\tage
                    2026-12-01T00:00:01.000000Z\t102.0\t250000
                    2026-12-01T00:00:02.000000Z\t104.0\t250000
                    2026-12-01T00:00:03.000000Z\t106.0\t250000
                    2026-12-01T00:00:04.000000Z\t108.0\t250000
                    """;

            // qualified references leave the reference count of qts at one: no memoization
            assertQuery(SHIFTED + "SELECT fills.ts, shifted.bid, fills.ts - shifted.qts age FROM fills LT JOIN shifted")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("memoize(")
                    .returns(expected);

            // ORDER BY qts plus one unqualified reference memoize qts
            assertQuery(SHIFTED_ORDERED + "SELECT ts, bid, ts - qts age FROM fills LT JOIN shifted")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("memoize(dateadd('T',250,timestamp))")
                    .returns(expected);

            assertQuery(SHIFTED + "SELECT ts, bid, ts - qts age, qts FROM fills LT JOIN shifted TOLERANCE 300T")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("memoize(dateadd('T',250,timestamp))")
                    .returns("""
                            ts\tbid\tage\tqts
                            2026-12-01T00:00:01.000000Z\t102.0\t250000\t2026-12-01T00:00:00.750000Z
                            2026-12-01T00:00:02.000000Z\t104.0\t250000\t2026-12-01T00:00:01.750000Z
                            2026-12-01T00:00:03.000000Z\t106.0\t250000\t2026-12-01T00:00:02.750000Z
                            2026-12-01T00:00:04.000000Z\t108.0\t250000\t2026-12-01T00:00:03.750000Z
                            """);
        });
    }

    @Test
    public void testLtJoinSymbolKeyAgainstCastSymbol() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery(SYMBOL_KEYS + "SELECT mts, side, bid + 1 bid1 FROM flipped LT JOIN matched ON (k = side)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            mts\tside\tbid1
                            2026-12-01T00:00:01.000000Z\t\tnull
                            2026-12-01T00:00:02.000000Z\tB\t103.0
                            2026-12-01T00:00:03.000000Z\tS\t105.0
                            2026-12-01T00:00:04.000000Z\tB\t107.0
                            """);
        });
    }

    @Test
    public void testSpliceJoinSlaveWithMemoizedTimestamp() throws Exception {
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            createTables();
            // the join emits a row per fill and per quote, each with the latest row of the other side
            assertQuery(SHIFTED + "SELECT ts, qts, ts - qts age FROM fills SPLICE JOIN shifted")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("memoize(dateadd('T',250,timestamp))")
                    .returns("""
                            ts\tqts\tage
                            \t2026-12-01T00:00:00.250000Z\tnull
                            \t2026-12-01T00:00:00.750000Z\tnull
                            2026-12-01T00:00:01.000000Z\t2026-12-01T00:00:00.750000Z\t250000
                            2026-12-01T00:00:01.000000Z\t2026-12-01T00:00:01.250000Z\t-250000
                            2026-12-01T00:00:01.000000Z\t2026-12-01T00:00:01.750000Z\t-750000
                            2026-12-01T00:00:02.000000Z\t2026-12-01T00:00:01.750000Z\t250000
                            2026-12-01T00:00:02.000000Z\t2026-12-01T00:00:02.250000Z\t-250000
                            2026-12-01T00:00:02.000000Z\t2026-12-01T00:00:02.750000Z\t-750000
                            2026-12-01T00:00:03.000000Z\t2026-12-01T00:00:02.750000Z\t250000
                            2026-12-01T00:00:03.000000Z\t2026-12-01T00:00:03.250000Z\t-250000
                            2026-12-01T00:00:03.000000Z\t2026-12-01T00:00:03.750000Z\t-750000
                            2026-12-01T00:00:04.000000Z\t2026-12-01T00:00:03.750000Z\t250000
                            2026-12-01T00:00:04.000000Z\t2026-12-01T00:00:04.250000Z\t-250000
                            2026-12-01T00:00:04.000000Z\t2026-12-01T00:00:04.750000Z\t-750000
                            """);
        });
    }

    private static void createTables() throws Exception {
        execute("CREATE TABLE fills (ts TIMESTAMP, side SYMBOL, q DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO fills VALUES
                ('2026-12-01T00:00:01.000000Z', 'B', 1.0),
                ('2026-12-01T00:00:02.000000Z', 'S', 2.0),
                ('2026-12-01T00:00:03.000000Z', 'B', 3.0),
                ('2026-12-01T00:00:04.000000Z', 'S', 4.0)
                """);
        execute("CREATE TABLE quotes (timestamp TIMESTAMP, bid DOUBLE) TIMESTAMP(timestamp) PARTITION BY DAY");
        execute("""
                INSERT INTO quotes
                SELECT timestamp_sequence('2026-12-01T00:00:00.000000Z', 500_000), 100 + x
                FROM long_sequence(10)
                """);
    }
}
