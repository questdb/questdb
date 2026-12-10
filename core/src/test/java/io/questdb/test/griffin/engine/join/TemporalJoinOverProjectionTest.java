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
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.table.parquet.ParquetEncoding;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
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
 * key's symbol table, so the join's metadata declares the column static only when both keys are.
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
            flipped AS ((SELECT ts mts, (CASE WHEN side = 'B' THEN 'S' ELSE 'B' END)::symbol k FROM fills) TIMESTAMP(mts))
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
                    WITH flipped AS ((SELECT ts mts, (CASE WHEN side = 'B' THEN 'S' ELSE 'B' END)::symbol k FROM fills) TIMESTAMP(mts))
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

            // a cast slave key is not static, whatever the master key
            for (String join : new String[]{"ASOF JOIN", "LT JOIN"}) {
                assertSlaveKeyMetadata(recast + "SELECT f.ts, side2, bid FROM fills f " + join + " recast ON (f.side = recast.side2)", 0, false);
            }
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
    public void testFullFatAsOfJoinPreservesSlaveKeyParquetConfig() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k INT, vc VARCHAR, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                    (1, 'a', 'A', '2026-12-01T01:00:00.000000Z'),
                    (2, 'b', 'B', '2026-12-01T02:00:00.000000Z')
                    """);
            execute("CREATE TABLE kt (k INT PARQUET(RLE_DICTIONARY), vc VARCHAR PARQUET(RLE_DICTIONARY), sym SYMBOL PARQUET(RLE_DICTIONARY), v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO kt VALUES
                    (1, 'a', 'A', 10, '2026-12-01T00:00:00.000000Z'),
                    (2, 'b', 'B', 20, '2026-12-01T01:00:00.000000Z')
                    """);

            final int rleConfig = TableUtils.packParquetConfig(ParquetEncoding.ENCODING_RLE_DICTIONARY, 0, 0, false);

            // non-SYMBOL slave keys keep their PARQUET(...) setting under default config
            final String[][] keyCases = {
                    {"k", """
                            ts\tk\tc
                            2026-12-01T01:00:00.000000Z\t1\t1
                            2026-12-01T02:00:00.000000Z\t2\t1
                            """},
                    {"vc", """
                            ts\tvc\tc
                            2026-12-01T01:00:00.000000Z\ta\t1
                            2026-12-01T02:00:00.000000Z\tb\t1
                            """},
            };
            for (String join : new String[]{"ASOF JOIN", "LT JOIN"}) {
                for (String[] keyCase : keyCases) {
                    final String sql = "SELECT m.ts, b." + keyCase[0] + ", b.c FROM m " + join
                            + " (SELECT ts, " + keyCase[0] + ", count() c FROM kt SAMPLE BY 1h) b ON (" + keyCase[0] + ")";
                    assertSlaveKeyMetadata(sql, rleConfig);
                    assertQuery(sql)
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .expectSize()
                            .withPlanNotContaining("Light", "Fast")
                            .returns(keyCase[1]);
                }
            }

            // static SYMBOL on both sides
            final String staticSymQuery = "SELECT m.ts, b.sym, b.c FROM m ASOF JOIN (SELECT ts, sym, count() c FROM kt SAMPLE BY 1h) b ON (sym)";
            assertSlaveKeyMetadata(staticSymQuery, rleConfig, true);
            assertQuery(staticSymQuery)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("Light", "Fast")
                    .returns("""
                            ts\tsym\tc
                            2026-12-01T01:00:00.000000Z\tA\t1
                            2026-12-01T02:00:00.000000Z\tB\t1
                            """);

            // static SYMBOL slave against non-static cast master
            final String dynamicSymQuery = """
                    WITH flipped AS ((SELECT ts mts, (CASE WHEN sym = 'A' THEN 'B' ELSE 'A' END)::symbol k FROM m) TIMESTAMP(mts))
                    SELECT flipped.mts, b.sym, b.c FROM flipped ASOF JOIN (SELECT ts, sym, count() c FROM kt SAMPLE BY 1h) b ON (k = sym)
                    """;
            assertSlaveKeyMetadata(dynamicSymQuery, rleConfig, false);
            assertQuery(dynamicSymQuery)
                    .noLeakCheck()
                    .timestamp("mts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("Light", "Fast")
                    .returns("""
                            mts\tsym\tc
                            2026-12-01T01:00:00.000000Z\tB\t1
                            2026-12-01T02:00:00.000000Z\tA\t1
                            """);

            // cross-type STRING master exposes slave SYMBOL as STRING and drops its SYMBOL encoding config
            final String crossTypeQuery = """
                    WITH stringly AS ((SELECT ts mts, sym::string k FROM m) TIMESTAMP(mts))
                    SELECT stringly.mts, b.sym, b.v FROM stringly ASOF JOIN (SELECT kt.ts, kt.sym, kt.v FROM kt LT JOIN m m2) b ON (k = sym)
                    """;
            assertSlaveKeyMetadata(crossTypeQuery, 0);
            assertQuery(crossTypeQuery)
                    .noLeakCheck()
                    .timestamp("mts")
                    .noRandomAccess()
                    .expectSize()
                    .columnType(1, ColumnType.STRING)
                    .withPlanNotContaining("AsOf Join Light", "AsOf Join Fast")
                    .returns("""
                            mts\tsym\tv
                            2026-12-01T01:00:00.000000Z\tA\t10
                            2026-12-01T02:00:00.000000Z\tB\t20
                            """);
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
                        bid::float4 c_float,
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
            // the type of a column selects its memoizer class, and a cast such as ::float gives a DOUBLE
            assertQuery("SELECT \"column\", type FROM table_columns('shifted_table')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            column\ttype
                            qts\tTIMESTAMP
                            c_double\tDOUBLE
                            c_float\tFLOAT
                            c_long\tLONG
                            c_int\tINT
                            c_short\tSHORT
                            c_byte\tBYTE
                            c_char\tCHAR
                            c_bool\tBOOLEAN
                            c_date\tDATE
                            c_ipv4\tIPv4
                            c_uuid\tUUID
                            c_long256\tLONG256
                            c_decimal\tDECIMAL(10,2)
                            c_str\tSTRING
                            c_varchar\tVARCHAR
                            c_symbol\tSYMBOL
                            c_array\tDOUBLE[]
                            """);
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

    @Test
    public void testWindowJoinKeyedOnNonStaticSymbolSlaveKeyOfFullFatJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // orders' symbol table holds no NULL, while a join row without a match has a NULL side2
            execute("CREATE TABLE orders (sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    ('S', 0, '2026-12-01T00:00:00.500000Z'),
                    ('B', 1, '2026-12-01T00:00:01.500000Z'),
                    ('S', 2, '2026-12-01T00:00:02.500000Z'),
                    ('X', 3, '2026-12-01T00:00:03.500000Z'),
                    ('B', 4, '2026-12-01T00:00:04.500000Z')
                    """);
            // every mark is in the window of every order
            execute("CREATE TABLE marks (sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO marks VALUES
                    ('B', 10, '2026-12-01T00:00:00.000000Z'),
                    (NULL, 20, '2026-12-01T00:00:00.000000Z'),
                    ('S', 30, '2026-12-01T00:00:00.000000Z'),
                    ('X', 40, '2026-12-01T00:00:00.000000Z'),
                    (NULL, 5, '2026-12-01T00:00:01.000000Z')
                    """);

            final String windowJoin = """
                    SELECT x.v, x.side2, sum(m.x) sx, count() c
                    FROM %s x WINDOW JOIN marks m ON (x.side2 = m.sym) RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """;
            // fills hold B at :01 and :03 and S at :02 and :04, so orders 0 and 3 match no fill and
            // order 4 matches a fill 1.5s old. A NULL key takes the two marks with a NULL symbol.
            final String expected = """
                    v\tside2\tsx\tc
                    0\t\t25\t2
                    1\tB\t10\t1
                    2\tS\t30\t1
                    3\t\t25\t2
                    4\tB\t10\t1
                    """;
            final String expectedWithTolerance = """
                    v\tside2\tsx\tc
                    0\t\t25\t2
                    1\tB\t10\t1
                    2\tS\t30\t1
                    3\t\t25\t2
                    4\t\t25\t2
                    """;

            // the reference reads the rows of the joins without TOLERANCE from a table, whose symbol table holds the NULL
            execute("CREATE TABLE joined_rows (ts TIMESTAMP, v INT, side2 SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO joined_rows VALUES
                    ('2026-12-01T00:00:00.500000Z', 0, NULL),
                    ('2026-12-01T00:00:01.500000Z', 1, 'B'),
                    ('2026-12-01T00:00:02.500000Z', 2, 'S'),
                    ('2026-12-01T00:00:03.500000Z', 3, NULL),
                    ('2026-12-01T00:00:04.500000Z', 4, 'B')
                    """);
            assertQuery(String.format(windowJoin, "joined_rows"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(expected);

            // Neither slave has random access, which selects the full-fat join, and neither key has a
            // static symbol table: one is a cast and the other comes from a UNION ALL.
            final String[] slaves = {
                    "((SELECT fills.ts, fills.side::string::symbol side2, quotes.bid FROM fills LT JOIN quotes) TIMESTAMP(ts))",
                    """
                    ((SELECT ts, side side2 FROM fills WHERE ts < '2026-12-01T00:00:02.500000Z'
                    UNION ALL
                    SELECT ts, side side2 FROM fills WHERE ts > '2026-12-01T00:00:02.500000Z') TIMESTAMP(ts))""",
            };
            // the join, its TOLERANCE, the result and the plan's name for the keyed full-fat join
            final String[][] joinCases = {
                    {"ASOF JOIN", "", expected, "AsOf Join\n"},
                    {"LT JOIN", "", expected, "Lt Join\n"},
                    {"ASOF JOIN", " TOLERANCE 600T", expectedWithTolerance, "AsOf Join\n"},
                    {"LT JOIN", " TOLERANCE 600T", expectedWithTolerance, "Lt Join\n"},
            };
            for (String slave : slaves) {
                for (String[] joinCase : joinCases) {
                    final String joined = "SELECT o.ts ts, v, side2 FROM orders o " + joinCase[0] + " slave ON (o.sym = slave.side2)" + joinCase[1];
                    assertQuery("WITH slave AS " + slave + ", joined AS (" + joined + ")\n" + String.format(windowJoin, "joined"))
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining(joinCase[3])
                            .returns(joinCase[2]);
                }
            }
        });
    }

    private static void assertSlaveKeyMetadata(String sql, int expectedParquetConfig) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            Assert.assertEquals(expectedParquetConfig, factory.getMetadata().getColumnMetadata(1).getParquetEncodingConfig());
        }
    }

    private static void assertSlaveKeyMetadata(String sql, int expectedParquetConfig, boolean isStaticSymbol) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            final RecordMetadata meta = factory.getMetadata();
            Assert.assertEquals(ColumnType.SYMBOL, meta.getColumnType(1));
            Assert.assertEquals(isStaticSymbol, meta.isSymbolTableStatic(1));
            Assert.assertEquals(expectedParquetConfig, meta.getColumnMetadata(1).getParquetEncodingConfig());
        }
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
