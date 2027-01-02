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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.jit.JitUtil;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.TestTimestampType;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.regex.Pattern;

public class AsOfJoinTest extends AbstractCairoTest {
    // Rows of a ASOF JOIN b and a LT JOIN b over the tables of createSharedTimestampKeyMaster() and
    // createSharedTimestampKeySlave(), whose keys pair b.t with two master columns: without a WHERE
    // clause, and with WHERE b.l > 0, which drops the unmatched master rows and the match of 104. ASOF
    // matches 105 with 208, which shares its timestamp, and LT with 207. Rows checked with DuckDB.
    private static final String SHARED_TS_KEY_ASOF_ROWS = """
            id\tid1
            101\t201
            102\t202
            103\tnull
            104\t204
            105\t208
            106\tnull
            """;
    private static final String SHARED_TS_KEY_ASOF_WHERE_ROWS = """
            id\tid1
            101\t201
            102\t202
            105\t208
            """;
    private static final String SHARED_TS_KEY_LT_ROWS = """
            id\tid1
            101\t201
            102\t202
            103\tnull
            104\t204
            105\t207
            106\tnull
            """;
    private static final String SHARED_TS_KEY_LT_WHERE_ROWS = """
            id\tid1
            101\t201
            102\t202
            105\t207
            """;
    // Rows of the joins over createMixedTimestampKeyTables(). t ASOF JOIN p ON t.n = p.a: the key
    // compares nanoseconds, NULL with NULL and 1970-01-01 with 1970-01-01.
    private static final String TS_KEY_MASTER_NANOS_ROWS = """
            id\tpid\ta
            1\t11\t
            2\t10\t1970-01-01T00:00:00.000000Z
            3\t10\t1970-01-01T00:00:00.000000Z
            4\t11\t
            5\t12\t1970-01-01T00:00:00.000001Z
            6\tnull\t
            7\tnull\t
            """;
    // t ASOF JOIN p ON t.m = p.a: a key of two TIMESTAMP columns compares microseconds, so 9999-12-31
    // matches too
    private static final String TS_KEY_MICROS_ROWS = """
            id\tpid\ta
            1\t11\t
            2\t10\t1970-01-01T00:00:00.000000Z
            3\t11\t
            4\t10\t1970-01-01T00:00:00.000000Z
            5\t12\t1970-01-01T00:00:00.000001Z
            6\t12\t1970-01-01T00:00:00.000001Z
            7\t13\t9999-12-31T23:59:59.999999Z
            """;
    // t ASOF JOIN p ON t.n = p.a AND t.m = p.a: only rows whose two columns hold the same instant match
    private static final String TS_KEY_SHARED_MICROS_ROWS = """
            id\tpid\ta
            1\t11\t
            2\t10\t1970-01-01T00:00:00.000000Z
            3\tnull\t
            4\tnull\t
            5\t12\t1970-01-01T00:00:00.000001Z
            6\tnull\t
            7\tnull\t
            """;
    // t ASOF JOIN pn ON t.m = pn.a AND t.n = pn.a
    private static final String TS_KEY_SHARED_NANOS_ROWS = """
            id\tpid\ta
            1\t21\t
            2\t20\t1970-01-01T00:00:00.000000000Z
            3\tnull\t
            4\tnull\t
            5\t22\t1970-01-01T00:00:00.000001000Z
            6\tnull\t
            7\tnull\t
            """;
    // t ASOF JOIN pn ON t.m = pn.a: the key converts the master column
    private static final String TS_KEY_SLAVE_NANOS_ROWS = """
            id\tpid\ta
            1\t21\t
            2\t20\t1970-01-01T00:00:00.000000000Z
            3\t21\t
            4\t20\t1970-01-01T00:00:00.000000000Z
            5\t22\t1970-01-01T00:00:00.000001000Z
            6\t22\t1970-01-01T00:00:00.000001000Z
            7\tnull\t
            """;
    private final String defaultIndexTypeName;
    private final boolean isCompositePartitionEnabled;
    private final TestTimestampType leftTableTimestampType;
    private final TestTimestampType rightTableTimestampType;

    public AsOfJoinTest() {
        Rnd rnd = TestUtils.generateRandom(LOG);
        this.leftTableTimestampType = TestUtils.getTimestampType(rnd);
        this.rightTableTimestampType = TestUtils.getTimestampType(rnd);
        this.defaultIndexTypeName = TestUtils.randomSymbolIndexTypeName(rnd);
        this.isCompositePartitionEnabled = rnd.nextBoolean();
    }

    @Override
    public void setUp() {
        setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, defaultIndexTypeName);
        super.setUp();
        if (isCompositePartitionEnabled) {
            enableCompositePartitionRandomisation();
        }
    }

    @Test
    public void testAsOfJoinAliasDuplication() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("""
                            CREATE TABLE fx_rate (
                                ts #TIMESTAMP,
                                code SYMBOL CAPACITY 128 NOCACHE,
                                rate INT
                            ) timestamp(ts)
                            """,
                    leftTableTimestampType.getTypeName()
            );
            execute("INSERT INTO fx_rate values ('2022-10-05T04:00:00.000000Z', '1001', 10);");

            executeWithRewriteTimestamp("""
                            CREATE TABLE trades (
                                ts #TIMESTAMP,
                                price INT,
                                qty INT,
                                flag INT,
                                fx_rate_code SYMBOL CAPACITY 128 NOCACHE
                            ) timestamp(ts);
                            """,
                    rightTableTimestampType.getTypeName()
            );
            execute("INSERT INTO trades values ('2022-10-05T08:15:00.000000Z', 100, 500, 0, '1001');");
            execute("INSERT INTO trades values ('2022-10-05T08:16:00.000000Z', 100, 500, 1, '1001');");
            execute("INSERT INTO trades values ('2022-10-05T08:16:00.000000Z', 100, 500, 2, '1001');");

            String query = """
                    SELECT
                      SUM(CASE WHEN t.flag = 0 THEN 0.9 * (t.price * f.rate) ELSE 0.0 END),
                      SUM(CASE WHEN t.flag = 1 THEN 0.7 * (t.price * f.rate) ELSE 0.0 END),
                      SUM(CASE WHEN t.flag = 2 THEN 0.2 * (t.price * f.rate) ELSE 0.0 END)
                    FROM
                      trades t
                    ASOF JOIN fx_rate f on f.code = t.fx_rate_code
                    """;

            String expected = """
                    SUM\tSUM1\tSUM2
                    900.0\t700.0\t200.0
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testAsOfJoinCombinedWithInnerJoin() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table t1 as (select x as id, cast(x as #TIMESTAMP) ts from long_sequence(5)) timestamp(ts) partition by day;", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("create table t2 as (select x as id, cast(x as #TIMESTAMP) ts from long_sequence(5)) timestamp(ts) partition by day;", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("create table t3 (id long, ts #TIMESTAMP) timestamp(ts) partition by day;", rightTableTimestampType.getTypeName());

            final String query = """
                    SELECT *
                    FROM (
                      (t1 INNER JOIN t2 ON id)\s
                      ASOF JOIN t3 ON id
                    );""";
            final String expected = replaceTimestampSuffix("""
                    id\tts\tid1\tts1\tid2\tts2
                    1\t1970-01-01T00:00:00.000001Z\t1\t1970-01-01T00:00:00.000001Z\tnull\t
                    2\t1970-01-01T00:00:00.000002Z\t2\t1970-01-01T00:00:00.000002Z\tnull\t
                    3\t1970-01-01T00:00:00.000003Z\t3\t1970-01-01T00:00:00.000003Z\tnull\t
                    4\t1970-01-01T00:00:00.000004Z\t4\t1970-01-01T00:00:00.000004Z\tnull\t
                    5\t1970-01-01T00:00:00.000005Z\t5\t1970-01-01T00:00:00.000005Z\tnull\t
                    """, leftTableTimestampType.getTypeName());
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(expected);
        });
    }

    @Test
    public void testAsOfJoinDenseReReadProducesStableResults() throws Exception {
        // Regression: the Dense ASOF join cursor must reset its forward/backward scan state
        // both on toTop() and on cursor re-acquisition. A stale backwardScanExhausted flag
        // used to make the second pass skip the backward scan and miss matches that the first
        // pass had found.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO master VALUES
                        ('A', 'X', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('A', 'Y', 2.0, '2024-01-01T10:01:00.000000Z'),
                        ('B', 'X', 3.0, '2024-01-01T10:02:00.000000Z'),
                        ('B', 'Y', 4.0, '2024-01-01T10:03:00.000000Z')
                    """);
            execute("""
                    INSERT INTO slave VALUES
                        ('A', 'X', 10.0, '2024-01-01T09:00:00.000000Z'),
                        ('A', 'Y', 20.0, '2024-01-01T09:30:00.000000Z'),
                        ('B', 'X', 30.0, '2024-01-01T09:45:00.000000Z'),
                        ('A', 'X', 11.0, '2024-01-01T10:00:30.000000Z')
                    """);
            String expected = """
                    sym1\tsym2\tval\tprice
                    A\tX\t1.0\t10.0
                    A\tY\t2.0\t20.0
                    B\tX\t3.0\t30.0
                    B\tY\t4.0\tnull
                    """;
            String query = "SELECT /*+ asof_dense(m s) */ m.sym1, m.sym2, m.val, s.price " +
                    "FROM master m ASOF JOIN slave s ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2)";
            StringSink sink = new StringSink();
            try (RecordCursorFactory factory = select(query)) {
                RecordMetadata metadata = factory.getMetadata();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    sink.clear();
                    TestUtils.assertCursor(expected, cursor, metadata, true, sink);
                    // re-read the same cursor: scan state must be reset by toTop()
                    cursor.toTop();
                    sink.clear();
                    TestUtils.assertCursor(expected, cursor, metadata, true, sink);
                }
                // re-acquire the cursor from the same factory: scan state must be reset by of()
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    sink.clear();
                    TestUtils.assertCursor(expected, cursor, metadata, true, sink);
                }
            }
        });
    }

    @Test
    public void testAsOfJoinDynamicTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table positions2 as (" +
                            "select x, cast(x * 1000000L" + (leftTableTimestampType == TestTimestampType.NANO ? "*1000L" : "") + " as #TIMESTAMP) time from long_sequence(10)" +
                            ") timestamp(time)", leftTableTimestampType.getTypeName());

            assertQuery("""
                    select t1.time1 + 1 as time, t1.x, t2.x, t1.x - t2.x
                    from\s
                    (
                        (
                            select time - 1 as time1, x
                            from positions2
                        )
                        timestamp(time1)
                    ) t1
                    asof join positions2 t2""")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceTimestampSuffix("""
                                    time\tx\tx1\tcolumn
                                    1970-01-01T00:00:01.000000Z\t1\tnull\tnull
                                    1970-01-01T00:00:02.000000Z\t2\t1\t1
                                    1970-01-01T00:00:03.000000Z\t3\t2\t1
                                    1970-01-01T00:00:04.000000Z\t4\t3\t1
                                    1970-01-01T00:00:05.000000Z\t5\t4\t1
                                    1970-01-01T00:00:06.000000Z\t6\t5\t1
                                    1970-01-01T00:00:07.000000Z\t7\t6\t1
                                    1970-01-01T00:00:08.000000Z\t8\t7\t1
                                    1970-01-01T00:00:09.000000Z\t9\t8\t1
                                    1970-01-01T00:00:10.000000Z\t10\t9\t1
                                    """,
                            leftTableTimestampType.getTypeName()));
        });
    }

    @Test
    public void testAsOfJoinForSelectWithTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            final String expected = getString("""
                    tag\thi\tlo\tts\tts1
                    AA\t315515118\t315515118\t1970-01-03T00:00:00.000000%1$s\t1970-01-03T00:00:00.000000%1$s
                    BB\t-727724771\t-727724771\t1970-01-03T00:06:00.000000%1$s\t1970-01-03T00:06:00.000000%1$s
                    CC\t-948263339\t-948263339\t1970-01-03T00:12:00.000000%1$s\t1970-01-03T00:12:00.000000%1$s
                    CC\t592859671\t592859671\t1970-01-03T00:18:00.000000%1$s\t1970-01-03T00:18:00.000000%1$s
                    AA\t-847531048\t-847531048\t1970-01-03T00:24:00.000000%1$s\t1970-01-03T00:24:00.000000%1$s
                    BB\t-2041844972\t-2041844972\t1970-01-03T00:30:00.000000%1$s\t1970-01-03T00:30:00.000000%1$s
                    BB\t-1575378703\t-1575378703\t1970-01-03T00:36:00.000000%1$s\t1970-01-03T00:36:00.000000%1$s
                    BB\t1545253512\t1545253512\t1970-01-03T00:42:00.000000%1$s\t1970-01-03T00:42:00.000000%1$s
                    AA\t1573662097\t1573662097\t1970-01-03T00:48:00.000000%1$s\t1970-01-03T00:48:00.000000%1$s
                    AA\t339631474\t339631474\t1970-01-03T00:54:00.000000%1$s\t1970-01-03T00:54:00.000000%1$s
                    """);

            assertQuery("select a.tag, a.seq hi, b.seq lo,  a.ts, b.ts from tab a asof join tab b on (tag)")
                    .ddl("create table tab (\n" +
                            "    tag symbol index,\n" +
                            "    seq int,\n" +
                            "    ts " + leftTableTimestampType.getTypeName() + "\n" +
                            ") timestamp(ts) partition by DAY")
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .mutateWith("insert into tab select * from (select rnd_symbol('AA', 'BB', 'CC') tag, \n" +
                            "        rnd_int() seq, \n" +
                            "        timestamp_sequence(172800000000, 360000000)::" + leftTableTimestampType.getTypeName() + " ts \n" +
                            "    from long_sequence(10)) timestamp (ts)")
                    .returns("tag\thi\tlo\tts\tts1\n", expected);
        });
    }

    @Test
    public void testAsOfJoinForSelectWithoutTimestamp() throws Exception {
        final String expected = """
                tag\thi\tlo
                AA\t315515118\t315515118
                BB\t-727724771\t-727724771
                CC\t-948263339\t-948263339
                CC\t592859671\t592859671
                AA\t-847531048\t-847531048
                BB\t-2041844972\t-2041844972
                BB\t-1575378703\t-1575378703
                BB\t1545253512\t1545253512
                AA\t1573662097\t1573662097
                AA\t339631474\t339631474
                """;

        executeWithRewriteTimestamp(
                """
                        create table tab (
                            tag symbol index,
                            seq int,
                            ts #TIMESTAMP
                        ) timestamp(ts) partition by DAY""",
                leftTableTimestampType.getTypeName());

        assertQuery("select a.tag, a.seq hi, b.seq lo from tab a asof join tab b on (tag)")
                .noRandomAccess()
                .expectSize()
                .returns("tag\thi\tlo\n");
        execute(
                """
                        insert into tab select * from (select rnd_symbol('AA', 'BB', 'CC') tag,\s
                                rnd_int() seq,\s
                                timestamp_sequence(172800000000, 360000000)::timestamp ts\s
                            from long_sequence(10)) timestamp (ts)"""

        );
        assertQuery("select a.tag, a.seq hi, b.seq lo from tab a asof join tab b on (tag)")
                .noRandomAccess()
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testAsOfJoinForSelectWithoutTimestampAndWithWhereStatementAsOuter() throws Exception {
        final String expected = """
                hi\tlo
                2\t1
                3\t2
                4\t3
                5\t4
                6\t5
                7\t6
                8\t7
                9\t8
                10\t9
                11\t10
                12\t11
                13\t12
                14\t13
                15\t14
                16\t15
                17\t16
                18\t17
                19\t18
                20\t19
                21\t20
                22\t21
                23\t22
                24\t23
                25\t24
                26\t25
                27\t26
                28\t27
                29\t28
                30\t29
                """;

        executeWithRewriteTimestamp(
                "create table test(seq long, ts #TIMESTAMP) timestamp(ts)",
                leftTableTimestampType.getTypeName());

        assertQuery("(select a.seq hi, b.seq lo from test a lt join test b) where lo != null")
                .noRandomAccess()
                .returns("hi\tlo\n");
        executeWithRewriteTimestamp(
                "insert into test select x, cast(x+10 as #TIMESTAMP) from (select x, rnd_double() rnd from long_sequence(30)) where rnd<0.9999",
                leftTableTimestampType.getTypeName()

        );
        assertQuery("(select a.seq hi, b.seq lo from test a lt join test b) where lo != null")
                .noRandomAccess()
                .returns(expected);
    }

    @Test
    public void testAsOfJoinForSelectWithoutTimestampAndWithWhereStatementV2() throws Exception {
        final String expected = "tag\thi\tlo\n";

        executeWithRewriteTimestamp(
                """
                        create table tab (
                            tag symbol index,
                            seq int,
                            ts #TIMESTAMP
                        ) timestamp(ts) partition by DAY""",
                leftTableTimestampType.getTypeName());

        assertQuery("select a.tag, a.seq hi, b.seq lo from tab a asof join tab b on (tag) where b.seq < a.seq")
                .noRandomAccess()
                .returns(expected);
        execute(
                """
                        insert into tab select * from (select rnd_symbol('AA', 'BB', 'CC') tag,
                                rnd_int() seq,
                                timestamp_sequence(172800000000, 360000000) ts
                            from long_sequence(10)) timestamp (ts)"""

        );
        assertQuery("select a.tag, a.seq hi, b.seq lo from tab a asof join tab b on (tag) where b.seq < a.seq")
                .noRandomAccess()
                .returns(expected);
    }

    @Test
    public void testAsOfJoinFullFatSharedSlaveSymbolKey() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                executeWithRewriteTimestamp(
                        "CREATE TABLE master_sv (s STRING, v VARCHAR, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        leftTableTimestampType.getTypeName()
                );
                executeWithRewriteTimestamp(
                        "CREATE TABLE slave_sym (sym SYMBOL, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        rightTableTimestampType.getTypeName()
                );
                execute(compiler, """
                        INSERT INTO master_sv VALUES
                            ('A', 'A', '2024-01-01T10:00:00.000000Z'),
                            ('B', 'B', '2024-01-01T10:01:00.000000Z'),
                            ('C', 'C', '2024-01-01T10:02:00.000000Z'),
                            (NULL, NULL, '2024-01-01T10:03:00.000000Z')
                        """);
                execute(compiler, """
                        INSERT INTO slave_sym VALUES
                            ('A', 1.0, '2024-01-01T09:00:00.000000Z'),
                            ('B', 2.0, '2024-01-01T09:30:00.000000Z'),
                            (NULL, 9.0, '2024-01-01T09:45:00.000000Z')
                        """);

                final String expected = """
                        s\tv\tsym\tprice
                        A\tA\tA\t1.0
                        B\tB\tB\t2.0
                        C\tC\t\tnull
                        \t\t\t9.0
                        """;
                assertQuery("SELECT m.s, m.v, s.sym, s.price FROM master_sv m ASOF JOIN slave_sym s ON m.s = s.sym AND m.v = s.sym")
                        .withCompiler(compiler)
                        .withContext(sqlExecutionContext)
                        .noRandomAccess()
                        .expectSize()
                        .noLeakCheck()
                        .returns(expected);
                assertQuery("SELECT m.s, m.v, s.sym, s.price FROM master_sv m LT JOIN slave_sym s ON m.s = s.sym AND m.v = s.sym")
                        .withCompiler(compiler)
                        .withContext(sqlExecutionContext)
                        .noRandomAccess()
                        .expectSize()
                        .noLeakCheck()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testAsOfJoinFullFatSharedSlaveSymbolKeyReversedOrder() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                createSharedSymbolKeyTables(compiler);
                for (String join : new String[]{"ASOF", "LT"}) {
                    assertQuery("SELECT m.s, m.v, s.sym, s.price FROM master_sv m " + join + " JOIN slave_sym s ON m.v = s.sym AND m.s = s.sym")
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .noRandomAccess()
                            .expectSize()
                            .noLeakCheck()
                            .returns("""
                                    s\tv\tsym\tprice
                                    A\tA\tA\t1.0
                                    B\tB\tB\t2.0
                                    C\tC\t\tnull
                                    \t\t\t9.0
                                    """);
                }
            }
        });
    }

    @Test
    public void testAsOfJoinSharedSlaveSymbolKeyWithSymbolMasterKey() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                createSharedSymbolKeyTables(compiler);
                final String[] conditions = {
                        "m.y = s.sym AND m.v = s.sym",
                        "m.v = s.sym AND m.y = s.sym",
                        "m.y = s.sym AND m.s = s.sym",
                        "m.s = s.sym AND m.y = s.sym"
                };
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    for (String join : new String[]{"ASOF", "LT"}) {
                        for (String condition : conditions) {
                            assertQuery("SELECT m.y, m.v, s.sym, s.price FROM master_sv m " + join + " JOIN slave_sym s ON " + condition)
                                    .withCompiler(compiler)
                                    .withContext(sqlExecutionContext)
                                    .noRandomAccess()
                                    .expectSize()
                                    .noLeakCheck()
                                    .returns("""
                                            y\tv\tsym\tprice
                                            A\tA\tA\t1.0
                                            B\tB\tB\t2.0
                                            C\tC\t\tnull
                                            \t\t\t9.0
                                            """);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testAsOfJoinSharedSlaveKeyChecksMasterColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE q (s SYMBOL, k INT, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO q VALUES
                        ('A', 1, 1.0, '2024-01-01T00:00:01Z'),
                        ('B', 2, 2.0, '2024-01-01T00:00:02Z'),
                        (NULL, NULL, 3.0, '2024-01-01T00:00:03Z'),
                        ('A', 1, 4.0, '2024-01-01T00:00:04Z')
                    """);
            execute("CREATE TABLE t (s1 SYMBOL, s2 SYMBOL, v VARCHAR, i1 INT, i2 INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('A', 'A', 'A', 1, 1, '2024-01-01T00:00:02Z'),
                        ('A', 'B', 'A', 1, 2, '2024-01-01T00:00:03Z'),
                        ('B', 'B', 'B', 2, 2, '2024-01-01T00:00:04Z'),
                        ('A', 'A', 'A', 1, 1, '2024-01-01T00:00:04Z'),
                        (NULL, NULL, NULL, NULL, NULL, '2024-01-01T00:00:05Z'),
                        ('C', 'C', 'C', 3, 3, '2024-01-01T00:00:06Z'),
                        ('A', 'A', NULL, 1, 1, '2024-01-01T00:00:07Z'),
                        (NULL, 'A', '', NULL, 1, '2024-01-01T00:00:08Z')
                    """);
            final String asOfTwoSymbols = """
                    ts\tpx
                    2024-01-01T00:00:02.000000Z\t1.0
                    2024-01-01T00:00:03.000000Z\tnull
                    2024-01-01T00:00:04.000000Z\t2.0
                    2024-01-01T00:00:04.000000Z\t4.0
                    2024-01-01T00:00:05.000000Z\t3.0
                    2024-01-01T00:00:06.000000Z\tnull
                    2024-01-01T00:00:07.000000Z\t4.0
                    2024-01-01T00:00:08.000000Z\tnull
                    """;
            final String ltTwoSymbols = """
                    ts\tpx
                    2024-01-01T00:00:02.000000Z\t1.0
                    2024-01-01T00:00:03.000000Z\tnull
                    2024-01-01T00:00:04.000000Z\t2.0
                    2024-01-01T00:00:04.000000Z\t1.0
                    2024-01-01T00:00:05.000000Z\t3.0
                    2024-01-01T00:00:06.000000Z\tnull
                    2024-01-01T00:00:07.000000Z\t4.0
                    2024-01-01T00:00:08.000000Z\tnull
                    """;
            final String asOfSymbolVarchar = """
                    ts\tpx
                    2024-01-01T00:00:02.000000Z\t1.0
                    2024-01-01T00:00:03.000000Z\t1.0
                    2024-01-01T00:00:04.000000Z\t2.0
                    2024-01-01T00:00:04.000000Z\t4.0
                    2024-01-01T00:00:05.000000Z\t3.0
                    2024-01-01T00:00:06.000000Z\tnull
                    2024-01-01T00:00:07.000000Z\tnull
                    2024-01-01T00:00:08.000000Z\tnull
                    """;
            final String ltSymbolVarchar = """
                    ts\tpx
                    2024-01-01T00:00:02.000000Z\t1.0
                    2024-01-01T00:00:03.000000Z\t1.0
                    2024-01-01T00:00:04.000000Z\t2.0
                    2024-01-01T00:00:04.000000Z\t1.0
                    2024-01-01T00:00:05.000000Z\t3.0
                    2024-01-01T00:00:06.000000Z\tnull
                    2024-01-01T00:00:07.000000Z\tnull
                    2024-01-01T00:00:08.000000Z\tnull
                    """;
            final String[] slaves = {
                    "q",
                    "((SELECT * FROM q UNION ALL SELECT * FROM q WHERE 1 = 0) TIMESTAMP(ts))",
                    "(SELECT * FROM q WHERE px > 0)"
            };
            final String[] asOfHints = {"", "/*+ asof_linear(t q) */ ", "/*+ asof_dense(t q) */ ", "/*+ asof_memoized(t q) */ "};
            for (String slave : slaves) {
                for (String hint : asOfHints) {
                    assertSharedSlaveKey("SELECT " + hint + "t.ts, q.px FROM t ASOF JOIN " + slave + " q ON t.s1 = q.s AND t.s2 = q.s", "s1=s2", asOfTwoSymbols);
                    assertSharedSlaveKey("SELECT " + hint + "t.ts, q.px FROM t ASOF JOIN " + slave + " q ON t.i1 = q.k AND t.i2 = q.k", "i1=i2", asOfTwoSymbols);
                    assertSharedSlaveKey("SELECT " + hint + "t.ts, q.px FROM t ASOF JOIN " + slave + " q ON t.s1 = q.s AND t.v = q.s", "s1=v", asOfSymbolVarchar);
                    assertSharedSlaveKey("SELECT " + hint + "t.ts, q.px FROM t ASOF JOIN " + slave + " q ON t.v = q.s AND t.s1 = q.s", "s1=v", asOfSymbolVarchar);
                }
                assertSharedSlaveKey("SELECT t.ts, q.px FROM t LT JOIN " + slave + " q ON t.s1 = q.s AND t.s2 = q.s", "s1=s2", ltTwoSymbols);
                assertSharedSlaveKey("SELECT t.ts, q.px FROM t LT JOIN " + slave + " q ON t.i1 = q.k AND t.i2 = q.k", "i1=i2", ltTwoSymbols);
                assertSharedSlaveKey("SELECT t.ts, q.px FROM t LT JOIN " + slave + " q ON t.s1 = q.s AND t.v = q.s", "s1=v", ltSymbolVarchar);
            }
        });
    }

    @Test
    public void testAsOfJoinSharedSlaveKeysKeepSymbolKeyJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (a SYMBOL, c SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                        ('X', 'Y', 1.0, '2024-01-01T00:00:01Z'),
                        ('Y', 'X', 2.0, '2024-01-01T00:00:02Z'),
                        ('X', 'X', 3.0, '2024-01-01T00:00:03Z'),
                        ('Y', 'Y', 4.0, '2024-01-01T00:00:04Z')
                    """);
            execute("CREATE TABLE m (mx SYMBOL, my SYMBOL, mz SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                        ('X', 'X', 'X', '2024-01-01T00:00:03Z'),
                        ('X', 'Y', 'X', '2024-01-01T00:00:04Z'),
                        ('X', 'X', 'Y', '2024-01-01T00:00:04Z'),
                        ('Y', 'Y', 'Y', '2024-01-01T00:00:05Z'),
                        ('Z', 'Z', 'Z', '2024-01-01T00:00:05Z')
                    """);
            final String asOf = """
                    ts\tv
                    2024-01-01T00:00:03.000000Z\t3.0
                    2024-01-01T00:00:04.000000Z\tnull
                    2024-01-01T00:00:04.000000Z\tnull
                    2024-01-01T00:00:05.000000Z\t4.0
                    2024-01-01T00:00:05.000000Z\tnull
                    """;
            final String lt = """
                    ts\tv
                    2024-01-01T00:00:03.000000Z\tnull
                    2024-01-01T00:00:04.000000Z\tnull
                    2024-01-01T00:00:04.000000Z\tnull
                    2024-01-01T00:00:05.000000Z\t4.0
                    2024-01-01T00:00:05.000000Z\tnull
                    """;
            final String on = "s.a = m.mx AND s.c = m.mz AND s.c = m.mx AND s.a = m.my";
            assertQuery("SELECT m.ts, s.v FROM m ASOF JOIN s ON " + on)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("AsOf Join Fast", "keyCheck: (mz=mx and mx=my)", "symbolKeyJoin: true")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.mx = s.a AND m.mz = s.c AND m.mx = s.c AND m.my = s.a")
                    .returns(asOf);
            assertQuery("SELECT m.ts, s.v FROM m LT JOIN s ON " + on)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Lt Join Light", "keyCheck: (mz=mx and mx=my)", "symbolKeyJoin: true")
                    .withBatchPlanContaining("Lt Join Frame Lookup", "condition: m.mx = s.a AND m.mz = s.c AND m.mx = s.c AND m.my = s.a")
                    .returns(lt);
            assertQuery("SELECT m.ts, s.v FROM m ASOF JOIN s ON s.c = m.mx AND s.a = m.mz AND s.a = m.mx")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("AsOf Join Fast", "keyCheck: mz=mx", "symbolKeyJoin: true")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.mx = s.c AND m.mz = s.a AND m.mx = s.a")
                    .returns("""
                            ts\tv
                            2024-01-01T00:00:03.000000Z\t3.0
                            2024-01-01T00:00:04.000000Z\t3.0
                            2024-01-01T00:00:04.000000Z\tnull
                            2024-01-01T00:00:05.000000Z\t4.0
                            2024-01-01T00:00:05.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testAsOfJoinFullFatStringToSymbolKey() throws Exception {
        // Regression: full-fat AsOf/Lt projection of a slave SYMBOL key tripped
        // SymbolColumn.init when master's matching key was STRING.
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                executeWithRewriteTimestamp(
                        "CREATE TABLE master_str (s STRING, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        leftTableTimestampType.getTypeName()
                );
                executeWithRewriteTimestamp(
                        "CREATE TABLE slave_sym (sym SYMBOL, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        rightTableTimestampType.getTypeName()
                );
                execute(compiler, """
                        INSERT INTO master_str VALUES
                            ('A', '2024-01-01T10:00:00.000000Z'),
                            ('B', '2024-01-01T10:01:00.000000Z'),
                            ('C', '2024-01-01T10:02:00.000000Z'),
                            (NULL, '2024-01-01T10:03:00.000000Z')
                        """);
                execute(compiler, """
                        INSERT INTO slave_sym VALUES
                            ('A', 1.0, '2024-01-01T09:00:00.000000Z'),
                            ('B', 2.0, '2024-01-01T09:30:00.000000Z'),
                            (NULL, 9.0, '2024-01-01T09:45:00.000000Z')
                        """);

                final String expected = """
                        s\tsym\tprice
                        A\tA\t1.0
                        B\tB\t2.0
                        C\t\tnull
                        \t\t9.0
                        """;
                assertQuery("SELECT m.s, s.sym, s.price FROM master_str m ASOF JOIN slave_sym s ON m.s = s.sym")
                        .withCompiler(compiler)
                        .withContext(sqlExecutionContext)
                        .noRandomAccess()
                        .expectSize()
                        .noLeakCheck()
                        .returns(expected);
                assertQuery("SELECT m.s, s.sym, s.price FROM master_str m LT JOIN slave_sym s ON m.s = s.sym")
                        .withCompiler(compiler)
                        .withContext(sqlExecutionContext)
                        .noRandomAccess()
                        .expectSize()
                        .noLeakCheck()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testAsOfJoinFullFatVarcharToSymbolKey() throws Exception {
        // VARCHAR master + SYMBOL slave: createFullFatJoin must override
        // both the output metadata AND slaveTypes to the master's type.
        // Without the slaveTypes override the no-match null record holds
        // a SymbolConstant.NULL slot whose getVarcharSize throws.
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                executeWithRewriteTimestamp(
                        "CREATE TABLE master_vch (v VARCHAR, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        leftTableTimestampType.getTypeName()
                );
                executeWithRewriteTimestamp(
                        "CREATE TABLE slave_sym (sym SYMBOL, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        rightTableTimestampType.getTypeName()
                );
                execute(compiler, """
                        INSERT INTO master_vch VALUES
                            ('A', '2024-01-01T10:00:00.000000Z'),
                            ('B', '2024-01-01T10:01:00.000000Z'),
                            ('C', '2024-01-01T10:02:00.000000Z'),
                            (NULL, '2024-01-01T10:03:00.000000Z')
                        """);
                execute(compiler, """
                        INSERT INTO slave_sym VALUES
                            ('A', 1.0, '2024-01-01T09:00:00.000000Z'),
                            ('B', 2.0, '2024-01-01T09:30:00.000000Z'),
                            (NULL, 9.0, '2024-01-01T09:45:00.000000Z')
                        """);

                final String expected = """
                        v\tsym\tprice
                        A\tA\t1.0
                        B\tB\t2.0
                        C\t\tnull
                        \t\t9.0
                        """;
                assertQuery("SELECT m.v, s.sym, s.price FROM master_vch m ASOF JOIN slave_sym s ON m.v = s.sym")
                        .withCompiler(compiler)
                        .withContext(sqlExecutionContext)
                        .noRandomAccess()
                        .expectSize()
                        .noLeakCheck()
                        .returns(expected);
                assertQuery("SELECT m.v, s.sym, s.price FROM master_vch m LT JOIN slave_sym s ON m.v = s.sym")
                        .withCompiler(compiler)
                        .withContext(sqlExecutionContext)
                        .noRandomAccess()
                        .expectSize()
                        .noLeakCheck()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testAsOfJoinHighCardinalityKeysAndTolerance() throws Exception {
        // this tests set low threshold for evacuation of full fat ASOF join map
        // and compares that Fast and FullFat results are the same

        setProperty(PropertyKey.CAIRO_SQL_ASOF_JOIN_EVACUATION_THRESHOLD, "10");
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE master (vch VARCHAR, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE slave (vch VARCHAR, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", rightTableTimestampType.getTypeName());

            execute("""
                    INSERT INTO master SELECT
                    rnd_int()::varchar as vch,
                    (timestamp_sequence(0, 1000000) + x * 1000000)::timestamp as ts
                    FROM long_sequence(1_000)
                    """
            );

            execute("""
                    INSERT INTO slave SELECT
                    rnd_int()::varchar as vch,
                    (timestamp_sequence(0, 1000000) + x * 1000000)::timestamp as ts
                    FROM long_sequence(1_000)
                    """
            );

            String query = "SELECT * FROM master ASOF JOIN slave y ON(vch) TOLERANCE 1s";
            printSql("EXPLAIN " + query, true);
            if (isBatchEngine()) {
                // BATCH uses Asof Join Frame Lookup in both full-fat and non-full-fat modes.
                TestUtils.assertContains(sink, "Asof Join Frame Lookup");
                TestUtils.assertContains(sink, "tolerance: 1s");
            } else {
                TestUtils.assertNotContains(sink, "AsOf Join Fast");
            }
            printSql(query, true);
            String fullFatResult = sink.toString();

            printSql("EXPLAIN " + query, false);
            if (isBatchEngine()) {
                // BATCH uses Asof Join Frame Lookup rather than LEGACY AsOf Join Fast.
                TestUtils.assertContains(sink, "Asof Join Frame Lookup");
                TestUtils.assertContains(sink, "tolerance: 1s");
            } else {
                TestUtils.assertContains(sink, "AsOf Join Fast");
            }
            printSql(query, false);
            String lightResult = sink.toString();
            TestUtils.assertEquals(fullFatResult, lightResult);
        });
    }

    @Test
    public void testAsOfJoinIndexedSymbolBasic() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE trades (
                                symbol SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE quotes (
                                symbol SYMBOL INDEX,
                                bid DOUBLE,
                                ask DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("INSERT INTO trades VALUES ('AAPL', 150.0, '2024-01-01T10:00:00.000000Z')");
            execute("INSERT INTO trades VALUES ('GOOGL', 100.0, '2024-01-01T10:01:00.000000Z')");
            execute("INSERT INTO trades VALUES ('MSFT', 200.0, '2024-01-01T10:02:00.000000Z')");
            execute("INSERT INTO trades VALUES ('AAPL', 151.0, '2024-01-01T10:03:00.000000Z')");

            execute("INSERT INTO quotes VALUES ('AAPL', 149.5, 150.5, '2024-01-01T09:59:00.000000Z')");
            execute("INSERT INTO quotes VALUES ('GOOGL', 99.5, 100.5, '2024-01-01T10:00:30.000000Z')");
            execute("INSERT INTO quotes VALUES ('MSFT', 199.5, 200.5, '2024-01-01T10:01:30.000000Z')");
            execute("INSERT INTO quotes VALUES ('AAPL', 150.5, 151.5, '2024-01-01T10:02:30.000000Z')");

            String expected = """
                    symbol\tprice\tbid\task
                    AAPL\t150.0\t149.5\t150.5
                    GOOGL\t100.0\t99.5\t100.5
                    MSFT\t200.0\t199.5\t200.5
                    AAPL\t151.0\t150.5\t151.5
                    """;

            String queryBody = "t.symbol, t.price, q.bid, q.ask FROM trades t ASOF JOIN quotes q ON t.symbol = q.symbol";
            assertAlgoAndResult(queryBody, "", "Fast", expected);
            assertAlgoAndResult(queryBody, "asof_index(t q)", "Indexed", expected);
            assertAlgoAndResult(queryBody, "asof_memoized(t q)", "Memoized", expected);
            assertAlgoAndResult(queryBody, "asof_dense(t q)", "Dense Single Symbol", expected);
        });
    }

    @Test
    public void testAsOfJoinIndexedSymbolCrossFrameMatch() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE trades (
                                symbol SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE quotes (
                                symbol SYMBOL INDEX,
                                bid DOUBLE,
                                ask DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    rightTableTimestampType.getTypeName()
            );

            // Trade on day 2
            execute("INSERT INTO trades VALUES ('AAPL', 155.0, '2024-01-02T10:00:00.000000Z')");

            // Quote only on day 1 (should match as it's the latest before the trade)
            execute("INSERT INTO quotes VALUES ('AAPL', 149.5, 150.5, '2024-01-01T15:00:00.000000Z')");

            String expected = """
                    symbol\tprice\tbid\task
                    AAPL\t155.0\t149.5\t150.5
                    """;

            String queryBody = "t.symbol, t.price, q.bid, q.ask FROM trades t ASOF JOIN quotes q ON t.symbol = q.symbol";
            assertAlgoAndResult(queryBody, "", "Fast", expected);
            assertAlgoAndResult(queryBody, "asof_index(t q)", "Indexed", expected);
            assertAlgoAndResult(queryBody, "asof_memoized(t q)", "Memoized", expected);
            assertAlgoAndResult(queryBody, "asof_dense(t q)", "Dense", expected);
        });
    }

    @Test
    public void testAsOfJoinIndexedSymbolEmptyRightTable() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE trades (
                                symbol SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE quotes (
                                symbol SYMBOL INDEX,
                                bid DOUBLE,
                                ask DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("INSERT INTO trades VALUES ('AAPL', 150.0, '2024-01-01T10:00:00.000000Z')");
            execute("INSERT INTO trades VALUES ('GOOGL', 100.0, '2024-01-01T10:01:00.000000Z')");

            // No quotes - all joins should return nulls
            String expected = """
                    symbol\tprice\tbid\task
                    AAPL\t150.0\tnull\tnull
                    GOOGL\t100.0\tnull\tnull
                    """;

            String queryBody = "t.symbol, t.price, q.bid, q.ask FROM trades t ASOF JOIN quotes q ON t.symbol = q.symbol";
            assertAlgoAndResult(queryBody, "", "Fast", expected);
            assertAlgoAndResult(queryBody, "asof_index(t q)", "Indexed", expected);
            assertAlgoAndResult(queryBody, "asof_memoized(t q)", "Memoized", expected);
            assertAlgoAndResult(queryBody, "asof_dense(t q)", "Dense", expected);
        });
    }

    @Test
    public void testAsOfJoinIndexedSymbolFutureTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE trades (
                                symbol SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE quotes (
                                symbol SYMBOL INDEX,
                                bid DOUBLE,
                                ask DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("INSERT INTO trades VALUES ('AAPL', 150.0, '2024-01-01T10:00:00.000000Z')");

            // Quote timestamp is after trade - should not match
            execute("INSERT INTO quotes VALUES ('AAPL', 149.5, 150.5, '2024-01-01T10:01:00.000000Z')");

            String expected = """
                    symbol\tprice\tbid\task
                    AAPL\t150.0\tnull\tnull
                    """;

            String queryBody = "t.symbol, t.price, q.bid, q.ask FROM trades t ASOF JOIN quotes q ON t.symbol = q.symbol";
            assertAlgoAndResult(queryBody, "", "Fast", expected);
            assertAlgoAndResult(queryBody, "asof_index(t q)", "Indexed", expected);
            assertAlgoAndResult(queryBody, "asof_memoized(t q)", "Memoized", expected);
            assertAlgoAndResult(queryBody, "asof_dense(t q)", "Dense", expected);
        });
    }

    @Test
    public void testAsOfJoinIndexedSymbolMultipleFrames() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE trades (
                                symbol SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE quotes (
                                symbol SYMBOL INDEX,
                                bid DOUBLE,
                                ask DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    rightTableTimestampType.getTypeName()
            );

            // Insert trades spanning multiple days
            execute("INSERT INTO trades VALUES ('AAPL', 150.0, '2024-01-01T10:00:00.000000Z')");
            execute("INSERT INTO trades VALUES ('AAPL', 155.0, '2024-01-02T10:00:00.000000Z')");
            execute("INSERT INTO trades VALUES ('AAPL', 160.0, '2024-01-03T10:00:00.000000Z')");

            // Insert quotes in different partitions
            execute("INSERT INTO quotes VALUES ('AAPL', 149.5, 150.5, '2024-01-01T09:00:00.000000Z')");
            execute("INSERT INTO quotes VALUES ('AAPL', 154.5, 155.5, '2024-01-02T09:00:00.000000Z')");
            execute("INSERT INTO quotes VALUES ('AAPL', 159.5, 160.5, '2024-01-03T09:00:00.000000Z')");

            String expected = """
                    symbol\tprice\tbid\task
                    AAPL\t150.0\t149.5\t150.5
                    AAPL\t155.0\t154.5\t155.5
                    AAPL\t160.0\t159.5\t160.5
                    """;

            String queryBody = "t.symbol, t.price, q.bid, q.ask FROM trades t ASOF JOIN quotes q ON t.symbol = q.symbol";
            assertAlgoAndResult(queryBody, "", "Fast", expected);
            assertAlgoAndResult(queryBody, "asof_index(t q)", "Indexed", expected);
            assertAlgoAndResult(queryBody, "asof_memoized(t q)", "Memoized", expected);
            assertAlgoAndResult(queryBody, "asof_dense(t q)", "Dense", expected);
        });
    }

    @Test
    public void testAsOfJoinIndexedSymbolMultipleSymbols() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE trades (
                                symbol SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE quotes (
                                symbol SYMBOL INDEX,
                                bid DOUBLE,
                                ask DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    rightTableTimestampType.getTypeName()
            );

            // Mixed trades for multiple symbols
            execute("INSERT INTO trades VALUES ('AAPL', 150.0, '2024-01-01T10:00:00.000000Z')");
            execute("INSERT INTO trades VALUES ('GOOGL', 100.0, '2024-01-01T10:00:30.000000Z')");
            execute("INSERT INTO trades VALUES ('MSFT', 200.0, '2024-01-01T10:01:00.000000Z')");
            execute("INSERT INTO trades VALUES ('AAPL', 151.0, '2024-01-01T10:02:00.000000Z')");
            execute("INSERT INTO trades VALUES ('GOOGL', 101.0, '2024-01-01T10:03:00.000000Z')");

            // Quotes for all symbols at various times
            execute("INSERT INTO quotes VALUES ('AAPL', 149.0, 150.0, '2024-01-01T09:30:00.000000Z')");
            execute("INSERT INTO quotes VALUES ('GOOGL', 99.0, 100.0, '2024-01-01T09:45:00.000000Z')");
            execute("INSERT INTO quotes VALUES ('MSFT', 199.0, 200.0, '2024-01-01T09:50:00.000000Z')");
            execute("INSERT INTO quotes VALUES ('AAPL', 150.5, 151.5, '2024-01-01T10:01:30.000000Z')");
            execute("INSERT INTO quotes VALUES ('GOOGL', 100.5, 101.5, '2024-01-01T10:02:30.000000Z')");

            String expected = """
                    symbol\tprice\tbid\task
                    AAPL\t150.0\t149.0\t150.0
                    GOOGL\t100.0\t99.0\t100.0
                    MSFT\t200.0\t199.0\t200.0
                    AAPL\t151.0\t150.5\t151.5
                    GOOGL\t101.0\t100.5\t101.5
                    """;

            String queryBody = "t.symbol, t.price, q.bid, q.ask FROM trades t ASOF JOIN quotes q ON t.symbol = q.symbol";
            assertAlgoAndResult(queryBody, "", "Fast", expected);
            assertAlgoAndResult(queryBody, "asof_index(t q)", "Indexed", expected);
            assertAlgoAndResult(queryBody, "asof_memoized(t q)", "Memoized", expected);
            assertAlgoAndResult(queryBody, "asof_dense(t q)", "Dense", expected);
        });
    }

    @Test
    public void testAsOfJoinIndexedSymbolNoMatch() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE trades (
                                symbol SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE quotes (
                                symbol SYMBOL INDEX,
                                bid DOUBLE,
                                ask DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("INSERT INTO trades VALUES ('AAPL', 150.0, '2024-01-01T10:00:00.000000Z')");
            execute("INSERT INTO trades VALUES ('TSLA', 250.0, '2024-01-01T10:01:00.000000Z')"); // No matching symbol in quotes

            execute("INSERT INTO quotes VALUES ('AAPL', 149.5, 150.5, '2024-01-01T09:59:00.000000Z')");
            execute("INSERT INTO quotes VALUES ('GOOGL', 99.5, 100.5, '2024-01-01T10:00:30.000000Z')");

            String expected = """
                    symbol\tprice\tbid\task
                    AAPL\t150.0\t149.5\t150.5
                    TSLA\t250.0\tnull\tnull
                    """;

            String queryBody = "t.symbol, t.price, q.bid, q.ask FROM trades t ASOF JOIN quotes q ON t.symbol = q.symbol";
            assertAlgoAndResult(queryBody, "", "Fast", expected);
            assertAlgoAndResult(queryBody, "asof_index(t q)", "Indexed", expected);
            assertAlgoAndResult(queryBody, "asof_memoized(t q)", "Memoized", expected);
            assertAlgoAndResult(queryBody, "asof_dense(t q)", "Dense", expected);
        });
    }

    @Test
    public void testAsOfJoinIndexedSymbolTolerance() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE trades (
                                symbol SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE quotes (
                                symbol SYMBOL INDEX,
                                bid DOUBLE,
                                ask DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    rightTableTimestampType.getTypeName()
            );

            // Trades at 10:00 and 10:05
            execute("INSERT INTO trades VALUES ('AAPL', 150.0, '2024-01-01T10:00:00.000000Z')");
            execute("INSERT INTO trades VALUES ('AAPL', 152.0, '2024-01-01T10:05:00.000000Z')");

            // Quotes: one old (09:50) and one recent (10:04:50)
            execute("INSERT INTO quotes VALUES ('AAPL', 149.5, 150.5, '2024-01-01T09:50:00.000000Z')");
            execute("INSERT INTO quotes VALUES ('AAPL', 151.5, 152.5, '2024-01-01T10:04:50.000000Z')");

            // With 1-minute tolerance: first trade should have no match (quote is 10 mins old)
            String expected1 = """
                    symbol\tprice\tbid\task
                    AAPL\t150.0\tnull\tnull
                    AAPL\t152.0\t151.5\t152.5
                    """;

            String queryBody1 = "t.symbol, t.price, q.bid, q.ask FROM trades t " +
                    "ASOF JOIN quotes q ON t.symbol = q.symbol " +
                    "TOLERANCE 1m";

            assertAlgoAndResult(queryBody1, "", "Fast", expected1);
            assertAlgoAndResult(queryBody1, "asof_index(t q)", "Indexed", expected1);
            assertAlgoAndResult(queryBody1, "asof_memoized(t q)", "Memoized", expected1);
            assertAlgoAndResult(queryBody1, "asof_dense(t q)", "Dense", expected1);

            // With 15-minute tolerance: both trades should match
            String expected2 = """
                    symbol\tprice\tbid\task
                    AAPL\t150.0\t149.5\t150.5
                    AAPL\t152.0\t151.5\t152.5
                    """;

            String queryBody2 = "t.symbol, t.price, q.bid, q.ask FROM trades t " +
                    "ASOF JOIN quotes q ON t.symbol = q.symbol " +
                    "TOLERANCE 15m";
            assertAlgoAndResult(queryBody2, "", "Fast", expected2);
            assertAlgoAndResult(queryBody2, "asof_index(t q)", "Indexed", expected2);
            assertAlgoAndResult(queryBody2, "asof_memoized(t q)", "Memoized", expected2);
            assertAlgoAndResult(queryBody2, "asof_dense(t q)", "Dense", expected2);

            String queryBody3 = "t.symbol, t.price, q.bid, q.ask FROM trades t " +
                    "ASOF JOIN quotes q ON t.symbol = q.symbol " +
                    "TOLERANCE 1_500s";
            assertAlgoAndResult(queryBody3, "", "Fast", expected2);
        });
    }

    @Test
    public void testAsOfJoinIndexedSymbolWithBetween() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE trades (
                                symbol SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE quotes (
                                symbol SYMBOL INDEX,
                                bid DOUBLE,
                                ask DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY""",
                    rightTableTimestampType.getTypeName()
            );

            // Trades over several days
            execute("INSERT INTO trades VALUES ('AAPL', 150.0, '2024-01-01T10:00:00.000000Z')");
            execute("INSERT INTO trades VALUES ('AAPL', 155.0, '2024-01-02T10:00:00.000000Z')");
            execute("INSERT INTO trades VALUES ('AAPL', 160.0, '2024-01-03T10:00:00.000000Z')");

            // Quotes over several days
            execute("INSERT INTO quotes VALUES ('AAPL', 149.5, 150.5, '2024-01-01T09:00:00.000000Z')");
            execute("INSERT INTO quotes VALUES ('AAPL', 154.5, 155.5, '2024-01-02T09:00:00.000000Z')");
            execute("INSERT INTO quotes VALUES ('AAPL', 159.5, 160.5, '2024-01-03T09:00:00.000000Z')");

            // Use BETWEEN to limit time range
            String expected = """
                    symbol\tprice\tbid\task
                    AAPL\t155.0\t154.5\t155.5
                    """;

            String queryBody = "t.symbol, t.price, q.bid, q.ask FROM trades t " +
                    "ASOF JOIN (SELECT * FROM quotes WHERE ts BETWEEN '2024-01-02T00:00:00.000000Z' AND '2024-01-02T23:59:59.999999Z') q " +
                    "ON t.symbol = q.symbol " +
                    "WHERE t.ts BETWEEN '2024-01-02T00:00:00.000000Z' AND '2024-01-02T23:59:59.999999Z'";

            assertAlgoAndResult(queryBody, "", "Fast", expected);
            assertAlgoAndResult(queryBody, "asof_index(t q)", "Indexed", expected);
            assertAlgoAndResult(queryBody, "asof_memoized(t q)", "Memoized", expected);
            assertAlgoAndResult(queryBody, "asof_dense(t q)", "Dense", expected);
        });
    }

    @Test
    public void testAsOfJoinInnerOnEqualityReadsCrossJoinedTable() throws Exception {
        // The INNER ON conjunct td.k = f1.a1 reads the ASOF slave and a table CROSS-joined
        // before it. The CROSS-joined table runs after the ASOF join, so the filter must sit above both.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE ta (ts #TIMESTAMP, x INT, k INT) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO ta VALUES
                        ('2024-01-01T00:00:02.000000Z', 10, 1),
                        ('2024-01-01T00:00:04.000000Z', 20, 2),
                        ('2024-01-01T00:00:06.000000Z', 30, 3)
                    """);
            executeWithRewriteTimestamp("CREATE TABLE td (ts #TIMESTAMP, k INT, v SYMBOL) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO td VALUES
                        ('2024-01-01T00:00:01.000000Z', 1, 'a'),
                        ('2024-01-01T00:00:03.000000Z', 2, 'b'),
                        ('2024-01-01T00:00:05.000000Z', 1, 'c')
                    """);
            execute("CREATE TABLE f1 (a1 INT, b1 INT)");
            execute("INSERT INTO f1 VALUES (1, 2), (3, 1), (2, 2)");
            execute("CREATE TABLE f2 (a2 INT, b2 INT)");
            execute("INSERT INTO f2 VALUES (1, 1), (2, 3), (4, 2)");

            assertQuery("""
                    SELECT ta.x, f1.a1, td.v, f2.a2
                    FROM ta
                    CROSS JOIN f1
                    ASOF JOIN td ON (k)
                    JOIN f2 ON f2.a2 = ta.k AND td.k = f1.a1
                    ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .returns("""
                            x\ta1\tv\ta2
                            10\t1\ta\t1
                            20\t2\tb\t2
                            """);
        });
    }

    @Test
    public void testAsOfJoinInnerOnForwardReferenceToAsOfSlave() throws Exception {
        // The INNER ON conjunct t2.k = t1.k reads t1, which the query joins later with ASOF.
        // An INNER ON conjunct holds for every row it keeps wherever the join evaluates it, so the join does
        // after the ASOF join: t0 1 and t0 2 match t1 rows of their own k, and t0 3 none, whose t1.k is NULL.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t0 (ts #TIMESTAMP, k INT, v0 INT) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO t0 VALUES
                        ('2024-01-01T00:00:02.000000Z', 1, 10),
                        ('2024-01-01T00:00:04.000000Z', 2, 20),
                        ('2024-01-01T00:00:06.000000Z', 3, 30)
                    """);
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, k INT, v1 INT) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO t1 VALUES
                        ('2024-01-01T00:00:01.000000Z', 1, 100),
                        ('2024-01-01T00:00:03.000000Z', 2, 200),
                        ('2024-01-01T00:00:05.000000Z', 1, 101)
                    """);
            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, k INT, v2 INT) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO t2 VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, 1000),
                        ('2024-01-01T00:00:03.000000Z', 2, 2000)
                    """);
            final String expected = """
                    k\tv0\tv1\tv2
                    1\t10\t100\t1000
                    2\t20\t200\t2000
                    """;
            assertQuery("SELECT t0.k, v0, v1, v2 FROM t0 JOIN t2 ON t2.k = t1.k ASOF JOIN t1 ON (k)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(expected);
            assertQuery("SELECT t0.k, v0, v1, v2 FROM t0 CROSS JOIN t2 ASOF JOIN t1 ON t0.k = t1.k WHERE t2.k = t1.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(expected);
        });
    }

    @Test
    public void testAsOfJoinKeyedMultipleSlavePartitions() throws Exception {
        // Tests seekEstimate with keyed ASOF and multiple slave partitions.
        // Trades start from day 3, forcing seekEstimate to skip slave's day 1-2 partitions.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE trades (ts #TIMESTAMP, sym SYMBOL, qty LONG) timestamp(ts) PARTITION BY DAY
                            """,
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE prices (ts #TIMESTAMP, sym SYMBOL, price DOUBLE) timestamp(ts) PARTITION BY DAY
                            """,
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO trades VALUES
                                ('2024-01-03T12:00:00.000000Z', 'A', 10),
                                ('2024-01-03T18:00:00.000000Z', 'B', 20),
                                ('2024-01-03T23:00:00.000000Z', 'C', 30)
                            """
            );

            execute(
                    """
                            INSERT INTO prices VALUES
                                ('2024-01-01T06:00:00.000000Z', 'A', 100.0),
                                ('2024-01-02T06:00:00.000000Z', 'B', 200.0),
                                ('2024-01-03T06:00:00.000000Z', 'C', 300.0)
                            """
            );

            // Each trade matches the latest price <= its timestamp with matching key.
            // Trade A (day3 12:00) → price 100.0 (day1 06:00, sym A)
            // Trade B (day3 18:00) → price 200.0 (day2 06:00, sym B)
            // Trade C (day3 23:00) → price 300.0 (day3 06:00, sym C)
            assertQuery("SELECT t.sym, t.qty, p.price FROM trades t ASOF JOIN prices p ON (t.sym = p.sym)")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            sym\tqty\tprice
                            A\t10\t100.0
                            B\t20\t200.0
                            C\t30\t300.0
                            """);
        });
    }

    @Test
    public void testAsOfJoinKeySinkEnforcesBudget() throws Exception {
        // The keyed ASOF join serializes each join key into a SingleRecordSink sized from the
        // hash-join value budget. This test covers that the sink enforces that budget and that the
        // failure surfaces at position 0 carrying the configured limit. It deliberately does not
        // claim to cover the owner-name plumbing: the ASOF factories pass "ASOF join", which is
        // exactly the literal the message used to hard-code, so the assertion below cannot tell a
        // threaded owner name from the old hard-coded one.
        node1.setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 8);
        node1.setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 1);

        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE master AS (
                      SELECT rnd_str(20, 20, 0) AS k, x AS v, (x * 1_000_000L)::TIMESTAMP AS ts
                      FROM long_sequence(50)
                    ) TIMESTAMP(ts)""");
            execute("""
                    CREATE TABLE slave AS (
                      SELECT rnd_str(20, 20, 0) AS k, x AS v, (x * 1_000_000L)::TIMESTAMP AS ts
                      FROM long_sequence(50)
                    ) TIMESTAMP(ts)""");

            // A 20-char STRING key needs 44 bytes, well past the 8-byte budget.
            final String query = "SELECT m.k, m.v, s.v FROM master m ASOF JOIN slave s ON (k)";
            if (!isBatchEngine()) {
                assertExceptionNoLeakCheck(
                        query,
                        0,
                        "limit of 8 memory exceeded in ASOF join (raise cairo.sql.hash.join.value.page.size or cairo.sql.hash.join.value.max.pages)"
                );
            } else {
                // Legacy HASH_JOIN_VALUE_MAX_PAGES caps the Java SingleRecordSink; on the batch
                // engine, CAIRO_QUERY_MEMORY_LIMIT_BYTES enforces the per-query memory budget.
                assertBatchMemoryLimit(query, 1024);
            }
        });
    }

    @Test
    public void testAsOfJoinLinearSearchHint() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table orders as (\n" +
                            "  select \n" +
                            "    concat('sym_', rnd_int(0, 10, 0))::symbol as order_symbol,\n" +
                            "    rnd_double() price,\n" +
                            "    rnd_double() volume,\n" +
                            "    ('2025'::timestamp + x * 200_000_000L + rnd_int(0, 10_000, 0))::" + leftTableTimestampType.getTypeName() + " as ts,\n" +
                            "  from long_sequence(5)\n" +
                            ") timestamp(ts) partition by day;\n",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp("create table market_data as (\n" +
                            "  select \n" +
                            "    concat('sym_', rnd_int(0, 10, 0))::symbol as market_data_symbol,\n" +
                            "    rnd_double() bid,\n" +
                            "    rnd_double() ask,\n" +
                            "    ('2025'::timestamp + x * 100_000L + rnd_int(0, 10_000, 0))::" + rightTableTimestampType.getTypeName() + " as ts,\n" +
                            "  from long_sequence(10_000)\n" +
                            ") timestamp(ts) partition by day;",
                    rightTableTimestampType.getTypeName()
            );

            String queryBody = """
                    * from (
                      select orders.ts, bid, md.market_data_symbol, orders.order_symbol, md.md_ts as order_ts, price from oRdERS
                      asof join (
                        select ts as md_ts, market_Data_symbol, bid from market_data
                        where market_data_symbol = 'sym_1'\s
                      ) MD \s
                      where orders.ts > '2025-01-01T00:00:00.000000000Z'\s
                      and bid > price
                    );""";
            String queryWithoutHint = "select " + queryBody;
            String queryWithLinearHint = "select /*+ asof_linear(orders md) */ " + queryBody;

            if (!isBatchEngine()) {
                // plan with the linear search hint should NOT use the FAST ASOF
                assertQuery("EXPLAIN " + queryWithLinearHint)
                        .noRandomAccess()
                        .expectSize()
                        .noLeakCheck()
                        .returns("QUERY PLAN\n" +
                                "SelectedRecord\n" +
                                "    Filter filter: oRdERS.price<MD.bid\n" +
                                "        AsOf Join\n" +
                                "            PageFrame\n" +
                                "                Row forward scan\n" +
                                "                Interval forward scan on: orders\n" +
                                (leftTableTimestampType == TestTimestampType.MICRO ?
                                        "                  intervals: [(\"2025-01-01T00:00:00.000001Z\",\"MAX\")]\n" :
                                        "                  intervals: [(\"2025-01-01T00:00:00.000000001Z\",\"MAX\")]\n") +
                                "            SelectedRecord\n" +
                                "                Async " + (JitUtil.isJitSupported() ? "JIT " : "") + "Filter workers: 1\n" +
                                "                  filter: market_data_symbol='sym_1'\n" +
                                "                    PageFrame\n" +
                                "                        Row forward scan\n" +
                                "                        Frame forward scan on: market_data\n");

                String expectedPlan = "QUERY PLAN\n" +
                        "SelectedRecord\n" +
                        "    Filter filter: oRdERS.price<MD.bid\n" +
                        "        Filtered AsOf Join Fast\n" +
                        "          filter: market_data_symbol='sym_1'\n" +
                        "            PageFrame\n" +
                        "                Row forward scan\n" +
                        "                Interval forward scan on: orders\n" +
                        (leftTableTimestampType == TestTimestampType.MICRO ?
                                "                  intervals: [(\"2025-01-01T00:00:00.000001Z\",\"MAX\")]\n" :
                                "                  intervals: [(\"2025-01-01T00:00:00.000000001Z\",\"MAX\")]\n") +
                        "            PageFrame\n" +
                        "                Row forward scan\n" +
                        "                Frame forward scan on: market_data\n";
                // query without Linear hint should use the fast asof join
                assertQuery("EXPLAIN " + queryWithoutHint)
                        .noRandomAccess()
                        .expectSize()
                        .noLeakCheck()
                        .returns(expectedPlan);
            } else {
                // Batch engine ignores legacy asof_linear hints and uses Asof Join Frame Lookup with pushed slave filter.
                assertQuery(queryWithLinearHint)
                        .noLeakCheck()
                        .assertsPlanContaining("Asof Join Frame Lookup", "Interval Scan", "filter: market_data_symbol = 'sym_1'");
                assertQuery(queryWithoutHint)
                        .noLeakCheck()
                        .assertsPlanContaining("Asof Join Frame Lookup", "Interval Scan", "filter: market_data_symbol = 'sym_1'");
            }

            // both queries must return the same result
            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());

            String expectedResult = String.format("""
                    ts\tbid\tmarket_data_symbol\torder_symbol\torder_ts\tprice
                    2025-01-01T00:03:20.003570%1$s\t0.18646912884414946\tsym_1\tsym_4\t2025-01-01T00:03:19.407091%2$s\t0.08486964232560668
                    2025-01-01T00:06:40.006304%1$s\t0.9130994629783138\tsym_1\tsym_2\t2025-01-01T00:06:37.303610%2$s\t0.8423410920883345
                    2025-01-01T00:13:20.002056%1$s\t0.24872951622414008\tsym_1\tsym_4\t2025-01-01T00:13:19.909382%2$s\t0.0367581207471136
                    2025-01-01T00:16:40.009947%1$s\t0.5071618579762882\tsym_1\tsym_6\t2025-01-01T00:16:39.800653%2$s\t0.3100545983862456
                    """, leftSuffix, rightSuffix);

            assertQuery(queryWithLinearHint)
                    .timestamp("ts")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expectedResult);
            assertQuery(queryWithoutHint)
                    .timestamp("ts")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expectedResult);
        });
    }

    @Test
    public void testAsOfJoinLinearStringAndVarcharToSymbol() throws Exception {
        // Regression: AsOf Light path called SymbolJoinKeyMapping.of(RecordCursor)
        // which the String/Varchar -> Symbol mappings did not implement, throwing
        // UnsupportedOperationException. asof_linear forces the Light path.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master_str (
                                s STRING,
                                v VARCHAR,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave_sym (
                                sym SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master_str VALUES
                        ('A', 'A', '2024-01-01T10:00:00.000000Z'),
                        ('B', 'B', '2024-01-01T10:01:00.000000Z'),
                        ('C', 'C', '2024-01-01T10:02:00.000000Z'),
                        (NULL, NULL, '2024-01-01T10:03:00.000000Z')
                    """);
            execute("""
                    INSERT INTO slave_sym VALUES
                        ('A', 1.0, '2024-01-01T09:00:00.000000Z'),
                        ('B', 2.0, '2024-01-01T09:30:00.000000Z'),
                        (NULL, 9.0, '2024-01-01T09:45:00.000000Z')
                    """);

            // STRING (master) = SYMBOL (slave) on the Light path
            assertQuery("SELECT /*+ asof_linear(m s) */ m.s, s.sym, s.price "
                    + "FROM master_str m ASOF JOIN slave_sym s ON m.s = s.sym")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            s\tsym\tprice
                            A\tA\t1.0
                            B\tB\t2.0
                            C\t\tnull
                            \t\t9.0
                            """);

            // VARCHAR (master) = SYMBOL (slave) on the Light path
            assertQuery("SELECT /*+ asof_linear(m s) */ m.v, s.sym, s.price "
                    + "FROM master_str m ASOF JOIN slave_sym s ON m.v = s.sym")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            v\tsym\tprice
                            A\tA\t1.0
                            B\tB\t2.0
                            C\t\tnull
                            \t\t9.0
                            """);
        });
    }

    @Test
    public void testAsOfJoinMapsSeveralVarcharKeysOntoSlaveSymbols() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE vk_master (
                                v1 VARCHAR,
                                v2 VARCHAR,
                                x INT,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE vk_slave (
                                s1 SYMBOL,
                                s2 SYMBOL,
                                k INT,
                                y INT,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO vk_master VALUES
                        ('a', 'x', 1, '2024-01-01T00:00:02.000000Z'),
                        ('a', 'y', 2, '2024-01-01T00:00:03.000000Z'),
                        ('b', 'x', 3, '2024-01-01T00:00:04.000000Z'),
                        ('c', 'x', 4, '2024-01-01T00:00:05.000000Z'),
                        ('a', 'z', 5, '2024-01-01T00:00:06.000000Z'),
                        (NULL, 'x', 6, '2024-01-01T00:00:07.000000Z')
                    """);
            execute("""
                    INSERT INTO vk_slave VALUES
                        ('a', 'x', 1, 10, '2024-01-01T00:00:01.000000Z'),
                        ('a', 'y', 2, 20, '2024-01-01T00:00:01.000000Z'),
                        ('b', 'y', 3, 30, '2024-01-01T00:00:01.000000Z'),
                        (NULL, 'x', 6, 60, '2024-01-01T00:00:01.000000Z')
                    """);
            assertQuery("SELECT m.x, s.y FROM vk_master m ASOF JOIN vk_slave s ON (m.v1 = s.s1 AND m.v2 = s.s2)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("AsOf Join Fast")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.v1 = s.s1 AND m.v2 = s.s2")
                    .returns("""
                            x\ty
                            1\t10
                            2\t20
                            3\tnull
                            4\tnull
                            5\tnull
                            6\t60
                            """);
            assertQuery("SELECT m.x, s.y FROM vk_master m ASOF JOIN vk_slave s ON (m.x = s.k AND m.v1 = s.s1)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("AsOf Join Fast")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.x = s.k AND m.v1 = s.s1")
                    .returns("""
                            x\ty
                            1\t10
                            2\t20
                            3\t30
                            4\tnull
                            5\tnull
                            6\t60
                            """);
        });
    }

    @Test
    public void testAsOfJoinMasterKeyOnTwoSlaveColumnsFiltersSlave() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (a SYMBOL, c SYMBOL, cv VARCHAR, d1 DOUBLE, d2 DOUBLE, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                        ('X', 'X', 'X', 1.0, 1.0, 1.0, '2024-01-01T00:00:01Z'),
                        ('X', 'Y', 'Y', 1.0, 2.0, 2.0, '2024-01-01T00:00:02Z'),
                        (NULL, NULL, NULL, NULL, NULL, 3.0, '2024-01-01T00:00:03Z'),
                        ('Y', 'Y', 'Y', 0.0, -0.0, 4.0, '2024-01-01T00:00:04Z'),
                        ('Y', NULL, NULL, 2.0, NULL, 5.0, '2024-01-01T00:00:05Z'),
                        (NULL, 'Y', 'Y', NULL, 2.0, 6.0, '2024-01-01T00:00:06Z')
                    """);
            execute("CREATE TABLE m (mx SYMBOL, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                        ('X', 1.0, '2024-01-01T00:00:02Z'),
                        (NULL, NULL, '2024-01-01T00:00:04Z'),
                        ('Y', 0.0, '2024-01-01T00:00:06Z'),
                        ('Z', 3.0, '2024-01-01T00:00:06Z')
                    """);
            final String expected = """
                    ts\tsts\tv
                    2024-01-01T00:00:02.000000Z\t2024-01-01T00:00:01.000000Z\t1.0
                    2024-01-01T00:00:04.000000Z\t2024-01-01T00:00:03.000000Z\t3.0
                    2024-01-01T00:00:06.000000Z\t2024-01-01T00:00:04.000000Z\t4.0
                    2024-01-01T00:00:06.000000Z\t\tnull
                    """;
            final String asOf = "SELECT m.ts, s.ts sts, s.v FROM m ASOF JOIN s ON s.a = m.mx AND s.c = m.mx";
            final String lt = "SELECT m.ts, s.ts sts, s.v FROM m LT JOIN s ON s.a = m.mx AND s.c = m.mx";
            assertQuery(asOf)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Filtered AsOf Join Fast", "filter: c=a", "symbolKeyJoin: true")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.mx = s.a", "filter: s.c = s.a")
                    .returns(expected);
            assertQuery(lt)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Lt Join Light", "condition: s.a=m.mx", "symbolKeyJoin: true", "filter: c=a")
                    .withBatchPlanContaining("Lt Join Frame Lookup", "condition: m.mx = s.a", "filter: s.c = s.a")
                    .returns(expected);
            assertQuery(asOf)
                    .noLeakCheck()
                    .fullFatJoins()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery(lt)
                    .noLeakCheck()
                    .fullFatJoins()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT m.ts, s.ts sts, s.v FROM m ASOF JOIN s ON s.a = m.mx AND s.cv = m.mx")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Filtered AsOf Join Fast", "filter: a=cv", "symbolKeyJoin: true")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.mx = s.a", "filter: s.cv = s.a")
                    .returns(expected);
            // On LEGACY, join keys compare raw bits so 0.0 and -0.0 differ; on BATCH, join keys canonicalize -0.0 to
            // +0.0 and all NaN bit patterns to canonical NaN, without the epsilon tolerance of =.
            assertQuery("SELECT m.ts, s.ts sts, s.v FROM m ASOF JOIN s ON s.d1 = m.d AND s.d2 = m.d")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Filtered AsOf Join Fast", "filter: __double_key_eq(d2,d1)")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.d = s.d1", "filter: __canonical_double_key_eq(s.d2, s.d1)")
                    .returns(isBatchEngine()
                            ? """
                            ts\tsts\tv
                            2024-01-01T00:00:02.000000Z\t2024-01-01T00:00:01.000000Z\t1.0
                            2024-01-01T00:00:04.000000Z\t2024-01-01T00:00:03.000000Z\t3.0
                            2024-01-01T00:00:06.000000Z\t2024-01-01T00:00:04.000000Z\t4.0
                            2024-01-01T00:00:06.000000Z\t\tnull
                            """
                            : """
                            ts\tsts\tv
                            2024-01-01T00:00:02.000000Z\t2024-01-01T00:00:01.000000Z\t1.0
                            2024-01-01T00:00:04.000000Z\t2024-01-01T00:00:03.000000Z\t3.0
                            2024-01-01T00:00:06.000000Z\t\tnull
                            2024-01-01T00:00:06.000000Z\t\tnull
                            """);
        });
    }

    @Test
    public void testAsOfJoinMasterKeyOnTwoSlaveColumnsOfMixedTypes() throws Exception {
        // An ASOF or LT join that pairs one master column with a slave column of its type and one of another type keys
        // on the first pair and filters the slave on the equality of the two slave columns, in either order. A slave
        // column paired with master columns of two types still fails: the join has no ON residual to evaluate it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (x INT, l LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                        (1, 1, '2024-01-01T00:00:02Z'),
                        (2, 5, '2024-01-01T00:00:04Z'),
                        (3, 3, '2024-01-01T00:00:06Z'),
                        (NULL, NULL, '2024-01-01T00:00:08Z')
                    """);
            execute("CREATE TABLE s (x INT, l LONG, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                        (1, 1, 1.0, '2024-01-01T00:00:01Z'),
                        (2, 2, 2.0, '2024-01-01T00:00:03Z'),
                        (3, 7, 3.0, '2024-01-01T00:00:05Z'),
                        (NULL, NULL, 4.0, '2024-01-01T00:00:07Z')
                    """);
            final String expected = """
                    ts\tsts\tv
                    2024-01-01T00:00:02.000000Z\t2024-01-01T00:00:01.000000Z\t1.0
                    2024-01-01T00:00:04.000000Z\t2024-01-01T00:00:03.000000Z\t2.0
                    2024-01-01T00:00:06.000000Z\t\tnull
                    2024-01-01T00:00:08.000000Z\t2024-01-01T00:00:07.000000Z\t4.0
                    """;
            final String[] conditions = {"s.l = m.x AND s.x = m.x", "s.x = m.x AND s.l = m.x"};
            for (String condition : conditions) {
                final String asOf = "SELECT m.ts, s.ts sts, s.v FROM m ASOF JOIN s ON " + condition;
                final String lt = "SELECT m.ts, s.ts sts, s.v FROM m LT JOIN s ON " + condition;
                assertQuery(asOf)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Filtered AsOf Join Fast", "filter: l=x")
                        .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.x = s.x", "filter: s.l = s.x")
                        .returns(expected);
                assertQuery(lt)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Lt Join Light", "condition: s.x=m.x", "filter: l=x")
                        .withBatchPlanContaining("Lt Join Frame Lookup", "condition: m.x = s.x", "filter: s.l = s.x")
                        .returns(expected);
                assertQuery(asOf)
                        .noLeakCheck()
                        .fullFatJoins()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
            final String mirrored = "SELECT m.ts, s.v FROM m ASOF JOIN s ON s.x = m.x AND s.x = m.l";
            assertQuery(mirrored).noLeakCheck().fails(mirrored.lastIndexOf("s.x"), "join column type mismatch");
        });
    }

    @Test
    public void testAsOfJoinNoAliasDuplication() throws Exception {
        assertMemoryLeak(() -> {
            // ASKS
            executeWithRewriteTimestamp(
                    "create table asks(ask int, ts #TIMESTAMP) timestamp(ts) partition by none",
                    leftTableTimestampType.getTypeName()
            );
            execute("insert into asks values(100, 0)");
            execute("insert into asks values(101, 2::timestamp);");
            execute("insert into asks values(102, 4::timestamp);");

            // BIDS
            executeWithRewriteTimestamp(
                    "create table bids(bid int, ts #TIMESTAMP) timestamp(ts) partition by none",
                    rightTableTimestampType.getTypeName()
            );
            execute("insert into bids values(101, 1::timestamp);");
            execute("insert into bids values(102, 3::timestamp);");
            execute("insert into bids values(103, 5::timestamp);");

            String query =
                    """
                            SELECT\s
                                b.timebid timebid,
                                a.timeask timeask,\s
                                b.b b,\s
                                a.a a
                            FROM (select b.bid b, b.ts timebid from bids b) b\s
                                ASOF JOIN
                            (select a.ask a, a.ts timeask from asks a) a
                            WHERE (b.timebid != a.timeask);""";

            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());
            String expected = String.format("""
                    timebid\ttimeask\tb\ta
                    1970-01-01T00:00:00.000001%2$s\t1970-01-01T00:00:00.000000%1$s\t101\t100
                    1970-01-01T00:00:00.000003%2$s\t1970-01-01T00:00:00.000002%1$s\t102\t101
                    1970-01-01T00:00:00.000005%2$s\t1970-01-01T00:00:00.000004%1$s\t103\t102
                    """, leftSuffix, rightSuffix);

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timebid")
                    .noRandomAccess()
                    .returns(expected);
        });
    }

    @Test
    public void testAsOfJoinNoKeyWithTopDownFilteredDateaddTimestampProjection() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("""
                            CREATE TABLE fx_trades (
                                timestamp #TIMESTAMP,
                                trade_id INT,
                                symbol SYMBOL
                            ) TIMESTAMP(timestamp) PARTITION BY DAY
                            """,
                    leftTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO fx_trades VALUES
                        ('2026-04-14T00:00:10.000000Z', 1, 'EURUSD'),
                        ('2026-04-14T00:01:10.000000Z', 2, 'EURUSD')
                    """);

            executeWithRewriteTimestamp("""
                            CREATE TABLE market_data (
                                timestamp #TIMESTAMP,
                                symbol SYMBOL,
                                best_bid DOUBLE,
                                best_ask DOUBLE
                            ) TIMESTAMP(timestamp) PARTITION BY DAY
                            """,
                    rightTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO market_data VALUES
                        ('2026-04-14T00:00:30.000000Z', 'EURUSD', 1.09, 1.11),
                        ('2026-04-14T00:01:30.000000Z', 'EURUSD', 1.19, 1.21)
                    """);

            assertQuery("""
                    WITH trades_yday AS (
                        SELECT timestamp, trade_id, symbol
                        FROM fx_trades
                        WHERE symbol = 'EURUSD'
                            AND timestamp >= '2026-04-14T00:00:00Z'
                            AND timestamp < '2026-04-15T00:00:00Z'
                        LIMIT 2
                    ),
                    market_data_p30 AS (
                        SELECT dateadd('s', -30, timestamp) AS timestamp, symbol, best_bid, best_ask
                        FROM market_data
                        WHERE symbol = 'EURUSD'
                    )
                    SELECT t.trade_id, t.timestamp, md.best_bid, md.best_ask
                    FROM trades_yday t
                    ASOF JOIN market_data_p30 md
                    """)
                    .timestamp("timestamp")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(replaceTimestampSuffix("""
                                    trade_id\ttimestamp\tbest_bid\tbest_ask
                                    1\t2026-04-14T00:00:10.000000Z\t1.09\t1.11
                                    2\t2026-04-14T00:01:10.000000Z\t1.19\t1.21
                                    """,
                            leftTableTimestampType.getTypeName()));
        });
    }

    @Test
    public void testAsOfJoinOnEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table t1 as (select x as id, cast(x as #TIMESTAMP) ts from long_sequence(5)) timestamp(ts) partition by day;", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("create table t2 (id long, ts  #TIMESTAMP) timestamp(ts) partition by day;", rightTableTimestampType.getTypeName());

            final String query = "SELECT * FROM t1 \n" +
                    "ASOF JOIN t2 ON id;";
            final String expected = """
                    id\tts\tid1\tts1
                    1\t1970-01-01T00:00:00.000001Z\tnull\t
                    2\t1970-01-01T00:00:00.000002Z\tnull\t
                    3\t1970-01-01T00:00:00.000003Z\tnull\t
                    4\t1970-01-01T00:00:00.000004Z\tnull\t
                    5\t1970-01-01T00:00:00.000005Z\tnull\t
                    """;
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix(expected, leftTableTimestampType.getTypeName()));
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingColumn() throws Exception {
        // Two ON keys that share a column (a.x = b.k AND a.k = b.k) imply a.x = a.k, but only
        // for rows that match. Pushing that implied equality into the master scan dropped
        // master rows that ASOF and LT joins must keep with a null slave side.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, x INT, k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO a VALUES (1, 1, 1, 10::TIMESTAMP), (2, 1, 2, 20::TIMESTAMP), (3, 3, 3, 30::TIMESTAMP)");
            execute("CREATE TABLE b (id INT, k INT, m INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO b VALUES (10, 1, 1, 1::TIMESTAMP), (20, 5, 6, 2::TIMESTAMP)");

            final String expected = """
                    id\tid1
                    1\t10
                    2\tnull
                    3\tnull
                    """;
            assertQuery("SELECT a.id, b.id FROM a ASOF JOIN b ON a.x = b.k AND a.k = b.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT a.id, b.id FROM a LT JOIN b ON a.x = b.k AND a.k = b.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            // The implied equality references only the slave, so it still filters the slave.
            assertQuery("SELECT a.id, b.id FROM a ASOF JOIN b ON a.k = b.k AND a.k = b.m")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Filtered AsOf Join Fast", "filter: m=k")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: a.k = b.k", "filter: b.m = b.k")
                    .returns(expected);
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingColumnMixedTimestampsCopierTypes() throws Exception {
        // the generated record copier and the loop-based one convert a TIMESTAMP key column alike; a join
        // key copier never needs chunks, so a forced chunked copier is a single-method one
        assertMemoryLeak(() -> {
            createMixedTimestampKeyTables();
            for (int copierType : new int[]{RecordSinkFactory.SINK_TYPE_SINGLE_METHOD, RecordSinkFactory.SINK_TYPE_LOOPING}) {
                setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, copierType);
                assertMixedTimestampKeyJoins("p", "t.n = p.a AND t.m = p.a", TS_KEY_SHARED_MICROS_ROWS, true);
                assertMixedTimestampKeyJoins("pn", "t.m = pn.a AND t.n = pn.a", TS_KEY_SHARED_NANOS_ROWS, true);
                assertMixedTimestampKeyJoins("p", "t.n = p.a", TS_KEY_MASTER_NANOS_ROWS, false);
                assertMixedTimestampKeyJoins("pn", "t.m = pn.a", TS_KEY_SLAVE_NANOS_ROWS, false);
            }
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingColumnMixedTimestampsKeepNull() throws Exception {
        // p.a is compared with the TIMESTAMP_NS t.n and the TIMESTAMP t.m, so both key positions compare
        // nanoseconds, and the record copiers convert t.m and p.a. A NULL TIMESTAMP must stay NULL
        // rather than turn into 1970-01-01: t1 matches the NULL row of p, t2 its 1970-01-01 row, and t3
        // and t4, whose two columns disagree, match nothing. t6 is 500 nanoseconds off the 1 microsecond
        // row of p, and t7 compares a TIMESTAMP outside the TIMESTAMP_NS range, which must not fail the
        // query. Every order of the equalities returns the rows of the ON clause. With the TIMESTAMP_NS
        // pn.a, the key positions compare nanoseconds already, and the copier converts t.m.
        assertMemoryLeak(() -> {
            createMixedTimestampKeyTables();
            for (String on : new String[]{"t.n = p.a AND t.m = p.a", "t.m = p.a AND t.n = p.a", "p.a = t.n AND p.a = t.m"}) {
                assertMixedTimestampKeyJoins("p", on, TS_KEY_SHARED_MICROS_ROWS, true);
                assertQuery("SELECT t.id, p.pid, p.a FROM t SPLICE JOIN p ON " + on)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Splice Join")
                        .withBatchPlanContaining("Splice Join", "p.a")
                        .returns(spliceRows("p", TS_KEY_SHARED_MICROS_ROWS));
            }
            for (String on : new String[]{"t.m = pn.a AND t.n = pn.a", "pn.a = t.n AND pn.a = t.m"}) {
                assertMixedTimestampKeyJoins("pn", on, TS_KEY_SHARED_NANOS_ROWS, true);
                assertQuery("SELECT t.id, pn.pid, pn.a FROM t SPLICE JOIN pn ON " + on)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(spliceRows("pn", TS_KEY_SHARED_NANOS_ROWS));
            }
            // a key of two TIMESTAMP columns alone compares microseconds
            assertMixedTimestampKeyJoins("p", "t.m = p.a", TS_KEY_MICROS_ROWS, false);
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingColumnMixedTypes() throws Exception {
        // sl.s, sl.t and sl.sy each pair with two master columns whose key types differ. The keys of a
        // shared column compare the widest type of the group, VARCHAR or TIMESTAMP_NS, so a master row
        // matches only when both of its columns equal the slave column. Rows checked with DuckDB.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, sy SYMBOL, s STRING, v VARCHAR, t TIMESTAMP, tn TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                        (1, 'A', 'A', 'A', 5::TIMESTAMP, 5_000::TIMESTAMP_NS, 10::TIMESTAMP),
                        (2, 'A', 'A', 'B', 5::TIMESTAMP, 6_000::TIMESTAMP_NS, 20::TIMESTAMP),
                        (3, 'B', 'B', 'B', 7::TIMESTAMP, 7_000::TIMESTAMP_NS, 30::TIMESTAMP)
                    """);
            execute("CREATE TABLE sl (id INT, sy SYMBOL, s STRING, t TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO sl VALUES
                        (10, 'A', 'A', 5::TIMESTAMP, 1::TIMESTAMP),
                        (11, 'B', 'B', 7::TIMESTAMP, 2::TIMESTAMP),
                        (12, 'B', 'B', 6::TIMESTAMP, 3::TIMESTAMP)
                    """);

            final String expectedStrings = """
                    id\tid1
                    1\t10
                    2\tnull
                    3\t12
                    """;
            for (String join : new String[]{"ASOF", "LT"}) {
                assertQuery("SELECT m.id, sl.id FROM m " + join + " JOIN sl ON m.v = sl.s AND m.s = sl.s")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expectedStrings);
                assertQuery("SELECT m.id, sl.id FROM m " + join + " JOIN sl ON m.sy = sl.sy AND m.v = sl.sy")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expectedStrings);
                assertQuery("SELECT m.id, sl.id FROM m " + join + " JOIN sl ON m.t = sl.t AND m.tn = sl.t")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                id\tid1
                                1\t10
                                2\tnull
                                3\t11
                                """);
            }
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingMasterColumnMixedTypes() throws Exception {
        // Each ON clause compares one master column with two slave columns of different key types, the second
        // time in upper case. The two keys imply the equality of the slave columns, which filters the slave and
        // leaves one key, while the full-fat join keeps both keys. Its master key copier writes a column once, so
        // two keys on it compare the widest type, VARCHAR or TIMESTAMP_NS, and its slave key copier writes sl.sy,
        // sl.st or sl.t, which no key compares with a column of that type, as that type too.
        // Master row 2 matches one key of slave row 11 only. Rows checked with DuckDB.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, sy SYMBOL, st STRING, t TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                        (1, 'A', 'A', 5::TIMESTAMP, 10::TIMESTAMP),
                        (2, 'B', 'B', 7::TIMESTAMP, 20::TIMESTAMP),
                        (3, NULL, NULL, NULL, 30::TIMESTAMP)
                    """);
            execute("CREATE TABLE sl (id INT, sy SYMBOL, st STRING, v VARCHAR, t TIMESTAMP, n TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO sl VALUES
                        (10, 'A', 'A', 'A', 5::TIMESTAMP, 5_000::TIMESTAMP_NS, 1::TIMESTAMP),
                        (11, 'C', 'C', 'B', 7::TIMESTAMP, 7_500::TIMESTAMP_NS, 2::TIMESTAMP),
                        (12, NULL, NULL, NULL, NULL, NULL, 3::TIMESTAMP)
                    """);

            final String expected = """
                    id\tid1
                    1\t10
                    2\tnull
                    3\t12
                    """;
            // ON clause, legacy ASOF plan, legacy LT plan, batch condition, batch slave filter
            final String[][] onClauses = {
                    {"sl.v = m.sy AND sl.sy = m.SY", "filter: sy=v", "condition: sl.v=m.sy", "condition: m.sy = sl.v", "filter: sl.sy = sl.v"},
                    {"sl.v = m.st AND sl.st = m.ST", "filter: st=v", "condition: sl.v=m.st", "condition: m.st = sl.v", "filter: sl.st = sl.v"},
                    {"sl.n = m.t AND sl.t = m.T", "filter: __timestamp_key_eq(t,n)", "condition: sl.n=m.t", "condition: m.t = sl.n", "filter: __timestamp_key_eq(sl.t, sl.n)"}
            };
            for (String join : new String[]{"ASOF", "LT"}) {
                for (String[] onClause : onClauses) {
                    final String query = "SELECT m.id, sl.id FROM m " + join + " JOIN sl ON " + onClause[0];
                    assertQuery(query)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining(onClause["ASOF".equals(join) ? 1 : 2])
                            .withBatchPlanContaining("ASOF".equals(join) ? "Asof Join Frame Lookup" : "Lt Join Frame Lookup", onClause[3], onClause[4])
                            .returns(expected);
                    assertQuery(query)
                            .noLeakCheck()
                            .fullFatJoins()
                            .noRandomAccess()
                            .expectSize()
                            .returns(expected);
                }
            }
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnChecksMasterKey() throws Exception {
        // m.s1 = s.sym AND m.s2 = s.sym matches only master rows whose s1 and s2 are equal, NULL
        // included. The join checks that before it scans the slave table, so a master row whose
        // values differ gets a NULL slave side without a scan back to the first slave row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, s1 SYMBOL, s2 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                    (1, 'A', 'A', 10::TIMESTAMP),
                    (2, 'A', 'B', 20::TIMESTAMP),
                    (3, 'B', NULL, 30::TIMESTAMP),
                    (4, NULL, NULL, 40::TIMESTAMP),
                    (5, 'C', 'C', 50::TIMESTAMP),
                    (6, 'B', 'B', 60::TIMESTAMP)
                    """);
            execute("CREATE TABLE s (id INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO s VALUES
                    (10, 'A', 1::TIMESTAMP),
                    (20, NULL, 2::TIMESTAMP),
                    (30, 'A', 5::TIMESTAMP),
                    (40, 'B', 6::TIMESTAMP)
                    """);

            // row 2 and row 3 disagree, and 'C' of row 5 does not occur in the slave table
            assertQuery("SELECT m.id, s.id FROM m ASOF JOIN s ON m.s1 = s.sym AND m.s2 = s.sym")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("AsOf Join Fast", "condition: s.sym=m.s1 and s.sym=m.s2", "keyCheck: s1=s2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym AND m.s2 = s.sym")
                    .returns("""
                            id\tid1
                            1\t30
                            2\tnull
                            3\tnull
                            4\t20
                            5\tnull
                            6\t40
                            """);
            // the WHERE clause drops every unmatched master row, so s1 = s2 filters m and the join keeps one key
            assertQuery("SELECT m.id, s.id FROM m ASOF JOIN s ON m.s1 = s.sym AND m.s2 = s.sym WHERE s.id IS NOT NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: s1=s2")
                    .withPlanNotContaining("keyCheck")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym", "filter: m.s1 = m.s2")
                    .returns("""
                            id\tid1
                            1\t30
                            4\t20
                            6\t40
                            """);
            // a join whose keys do not share a slave column has no master key check
            assertQuery("SELECT m.id, s.id FROM m ASOF JOIN s ON m.s1 = s.sym")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("keyCheck")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym")
                    .withBatchPlanNotContaining("filter:")
                    .returns("""
                            id\tid1
                            1\t30
                            2\t30
                            3\t40
                            4\t20
                            5\tnull
                            6\t40
                            """);
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnFilteredSlave() throws Exception {
        // The filtered ASOF join, which steals the slave filter, checks the master key the same way,
        // also when a projection reorders the slave columns.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k1 INT, k2 INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                    (1, 1, 1, 10::TIMESTAMP),
                    (2, 1, 2, 20::TIMESTAMP),
                    (3, 2, 2, 30::TIMESTAMP),
                    (4, NULL, NULL, 40::TIMESTAMP),
                    (5, NULL, 2, 50::TIMESTAMP)
                    """);
            execute("CREATE TABLE s (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO s VALUES
                    (10, 1, 1::TIMESTAMP),
                    (20, 2, 2::TIMESTAMP),
                    (30, NULL, 3::TIMESTAMP),
                    (40, 1, 4::TIMESTAMP),
                    (50, 2, 5::TIMESTAMP)
                    """);

            // the filter drops slave rows 40 and 50, so rows 1 and 3 match the earlier rows of their keys
            final String expected = """
                    id\tid1
                    1\t10
                    2\tnull
                    3\t20
                    4\t30
                    5\tnull
                    """;
            assertQuery("SELECT m.id, s.id FROM m ASOF JOIN (SELECT * FROM s WHERE id < 40) s ON m.k1 = s.k AND m.k2 = s.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Filtered AsOf Join Fast", "keyCheck: k1=k2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.k1 = s.k AND m.k2 = s.k", "filter: id < 40")
                    .returns(expected);
            assertQuery("SELECT m.id, s.id FROM m ASOF JOIN (SELECT ts, k, id FROM s WHERE id < 40) s ON m.k1 = s.k AND m.k2 = s.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Filtered AsOf Join Fast", "keyCheck: k1=k2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.k1 = s.k AND m.k2 = s.k", "filter: id < 40")
                    .returns(expected);
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnFullFat() throws Exception {
        // ASOF and LT joins keep both key pairs of m.x = s.k AND m.k = s.k, so the full-fat join
        // sees the slave column s.k at two key positions and must expose it only once.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, x INT, k INT, sx SYMBOL, sk SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                    (1, 1, 1, 'a', 'a', 10::TIMESTAMP),
                    (2, 1, 2, 'a', 'b', 20::TIMESTAMP),
                    (3, 3, 3, 'c', 'c', 30::TIMESTAMP)
                    """);
            execute("CREATE TABLE s (id INT, k INT, sk SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO s VALUES
                    (10, 1, 'a', 1::TIMESTAMP),
                    (20, 3, 'c', 2::TIMESTAMP),
                    (30, 2, 'b', 25::TIMESTAMP)
                    """);
            final String expected = """
                    id\tid1\tk\tsk
                    1\t10\t1\ta
                    2\tnull\tnull\t
                    3\t20\t3\tc
                    """;
            for (String join : new String[]{"ASOF", "LT"}) {
                assertQuery("SELECT m.id, s.id, s.k, s.sk FROM m " + join + " JOIN s ON m.x = s.k AND m.k = s.k")
                        .noLeakCheck()
                        .fullFatJoins()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                assertQuery("SELECT m.id, s.id, s.k, s.sk FROM m " + join + " JOIN s ON m.sx = s.sk AND m.sk = s.sk AND m.x = s.k")
                        .noLeakCheck()
                        .fullFatJoins()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                // UNION ALL has no random access, so the default mode also picks the full-fat join
                assertQuery("SELECT m.id, s2.id, s2.k, s2.sk FROM m " + join + " JOIN ((s UNION ALL s WHERE id < 0) TIMESTAMP(ts)) s2 ON m.x = s2.k AND m.k = s2.k")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnGroups() throws Exception {
        // All master columns that share a slave column must agree: three columns of one group, and
        // two columns of each of two groups.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, a INT, b INT, c INT, d INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                    (1, 1, 1, 1, 1, '1970-01-01T00:00:10.000000Z'),
                    (2, 1, 1, 2, 2, '1970-01-01T00:00:20.000000Z'),
                    (3, 1, 2, 1, 1, '1970-01-01T00:00:30.000000Z'),
                    (4, 2, 2, 2, 1, '1970-01-01T00:00:40.000000Z'),
                    (5, 2, 2, 2, 2, '1970-01-01T00:00:50.000000Z')
                    """);
            execute("CREATE TABLE s (id INT, k INT, j INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO s VALUES
                    (10, 1, 1, '1970-01-01T00:00:01.000000Z'),
                    (20, 1, 2, '1970-01-01T00:00:02.000000Z'),
                    (30, 2, 2, '1970-01-01T00:00:03.000000Z'),
                    (40, 2, 1, '1970-01-01T00:00:45.000000Z')
                    """);

            assertQuery("SELECT m.id, s.id FROM m ASOF JOIN s ON m.a = s.k AND m.b = s.k AND m.c = s.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("keyCheck: (a=b and a=c)")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.a = s.k AND m.b = s.k AND m.c = s.k")
                    .returns("""
                            id\tid1
                            1\t20
                            2\tnull
                            3\tnull
                            4\t30
                            5\t40
                            """);
            assertQuery("SELECT m.id, s.id FROM m ASOF JOIN s ON m.a = s.k AND m.b = s.k AND m.c = s.j AND m.d = s.j")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("keyCheck: (a=b and c=d)")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.a = s.k AND m.b = s.k AND m.c = s.j AND m.d = s.j")
                    .returns("""
                            id\tid1
                            1\t10
                            2\t20
                            3\tnull
                            4\tnull
                            5\t30
                            """);
            // the tolerance drops matches that are more than 10s older than the master row
            assertQuery("SELECT m.id, s.id FROM m ASOF JOIN s ON m.a = s.k AND m.b = s.k TOLERANCE 10s")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("keyCheck: a=b")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.a = s.k AND m.b = s.k", "tolerance: 10s")
                    .returns("""
                            id\tid1
                            1\t20
                            2\tnull
                            3\tnull
                            4\tnull
                            5\t40
                            """);
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnMatchesFullFatJoin() throws Exception {
        // The full-fat join looks the keys up in a map, so both joins
        // must return the same rows for random keys with NULLs, empty strings and signed zeros. The
        // full-fat join reads the right-side key columns back from its map, which can store them in
        // another type, so the queries return them too.
        assertMemoryLeak(() -> {
            // t.k1 and t.k3 have the first type, t.k2 the second, and q.k and q.j the third
            final ObjList<String[]> keyTypes = new ObjList<>();
            keyTypes.add(new String[]{"INT", "INT", "INT"});
            keyTypes.add(new String[]{"LONG", "LONG", "LONG"});
            keyTypes.add(new String[]{"DOUBLE", "DOUBLE", "DOUBLE"});
            // every combination of the string types, so a mixed pair comes in either order
            final String[] stringTypes = {"SYMBOL", "STRING", "VARCHAR"};
            for (String masterType : stringTypes) {
                for (String otherMasterType : stringTypes) {
                    for (String slaveType : stringTypes) {
                        keyTypes.add(new String[]{masterType, otherMasterType, slaveType});
                    }
                }
            }
            // the query, and the check that the two master columns of each shared slave column agree
            final String[][] queries = {
                    {"SELECT t.id, q.id, q.k FROM t ASOF JOIN q ON t.k1 = q.k AND t.k2 = q.k", "keyCheck: k1=k2"},
                    {"SELECT t.id, q.id, q.k FROM t ASOF JOIN q ON t.k1 = q.k AND t.k2 = q.k AND t.k3 = q.k", "keyCheck: (k1=k2 and k1=k3)"},
                    {"SELECT t.id, q.id, q.k, q.j FROM t ASOF JOIN q ON t.k1 = q.k AND t.k2 = q.k AND t.k3 = q.j", "keyCheck: k1=k2"},
                    {"SELECT t.id, q.id, q.k, q.j FROM t ASOF JOIN q ON t.k1 = q.k AND t.k2 = q.j AND t.k3 = q.j", "keyCheck: k2=k3"},
                    // k1 compares both q.k and q.j, which filters q on k = j, so k2 = q.j compares q.k too
                    {"SELECT t.id, q.id, q.k, q.j FROM t ASOF JOIN q ON t.k1 = q.k AND t.k1 = q.j AND t.k2 = q.j", "keyCheck: k1=k2"},
                    {"SELECT t.id, q.id, q.k FROM t ASOF JOIN q ON t.k1 = q.k AND t.k2 = q.k TOLERANCE 20s", "keyCheck: k1=k2"},
                    {"SELECT t.id, q.id, q.k FROM t ASOF JOIN (SELECT * FROM q WHERE id % 3 <> 0) q ON t.k1 = q.k AND t.k2 = q.k", "keyCheck: k1=k2"},
                    {"SELECT t.id, q.id, q.k FROM t ASOF JOIN (SELECT ts, k, id FROM q WHERE id % 3 <> 0) q ON t.k1 = q.k AND t.k2 = q.k AND t.k3 = q.k", "keyCheck: (k1=k2 and k1=k3)"},
            };
            try (SqlCompiler fullFatCompiler = engine.getSqlCompiler()) {
                fullFatCompiler.setFullFatJoins(true);
                for (int i = 0, n = keyTypes.size(); i < n; i++) {
                    final String[] types = keyTypes.getQuick(i);
                    for (int round = 0; round < 2; round++) {
                        execute("DROP TABLE IF EXISTS t");
                        execute("DROP TABLE IF EXISTS q");
                        execute("CREATE TABLE q AS (SELECT x id, " + sharedKeyValue(types[2]) + " k, " + sharedKeyValue(types[2])
                                + " j, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY HOUR");
                        execute("CREATE TABLE t AS (SELECT x id, " + sharedKeyValue(types[0]) + " k1, " + sharedKeyValue(types[1]) + " k2, "
                                + sharedKeyValue(types[0]) + " k3, timestamp_sequence(500_000, 1_000_000) ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY HOUR");
                        for (String[] testCase : queries) {
                            final String query = testCase[0];
                            TestUtils.printSql(fullFatCompiler, sqlExecutionContext, query, sink);
                            final String fullFatResult = sink.toString();
                            assertQuery(query)
                                    .withCompiler(fullFatCompiler)
                                    .noLeakCheck()
                                    .withBatchPlanContaining("Asof Join Frame Lookup")
                                    .assertsPlanNotContaining("AsOf Join Fast");
                            try {
                                final QueryAssertion assertion = assertQuery(query)
                                        .noLeakCheck()
                                        .noRandomAccess()
                                        .expectSize();
                                final String keyCheck;
                                if ("DOUBLE".equals(types[0])) {
                                    // = pairs 0.0 with -0.0, which differ as keys
                                    keyCheck = testCase[1].replaceAll("(k\\d)=(k\\d)", "__double_key_eq($1,$2)");
                                } else {
                                    // the equality of two text types prints in the order its function reads them
                                    keyCheck = types[0].equals(types[1]) ? testCase[1] : "keyCheck: ";
                                }
                                assertion.withPlanContaining("AsOf Join Fast", keyCheck)
                                        .withBatchPlanContaining("Asof Join Frame Lookup");
                                assertion.returns(fullFatResult);
                            } catch (AssertionError e) {
                                throw new AssertionError(query + ", key types: " + String.join(", ", types) + ": " + e.getMessage(), e);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnMixedTypes() throws Exception {
        // SYMBOL, STRING and VARCHAR master columns compare as strings with the slave column they share.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, sy SYMBOL, st STRING, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                    (1, '\u00e9', '\u00e9', '\u00e9', 10::TIMESTAMP),
                    (2, '\u00e9', 'e', '\u00e9', 20::TIMESTAMP),
                    (3, NULL, NULL, NULL, 30::TIMESTAMP),
                    (4, 'A', 'A', NULL, 40::TIMESTAMP)
                    """);
            execute("CREATE TABLE s (id INT, st STRING, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO s VALUES
                    (10, '\u00e9', '\u00e9', 1::TIMESTAMP),
                    (20, NULL, NULL, 2::TIMESTAMP),
                    (30, 'A', 'A', 3::TIMESTAMP)
                    """);

            // SYMBOL and STRING share a STRING column
            assertQuery("SELECT m.id, s.id FROM m ASOF JOIN s ON m.sy = s.st AND m.st = s.st")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("keyCheck: sy=st")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.sy = s.st AND m.st = s.st")
                    .returns("""
                            id\tid1
                            1\t10
                            2\tnull
                            3\t20
                            4\t30
                            """);
            // SYMBOL and VARCHAR share a VARCHAR column
            assertQuery("SELECT m.id, s.id FROM m ASOF JOIN s ON m.sy = s.v AND m.v = s.v")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("keyCheck: sy=v")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.sy = s.v AND m.v = s.v")
                    .returns("""
                            id\tid1
                            1\t10
                            2\t10
                            3\t20
                            4\tnull
                            """);
            // STRING and VARCHAR share a VARCHAR column
            assertQuery("SELECT m.id, s.id FROM m ASOF JOIN s ON m.st = s.v AND m.v = s.v")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("keyCheck: st=v")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.st = s.v AND m.v = s.v")
                    .returns("""
                            id\tid1
                            1\t10
                            2\tnull
                            3\t20
                            4\tnull
                            """);
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnOfSubQueryJoin() throws Exception {
        // The keys imply t.x = t.y. s reads v and w of b, the second table of the join in s. v is SHORT, which
        // has no NULL: the join NULL-extends it to 0 for the unmatched t row (3, 4), which passes s.v < 5, so
        // t.x = t.y must not filter t. a, the first table, holds v as INT, whose NULL fails s.v < 5: typed by
        // a, the equality filtered t and dropped that row. w is INT, and a has no w: s.w < 5 drops every
        // unmatched t row, so the equality filters t, which it did not while s.w had no type.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a VALUES (1, 1, '2024-01-01T00:00:00.000000Z')");
            execute("CREATE TABLE b (id INT, k SHORT, v SHORT, w INT)");
            execute("INSERT INTO b VALUES (1, 3, 10, 1)");
            execute("CREATE TABLE t (x SHORT, y SHORT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (3, 3, '2024-01-01T01:00:00.000000Z'), (3, 4, '2024-01-01T02:00:00.000000Z')");
            for (String join : new String[]{"ASOF JOIN", "LT JOIN"}) {
                final String query = "SELECT t.x, t.y, s.k, s.v FROM t " + join
                        + " ((SELECT a.ts, b.k, b.v, b.w FROM a JOIN b ON a.id = b.id) TIMESTAMP(ts)) s"
                        + " ON t.x = s.k AND t.y = s.k WHERE ";
                assertQuery(query + "s.v < 5")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: x=y")
                        .withBatchPlanContaining("condition: t.x = s.k AND t.y = s.k")
                        .withBatchPlanNotContaining("filter: t.x = t.y")
                        .returns("""
                                x\ty\tk\tv
                                3\t4\t0\t0
                                """);
                assertQuery(query + "s.w < 5")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("filter: x=y")
                        .withBatchPlanContaining("condition: t.x = s.k", "filter: t.x = t.y")
                        .returns("""
                                x\ty\tk\tv
                                3\t3\t3\t10
                                """);
            }
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnWhereDropsUnmatchedRows() throws Exception {
        // A WHERE conjunct that is false for a NULL slave column drops every unmatched master row, so the
        // join returns the rows of an INNER join: s1 = s2 filters m, and the join keeps a single key.
        assertMemoryLeak(() -> {
            createSharedKeyWhereTables();
            final String join = "m ASOF JOIN s ON m.s1 = s.sym AND m.s2 = s.sym";
            final String expected = """
                    id\tid1\tpx
                    4\t20\t2.5
                    6\t40\t0.5
                    """;
            assertQuery("SELECT m.id, s.id, s.px FROM " + join + " WHERE s.px IS NOT NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: s1=s2", "condition: s.sym=m.s1")
                    .withPlanNotContaining("keyCheck")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym", "filter: m.s1 = m.s2")
                    .returns(expected);
            assertQuery("SELECT m.id, s.id, s.px FROM " + join + " WHERE s.px > 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: s1=s2")
                    .withPlanNotContaining("keyCheck")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym", "filter: m.s1 = m.s2")
                    .returns("""
                            id\tid1\tpx
                            4\t20\t2.5
                            """);
            assertQuery("SELECT m.id, s.id, s.px FROM " + join + " WHERE s.px IS NOT NULL AND m.id > 4")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("s1=s2")
                    .withPlanNotContaining("keyCheck")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym", "m.s1 = m.s2")
                    .returns("""
                            id\tid1\tpx
                            6\t40\t0.5
                            """);
            assertQuery("SELECT m.id, s.id, s.px FROM m LT JOIN s ON m.s1 = s.sym AND m.s2 = s.sym WHERE s.px IS NOT NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Lt Join", "filter: s1=s2")
                    .withBatchPlanContaining("Lt Join Frame Lookup", "condition: m.s1 = s.sym", "filter: m.s1 = m.s2")
                    .returns(expected);
            // with a single key left, the hinted join runs again
            assertQuery("SELECT /*+ asof_memoized(m s) */ m.id, s.id, s.px FROM " + join + " WHERE s.px IS NOT NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("AsOf Join Memoized Scan", "filter: s1=s2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym", "filter: m.s1 = m.s2")
                    .returns(expected);
            // An IN list, BETWEEN, < or > with another column on its other side, and > with a bind variable are
            // false for a NULL slave column too, the last whatever value the bind variable holds, NULL included.
            // So are conjuncts that read two slave columns, which are both NULL in an unmatched row.
            final String[][] cases = {
                    {"s.px IN (0.5, 2.5)", expected},
                    {"s.id BETWEEN 15 AND 25", "id\tid1\tpx\n4\t20\t2.5\n"},
                    {"s.px < m.id", expected},
                    {"m.id > s.px", expected},
                    {"s.px + s.id > 20", expected},
                    {"s.px * s.id > 30", "id\tid1\tpx\n4\t20\t2.5\n"},
            };
            for (String[] testCase : cases) {
                assertQuery("SELECT m.id, s.id, s.px FROM " + join + " WHERE " + testCase[0])
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("filter: s1=s2", "condition: s.sym=m.s1")
                        .withPlanNotContaining("keyCheck")
                        .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym", "filter: m.s1 = m.s2")
                        .returns(testCase[1]);
            }
            bindVariableService.clear();
            bindVariableService.setDouble("v", 1.0);
            assertQuery("SELECT m.id, s.id, s.px FROM " + join + " WHERE s.px > :v")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: s1=s2", "condition: s.sym=m.s1")
                    .withPlanNotContaining("keyCheck")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym", "filter: m.s1 = m.s2")
                    .returns("""
                            id\tid1\tpx
                            4\t20\t2.5
                            """);
            bindVariableService.setDouble("v", Double.NaN);
            assertQuery("SELECT m.id, s.id, s.px FROM " + join + " WHERE s.px > :v")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tid1\tpx\n");
            // s.px + s.id is NULL in an unmatched row, and > is false for it whatever :v holds
            bindVariableService.setDouble("v", 30.0);
            assertQuery("SELECT m.id, s.id, s.px FROM " + join + " WHERE s.px + s.id > :v")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: s1=s2", "condition: s.sym=m.s1")
                    .withPlanNotContaining("keyCheck")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym", "filter: m.s1 = m.s2")
                    .returns("""
                            id\tid1\tpx
                            6\t40\t0.5
                            """);
            bindVariableService.setDouble("v", Double.NaN);
            assertQuery("SELECT m.id, s.id, s.px FROM " + join + " WHERE s.px + s.id > :v")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tid1\tpx\n");
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnWhereDropsUnmatchedRowsAfterLatestOn() throws Exception {
        // The keys imply m.s1 = m.s2, which filters m because the WHERE conjunct drops the unmatched m rows.
        // LATEST ON picks the latest m row of each g before the join, so the equality filters the rows that
        // LATEST ON picked. As a filter on the scan of m it ran before LATEST ON, which then picked row 1, an
        // older row of g1 than row 2, and the join matched it with s row 10.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, s1 SYMBOL, s2 SYMBOL, g SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                    (1, 'A', 'A', 'g1', 10::TIMESTAMP),
                    (2, 'A', 'B', 'g1', 20::TIMESTAMP),
                    (3, 'B', 'B', 'g2', 30::TIMESTAMP)
                    """);
            execute("CREATE TABLE s (id INT, sym SYMBOL, px DOUBLE, sts TIMESTAMP) TIMESTAMP(sts)");
            execute("INSERT INTO s VALUES (10, 'A', 1.5, 1::TIMESTAMP), (40, 'B', 0.5, 6::TIMESTAMP)");
            final String expected = """
                    id\tid1\tpx
                    3\t40\t0.5
                    """;
            assertQuery("SELECT m.id, s.id, s.px FROM m ASOF JOIN s ON m.s1 = s.sym AND m.s2 = s.sym WHERE s.px IS NOT NULL LATEST ON ts PARTITION BY g")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Filter filter: s.px is not null
                                    AsOf Join Fast
                                      condition: s.sym=m.s1
                                        Filter filter: s1=s2
                                            LatestByDeferredListValuesFiltered
                                                Frame backward scan on: m
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: s
                            """)
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym", "Filter", "filter: m.s1 = m.s2", "Latest By")
                    .returns(expected);
            assertQuery("SELECT m.id, s.id, s.px FROM m LT JOIN s ON m.s1 = s.sym AND m.s2 = s.sym WHERE s.px IS NOT NULL LATEST ON ts PARTITION BY g")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Lt Join", "Filter filter: s1=s2")
                    .withBatchPlanContaining("Lt Join Frame Lookup", "condition: m.s1 = s.sym", "Filter", "filter: m.s1 = m.s2", "Latest By")
                    .returns(expected);
            // the deprecated LATEST BY syntax puts LATEST ON on m as well
            assertQuery("SELECT m.id, s.id, s.px FROM m LATEST BY g ASOF JOIN s ON m.s1 = s.sym AND m.s2 = s.sym WHERE s.px IS NOT NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Filter filter: s1=s2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym", "Filter", "filter: m.s1 = m.s2", "Latest By")
                    .returns(expected);
            // a window function picks the latest m rows without LATEST ON
            assertSqlCursors(
                    "SELECT m.id, s.id, s.px FROM ((SELECT id, s1, s2, g, ts FROM (SELECT *, row_number() OVER (PARTITION BY g ORDER BY ts DESC) rn FROM m) WHERE rn = 1 ORDER BY ts) TIMESTAMP(ts)) m"
                            + " ASOF JOIN s ON m.s1 = s.sym AND m.s2 = s.sym WHERE s.px IS NOT NULL",
                    "SELECT m.id, s.id, s.px FROM m ASOF JOIN s ON m.s1 = s.sym AND m.s2 = s.sym WHERE s.px IS NOT NULL LATEST ON ts PARTITION BY g"
            );
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnWhereDropsUnmatchedRowsAfterLatestOnTimestamps() throws Exception {
        // As testAsOfJoinOnKeysSharingSlaveColumnWhereDropsUnmatchedRowsAfterLatestOn, for a TIMESTAMP and a
        // TIMESTAMP_NS column, which the filter compares as their keys do. LATEST ON picks the latest m row
        // of each g before the filter, so it picks row 2, whose columns differ, and not row 1, which s row 10
        // would match.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, t1 TIMESTAMP, t2 TIMESTAMP_NS, g SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                    (1, '2024-01-01T00:00:01.000000Z', '2024-01-01T00:00:01.000000000Z', 'g1', 10::TIMESTAMP),
                    (2, '2024-01-01T00:00:01.000000Z', '2024-01-01T00:00:02.000000000Z', 'g1', 20::TIMESTAMP),
                    (3, '2024-01-01T00:00:02.000000Z', '2024-01-01T00:00:02.000000000Z', 'g2', 30::TIMESTAMP)
                    """);
            execute("CREATE TABLE s (id INT, k TIMESTAMP_NS, px DOUBLE, sts TIMESTAMP) TIMESTAMP(sts)");
            execute("""
                    INSERT INTO s VALUES
                    (10, '2024-01-01T00:00:01.000000000Z', 1.5, 1::TIMESTAMP),
                    (40, '2024-01-01T00:00:02.000000000Z', 0.5, 6::TIMESTAMP)
                    """);
            final String expected = """
                    id\tid1\tpx
                    3\t40\t0.5
                    """;
            for (String join : new String[]{"ASOF JOIN", "LT JOIN"}) {
                assertQuery("SELECT m.id, s.id, s.px FROM m " + join + " s ON m.t1 = s.k AND m.t2 = s.k WHERE s.px IS NOT NULL LATEST ON ts PARTITION BY g")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Filter filter: __timestamp_key_eq(", "LatestBy")
                        .withBatchPlanContaining("Filter", "filter: __timestamp_key_eq(", "Latest By")
                        .returns(expected);
            }
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnWhereDropsUnmatchedUnionRows() throws Exception {
        // The slave is a union that widens INT and LONG to LONG, whose NULL record fails s.v = 5, so the WHERE
        // drops every unmatched master row, as over a table: a = b filters m, and the join keeps a single key.
        // When the union column had no type, the join kept both keys and read every row of m.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, a LONG, b LONG, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                        (1, 1, 1, '2024-01-01T00:00:01.000000Z'),
                        (2, 1, 2, '2024-01-01T00:00:02.000000Z'),
                        (3, 2, 2, '2024-01-01T00:00:03.000000Z'),
                        (4, 3, 3, '2024-01-01T00:00:04.000000Z')
                    """);
            execute("CREATE TABLE si (k LONG, v INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO si VALUES (1, 5, '2024-01-01T00:00:00.000000Z'), (2, 6, '2024-01-01T00:00:00.500000Z')");
            execute("CREATE TABLE sl (k LONG, v LONG, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO sl VALUES (3, 5, '2024-01-01T00:00:00.700000Z'), (2, null, '2024-01-01T00:00:00.800000Z')");
            // m 2 fails a = b, and the latest slave row of m 3 has a NULL v
            final String expected = """
                    id\ta\tb\tk\tv
                    1\t1\t1\t1\t5
                    4\t3\t3\t3\t5
                    """;
            for (String join : new String[]{"ASOF JOIN", "LT JOIN"}) {
                assertQuery("SELECT m.id, m.a, m.b, s.k, s.v FROM m " + join
                        + " ((SELECT k, v, ts FROM si UNION ALL SELECT k, v, ts FROM sl ORDER BY ts) TIMESTAMP(ts)) s"
                        + " ON s.k = m.a AND s.k = m.b WHERE s.v = 5")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("filter: a=b", "condition: s.k=m.a")
                        .withBatchPlanContaining("condition: m.a = s.k", "filter: m.a = m.b", "Merge Union All")
                        .returns(expected);
            }
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnWhereFilterDiffersFromKeys() throws Exception {
        // SQL compares 0.0 = -0.0 as equal, while the join keys differ, so d1 = d2 would filter other rows than
        // the keys match, and the filter compares the bits of the two columns instead. = compares the text of a
        // SYMBOL and a STRING column, as the keys do. Both filter the master table, and the join keeps one key.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE md (id INT, d1 DOUBLE, d2 DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO md VALUES (1, 0.0, -0.0, 10::TIMESTAMP), (2, 1.5, 1.5, 20::TIMESTAMP), (3, 1.0, 1.000000000001, 30::TIMESTAMP)");
            execute("CREATE TABLE sd (id INT, d DOUBLE, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO sd VALUES (10, -0.0, 1.0, 1::TIMESTAMP), (20, 1.5, 2.0, 2::TIMESTAMP), (30, 1.0, 3.0, 3::TIMESTAMP)");
            assertQuery("SELECT md.id, sd.id FROM md ASOF JOIN sd ON md.d1 = sd.d AND md.d2 = sd.d WHERE sd.px IS NOT NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: __double_key_eq(d1,d2)", "condition: sd.d=md.d1")
                    .withPlanNotContaining("d1=d2", "keyCheck")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: md.d1 = sd.d", "filter: __canonical_double_key_eq(md.d1, md.d2)")
                    .withBatchPlanNotContaining("md.d1 = md.d2")
                    .returns(isBatchEngine()
                            ? """
                            id\tid1
                            1\t10
                            2\t20
                            """
                            : """
                            id\tid1
                            2\t20
                            """);

            execute("CREATE TABLE mm (id INT, sy SYMBOL, st STRING, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO mm VALUES (1, 'A', 'A', 10::TIMESTAMP), (2, 'A', 'B', 20::TIMESTAMP)");
            execute("CREATE TABLE ss (id INT, st STRING, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO ss VALUES (10, 'A', 1.0, 1::TIMESTAMP)");
            assertQuery("SELECT mm.id, ss.id FROM mm ASOF JOIN ss ON mm.sy = ss.st AND mm.st = ss.st WHERE ss.px IS NOT NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: sy=st", "condition: ss.st=mm.sy")
                    .withPlanNotContaining("keyCheck")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: mm.sy = ss.st", "filter: mm.sy = mm.st")
                    .returns("""
                            id\tid1
                            1\t10
                            """);
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnWhereKeepsUnmatchedRows() throws Exception {
        // These WHERE clauses keep some unmatched master rows, or may keep them in another execution of the
        // plan, so the join keeps both keys and its master key check.
        assertMemoryLeak(() -> {
            createSharedKeyWhereTables();
            final String select = "SELECT m.id, s.id, s.px FROM m ASOF JOIN s ON m.s1 = s.sym AND m.s2 = s.sym WHERE ";
            assertQuery(select + "s.px IS NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("keyCheck: s1=s2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym AND m.s2 = s.sym")
                    .withBatchPlanNotContaining("filter: m.s1 = m.s2")
                    .returns("""
                            id\tid1\tpx
                            1\t30\tnull
                            2\tnull\tnull
                            3\tnull\tnull
                            5\tnull\tnull
                            """);
            // NULL != 40 holds
            assertQuery(select + "s.id != 40")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("keyCheck: s1=s2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym AND m.s2 = s.sym")
                    .withBatchPlanNotContaining("filter: m.s1 = m.s2")
                    .returns("""
                            id\tid1\tpx
                            1\t30\tnull
                            2\tnull\tnull
                            3\tnull\tnull
                            4\t20\t2.5
                            5\tnull\tnull
                            """);
            // a BOOLEAN column has no NULL, so the NULL record passes IS NOT NULL
            assertQuery(select + "s.flag IS NOT NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("keyCheck: s1=s2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym AND m.s2 = s.sym")
                    .withBatchPlanNotContaining("filter: m.s1 = m.s2")
                    .returns("""
                            id\tid1\tpx
                            1\t30\tnull
                            2\tnull\tnull
                            3\tnull\tnull
                            4\t20\t2.5
                            5\tnull\tnull
                            6\t40\t0.5
                            """);
            assertQuery(select + "s.px IS NOT NULL OR m.id = 2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("keyCheck: s1=s2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym AND m.s2 = s.sym")
                    .withBatchPlanNotContaining("filter: m.s1 = m.s2")
                    .returns("""
                            id\tid1\tpx
                            2\tnull\tnull
                            4\t20\t2.5
                            6\t40\t0.5
                            """);
            // NULL IN (NULL, 2.5) and coalesce(NULL, 1.0) > 0.7 hold
            final String unmatchedAnd4 = """
                    id\tid1\tpx
                    1\t30\tnull
                    2\tnull\tnull
                    3\tnull\tnull
                    4\t20\t2.5
                    5\tnull\tnull
                    """;
            assertQuery(select + "s.px IN (NULL, 2.5)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("keyCheck: s1=s2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym AND m.s2 = s.sym")
                    .withBatchPlanNotContaining("filter: m.s1 = m.s2")
                    .returns(unmatchedAnd4);
            assertQuery(select + "coalesce(s.px, 1.0) > 0.7")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("keyCheck: s1=s2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym AND m.s2 = s.sym")
                    .withBatchPlanNotContaining("filter: m.s1 = m.s2")
                    .returns(unmatchedAnd4);
            // coalesce(NULL, NULL) IS NULL holds for the two slave columns of an unmatched row
            assertQuery(select + "coalesce(s.px, s.id) IS NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("keyCheck: s1=s2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym AND m.s2 = s.sym")
                    .withBatchPlanNotContaining("filter: m.s1 = m.s2")
                    .returns("""
                            id\tid1\tpx
                            2\tnull\tnull
                            3\tnull\tnull
                            5\tnull\tnull
                            """);
            // a cached plan may run again with a NULL bind variable, and NULL >= NULL holds
            bindVariableService.clear();
            bindVariableService.setDouble("v", 1.0);
            assertQuery(select + "s.px >= :v")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("keyCheck: s1=s2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym AND m.s2 = s.sym")
                    .withBatchPlanNotContaining("filter: m.s1 = m.s2")
                    .returns("""
                            id\tid1\tpx
                            4\t20\t2.5
                            """);
            bindVariableService.setDouble("v", Double.NaN);
            assertQuery(select + "s.px >= :v")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("keyCheck: s1=s2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.sym AND m.s2 = s.sym")
                    .withBatchPlanNotContaining("filter: m.s1 = m.s2")
                    .returns("""
                            id\tid1\tpx
                            1\t30\tnull
                            2\tnull\tnull
                            3\tnull\tnull
                            5\tnull\tnull
                            """);
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnWhereMatchesMaterializedJoin() throws Exception {
        // Every query with a WHERE clause must return the rows of the same join without the WHERE clause,
        // stored in a table and filtered there, whether the WHERE clause lets s1 = s2 filter the master
        // table or not.
        assertMemoryLeak(() -> {
            // join, table that holds s1 and s2, ASOF or LT joins keyed on s1 and s2
            final String[][] joins = {
                    {"t ASOF JOIN q ON t.s1 = q.s AND t.s2 = q.s", "t", "1"},
                    {"t LT JOIN q ON t.s1 = q.s AND t.s2 = q.s", "t", "1"},
                    {"t ASOF JOIN q ON t.s1 = q.s AND t.s2 = q.s TOLERANCE 30s", "t", "1"},
                    {"t ASOF JOIN (SELECT * FROM q WHERE id % 3 <> 0) q ON t.s1 = q.s AND t.s2 = q.s", "t", "1"},
                    {"t JOIN u ON t.id = u.id ASOF JOIN q ON t.s1 = q.s AND t.s2 = q.s", "t", "1"},
                    {"t ASOF JOIN q ON t.s1 = q.s AND t.s2 = q.s ASOF JOIN q q2 ON t.s1 = q2.s AND t.s2 = q2.s", "t", "2"},
                    // the equality filters the rows of the LEFT JOIN: filtering u would change which t rows it null-extends
                    {"t LEFT JOIN u ON t.id = u.id ASOF JOIN q ON u.s1 = q.s AND u.s2 = q.s", "u", "1"},
                    // a row that the RIGHT JOIN null-extends for a t row the equality drops fails the WHERE clause too
                    {"t ASOF JOIN q ON t.s1 = q.s AND t.s2 = q.s RIGHT JOIN u ON t.id = u.id", "t", "1"},
                    {"t ASOF JOIN q ON t.s1 = q.s AND t.s2 = q.s FULL JOIN u ON t.id = u.id", "t", "1"},
                    {"t LT JOIN q ON t.s1 = q.s AND t.s2 = q.s LEFT JOIN u ON t.id = u.id", "t", "1"},
            };
            // condition, whether it drops every unmatched master row
            final String[][] wheres = {
                    {"q.px IS NOT NULL", "true"},
                    {"q.px > 0.5", "true"},
                    {"q.i = 2", "true"},
                    {"q.str IS NOT NULL", "true"},
                    {"q.px IS NOT NULL AND t.id > 50", "true"},
                    {"q.i != 2", "false"},
                    {"q.px IS NULL", "false"},
                    {"q.b IS NOT NULL", "false"},
                    {"q.y IS NOT NULL", "false"},
                    {"q.sh IS NOT NULL", "false"},
                    {"q.px IS NOT NULL OR t.id > 50", "false"},
                    {"q.px > t.id", "true"},
                    {"t.id < q.i", "true"},
                    {"q.i IN (1, 2)", "true"},
                    {"q.i BETWEEN 2 AND 3", "true"},
                    {"q.i IN (NULL, 2)", "false"},
                    {"coalesce(q.i, 2) = 2", "false"},
            };
            for (String keyType : new String[]{"SYMBOL", "INT", "VARCHAR", "DOUBLE"}) {
                for (int round = 0; round < 2; round++) {
                    execute("DROP TABLE IF EXISTS t");
                    execute("DROP TABLE IF EXISTS u");
                    execute("DROP TABLE IF EXISTS q");
                    execute("""
                            CREATE TABLE q AS (SELECT x id, #KEY s,
                            CASE WHEN rnd_int(0, 4, 0) = 0 THEN NULL ELSE rnd_double() END px,
                            CASE WHEN rnd_int(0, 4, 0) = 0 THEN NULL ELSE rnd_int(1, 3, 0) END i,
                            CASE WHEN rnd_int(0, 4, 0) = 0 THEN NULL ELSE rnd_str('a', 'b') END::STRING str,
                            rnd_boolean() b, rnd_byte(0, 2) y, rnd_short(0, 2) sh,
                            timestamp_sequence(0, 1_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY HOUR
                            """.replace("#KEY", sharedKeyValue(keyType)));
                    execute("CREATE TABLE t AS (SELECT x id, " + sharedKeyValue(keyType) + " s1, " + sharedKeyValue(keyType)
                            + " s2, timestamp_sequence(500_000, 1_000_000) ts FROM long_sequence(150)) TIMESTAMP(ts) PARTITION BY HOUR");
                    execute("CREATE TABLE u AS (SELECT x * 2 id, " + sharedKeyValue(keyType) + " s1, " + sharedKeyValue(keyType)
                            + " s2, timestamp_sequence(700_000, 2_000_000) ts FROM long_sequence(60)) TIMESTAMP(ts) PARTITION BY HOUR");
                    for (String[] join : joins) {
                        final String select = "SELECT t.id tid, " + join[1] + ".s1 ks1, " + join[1] + ".s2 ks2, q.id qid, q.px qpx, q.i qi, "
                                + "q.str qstr, q.b qb, q.y qy, q.sh qsh FROM " + join[0];
                        execute("DROP TABLE IF EXISTS ref");
                        execute("CREATE TABLE ref AS (" + select + ")");
                        for (String[] where : wheres) {
                            final String query = select + " WHERE " + where[0];
                            final String refWhere = where[0].replace("q.px", "qpx").replace("q.i", "qi").replace("q.str", "qstr")
                                    .replace("q.b", "qb").replace("q.y", "qy").replace("q.sh", "qsh").replace("t.id", "tid");
                            final String message = query + ", key type: " + keyType;
                            TestUtils.assertEquals(message, sortedRows("SELECT * FROM ref WHERE " + refWhere), sortedRows(query));
                            final boolean isFiltered = Boolean.parseBoolean(where[1]);
                            final int joinCount = Integer.parseInt(join[2]);
                            // = compares with epsilon tolerance while keys compare exactly (canonical on BATCH, bitwise on LEGACY)
                            final String doubleKeyEq = isBatchEngine() ? "__canonical_double_key_eq" : "__double_key_eq";
                            final String equality = keyType.equals("DOUBLE") ? doubleKeyEq + "\\((\\w+\\.)?s1,(\\w+\\.)?s2\\)" : "s1=(\\w+\\.)?s2";
                            assertRepeatedKeyPlan(query, equality, isFiltered, isFiltered ? joinCount - 1 : joinCount);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnWhereMatchesMaterializedJoinTimestamps() throws Exception {
        // As testAsOfJoinOnKeysSharingSlaveColumnWhereMatchesMaterializedJoin, for a TIMESTAMP and a
        // TIMESTAMP_NS column that share q.k (tested as both TIMESTAMP_NS and TIMESTAMP). Of one
        // master table, a WHERE clause that drops the unmatched master rows filters them as their keys
        // compare them. Of two master tables, it keys their INNER or CROSS join and filters the rows of their LEFT
        // join. The keys hold NULL, a TIMESTAMP past the TIMESTAMP_NS range, 2^60 micros (which wraps to LONG_NULL in
        // 64-bit nanos), and 2^61 micros (which wraps to 0 in 64-bit nanos).
        assertMemoryLeak(() -> {
            final String filter = "__timestamp_key_eq\\(";
            final String key = "condition: .*(u\\.n=t\\.m|t\\.m=u\\.n)";
            // join, the master columns that share q.k, whether the ASOF or LT join keys q.k on both, the equality of
            // the two columns in the plan when the WHERE clause drops the unmatched master rows
            final String[][] joins = {
                    {"t ASOF JOIN q ON t.m = q.k AND t.n = q.k", "t.m, t.n", "true", filter},
                    {"t LT JOIN q ON t.m = q.k AND t.n = q.k", "t.m, t.n", "true", filter},
                    {"t ASOF JOIN q ON t.n = q.k AND t.m = q.k TOLERANCE 30s", "t.m, t.n", "true", filter},
                    {"t ASOF JOIN (SELECT * FROM q WHERE id % 3 <> 0) q ON t.m = q.k AND t.n = q.k", "t.m, t.n", "true", filter},
                    {"t JOIN u ON t.id = u.id ASOF JOIN q ON t.m = q.k AND u.n = q.k", "t.m, u.n", "true", key},
                    {"t JOIN u ON t.id = u.id LT JOIN q ON u.n = q.k AND t.m = q.k", "t.m, u.n", "true", key},
                    {"t CROSS JOIN u ASOF JOIN q ON t.m = q.k AND u.n = q.k", "t.m, u.n", "true", key},
                    {"t LEFT JOIN u ON t.id = u.id ASOF JOIN q ON t.m = q.k AND u.n = q.k", "t.m, u.n", "true", filter},
                    // the INNER join key enforces the equality, so the ASOF join keeps one key either way
                    {"t JOIN u ON t.id = u.id AND u.n = t.m ASOF JOIN q ON t.m = q.k AND u.n = q.k", "t.m, u.n", "false", filter},
            };
            // condition, whether it drops every unmatched master row
            final String[][] wheres = {
                    {"q.px IS NOT NULL", "true"},
                    {"q.px > 0.5", "true"},
                    {"q.i IN (1, 2)", "true"},
                    {"q.px IS NULL", "false"},
                    {"q.px IS NOT NULL OR t.id > 50", "false"},
            };
            final String micros = "CASE rnd_int(0, 6, 0) WHEN 0 THEN NULL WHEN 1 THEN 0::TIMESTAMP WHEN 2 THEN 1_000_000::TIMESTAMP"
                    + " WHEN 3 THEN 2305843009213693952::TIMESTAMP WHEN 4 THEN 1152921504606846976::TIMESTAMP"
                    + " WHEN 5 THEN '9999-12-31T23:59:59.999999Z'::TIMESTAMP ELSE 2_000_000::TIMESTAMP END";
            final String nanos = "CASE rnd_int(0, 5, 0) WHEN 0 THEN NULL WHEN 1 THEN 0::TIMESTAMP_NS WHEN 2 THEN 1_000_000_000::TIMESTAMP_NS"
                    + " WHEN 3 THEN 2_000_000_000::TIMESTAMP_NS WHEN 4 THEN 2_000_000_001::TIMESTAMP_NS ELSE 3_000_000_000::TIMESTAMP_NS END";
            for (int round = 0; round < 4; round++) {
                final String qKey = (round & 1) == 0 ? nanos : micros;
                execute("DROP TABLE IF EXISTS t");
                execute("DROP TABLE IF EXISTS u");
                execute("DROP TABLE IF EXISTS q");
                execute("CREATE TABLE q AS (SELECT x id, " + qKey + " k,"
                        + " CASE WHEN rnd_int(0, 4, 0) = 0 THEN NULL ELSE rnd_double() END px,"
                        + " CASE WHEN rnd_int(0, 4, 0) = 0 THEN NULL ELSE rnd_int(1, 3, 0) END i,"
                        + " timestamp_sequence(0, 1_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY HOUR");
                execute("CREATE TABLE t AS (SELECT x id, " + micros + " m, " + nanos + " n,"
                        + " timestamp_sequence(500_000, 1_000_000) ts FROM long_sequence(150)) TIMESTAMP(ts) PARTITION BY HOUR");
                execute("CREATE TABLE u AS (SELECT x * 2 id, " + nanos + " n,"
                        + " timestamp_sequence(700_000, 2_000_000) ts FROM long_sequence(60)) TIMESTAMP(ts) PARTITION BY HOUR");
                for (String[] join : joins) {
                    final String select = "SELECT t.id tid, " + join[1] + ", q.id qid, q.px qpx, q.i qi FROM " + join[0];
                    execute("DROP TABLE IF EXISTS ref");
                    execute("CREATE TABLE ref AS (" + select + ")");
                    for (String[] where : wheres) {
                        final String query = select + " WHERE " + where[0];
                        final String refWhere = where[0].replace("q.px", "qpx").replace("q.i", "qi").replace("t.id", "tid");
                        TestUtils.assertEquals(query, sortedRows("SELECT * FROM ref WHERE " + refWhere), sortedRows(query));
                        final boolean isKeyRepeated = Boolean.parseBoolean(join[2]);
                        final boolean isFiltered = isKeyRepeated && Boolean.parseBoolean(where[1]);
                        assertRepeatedKeyPlan(query, isFiltered ? join[3] : filter, isFiltered, isKeyRepeated && !isFiltered ? 1 : 0);
                    }
                }
            }
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnWhereReadsLaterTable() throws Exception {
        // A WHERE conjunct that compares a slave column with a column of a table joined later is false for the
        // NULL slave side of an unmatched master row, whatever that table holds, so s1 = s2 filters m. One that a
        // later column alone can satisfy keeps the check. The reference filters the rows of the join in a table.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, s1 SYMBOL, s2 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                        (1, 'A', 'A', 10::TIMESTAMP),
                        (2, 'A', 'B', 20::TIMESTAMP),
                        (3, 'B', 'B', 30::TIMESTAMP),
                        (4, NULL, NULL, 40::TIMESTAMP),
                        (5, 'C', 'C', 50::TIMESTAMP)
                    """);
            execute("CREATE TABLE s (id INT, sym SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO s VALUES (10, 'A', 1.5, 1::TIMESTAMP), (20, 'B', 2.5, 2::TIMESTAMP), (30, NULL, 3.5, 3::TIMESTAMP)");
            execute("CREATE TABLE o (id INT, w DOUBLE)");
            execute("INSERT INTO o VALUES (1, 2.0), (2, 2.0), (3, 1.0), (4, 4.0), (5, NULL), (6, 9.0)");
            final String[][] cases = {
                    {"s.px < o.w", "true", "mid\tsid\tpx\tw\n1\t10\t1.5\t2.0\n4\t30\t3.5\t4.0\n"},
                    {"o.w < s.px", "true", "mid\tsid\tpx\tw\n3\t20\t2.5\t1.0\n"},
                    {"s.px != o.w", "false", null},
                    {"s.px < o.w OR o.w = 2", "false", null},
            };
            for (String join : new String[]{"ASOF", "LT"}) {
                for (String laterJoin : new String[]{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
                    final String select = "SELECT m.id mid, s.id sid, s.px px, o.w w FROM m " + join + " JOIN s ON m.s1 = s.sym AND m.s2 = s.sym "
                            + laterJoin + " o ON o.id = m.id";
                    execute("DROP TABLE IF EXISTS ref");
                    execute("CREATE TABLE ref AS (" + select + ")");
                    for (String[] testCase : cases) {
                        final String query = select + " WHERE " + testCase[0] + " ORDER BY mid, w";
                        final String reference = "SELECT * FROM ref WHERE " + testCase[0].replace("s.px", "px").replace("o.w", "w") + " ORDER BY mid, w";
                        assertSqlCursors(reference, query);
                        if (testCase[2] != null) {
                            assertQuery(query).noLeakCheck().returns(testCase[2]);
                        }
                        if (Boolean.parseBoolean(testCase[1])) {
                            assertQuery(query).noLeakCheck()
                                    .withBatchPlanContaining("filter: m.s1 = m.s2", "condition: m.s1 = s.sym")
                                    .assertsPlanContaining("filter: s1=s2");
                            assertQuery(query).noLeakCheck()
                                    .withBatchPlanNotContaining("m.s2 = s.sym")
                                    .assertsPlanNotContaining("keyCheck");
                        } else {
                            assertQuery(query).noLeakCheck()
                                    .withBatchPlanContaining("condition: m.s1 = s.sym AND m.s2 = s.sym")
                                    .withBatchPlanNotContaining("filter: m.s1 = m.s2")
                                    .assertsPlanContaining("keyCheck: s1=s2");
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnWithMasterTimestamp() throws Exception {
        // s.t pairs with the TIMESTAMP_NS m.n and with the TIMESTAMP m.c, a copy of the designated timestamp, so
        // a row of s matches when its t equals both, compared in nanoseconds. Without a WHERE clause the join
        // keeps both key pairs. WHERE b.l > 0 drops the unmatched master rows, so m.n and m.c filter m as the
        // keys compare them, as = would fail on a TIMESTAMP past the TIMESTAMP_NS range, and the join keeps
        // one key pair. m 107 holds such a timestamp, which must not fail the query, and no row of s can
        // match it. The designated timestamp itself keys s.t as its copy does.
        assertMemoryLeak(() -> {
            createSharedTimestampKeyMaster("TIMESTAMP_NS", "TIMESTAMP", "2024-01-01T00:00:03.000000001Z", "2024-01-01T00:00:03.000000Z");
            execute("INSERT INTO m VALUES (107, '2262-01-01T00:00:00.000000000Z', '2300-01-01T00:00:00.000000Z', '2300-01-01T00:00:00.000000Z')");
            createSharedTimestampKeySlave("TIMESTAMP_NS", "TIMESTAMP");
            final String asOfRows = SHARED_TS_KEY_ASOF_ROWS + "107\tnull\n";
            final String ltRows = SHARED_TS_KEY_LT_ROWS + "107\tnull\n";
            for (String on : new String[]{
                    "a.n = b.t AND b.t = a.c", "b.t = a.c AND a.n = b.t", "a.c = b.t AND b.t = a.n",
                    "a.n = b.t AND b.t = a.ts", "b.t = a.ts AND a.n = b.t", "a.ts = b.t AND b.t = a.n"
            }) {
                assertSharedTimestampKeyJoins(on, "", null, asOfRows, ltRows);
                assertSharedTimestampKeyJoins(on, " WHERE b.l > 0", "filter: __timestamp_key_eq(", SHARED_TS_KEY_ASOF_WHERE_ROWS, SHARED_TS_KEY_LT_WHERE_ROWS);
            }
            assertSharedTimestampKeyRejected();
            // a subquery as the master side
            assertQuery("SELECT a.id, b.id FROM (SELECT * FROM m WHERE id > 0) a ASOF JOIN s b ON a.n = b.t AND b.t = a.c")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("keyCheck: __timestamp_key_eq(n,c)")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: a.n = b.t AND a.c = b.t", "filter: id > 0")
                    .returns(asOfRows);
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnWithMasterTimestampNanos() throws Exception {
        // The TIMESTAMP_NS m.c, a copy of the designated timestamp, and the TIMESTAMP m.n share s.t, so the keys
        // compare nanoseconds, and the copiers convert m.n and s.t. m.c of m 103 is 1 nanosecond past its n.
        // The designated timestamp itself keys s.t as its copy does.
        assertMemoryLeak(() -> {
            createSharedTimestampKeyMaster("TIMESTAMP", "TIMESTAMP_NS", "2024-01-01T00:00:03.000000Z", "2024-01-01T00:00:03.000000001Z");
            createSharedTimestampKeySlave("TIMESTAMP", "TIMESTAMP_NS");
            for (String on : new String[]{"a.n = b.t AND b.t = a.c", "b.t = a.c AND a.n = b.t", "a.n = b.t AND b.t = a.ts", "b.t = a.ts AND a.n = b.t"}) {
                assertSharedTimestampKeyJoins(on, "", null, SHARED_TS_KEY_ASOF_ROWS, SHARED_TS_KEY_LT_ROWS);
                assertSharedTimestampKeyJoins(on, " WHERE b.l > 0", "filter: __timestamp_key_eq(", SHARED_TS_KEY_ASOF_WHERE_ROWS, SHARED_TS_KEY_LT_WHERE_ROWS);
            }
            assertSharedTimestampKeyRejected();
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnWithMasterTimestampOfJoin() throws Exception {
        // s.t pairs with mc.c, a copy of the designated timestamp of mc, and with y.n, a column of another
        // master table, so the keys imply mc.c = y.n across the two tables. Without a WHERE clause the join
        // keeps both key pairs. WHERE b.l > 0 drops the unmatched master rows, so mc.c = y.n filters the rows
        // of the INNER join of y, and the ASOF or LT join keeps one key pair. The designated timestamp itself
        // keys s.t as its copy does.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mc (id INT, c TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO mc VALUES
                        (101, '2024-01-01T00:00:01.000000Z', '2024-01-01T00:00:01.000000Z'),
                        (102, '2024-01-01T00:00:02.000000Z', '2024-01-01T00:00:02.000000Z'),
                        (103, '2024-01-01T00:00:03.000000Z', '2024-01-01T00:00:03.000000Z'),
                        (104, '2024-01-01T00:00:04.000000Z', '2024-01-01T00:00:04.000000Z'),
                        (105, '2024-01-01T00:00:05.000000Z', '2024-01-01T00:00:05.000000Z'),
                        (106, '2024-01-01T00:00:06.000000Z', '2024-01-01T00:00:06.000000Z')
                    """);
            execute("CREATE TABLE y (id INT, n TIMESTAMP)");
            execute("""
                    INSERT INTO y VALUES
                        (101, '2024-01-01T00:00:01.000000Z'),
                        (102, '2024-01-01T00:00:02.000000Z'),
                        (103, '2024-01-01T00:00:03.000001Z'),
                        (104, '2024-01-01T00:00:04.000000Z'),
                        (105, '2024-01-01T00:00:05.000000Z'),
                        (106, NULL)
                    """);
            createSharedTimestampKeySlave("TIMESTAMP", "TIMESTAMP");
            final String select = "SELECT a.id, b.id FROM mc a JOIN y ON y.id = a.id ";
            for (String on : new String[]{"b.t = a.c AND b.t = y.n", "b.t = y.n AND b.t = a.c", "b.t = a.ts AND b.t = y.n", "b.t = y.n AND b.t = a.ts"}) {
                final String masterKey = on.contains("a.ts") ? "ts" : "c";
                for (String where : new String[]{"", " WHERE b.l > 0"}) {
                    final boolean isUnfiltered = where.isEmpty();
                    final String asOfRows = isUnfiltered ? SHARED_TS_KEY_ASOF_ROWS : SHARED_TS_KEY_ASOF_WHERE_ROWS;
                    final String ltRows = isUnfiltered ? SHARED_TS_KEY_LT_ROWS : SHARED_TS_KEY_LT_WHERE_ROWS;
                    final String innerJoin = "condition: y.id=a.id";
                    assertRepeatedKeyPlan(select + "ASOF JOIN s b ON " + on + where, "(a\\." + masterKey + "=y\\.n|y\\.n=a\\." + masterKey + ")", !isUnfiltered, isUnfiltered ? 1 : 0);
                    assertQuery(select + "ASOF JOIN s b ON " + on + where)
                            .noLeakCheck()
                            .noRandomAccess()
                            .withPlanContaining("AsOf Join Fast", innerJoin)
                            .withBatchPlanContaining("Asof Join Frame Lookup", "Hash Join", "a.id = y.id")
                            .returns(asOfRows);
                    assertQuery(select + "LT JOIN s b ON " + on + where)
                            .noLeakCheck()
                            .noRandomAccess()
                            .withPlanContaining("Lt Join Light", innerJoin)
                            .withBatchPlanContaining("Lt Join Frame Lookup", "Hash Join", "a.id = y.id")
                            .returns(ltRows);
                    // the full-fat joins materialize the master side, whose size they then know
                    assertQuery(select + "ASOF JOIN s b ON " + on + where)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize(isUnfiltered)
                            .fullFatJoins()
                            .withPlanContaining(innerJoin)
                            .withBatchPlanContaining("Asof Join Frame Lookup", "Hash Join", "a.id = y.id")
                            .returns(asOfRows);
                    assertQuery(select + "LT JOIN s b ON " + on + where)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize(isUnfiltered)
                            .fullFatJoins()
                            .withPlanContaining(innerJoin)
                            .withBatchPlanContaining("Lt Join Frame Lookup", "Hash Join", "a.id = y.id")
                            .returns(ltRows);
                }
            }
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnWithMasterTimestampSameType() throws Exception {
        // With m.n and m.c both TIMESTAMP, a WHERE conjunct that drops the unmatched master rows lets
        // m.n = m.c filter m, and the join keeps one key. Without it, the join keeps both key pairs and
        // returns m 103 and m 106, which a filter on m would lose.
        assertMemoryLeak(() -> {
            createSharedTimestampKeyMaster("TIMESTAMP", "TIMESTAMP", "2024-01-01T00:00:03.000001Z", "2024-01-01T00:00:03.000000Z");
            createSharedTimestampKeySlave("TIMESTAMP", "TIMESTAMP");
            assertSharedTimestampKeyJoins("a.n = b.t AND b.t = a.ts", "", null, SHARED_TS_KEY_ASOF_ROWS, SHARED_TS_KEY_LT_ROWS);
            assertSharedTimestampKeyJoins("a.n = b.t AND b.t = a.c", "", null, SHARED_TS_KEY_ASOF_ROWS, SHARED_TS_KEY_LT_ROWS);
            assertQuery("SELECT a.id, b.id FROM m a ASOF JOIN s b ON a.n = b.t AND b.t = a.c WHERE b.l > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: n=c", "condition: b.t=a.n")
                    .withPlanNotContaining("keyCheck")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: a.n = b.t", "filter: a.n = a.c")
                    .returns(SHARED_TS_KEY_ASOF_WHERE_ROWS);
            assertQuery("SELECT a.id, b.id FROM m a LT JOIN s b ON a.n = b.t AND b.t = a.c WHERE b.l > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Lt Join", "filter: n=c")
                    .withBatchPlanContaining("Lt Join Frame Lookup", "condition: a.n = b.t", "filter: a.n = a.c")
                    .returns(SHARED_TS_KEY_LT_WHERE_ROWS);
            // an INNER join filters m with the equality as before
            assertQuery("SELECT a.id, b.id FROM m a JOIN s b ON a.n = b.t AND b.t = a.c ORDER BY a.id, b.id")
                    .noLeakCheck()
                    .withPlanContaining("filter: n=c")
                    .withBatchPlanContaining("Hash Join", "filter: a.n = a.c")
                    .returns("""
                            id\tid1
                            101\t201
                            102\t202
                            104\t204
                            104\t205
                            105\t206
                            105\t207
                            105\t208
                            105\t210
                            """);
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSlaveColumnWithMasterTimestampTypeMismatch() throws Exception {
        // m.id has no timestamp type, so its equality with m.ts filters nothing, and the join rejects the key.
        assertMemoryLeak(() -> {
            createSharedTimestampKeyMaster("TIMESTAMP_NS", "TIMESTAMP", "2024-01-01T00:00:03.000000001Z", "2024-01-01T00:00:03.000000Z");
            createSharedTimestampKeySlave("TIMESTAMP_NS", "TIMESTAMP");
            assertQuery("SELECT a.id, b.id FROM m a ASOF JOIN s b ON b.t = a.ts AND b.t = a.id WHERE b.l > 0")
                    .noLeakCheck()
                    .fails(59, "join column type mismatch");
            assertQuery("SELECT a.id, b.id FROM m a ASOF JOIN s b ON b.t = a.id AND b.t = a.ts WHERE b.l > 0")
                    .noLeakCheck()
                    .fails(44, "join column type mismatch");
        });
    }

    @Test
    public void testAsOfJoinOnKeysSharingSymbolColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, sy1 SYMBOL, sy2 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO m VALUES (1, 'A', 'A', 10::TIMESTAMP), (2, 'A', 'B', 20::TIMESTAMP)");
            execute("CREATE TABLE sl (id INT, sy SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO sl VALUES (10, 'A', 1::TIMESTAMP)");

            // each master column compares symbol ids with the one slave column sl.sy, which is safe
            assertQuery("SELECT m.id, sl.id FROM m ASOF JOIN sl ON m.sy1 = sl.sy AND m.sy2 = sl.sy")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("AsOf Join Fast", "keyCheck: sy1=sy2")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.sy1 = sl.sy AND m.sy2 = sl.sy")
                    .returns("""
                            id\tid1
                            1\t10
                            2\tnull
                            """);
        });
    }

    @Test
    public void testAsOfJoinOnKeysLinkingTwoSlaveColumns() throws Exception {
        // The keys make s.a, s.c, m.mx, m.my and m.mz equal. m.mx keys against both s.a and s.c, which
        // assign different symbol ids to the same strings, so the join translates m.mx through the symbol
        // table of each of them for its own keys, and SYMBOL keys compare symbol ids in every order of the
        // conjuncts. The master columns that share a slave column must hold equal values, NULL included,
        // or the master row gets a NULL slave side. The full-fat join, over a UNION ALL, compares strings.
        assertMemoryLeak(() -> {
            for (String type : new String[]{"SYMBOL", "INT"}) {
                final String x = type.equals("SYMBOL") ? "'X'" : "1";
                final String y = type.equals("SYMBOL") ? "'Y'" : "2";
                execute("CREATE TABLE s (id INT, a " + type + ", c " + type + ", ts TIMESTAMP) TIMESTAMP(ts)");
                execute("INSERT INTO s VALUES "
                        + "(1, " + x + ", " + y + ", 1::TIMESTAMP), (2, " + y + ", " + x + ", 2::TIMESTAMP), "
                        + "(3, " + x + ", " + x + ", 3::TIMESTAMP), (4, " + y + ", " + y + ", 4::TIMESTAMP), (5, NULL, NULL, 4::TIMESTAMP)");
                execute("CREATE TABLE m (id INT, mx " + type + ", my " + type + ", mz " + type + ", ts TIMESTAMP) TIMESTAMP(ts)");
                execute("INSERT INTO m VALUES "
                        + "(1, " + x + ", " + x + ", " + x + ", 3::TIMESTAMP), (2, " + y + ", " + y + ", " + y + ", 3::TIMESTAMP), "
                        + "(3, " + x + ", " + x + ", " + x + ", 5::TIMESTAMP), (4, " + y + ", " + y + ", " + y + ", 5::TIMESTAMP), "
                        + "(5, " + x + ", " + x + ", " + y + ", 5::TIMESTAMP), (6, " + x + ", " + y + ", " + x + ", 5::TIMESTAMP), "
                        + "(7, NULL, NULL, NULL, 5::TIMESTAMP)");
                // rows 5 and 6 have master columns of two values; row 2 precedes the first matching slave row
                final String expectedAsOf = """
                        id\tid1
                        1\t3
                        2\tnull
                        3\t3
                        4\t4
                        5\tnull
                        6\tnull
                        7\t5
                        """;
                final String expectedLt = """
                        id\tid1
                        1\tnull
                        2\tnull
                        3\t3
                        4\t4
                        5\tnull
                        6\tnull
                        7\t5
                        """;
                final String symbolKeys = type.equals("SYMBOL") ? "symbolKeyJoin: true" : "";
                for (String[] clause : new String[][]{
                        {"s.a = m.mx AND s.c = m.mz AND s.c = m.mx AND s.a = m.my", symbolKeys},
                        {"s.c = m.mz AND s.c = m.mx AND s.a = m.my AND s.a = m.mx", symbolKeys},
                        // s.c = m.mx filters s on c = a, which leaves the join the key s.a alone to look up: the
                        // linear join then maps the symbol of m.my to the symbol key of s.a directly
                        {"s.a = m.my AND s.a = m.mx AND s.c = m.mx AND s.c = m.mz", "filter: c=a"},
                        // m.mx and m.MX are one column, so m.mx keys against s.a twice
                        {"s.a = m.mx AND s.c = m.mz AND s.c = m.MX AND s.a = m.my AND s.a = m.MX", symbolKeys}
                }) {
                    final String on = clause[0];
                    assertQuery("SELECT m.id, s.id FROM m ASOF JOIN s ON " + on)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("AsOf Join Fast", "keyCheck: ", symbolKeys)
                            .withBatchPlanContaining("Asof Join Frame Lookup")
                            .returns(expectedAsOf);
                    assertQuery("SELECT m.id, s.id FROM m ASOF JOIN (SELECT * FROM s WHERE id > 0) s ON " + on)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Filtered AsOf Join Fast", "keyCheck: ", symbolKeys)
                            .withBatchPlanContaining("Asof Join Frame Lookup", "filter: id > 0")
                            .returns(expectedAsOf);
                    assertQuery("SELECT m.id, s.id FROM m ASOF JOIN (SELECT ts, c, id, a FROM s WHERE id > 0) s ON " + on)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Filtered AsOf Join Fast", "keyCheck: ", symbolKeys)
                            .withBatchPlanContaining("Asof Join Frame Lookup", "filter: id > 0")
                            .returns(expectedAsOf);
                    assertQuery("SELECT /*+ asof_linear(m s) */ m.id, s.id FROM m ASOF JOIN s ON " + on)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("AsOf Join Light", "keyCheck: ", clause[1])
                            .withBatchPlanContaining("Asof Join Frame Lookup")
                            .returns(expectedAsOf);
                    // the dense join, or the filtered one when the conjuncts make the merge of the keys filter s
                    assertQuery("SELECT /*+ asof_dense(m s) */ m.id, s.id FROM m ASOF JOIN s ON " + on)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining(symbolKeys)
                            .withBatchPlanContaining("Asof Join Frame Lookup")
                            .returns(expectedAsOf);
                    assertQuery("SELECT m.id, s.id FROM m ASOF JOIN ((SELECT * FROM s UNION ALL SELECT * FROM s WHERE id < 0) TIMESTAMP(ts)) s ON " + on)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("AsOf Join")
                            .withBatchPlanContaining("Asof Join", "Union All")
                            .returns(expectedAsOf);
                    assertQuery("SELECT m.id, s.id FROM m LT JOIN s ON " + on)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Lt Join Light", symbolKeys)
                            .withBatchPlanContaining("Lt Join Frame Lookup")
                            .returns(expectedLt);
                    assertQuery("SELECT m.id, s.id FROM m LT JOIN ((SELECT * FROM s UNION ALL SELECT * FROM s WHERE id < 0) TIMESTAMP(ts)) s ON " + on)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Lt Join")
                            .withBatchPlanContaining("Lt Join", "Union All")
                            .returns(expectedLt);
                }
                execute("DROP TABLE s");
                execute("DROP TABLE m");
            }
        });
    }

    @Test
    public void testAsOfJoinOnMasterSymbolKeyWithTwoSlavePartners() throws Exception {
        // ASOF and LT joins keep all four keys, so the master column m.mx is compared with both s.a and
        // s.c. These assign different symbol ids to the same strings, so m.mx translates through the
        // symbol table of each of them for its own keys, which compare symbol ids.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (id INT, a SYMBOL, c SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO s VALUES (1, 'X', 'Y', 1::TIMESTAMP), (2, 'Y', 'X', 2::TIMESTAMP), (3, 'X', 'X', 3::TIMESTAMP)");
            execute("CREATE TABLE m (id INT, mx SYMBOL, my SYMBOL, mz SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO m VALUES (1, 'X', 'X', 'X', 3::TIMESTAMP), (2, 'X', 'X', 'X', 4::TIMESTAMP), (3, 'Y', 'Y', 'Y', 5::TIMESTAMP)");

            final String expectedAsOf = """
                    id\tid1
                    1\t3
                    2\t3
                    3\tnull
                    """;
            final String expectedLt = """
                    id\tid1
                    1\tnull
                    2\t3
                    3\tnull
                    """;
            // the second order of the keys also failed before this PR
            for (String on : new String[]{
                    "s.a = m.mx AND s.c = m.mz AND s.c = m.mx AND s.a = m.my",
                    "s.c = m.mz AND s.c = m.mx AND s.a = m.my AND s.a = m.mx"
            }) {
                for (String hint : new String[]{"", "/*+ asof_linear(m s) */ ", "/*+ asof_dense(m s) */ "}) {
                    assertQuery("SELECT " + hint + "m.id, s.id FROM m ASOF JOIN s ON " + on)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("symbolKeyJoin: true")
                            .withBatchPlanContaining("Asof Join Frame Lookup")
                            .returns(expectedAsOf);
                }
                assertQuery("SELECT m.id, s.id FROM m LT JOIN s ON " + on)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("symbolKeyJoin: true")
                        .withBatchPlanContaining("Lt Join Frame Lookup")
                        .returns(expectedLt);
            }
        });
    }

    @Test
    public void testAsOfJoinOnMixedSymbolKeysWithCrossedColumnIndexes() throws Exception {
        // tm.s (master index 1) pairs with tc.str (slave index 2) and tm.t (master index 2) pairs
        // with tc.s (slave index 1). The first pair compares SYMBOL as a string, the second one
        // compares symbol ids, so each key copier must decide the encoding of its own columns.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tm (ts TIMESTAMP, s SYMBOL, t SYMBOL, id INT) TIMESTAMP(ts)");
            execute("INSERT INTO tm VALUES ('2024-01-01T00:00:02.000000Z', 'x', 'y', 1)");
            execute("CREATE TABLE tc (ts TIMESTAMP, s SYMBOL, str STRING, cid INT) TIMESTAMP(ts)");
            execute("INSERT INTO tc VALUES ('2024-01-01T00:00:01.000000Z', 'y', 'x', 100)");

            final String expected = """
                    ts\ts\tt\tid\tts1\ts1\tstr\tcid
                    2024-01-01T00:00:02.000000Z\tx\ty\t1\t2024-01-01T00:00:01.000000Z\ty\tx\t100
                    """;
            for (String hint : new String[]{"", "/*+ asof_linear(tm tc) */ ", "/*+ asof_dense(tm tc) */ "}) {
                assertQuery("SELECT " + hint + "* FROM tm ASOF JOIN tc ON tm.s = tc.str AND tm.t = tc.s")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
            assertQuery("SELECT * FROM tm LT JOIN tc ON tm.s = tc.str AND tm.t = tc.s")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testAsOfJoinKeepsSymbolIdKeysForUnsharedComponents() throws Exception {
        // convertSymbolJoinKeysToInt() disqualifies only the connected components that contain a
        // non-convertible key, so unshared static SYMBOL = SYMBOL keys and separate multi-partner
        // pure-SYMBOL components keep integer symbol-id comparison across fast, filtered, dense,
        // linear, full-fat ASOF and LT joins.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (id INT, a SYMBOL, b SYMBOL, c SYMBOL, k1 SYMBOL, px INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO s VALUES
                        (1, 'B', 'A', 'C', 'K2', 10, 1::TIMESTAMP),
                        (2, 'A', 'A', 'A', 'K1', 10, 2::TIMESTAMP),
                        (3, 'C', 'C', 'C', 'K3', 10, 3::TIMESTAMP),
                        (4, 'B', 'B', 'B', 'K2', 10, 4::TIMESTAMP),
                        (5, NULL, NULL, NULL, NULL, 10, 5::TIMESTAMP),
                        (6, 'A', 'B', 'A', 'K1', 10, 6::TIMESTAMP),
                        (7, 'A', 'A', 'A', 'K1', -1, 7::TIMESTAMP)
                    """);
            execute("CREATE TABLE m (id INT, s1 SYMBOL, x1 SYMBOL, v1 VARCHAR, k1 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                        (1, 'C', 'C', 'C', 'K3', 3::TIMESTAMP),
                        (2, 'A', 'A', 'A', 'K1', 6::TIMESTAMP),
                        (3, 'A', 'A', 'B', 'K1', 8::TIMESTAMP),
                        (4, 'B', 'B', 'B', 'K2', 8::TIMESTAMP),
                        (5, NULL, NULL, NULL, NULL, 8::TIMESTAMP),
                        (6, 'Z', 'Z', 'Z', 'K1', 8::TIMESTAMP),
                        (7, 'A', 'A', 'A', 'K9', 8::TIMESTAMP),
                        (8, 'A', 'A', 'A', 'K1', 8::TIMESTAMP)
                    """);

            // 1. Mixed SYMBOL/VARCHAR shared slave key plus unshared static SYMBOL key k1 = k1.
            final String mixedAsOf = """
                    mid\tsid
                    1\t3
                    2\t6
                    3\tnull
                    4\t4
                    5\t5
                    6\tnull
                    7\tnull
                    8\t7
                    """;
            final String mixedFilteredAsOf = """
                    mid\tsid
                    1\t3
                    2\t6
                    3\tnull
                    4\t4
                    5\t5
                    6\tnull
                    7\tnull
                    8\t6
                    """;
            final String mixedLt = """
                    mid\tsid
                    1\tnull
                    2\t2
                    3\tnull
                    4\t4
                    5\t5
                    6\tnull
                    7\tnull
                    8\t7
                    """;
            for (String on : new String[]{
                    "m.s1 = s.a AND m.v1 = s.a AND m.k1 = s.k1",
                    "m.v1 = s.a AND m.s1 = s.a AND m.k1 = s.k1"
            }) {
                assertAsOfAndLtSymbolKeyJoinVariants(on, mixedAsOf, mixedFilteredAsOf, mixedLt, true, false);
            }

            // 2. Transitive 3-position mixed chain {s1=a, S1=b, v1=b} plus unshared k1 = k1: a = b filters s, so the
            // first order, which keys a and b once each, has no master key to check.
            final String transitiveAsOf = """
                    mid\tsid
                    1\t3
                    2\t2
                    3\tnull
                    4\t4
                    5\t5
                    6\tnull
                    7\tnull
                    8\t7
                    """;
            final String transitiveFilteredAsOf = """
                    mid\tsid
                    1\t3
                    2\t2
                    3\tnull
                    4\t4
                    5\t5
                    6\tnull
                    7\tnull
                    8\t2
                    """;
            final String transitiveLt = """
                    mid\tsid
                    1\tnull
                    2\t2
                    3\tnull
                    4\t4
                    5\t5
                    6\tnull
                    7\tnull
                    8\t7
                    """;
            assertAsOfAndLtSymbolKeyJoinVariants(
                    "m.s1 = s.a AND m.S1 = s.b AND m.v1 = s.b AND m.k1 = s.k1",
                    transitiveAsOf,
                    transitiveFilteredAsOf,
                    transitiveLt,
                    false,
                    true
            );
            assertAsOfAndLtSymbolKeyJoinVariants(
                    "m.v1 = s.b AND m.S1 = s.b AND m.s1 = s.a AND m.k1 = s.k1",
                    transitiveAsOf,
                    transitiveFilteredAsOf,
                    transitiveLt,
                    true,
                    true
            );

            // 3. Mixed shared component plus separate multi-partner pure-SYMBOL component (x1=b, X1=c).
            final String multiPartnerAsOf = """
                    mid\tsid
                    1\t3
                    2\t2
                    3\tnull
                    4\t4
                    5\t5
                    6\tnull
                    7\t7
                    8\t7
                    """;
            final String multiPartnerFilteredAsOf = """
                    mid\tsid
                    1\t3
                    2\t2
                    3\tnull
                    4\t4
                    5\t5
                    6\tnull
                    7\t2
                    8\t2
                    """;
            final String multiPartnerLt = """
                    mid\tsid
                    1\tnull
                    2\t2
                    3\tnull
                    4\t4
                    5\t5
                    6\tnull
                    7\t7
                    8\t7
                    """;
            assertAsOfAndLtSymbolKeyJoinVariants(
                    "m.s1 = s.a AND m.v1 = s.a AND m.x1 = s.b AND m.X1 = s.c",
                    multiPartnerAsOf,
                    multiPartnerFilteredAsOf,
                    multiPartnerLt,
                    true,
                    true
            );

            // 4. Duplicate identical pair (same master and slave column in two letter cases).
            assertAsOfAndLtSymbolKeyJoinVariants(
                    "m.s1 = s.a AND m.S1 = s.a AND m.k1 = s.k1",
                    """
                            mid\tsid
                            1\t3
                            2\t6
                            3\t7
                            4\t4
                            5\t5
                            6\tnull
                            7\tnull
                            8\t7
                            """,
                    """
                            mid\tsid
                            1\t3
                            2\t6
                            3\t6
                            4\t4
                            5\t5
                            6\tnull
                            7\tnull
                            8\t6
                            """,
                    """
                            mid\tsid
                            1\tnull
                            2\t2
                            3\t7
                            4\t4
                            5\t5
                            6\tnull
                            7\tnull
                            8\t7
                            """,
                    false,
                    false
            );

            // 5. Single-key ASOF join and all-disqualified multi-key ASOF join (no symbolKeyJoin).
            assertQuery("SELECT m.id mid, s.id sid FROM m ASOF JOIN s ON m.s1 = s.a")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("AsOf Join Fast")
                    .withPlanNotContaining("symbolKeyJoin")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.a")
                    .returns("""
                            mid\tsid
                            1\t3
                            2\t6
                            3\t7
                            4\t4
                            5\t5
                            6\tnull
                            7\t7
                            8\t7
                            """);
            assertQuery("SELECT m.id mid, s.id sid FROM m ASOF JOIN s ON m.s1 = s.a AND m.v1 = s.a")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("AsOf Join Fast", "keyCheck: s1=v1")
                    .withPlanNotContaining("symbolKeyJoin")
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.a AND m.v1 = s.a")
                    .returns("""
                            mid\tsid
                            1\t3
                            2\t6
                            3\tnull
                            4\t4
                            5\t5
                            6\tnull
                            7\t7
                            8\t7
                            """);
        });
    }

    @Test
    public void testWideMultiPartnerSymbolKeysCompactIndices() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_wide_sym (ts TIMESTAMP, sym SYMBOL, other_sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            // Row 0 assigns sym('x')=0 and other_sym('y')=0 so rows 1..2 hold 'y' with differing raw IDs (1 vs 0).
            execute("""
                    INSERT INTO t_wide_sym VALUES
                        ('2025-01-01T00:00:00.000000Z', 'x', 'y'),
                        ('2025-01-01T00:01:00.000000Z', 'y', 'y'),
                        ('2025-01-01T00:02:00.000000Z', 'y', 'y'),
                        ('2025-01-01T00:03:00.000000Z', NULL, NULL)
                    """);

            // Mixed-case C=2_000 with P=33 (old sparse index 65_999 -> wrapped +463) and P=43 (85_999 -> +20_463),
            // with shared slave key s.s0 positioned last after right-to-left AND processing.
            // Keep SELECT s.ts, m.* outermost so column pruning retains all 2_000 master columns.
            for (int p : new int[]{33, 43}) {
                final StringBuilder sql = new StringBuilder();
                sql.append("SELECT s.ts sts, m.* FROM (SELECT ts");
                for (int i = 1; i < 1998; i++) {
                    sql.append(", other_sym c").append(i);
                }
                sql.append(", other_sym, sym symkeyname FROM t_wide_sym) m ASOF JOIN (SELECT ts");
                for (int i = 0; i < p; i++) {
                    sql.append(", sym s").append(i);
                }
                sql.append(" FROM t_wide_sym) s ON (");
                for (int i = 0; i < p; i++) {
                    if (i > 0) {
                        sql.append(" AND ");
                    }
                    final String variant = symbolCaseVariant("symkeyname", i);
                    if (i == 0) {
                        sql.append("m.").append(variant).append(" = s.s0 AND m.other_sym = s.s0");
                    } else {
                        sql.append("m.").append(variant).append(" = s.s").append(i);
                    }
                }
                sql.append(')');
                assertWideJoinMatches(sql.toString(), 2_001, 4, 3, "AsOf Join Fast", "keyCheck: symkeyname=other_sym");
            }

            // Pure-lowercase interleaved pairs on ASOF and LT joins:
            // C=500, P=66 (old sparse index 32_999 -> -32_537) and C=2_000, P=17 (33_999 -> -31_537).
            for (int[] cp : new int[][]{{500, 66}, {2_000, 17}}) {
                final int colCount = cp[0];
                final int p = cp[1];
                for (boolean isLt : new boolean[]{false, true}) {
                    final StringBuilder sql = new StringBuilder();
                    sql.append("SELECT s.ts sts, m.* FROM (SELECT ts");
                    for (int i = 0; i < p; i++) {
                        sql.append(", sym k").append(i);
                    }
                    for (int i = p + 1; i < colCount - 1; i++) {
                        sql.append(", other_sym c").append(i);
                    }
                    sql.append(", sym symkeyname FROM t_wide_sym) m ")
                            .append(isLt ? "LT JOIN" : "ASOF JOIN")
                            .append(" (SELECT ts");
                    for (int i = 0; i < p; i++) {
                        sql.append(", sym s").append(i);
                    }
                    sql.append(" FROM t_wide_sym) s ON (");
                    for (int i = 0; i < p; i++) {
                        if (i > 0) {
                            sql.append(" AND ");
                        }
                        sql.append("m.k").append(i).append(" = s.s").append(i)
                                .append(" AND m.symkeyname = s.s").append(i);
                    }
                    sql.append(')');
                    assertWideJoinMatches(sql.toString(), colCount + 1, 4, isLt ? 1 : 4, "symbolKeyJoin: true");
                }
            }
        });
    }

    @Test
    public void testAsOfJoinOnNullDeclaredSlaveTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (l LONG, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        (1, 42, '2024-01-01T01:00:00.000000Z'),
                        (2, 42, '2024-01-01T02:00:00.000000Z'),
                        (3, 42, '2024-01-01T03:00:00.000000Z')
                    """);
            final String[] slaves = {
                    "SELECT min(ts) r, 42 k FROM t WHERE l > 1000",
                    "SELECT NULL::TIMESTAMP r, 42 k FROM long_sequence(1)",
                    "SELECT CASE WHEN x = 1 THEN NULL ELSE (x * 3_600_000_000)::TIMESTAMP END r, 42 k FROM long_sequence(3)"
            };
            for (String join : new String[]{"ASOF", "LT"}) {
                for (String slave : slaves) {
                    for (String keys : new String[]{"", " ON (k)"}) {
                        for (boolean isFullFat : new boolean[]{false, true}) {
                            assertQuery("SELECT t.l, x.k FROM t " + join + " JOIN ((" + slave + ") TIMESTAMP(r)) x" + keys)
                                    .noLeakCheck()
                                    .fullFatJoins(isFullFat)
                                    .failsWith("designated timestamp column cannot be NULL");
                        }
                    }
                }
            }
            for (String keys : new String[]{"", " ON (k)"}) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    assertQuery("SELECT t.l, x.k FROM t ASOF JOIN ((SELECT min(ts) r, 42 k FROM t) TIMESTAMP(r)) x" + keys)
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    l\tk
                                    1\t42
                                    2\t42
                                    3\t42
                                    """);
                    assertQuery("SELECT t.l, x.k FROM t LT JOIN ((SELECT min(ts) r, 42 k FROM t) TIMESTAMP(r)) x" + keys)
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    l\tk
                                    1\tnull
                                    2\t42
                                    3\t42
                                    """);
                }
            }
        });
    }

    @Test
    public void testAsOfJoinOnNullSymbolKeys() throws Exception {
        assertMemoryLeak(() -> {
            final String expected = """
                    tag\thi\tlo
                    AA\t315515118\t315515118
                    BB\t-727724771\t-727724771
                    \t-948263339\t-948263339
                    \t592859671\t592859671
                    AA\t-847531048\t-847531048
                    BB\t-2041844972\t-2041844972
                    BB\t-1575378703\t-1575378703
                    BB\t1545253512\t1545253512
                    AA\t1573662097\t1573662097
                    AA\t339631474\t339631474
                    """;
            executeWithRewriteTimestamp(
                    """
                            create table tab (
                                tag symbol index,
                                seq int,
                                ts timestamp
                            ) timestamp(ts) partition by DAY""",
                    leftTableTimestampType.getTypeName()
            );
            assertQuery("select a.tag, a.seq hi, b.seq lo from tab a asof join tab b on (tag)")
                    .noRandomAccess()
                    .expectSize()
                    .returns("tag\thi\tlo\n");
            execute("""
                    insert into tab select * from (select rnd_symbol('AA', 'BB', null) tag,\s
                            rnd_int() seq,\s
                            timestamp_sequence(172800000000, 360000000) ts\s
                        from long_sequence(10)) timestamp (ts)"""
            );
            assertQuery("select a.tag, a.seq hi, b.seq lo from tab a asof join tab b on (tag)")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);

            execute("create table tab2 as (select * from tab where tag is not null)");
            assertQuery("select a.tag, a.seq hi, b.seq lo from tab a asof join tab2 b on (tag)")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            tag\thi\tlo
                            AA\t315515118\t315515118
                            BB\t-727724771\t-727724771
                            \t-948263339\tnull
                            \t592859671\tnull
                            AA\t-847531048\t-847531048
                            BB\t-2041844972\t-2041844972
                            BB\t-1575378703\t-1575378703
                            BB\t1545253512\t1545253512
                            AA\t1573662097\t1573662097
                            AA\t339631474\t339631474
                            """);
        });
    }

    @Test
    public void testAsOfJoinOnSlaveSymbolSharedBySymbolAndStringColumns() throws Exception {
        // sl.sy pairs with the SYMBOL m.sy and with the STRING m.s. The SYMBOL-SYMBOL key could
        // compare symbol ids, but sl.sy needs one encoding, so the join compares both keys as strings.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, sy SYMBOL, s STRING, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO m VALUES (1, 'A', 'A', 10::TIMESTAMP), (2, 'A', 'B', 20::TIMESTAMP), (3, 'C', 'C', 30::TIMESTAMP)");
            execute("CREATE TABLE sl (id INT, sy SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO sl VALUES (10, 'A', 1::TIMESTAMP), (20, 'B', 2::TIMESTAMP)");

            final String expected = """
                    id\tid1
                    1\t10
                    2\tnull
                    3\tnull
                    """;
            final String expectedMatched = """
                    id\tid1
                    1\t10
                    """;
            final String[] onClauses = {"m.sy = sl.sy AND m.s = sl.sy", "m.s = sl.sy AND m.sy = sl.sy"};
            for (String join : new String[]{"ASOF", "LT"}) {
                final String[] hints = join.equals("ASOF")
                        ? new String[]{"", "/*+ asof_linear(m sl) */ ", "/*+ asof_dense(m sl) */ "}
                        : new String[]{""};
                for (String hint : hints) {
                    for (String on : onClauses) {
                        final String query = "SELECT " + hint + "m.id, sl.id FROM m " + join + " JOIN sl ON " + on;
                        assertQuery(query)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns(expected);
                        assertQuery(query + " WHERE sl.id IS NOT NULL")
                                .noLeakCheck()
                                .noRandomAccess()
                                .returns(expectedMatched);
                        assertQuery(query)
                                .noLeakCheck()
                                .fullFatJoins()
                                .noRandomAccess()
                                .expectSize()
                                .returns(expected);
                    }
                }
            }
            assertQuery("SELECT m.id, sl.id FROM m SPLICE JOIN sl ON m.sy = sl.sy AND m.s = sl.sy")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tid1
                            null\t10
                            null\t20
                            1\t10
                            2\tnull
                            3\tnull
                            """);
        });
    }

    @Test
    public void testAsOfJoinOnTimestampKeyComparedWithNanosKeepsNull() throws Exception {
        // A key of a TIMESTAMP and a TIMESTAMP_NS column compares nanoseconds, and the record copier
        // converts the TIMESTAMP column, of the right side or of the left side. NULL matches NULL and
        // 1970-01-01 matches 1970-01-01, as in a key of two TIMESTAMP columns (#7757).
        assertMemoryLeak(() -> {
            createMixedTimestampKeyTables();
            for (String on : new String[]{"t.n = p.a", "p.a = t.n"}) {
                assertMixedTimestampKeyJoins("p", on, TS_KEY_MASTER_NANOS_ROWS, false);
                assertQuery("SELECT t.id, p.pid, p.a FROM t SPLICE JOIN p ON " + on)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(spliceRows("p", TS_KEY_MASTER_NANOS_ROWS));
            }
            for (String on : new String[]{"t.m = pn.a", "pn.a = t.m"}) {
                assertMixedTimestampKeyJoins("pn", on, TS_KEY_SLAVE_NANOS_ROWS, false);
                assertQuery("SELECT t.id, pn.pid, pn.a FROM t SPLICE JOIN pn ON " + on)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(spliceRows("pn", TS_KEY_SLAVE_NANOS_ROWS));
            }
        });
    }

    @Test
    public void testAsOfJoinOnRedesignatedTableSlave() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT x v, (x * 43_200_000_000)::TIMESTAMP ts, (x * 43_200_000_000 + 172_800_000_000)::TIMESTAMP ts2 FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS (SELECT x l, (x * 43_200_000_000 + 100_000_000_000)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] slaves = {"s TIMESTAMP(ts2)", "(SELECT v, ts2, ts FROM s) TIMESTAMP(ts2)", "(SELECT v, ts2 FROM s) TIMESTAMP(ts2)"};
            for (String join : new String[]{"ASOF", "LT"}) {
                for (String slave : slaves) {
                    assertQuery("SELECT m.l, x.v, x.ts2 FROM m " + join + " JOIN (" + slave + ") x")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    l\tv\tts2
                                    1\tnull\t
                                    2\tnull\t
                                    3\t1\t1970-01-03T12:00:00.000000Z
                                    4\t2\t1970-01-04T00:00:00.000000Z
                                    5\t3\t1970-01-04T12:00:00.000000Z
                                    6\t4\t1970-01-05T00:00:00.000000Z
                                    7\t5\t1970-01-05T12:00:00.000000Z
                                    8\t6\t1970-01-06T00:00:00.000000Z
                                    9\t7\t1970-01-06T12:00:00.000000Z
                                    10\t8\t1970-01-07T00:00:00.000000Z
                                    """);
                }
            }
            assertQuery("SELECT m.l, x.v FROM m ASOF JOIN s x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("AsOf Join Fast")
                    .withBatchPlanContaining("Asof Join Frame Lookup")
                    .returns("""
                            l\tv
                            1\t3
                            2\t4
                            3\t5
                            4\t6
                            5\t7
                            6\t8
                            7\t9
                            8\t10
                            9\t10
                            10\t10
                            """);
        });
    }

    @Test
    public void testAsOfJoinOnSlaveWithoutDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT x v, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(10))");
            execute("CREATE TABLE m AS (SELECT x l, (x * 3_600_000_000 + 1_800_000_000)::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String join : new String[]{"ASOF", "LT"}) {
                assertQuery("SELECT m.l, x.v FROM m " + join + " JOIN (s TIMESTAMP(ts)) x")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(join.equals("ASOF") ? "AsOf Join Fast" : "Lt Join Fast")
                        .withBatchPlanContaining(join.equals("ASOF") ? "Asof Join Frame Lookup" : "Lt Join Frame Lookup")
                        .returns("""
                                l\tv
                                1\t1
                                2\t2
                                3\t3
                                4\t4
                                5\t5
                                """);
            }
        });
    }

    @Test
    public void testAsOfJoinOnTripleSymbolKey() throws Exception {
        // Several master rows share a timestamp here and the query does not order within a
        // timestamp, so the result order follows physical row order - which the composite
        // round-trip changes when it relocates a cut range to the tail.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            try (SqlCompiler _ = engine.getSqlCompiler()) {
                executeWithRewriteTimestamp(
                        """
                                CREATE TABLE bids (
                                    stock SYMBOL,
                                    exchange SYMBOL,
                                    market SYMBOL,
                                    ts #TIMESTAMP,
                                    i INT,
                                    rating SYMBOL
                                ) TIMESTAMP(ts) PARTITION BY DAY
                                """,
                        leftTableTimestampType.getTypeName()
                );
                executeWithRewriteTimestamp(
                        """
                                CREATE TABLE asks (
                                    stock SYMBOL,
                                    exchange SYMBOL,
                                    market SYMBOL,
                                    ts #TIMESTAMP,
                                    i INT,
                                    rating SYMBOL
                                ) TIMESTAMP(ts) PARTITION BY DAY
                                """,
                        rightTableTimestampType.getTypeName()
                );

                execute("""
                        INSERT INTO bids VALUES
                            ('AAPL', 'NASDAQ', 'US', '2000-01-01T00:00:00.000000Z', 1, 'GOOD'),
                            ('AAPL', 'NASDAQ', 'US', '2001-01-01T00:00:00.000000Z', 2, 'GOOD'),
                            ('AAPL', 'NASDAQ', 'US', '2002-01-01T00:00:00.000000Z', 3, 'SCAM'),
                            ('AAPL', 'NASDAQ', 'EU', '2000-01-01T00:00:00.000000Z', 4, 'SCAM'),
                            ('AAPL', 'NASDAQ', 'EU', '2001-01-01T00:00:00.000000Z', 5, 'EXCELLENT'),
                            ('AAPL', 'LSE', 'UK', '2000-01-01T00:00:00.000000Z', 6, 'SCAM'),
                            ('AAPL', 'LSE', 'UK', '2001-01-01T00:00:00.000000Z', 7, 'GOOD'),
                            ('AAPL', 'LSE', 'UK', '2002-01-01T00:00:00.000000Z', 8, 'GOOD'),
                            ('MSFT', 'NASDAQ', 'US', '2000-01-01T00:00:00.000000Z', 9, 'GOOD'),
                            ('MSFT', 'NASDAQ', 'US', '2001-01-01T00:00:00.000000Z', 10, 'GOOD'),
                            ('MSFT', 'NASDAQ', 'US', '2002-01-01T00:00:00.000000Z', 11, 'SCAM'),
                            ('MSFT', 'LSE', 'UK', '2000-01-01T00:00:00.000000Z', 12, 'UNKNOWN'),
                            ('MSFT', 'LSE', 'UK', '2001-01-01T00:00:00.000000Z', 13, 'GOOD')
                        """
                );

                execute("""
                        INSERT INTO asks VALUES
                            ('AAPL', 'NASDAQ', 'US', '2000-01-01T00:00:00.000000Z', 1, 'GOOD'),
                            ('AAPL', 'NASDAQ', 'US', '2001-01-01T00:00:00.000000Z', 2, 'EXCELLENT'),
                            ('AAPL', 'NASDAQ', 'US', '2002-01-01T00:00:00.000000Z', 3, 'EXCELLENT'),
                            ('AAPL', 'NASDAQ', 'EU', '2000-01-01T00:00:00.000000Z', 4, 'EXCELLENT'),
                            ('AAPL', 'NASDAQ', 'EU', '2001-01-01T00:00:00.000000Z', 5, 'EXCELLENT'),
                            ('AAPL', 'LSE', 'UK', '2000-01-01T00:00:00.000000Z', 6, 'SCAM'),
                            ('AAPL', 'LSE', 'UK', '2001-01-01T00:00:00.000000Z', 7, 'EXCELLENT'),
                            ('AAPL', 'LSE', 'UK', '2002-01-01T00:00:00.000000Z', 8, 'GOOD'),
                            ('MSFT', 'NASDAQ', 'US', '2000-01-01T00:00:00.000000Z', 9, 'EXCELLENT'),
                            ('MSFT', 'NASDAQ', 'US', '2001-01-01T00:00:00.000000Z', 10, 'GOOD'),
                            ('MSFT', 'NASDAQ', 'US', '2002-01-01T00:00:00.000000Z', 11, 'EXCELLENT'),
                            ('MSFT', 'LSE', 'UK', '2000-01-01T00:00:00.000000Z', 12, 'GOOD'),
                            ('MSFT', 'LSE', 'UK', '2001-01-01T00:00:00.000000Z', 13, 'SCAM')
                        """
                );

                String queryBody = " * FROM bids ASOF JOIN asks ON (stock, exchange, market)";
                String queryWithoutHint = "SELECT" + queryBody;
                String queryWithDenseHint = "SELECT /*+ asof_dense(bids asks) */" + queryBody;

                String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
                String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());
                String expected = String.format("""
                        stock\texchange\tmarket\tts\ti\trating\tstock1\texchange1\tmarket1\tts1\ti1\trating1
                        AAPL\tNASDAQ\tUS\t2000-01-01T00:00:00.000000%1$s\t1\tGOOD\tAAPL\tNASDAQ\tUS\t2000-01-01T00:00:00.000000%2$s\t1\tGOOD
                        AAPL\tNASDAQ\tEU\t2000-01-01T00:00:00.000000%1$s\t4\tSCAM\tAAPL\tNASDAQ\tEU\t2000-01-01T00:00:00.000000%2$s\t4\tEXCELLENT
                        AAPL\tLSE\tUK\t2000-01-01T00:00:00.000000%1$s\t6\tSCAM\tAAPL\tLSE\tUK\t2000-01-01T00:00:00.000000%2$s\t6\tSCAM
                        MSFT\tNASDAQ\tUS\t2000-01-01T00:00:00.000000%1$s\t9\tGOOD\tMSFT\tNASDAQ\tUS\t2000-01-01T00:00:00.000000%2$s\t9\tEXCELLENT
                        MSFT\tLSE\tUK\t2000-01-01T00:00:00.000000%1$s\t12\tUNKNOWN\tMSFT\tLSE\tUK\t2000-01-01T00:00:00.000000%2$s\t12\tGOOD
                        AAPL\tNASDAQ\tUS\t2001-01-01T00:00:00.000000%1$s\t2\tGOOD\tAAPL\tNASDAQ\tUS\t2001-01-01T00:00:00.000000%2$s\t2\tEXCELLENT
                        AAPL\tNASDAQ\tEU\t2001-01-01T00:00:00.000000%1$s\t5\tEXCELLENT\tAAPL\tNASDAQ\tEU\t2001-01-01T00:00:00.000000%2$s\t5\tEXCELLENT
                        AAPL\tLSE\tUK\t2001-01-01T00:00:00.000000%1$s\t7\tGOOD\tAAPL\tLSE\tUK\t2001-01-01T00:00:00.000000%2$s\t7\tEXCELLENT
                        MSFT\tNASDAQ\tUS\t2001-01-01T00:00:00.000000%1$s\t10\tGOOD\tMSFT\tNASDAQ\tUS\t2001-01-01T00:00:00.000000%2$s\t10\tGOOD
                        MSFT\tLSE\tUK\t2001-01-01T00:00:00.000000%1$s\t13\tGOOD\tMSFT\tLSE\tUK\t2001-01-01T00:00:00.000000%2$s\t13\tSCAM
                        AAPL\tLSE\tUK\t2002-01-01T00:00:00.000000%1$s\t8\tGOOD\tAAPL\tLSE\tUK\t2002-01-01T00:00:00.000000%2$s\t8\tGOOD
                        MSFT\tNASDAQ\tUS\t2002-01-01T00:00:00.000000%1$s\t11\tSCAM\tMSFT\tNASDAQ\tUS\t2002-01-01T00:00:00.000000%2$s\t11\tEXCELLENT
                        AAPL\tNASDAQ\tUS\t2002-01-01T00:00:00.000000%1$s\t3\tSCAM\tAAPL\tNASDAQ\tUS\t2002-01-01T00:00:00.000000%2$s\t3\tEXCELLENT
                        """, leftSuffix, rightSuffix);
                assertQuery(queryWithoutHint)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                assertQuery(queryWithDenseHint)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);

                printSql("EXPLAIN " + queryWithoutHint);
                if (isBatchEngine()) {
                    // BATCH renders all three symbol equalities under Asof Join Frame Lookup.
                    TestUtils.assertContains(sink, "Asof Join Frame Lookup");
                    TestUtils.assertContains(sink, "bids.stock = asks.stock");
                    TestUtils.assertContains(sink, "bids.exchange = asks.exchange");
                    TestUtils.assertContains(sink, "bids.market = asks.market");
                } else {
                    TestUtils.assertContains(sink, "AsOf Join Fast");
                }
                printSql("EXPLAIN " + queryWithDenseHint);
                if (isBatchEngine()) {
                    // Batch engine ignores legacy asof_dense hints and uses Asof Join Frame Lookup.
                    TestUtils.assertContains(sink, "Asof Join Frame Lookup");
                } else {
                    TestUtils.assertContains(sink, "AsOf Join Dense");
                }
            }
        });
    }

    @Test
    public void testAsOfJoinOnTripleSymbolKeyLastKeyMissing() throws Exception {
        // Several master rows share a timestamp here and the query does not order within a
        // timestamp, so the result order follows physical row order - which the composite
        // round-trip changes when it relocates a cut range to the tail.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            try (SqlCompiler _ = engine.getSqlCompiler()) {
                executeWithRewriteTimestamp(
                        "CREATE TABLE bids (stock SYMBOL, exchange SYMBOL, market SYMBOL, ts #TIMESTAMP, i INT, rating STRING) TIMESTAMP(ts) PARTITION BY DAY",
                        leftTableTimestampType.getTypeName()
                );
                executeWithRewriteTimestamp(
                        "CREATE TABLE asks (stock SYMBOL, exchange SYMBOL, market SYMBOL, ts #TIMESTAMP, i INT, rating STRING) TIMESTAMP(ts) PARTITION BY DAY",
                        rightTableTimestampType.getTypeName()
                );

                execute("INSERT INTO bids VALUES " +
                        "('AAPL', 'NASDAQ', 'ASIA', '2000-01-01T00:00:00.000000Z', 1, 'GOOD')," +
                        "('AAPL', 'NASDAQ', 'US', '2001-01-01T00:00:00.000000Z', 2, 'GOOD')," +
                        "(null, 'NASDAQ', 'US', '2002-01-01T00:00:00.000000Z', 3, 'SCAM')," +
                        "('AAPL', 'NASDAQ', 'EU', '2000-01-01T00:00:00.000000Z', 4, 'SCAM')," +
                        "('AAPL', 'NASDAQ', 'EU', '2001-01-01T00:00:00.000000Z', 5, 'EXCELLENT')," +
                        "('AAPL', 'LSE', 'UK', '2000-01-01T00:00:00.000000Z', 6, 'SCAM')," +
                        "('AAPL', 'LSE', 'UK', '2001-01-01T00:00:00.000000Z', 7, 'GOOD')," +
                        "('AAPL', 'LSE', 'UK', '2002-01-01T00:00:00.000000Z', 8, 'GOOD')," +
                        "('MSFT', 'FRA', 'US', '2000-01-01T00:00:00.000000Z', 9, 'GOOD')," +
                        "('MSFT', 'NASDAQ', 'US', '2001-01-01T00:00:00.000000Z', 10, 'GOOD')," +
                        "('MSFT', 'NASDAQ', 'US', '2002-01-01T00:00:00.000000Z', 11, 'SCAM')," +
                        "('QDB', 'LSE', 'UK', '2000-01-01T00:00:00.000000Z', 12, 'UNKNOWN')," +
                        "('MSFT', 'LSE', null, '2001-01-01T00:00:00.000000Z', 13, 'GOOD')"
                );

                execute("INSERT INTO asks VALUES " +
                        "('AAPL', 'NASDAQ', 'US', '2000-01-01T00:00:00.000000Z', 1, 'GOOD')," +
                        "('AAPL', 'NASDAQ', 'US', '2001-01-01T00:00:00.000000Z', 2, 'EXCELLENT')," +
                        "('AAPL', 'NASDAQ', 'US', '2002-01-01T00:00:00.000000Z', 3, 'EXCELLENT')," +
                        "('AAPL', 'NASDAQ', 'EU', '2000-01-01T00:00:00.000000Z', 4, 'EXCELLENT')," +
                        "('AAPL', 'NASDAQ', 'EU', '2001-01-01T00:00:00.000000Z', 5, 'EXCELLENT')," +
                        "('AAPL', 'LSE', 'UK', '2000-01-01T00:00:00.000000Z', 6, 'SCAM')," +
                        "('AAPL', 'LSE', 'UK', '2001-01-01T00:00:00.000000Z', 7, 'EXCELLENT')," +
                        "('AAPL', 'LSE', 'UK', '2002-01-01T00:00:00.000000Z', 8, 'GOOD')," +
                        "('MSFT', 'NASDAQ', 'US', '2000-01-01T00:00:00.000000Z', 9, 'EXCELLENT')," +
                        "('MSFT', 'NASDAQ', 'US', '2001-01-01T00:00:00.000000Z', 10, 'GOOD')," +
                        "('MSFT', 'NASDAQ', 'US', '2002-01-01T00:00:00.000000Z', 11, 'EXCELLENT')," +
                        "('MSFT', 'LSE', 'UK', '2000-01-01T00:00:00.000000Z', 12, 'GOOD')," +
                        "('MSFT', 'LSE', 'UK', '2001-01-01T00:00:00.000000Z', 13, 'SCAM')"
                );

                String query = "SELECT * FROM bids ASOF JOIN asks ON (stock, rating, exchange, market)";
                String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
                String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());
                String expected = String.format("""
                        stock\texchange\tmarket\tts\ti\trating\tstock1\texchange1\tmarket1\tts1\ti1\trating1
                        AAPL\tNASDAQ\tASIA\t2000-01-01T00:00:00.000000%1$s\t1\tGOOD\t\t\t\t\tnull\t
                        AAPL\tNASDAQ\tEU\t2000-01-01T00:00:00.000000%1$s\t4\tSCAM\t\t\t\t\tnull\t
                        AAPL\tLSE\tUK\t2000-01-01T00:00:00.000000%1$s\t6\tSCAM\tAAPL\tLSE\tUK\t2000-01-01T00:00:00.000000%2$s\t6\tSCAM
                        MSFT\tFRA\tUS\t2000-01-01T00:00:00.000000%1$s\t9\tGOOD\t\t\t\t\tnull\t
                        QDB\tLSE\tUK\t2000-01-01T00:00:00.000000%1$s\t12\tUNKNOWN\t\t\t\t\tnull\t
                        AAPL\tNASDAQ\tUS\t2001-01-01T00:00:00.000000%1$s\t2\tGOOD\tAAPL\tNASDAQ\tUS\t2000-01-01T00:00:00.000000%2$s\t1\tGOOD
                        AAPL\tNASDAQ\tEU\t2001-01-01T00:00:00.000000%1$s\t5\tEXCELLENT\tAAPL\tNASDAQ\tEU\t2001-01-01T00:00:00.000000%2$s\t5\tEXCELLENT
                        AAPL\tLSE\tUK\t2001-01-01T00:00:00.000000%1$s\t7\tGOOD\t\t\t\t\tnull\t
                        MSFT\tNASDAQ\tUS\t2001-01-01T00:00:00.000000%1$s\t10\tGOOD\tMSFT\tNASDAQ\tUS\t2001-01-01T00:00:00.000000%2$s\t10\tGOOD
                        MSFT\tLSE\t\t2001-01-01T00:00:00.000000%1$s\t13\tGOOD\t\t\t\t\tnull\t
                        AAPL\tLSE\tUK\t2002-01-01T00:00:00.000000%1$s\t8\tGOOD\tAAPL\tLSE\tUK\t2002-01-01T00:00:00.000000%2$s\t8\tGOOD
                        MSFT\tNASDAQ\tUS\t2002-01-01T00:00:00.000000%1$s\t11\tSCAM\t\t\t\t\tnull\t
                        \tNASDAQ\tUS\t2002-01-01T00:00:00.000000%1$s\t3\tSCAM\t\t\t\t\tnull\t
                        """, leftSuffix, rightSuffix);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testAsOfJoinOutOfRangeTimestampKeysDoNotWrap() throws Exception {
        // Out-of-range TIMESTAMP keys (2^61 micros wrapping to 0 in 64-bit nanos, 2^60 micros
        // wrapping to LONG_NULL, 9999-12-31 wrapping to -4852116231933723624 nanos, and 1 micro
        // past TIMESTAMP_NS bounds) must never wrap to match wrong rows in ASOF, LT, SPLICE,
        // HORIZON, or hash joins, with or without shared keys, WHERE clauses, or bind variables.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ma (id INT, t1 TIMESTAMP, t2 TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE sb (v INT, t TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO ma VALUES
                        (1, 2305843009213693952::TIMESTAMP, 0::TIMESTAMP_NS, '2024-01-01T00:00:01Z'),
                        (2, 0::TIMESTAMP, 0::TIMESTAMP_NS, '2024-01-01T00:00:02Z'),
                        (3, 1152921504606846976::TIMESTAMP, NULL, '2024-01-01T00:00:03Z'),
                        (4, NULL, NULL, '2024-01-01T00:00:04Z'),
                        (5, (-9223372036854775)::TIMESTAMP, (-9223372036854775000)::TIMESTAMP_NS, '2024-01-01T00:00:05Z'),
                        (6, 9223372036854775::TIMESTAMP, 9223372036854775000::TIMESTAMP_NS, '2024-01-01T00:00:06Z'),
                        (7, (-9223372036854776)::TIMESTAMP, 9223372036854775616::TIMESTAMP_NS, '2024-01-01T00:00:07Z'),
                        (8, 9223372036854776::TIMESTAMP, (-9223372036854775616)::TIMESTAMP_NS, '2024-01-01T00:00:08Z')
                    """);
            execute("""
                    INSERT INTO sb VALUES
                        (10, 0::TIMESTAMP, '2024-01-01T00:00:00.500000Z'),
                        (20, 0::TIMESTAMP, '2024-01-01T00:00:01.500000Z'),
                        (30, NULL, '2024-01-01T00:00:02.500000Z'),
                        (50, (-9223372036854775)::TIMESTAMP, '2024-01-01T00:00:04.500000Z'),
                        (60, 9223372036854775::TIMESTAMP, '2024-01-01T00:00:05.500000Z')
                    """);

            final String expectedAll = """
                    id\tv
                    1\tnull
                    2\t20
                    3\tnull
                    4\t30
                    5\t50
                    6\t60
                    7\tnull
                    8\tnull
                    """;
            final String expectedWhere = """
                    id\tv
                    2\t20
                    4\t30
                    5\t50
                    6\t60
                    """;

            for (String on : new String[]{"a.t1 = b.t AND a.t2 = b.t", "a.t2 = b.t AND a.t1 = b.t"}) {
                // ASOF Fast, Light (linear), Dense, and Full-Fat (forced and UNION ALL)
                for (String hint : new String[]{"", "/*+ asof_linear(a b) */ ", "/*+ asof_dense_search(a b) */ "}) {
                    assertQuery("SELECT " + hint + "a.id, b.v FROM ma a ASOF JOIN sb b ON " + on)
                            .noLeakCheck().noRandomAccess().expectSize().returns(expectedAll);
                    assertQuery("SELECT " + hint + "a.id, b.v FROM ma a ASOF JOIN sb b ON " + on + " WHERE b.v > 0")
                            .noLeakCheck().noRandomAccess().returns(expectedWhere);
                }
                assertQuery("SELECT a.id, b.v FROM ma a ASOF JOIN sb b ON " + on)
                        .noLeakCheck().noRandomAccess().expectSize().fullFatJoins().returns(expectedAll);
                assertQuery("SELECT a.id, b.v FROM ma a ASOF JOIN ((SELECT * FROM sb UNION ALL SELECT * FROM sb WHERE 1 = 0) TIMESTAMP(ts)) b ON " + on)
                        .noLeakCheck().noRandomAccess().expectSize().returns(expectedAll);

                // LT Light and Full-Fat
                assertQuery("SELECT a.id, b.v FROM ma a LT JOIN sb b ON " + on)
                        .noLeakCheck().noRandomAccess().expectSize().returns(expectedAll);
                assertQuery("SELECT a.id, b.v FROM ma a LT JOIN sb b ON " + on + " WHERE b.v > 0")
                        .noLeakCheck().noRandomAccess().returns(expectedWhere);
                assertQuery("SELECT a.id, b.v FROM ma a LT JOIN sb b ON " + on)
                        .noLeakCheck().noRandomAccess().expectSize().fullFatJoins().returns(expectedAll);

                // Bind variable (PG prepared statement path)
                bindVariableService.clear();
                bindVariableService.setInt(0, 0);
                assertQuery("SELECT a.id, b.v FROM ma a ASOF JOIN sb b ON " + on + " WHERE b.v > $1")
                        .noLeakCheck().noRandomAccess().returns(expectedWhere);
                assertQuery("SELECT a.id, b.v FROM ma a LT JOIN sb b ON " + on + " WHERE b.v > $1")
                        .noLeakCheck().noRandomAccess().returns(expectedWhere);
                bindVariableService.clear();

                // HORIZON (single- and multi-slave)
                assertQuery("SELECT a.id, first(b.v) v FROM ma a HORIZON JOIN sb b ON " + on + " LIST (0s) AS h ORDER BY a.id")
                        .noLeakCheck().expectSize().returns(expectedAll);
                assertQuery("SELECT a.id, first(b.v) v1, first(c.v) v2 FROM ma a HORIZON JOIN sb b ON " + on
                        + " HORIZON JOIN sb c ON " + on.replace("b.", "c.") + " LIST (0s) AS h ORDER BY a.id")
                        .noLeakCheck().expectSize().returns("""
                                id\tv1\tv2
                                1\tnull\tnull
                                2\t20\t20
                                3\tnull\tnull
                                4\t30\t30
                                5\t50\t50
                                6\t60\t60
                                7\tnull\tnull
                                8\tnull\tnull
                                """);
            }

            // SPLICE JOIN on the exact D1 2-row trigger (row 1 must not match 10 or 20)
            execute("CREATE TABLE ma2 AS (SELECT * FROM ma WHERE id <= 2) TIMESTAMP(ts)");
            execute("CREATE TABLE sb2 AS (SELECT * FROM sb WHERE v <= 20) TIMESTAMP(ts)");
            assertQuery("SELECT a.id, b.v FROM ma2 a SPLICE JOIN sb2 b ON a.t1 = b.t AND a.t2 = b.t")
                    .noLeakCheck().noRandomAccess().returns("""
                            id\tv
                            null\t10
                            1\tnull
                            null\t20
                            2\t20
                            """);
            assertQuery("SELECT a.v, b.id FROM sb2 a SPLICE JOIN ma2 b ON a.t = b.t1 AND a.t = b.t2")
                    .noLeakCheck().noRandomAccess().returns("""
                            v\tid
                            10\tnull
                            null\t1
                            20\tnull
                            20\t2
                            """);
            // Full 8-row SPLICE JOIN: out-of-range rows 1, 3, 7, 8 must match no slave row, while rows 2, 4, 5 and 6
            // pair with the latest slave row of their keys, as in ASOF JOIN
            assertQuery("SELECT a.id, b.v FROM ma a SPLICE JOIN sb b ON a.t1 = b.t AND a.t2 = b.t")
                    .noLeakCheck().noRandomAccess().returns("""
                            id\tv
                            null\t10
                            1\tnull
                            null\t20
                            2\t20
                            null\t30
                            3\tnull
                            4\t30
                            null\t50
                            5\t50
                            null\t60
                            6\t60
                            7\tnull
                            8\tnull
                            """);

            // Two master tables (INNER join gets implied key a.t1 = c.t2 under WHERE b.v > 0)
            execute("CREATE TABLE m_a AS (SELECT id, t1, ts FROM ma) TIMESTAMP(ts)");
            execute("CREATE TABLE m_c AS (SELECT id, t2, ts FROM ma) TIMESTAMP(ts)");
            for (String on : new String[]{"a.t1 = b.t AND c.t2 = b.t", "c.t2 = b.t AND a.t1 = b.t"}) {
                assertQuery("SELECT a.id, b.v FROM m_a a JOIN m_c c ON a.id = c.id ASOF JOIN sb b ON " + on)
                        .noLeakCheck().noRandomAccess().returns(expectedAll);
                assertQuery("SELECT a.id, b.v FROM m_a a JOIN m_c c ON a.id = c.id ASOF JOIN sb b ON " + on + " WHERE b.v > 0")
                        .noLeakCheck().noRandomAccess().returns(expectedWhere);
            }

            // Single-key mixed precision with year 9999, 2^61, 2^60, and fused HashJoinGroupBy
            execute("CREATE TABLE ma9 (id INT, t1 TIMESTAMP, t2 TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE sb9 (v INT, t TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO ma9 VALUES
                        (1, '9999-12-31T23:59:59.999999Z'::TIMESTAMP, (-4852116231933723624)::TIMESTAMP_NS, '2024-01-01T00:00:01Z'),
                        (2, 2305843009213693952::TIMESTAMP, 0::TIMESTAMP_NS, '2024-01-01T00:00:02Z'),
                        (3, 1152921504606846976::TIMESTAMP, NULL, '2024-01-01T00:00:03Z'),
                        (4, 0::TIMESTAMP, 0::TIMESTAMP_NS, '2024-01-01T00:00:04Z')
                    """);
            execute("""
                    INSERT INTO sb9 VALUES
                        (10, (-4852116231933723624)::TIMESTAMP_NS, '2024-01-01T00:00:00.500000Z'),
                        (20, 0::TIMESTAMP_NS, '2024-01-01T00:00:01.500000Z'),
                        (30, NULL, '2024-01-01T00:00:02.500000Z')
                    """);
            final String expected9 = """
                    id\tv
                    1\tnull
                    2\tnull
                    3\tnull
                    4\t20
                    """;
            assertQuery("SELECT a.id, b.v FROM ma9 a ASOF JOIN sb9 b ON a.t1 = b.t AND a.t2 = b.t")
                    .noLeakCheck().noRandomAccess().expectSize().returns(expected9);
            assertQuery("SELECT a.id, b.v FROM ma9 a ASOF JOIN sb9 b ON a.t1 = b.t")
                    .noLeakCheck().noRandomAccess().expectSize().returns(expected9);
            assertQuery("SELECT a.id, b.v FROM ma9 a JOIN sb9 b ON a.t1 = b.t")
                    .noLeakCheck().noRandomAccess().returns("""
                            id\tv
                            4\t20
                            """);
            assertQuery("SELECT a.id, b.v FROM ma9 a LEFT JOIN sb9 b ON a.t1 = b.t")
                    .noLeakCheck().noRandomAccess().returns(expected9);
            assertQuery("SELECT count(), sum(b.v) FROM ma9 a JOIN sb9 b ON a.t1 = b.t")
                    .noLeakCheck().noRandomAccess().expectSize().returns("""
                            count\tsum
                            1\t20
                            """);
        });
    }

    @Test
    public void testAsOfJoinOutOfRangeTimestampSentinelsAndSharedGroups() throws Exception {
        // Mixed TIMESTAMP / TIMESTAMP_NS join keys encode as canonical 8-byte micros with two
        // disjoint sentinels: Long.MAX_VALUE for out-of-range TIMESTAMP and Long.MAX_VALUE - 1 for
        // sub-microsecond TIMESTAMP_NS. Verify:
        // 1. RIGHT/FULL/LEFT/INNER joins (both light and full-fat) never cross-match sentinels and
        //    emit every unmatched row with its exact original timestamp value.
        // 2. Fused AsyncHashJoinGroupBy matches the exact same rows on both join directions.
        // 3. Shared key groups mixing TIMESTAMP and TIMESTAMP_NS unify encoding on every position
        //    even when all pair keyTypes are TIMESTAMP (e.g. a.t1(us)=b.t(us) AND a.t2(ns)=b.t(us)).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tm (id INT, k TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE tn (id INT, k TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO tm VALUES
                        (1, (-9223372036854775)::TIMESTAMP, '2024-01-01T00:00:01Z'),
                        (2, 0::TIMESTAMP, '2024-01-01T00:00:02Z'),
                        (3, 9223372036854775::TIMESTAMP, '2024-01-01T00:00:03Z'),
                        (4, NULL, '2024-01-01T00:00:04Z'),
                        (5, (-9223372036854776)::TIMESTAMP, '2024-01-01T00:00:05Z'),
                        (6, 9223372036854776::TIMESTAMP, '2024-01-01T00:00:06Z'),
                        (7, 9223372036854775806::TIMESTAMP, '2024-01-01T00:00:07Z'),
                        (8, 9223372036854775807::TIMESTAMP, '2024-01-01T00:00:08Z'),
                        (9, (-9223372036854775807)::TIMESTAMP, '2024-01-01T00:00:09Z')
                    """);
            execute("""
                    INSERT INTO tn VALUES
                        (101, (-9223372036854775000)::TIMESTAMP_NS, '2024-01-01T00:00:00.500000Z'),
                        (102, 0::TIMESTAMP_NS, '2024-01-01T00:00:01.500000Z'),
                        (103, 9223372036854775000::TIMESTAMP_NS, '2024-01-01T00:00:02.500000Z'),
                        (104, NULL, '2024-01-01T00:00:03.500000Z'),
                        (105, 1::TIMESTAMP_NS, '2024-01-01T00:00:04.500000Z'),
                        (106, 8::TIMESTAMP_NS, '2024-01-01T00:00:05.500000Z'),
                        (107, 9223372036854775806::TIMESTAMP_NS, '2024-01-01T00:00:06.500000Z'),
                        (108, 9223372036854775807::TIMESTAMP_NS, '2024-01-01T00:00:07.500000Z'),
                        (109, (-9223372036854775800)::TIMESTAMP_NS, '2024-01-01T00:00:08.500000Z')
                    """);

            final String expectedRight = """
                    mid\tmk\tnid\tnk
                    1\t-9223372036854775\t101\t-9223372036854775000
                    2\t0\t102\t0
                    3\t9223372036854775\t103\t9223372036854775000
                    4\tnull\t104\tnull
                    null\tnull\t105\t1
                    null\tnull\t106\t8
                    null\tnull\t107\t9223372036854775806
                    null\tnull\t108\t9223372036854775807
                    null\tnull\t109\t-9223372036854775800
                    """;
            final String expectedRightRev = """
                    mid\tmk\tnid\tnk
                    1\t-9223372036854775\t101\t-9223372036854775000
                    2\t0\t102\t0
                    3\t9223372036854775\t103\t9223372036854775000
                    4\tnull\t104\tnull
                    5\t-9223372036854776\tnull\tnull
                    6\t9223372036854776\tnull\tnull
                    7\t9223372036854775806\tnull\tnull
                    8\t9223372036854775807\tnull\tnull
                    9\t-9223372036854775807\tnull\tnull
                    """;
            final String expectedFull = """
                    mid\tmk\tnid\tnk
                    null\tnull\t105\t1
                    null\tnull\t106\t8
                    null\tnull\t107\t9223372036854775806
                    null\tnull\t108\t9223372036854775807
                    null\tnull\t109\t-9223372036854775800
                    1\t-9223372036854775\t101\t-9223372036854775000
                    2\t0\t102\t0
                    3\t9223372036854775\t103\t9223372036854775000
                    4\tnull\t104\tnull
                    5\t-9223372036854776\tnull\tnull
                    6\t9223372036854776\tnull\tnull
                    7\t9223372036854775806\tnull\tnull
                    8\t9223372036854775807\tnull\tnull
                    9\t-9223372036854775807\tnull\tnull
                    """;

            final String rightSql = "SELECT a.id mid, a.k::LONG mk, b.id nid, b.k::LONG nk FROM tm a RIGHT JOIN tn b ON a.k = b.k ORDER BY b.id, a.id";
            final String rightRevSql = "SELECT b.id mid, b.k::LONG mk, a.id nid, a.k::LONG nk FROM tn a RIGHT JOIN tm b ON a.k = b.k ORDER BY b.id, a.id";
            final String fullSql = "SELECT a.id mid, a.k::LONG mk, b.id nid, b.k::LONG nk FROM tm a FULL JOIN tn b ON a.k = b.k ORDER BY a.id, b.id";
            final String fullRevSql = "SELECT b.id mid, b.k::LONG mk, a.id nid, a.k::LONG nk FROM tn a FULL JOIN tm b ON a.k = b.k ORDER BY b.id, a.id";
            for (boolean fullFat : new boolean[]{false, true}) {
                assertQuery(rightSql).noLeakCheck().fullFatJoins(fullFat).returns(expectedRight);
                assertQuery(rightRevSql).noLeakCheck().fullFatJoins(fullFat).returns(expectedRightRev);
                assertQuery(fullSql).noLeakCheck().fullFatJoins(fullFat).returns(expectedFull);
                assertQuery(fullRevSql).noLeakCheck().fullFatJoins(fullFat).returns(expectedFull);
            }

            // Fused AsyncHashJoinGroupBy on single-key mixed TIMESTAMP/TIMESTAMP_NS (both orders, INNER and LEFT)
            assertQuery("SELECT count(), sum(a.id), sum(b.id) FROM tm a JOIN tn b ON a.k = b.k")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withPlanContaining("Async Hash Join Group By")
                    .withBatchPlanContaining("Group By", "Hash Join", "condition: a.k = b.k")
                    .returns("""
                            count\tsum\tsum1
                            4\t10\t410
                            """);
            assertQuery("SELECT count(), sum(a.id), sum(b.id) FROM tn a JOIN tm b ON a.k = b.k")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withPlanContaining("Async Hash Join Group By")
                    .withBatchPlanContaining("Group By", "Hash Join", "condition: a.k = b.k")
                    .returns("""
                            count\tsum\tsum1
                            4\t410\t10
                            """);
            assertQuery("SELECT count(), sum(a.id), sum(b.id) FROM tm a LEFT JOIN tn b ON a.k = b.k")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withPlanContaining("Async Hash Join Group By")
                    .withBatchPlanContaining("Group By", "Hash Left Join", "condition: a.k = b.k")
                    .returns("""
                            count\tsum\tsum1
                            9\t45\t410
                            """);
            assertQuery("SELECT count(), sum(a.id), sum(b.id) FROM tn a LEFT JOIN tm b ON a.k = b.k")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withPlanContaining("Async Hash Join Group By")
                    .withBatchPlanContaining("Group By", "Hash Left Join", "condition: a.k = b.k")
                    .returns("""
                            count\tsum\tsum1
                            9\t945\t10
                            """);

            // Shared key group with TIMESTAMP slave column (all pair keyTypes are TIMESTAMP,
            // so unifyRepeatedKeyColumnTypes must detect mixed micro/nano column types)
            execute("CREATE TABLE sm (id INT, t1 TIMESTAMP, t2 TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE ss_us (v INT, t TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE ss_ns (v INT, t TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO sm VALUES
                        (1, 1::TIMESTAMP, 1000::TIMESTAMP_NS, '2024-01-01T00:00:01Z'),
                        (2, '9999-12-31T23:59:59.999999Z'::TIMESTAMP, 1::TIMESTAMP_NS, '2024-01-01T00:00:02Z'),
                        (3, 9223372036854775807::TIMESTAMP, 9223372036854775807::TIMESTAMP_NS, '2024-01-01T00:00:03Z'),
                        (4, 9223372036854775806::TIMESTAMP, 9223372036854775806::TIMESTAMP_NS, '2024-01-01T00:00:04Z'),
                        (5, 9223372036854775::TIMESTAMP, 9223372036854775000::TIMESTAMP_NS, '2024-01-01T00:00:05Z'),
                        (6, NULL, NULL, '2024-01-01T00:00:06Z')
                    """);
            execute("""
                    INSERT INTO ss_us VALUES
                        (10, 1::TIMESTAMP, '2024-01-01T00:00:00.500000Z'),
                        (20, '9999-12-31T23:59:59.999999Z'::TIMESTAMP, '2024-01-01T00:00:01.500000Z'),
                        (30, 9223372036854775807::TIMESTAMP, '2024-01-01T00:00:02.500000Z'),
                        (40, 9223372036854775806::TIMESTAMP, '2024-01-01T00:00:03.500000Z'),
                        (50, 9223372036854775::TIMESTAMP, '2024-01-01T00:00:04.500000Z'),
                        (60, NULL, '2024-01-01T00:00:05.500000Z')
                    """);
            execute("""
                    INSERT INTO ss_ns VALUES
                        (10, 1000::TIMESTAMP_NS, '2024-01-01T00:00:00.500000Z'),
                        (20, 1::TIMESTAMP_NS, '2024-01-01T00:00:01.500000Z'),
                        (30, 9223372036854775807::TIMESTAMP_NS, '2024-01-01T00:00:02.500000Z'),
                        (40, 9223372036854775806::TIMESTAMP_NS, '2024-01-01T00:00:03.500000Z'),
                        (50, 9223372036854775000::TIMESTAMP_NS, '2024-01-01T00:00:04.500000Z'),
                        (60, NULL, '2024-01-01T00:00:05.500000Z')
                    """);

            final String expectedShared = """
                    id\tv
                    1\t10
                    2\tnull
                    3\tnull
                    4\tnull
                    5\t50
                    6\t60
                    """;
            final String expectedSharedInner = """
                    id\tv
                    1\t10
                    5\t50
                    6\t60
                    """;
            final String expectedSharedFull = """
                    id\tv
                    null\t20
                    null\t30
                    null\t40
                    1\t10
                    2\tnull
                    3\tnull
                    4\tnull
                    5\t50
                    6\t60
                    """;
            for (String slave : new String[]{"ss_us", "ss_ns"}) {
                for (String on : new String[]{"a.t1 = b.t AND a.t2 = b.t", "a.t2 = b.t AND a.t1 = b.t"}) {
                    assertQuery("SELECT a.id, b.v FROM sm a ASOF JOIN " + slave + " b ON " + on)
                            .noLeakCheck().noRandomAccess().expectSize().returns(expectedShared);
                    assertQuery("SELECT a.id, b.v FROM sm a ASOF JOIN " + slave + " b ON " + on)
                            .noLeakCheck().noRandomAccess().expectSize().fullFatJoins().returns(expectedShared);
                    assertQuery("SELECT a.id, b.v FROM sm a LT JOIN " + slave + " b ON " + on)
                            .noLeakCheck().noRandomAccess().expectSize().returns(expectedShared);
                    assertQuery("SELECT a.id, b.v FROM sm a LT JOIN " + slave + " b ON " + on)
                            .noLeakCheck().noRandomAccess().expectSize().fullFatJoins().returns(expectedShared);
                    assertQuery("SELECT a.id, b.v FROM sm a JOIN " + slave + " b ON " + on + " ORDER BY a.id")
                            .noLeakCheck().returns(expectedSharedInner);
                    assertQuery("SELECT a.id, first(b.v) v FROM sm a HORIZON JOIN " + slave + " b ON " + on + " LIST (0s) AS h ORDER BY a.id")
                            .noLeakCheck().expectSize().returns(expectedShared);
                }
                // Mixed casing on b.t / b.T keeps mergeContexts from rewriting into a filter,
                // so both key pairs reach unifyRepeatedKeyColumnTypes() across INNER/LEFT/RIGHT/FULL/ASOF/LT/HORIZON.
                for (String on : new String[]{"a.t1 = b.t AND a.t2 = b.T", "a.t2 = b.T AND a.t1 = b.t"}) {
                    assertQuery("SELECT a.id, b.v FROM sm a JOIN " + slave + " b ON " + on + " ORDER BY a.id")
                            .noLeakCheck().returns(expectedSharedInner);
                    assertQuery("SELECT a.id, b.v FROM sm a LEFT JOIN " + slave + " b ON " + on + " ORDER BY a.id")
                            .noLeakCheck().returns(expectedShared);
                    assertQuery("SELECT a.id, b.v FROM sm a FULL JOIN " + slave + " b ON " + on + " ORDER BY a.id, b.v")
                            .noLeakCheck().returns(expectedSharedFull);
                    assertQuery("SELECT a.id, b.v FROM sm a FULL JOIN " + slave + " b ON " + on + " ORDER BY a.id, b.v")
                            .noLeakCheck().fullFatJoins().returns(expectedSharedFull);
                    assertQuery("SELECT a.id, b.v FROM sm a ASOF JOIN " + slave + " b ON " + on)
                            .noLeakCheck().noRandomAccess().expectSize().returns(expectedShared);
                    assertQuery("SELECT a.id, b.v FROM sm a LT JOIN " + slave + " b ON " + on)
                            .noLeakCheck().noRandomAccess().expectSize().returns(expectedShared);
                    assertQuery("SELECT a.id, first(b.v) v FROM sm a HORIZON JOIN " + slave + " b ON " + on + " LIST (0s) AS h ORDER BY a.id")
                            .noLeakCheck().expectSize().returns(expectedShared);
                }
            }
        });
    }

    @Test
    public void testAsOfJoinOrderInsensitiveAggregateOverDescendingInput() throws Exception {
        assertMemoryLeak(() -> {
            createDescendingInputTables();
            execute("CREATE VIEW trades_desc AS (SELECT * FROM trades ORDER BY ts DESC)");
            drainWalAndViewQueues();
            assertSameAsUnordered(
                    "SELECT sum(q.bid) FROM (SELECT * FROM trades ORDER BY ts DESC) t ASOF JOIN quotes q",
                    "SELECT sum(q.bid) FROM trades t ASOF JOIN quotes q",
                    """
                            sum
                            115
                            """
            );
            assertSameAsUnordered(
                    "SELECT count(), sum(q.bid) FROM (SELECT * FROM trades ORDER BY ts DESC) t ASOF JOIN quotes q ON (sym)",
                    "SELECT count(), sum(q.bid) FROM trades t ASOF JOIN quotes q ON (sym)",
                    """
                            count\tsum
                            4\t105
                            """
            );
            assertSameAsUnordered(
                    "SELECT count(), count(q.bid), sum(q.bid) FROM (SELECT * FROM trades ORDER BY ts DESC) t ASOF JOIN quotes q TOLERANCE 400T",
                    "SELECT count(), count(q.bid), sum(q.bid) FROM trades t ASOF JOIN quotes q TOLERANCE 400T",
                    """
                            count\tcount1\tsum
                            4\t2\t75
                            """
            );
            assertSameAsUnordered(
                    "SELECT count(q.bid), sum(q.bid) FROM (SELECT * FROM trades ORDER BY ts DESC, qty) t ASOF JOIN quotes q ON (sym) TOLERANCE 400T",
                    "SELECT count(q.bid), sum(q.bid) FROM trades t ASOF JOIN quotes q ON (sym) TOLERANCE 400T",
                    """
                            count\tsum
                            1\t25
                            """
            );
            assertSameAsUnordered(
                    "SELECT count(DISTINCT q.sym) FROM (SELECT * FROM trades ORDER BY ts DESC) t ASOF JOIN quotes q",
                    "SELECT count(DISTINCT q.sym) FROM trades t ASOF JOIN quotes q",
                    """
                            count_distinct
                            2
                            """
            );
            final String keyed = """
                    sym\tsum
                    A\t40
                    B\t75
                    """;
            assertQuery("SELECT t.sym, sum(q.bid) FROM (SELECT * FROM trades ORDER BY ts DESC) t ASOF JOIN quotes q ORDER BY t.sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns(keyed);
            assertQuery("SELECT t.sym, sum(q.bid) FROM trades t ASOF JOIN quotes q ORDER BY t.sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns(keyed);
            assertSameAsUnordered(
                    "SELECT sum(bid) FROM (SELECT t.qty, q.bid FROM (SELECT ts, sym, qty FROM trades WHERE qty > 1 ORDER BY ts DESC) t ASOF JOIN quotes q)",
                    "SELECT sum(bid) FROM (SELECT t.qty, q.bid FROM (SELECT ts, sym, qty FROM trades WHERE qty > 1) t ASOF JOIN quotes q)",
                    """
                            sum
                            105
                            """
            );
            assertSameAsUnordered(
                    "WITH d AS (SELECT * FROM trades ORDER BY ts DESC) SELECT sum(q.bid), sum(p.bid) FROM d ASOF JOIN quotes q LT JOIN quotes p",
                    "SELECT sum(q.bid), sum(p.bid) FROM trades d ASOF JOIN quotes q LT JOIN quotes p",
                    """
                            sum\tsum1
                            115\t110
                            """
            );
            assertSameAsUnordered(
                    "SELECT sum(q.bid) FROM trades_desc t ASOF JOIN quotes q",
                    "SELECT sum(q.bid) FROM trades t ASOF JOIN quotes q",
                    """
                            sum
                            115
                            """
            );
            assertSameAsUnordered(
                    "SELECT sum(q.bid) FROM trades t ASOF JOIN (SELECT * FROM quotes ORDER BY ts DESC) q",
                    "SELECT sum(q.bid) FROM trades t ASOF JOIN quotes q",
                    """
                            sum
                            115
                            """
            );
            assertBatchSortsJoinSide(
                    "SELECT t.qty, q.bid FROM trades_desc t ASOF JOIN quotes q",
                    39,
                    "left side of time series join doesn't have ASC timestamp order",
                    "SELECT t.qty, q.bid FROM trades t ASOF JOIN quotes q"
            );
        });
    }

    @Test
    public void testAsOfJoinOrderInsensitiveAggregateOverNonTimestampOrder() throws Exception {
        assertMemoryLeak(() -> {
            createDescendingInputTables();
            assertSameAsUnordered(
                    "SELECT sum(q.bid) FROM (SELECT * FROM trades ORDER BY qty DESC) t ASOF JOIN quotes q",
                    "SELECT sum(q.bid) FROM trades t ASOF JOIN quotes q",
                    """
                            sum
                            115
                            """
            );
            assertSameAsUnordered(
                    "SELECT count(), sum(q.bid) FROM (SELECT ts, sym FROM trades WHERE qty > 1 ORDER BY sym, qty) t LT JOIN quotes q ON (sym)",
                    "SELECT count(), sum(q.bid) FROM (SELECT ts, sym FROM trades WHERE qty > 1) t LT JOIN quotes q ON (sym)",
                    """
                            count\tsum
                            3\t90
                            """
            );
            assertSameAsUnordered(
                    "SELECT count(q.bid), sum(q.bid) FROM (SELECT * FROM trades ORDER BY qty) t ASOF JOIN quotes q TOLERANCE 400T",
                    "SELECT count(q.bid), sum(q.bid) FROM trades t ASOF JOIN quotes q TOLERANCE 400T",
                    """
                            count\tsum
                            2\t75
                            """
            );
            final String resorted = """
                    qty\tbid
                    1\t10
                    2\t25
                    3\t30
                    4\t50
                    """;
            assertQuery("SELECT t.qty, q.bid FROM (SELECT * FROM trades ORDER BY qty DESC) t ASOF JOIN quotes q ORDER BY t.ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(resorted);
            assertQuery("SELECT t.qty, q.bid FROM trades t ASOF JOIN quotes q ORDER BY t.ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(resorted);
            assertQuery("SELECT t.qty, q.bid FROM (SELECT * FROM trades ORDER BY qty DESC) t ASOF JOIN quotes q ORDER BY t.qty")
                    .noLeakCheck()
                    .expectSize()
                    .returns(resorted);
            final String ltResorted = """
                    qty\tbid
                    1\t10
                    2\t20
                    3\t30
                    4\t50
                    """;
            assertQuery("SELECT t.qty, q.bid FROM (SELECT * FROM trades ORDER BY qty DESC) t LT JOIN quotes q ORDER BY t.qty")
                    .noLeakCheck()
                    .expectSize()
                    .returns(ltResorted);
            assertQuery("SELECT t.qty, q.bid FROM trades t LT JOIN quotes q ORDER BY t.qty")
                    .noLeakCheck()
                    .expectSize()
                    .returns(ltResorted);
            final String noTimestamp = "left side of time series join has no timestamp";
            assertQuery("SELECT t.qty, q.bid FROM (SELECT * FROM trades ORDER BY qty DESC) t ASOF JOIN quotes q")
                    .noLeakCheck()
                    .fails(68, noTimestamp);
            assertQuery("SELECT first(t.qty), sum(q.bid) FROM (SELECT * FROM trades ORDER BY qty DESC) t ASOF JOIN quotes q")
                    .noLeakCheck()
                    .fails(80, noTimestamp);
            assertQuery("SELECT sum(q.bid) FROM (SELECT * FROM trades ORDER BY qty DESC LIMIT 2) t ASOF JOIN quotes q")
                    .noLeakCheck()
                    .fails(74, noTimestamp);
            assertQuery("SELECT sum(q.bid) FROM trades t ASOF JOIN (SELECT * FROM quotes ORDER BY bid) q")
                    .noLeakCheck()
                    .fails(32, "right side of time series join has no timestamp");
        });
    }

    @Test
    public void testAsOfJoinOverUnionAllTiedByLaterJoinOnTextColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE u2 (c STRING, v VARCHAR, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u1 (s SYMBOL, v SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO u2 VALUES
                    ('b', 'b', 'b', '1970-01-01T00:00:00Z'),
                    ('a', NULL, NULL, '1970-01-01T00:00:01Z'),
                    (NULL, 'a', 'a', '1970-01-01T00:00:02Z')
                    """);
            execute("INSERT INTO u1 VALUES ('a', NULL, '1970-01-01T00:00:00Z')");
            final String union = "((SELECT * FROM u2 UNION ALL SELECT * FROM u2 WHERE 1 = 0) TIMESTAMP(ts))";
            for (String join : new String[]{"ASOF", "LT"}) {
                final String query = """
                        SELECT a1.c, a1.v FROM u2 a0
                        %s JOIN %s a1 ON a1.v = a0.c AND a1.c = a0.v
                        JOIN u1 a2 ON a2.s = a0.c AND a2.v = a1.c AND a2.v = a1.s
                        """;
                assertQuery(query.formatted(join, union))
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                c\tv
                                \t
                                """);
                assertSqlCursors(query.formatted(join, "u2"), query.formatted(join, union));
            }
        });
    }

    @Test
    public void testAsOfJoinOverTimestampOrderedUnionAllVarSizeColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE a (ts TIMESTAMP, s STRING, v VARCHAR, bin BINARY, arr DOUBLE[], d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (ts TIMESTAMP, s STRING, v VARCHAR, bin BINARY, arr DOUBLE[], d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                        ('2024-01-01T00:00:01Z', 1),
                        ('2024-01-01T00:00:02Z', 2),
                        ('2024-01-01T00:00:04Z', 3),
                        ('2024-01-01T00:00:05Z', 4)
                    """);
            execute("""
                    INSERT INTO a VALUES
                        ('2024-01-01T00:00:00Z', 'a0', 'va0', NULL, ARRAY[0.0], 0.0),
                        ('2024-01-01T00:00:04Z', 'a4', 'va4', NULL, ARRAY[4.0], 4.0)
                    """);
            execute("INSERT INTO b VALUES ('2024-01-01T00:00:02Z', 'b2', 'vb2', NULL, ARRAY[2.0], 2.0)");
            final String union = "(SELECT * FROM (SELECT * FROM a UNION ALL SELECT * FROM b) ORDER BY ts) u";
            assertQuery("SELECT m.ts, m.k, u.s, u.v, u.bin, u.arr, u.d FROM m ASOF JOIN " + union)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                AsOf Join
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: m
                                    Encode sort
                                      keys: [ts]
                                        Union All
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                            """)
                    .withBatchPlanContaining("Asof Join Sweep", "Merge Union All")
                    .withBatchPlanNotContaining("Sort")
                    .returns("""
                            ts\tk\ts\tv\tbin\tarr\td
                            2024-01-01T00:00:01.000000Z\t1\ta0\tva0\t\t[0.0]\t0.0
                            2024-01-01T00:00:02.000000Z\t2\tb2\tvb2\t\t[2.0]\t2.0
                            2024-01-01T00:00:04.000000Z\t3\ta4\tva4\t\t[4.0]\t4.0
                            2024-01-01T00:00:05.000000Z\t4\ta4\tva4\t\t[4.0]\t4.0
                            """);
            assertQuery("SELECT m.ts, m.k, u.s, u.v, u.bin, u.arr, u.d FROM m LT JOIN " + union)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                Lt Join
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: m
                                    Encode sort
                                      keys: [ts]
                                        Union All
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                            """)
                    .withBatchPlanContaining("Lt Join Sweep", "Merge Union All")
                    .withBatchPlanNotContaining("Sort")
                    .returns("""
                            ts\tk\ts\tv\tbin\tarr\td
                            2024-01-01T00:00:01.000000Z\t1\ta0\tva0\t\t[0.0]\t0.0
                            2024-01-01T00:00:02.000000Z\t2\ta0\tva0\t\t[0.0]\t0.0
                            2024-01-01T00:00:04.000000Z\t3\tb2\tvb2\t\t[2.0]\t2.0
                            2024-01-01T00:00:05.000000Z\t4\ta4\tva4\t\t[4.0]\t4.0
                            """);
            assertQuery("SELECT m.ts, m.k, u.d FROM m ASOF JOIN " + union)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                AsOf Join
                                  condition:\s
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: m
                                    Union All Merge
                                      order: [ts asc]
                                      branches: 2
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: a
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: b
                            """)
                    .withBatchPlanContaining("Asof Join Sweep", "Merge Union All")
                    .withBatchPlanNotContaining("Sort")
                    .returns("""
                            ts\tk\td
                            2024-01-01T00:00:01.000000Z\t1\t0.0
                            2024-01-01T00:00:02.000000Z\t2\t2.0
                            2024-01-01T00:00:04.000000Z\t3\t4.0
                            2024-01-01T00:00:05.000000Z\t4\t4.0
                            """);
            assertQuery("SELECT m.ts, m.k, u.s FROM m ASOF JOIN " + union)
                    .fullFatJoins()
                    .noLeakCheck()
                    .fails(29, "right side column 's' is of unsupported type");
            // The filled SAMPLE BY offers no random access, so its sort by the timestamp keeps sorting for the ASOF
            // JOIN, which then reads the STRING column back by row id rather than copying it.
            assertQuery("SELECT m.ts, x.s FROM m ASOF JOIN (SELECT ts, first(s) s FROM a SAMPLE BY 1s FILL(PREV)) x")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("AsOf Join", "Encode sort\n", "Sample By Fill")
                    .withBatchPlanContaining("Asof Join Sweep", "Fill", "Stream Group By")
                    .withBatchPlanNotContaining("Sort")
                    .returns("""
                            ts\ts
                            2024-01-01T00:00:01.000000Z\ta0
                            2024-01-01T00:00:02.000000Z\ta0
                            2024-01-01T00:00:04.000000Z\ta4
                            2024-01-01T00:00:05.000000Z\ta4
                            """);
        });
    }

    @Test
    public void testAsOfJoinSymbolAndDecimalKeys() throws Exception {
        assertMemoryLeak(() -> {
            assertAsOfJoinSymbolAndDecimalKey("dec8", "DECIMAL(2,1)", "1.2", "2.3");
            assertAsOfJoinSymbolAndDecimalKey("dec16", "DECIMAL(4,2)", "12.34", "23.45");
            assertAsOfJoinSymbolAndDecimalKey("dec32", "DECIMAL(9,4)", "12345.6789", "23456.7890");
            assertAsOfJoinSymbolAndDecimalKey("dec64", "DECIMAL(18,6)", "123456789012.345678", "234567890123.456789");
            assertAsOfJoinSymbolAndDecimalKey(
                    "dec128",
                    "DECIMAL(38,10)",
                    "1234567890123456789012345678.9012345678",
                    "2345678901234567890123456789.0123456789"
            );
            assertAsOfJoinSymbolAndDecimalKey(
                    "dec256",
                    "DECIMAL(76,20)",
                    "12345678901234567890123456789012345678901234567890123456.78901234567890123456",
                    "23456789012345678901234567890123456789012345678901234567.89012345678901234567"
            );
        });
    }

    @Test
    public void testAsOfJoinSymbolAndIntKeys() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym SYMBOL,
                                id INT,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym SYMBOL,
                                id INT,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master VALUES
                        ('A', 1, 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('A', 2, 2.0, '2024-01-01T10:01:00.000000Z'),
                        ('B', 1, 3.0, '2024-01-01T10:02:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave VALUES
                        ('A', 1, 10.0, '2024-01-01T09:00:00.000000Z'),
                        ('A', 2, 20.0, '2024-01-01T09:30:00.000000Z'),
                        ('B', 2, 30.0, '2024-01-01T09:45:00.000000Z')
                    """);

            // (B, 1) has no match in slave
            String expected = """
                    sym\tid\tval\tprice
                    A\t1\t1.0\t10.0
                    A\t2\t2.0\t20.0
                    B\t1\t3.0\tnull
                    """;

            String queryBody = "m.sym, m.id, m.val, s.price FROM master m ASOF JOIN slave s ON (m.sym = s.sym AND m.id = s.id)";
            assertAlgoAndResult(queryBody, "", "Fast", expected, true);
            assertAlgoAndResult(queryBody, "asof_dense(m s)", "Dense", expected, true);
            assertAlgoAndResult(queryBody, "asof_linear(m s)", "Light", expected, true);
        });
    }

    @Test
    public void testAsOfJoinSymbolAndStringKeyIndexCollisionDense() throws Exception {
        assertMemoryLeak(() -> assertAsOfJoinSymbolAndStringKeyIndexCollision("STRING", "quotes", "asof_dense(o q)", "Dense"));
    }

    @Test
    public void testAsOfJoinSymbolAndStringKeyIndexCollisionFast() throws Exception {
        assertMemoryLeak(() -> assertAsOfJoinSymbolAndStringKeyIndexCollision("STRING", "quotes", "", "Fast"));
    }

    @Test
    public void testAsOfJoinSymbolAndStringKeyIndexCollisionFilteredFast() throws Exception {
        assertMemoryLeak(() -> assertAsOfJoinSymbolAndStringKeyIndexCollision(
                "STRING",
                "(SELECT * FROM quotes WHERE price > 0)",
                "",
                "Fast"
        ));
    }

    @Test
    public void testAsOfJoinSymbolAndStringKeyIndexCollisionLight() throws Exception {
        assertMemoryLeak(() -> assertAsOfJoinSymbolAndStringKeyIndexCollision("STRING", "quotes", "asof_linear(o q)", "Light"));
    }

    @Test
    public void testAsOfJoinSymbolAndStringKeyIndexCollisionMasterSymbolKey() throws Exception {
        // The mirror case: quotes (SYMBOL venue) drives the join and orders (STRING venue) is the
        // slave. The projection puts quotes.venue at master column 0 and orders.sym at slave column 0.
        assertMemoryLeak(() -> {
            createOrdersAndQuotes("STRING");
            assertAlgoAndResult(
                    "q.venue, o.sym FROM quotes q ASOF JOIN orders o ON q.sym = o.sym AND q.venue = o.venue",
                    "",
                    "Fast",
                    """
                            venue\tsym
                            NASDAQ\t
                            NYSE\t
                            NASDAQ\t
                            ARCA\t
                            NYSE\tAAPL
                            NASDAQ\tMSFT
                            """,
                    true
            );
        });
    }

    @Test
    public void testAsOfJoinSymbolAndStringKeyIndexCollisionProjectedFilteredFast() throws Exception {
        assertMemoryLeak(() -> assertAsOfJoinSymbolAndStringKeyIndexCollision(
                "STRING",
                "(SELECT price, venue, sym, ts FROM quotes WHERE price > 0)",
                "",
                "Fast"
        ));
    }

    @Test
    public void testAsOfJoinSymbolAndUuidKeys() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym SYMBOL,
                                id UUID,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym SYMBOL,
                                id UUID,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master VALUES
                        ('A', '11111111-1111-1111-1111-111111111111', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('A', '22222222-2222-2222-2222-222222222222', 2.0, '2024-01-01T10:01:00.000000Z'),
                        ('B', '11111111-1111-1111-1111-111111111111', 3.0, '2024-01-01T10:02:00.000000Z'),
                        ('N', cast(null as UUID), 4.0, '2024-01-01T10:03:00.000000Z'),
                        (null, '11111111-1111-1111-1111-111111111111', 5.0, '2024-01-01T10:04:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave VALUES
                        ('A', '11111111-1111-1111-1111-111111111111', 10.0, '2024-01-01T09:00:00.000000Z'),
                        ('A', '22222222-2222-2222-2222-222222222222', 20.0, '2024-01-01T09:30:00.000000Z'),
                        ('B', '22222222-2222-2222-2222-222222222222', 30.0, '2024-01-01T09:45:00.000000Z'),
                        ('N', cast(null as UUID), 40.0, '2024-01-01T09:40:00.000000Z'),
                        (null, '11111111-1111-1111-1111-111111111111', 50.0, '2024-01-01T09:50:00.000000Z')
                    """);

            String expected = """
                    val\tprice
                    1.0\t10.0
                    2.0\t20.0
                    3.0\tnull
                    4.0\t40.0
                    5.0\t50.0
                    """;

            String queryBody = "m.val, s.price FROM master m ASOF JOIN slave s ON (m.sym = s.sym AND m.id = s.id)";
            assertAlgoAndResult(queryBody, "", "Fast", expected, true);
            assertAlgoAndResult(queryBody, "asof_dense(m s)", "Dense", expected, true);
            assertAlgoAndResult(queryBody, "asof_linear(m s)", "Light", expected, true);
        });
    }

    @Test
    public void testAsOfJoinSymbolAndVarcharKeyIndexCollision() throws Exception {
        assertMemoryLeak(() -> assertAsOfJoinSymbolAndStringKeyIndexCollision("VARCHAR", "quotes", "", "Fast"));
    }

    @Test
    public void testAsOfJoinSymbolKeysSharedMasterColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (a SYMBOL, c SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                        ('X', 'Y', '2024-01-01T00:00:01Z'),
                        ('Y', 'X', '2024-01-01T00:00:02Z'),
                        ('X', 'X', '2024-01-01T00:00:03Z')
                    """);
            execute("CREATE TABLE m (mx SYMBOL, my SYMBOL, mz SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                        ('X', 'X', 'X', '2024-01-01T00:00:03Z'),
                        ('X', 'X', 'X', '2024-01-01T00:00:04Z'),
                        ('Y', 'Y', 'Y', '2024-01-01T00:00:05Z')
                    """);

            printSql("EXPLAIN SELECT m.ts, s.ts sts, s.a, s.c FROM m ASOF JOIN s ON s.c = m.mx AND s.a = m.mx");
            if (isBatchEngine()) {
                // BATCH formats the pushed intra-slave equality with table aliases and spaces.
                TestUtils.assertContains(sink, "Asof Join Frame Lookup");
                TestUtils.assertContains(sink, "filter: s.a = s.c");
            } else {
                TestUtils.assertContains(sink, "filter: a=c");
                TestUtils.assertContains(sink, "symbolKeyJoin: true");
            }

            final String asOfExpected = """
                    ts\tsts\ta\tc
                    2024-01-01T00:00:03.000000Z\t2024-01-01T00:00:03.000000Z\tX\tX
                    2024-01-01T00:00:04.000000Z\t2024-01-01T00:00:03.000000Z\tX\tX
                    2024-01-01T00:00:05.000000Z\t\t\t
                    """;
            final String asOfMatchedExpected = """
                    ts\tsts\ta\tc
                    2024-01-01T00:00:03.000000Z\t2024-01-01T00:00:03.000000Z\tX\tX
                    2024-01-01T00:00:04.000000Z\t2024-01-01T00:00:03.000000Z\tX\tX
                    """;
            final String ltExpected = """
                    ts\tsts\ta\tc
                    2024-01-01T00:00:03.000000Z\t\t\t
                    2024-01-01T00:00:04.000000Z\t2024-01-01T00:00:03.000000Z\tX\tX
                    2024-01-01T00:00:05.000000Z\t\t\t
                    """;
            final String ltMatchedExpected = """
                    ts\tsts\ta\tc
                    2024-01-01T00:00:04.000000Z\t2024-01-01T00:00:03.000000Z\tX\tX
                    """;
            final ObjList<String> onClauses = new ObjList<>();
            collectOnClausePermutations(new String[]{"s.c = m.mx", "s.a = m.mz", "s.a = m.mx"}, 0, onClauses);
            collectOnClausePermutations(new String[]{"s.a = m.mx", "s.c = m.mz", "s.c = m.mx", "s.a = m.my"}, 0, onClauses);
            final String[] asOfHints = {"", "/*+ asof_linear(m s) */ ", "/*+ asof_dense(m s) */ "};
            for (int i = 0, n = onClauses.size(); i < n; i++) {
                final String on = onClauses.getQuick(i);
                for (String hint : asOfHints) {
                    final String asOf = "SELECT " + hint + "m.ts, s.ts sts, s.a, s.c FROM m ASOF JOIN s ON " + on;
                    assertSymbolKeysSharedMasterColumn(asOf, asOfExpected, false);
                    assertSymbolKeysSharedMasterColumn(asOf + " WHERE s.ts IS NOT NULL", asOfMatchedExpected, true);
                }
                final String lt = "SELECT m.ts, s.ts sts, s.a, s.c FROM m LT JOIN s ON " + on;
                assertSymbolKeysSharedMasterColumn(lt, ltExpected, false);
                assertSymbolKeysSharedMasterColumn(lt + " WHERE s.ts IS NOT NULL", ltMatchedExpected, true);
            }
        });
    }

    @Test
    public void testAsOfJoinThreeSymbolKeys() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                sym3 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                sym3 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master VALUES
                        ('A', 'X', 'P', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('A', 'X', 'Q', 2.0, '2024-01-01T10:01:00.000000Z'),
                        ('A', 'Y', 'P', 3.0, '2024-01-01T10:02:00.000000Z'),
                        ('B', 'X', 'P', 4.0, '2024-01-01T10:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave VALUES
                        ('A', 'X', 'P', 10.0, '2024-01-01T09:00:00.000000Z'),
                        ('A', 'X', 'Q', 20.0, '2024-01-01T09:30:00.000000Z'),
                        ('A', 'Y', 'P', 30.0, '2024-01-01T09:45:00.000000Z')
                    """);

            // (B, X, P) has no match in slave
            String expected = """
                    sym1\tsym2\tsym3\tval\tprice
                    A\tX\tP\t1.0\t10.0
                    A\tX\tQ\t2.0\t20.0
                    A\tY\tP\t3.0\t30.0
                    B\tX\tP\t4.0\tnull
                    """;

            String queryBody = "m.sym1, m.sym2, m.sym3, m.val, s.price FROM master m ASOF JOIN slave s ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2 AND m.sym3 = s.sym3)";
            assertAlgoAndResult(queryBody, "", "Fast", expected, true);
            assertAlgoAndResult(queryBody, "asof_dense(m s)", "Dense", expected, true);
            assertAlgoAndResult(queryBody, "asof_linear(m s)", "Light", expected, true);
        });
    }

    @Test
    public void testAsOfJoinTolerance() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE 't1' (\s
                            id LONG,
                            ts #TIMESTAMP
                            ) timestamp(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE 't2' (\s
                            id LONG,
                            ts #TIMESTAMP
                            ) timestamp(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName());
            execute("insert into t1 select x as id, (x + x*1_000_000)::timestamp ts from long_sequence(10)");
            execute("insert into t2 select x as id, (x)::timestamp ts from long_sequence(5)");

            // keyed join and slave supports timeframe -> plan should use AsOfJoinFastRecordCursorFactory
            String query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 2s;";
            // sanity check: uses AsOfJoinFastRecordCursorFactory
            printSql("EXPLAIN " + query);
            if (isBatchEngine()) {
                TestUtils.assertContains(sink, "Asof Join Frame Lookup");
                TestUtils.assertContains(sink, "tolerance: 2s");
            } else {
                TestUtils.assertContains(sink, "AsOf Join Fast");
            }
            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());
            String expected = String.format("""
                    id\tts\tid1\tts1
                    1\t1970-01-01T00:00:01.000001%1$s\t1\t1970-01-01T00:00:00.000001%2$s
                    2\t1970-01-01T00:00:02.000002%1$s\t2\t1970-01-01T00:00:00.000002%2$s
                    3\t1970-01-01T00:00:03.000003%1$s\tnull\t
                    4\t1970-01-01T00:00:04.000004%1$s\tnull\t
                    5\t1970-01-01T00:00:05.000005%1$s\tnull\t
                    6\t1970-01-01T00:00:06.000006%1$s\tnull\t
                    7\t1970-01-01T00:00:07.000007%1$s\tnull\t
                    8\t1970-01-01T00:00:08.000008%1$s\tnull\t
                    9\t1970-01-01T00:00:09.000009%1$s\tnull\t
                    10\t1970-01-01T00:00:10.000010%1$s\tnull\t
                    """, leftSuffix, rightSuffix);
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // keyed join and slave has a stealable filter -> should use FilteredAsOfJoinFastRecordCursorFactory
            query = "SELECT * FROM t1 ASOF JOIN (select * from t2 where t2.id != 1000) ON id TOLERANCE 2s;";
            // sanity check: uses FilteredAsOfJoinFastRecordCursorFactory
            printSql("EXPLAIN " + query);
            if (isBatchEngine()) {
                TestUtils.assertContains(sink, "Asof Join Frame Lookup");
                TestUtils.assertContains(sink, "tolerance: 2s");
                TestUtils.assertContains(sink, "filter: id != 1000");
            } else {
                TestUtils.assertContains(sink, "Filtered AsOf Join Fast");
            }
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            assertQuery(query)
                    .noLeakCheck()
                    .fullFatJoins()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);


            // non-keyed join and slave supports timeframe -> should use AsOfJoinNoKeyFastRecordCursorFactory
            query = "SELECT * FROM t1 ASOF JOIN t2 TOLERANCE 2s;";

            expected = String.format("""
                    id\tts\tid1\tts1
                    1\t1970-01-01T00:00:01.000001%1$s\t5\t1970-01-01T00:00:00.000005%2$s
                    2\t1970-01-01T00:00:02.000002%1$s\t5\t1970-01-01T00:00:00.000005%2$s
                    3\t1970-01-01T00:00:03.000003%1$s\tnull\t
                    4\t1970-01-01T00:00:04.000004%1$s\tnull\t
                    5\t1970-01-01T00:00:05.000005%1$s\tnull\t
                    6\t1970-01-01T00:00:06.000006%1$s\tnull\t
                    7\t1970-01-01T00:00:07.000007%1$s\tnull\t
                    8\t1970-01-01T00:00:08.000008%1$s\tnull\t
                    9\t1970-01-01T00:00:09.000009%1$s\tnull\t
                    10\t1970-01-01T00:00:10.000010%1$s\tnull\t
                    """, leftSuffix, rightSuffix);
            printSql("EXPLAIN " + query);
            if (isBatchEngine()) {
                // BATCH uses Asof Join Frame Lookup for table-backed ASOF joins with tolerance.
                TestUtils.assertContains(sink, "Asof Join Frame Lookup");
                TestUtils.assertContains(sink, "tolerance: 2s");
            } else {
                TestUtils.assertContains(sink, "AsOf Join Fast");
            }
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // non-keyed join, slave has a filter, no hint -> should also use FilteredAsOfJoinNoKeyFastRecordCursorFactory
            query = "SELECT * FROM t1 ASOF JOIN (select * from t2 where t2.id != 1000) t2 TOLERANCE 2s;";
            printSql("EXPLAIN " + query);
            if (isBatchEngine()) {
                // BATCH pushes the slave predicate into Asof Join Frame Lookup with tolerance.
                TestUtils.assertContains(sink, "Asof Join Frame Lookup");
                TestUtils.assertContains(sink, "tolerance: 2s");
                TestUtils.assertContains(sink, "filter: id != 1000");
            } else {
                TestUtils.assertContains(sink, "Filtered AsOf Join Fast");
            }
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // non-keyed join, slave has a filter, linear hint -> should also use AsOfJoinNoKeyRecordCursorFactory
            query = "SELECT /*+ asof_linear(t1 t2) */ * FROM t1 ASOF JOIN (select * from t2 where t2.id != 1000) t2 TOLERANCE 2s;";
            printSql("EXPLAIN " + query);
            if (isBatchEngine()) {
                // BATCH ignores legacy asof_linear hints and keeps Asof Join Frame Lookup.
                TestUtils.assertContains(sink, "Asof Join Frame Lookup");
                TestUtils.assertContains(sink, "tolerance: 2s");
            } else {
                TestUtils.assertContains(sink, "AsOf Join\n");
            }
        });
    }

    @Test
    public void testAsOfJoinToleranceNegative() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table t1 as (select x as id, (x + x*1_000_000)::#TIMESTAMP ts from long_sequence(10)) timestamp(ts) partition by day;", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("create table t2 as (select x as id, (x)::#TIMESTAMP ts from long_sequence(5)) timestamp(ts) partition by day;", rightTableTimestampType.getTypeName());

            String query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE -2s;";
            assertQuery(query)
                    .noLeakCheck()
                    .fails(49, "ASOF JOIN TOLERANCE must be positive");

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 0s;";
            assertQuery(query)
                    .noLeakCheck()
                    .fails(46, "zero is not a valid tolerance value");

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 0;";
            assertQuery(query)
                    .noLeakCheck()
                    .fails(46, "zero is not a valid tolerance value");

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1Q;";
            assertQuery(query)
                    .noLeakCheck()
                    .fails(46, "unsupported TOLERANCE unit [unit=Q]");
        });
    }

    @Test
    public void testAsOfJoinToleranceSupportedUnits() throws Exception {
        assertMemoryLeak(() -> {

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE 't1' (\s
                            id LONG,
                            ts #TIMESTAMP
                            ) timestamp(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE 't2' (\s
                            id LONG,
                            ts #TIMESTAMP
                            ) timestamp(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName());
            execute("insert into t1 select x as id, (x + x*1_000_000)::timestamp ts from long_sequence(10)");
            execute("insert into t2 select x as id, (x)::timestamp ts from long_sequence(5)");
            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());

            String expected = String.format("""
                    id\tts\tid1\tts1
                    1\t1970-01-01T00:00:01.000001%1$s\t1\t1970-01-01T00:00:00.000001%2$s
                    2\t1970-01-01T00:00:02.000002%1$s\tnull\t
                    3\t1970-01-01T00:00:03.000003%1$s\tnull\t
                    4\t1970-01-01T00:00:04.000004%1$s\tnull\t
                    5\t1970-01-01T00:00:05.000005%1$s\tnull\t
                    6\t1970-01-01T00:00:06.000006%1$s\tnull\t
                    7\t1970-01-01T00:00:07.000007%1$s\tnull\t
                    8\t1970-01-01T00:00:08.000008%1$s\tnull\t
                    9\t1970-01-01T00:00:09.000009%1$s\tnull\t
                    10\t1970-01-01T00:00:10.000010%1$s\tnull\t
                    """, leftSuffix, rightSuffix);

            String query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1000000U;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1000000000n;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1000T;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1s;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1n;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(String.format("""
                            id\tts\tid1\tts1
                            1\t1970-01-01T00:00:01.000001%1$s\tnull\t
                            2\t1970-01-01T00:00:02.000002%1$s\tnull\t
                            3\t1970-01-01T00:00:03.000003%1$s\tnull\t
                            4\t1970-01-01T00:00:04.000004%1$s\tnull\t
                            5\t1970-01-01T00:00:05.000005%1$s\tnull\t
                            6\t1970-01-01T00:00:06.000006%1$s\tnull\t
                            7\t1970-01-01T00:00:07.000007%1$s\tnull\t
                            8\t1970-01-01T00:00:08.000008%1$s\tnull\t
                            9\t1970-01-01T00:00:09.000009%1$s\tnull\t
                            10\t1970-01-01T00:00:10.000010%1$s\tnull\t
                            """, leftSuffix));

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1m;";
            expected = String.format("""
                    id\tts\tid1\tts1
                    1\t1970-01-01T00:00:01.000001%1$s\t1\t1970-01-01T00:00:00.000001%2$s
                    2\t1970-01-01T00:00:02.000002%1$s\t2\t1970-01-01T00:00:00.000002%2$s
                    3\t1970-01-01T00:00:03.000003%1$s\t3\t1970-01-01T00:00:00.000003%2$s
                    4\t1970-01-01T00:00:04.000004%1$s\t4\t1970-01-01T00:00:00.000004%2$s
                    5\t1970-01-01T00:00:05.000005%1$s\t5\t1970-01-01T00:00:00.000005%2$s
                    6\t1970-01-01T00:00:06.000006%1$s\tnull\t
                    7\t1970-01-01T00:00:07.000007%1$s\tnull\t
                    8\t1970-01-01T00:00:08.000008%1$s\tnull\t
                    9\t1970-01-01T00:00:09.000009%1$s\tnull\t
                    10\t1970-01-01T00:00:10.000010%1$s\tnull\t
                    """, leftSuffix, rightSuffix);
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1h;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1d;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1w;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testAsOfJoinToleranceSupportedUnitsWithDifferentTimestampTypes() throws Exception {
        assertMemoryLeak(() -> {

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE 't1' (\s
                            id LONG,
                            ts #TIMESTAMP
                            ) timestamp(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE 't2' (\s
                            id LONG,
                            ts #TIMESTAMP
                            ) timestamp(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName());
            execute("insert into t1 select x as id, (x + x*1_000_000)::timestamp ts from long_sequence(10)");
            execute("insert into t2 select x as id, (x)::timestamp ts from long_sequence(5)");
            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());

            String expected = String.format("""
                    id\tts\tid1\tts1
                    1\t1970-01-01T00:00:01.000001%1$s\t1\t1970-01-01T00:00:00.000001%2$s
                    2\t1970-01-01T00:00:02.000002%1$s\tnull\t
                    3\t1970-01-01T00:00:03.000003%1$s\tnull\t
                    4\t1970-01-01T00:00:04.000004%1$s\tnull\t
                    5\t1970-01-01T00:00:05.000005%1$s\tnull\t
                    6\t1970-01-01T00:00:06.000006%1$s\tnull\t
                    7\t1970-01-01T00:00:07.000007%1$s\tnull\t
                    8\t1970-01-01T00:00:08.000008%1$s\tnull\t
                    9\t1970-01-01T00:00:09.000009%1$s\tnull\t
                    10\t1970-01-01T00:00:10.000010%1$s\tnull\t
                    """, leftSuffix, rightSuffix);

            String query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1000000U;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1000000000n;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1000T;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1s;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1n;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(String.format("""
                            id\tts\tid1\tts1
                            1\t1970-01-01T00:00:01.000001%1$s\tnull\t
                            2\t1970-01-01T00:00:02.000002%1$s\tnull\t
                            3\t1970-01-01T00:00:03.000003%1$s\tnull\t
                            4\t1970-01-01T00:00:04.000004%1$s\tnull\t
                            5\t1970-01-01T00:00:05.000005%1$s\tnull\t
                            6\t1970-01-01T00:00:06.000006%1$s\tnull\t
                            7\t1970-01-01T00:00:07.000007%1$s\tnull\t
                            8\t1970-01-01T00:00:08.000008%1$s\tnull\t
                            9\t1970-01-01T00:00:09.000009%1$s\tnull\t
                            10\t1970-01-01T00:00:10.000010%1$s\tnull\t
                            """, leftSuffix));

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1m;";
            expected = String.format("""
                    id\tts\tid1\tts1
                    1\t1970-01-01T00:00:01.000001%1$s\t1\t1970-01-01T00:00:00.000001%2$s
                    2\t1970-01-01T00:00:02.000002%1$s\t2\t1970-01-01T00:00:00.000002%2$s
                    3\t1970-01-01T00:00:03.000003%1$s\t3\t1970-01-01T00:00:00.000003%2$s
                    4\t1970-01-01T00:00:04.000004%1$s\t4\t1970-01-01T00:00:00.000004%2$s
                    5\t1970-01-01T00:00:05.000005%1$s\t5\t1970-01-01T00:00:00.000005%2$s
                    6\t1970-01-01T00:00:06.000006%1$s\tnull\t
                    7\t1970-01-01T00:00:07.000007%1$s\tnull\t
                    8\t1970-01-01T00:00:08.000008%1$s\tnull\t
                    9\t1970-01-01T00:00:09.000009%1$s\tnull\t
                    10\t1970-01-01T00:00:10.000010%1$s\tnull\t
                    """, leftSuffix, rightSuffix);
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1h;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1d;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            query = "SELECT * FROM t1 ASOF JOIN t2 ON id TOLERANCE 1w;";
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testAsOfJoinToleranceTwoSymbolKeys() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master VALUES
                        ('A', 'X', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('A', 'Y', 2.0, '2024-01-01T10:01:00.000000Z'),
                        ('B', 'X', 3.0, '2024-01-01T10:02:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave VALUES
                        ('A', 'X', 10.0, '2024-01-01T09:59:50.000000Z'),
                        ('A', 'Y', 20.0, '2024-01-01T09:00:00.000000Z'),
                        ('B', 'X', 30.0, '2024-01-01T10:01:55.000000Z')
                    """);

            // Tolerance of 15s:
            // (A,X) at 10:00:00 — slave at 09:59:50 is 10s before, within tolerance -> match
            // (A,Y) at 10:01:00 — slave at 09:00:00 is 61min before, outside tolerance -> null
            // (B,X) at 10:02:00 — slave at 10:01:55 is 5s before, within tolerance -> match
            String expected = """
                    sym1\tsym2\tval\tprice
                    A\tX\t1.0\t10.0
                    A\tY\t2.0\tnull
                    B\tX\t3.0\t30.0
                    """;

            String queryBody = "m.sym1, m.sym2, m.val, s.price FROM master m ASOF JOIN slave s ON(m.sym1 = s.sym1 AND m.sym2 = s.sym2) TOLERANCE 15s";
            assertAlgoAndResult(queryBody, "", "Fast", expected, true);
            assertAlgoAndResult(queryBody, "asof_dense(m s)", "Dense", expected, true);
            assertAlgoAndResult(queryBody, "asof_linear(m s)", "Light", expected, true);
        });
    }

    @Test
    public void testAsOfJoinTwoSymbolKeys() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master VALUES
                        ('A', 'X', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('A', 'Y', 2.0, '2024-01-01T10:01:00.000000Z'),
                        ('B', 'X', 3.0, '2024-01-01T10:02:00.000000Z'),
                        ('B', 'Y', 4.0, '2024-01-01T10:03:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave VALUES
                        ('A', 'X', 10.0, '2024-01-01T09:00:00.000000Z'),
                        ('A', 'Y', 20.0, '2024-01-01T09:30:00.000000Z'),
                        ('B', 'X', 30.0, '2024-01-01T09:45:00.000000Z'),
                        ('A', 'X', 11.0, '2024-01-01T10:00:30.000000Z')
                    """);

            // B,Y has no match in slave
            String expected = """
                    sym1\tsym2\tval\tprice
                    A\tX\t1.0\t10.0
                    A\tY\t2.0\t20.0
                    B\tX\t3.0\t30.0
                    B\tY\t4.0\tnull
                    """;

            String queryBody = "m.sym1, m.sym2, m.val, s.price FROM master m ASOF JOIN slave s ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2)";
            assertAlgoAndResult(queryBody, "", "Fast", expected, true);
            assertAlgoAndResult(queryBody, "asof_dense(m s)", "Dense", expected, true);
            assertAlgoAndResult(queryBody, "asof_linear(m s)", "Light", expected, true);
        });
    }

    @Test
    public void testAsOfJoinTwoSymbolKeysCrossColumnIndices() throws Exception {
        assertMemoryLeak(() -> {
            // Master: sym1 at col 0, sym2 at col 1
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym2 SYMBOL,
                                sym1 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master VALUES
                        ('A', 'X', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('A', 'Y', 2.0, '2024-01-02T10:00:00.000000Z'),
                        ('B', 'X', 3.0, '2024-01-03T10:00:00.000000Z'),
                        ('B', 'Y', 4.0, '2024-01-04T10:00:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave VALUES
                        ('Y', 'B', 40.0, '2024-01-01T09:00:00.000000Z'),
                        ('X', 'B', 30.0, '2024-01-02T09:00:00.000000Z'),
                        ('Y', 'A', 20.0, '2024-01-02T09:30:00.000000Z'),
                        ('X', 'A', 10.0, '2024-01-03T09:00:00.000000Z')
                    """);

            String expected = """
                    sym1	sym2	val	sym21	sym11
                    A	X	1.0	\t	
                    A	Y	2.0	Y	A
                    B	X	3.0	X	B
                    B	Y	4.0	Y	B
                    """;

            String queryBody = "m.sym1, m.sym2, m.val, s.sym2, s.sym1 FROM master m ASOF JOIN slave s ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2)";
            assertAlgoAndResult(queryBody, "", "Fast", expected, true);
            assertAlgoAndResult(queryBody, "asof_dense(m s)", "Dense", expected, true);
            assertAlgoAndResult(queryBody, "asof_linear(m s)", "Light", expected, true);
        });
    }

    @Test
    public void testAsOfJoinTwoSymbolKeysEmptyMaster() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO slave VALUES
                        ('A', 'X', 10.0, '2024-01-01T09:00:00.000000Z'),
                        ('B', 'Y', 20.0, '2024-01-01T09:30:00.000000Z')
                    """);

            String expected = """
                    sym1\tsym2\tval\tprice
                    """;

            String queryBody = "m.sym1, m.sym2, m.val, s.price FROM master m ASOF JOIN slave s ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2)";
            assertAlgoAndResult(queryBody, "", "Fast", expected, true);
            assertAlgoAndResult(queryBody, "asof_dense(m s)", "Dense", expected, true);
            assertAlgoAndResult(queryBody, "asof_linear(m s)", "Light", expected, true);
        });
    }

    @Test
    public void testAsOfJoinTwoSymbolKeysEmptySlave() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master VALUES
                        ('A', 'X', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('B', 'Y', 2.0, '2024-01-01T10:01:00.000000Z')
                    """);

            String expected = """
                    sym1\tsym2\tval\tprice
                    A\tX\t1.0\tnull
                    B\tY\t2.0\tnull
                    """;

            String queryBody = "m.sym1, m.sym2, m.val, s.price FROM master m ASOF JOIN slave s ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2)";
            assertAlgoAndResult(queryBody, "", "Fast", expected, true);
            assertAlgoAndResult(queryBody, "asof_dense(m s)", "Dense", expected, true);
            assertAlgoAndResult(queryBody, "asof_linear(m s)", "Light", expected, true);
        });
    }

    @Test
    public void testAsOfJoinTwoSymbolKeysMasterOnlySymbols() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master VALUES
                        ('A', 'X', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('C', 'X', 2.0, '2024-01-01T10:01:00.000000Z'),
                        ('A', 'Z', 3.0, '2024-01-01T10:02:00.000000Z')
                    """);

            // slave has no 'C' for sym1 and no 'Z' for sym2
            execute("""
                    INSERT INTO slave VALUES
                        ('A', 'X', 10.0, '2024-01-01T09:00:00.000000Z'),
                        ('B', 'Y', 20.0, '2024-01-01T09:30:00.000000Z')
                    """);

            // Only (A, X) matches; (C, X) and (A, Z) have no match
            String expected = """
                    sym1\tsym2\tval\tprice
                    A\tX\t1.0\t10.0
                    C\tX\t2.0\tnull
                    A\tZ\t3.0\tnull
                    """;

            String queryBody = "m.sym1, m.sym2, m.val, s.price FROM master m ASOF JOIN slave s ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2)";
            assertAlgoAndResult(queryBody, "", "Fast", expected, true);
            assertAlgoAndResult(queryBody, "asof_dense(m s)", "Dense", expected, true);
            assertAlgoAndResult(queryBody, "asof_linear(m s)", "Light", expected, true);
        });
    }

    @Test
    public void testAsOfJoinTwoSymbolKeysMultiPartition() throws Exception {
        // Data spans multiple days/partitions to verify SymbolTranslatingRecord
        // works correctly when the time-frame cursor advances across partitions.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master VALUES
                        ('A', 'X', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('A', 'Y', 2.0, '2024-01-02T10:00:00.000000Z'),
                        ('B', 'X', 3.0, '2024-01-03T10:00:00.000000Z'),
                        ('A', 'X', 4.0, '2024-01-04T10:00:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave VALUES
                        ('A', 'X', 10.0, '2024-01-01T09:00:00.000000Z'),
                        ('A', 'Y', 20.0, '2024-01-01T09:30:00.000000Z'),
                        ('B', 'X', 30.0, '2024-01-02T09:00:00.000000Z'),
                        ('A', 'X', 40.0, '2024-01-03T09:00:00.000000Z')
                    """);

            // (A,X) at day1 matches slave (A,X) at day1
            // (A,Y) at day2 matches slave (A,Y) at day1
            // (B,X) at day3 matches slave (B,X) at day2
            // (A,X) at day4 matches slave (A,X) at day3 (most recent)
            String expected = """
                    sym1\tsym2\tval\tprice
                    A\tX\t1.0\t10.0
                    A\tY\t2.0\t20.0
                    B\tX\t3.0\t30.0
                    A\tX\t4.0\t40.0
                    """;

            String queryBody = "m.sym1, m.sym2, m.val, s.price FROM master m ASOF JOIN slave s ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2)";
            assertAlgoAndResult(queryBody, "", "Fast", expected, true);
            assertAlgoAndResult(queryBody, "asof_dense(m s)", "Dense", expected, true);
            assertAlgoAndResult(queryBody, "asof_linear(m s)", "Light", expected, true);
        });
    }

    @Test
    public void testAsOfJoinTwoSymbolKeysNotUsedForNonStaticSymbol() throws Exception {
        // Negative EXPLAIN test: symbolKeyJoin must NOT appear when one side
        // has a non-static symbol table (e.g., produced by a subquery).
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master VALUES
                        ('A', 'X', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('B', 'Y', 2.0, '2024-01-01T10:01:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave VALUES
                        ('A', 'X', 10.0, '2024-01-01T09:00:00.000000Z'),
                        ('B', 'Y', 20.0, '2024-01-01T09:30:00.000000Z')
                    """);

            // Slave wrapped in a subquery that casts both symbols — produces non-static symbol tables
            String query = "SELECT m.sym1, m.sym2, m.val, s.price FROM master m "
                    + "ASOF JOIN (SELECT sym1::STRING::SYMBOL AS sym1, sym2::STRING::SYMBOL AS sym2, price, ts FROM slave) s "
                    + "ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2)";
            printSql("EXPLAIN " + query);
            TestUtils.assertNotContains(sink, "symbolKeyJoin");
        });
    }

    @Test
    public void testAsOfJoinTwoSymbolKeysNotUsedForSelfJoin() throws Exception {
        // Negative EXPLAIN test: symbolKeyJoin must NOT appear for multi-symbol
        // self-joins, since master and slave share the same symbol table.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE trades (pair SYMBOL, side SYMBOL, ts #TIMESTAMP, price INT) TIMESTAMP(ts) PARTITION BY DAY",
                    leftTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO trades VALUES
                        ('BTC-USD', 'sell', '2024-01-01T00:00:00.000000Z', 1),
                        ('BTC-USD', 'buy', '2024-01-01T00:00:01.000000Z', 2),
                        ('ETH-USD', 'sell', '2024-01-01T00:00:02.000000Z', 3)
                    """);

            // ASOF self-join on two symbol keys
            String query = "SELECT * FROM trades t1 ASOF JOIN trades t2 ON(pair, side)";
            printSql("EXPLAIN " + query);
            TestUtils.assertNotContains(sink, "symbolKeyJoin");

            // LT self-join on two symbol keys
            query = "SELECT * FROM trades t1 LT JOIN trades t2 ON(pair, side)";
            printSql("EXPLAIN " + query);
            TestUtils.assertNotContains(sink, "symbolKeyJoin");
        });
    }

    @Test
    public void testAsOfJoinTwoSymbolKeysSymbolKeyJoinNotUsedForSingleKey() throws Exception {
        // Negative EXPLAIN test: symbolKeyJoin must NOT appear for single-symbol
        // key joins (those use the specialized SymbolKeyMappingRecordCopier path).
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    rightTableTimestampType.getTypeName()
            );

            execute("INSERT INTO master VALUES ('A', 1.0, '2024-01-01T10:00:00.000000Z')");

            execute("INSERT INTO slave VALUES ('A', 10.0, '2024-01-01T09:00:00.000000Z')");

            // Single symbol key — should NOT use symbolKeyJoin
            String query = "SELECT m.sym, m.val, s.price FROM master m ASOF JOIN slave s ON (m.sym = s.sym)";
            printSql("EXPLAIN " + query);
            TestUtils.assertNotContains(sink, "symbolKeyJoin");

            // Dense
            query = "SELECT /*+ asof_dense(m s) */ m.sym, m.val, s.price FROM master m ASOF JOIN slave s ON (m.sym = s.sym)";
            printSql("EXPLAIN " + query);
            TestUtils.assertNotContains(sink, "symbolKeyJoin");

            // Light
            query = "SELECT /*+ asof_linear(m s) */ m.sym, m.val, s.price FROM master m ASOF JOIN slave s ON (m.sym = s.sym)";
            printSql("EXPLAIN " + query);
            TestUtils.assertNotContains(sink, "symbolKeyJoin");
        });
    }

    @Test
    public void testAsOfJoinTwoSymbolKeysToTop() throws Exception {
        // Verifies that toTop() re-iteration produces identical results when
        // SymbolTranslatingRecord is active. The CROSS JOIN forces the ASOF JOIN
        // cursor to be reset via toTop() for each row in the multiplier table.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    rightTableTimestampType.getTypeName()
            );

            execute(
                    """
                            INSERT INTO master VALUES
                                ('A', 'X', 1.0, '2024-01-01T10:00:00.000000Z'),
                                ('A', 'Y', 2.0, '2024-01-01T10:01:00.000000Z'),
                                ('B', 'X', 3.0, '2024-01-01T10:02:00.000000Z')
                            """
            );

            execute(
                    """
                            INSERT INTO slave VALUES
                                ('A', 'X', 10.0, '2024-01-01T09:00:00.000000Z'),
                                ('A', 'Y', 20.0, '2024-01-01T09:30:00.000000Z'),
                                ('B', 'X', 30.0, '2024-01-01T09:45:00.000000Z')
                            """
            );

            execute("CREATE TABLE multiplier (id INT)");
            execute("INSERT INTO multiplier VALUES (1), (2)");

            // Results repeat twice (once for each multiplier row), testing
            // that toTop() properly preserves SymbolTranslatingRecord state
            String expected = """
                    id\tsym1\tsym2\tval\tprice
                    1\tA\tX\t1.0\t10.0
                    1\tA\tY\t2.0\t20.0
                    1\tB\tX\t3.0\t30.0
                    2\tA\tX\t1.0\t10.0
                    2\tA\tY\t2.0\t20.0
                    2\tB\tX\t3.0\t30.0
                    """;

            String query = """
                    SELECT m.id, asof_result.* FROM multiplier m
                    CROSS JOIN (
                      SELECT ma.sym1, ma.sym2, ma.val, s.price
                      FROM master ma
                      ASOF JOIN slave s ON (ma.sym1 = s.sym1 AND ma.sym2 = s.sym2)
                    ) asof_result
                    """;
            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testAsOfJoinTwoSymbolKeysWithFilter() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master VALUES
                        ('A', 'X', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('A', 'Y', 2.0, '2024-01-01T10:01:00.000000Z'),
                        ('B', 'X', 3.0, '2024-01-01T10:02:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave VALUES
                        ('A', 'X', 5.0, '2024-01-01T09:00:00.000000Z'),
                        ('A', 'X', 15.0, '2024-01-01T09:30:00.000000Z'),
                        ('A', 'Y', 20.0, '2024-01-01T09:45:00.000000Z'),
                        ('B', 'X', 30.0, '2024-01-01T09:50:00.000000Z')
                    """);

            // Filter on slave: price > 10 — exercises FilteredAsOfJoinFastRecordCursorFactory
            // (A,X) should match slave (A,X) at 09:30 with price=15 (price=5 filtered out)
            String expected = """
                    sym1\tsym2\tval\tprice
                    A\tX\t1.0\t15.0
                    A\tY\t2.0\t20.0
                    B\tX\t3.0\t30.0
                    """;

            String query = "SELECT m.sym1, m.sym2, m.val, s.price FROM master m ASOF JOIN (SELECT * FROM slave WHERE price > 10) s ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2)";
            printSql("EXPLAIN " + query);
            if (isBatchEngine()) {
                // BATCH uses Asof Join Frame Lookup with pushed slave filter instead of LEGACY Filtered AsOf Join Fast.
                TestUtils.assertContains(sink, "Asof Join Frame Lookup");
                TestUtils.assertContains(sink, "filter: price > 10");
            } else {
                TestUtils.assertContains(sink, "Filtered AsOf Join Fast");
                TestUtils.assertContains(sink, "symbolKeyJoin: true");
            }
            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // asof_linear hint bypasses filter stealing, exercising the Light
            // factory with multi-symbol key optimization on a pre-filtered subquery.
            String queryBody = "m.sym1, m.sym2, m.val, s.price FROM master m ASOF JOIN (SELECT * FROM slave WHERE price > 10) s ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2)";
            assertAlgoAndResult(queryBody, "asof_linear(m s)", "Light", expected, true);
        });
    }

    @Test
    public void testAsOfJoinTwoSymbolKeysWithNulls() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master VALUES
                        ('A', NULL, 1.0, '2024-01-01T10:00:00.000000Z'),
                        (NULL, 'X', 2.0, '2024-01-01T10:01:00.000000Z'),
                        ('A', 'X', 3.0, '2024-01-01T10:02:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave VALUES
                        ('A', NULL, 10.0, '2024-01-01T09:00:00.000000Z'),
                        (NULL, 'X', 20.0, '2024-01-01T09:30:00.000000Z'),
                        ('A', 'X', 30.0, '2024-01-01T09:45:00.000000Z')
                    """);

            String expected = """
                    sym1\tsym2\tval\tprice
                    A\t\t1.0\t10.0
                    \tX\t2.0\t20.0
                    A\tX\t3.0\t30.0
                    """;

            String queryBody = "m.sym1, m.sym2, m.val, s.price FROM master m ASOF JOIN slave s ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2)";
            assertAlgoAndResult(queryBody, "", "Fast", expected, true);
            assertAlgoAndResult(queryBody, "asof_dense(m s)", "Dense", expected, true);
            assertAlgoAndResult(queryBody, "asof_linear(m s)", "Light", expected, true);
        });
    }

    @Test
    public void testAsOfJoinTwoSymbolKeysWithReversedSymbolOrder() throws Exception {
        // Master and slave insert symbols in different order, so symbol IDs differ.
        // SymbolTranslatingRecord must correctly map master IDs to slave IDs.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            // Master inserts B first (ID=0), then A (ID=1)
            execute("""
                    INSERT INTO master VALUES
                        ('B', 'Y', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('A', 'X', 2.0, '2024-01-01T10:01:00.000000Z'),
                        ('B', 'X', 3.0, '2024-01-01T10:02:00.000000Z'),
                        ('A', 'Y', 4.0, '2024-01-01T10:03:00.000000Z')
                    """);

            // Slave inserts A first (ID=0), then B (ID=1) — reversed symbol table
            execute("""
                    INSERT INTO slave VALUES
                        ('A', 'X', 10.0, '2024-01-01T09:00:00.000000Z'),
                        ('A', 'Y', 20.0, '2024-01-01T09:30:00.000000Z'),
                        ('B', 'X', 30.0, '2024-01-01T09:45:00.000000Z'),
                        ('B', 'Y', 40.0, '2024-01-01T09:50:00.000000Z')
                    """);

            String expected = """
                    sym1\tsym2\tval\tprice
                    B\tY\t1.0\t40.0
                    A\tX\t2.0\t10.0
                    B\tX\t3.0\t30.0
                    A\tY\t4.0\t20.0
                    """;

            String queryBody = "m.sym1, m.sym2, m.val, s.price FROM master m ASOF JOIN slave s ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2)";
            assertAlgoAndResult(queryBody, "", "Fast", expected, true);
            assertAlgoAndResult(queryBody, "asof_dense(m s)", "Dense", expected, true);
            assertAlgoAndResult(queryBody, "asof_linear(m s)", "Light", expected, true);
        });
    }

    @Test
    public void testAsOfJoinWhereEqualityReadsCrossJoinedTable() throws Exception {
        // The WHERE equality reads the ASOF/LT slave and a table CROSS-joined before it.
        // The CROSS-joined table runs after the ASOF join, so the equality keys its join.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE ta (ts #TIMESTAMP, x INT, k INT) TIMESTAMP(ts)", leftTableTimestampType.getTypeName());
            execute("INSERT INTO ta VALUES ('2024-01-01T00:00:02.000000Z', 10, 1)");
            execute("CREATE TABLE f1 (a1 INT, b1 INT)");
            execute("INSERT INTO f1 VALUES (1, 2), (3, 1)");
            executeWithRewriteTimestamp("CREATE TABLE td (ts #TIMESTAMP, k INT, v SYMBOL) TIMESTAMP(ts)", rightTableTimestampType.getTypeName());
            execute("INSERT INTO td VALUES ('2024-01-01T00:00:01.000000Z', 1, 'a1')");

            final String expected = """
                    x\ta1\tv
                    10\t1\ta1
                    """;
            assertQuery("SELECT ta.x, f1.a1, td.v FROM ta CROSS JOIN f1 ASOF JOIN td ON (k) WHERE td.k = f1.a1 ORDER BY a1")
                    .noLeakCheck()
                    .withPlanContaining("condition: f1.a1=td.k", "condition: td.k=ta.k")
                    .withBatchPlanContaining("Hash Join", "Asof Join Frame Lookup", "condition: td.k = f1.a1", "condition: ta.k = td.k")
                    .returns(expected);
            assertQuery("SELECT ta.x, f1.a1, td.v FROM ta CROSS JOIN f1 LT JOIN td ON (k) WHERE td.k = f1.a1 ORDER BY a1")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT ta.x, f1.a1, td.v FROM ta CROSS JOIN f1 ASOF JOIN td ON (k) WHERE f1.a1 = td.k ORDER BY a1")
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testAsOfJoinWithIndexSearchHint() throws Exception {
        assertMemoryLeak(() -> {
            // Create tables with symbol index
            executeWithRewriteTimestamp(
                    """
                            create table orders as (
                              select\s
                                rnd_symbol('A', 'B', 'C') as sym,
                                cast(x as #TIMESTAMP) as ts
                              from long_sequence(100)
                            ) timestamp(ts) partition by DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            create table trades as (
                              select\s
                                rnd_symbol('A', 'B', 'C') as sym,
                                cast(x + 10 as #TIMESTAMP) as ts
                              from long_sequence(50)
                            ), index(sym) timestamp(ts) partition by DAY""",
                    rightTableTimestampType.getTypeName()
            );

            // Query with asof_index hint
            String query = "SELECT /*+ asof_index(orders trades) */ * FROM orders " +
                    "ASOF JOIN trades ON (sym)";

            // Verify the query plan shows indexed search
            printSql("EXPLAIN " + query);
            TestUtils.assertContains(sink, isBatchEngine() ? "Asof Join Frame Lookup" : "AsOf Join Indexed");

            // Execute and verify existence of results
            printSql(query);
            Assert.assertFalse(sink.isEmpty());
        });
    }

    @Test
    public void testAsOfJoinWithLinearSearchHint() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table orders as (\n" +
                            "  select \n" +
                            "    concat('sym_', rnd_int(0, 10, 0))::symbol as order_symbol,\n" +
                            "    rnd_double() price,\n" +
                            "    rnd_double() volume,\n" +
                            "    ('2025'::timestamp + x * 200_000_000L + rnd_int(0, 10_000, 0))::" + leftTableTimestampType.getTypeName() + " as ts,\n" +
                            "  from long_sequence(5)\n" +
                            ") timestamp(ts) partition by day;\n",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp("create table market_data as (\n" +
                            "  select \n" +
                            "    concat('sym_', rnd_int(0, 10, 0))::symbol as market_data_symbol,\n" +
                            "    rnd_double() bid,\n" +
                            "    rnd_double() ask,\n" +
                            "    ('2025'::timestamp + x * 100_000L + rnd_int(0, 10_000, 0))::" + rightTableTimestampType.getTypeName() + " as ts,\n" +
                            "  from long_sequence(10_000)\n" +
                            ") timestamp(ts) partition by day;",
                    rightTableTimestampType.getTypeName()
            );

            String queryBody = """
                    * from (
                      select orders.ts, bid, md.market_data_symbol, orders.order_symbol, md.md_ts as order_ts, price from oRdERS
                      asof join (
                        select ts as md_ts, market_Data_symbol, bid from market_data
                        where market_data_symbol = 'sym_1'\s
                      ) MD \s
                      where orders.ts > '2025-01-01T00:00:00.000000000Z'\s
                      and bid > price
                    );""";
            String queryWithoutHint = "select " + queryBody;
            String queryWithLinearHint = "select /*+ asof_linear(orders md) */ " + queryBody;

            if (!isBatchEngine()) {
                // plan with the linear search hint should NOT use the FAST ASOF
                assertQuery("EXPLAIN " + queryWithLinearHint)
                        .noRandomAccess()
                        .expectSize()
                        .noLeakCheck()
                        .returns("QUERY PLAN\n" +
                                "SelectedRecord\n" +
                                "    Filter filter: oRdERS.price<MD.bid\n" +
                                "        AsOf Join\n" +
                                "            PageFrame\n" +
                                "                Row forward scan\n" +
                                "                Interval forward scan on: orders\n" +
                                (leftTableTimestampType == TestTimestampType.MICRO ?
                                        "                  intervals: [(\"2025-01-01T00:00:00.000001Z\",\"MAX\")]\n" :
                                        "                  intervals: [(\"2025-01-01T00:00:00.000000001Z\",\"MAX\")]\n") +
                                "            SelectedRecord\n" +
                                "                Async " + (JitUtil.isJitSupported() ? "JIT " : "") + "Filter workers: 1\n" +
                                "                  filter: market_data_symbol='sym_1'\n" +
                                "                    PageFrame\n" +
                                "                        Row forward scan\n" +
                                "                        Frame forward scan on: market_data\n");

                String expectedPlan = "QUERY PLAN\n" +
                        "SelectedRecord\n" +
                        "    Filter filter: oRdERS.price<MD.bid\n" +
                        "        Filtered AsOf Join Fast\n" +
                        "          filter: market_data_symbol='sym_1'\n" +
                        "            PageFrame\n" +
                        "                Row forward scan\n" +
                        "                Interval forward scan on: orders\n" +
                        (leftTableTimestampType == TestTimestampType.MICRO ?
                                "                  intervals: [(\"2025-01-01T00:00:00.000001Z\",\"MAX\")]\n" :
                                "                  intervals: [(\"2025-01-01T00:00:00.000000001Z\",\"MAX\")]\n") +
                        "            PageFrame\n" +
                        "                Row forward scan\n" +
                        "                Frame forward scan on: market_data\n";
                // query without Linear hint should use the fast asof join
                assertQuery("EXPLAIN " + queryWithoutHint)
                        .noRandomAccess()
                        .expectSize()
                        .noLeakCheck()
                        .returns(expectedPlan);
            } else {
                // Batch engine ignores legacy asof_linear hints and uses Asof Join Frame Lookup with pushed slave filter.
                assertQuery(queryWithLinearHint)
                        .noLeakCheck()
                        .assertsPlanContaining("Asof Join Frame Lookup", "Interval Scan", "filter: market_data_symbol = 'sym_1'");
                assertQuery(queryWithoutHint)
                        .noLeakCheck()
                        .assertsPlanContaining("Asof Join Frame Lookup", "Interval Scan", "filter: market_data_symbol = 'sym_1'");
            }

            // both queries must return the same result
            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());

            String expectedResult = "ts\tbid\tmarket_data_symbol\torder_symbol\torder_ts\tprice\n" +
                    "2025-01-01T00:03:20.003570" + leftSuffix + "\t0.18646912884414946\tsym_1\tsym_4\t2025-01-01T00:03:19.407091" + rightSuffix + "\t0.08486964232560668\n" +
                    "2025-01-01T00:06:40.006304" + leftSuffix + "\t0.9130994629783138\tsym_1\tsym_2\t2025-01-01T00:06:37.303610" + rightSuffix + "\t0.8423410920883345\n" +
                    "2025-01-01T00:13:20.002056" + leftSuffix + "\t0.24872951622414008\tsym_1\tsym_4\t2025-01-01T00:13:19.909382" + rightSuffix + "\t0.0367581207471136\n" +
                    "2025-01-01T00:16:40.009947" + leftSuffix + "\t0.5071618579762882\tsym_1\tsym_6\t2025-01-01T00:16:39.800653" + rightSuffix + "\t0.3100545983862456\n";

            assertQuery(queryWithLinearHint)
                    .timestamp("ts")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expectedResult);
            assertQuery(queryWithoutHint)
                    .timestamp("ts")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expectedResult);
        });
    }

    @Test
    public void testAsOfJoinWithLinearSearchHintSimple() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            create table t1 as (
                              select
                                rnd_symbol('A', 'B', 'C') as sym,
                                cast(x as #TIMESTAMP) as ts
                              from long_sequence(100)
                            ) timestamp(ts) partition by DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            create table t2 as (
                              select
                                rnd_symbol('A', 'B', 'C') as sym,
                                cast(x as #TIMESTAMP) as ts
                              from long_sequence(100)
                            ), index(sym) timestamp(ts) partition by DAY""",
                    rightTableTimestampType.getTypeName()
            );

            // Query with asof_linear hint (forces linear search)
            String query = "SELECT /*+ asof_linear(t1 t2) */ * FROM t1 " +
                    "ASOF JOIN t2 ON (sym)";

            printSql("EXPLAIN " + query);
            TestUtils.assertContains(sink, isBatchEngine() ? "Asof Join Frame Lookup" : "AsOf Join Light");

            // Execute and verify results
            printSql(query);
            Assert.assertFalse(sink.isEmpty());
        });
    }

    @Test
    public void testAsOfJoinWithMultipleHints() throws Exception {
        assertMemoryLeak(() -> {
            // Create test tables with symbols
            executeWithRewriteTimestamp(
                    """
                            create table events as (
                              select\s
                                rnd_symbol('TYPE1', 'TYPE2', 'TYPE3') as event_type,
                                cast(x as #TIMESTAMP) as ts
                              from long_sequence(200)
                            ) timestamp(ts) partition by DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            create table responses as (
                              select\s
                                rnd_symbol('TYPE1', 'TYPE2', 'TYPE3') as event_type,
                                cast(x + 10 as #TIMESTAMP) as ts
                              from long_sequence(100)
                            ), index(event_type) timestamp(ts) partition by DAY""",
                    rightTableTimestampType.getTypeName()
            );

            // Test that linear search hint takes precedence over index search
            String query = "SELECT /*+ asof_linear(events responses) asof_index(events responses) */ * " +
                    "FROM events ASOF JOIN responses ON (event_type)";

            printSql("EXPLAIN " + query);
            // Linear search should take precedence on legacy; batch engine uses unified Asof Join Frame Lookup.
            TestUtils.assertContains(sink, isBatchEngine() ? "Asof Join Frame Lookup" : "AsOf Join Light");
        });
    }

    @Test
    public void testAsOfJoinWithSymbolAndOtherColumnInOnClause_Dense() throws Exception {
        // Requires asof_dense hint to trigger this path.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE t1 (
                                sym SYMBOL,
                                val INT,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY
                            """,
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE t2 (
                                sym SYMBOL,
                                val INT,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY
                            """,
                    rightTableTimestampType.getTypeName()
            );

            execute("INSERT INTO t1 VALUES ('A', 1, '2024-01-01T10:00:00.000000Z')");
            execute("INSERT INTO t2 VALUES ('A', 1, '2024-01-01T09:00:00.000000Z')");
            execute("INSERT INTO t2 VALUES ('A', 2, '2024-01-01T10:00:00.000000Z')");

            // ASOF JOIN with asof_dense hint + symbol AND val in ON clause
            String query = "SELECT /*+ asof_dense(t1 t2) */ t1.sym, t1.val, t1.ts, t2.sym as sym2, t2.val as val2, t2.ts as ts2 " +
                    "FROM t1 ASOF JOIN t2 ON (t1.sym = t2.sym) AND (t1.val = t2.val)";

            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());
            var expected = String.format("""
                    sym\tval\tts\tsym2\tval2\tts2
                    A\t1\t2024-01-01T10:00:00.000000%1$s\tA\t1\t2024-01-01T09:00:00.000000%2$s
                    """, leftSuffix, rightSuffix);

            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testAsOfJoinWithSymbolAndOtherColumnInOnClause_Fast() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE t1 (
                                sym SYMBOL,
                                val INT,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY
                            """,
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE t2 (
                                sym SYMBOL,
                                val INT,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY
                            """,
                    rightTableTimestampType.getTypeName()
            );

            // Insert data where:
            // - t1 has ('A', 1) at 10:00
            // - t2 has ('A', 2) at 10:00 - same symbol, DIFFERENT val
            // - t2 has ('A', 1) at 09:00 - same symbol, same val but earlier
            execute("INSERT INTO t1 VALUES ('A', 1, '2024-01-01T10:00:00.000000Z')");
            execute("INSERT INTO t2 VALUES ('A', 1, '2024-01-01T09:00:00.000000Z')");
            execute("INSERT INTO t2 VALUES ('A', 2, '2024-01-01T10:00:00.000000Z')");

            // ASOF JOIN with symbol AND val in ON clause (no LIMIT = TimeFrameCursor enabled)
            // Should match t1('A',1) with t2('A',1) at 09:00 (same sym+val, earlier timestamp)
            // Should NOT match with t2('A',2) at 10:00 (different val)
            String query = "SELECT t1.sym, t1.val, t1.ts, t2.sym as sym2, t2.val as val2, t2.ts as ts2 " +
                    "FROM t1 ASOF JOIN t2 ON (t1.sym = t2.sym) AND (t1.val = t2.val)";

            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());
            // Expected: match with ('A', 1) at 09:00
            var expected = String.format("""
                    sym\tval\tts\tsym2\tval2\tts2
                    A\t1\t2024-01-01T10:00:00.000000%1$s\tA\t1\t2024-01-01T09:00:00.000000%2$s
                    """, leftSuffix, rightSuffix);

            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testAsOfJoinWithSymbolAndOtherColumnInOnClause_Indexed() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE t1 (
                                sym SYMBOL,
                                val INT,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY
                            """,
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE t2 (
                                sym SYMBOL INDEX,
                                val INT,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY
                            """,
                    rightTableTimestampType.getTypeName()
            );

            execute("INSERT INTO t1 VALUES ('A', 1, '2024-01-01T10:00:00.000000Z')");
            execute("INSERT INTO t2 VALUES ('A', 1, '2024-01-01T09:00:00.000000Z')");
            execute("INSERT INTO t2 VALUES ('A', 2, '2024-01-01T10:00:00.000000Z')");

            // ASOF JOIN with asof_index hint + symbol AND val in ON clause
            String query = "SELECT /*+ asof_index(t1 t2) */ t1.sym, t1.val, t1.ts, t2.sym as sym2, t2.val as val2, t2.ts as ts2 " +
                    "FROM t1 ASOF JOIN t2 ON (t1.sym = t2.sym) AND (t1.val = t2.val)";

            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());
            var expected = String.format("""
                    sym\tval\tts\tsym2\tval2\tts2
                    A\t1\t2024-01-01T10:00:00.000000%1$s\tA\t1\t2024-01-01T09:00:00.000000%2$s
                    """, leftSuffix, rightSuffix);

            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testAsOfJoinWithTopDownFilteredDateaddTimestampProjection() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("""
                            CREATE TABLE fx_trades (
                                timestamp #TIMESTAMP,
                                trade_id INT,
                                symbol SYMBOL
                            ) TIMESTAMP(timestamp) PARTITION BY DAY
                            """,
                    leftTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO fx_trades VALUES
                        ('2026-04-14T00:00:10.000000Z', 1, 'EURUSD'),
                        ('2026-04-14T00:01:10.000000Z', 2, 'EURUSD')
                    """);

            executeWithRewriteTimestamp("""
                            CREATE TABLE market_data (
                                timestamp #TIMESTAMP,
                                symbol SYMBOL,
                                best_bid DOUBLE,
                                best_ask DOUBLE
                            ) TIMESTAMP(timestamp) PARTITION BY DAY
                            """,
                    rightTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO market_data VALUES
                        ('2026-04-14T00:00:30.000000Z', 'EURUSD', 1.09, 1.11),
                        ('2026-04-14T00:01:30.000000Z', 'EURUSD', 1.19, 1.21)
                    """);

            assertQuery("""
                    WITH trades_yday AS (
                        SELECT timestamp, trade_id, symbol
                        FROM fx_trades
                        WHERE symbol = 'EURUSD'
                            AND timestamp >= '2026-04-14T00:00:00Z'
                            AND timestamp < '2026-04-15T00:00:00Z'
                        LIMIT 2
                    ),
                    market_data_p30 AS (
                        SELECT dateadd('s', -30, timestamp) AS timestamp, symbol, best_bid, best_ask
                        FROM market_data
                        WHERE symbol = 'EURUSD'
                    )
                    SELECT t.trade_id, t.timestamp, md.best_bid, md.best_ask
                    FROM trades_yday t
                    ASOF JOIN market_data_p30 md ON (symbol)
                    """)
                    .timestamp("timestamp")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(replaceTimestampSuffix("""
                                    trade_id\ttimestamp\tbest_bid\tbest_ask
                                    1\t2026-04-14T00:00:10.000000Z\t1.09\t1.11
                                    2\t2026-04-14T00:01:10.000000Z\t1.19\t1.21
                                    """,
                            leftTableTimestampType.getTypeName()));
        });
    }

    @Test
    public void testAsOfJoinWithTopDownFilteredDateaddTimestampProjectionOnMaster() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("""
                            CREATE TABLE fx_trades (
                                timestamp #TIMESTAMP,
                                trade_id INT,
                                symbol SYMBOL
                            ) TIMESTAMP(timestamp) PARTITION BY DAY
                            """,
                    leftTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO fx_trades VALUES
                        ('2026-04-14T00:00:40.000000Z', 1, 'EURUSD'),
                        ('2026-04-14T00:01:40.000000Z', 2, 'EURUSD')
                    """);

            executeWithRewriteTimestamp("""
                            CREATE TABLE market_data (
                                timestamp #TIMESTAMP,
                                symbol SYMBOL,
                                best_bid DOUBLE
                            ) TIMESTAMP(timestamp) PARTITION BY DAY
                            """,
                    rightTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO market_data VALUES
                        ('2026-04-14T00:00:20.000000Z', 'EURUSD', 1.09),
                        ('2026-04-14T00:01:20.000000Z', 'EURUSD', 1.19)
                    """);

            assertQuery("""
                            WITH trades_p30 AS (
                                SELECT dateadd('s', -30, timestamp) AS timestamp, trade_id, symbol
                                FROM fx_trades
                                WHERE symbol = 'EURUSD'
                            )
                            SELECT t.trade_id, md.best_bid
                            FROM trades_p30 t
                            ASOF JOIN market_data md ON (symbol)
                    """)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            trade_id\tbest_bid
                            1\tnull
                            2\t1.09
                            """);
        });
    }

    @Test
    public void testAsOfSelfJoinOnSymbolSharedBySymbolColumns() throws Exception {
        // t2.s pairs with its namesake t1.s and with t1.s2. The self-join key t1.s = t2.s could
        // compare symbol ids, but t2.s needs one encoding, so the join compares both keys as strings.
        // The SPLICE section also covers the master-side case, where t1.s is the shared column.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, s SYMBOL, s2 SYMBOL, str STRING, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO t VALUES
                    (1, 'A', 'A', 'A', 'A', 1::TIMESTAMP),
                    (2, 'A', 'B', 'B', 'B', 2::TIMESTAMP),
                    (3, 'B', 'B', 'B', 'B', 3::TIMESTAMP),
                    (4, NULL, NULL, NULL, NULL, 4::TIMESTAMP),
                    (5, 'B', NULL, NULL, NULL, 5::TIMESTAMP),
                    (6, NULL, 'A', 'A', 'A', 6::TIMESTAMP),
                    (7, 'A', 'A', 'A', 'A', 7::TIMESTAMP)
                    """);
            execute("CREATE TABLE u AS (SELECT * FROM t) TIMESTAMP(ts)");

            final String expectedAsOf = """
                    id\tid1
                    1\t1
                    2\tnull
                    3\t3
                    4\t4
                    5\tnull
                    6\tnull
                    7\t7
                    """;
            final String expectedAsOfMatched = """
                    id\tid1
                    1\t1
                    3\t3
                    4\t4
                    7\t7
                    """;
            final String expectedLt = """
                    id\tid1
                    1\tnull
                    2\tnull
                    3\tnull
                    4\tnull
                    5\tnull
                    6\tnull
                    7\t2
                    """;
            final String expectedLtMatched = """
                    id\tid1
                    7\t2
                    """;
            final String[] onClauses = {
                    "t1.s = t2.s AND t1.s2 = t2.s",
                    "t1.s2 = t2.s AND t1.s = t2.s",
                    "t1.s = t2.s AND t1.str = t2.s",
                    "t1.str = t2.s AND t1.s = t2.s"
            };
            for (String join : new String[]{"ASOF", "LT"}) {
                final String expected = join.equals("ASOF") ? expectedAsOf : expectedLt;
                final String expectedMatched = join.equals("ASOF") ? expectedAsOfMatched : expectedLtMatched;
                final String[] hints = join.equals("ASOF")
                        ? new String[]{"", "/*+ asof_linear(t1 t2) */ ", "/*+ asof_dense(t1 t2) */ "}
                        : new String[]{""};
                for (String hint : hints) {
                    for (int i = 0; i < onClauses.length; i++) {
                        final String query = "SELECT " + hint + "t1.id, t2.id FROM t t1 " + join + " JOIN t t2 ON " + onClauses[i];
                        assertQuery(query)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns(expected);
                        assertQuery(query + " WHERE t2.id != NULL")
                                .noLeakCheck()
                                .noRandomAccess()
                                .returns(expectedMatched);
                        // the full-fat join does not support the STRING column of the slave table
                        if (i < 2) {
                            assertQuery(query)
                                    .noLeakCheck()
                                    .fullFatJoins()
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns(expected);
                        }
                    }
                }
            }

            // SPLICE self-join returns the same rows as SPLICE against a copy of the table
            final String spliceCopyQuery = "SELECT t1.id, t2.id FROM t t1 SPLICE JOIN u t2 ON t1.s = t2.s AND t1.s2 = t2.s";
            final String spliceSelfQuery = "SELECT t1.id, t2.id FROM t t1 SPLICE JOIN t t2 ON t1.s = t2.s AND t1.s2 = t2.s";
            // the master keys (s, s2) of rows 2, 5 and 6 match no slave key (s, s), and slave rows 2, 5 and 6 pair with
            // the latest master row of their keys (A, A), (B, B) and (NULL, NULL)
            final String expectedSplice = """
                    id\tid1
                    1\t1
                    1\t2
                    2\tnull
                    3\t3
                    4\t4
                    3\t5
                    5\tnull
                    4\t6
                    6\tnull
                    7\t7
                    """;
            assertQuery(spliceCopyQuery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(expectedSplice);
            assertQuery(spliceSelfQuery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(expectedSplice);
            // t1.s pairs with its namesake t2.s and with t2.s2, so the master column t1.s needs one encoding;
            // only SPLICE keeps both keys, the other joins turn t2.s = t2.s2 into a filter. The slave keys (s, s2) of
            // rows 2, 5 and 6 match no master key (s, s), and master rows 2, 5 and 6 pair with the latest slave row of
            // their keys (A, A), (B, B) and (NULL, NULL).
            final String expectedMasterSharedSplice = """
                    id\tid1
                    1\t1
                    null\t2
                    2\t1
                    3\t3
                    4\t4
                    null\t5
                    5\t3
                    null\t6
                    6\t4
                    7\t7
                    """;
            for (String on : new String[]{"t1.s = t2.s AND t1.s = t2.s2", "t1.s = t2.s2 AND t1.s = t2.s"}) {
                assertQuery("SELECT t1.id, t2.id FROM t t1 SPLICE JOIN u t2 ON " + on)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(expectedMasterSharedSplice);
                assertQuery("SELECT t1.id, t2.id FROM t t1 SPLICE JOIN t t2 ON " + on)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(expectedMasterSharedSplice);
            }

            // SYMBOL and VARCHAR keys sharing a column compare VARCHAR values
            assertQuery("SELECT t1.id, t2.id FROM t t1 ASOF JOIN t t2 ON t1.s = t2.s AND t1.v = t2.s")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expectedAsOf);
        });
    }

    @Test
    public void testAsOfSelfJoinSymbolAndStringKeyIndexCollision() throws Exception {
        // A self-join compares a.sym = b.sym as raw symbol keys and does not set its bits, but
        // JoinBinder.bindJoinConditions() sets the bits for a.side = b.side_str on both sides. The projection puts
        // b.side_str at slave column 1, so the stray bit makes the master sink write a.sym (master
        // column 1) as a string while the slave sink writes b.sym as an int.
        assertMemoryLeak(() -> {
            createBook();
            assertAlgoAndResult(
                    "a.ts, a.sym, b.qty FROM book a ASOF JOIN book b ON a.sym = b.sym AND a.side = b.side_str",
                    "",
                    "Fast",
                    replaceTimestampSuffix("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\t1
                            2024-01-01T00:00:02.000000Z\tMSFT\t2
                            2024-01-01T00:00:03.000000Z\tIBM\tnull
                            2024-01-01T00:00:04.000000Z\tAAPL\t4
                            """, leftTableTimestampType.getTypeName())
            );
        });
    }

    @Test
    public void testAsOfSelfJoinSymbolAndStringKeyIndexCollisionFullFat() throws Exception {
        assertMemoryLeak(() -> {
            createBook();
            assertQuery("SELECT a.ts, a.sym, b.qty FROM book a ASOF JOIN book b ON a.sym = b.sym AND a.side = b.side_str")
                    .noLeakCheck()
                    .fullFatJoins()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\t1
                            2024-01-01T00:00:02.000000Z\tMSFT\t2
                            2024-01-01T00:00:03.000000Z\tIBM\tnull
                            2024-01-01T00:00:04.000000Z\tAAPL\t4
                            """, leftTableTimestampType.getTypeName()));
        });
    }

    @Test
    public void testCursorToTop() throws Exception {
        assertMemoryLeak(() -> {
            // Verifies that toTop() properly clears the memoization state in AsOfJoinMemoizedRecordCursor.
            // The CROSS JOIN forces the ASOF JOIN cursor to be reset via toTop() for each row in the multiplier table.
            // After toTop(), the memoization cache (rememberedSymbols map and scanned range tracking) must be cleared
            // so that the second iteration produces identical results to the first iteration.

            // Create left table for ASOF JOIN
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE trades (
                                symbol SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) PARTITION BY DAY
                            """,
                    leftTableTimestampType.getTypeName()
            );
            // Insert trades with repeating symbols and interleaved timestamps
            // This will test that memoization correctly caches and reuses previous matches
            execute("INSERT INTO trades VALUES ('AAPL', 150.0, '2024-01-01T10:00:00.000000Z')");
            execute("INSERT INTO trades VALUES ('GOOGL', 100.0, '2024-01-01T11:00:00.000000Z')");
            execute("INSERT INTO trades VALUES ('MSFT', 200.0, '2024-01-01T12:00:00.000000Z')");
            execute("INSERT INTO trades VALUES ('AAPL', 151.0, '2024-01-01T13:00:00.000000Z')");  // AAPL again - should reuse memoized data
            execute("INSERT INTO trades VALUES ('GOOGL', 101.0, '2024-01-01T14:00:00.000000Z')"); // GOOGL again
            execute("INSERT INTO trades VALUES ('TSLA', 250.0, '2024-01-01T15:00:00.000000Z')"); // New symbol
            execute("INSERT INTO trades VALUES ('AAPL', 152.0, '2024-01-01T16:00:00.000000Z')");  // AAPL third time
            execute("INSERT INTO trades VALUES ('MSFT', 201.0, '2024-01-01T17:00:00.000000Z')"); // MSFT again

            // Create right table for ASOF JOIN
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE quotes (
                                symbol SYMBOL,
                                bid DOUBLE,
                                ask DOUBLE,
                                ts #TIMESTAMP
                            ) timestamp(ts) PARTITION BY DAY
                            """,
                    rightTableTimestampType.getTypeName()
            );
            // Insert quotes with interleaved timestamps relative to trades
            // This creates a complex pattern where memoization needs to track multiple symbols
            execute("INSERT INTO quotes VALUES ('AAPL', 149.5, 150.5, '2024-01-01T09:00:00.000000Z')");  // Before first AAPL trade
            execute("INSERT INTO quotes VALUES ('GOOGL', 99.5, 100.5, '2024-01-01T10:30:00.000000Z')"); // Between AAPL and GOOGL trades
            execute("INSERT INTO quotes VALUES ('MSFT', 199.5, 200.5, '2024-01-01T11:30:00.000000Z')"); // Between GOOGL and MSFT trades
            execute("INSERT INTO quotes VALUES ('AAPL', 150.5, 151.5, '2024-01-01T12:30:00.000000Z')");  // Between MSFT and 2nd AAPL trade
            execute("INSERT INTO quotes VALUES ('GOOGL', 100.5, 101.5, '2024-01-01T13:30:00.000000Z')"); // Between 2nd AAPL and 2nd GOOGL
            execute("INSERT INTO quotes VALUES ('TSLA', 249.5, 250.5, '2024-01-01T14:30:00.000000Z')"); // Between 2nd GOOGL and TSLA trade
            execute("INSERT INTO quotes VALUES ('AAPL', 151.5, 152.5, '2024-01-01T15:30:00.000000Z')");  // Between TSLA and 3rd AAPL
            execute("INSERT INTO quotes VALUES ('MSFT', 200.5, 201.5, '2024-01-01T16:30:00.000000Z')"); // Between 3rd AAPL and 2nd MSFT

            // Create a small table to CROSS JOIN with - this will cause toTop() to be called
            execute("CREATE TABLE multiplier (id INT)");
            execute("INSERT INTO multiplier VALUES (1)");
            execute("INSERT INTO multiplier VALUES (2)");

            // CROSS JOIN will iterate through the ASOF JOIN result multiple times,
            // calling toTop() on the ASOF JOIN cursor for each row in the multiplier table
            String query = """
                    SELECT /*+ ASOF_MEMOIZED(t q) */ m.id, asof_result.* FROM multiplier m
                    CROSS JOIN (
                      SELECT t.symbol, t.price, q.bid, q.ask
                      FROM trades t
                      ASOF JOIN quotes q ON t.symbol = q.symbol
                    ) asof_result
                    """;

            // Expected results: Each trade matches with the most recent quote at or before its timestamp
            // The pattern repeats twice (once for each multiplier row), testing that toTop() properly clears state
            String expected = """
                    id\tsymbol\tprice\tbid\task
                    1\tAAPL\t150.0\t149.5\t150.5
                    1\tGOOGL\t100.0\t99.5\t100.5
                    1\tMSFT\t200.0\t199.5\t200.5
                    1\tAAPL\t151.0\t150.5\t151.5
                    1\tGOOGL\t101.0\t100.5\t101.5
                    1\tTSLA\t250.0\t249.5\t250.5
                    1\tAAPL\t152.0\t151.5\t152.5
                    1\tMSFT\t201.0\t200.5\t201.5
                    2\tAAPL\t150.0\t149.5\t150.5
                    2\tGOOGL\t100.0\t99.5\t100.5
                    2\tMSFT\t200.0\t199.5\t200.5
                    2\tAAPL\t151.0\t150.5\t151.5
                    2\tGOOGL\t101.0\t100.5\t101.5
                    2\tTSLA\t250.0\t249.5\t250.5
                    2\tAAPL\t152.0\t151.5\t152.5
                    2\tMSFT\t201.0\t200.5\t201.5
                    """;

            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // Verify the plan uses Memoized scan
            sink.clear();
            printSql("EXPLAIN " + query);
            // BATCH uses unified Asof Join Frame Lookup instead of LEGACY AsOf Join Memoized.
            TestUtils.assertContains(sink, isBatchEngine() ? "Asof Join Frame Lookup" : "AsOf Join Memoized");
        });
    }

    @Test
    public void testExplicitTimestampIsNotNecessaryWhenAsofJoiningExplicitlyOrderedTables() throws Exception {
        testExplicitTimestampIsNotNecessaryWhenJoining("asof join", "ts");
    }

    @Test
    public void testExplicitTimestampIsNotNecessaryWhenLtJoiningExplicitlyOrderedTables() throws Exception {
        testExplicitTimestampIsNotNecessaryWhenJoining("lt join", "ts");
    }

    @Test
    public void testExplicitTimestampIsNotNecessaryWhenSpliceJoiningExplicitlyOrderedTables() throws Exception {
        testExplicitTimestampIsNotNecessaryWhenJoining("splice join", null);
    }

    @Test
    public void testFullAsOfJoinDoesNotConvertSymbolKeyToString() throws Exception {
        testFullJoinDoesNotConvertSymbolKeyToString("asof join");
    }

    @Test
    public void testFullLtJoinDoesNotConvertSymbolKeyToString() throws Exception {
        testFullJoinDoesNotConvertSymbolKeyToString("lt join");
    }

    @Test
    public void testGetStaticSymbolTable() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("""
                            CREATE TABLE trades (
                                symbol SYMBOL,
                                side SYMBOL,
                                price DOUBLE,
                                amount DOUBLE,
                                timestamp TIMESTAMP
                            ) timestamp(timestamp) PARTITION BY HOUR
                            """,
                    leftTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO trades VALUES
                      ('HRK', 'sell', 1.11, 2.0, '2025-11-01T01'),
                      ('HRK', 'buy', 1.11, 3.0, '2025-11-01T02');
                    """);
            assertQuery("""
                    WITH bids AS (
                      SELECT timestamp AS bid_ts, symbol, amount AS bid_size
                      FROM trades WHERE side = 'buy'
                    ), asks AS  (
                     SELECT timestamp AS ask_ts, symbol, amount AS ask_size, avg(price*amount) AS ask_price
                     FROM trades WHERE side = 'sell'
                     SAMPLE BY 1s
                    )
                    SELECT bid_ts, bids.symbol, bid_size, ask_price, ask_size
                    FROM bids ASOF JOIN asks ON (symbol)
                    """)
                    .timestamp("bid_ts")
                    .noRandomAccess()
                    .returns("""
                            bid_ts	symbol	bid_size	ask_price	ask_size
                            2025-11-01T02:00:00.000000Z	HRK	3.0	2.22	2.0
                            """);
        });
    }

    @Test
    public void testImplicitTimestampPropagationWontCauseAmbiguity() throws Exception {
        assertMemoryLeak(() -> {
            String leftTsTypeName = leftTableTimestampType.getTypeName();
            executeWithRewriteTimestamp(
                    "create table t1 (x int, ts #TIMESTAMP) timestamp(ts) partition by day",
                    leftTsTypeName
            );

            execute("insert into t1 values (1, '2022-10-05T08:15:00.000000Z')");
            execute("insert into t1 values (2, '2022-10-05T08:17:00.000000Z')");
            execute("insert into t1 values (3, '2022-10-05T08:21:00.000000Z')");

            executeWithRewriteTimestamp(
                    "create table t2 (x int, ts #TIMESTAMP) timestamp(ts) partition by day",
                    rightTableTimestampType.getTypeName()
            );
            execute("insert into t2 values (4, '2022-10-05T08:18:00.000000Z')");
            execute("insert into t2 values (5, '2022-10-05T08:19:00.000000Z')");
            execute("insert into t2 values (6, '2023-10-05T09:00:00.000000Z')");

            String leftSuffix = getTimestampSuffix(leftTsTypeName);
            assertQuery("select ts from t1 asof join (select x from t2)")
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(String.format("""
                            ts
                            2022-10-05T08:15:00.000000%1$s
                            2022-10-05T08:17:00.000000%1$s
                            2022-10-05T08:21:00.000000%1$s
                            """, leftSuffix));
        });
    }

    @Test
    public void testInterleaved1() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", leftTableTimestampType.getTypeName());
            execute("INSERT INTO t1 values ('2022-10-05T08:15:00.000000Z', 0, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T08:17:00.000000Z', 1, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T08:21:00.000000Z', 2, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T08:21:00.000000Z', 2, 'b');");
            execute("INSERT INTO t1 values ('2022-10-10T01:01:00.000000Z', 3, 'a');");

            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", rightTableTimestampType.getTypeName());
            execute("INSERT INTO t2 values ('2022-10-05T08:18:00.000000Z', 4, 'a');");
            execute("INSERT INTO t2 values ('2022-10-05T08:19:00.000000Z', 5, 'a');");
            execute("INSERT INTO t2 values ('2023-10-05T09:00:00.000000Z', 6, 'a');");
            execute("INSERT INTO t2 values ('2023-10-06T01:00:00.000000Z', 7, 'a');");

            assertResultSetsMatch("t1", "t2");
        });
    }

    @Test
    public void testInterleaved2() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", leftTableTimestampType.getTypeName());
            execute("INSERT INTO t1 values ('2000-02-07T22:00:00.000000Z', 1, 'a');");
            execute("INSERT INTO t1 values ('2000-02-08T06:00:00.000000Z', 2, 'a');");
            execute("INSERT INTO t1 values ('2000-02-08T19:00:00.000000Z', 3, 'a');");
            execute("INSERT INTO t1 values ('2000-02-08T19:00:00.000000Z', 3, 'b');");
            execute("INSERT INTO t1 values ('2000-02-09T16:00:00.000000Z', 4, 'a');");
            execute("INSERT INTO t1 values ('2000-02-09T16:00:00.000000Z', 5, 'a');");
            execute("INSERT INTO t1 values ('2000-02-10T06:00:00.000000Z', 6, 'a');");
            execute("INSERT INTO t1 values ('2000-02-10T06:00:00.000000Z', 6, 'b');");
            execute("INSERT INTO t1 values ('2000-02-10T19:00:00.000000Z', 7, 'a');");

            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", rightTableTimestampType.getTypeName());
            execute("INSERT INTO t2 values ('2000-02-07T14:00:00.000000Z', 8, 'a');");
            execute("INSERT INTO t2 values ('2000-02-08T02:00:00.000000Z', 9, 'a');");
            execute("INSERT INTO t2 values ('2000-02-08T02:00:00.000000Z', 10, 'a');");
            execute("INSERT INTO t2 values ('2000-02-08T02:00:00.000000Z', 10, 'c');");
            execute("INSERT INTO t2 values ('2000-02-08T21:00:00.000000Z', 11, 'a');");
            execute("INSERT INTO t2 values ('2000-02-09T15:00:00.000000Z', 12, 'a');");
            execute("INSERT INTO t2 values ('2000-02-09T20:00:00.000000Z', 13, 'a');");
            execute("INSERT INTO t2 values ('2000-02-09T20:00:00.000000Z', 13, 'c');");
            execute("INSERT INTO t2 values ('2000-02-10T16:00:00.000000Z', 14, 'a');");

            assertResultSetsMatch("t1", "t2");
        });
    }

    @Test
    public void testIssue2976() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                executeWithRewriteTimestamp("""
                        CREATE TABLE 'tests' (
                          Ticker SYMBOL capacity 256 CACHE,
                          ts #TIMESTAMP
                        ) timestamp (ts) PARTITION BY MONTH""", leftTableTimestampType.getTypeName());
                execute("INSERT INTO tests VALUES " +
                        "('AAPL', '2000')," +
                        "('AAPL', '2001')," +
                        "('AAPL', '2002')," +
                        "('AAPL', '2003')," +
                        "('AAPL', '2004')," +
                        "('AAPL', '2005')"
                );

                String query = """
                        SELECT *
                        FROM tests t0
                        LT JOIN (
                          SELECT *
                          FROM tests t1
                          LT JOIN (
                              SELECT *
                              FROM tests t2
                              LT JOIN (
                                  SELECT * FROM tests t3
                              ) ON (Ticker)
                          ) ON (Ticker)
                        ) ON (Ticker)
                        """;
                String expected = getString("""
                        Ticker\tts\tTicker1\tts1\tTicker11\tts11\tTicker111\tts111
                        AAPL\t2000-01-01T00:00:00.000000%1$s\t\t\t\t\t\t
                        AAPL\t2001-01-01T00:00:00.000000%1$s\tAAPL\t2000-01-01T00:00:00.000000%1$s\t\t\t\t
                        AAPL\t2002-01-01T00:00:00.000000%1$s\tAAPL\t2001-01-01T00:00:00.000000%1$s\tAAPL\t2000-01-01T00:00:00.000000%1$s\t\t
                        AAPL\t2003-01-01T00:00:00.000000%1$s\tAAPL\t2002-01-01T00:00:00.000000%1$s\tAAPL\t2001-01-01T00:00:00.000000%1$s\tAAPL\t2000-01-01T00:00:00.000000%1$s
                        AAPL\t2004-01-01T00:00:00.000000%1$s\tAAPL\t2003-01-01T00:00:00.000000%1$s\tAAPL\t2002-01-01T00:00:00.000000%1$s\tAAPL\t2001-01-01T00:00:00.000000%1$s
                        AAPL\t2005-01-01T00:00:00.000000%1$s\tAAPL\t2004-01-01T00:00:00.000000%1$s\tAAPL\t2003-01-01T00:00:00.000000%1$s\tAAPL\t2002-01-01T00:00:00.000000%1$s
                        """);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testJoinOnMasterTimestampAndSomethingElseNotAllowed() throws Exception {
        // The designated timestamp of m pairs with a slave column that no other master column pairs with,
        // next to other keys, so the join rejects it as it rejects ON (sym, ts), also when two other keys
        // share a slave column.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, n TIMESTAMP_NS, x TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE s (id INT, t TIMESTAMP_NS, u TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            for (String join : new String[]{"ASOF", "LT"}) {
                assertQuery("SELECT m.id, s.id FROM m " + join + " JOIN s ON m.id = s.id AND m.ts = s.u")
                        .noLeakCheck()
                        .fails(25, "ASOF/LT JOIN cannot use designated timestamp as a join key");
                assertQuery("SELECT m.id, s.id FROM m " + join + " JOIN s ON m.n = s.t AND m.x = s.t AND m.ts = s.u")
                        .noLeakCheck()
                        .fails(25, "ASOF/LT JOIN cannot use designated timestamp as a join key");
            }
        });
    }

    @Test
    public void testJoinOnSlaveTimestampFullFat() throws Exception {
        // The single key of the join is the slave timestamp, which every algorithm reads as any key column, the
        // full-fat join included, whose map holds it in its value too. A slave without random access does not
        // need the setting to join full-fat or over a copy.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, x TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO t1 VALUES
                        (1, '2024-01-01T00:00:01.000000Z', '2024-01-01T00:00:01.000000Z'),
                        (2, '2024-01-01T00:00:01.500000Z', '2024-01-01T00:00:02.000000Z')
                    """);
            execute("CREATE TABLE t2 (id INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO t2 VALUES
                        (10, '2024-01-01T00:00:00.500000Z'),
                        (11, '2024-01-01T00:00:01.000000Z'),
                        (12, '2024-01-01T00:00:01.500000Z')
                    """);
            final String union = "((SELECT * FROM t2 UNION ALL SELECT * FROM t2 WHERE 1 = 0) TIMESTAMP(ts)) t2";
            for (String join : new String[]{"ASOF", "LT"}) {
                final String query = "SELECT t1.id, t2.id FROM t1 " + join + " JOIN t2 ON t1.x = t2.ts";
                final String expected = "ASOF".equals(join) ? "id\tid1\n1\t11\n2\t12\n" : "id\tid1\n1\tnull\n2\t12\n";
                assertQuery(query)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                assertQuery(query)
                        .noLeakCheck()
                        .fullFatJoins()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                assertQuery("SELECT t1.id, t2.id FROM t1 " + join + " JOIN " + union + " ON t1.x = t2.ts")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testJoinOnSlaveTimestampSharedByMasterColumns() throws Exception {
        // s.k, a copy of the designated timestamp of s, pairs with two master columns of different types, or of
        // two master tables. WHERE s.l > 0 drops the unmatched master rows, so the equality of the two columns filters
        // them, or keys the join of the two tables, and the ASOF or LT join keeps one key. The join rejects the
        // designated timestamp itself at a key position next to another, with the WHERE clause too. Rows checked with
        // DuckDB.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, n TIMESTAMP_NS, x TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                        (1, '2024-01-01T00:00:01.000000000Z', '2024-01-01T00:00:01.000000Z', '2024-01-01T00:00:10.000000Z'),
                        (2, '2024-01-01T00:00:02.000000000Z', '2024-01-01T00:00:02.000001Z', '2024-01-01T00:00:20.000000Z'),
                        (3, '2024-01-01T00:00:03.000000000Z', '2024-01-01T00:00:03.000000Z', '2024-01-01T00:00:30.000000Z'),
                        (4, NULL, NULL, '2024-01-01T00:00:40.000000Z'),
                        (5, '2024-01-01T00:00:05.000000000Z', '2024-01-01T00:00:05.000000Z', '2024-01-01T00:00:50.000000Z')
                    """);
            execute("CREATE TABLE y AS (SELECT id, n FROM m)");
            execute("CREATE TABLE s (id INT, l LONG, k TIMESTAMP_NS, ts TIMESTAMP_NS) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO s VALUES
                        (101, 1, '2024-01-01T00:00:01.000000000Z', '2024-01-01T00:00:01.000000000Z'),
                        (103, 0, '2024-01-01T00:00:03.000000000Z', '2024-01-01T00:00:03.000000000Z'),
                        (105, 1, '2024-01-01T00:00:05.000000000Z', '2024-01-01T00:00:05.000000000Z'),
                        (106, 1, '2024-01-01T00:00:06.000000000Z', '2024-01-01T00:00:06.000000000Z')
                    """);
            final String expected = """
                    id\tid1
                    1\t101
                    5\t105
                    """;
            final String oneTable = "SELECT m.id, s.id FROM m #JOIN s ON m.n = s.k AND s.k = m.x";
            final String twoTables = "SELECT m.id, s.id FROM m JOIN y ON y.id = m.id #JOIN s ON s.k = m.x AND s.k = y.n";
            for (String join : new String[]{"ASOF JOIN", "LT JOIN"}) {
                assertQuery(oneTable.replace("#JOIN", join) + " WHERE s.l > 0")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("filter: __timestamp_key_eq(")
                        .withBatchPlanContaining("filter: __timestamp_key_eq(")
                        .returns(expected);
                assertQuery(twoTables.replace("#JOIN", join) + " WHERE s.l > 0")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("condition: s.k=m.x", "condition: y.id=m.id and y.n=m.x")
                        .withBatchPlanContaining("Hash Join", "condition: m.x = s.k", "condition: m.id = y.id AND m.x = y.n")
                        .returns(expected);
                assertQuery(oneTable.replace("#JOIN", join))
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("condition: s.k=m.n and s.k=m.x")
                        .withBatchPlanContaining("condition: m.n = s.k AND m.x = s.k")
                        .returns("""
                                id\tid1
                                1\t101
                                2\tnull
                                3\t103
                                4\tnull
                                5\t105
                                """);
                for (String where : new String[]{"", " WHERE s.l > 0"}) {
                    assertQuery(oneTable.replace("#JOIN", join).replace("s.k", "s.ts") + where)
                            .noLeakCheck()
                            .fails(25, "ASOF/LT JOIN cannot use designated timestamp as a join key");
                    assertQuery(twoTables.replace("#JOIN", join).replace("s.k", "s.ts") + where)
                            .noLeakCheck()
                            .fails(47, "ASOF/LT JOIN cannot use designated timestamp as a join key");
                    assertQuery(oneTable.replace("#JOIN", join).replace("s.k", "s.ts") + where)
                            .noLeakCheck()
                            .fullFatJoins()
                            .fails(25, "ASOF/LT JOIN cannot use designated timestamp as a join key");
                }
            }
        });
    }

    @Test
    public void testJoinOnSymbolKey() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE x (sym SYMBOL, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE y (sym SYMBOL, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", rightTableTimestampType.getTypeName());

            execute(
                    "INSERT INTO x VALUES " +
                            "('1', '2000-01-01T00:00:00.000000Z')," +
                            "('3', '2000-01-01T00:00:01.000000Z')," +
                            "('1', '2000-01-01T00:00:02.000000Z')," +
                            "('2', '2000-01-01T00:00:03.000000Z')," +
                            "('4', '2000-01-01T00:00:04.000000Z')"
            );
            execute(
                    "INSERT INTO y VALUES " +
                            "('2', '2000-01-01T00:00:00.000000Z')," +
                            "('4', '2000-01-01T00:00:01.000000Z')," +
                            "('1', '2000-01-01T00:00:02.000000Z')," +
                            "('2', '2000-01-01T00:00:03.000000Z')," +
                            "('3', '2000-01-01T00:00:04.000000Z')"
            );

            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());

            // ASOF JOIN
            String query = "SELECT * FROM (select sym, ts from x) x " +
                    "ASOF JOIN (select sym, ts from y) y ON(sym)";
            String expected = String.format("""
                    sym\tts\tsym1\tts1
                    1\t2000-01-01T00:00:00.000000%1$s\t\t
                    3\t2000-01-01T00:00:01.000000%1$s\t\t
                    1\t2000-01-01T00:00:02.000000%1$s\t1\t2000-01-01T00:00:02.000000%2$s
                    2\t2000-01-01T00:00:03.000000%1$s\t2\t2000-01-01T00:00:03.000000%2$s
                    4\t2000-01-01T00:00:04.000000%1$s\t4\t2000-01-01T00:00:01.000000%2$s
                    """, leftSuffix, rightSuffix);
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // LT JOIN
            query = "SELECT * FROM (select sym, ts from x) x " +
                    "LT JOIN (select sym, ts from y) y ON(sym)";
            expected = String.format("""
                    sym\tts\tsym1\tts1
                    1\t2000-01-01T00:00:00.000000%1$s\t\t
                    3\t2000-01-01T00:00:01.000000%1$s\t\t
                    1\t2000-01-01T00:00:02.000000%1$s\t\t
                    2\t2000-01-01T00:00:03.000000%1$s\t2\t2000-01-01T00:00:00.000000%2$s
                    4\t2000-01-01T00:00:04.000000%1$s\t4\t2000-01-01T00:00:01.000000%2$s
                    """, leftSuffix, rightSuffix);
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // SPLICE JOIN
            query = "SELECT * FROM (select sym, ts from x) x " +
                    "SPLICE JOIN (select sym, ts from y) y ON(sym)";
            expected = String.format("""
                    sym\tts\tsym1\tts1
                    \t\t2\t2000-01-01T00:00:00.000000%2$s
                    1\t2000-01-01T00:00:00.000000%1$s\t\t
                    \t\t4\t2000-01-01T00:00:01.000000%2$s
                    3\t2000-01-01T00:00:01.000000%1$s\t\t
                    1\t2000-01-01T00:00:02.000000%1$s\t1\t2000-01-01T00:00:02.000000%2$s
                    2\t2000-01-01T00:00:03.000000%1$s\t2\t2000-01-01T00:00:03.000000%2$s
                    3\t2000-01-01T00:00:01.000000%1$s\t3\t2000-01-01T00:00:04.000000%2$s
                    4\t2000-01-01T00:00:04.000000%1$s\t4\t2000-01-01T00:00:01.000000%2$s
                    """, leftSuffix, rightSuffix);
            assertQuery(query)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testJoinOnTimestampAndSomethingElseNotAllowed() throws Exception {
        // Test for https://github.com/questdb/questdb/issues/6637
        // Using designated timestamp as join key is not allowed for ASOF/LT joins
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE t1 (
                                sym SYMBOL,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY
                            """,
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE t2 (
                                sym SYMBOL,
                                ts #TIMESTAMP
                            ) timestamp(ts) partition by DAY
                            """,
                    rightTableTimestampType.getTypeName()
            );

            execute("INSERT INTO t1 VALUES ('A', '2024-01-01T10:00:00.000000Z')");
            execute("INSERT INTO t2 VALUES ('A', '2024-01-01T10:00:00.000000Z')");

            // ASOF JOIN with symbol AND timestamp in ON clause - timestamp as join key is not allowed
            assertQuery("SELECT * FROM t1 ASOF JOIN (SELECT * FROM t2 LIMIT 1000) t2 ON (t1.sym = t2.sym) AND (t1.ts = t2.ts)")
                    .noLeakCheck()
                    .fails(17, "ASOF/LT JOIN cannot use designated timestamp as a join key");
            assertQuery("SELECT * FROM t1 LT JOIN (SELECT * FROM t2 LIMIT 1000) t2 ON (t1.sym = t2.sym) AND (t1.ts = t2.ts)")
                    .noLeakCheck()
                    .fails(17, "ASOF/LT JOIN cannot use designated timestamp as a join key");
        });
    }

    @Test
    public void testJoinStringOnSymbolKey() throws Exception {
        // Several master rows share a timestamp here and the query does not order within a
        // timestamp, so the result order follows physical row order - which the composite
        // round-trip changes when it relocates a cut range to the tail.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE x (sym STRING, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE y (sym SYMBOL INDEX, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", rightTableTimestampType.getTypeName());

            execute(
                    "INSERT INTO x VALUES " +
                            "('1', '2000-01-01T00:00:00.000000Z')," +
                            "('3', '2000-01-01T00:00:01.000000Z')," +
                            "('1', '2000-01-01T00:00:02.000000Z')," +
                            "('2', '2000-01-01T00:00:03.000000Z')," +
                            "('4', '2000-01-01T00:00:04.000000Z')," +
                            "(null, '2000-01-01T00:00:03.000000Z')," +
                            "('не-ASCII', '2000-01-01T00:00:03.000000Z')"
            );
            execute(
                    "INSERT INTO y VALUES " +
                            "('2', '2000-01-01T00:00:00.000000Z')," +
                            "('4', '2000-01-01T00:00:01.000000Z')," +
                            "('1', '2000-01-01T00:00:02.000000Z')," +
                            "('2', '2000-01-01T00:00:03.000000Z')," +
                            "('3', '2000-01-01T00:00:04.000000Z')"
            );

            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());

            // LT JOIN
            String query = "SELECT * FROM x LT JOIN y ON(sym)";
            String expected = String.format("""
                    sym\tts\tsym1\tts1
                    1\t2000-01-01T00:00:00.000000%1$s\t\t
                    3\t2000-01-01T00:00:01.000000%1$s\t\t
                    1\t2000-01-01T00:00:02.000000%1$s\t\t
                    \t2000-01-01T00:00:03.000000%1$s\t\t
                    не-ASCII\t2000-01-01T00:00:03.000000%1$s\t\t
                    2\t2000-01-01T00:00:03.000000%1$s\t2\t2000-01-01T00:00:00.000000%2$s
                    4\t2000-01-01T00:00:04.000000%1$s\t4\t2000-01-01T00:00:01.000000%2$s
                    """, leftSuffix, rightSuffix);
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // ASOF JOIN
            String queryBody = "* FROM x ASOF JOIN y ON(sym)";
            query = "SELECT " + queryBody;
            expected = String.format("""
                    sym\tts\tsym1\tts1
                    1\t2000-01-01T00:00:00.000000%1$s\t\t
                    3\t2000-01-01T00:00:01.000000%1$s\t\t
                    1\t2000-01-01T00:00:02.000000%1$s\t1\t2000-01-01T00:00:02.000000%2$s
                    \t2000-01-01T00:00:03.000000%1$s\t\t
                    не-ASCII\t2000-01-01T00:00:03.000000%1$s\t\t
                    2\t2000-01-01T00:00:03.000000%1$s\t2\t2000-01-01T00:00:03.000000%2$s
                    4\t2000-01-01T00:00:04.000000%1$s\t4\t2000-01-01T00:00:01.000000%2$s
                    """, leftSuffix, rightSuffix);
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            String hintedQuery = "SELECT /*+ asof_index(x y) */ " + queryBody;
            printSql("EXPLAIN " + hintedQuery);
            // BATCH ignores legacy asof_index hints and uses Asof Join Frame Lookup.
            TestUtils.assertContains(sink, isBatchEngine() ? "Asof Join Frame Lookup" : "AsOf Join Indexed");
            assertQuery(hintedQuery)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            assertQuery(hintedQuery)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testJoinVarcharOnSymbolKey() throws Exception {
        // Several master rows share a timestamp here and the query does not order within a
        // timestamp, so the result order follows physical row order - which the composite
        // round-trip changes when it relocates a cut range to the tail.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE x (sym VARCHAR, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE y (sym SYMBOL INDEX, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", rightTableTimestampType.getTypeName());

            execute("""
                    INSERT INTO x VALUES
                    ('😊', '2000-01-01T00:00:00.000000Z'),
                    ('3', '2000-01-01T00:00:01.000000Z'),
                    ('😊', '2000-01-01T00:00:02.000000Z'),
                    ('2', '2000-01-01T00:00:03.000000Z'),
                    ('4', '2000-01-01T00:00:04.000000Z'),
                    (null, '2000-01-01T00:00:03.000000Z'),
                    ('не-ASCII', '2000-01-01T00:00:03.000000')
                    """
            );
            execute("""
                    INSERT INTO y VALUES
                    ('2', '2000-01-01T00:00:00.000000Z'),
                    ('4', '2000-01-01T00:00:01.000000Z'),
                    ('😊', '2000-01-01T00:00:02.000000Z'),
                    ('2', '2000-01-01T00:00:03.000000Z'),
                    ('3', '2000-01-01T00:00:04.000000Z')
                    """
            );

            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());

            // LT JOIN
            String query = "SELECT * FROM x LT JOIN y ON(sym)";
            String expected = String.format("""
                    sym\tts\tsym1\tts1
                    😊\t2000-01-01T00:00:00.000000%1$s\t\t
                    3\t2000-01-01T00:00:01.000000%1$s\t\t
                    😊\t2000-01-01T00:00:02.000000%1$s\t\t
                    \t2000-01-01T00:00:03.000000%1$s\t\t
                    не-ASCII\t2000-01-01T00:00:03.000000%1$s\t\t
                    2\t2000-01-01T00:00:03.000000%1$s\t2\t2000-01-01T00:00:00.000000%2$s
                    4\t2000-01-01T00:00:04.000000%1$s\t4\t2000-01-01T00:00:01.000000%2$s
                    """, leftSuffix, rightSuffix);
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // ASOF JOIN
            String queryBody = "* FROM x ASOF JOIN y ON(sym)";
            query = "SELECT " + queryBody;
            expected = String.format("""
                    sym\tts\tsym1\tts1
                    😊\t2000-01-01T00:00:00.000000%1$s\t\t
                    3\t2000-01-01T00:00:01.000000%1$s\t\t
                    😊\t2000-01-01T00:00:02.000000%1$s\t😊\t2000-01-01T00:00:02.000000%2$s
                    \t2000-01-01T00:00:03.000000%1$s\t\t
                    не-ASCII\t2000-01-01T00:00:03.000000%1$s\t\t
                    2\t2000-01-01T00:00:03.000000%1$s\t2\t2000-01-01T00:00:03.000000%2$s
                    4\t2000-01-01T00:00:04.000000%1$s\t4\t2000-01-01T00:00:01.000000%2$s
                    """, leftSuffix, rightSuffix);
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            String hintedQuery = "SELECT /*+ asof_index(x y) */ " + queryBody;
            printSql("EXPLAIN " + hintedQuery);
            // BATCH ignores legacy asof_index hints and uses Asof Join Frame Lookup.
            TestUtils.assertContains(sink, isBatchEngine() ? "Asof Join Frame Lookup" : "AsOf Join Indexed");
            assertQuery(hintedQuery)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            assertQuery(hintedQuery)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testLtJoin2TablesKeyed() throws Exception {
        assertMemoryLeak(() -> {
            //tabY
            executeWithRewriteTimestamp("create table tabY (tag symbol, x long, ts #TIMESTAMP) timestamp(ts)", leftTableTimestampType.getTypeName());
            execute("insert into tabY values ('A', 1, 10000::timestamp)");
            execute("insert into tabY values ('A', 2, 20000::timestamp)");
            execute("insert into tabY values ('A', 3, 30000::timestamp)");
            execute("insert into tabY values ('B', 1, 30000::timestamp)");
            execute("insert into tabY values ('B', 2, 40000::timestamp)");
            execute("insert into tabY values ('B', 3, 50000::timestamp)");
            //tabZ
            executeWithRewriteTimestamp("create table tabZ (tag symbol, x long, ts #TIMESTAMP) timestamp(ts)", rightTableTimestampType.getTypeName());
            execute("insert into tabZ values ('B', 1, 10000::timestamp)");
            execute("insert into tabZ values ('B', 2, 20000::timestamp)");
            execute("insert into tabZ values ('B', 3, 30000::timestamp)");
            execute("insert into tabZ values ('A', 3, 30000::timestamp)");
            execute("insert into tabZ values ('A', 6, 40000::timestamp)");
            execute("insert into tabZ values ('A', 7, 50000::timestamp)");
            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());

            //check tables
            String ex = String.format("""
                    tag\tx\tts
                    A\t1\t1970-01-01T00:00:00.010000%1$s
                    A\t2\t1970-01-01T00:00:00.020000%1$s
                    A\t3\t1970-01-01T00:00:00.030000%1$s
                    B\t1\t1970-01-01T00:00:00.030000%1$s
                    B\t2\t1970-01-01T00:00:00.040000%1$s
                    B\t3\t1970-01-01T00:00:00.050000%1$s
                    """, leftSuffix);
            assertQuery("tabY")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(ex);
            ex = String.format("""
                    tag\tx\tts
                    B\t1\t1970-01-01T00:00:00.010000%1$s
                    B\t2\t1970-01-01T00:00:00.020000%1$s
                    B\t3\t1970-01-01T00:00:00.030000%1$s
                    A\t3\t1970-01-01T00:00:00.030000%1$s
                    A\t6\t1970-01-01T00:00:00.040000%1$s
                    A\t7\t1970-01-01T00:00:00.050000%1$s
                    """, rightSuffix);
            assertQuery("tabZ")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(ex);
            // test
            ex = """
                    tag\thi\tlo
                    A\t1\tnull
                    A\t2\tnull
                    A\t3\tnull
                    B\t1\t2
                    B\t2\t3
                    B\t3\t3
                    """;
            String query = "select a.tag, a.x hi, b.x lo from tabY a lt join tabZ b on (tag) ";
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(ex);
        });
    }

    @Test
    public void testLtJoinForEqTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tank(ts #TIMESTAMP, SequenceNumber int) timestamp(ts)", leftTableTimestampType.getTypeName());
            execute("insert into tank values('2021-07-26T02:36:02.566000Z',1)");
            execute("insert into tank values('2021-07-26T02:36:03.094000Z',2)");
            execute("insert into tank values('2021-07-26T02:36:03.097000Z',3)");
            execute("insert into tank values('2021-07-26T02:36:03.097000Z',4)");
            execute("insert into tank values('2021-07-26T02:36:03.097000Z',5)");
            execute("insert into tank values('2021-07-26T02:36:03.097000Z',6)");
            execute("insert into tank values('2021-07-26T02:36:03.098000Z',7)");
            execute("insert into tank values('2021-07-26T02:36:03.098000Z',8)");

            String expected = getString("""
                    ts\tSequenceNumber\tSequenceNumber1\tcolumn
                    2021-07-26T02:36:02.566000%1$s\t1\tnull\tnull
                    2021-07-26T02:36:03.094000%1$s\t2\t1\t1
                    2021-07-26T02:36:03.097000%1$s\t3\t2\t1
                    2021-07-26T02:36:03.097000%1$s\t4\t2\t2
                    2021-07-26T02:36:03.097000%1$s\t5\t2\t3
                    2021-07-26T02:36:03.097000%1$s\t6\t2\t4
                    2021-07-26T02:36:03.098000%1$s\t7\t6\t1
                    2021-07-26T02:36:03.098000%1$s\t8\t6\t2
                    """);
            String query = "select w1.ts ts, w1.SequenceNumber, w2.SequenceNumber, w1.SequenceNumber - w2.SequenceNumber from tank w1 lt join tank w2";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testLtJoinForSelectWithoutTimestampAndWithWhereStatement() throws Exception {
        final String expected = """
                hi\tlo
                18116\t18114
                48689\t48687
                57275\t57273
                63855\t63853
                72763\t72761
                87011\t87009
                87113\t87111
                91369\t91367
                """;
        executeWithRewriteTimestamp("create table test(seq long, ts #TIMESTAMP) timestamp(ts)", leftTableTimestampType.getTypeName());
        assertQuery("(select a.seq hi, b.seq lo from test a lt join test b) where hi > lo + 1")
                .noRandomAccess()
                .returns("hi\tlo\n");
        execute("insert into test select x, cast(x+10 as timestamp) from (select x, rnd_double() rnd from long_sequence(100000)) where rnd<0.9999");

        assertQuery("(select a.seq hi, b.seq lo from test a lt join test b) where hi > lo + 1")
                .noRandomAccess()
                .returns(expected);
    }

    @Test
    public void testLtJoinFullFat() throws Exception {
        assertMemoryLeak(() -> {
            final String query = "select x.i, x.sym, x.amt, price, x.timestamp, y.timestamp from x lt join y on y.sym2 = x.sym";

            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());

            final String expected = String.format("""
                    i\tsym\tamt\tprice\ttimestamp\ttimestamp1
                    1\tmsft\t22.463\tnull\t2018-01-01T00:12:00.000000%1$s\t
                    2\tgoogl\t29.92\t0.423\t2018-01-01T00:24:00.000000%1$s\t2018-01-01T00:16:00.000000%2$s
                    3\tmsft\t65.086\t0.456\t2018-01-01T00:36:00.000000%1$s\t2018-01-01T00:32:00.000000%2$s
                    4\tibm\t98.563\t0.405\t2018-01-01T00:48:00.000000%1$s\t2018-01-01T00:34:00.000000%2$s
                    5\tmsft\t50.938\t0.545\t2018-01-01T01:00:00.000000%1$s\t2018-01-01T00:46:00.000000%2$s
                    6\tibm\t76.11\t0.9540000000000001\t2018-01-01T01:12:00.000000%1$s\t2018-01-01T00:56:00.000000%2$s
                    7\tmsft\t55.992000000000004\t0.545\t2018-01-01T01:24:00.000000%1$s\t2018-01-01T00:46:00.000000%2$s
                    8\tibm\t23.905\t0.9540000000000001\t2018-01-01T01:36:00.000000%1$s\t2018-01-01T00:56:00.000000%2$s
                    9\tgoogl\t67.786\t0.198\t2018-01-01T01:48:00.000000%1$s\t2018-01-01T01:00:00.000000%2$s
                    10\tgoogl\t38.54\t0.198\t2018-01-01T02:00:00.000000%1$s\t2018-01-01T01:00:00.000000%2$s
                    """, leftSuffix, rightSuffix);
            executeWithRewriteTimestamp("""
                    CREATE TABLE 'x' (\s
                    \ti INT,
                    \tsym SYMBOL CAPACITY 128 CACHE,
                    \tamt DOUBLE,
                    \ttimestamp #TIMESTAMP
                    ) timestamp(timestamp)""", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("""
                    CREATE TABLE 'y' (\s
                    \ti INT,
                    \tsym2 SYMBOL CAPACITY 128 CACHE,
                    \tprice DOUBLE,
                    \ttimestamp #TIMESTAMP
                    ) timestamp(timestamp)""", rightTableTimestampType.getTypeName());

            execute("""
                    insert into x
                    select
                     cast(x as int),
                     rnd_symbol('msft','ibm', 'googl'),
                     round(rnd_double(0)*100, 3),
                     to_timestamp('2018-01', 'yyyy-MM') + x * 720000000
                     from long_sequence(10)
                    """
            );

            execute("""
                    insert into y
                    select cast(x as int),
                     rnd_symbol('msft','ibm', 'googl'),
                     round(rnd_double(0), 3),
                     to_timestamp('2018-01', 'yyyy-MM') + x * 120000000
                     from long_sequence(30)
                    """
            );
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);

            execute("""
                    insert into x select * from (
                    select
                     cast(x + 10 as int) i,
                     rnd_symbol('msft','ibm', 'googl') sym,
                     round(rnd_double(0)*100, 3) amt,
                     to_timestamp('2018-01', 'yyyy-MM') + (x + 10) * 720000000 timestamp
                     from long_sequence(10)
                    ) timestamp(timestamp)
                    """
            );

            execute("""
                    insert into y select * from (
                    select
                     cast(x + 30 as int) i,
                     rnd_symbol('msft','ibm', 'googl') sym2,
                     round(rnd_double(0), 3) price,
                     to_timestamp('2018-01', 'yyyy-MM') + (x + 30) * 120000000 timestamp
                     from long_sequence(30)
                    ) timestamp(timestamp)
                    """
            );

            assertQuery(query)
                    .noLeakCheck()
                    .fullFatJoins()
                    .timestamp("timestamp")
                    .noRandomAccess()
                    .expectSize()
                    .returns(String.format("""
                            i\tsym\tamt\tprice\ttimestamp\ttimestamp1
                            1\tmsft\t22.463\tnull\t2018-01-01T00:12:00.000000%1$s\t
                            2\tgoogl\t29.92\t0.423\t2018-01-01T00:24:00.000000%1$s\t2018-01-01T00:16:00.000000%2$s
                            3\tmsft\t65.086\t0.456\t2018-01-01T00:36:00.000000%1$s\t2018-01-01T00:32:00.000000%2$s
                            4\tibm\t98.563\t0.405\t2018-01-01T00:48:00.000000%1$s\t2018-01-01T00:34:00.000000%2$s
                            5\tmsft\t50.938\t0.545\t2018-01-01T01:00:00.000000%1$s\t2018-01-01T00:46:00.000000%2$s
                            6\tibm\t76.11\t0.427\t2018-01-01T01:12:00.000000%1$s\t2018-01-01T01:10:00.000000%2$s
                            7\tmsft\t55.992000000000004\t0.226\t2018-01-01T01:24:00.000000%1$s\t2018-01-01T01:16:00.000000%2$s
                            8\tibm\t23.905\t0.029\t2018-01-01T01:36:00.000000%1$s\t2018-01-01T01:34:00.000000%2$s
                            9\tgoogl\t67.786\t0.076\t2018-01-01T01:48:00.000000%1$s\t2018-01-01T01:46:00.000000%2$s
                            10\tgoogl\t38.54\t0.339\t2018-01-01T02:00:00.000000%1$s\t2018-01-01T01:58:00.000000%2$s
                            11\tmsft\t68.069\t0.051000000000000004\t2018-01-01T02:12:00.000000%1$s\t2018-01-01T01:50:00.000000%2$s
                            12\tmsft\t24.008\t0.051000000000000004\t2018-01-01T02:24:00.000000%1$s\t2018-01-01T01:50:00.000000%2$s
                            13\tgoogl\t94.559\t0.6900000000000001\t2018-01-01T02:36:00.000000%1$s\t2018-01-01T02:00:00.000000%2$s
                            14\tibm\t62.474000000000004\t0.068\t2018-01-01T02:48:00.000000%1$s\t2018-01-01T01:40:00.000000%2$s
                            15\tmsft\t39.017\t0.051000000000000004\t2018-01-01T03:00:00.000000%1$s\t2018-01-01T01:50:00.000000%2$s
                            16\tgoogl\t10.643\t0.6900000000000001\t2018-01-01T03:12:00.000000%1$s\t2018-01-01T02:00:00.000000%2$s
                            17\tmsft\t7.246\t0.051000000000000004\t2018-01-01T03:24:00.000000%1$s\t2018-01-01T01:50:00.000000%2$s
                            18\tmsft\t36.798\t0.051000000000000004\t2018-01-01T03:36:00.000000%1$s\t2018-01-01T01:50:00.000000%2$s
                            19\tmsft\t66.98\t0.051000000000000004\t2018-01-01T03:48:00.000000%1$s\t2018-01-01T01:50:00.000000%2$s
                            20\tgoogl\t26.369\t0.6900000000000001\t2018-01-01T04:00:00.000000%1$s\t2018-01-01T02:00:00.000000%2$s
                            """, leftSuffix, rightSuffix));
        });
    }

    @Test
    public void testLtJoinHighCardinalityKeysAndTolerance() throws Exception {
        // this tests set low threshold for evacuation of full fat ASOF join map
        // and compares that Fast and FullFat results are the same

        setProperty(PropertyKey.CAIRO_SQL_ASOF_JOIN_EVACUATION_THRESHOLD, "10");
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE master (vch VARCHAR, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE slave (vch VARCHAR, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", rightTableTimestampType.getTypeName());

            execute("""
                    INSERT INTO master SELECT
                    rnd_int()::varchar as vch,
                    timestamp_sequence(0, 1000000) + x * 1500000 as ts
                    FROM long_sequence(1_000)
                    """
            );

            execute("""
                    INSERT INTO slave SELECT
                    rnd_int()::varchar as vch,
                    timestamp_sequence(0, 1000000) + x * 1000000 as ts
                    FROM long_sequence(1_000)
                    """
            );

            String query = "SELECT * FROM master LT JOIN slave y ON(vch) TOLERANCE 1s";
            printSql("EXPLAIN " + query, true);
            if (isBatchEngine()) {
                // BATCH uses Lt Join Frame Lookup in both full-fat and non-full-fat modes.
                TestUtils.assertContains(sink, "Lt Join Frame Lookup");
                TestUtils.assertContains(sink, "tolerance: 1s");
            } else {
                TestUtils.assertNotContains(sink, "Lt Join Light");
            }
            printSql(query, true);
            String fullFatResult = sink.toString();

            printSql("EXPLAIN " + query, false);
            if (isBatchEngine()) {
                // BATCH uses Lt Join Frame Lookup instead of LEGACY Lt Join Light.
                TestUtils.assertContains(sink, "Lt Join Frame Lookup");
                TestUtils.assertContains(sink, "tolerance: 1s");
            } else {
                TestUtils.assertContains(sink, "Lt Join Light");
            }
            printSql(query, false);
            String lightResult = sink.toString();
            TestUtils.assertEquals(fullFatResult, lightResult);
        });
    }

    @Test
    public void testLtJoinKeyed() throws Exception {
        final String expected = getString("""
                tag\thi\tlo\tts\tts1
                AA\t315515118\tnull\t1970-01-03T00:00:00.000000%1$s\t
                BB\t-727724771\tnull\t1970-01-03T00:06:00.000000%1$s\t
                CC\t-948263339\tnull\t1970-01-03T00:12:00.000000%1$s\t
                CC\t592859671\t-948263339\t1970-01-03T00:18:00.000000%1$s\t1970-01-03T00:12:00.000000%1$s
                AA\t-847531048\t315515118\t1970-01-03T00:24:00.000000%1$s\t1970-01-03T00:00:00.000000%1$s
                BB\t-2041844972\t-727724771\t1970-01-03T00:30:00.000000%1$s\t1970-01-03T00:06:00.000000%1$s
                BB\t-1575378703\t-2041844972\t1970-01-03T00:36:00.000000%1$s\t1970-01-03T00:30:00.000000%1$s
                BB\t1545253512\t-1575378703\t1970-01-03T00:42:00.000000%1$s\t1970-01-03T00:36:00.000000%1$s
                AA\t1573662097\t-847531048\t1970-01-03T00:48:00.000000%1$s\t1970-01-03T00:24:00.000000%1$s
                AA\t339631474\t1573662097\t1970-01-03T00:54:00.000000%1$s\t1970-01-03T00:48:00.000000%1$s
                """);
        executeWithRewriteTimestamp(
                """
                        create table tab (
                            tag symbol index,
                            seq int,
                            ts #TIMESTAMP
                        ) timestamp(ts) partition by DAY""",
                leftTableTimestampType.getTypeName()
        );
        assertQuery("select a.tag, a.seq hi, b.seq lo , a.ts, b.ts from tab a lt join tab b on (tag)")
                .timestamp("ts")
                .noRandomAccess()
                .expectSize()
                .returns("tag\thi\tlo\tts\tts1\n");
        execute(
                """
                        insert into tab select * from (select rnd_symbol('AA', 'BB', 'CC') tag,\s
                                rnd_int() seq,\s
                                timestamp_sequence(172800000000, 360000000) ts\s
                            from long_sequence(10)) timestamp (ts)"""
        );
        assertQuery("select a.tag, a.seq hi, b.seq lo , a.ts, b.ts from tab a lt join tab b on (tag)")
                .timestamp("ts")
                .noRandomAccess()
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testLtJoinNoAliasDuplication() throws Exception {
        assertMemoryLeak(() -> {
            // ASKS
            executeWithRewriteTimestamp("create table asks(ask int, ts #TIMESTAMP) timestamp(ts) partition by none", leftTableTimestampType.getTypeName());
            execute("insert into asks values(100, 0)");
            execute("insert into asks values(101, 3::timestamp);");
            execute("insert into asks values(102, 4::timestamp);");

            // BIDS
            executeWithRewriteTimestamp("create table bids(bid int, ts #TIMESTAMP) timestamp(ts) partition by none", rightTableTimestampType.getTypeName());
            execute("insert into bids values(101, 0);");
            execute("insert into bids values(102, 3::timestamp);");
            execute("insert into bids values(103, 5::timestamp);");

            String query =
                    """
                            SELECT\s
                                b.timebid timebid,
                                a.timeask timeask,\s
                                b.b b,\s
                                a.a a
                            FROM (select b.bid b, b.ts timebid from bids b) b\s
                                LT JOIN
                            (select a.ask a, a.ts timeask from asks a) a
                            WHERE (b.timebid != a.timeask);""";

            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());
            String expected = String.format("""
                    timebid\ttimeask\tb\ta
                    1970-01-01T00:00:00.000000%2$s\t\t101\tnull
                    1970-01-01T00:00:00.000003%2$s\t1970-01-01T00:00:00.000000%1$s\t102\t100
                    1970-01-01T00:00:00.000005%2$s\t1970-01-01T00:00:00.000004%1$s\t103\t102
                    """, leftSuffix, rightSuffix);

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timebid")
                    .noRandomAccess()
                    .returns(expected);
        });
    }

    // select a.seq hi, b.seq lo from tab a lt join b where hi > lo + 1
    @Test
    public void testLtJoinNoTimestamp() throws Exception {
        final String expected = """
                tag\thi\tlo
                AA\t315515118\tnull
                BB\t-727724771\tnull
                CC\t-948263339\tnull
                CC\t592859671\t-948263339
                AA\t-847531048\t315515118
                BB\t-2041844972\t-727724771
                BB\t-1575378703\t-2041844972
                BB\t1545253512\t-1575378703
                AA\t1573662097\t-847531048
                AA\t339631474\t1573662097
                """;
        executeWithRewriteTimestamp(
                """
                        create table tab (
                            tag symbol index,
                            seq int,
                            ts #TIMESTAMP
                        ) timestamp(ts) partition by DAY""",
                leftTableTimestampType.getTypeName()
        );
        assertQuery("select a.tag, a.seq hi, b.seq lo from tab a lt join tab b on (tag)")
                .noRandomAccess()
                .expectSize()
                .returns("tag\thi\tlo\n");
        execute("""
                insert into tab select * from (select rnd_symbol('AA', 'BB', 'CC') tag,\s
                        rnd_int() seq,\s
                        timestamp_sequence(172800000000, 360000000) ts\s
                    from long_sequence(10)) timestamp (ts)"""
        );
        assertQuery("select a.tag, a.seq hi, b.seq lo from tab a lt join tab b on (tag)")
                .noRandomAccess()
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testLtJoinNonKeyed() throws Exception {
        // Several master rows share a timestamp here and the query does not order within a
        // timestamp, so the result order follows physical row order - which the composite
        // round-trip changes when it relocates a cut range to the tail.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            try (SqlCompiler _ = engine.getSqlCompiler()) {
                executeWithRewriteTimestamp("""
                            CREATE TABLE bids (
                            stock SYMBOL,
                            exchange SYMBOL,
                            ts #TIMESTAMP,
                            i INT,
                            rating SYMBOL
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, leftTableTimestampType.getTypeName());
                executeWithRewriteTimestamp("""
                            CREATE TABLE asks (
                            stock SYMBOL,
                            exchange SYMBOL,
                            ts #TIMESTAMP,
                            i INT,
                            rating SYMBOL
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, rightTableTimestampType.getTypeName());

                execute("""
                        INSERT INTO bids VALUES
                            ('AAPL', 'NASDAQ', '2000-01-01T00:00:00.000000Z', 1, 'GOOD'),
                            ('AAPL', 'NASDAQ', '2001-01-01T00:00:00.000000Z', 2, 'GOOD'),
                            ('AAPL', 'NASDAQ', '2002-01-01T00:00:00.000000Z', 3, 'SCAM'),
                            ('AAPL', 'LSE', '2000-01-01T00:00:00.000000Z', 4, 'SCAM'),
                            ('AAPL', 'LSE', '2001-01-01T00:00:00.000000Z', 5, 'EXCELLENT'),
                            ('AAPL', 'LSE', '2002-01-01T00:00:00.000000Z', 6, 'SCAM'),
                            ('MSFT', 'NASDAQ', '2000-01-01T00:00:00.000000Z', 7, 'GOOD'),
                            ('MSFT', 'NASDAQ', '2001-01-01T00:00:00.000000Z', 8, 'GOOD'),
                            ('MSFT', 'NASDAQ', '2002-01-01T00:00:00.000000Z', 9, 'SCAM'),
                            ('MSFT', 'LSE', '2000-01-01T00:00:00.000000Z', 10, 'UNKNOWN'),
                            ('MSFT', 'LSE', '2001-01-01T00:00:00.000000Z', 11, 'GOOD')
                        """
                );

                execute("""
                        INSERT INTO asks VALUES
                            ('AAPL', 'NASDAQ', '2000-01-01T00:00:00.000000Z', 1, 'GOOD'),
                            ('AAPL', 'NASDAQ', '2001-01-01T00:00:00.000000Z', 2, 'EXCELLENT'),
                            ('AAPL', 'NASDAQ', '2002-01-01T00:00:00.000000Z', 3, 'EXCELLENT'),
                            ('AAPL', 'LSE', '2000-01-01T00:00:00.000000Z', 4, 'EXCELLENT'),
                            ('AAPL', 'LSE', '2001-01-01T00:00:00.000000Z', 5, 'EXCELLENT'),
                            ('AAPL', 'LSE', '2002-01-01T00:00:00.000000Z', 6, 'SCAM'),
                            ('MSFT', 'NASDAQ', '2000-01-01T00:00:00.000000Z', 7, 'EXCELLENT'),
                            ('MSFT', 'NASDAQ', '2001-01-01T00:00:00.000000Z', 8, 'GOOD'),
                            ('MSFT', 'NASDAQ', '2002-01-01T00:00:00.000000Z', 9, 'EXCELLENT'),
                            ('MSFT', 'LSE', '2000-01-01T00:00:00.000000Z', 10, 'GOOD'),
                            ('MSFT', 'LSE', '2001-01-01T00:00:00.000000Z', 11, 'SCAM')
                        """
                );

                String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
                String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());

                String query = "SELECT * FROM bids LT JOIN asks";
                String expected = String.format("""
                        stock\texchange\tts\ti\trating\tstock1\texchange1\tts1\ti1\trating1
                        AAPL\tNASDAQ\t2000-01-01T00:00:00.000000%1$s\t1\tGOOD\t\t\t\tnull\t
                        AAPL\tLSE\t2000-01-01T00:00:00.000000%1$s\t4\tSCAM\t\t\t\tnull\t
                        MSFT\tNASDAQ\t2000-01-01T00:00:00.000000%1$s\t7\tGOOD\t\t\t\tnull\t
                        MSFT\tLSE\t2000-01-01T00:00:00.000000%1$s\t10\tUNKNOWN\t\t\t\tnull\t
                        AAPL\tNASDAQ\t2001-01-01T00:00:00.000000%1$s\t2\tGOOD\tMSFT\tLSE\t2000-01-01T00:00:00.000000%2$s\t10\tGOOD
                        AAPL\tLSE\t2001-01-01T00:00:00.000000%1$s\t5\tEXCELLENT\tMSFT\tLSE\t2000-01-01T00:00:00.000000%2$s\t10\tGOOD
                        MSFT\tNASDAQ\t2001-01-01T00:00:00.000000%1$s\t8\tGOOD\tMSFT\tLSE\t2000-01-01T00:00:00.000000%2$s\t10\tGOOD
                        MSFT\tLSE\t2001-01-01T00:00:00.000000%1$s\t11\tGOOD\tMSFT\tLSE\t2000-01-01T00:00:00.000000%2$s\t10\tGOOD
                        AAPL\tLSE\t2002-01-01T00:00:00.000000%1$s\t6\tSCAM\tMSFT\tLSE\t2001-01-01T00:00:00.000000%2$s\t11\tSCAM
                        MSFT\tNASDAQ\t2002-01-01T00:00:00.000000%1$s\t9\tSCAM\tMSFT\tLSE\t2001-01-01T00:00:00.000000%2$s\t11\tSCAM
                        AAPL\tNASDAQ\t2002-01-01T00:00:00.000000%1$s\t3\tSCAM\tMSFT\tLSE\t2001-01-01T00:00:00.000000%2$s\t11\tSCAM
                        """, leftSuffix, rightSuffix);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testLtJoinOnCompositeSymbolKey() throws Exception {
        // Several master rows share a timestamp here and the query does not order within a
        // timestamp, so the result order follows physical row order - which the composite
        // round-trip changes when it relocates a cut range to the tail.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
                String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());
                compiler.setFullFatJoins(true);
                // stock and exchange are composite keys
                // rating is also a symbol, but not used in a join key
                executeWithRewriteTimestamp("""
                        CREATE TABLE bids (
                            stock SYMBOL,
                            exchange SYMBOL,
                            ts #TIMESTAMP,
                            i INT,
                            rating SYMBOL
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, leftTableTimestampType.getTypeName());
                executeWithRewriteTimestamp("""
                        CREATE TABLE asks (
                            stock SYMBOL,
                            exchange SYMBOL,
                            ts #TIMESTAMP,
                            i INT,
                            rating SYMBOL
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, rightTableTimestampType.getTypeName());

                execute("""
                        INSERT INTO bids VALUES
                            ('AAPL', 'NASDAQ', '2000-01-01T00:00:00.000000Z', 1, 'GOOD'),
                            ('AAPL', 'NASDAQ', '2001-01-01T00:00:00.000000Z', 2, 'GOOD'),
                            ('AAPL', 'NASDAQ', '2002-01-01T00:00:00.000000Z', 3, 'SCAM'),
                            ('AAPL', 'LSE', '2000-01-01T00:00:00.000000Z', 4, 'SCAM'),
                            ('AAPL', 'LSE', '2001-01-01T00:00:00.000000Z', 5, 'EXCELLENT'),
                            ('AAPL', 'LSE', '2002-01-01T00:00:00.000000Z', 6, 'SCAM'),
                            ('MSFT', 'NASDAQ', '2000-01-01T00:00:00.000000Z', 7, 'GOOD'),
                            ('MSFT', 'NASDAQ', '2001-01-01T00:00:00.000000Z', 8, 'GOOD'),
                            ('MSFT', 'NASDAQ', '2002-01-01T00:00:00.000000Z', 9, 'SCAM'),
                            ('MSFT', 'LSE', '2000-01-01T00:00:00.000000Z', 10, 'UNKNOWN'),
                            ('MSFT', 'LSE', '2001-01-01T00:00:00.000000Z', 11, 'GOOD')
                        """
                );

                execute("""
                        INSERT INTO asks VALUES
                        ('AAPL', 'NASDAQ', '2000-01-01T00:00:00.000000Z', 1, 'GOOD'),
                        ('AAPL', 'NASDAQ', '2001-01-01T00:00:00.000000Z', 2, 'EXCELLENT'),
                        ('AAPL', 'NASDAQ', '2002-01-01T00:00:00.000000Z', 3, 'EXCELLENT'),
                        ('AAPL', 'LSE', '2000-01-01T00:00:00.000000Z', 4, 'EXCELLENT'),
                        ('AAPL', 'LSE', '2001-01-01T00:00:00.000000Z', 5, 'EXCELLENT'),
                        ('AAPL', 'LSE', '2002-01-01T00:00:00.000000Z', 6, 'SCAM'),
                        ('MSFT', 'NASDAQ', '2000-01-01T00:00:00.000000Z', 7, 'EXCELLENT'),
                        ('MSFT', 'NASDAQ', '2001-01-01T00:00:00.000000Z', 8, 'GOOD'),
                        ('MSFT', 'NASDAQ', '2002-01-01T00:00:00.000000Z', 9, 'EXCELLENT'),
                        ('MSFT', 'LSE', '2000-01-01T00:00:00.000000Z', 10, 'GOOD'),
                        ('MSFT', 'LSE', '2001-01-01T00:00:00.000000Z', 11, 'SCAM')
                        """
                );

                String query = "SELECT * FROM bids LT JOIN asks ON (stock, exchange)";
                String expected = String.format("""
                        stock\texchange\tts\ti\trating\tstock1\texchange1\tts1\ti1\trating1
                        AAPL\tNASDAQ\t2000-01-01T00:00:00.000000%1$s\t1\tGOOD\t\t\t\tnull\t
                        AAPL\tLSE\t2000-01-01T00:00:00.000000%1$s\t4\tSCAM\t\t\t\tnull\t
                        MSFT\tNASDAQ\t2000-01-01T00:00:00.000000%1$s\t7\tGOOD\t\t\t\tnull\t
                        MSFT\tLSE\t2000-01-01T00:00:00.000000%1$s\t10\tUNKNOWN\t\t\t\tnull\t
                        AAPL\tNASDAQ\t2001-01-01T00:00:00.000000%1$s\t2\tGOOD\tAAPL\tNASDAQ\t2000-01-01T00:00:00.000000%2$s\t1\tGOOD
                        AAPL\tLSE\t2001-01-01T00:00:00.000000%1$s\t5\tEXCELLENT\tAAPL\tLSE\t2000-01-01T00:00:00.000000%2$s\t4\tEXCELLENT
                        MSFT\tNASDAQ\t2001-01-01T00:00:00.000000%1$s\t8\tGOOD\tMSFT\tNASDAQ\t2000-01-01T00:00:00.000000%2$s\t7\tEXCELLENT
                        MSFT\tLSE\t2001-01-01T00:00:00.000000%1$s\t11\tGOOD\tMSFT\tLSE\t2000-01-01T00:00:00.000000%2$s\t10\tGOOD
                        AAPL\tLSE\t2002-01-01T00:00:00.000000%1$s\t6\tSCAM\tAAPL\tLSE\t2001-01-01T00:00:00.000000%2$s\t5\tEXCELLENT
                        MSFT\tNASDAQ\t2002-01-01T00:00:00.000000%1$s\t9\tSCAM\tMSFT\tNASDAQ\t2001-01-01T00:00:00.000000%2$s\t8\tGOOD
                        AAPL\tNASDAQ\t2002-01-01T00:00:00.000000%1$s\t3\tSCAM\tAAPL\tNASDAQ\t2001-01-01T00:00:00.000000%2$s\t2\tEXCELLENT
                        """, leftSuffix, rightSuffix);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testLtJoinOnEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table t1 as (select x as id, cast(x as #TIMESTAMP) ts from long_sequence(5)) timestamp(ts) partition by day;", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("create table t2 (id long, ts #TIMESTAMP) timestamp(ts) partition by day;", rightTableTimestampType.getTypeName());

            final String query = "SELECT * FROM t1 LT JOIN t2 ON id;";
            final String expected = replaceTimestampSuffix("""
                    id\tts\tid1\tts1
                    1\t1970-01-01T00:00:00.000001Z\tnull\t
                    2\t1970-01-01T00:00:00.000002Z\tnull\t
                    3\t1970-01-01T00:00:00.000003Z\tnull\t
                    4\t1970-01-01T00:00:00.000004Z\tnull\t
                    5\t1970-01-01T00:00:00.000005Z\tnull\t
                    """, leftTableTimestampType.getTypeName());
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testLtJoinOnRandomlyGeneratedColumn() throws Exception {
        final String expected = """
                tag\thi\tlo
                CC\t592859671\t-948263339
                BB\t-1575378703\t-2041844972
                BB\t1545253512\t-1575378703
                AA\t1573662097\t1545253512
                """;
        executeWithRewriteTimestamp(
                """
                        create table tab (
                            tag symbol index,
                            seq int,
                            ts #TIMESTAMP
                        ) timestamp(ts) partition by DAY""",
                leftTableTimestampType.getTypeName()
        );
        assertQuery("select a.tag, a.seq hi, b.seq lo from tab a lt join tab b where a.seq > b.seq + 1")
                .noRandomAccess()
                .returns("tag\thi\tlo\n");
        execute("""
                insert into tab select * from (select rnd_symbol('AA', 'BB', 'CC') tag,\s
                        rnd_int() seq,\s
                        timestamp_sequence(172800000000, 360000000) ts\s
                    from long_sequence(10)) timestamp (ts)"""
        );
        assertQuery("select a.tag, a.seq hi, b.seq lo from tab a lt join tab b where a.seq > b.seq + 1")
                .noRandomAccess()
                .returns(expected);
    }

    @Test
    public void testLtJoinOnSymbolWithSyntheticMasterSymbol() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
                String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());
                compiler.setFullFatJoins(true);
                executeWithRewriteTimestamp("""
                                CREATE TABLE 'taba' (\s
                                ts #TIMESTAMP
                                ) timestamp(ts)""",
                        leftTableTimestampType.getTypeName()
                );

                executeWithRewriteTimestamp("""
                                CREATE TABLE 'tabb' (\s
                                ts #TIMESTAMP,
                                sym SYMBOL CAPACITY 128 CACHE
                                ) timestamp(ts)""",
                        rightTableTimestampType.getTypeName()
                );

                // create a master table - without a symbol column
                execute("insert into taba select timestamp_sequence(to_timestamp('2019-10-17T00:00:00', 'yyyy-MM-ddTHH:mm:ss'), 10000000000000L) as ts from long_sequence(5)");

                // create a slave table - with a symbol column, with timestamps 1 microsecond before master timestamps
                execute("insert into tabb select timestamp_sequence(to_timestamp('2019-10-17T00:00:00', 'yyyy-MM-ddTHH:mm:ss') - 1, 10000000000000L) as ts, rnd_symbol('A', 'B', 'C') as sym from long_sequence(5)");
                // use a CTE to amend the master table with a synthetic symbol column
                String query = """
                        with s as (
                          select cast (s as symbol) synthetic_sym, ts
                          from (
                              SELECT
                                CASE
                                  WHEN ts % 3 = 0 THEN 'A'
                                  WHEN ts % 3 = 1 THEN 'B'
                                  ELSE 'C'
                                END as s, *
                              FROM taba
                            )
                          )
                        select * from s
                        lt join tabb on (s.synthetic_sym = tabb.sym);""";
                String expected = String.format("""
                        synthetic_sym\tts\tts1\tsym
                        A\t2019-10-17T00:00:00.000000%1$s\t2019-10-16T23:59:59.999999%2$s\tA
                        B\t2020-02-09T17:46:40.000000%1$s\t\t
                        C\t2020-06-04T11:33:20.000000%1$s\t\t
                        A\t2020-09-28T05:20:00.000000%1$s\t2020-02-09T17:46:39.999999%2$s\tA
                        B\t2021-01-21T23:06:40.000000%1$s\t2020-06-04T11:33:19.999999%2$s\tB
                        """, leftSuffix, rightSuffix);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testLtJoinOnSymbolsDifferentIDs() throws Exception {
        assertMemoryLeak(() -> {
            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("create table x (s symbol, xi int, xts #TIMESTAMP) timestamp(xts)", leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("create table y (s symbol, yi int, yts #TIMESTAMP) timestamp(yts)", rightTableTimestampType.getTypeName());
            execute("insert into x values ('a', 0, '2000')");
            execute("insert into x values ('b', 1, '2001')");
            execute("insert into x values ('c', 2, '2001')");

            execute("insert into y values ('c', 0, '1990')");
            execute("insert into y values ('d', 1, '1991')");
            execute("insert into y values ('a', 2, '1992')");
            execute("insert into y values ('a', 3, '1993')");

            String query = "select * from x LT JOIN y on (s)";
            String expected = String.format("""
                    s\txi\txts\ts1\tyi\tyts
                    a\t0\t2000-01-01T00:00:00.000000%1$s\ta\t3\t1993-01-01T00:00:00.000000%2$s
                    b\t1\t2001-01-01T00:00:00.000000%1$s\t\tnull\t
                    c\t2\t2001-01-01T00:00:00.000000%1$s\tc\t0\t1990-01-01T00:00:00.000000%2$s
                    """, leftSuffix, rightSuffix);

            assertQuery(query)
                    .timestamp("xts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testLtJoinOneTableKeyed() throws Exception {
        assertMemoryLeak(() -> {
            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            // tabY
            executeWithRewriteTimestamp("create table tabY (tag symbol, x long, ts #TIMESTAMP) timestamp(ts)", leftTableTimestampType.getTypeName());
            execute("insert into tabY values ('A', 1, 10000::timestamp)");
            execute("insert into tabY values ('A', 2, 20000::timestamp)");
            execute("insert into tabY values ('A', 3, 30000::timestamp)");
            execute("insert into tabY values ('B', 1, 30000::timestamp)");
            execute("insert into tabY values ('B', 2, 40000::timestamp)");
            execute("insert into tabY values ('B', 3, 50000::timestamp)");
            // check tables
            String ex = String.format("""
                    tag\tx\tts
                    A\t1\t1970-01-01T00:00:00.010000%1$s
                    A\t2\t1970-01-01T00:00:00.020000%1$s
                    A\t3\t1970-01-01T00:00:00.030000%1$s
                    B\t1\t1970-01-01T00:00:00.030000%1$s
                    B\t2\t1970-01-01T00:00:00.040000%1$s
                    B\t3\t1970-01-01T00:00:00.050000%1$s
                    """, leftSuffix);
            assertQuery("tabY")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(ex);
            // test
            ex = """
                    tag\thi\tlo
                    A\t1\tnull
                    A\t2\t1
                    A\t3\t2
                    B\t1\tnull
                    B\t2\t1
                    B\t3\t2
                    """;
            String query = "select a.tag, a.x hi, b.x lo from tabY a lt join tabY b on (tag) ";
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(ex);
        });
    }

    @Test
    public void testLtJoinOneTableKeyedV2() throws Exception {
        assertMemoryLeak(() -> {
            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            // tabY
            executeWithRewriteTimestamp("create table tabY (tag symbol, x long, ts #TIMESTAMP) timestamp(ts)", leftTableTimestampType.getTypeName());
            execute("insert into tabY values ('A', 1, 10000::timestamp)");
            execute("insert into tabY values ('A', 2, 20000::timestamp)");
            execute("insert into tabY values ('A', 3, 30000::timestamp)");
            execute("insert into tabY values ('B', 1, 40000::timestamp)");
            execute("insert into tabY values ('B', 2, 50000::timestamp)");
            execute("insert into tabY values ('B', 3, 60000::timestamp)");
            // check tables
            String ex = String.format("""
                    tag\tx\tts
                    A\t1\t1970-01-01T00:00:00.010000%1$s
                    A\t2\t1970-01-01T00:00:00.020000%1$s
                    A\t3\t1970-01-01T00:00:00.030000%1$s
                    B\t1\t1970-01-01T00:00:00.040000%1$s
                    B\t2\t1970-01-01T00:00:00.050000%1$s
                    B\t3\t1970-01-01T00:00:00.060000%1$s
                    """, leftSuffix);
            assertQuery("tabY")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(ex);
            // test
            ex = """
                    tag\thi\tlo
                    A\t1\tnull
                    A\t2\t1
                    A\t3\t2
                    B\t1\tnull
                    B\t2\t1
                    B\t3\t2
                    """;
            String query = "select a.tag, a.x hi, b.x lo from tabY a lt join tabY b on (tag) ";
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(ex);
        });
    }

    @Test
    public void testLtJoinOrderInsensitiveAggregateOverDescendingInput() throws Exception {
        assertMemoryLeak(() -> {
            createDescendingInputTables();
            assertSameAsUnordered(
                    "SELECT sum(q.bid) FROM (SELECT * FROM trades ORDER BY ts DESC) t LT JOIN quotes q",
                    "SELECT sum(q.bid) FROM trades t LT JOIN quotes q",
                    """
                            sum
                            110
                            """
            );
            assertSameAsUnordered(
                    "SELECT count(), sum(q.bid) FROM (SELECT * FROM trades ORDER BY ts DESC) t LT JOIN quotes q ON (sym)",
                    "SELECT count(), sum(q.bid) FROM trades t LT JOIN quotes q ON (sym)",
                    """
                            count\tsum
                            4\t100
                            """
            );
            assertSameAsUnordered(
                    "SELECT count(q.bid), sum(q.bid) FROM (SELECT * FROM trades ORDER BY ts DESC) t LT JOIN quotes q TOLERANCE 400T",
                    "SELECT count(q.bid), sum(q.bid) FROM trades t LT JOIN quotes q TOLERANCE 400T",
                    """
                            count\tsum
                            1\t50
                            """
            );
            assertSameAsUnordered(
                    "SELECT sum(q.bid) FROM trades t LT JOIN (SELECT * FROM quotes ORDER BY ts DESC) q ON (sym)",
                    "SELECT sum(q.bid) FROM trades t LT JOIN quotes q ON (sym)",
                    """
                            sum
                            100
                            """
            );
        });
    }

    @Test
    public void testLtJoinSequenceGap() throws Exception {
        assertMemoryLeak(() -> {
            // create table
            execute("create table tab as " +
                    "(" +
                    "select " +
                    "rnd_symbol('AA', 'BB') tag," +
                    " x, " +
                    " timestamp_sequence(0, 10000)::" + leftTableTimestampType.getTypeName() + " ts" +
                    " from" +
                    " long_sequence(20)" +
                    ") timestamp(ts) partition by DAY");
            // insert
            execute("insert into tab values ('CC', 24, 210000::timestamp)");
            execute("insert into tab values ('CC', 25, 220000::timestamp)");
            String ex = getString("""
                    tag\tx\tts
                    AA\t1\t1970-01-01T00:00:00.000000%1$s
                    AA\t2\t1970-01-01T00:00:00.010000%1$s
                    BB\t3\t1970-01-01T00:00:00.020000%1$s
                    BB\t4\t1970-01-01T00:00:00.030000%1$s
                    BB\t5\t1970-01-01T00:00:00.040000%1$s
                    BB\t6\t1970-01-01T00:00:00.050000%1$s
                    AA\t7\t1970-01-01T00:00:00.060000%1$s
                    BB\t8\t1970-01-01T00:00:00.070000%1$s
                    AA\t9\t1970-01-01T00:00:00.080000%1$s
                    AA\t10\t1970-01-01T00:00:00.090000%1$s
                    AA\t11\t1970-01-01T00:00:00.100000%1$s
                    AA\t12\t1970-01-01T00:00:00.110000%1$s
                    AA\t13\t1970-01-01T00:00:00.120000%1$s
                    BB\t14\t1970-01-01T00:00:00.130000%1$s
                    BB\t15\t1970-01-01T00:00:00.140000%1$s
                    AA\t16\t1970-01-01T00:00:00.150000%1$s
                    AA\t17\t1970-01-01T00:00:00.160000%1$s
                    BB\t18\t1970-01-01T00:00:00.170000%1$s
                    BB\t19\t1970-01-01T00:00:00.180000%1$s
                    AA\t20\t1970-01-01T00:00:00.190000%1$s
                    CC\t24\t1970-01-01T00:00:00.210000%1$s
                    CC\t25\t1970-01-01T00:00:00.220000%1$s
                    """);
            String query = "tab";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(ex);
            // test
            ex = """
                    tag\thi\tlo
                    CC\t24\t20
                    """;
            query = "select a.tag, a.x hi, b.x lo " +
                    "from tab a " +
                    "lt join tab b " +
                    "where a.x > b.x + 1";
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(ex);
        });
    }

    @Test
    public void testLtJoinSequenceGapOnKey() throws Exception {
        assertMemoryLeak(() -> {
            // create table
            execute("create table tab as " +
                    "(" +
                    "select " +
                    "rnd_symbol('AA', 'BB') tag," +
                    " x, " +
                    " timestamp_sequence(0, 10000)::" + leftTableTimestampType.getTypeName() + " ts" +
                    " from" +
                    " long_sequence(20)" +
                    ") timestamp(ts) partition by DAY");
            // insert
            execute("insert into tab values ('CC', 24, 210000::timestamp)");
            execute("insert into tab values ('CC', 25, 220000::timestamp)");
            String ex = getString("""
                    tag\tx\tts
                    AA\t1\t1970-01-01T00:00:00.000000%1$s
                    AA\t2\t1970-01-01T00:00:00.010000%1$s
                    BB\t3\t1970-01-01T00:00:00.020000%1$s
                    BB\t4\t1970-01-01T00:00:00.030000%1$s
                    BB\t5\t1970-01-01T00:00:00.040000%1$s
                    BB\t6\t1970-01-01T00:00:00.050000%1$s
                    AA\t7\t1970-01-01T00:00:00.060000%1$s
                    BB\t8\t1970-01-01T00:00:00.070000%1$s
                    AA\t9\t1970-01-01T00:00:00.080000%1$s
                    AA\t10\t1970-01-01T00:00:00.090000%1$s
                    AA\t11\t1970-01-01T00:00:00.100000%1$s
                    AA\t12\t1970-01-01T00:00:00.110000%1$s
                    AA\t13\t1970-01-01T00:00:00.120000%1$s
                    BB\t14\t1970-01-01T00:00:00.130000%1$s
                    BB\t15\t1970-01-01T00:00:00.140000%1$s
                    AA\t16\t1970-01-01T00:00:00.150000%1$s
                    AA\t17\t1970-01-01T00:00:00.160000%1$s
                    BB\t18\t1970-01-01T00:00:00.170000%1$s
                    BB\t19\t1970-01-01T00:00:00.180000%1$s
                    AA\t20\t1970-01-01T00:00:00.190000%1$s
                    CC\t24\t1970-01-01T00:00:00.210000%1$s
                    CC\t25\t1970-01-01T00:00:00.220000%1$s
                    """);
            String query = "tab";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(ex);
            // test
            ex = """
                    tag\thi\tlo
                    AA\t7\t2
                    BB\t8\t6
                    AA\t9\t7
                    BB\t14\t8
                    AA\t16\t13
                    BB\t18\t15
                    AA\t20\t17
                    """;
            query = "select a.tag, a.x hi, b.x lo from tab a lt join tab b on (tag)  where a.x > b.x + 1";
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(ex);
        });
    }

    @Test
    public void testLtJoinSymbolAndStringKeyIndexCollision() throws Exception {
        assertMemoryLeak(() -> assertLtJoinSymbolAndStringKeyIndexCollision("STRING"));
    }

    @Test
    public void testLtJoinSymbolAndVarcharKeyIndexCollision() throws Exception {
        assertMemoryLeak(() -> assertLtJoinSymbolAndStringKeyIndexCollision("VARCHAR"));
    }

    @Test
    public void testLtJoinTolerance() throws Exception {
        assertMemoryLeak(() -> {
            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            String rightSuffix = getTimestampSuffix(rightTableTimestampType.getTypeName());
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE 't1' (\s
                            id LONG,
                            ts #TIMESTAMP
                            ) timestamp(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE 't2' (\s
                            id LONG,
                            ts #TIMESTAMP
                            ) timestamp(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName());

            execute("insert into t1 select x as id, (x + x*1_000_000)::timestamp ts from long_sequence(10)");
            execute("insert into t2 select x as id, (x)::timestamp ts from long_sequence(5)");


            // keyed join and slave has no timeframe support -> should use Lt Join Light
            String expected = String.format("""
                    id\tts\tid1\tts1
                    1\t1970-01-01T00:00:01.000001%1$s\t1\t1970-01-01T00:00:00.000001%2$s
                    2\t1970-01-01T00:00:02.000002%1$s\t2\t1970-01-01T00:00:00.000002%2$s
                    3\t1970-01-01T00:00:03.000003%1$s\tnull\t
                    4\t1970-01-01T00:00:04.000004%1$s\tnull\t
                    5\t1970-01-01T00:00:05.000005%1$s\tnull\t
                    6\t1970-01-01T00:00:06.000006%1$s\tnull\t
                    7\t1970-01-01T00:00:07.000007%1$s\tnull\t
                    8\t1970-01-01T00:00:08.000008%1$s\tnull\t
                    9\t1970-01-01T00:00:09.000009%1$s\tnull\t
                    10\t1970-01-01T00:00:10.000010%1$s\tnull\t
                    """, leftSuffix, rightSuffix);
            String query = "SELECT * FROM t1 LT JOIN (select * from t2 where t2.id != 1000) ON id TOLERANCE 2s;";
            // sanity check: uses Lt Join Light
            printSql("EXPLAIN " + query);
            if (isBatchEngine()) {
                TestUtils.assertContains(sink, "Lt Join Frame Lookup");
                TestUtils.assertContains(sink, "tolerance: 2s");
                TestUtils.assertContains(sink, "filter: id != 1000");
            } else {
                TestUtils.assertContains(sink, "Lt Join Light");
            }
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            assertQuery(query)
                    .noLeakCheck()
                    .fullFatJoins()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);


            // non-keyed join and slave supports timeframe -> should use Lt Join Fast
            query = "SELECT * FROM t1 LT JOIN t2 TOLERANCE 2s;";
            expected = String.format("""
                    id\tts\tid1\tts1
                    1\t1970-01-01T00:00:01.000001%1$s\t5\t1970-01-01T00:00:00.000005%2$s
                    2\t1970-01-01T00:00:02.000002%1$s\t5\t1970-01-01T00:00:00.000005%2$s
                    3\t1970-01-01T00:00:03.000003%1$s\tnull\t
                    4\t1970-01-01T00:00:04.000004%1$s\tnull\t
                    5\t1970-01-01T00:00:05.000005%1$s\tnull\t
                    6\t1970-01-01T00:00:06.000006%1$s\tnull\t
                    7\t1970-01-01T00:00:07.000007%1$s\tnull\t
                    8\t1970-01-01T00:00:08.000008%1$s\tnull\t
                    9\t1970-01-01T00:00:09.000009%1$s\tnull\t
                    10\t1970-01-01T00:00:10.000010%1$s\tnull\t
                    """, leftSuffix, rightSuffix);
            printSql("EXPLAIN " + query);
            if (isBatchEngine()) {
                // BATCH uses Lt Join Frame Lookup for table-backed LT joins with tolerance.
                TestUtils.assertContains(sink, "Lt Join Frame Lookup");
                TestUtils.assertContains(sink, "tolerance: 2s");
            } else {
                TestUtils.assertContains(sink, "Lt Join Fast");
            }
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // non-keyed join, slave supports timeframe but avoid BINARY_SEARCH hint -> should use Lt Join (full fat)
            query = "SELECT /*+ avoid_lt_binary_search(t1 t2) */ * FROM t1 LT JOIN t2 TOLERANCE 2s;";
            printSql("EXPLAIN " + query);
            TestUtils.assertContains(sink, "Lt Join");
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // non-keyed join, slave has a filter -> should also use Lt Join
            query = "SELECT * FROM t1 LT JOIN (select * from t2 where t2.id != 1000) t2 TOLERANCE 2s;";
            printSql("EXPLAIN " + query);
            TestUtils.assertContains(sink, "Lt Join");
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testLtJoinToleranceTwoSymbolKeys() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master VALUES
                        ('A', 'X', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('A', 'Y', 2.0, '2024-01-01T10:01:00.000000Z'),
                        ('B', 'X', 3.0, '2024-01-01T10:02:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave VALUES
                        ('A', 'X', 10.0, '2024-01-01T09:59:50.000000Z'),
                        ('A', 'Y', 20.0, '2024-01-01T09:00:00.000000Z'),
                        ('B', 'X', 30.0, '2024-01-01T10:01:50.000000Z')
                    """);

            // LT JOIN with tolerance of 15s:
            // (A,X) at 10:00:00 — slave at 09:59:50 is 10s before and strictly less, within tolerance -> match
            // (A,Y) at 10:01:00 — slave at 09:00:00 is 61min before and strictly less, outside tolerance -> null
            // (B,X) at 10:02:00 — slave at 10:01:50 is 10s before and strictly less, within tolerance -> match
            String expected = """
                    sym1\tsym2\tval\tprice
                    A\tX\t1.0\t10.0
                    A\tY\t2.0\tnull
                    B\tX\t3.0\t30.0
                    """;

            String query = "SELECT m.sym1, m.sym2, m.val, s.price FROM master m LT JOIN slave s ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2) TOLERANCE 15s";
            printSql("EXPLAIN " + query);
            if (isBatchEngine()) {
                // BATCH uses Lt Join Frame Lookup instead of LEGACY Lt Join Light.
                TestUtils.assertContains(sink, "Lt Join Frame Lookup");
                TestUtils.assertContains(sink, "tolerance: 15s");
            } else {
                TestUtils.assertContains(sink, "Lt Join Light");
                TestUtils.assertContains(sink, "symbolKeyJoin: true");
            }
            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testLtJoinTwoSymbolKeys() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE master (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                val DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE slave (
                                sym1 SYMBOL,
                                sym2 SYMBOL,
                                price DOUBLE,
                                ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    rightTableTimestampType.getTypeName()
            );

            execute("""
                    INSERT INTO master VALUES
                        ('A', 'X', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('A', 'Y', 2.0, '2024-01-01T10:01:00.000000Z'),
                        ('B', 'X', 3.0, '2024-01-01T10:02:00.000000Z')
                    """);

            execute("""
                    INSERT INTO slave VALUES
                        ('A', 'X', 10.0, '2024-01-01T09:00:00.000000Z'),
                        ('A', 'Y', 20.0, '2024-01-01T09:30:00.000000Z'),
                        ('A', 'X', 11.0, '2024-01-01T10:00:00.000000Z'),
                        ('B', 'X', 30.0, '2024-01-01T10:02:00.000000Z')
                    """);

            // LT JOIN: strictly less than (not equal)
            // (A,X) at 10:00 matches slave (A,X) at 09:00 (strictly before)
            // (A,Y) at 10:01 matches slave (A,Y) at 09:30
            // (B,X) at 10:02 has slave (B,X) at 10:02 but LT excludes equal timestamps
            String expected = """
                    sym1\tsym2\tval\tprice
                    A\tX\t1.0\t10.0
                    A\tY\t2.0\t20.0
                    B\tX\t3.0\tnull
                    """;

            String query = "SELECT m.sym1, m.sym2, m.val, s.price FROM master m LT JOIN slave s ON (m.sym1 = s.sym1 AND m.sym2 = s.sym2)";
            printSql("EXPLAIN " + query);
            if (isBatchEngine()) {
                // BATCH uses Lt Join Frame Lookup with multi-symbol equality condition.
                TestUtils.assertContains(sink, "Lt Join Frame Lookup");
                TestUtils.assertContains(sink, "condition: m.sym1 = s.sym1 AND m.sym2 = s.sym2");
            } else {
                TestUtils.assertContains(sink, "Lt Join Light");
                TestUtils.assertContains(sink, "symbolKeyJoin: true");
            }
            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testLtJoinWithAsofLinearSearchHint() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            create table t1 as (
                              select\s
                                rnd_symbol('A', 'B') as sym,
                                cast(x as #TIMESTAMP) as ts
                              from long_sequence(100)
                            ) timestamp(ts) partition by DAY""",
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            create table t2 as (
                              select\s
                                rnd_symbol('A', 'B') as sym,
                                cast(x as #TIMESTAMP) as ts
                              from long_sequence(100)
                            ), index(sym) timestamp(ts) partition by DAY""",
                    rightTableTimestampType.getTypeName()
            );

            // Query with asof_linear hint (forces linear search)
            String query = "SELECT /*+ asof_linear(t1 t2) */ * FROM t1 " +
                    "LT JOIN t2 ON (sym)";

            // Verify the query plan does NOT show Fast scan
            printSql("EXPLAIN " + query);
            TestUtils.assertContains(sink, "Lt Join");
            TestUtils.assertNotContains(sink, "Fast");

            // Execute and verify results
            printSql(query);
            Assert.assertFalse(sink.isEmpty());
        });
    }

    @Test
    public void testLtJoinWithTopDownFilteredDateaddTimestampProjectionOnSlave() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("""
                            CREATE TABLE fx_trades (
                                timestamp #TIMESTAMP,
                                trade_id INT,
                                symbol SYMBOL
                            ) TIMESTAMP(timestamp) PARTITION BY DAY
                            """,
                    leftTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO fx_trades VALUES
                        ('2026-04-14T00:00:10.000000Z', 1, 'EURUSD'),
                        ('2026-04-14T00:01:10.000000Z', 2, 'EURUSD')
                    """);

            executeWithRewriteTimestamp("""
                            CREATE TABLE market_data (
                                timestamp #TIMESTAMP,
                                symbol SYMBOL,
                                best_bid DOUBLE,
                                best_ask DOUBLE
                            ) TIMESTAMP(timestamp) PARTITION BY DAY
                            """,
                    rightTableTimestampType.getTypeName()
            );
            execute("""
                    INSERT INTO market_data VALUES
                        ('2026-04-14T00:00:30.000000Z', 'EURUSD', 1.09, 1.11),
                        ('2026-04-14T00:01:30.000000Z', 'EURUSD', 1.19, 1.21)
                    """);

            assertQuery("""
                            WITH market_data_p30 AS (
                                SELECT dateadd('s', -30, timestamp) AS timestamp, symbol, best_bid, best_ask
                                FROM market_data
                                WHERE symbol = 'EURUSD'
                            )
                            SELECT t.trade_id, t.timestamp, md.best_bid, md.best_ask
                            FROM fx_trades t
                            LT JOIN market_data_p30 md ON (symbol)
                    """)
                    .timestamp("timestamp")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceTimestampSuffix("""
                                    trade_id\ttimestamp\tbest_bid\tbest_ask
                                    1\t2026-04-14T00:00:10.000000Z\t1.09\t1.11
                                    2\t2026-04-14T00:01:10.000000Z\t1.19\t1.21
                                    """,
                            leftTableTimestampType.getTypeName()));
        });
    }

    @Test
    public void testLtSelfJoinSymbolAndStringKeyIndexCollision() throws Exception {
        assertMemoryLeak(() -> {
            createBook();
            assertQuery("SELECT a.ts, a.sym, b.qty FROM book a LT JOIN book b ON a.sym = b.sym AND a.side = b.side_str")
                    .noLeakCheck()
                    .noRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .withPlanContaining("Lt Join Light")
                    .withBatchPlanContaining("Lt Join Frame Lookup", "condition: a.sym = b.sym AND a.side = b.side_str")
                    .returns(replaceTimestampSuffix("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\tnull
                            2024-01-01T00:00:02.000000Z\tMSFT\tnull
                            2024-01-01T00:00:03.000000Z\tIBM\tnull
                            2024-01-01T00:00:04.000000Z\tAAPL\t1
                            """, leftTableTimestampType.getTypeName()));
        });
    }

    @Test
    public void testNestedASOF_keySymbol() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
                executeWithRewriteTimestamp("""
                                CREATE TABLE 'tests' (
                                  Ticker SYMBOL capacity 256 CACHE,
                                  ts #TIMESTAMP
                                ) timestamp (ts) PARTITION BY MONTH""",
                        leftTableTimestampType.getTypeName());
                execute("insert into tests VALUES " +
                        "('AAPL', '2000')," +
                        "('AAPL', '2001')," +
                        "('AAPL', '2002')," +
                        "('AAPL', '2003')," +
                        "('AAPL', '2004')," +
                        "('AAPL', '2005')"
                );
                execute("insert into tests VALUES " +
                        "('QSTDB', '2003')," +
                        "('QSTDB', '2004')," +
                        "('QSTDB', '2005')," +
                        "('QSTDB', '2006')," +
                        "('QSTDB', '2007')," +
                        "('QSTDB', '2008')"
                );

                String query = "SELECT * " +
                        "FROM tests t0 " +
                        "ASOF JOIN (" +
                        "   SELECT * " +
                        "   FROM tests t1" +
                        "   ASOF JOIN (" +
                        "       SELECT * " +
                        "       FROM tests t2" +
                        "       ASOF JOIN (" +
                        "           SELECT * FROM tests t3" +
                        "       ) on (Ticker)" +
                        "   ) ON (Ticker)" +
                        ") ON (Ticker)";
                String expected = String.format("""
                        Ticker\tts\tTicker1\tts1\tTicker11\tts11\tTicker111\tts111
                        AAPL\t2000-01-01T00:00:00.000000%1$s\tAAPL\t2000-01-01T00:00:00.000000%1$s\tAAPL\t2000-01-01T00:00:00.000000%1$s\tAAPL\t2000-01-01T00:00:00.000000%1$s
                        AAPL\t2001-01-01T00:00:00.000000%1$s\tAAPL\t2001-01-01T00:00:00.000000%1$s\tAAPL\t2001-01-01T00:00:00.000000%1$s\tAAPL\t2001-01-01T00:00:00.000000%1$s
                        AAPL\t2002-01-01T00:00:00.000000%1$s\tAAPL\t2002-01-01T00:00:00.000000%1$s\tAAPL\t2002-01-01T00:00:00.000000%1$s\tAAPL\t2002-01-01T00:00:00.000000%1$s
                        AAPL\t2003-01-01T00:00:00.000000%1$s\tAAPL\t2003-01-01T00:00:00.000000%1$s\tAAPL\t2003-01-01T00:00:00.000000%1$s\tAAPL\t2003-01-01T00:00:00.000000%1$s
                        QSTDB\t2003-01-01T00:00:00.000000%1$s\tQSTDB\t2003-01-01T00:00:00.000000%1$s\tQSTDB\t2003-01-01T00:00:00.000000%1$s\tQSTDB\t2003-01-01T00:00:00.000000%1$s
                        AAPL\t2004-01-01T00:00:00.000000%1$s\tAAPL\t2004-01-01T00:00:00.000000%1$s\tAAPL\t2004-01-01T00:00:00.000000%1$s\tAAPL\t2004-01-01T00:00:00.000000%1$s
                        QSTDB\t2004-01-01T00:00:00.000000%1$s\tQSTDB\t2004-01-01T00:00:00.000000%1$s\tQSTDB\t2004-01-01T00:00:00.000000%1$s\tQSTDB\t2004-01-01T00:00:00.000000%1$s
                        AAPL\t2005-01-01T00:00:00.000000%1$s\tAAPL\t2005-01-01T00:00:00.000000%1$s\tAAPL\t2005-01-01T00:00:00.000000%1$s\tAAPL\t2005-01-01T00:00:00.000000%1$s
                        QSTDB\t2005-01-01T00:00:00.000000%1$s\tQSTDB\t2005-01-01T00:00:00.000000%1$s\tQSTDB\t2005-01-01T00:00:00.000000%1$s\tQSTDB\t2005-01-01T00:00:00.000000%1$s
                        QSTDB\t2006-01-01T00:00:00.000000%1$s\tQSTDB\t2006-01-01T00:00:00.000000%1$s\tQSTDB\t2006-01-01T00:00:00.000000%1$s\tQSTDB\t2006-01-01T00:00:00.000000%1$s
                        QSTDB\t2007-01-01T00:00:00.000000%1$s\tQSTDB\t2007-01-01T00:00:00.000000%1$s\tQSTDB\t2007-01-01T00:00:00.000000%1$s\tQSTDB\t2007-01-01T00:00:00.000000%1$s
                        QSTDB\t2008-01-01T00:00:00.000000%1$s\tQSTDB\t2008-01-01T00:00:00.000000%1$s\tQSTDB\t2008-01-01T00:00:00.000000%1$s\tQSTDB\t2008-01-01T00:00:00.000000%1$s
                        """, leftSuffix);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testNestedLT_keySymbol() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
                executeWithRewriteTimestamp("""
                                CREATE TABLE 'tests' (
                                  Ticker SYMBOL capacity 256 CACHE,
                                  ts #TIMESTAMP
                                ) timestamp (ts) PARTITION BY MONTH""",
                        leftTableTimestampType.getTypeName());
                execute("insert into tests VALUES " +
                        "('AAPL', '2000')," +
                        "('AAPL', '2001')," +
                        "('AAPL', '2002')," +
                        "('AAPL', '2003')," +
                        "('AAPL', '2004')," +
                        "('AAPL', '2005')"
                );
                execute("insert into tests VALUES " +
                        "('QSTDB', '2003')," +
                        "('QSTDB', '2004')," +
                        "('QSTDB', '2005')," +
                        "('QSTDB', '2006')," +
                        "('QSTDB', '2007')," +
                        "('QSTDB', '2008')"
                );

                String query = "SELECT * " +
                        "FROM tests t0 " +
                        "LT JOIN (" +
                        "   SELECT * " +
                        "   FROM tests t1 " +
                        "   LT JOIN (" +
                        "       SELECT * " +
                        "       FROM tests t2 " +
                        "       LT JOIN (" +
                        "           SELECT * FROM tests t3" +
                        "       ) on (Ticker)" +
                        "   ) ON (Ticker)" +
                        ") ON (Ticker)";
                String expected = String.format("""
                        Ticker\tts\tTicker1\tts1\tTicker11\tts11\tTicker111\tts111
                        AAPL\t2000-01-01T00:00:00.000000%1$s\t\t\t\t\t\t
                        AAPL\t2001-01-01T00:00:00.000000%1$s\tAAPL\t2000-01-01T00:00:00.000000%1$s\t\t\t\t
                        AAPL\t2002-01-01T00:00:00.000000%1$s\tAAPL\t2001-01-01T00:00:00.000000%1$s\tAAPL\t2000-01-01T00:00:00.000000%1$s\t\t
                        AAPL\t2003-01-01T00:00:00.000000%1$s\tAAPL\t2002-01-01T00:00:00.000000%1$s\tAAPL\t2001-01-01T00:00:00.000000%1$s\tAAPL\t2000-01-01T00:00:00.000000%1$s
                        QSTDB\t2003-01-01T00:00:00.000000%1$s\t\t\t\t\t\t
                        AAPL\t2004-01-01T00:00:00.000000%1$s\tAAPL\t2003-01-01T00:00:00.000000%1$s\tAAPL\t2002-01-01T00:00:00.000000%1$s\tAAPL\t2001-01-01T00:00:00.000000%1$s
                        QSTDB\t2004-01-01T00:00:00.000000%1$s\tQSTDB\t2003-01-01T00:00:00.000000%1$s\t\t\t\t
                        AAPL\t2005-01-01T00:00:00.000000%1$s\tAAPL\t2004-01-01T00:00:00.000000%1$s\tAAPL\t2003-01-01T00:00:00.000000%1$s\tAAPL\t2002-01-01T00:00:00.000000%1$s
                        QSTDB\t2005-01-01T00:00:00.000000%1$s\tQSTDB\t2004-01-01T00:00:00.000000%1$s\tQSTDB\t2003-01-01T00:00:00.000000%1$s\t\t
                        QSTDB\t2006-01-01T00:00:00.000000%1$s\tQSTDB\t2005-01-01T00:00:00.000000%1$s\tQSTDB\t2004-01-01T00:00:00.000000%1$s\tQSTDB\t2003-01-01T00:00:00.000000%1$s
                        QSTDB\t2007-01-01T00:00:00.000000%1$s\tQSTDB\t2006-01-01T00:00:00.000000%1$s\tQSTDB\t2005-01-01T00:00:00.000000%1$s\tQSTDB\t2004-01-01T00:00:00.000000%1$s
                        QSTDB\t2008-01-01T00:00:00.000000%1$s\tQSTDB\t2007-01-01T00:00:00.000000%1$s\tQSTDB\t2006-01-01T00:00:00.000000%1$s\tQSTDB\t2005-01-01T00:00:00.000000%1$s
                        """, leftSuffix);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testNestedLT_keySymbol_moreColumns() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
                executeWithRewriteTimestamp(
                        "CREATE TABLE 'tests' (\n" +
                                "  UnusedTag SYMBOL,\n" + // just filler to make the joining a bit more interesting
                                "  Ticker SYMBOL capacity 256 CACHE,\n" +
                                "  ts #TIMESTAMP,\n" +
                                "  price int\n" +
                                ") timestamp (ts) PARTITION BY MONTH",
                        leftTableTimestampType.getTypeName());
                execute("insert into tests VALUES " +
                        "('Whatever', 'AAPL', '2000', 0)," +
                        "('Whatever', 'AAPL', '2001', 1)," +
                        "('Whatever', 'AAPL', '2002', 2)," +
                        "('Whatever', 'AAPL', '2003', 3)," +
                        "('Whatever', 'AAPL', '2004', 4)," +
                        "('Whatever', 'AAPL', '2005', 5)"
                );
                execute("insert into tests VALUES " +
                        "('Whatever', 'QSTDB', '2003', 6)," +
                        "('Whatever', 'QSTDB', '2004', 7)," +
                        "('Whatever', 'QSTDB', '2005', 8)," +
                        "('Whatever', 'QSTDB', '2006', 9)," +
                        "('Whatever', 'QSTDB', '2007', 10)," +
                        "('Whatever', 'QSTDB', '2008', 11)"
                );

                String query = """
                        SELECT t2unused, Ticker AS t0ticker, ts AS t0ts, t1ticker, t1ts, t2ticker, t2ts, t3ticker, t3ts\s
                        FROM tests\s
                        LT JOIN (
                            SELECT t2unused, Ticker AS t1ticker, UnusedTag AS t1unused, ts AS t1ts, t3unused, t2ticker, t2ts, t3ticker, t3ts\s
                            FROM tests\s
                            LT JOIN (
                                SELECT UnusedTag AS t2unused, Ticker AS t2ticker, t3unused, ts AS t2ts, t3ticker, t3ts\s
                                FROM tests\s
                                LT JOIN (
                                    SELECT UnusedTag AS t3unused, Ticker AS t3ticker, ts AS t3ts FROM tests
                                ) t3 ON (ticker = t3.t3ticker)
                            ) t2 ON (Ticker = t2ticker)
                        ) t1 ON (Ticker = t1ticker)""";

                String expected = String.format("""
                        t2unused\tt0ticker\tt0ts\tt1ticker\tt1ts\tt2ticker\tt2ts\tt3ticker\tt3ts
                        \tAAPL\t2000-01-01T00:00:00.000000%1$s\t\t\t\t\t\t
                        \tAAPL\t2001-01-01T00:00:00.000000%1$s\tAAPL\t2000-01-01T00:00:00.000000%1$s\t\t\t\t
                        Whatever\tAAPL\t2002-01-01T00:00:00.000000%1$s\tAAPL\t2001-01-01T00:00:00.000000%1$s\tAAPL\t2000-01-01T00:00:00.000000%1$s\t\t
                        Whatever\tAAPL\t2003-01-01T00:00:00.000000%1$s\tAAPL\t2002-01-01T00:00:00.000000%1$s\tAAPL\t2001-01-01T00:00:00.000000%1$s\tAAPL\t2000-01-01T00:00:00.000000%1$s
                        \tQSTDB\t2003-01-01T00:00:00.000000%1$s\t\t\t\t\t\t
                        Whatever\tAAPL\t2004-01-01T00:00:00.000000%1$s\tAAPL\t2003-01-01T00:00:00.000000%1$s\tAAPL\t2002-01-01T00:00:00.000000%1$s\tAAPL\t2001-01-01T00:00:00.000000%1$s
                        \tQSTDB\t2004-01-01T00:00:00.000000%1$s\tQSTDB\t2003-01-01T00:00:00.000000%1$s\t\t\t\t
                        Whatever\tAAPL\t2005-01-01T00:00:00.000000%1$s\tAAPL\t2004-01-01T00:00:00.000000%1$s\tAAPL\t2003-01-01T00:00:00.000000%1$s\tAAPL\t2002-01-01T00:00:00.000000%1$s
                        Whatever\tQSTDB\t2005-01-01T00:00:00.000000%1$s\tQSTDB\t2004-01-01T00:00:00.000000%1$s\tQSTDB\t2003-01-01T00:00:00.000000%1$s\t\t
                        Whatever\tQSTDB\t2006-01-01T00:00:00.000000%1$s\tQSTDB\t2005-01-01T00:00:00.000000%1$s\tQSTDB\t2004-01-01T00:00:00.000000%1$s\tQSTDB\t2003-01-01T00:00:00.000000%1$s
                        Whatever\tQSTDB\t2007-01-01T00:00:00.000000%1$s\tQSTDB\t2006-01-01T00:00:00.000000%1$s\tQSTDB\t2005-01-01T00:00:00.000000%1$s\tQSTDB\t2004-01-01T00:00:00.000000%1$s
                        Whatever\tQSTDB\t2008-01-01T00:00:00.000000%1$s\tQSTDB\t2007-01-01T00:00:00.000000%1$s\tQSTDB\t2006-01-01T00:00:00.000000%1$s\tQSTDB\t2005-01-01T00:00:00.000000%1$s
                        """, leftSuffix);

                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("t0ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testOrderByTimestampDescNegativeLimitKeepsEarliestRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE q (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES (1, 5, '2024-01-01T00:00:01Z'), (2, 5, '2024-01-01T00:00:02Z'), (3, 5, '2024-01-01T00:00:03Z'),
                    (4, 5, '2024-01-01T00:00:04Z'), (5, 5, '2024-01-01T00:00:05Z')""");
            execute("INSERT INTO q VALUES (100, '2024-01-01T00:00:00Z'), (101, '2024-01-01T00:00:03Z')");
            for (String join : new String[]{"ASOF", "LT"}) {
                for (String where : new String[]{"WHERE t.x > 1 ", ""}) {
                    for (String orderBy : new String[]{"ts", "t.ts"}) {
                        assertQuery("SELECT t.id, t.ts, q.v FROM t " + join + " JOIN q " + where + "ORDER BY " + orderBy + " DESC LIMIT -2")
                                .noLeakCheck()
                                .timestampDesc("ts")
                                .expectSize()
                                .returns("""
                                        id\tts\tv
                                        2\t2024-01-01T00:00:02.000000Z\t100
                                        1\t2024-01-01T00:00:01.000000Z\t100
                                        """);
                    }
                }
            }

            execute("CREATE TABLE tu (id INT, x INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE qu (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO tu VALUES (1, 5, ARRAY[1.0], '2024-01-01T00:00:01Z'), (2, 0, ARRAY[9.0], '2024-01-01T00:00:02Z'),
                    (3, 5, ARRAY[2.0, 3.0], '2024-01-01T00:00:03Z')""");
            execute("INSERT INTO qu VALUES (300, '2024-01-01T00:00:00Z'), (301, '2024-01-01T00:00:02.5Z')");
            for (String join : new String[]{"ASOF", "LT"}) {
                assertQuery("SELECT t.id, t.ts, q.v qv FROM tu t " + join + " JOIN qu q CROSS JOIN UNNEST(t.arr) u(v) WHERE t.x > 1 ORDER BY ts DESC LIMIT -2")
                        .noLeakCheck()
                        .timestampDesc("ts")
                        .expectSize()
                        .returns("""
                                id\tts\tqv
                                3\t2024-01-01T00:00:03.000000Z\t301
                                1\t2024-01-01T00:00:01.000000Z\t300
                                """);
            }

            // the Java filter and a bind variable LIMIT keep the earliest rows as well
            final String unnestSql = "SELECT t.id, t.ts, q.v qv FROM tu t ASOF JOIN qu q CROSS JOIN UNNEST(t.arr) u(v) WHERE t.x > 1 ORDER BY ts DESC LIMIT ";
            final String earliestRows = """
                    id\tts\tqv
                    3\t2024-01-01T00:00:03.000000Z\t301
                    1\t2024-01-01T00:00:01.000000Z\t300
                    """;
            bindVariableService.clear();
            bindVariableService.setLong(0, -2);
            assertQuery(unnestSql + "$1")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns(earliestRows);
            final int jitMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            try {
                assertQuery(unnestSql + "-2")
                        .noLeakCheck()
                        .timestampDesc("ts")
                        .expectSize()
                        .withPlanContaining("Async Filter")
                        .withBatchPlanContaining("Top K", "limit: -2", "Unnest", "Asof Join Frame Lookup", "filter: t.x > 1")
                        .returns(earliestRows);
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testRightHandAfter() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", leftTableTimestampType.getTypeName());
            execute("INSERT INTO t1 values ('2022-10-05T08:15:00.000000Z', 0, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T08:16:00.000000Z', 1, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T08:16:00.000000Z', 2, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T08:17:00.000000Z', 2, 'b');");

            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", rightTableTimestampType.getTypeName());
            execute("INSERT INTO t2 values ('2023-10-05T04:00:00.000000Z', 3, 'a');");
            execute("INSERT INTO t2 values ('2023-10-05T04:00:00.000000Z', 3, 'b');");

            assertResultSetsMatch("t1", "t2");
        });
    }

    @Test
    public void testRightHandBefore() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", leftTableTimestampType.getTypeName());
            execute("INSERT INTO t1 values ('2022-10-05T08:15:00.000000Z', 0, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T08:16:00.000000Z', 1, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T08:16:30.000000Z', 1, 'b');");
            execute("INSERT INTO t1 values ('2022-10-05T08:16:00.000000Z', 2, 'a');");

            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", rightTableTimestampType.getTypeName());
            execute("INSERT INTO t2 values ('2021-10-01T00:00:00.000000Z', 3, 'a');");
            execute("INSERT INTO t2 values ('2021-10-03T01:00:00.000000Z', 4, 'a');");
            execute("INSERT INTO t2 values ('2021-10-03T01:00:00.000000Z', 4, 'b');");
            execute("INSERT INTO t2 values ('2021-10-05T04:00:00.000000Z', 5, 'a');");

            assertResultSetsMatch("t1", "t2");
        });
    }

    @Test
    public void testRightHandDuplicate() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", leftTableTimestampType.getTypeName());
            execute("INSERT INTO t1 values ('2022-10-05T08:15:00.000000Z', 0, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T08:15:00.000000Z', 1, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T08:15:00.000000Z', 2, 'a');");

            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", rightTableTimestampType.getTypeName());
            execute("INSERT INTO t2 values ('2022-10-05T08:15:00.000000Z', 0, 'a');");
            execute("INSERT INTO t2 values ('2022-10-05T08:15:00.000000Z', 1, 'a');");
            execute("INSERT INTO t2 values ('2022-10-05T08:15:00.000000Z', 2, 'a');");

            assertResultSetsMatch("t1", "t2");
        });
    }

    @Test
    public void testRightHandEmpty() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", leftTableTimestampType.getTypeName());
            execute("INSERT INTO t1 values ('2022-10-05T08:15:00.000000Z', 0, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T08:16:00.000000Z', 1, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T08:16:00.000000Z', 2, 'a');");

            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", rightTableTimestampType.getTypeName());
            execute("INSERT INTO t2 values ('2023-10-05T04:00:00.000000Z', 3, 'a');");

            assertResultSetsMatch("t1", "t2");
        });
    }

    @Test
    public void testRightHandPartitionBoundary() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", leftTableTimestampType.getTypeName());
            execute("INSERT INTO t1 values ('2022-10-05T00:00:00.000000Z', 0, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T00:00:00.000000Z', 0, 'b');");

            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", rightTableTimestampType.getTypeName());
            execute("INSERT INTO t2 values ('2022-10-04T23:59:59.999999Z', 1, 'a');");
            execute("INSERT INTO t2 values ('2022-10-04T23:59:59.999999Z', 1, 'b');");
            execute("INSERT INTO t2 values ('2022-10-05T00:00:00.000000Z', 2, 'a');");

            assertResultSetsMatch("t1", "t2");
        });
    }

    @Test
    public void testRightHandSame() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", leftTableTimestampType.getTypeName());
            execute("INSERT INTO t1 values ('2022-10-05T08:15:00.000000Z', 0, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T08:16:00.000000Z', 1, 'a');");
            execute("INSERT INTO t1 values ('2022-10-05T08:16:00.000000Z', 1, 'b');");
            execute("INSERT INTO t1 values ('2022-10-07T08:16:00.000000Z', 2, 'a');");

            executeWithRewriteTimestamp("CREATE TABLE t2 (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", rightTableTimestampType.getTypeName());
            execute("INSERT INTO t2 values ('2022-10-05T08:15:00.000000Z', 0, 'a');");
            execute("INSERT INTO t2 values ('2022-10-05T08:15:00.000000Z', 0, 'c');");
            execute("INSERT INTO t2 values ('2022-10-05T08:16:00.000000Z', 1, 'a');");
            execute("INSERT INTO t2 values ('2022-10-07T08:16:00.000000Z', 2, 'a');");

            assertResultSetsMatch("t1", "t2");
        });
    }

    @Test
    public void testSelfJoin() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE t (ts #TIMESTAMP, i INT, s SYMBOL) timestamp(ts) partition by day bypass wal", leftTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO t values
                        ('2022-10-05T00:00:00.000000Z', 0, 'a'),
                        ('2022-10-05T08:16:00.000000Z', 1, 'a'),
                        ('2022-10-05T08:16:00.000000Z', 3, 'a'),
                        ('2022-10-05T23:59:59.999999Z', 4, 'a'),
                        ('2022-10-05T23:59:59.999999Z', 4, 'b'),
                        ('2022-10-06T00:00:00.000000Z', 5, 'a'),
                        ('2022-10-06T00:01:00.000000Z', 6, 'a'),
                        ('2022-10-06T00:01:00.000000Z', 6, 'c'),
                        ('2022-10-06T00:02:00.000000Z', 7, 'a');
                    """);

            assertResultSetsMatch("t as t1", "t as t2");
            assertResultSetsMatch("(SELECT * FROM (SELECT dateadd('s', 1, ts) AS ts, i, s FROM t) TIMESTAMP(ts)) as t1", "t as t2");
            assertResultSetsMatch("(SELECT * FROM (SELECT dateadd('s', -1, ts) AS ts, i, s FROM t) TIMESTAMP(ts)) as t1", "t as t2");
        });
    }

    @Test
    public void testSelfJoinOnSymbolKey1() throws Exception {
        assertMemoryLeak(() -> {
            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE trades (pair SYMBOL, ts #TIMESTAMP, price INT) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());

            execute("""
                    INSERT INTO trades VALUES
                    ('BTC-USD', '2000-01-01T00:00:00.000000Z', 1),
                    ('BTC-USD', '2001-01-01T00:00:01.000000Z', 2),
                    ('BTC-USD', '2002-01-01T00:00:03.000000Z', 3),
                    ('ETH-USD', '2001-01-01T00:00:00.000000Z', 4),
                    ('ETH-USD', '2001-01-01T00:00:01.000000Z', 5),
                    ('ETH-USD', '2001-01-01T00:00:03.000000Z', 6)
                    """
            );

            // ASOF JOIN
            String query = "SELECT * FROM trades t1 ASOF JOIN trades t2 ON (pair)";
            String expected = String.format("""
                    pair\tts\tprice\tpair1\tts1\tprice1
                    BTC-USD\t2000-01-01T00:00:00.000000%1$s\t1\tBTC-USD\t2000-01-01T00:00:00.000000%1$s\t1
                    ETH-USD\t2001-01-01T00:00:00.000000%1$s\t4\tETH-USD\t2001-01-01T00:00:00.000000%1$s\t4
                    BTC-USD\t2001-01-01T00:00:01.000000%1$s\t2\tBTC-USD\t2001-01-01T00:00:01.000000%1$s\t2
                    ETH-USD\t2001-01-01T00:00:01.000000%1$s\t5\tETH-USD\t2001-01-01T00:00:01.000000%1$s\t5
                    ETH-USD\t2001-01-01T00:00:03.000000%1$s\t6\tETH-USD\t2001-01-01T00:00:03.000000%1$s\t6
                    BTC-USD\t2002-01-01T00:00:03.000000%1$s\t3\tBTC-USD\t2002-01-01T00:00:03.000000%1$s\t3
                    """, leftSuffix);
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // LT JOIN
            query = "SELECT * FROM trades t1 LT JOIN trades t2 ON (pair)";
            expected = String.format("""
                    pair\tts\tprice\tpair1\tts1\tprice1
                    BTC-USD\t2000-01-01T00:00:00.000000%1$s\t1\t\t\tnull
                    ETH-USD\t2001-01-01T00:00:00.000000%1$s\t4\t\t\tnull
                    BTC-USD\t2001-01-01T00:00:01.000000%1$s\t2\tBTC-USD\t2000-01-01T00:00:00.000000%1$s\t1
                    ETH-USD\t2001-01-01T00:00:01.000000%1$s\t5\tETH-USD\t2001-01-01T00:00:00.000000%1$s\t4
                    ETH-USD\t2001-01-01T00:00:03.000000%1$s\t6\tETH-USD\t2001-01-01T00:00:01.000000%1$s\t5
                    BTC-USD\t2002-01-01T00:00:03.000000%1$s\t3\tBTC-USD\t2001-01-01T00:00:01.000000%1$s\t2
                    """, leftSuffix);
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // SPLICE JOIN
            query = "SELECT * FROM trades t1 SPLICE JOIN trades t2 ON (pair)";
            expected = String.format("""
                    pair\tts\tprice\tpair1\tts1\tprice1
                    BTC-USD\t2000-01-01T00:00:00.000000%1$s\t1\tBTC-USD\t2000-01-01T00:00:00.000000%1$s\t1
                    ETH-USD\t2001-01-01T00:00:00.000000%1$s\t4\tETH-USD\t2001-01-01T00:00:00.000000%1$s\t4
                    BTC-USD\t2001-01-01T00:00:01.000000%1$s\t2\tBTC-USD\t2001-01-01T00:00:01.000000%1$s\t2
                    ETH-USD\t2001-01-01T00:00:01.000000%1$s\t5\tETH-USD\t2001-01-01T00:00:01.000000%1$s\t5
                    ETH-USD\t2001-01-01T00:00:03.000000%1$s\t6\tETH-USD\t2001-01-01T00:00:03.000000%1$s\t6
                    BTC-USD\t2002-01-01T00:00:03.000000%1$s\t3\tBTC-USD\t2002-01-01T00:00:03.000000%1$s\t3
                    """, leftSuffix);
            assertQuery(query)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testSelfJoinOnSymbolKey2() throws Exception {
        assertMemoryLeak(() -> {
            String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE trades (pair SYMBOL, ts #TIMESTAMP, price INT) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());

            execute("""
                    INSERT INTO trades VALUES
                    ('BTC-USD', '2000-01-01T00:00:00.000000Z', 1),
                    ('BTC-USD', '2001-01-01T00:00:01.000000Z', 2),
                    ('BTC-USD', '2002-01-01T00:00:03.000000Z', 3),
                    ('ETH-USD', '2001-01-01T00:00:00.000000Z', 4),
                    ('ETH-USD', '2001-01-01T00:00:01.000000Z', 5),
                    ('ETH-USD', '2001-01-01T00:00:03.000000Z', 6)
                    """
            );

            // ASOF JOIN
            String query = "SELECT * FROM (select pair p1, ts, price from trades) t1 " +
                    "ASOF JOIN (select ts, price, pair p2 from trades) t2 ON t1.p1 = t2.p2";
            String expected = String.format("""
                    p1\tts\tprice\tts1\tprice1\tp2
                    BTC-USD\t2000-01-01T00:00:00.000000%1$s\t1\t2000-01-01T00:00:00.000000%1$s\t1\tBTC-USD
                    ETH-USD\t2001-01-01T00:00:00.000000%1$s\t4\t2001-01-01T00:00:00.000000%1$s\t4\tETH-USD
                    BTC-USD\t2001-01-01T00:00:01.000000%1$s\t2\t2001-01-01T00:00:01.000000%1$s\t2\tBTC-USD
                    ETH-USD\t2001-01-01T00:00:01.000000%1$s\t5\t2001-01-01T00:00:01.000000%1$s\t5\tETH-USD
                    ETH-USD\t2001-01-01T00:00:03.000000%1$s\t6\t2001-01-01T00:00:03.000000%1$s\t6\tETH-USD
                    BTC-USD\t2002-01-01T00:00:03.000000%1$s\t3\t2002-01-01T00:00:03.000000%1$s\t3\tBTC-USD
                    """, leftSuffix);
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // LT JOIN
            query = "SELECT * FROM (select pair p1, ts, price from trades) t1 " +
                    "LT JOIN (select ts, price, pair p2 from trades) t2 ON t1.p1 = t2.p2";
            expected = String.format("""
                    p1\tts\tprice\tts1\tprice1\tp2
                    BTC-USD\t2000-01-01T00:00:00.000000%1$s\t1\t\tnull\t
                    ETH-USD\t2001-01-01T00:00:00.000000%1$s\t4\t\tnull\t
                    BTC-USD\t2001-01-01T00:00:01.000000%1$s\t2\t2000-01-01T00:00:00.000000%1$s\t1\tBTC-USD
                    ETH-USD\t2001-01-01T00:00:01.000000%1$s\t5\t2001-01-01T00:00:00.000000%1$s\t4\tETH-USD
                    ETH-USD\t2001-01-01T00:00:03.000000%1$s\t6\t2001-01-01T00:00:01.000000%1$s\t5\tETH-USD
                    BTC-USD\t2002-01-01T00:00:03.000000%1$s\t3\t2001-01-01T00:00:01.000000%1$s\t2\tBTC-USD
                    """, leftSuffix);
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // SPLICE JOIN
            query = "SELECT * FROM (select pair p1, ts, price from trades) t1 " +
                    "SPLICE JOIN (select ts, price, pair p2 from trades) t2 ON t1.p1 = t2.p2";
            expected = String.format("""
                    p1\tts\tprice\tts1\tprice1\tp2
                    BTC-USD\t2000-01-01T00:00:00.000000%1$s\t1\t2000-01-01T00:00:00.000000%1$s\t1\tBTC-USD
                    ETH-USD\t2001-01-01T00:00:00.000000%1$s\t4\t2001-01-01T00:00:00.000000%1$s\t4\tETH-USD
                    BTC-USD\t2001-01-01T00:00:01.000000%1$s\t2\t2001-01-01T00:00:01.000000%1$s\t2\tBTC-USD
                    ETH-USD\t2001-01-01T00:00:01.000000%1$s\t5\t2001-01-01T00:00:01.000000%1$s\t5\tETH-USD
                    ETH-USD\t2001-01-01T00:00:03.000000%1$s\t6\t2001-01-01T00:00:03.000000%1$s\t6\tETH-USD
                    BTC-USD\t2002-01-01T00:00:03.000000%1$s\t3\t2002-01-01T00:00:03.000000%1$s\t3\tBTC-USD
                    """, leftSuffix);
            assertQuery(query)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testSelfJoinOnSymbolKey3() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (pair SYMBOL, side SYMBOL, ts #TIMESTAMP, price INT) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO trades VALUES
                    ('BTC-USD', 'sell', '2000-01-01T00:00:00.000000Z', 1),
                    ('BTC-USD', 'buy', '2001-01-01T00:00:01.000000Z', 2),
                    ('BTC-USD', 'sell', '2002-01-01T00:00:03.000000Z', 3),
                    ('ETH-USD', 'sell', '2001-01-01T00:00:00.000000Z', 4),
                    ('ETH-USD', 'buy', '2001-01-01T00:00:01.000000Z', 5),
                    ('ETH-USD', 'sell', '2001-01-01T00:00:03.000000Z', 6)
                    """
            );

            // ASOF JOIN
            String query = "SELECT * FROM trades t1 ASOF JOIN trades t2 ON(pair, side)";
            String expected = replaceTimestampSuffix("""
                    pair\tside\tts\tprice\tpair1\tside1\tts1\tprice1
                    BTC-USD\tsell\t2000-01-01T00:00:00.000000Z\t1\tBTC-USD\tsell\t2000-01-01T00:00:00.000000Z\t1
                    ETH-USD\tsell\t2001-01-01T00:00:00.000000Z\t4\tETH-USD\tsell\t2001-01-01T00:00:00.000000Z\t4
                    BTC-USD\tbuy\t2001-01-01T00:00:01.000000Z\t2\tBTC-USD\tbuy\t2001-01-01T00:00:01.000000Z\t2
                    ETH-USD\tbuy\t2001-01-01T00:00:01.000000Z\t5\tETH-USD\tbuy\t2001-01-01T00:00:01.000000Z\t5
                    ETH-USD\tsell\t2001-01-01T00:00:03.000000Z\t6\tETH-USD\tsell\t2001-01-01T00:00:03.000000Z\t6
                    BTC-USD\tsell\t2002-01-01T00:00:03.000000Z\t3\tBTC-USD\tsell\t2002-01-01T00:00:03.000000Z\t3
                    """, leftTableTimestampType.getTypeName());
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // LT JOIN
            query = "SELECT * FROM trades t1 LT JOIN trades t2 ON(pair, side)";
            expected = replaceTimestampSuffix("""
                    pair\tside\tts\tprice\tpair1\tside1\tts1\tprice1
                    BTC-USD\tsell\t2000-01-01T00:00:00.000000Z\t1\t\t\t\tnull
                    ETH-USD\tsell\t2001-01-01T00:00:00.000000Z\t4\t\t\t\tnull
                    BTC-USD\tbuy\t2001-01-01T00:00:01.000000Z\t2\t\t\t\tnull
                    ETH-USD\tbuy\t2001-01-01T00:00:01.000000Z\t5\t\t\t\tnull
                    ETH-USD\tsell\t2001-01-01T00:00:03.000000Z\t6\tETH-USD\tsell\t2001-01-01T00:00:00.000000Z\t4
                    BTC-USD\tsell\t2002-01-01T00:00:03.000000Z\t3\tBTC-USD\tsell\t2000-01-01T00:00:00.000000Z\t1
                    """, leftTableTimestampType.getTypeName());
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // SPLICE JOIN
            query = "SELECT * FROM trades t1 SPLICE JOIN trades t2 ON(pair, side)";
            expected = replaceTimestampSuffix("""
                    pair\tside\tts\tprice\tpair1\tside1\tts1\tprice1
                    BTC-USD\tsell\t2000-01-01T00:00:00.000000Z\t1\tBTC-USD\tsell\t2000-01-01T00:00:00.000000Z\t1
                    ETH-USD\tsell\t2001-01-01T00:00:00.000000Z\t4\tETH-USD\tsell\t2001-01-01T00:00:00.000000Z\t4
                    BTC-USD\tbuy\t2001-01-01T00:00:01.000000Z\t2\tBTC-USD\tbuy\t2001-01-01T00:00:01.000000Z\t2
                    ETH-USD\tbuy\t2001-01-01T00:00:01.000000Z\t5\tETH-USD\tbuy\t2001-01-01T00:00:01.000000Z\t5
                    ETH-USD\tsell\t2001-01-01T00:00:03.000000Z\t6\tETH-USD\tsell\t2001-01-01T00:00:03.000000Z\t6
                    BTC-USD\tsell\t2002-01-01T00:00:03.000000Z\t3\tBTC-USD\tsell\t2002-01-01T00:00:03.000000Z\t3
                    """, leftTableTimestampType.getTypeName());
            assertQuery(query)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testSelfJoinOnSymbolKey4() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE x (sym1 SYMBOL, sym2 SYMBOL, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());

            execute("""
                    INSERT INTO x VALUES
                    ('1', '2', '2000-01-01T00:00:00.000000Z'),
                    ('3', '4', '2000-01-01T00:00:01.000000Z'),
                    ('1', '1', '2000-01-01T00:00:02.000000Z'),
                    ('2', '2', '2000-01-01T00:00:03.000000Z'),
                    ('4', '3', '2000-01-01T00:00:04.000000Z')
                    """
            );

            // ASOF JOIN
            String query = "SELECT * FROM (select sym1 s, ts from x) x1 " +
                    "ASOF JOIN (select sym2 s, ts from x) x2 ON(s)";
            String expected = replaceTimestampSuffix("""
                    s\tts\ts1\tts1
                    1\t2000-01-01T00:00:00.000000Z\t\t
                    3\t2000-01-01T00:00:01.000000Z\t\t
                    1\t2000-01-01T00:00:02.000000Z\t1\t2000-01-01T00:00:02.000000Z
                    2\t2000-01-01T00:00:03.000000Z\t2\t2000-01-01T00:00:03.000000Z
                    4\t2000-01-01T00:00:04.000000Z\t4\t2000-01-01T00:00:01.000000Z
                    """, leftTableTimestampType.getTypeName());
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // LT JOIN
            query = "SELECT * FROM (select sym1 s, ts from x) x1 " +
                    "LT JOIN (select sym2 s, ts from x) x2 ON(s)";
            expected = replaceTimestampSuffix("""
                    s\tts\ts1\tts1
                    1\t2000-01-01T00:00:00.000000Z\t\t
                    3\t2000-01-01T00:00:01.000000Z\t\t
                    1\t2000-01-01T00:00:02.000000Z\t\t
                    2\t2000-01-01T00:00:03.000000Z\t2\t2000-01-01T00:00:00.000000Z
                    4\t2000-01-01T00:00:04.000000Z\t4\t2000-01-01T00:00:01.000000Z
                    """, leftTableTimestampType.getTypeName());
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // SPLICE JOIN
            query = "SELECT * FROM (select sym1 s, ts from x) x1 " +
                    "SPLICE JOIN (select sym2 s, ts from x) x2 ON(s)";
            expected = replaceTimestampSuffix("""
                    s\tts\ts1\tts1
                    \t\t2\t2000-01-01T00:00:00.000000Z
                    1\t2000-01-01T00:00:00.000000Z\t\t
                    \t\t4\t2000-01-01T00:00:01.000000Z
                    3\t2000-01-01T00:00:01.000000Z\t\t
                    1\t2000-01-01T00:00:02.000000Z\t1\t2000-01-01T00:00:02.000000Z
                    2\t2000-01-01T00:00:03.000000Z\t2\t2000-01-01T00:00:03.000000Z
                    3\t2000-01-01T00:00:01.000000Z\t3\t2000-01-01T00:00:04.000000Z
                    4\t2000-01-01T00:00:04.000000Z\t4\t2000-01-01T00:00:01.000000Z
                    """, leftTableTimestampType.getTypeName());
            assertQuery(query)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testSelfJoinOnSymbolKey5() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (pair SYMBOL, ts #TIMESTAMP, price INT) TIMESTAMP(ts) PARTITION BY DAY", leftTableTimestampType.getTypeName());

            execute("""
                    INSERT INTO trades VALUES
                    ('BTC-USD', '2000-01-01T00:00:00.000000Z', 1),
                    ('BTC-USD', '2001-01-01T00:00:01.000000Z', 2),
                    ('BTC-USD', '2002-01-01T00:00:03.000000Z', 3),
                    ('ETH-USD', '2001-01-01T00:00:00.000000Z', 4),
                    ('ETH-USD', '2001-01-01T00:00:01.000000Z', 5),
                    ('ETH-USD', '2001-01-01T00:00:03.000000Z', 6)
                    """
            );

            // ASOF JOIN
            String query = "SELECT * FROM (select * from trades where pair = 'BTC-USD') t1 " +
                    "ASOF JOIN (select * from trades where pair = 'BTC-USD') t2 ON(pair)";
            String expected = replaceTimestampSuffix("""
                    pair\tts\tprice\tpair1\tts1\tprice1
                    BTC-USD\t2000-01-01T00:00:00.000000Z\t1\tBTC-USD\t2000-01-01T00:00:00.000000Z\t1
                    BTC-USD\t2001-01-01T00:00:01.000000Z\t2\tBTC-USD\t2001-01-01T00:00:01.000000Z\t2
                    BTC-USD\t2002-01-01T00:00:03.000000Z\t3\tBTC-USD\t2002-01-01T00:00:03.000000Z\t3
                    """, leftTableTimestampType.getTypeName());
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expected);

            // LT JOIN
            query = "SELECT * FROM (select * from trades where pair = 'BTC-USD') t1 " +
                    "LT JOIN (select * from trades where pair = 'BTC-USD') t2 ON(pair)";
            expected = replaceTimestampSuffix("""
                    pair\tts\tprice\tpair1\tts1\tprice1
                    BTC-USD\t2000-01-01T00:00:00.000000Z\t1\t\t\tnull
                    BTC-USD\t2001-01-01T00:00:01.000000Z\t2\tBTC-USD\t2000-01-01T00:00:00.000000Z\t1
                    BTC-USD\t2002-01-01T00:00:03.000000Z\t3\tBTC-USD\t2001-01-01T00:00:01.000000Z\t2
                    """, leftTableTimestampType.getTypeName());
            assertQuery(query)
                    .timestamp("ts")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expected);

            // SPLICE JOIN
            query = "SELECT * FROM (select * from trades where pair = 'BTC-USD') t1 " +
                    "SPLICE JOIN (select * from trades where pair = 'BTC-USD') t2 ON(pair)";
            expected = replaceTimestampSuffix("""
                    pair\tts\tprice\tpair1\tts1\tprice1
                    BTC-USD\t2000-01-01T00:00:00.000000Z\t1\tBTC-USD\t2000-01-01T00:00:00.000000Z\t1
                    BTC-USD\t2001-01-01T00:00:01.000000Z\t2\tBTC-USD\t2001-01-01T00:00:01.000000Z\t2
                    BTC-USD\t2002-01-01T00:00:03.000000Z\t3\tBTC-USD\t2002-01-01T00:00:03.000000Z\t3
                    """, leftTableTimestampType.getTypeName());
            assertQuery(query)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testSelfJoinOnSymbolKeyOfAliasedColumn() throws Exception {
        assertMemoryLeak(() -> {
            createSelfJoinSymbolTables();
            assertQuery("""
                    SELECT t1.s, t1.ts, w.sa, w.ts ts1, w.v
                    FROM t t1
                    ASOF JOIN (
                        SELECT t.s sa, t.ts, sum(p.v) v
                        FROM t WINDOW JOIN p ON (t.s = p.s) RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING
                    ) w ON t1.s = w.sa
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Async Window Fast Join")
                    .withBatchPlanContaining("Asof Join Sweep", "Window Join")
                    .returns("""
                            s\tts\tsa\tts1\tv
                            a\t2024-01-01T00:00:00.000000Z\ta\t2024-01-01T00:00:00.000000Z\t1.0
                            b\t2024-01-01T00:00:01.000000Z\tb\t2024-01-01T00:00:01.000000Z\t2.0
                            """);
        });
    }

    @Test
    public void testSelfJoinOnSymbolKeyOfFilteredSlave() throws Exception {
        // The join steals the filter of its slave, and reads the slave's own table through any selection over it.
        assertMemoryLeak(() -> {
            final String ddl = " (v INT, k SYMBOL, other SYMBOL, t2 TIMESTAMP, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY";
            executeWithRewriteTimestamp("CREATE TABLE m" + ddl, leftTableTimestampType.getTypeName());
            executeWithRewriteTimestamp("CREATE TABLE m_copy" + ddl, leftTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO m VALUES
                        (1, 'a', 'b', '2024-01-01', '2024-01-01T00'),
                        (2, 'b', 'a', '2024-01-05', '2024-01-01T01'),
                        (3, null, 'a', '2024-01-05', '2024-01-01T02'),
                        (4, 'a', null, '2024-01-05', '2024-01-01T03'),
                        (5, 'c', 'a', '2024-01-01', '2024-01-01T04'),
                        (6, null, null, '2024-01-01', '2024-01-02T05'),
                        (7, 'b', 'c', '2024-01-05', '2024-01-02T06'),
                        (8, 'a', 'a', '2024-01-01', '2024-01-02T07')
                    """);
            execute("INSERT INTO m_copy SELECT * FROM m");
            assertQuery("SELECT m.v, s.v v2 FROM m ASOF JOIN (SELECT * FROM m WHERE t2 > '2024-01-03') s ON (k)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            v\tv2
                            1\tnull
                            2\t2
                            3\t3
                            4\t4
                            5\tnull
                            6\t3
                            7\t7
                            8\t4
                            """);
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-03");
            final String[][] slaves = {
                    {"#T", "k"},
                    {"#T", "other"},
                    {"(SELECT * FROM #T)", "k"},
                    {"(SELECT * FROM #T WHERE v > 2)", "k"},
                    {"(SELECT * FROM #T WHERE k != 'b')", "k"},
                    {"(SELECT * FROM #T WHERE t2 > '2024-01-03')", "k"},
                    {"(SELECT * FROM #T WHERE t2 > $1)", "k"},
                    {"(SELECT * FROM #T WHERE t2 > '2024-01-03')", "other"},
                    {"(SELECT v, ts, k FROM #T WHERE t2 > '2024-01-03')", "k"},
                    {"(SELECT v, k AS kk, ts FROM #T WHERE t2 > '2024-01-03')", "kk"},
                    {"(SELECT v, other AS k, k AS other, ts FROM #T WHERE t2 > '2024-01-03')", "k"},
                    {"(SELECT v, other AS k, k AS other, ts FROM #T WHERE t2 > '2024-01-03')", "other"},
            };
            final String[] joins = {
                    " m ASOF JOIN ", " m LT JOIN ", " m SPLICE JOIN "
            };
            final String[] hints = {"", "/*+ asof_linear(m s) */ ", "/*+ asof_index(m s) */ ", "/*+ asof_memoized(m s) */ ", "/*+ asof_dense(m s) */ "};
            for (String join : joins) {
                for (String hint : join.contains("ASOF") ? hints : new String[]{""}) {
                    for (String[] slave : slaves) {
                        final String sql = "SELECT " + hint + "m.v, m.k, s.v v2 FROM m" + join + slave[0] + " s ON m.k = s." + slave[1];
                        assertSqlCursors(sql.replace("#T", "m_copy"), sql.replace("#T", "m"));
                    }
                }
            }
        });
    }

    @Test
    public void testSelfJoinOnSymbolKeyOfOneColumn() throws Exception {
        assertMemoryLeak(() -> {
            createSelfJoinSymbolTables();
            assertQuery("""
                    SELECT t1.s, t1.ts, w.s s1, w.ts ts1, w.v
                    FROM t t1
                    ASOF JOIN (
                        SELECT t.s, t.ts, sum(p.v) v
                        FROM t WINDOW JOIN p ON (t.s = p.s) RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING
                    ) w ON t1.s = w.s
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Async Window Fast Join")
                    .withBatchPlanContaining("Asof Join Sweep", "Window Join")
                    .returns("""
                            s\tts\ts1\tts1\tv
                            a\t2024-01-01T00:00:00.000000Z\ta\t2024-01-01T00:00:00.000000Z\t1.0
                            b\t2024-01-01T00:00:01.000000Z\tb\t2024-01-01T00:00:01.000000Z\t2.0
                            """);
        });
    }

    @Test
    public void testSelfJoinOnSymbolKeysOfOneNameAndTwoColumns() throws Exception {
        assertMemoryLeak(() -> {
            createSelfJoinSymbolTables();
            assertQuery("""
                    SELECT t1.s, t1.ts, w.s s1, w.ts ts1, w.v
                    FROM t t1
                    ASOF JOIN (
                        SELECT t.s2 s, t.ts, sum(p.v) v
                        FROM t WINDOW JOIN p ON (t.s = p.s) RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING
                    ) w ON t1.s = w.s
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Async Window Fast Join")
                    .withBatchPlanContaining("Asof Join Sweep", "Window Join")
                    .returns("""
                            s\tts\ts1\tts1\tv
                            a\t2024-01-01T00:00:00.000000Z\t\t\tnull
                            b\t2024-01-01T00:00:01.000000Z\tb\t2024-01-01T00:00:00.000000Z\t1.0
                            """);
        });
    }

    @Test
    public void testSelfJoinWithTimeOffsetGetsOptimizedOnHint() throws Exception {
        String tsSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("""
                    CREATE TABLE t (
                        ts #TIMESTAMP,
                        i INT,
                        s SYMBOL INDEX
                    ) timestamp(ts) partition by day bypass wal""", leftTableTimestampType.getTypeName());
            execute("""
                    INSERT INTO t values
                        ('2022-10-05T00:00:00.000000Z', 0, 'a'),
                        ('2022-10-05T08:16:00.000000Z', 1, 'a'),
                        ('2022-10-05T08:16:00.000000Z', 3, 'a'),
                        ('2022-10-05T23:59:59.999999Z', 4, 'a'),
                        ('2022-10-05T23:59:59.999999Z', 4, 'b'),
                        ('2022-10-06T00:00:00.000000Z', 5, 'a'),
                        ('2022-10-06T00:01:00.000000Z', 6, 'a'),
                        ('2022-10-06T00:01:00.000000Z', 6, 'c'),
                        ('2022-10-06T00:02:00.000000Z', 7, 'a');
                    """);

            String queryBody1 = "* from t as t1 asof join t as t2 on s;";
            String expected1 = String.format("""
                    ts	i	s	ts1	i1	s1
                    2022-10-05T00:00:00.000000%1$s	0	a	2022-10-05T00:00:00.000000%1$s	0	a
                    2022-10-05T08:16:00.000000%1$s	1	a	2022-10-05T08:16:00.000000%1$s	3	a
                    2022-10-05T08:16:00.000000%1$s	3	a	2022-10-05T08:16:00.000000%1$s	3	a
                    2022-10-05T23:59:59.999999%1$s	4	a	2022-10-05T23:59:59.999999%1$s	4	a
                    2022-10-05T23:59:59.999999%1$s	4	b	2022-10-05T23:59:59.999999%1$s	4	b
                    2022-10-06T00:00:00.000000%1$s	5	a	2022-10-06T00:00:00.000000%1$s	5	a
                    2022-10-06T00:01:00.000000%1$s	6	a	2022-10-06T00:01:00.000000%1$s	6	a
                    2022-10-06T00:01:00.000000%1$s	6	c	2022-10-06T00:01:00.000000%1$s	6	c
                    2022-10-06T00:02:00.000000%1$s	7	a	2022-10-06T00:02:00.000000%1$s	7	a
                    """, tsSuffix);
            assertAlgoAndResult(queryBody1, "", "Fast", expected1);
            assertAlgoAndResult(queryBody1, "asof_index(t1 t2)", "Fast", expected1);
            assertAlgoAndResult(queryBody1, "asof_memoized(t1 t2)", "Fast", expected1);


            String queryBody2 = "* from (SELECT * FROM (SELECT dateadd('s', 1, ts) AS ts, i, s FROM t) TIMESTAMP(ts)) as t1 asof join t as t2 on s;";
            String expected2 = String.format("""
                    ts	i	s	ts1	i1	s1
                    2022-10-05T00:00:01.000000%1$s	0	a	2022-10-05T00:00:00.000000%1$s	0	a
                    2022-10-05T08:16:01.000000%1$s	1	a	2022-10-05T08:16:00.000000%1$s	3	a
                    2022-10-05T08:16:01.000000%1$s	3	a	2022-10-05T08:16:00.000000%1$s	3	a
                    2022-10-06T00:00:00.999999%1$s	4	a	2022-10-06T00:00:00.000000%1$s	5	a
                    2022-10-06T00:00:00.999999%1$s	4	b	2022-10-05T23:59:59.999999%1$s	4	b
                    2022-10-06T00:00:01.000000%1$s	5	a	2022-10-06T00:00:00.000000%1$s	5	a
                    2022-10-06T00:01:01.000000%1$s	6	a	2022-10-06T00:01:00.000000%1$s	6	a
                    2022-10-06T00:01:01.000000%1$s	6	c	2022-10-06T00:01:00.000000%1$s	6	c
                    2022-10-06T00:02:01.000000%1$s	7	a	2022-10-06T00:02:00.000000%1$s	7	a
                    """, tsSuffix);
            assertAlgoAndResult(queryBody2, "", "Fast", expected2);
            assertAlgoAndResult(queryBody2, "asof_index(t1 t2)", "Index", expected2);
            assertAlgoAndResult(queryBody2, "asof_memoized(t1 t2)", "Memoized", expected2);
        });
    }

    @Test
    public void testSingleSymbolAsOfWithDynamicSlaveSymbol() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            create table dyn_master as (
                            select
                                rnd_symbol('A', 'B', 'C') as sym,
                                rnd_double() as val,
                                generate_series as timestamp
                            from generate_series('2025-01-01'::#TIMESTAMP, '2025-01-01T00:30', '300000000u')
                            ) timestamp(timestamp) partition by day
                            """,
                    leftTableTimestampType.getTypeName()
            );

            executeWithRewriteTimestamp(
                    """
                            create table dyn_slave_src as (
                            select
                                cast(sym as string) as sym_str,
                                cast(timestamp as #TIMESTAMP) as ts
                            from dyn_master
                            ) timestamp(ts) partition by day
                            """,
                    rightTableTimestampType.getTypeName()
            );

            final String sql = """
                    SELECT /*+ ASOF_LINEAR(m s) */m.sym, ts
                    FROM dyn_master m
                    ASOF JOIN (
                        SELECT cast(sym_str as symbol) AS sym, ts
                        FROM dyn_slave_src
                    ) s ON m.sym = s.sym
                    """;

            assertQuery(sql)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .withPlan("""
                            SelectedRecord
                                AsOf Join Light
                                  condition: s.sym=m.sym
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: dyn_master
                                    VirtualRecord
                                      functions: [sym_str::symbol,ts]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: dyn_slave_src
                            """)
                    .withBatchPlanContaining("Asof Join Sweep", "condition: m.sym = s.sym", "sym_str::SYMBOL AS sym")
                    .returns(replaceTimestampSuffix1("""
                                    sym	ts
                                    A	2025-01-01T00:00:00.000000Z
                                    C	2025-01-01T00:05:00.000000Z
                                    C	2025-01-01T00:10:00.000000Z
                                    B	2025-01-01T00:15:00.000000Z
                                    B	2025-01-01T00:20:00.000000Z
                                    A	2025-01-01T00:25:00.000000Z
                                    A	2025-01-01T00:30:00.000000Z
                                    """,
                            rightTableTimestampType.getTypeName()
                    ));
        });
    }

    @Test
    public void testWithIntrisifiedTimestampFilter() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE trades (pair SYMBOL, ts #TIMESTAMP, price INT) TIMESTAMP(ts) PARTITION BY YEAR", leftTableTimestampType.getTypeName());

            execute(
                    "INSERT INTO trades VALUES " +
                            "('BTC-USD', '2000-01-01T00:00:00.000000Z', 1)," +
                            "('BTC-USD', '2000-02-01T00:00:00.000000Z', 2)," +
                            "('BTC-USD', '2000-03-01T00:00:00.000000Z', 3)," +
                            "('BTC-USD', '2000-04-01T00:00:00.000000Z', 4)," +
                            "('BTC-USD', '2000-05-01T00:00:00.000000Z', 5)," +
                            "('BTC-USD', '2000-06-01T00:00:00.000000Z', 6)"
            );

            assertQuery("""
                    select * from trades
                    asof join (
                      select * from trades
                      where ts in '2000-03'
                    ) t;""")
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            pair\tts\tprice\tpair1\tts1\tprice1
                            BTC-USD\t2000-01-01T00:00:00.000000Z\t1\t\t\tnull
                            BTC-USD\t2000-02-01T00:00:00.000000Z\t2\t\t\tnull
                            BTC-USD\t2000-03-01T00:00:00.000000Z\t3\tBTC-USD\t2000-03-01T00:00:00.000000Z\t3
                            BTC-USD\t2000-04-01T00:00:00.000000Z\t4\tBTC-USD\t2000-03-01T00:00:00.000000Z\t3
                            BTC-USD\t2000-05-01T00:00:00.000000Z\t5\tBTC-USD\t2000-03-01T00:00:00.000000Z\t3
                            BTC-USD\t2000-06-01T00:00:00.000000Z\t6\tBTC-USD\t2000-03-01T00:00:00.000000Z\t3
                            """, leftTableTimestampType.getTypeName()));
        });
    }

    // Picks from a small domain with NULLs, so equal values, different values and NULL = NULL all occur.
    private static String sharedKeyValue(String type) {
        final String value = switch (type) {
            case "SYMBOL" -> "rnd_str('A', 'B', '\u00e9')";
            case "INT" -> "rnd_int(1, 3, 0)";
            case "LONG" -> "rnd_long(1, 3, 0)";
            case "DOUBLE" -> "CASE WHEN rnd_boolean() THEN 1.5 WHEN rnd_boolean() THEN 0.0 ELSE -0.0 END";
            case "STRING", "VARCHAR" -> "rnd_str('A', 'B', '\u00e9', '')";
            default -> throw new IllegalArgumentException("unsupported key type: " + type);
        };
        return "(CASE WHEN rnd_int(0, 3, 0) = 0 THEN NULL ELSE " + value + " END)::" + type;
    }

    // Prints the query with its rows sorted, because a RIGHT JOIN does not define the order of its rows.
    private static String sortedRows(String sql) throws SqlException {
        printSql(sql);
        final String[] lines = sink.toString().split("\n");
        if (lines.length < 3) {
            return sink.toString();
        }
        final String[] rows = Arrays.copyOfRange(lines, 1, lines.length);
        Arrays.sort(rows);
        return lines[0] + '\n' + String.join("\n", rows) + '\n';
    }

    // A SPLICE JOIN of t with p or pn of createMixedTimestampKeyTables() returns the rows of the right
    // side, which all precede the rows of t, and then the ASOF rows of t.
    private static String spliceRows(String right, String asOfRows) {
        final String rightRows = "p".equals(right)
                ? """
                null\t10\t1970-01-01T00:00:00.000000Z
                null\t11\t
                null\t12\t1970-01-01T00:00:00.000001Z
                null\t13\t9999-12-31T23:59:59.999999Z
                """
                : """
                null\t20\t1970-01-01T00:00:00.000000000Z
                null\t21\t
                null\t22\t1970-01-01T00:00:00.000001000Z
                null\t23\t1970-01-01T00:00:00.000001500Z
                """;
        final int header = asOfRows.indexOf('\n') + 1;
        return asOfRows.substring(0, header) + rightRows + asOfRows.substring(header);
    }

    private static String symbolCaseVariant(String base, int mask) {
        final char[] chars = base.toCharArray();
        for (int i = 0; i < chars.length; i++) {
            if (((mask >>> i) & 1) != 0) {
                chars[i] = Character.toUpperCase(chars[i]);
            }
        }
        return new String(chars);
    }

    private void assertWideJoinMatches(
            String sql,
            int expectedColCount,
            int expectedRows,
            int expectedMatched,
            String... expectedPlanFragments
    ) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .withBatchPlanContaining(sql.contains("LT JOIN") ? "Lt Join" : "Asof Join")
                .assertsPlanContaining(expectedPlanFragments);
        try (
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            Assert.assertEquals(expectedColCount, factory.getMetadata().getColumnCount());
            final Record record = cursor.getRecord();
            for (int pass = 0; pass < 2; pass++) {
                cursor.toTop();
                int rows = 0;
                int matched = 0;
                while (cursor.hasNext()) {
                    rows++;
                    if (record.getTimestamp(0) != Numbers.LONG_NULL) {
                        matched++;
                    }
                }
                Assert.assertEquals("pass=" + pass, expectedRows, rows);
                Assert.assertEquals("pass=" + pass, expectedMatched, matched);
            }
        }
    }

    private void assertAlgoAndResult(String queryBody, String hint, String expectedAlgo, String expectedResult) throws Exception {
        assertAlgoAndResult(queryBody, hint, expectedAlgo, expectedResult, false);
    }

    private void assertAlgoAndResult(String queryBody, String hint, String expectedAlgo, String expectedResult, boolean expectSymbolKeyJoin) throws Exception {
        String hintedQuery;
        if (!hint.isEmpty()) {
            hintedQuery = "SELECT /*+ " + hint + "*/ " + queryBody;
        } else {
            hintedQuery = "SELECT " + queryBody;
        }
        assertQuery(hintedQuery)
                .noLeakCheck()
                .noRandomAccess()
                .inferTimestamp()
                .sizeMayVary()
                .withPlanContaining(
                        "AsOf Join " + expectedAlgo,
                        hint.contains("asof_driveby_cache(t q)") ? "driveByCache: true" : null,
                        expectSymbolKeyJoin ? "symbolKeyJoin: true" : null
                )
                .withBatchPlanContaining("Asof Join")
                .returns(expectedResult);
    }

    private void assertAsOfJoinSymbolAndDecimalKey(String tableSuffix, String decimalType, String id1, String id2) throws Exception {
        final String masterTableName = "master_" + tableSuffix;
        final String slaveTableName = "slave_" + tableSuffix;
        executeWithRewriteTimestamp(
                """
                        CREATE TABLE %s (
                            sym SYMBOL,
                            id %s,
                            val DOUBLE,
                            ts #TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY""".formatted(masterTableName, decimalType),
                leftTableTimestampType.getTypeName()
        );

        executeWithRewriteTimestamp(
                """
                        CREATE TABLE %s (
                            sym SYMBOL,
                            id %s,
                            price DOUBLE,
                            ts #TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY""".formatted(slaveTableName, decimalType),
                rightTableTimestampType.getTypeName()
        );

        execute("""
                INSERT INTO %s VALUES
                    ('A', %s::%s, 1.0, '2024-01-01T10:00:00.000000Z'),
                    ('A', %s::%s, 2.0, '2024-01-01T10:01:00.000000Z'),
                    ('B', %s::%s, 3.0, '2024-01-01T10:02:00.000000Z'),
                    ('N', cast(null as %s), 4.0, '2024-01-01T10:03:00.000000Z'),
                    (null, %s::%s, 5.0, '2024-01-01T10:04:00.000000Z')
                """.formatted(masterTableName, id1, decimalType, id2, decimalType, id1, decimalType, decimalType, id1, decimalType));

        execute("""
                INSERT INTO %s VALUES
                    ('A', %s::%s, 10.0, '2024-01-01T09:00:00.000000Z'),
                    ('A', %s::%s, 20.0, '2024-01-01T09:30:00.000000Z'),
                    ('B', %s::%s, 30.0, '2024-01-01T09:45:00.000000Z'),
                    ('N', cast(null as %s), 40.0, '2024-01-01T09:40:00.000000Z'),
                    (null, %s::%s, 50.0, '2024-01-01T09:50:00.000000Z')
                """.formatted(slaveTableName, id1, decimalType, id2, decimalType, id2, decimalType, decimalType, id1, decimalType));

        String expected = """
                val\tprice
                1.0\t10.0
                2.0\t20.0
                3.0\tnull
                4.0\t40.0
                5.0\t50.0
                """;

        String queryBody = "m.val, s.price FROM " + masterTableName + " m ASOF JOIN " + slaveTableName + " s ON (m.sym = s.sym AND m.id = s.id)";
        assertAlgoAndResult(queryBody, "", "Fast", expected, true);
        assertAlgoAndResult(queryBody, "asof_dense(m s)", "Dense", expected, true);
        assertAlgoAndResult(queryBody, "asof_linear(m s)", "Light", expected, true);
    }

    /**
     * The join converts orders.sym = quotes.sym (SYMBOL = SYMBOL) to int symbol keys and compares
     * orders.venue = quotes.venue (venueType = SYMBOL) as strings. The projection puts orders.sym at
     * master column 1 and quotes.venue at slave column 1. SqlCodeGenerator keeps one
     * writeSymbolAsString BitSet for both sides, so clearing the bit of the converted master column
     * also makes the slave sink write quotes.venue as an int symbol key instead of a string.
     */
    private void assertAsOfJoinSymbolAndStringKeyIndexCollision(String venueType, String quotes, String hint, String expectedAlgo) throws Exception {
        createOrdersAndQuotes(venueType);
        assertAlgoAndResult(
                "o.ts, o.sym, q.price FROM orders o ASOF JOIN " + quotes + " q ON o.sym = q.sym AND o.venue = q.venue",
                hint,
                expectedAlgo,
                replaceTimestampSuffix("""
                        ts\tsym\tprice
                        2024-01-01T00:00:01.000000Z\tAAPL\t11.0
                        2024-01-01T00:00:02.000000Z\tMSFT\t20.0
                        2024-01-01T00:00:03.000000Z\tIBM\tnull
                        """, leftTableTimestampType.getTypeName()),
                true
        );
    }

    private void assertLtJoinSymbolAndStringKeyIndexCollision(String venueType) throws Exception {
        createOrdersAndQuotes(venueType);
        assertQuery("SELECT o.ts, o.sym, q.price FROM orders o LT JOIN quotes q ON o.sym = q.sym AND o.venue = q.venue")
                .noLeakCheck()
                .noRandomAccess()
                .inferTimestamp()
                .sizeMayVary()
                .withPlanContaining("Lt Join Light", "symbolKeyJoin: true")
                .withBatchPlanContaining("Lt Join Frame Lookup", "condition: o.sym = q.sym AND o.venue = q.venue")
                .returns(replaceTimestampSuffix("""
                        ts\tsym\tprice
                        2024-01-01T00:00:01.000000Z\tAAPL\t10.0
                        2024-01-01T00:00:02.000000Z\tMSFT\t20.0
                        2024-01-01T00:00:03.000000Z\tIBM\tnull
                        """, leftTableTimestampType.getTypeName()));
    }

    private void assertMixedTimestampKeyJoin(String query, String expected, CharSequence... planFragments) throws Exception {
        assertQuery(query)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining(planFragments)
                .withBatchPlanContaining(query.contains("LT JOIN") ? "Lt Join" : "Asof Join")
                .returns(expected);
    }

    // Runs t ASOF JOIN right and t LT JOIN right on each algorithm that compares the keys with record
    // copiers: the ASOF Fast, Dense and Light algorithms, ASOF with TOLERANCE and the joins over a
    // filtered right side, and the full-fat joins, forced and over a UNION ALL, which read right.a back
    // from the join map.
    private void assertMixedTimestampKeyJoins(String right, String on, String expected, boolean hasSharedKey) throws Exception {
        final String columns = "t.id, " + right + ".pid, " + right + ".a FROM t ";
        final String filtered = "(SELECT * FROM " + right + " WHERE pid > 0) " + right;
        final String union = "((SELECT * FROM " + right + " UNION ALL SELECT * FROM " + right + " WHERE 1 = 0) TIMESTAMP(ts)) " + right;
        final String fast = hasSharedKey ? "keyCheck: __timestamp_key_eq(" : "AsOf Join Fast";
        assertMixedTimestampKeyJoin("SELECT " + columns + "ASOF JOIN " + right + " ON " + on, expected, "AsOf Join Fast", fast);
        assertMixedTimestampKeyJoin("SELECT /*+ asof_dense(t " + right + ") */ " + columns + "ASOF JOIN " + right + " ON " + on, expected, "AsOf Join Dense");
        assertMixedTimestampKeyJoin("SELECT /*+ asof_linear(t " + right + ") */ " + columns + "ASOF JOIN " + right + " ON " + on, expected, "AsOf Join Light");
        assertMixedTimestampKeyJoin("SELECT " + columns + "ASOF JOIN " + right + " ON " + on + " TOLERANCE 1h", expected, "AsOf Join Fast", fast);
        assertMixedTimestampKeyJoin("SELECT " + columns + "ASOF JOIN " + filtered + " ON " + on, expected, "Filtered AsOf Join Fast", fast);
        assertMixedTimestampKeyJoin("SELECT " + columns + "LT JOIN " + right + " ON " + on, expected, "Lt Join Light");
        assertMixedTimestampKeyJoin("SELECT " + columns + "LT JOIN " + filtered + " ON " + on, expected, "Lt Join Light");
        for (String join : new String[]{"ASOF", "LT"}) {
            assertQuery("SELECT " + columns + join + " JOIN " + right + " ON " + on)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .fullFatJoins()
                    .returns(expected);
            assertMixedTimestampKeyJoin("SELECT " + columns + join + " JOIN " + union + " ON " + on, expected, "Union All");
        }
    }

    // The plan filters rows on the equality that the regular expression finds once, or never, and keyCheckCount
    // joins check it for each master row instead.
    private void assertRepeatedKeyPlan(String query, String equality, boolean isFiltered, int keyCheckCount) throws SqlException {
        printSql("EXPLAIN " + query);
        final String plan = sink.toString();
        if (isBatchEngine()) {
            // The batch planner formats operators with spaces around '=' and ',' and keeps
            // unpushed repeated keys in the join's condition rather than printing a legacy keyCheck line.
            final String batchEquality = equality.replace("=", " = ").replace(",", ", ");
            final Pattern pattern = Pattern.compile(batchEquality);
            int filters = 0;
            for (String line : plan.split("\n")) {
                if (pattern.matcher(line).find()) {
                    filters++;
                }
            }
            Assert.assertEquals(query + '\n' + plan, isFiltered ? 1 : 0, filters);
            return;
        }
        final Pattern pattern = Pattern.compile(equality);
        int filters = 0;
        int keyChecks = 0;
        for (String line : plan.split("\n")) {
            if (pattern.matcher(line).find()) {
                if (line.contains("keyCheck: ")) {
                    keyChecks++;
                } else {
                    filters++;
                }
            } else {
                Assert.assertFalse(plan, line.contains("keyCheck: "));
            }
        }
        Assert.assertEquals(query + '\n' + plan, isFiltered ? 1 : 0, filters);
        Assert.assertEquals(query + '\n' + plan, keyCheckCount, keyChecks);
    }

    private void assertResultSetsMatch(String leftTable, String rightTable) throws Exception {
        final StringSink expectedSink = new StringSink();
        // equivalent of the below query, but uses slow factory
        printSql("select * from " + leftTable + " asof join (" + rightTable + " where i >= 0) on s", expectedSink);

        final StringSink actualSink = new StringSink();
        printSql("select * from " + leftTable + " asof join " + rightTable + " on s", actualSink);

        TestUtils.assertEquals(expectedSink, actualSink);
    }

    private void assertAsOfAndLtSymbolKeyJoinVariants(
            String onClause,
            String expectedAsOf,
            String expectedFilteredAsOf,
            String expectedLt,
            boolean hasKeyCheck,
            boolean isSlaveFiltered
    ) throws Exception {
        final String[] fastPlan = hasKeyCheck
                ? new String[]{"AsOf Join Fast", "symbolKeyJoin: true", "keyCheck: "}
                : new String[]{"AsOf Join Fast", "symbolKeyJoin: true"};
        final String[] filteredFastPlan = hasKeyCheck
                ? new String[]{"Filtered AsOf Join Fast", "symbolKeyJoin: true", "keyCheck: "}
                : new String[]{"Filtered AsOf Join Fast", "symbolKeyJoin: true"};

        assertQuery("SELECT m.id mid, s.id sid FROM m ASOF JOIN s ON " + onClause)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining(fastPlan)
                .withBatchPlanContaining("Asof Join Frame Lookup")
                .returns(expectedAsOf);
        assertQuery("SELECT m.id mid, s.id sid FROM m ASOF JOIN (SELECT * FROM s WHERE px > 0) s ON " + onClause)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining(filteredFastPlan)
                .withBatchPlanContaining("Asof Join Frame Lookup", "filter: px > 0")
                .returns(expectedFilteredAsOf);
        assertQuery("SELECT m.id mid, s.id sid FROM m ASOF JOIN (SELECT id, a, b, c, k1, ts FROM s WHERE px > 0) s ON " + onClause)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining(filteredFastPlan)
                .withBatchPlanContaining("Asof Join Frame Lookup", "filter: px > 0")
                .returns(expectedFilteredAsOf);
        assertQuery("SELECT /*+ asof_linear(m s) */ m.id mid, s.id sid FROM m ASOF JOIN s ON " + onClause)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("AsOf Join Light", "symbolKeyJoin: true")
                .withBatchPlanContaining("Asof Join Frame Lookup")
                .returns(expectedAsOf);
        assertQuery("SELECT /*+ asof_dense(m s) */ m.id mid, s.id sid FROM m ASOF JOIN s ON " + onClause)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining(isSlaveFiltered ? "AsOf Join" : "AsOf Join Dense", "symbolKeyJoin: true")
                .withBatchPlanContaining("Asof Join Frame Lookup")
                .returns(expectedAsOf);
        assertQuery("SELECT m.id mid, s.id sid FROM m ASOF JOIN ((SELECT * FROM s UNION ALL SELECT * FROM s WHERE id < 0) TIMESTAMP(ts)) s ON " + onClause)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("AsOf Join")
                .withBatchPlanContaining("Asof Join", "Union All")
                .returns(expectedAsOf);
        assertQuery("SELECT m.id mid, s.id sid FROM m LT JOIN s ON " + onClause)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("Lt Join Light", "symbolKeyJoin: true")
                .withBatchPlanContaining("Lt Join Frame Lookup")
                .returns(expectedLt);
        assertQuery("SELECT m.id mid, s.id sid FROM m LT JOIN ((SELECT * FROM s UNION ALL SELECT * FROM s WHERE id < 0) TIMESTAMP(ts)) s ON " + onClause)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("Lt Join")
                .withBatchPlanContaining("Lt Join", "Union All")
                .returns(expectedLt);
    }

    private void assertSharedTimestampKeyJoin(String query, String expected, boolean isUnfiltered, CharSequence... planFragments) throws Exception {
        final QueryAssertion assertion = assertQuery(query)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize(isUnfiltered)
                .withPlanContaining(planFragments)
                .withBatchPlanContaining(query.contains("LT JOIN") ? "Lt Join" : "Asof Join");
        if (!isUnfiltered) {
            assertion.withPlanNotContaining("keyCheck")
                    .withBatchPlanContaining("filter: __timestamp_key_eq(");
        }
        assertion.returns(expected);
    }

    // Runs m ASOF JOIN s and m LT JOIN s, aliased a and b, on each algorithm that compares the keys with
    // record copiers: the ASOF Fast, Dense and Light algorithms, ASOF with TOLERANCE and the joins over a
    // filtered s, and the full-fat joins, forced and over a UNION ALL. Without a WHERE clause each join
    // keeps both key pairs, the Fast ones check that the two columns of m agree before they scan s, and
    // the joins return a row for each row of m, so they know their size. The WHERE clauses drop the
    // unmatched rows of m, so the given filter of the two columns filters m, and each join keeps one key.
    private void assertSharedTimestampKeyJoins(String on, String where, String filter, String asOfRows, String ltRows) throws Exception {
        final boolean isUnfiltered = where.isEmpty();
        final String fastCheck = isUnfiltered ? "keyCheck: " : filter;
        final String check = isUnfiltered ? "Join" : filter;
        final String filtered = "(SELECT * FROM s WHERE id > 0) b";
        final String union = "((SELECT * FROM s UNION ALL SELECT * FROM s WHERE 1 = 0) TIMESTAMP(ts)) b";
        assertSharedTimestampKeyJoin("SELECT a.id, b.id FROM m a ASOF JOIN s b ON " + on + where, asOfRows, isUnfiltered, "AsOf Join Fast", fastCheck);
        assertSharedTimestampKeyJoin("SELECT /*+ asof_dense(a b) */ a.id, b.id FROM m a ASOF JOIN s b ON " + on + where, asOfRows, isUnfiltered, "AsOf Join Dense", check);
        assertSharedTimestampKeyJoin("SELECT /*+ asof_linear(a b) */ a.id, b.id FROM m a ASOF JOIN s b ON " + on + where, asOfRows, isUnfiltered, "AsOf Join Light", check);
        assertSharedTimestampKeyJoin("SELECT a.id, b.id FROM m a ASOF JOIN s b ON " + on + " TOLERANCE 1h" + where, asOfRows, isUnfiltered, "AsOf Join Fast", fastCheck);
        assertSharedTimestampKeyJoin("SELECT a.id, b.id FROM m a ASOF JOIN " + filtered + " ON " + on + where, asOfRows, isUnfiltered, "Filtered AsOf Join Fast", fastCheck);
        assertSharedTimestampKeyJoin("SELECT a.id, b.id FROM m a LT JOIN s b ON " + on + where, ltRows, isUnfiltered, "Lt Join Light", check);
        assertSharedTimestampKeyJoin("SELECT a.id, b.id FROM m a LT JOIN " + filtered + " ON " + on + where, ltRows, isUnfiltered, "Lt Join Light", check);
        for (String join : new String[]{"ASOF", "LT"}) {
            final String rows = "ASOF".equals(join) ? asOfRows : ltRows;
            assertQuery("SELECT a.id, b.id FROM m a " + join + " JOIN s b ON " + on + where)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize(isUnfiltered)
                    .fullFatJoins()
                    .withPlanContaining(check)
                    .withBatchPlanContaining("ASOF".equals(join) ? "Asof Join Frame Lookup" : "Lt Join Frame Lookup")
                    .returns(rows);
            assertSharedTimestampKeyJoin("SELECT a.id, b.id FROM m a " + join + " JOIN " + union + " ON " + on + where, rows, isUnfiltered, "Union All", check);
        }
    }

    // The designated timestamp of m keys a column of s that no other column of m keys, or the designated timestamp
    // of s is a key.
    private void assertSharedTimestampKeyRejected() throws Exception {
        for (String on : new String[]{"a.ts = b.t AND a.id = b.id", "a.ts = b.t AND b.t = a.ts AND a.id = b.id", "a.n = b.t AND b.t = a.c AND a.c = b.ts"}) {
            for (String join : new String[]{"ASOF", "LT"}) {
                for (String where : new String[]{"", " WHERE b.l > 0"}) {
                    assertQuery("SELECT a.id, b.id FROM m a " + join + " JOIN s b ON " + on + where)
                            .noLeakCheck()
                            .fails(27, "ASOF/LT JOIN cannot use designated timestamp as a join key");
                }
            }
        }
    }

    private void assertSymbolKeysSharedMasterColumn(String query, String expected, boolean isFiltered) throws Exception {
        assertQuery(query).noLeakCheck().timestamp("ts").noRandomAccess().expectSize(!isFiltered).returns(expected);
        assertQuery(query).noLeakCheck().fullFatJoins().timestamp("ts").noRandomAccess().expectSize(!isFiltered).returns(expected);
    }

    private void assertSharedSlaveKey(String query, String keyCheck, String expected) throws Exception {
        final boolean isLt = query.contains(" LT JOIN ");
        final String batchOp = query.contains("UNION ALL")
                ? (isLt ? "Lt Join" : "Asof Join")
                : (isLt ? "Lt Join Frame Lookup" : "Asof Join Frame Lookup");
        assertQuery(query)
                .noLeakCheck()
                .timestamp("ts")
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("keyCheck: " + keyCheck)
                .withBatchPlanContaining(batchOp)
                .returns(expected);
    }

    private void assertSameAsUnordered(String query, String unorderedQuery, String expected) throws Exception {
        assertQuery(query).noLeakCheck().noRandomAccess().expectSize().returns(expected);
        assertQuery(unorderedQuery).noLeakCheck().noRandomAccess().expectSize().returns(expected);
    }

    private void createBook() throws Exception {
        executeWithRewriteTimestamp(
                "CREATE TABLE book (ts #TIMESTAMP, sym SYMBOL, side SYMBOL, side_str STRING, qty LONG) TIMESTAMP(ts) PARTITION BY DAY",
                leftTableTimestampType.getTypeName()
        );
        execute("""
                INSERT INTO book VALUES
                    ('2024-01-01T00:00:01.000000Z', 'AAPL', 'buy', 'buy', 1),
                    ('2024-01-01T00:00:02.000000Z', 'MSFT', 'sell', 'sell', 2),
                    ('2024-01-01T00:00:03.000000Z', 'IBM', 'buy', 'sell', 3),
                    ('2024-01-01T00:00:04.000000Z', 'AAPL', 'buy', 'buy', 4)
                """);
    }

    // p.a holds 1970-01-01, NULL, 1 microsecond and 9999-12-31, a TIMESTAMP outside the TIMESTAMP_NS
    // range, and the TIMESTAMP_NS pn.a holds 1970-01-01, NULL, 1,000 and 1,500 nanoseconds. Each row of
    // t pairs a TIMESTAMP m with a TIMESTAMP_NS n: both NULL, both 1970-01-01, NULL next to 1970-01-01
    // and the reverse, 1 microsecond in both units, 1 microsecond next to 1,500 nanoseconds, and
    // 9999-12-31 next to the last TIMESTAMP_NS value. The right sides precede every row of t.
    private void createMixedTimestampKeyTables() throws SqlException {
        execute("CREATE TABLE p (pid INT, a TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
        execute("""
                INSERT INTO p VALUES
                    (10, 0::TIMESTAMP, '2024-01-01T00:00:00.000000Z'),
                    (11, NULL, '2024-01-01T00:00:01.000000Z'),
                    (12, 1::TIMESTAMP, '2024-01-01T00:00:02.000000Z'),
                    (13, '9999-12-31T23:59:59.999999Z', '2024-01-01T00:00:03.000000Z')
                """);
        execute("CREATE TABLE pn (pid INT, a TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts)");
        execute("""
                INSERT INTO pn VALUES
                    (20, 0::TIMESTAMP_NS, '2024-01-01T00:00:00.000000Z'),
                    (21, NULL, '2024-01-01T00:00:01.000000Z'),
                    (22, 1_000::TIMESTAMP_NS, '2024-01-01T00:00:02.000000Z'),
                    (23, 1_500::TIMESTAMP_NS, '2024-01-01T00:00:03.000000Z')
                """);
        execute("CREATE TABLE t (id INT, m TIMESTAMP, n TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts)");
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

    private void createDescendingInputTables() throws Exception {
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

    private void createOrdersAndQuotes(String venueType) throws Exception {
        executeWithRewriteTimestamp(
                "CREATE TABLE orders (ts #TIMESTAMP, sym SYMBOL, venue " + venueType + ") TIMESTAMP(ts) PARTITION BY DAY",
                leftTableTimestampType.getTypeName()
        );
        executeWithRewriteTimestamp(
                "CREATE TABLE quotes (ts #TIMESTAMP, sym SYMBOL, venue SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                rightTableTimestampType.getTypeName()
        );
        execute("""
                INSERT INTO orders VALUES
                    ('2024-01-01T00:00:01.000000Z', 'AAPL', 'NYSE'),
                    ('2024-01-01T00:00:02.000000Z', 'MSFT', 'NASDAQ'),
                    ('2024-01-01T00:00:03.000000Z', 'IBM', 'NYSE')
                """);
        // TSLA goes first, so quotes and orders assign different symbol keys to the same symbol
        execute("""
                INSERT INTO quotes VALUES
                    ('2024-01-01T00:00:00.000000Z', 'TSLA', 'NASDAQ', 40.0),
                    ('2024-01-01T00:00:00.000000Z', 'AAPL', 'NYSE', 10.0),
                    ('2024-01-01T00:00:00.000000Z', 'MSFT', 'NASDAQ', 20.0),
                    ('2024-01-01T00:00:00.000000Z', 'IBM', 'ARCA', 30.0),
                    ('2024-01-01T00:00:01.000000Z', 'AAPL', 'NYSE', 11.0),
                    ('2024-01-01T00:00:04.000000Z', 'MSFT', 'NASDAQ', 21.0)
                """);
    }

    // Rows 2, 3 and 5 of m match no row of s, and s row 30, which row 1 matches, has a NULL px.
    private void createSharedKeyWhereTables() throws SqlException {
        execute("CREATE TABLE m (id INT, s1 SYMBOL, s2 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
        execute("""
                INSERT INTO m VALUES
                (1, 'A', 'A', 10::TIMESTAMP),
                (2, 'A', 'B', 20::TIMESTAMP),
                (3, 'B', NULL, 30::TIMESTAMP),
                (4, NULL, NULL, 40::TIMESTAMP),
                (5, 'C', 'C', 50::TIMESTAMP),
                (6, 'B', 'B', 60::TIMESTAMP)
                """);
        execute("CREATE TABLE s (id INT, sym SYMBOL, px DOUBLE, flag BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts)");
        execute("""
                INSERT INTO s VALUES
                (10, 'A', 1.5, true, 1::TIMESTAMP),
                (20, NULL, 2.5, false, 2::TIMESTAMP),
                (30, 'A', NULL, true, 5::TIMESTAMP),
                (40, 'B', 0.5, false, 6::TIMESTAMP)
                """);
    }

    // Creates m, whose key column n equals its key column c, a copy of its designated timestamp ts, in every
    // row but m 103, where the two hold the given times, and m 106, where n is NULL.
    private void createSharedTimestampKeyMaster(String keyType, String timestampType, String n103, String ts103) throws SqlException {
        execute("CREATE TABLE m (id INT, n " + keyType + ", c " + timestampType + ", ts " + timestampType + ") TIMESTAMP(ts)");
        execute("""
                INSERT INTO m VALUES
                    (101, '2024-01-01T00:00:01.000000Z', '2024-01-01T00:00:01.000000Z', '2024-01-01T00:00:01.000000Z'),
                    (102, '2024-01-01T00:00:02.000000Z', '2024-01-01T00:00:02.000000Z', '2024-01-01T00:00:02.000000Z'),
                    (103, '%s', '%s', '%s'),
                    (104, '2024-01-01T00:00:04.000000Z', '2024-01-01T00:00:04.000000Z', '2024-01-01T00:00:04.000000Z'),
                    (105, '2024-01-01T00:00:05.000000Z', '2024-01-01T00:00:05.000000Z', '2024-01-01T00:00:05.000000Z'),
                    (106, NULL, '2024-01-01T00:00:06.000000Z', '2024-01-01T00:00:06.000000Z')
                """.formatted(n103, ts103, ts103));
    }

    // Creates s, whose t pairs with two master columns. s 203 holds one unit of the key type past 3s and
    // s 209 holds 3s, so each can match only one of two master columns that differ by that unit. s 204,
    // the latest row of 4s, has l = 0, and of the rows of 5s, s 208 arrives at 5s and s 210 after it.
    private void createSharedTimestampKeySlave(String keyType, String timestampType) throws SqlException {
        final String afterThree = "TIMESTAMP_NS".equals(keyType) ? "2024-01-01T00:00:03.000000001Z" : "2024-01-01T00:00:03.000001Z";
        execute("CREATE TABLE s (id INT, t " + keyType + ", l LONG, ts " + timestampType + ") TIMESTAMP(ts)");
        execute("""
                INSERT INTO s VALUES
                    (201, '2024-01-01T00:00:01.000000Z', 1, '2024-01-01T00:00:00.500000Z'),
                    (202, '2024-01-01T00:00:02.000000Z', 1, '2024-01-01T00:00:01.500000Z'),
                    (203, '%s', 1, '2024-01-01T00:00:02.500000Z'),
                    (209, '2024-01-01T00:00:03.000000Z', 1, '2024-01-01T00:00:02.600000Z'),
                    (205, '2024-01-01T00:00:04.000000Z', 1, '2024-01-01T00:00:03.400000Z'),
                    (204, '2024-01-01T00:00:04.000000Z', 0, '2024-01-01T00:00:03.500000Z'),
                    (206, '2024-01-01T00:00:05.000000Z', 1, '2024-01-01T00:00:04.100000Z'),
                    (207, '2024-01-01T00:00:05.000000Z', 1, '2024-01-01T00:00:04.500000Z'),
                    (208, '2024-01-01T00:00:05.000000Z', 1, '2024-01-01T00:00:05.000000Z'),
                    (210, '2024-01-01T00:00:05.000000Z', 1, '2024-01-01T00:00:05.500000Z'),
                    (211, NULL, 1, '2024-01-01T00:00:05.700000Z')
                """.formatted(afterThree));
    }

    private void createSharedSymbolKeyTables(SqlCompiler compiler) throws SqlException {
        executeWithRewriteTimestamp(
                "CREATE TABLE master_sv (s STRING, v VARCHAR, y SYMBOL, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                leftTableTimestampType.getTypeName()
        );
        executeWithRewriteTimestamp(
                "CREATE TABLE slave_sym (sym SYMBOL, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                rightTableTimestampType.getTypeName()
        );
        execute(compiler, """
                INSERT INTO master_sv VALUES
                    ('A', 'A', 'A', '2024-01-01T10:00:00.000000Z'),
                    ('B', 'B', 'B', '2024-01-01T10:01:00.000000Z'),
                    ('C', 'C', 'C', '2024-01-01T10:02:00.000000Z'),
                    (NULL, NULL, NULL, '2024-01-01T10:03:00.000000Z')
                """);
        execute(compiler, """
                INSERT INTO slave_sym VALUES
                    ('A', 1.0, '2024-01-01T09:00:00.000000Z'),
                    ('B', 2.0, '2024-01-01T09:30:00.000000Z'),
                    (NULL, 9.0, '2024-01-01T09:45:00.000000Z')
                """);
    }

    private void createSelfJoinSymbolTables() throws SqlException {
        execute("CREATE TABLE t (s SYMBOL, s2 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                ('a', 'b', '2024-01-01T00:00:00.000000Z'),
                ('b', 'a', '2024-01-01T00:00:01.000000Z')
                """);
        execute("CREATE TABLE p (s SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO p VALUES
                ('a', 1.0, '2024-01-01T00:00:00.000000Z'),
                ('b', 2.0, '2024-01-01T00:00:01.000000Z')
                """);
    }

    private @NotNull String getString(String format) {
        String leftSuffix = getTimestampSuffix(leftTableTimestampType.getTypeName());
        return String.format(format, leftSuffix);
    }

    private void testExplicitTimestampIsNotNecessaryWhenJoining(String joinType, String timestamp) throws Exception {
        assertQuery("select * from " +
                "(select * from (select * from x where y = 10 order by ts desc limit 20) order by ts ) a " +
                joinType +
                "(select * from x order by ts limit 5) b")
                .ddl("create table x (ts timestamp, y int) timestamp(ts)")
                .timestamp(timestamp)
                .noRandomAccess()
                .returns("ts\ty\tts1\ty1\n");
    }

    private void testFullJoinDoesNotConvertSymbolKeyToString(String joinType) throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                executeWithRewriteTimestamp("create table tab_a (sym_a symbol, ts_a #TIMESTAMP, s_a string) timestamp(ts_a) partition by DAY", leftTableTimestampType.getTypeName());
                executeWithRewriteTimestamp("create table tab_b (sym_b symbol, ts_b #TIMESTAMP, s_B string) timestamp(ts_b) partition by DAY", rightTableTimestampType.getTypeName());

                execute("insert into tab_a values " +
                        "('ABC', '2022-01-01T00:00:00.000000Z', 'foo')"
                );
                execute("insert into tab_b values " +
                        "('DCE', '2021-01-01T00:00:00.000000Z', 'bar')," + // first INSERT a row with DCE to make sure symbol table for tab_b differs from tab_a
                        "('ABC', '2021-01-01T00:00:00.000000Z', 'bar')"
                );

                String query = "select sym_a, sym_b from tab_a a " + joinType + " tab_b b on sym_a = sym_b";
                try (RecordCursorFactory factory = select(query)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Record record = cursor.getRecord();
                        RecordMetadata metadata = factory.getMetadata();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(ColumnType.SYMBOL, metadata.getColumnType(0));
                        Assert.assertEquals(ColumnType.SYMBOL, metadata.getColumnType(1));
                        CharSequence sym0 = record.getSymA(0);
                        CharSequence sym1 = record.getSymA(1);
                        TestUtils.assertEquals("ABC", sym0);
                        TestUtils.assertEquals("ABC", sym1);
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            }
        });
    }

    static void collectOnClausePermutations(String[] equalities, int from, ObjList<String> sink) {
        if (from == equalities.length) {
            sink.add(String.join(" AND ", equalities));
            return;
        }
        for (int i = from; i < equalities.length; i++) {
            String t = equalities[from];
            equalities[from] = equalities[i];
            equalities[i] = t;
            collectOnClausePermutations(equalities, from + 1, sink);
            equalities[i] = equalities[from];
            equalities[from] = t;
        }
    }
}
