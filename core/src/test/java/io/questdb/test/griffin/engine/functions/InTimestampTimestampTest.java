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

package io.questdb.test.griffin.engine.functions;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.functions.bool.InTimestampTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.columns.TimestampColumn;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.BindVariableTestSetter;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

public class InTimestampTimestampTest extends AbstractCairoTest {

    @Test
    public void testBindVarRuntimeConstantsWithConstant() throws Exception {
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "runtime constants",
                "participantId\tparticipantIdType\n",
                bindVariableService -> {
                    bindVariableService.setDate(0, 1000L);
                    bindVariableService.setTimestamp(1, 2000L);
                    bindVariableService.setTimestamp(2, 3000L);
                }
        ));

        assertQuery("""
                SELECT DISTINCT initParticipantId AS participantId, initParticipantIdType AS participantIdType
                FROM 'MovementLog'
                WHERE movementBusinessDate=$1 AND slotId IN ($2, '1970-01-01T00:00:00.005000Z', $3)
                ORDER BY participantId
                LIMIT 0,6""")
                .ddl("""
                        create table MovementLog(
                        ts timestamp,
                        initParticipantId long,
                        initParticipantIdType symbol,
                        movementBusinessDate date,
                        slotId timestamp
                        ) timestamp(ts) partition by day wal
                        """)
                .assertBinds(cases);
    }

    @Test
    public void testBindVarTypeChange() throws Exception {
        // when more than one argument supplied, the function will match exact values from the list
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "simple",
                """
                        a\tts
                        -1148479920\t1970-01-01T00:00:00.000000Z
                        315515118\t1970-01-01T00:00:00.001000Z
                        -948263339\t1970-01-01T00:00:00.005000Z
                        """,
                bindVariableService -> {
                    bindVariableService.setInt(0, 0);
                    bindVariableService.setInt(1, 1000);
                    bindVariableService.setStr(2, "1970-01-01T00:00:00.005000Z");
                }
        ));

        cases.add(BindVarTuple.ok(
                "type change",
                """
                        a\tts
                        1326447242\t1970-01-01T00:00:00.006000Z
                        592859671\t1970-01-01T00:00:00.007000Z
                        -1191262516\t1970-01-01T00:00:00.010000Z
                        """,
                bindVariableService -> {
                    bindVariableService.setLong(0, 6000);
                    bindVariableService.setStr(1, "1970-01-01T00:00:00.007000Z");
                    bindVariableService.setInt(2, 10_000);
                }
        ));

        cases.add(BindVarTuple.ok(
                "type change with varchar",
                """
                        a\tts
                        1326447242\t1970-01-01T00:00:00.006000Z
                        -1191262516\t1970-01-01T00:00:00.010000Z
                        -2041844972\t1970-01-01T00:00:00.011000Z
                        """,
                bindVariableService -> {
                    bindVariableService.setLong(0, 6000);
                    bindVariableService.setVarchar(1, new Utf8String("1970-01-01T00:00:00.011000Z"));
                    bindVariableService.setInt(2, 10_000);
                }
        ));

        assertQuery("test where ts in ($1,$2,$3)")
                .ddl("create table test as (select rnd_int() a, timestamp_sequence(0, 1000) ts from long_sequence(100))")
                .assertBinds(cases);
    }

    @Test
    public void testConstantKeySearchesTheIntervalsAColumnKeySearches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (d DATE, t TIMESTAMP, n TIMESTAMP_NS)");
            execute("INSERT INTO x VALUES ('2024-01-10T00:00:00.000Z', '2024-01-10T00:00:00.000000Z', '2024-01-10T00:00:00.000000000Z')");
            // the key, the column it stands for, and the IN after it, which a constant key and the column read alike
            final String[][] cases = {
                    {"'2024-01-10'::DATE", "d", "IN '1704844800000'"},
                    {"'2024-01-10'::DATE", "d", "IN '1704844800000#Wed'"},
                    {"'2024-01-10'::DATE", "d", "IN ('1704844800000', '2023')"},
                    {"'2024-01-10'::DATE", "d", "IN (1704844800000, 0)"},
                    {"'2024-01-10'::DATE", "d", "NOT IN '2024-01'"},
                    {"'2024-01-10'::TIMESTAMP", "t", "IN '1704844800000000'::VARCHAR"},
                    {"'2024-01-10'::TIMESTAMP", "t", "IN '2024-01'"},
                    {"'2024-01-10'::TIMESTAMP", "t", "IN ('2024-01', '2023')"},
                    {"'2024-01-10'::TIMESTAMP", "t", "IN ('2024-01-[09..10]', '2023')"},
                    {"'2024-01-10'::TIMESTAMP", "t", "IN ('2024-01-10T00:00:00.0000001', '2023')"},
                    {"'2024-01-10'::TIMESTAMP_NS", "n", "IN ('2024-01-10T00:00:00.000000000', '2023')"},
                    {"'2024-01-10'::TIMESTAMP_NS", "n", "NOT IN '2024-01-10;1s'"},
                    {"'2024-01-10'::TIMESTAMP", "t", "IN '1704844800000000'"},
                    {"'2024-01-10'::TIMESTAMP_NS", "n", "IN ('1704844800000000000', '2023')"},
                    {"'2024-01-10'::TIMESTAMP", "t", "IN '2024-01-10 UTC'"}
            };
            final String[] expected = {"true", "true", "true", "true", "false", "true", "true", "false", "true", "false", "true", "false", "true", "true", "true"};
            for (int i = 0; i < cases.length; i++) {
                assertQuery("SELECT " + cases[i][0] + " " + cases[i][2] + " AS v").noLeakCheck().expectSize().returns("v\n" + expected[i] + "\n");
                assertSqlCursors("SELECT " + cases[i][1] + " " + cases[i][2] + " AS v FROM x", "SELECT " + cases[i][0] + " " + cases[i][2] + " AS v");
            }
        });
    }

    @Test
    public void testEpochAndZoneTextVaryingByRowReadsAsComparison() throws Exception {
        assertMemoryLeak(() -> {
            // the text of each row: an epoch number in the unit of each key, and a PostgreSQL date with a zone name; the
            // first row's text spells its instant, the second row's an instant a step later, the third row's is NULL
            execute("CREATE TABLE r (id INT, t TIMESTAMP, n TIMESTAMP_NS, d DATE, et STRING, en VARCHAR, ed SYMBOL, z STRING)");
            execute("""
                    INSERT INTO r VALUES
                        (1, '2024-01-10', '2024-01-10', '2024-01-10', '1704844800000000', '1704844800000000000', '1704844800000', '2024-01-10 UTC'),
                        (2, '2024-01-10', '2024-01-10', '2024-01-10', '1704844800000001', '1704844800000000001', '1704844800001', '2024-01-11 UTC'),
                        (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
                    """);
            final String[][] keys = {{"t", "et"}, {"n", "en"}, {"d", "ed"}, {"t", "z"}, {"n", "z"}, {"d", "z"}};
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    for (String[] key : keys) {
                        // the IN, the comparison it reads the text as, and the ids: NULL text matches a NULL key, as
                        // NULL equals NULL
                        final String[][] cases = {
                                {"? IN #", "? = #", "id\n1\n3\n"},
                                {"? IN (#, '1999')", "? = # OR ? = '1999'", "id\n1\n3\n"},
                                {"? NOT IN #", "? != #", "id\n2\n"},
                                {"? NOT IN (#, '1999')", "? != # AND ? != '1999'", "id\n2\n"}
                        };
                        for (String[] c : cases) {
                            final String sql = "SELECT id FROM r WHERE " + c[0].replace("?", key[0]).replace("#", key[1]) + " ORDER BY id";
                            assertQuery(sql).noLeakCheck().returns(c[2]);
                            assertSqlCursors("SELECT id FROM r WHERE " + c[1].replace("?", key[0]).replace("#", key[1]) + " ORDER BY id", sql);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testFirstInvalidElementReportsItsError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (n TIMESTAMP_NS, d DATE)");
            final String[] lists = {
                    "('3000-01-01'::DATE, '3001-01-01'::DATE)",
                    "('3000-01-01'::DATE, 'abc')",
                    "('abc', '3000-01-01'::DATE)",
                    "('abc', 'def')",
                    "('2024', 'abc', '3000-01-01'::DATE)"
            };
            // the first invalid element, which a typed constant reports at its cast
            final String[] errors = {"::DATE", "::DATE", "'abc'", "'abc'", "'abc'"};
            for (int i = 0; i < lists.length; i++) {
                final String sql = "SELECT * FROM x WHERE n IN " + lists[i];
                assertQuery(sql).noLeakCheck().fails(sql.indexOf(errors[i]),
                        errors[i].equals("'abc'") ? "Invalid date: abc" : "inconvertible value: 32503680000000 [DATE -> TIMESTAMP_NS]");
            }
            // an epoch number over a DATE is an instant in a list, beside text that spells no instant
            final String sql = "SELECT * FROM x WHERE d IN ('1704844800000', '2024-13')";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf("'2024-13'"), "Invalid date: 2024-13");
            // text that spells an instant outside the range of the key fails as a typed constant does, and so does the
            // same text bound at runtime
            final String outOfRange = "SELECT * FROM x WHERE n IN ('2024', '3000-01-01')";
            assertQuery(outOfRange).noLeakCheck().fails(outOfRange.indexOf("'3000-01-01'"), "inconvertible value: 32503680000000000 [TIMESTAMP -> TIMESTAMP_NS]");
            bindVariableService.clear();
            bindVariableService.setStr(0, "3000-01-01");
            final String runtimeOutOfRange = "SELECT * FROM x WHERE n IN ('2024', $1)";
            assertQuery(runtimeOutOfRange).noLeakCheck()
                    .fails(runtimeOutOfRange.indexOf("$1"), "inconvertible value: `3000-01-01` [STRING -> TIMESTAMP_NS]");
        });
    }

    @Test
    public void testIntegralElementsOverDateReadMilliseconds() throws Exception {
        // a number in a list over a DATE reads as a DATE in milliseconds, as d = 1704844800000 reads it, whether a constant,
        // a parameter or a column
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (id INT, d DATE, l LONG, i INT)");
            execute("""
                    INSERT INTO x VALUES
                        (1, '1970-01-01T00:00:00.001Z', 1, 1),
                        (2, '2024-01-10T00:00:00.000Z', 1704844800000, 86400000),
                        (3, '1970-01-02T00:00:00.000Z', 0, 86400000),
                        (4, NULL, NULL, NULL)
                    """);
            final String[][] cases = {
                    {"(1704844800000)", "d = 1704844800000", "2"},
                    {"(86400000)", "d = 86400000", "3"},
                    {"(1, 1704844800000)", "d = 1 OR d = 1704844800000", "1,2"},
                    {"(NULL::LONG, 1)", "d = NULL::LONG OR d = 1", "1,4"},
                    {"(NULL::INT, 86400000)", "d = NULL::INT OR d = 86400000", "3,4"},
                    {"(l)", "d = l", "1,2,4"},
                    {"(i, 0)", "d = i OR d = 0", "1,3,4"},
                    {"(l, '1970-01-02')", "d = l OR d = '1970-01-02'", "1,2,3,4"},
                    {"($1, 0)", "d = $1 OR d = 0", "2"},
                    {"($2, 0)", "d = $2 OR d = 0", "3"},
                    {"($1, '2024-01-[09..11]')", "d = $1 OR d IN '2024-01-[09..11]'", "2"}
            };
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    for (String[] c : cases) {
                        bindVariableService.clear();
                        bindVariableService.setLong(0, 1_704_844_800_000L);
                        bindVariableService.setInt(1, 86_400_000);
                        final String in = "SELECT id FROM x WHERE d IN " + c[0] + " ORDER BY id";
                        assertQuery(in).noLeakCheck().sizeMayVary().returns(idsOf(c[2], 4, false));
                        assertSqlCursors("SELECT id FROM x WHERE " + c[1] + " ORDER BY id", in);
                        final String notIn = "SELECT id FROM x WHERE d NOT IN " + c[0] + " ORDER BY id";
                        assertQuery(notIn).noLeakCheck().sizeMayVary().returns(idsOf(c[2], 4, true));
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testSingleSymbolElementReadsAsListElement() throws Exception {
        // only a STRING or VARCHAR element alone after the key reads as intervals; a SYMBOL reads as an element of a
        // list: the instant it spells, else the intervals, whether the scan extracts the designated timestamp or not
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (id INT, t TIMESTAMP, n TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO x VALUES
                        (1, '2024-01-10T00:00:00.000000Z', '2024-01-10T00:00:00.000000000Z', '2024-01-10T00:00:00.000000Z'),
                        (2, '2024-01-10T12:00:00.000000Z', '2024-01-10T12:00:00.000000000Z', '2024-01-10T12:00:00.000000Z'),
                        (3, '2024-01-11T00:00:00.000000Z', '2024-01-11T00:00:00.000000000Z', '2024-01-11T00:00:00.000000Z')
                    """);
            final String[][] cases = {
                    {"'2024-01-10T00:00:00.0000001Z'::SYMBOL", ""},
                    {"'2024-01-10'::SYMBOL", "1"},
                    {"'2024-01-10T00:00:00.000000Z'::SYMBOL", "1"},
                    {"'2024-01-[10..11]'::SYMBOL", "1,2,3"},
                    {"'2024-01-10#Wed'::SYMBOL", "1,2"},
                    {"NULL::SYMBOL", ""},
                    {"'2024-01-10'", "1,2"},
                    {"'2024-01-10'::VARCHAR", "1,2"}
            };
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    for (String column : new String[]{"t", "n", "ts"}) {
                        for (String[] c : cases) {
                            final String in = "SELECT id FROM x WHERE " + column + " IN " + c[0] + " ORDER BY id";
                            assertQuery(in).noLeakCheck().sizeMayVary().returns(idsOf(c[1], 3, false));
                            final String notIn = "SELECT id FROM x WHERE " + column + " NOT IN " + c[0] + " ORDER BY id";
                            assertQuery(notIn).noLeakCheck().sizeMayVary().returns(idsOf(c[1], 3, true));
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testDateKeyReadsEpochMillisInEveryIntervalForm() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (id INT, d DATE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO x VALUES
                        (1, '2024-01-09T00:00:00.000Z', '2024-01-09'),
                        (2, '2024-01-10T00:00:00.000Z', '2024-01-10'),
                        (3, '2024-01-10T00:00:00.001Z', '2024-01-10'),
                        (4, '2024-01-11T00:00:00.000Z', '2024-01-11'),
                        (5, NULL, '2024-01-12')
                    """);
            // 1704844800000 is 2024-01-10T00:00:00.000Z, a Wednesday, and 1704931200000 the next midnight
            final String[][] cases = {
                    {"1704844800000", "2024-01-10T00:00:00.000Z", "2"},
                    {"1704844800000#Wed", "2024-01-10T00:00:00.000Z#Wed", "2"},
                    {"1704844800000#Thu", "2024-01-10T00:00:00.000Z#Thu", ""},
                    {"1704844800000#workday", "2024-01-10T00:00:00.000Z#workday", "2"},
                    {"[1704844800000,1704931200000]", "[2024-01-10T00:00:00.000Z,2024-01-11T00:00:00.000Z]", "2,4"},
                    {"[1704844800000,1704931200000]#Thu", "[2024-01-10T00:00:00.000Z,2024-01-11T00:00:00.000Z]#Thu", "4"},
                    {"[$today,1704931200000]", "[$today,2024-01-11T00:00:00.000Z]", "4"}
            };
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    for (String[] c : cases) {
                        for (String textType : new String[]{"", "::VARCHAR"}) {
                            final String in = "SELECT id FROM x WHERE d IN '" + c[0] + "'" + textType + " ORDER BY id";
                            assertQuery(in).noLeakCheck().sizeMayVary().returns(ids(c[2], "", false));
                            assertSqlCursors("SELECT id FROM x WHERE d IN '" + c[1] + "' ORDER BY id", in);
                            final String notIn = "SELECT id FROM x WHERE d NOT IN '" + c[0] + "'" + textType + " ORDER BY id";
                            assertQuery(notIn).noLeakCheck().sizeMayVary().returns(ids(c[2], "", true).replace("6\n", ""));
                        }
                        bindVariableService.clear();
                        bindVariableService.setStr(0, c[0]);
                        assertQuery("SELECT id FROM x WHERE d IN $1 ORDER BY id").noLeakCheck().sizeMayVary().returns(ids(c[2], "", false));
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testInStrColumnParsesEachRow() throws Exception {
        // The tick string of each row gives the intervals that t must fall in. 2024-01-15 is a
        // Monday, so the day filter of row 5 drops the only day. A malformed string (row 6) matches
        // nothing; a NULL string searches NULL, as constant NULL text does, so it matches only a NULL
        // timestamp (row 9), and not a timestamp (row 7), nor does a string match a NULL timestamp (row 8).
        assertQuery("SELECT k, t IN s AS in_s, t NOT IN s AS not_in_s, t IN v AS in_v, t NOT IN v AS not_in_v FROM x")
                .ddl(
                        "CREATE TABLE x (k INT, t TIMESTAMP, s STRING, v VARCHAR)",
                        """
                                INSERT INTO x VALUES
                                    (1, '2024-01-15T10:00:00.000000Z', '2024-01-15', '2024-01-15'),
                                    (2, '2024-01-15T10:00:00.000000Z', '2024-01-16', '2024-01-16'),
                                    (3, '2024-01-15T10:00:59.999999Z', '2024-01-[14,15]T10:00', '2024-01-[14,15]T10:00'),
                                    (4, '2024-01-15T10:01:00.000000Z', '2024-01-[14,15]T10:00', '2024-01-[14,15]T10:00'),
                                    (5, '2024-01-15T10:00:00.000000Z', '2024-01-15#tue', '2024-01-15#tue'),
                                    (6, '2024-01-15T10:00:00.000000Z', '2024-01-[15', '2024-01-[15'),
                                    (7, '2024-01-15T10:00:00.000000Z', NULL, NULL),
                                    (8, NULL, '2024-01-15', '2024-01-15'),
                                    (9, NULL, NULL, NULL)
                                """
                )
                .expectSize()
                .returns("""
                        k\tin_s\tnot_in_s\tin_v\tnot_in_v
                        1\ttrue\tfalse\ttrue\tfalse
                        2\tfalse\ttrue\tfalse\ttrue
                        3\ttrue\tfalse\ttrue\tfalse
                        4\tfalse\ttrue\tfalse\ttrue
                        5\tfalse\ttrue\tfalse\ttrue
                        6\tfalse\ttrue\tfalse\ttrue
                        7\tfalse\ttrue\tfalse\ttrue
                        8\tfalse\ttrue\tfalse\ttrue
                        9\ttrue\tfalse\ttrue\tfalse
                        """);
    }

    @Test
    public void testIntervalBindVariable() throws Exception {
        execute("create table test as (select rnd_int() a, timestamp_sequence(0, 1000) ts from long_sequence(10000))");

        // baseline
        assertQuery("select timestamp_floor('1s', ts), count() from test where ts in '1970-01-01T00:00:02'")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        timestamp_floor\tcount
                        1970-01-01T00:00:02.000000Z\t1000
                        """);

        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "2s",
                """
                        timestamp_floor\tcount
                        1970-01-01T00:00:02.000000Z\t1000
                        """,
                bindVariableService -> bindVariableService.setStr(0, "1970-01-01T00:00:02")
        ));

        cases.add(BindVarTuple.fails(
                "int interval",
                64,
                "unsupported bind variable type [INT] expected one of [STRING or VARCHAR]",
                bindVariableService -> bindVariableService.setInt(0, 10)
        ));

        cases.add(BindVarTuple.ok(
                "2s",
                """
                        timestamp_floor\tcount
                        1970-01-01T00:00:03.000000Z\t1000
                        """,
                bindVariableService -> bindVariableService.setStr(0, "1970-01-01T00:00:03")
        ));

        assertQuery("select timestamp_floor('1s', ts), count() from test where ts in $1")
                .noLeakCheck()
                .expectSize()
                .assertBinds(cases);
    }

    @Test
    public void testIntervalMustBeOnlyListElement() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT 0::timestamp ts, 0::timestamp_ns tn FROM long_sequence(1))");
            String sql = "SELECT ('2020-01-01T00:00:00.000000000Z'::timestamp_ns) in (null::varchar, "
                    + "interval('2020-01-01T00:00:00.000000Z'::timestamp, '2020-01-02T00:00:00.000000Z'::timestamp), "
                    + "1.5::decimal(4,1)) FROM t";
            assertQuery(sql).fails(sql.indexOf("interval("), "cannot compare TIMESTAMP with type INTERVAL");

            assertQuery("SELECT tn IN (interval(0, 1), null) FROM t")
                    .fails(14, "cannot compare TIMESTAMP with type INTERVAL");
            assertQuery("SELECT tn IN (ts, interval(0, 1)) FROM t")
                    .fails(18, "cannot compare TIMESTAMP with type INTERVAL");
            bindVariableService.setTimestamp(0, 0);
            assertQuery("SELECT tn IN ($1, interval(0, 1)) FROM t")
                    .fails(18, "cannot compare TIMESTAMP with type INTERVAL");

            assertQuery("SELECT ts IN interval(0, 1) micro, tn IN interval(0, 1) nano FROM t")
                    .expectSize()
                    .returns("micro\tnano\ntrue\ttrue\n");
            assertQuery("SELECT tn IN (null, null::varchar, ts, $1) matched, tn IN null::interval empty FROM t")
                    .expectSize()
                    .returns("matched\tempty\ntrue\tfalse\n");
            assertQuery("SELECT null::timestamp IN (null, null::timestamp, null::date) matched")
                    .expectSize()
                    .returns("matched\ntrue\n");
        });
    }

    @Test
    public void testListOfTimestamps() throws Exception {
        execute("create table test as (select rnd_int() a, timestamp_sequence(0, 1000) ts from long_sequence(100))");

        assertQuery("test where ts in ('1970-01-01T00:00:00.070000Z', 77000, '1970-01-01'::date)")
                .noLeakCheck()
                .returns("""
                        a\tts
                        -1148479920\t1970-01-01T00:00:00.000000Z
                        -2144581835\t1970-01-01T00:00:00.070000Z
                        -296610933\t1970-01-01T00:00:00.077000Z
                        """);
    }

    @Test
    public void testListOfTimestampsInvalidInput() throws Exception {
        execute("create table test as (select rnd_int() a, timestamp_sequence(0, 1000) ts from long_sequence(100))");

        assertQuery("test where ts in ('1970-01-01T00:00:0.070000Z', 'abc')")
                .fails(18, "Invalid date");
        assertQuery("test where ts in ('1970-01-01T00:00:00.070000Z', 'abc')")
                .fails(49, "Invalid date");
    }

    @Test
    public void testListOfTimestampsUnsupportedType() throws Exception {
        execute("create table test as (select rnd_int() a, timestamp_sequence(0, 1000) ts from long_sequence(100))");

        assertQuery("test where ts in ('1970-01-01T00:00:00.070000Z', true)")
                .fails(49, "cannot compare TIMESTAMP with type BOOLEAN");
    }

    @Test
    public void testMixedListReadsRuntimeConstantElementOncePerExecution() throws Exception {
        assertMemoryLeak(() -> {
            final int[] reads = {0};
            final StringSink text = new StringSink();
            final ObjList<Function> args = new ObjList<>();
            args.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_MICRO));
            args.add(new StrFunction() {
                @Override
                public CharSequence getStrA(Record rec) {
                    reads[0]++;
                    return text;
                }

                @Override
                public CharSequence getStrB(Record rec) {
                    return getStrA(rec);
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            });
            args.add(TimestampColumn.newInstance(1, ColumnType.TIMESTAMP_MICRO));
            final IntList positions = new IntList();
            positions.add(0);
            positions.add(13);
            positions.add(17);
            final long[] row = new long[2];
            final Record record = new Record() {
                @Override
                public long getTimestamp(int col) {
                    return row[col];
                }
            };
            // 2024-04-01T00:00:00Z
            final long start = 1_711_929_600_000_000L;
            final long hour = 3_600_000_000L;
            try (Function in = new InTimestampTimestampFunctionFactory().newInstance(0, args, positions, configuration, sqlExecutionContext)) {
                for (int execution = 1; execution < 3; execution++) {
                    text.clear();
                    text.put(execution == 1 ? "2024-04-[01..02]" : "2024-04-[03..04]");
                    in.init(null, sqlExecutionContext);
                    for (int i = 0; i < 1000; i++) {
                        row[0] = start + i * hour;
                        row[1] = i == 500 ? row[0] : row[0] + 1;
                        final boolean isInBoundDays = execution == 1 ? i < 48 : i >= 48 && i < 96;
                        Assert.assertEquals("row " + i, isInBoundDays || i == 500, in.getBool(record));
                    }
                    Assert.assertEquals(execution, reads[0]);
                }
            }
        });
    }

    @Test
    public void testMixedListSearchesBoundElement() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (id INT, t TIMESTAMP, u TIMESTAMP)");
            execute("""
                    INSERT INTO x VALUES
                        (1, '2024-04-01T10:00:00.000000Z', NULL),
                        (2, '2024-04-02T23:59:59.999999Z', NULL),
                        (3, '2024-04-03T00:00:00.000000Z', '2024-04-03T00:00:00.000000Z'),
                        (4, '2024-04-05T00:00:00.000000Z', NULL),
                        (5, NULL, NULL),
                        (6, NULL, '2024-04-01T00:00:00.000000Z'),
                        (7, '2024-04-10T12:00:00.000000Z', '2024-04-10T12:00:00.000001Z'),
                        (8, '2024-04-20T12:00:00.000000Z', NULL),
                        (9, '2024-04-25T00:00:00.000000Z', NULL)
                    """);
            // the bound text, and the ids the list keeps: those within the text's intervals or at its instant, a NULL key
            // for NULL text, those whose key equals the column, NULL equal to NULL, and those of the constant interval and
            // instant
            final String list = "($1, u, '2024-04-20;1d', '2024-04-25T00:00:00.000000Z')";
            final String constants = " OR t IN '2024-04-20;1d' OR t = '2024-04-25T00:00:00.000000Z'";
            final ObjList<BindVariableTestSetter> binds = new ObjList<>(
                    service -> service.setVarchar(0, new Utf8String("2024-04-[01..02]")),
                    service -> service.setStr(0, "2024-04-05T00:00:00.000000Z"),
                    service -> service.setVarchar(0, new Utf8String("2024-04-[05..10]")),
                    service -> service.setVarchar(0, null),
                    service -> service.setStr(0, null)
            );
            final ObjList<String> kept = new ObjList<>("1,2,3,5,8,9", "3,4,5,8,9", "3,4,5,7,8,9", "3,5,6,8,9", "3,5,6,8,9");
            for (int negated = 0; negated < 2; negated++) {
                final boolean isNegated = negated == 1;
                final String sql = "SELECT id FROM x WHERE t " + (isNegated ? "NOT IN " : "IN ") + list;
                final ObjList<BindVarTuple> cases = new ObjList<>();
                for (int i = 0, n = binds.size(); i < n; i++) {
                    cases.add(BindVarTuple.ok("bind " + i, idsOf(kept.getQuick(i), 9, isNegated), binds.getQuick(i)));
                }
                cases.add(BindVarTuple.fails("not a timestamp", sql.indexOf("$1"), "inconvertible value: `abc` [VARCHAR -> TIMESTAMP]",
                        service -> service.setVarchar(0, new Utf8String("abc"))));
                assertQuery(sql).noLeakCheck().sizeMayVary().assertBinds(cases);
            }
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    for (int i = 0, n = binds.size(); i < n; i++) {
                        bindVariableService.clear();
                        binds.getQuick(i).assignBindVariables(bindVariableService);
                        assertSqlCursors("SELECT id FROM x WHERE t IN $1 OR t = u" + constants, "SELECT id FROM x WHERE t IN " + list);
                        assertSqlCursors("SELECT id FROM x WHERE NOT (t IN $1 OR t = u" + constants + ")", "SELECT id FROM x WHERE t NOT IN " + list);
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testNestedDateAndTimeLists() throws Exception {
        assertQuery("""
                SELECT
                    '2024-01-15T09:00:00'::TIMESTAMP IN '[2024-01-15,2024-01-16]T[09:00,14:30]:[00,30]' AS micro,
                    '2024-01-16T14:30:30.999999999'::TIMESTAMP_NS IN '[2024-01-15,2024-01-16]T[09:00,14:30]:[00,30]' AS nano,
                    '2024-01-16T14:30:31'::TIMESTAMP IN '[2024-01-15,2024-01-16]T[09:00,14:30]:[00,30]' AS outside
                """).expectSize().returns("""
                micro	nano	outside
                true	true	false
                """);
    }

    @Test
    public void testPrunedDatePointListKeepsVariableTextSemantics() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (id INT, dt DATE, s STRING, v VARCHAR)");
            execute("""
                    INSERT INTO test VALUES
                        (1, '2024-01-01T00:00:00.000Z', '2024-01-01', '2024-01-01'),
                        (2, '2024-01-01T00:00:00.001Z', '2024-01-01', '2024-01-01'),
                        (3, '2024-01-02T00:00:00.000Z', '2024-01-01', '2024-01-01'),
                        (4, NULL, NULL, NULL)
                    """);
            for (int type = 0; type < 2; type++) {
                final String column = type == 0 ? "s" : "v";
                for (int constantType = 0; constantType < 3; constantType++) {
                    final String suffix = switch (constantType) {
                        case 0 -> "::TIMESTAMP";
                        case 1 -> "::TIMESTAMP_NS";
                        default -> "";
                    };
                    final String impossible = "'2024-01-01T00:00:00.000500'" + suffix;
                    for (int order = 0; order < 3; order++) {
                        final String list = switch (order) {
                            case 0 -> column + ", " + impossible;
                            case 1 -> impossible + ", " + column;
                            default -> impossible + ", " + column + ", " + impossible;
                        };
                        assertQuery("SELECT id, dt IN (" + list + ") AS matched, dt NOT IN (" + list + ") AS not_matched FROM test ORDER BY id")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        id\tmatched\tnot_matched
                                        1\ttrue\tfalse
                                        2\tfalse\ttrue
                                        3\tfalse\ttrue
                                        4\ttrue\tfalse
                                        """);
                        assertQuery("SELECT id FROM test WHERE dt IN (" + list + ") ORDER BY id")
                                .noLeakCheck()
                                .returns("id\n1\n4\n");
                    }
                }
            }
        });
    }

    @Test
    public void testPrunedPointListKeepsBindVariableSemantics() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (id INT, ts TIMESTAMP)");
            execute("""
                    INSERT INTO test VALUES
                        (1, '2024-01-01T00:00:00'),
                        (2, '2024-01-01T12:00:00'),
                        (3, '2024-01-02T00:00:00'),
                        (4, NULL)
                    """);
            final ObjList<BindVarTuple> cases = new ObjList<>();
            final String firstDay = """
                    id\tmatched\tnot_matched
                    1\ttrue\tfalse
                    2\tfalse\ttrue
                    3\tfalse\ttrue
                    4\tfalse\ttrue
                    """;
            final String nullValue = """
                    id\tmatched\tnot_matched
                    1\tfalse\ttrue
                    2\tfalse\ttrue
                    3\tfalse\ttrue
                    4\ttrue\tfalse
                    """;
            cases.add(BindVarTuple.ok("string day", firstDay, service -> service.setStr(0, "2024-01-01")));
            cases.add(BindVarTuple.ok("varchar day", firstDay, service -> service.setVarchar(0, new Utf8String("2024-01-01"))));
            cases.add(BindVarTuple.ok("null string", nullValue, service -> service.setStr(0, null)));
            cases.add(BindVarTuple.ok("null varchar", nullValue, service -> service.setVarchar(0, null)));
            cases.add(BindVarTuple.ok("second day", """
                            id\tmatched\tnot_matched
                            1\tfalse\ttrue
                            2\tfalse\ttrue
                            3\ttrue\tfalse
                            4\tfalse\ttrue
                            """,
                    service -> service.setStr(0, "2024-01-02")));
            for (int type = 0; type < 2; type++) {
                final String parameter = type == 0 ? "$1" : "$1::VARCHAR";
                for (int constantType = 0; constantType < 3; constantType++) {
                    final String suffix = switch (constantType) {
                        case 0 -> "::TIMESTAMP_NS";
                        case 1 -> "::VARCHAR";
                        default -> "";
                    };
                    final String list = parameter + ", '2024-01-01T00:00:00.000000001'" + suffix;
                    assertQuery("SELECT id, ts IN (" + list + ") AS matched, ts NOT IN (" + list + ") AS not_matched FROM test ORDER BY id")
                            .noLeakCheck()
                            .expectSize()
                            .assertBinds(cases);
                }
            }
        });
    }

    @Test
    public void testPrunedPointListKeepsConstantTextSemantics() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (id INT, ts TIMESTAMP)");
            execute("""
                    INSERT INTO test VALUES
                        (1, '2024-01-01T00:00:00'),
                        (2, '2024-01-01T12:00:00'),
                        (3, '2024-01-02T00:00:00'),
                        (4, NULL)
                    """);
            execute("CREATE TABLE designated AS (SELECT * FROM test WHERE ts IS NOT NULL) TIMESTAMP(ts) PARTITION BY DAY");
            final ObjList<String> values = new ObjList<>(
                    "'2024-01-01'",
                    "'2024-01-01'::VARCHAR",
                    "concat('2024-01-', '01')",
                    "concat('2024-01-', '01')::VARCHAR",
                    "NULL::STRING",
                    "NULL::VARCHAR",
                    "'2024-01-01;1d'",
                    "'2024-01-01;1d'::VARCHAR",
                    "concat('2024-01-', '02')",
                    "concat('2024-01-', '02')::VARCHAR"
            );
            for (int value = 0; value < values.size(); value++) {
                final boolean isNull = value == 4 || value == 5;
                final boolean isInterval = value == 6 || value == 7;
                final boolean isSecondDay = value >= 8;
                final String expected = "id\tmatched\tnot_matched\n"
                        + "1\t" + !(isNull || isSecondDay) + '\t' + (isNull || isSecondDay) + '\n'
                        + "2\t" + isInterval + '\t' + !isInterval + '\n'
                        + "3\t" + isSecondDay + '\t' + !isSecondDay + '\n'
                        + "4\t" + isNull + '\t' + !isNull + '\n';
                for (int order = 0; order < 2; order++) {
                    final String impossible = "'2024-01-01T00:00:00.000000001'";
                    final String list = order == 0 ? values.getQuick(value) + ", " + impossible : impossible + ", " + values.getQuick(value);
                    assertQuery("SELECT id, ts IN (" + list + ") AS matched, ts NOT IN (" + list + ") AS not_matched FROM test ORDER BY id")
                            .noLeakCheck()
                            .expectSize()
                            .returns(expected);
                    assertQuery("SELECT id FROM test WHERE ts IN (" + list + ") ORDER BY id")
                            .noLeakCheck()
                            .sizeMayVary()
                            .returns(isNull ? "id\n4\n" : isInterval ? "id\n1\n2\n" : isSecondDay ? "id\n3\n" : "id\n1\n");
                    assertQuery("SELECT id FROM designated WHERE ts IN (" + list + ") ORDER BY id")
                            .noLeakCheck()
                            .sizeMayVary()
                            .returns(isNull ? "id\n" : isInterval ? "id\n1\n2\n" : isSecondDay ? "id\n3\n" : "id\n1\n");
                }
            }
        });
    }

    @Test
    public void testPrunedPointListKeepsVariableTextSemantics() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (id INT, ts TIMESTAMP, s STRING, v VARCHAR)");
            execute("""
                    INSERT INTO test VALUES
                        (1, '2024-01-01T00:00:00', '2024-01-01', '2024-01-01'),
                        (2, '2024-01-01T12:00:00', '2024-01-01', '2024-01-01'),
                        (3, '2024-01-02T00:00:00', '2024-01-01', '2024-01-01'),
                        (4, NULL, NULL, NULL)
                    """);
            final int oldJitMode = sqlExecutionContext.getJitMode();
            final boolean isParallelFilterEnabled = sqlExecutionContext.isParallelFilterEnabled();
            try {
                for (int mode = 0; mode < 3; mode++) {
                    sqlExecutionContext.setParallelFilterEnabled(mode > 0);
                    sqlExecutionContext.setJitMode(mode == 2 ? SqlJitMode.JIT_MODE_ENABLED : SqlJitMode.JIT_MODE_DISABLED);
                    for (int type = 0; type < 2; type++) {
                        final String column = type == 0 ? "s" : "v";
                        for (int constantType = 0; constantType < 3; constantType++) {
                            final String suffix = switch (constantType) {
                                case 0 -> "::TIMESTAMP_NS";
                                case 1 -> "::VARCHAR";
                                default -> "";
                            };
                            final String impossible = "'2024-01-01T00:00:00.000000001'" + suffix;
                            for (int order = 0; order < 3; order++) {
                                final String list = switch (order) {
                                    case 0 -> column + ", " + impossible;
                                    case 1 -> impossible + ", " + column;
                                    default -> impossible + ", " + column + ", " + impossible + ", " + impossible;
                                };
                                assertQuery("SELECT id, ts IN (" + list + ") AS matched, ts NOT IN (" + list + ") AS not_matched FROM test ORDER BY id")
                                        .noLeakCheck()
                                        .expectSize()
                                        .returns("""
                                                id\tmatched\tnot_matched
                                                1\ttrue\tfalse
                                                2\tfalse\ttrue
                                                3\tfalse\ttrue
                                                4\ttrue\tfalse
                                                """);
                                assertQuery("SELECT id FROM test WHERE ts IN (" + list + ") ORDER BY id")
                                        .noLeakCheck()
                                        .returns("id\n1\n4\n");
                                assertQuery("SELECT id FROM test WHERE ts NOT IN (" + list + ") ORDER BY id")
                                        .noLeakCheck()
                                        .returns("id\n2\n3\n");
                            }
                        }
                        // NULL text searches NULL, as NULL text that does not vary by row does
                        assertQuery("SELECT id FROM test WHERE ts IN (" + column + ") ORDER BY id")
                                .noLeakCheck()
                                .returns("id\n1\n2\n4\n");
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(oldJitMode);
                sqlExecutionContext.setParallelFilterEnabled(isParallelFilterEnabled);
            }
        });
    }

    @Test
    public void testRuntimeListSearchesTheIntervalsOfItsTextElements() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (id INT, d DATE, t TIMESTAMP, n TIMESTAMP_NS, u TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO x VALUES
                        (1, '2024-03-04T10:00:00.000Z', '2024-03-04T10:00:00.000Z', '2024-03-04T10:00:00.000Z', NULL, '2024-03-04T10:00:00.000Z'),
                        (2, '2024-03-05T10:00:00.000Z', '2024-03-05T10:00:00.000Z', '2024-03-05T10:00:00.000Z', NULL, '2024-03-05T10:00:00.000Z'),
                        (3, '2024-03-09T10:00:00.000Z', '2024-03-09T10:00:00.000Z', '2024-03-09T10:00:00.000Z', '2024-03-09T10:00:00.000Z', '2024-03-09T10:00:00.000Z'),
                        (4, '2024-03-11T10:00:00.000Z', '2024-03-11T10:00:00.000Z', '2024-03-11T10:00:00.000Z', NULL, '2024-03-11T10:00:00.000Z'),
                        (5, '2024-04-02T10:00:00.000Z', '2024-04-02T10:00:00.000Z', '2024-04-02T10:00:00.000Z', NULL, '2024-04-02T10:00:00.000Z'),
                        (6, NULL, NULL, NULL, NULL, '2024-05-01T00:00:00.000Z')
                    """);
            // constant elements beside a parameter, and the ids they keep: in a list, a year, a month and a week are
            // the instants they start at, while brackets, a day filter and a duration spell intervals
            final String[] lists = {
                    "'2024', '2024-03', '2024-W10'",
                    "'2024-03-[04..05]'",
                    "'2024-03#Mon'",
                    "'2024-03-09;1d'",
                    "'2024-03-[04..05]', '2024-03#Mon'::VARCHAR, '2024-03-09;1d'::SYMBOL"
            };
            final String[] listIds = {"", "1,2", "1,4", "3", "1,2,3,4"};
            // the text a parameter binds: an instant, NULL, intervals, a month, which in a list is the instant it starts at, a
            // day filter, an epoch number in the column's unit, and a PostgreSQL date with a zone name
            final String[] parameterTypes = {"STRING", "VARCHAR", "NULL", "INTERVAL", "MONTH", "DAY_FILTER", "EPOCH", "ZONE"};
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    for (String column : new String[]{"d", "t", "n", "ts"}) {
                        for (int i = 0; i < lists.length; i++) {
                            for (String parameterType : parameterTypes) {
                                // the parameter, the literal it stands for, and the id it keeps
                                bindVariableService.clear();
                                final String literal;
                                final String parameterId;
                                switch (parameterType) {
                                    case "STRING" -> {
                                        bindVariableService.setStr(0, "2024-04-02T10:00:00.000Z");
                                        literal = "'2024-04-02T10:00:00.000Z'";
                                        parameterId = "5";
                                    }
                                    case "VARCHAR" -> {
                                        bindVariableService.setVarchar(0, new Utf8String("2024-04-02T10:00:00.000Z"));
                                        literal = "'2024-04-02T10:00:00.000Z'::VARCHAR";
                                        parameterId = "5";
                                    }
                                    case "INTERVAL" -> {
                                        bindVariableService.setVarchar(0, new Utf8String("2024-04-[01..02]"));
                                        literal = "'2024-04-[01..02]'::VARCHAR";
                                        parameterId = "5";
                                    }
                                    case "MONTH" -> {
                                        bindVariableService.setStr(0, "2024-04");
                                        literal = "'2024-04'";
                                        parameterId = "";
                                    }
                                    case "DAY_FILTER" -> {
                                        bindVariableService.setStr(0, "2024-04#Tue");
                                        literal = "'2024-04#Tue'";
                                        parameterId = "5";
                                    }
                                    case "EPOCH" -> {
                                        // 2024-04-02T10:00:00Z
                                        final String epoch = switch (column) {
                                            case "d" -> "1712052000000";
                                            case "n" -> "1712052000000000000";
                                            default -> "1712052000000000";
                                        };
                                        bindVariableService.setStr(0, epoch);
                                        literal = "'" + epoch + "'";
                                        parameterId = "5";
                                    }
                                    case "ZONE" -> {
                                        bindVariableService.setStr(0, "2024-04-02 10:00:00UTC");
                                        literal = "'2024-04-02 10:00:00UTC'";
                                        parameterId = "5";
                                    }
                                    default -> {
                                        // only the designated timestamp holds no NULL
                                        bindVariableService.setStr(0, null);
                                        literal = "NULL";
                                        parameterId = column.equals("ts") ? "" : "6";
                                    }
                                }
                                final String in = "SELECT id FROM x WHERE " + column + " IN (" + lists[i] + ", $1) ORDER BY id";
                                assertQuery(in).noLeakCheck().sizeMayVary().returns(ids(listIds[i], parameterId, false));
                                assertSqlCursors(in.replace("$1", literal), in);
                                final String notIn = "SELECT id FROM x WHERE " + column + " NOT IN (" + lists[i] + ", $1) ORDER BY id";
                                assertQuery(notIn).noLeakCheck().sizeMayVary().returns(ids(listIds[i], parameterId, true));
                                assertSqlCursors(notIn.replace("$1", literal), notIn);
                                // interval extraction leaves a union with a list that holds a parameter to the filter, over
                                // the designated timestamp too
                                final String union = "SELECT id FROM x WHERE " + column + " IN (" + lists[i] + ", $1) OR " + column
                                        + " IN '2024-03-11' ORDER BY id";
                                assertQuery(union).noLeakCheck().sizeMayVary()
                                        .withPlanContaining("Frame forward scan on: x")
                                        .returns(ids(listIds[i] + ",4", parameterId, false));
                                assertSqlCursors(union.replace("$1", literal), union);
                            }
                            // text that spells neither an instant nor intervals fails at the parameter, naming the key's
                            // type, non-ASCII text included, and so does a date variable, which only a single interval
                            // text reads, as a literal element does
                            for (String text : new String[]{"abc", "$today", "äö"}) {
                                for (String textType : new String[]{"STRING", "VARCHAR"}) {
                                    bindVariableService.clear();
                                    if (textType.equals("STRING")) {
                                        bindVariableService.setStr(0, text);
                                    } else {
                                        bindVariableService.setVarchar(0, new Utf8String(text));
                                    }
                                    final String sql = "SELECT id FROM x WHERE " + column + " IN (" + lists[i] + ", $1)";
                                    assertExceptionNoLeakCheck(sql, sql.indexOf("$1"), "inconvertible value: `" + text + "` [" + textType + " -> "
                                            + (column.equals("n") ? "TIMESTAMP_NS]" : column.equals("d") ? "DATE]" : "TIMESTAMP]"));
                                }
                            }
                        }
                        // an element that varies by row reads as an instant beside the intervals of the text
                        if (!column.equals("ts")) {
                            final String in = column + " IN ('2024-03-[04..05]', u)";
                            assertQuery("SELECT id FROM x WHERE " + in + " ORDER BY id").noLeakCheck().returns("id\n1\n2\n3\n6\n");
                            assertSqlCursors("SELECT id FROM x WHERE " + column + " IN '2024-03-[04..05]' OR " + column + " = u ORDER BY id",
                                    "SELECT id FROM x WHERE " + in + " ORDER BY id");
                            assertQuery("SELECT id FROM x WHERE NOT " + in + " ORDER BY id").noLeakCheck().returns("id\n4\n5\n");
                            assertQuery("SELECT id FROM x WHERE " + column + " NOT IN ('2024-03-[04..05]', u) ORDER BY id").noLeakCheck()
                                    .returns("id\n4\n5\n");
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testRuntimeTextElementFailsLikeComparison() throws Exception {
        assertQuery("SELECT * FROM test WHERE ts = $1")
                .ddl("CREATE TABLE test AS (SELECT timestamp_sequence(0, 1000) ts FROM long_sequence(3))")
                .assertBinds(timestampTextCases(30, false));
        assertQuery("SELECT * FROM test WHERE ts IN ($1, '1970-01-01T00:00:00.009000Z')")
                .assertBinds(timestampTextCases(32, false));
        assertQuery("SELECT * FROM test WHERE ts = $1")
                .assertBinds(timestampTextCases(30, true));
        assertQuery("SELECT * FROM test WHERE ts IN ($1, '1970-01-01T00:00:00.009000Z')")
                .assertBinds(timestampTextCases(32, true));
        assertQuery("SELECT * FROM test WHERE ts IN ('abc' || ts::string, 100::timestamp)")
                .fails(38, "inconvertible value: `abc1970-01-01T00:00:00.000000Z` [STRING -> TIMESTAMP]");
    }

    @Test
    public void testStatefulTextElementEvaluatedOncePerRow() throws Exception {
        assertMemoryLeak(() -> {
            final String expected = """
                    x
                    1
                    2
                    3
                    4
                    """;
            assertQuery("SELECT x FROM long_sequence(4) WHERE (x - 1)::timestamp IN (timestamp_sequence(0, 1)::varchar, 100::timestamp)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT x FROM long_sequence(4) WHERE (x - 1)::timestamp IN (timestamp_sequence(0, 1)::string, 100::timestamp)")
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testTypedNullTextListElements() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (id INT, dt DATE, ts TIMESTAMP, tn TIMESTAMP_NS)");
            execute("INSERT INTO test VALUES (1, NULL, NULL, NULL), (2, 0, 0, 0), (3, 1, 1, 1)");
            final ObjList<String> columns = new ObjList<>("dt", "ts", "tn");
            final ObjList<String> types = new ObjList<>("STRING", "VARCHAR", "SYMBOL");
            for (int column = 0; column < columns.size(); column++) {
                for (int type = 0; type < types.size(); type++) {
                    for (int order = 0; order < 2; order++) {
                        final String nullValue = "NULL::" + types.getQuick(type);
                        final String list = order == 0 ? nullValue + ", 0" : "0, " + nullValue;
                        final String value = columns.getQuick(column);
                        assertQuery("SELECT id, " + value + " IN (" + list + ") matched, "
                                + value + " NOT IN (" + list + ") not_matched FROM test ORDER BY id")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        id\tmatched\tnot_matched
                                        1\ttrue\tfalse
                                        2\ttrue\tfalse
                                        3\tfalse\ttrue
                                        """);
                        final String invalidList = order == 0 ? nullValue + ", NULL::INTERVAL" : "NULL::INTERVAL, " + nullValue;
                        final String sql = "SELECT " + value + " IN (" + invalidList + ") FROM test";
                        assertQuery(sql).fails(sql.indexOf("::INTERVAL"), "cannot compare TIMESTAMP with type INTERVAL");
                    }
                }
            }
        });
    }

    @Test
    public void testMalformedUtf8VarcharDoesNotTruncateToTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, vc VARCHAR)");
            final byte[] raw = "2024-01-10\u0000".getBytes(StandardCharsets.US_ASCII);
            raw[raw.length - 1] = (byte) 0xE9;
            final Utf8String malformed = new Utf8String(raw, false);
            try (TableWriter w = newOffPoolWriter("t")) {
                TableWriter.Row r = w.newRow();
                r.putTimestamp(0, 1_704_844_800_000_000L);
                r.putVarchar(1, malformed);
                r.append();
                w.commit();
            }

            // Strict column path: malformed "2024-01-10\xE9" must fail rather than truncating to "2024-01-10".
            assertQuery("SELECT ts FROM t WHERE ts IN (vc, '2023-01-01')")
                    .noLeakCheck()
                    .fails("SELECT ts FROM t WHERE ts IN (".length(), "inconvertible value: `2024-01-10\\xE9` [VARCHAR -> TIMESTAMP]");

            // Strict bind-variable path: malformed UTF-8 must fail with inconvertible value.
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.fails(
                    "malformed utf8 varchar",
                    "SELECT ts FROM t WHERE ts IN (".length(),
                    "inconvertible value: `2024-01-10\\xE9` [VARCHAR -> TIMESTAMP]",
                    bvs -> bvs.setVarchar(0, malformed)
            ));
            assertQuery("SELECT ts FROM t WHERE ts IN ($1, '2023-01-01')")
                    .noLeakCheck()
                    .assertBinds(cases);

            // Lenient policy variant: malformed UTF-8 must read as NULL and must not match 2024-01-10.
            final ObjList<Function> args = new ObjList<>();
            args.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            args.add(new VarcharFunction() {
                @Override
                public Utf8Sequence getVarcharA(Record rec) {
                    return malformed;
                }

                @Override
                public Utf8Sequence getVarcharB(Record rec) {
                    return malformed;
                }
            });
            args.add(new StrConstant("2023-01-01"));
            final IntList positions = new IntList();
            positions.add(0);
            positions.add(10);
            positions.add(20);
            final Function lenientFn = new InTimestampTimestampFunctionFactory()
                    .getPolicyVariant()
                    .newInstance(0, args, positions, configuration, sqlExecutionContext);
            lenientFn.init(null, sqlExecutionContext);
            final Record rec = new Record() {
                @Override
                public long getTimestamp(int col) {
                    return 1_704_844_800_000_000L;
                }
            };
            Assert.assertFalse("lenient policy variant must not match truncated timestamp prefix", lenientFn.getBool(rec));
        });
    }

    @Test
    public void testNowInTickExprWithDateVariableReevaluatesOnCachedExecution() throws Exception {
        assertMemoryLeak(() -> {
            // T1 = 1_000_000_000 micros (1000 seconds since epoch)
            long t1 = 1_000_000_000L;
            setCurrentMicros(t1);

            // Compile the query once; the factory will be reused (cached)
            try (RecordCursorFactory factory = select(
                    "SELECT 1 AS v FROM long_sequence(1) WHERE now() IN '$now-100s..$now'"
            )) {
                // First execution: now() == T1, interval is [T1-100s, T1] — should match
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue("first execution should return a row", cursor.hasNext());
                }

                // Advance now by 200 seconds (well past the first interval)
                long t2 = t1 + 200_000_000L;
                setCurrentMicros(t2);

                // Second execution with the same factory: now() == T2,
                // interval must re-evaluate to [T2-100s, T2] — should still match
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue("second execution should return a row after now() advances", cursor.hasNext());
                }
            }
        });
    }

    // The ids of the six rows the list keeps, or, when negated, those it does not keep, see
    // testRuntimeListSearchesTheIntervalsOfItsTextElements.
    private static String ids(String listIds, String parameterId, boolean isNegated) {
        final StringBuilder ids = new StringBuilder("id\n");
        for (int id = 1; id <= 6; id++) {
            final String text = Integer.toString(id);
            final boolean isKept = parameterId.equals(text) || (',' + listIds + ',').contains(',' + text + ',');
            if (isKept != isNegated) {
                ids.append(id).append('\n');
            }
        }
        return ids.toString();
    }

    // The ids of the rows 1 to count that the comma-separated kept ids name, or, when negated, those they do not name.
    private static String idsOf(String kept, int count, boolean isNegated) {
        final StringBuilder ids = new StringBuilder("id\n");
        for (int id = 1; id <= count; id++) {
            if ((',' + kept + ',').contains(',' + Integer.toString(id) + ',') != isNegated) {
                ids.append(id).append('\n');
            }
        }
        return ids.toString();
    }

    private static ObjList<BindVarTuple> timestampTextCases(int errorPosition, boolean isVarchar) {
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "timestamp text",
                """
                        ts
                        1970-01-01T00:00:00.001000Z
                        """,
                bindVariableService -> {
                    if (isVarchar) {
                        bindVariableService.setVarchar(0, new Utf8String("1970-01-01T00:00:00.001000Z"));
                    } else {
                        bindVariableService.setStr(0, "1970-01-01T00:00:00.001000Z");
                    }
                }
        ));
        cases.add(BindVarTuple.fails(
                "not a timestamp",
                errorPosition,
                isVarchar ? "inconvertible value: `abc` [VARCHAR -> TIMESTAMP]" : "inconvertible value: `abc` [STRING -> TIMESTAMP]",
                bindVariableService -> {
                    if (isVarchar) {
                        bindVariableService.setVarchar(0, new Utf8String("abc"));
                    } else {
                        bindVariableService.setStr(0, "abc");
                    }
                }
        ));
        return cases;
    }
}
