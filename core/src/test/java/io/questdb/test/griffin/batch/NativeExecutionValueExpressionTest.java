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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.FlatArrayView;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.griffin.QueryEngine;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

/**
 * Tests the sets, the choices, the random functions and the values of an execution of the Rust expression engine:
 * constants, bind variables, scalar sub-queries, clocks and the functions of the server.
 */
public class NativeExecutionValueExpressionTest extends AbstractCairoTest {
    private static final String COLUMNS = "o, b, h, c, i, j, l, d, ts, tn, f, g, p, u, w, s, v, y, m";
    /**
     * The values of each column, which the rows take with a stride of their own.
     */
    private static final String[][] VALUES = {
            {"true", "false"},
            {"0", "1", "5", "-1", "127", "-128"},
            {"0", "1", "5", "-1", "32767", "-32768"},
            {"NULL", "'a'", "'b'", "'\u0436'", "'5'"},
            {"NULL", "0", "1", "5", "-1", "2147483647", "-2147483647"},
            {"5", "0", "NULL", "-1", "1", "7"},
            {"NULL", "0", "1", "5", "-1", "9223372036854775807", "-9223372036854775807", "4294967296"},
            {"NULL", "0", "1000", "-1", "1577836800000"},
            {"'1970-01-01T00:00:00.000000Z'", "'2020-01-01T00:00:00.000000Z'", "'2020-01-01T00:00:00.000001Z'", "'1969-12-31T23:59:59.999999Z'", "NULL"},
            {"'1970-01-01T00:00:00.000000000Z'", "'2020-01-01T00:00:00.000000001Z'", "'2020-01-01T00:00:00.000001Z'", "NULL"},
            {"NULL", "0", "-0.0", "1.5", "0.1", "'Infinity'::FLOAT", "'-Infinity'::FLOAT", "5"},
            {"NULL", "0", "-0.0", "1.5", "1.50000000001", "0.1", "'Infinity'::DOUBLE", "'-Infinity'::DOUBLE", "5", "1e300", "4.9e-324"},
            {"NULL", "'1.2.3.4'", "'255.255.255.255'", "'0.0.0.1'", "'10.0.0.1'"},
            {"NULL", "'11111111-2222-3333-4444-555555555555'", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "'00000000-0000-0000-0000-000000000001'"},
            {"NULL", "0x01", "0x0000000000000001000000000000000200000000000000030000000000000004", "0x00"},
            {"NULL", "''", "'a'", "'ab'", "'5'", "'a longer text, past any prefix'", "'\u0436'"},
            {"NULL", "'ab'", "''", "'a'", "'5'", "'a longer text, past any prefix'", "'\u0436'"},
            {"NULL", "'a'", "'ab'", "''", "'5'", "'\u0436'"},
            {"NULL", "0", "1.25m", "-3.50m", "99999.99m"},
    };

    @Test
    public void testBetweenSubQueries() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE q (i INT, t TIMESTAMP, n TIMESTAMP_NS)");
            execute("INSERT INTO q VALUES (1, '2024-02-29', '2024-02-29'), (2, NULL, NULL), (3, '2024-03-01', '2024-03-01T00:00:00.000000001Z')");
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, "i, t, n", "q");
            x.assertValues("t BETWEEN (SELECT min(t) FROM q) AND '2024-02-29T01'", "true", "false", "false");
            x.assertValues("n BETWEEN (SELECT min(t) FROM q) AND (SELECT max(t) FROM q)", "true", "false", "false");
            x.assertValues("n BETWEEN (SELECT max(n) FROM q) AND (SELECT min(t) FROM q)", "true", "false", "true");
            x.assertValues("t NOT BETWEEN (SELECT max(n) FROM q) AND (SELECT min(n) FROM q)", "false", "true", "false");
            x.assertValues("t BETWEEN (SELECT NULL::TIMESTAMP) AND (SELECT max(t) FROM q)", "false", "false", "false");
            x.assertValues("t BETWEEN (SELECT t FROM q WHERE i > 5) AND (SELECT max(t) FROM q)", "false", "false", "false");
            x.assertValues("CASE WHEN i > 1 THEN t BETWEEN (SELECT min(t) FROM q) AND (SELECT max(t) FROM q) ELSE i = 1 END", "true", "false", "true");
        });
    }

    @Test
    public void testChoices() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "x");
            // a key of each type: one that meets each WHEN, NULL, and none
            for (String[] key : new String[][]{
                    {"o", "true", "false"},
                    {"b", "0", "5", "-1", "1000"},
                    {"h", "0", "5", "-1", "100000"},
                    {"c", "'a'", "'5'", "NULL"},
                    {"i", "0", "5", "NULL", "-1", "3000000000"},
                    {"l", "0", "5", "NULL", "4294967296"},
                    {"d", "0::DATE", "1000::DATE", "NULL", "'2020-01-01'"},
                    {"ts", "0::TIMESTAMP", "'2020-01-01'", "NULL"},
                    {"tn", "0::TIMESTAMP_NS", "'2020-01-01T00:00:00.000001Z'", "NULL"},
                    {"f", "0", "1.5", "5", "NULL"},
                    {"g", "0", "1.5", "5", "NULL", "0.1"},
                    {"p", "'1.2.3.4'::IPv4", "'0.0.0.1'::IPv4"},
                    {"m", "0", "5", "NULL", "0.25m", "-1.5m"},
                    {"s", "'a'", "''", "NULL", "'a longer text, past any prefix'"},
                    {"v", "'a'", "''", "NULL", "'a longer text, past any prefix'"},
                    {"y", "'a'", "''", "NULL", "'missing'"},
            }) {
                final StringSink whens = new StringSink();
                for (int i = 1; i < key.length; i++) {
                    whens.put(" WHEN ").put(key[i]).put(" THEN ").put(i);
                    x.compare("CASE " + key[0] + whens + " END, CASE " + key[0] + whens + " ELSE i END");
                }
                x.compare("CASE " + key[0] + whens + " WHEN " + key[1] + " THEN 100 ELSE -1 END");
            }
            x.compare("CASE u WHEN '11111111-2222-3333-4444-555555555555'::UUID THEN 1 WHEN NULL THEN 2 ELSE i END");
            x.compare("CASE u WHEN NULL THEN 1 ELSE 2 END");
            // WHEN values that are no key of the type, which the key compares with one by one between those that are
            x.compare("CASE i WHEN 0 THEN 1 WHEN 1.5 THEN 2 WHEN 5.0 THEN 3 WHEN -1 THEN 4 ELSE 5 END");
            x.compare("CASE l WHEN 5.0 THEN 1 WHEN 0 THEN 2 WHEN 0.5 THEN 3 END, CASE i WHEN 5.0 THEN j WHEN 0.5 THEN l END");
            // the values a choice carries
            for (String value : COLUMNS.split(", ")) {
                x.compare("CASE i WHEN 0 THEN " + value + " WHEN 5 THEN NULL WHEN NULL THEN " + value + " END");
            }
            x.compare("CASE i WHEN 0 THEN s WHEN 5 THEN 'five' WHEN 1 THEN y::STRING ELSE v::STRING END");
            x.compare("CASE i WHEN 0 THEN j + 1 WHEN 5 THEN CASE j WHEN 5 THEN l WHEN 0 THEN -l END ELSE l * 2 END");
            // a WHEN no key of the type has, an operand that varies, and a key that is constant
            x.compare("CASE i WHEN j THEN 'j' WHEN 5 THEN 'five' WHEN l THEN 'l' ELSE 'none' END, CASE 5 WHEN i THEN 1 WHEN j THEN 2 END");
            x.compare("CASE 5 WHEN 5 THEN i WHEN 6 THEN j END, CASE NULL WHEN 5 THEN i ELSE j END, CASE i WHEN NULL THEN 1 END");
            // the branch of another key fails, and is not run
            final NativeExpressionComparison decimals = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "x");
            decimals.compare("5::DECIMAL(5, 2) / m");
            decimals.compare("CASE i WHEN 0 THEN 1::DECIMAL(5, 2) WHEN NULL THEN 2::DECIMAL(5, 2) ELSE 5::DECIMAL(5, 2) / m END");
            decimals.compare("CASE WHEN m = 0 THEN 1::DECIMAL(5, 2) ELSE 5::DECIMAL(5, 2) / m END");
        });
    }

    /**
     * The keys of a CASE of many words, among them pairs that differ in one word alone or have the same exclusive or.
     */
    @Test
    public void testChoicesOfWideKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wide (u UUID, w LONG256)");
            execute("""
                    INSERT INTO wide VALUES
                    ('11111111-2222-3333-4444-555555555555', '0x01'),
                    ('44444444-5555-5555-1111-111122223333', '0x0000000000000000000000000000000000000000000000010000000000000000'),
                    ('44445555-5555-5555-1111-111122223333', '0x0000000000000001000000000000000000000000000000000000000000000000'),
                    (NULL, NULL),
                    ('00000000-0000-0000-0000-000000000000', '0x00'),
                    ('11111111-2222-3333-4444-555555555556', '0x02')
                    """);
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, "u, w", "wide");
            x.assertValues("CASE u WHEN '44445555-5555-5555-1111-111122223333'::UUID THEN 1 WHEN '11111111-2222-3333-4444-555555555555'::UUID THEN 2 WHEN NULL THEN 3"
                    + " WHEN '00000000-0000-0000-0000-000000000000' THEN 4 ELSE 6 END", "2", "6", "1", "3", "4", "6");
            x.assertValues("CASE u WHEN '11111111-2222-3333-4444-555555555555' THEN 1 WHEN '11111111-2222-3333-4444-555555555556' THEN 2 END",
                    "1", "-2147483648", "-2147483648", "-2147483648", "-2147483648", "2");
            x.assertValues("CASE w WHEN '0x01'::LONG256 THEN 1 WHEN '0x0000000000000001000000000000000000000000000000000000000000000000'::LONG256 THEN 2 WHEN NULL THEN 3 WHEN '0x00'::LONG256 THEN 4 ELSE 5 END",
                    "1", "5", "2", "3", "4", "5");
            x.assertValues("CASE w WHEN NULL THEN 1 ELSE 2 END", "2", "2", "2", "1", "2", "2");
            // texts that spell no key
            x.compare("CASE u WHEN 'no uuid' THEN 1 WHEN '11111111-2222-3333-4444-555555555555' THEN 2 ELSE 3 END");
        });
    }

    @Test
    public void testClocksAndSessionValues() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            setCurrentMicros(1_600_000_000_123_456L);
            try {
                final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "x");
                x.compare("now(), now_ns(), now() = ts, now()::LONG + l");
                x.compare("dateadd('d', 1, now())");
                x.compare("systimestamp(), systimestamp_ns(), systimestamp() > ts, CASE WHEN i > 0 THEN systimestamp() ELSE ts END");
                x.compare("current_user(), session_user(), current_user() = s, coalesce(s, current_user()), length(current_user())");
                x.compare("pg_postmaster_start_time(), pg_postmaster_start_time() = ts");
                x.compare("today(), tomorrow(), yesterday()");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testCursors() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "x");
            x.compare("i + (SELECT max(j) FROM x), coalesce(i, (SELECT max(j) FROM x)), (SELECT max(s) FROM x), (SELECT 1 WHERE false)");
            for (String[] pair : new String[][]{
                    {"ts", "SELECT max(ts) FROM x"}, {"ts", "SELECT max(tn) FROM x"}, {"tn", "SELECT max(tn) FROM x"},
                    {"ts", "SELECT '2020-01-01T00:00:00.000001Z'"}, {"ts", "SELECT '2020-01-01T00:00:00.000000500Z'"},
                    {"ts", "SELECT '2020-01-01'::VARCHAR"}, {"tn", "SELECT '2020-01-01T00:00:00.000001Z'"},
                    {"ts", "SELECT NULL::TIMESTAMP"}, {"ts", "SELECT NULL::STRING"}, {"ts", "SELECT 'no time'"},
                    {"ts", "SELECT ts FROM x WHERE i > 1000000000000"},
                    {"s", "SELECT 'ab'"}, {"s", "SELECT NULL::STRING"}, {"s", "SELECT y FROM x WHERE y = 'a' LIMIT 1"},
                    {"i", "SELECT max(j) FROM x"}, {"l", "SELECT max(j) FROM x"}, {"g", "SELECT 1.5"}, {"g", "SELECT max(j) FROM x"},
                    {"i", "SELECT NULL::INT"}, {"g", "SELECT NULL::DOUBLE"}, {"f", "SELECT 1.5"}, {"l", "SELECT 0::LONG"},
            }) {
                for (String operator : new String[]{"=", "!=", "<", "<=", ">", ">="}) {
                    x.compare(pair[0] + ' ' + operator + " (" + pair[1] + "), (" + pair[1] + ") " + operator + ' ' + pair[0]);
                }
            }
            x.compare("y IN (SELECT s FROM x WHERE i > 0), y NOT IN (SELECT v FROM x WHERE i > 0)");
        });
    }

    @Test
    public void testServerCalls() throws Exception {
        // Java computes the columns that call the server, and beside them those that draw random values; Rust the others
        assertMemoryLeak(() -> {
            createTable();
            // no query has these ids
            final String call = "cancel_query(l + 1_000_000_000)";
            // true without a call for some rows, and false after one for the others
            final String choice = "(i > 5 OR " + call + ")";
            final String[][] projections = {
                    {"dump_thread_stacks(), dump_memory_usage(), i + 1", expectedServerCallRows(0)},
                    // only the rows that reach the call make it
                    {"CASE WHEN i > 1000 THEN dump_memory_usage() ELSE o END, i > 1000 AND dump_memory_usage()", expectedServerCallRows(1)},
                    {"l, " + call + ", l * 2, " + choice, expectedServerCallRows(2)},
                    {"CASE WHEN l > 1000 THEN " + call + " END, cancel_query(1_000_000_000), length(s)", expectedServerCallRows(3)},
                    // texts, a symbol and a decimal around a call
                    {"CASE WHEN " + choice + " THEN 'x' ELSE s END, CASE WHEN " + choice + " THEN NULL ELSE y END, concat(v, " + call + ")", expectedServerCallRows(4)},
                    {"CASE WHEN " + choice + " THEN NULL ELSE m END + 1m, m + 1m", expectedServerCallRows(5)},
                    // the draws of a row alternate with its calls
                    {"rnd_int(), " + call + ", rnd_double(), i + 1, CASE WHEN i > 0 THEN rnd_long() END, rnd_symbol('a', 'b', NULL)", expectedServerCallRows(6)},
                    // a value that fails before and after the call
                    {"c::INT, " + call + ", CASE WHEN " + choice + " THEN 0 ELSE c::INT END", "error: inconvertible value: b [CHAR -> INT]\n"}
            };
            for (String[] projection : projections) {
                assertBatchRows("SELECT " + projection[0] + " FROM x WHERE i > 0", projection[1]);
            }
            assertBatchRows("SELECT i FROM x WHERE " + choice, expectedServerCallChoiceFilter());
            assertBatchRows("SELECT " + choice + " k, count(), sum(i) FROM x ORDER BY k", expectedServerCallGroupBy());
            assertBatchRows("SELECT rnd_int(), dump_memory_usage() FROM x WHERE i > 0 LIMIT 3", expectedServerCallRndLimit3());
            // a flush succeeds until its queue is full
            assertBatchRows("SELECT flush_query_cache(), reload_config(), i FROM x LIMIT 1", "true\tfalse\tnull\n");
        });
    }

    @Test
    public void testLateralLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "x");
            x.compare("__lateral_limit(l, 7), __lateral_limit(i, 9223372036854775807), __lateral_limit(l - 1, 0) >= 0");
            x.compare("CASE WHEN l >= 0 THEN __lateral_limit(l, 3) END, __lateral_limit(NULL::LONG, 3)");
        });
    }

    @Test
    public void testListsOfConstants() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "x");
            for (String[] list : new String[][]{
                    {"b", "0, 5, 1000", "-1"},
                    {"h", "0, 5, 100000", "-1"},
                    {"c", "'a', '\u0436'", "'5', NULL", "5, 'b'"},
                    {"i", "0, 5", "5, NULL", "-1, 2147483647, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10", "5, 5, 5", "NULL", "'5', 1"},
                    {"l", "0, 5", "4294967296, NULL", "9223372036854775807, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10", "'5', 1"},
                    {"f", "0, 1.5", "0.1, NULL", "5, 1, 2, 3, 4, 6, 7, 8, 9, 10, 11, 12"},
                    {"g", "0, 1.5", "0.1, NULL", "1e300, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 4.9e-324", "'5', 1"},
                    {"p", "'1.2.3.4', '0.0.0.1'", "'255.255.255.255', NULL"},
                    {"u", "'11111111-2222-3333-4444-555555555555', NULL", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID"},
                    {"w", "'0x01', '0x00'", "'0x0000000000000001000000000000000200000000000000030000000000000004', NULL"},
                    {"s", "'a', ''", "'5', NULL", "'\u0436', 'a longer text, past any prefix', '1', '2', '3', '4', '5', '6', '7', '8'"},
                    {"v", "'a', ''", "'5', NULL", "'\u0436', 'a longer text, past any prefix', '1', '2', '3', '4', '5', '6', '7', '8'"},
                    {"y", "'a', ''", "'5', NULL", "'missing'"},
            }) {
                for (int i = 1; i < list.length; i++) {
                    x.compare(list[0] + " IN (" + list[i] + "), " + list[0] + " NOT IN (" + list[i] + ")");
                }
            }
        });
    }

    @Test
    public void testListsOfValues() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "x");
            for (int execution = 0; execution < 3; execution++) {
                final boolean isNull = execution == 1;
                bindVariableService.clear();
                bindVariableService.setInt(0, isNull ? Integer.MIN_VALUE : execution);
                bindVariableService.setLong(1, isNull ? Long.MIN_VALUE : 5);
                bindVariableService.setStr(2, isNull ? null : execution == 0 ? "ab" : "5");
                bindVariableService.setVarchar(3, isNull ? null : new Utf8String(execution == 0 ? "a" : ""));
                bindVariableService.setDouble(4, isNull ? Double.NaN : execution == 0 ? 1.5 : Double.POSITIVE_INFINITY);
                bindVariableService.setTimestamp(5, isNull ? Long.MIN_VALUE : 1_577_836_800_000_000L);
                bindVariableService.setChar(6, isNull ? 0 : 'a');
                x.compare("i IN ($1, 5), i NOT IN ($1, $2), l IN ($2), l IN ($1, $2, NULL)");
                x.compare("s IN ($3, 'a'), v IN ($3, $4), s NOT IN ($3, NULL), v NOT IN ($4), y IN ($3, 'a'), c IN ($7, 'b')");
                x.compare("g IN ($5, 5.0), g NOT IN ($5), f IN ($5, 5.0), ts = $6");
                x.compare("CASE i WHEN $1 THEN 1 WHEN 5 THEN 2 ELSE 3 END, CASE s WHEN $3 THEN 1 END");
            }
            // elements that vary by row
            x.compare("i IN (j, 5), i NOT IN (j, 5), i IN (1, j, 5, NULL), l IN (i, j), l NOT IN (i, j, 0, 1, 5)");
            x.compare("s IN (v, 'a'), v IN (s, 'a'), s NOT IN (v, 'a', NULL), y IN (s, 'ab')");
            x.compare("g IN (f, 5), g NOT IN (f, i, 1.5)");
        });
    }

    @Test
    public void testLongLists() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "x");
            // more values than an instruction has room to count, dense and sparse
            for (int step : new int[]{1, 1_000}) {
                final StringSink list = new StringSink();
                final StringSink texts = new StringSink();
                for (int i = 0; i < 70_000; i++) {
                    list.put(i == 0 ? "" : ",").put(i * step + 5);
                    if (i < 7_000) {
                        texts.put(i == 0 ? "" : ",").put('\'').put(i * step + 5).put('\'');
                    }
                }
                x.compare("i IN (" + list + "), i NOT IN (" + list + "), l IN (" + list + ")");
                x.compare("s IN (" + texts + "), v NOT IN (" + texts + "), y IN (" + texts + ")");
            }
        });
    }

    @Test
    public void testPivotKeys() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "x");
            x.compare("__pivot_snap(g, 1.5), __pivot_snap(g, 0.1, NULL::DOUBLE, 5.0, 5.0), __pivot_snap(f, 0.1), __pivot_snap(f, 0.1::FLOAT, 5.0)");
            bindVariableService.clear();
            bindVariableService.setDouble(0, 1.5);
            x.compare("__pivot_snap(g, $1, 0.0), __pivot_snap(f, 5.0, $1)");
            bindVariableService.setDouble(0, 1.9e-10);
            x.compare("__pivot_snap(g, $1, 0.0)");
        });
    }

    @Test
    public void testRandomFunctions() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "x").ordered();
            for (String call : new String[]{
                    "rnd_boolean()", "rnd_byte()", "rnd_byte(-10, 10)", "rnd_short()", "rnd_short(-10, 10)", "rnd_char()", "rnd_int()",
                    "rnd_int(-1000, 1000, 5)", "rnd_int(0, 10, 0)", "rnd_long()", "rnd_long(-1000, 1000, 5)",
                    "rnd_int(0, 2_147_483_647, 1)", "rnd_int(-2_147_483_647, 2_147_483_647, 1)",
                    "rnd_long(0, 9_223_372_036_854_775_807, 1)", "rnd_long(-9_223_372_036_854_775_807, 9_223_372_036_854_775_807, 1)",
                    "rnd_ipv4()", "rnd_ipv4('10.0.0.0/8', 5)",
                    "rnd_float()", "rnd_float(5)", "rnd_double()", "rnd_double(5)", "rnd_date()",
                    "rnd_date(to_date('2020', 'yyyy'), to_date('2030', 'yyyy'), 5)",
                    "rnd_timestamp(to_timestamp('2020', 'yyyy'), to_timestamp('2030', 'yyyy'), 5)",
                    "rnd_timestamp_ns(to_timestamp_ns('2020', 'yyyy'), to_timestamp_ns('2030', 'yyyy'), 5)",
                    "rnd_geohash(5)", "rnd_geohash(15)", "rnd_geohash(30)", "rnd_geohash(60)",
                    "rnd_decimal(2, 1, 5)", "rnd_decimal(4, 2, 5)", "rnd_decimal(9, 3, 5)", "rnd_decimal(18, 4, 0)", "rnd_decimal(38, 5, 5)",
                    "rnd_decimal(76, 6, 5)",
                    "rnd_uuid4()", "rnd_uuid4(5)", "rnd_long256()", "rnd_long256(3)",
                    "rnd_str(1, 8, 5)", "rnd_str(3, 3, 0)", "rnd_str(4, 1, 8, 5)", "rnd_str('a', 'bc', NULL, 'x')", "rnd_str()",
                    "rnd_varchar(1, 40, 5)", "rnd_varchar('a', 'bc', NULL, 'x')", "rnd_varchar()",
                    "rnd_symbol(5, 1, 4, 5)", "rnd_symbol('a', 'bc', NULL)", "rnd_symbol_weighted('a', 50, 'b', 30, 'c', 20)",
                    "rnd_symbol_zipf('a', 'b', 'c', 1.5)", "rnd_symbol_zipf(100, 1.1)",
                    "rnd_bin()", "rnd_bin(1, 16, 5)", "rnd_interval()",
                    "rnd_double_array(1, 5)", "rnd_double_array(2, 0, 4)", "rnd_double_array(2, 1, 0, 2, 3)", "rnd_double_array(3)",
                    "timestamp_sequence(0, 1000)", "timestamp_sequence('2024-01-01', 1_000_000)", "timestamp_sequence_ns(0, 1000)",
                    "timestamp_shuffle(0, 100000000)", "list('a', 'b', NULL)",
            }) {
                x.compare(call);
                x.compare(call + ", rnd_int(), CASE WHEN i > 0 THEN " + call + " END, i");
            }
            // the calls of one row draw one after another
            x.compare("rnd_int() + rnd_int(), rnd_double() * i, CASE WHEN rnd_boolean() THEN rnd_int() ELSE i END, rnd_str(1, 3, 1) = 'a'");
            x.compare("rnd_boolean() AND rnd_boolean(), rnd_boolean() OR i > 0, i > 0 AND rnd_boolean(), coalesce(i, rnd_int(0, 5, 0))");
            x.compare("rnd_symbol('a', 'b') = y, length(rnd_str(1, 9, 2)), left(rnd_varchar(1, 9, 2), 2)");
            x.compare("timestamp_sequence(ts, 10), timestamp_sequence(ts, l), timestamp_sequence(NULL::TIMESTAMP, 10)");
        });
    }

    /**
     * Where each condition over the random calls of a row reads the row alone or one call, which every row makes that comes to
     * it, the engine computes vectors, and one row after another elsewhere. The numbers are LEGACY's either way.
     */
    @Test
    public void testRandomCallsUnderConditions() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.clear();
            bindVariableService.setInt(0, 7);
            bindVariableService.setInt(1, Numbers.INT_NULL);
            bindVariableService.setBoolean(2, false);
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "x").ordered();
            for (String expression : new String[]{
                    "rnd_int(0, 9, 0) < 5 AND rnd_boolean()",
                    "rnd_boolean() OR rnd_double() < 0.5",
                    "rnd_int(0, 9, 0) < $1 AND NOT rnd_boolean() OR rnd_long() > 0",
                    "abs(rnd_int(-9, 9, 0)) + 1 < 5 AND rnd_boolean()",
                    "coalesce(rnd_int(0, 9, 0), 3) > 5 AND rnd_boolean()",
                    "CASE WHEN i > 0 THEN rnd_int() ELSE rnd_int(1, 5, 0) END",
                    "CASE WHEN rnd_int(0, 9, 0) < 5 THEN rnd_long() WHEN rnd_boolean() THEN 5 ELSE rnd_long(1, 5, 0) END",
                    // conditions over a kernel that the values of the program or the execution prepare
                    "CASE WHEN v = 'a' THEN rnd_int() WHEN s IN ('ab', '5') THEN 5 ELSE rnd_int(1, 5, 0) END",
                    "CASE WHEN i = $1 OR y = 'a' THEN rnd_int() ELSE rnd_int(1, 5, 0) END",
                    "v = 'a' AND rnd_boolean() OR i IN (1, 5) AND rnd_boolean()",
                    "CASE WHEN $3 THEN rnd_boolean() ELSE true END AND rnd_boolean()"
            }) {
                x.compare(expression);
                Assert.assertFalse(expression, x.isByRow());
            }
            for (String expression : new String[]{
                    // the row and a call, or two calls
                    "rnd_int(0, 9, 0) < i AND rnd_boolean()",
                    "rnd_int(0, 9, 0) < rnd_int(0, 9, 0) AND rnd_boolean() OR rnd_boolean()",
                    // rows that come to the condition and make no call
                    "coalesce($1, rnd_int()) > 5 AND rnd_boolean()",
                    "coalesce($2, rnd_int()) > 5 AND rnd_boolean()",
                    "CASE WHEN $3 THEN rnd_int() ELSE 0 END > 5 AND rnd_boolean()",
                    // a call that takes one number for a NULL, and two for any other value
                    "rnd_int(0, 9, 2) < 5 AND rnd_boolean()",
                    // a condition that may fail, or that counts its rows
                    "CASE WHEN m / (m + 10m) > 0 THEN rnd_int() ELSE rnd_int(1, 5, 0) END",
                    "CASE WHEN timestamp_sequence(0, 1) < '1970-01-01T00:00:00.000100Z' THEN rnd_int() ELSE rnd_int(1, 5, 0) END"
            }) {
                x.compare(expression);
                Assert.assertTrue(expression, x.isByRow());
            }
        });
    }

    @Test
    public void testRecordFields() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, r DOUBLE[])");
            execute("INSERT INTO a VALUES (1, ARRAY[1.0, 2.0]), (2, NULL), (3, ARRAY[5.0]), (4, ARRAY[]), (5, ARRAY[7.0, 8.0, 9.0])");
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, "x, e",
                    "(SELECT x, information_schema._pg_expandarray(r) e FROM a)");
            x.compare("(e).n, (e).n + x, x");
        });
    }

    @Test
    public void testSymbolConversions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE k (y SYMBOL)");
            execute("INSERT INTO k VALUES ('7'), ('-7'), ('1.5'), ('true'), ('abc'), (''), (NULL), ('10.0.0.1'), ('\u0436'), ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'),"
                    + " ('2024-02-29'), ('2024-02-29T10:11:12.123Z'), ('0x0a'), ('128')");
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, "y", "k");
            for (String type : new String[]{"BOOLEAN", "BYTE", "SHORT", "CHAR", "INT", "LONG", "FLOAT", "DOUBLE", "DATE", "TIMESTAMP", "TIMESTAMP_NS", "IPv4", "UUID", "LONG256",
                    "DECIMAL(10, 2)", "STRING", "VARCHAR", "SYMBOL", "GEOHASH(1c)"}) {
                x.compare("y::" + type);
            }
            x.assertValues("y::INT", "7", "-7", "-2147483648", "-2147483648", "-2147483648", "-2147483648", "-2147483648", "-2147483648", "-2147483648", "-2147483648",
                    "-2147483648", "-2147483648", "-2147483648", "128");
            for (String reader : new String[]{
                    "y = 7", "y = 'a'", "y < 'b'", "y = '7'::CHAR", "y > '7'::CHAR", "y IN ('7', '-7')", "y || 5", "concat('a', y, NULL, y)", "coalesce(y, 'none')",
                    "y = 7::LONG", "y != NULL", "length(y)", "y::STRING::INT", "CASE WHEN y = '7' THEN y ELSE 'x' END",
            }) {
                x.compare(reader);
            }
        });
    }

    @Test
    public void testTextArrays() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "x");
            x.compare("s <> all('{}'::text[]), v <> all('{}'::text[]), y <> all('{}'::text[])");
            x.compare("s <> all('{a,ab}'::text[]), v <> all('{a,ab}'::text[]), y <> all('{a,ab}'::text[]), s::VARCHAR <> all('{a}'::text[])");
            for (TestVarcharArray array : new TestVarcharArray[]{
                    new TestVarcharArray(new Utf8String("ab"), new Utf8String("zz")), new TestVarcharArray(new Utf8String("a"), null),
                    new TestVarcharArray(), new TestVarcharArray((Utf8Sequence) null),
                    // texts that are no UTF-8 decode to NULL for a STRING
                    new TestVarcharArray(new Utf8String(new byte[]{'a', 'b', (byte) 0xC3}, false)),
            }) {
                bindVariableService.clear();
                bindVariableService.setArray(0, array);
                x.compare("s IN ($1), v IN ($1), y IN ($1), s NOT IN ($1), v NOT IN ($1), y NOT IN ($1)");
            }
        });
    }

    /**
     * A key that a list reads beside values and columns is evaluated once per row, a random one too.
     */
    @Test
    public void testVolatileKeys() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "x").ordered();
            x.compare("rnd_int(0, 3, 0) IN (1, j), rnd_int(0, 3, 0) NOT IN (2, i, j), rnd_int()");
            x.compare("rnd_long(0, 3, 0) IN (0, l, 2, i), rnd_double() IN (g, 0.5), rnd_int()");
            x.compare("rnd_str('a', 'ab', NULL) IN (s, 'a'), rnd_varchar('a', 'ab', NULL) IN (v, 'a'), rnd_int()");
            x.compare("rnd_symbol('a', 'ab', NULL) IN (s, 'a'), rnd_int()");
            x.compare("rnd_timestamp(0, 3, 0) IN (0, ts, 1), rnd_timestamp(0, 3, 0) BETWEEN ts AND 2, rnd_int()");
            x.compare("CASE rnd_int(0, 3, 0) WHEN 1 THEN 'one' WHEN j THEN 'j' WHEN 2 THEN 'two' ELSE 'other' END, rnd_int()");
            // each of the values is one of the list
            final String[] always = new String[1_000];
            Arrays.fill(always, "true");
            new NativeExpressionComparison(sqlExecutionContext, "x", "(SELECT x::INT x FROM long_sequence(1_000))").ordered()
                    .assertValues("rnd_int(1, 3, 0) IN (1, x - x + 2, 3)", always);
        });
    }

    /**
     * Verifies the rows of {@code sql} on BATCH, up to its error if it has one, with a fixed random sequence.
     */
    private static void assertBatchRows(String sql, String expected) throws Exception {
        final StringSink actual = new StringSink();
        printBatchRows(sql, actual);
        TestUtils.assertEquals(sql, expected, actual);
    }

    private static String expectedDecimalPlusOne(String literal) {
        return switch (literal) {
            case "NULL" -> "";
            case "0" -> "1.00";
            case "1.25m" -> "2.25";
            case "-3.50m" -> "-2.50";
            case "99999.99m" -> "100000.99";
            default -> throw new AssertionError(literal);
        };
    }

    private static String expectedServerCallChoiceFilter() {
        final StringSink sink = new StringSink();
        for (int row = 0; row < 500; row++) {
            final int i = rowInt(row, 4);
            if (i != Numbers.INT_NULL && i > 5) {
                sink.put(i).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedServerCallGroupBy() {
        long falseCount = 0;
        long falseSum = 0;
        long trueCount = 0;
        long trueSum = 0;
        for (int row = 0; row < 500; row++) {
            final int i = rowInt(row, 4);
            if (i != Numbers.INT_NULL && i > 5) {
                trueCount++;
                trueSum += i;
            } else {
                falseCount++;
                if (i != Numbers.INT_NULL) {
                    falseSum += i;
                }
            }
        }
        return "false\t" + falseCount + '\t' + falseSum + "\ntrue\t" + trueCount + '\t' + trueSum + '\n';
    }

    private static String expectedServerCallRndLimit3() {
        final Rnd rnd = new Rnd(11, 13);
        final StringSink sink = new StringSink();
        for (int n = 0; n < 3; n++) {
            sink.put(rnd.nextInt()).put("\ttrue\n");
        }
        return sink.toString();
    }

    private static String expectedServerCallRows(int projection) {
        final StringSink sink = new StringSink();
        final Rnd rnd = new Rnd(11, 13);
        final String[] rndSymbols = {"a", "b", ""};
        for (int row = 0; row < 500; row++) {
            final int i = rowInt(row, 4);
            if (i == Numbers.INT_NULL || i <= 0) {
                continue;
            }
            final boolean o = "true".equals(rowLiteral(row, 0));
            final long l = rowLong(row, 6);
            final String s = unquoteLiteral(rowLiteral(row, 15));
            final String v = unquoteLiteral(rowLiteral(row, 16));
            final String y = unquoteLiteral(rowLiteral(row, 17));
            final String m = rowLiteral(row, 18);
            final boolean choice = i > 5;
            switch (projection) {
                case 0 -> sink.put("true\ttrue\t").put(i + 1).put('\n');
                case 1 -> sink.put(i > 1000 || o).put('\t').put(i > 1000).put('\n');
                case 2 ->
                        sink.put(l).put("\tfalse\t").put(l == Numbers.LONG_NULL ? Numbers.LONG_NULL : l * 2).put('\t').put(choice).put('\n');
                case 3 -> sink.put("false\tfalse\t").put(s == null ? -1 : s.length()).put('\n');
                case 4 -> sink.put(choice ? "x" : (s == null ? "" : s)).put('\t')
                        .put(choice || y == null ? "" : y).put('\t')
                        .put(v == null ? "" : v).put("false\n");
                case 5 -> sink.put(choice ? "" : expectedDecimalPlusOne(m)).put('\t')
                        .put(expectedDecimalPlusOne(m)).put('\n');
                case 6 -> {
                    final int ri = rnd.nextInt();
                    final double rd = rnd.nextDouble();
                    final long rl = rnd.nextLong();
                    final String rsym = rndSymbols[Math.abs(rnd.nextPositiveInt() % 3)];
                    sink.put(ri).put("\tfalse\t").put(rd).put('\t').put(i + 1).put('\t').put(rl).put('\t').put(rsym).put('\n');
                }
                default -> throw new AssertionError(projection);
            }
        }
        return sink.toString();
    }

    private static void printBatchRows(String sql, StringSink sink) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            sqlExecutionContext.setRandom(new Rnd(11, 13));
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                while (cursor.hasNext()) {
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
                }
            } catch (CairoException | ImplicitCastException e) {
                sink.put("error: ").put(e.getMessage()).put('\n');
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private static int rowInt(int row, int column) {
        final String literal = rowLiteral(row, column);
        return "NULL".equals(literal) ? Numbers.INT_NULL : Integer.parseInt(literal);
    }

    private static String rowLiteral(int row, int column) {
        final String[] values = VALUES[column];
        return values[(row + row / (column + 3)) % values.length];
    }

    private static long rowLong(int row, int column) {
        final String literal = rowLiteral(row, column);
        return "NULL".equals(literal) ? Numbers.LONG_NULL : Long.parseLong(literal);
    }

    private static String unquoteLiteral(String literal) {
        return "NULL".equals(literal) ? null : literal.substring(1, literal.length() - 1);
    }

    private void createTable() throws Exception {
        execute("CREATE TABLE x (o BOOLEAN, b BYTE, h SHORT, c CHAR, i INT, j INT, l LONG, d DATE, ts TIMESTAMP, tn TIMESTAMP_NS, f FLOAT, g DOUBLE,"
                + " p IPv4, u UUID, w LONG256, s STRING, v VARCHAR, y SYMBOL, m DECIMAL(9, 2))");
        final StringSink sql = new StringSink();
        sql.put("INSERT INTO x VALUES ");
        for (int row = 0; row < 500; row++) {
            sql.put(row == 0 ? "(" : ", (");
            for (int column = 0; column < VALUES.length; column++) {
                final String[] values = VALUES[column];
                sql.put(column == 0 ? "" : ", ").put(values[(row + row / (column + 3)) % values.length]);
            }
            sql.put(")");
        }
        execute(sql);
    }

    private static class TestVarcharArray extends ArrayView {
        private TestVarcharArray(Utf8Sequence... values) {
            flatView = new FlatArrayView() {
                @Override
                public void appendToMemFlat(MemoryA mem, int offset, int length) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public double getDoubleAtAbsIndex(int elemIndex) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public long getLongAtAbsIndex(int elemIndex) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public Utf8Sequence getVarcharAt(int index) {
                    return values[index];
                }

                @Override
                public int length() {
                    return values.length;
                }
            };
            flatViewLength = values.length;
            type = ColumnType.encodeArrayType(ColumnType.VARCHAR, 1, false);
        }
    }
}
