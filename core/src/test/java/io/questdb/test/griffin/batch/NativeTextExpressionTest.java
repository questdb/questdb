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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.expr.NativeProgramWriter;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.engine.functions.PolicyTextFunctionFactory;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.std.DoubleList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.engine.TestBinarySequence;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Locale;

/**
 * Compares the Rust expression engine with LEGACY's functions over values that vary in size. Each case is a
 * projection of the table {@code t}: LEGACY runs it, and the engine runs the expressions the binder made of
 * it, lowered as a consumer would, over the columns the batch engine scans, whose rows it reads in order, backwards,
 * through an index and as one row for all. The table holds every pair of the texts below, among them texts that are no
 * UTF-8 and lone surrogates, stored native or as Parquet.
 */
public class NativeTextExpressionTest extends AbstractCairoTest {
    private static final String COLUMNS = "v, w, s, z, b, a, c, n, m, l, d, late, tail";
    private static final String NUMBER_COLUMNS = "bo, by, sh, c, i, l, f, d, dt, ip, lo, hi";
    private static final int[] NUMBERS = {Numbers.INT_NULL, Numbers.INT_NULL + 1, -7, -2, -1, 0, 1, 2, 3, 5, 9, 40, Integer.MAX_VALUE};
    /**
     * The projections of the table {@code numbers}.
     */
    private static final String[] NUMBER_PROJECTIONS = {
            "bo::STRING, by::STRING, sh::STRING, c::STRING, i::STRING, l::STRING, f::STRING, d::STRING",
            "bo::VARCHAR, by::VARCHAR, sh::VARCHAR, c::VARCHAR, i::VARCHAR, l::VARCHAR, f::VARCHAR, d::VARCHAR",
            "concat(bo, by, sh, c, i, l, f, d, dt, ip), concat(d, ' ', f), concat(l), concat(ip, i), l || c || d",
            "concat(1.5, d), concat(NULL, 5, l, 'text', 1.5f, true), i || ' of ' || l || '.'",
            // back from the text, which spells the number exactly
            "bo::STRING::BOOLEAN, by::STRING::BYTE, sh::VARCHAR::SHORT, i::VARCHAR::INT, l::STRING::LONG, f::STRING::FLOAT, d::VARCHAR::DOUBLE",
            "size_pretty(l), size_pretty(i), size_pretty(1536), size_pretty(NULL)",
            "bar(d, lo, hi, 10), bar(d, -10, 10, by), bar(f, 0, 100, 7), bar(l, lo, 1000, 3), bar(5, lo, hi, 4), bar(d, lo, hi, NULL)",
            "bar(d, hi, hi, 10), bar(NULL, lo, hi, 10), bar(d, NULL, hi, 10), bar(d, lo, hi, 0), bar(50, 0, 100, 9)",
            "CASE WHEN bo THEN i::STRING ELSE d::STRING END, coalesce(i::VARCHAR, l::VARCHAR), nullif(i::STRING, l::STRING)",
            "i = '7', i != '7', '7' = i, i = 'seven', i != 'seven', i = '-2_147_483_648', i = ''",
    };
    /**
     * The projections every table runs.
     */
    private static final String[] PROJECTIONS = {
            // equality, and the NULL test of a column
            "v = w, v != w, s = z, s != z",
            "v = 'abcde', 'abcde' = v, v != 'a longer text, past any prefix', v = '', s = 'ab', 'ab' != s, s = ''",
            "v = NULL, v != NULL, NULL = s, s != NULL",
            "v::STRING = NULL, v::STRING = s, s::VARCHAR = v, s::VARCHAR != NULL",
            "v = s, s != v, s = v::STRING, v = 'abcde'::VARCHAR, v != NULL::VARCHAR",
            // order
            "v < w, v <= w, v > w, v >= w",
            "s < z, s <= z, s > z, s >= z",
            "v < 'abcde', v >= 'abcde', 'abcde' < v, 'abcde' >= v, v < '', v > ''",
            "s < 'abcde', s >= 'abcde', 'abcde' < s, 'abcde' >= s, s < '', s > ''",
            "v < NULL, v <= NULL, NULL < v, NULL >= v, s < NULL, s <= NULL, NULL < s, NULL >= s",
            "v::STRING < s, v::STRING <= s, s::VARCHAR < w, s::VARCHAR >= w",
            "v < s, v <= s, s < w, s >= w, v < 'ab'::VARCHAR, s >= 'ab'::VARCHAR",
            // lengths
            "length(v), length(s), length_bytes(v), length(b), length(v::STRING), length(s::VARCHAR), length(c::STRING)",
            "length(v) + n, length(s) = m, length(b) * 2",
            // slices
            "left(v, n), right(v, n), left(s, n), right(s, n)",
            "left(v, 2), left(v, -2), right(v, 2), right(v, -2), left(s, 0), right(s, 3)",
            "substring(s, n), substring(v, n), substring(s, 2), substring(v, -3)",
            "substring(s, n, m), substring(v, n, m)",
            "substring(s, 2, 3), substring(s, -5, 3), substring(s, 0, 1), substring(s, 1, 0), substring(v, 2, 2147483647)",
            "substring(s, n, 3), substring(s, 3, m), substring(v, m, 1)",
            "left(substring(v, 2)::VARCHAR, 3), right(left(s, 5), n)",
            // conversions
            "v::STRING, s::VARCHAR, s::VARCHAR::STRING, v::STRING::VARCHAR, c::STRING, c::VARCHAR",
            // the conditionals, which carry any value
            "CASE WHEN n > 0 THEN v ELSE w END, CASE WHEN n > 0 THEN s END, CASE WHEN v = w THEN 'same' WHEN v < w THEN v ELSE NULL END",
            "coalesce(v, w), coalesce(v, w, 'x'), coalesce(s, z), coalesce(s, 'none')",
            "CASE WHEN n > 0 THEN v ELSE s::VARCHAR END, coalesce(s, v::STRING)",
            "nullif(v, w), nullif(s, z), nullif(v, 'abcde'), nullif('abcde', w), nullif(s, ''), nullif(v, NULL), nullif(late, v)",
            // equality with a character and of bytes
            "s = c, s != c, c = z, 'a' = c, 'ab' = c, 'ab' != c, v = c, '' = c, substring(s, n, 1) = c",
            "b = d, b != d, b = NULL, NULL != b, b = b",
            // transforms
            "lower(v), upper(v), lower(s), upper(s), lower(c), upper('a\u00e9' || v), upper('a\u00e9'), lower(upper(v))",
            "trim(v), ltrim(v), rtrim(v), trim(s), ltrim(s), rtrim(s), trim('  a b '), length(trim(v)), length(rtrim(s))",
            "quote_ident(v), quote_ident(s), quote_ident('a b'), quote_ident('ab')",
            // concatenation
            "v || w, s || v, concat(v, n, s, l, c), concat(NULL, b, n), concat('a', 5, ' ', v), 'x' || s || 'y' || w, concat(v = w, n)",
            "concat(s), concat(v), concat('one', 'two'), length(v || w), concat('\u20ac'::VARCHAR, v), upper(v) || lower(w)",
            // padding
            "lpad(v, m), rpad(v, m), lpad(s, m), rpad(s, m), lpad(v, 7), rpad(s, 7), lpad(v, 0), rpad(s, -1)",
            "lpad(v, m, w), rpad(v, m, w), lpad(s, m, z), rpad(s, m, z)",
            "lpad(v, 7, 'ab'), rpad(s, 7, '\u20ac'), rpad(v, 9, 'x\u20ac\ud83d\ude00'), lpad('\u20ac'::VARCHAR, m, w), lpad(s, 40, z), lpad('ab', n, z)",
            "rpad(v, NULL, 'a'), rpad(v, 5, NULL), lpad(v, 30, 'abc'), rpad(v, 30, w), lpad(s, 5, '')",
            // replacement
            "replace(v, w, v), replace(s, z, s), replace(v, 'a', w), replace(s, 'a', 'bc'), replace(s, 'ab', ''), replace(v, '', 'x')",
            "replace(v, NULL, 'x'), replace(s, 'x', NULL), replace('abcabc', 'bc', z), replace(v, w, 'longer'), replace(s, z, '')",
            "replace(v, 'e', '\u20ac'), replace(v, '\u00e9', 'e'), replace(s, '\u00e9', 'longer'), replace(s, ' ', z)",
            // searches
            "starts_with(v, w), starts_with(s, z), starts_with(v, 'a longer'), starts_with(s, ''), starts_with('abcdef', w), starts_with(z, 'a longer text, past')",
            "starts_with(v, NULL), starts_with(s, NULL), starts_with(v, late), starts_with(tail, s)",
            "position(v, w), position(s, z), strpos(v, w), strpos(s, z), strpos(v, 'text'), strpos(s, c), strpos(v, c), position(s, 'e')",
            "strpos(v, ''), strpos(s, ''), position(NULL, v), position(v, NULL), position(s, NULL), strpos('a longer text, past any prefix', w)",
            // fields of a STRING; a VARCHAR has a test of its own
            "split_part(s, 'e', 1), split_part(s, 'e', 2), split_part(s, 'e', -1), split_part(s, 'e', -2), split_part(s, z, 1), split_part(s, z, -1)",
            "split_part(s, 'e'::CHAR, 2), split_part(s, ' '::CHAR, 2147483647), split_part(s, c, -2147483647), split_part(s, 'te', 2), split_part(s, c, 2), split_part(s, z, 2), split_part(s, z, -2)",
            "split_part(s, NULL, 1), split_part(s, 'e', NULL), split_part('a b c', z, 2), split_part(z, c, NULL), split_part(v, 'e', 2)",
            // bytes in hexadecimal digits
            "to_char(b), to_char(d), to_char(NULL)",
            // numbers in the texts
            "n::STRING, l::VARCHAR, s::INT, v::INT, s::DOUBLE, v::BOOLEAN, c::STRING::CHAR, v::CHAR, s::CHAR",
            // sets
            "v IN ('abcde', '', 'a'), s IN ('abcde', '', 'a'), v IN ('abcde', NULL), s IN (NULL, 'zz')",
            "v NOT IN ('a', 'ab', 'abc', 'abcd', 'abcde', 'abcdef', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'a longer text, past any prefix')",
            "s IN ('a', 'ab', 'abc', 'abcd', 'abcde', 'abcdef', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'a longer text, past any prefix', NULL)",
            "l IN (1, 2, 3), l IN (5, NULL), l NOT IN (0, -1), l IN (0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15), n::LONG IN (40, 9)",
            // columns that pass through, and one added to the table when it held rows
            "b, a, length(v)",
            "late, tail, late = v, late < w, length(late), coalesce(late, v), left(tail, 2), tail IN ('a', NULL), length(tail)",
    };
    /**
     * Texts that spell values, or come close to one.
     */
    private static final String[] SPELLINGS = {
            null, "", " ", "  ", "true", "TRUE", "tRuE", "false", "t", "truee", " true", "0", "-0", "+0", "00", "1", "-1", "+1", "--1", "+-1", "- 1",
            "7", "007", "42", "127", "128", "-128", "-129", "255", "256", "32767", "32768", "-32768", "-32769", "65535", "65536",
            "2147483646", "2147483647", "2147483648", "-2147483647", "-2147483648", "-2147483649", "9223372036854775806", "9223372036854775807",
            "9223372036854775808", "-9223372036854775807", "-9223372036854775808", "-9223372036854775809", "99999999999999999999", "18446744073709551616",
            "1_000", "1_0_0", "_1", "1_", "1__0", "-1_000", "1_000_000", "12L", "12l", "12LL", "L", "-12L", "1_L", "12d", "12D", "12f", "12F", "12m", "12M",
            "12dd", "12mf", "12fm", "1 ", " 1", " 1 ", "1 2", "\t1", "1\n", "1\0", "\0", "a", "A", "\u00e9", "\u0661", "\uff11", "1\u00e9", "\ud83d\ude00", "NaN", "nan",
            "NAN", "-NaN", "+NaN", "NaNs", " NaN ", "Infinity", "-Infinity", "+Infinity", "infinity", "Inf", "Infinity1", "Infinityd", "null", "NULL", "N", "I",
            "1.", ".1", ".", "-.", "-.5", "+.5", "1.5", "-1.5", "1.50", "1.500000000000000000000000000000", "0.1", "0.10", "0.000", "000.100", "1.2.3", "1..2", "1.5L",
            "1.5f", "1.5d", "1.5m", "1.50m", "1.5e", "1e", "e1", "1e1", "1E1", "1e+1", "1e-1", "1e+", "1e-", "1e1.5", "1e 1", "1e1 ", "12e3", "12e-3", "1.25e2", "1.25e-2",
            "1e10", "1e18", "1e19", "1e22", "1e23", "1e37", "1e38", "1e39", "3.4028235e38", "3.4028236e38", "3.4028235677973366e38", "1e75", "1e76", "1e77", "1e308",
            "1.7976931348623157e308", "1.7976931348623158e308", "1.7976931348623159e308", "1e309", "-1e309", "1e2147483647", "1e2147483648", "1e-2147483648",
            "0e2147483647", "0e-5", "0e5", "1e-44", "1e-45", "1e-46", "7e-46", "8e-46", "4.9e-324", "2.4703282292062327e-324", "2.4703282292062328e-324", "1e-323",
            "1e-400", "2.2250738585072014e-308", "2.2250738585072011e-308", "1.17549435e-38", "1.1754942e-38", "9007199254740993", "9007199254740992.99999",
            "9007199254740993.00000000000000000000000000001", "16777217", "16777217.0000001", "0.3333333333333333333333333333333333333333333333",
            "123456789012345678", "1234567890123456789", "12345678901234567890123456789", "0.1234567890123456789012345678901234567890", "0.00000000000000000000000000001",
            "99999999999999999999999999999999999999", "0.99999999999999999999999999999999999999", "9999999.99", "99999999.99", "-9999999.99", "1234.5", "1234.56", "1234.567",
            "9999", "10000", "-9999", "99.9", "9.95", "0x1p3", "0x1.8p1", "0X1P3", "0x1.fffffffffffffp1023", "0x1p1024", "0x1p-1074", "0x1p-1075", "0x.8p1", "0x1p",
            "0xg", "0x10", "0x", "1x", "$1", "1,5", "1/2", "pg_class", "pg_namespace", "PG_CLASS", "pg_clas", "pg_namespaces"
    };
    /**
     * The projections of the table {@code spelled}.
     */
    private static final String[] SPELLED_PROJECTIONS = {
            "v::BOOLEAN, v::BYTE, v::SHORT, v::CHAR, v::INT, v::LONG, v::FLOAT, v::DOUBLE",
            "s::BOOLEAN, s::BYTE, s::SHORT, s::CHAR, s::INT, s::LONG, s::FLOAT, s::DOUBLE",
            // a text that spells no decimal fails, unlike one that spells no number
            "v::DECIMAL(2,1)::STRING, v::DECIMAL(4,0)::STRING, v::DECIMAL(9,2)::STRING, v::DECIMAL(18,3)::VARCHAR, v::DECIMAL(38,5)::STRING, v::DECIMAL(76,46)::VARCHAR",
            "s::DECIMAL(2,1)::VARCHAR, s::DECIMAL(4,0)::STRING, s::DECIMAL(9,2)::VARCHAR, s::DECIMAL(18,3)::STRING, s::DECIMAL(38,38)::STRING, s::DECIMAL(76,0)::STRING",
            "c::DECIMAL(2,1)::STRING, c::DECIMAL(76,70)::STRING",
            // operands of another type fail too
            "left('abcdef', v), left('abcdef', s)",
            "v::STRING::REGCLASS, s::REGCLASS",
            "size_pretty(v), size_pretty(s), bar(v, 0, 100, 10), bar(s, 0, 100, 10), abs(v), abs(s)",
            "concat(v::DECIMAL(18,3), s::DECIMAL(38,5), 'x'), concat(1.5m, s)",
    };
    private static final String[] TEXTS = {
            null, "", "a", "b", "ab", "abc", "abcd", "abcde", "abcdef", "abcdefghi", "abcdefghij", "a longer text, past any prefix",
            "a longer text, past any prefiy", "a longer text", "\u00e9", "\u00e9t\u00e9 \u20ac", "\uffff", "\ud83d\ude00",
            "\ud83d\ude00\ud83d\ude01 and more of it", "a\0", "zz", "\0", " ", "   ", " a b ", "  \u00e9 ", "\ta ", "aaaa", "aa", "ab ab  ab", "Ab_$9", "a\"b\"", "\"",
            "\u0130\u0131\u017f\u1e9e\u00df", "\u01c5\u0345\u10d0\u13a0\uab70 mixed CASE", "\u4e2d\u6587", "0123456789abcdef", "0123456789abcdefg"
    };

    @Test
    public void testBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createTable(true);
            final String projection = "v = $1, s < $2, v IN ($1, 'a'), s IN ($2, 'ab', NULL), left(v, $3), substring(s, $3, $4), "
                    + "coalesce(v, $1), l IN ($5, 40), length($2), $1::STRING = s";
            for (String text : TEXTS) {
                for (int number : new int[]{Numbers.INT_NULL, -2, 0, 3}) {
                    bindVariableService.clear();
                    bindVariableService.setVarchar(0, text == null ? null : new Utf8String(text));
                    bindVariableService.setStr(1, text);
                    bindVariableService.setInt(2, number);
                    bindVariableService.setInt(3, Math.max(number, Numbers.INT_NULL + 1));
                    bindVariableService.setLong(4, Numbers.intToLong(number));
                    compare(projection);
                }
            }
        });
    }

    /**
     * The operands that a call reads once for all rows, among them those it prepares its kernel from.
     */
    @Test
    public void testBindVariablesOfTransforms() throws Exception {
        assertMemoryLeak(() -> {
            createTable(true);
            final String projection = "lower($1), upper($2), lpad(v, 9, $1), rpad($2, $3, z), replace(v, $1, w), replace($2, 'a', z), "
                    + "starts_with(v, $1), strpos(s, $2), position($1, w), concat($1, $3, n, $2), quote_ident($1), nullif(v, $1), "
                    + "trim($2), split_part(s, $2, $4), split_part($2, z, $4), n = $2::STRING";
            for (String text : new String[]{null, "", "a", "ab", "\u00e9t\u00e9 \u20ac", "a longer text, past any prefix", " a b ", "7"}) {
                for (int number : new int[]{Numbers.INT_NULL, -2, 1, 3, 9}) {
                    bindVariableService.clear();
                    bindVariableService.setVarchar(0, text == null ? null : new Utf8String(text));
                    bindVariableService.setStr(1, text);
                    bindVariableService.setInt(2, number);
                    bindVariableService.setInt(3, number);
                    compare(projection);
                }
            }
        });
    }

    /**
     * The decimals of every width, as text and in a concatenation.
     */
    @Test
    public void testDecimals() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE decimals (a DECIMAL(2,1), b DECIMAL(4,0), c DECIMAL(9,9), d DECIMAL(18,3), e DECIMAL(38,10), f DECIMAL(76,76), g DECIMAL(76,0))");
            final String nines = "9".repeat(76);
            execute("INSERT INTO decimals VALUES (NULL, NULL, NULL, NULL, NULL, NULL, NULL), (0m, 0m, 0m, 0m, 0m, 0m, 0m), "
                    + "(0.1m, 1m, 0.000000001m, 0.001m, 0.0000000001m, 0." + "0".repeat(75) + "1m, 1m), "
                    + "(-0.1m, -1m, -0.000000001m, -0.001m, -0.0000000001m, -0." + "0".repeat(75) + "1m, -1m), "
                    + "(9.9m, 9999m, 0.999999999m, 999999999999999.999m, 9999999999999999999999999999.9999999999m, 0." + nines + "m, " + nines + "m), "
                    + "(-9.9m, -9999m, -0.999999999m, -999999999999999.999m, -9999999999999999999999999999.9999999999m, -0." + nines + "m, -" + nines + "m), "
                    + "(1m, 10m, 0.5m, 10000000000m, 10000000000000000000m, 0.1m, 10000000000000000000m)");
            for (String projection : new String[]{
                    "a::STRING, b::STRING, c::STRING, d::STRING, e::STRING, f::STRING, g::STRING",
                    "a::VARCHAR, b::VARCHAR, c::VARCHAR, d::VARCHAR, e::VARCHAR, f::VARCHAR, g::VARCHAR",
                    "concat(a, b, c, d, e, f, g), concat(a, ' ', g), concat(1.50m, a), d || '%'",
                    "(d::STRING::DECIMAL(18,3) = d), (g::VARCHAR::DECIMAL(76,0) = g), (f::STRING::DECIMAL(76,76) = f)",
            }) {
                compare("decimals", "a, b, c, d, e, f, g", projection);
            }
        });
    }

    @Test
    public void testDecodedParquetColumns() throws Exception {
        assertMemoryLeak(() -> {
            // Parquet rejects a STRING that is no UTF-16
            createTable(false);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            for (String projection : PROJECTIONS) {
                compare(projection);
            }
        });
    }

    /**
     * A VARCHAR equals a STRING of the execution or of the row when its bytes spell the characters, UTF-8 or not, and a
     * constant or an element of a list when it has the bytes of its UTF-8.
     */
    @Test
    public void testEqualCharactersOfOtherBytes() throws Exception {
        final byte[][] varchars = {
                {'A'}, {(byte) 0xC1, (byte) 0x81}, {(byte) 0xE0, (byte) 0x81, (byte) 0x81}, {(byte) 0xED, (byte) 0xA0, (byte) 0x80},
                {'?'}, {(byte) 0xFF}, {(byte) 0xC3, (byte) 0xA9}, {},
                {(byte) 0xF0, (byte) 0x9F, (byte) 0x98, (byte) 0x80}, {(byte) 0xED, (byte) 0xA0, (byte) 0xBD, (byte) 0xED, (byte) 0xB8, (byte) 0x80},
                {'a', ' ', 'l', 'o', 'n', 'g', 'e', 'r', ' ', 't', 'e', 'x', 't', ' ', (byte) 0xC1, (byte) 0x81},
                {'a', ' ', 'l', 'o', 'n', 'g', 'e', 'r', ' ', 't', 'e', 'x', 't', ' ', 'A'}
        };
        final String[] strings = {"A", "\ud800", "?", "\u00e9", "", "\ud83d\ude00", "\ud83d", "a longer text A", null};
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v VARCHAR, s STRING, y SYMBOL)");
            try (TableWriter writer = getWriter("t")) {
                for (int i = 0; i <= varchars.length; i++) {
                    for (String string : strings) {
                        final TableWriter.Row row = writer.newRow();
                        row.putVarchar(0, i < varchars.length ? varcharOf(varchars[i]) : null);
                        row.putStr(1, string);
                        row.putSym(2, string);
                        row.append();
                    }
                }
                writer.commit();
            }
            compare("t", "v, s, y", "v = s, s <> v, v = 'A', v <> 'a longer text A', s = '?', v IN ('A', '\u00e9'), v = '\ud800', v <> '\ud800', s = '\ud800'");
            for (String string : strings) {
                bindVariableService.clear();
                bindVariableService.setStr(0, string);
                compare("t", "v, s, y", "v = $1, $1 <> v, v IN ($1, 'b'), CASE WHEN s = '?' THEN v ELSE 'x' END = $1");
            }
            for (byte[] varchar : varchars) {
                bindVariableService.clear();
                bindVariableService.setVarchar(0, varcharOf(varchar));
                compare("t", "v, s, y", "s = $1, $1 <> s, v = $1, y = $1, $1 <> y");
            }
        });
    }

    /**
     * Every character changes its case, and counts as a letter, as {@code Character} tells.
     */
    @Test
    public void testEveryCharacter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v VARCHAR, s STRING)");
            try (TableWriter writer = getWriter("t")) {
                for (int c = 0; c < 65_536; c++) {
                    final TableWriter.Row row = writer.newRow();
                    // a surrogate has no UTF-8
                    row.putVarchar(0, new Utf8String(Character.isSurrogate((char) c) ? "?" : String.valueOf((char) c)));
                    row.putStr(1, String.valueOf((char) c));
                    row.append();
                }
                writer.commit();
            }
            compare("t", "v, s", "lower(s), upper(s), lower(v), upper(v), quote_ident(s), quote_ident(v)");
            // the same characters in a text long enough for the vector loops
            compare("t", "v, s", "lower('A longer text ' || s), upper(v || ' of ASCII and others'), length(v::STRING || s)");
        });
    }

    /**
     * The length of a computed STRING comes from the operands where the text's own function computes it from them, which
     * differs from the length of the text: 0 for a slice that ends before the text starts, though a constant one reads as
     * NULL, -1 for the {@code to_char} of a BINARY value without bytes, and no error for the negative length of a slice or
     * for a padding past the limit.
     */
    @Test
    public void testLengthOfAComputedText() throws Exception {
        assertMemoryLeak(() -> {
            createTable(true);
            setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 30);
            for (String slice : new String[]{
                    "substring(s, -5, 3)", "substring(s, 2, 3)", "substring(s, 1, 0)", "substring(s, 2)", "substring(s, n, 3)",
                    "substring(s, n, m)", "substring(s, n)", "to_char(b)", "lpad(s, m)", "rpad(s, m, z)", "trim(s)", "s || z", "upper(v)"
            }) {
                compare("length(" + slice + ")");
            }
            execute("CREATE TABLE one (s STRING, b BINARY, n INT)");
            execute("INSERT INTO one VALUES ('abc', NULL, -1)");
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, "s, b, n", "one");
            x.assertValues("length(substring(s, -5, 3))", "0");
            x.assertValues("length(substring(s, 1, n))", "0");
            x.assertValues("length(substring(s, 2, 10))", "2");
            x.assertValues("length(lpad(s, 1_000))", "1000");
            x.assertValues("length(rpad(s, 1_000, ''))", "-1");
            x.assertValues("length(to_char(b))", "-1");
            // the length of a slice reads that of its operand, and the length of a padding the text it pads
            for (String nested : new String[]{"length(substring(rpad(s, 1_000, 'z'), 990, 20))", "length(lpad(substring(s, 1, n), 1_000))"}) {
                x.compare(nested);
            }
            x.assertValues("length(substring(rpad(s, 1_000, 'z'), 990, 20))", "11");
        });
    }

    /**
     * Results at the limit of a text, one below it and one past it, and the counts that REPLACE makes of them.
     */
    @Test
    public void testLimits() throws Exception {
        assertMemoryLeak(() -> {
            createTable(true);
            for (int limit : new int[]{0, 3, 12, 31}) {
                setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, limit);
                for (String projection : new String[]{
                        "lpad(v, m), rpad(v, m), lpad(s, m), rpad(s, m), lpad(v, m, w), rpad(v, m, w), lpad(s, m, z), rpad(s, m, z)",
                        "replace(v, w, v), replace(s, z, s), replace(v, 'a', w), replace(s, 'a', z), replace(v, ' ', '\u20ac'), replace(s, 'e', '--')",
                        "replace(v, 'xt', 'x'), replace(s, 'xt', 'x'), replace(v, 'prefix', 'long prefix'), replace(s, 'prefiz', 'y'), replace(v, 'x', ''), replace(s, 'x', '')",
                        "bar(n, 0, 9, m), bar(l, 0, 40, 4), bar(l, 0, 40, 11)",
                }) {
                    compare(projection);
                }
            }
        });
    }

    /**
     * {@code Numbers.parseLong} accepts some numbers past the range of a LONG, whose digits overflow twice, as another
     * number. Both parses of the engine reject them, as they reject every other number out of range.
     */
    @Test
    public void testLongOutOfRange() throws Exception {
        assertMemoryLeak(() -> {
            createSpelled("20500000000000000000", "-20500000000000000000", "18446744073709551616", "36893488147419103232L");
            final ObjList<ObjList<String>> nulls = new ObjList<>();
            nulls.add(new ObjList<>());
            for (int i = 0; i < 4; i++) {
                nulls.getQuick(0).add(Long.toString(Numbers.LONG_NULL));
            }
            final NativeExpressionComparison spelled = new NativeExpressionComparison(sqlExecutionContext, "v, s, c, i", "spelled");
            spelled.compare("v::LONG", nulls);
            spelled.compare("s::LONG", nulls);
        });
    }

    @Test
    public void testNativeColumns() throws Exception {
        assertMemoryLeak(() -> {
            createTable(true);
            for (String projection : PROJECTIONS) {
                compare(projection);
            }
        });
    }

    /**
     * Every value of a small type, the special values of the others and the numbers around them.
     */
    @Test
    public void testNumbers() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            for (String projection : NUMBER_PROJECTIONS) {
                compare("numbers", NUMBER_COLUMNS, projection);
            }
        });
    }

    /**
     * The parse an EXPIRE ROWS policy makes of a text, which SQL cannot call.
     */
    @Test
    public void testPolicyText() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<String> texts = new ObjList<>(SPELLINGS);
            createSpelled(SPELLINGS);
            for (int source : new int[]{ColumnType.VARCHAR, ColumnType.STRING}) {
                for (int target : new int[]{
                        ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE
                }) {
                    final ObjList<String> expected = new ObjList<>();
                    for (int i = 0, n = texts.size(); i < n; i++) {
                        final String text = texts.getQuick(i);
                        final Function value = source == ColumnType.STRING ? new StrConstant(text)
                                : new VarcharConstant(text == null ? null : new Utf8String(text));
                        expected.add(readPolicyText(PolicyTextFunctionFactory.convert(value, target), target));
                    }
                    try (NativeProgramWriter writer = new NativeProgramWriter()) {
                        writer.argument(writer.column(source == ColumnType.VARCHAR ? 0 : 1, source), source);
                        writer.root(writer.call("POLICY_TEXT", 0, target, 1));
                        evaluateProgram(writer, "SELECT v, s FROM spelled", (state, rows) -> {
                            Assert.assertEquals(0, NativeExpressions.errorCount(state));
                            Assert.assertEquals(expected.size(), rows);
                            for (int row = 0; row < rows; row++) {
                                Assert.assertEquals(
                                        ColumnType.nameOf(target) + " of " + texts.getQuick(row),
                                        expected.getQuick(row),
                                        NativeExpressionComparison.readOutput(NativeExpressions.outputs(state), row, target)
                                );
                            }
                        });
                    }
                }
            }
        });
    }

    /**
     * A program holds at most 65,535 instructions, which the writer checks rather than write a count that wraps.
     */
    @Test
    public void testProgramOfTooManyInstructions() throws Exception {
        assertMemoryLeak(() -> {
            try (NativeProgramWriter writer = new NativeProgramWriter()) {
                for (int i = 0; i < 65_535; i++) {
                    writer.constant(ColumnType.INT, i, NativeExpressions.FLAG_MASK);
                }
                try {
                    writer.string("one more", 0);
                    Assert.fail();
                } catch (CairoException e) {
                    Assert.assertEquals("expression is too large for the native expression engine [limit=65535]", e.getFlyweightMessage().toString());
                }
                writer.clear();
                Assert.assertEquals(0, writer.string("one", 0));
            }
        });
    }

    /**
     * Numbers of random bits and of random digits, which print and parse as in Java.
     */
    @Test
    public void testRandomNumbers() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            execute("CREATE TABLE random (d DOUBLE, f FLOAT, l LONG, v VARCHAR, s STRING)");
            final StringSink text = new StringSink();
            try (TableWriter writer = getWriter("random")) {
                for (int i = 0; i < 20_000; i++) {
                    final TableWriter.Row row = writer.newRow();
                    row.putDouble(0, switch (i % 4) {
                        case 0 -> Double.longBitsToDouble(rnd.nextLong());
                        case 1 -> rnd.nextLong(1_000_000_000) / 1000.0;
                        case 2 -> rnd.nextLong() >> rnd.nextInt(64);
                        // a few bits, whose shortest digits are few or lie between two others
                        default -> Math.scalb((double) (1 + rnd.nextInt(16)), rnd.nextInt(2100) - 1074);
                    });
                    row.putFloat(1, switch (i % 3) {
                        case 0 -> Float.intBitsToFloat(rnd.nextInt());
                        case 1 -> rnd.nextInt(1_000_000) / 100f;
                        default -> Math.scalb((float) (1 + rnd.nextInt(16)), rnd.nextInt(278) - 149);
                    });
                    row.putLong(2, rnd.nextLong() >> rnd.nextInt(64));
                    text.clear();
                    if (rnd.nextInt(3) == 0) {
                        text.put('-');
                    }
                    // most numbers have a few digits, some more than a DOUBLE holds
                    final int digits = 1 + rnd.nextInt(rnd.nextInt(4) == 0 ? 60 : 12);
                    final int point = rnd.nextInt(digits + 1);
                    for (int k = 0; k < digits; k++) {
                        if (k == point) {
                            text.put('.');
                        }
                        text.put((char) ('0' + rnd.nextInt(10)));
                    }
                    if (rnd.nextInt(3) == 0) {
                        text.put('e').put(rnd.nextInt(700) - 350);
                    }
                    row.putVarchar(3, new Utf8String(text.toString()));
                    row.putStr(4, text);
                    row.append();
                }
                writer.commit();
            }
            for (String projection : new String[]{
                    "d::STRING, f::STRING, l::STRING, concat(f, d)", "d::STRING::DOUBLE, f::VARCHAR::FLOAT, l::VARCHAR::LONG, size_pretty(l)",
                    "v::DOUBLE, v::FLOAT, s::DOUBLE, s::FLOAT", "v::DECIMAL(18,6)::STRING, s::DECIMAL(38,12)::STRING, v::DECIMAL(76,38)::VARCHAR"
            }) {
                compare("random", "d, f, l, v, s", projection);
            }
        });
    }

    /**
     * Texts that spell values, some of them malformed, as every type that reads a text.
     */
    @Test
    public void testSpelledValues() throws Exception {
        assertMemoryLeak(() -> {
            createSpelled(SPELLINGS);
            for (String projection : SPELLED_PROJECTIONS) {
                compare("spelled", "v, s, c, i", projection);
            }
        });
    }

    /**
     * The fields of a VARCHAR are those of the same text as a STRING. LEGACY cuts the last field at the count of
     * characters of the text, not at its size, so a text that is not ASCII loses its end. The reference here splits the
     * STRING, with delimiters that do not overlap, which the two encodings count differently.
     */
    @Test
    public void testSplitPartOfVarchar() throws Exception {
        assertMemoryLeak(() -> {
            createTable(true);
            // a text that is no UTF-8 has no STRING
            execute("CREATE TABLE texts AS (SELECT v, w, c, n, v::STRING s, w::STRING z FROM t WHERE v::STRING != NULL AND w::STRING != NULL)");
            final NativeExpressionComparison texts = new NativeExpressionComparison(sqlExecutionContext, "v, w, c, n, s, z", "texts");
            for (String[] pair : new String[][]{
                    {"split_part(v, 'e'::VARCHAR, 1)", "split_part(s, 'e', 1)"}, {"split_part(v, 'e'::VARCHAR, 2)", "split_part(s, 'e', 2)"},
                    {"split_part(v, 'e'::VARCHAR, -1)", "split_part(s, 'e', -1)"}, {"split_part(v, ' '::VARCHAR, -2)", "split_part(s, ' ', -2)"},
                    {"split_part(v, '\u00e9'::VARCHAR, 2)", "split_part(s, '\u00e9', 2)"}, {"split_part(v, 'xt'::VARCHAR, 2)", "split_part(s, 'xt', 2)"},
                    {"split_part(v, w, 1)", "split_part(s, z, 1)"}, {"split_part(v, w, -1)", "split_part(s, z, -1)"},
                    {"split_part(v, NULL::VARCHAR, 1)", "split_part(s, NULL, 1)"}, {"split_part(v, 'e'::VARCHAR, NULL)", "split_part(s, 'e', NULL)"},
            }) {
                texts.compareWith(pair[0], "(" + pair[1] + ")::VARCHAR");
            }
        });
    }

    /**
     * A set the execution passes as one column of values, NULL among them.
     */
    @Test
    public void testValueList() throws Exception {
        assertMemoryLeak(() -> {
            createTable(true);
            try (NativeProgramWriter writer = new NativeProgramWriter()) {
                writer.argument(writer.column(0, ColumnType.VARCHAR), ColumnType.VARCHAR);
                writer.argument(writer.bindList(0, ColumnType.VARCHAR, 0), ColumnType.VARCHAR);
                writer.argument(writer.varchar(new Utf8String("b"), 0), ColumnType.VARCHAR);
                writer.root(writer.call("IN_VARCHAR", 0, ColumnType.BOOLEAN, 3));
                final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT);
                final long program = NativeExpressions.createProgram(allocator, writer.program(), writer.size());
                long state = 0;
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("SELECT v FROM t");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    state = NativeExpressions.createState(program, allocator);
                    final ResultBatch batch = ResultBatch.of(cursor);
                    Assert.assertNotNull(batch);
                    Assert.assertTrue(batch.ensureRows());
                    final int rows = batch.remaining();
                    final ObjList<String> texts = new ObjList<>();
                    for (int i = 0; i < rows; i++) {
                        texts.add(NativeExpressionComparison.read(batch.peekRow(i), 0, ColumnType.VARCHAR));
                    }
                    // the list is a prefix of the column, whose descriptor starts that of the slot
                    final long desc = Unsafe.calloc(NativeExpressions.SLOT_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
                    try {
                        for (int count : new int[]{0, 1, 40, rows}) {
                            final ColumnView view = batch.denseColumn(0);
                            Assert.assertNotNull(view);
                            NativeExpressionComparison.describe(desc, view, ColumnType.VARCHAR);
                            Unsafe.putLong(desc + NativeExpressions.SLOT_DESC_COUNT_OFFSET, count);
                            NativeExpressions.bind(state, desc, 1);
                            NativeExpressions.open(state);
                            NativeExpressions.evaluate(state, desc, 1, rows);
                            final long data = Unsafe.getLong(NativeExpressions.outputs(state) + NativeExpressions.OUTPUT_DESC_DATA_OFFSET);
                            for (int row = 0; row < rows; row++) {
                                final int at = texts.indexOf(texts.getQuick(row));
                                final boolean isIn = at < count || "\"b\"".equals(texts.getQuick(row));
                                Assert.assertEquals(count + " " + texts.getQuick(row), isIn, Unsafe.getByte(data + row) == 1);
                            }
                        }
                    } finally {
                        Unsafe.free(desc, NativeExpressions.SLOT_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    NativeExpressions.destroyState(state);
                    NativeExpressions.destroyProgram(program);
                }
            }
        });
    }

    /**
     * A field that is 0 fails the execution as it opens, at the position of the field.
     */
    @Test
    public void testZeroFieldFailsTheExecution() throws Exception {
        assertMemoryLeak(() -> {
            for (int type : new int[]{ColumnType.STRING, ColumnType.VARCHAR}) {
                try (NativeProgramWriter writer = new NativeProgramWriter()) {
                    writer.argument(writer.column(0, type), type);
                    writer.argument(writer.string(",", NativeExpressions.FLAG_MASK), type);
                    writer.argument(writer.bind(0, ColumnType.INT, 0), ColumnType.INT);
                    writer.immediate(17);
                    writer.root(writer.call("SPLIT_PART", 0, type, 3));
                    final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT);
                    final long program = NativeExpressions.createProgram(allocator, writer.program(), writer.size());
                    long state = 0;
                    // the slot and its value
                    final long slotSize = NativeExpressions.SLOT_DESC_SIZE + Integer.BYTES;
                    final long slot = Unsafe.calloc(slotSize, MemoryTag.NATIVE_DEFAULT);
                    final long field = slot + NativeExpressions.SLOT_DESC_SIZE;
                    try {
                        Unsafe.putInt(slot + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, ColumnView.LAYOUT_FIXED);
                        Unsafe.putInt(slot + NativeExpressions.COLUMN_DESC_TYPE_OFFSET, ColumnType.INT);
                        Unsafe.putLong(slot + NativeExpressions.COLUMN_DESC_DATA_OFFSET, field);
                        Unsafe.putLong(slot + NativeExpressions.COLUMN_DESC_DATA_SIZE_OFFSET, Integer.BYTES);
                        Unsafe.putLong(slot + NativeExpressions.SLOT_DESC_COUNT_OFFSET, 1);
                        state = NativeExpressions.createState(program, allocator);
                        for (int value : new int[]{0, 1}) {
                            Unsafe.putInt(field, value);
                            NativeExpressions.bind(state, slot, 1);
                            NativeExpressions.open(state);
                            Assert.assertEquals(value == 0 ? 1 : 0, NativeExpressions.errorCount(state));
                            if (value == 0) {
                                final CairoException e = (CairoException) NativeExpressions.cellError(NativeExpressions.errors(state));
                                Assert.assertEquals("field position must not be zero", e.getFlyweightMessage().toString());
                                Assert.assertEquals(17, e.getPosition());
                            }
                        }
                    } finally {
                        NativeExpressions.destroyState(state);
                        NativeExpressions.destroyProgram(program);
                        Unsafe.free(slot, slotSize, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            }
        });
    }

    /**
     * Compares the engine with the batch engine's kernels on {@code SELECT <projection> FROM t}.
     */
    private static void compare(String projection) throws Exception {
        compare("t", COLUMNS, projection);
    }

    /**
     * Compares the engine with the batch engine's kernels on {@code SELECT <projection> FROM <table>}.
     */
    private static void compare(String table, String columns, String projection) throws Exception {
        new NativeExpressionComparison(sqlExecutionContext, columns, table).compare(projection);
    }

    private static void createNumbers() throws Exception {
        execute("CREATE TABLE numbers (bo BOOLEAN, by BYTE, sh SHORT, c CHAR, i INT, l LONG, f FLOAT, d DOUBLE, dt DATE, ip IPv4, lo DOUBLE, hi DOUBLE)");
        final LongList longs = new LongList();
        final DoubleList doubles = new DoubleList();
        for (long value : new long[]{0, 1, 7, 9, 10, 99, 100, 127, 128, 255, 256, 999, 1023, 1024, 1025, 1535, 1536, 10_485, 32_767, 32_768, 65_535,
                1_048_575, 1_048_576, 2_147_483_646, 2_147_483_647, 2_147_483_648L, 1_073_741_823, 1L << 40, (1L << 50) - 1, 1L << 60, Long.MAX_VALUE - 1, Long.MAX_VALUE}) {
            longs.add(value);
            longs.add(-value);
        }
        longs.add(Long.MIN_VALUE);
        long power = 1;
        for (int i = 0; i < 19; i++, power *= 10) {
            longs.add(power - 1);
            longs.add(power);
        }
        for (double value : new double[]{0, 1, 0.5, 9.95, 10, 49.99, 50, 99.99, 100, 0.001, 0.00099999, 0.0001, 1234567.891, 9_999_999, 1e7, 1.0E7 + 1, 1e10, 123456789012345680.0,
                1e22, 1e23, 1.0 / 3, 2.0 / 3, 0.1 + 0.2, Double.MAX_VALUE, Double.MIN_VALUE, Double.MIN_NORMAL, Double.POSITIVE_INFINITY, Float.MAX_VALUE, Float.MIN_VALUE,
                Float.MIN_NORMAL, 3.3554432E7, 8.5899346E9, 2.0E-3, 1.0E-5, 5e-324, 9.5367431640625E-7}) {
            doubles.add(value);
            doubles.add(-value);
        }
        doubles.add(Double.NaN);
        final double[] ends = {0, 100, -10, 0.5, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 1e300, -1e300};
        final Rnd rnd = new Rnd(3, 5);
        try (TableWriter writer = getWriter("numbers")) {
            for (int i = 0; i < 1_500; i++) {
                final TableWriter.Row row = writer.newRow();
                final long number = longs.getQuick(i % longs.size());
                final double value = i % 11 == 0 ? rnd.nextDouble() * 120 - 10 : doubles.getQuick(i % doubles.size());
                row.putBool(0, i % 3 == 0);
                row.putByte(1, (byte) i);
                row.putShort(2, (short) (number + i % 5));
                row.putChar(3, i % 4 == 0 ? (char) (i * 97) : (char) (i % 128));
                row.putInt(4, i % 9 == 0 ? Numbers.INT_NULL : (int) number);
                row.putLong(5, number);
                row.putFloat(6, (float) value);
                row.putDouble(7, value);
                row.putDate(8, longs.getQuick(i / 3 % longs.size()));
                row.putInt(9, i % 7 == 0 ? Numbers.IPv4_NULL : rnd.nextInt());
                row.putDouble(10, ends[i % ends.length]);
                row.putDouble(11, ends[i / 9 % ends.length]);
                row.append();
            }
            writer.commit();
        }
    }

    /**
     * The texts in both encodings, their first characters, and an INT.
     */
    private static void createSpelled(String... texts) throws Exception {
        execute("CREATE TABLE spelled (v VARCHAR, s STRING, c CHAR, i INT)");
        try (TableWriter writer = getWriter("spelled")) {
            for (int i = 0; i < texts.length; i++) {
                final TableWriter.Row row = writer.newRow();
                final String text = texts[i];
                row.putVarchar(0, text == null ? null : new Utf8String(text));
                row.putStr(1, text);
                row.putChar(2, text == null || text.isEmpty() ? 0 : text.charAt(0));
                row.putInt(3, i % 3 == 0 ? Numbers.INT_NULL : i);
                row.append();
            }
            writer.commit();
        }
    }

    /**
     * Every pair of texts in one partition, whose columns {@code late} and {@code tail} hold no value in the first half
     * of the rows, and one row in the next partition, so that the first can be converted to Parquet.
     */
    private static void createTable(boolean hasLoneSurrogates) throws Exception {
        execute("""
                CREATE TABLE t (ts TIMESTAMP, v VARCHAR, w VARCHAR, s STRING, z STRING, b BINARY, a DOUBLE[], c CHAR, n INT, m INT, l LONG, d BINARY)
                TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                """);
        final ObjList<Utf8String> varchars = new ObjList<>();
        final ObjList<String> strings = new ObjList<>();
        for (String text : TEXTS) {
            varchars.add(text == null ? null : new Utf8String(text));
            strings.add(text);
        }
        // a stray continuation byte, a cut character, an overlong form and a surrogate in UTF-8
        for (int[] bytes : new int[][]{{'a', 0x80}, {0xE2, 0x82}, {'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 0xC0, 0x80}, {0xED, 0xA0, 0x80}}) {
            final byte[] text = new byte[bytes.length];
            for (int i = 0; i < bytes.length; i++) {
                text[i] = (byte) bytes[i];
            }
            varchars.add(new Utf8String(text, false));
        }
        strings.add(hasLoneSurrogates ? "a\ud83d" : "a?");
        strings.add(hasLoneSurrogates ? "\ude00b" : "?b");
        strings.add(hasLoneSurrogates ? "\ud83dbc" : "?c");
        strings.add(hasLoneSurrogates ? "\ud83d\ud83d\ude00" : "??");
        final int count = varchars.size();
        Assert.assertEquals(count, strings.size());
        final TestBinarySequence binary = new TestBinarySequence();
        try (DirectArray array = new DirectArray(configuration)) {
            array.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
            for (int half = 0; half < 2; half++) {
                try (TableWriter writer = getWriter("t")) {
                    for (int i = 0; i < count * count; i++) {
                        if (i % 2 != half) {
                            continue;
                        }
                        final TableWriter.Row row = writer.newRow(half * 1_000_000L + i);
                        appendRow(row, varchars, strings, i, count, binary, array, half == 1);
                    }
                    if (half == 1) {
                        appendRow(writer.newRow(86_400_000_000L), varchars, strings, count + 7, count, binary, array, true);
                    }
                    writer.commit();
                }
                if (half == 0) {
                    execute("ALTER TABLE t ADD COLUMN late VARCHAR");
                    execute("ALTER TABLE t ADD COLUMN tail STRING");
                }
            }
        }
    }

    private static void appendRow(TableWriter.Row row, ObjList<Utf8String> varchars, ObjList<String> strings, int i, int count,
                                  TestBinarySequence binary, DirectArray array, boolean hasLate) {
        final Utf8String text = varchars.getQuick(i / count);
        row.putVarchar(1, text);
        row.putVarchar(2, varchars.getQuick(i % count));
        row.putStr(3, strings.getQuick(i / count));
        row.putStr(4, strings.getQuick(i % count));
        if (text != null) {
            final byte[] bytes = new byte[text.size()];
            for (int k = 0; k < bytes.length; k++) {
                bytes[k] = text.byteAt(k);
            }
            row.putBin(5, binary.of(bytes));
        }
        final Utf8String other = varchars.getQuick(i % count);
        if (other != null) {
            final byte[] bytes = new byte[other.size()];
            for (int k = 0; k < bytes.length; k++) {
                bytes[k] = other.byteAt(k);
            }
            row.putBin(11, binary.of(bytes));
        }
        if (i % 5 != 0) {
            array.clear();
            array.setDimLen(0, i % 5 - 1);
            array.applyShape();
            for (int k = 0; k < i % 5 - 1; k++) {
                array.putDouble(k, i + k / 2.0);
            }
            row.putArray(6, array);
        }
        final String string = strings.getQuick(i % count);
        row.putChar(7, string == null || string.isEmpty() ? 0 : string.charAt(0));
        row.putInt(8, NUMBERS[i % NUMBERS.length]);
        row.putInt(9, NUMBERS[i / 3 % NUMBERS.length]);
        row.putLong(10, Numbers.intToLong(NUMBERS[i / 2 % NUMBERS.length]));
        if (hasLate) {
            row.putVarchar(12, varchars.getQuick((i + 1) % count));
            row.putStr(13, strings.getQuick((i + 1) % count));
        }
        row.append();
    }

    @Test
    public void testStartsWithAndDirectColumnTextEndToEnd() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_txt (v VARCHAR, s STRING)");
            execute("CREATE TABLE txt (ts TIMESTAMP, flag BOOLEAN, v VARCHAR, s STRING, b BINARY) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] samples = {
                    null, "", "a", "ab", "text", "text ", "text 9", "TEXT 9", "text 99999",
                    "TEXT 99999", "text 89999", "caf\u00e9 long tail", "CAF\u00c9 LONG TAIL",
                    "\ud83d\ude00text 9", "prefix_mid_suffix"
            };
            final int totalRows = samples.length * 4;
            try (TableWriter writer = getWriter("txt")) {
                final TestBinarySequence bin = new TestBinarySequence();
                for (int i = 0; i < totalRows; i++) {
                    final String text = samples[i % samples.length];
                    final TableWriter.Row row = writer.newRow(i * 1_000_000L);
                    row.putBool(1, i % 3 != 0);
                    if (text != null) {
                        row.putVarchar(2, new Utf8String(text));
                        row.putStr(3, text);
                        row.putBin(4, bin.of(text.getBytes(StandardCharsets.UTF_8)));
                    }
                    row.append();
                }
                writer.commit();
            }

            // 1. Direct-column LENGTH, STARTS_WITH, LIKE, ILIKE, GLOB over native VARCHAR, computed VARCHAR_SLICE,
            //    STRING, and BINARY with WHERE filters and NULL rows.
            final String[] queries = {
                    "SELECT length(v), length_bytes(v), length(s), length(b) FROM txt WHERE flag",
                    "SELECT starts_with(v, ''), starts_with(v, 'a'), starts_with(v, 'text'), starts_with(v, 'text '), starts_with(v, 'text 9'), starts_with(v, 'text 999'), starts_with(v, 'caf\u00e9') FROM txt WHERE flag",
                    "SELECT starts_with(s, ''), starts_with(s, 'a'), starts_with(s, 'text'), starts_with(s, 'text 9'), starts_with(s, 'text 999'), starts_with(s, 'caf\u00e9') FROM txt",
                    "SELECT v LIKE 'text 9%', v ILIKE 'text 9%', v ILIKE 'caf\u00e9%', glob(v, 'text 9*'), s LIKE 'text 9%', s ILIKE 'caf\u00e9%', glob(s, '*mid*') FROM txt WHERE flag",
                    // Computed VARCHAR_SLICE from subquery projection feeding direct-column LENGTH/STARTS_WITH/LIKE/ILIKE/GLOB
                    "SELECT length(v2), length_bytes(v2), starts_with(v2, 'TEXT 9'), v2 LIKE 'TEXT 9%', v2 ILIKE 'text 9%', glob(v2, 'TEXT 9*') FROM (SELECT flag, upper(v) v2 FROM txt) WHERE flag",
            };
            final int[] expectedCols = {4, 7, 6, 7, 6};
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    final StringSink expected = expectedDirectColumnText(q, samples, totalRows);
                    try (RecordCursorFactory factory = select(sql)) {
                        Assert.assertEquals(sql, expectedCols[q], factory.getMetadata().getColumnCount());
                        for (int run = 0; run < 2; run++) {
                            final StringSink actual = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual, false, false);
                            }
                            TestUtils.assertEquals(sql + " (run " + run + ")", expected, actual);
                        }
                    }
                }

                // 2. Bind variable STARTS_WITH (non-NULL, empty, NULL) reused across executions.
                for (String sql : new String[]{"SELECT starts_with(v, $1) FROM txt WHERE flag", "SELECT starts_with(s, $1) FROM txt WHERE flag"}) {
                    for (String prefix : new String[]{"text 9", "", null, "caf\u00e9", "nomatch"}) {
                        bindVariableService.clear();
                        if (sql.contains("(v,")) {
                            bindVariableService.setVarchar(0, prefix == null ? null : new Utf8String(prefix));
                        } else {
                            bindVariableService.setStr(0, prefix);
                        }
                        final StringSink expected = new StringSink();
                        expected.put("starts_with\n");
                        for (int i = 0; i < totalRows; i++) {
                            if (i % 3 != 0) {
                                final String text = samples[i % samples.length];
                                expected.put(text != null && prefix != null && text.startsWith(prefix)).put('\n');
                            }
                        }
                        final StringSink actual = new StringSink();
                        TestUtils.printSql(engine, sqlExecutionContext, sql, actual);
                        TestUtils.assertEquals(sql + " prefix=" + prefix, expected, actual);
                    }
                }

                // 3. H1: fallible execution-scoped arg 1 ($1::DECIMAL(18,2)::VARCHAR/STRING) on empty table,
                //    WHERE false, CASE WHEN false, and arg-0-vs-arg-1 error precedence for VARCHAR and STRING.
                bindVariableService.clear();
                bindVariableService.setVarchar(0, new Utf8String("bad1"));
                final String[] h1NoFailQueries = {
                        "SELECT starts_with(v, ($1::DECIMAL(18, 2))::VARCHAR) FROM empty_txt",
                        "SELECT starts_with(s, ($1::DECIMAL(18, 2))::STRING) FROM empty_txt",
                        "SELECT starts_with(v, ($1::DECIMAL(18, 2))::VARCHAR) FROM txt WHERE false",
                        "SELECT starts_with(s, ($1::DECIMAL(18, 2))::STRING) FROM txt WHERE false",
                        "SELECT CASE WHEN false THEN starts_with(v, ($1::DECIMAL(18, 2))::VARCHAR) ELSE false END FROM txt",
                        "SELECT CASE WHEN false THEN starts_with(s, ($1::DECIMAL(18, 2))::STRING) ELSE false END FROM txt",
                };
                final String allFalse = "false\n".repeat(totalRows);
                for (int q = 0; q < h1NoFailQueries.length; q++) {
                    final String sql = h1NoFailQueries[q];
                    final StringSink actual = new StringSink();
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual, false, false);
                    }
                    TestUtils.assertEquals(sql, q < 4 ? "" : allFalse, actual);
                }

                for (String sql : new String[]{
                        "SELECT starts_with((coalesce(v, '') || 'bad0')::DECIMAL(9, 2)::VARCHAR, ($1::DECIMAL(18, 2))::VARCHAR) FROM txt",
                        "SELECT starts_with((coalesce(s, '') || 'bad0')::DECIMAL(9, 2)::STRING, ($1::DECIMAL(18, 2))::STRING) FROM txt",
                }) {
                    final String batchErr = runAndCaptureBatchError(sql);
                    Assert.assertNotNull(sql + " expected error", batchErr);
                    Assert.assertTrue(
                            sql + " expected arg-0 ImplicitCastException for bad0, got: " + batchErr,
                            batchErr.startsWith("io.questdb.cairo.ImplicitCastException: inconvertible value: `bad0` [")
                                    && batchErr.endsWith(" -> DECIMAL(9,2)]")
                    );
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    private static StringSink expectedDirectColumnText(int queryIndex, String[] samples, int totalRows) {
        final StringSink sink = new StringSink();
        for (int i = 0; i < totalRows; i++) {
            final boolean isFlag = i % 3 != 0;
            final String text = samples[i % samples.length];
            switch (queryIndex) {
                case 0 -> {
                    if (!isFlag) {
                        continue;
                    }
                    if (text == null) {
                        sink.put("-1\t-1\t-1\t-1\n");
                    } else {
                        final int utf8Bytes = text.getBytes(StandardCharsets.UTF_8).length;
                        sink.put(text.codePointCount(0, text.length())).put('\t')
                                .put(utf8Bytes).put('\t')
                                .put(text.length()).put('\t')
                                .put(utf8Bytes).put('\n');
                    }
                }
                case 1 -> {
                    if (!isFlag) {
                        continue;
                    }
                    sink.put(text != null).put('\t')
                            .put(text != null && text.startsWith("a")).put('\t')
                            .put(text != null && text.startsWith("text")).put('\t')
                            .put(text != null && text.startsWith("text ")).put('\t')
                            .put(text != null && text.startsWith("text 9")).put('\t')
                            .put(text != null && text.startsWith("text 999")).put('\t')
                            .put(text != null && text.startsWith("caf\u00e9")).put('\n');
                }
                case 2 -> sink.put(text != null).put('\t')
                        .put(text != null && text.startsWith("a")).put('\t')
                        .put(text != null && text.startsWith("text")).put('\t')
                        .put(text != null && text.startsWith("text 9")).put('\t')
                        .put(text != null && text.startsWith("text 999")).put('\t')
                        .put(text != null && text.startsWith("caf\u00e9")).put('\n');
                case 3 -> {
                    if (!isFlag) {
                        continue;
                    }
                    final String lower = text == null ? null : text.toLowerCase(Locale.ROOT);
                    final boolean startsText9 = text != null && text.startsWith("text 9");
                    final boolean iStartsText9 = lower != null && lower.startsWith("text 9");
                    final boolean iStartsCafe = lower != null && lower.startsWith("caf\u00e9");
                    final boolean containsMid = text != null && text.contains("mid");
                    sink.put(startsText9).put('\t')
                            .put(iStartsText9).put('\t')
                            .put(iStartsCafe).put('\t')
                            .put(startsText9).put('\t')
                            .put(startsText9).put('\t')
                            .put(iStartsCafe).put('\t')
                            .put(containsMid).put('\n');
                }
                case 4 -> {
                    if (!isFlag) {
                        continue;
                    }
                    if (text == null) {
                        sink.put("-1\t-1\tfalse\tfalse\tfalse\tfalse\n");
                    } else {
                        final String upper = text.toUpperCase(Locale.ROOT);
                        final boolean startsUpperText9 = upper.startsWith("TEXT 9");
                        // upper(v) returns STRING, so length(v2) measures UTF-16 code units while length_bytes(v2) measures UTF-8 bytes.
                        sink.put(upper.length()).put('\t')
                                .put(upper.getBytes(StandardCharsets.UTF_8).length).put('\t')
                                .put(startsUpperText9).put('\t')
                                .put(startsUpperText9).put('\t')
                                .put(startsUpperText9).put('\t')
                                .put(startsUpperText9).put('\n');
                    }
                }
                default -> throw new AssertionError("unexpected queryIndex: " + queryIndex);
            }
        }
        return sink;
    }

    private String runAndCaptureBatchError(String sql) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final StringSink sink = new StringSink();
            println(factory.getMetadata(), cursor, sink);
            return null;
        } catch (Throwable th) {
            return th.getClass().getName() + ": " + th.getMessage();
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * Evaluates the program of {@code writer} over the first batch of {@code sql}, whose columns are its inputs.
     */
    private static void evaluateProgram(NativeProgramWriter writer, String sql, Evaluated evaluated) throws Exception {
        final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT);
        final long program = NativeExpressions.createProgram(allocator, writer.program(), writer.size());
        long state = 0;
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            state = NativeExpressions.createState(program, allocator);
            final ResultBatch batch = ResultBatch.of(cursor);
            Assert.assertNotNull(batch);
            Assert.assertTrue(batch.ensureRows());
            final int rows = batch.remaining();
            final int columnCount = factory.getMetadata().getColumnCount();
            final long descs = Unsafe.malloc((long) columnCount * NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i < columnCount; i++) {
                    final ColumnView view = batch.denseColumn(i);
                    Assert.assertNotNull(view);
                    NativeExpressionComparison.describe(descs + (long) i * NativeExpressions.COLUMN_DESC_SIZE, view, factory.getMetadata().getColumnType(i));
                }
                NativeExpressions.open(state);
                NativeExpressions.evaluate(state, descs, columnCount, rows);
                evaluated.check(state, rows);
            } finally {
                Unsafe.free(descs, (long) columnCount * NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
            NativeExpressions.destroyState(state);
            NativeExpressions.destroyProgram(program);
        }
    }

    private static String readPolicyText(Function value, int type) {
        return switch (type) {
            case ColumnType.BYTE -> Integer.toString(value.getByte(null));
            case ColumnType.SHORT -> Integer.toString(value.getShort(null));
            case ColumnType.CHAR -> Integer.toString(value.getChar(null));
            case ColumnType.INT -> Integer.toString(value.getInt(null));
            case ColumnType.LONG -> Long.toString(value.getLong(null));
            case ColumnType.FLOAT -> Float.toString(value.getFloat(null));
            case ColumnType.DOUBLE -> Double.toString(value.getDouble(null));
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }

    /**
     * The VARCHAR of {@code bytes}, which may be no UTF-8.
     */
    private static Utf8String varcharOf(byte[] bytes) {
        boolean isAscii = true;
        for (byte b : bytes) {
            isAscii &= b >= 0;
        }
        return new Utf8String(bytes, isAscii);
    }

    @FunctionalInterface
    private interface Evaluated {
        void check(long state, int rows);
    }
}
