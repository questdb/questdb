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

import io.questdb.griffin.engine.functions.regex.MatchSymbolFunctionFactory;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import org.junit.Assert;
import org.junit.Test;

/**
 * Each test passes json_extract() as an argument that the factory, the function it returns, or
 * the parser on a failed compile must close. json_extract() owns native memory, so the memory
 * leak check catches an argument that nobody closes.
 */
public class DroppedArgumentLeakTest extends AbstractCairoTest {

    @Test
    public void testBetweenTimestampNullBound() throws Exception {
        assertNoLeak("json_extract(v, '$.t')::timestamp BETWEEN null AND '2030-01-01'", "false");
    }

    @Test
    public void testBindVariableTypeErrorClosesArguments() throws Exception {
        // the parser fails to type the bind variable that coalesce() takes as a variadic argument
        assertFailsWithoutLeak("coalesce(json_extract(v, '$.a'), $1)", "$1", "coalesce cannot be used with bind variables");
    }

    @Test
    public void testControlKeptArgument() throws Exception {
        // the factory keeps json_extract() inside the function it returns
        assertNoLeak("left(json_extract(v, '$.a'), 2)", "ab");
    }

    @Test
    public void testDateConversionErrorClosesArguments() throws Exception {
        // the parser fails to read the literal as the DATE that '<' takes
        assertFailsWithoutLeak("json_extract(v, '$.t')::date < 'not-a-date'", "'not-a-date'", "Invalid date");
    }

    @Test
    public void testEqBooleanNull() throws Exception {
        assertNoLeak("NULL = json_extract(v, '$.i')::boolean", "false");
    }

    @Test
    public void testEqByteNull() throws Exception {
        assertNoLeak("NULL = json_extract(v, '$.i')::int::byte", "false");
    }

    @Test
    public void testEqShortNull() throws Exception {
        assertNoLeak("NULL = json_extract(v, '$.i')::short", "false");
    }

    @Test
    public void testGeoDistanceNullPoint() throws Exception {
        assertNoLeak("geo_distance_meters(null, 1.0, json_extract(v, '$.n')::double, 1.0)", "null");
    }

    @Test
    public void testLevelTwoPriceNullTarget() throws Exception {
        assertNoLeak("l2price(NULL, json_extract(v, '$.n')::double, 1.0)", "null");
    }

    @Test
    public void testLeftNullCount() throws Exception {
        assertNoLeak("left(json_extract(v, '$.a'), null)", "");
    }

    @Test
    public void testLikeNullPattern() throws Exception {
        assertNoLeak("json_extract(v, '$.a') LIKE null", "false");
    }

    @Test
    public void testMatchBindVariablePattern() throws Exception {
        assertNoLeakWithBindVariable("v ~ json_extract($1, '$.p')", "{\"p\":\"abc\"}", "true");
    }

    @Test
    public void testMatchBindVariablePatternPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (v VARCHAR)");
            bindVariableService.setStr(0, "{\"p\":\"abc\"}");
            assertQuery("SELECT v ~ json_extract($1, '$.p') r FROM x")
                    .noLeakCheck()
                    .assertsPlanContaining("v ~ json_extract(");
        });
    }

    @Test
    public void testMatchNullPattern() throws Exception {
        assertNoLeak("json_extract(v, '$.a') ~ null", "false");
    }

    @Test
    public void testMatchSymbolBindVariablePattern() throws Exception {
        assertSymbolMatchNoLeak(
                "SELECT s ~ json_extract($1, '$.p') r FROM t",
                """
                        r
                        true
                        false
                        true
                        false
                        """,
                true,
                true
        );
    }

    @Test
    public void testMatchSymbolBindVariablePatternFilter() throws Exception {
        // the filter keeps the result buffers of json_extract() after the cursor closes, see
        // https://github.com/questdb/questdb/issues/8730
        assertSymbolMatchNoLeak(
                "SELECT s FROM t WHERE s ~ json_extract($1, '$.p')",
                """
                        s
                        abc
                        zabcz
                        """,
                false,
                false
        );
    }

    @Test
    public void testMatchSymbolBindVariablePatternPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL)");
            bindVariableService.setStr(0, "{\"p\":\"abc\"}");
            assertQuery("SELECT s ~ json_extract($1, '$.p') r FROM t")
                    .noLeakCheck()
                    .assertsPlanContaining("s ~ json_extract(");
        });
    }

    @Test
    public void testRegexpReplaceBindVariablePattern() throws Exception {
        assertNoLeakWithBindVariable(
                "regexp_replace(v, json_extract($1, '$.p'), 'y')",
                "{\"p\":\"abc\"}",
                "{\"a\":\"y,def\",\"i\":1,\"n\":1.5,\"t\":\"2020-01-01T00:00:00.000000Z\"}"
        );
    }

    @Test
    public void testRegexpReplaceBindVariableReplacement() throws Exception {
        assertNoLeakWithBindVariable(
                "regexp_replace(v, 'abc', json_extract($1, '$.p'))",
                "{\"p\":\"y\"}",
                "{\"a\":\"y,def\",\"i\":1,\"n\":1.5,\"t\":\"2020-01-01T00:00:00.000000Z\"}"
        );
    }

    @Test
    public void testReplaceEmptySearch() throws Exception {
        assertNoLeak("replace(json_extract(v, '$.a'), '', json_extract(v, '$.a'))", "abc,def");
    }

    @Test
    public void testReplaceNullReplacement() throws Exception {
        assertNoLeak("replace(json_extract(v, '$.a'), 'x', null)", "");
    }

    @Test
    public void testReplaceNullSearch() throws Exception {
        assertNoLeak("replace(json_extract(v, '$.a'), null, 'y')", "");
    }

    @Test
    public void testRightNullCount() throws Exception {
        assertNoLeak("right(json_extract(v, '$.a'), null)", "");
    }

    @Test
    public void testRoundNullScale() throws Exception {
        assertNoLeak("round(json_extract(v, '$.n')::double, null)", "null");
    }

    @Test
    public void testSplitPartNullIndex() throws Exception {
        assertNoLeak("split_part(json_extract(v, '$.a'), ',', null)", "");
    }

    @Test
    public void testStrPosNullSubstring() throws Exception {
        assertNoLeak("strpos(json_extract(v, '$.a'), null)", "null");
    }

    @Test
    public void testStringAggArgument() throws Exception {
        assertAggregateNoLeak("string_agg(json_extract(v, '$.a'), ';')", "abc,def");
    }

    @Test
    public void testStringDistinctAggArgument() throws Exception {
        assertAggregateNoLeak("string_distinct_agg(json_extract(v, '$.a'), ';')", "abc,def");
    }

    @Test
    public void testSubstringNullStart() throws Exception {
        assertNoLeak("substring(json_extract(v, '$.a')::string, null, 2)", "");
    }

    @Test
    public void testTimestampConversionErrorClosesArguments() throws Exception {
        // the parser fails to read the literal as the TIMESTAMP that datediff() takes
        assertFailsWithoutLeak(
                "datediff('d', json_extract(v, '$.t')::timestamp, 'not-a-timestamp')",
                "'not-a-timestamp'",
                "Invalid date"
        );
    }

    @Test
    public void testTimestampSequenceStep() throws Exception {
        assertNoLeak("timestamp_sequence(0, json_extract(v, '$.i')::long)", "1970-01-01T00:00:00.000000Z", false);
    }

    // The GROUP BY factory keeps the json_extract() parser state of its per-worker functions
    // until the factory closes, which is more than the cursor may keep after it closes.
    private void assertAggregateNoLeak(String expression, String expectedValue) throws Exception {
        assertNoLeak(expression, expectedValue, false, false);
    }

    private void assertFailsWithoutLeak(String expression, String offendingToken, String message) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (v VARCHAR)");
            execute("""
                    INSERT INTO x VALUES ('{"t":"2020-01-01T00:00:00.000000Z"}')
                    """);
            final String sql = "SELECT " + expression + " r FROM x";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf(offendingToken), message);
        });
    }

    private void assertNoLeak(String expression, String expectedValue) throws Exception {
        assertNoLeak(expression, expectedValue, true, true);
    }

    private void assertNoLeak(String expression, String expectedValue, boolean supportsRandomAccess) throws Exception {
        assertNoLeak(expression, expectedValue, supportsRandomAccess, true);
    }

    private void assertNoLeak(
            String expression,
            String expectedValue,
            boolean supportsRandomAccess,
            boolean checkCursorMemory
    ) throws Exception {
        assertNoLeak(expression, null, expectedValue, supportsRandomAccess, checkCursorMemory);
    }

    private void assertNoLeak(
            String expression,
            String bindValue,
            String expectedValue,
            boolean supportsRandomAccess,
            boolean checkCursorMemory
    ) throws Exception {
        assertMemoryLeak(() -> {
            if (bindValue != null) {
                bindVariableService.setStr(0, bindValue);
            }
            execute("CREATE TABLE x (v VARCHAR)");
            execute("""
                    INSERT INTO x VALUES ('{"a":"abc,def","i":1,"n":1.5,"t":"2020-01-01T00:00:00.000000Z"}')
                    """);
            final QueryAssertion assertion = assertQuery("SELECT " + expression + " r FROM x")
                    .noLeakCheck()
                    .expectSize()
                    .supportsRandomAccess(supportsRandomAccess);
            if (!checkCursorMemory) {
                assertion.noMemoryUsageCheck();
            }
            assertion.returns("r\n" + expectedValue + "\n");
        });
    }

    // json_extract() over the bind variable $1 is a runtime constant that allocates its result
    // buffers in init() and frees them in cursorClosed(). The cursor memory check confirms that the
    // function that keeps it passes cursorClosed() on.
    private void assertNoLeakWithBindVariable(String expression, String bindValue, String expectedValue) throws Exception {
        assertNoLeak(expression, bindValue, expectedValue, true, true);
    }

    // A symbol column with a static symbol table matches a runtime-constant pattern through the
    // pattern function that scans the symbol keys, which the scan counter confirms.
    private void assertSymbolMatchNoLeak(
            String query,
            String expected,
            boolean isSizeExpected,
            boolean isCursorMemoryChecked
    ) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL)");
            execute("INSERT INTO t VALUES ('abc'), ('xyz'), ('zabcz'), (NULL)");
            bindVariableService.setStr(0, "{\"p\":\"abc\"}");
            MatchSymbolFunctionFactory.testSymbolKeyScans.set(0);
            MatchSymbolFunctionFactory.isSymbolKeyScanCounterEnabled = true;
            try {
                final QueryAssertion assertion = assertQuery(query).noLeakCheck();
                if (isSizeExpected) {
                    assertion.expectSize();
                }
                if (!isCursorMemoryChecked) {
                    assertion.noMemoryUsageCheck();
                }
                assertion.returns(expected);
            } finally {
                MatchSymbolFunctionFactory.isSymbolKeyScanCounterEnabled = false;
            }
            Assert.assertTrue(MatchSymbolFunctionFactory.testSymbolKeyScans.get() > 0);
        });
    }
}
