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

package io.questdb.test.griffin.engine.functions.regex;

import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class RegexpReplaceStrFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testNullRegex() throws Exception {
        assertQuery("select regexp_replace('abc', null, 'def')")
                .expectSize()
                .returns("""
                        regexp_replace
                        
                        """);
    }

    @Test
    public void testNullReplacement() throws Exception {
        assertQuery("select regexp_replace('abc', 'a', null)")
                .expectSize()
                .returns("""
                        regexp_replace
                        
                        """);
    }

    @Test
    public void testRegexSyntaxError() throws Exception {
        assertFailure(
                "[35] Dangling meta character '*'",
                "select regexp_replace('a b c', 'XJ**', ' ')"
        );
    }

    @Test
    public void testSimple() throws Exception {
        assertMemoryLeak(() -> {
            final String expected = """
                    regexp_replace
                    example1.com
                    http://example3.com
                    example2.com
                    
                    example2.com
                    """;
            execute("create table x as (select rnd_str('https://example1.com/abc','https://example2.com/def','http://example3.com',null) url from long_sequence(5))");
            assertQuery("select regexp_replace(url, '^https?://(?:www\\.)?([^/]+)/.*$', '$1') from x")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testStackOverFlowError() throws Exception {
        StringSink sink1 = new StringSink(8192);
        sink1.put("select regexp_replace('test(");
        for (int i = 0; i < 2000; i++) {
            if (i > 0) {
                sink1.put(',');
            }
            sink1.put("address");
        }
        sink1.put(")', ");
        sink1.put("'\\s*\\(([^()]|\\(([^()])*\\))*\\)\\s*', '()')");
        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
            // The batch engine evaluates regexes with a linear-time NFA engine and avoids Java's backtracking StackOverflowError.
            assertQuery(sink1.toString())
                    .expectSize()
                    .returns("""
                            regexp_replace
                            test()
                            """);
        } else {
            assertFailure("regexp_replace failed [position=", sink1);
        }
    }

    @Test
    public void testWhenChainedCallsExceedsMaxLengthExceptionIsThrown() throws Exception {
        assertFailure(
                "breached memory limit set for regexp_replace(SSS) [maxLength=1048576]",
                "select regexp_replace(regexp_replace(regexp_replace(regexp_replace( 'aaaaaaaaaaaaaaaaaaaa', 'a', 'aaaaaaaaaaaaaaaaaaaa'), 'a', 'aaaaaaaaaaaaaaaaaaaa'), 'a', 'aaaaaaaaaaaaaaaaaaaa'), 'a', 'aaaaaaaaaaaaaaaaaaaa')"
        );
    }

    private void assertFailure(CharSequence expectedMsg, CharSequence sql) throws Exception {
        assertMemoryLeak(() -> {
            try (
                    final RecordCursorFactory factory = select(sql);
                    final RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                println(factory, cursor);
                Assert.fail();
            } catch (Exception e) {
                TestUtils.assertContains(e.getMessage(), expectedMsg);
            }
        });
    }
}
