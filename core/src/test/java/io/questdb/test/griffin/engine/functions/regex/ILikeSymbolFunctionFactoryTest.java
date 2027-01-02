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
import io.questdb.griffin.engine.functions.regex.AbstractLikeSymbolFunctionFactory;
import io.questdb.std.Chars;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class ILikeSymbolFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testBindVariableConcatIndexed() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_symbol('aha','hhh') name from long_sequence(10))");

            bindVariableService.setStr(0, "H");
            try (RecordCursorFactory factory = select("select * from x where name ilike '%' || $1 || '%'")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                    Assert.assertNotEquals(-1, sink.toString().indexOf('h'));
                }
            }
        });
    }

    @Test
    public void testBindVariableConcatNamed() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_symbol('aha','hhh') name from long_sequence(10))");

            bindVariableService.setStr("str", "H");
            try (RecordCursorFactory factory = select("select * from x where name ilike '%' || :str || '%'")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                    Assert.assertNotEquals(-1, sink.toString().indexOf('h'));
                }
            }
        });
    }

    @Test
    public void testBindVariableCaseEquivalentRebindReusesSymbolKeys() throws Exception {
        // Exercises legacy AbstractLikeSymbolFunctionFactory symbol-key scan caching counter.
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("CREATE TABLE x (sym SYMBOL)");
            execute("INSERT INTO x VALUES ('alpha'), ('Apex'), ('beta')");

            try {
                for (int mode = 0; mode < 2; mode++) {
                    final boolean isParallelFilterEnabled = mode == 0;
                    sqlExecutionContext.setParallelFilterEnabled(isParallelFilterEnabled);
                    try (RecordCursorFactory factory = select("SELECT sym FROM x WHERE sym ILIKE $1")) {
                        AbstractLikeSymbolFunctionFactory.testSymbolKeyScans.set(0);
                        AbstractLikeSymbolFunctionFactory.isSymbolKeyScanCounterEnabled = true;
                        try {
                            bindVariableService.setStr(0, "A%");
                            drain(factory);
                            Assert.assertEquals(1, AbstractLikeSymbolFunctionFactory.testSymbolKeyScans.get());

                            bindVariableService.setStr(0, "a%");
                            drain(factory);
                            Assert.assertEquals(
                                    "a case-equivalent ILIKE rebind must reuse the matched keys [parallel="
                                            + isParallelFilterEnabled + ']',
                                    1,
                                    AbstractLikeSymbolFunctionFactory.testSymbolKeyScans.get()
                            );

                            drain(factory);
                            Assert.assertEquals(
                                    "an unchanged lower-case ILIKE bind must reuse the matched keys [parallel="
                                            + isParallelFilterEnabled + ']',
                                    1,
                                    AbstractLikeSymbolFunctionFactory.testSymbolKeyScans.get()
                            );

                            bindVariableService.setStr(0, null);
                            drain(factory);
                            bindVariableService.setStr(0, "");
                            drain(factory);
                            Assert.assertEquals(1, AbstractLikeSymbolFunctionFactory.testSymbolKeyScans.get());

                            bindVariableService.setStr(0, "a%");
                            drain(factory);
                            Assert.assertEquals(2, AbstractLikeSymbolFunctionFactory.testSymbolKeyScans.get());

                            execute("INSERT INTO x VALUES ('" + (isParallelFilterEnabled ? "amber" : "atlas") + "')");
                            drain(factory);
                            Assert.assertEquals(
                                    "a changed dictionary must invalidate case-insensitive matched keys [parallel="
                                            + isParallelFilterEnabled + ']',
                                    3,
                                    AbstractLikeSymbolFunctionFactory.testSymbolKeyScans.get()
                            );
                        } finally {
                            AbstractLikeSymbolFunctionFactory.isSymbolKeyScanCounterEnabled = false;
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
        }));
    }

    @Test
    public void testBindVariableUpperCaseRetainedFactoryReusesSymbolKeys() throws Exception {
        // Exercises legacy AbstractLikeSymbolFunctionFactory symbol-key scan caching counter.
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT rnd_symbol(20_000, 8, 12, 0) sym FROM long_sequence(20_000))");

            bindVariableService.setStr(0, "A%");
            try {
                for (int mode = 0; mode < 2; mode++) {
                    final boolean isParallelFilterEnabled = mode == 0;
                    sqlExecutionContext.setParallelFilterEnabled(isParallelFilterEnabled);
                    try (RecordCursorFactory factory = select("SELECT sym FROM x WHERE sym ILIKE $1")) {
                        AbstractLikeSymbolFunctionFactory.testSymbolKeyScans.set(0);
                        AbstractLikeSymbolFunctionFactory.isSymbolKeyScanCounterEnabled = true;
                        try {
                            for (int i = 0; i < 3; i++) {
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        // drain the cursor
                                    }
                                }
                            }
                            Assert.assertEquals(
                                    "an unchanged upper-case ILIKE bind and dictionary must reuse the matched keys [parallel="
                                            + isParallelFilterEnabled + ']',
                                    1,
                                    AbstractLikeSymbolFunctionFactory.testSymbolKeyScans.get()
                            );
                        } finally {
                            AbstractLikeSymbolFunctionFactory.isSymbolKeyScanCounterEnabled = false;
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
        }));
    }

    @Test
    public void testEmptyLike() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            create table x as (
                            select cast('ABCGE' as symbol) as name from long_sequence(1)
                            union
                            select cast('SBDHDJ' as symbol) as name from long_sequence(1)
                            union
                            select cast('BDGDGGG' as symbol) as name from long_sequence(1)
                            union
                            select cast('AAAAVVV' as symbol) as name from long_sequence(1)
                            )"""
            );
            assertQuery("select * from x where name ilike ''")
                    .noLeakCheck()
                    .returns("name\n");
        });
    }

    @Test
    public void testInvalidRegex() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            create table x as (
                            select cast('ABCGE' as symbol) as name from long_sequence(1)
                            union
                            select cast('SBDHDJ' as symbol) as name from long_sequence(1)
                            union
                            select cast('BDGDGGG' as symbol) as name from long_sequence(1)
                            union
                            select cast('AAAAVVV' as symbol) as name from long_sequence(1)
                            )"""
            );
            assertQuery("select * from x where name ilike '[][n'")
                    .noLeakCheck()
                    .returns("name\n");
        });
    }

    @Test
    public void testLikeCaseInsensitive() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            create table x as (
                            select cast('ABCGE' as symbol) as name from long_sequence(1)
                            union
                            select cast('SBDHDJ' as symbol) as name from long_sequence(1)
                            union
                            select cast('BDGDGGG' as symbol) as name from long_sequence(1)
                            union
                            select cast('AAAAVVV' as symbol) as name from long_sequence(1)
                            )"""
            );
            assertQuery("select * from x where name ilike 'aBcGe'")
                    .noLeakCheck()
                    .returns("""
                            name
                            ABCGE
                            """);
        });
    }

    @Test
    public void testLikeCharacterNoMatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_symbol('a','b','c') name from long_sequence(10))");
            try (RecordCursorFactory factory = select("select * from x where name ilike 'H'")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                    Assert.assertEquals(-1, Chars.indexOf(sink, 'H'));
                }
            }
        });
    }

    @Test
    public void testLikeNoMatch() throws Exception {
        assertMemoryLeak(() -> {
                    execute("create table x as (select rnd_symbol('a','b','c') name from long_sequence(10))");
                    try (RecordCursorFactory factory = select("select * from x where name ilike 'XJ'")) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            println(factory, cursor);
                            Assert.assertEquals(-1, sink.toString().indexOf("XJ"));
                        }
                    }
                }
        );
    }

    @Test
    public void testLikePercentageAtEnd() throws Exception {
        assertMemoryLeak(() -> {
            String sql = """
                    create table x as (
                    select cast('ABCGE' as symbol) as name from long_sequence(1)
                    union
                    select cast('SBDHDJ' as symbol) as name from long_sequence(1)
                    union
                    select cast('BDGDGGG' as symbol) as name from long_sequence(1)
                    union
                    select cast('AAAAVVV' as symbol) as name from long_sequence(1)
                    )""";
            execute(sql);
            assertQuery("select * from x where name ilike 'AbC%'")
                    .noLeakCheck()
                    .returns("""
                            name
                            ABCGE
                            """);
        });
    }

    @Test
    public void testLikePercentageAtStart() throws Exception {
        assertMemoryLeak(() -> {
            String sql = """
                    create table x as (
                    select cast('ABCGE' as symbol) as name from long_sequence(1)
                    union
                    select cast('SBDHDJ' as symbol) as name from long_sequence(1)
                    union
                    select cast('BDGDGGG' as symbol) as name from long_sequence(1)
                    union
                    select cast('AAAAVVV' as symbol) as name from long_sequence(1)
                    )""";
            execute(sql);
            assertQuery("select * from x where name ilike '%GgG'")
                    .noLeakCheck()
                    .returns("""
                            name
                            BDGDGGG
                            """);
        });
    }

    @Test
    public void testLikePercentageAtStartAndEnd() throws Exception {
        assertMemoryLeak(() -> {
            String sql = """
                    create table x as (
                    select cast('ABCGE' as symbol) as name from long_sequence(1)
                    union
                    select cast('SBDHDJ' as symbol) as name from long_sequence(1)
                    union
                    select cast('BDGDGGG' as symbol) as name from long_sequence(1)
                    union
                    select cast('AAAAVVV' as symbol) as name from long_sequence(1)
                    )""";
            execute(sql);
            assertQuery("select * from x where name ilike '%BcG%'")
                    .noLeakCheck()
                    .returns("""
                            name
                            ABCGE
                            """);
        });
    }

    @Test
    public void testLikeStringUnderscoreAtStartAndEnd() throws Exception {
        assertMemoryLeak(() -> {
            String sql = """
                    create table x as (
                    select cast('ABCGE' as symbol) as name from long_sequence(1)
                    union
                    select cast('SBDHDJ' as symbol) as name from long_sequence(1)
                    union
                    select cast('BDGDGGG' as symbol) as name from long_sequence(1)
                    union
                    select cast('AAAAVVV' as symbol) as name from long_sequence(1)
                    )""";
            execute(sql);
            assertQuery("select * from x where name ilike '_BC__'")
                    .noLeakCheck()
                    .returns("""
                            name
                            ABCGE
                            """);
        });
    }

    @Test
    public void testLikeUnderscoreAndPercentage() throws Exception {
        assertMemoryLeak(() -> {
            String sql = """
                    create table x as (
                    select cast('ABCGE' as symbol) as name from long_sequence(1)
                    union
                    select cast('SBDHDJ' as symbol) as name from long_sequence(1)
                    union
                    select cast('BDGDGGG' as symbol) as name from long_sequence(1)
                    union
                    select cast('AAAAVVV' as symbol) as name from long_sequence(1)
                    )""";
            execute(sql);
            assertQuery("select * from x where name ilike '_B%'")
                    .noLeakCheck()
                    .returns("""
                            name
                            ABCGE
                            SBDHDJ
                            """);
        });
    }

    @Test
    public void testNonConstantExpression() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_symbol('a','b','c') name from long_sequence(10))");
            assertQuery("select * from x where name ilike rnd_str('foo','bar')")
                    .fails(33, "use constant or bind variable");
        });
    }

    @Test
    public void testNonStaticSymbolTable() throws Exception {
        assertMemoryLeak(() -> {
            final String expected = """
                    name
                    ope
                    ope
                    ope
                    ope
                    ope
                    ope
                    ope
                    ope
                    ope
                    """;
            execute("create table x as (select rnd_str('jjke', 'jio2', 'ope', 'nbbe', null) name from long_sequence(50))");

            try (RecordCursorFactory factory = select("(select name::symbol name from x) where name ilike '%Op%'")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                    TestUtils.assertEquals(expected, sink);
                }
            }
        });
    }

    @Test
    public void testNotLikeCharacterMatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_symbol('a', 'BC', 'h', 'H', 'k') name from long_sequence(20))");
            assertQuery("select * from x where not name ilike 'H'")
                    .noLeakCheck()
                    .returns("""
                            name
                            a
                            BC
                            BC
                            k
                            BC
                            BC
                            BC
                            k
                            BC
                            BC
                            a
                            k
                            """);
        });
    }

    @Test
    public void testNotLikeStringMatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_symbol('kk', 'xJ', 'Xj', 'GU', 'XJ') name from long_sequence(20))");
            assertQuery("select * from x where not name ilike 'XJ'")
                    .noLeakCheck()
                    .returns("""
                            name
                            kk
                            GU
                            GU
                            GU
                            GU
                            kk
                            """);
        });
    }

    @Test
    public void testNullRegex() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_symbol('jjke', 'jio2', 'ope', 'nbbe', null) name from long_sequence(2000))");
            assertQuery("select * from x where name ilike null")
                    .noLeakCheck()
                    .expectSize()
                    .returns("name\n");
        });
    }

    @Test
    public void testSimple() throws Exception {
        assertMemoryLeak(() -> {
            final String expected = """
                    name
                    ope
                    ope
                    ope
                    ope
                    ope
                    ope
                    ope
                    ope
                    ope
                    """;
            execute("create table x as (select rnd_symbol('jjke', 'jio2', 'ope', 'nbbe', null) name from long_sequence(50))");

            try (RecordCursorFactory factory = select("select * from x where name ilike '%OP%'")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                    TestUtils.assertEquals(expected, sink);
                }
            }
        });
    }

    @Test
    public void testSimplePatternLike() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x ( s symbol ) ");
            execute("insert into x values ( 'foo' ), ( 'foobar' ), ( null ) ");

            assertLike("s\n", "select * from x where s ilike 'f'");
            assertLike("s\n", "select * from x where s ilike '_'");
            assertLike("s\nfoo\nfoobar\n", "select * from x where s ilike '%'");
            assertLike("s\nfoo\nfoobar\n", "select * from x where s ilike 'f%'");
            assertLike("s\nfoobar\n", "select * from x where s ilike '%r'");
            assertLike("s\nfoo\nfoobar\n", "select * from x where s ilike 'fOO%'");
            assertLike("s\nfoobar\n", "select * from x where s ilike '%baR'");
            assertLike("s\nfoo\nfoobar\n", "select * from x where s ilike '%OO%'");
            assertLike("s\nfoo\nfoobar\n", "select * from x where s ilike '%%'");
            assertLike("s\n", "select * from x where s ilike '%\\%'");
            assertLike("s\n", "select * from x where s ilike '\\_'");
        });
    }

    @Test
    public void testSimplePatternLikeNonAscii() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x ( s symbol ) ");
            execute("insert into x values ( 'фу' ), ( 'фубар' ), ( null ) ");

            assertLike("s\n", "select * from x where s ilike 'ф'");
            assertLike("s\n", "select * from x where s ilike '_'");
            assertLike("s\nфу\nфубар\n", "select * from x where s ilike '%'");
            assertLike("s\nфу\nфубар\n", "select * from x where s ilike 'ф%'");
            assertLike("s\nфубар\n", "select * from x where s ilike '%р'");
            assertLike("s\nфу\nфубар\n", "select * from x where s ilike 'фУ%'");
            assertLike("s\nфу\n", "select * from x where s ilike 'фУ'");
            assertLike("s\nфубар\n", "select * from x where s ilike '%баР'");
            assertLike("s\nфу\nфубар\n", "select * from x where s ilike '%У%'");
        });
    }

    private void drain(RecordCursorFactory factory) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                // drain the cursor
            }
        }
    }

    private void assertLike(String expected, String query) throws Exception {
        assertQuery(query)
                .noLeakCheck()
                .returns(expected);
    }
}
