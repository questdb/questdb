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

package io.questdb.test.griffin.engine.functions.json;

import io.questdb.PropertyKey;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cutlass.http.TestHttpClient;
import org.junit.Assert;
import org.junit.Test;

public class JsonExtractVarcharFunctionFactoryTest extends AbstractCairoTest {
    @Test
    public void test10000() throws Exception {
        assertMemoryLeak(() -> {
            final String json = "'{\"path\": 10000.5}'";
            final String expected = """
                    json_extract
                    10000.5
                    """;
            execute("create table json_test as (select " + json + "::varchar text)");
            assertQuery("select json_extract(" + json + ", '.path')")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("select json_extract(text, '.path') from json_test")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testArray() throws Exception {
        assertMemoryLeak(() -> {
            final String json = "'{\"path\": [1, 2, 3]}'";
            final String expected = """
                    json_extract
                    [1, 2, 3]
                    """;
            execute("create table json_test as (select " + json + "::varchar text)");
            assertQuery("select json_extract(" + json + ", '.path')")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("select json_extract(text, '.path') from json_test")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testBigNumber() throws Exception {
        assertMemoryLeak(() -> {
            final String json = "'{\"path\": 100000000000000000000000000}'";
            final String expected = """
                    json_extract
                    100000000000000000000000000
                    """;
            execute("create table json_test as (select " + json + "::varchar text)");
            assertQuery("select json_extract(" + json + ", '.path')")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("select json_extract(text, '.path') from json_test")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testColumnAsJsonPath() throws Exception {
        assertMemoryLeak(() -> {
            final String json = "'{\"path\": 0.0000000000000000000000000001}'";
            execute("create table json_test as (select " + json + "::varchar text, '.path' path)");
            assertQuery("select json_extract(text, path) from json_test")
                    .fails(26, "constant or bind variable expected");
        });
    }

    @Test
    public void testDblPrecision() throws Exception {
        assertMemoryLeak(() -> {
            final String json = "'{\"path\": 0.0000000000000000000000000001}'";
            final String expected = """
                    json_extract
                    0.0000000000000000000000000001
                    """;
            execute("create table json_test as (select " + json + "::varchar text)");
            assertQuery("select json_extract(" + json + ", '.path')")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("select json_extract(text, '.path') from json_test")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testDict() throws Exception {
        assertMemoryLeak(() -> {
            final String json = "'{\"path\": {\"a\": 1, \"b\": 2}}'";
            final String expected = """
                    json_extract
                    {"a": 1, "b": 2}
                    """;
            execute("create table json_test as (select " + json + "::varchar text)");
            assertQuery("select json_extract(" + json + ", '.path')")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("select json_extract(text, '.path') from json_test")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testEdgeCaseWhitespaceInt() throws Exception {
        assertMemoryLeak(
                () -> {
                    final String json = """
                            '{"path1": "  abc  ", "path2": [  1,  2,   3 ], "path4":\s
                            [\r
                             1,\r\
                            2 ,
                              3  \t, 4,
                            
                            5 \r
                             ]}'""";
                    execute("create table json_test as (select " + json + "::varchar text)");
                    assertQuery("select json_extract(text, '.path2[2]')::int k from json_test")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    k
                                    3
                                    """);
                }
        );
    }

    @Test
    public void testEmptyJson() throws Exception {
        assertMemoryLeak(() -> {
            final String json = "'{}'";
            final String expected = """
                    json_extract
                    
                    """;
            execute("create table json_test as (select " + json + "::varchar text)");
            assertQuery("select json_extract(" + json + ", '.path')")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("select json_extract(text, '.path') from json_test")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testExtractChar() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table json_test (text varchar)");
            execute("insert into json_test values ('{\"path\": \"c\"}')");
            execute("insert into json_test values ('{\"path\": \"2klll\"}')");
            execute("insert into json_test values ('{\"path\": \"a\"}')");
            execute("insert into json_test values ('{\"path2\": \"4\"}')");
            execute("insert into json_test values ('{\"path\": \"1\"}')");
            assertQuery("select json_extract(text, '.path')::char x from json_test order by 1 desc")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x
                            c
                            a
                            2
                            1
                            
                            """);
        });
    }

    @Test
    public void testExtractString() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table json_test (text varchar)");
            execute("insert into json_test values ('{\"path\": \"blue\"}')");
            execute("insert into json_test values ('{\"path\": \"klll\"}')");
            execute("insert into json_test values ('{\"path\": \"appl\"}')");
            execute("insert into json_test values ('{\"path2\": \"4\"}')");
            execute("insert into json_test values ('{\"path\": \"1on1\"}')");
            assertSqlWithTypes(
                    """
                            x
                            klll:STRING
                            blue:STRING
                            appl:STRING
                            1on1:STRING
                            :STRING
                            """,
                    "select json_extract(text, '.path')::string x from json_test order by 1 desc"
            );
        });
    }

    @Test
    public void testExtractSymbol() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table json_test (text varchar)");
            execute("insert into json_test values ('{\"path\": \"blue\"}')");
            execute("insert into json_test values ('{\"path\": \"klll\"}')");
            execute("insert into json_test values ('{\"path\": \"appl\"}')");
            execute("insert into json_test values ('{\"path2\": \"4\"}')");
            execute("insert into json_test values ('{\"path\": \"1on1\"}')");
            assertSqlWithTypes(
                    """
                            x
                            klll:SYMBOL
                            blue:SYMBOL
                            appl:SYMBOL
                            1on1:SYMBOL
                            :SYMBOL
                            """,
                    "select json_extract(text, '.path')::symbol x from json_test order by 1 desc"
            );
        });
    }

    @Test
    public void testExtractUUID() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table json_test (text varchar)");
            execute("insert into json_test values ('{\"path\": \"6e18f80d-8b8f-4561-a9c8-703b73d5560d\"}')");
            execute("insert into json_test values ('{\"path\": \"7d4bb839-98e4-4c31-9a5a-2dc39834a2a2\"}')");
            execute("insert into json_test values ('{\"path\": \"58e9a7c6-6112-4c48-8723-8765c706773a\"}')");
            assertQuery("select json_extract(text, '.path')::uuid x from json_test order by 1 desc")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x
                            7d4bb839-98e4-4c31-9a5a-2dc39834a2a2
                            6e18f80d-8b8f-4561-a9c8-703b73d5560d
                            58e9a7c6-6112-4c48-8723-8765c706773a
                            """);
        });
    }

    @Test
    public void testGeoHash() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table json_test (text varchar)");
            execute("insert into json_test values ('{\"path\": \"sp052w9\"}')");
            execute("insert into json_test values ('{\"path\": \"gbsuv7z\"}')");
            execute("insert into json_test values ('{\"path\": null}')");
            execute("insert into json_test values ('{\"path2\": \"4\"}')");
            execute("insert into json_test values ('{\"path\": \"1on1\"}')");
            assertSqlWithTypes(
                    """
                            x
                            sp052w9:GEOHASH(7c)
                            gbsuv7z:GEOHASH(7c)
                            :GEOHASH(7c)
                            :GEOHASH(7c)
                            :GEOHASH(7c)
                            """,
                    "select cast(json_extract(text, '.path') as geohash(7c)) x from json_test order by 1 desc"
            );
        });
    }

    @Test
    public void testHttpAccess() throws Exception {
        final String json = "'{\"path\": 0.0000000000000000000000000001}'";
        getSimpleTester().run((engine, sqlExecutionContext) -> {
            try (TestHttpClient httpClient = new TestHttpClient()) {
                engine.execute("create table json_test as (select " + json + "::varchar text)", sqlExecutionContext);
                httpClient.assertGet(
                        "{\"query\":\"select json_extract(text, '.path') from json_test\",\"columns\":[{\"name\":\"json_extract\",\"type\":\"VARCHAR\"}],\"timestamp\":-1,\"dataset\":[[\"0.0000000000000000000000000001\"]],\"count\":1}",
                        "select json_extract(text, '.path') from json_test");
            }
        });
    }

    @Test
    public void testInt() throws Exception {
        assertQuery("select json_extract('{\"path\": 123}'::varchar, '.path')")
                .noLeakCheck()
                .returnsOnce("""
                        json_extract
                        123
                        """);
    }

    @Test
    public void testLazyAndBoundedSinkAllocation() throws Exception {
        // Verifies legacy Java JsonExtractVarcharFunctionFactory eager open-time sink allocation and cursor-close deflation.
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("""
                    create table json_lazy as (
                        select x::int id,
                            '{"a":"hello","outer":{"inner":"ok"},"ts":"2024-01-01T00:00:00.000000Z","d":"2024-01-01","ip":"1.2.3.4"}'::varchar text
                        from long_sequence(5)
                    )
                    """);

            // VARCHAR, TIMESTAMP, DATE, IPv4, nested json_extract, and A/B self-comparison
            // must all allocate 0 output sink bytes at compile/init time, grow lazily bounded
            // to the input size, and deflate cleanly on cursor close.
            final String sql = "select "
                    + "json_extract(text, '$.a') v, "
                    + "json_extract(text, '$.ts')::timestamp ts, "
                    + "json_extract(text, '$.d')::date d, "
                    + "json_extract(text, '$.ip')::ipv4 ip, "
                    + "json_extract(json_extract(text, '$.outer'), '$.inner') nested, "
                    + "(json_extract(text, '$.a') = json_extract(text, '$.a')) eq "
                    + "from json_lazy";
            final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
            final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);

                for (int run = 0; run < 2; run++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // init() allocates only the tiny JSON pointer sinks, never 1 MiB / 2 MiB output buffers.
                        final long sinkAtOpen = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore;
                        Assert.assertTrue("expected small sink delta at open, got=" + sinkAtOpen, sinkAtOpen > 0 && sinkAtOpen < 4 * 1024);

                        assertCursorTwoPass("""
                                v\tts\td\tip\tnested\teq
                                hello\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000Z\t1.2.3.4\tok\ttrue
                                hello\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000Z\t1.2.3.4\tok\ttrue
                                hello\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000Z\t1.2.3.4\tok\ttrue
                                hello\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000Z\t1.2.3.4\tok\ttrue
                                hello\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000Z\t1.2.3.4\tok\ttrue
                                """, cursor, factory.getMetadata());

                        // Even after evaluating all 7 json_extract calls, live sinks stay tiny.
                        final long sinkAfterScan = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore;
                        Assert.assertTrue("expected bounded sink bytes after scan, got=" + sinkAfterScan, sinkAfterScan < 16 * 1024);

                        // Directly exercise getVarcharB() (lazily opens stateB) alongside getVarcharA(),
                        // then verify cursor.close() deflates both stateA and stateB back to 0.
                        cursor.toTop();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals("hello", cursor.getRecord().getVarcharA(0).toString());
                        Assert.assertEquals("hello", cursor.getRecord().getVarcharB(0).toString());
                    }
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                }
            }

            // Boundary near maxSize (within SIMDJSON_PADDING of maxSize) and exceeding maxSize:
            // must truncate at maxSize and never double capacity past maxSize.
            setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 4096);
            final String nearMax = "x".repeat(4070);
            final String overMax = "y".repeat(5000);
            execute("create table json_bounds (id int, text varchar)");
            execute("insert into json_bounds values (1, ''), (2, '{\"v\":\"" + nearMax + "\"}'), (3, '{\"v\":\"" + overMax + "\"}')");
            try (RecordCursorFactory factory = select("select id, length(json_extract(text, '$.v')) len from json_bounds order by id")) {
                final long sinkBaseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursorTwoPass("""
                            id\tlen
                            1\t-1
                            2\t4070
                            3\t4096
                            """, cursor, factory.getMetadata());
                    final long sinkLive = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBaseline;
                    // stateA output sink (4096 B) + pointer (32 B) + optional padding sink; never 2 * 4096 B output sinks.
                    Assert.assertTrue("expected capacity capped at maxSize, got=" + sinkLive, sinkLive <= 4096 + 8192 + 64);
                }
                Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBaseline);
            }

            // maxSize smaller than SIMDJSON_PADDING (64 B): PropServerConfiguration rounds 30 up to
            // ceilPow2(30) = 32 B; must truncate cleanly at 32 B without overflowing or tripping asserts.
            setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 30);
            assertQuery("select json_extract('{\"v\":\"abcdefghijklmnopqrstuvwxyz0123456789\"}'::varchar, '$.v') v")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v
                            abcdefghijklmnopqrstuvwxyz012345
                            """);
        }));
    }

    @Test
    public void testMixOfAvailableAndUnavailableJsonAttributes() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    create table json_test as (\
                    select rnd_str('{
                        "hello": "world",
                        "list": [
                            1,
                            2,
                            3
                         ],
                         "list.of.dicts": [
                             {"hello": "world"},
                             {"hello": "bob"}
                         ]
                    }',\s
                    '{
                        "hello": "world",
                        "list": [
                            1,
                            3
                         ],
                         "list.of.dicts": [
                             {"hello": "world"},
                             {"hello": "bob"}
                         ]
                    }',\s
                    null
                    )::varchar text from long_sequence(10000)
                    )""");

            // verify that we do have nulls in the column
            assertQuery("select count() from json_test where text is null")
                    .noLeakCheck()
                    .returnsOnce("""
                            count
                            3324
                            """);

            // verify that some values are not found
            assertQuery("select count() from json_test where json_extract(text, '.list[2]') is null")
                    .noLeakCheck()
                    .returnsOnce("""
                            count
                            6638
                            """);

            assertQuery("select sum(json_extract(text, '.list[2]')::double) from json_test")
                    .noLeakCheck()
                    .returnsOnce("""
                            sum
                            10086.0
                            """);
        });
    }

    @Test
    public void testMixOfGoodAndBadJson() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table json_test as (" +
                    "select rnd_str('{\n" +
                    "    \"hello\": \"world\",\n" +
                    "    \"list\": [\n" +
                    "        1,\n" +
                    "        2,\n" +
                    "        3\n" +
                    "     ],\n" +
                    "     \"list.of.dicts\": [\n" +
                    "         {\"hello\": \"world\"},\n" +
                    "         {\"hello\": \"bob\"}\n" +
                    "     ]\n" +
                    "}', \n" +
                    "'{\n" +
                    "    \"hello\": \"world\",\n" +
                    "    \"list\": \"a\n" + // this JSON is malformed (unlosed string)
                    "     ],\n" +
                    "     \"list.of.dicts\": [\n" +
                    "         {\"hello\": \"world\"},\n" +
                    "         {\"hello\": \"bob\"}\n" +
                    "}', \n" +
                    "null\n" +
                    ")::varchar text from long_sequence(10000)\n" +
                    ")");

            assertQuery("select count_distinct(json_extract(text, '.list[2]')) from json_test")
                    .noLeakCheck()
                    .returnsOnce("""
                            count_distinct
                            1
                            """);
            assertQuery("select count(distinct json_extract(text, '.list[2]')) from json_test")
                    .noLeakCheck()
                    .returnsOnce("""
                            count_distinct
                            1
                            """);

            assertQuery("select sum(json_extract(text, '.list[2]')::double) from json_test")
                    .noLeakCheck()
                    .returnsOnce("""
                            sum
                            10086.0
                            """);
        });
    }

    @Test
    public void testNegative() throws Exception {
        assertMemoryLeak(() -> {
            final String json = "'{\"path\": -123.5}'";
            final String expected = """
                    json_extract
                    -123.5
                    """;
            execute("create table json_test as (select " + json + "::varchar text)");
            assertQuery("select json_extract(" + json + ", '.path')")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("select json_extract(text, '.path') from json_test")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testNullJson() throws Exception {
        assertMemoryLeak(() -> {
            final String json = "null";
            final String expected = """
                    json_extract
                    
                    """;
            execute("create table json_test as (select " + json + "::varchar text)");
            assertQuery("select json_extract(" + json + ", '.path')")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("select json_extract(text, '.path') from json_test")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testNullJsonValue() throws Exception {
        assertMemoryLeak(() -> {
            final String json = "'{\"path\": null}'";
            final String expected = """
                    json_extract
                    
                    """;
            execute("create table json_test as (select " + json + "::varchar text)");
            assertQuery("select json_extract(" + json + ", '.path')")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("select json_extract(text, '.path') from json_test")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testNullPath() throws Exception {
        assertQuery("select json_extract('{}', null)")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        json_extract
                        
                        """);
    }

    @Test
    public void testOne() throws Exception {
        assertMemoryLeak(() -> {
            final String json = "'{\"path\": 1}'";
            final String expected = """
                    json_extract
                    1
                    """;
            execute("create table json_test as (select " + json + "::varchar text)");
            assertQuery("select json_extract(" + json + ", '.path')")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("select json_extract(text, '.path') from json_test")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    /**
     * Test that the raw returned token does not have surrounding whitespace.
     */
    @Test
    public void testRawTokenMinimal() throws Exception {
        assertMemoryLeak(() -> {
            final String json = """
                    '{"path1": "  abc  ", "path2": [  1,  2,   3 ], "path4":\s
                    [\r
                     1,\r\
                    2 ,
                      3  \t, 4,
                    
                    5 \r
                     ]}'""";
            execute("create table json_test as (select " + json + "::varchar text)");
            final String[][] scenarios = new String[][]{
                    // path, expected
                    {".path1", "  abc  "},
                    {".path2", "[  1,  2,   3 ]"},
                    {".path2[0]", "1"},
                    {".path2[1]", "2"},
                    {".path2[2]", "3"},
                    {".path4", """
[\r
 1,\r\
2 ,
  3  \t, 4,

5 \r
 ]"""},
                    {".path4[0]", "1"},
                    {".path4[1]", "2"},
                    {".path4[2]", "3"},
                    {".path4[3]", "4"},
                    {".path4[4]", "5"},
            };
            for (String[] scenario : scenarios) {
                final String path = scenario[0];
                final String expected = scenario[1];
                assertQuery("select json_extract(text, '" + path + "') from json_test")
                        .noLeakCheck()
                        .expectSize()
                        .returns("json_extract\n" + expected + "\n");
            }
        });
    }

    @Test
    public void testSort() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table json_test (text varchar)");
            execute("insert into json_test values ('{\"path\": 10000.5}')");
            execute("insert into json_test values ('{\"path\": 30000.5}')");
            execute("insert into json_test values ('{\"path\": 20000.5}')");
            execute("insert into json_test values ('{\"path\": 40000.5}')");
            assertQuery("select json_extract(text, '.path') x from json_test order by 1 desc")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x
                            40000.5
                            30000.5
                            20000.5
                            10000.5
                            """);
        });
    }

    @Test
    public void testString() throws Exception {
        assertMemoryLeak(
                () -> {
                    execute("""
                            create table json_test as (\
                            select rnd_str('{
                                "hello": "world",
                                "list": [
                                    1,
                                    2,
                                    3
                                 ],
                                 "dicts": [
                                     {"hello": "world"},
                                     {"hello": "bob"}
                                 ]
                            }',\s
                            '{
                                "hello": "world",
                                "list": [
                                    1,
                                    2,
                                    3
                                 ],
                                 "dicts": [
                                     {"hello": "world"},
                                     {"hello": "bob"},
                                     {"hello": "alice"}
                                 ]
                            }',
                            '{
                                "hello": "world",
                                "list": [
                                    1,
                                    2,
                                    3
                                 ],
                                 "dicts": [
                                     {"hello": "world"},
                                     {"hello": "bob"},
                                     {"hello": "запросила"}
                                 ]
                            }',
                            null
                            )::varchar text from long_sequence(10)
                            )""");

                    assertQuery("select json_extract(text, '.dicts[2]')::string k from json_test")
                            .expectSize()
                            .returns("""
                                    k
                                    
                                    {"hello": "запросила"}
                                    {"hello": "alice"}
                                    
                                    {"hello": "alice"}
                                    
                                    {"hello": "запросила"}
                                    
                                    {"hello": "запросила"}
                                    
                                    """);
                }
        );
    }

    @Test
    public void testUnsigned64Bit() throws Exception {
        assertMemoryLeak(() -> {
            final String json = "'{\"path\": 9999999999999999999}'";
            final String expected = """
                    json_extract
                    9999999999999999999
                    """;
            execute("create table json_test as (select " + json + "::varchar text)");
            assertQuery("select json_extract(" + json + ", '.path')")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("select json_extract(text, '.path') from json_test")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testVarcharVanilla() throws Exception {
        assertMemoryLeak(() -> {
            final String json = "'{\"path\": \"abc\"}'";
            final String expected = """
                    json_extract
                    abc
                    """;
            execute("create table json_test as (select " + json + "::varchar text)");
            assertQuery("select json_extract(" + json + ", '.path')")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("select json_extract(text, '.path') from json_test")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }
}
