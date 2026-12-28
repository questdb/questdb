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

package io.questdb.test.griffin.engine.functions.groupby;

import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

public class CountDistinctSymbolGroupByFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testCastOfComputedSymbolCountsText() throws Exception {
        // A SYMBOL computed from text has no static symbol table, so count_distinct() keeps counting the text.
        assertQuery("SELECT d, count_distinct(str::SYMBOL::STRING) c FROM x ORDER BY d")
                .ddl("CREATE TABLE x AS (SELECT x % 2 d, CASE x % 3 WHEN 0 THEN 'b' WHEN 1 THEN 'a' END str FROM long_sequence(9))")
                .expectSize()
                .withPlanContaining("count_distinct(str::symbol::string)")
                .withBatchPlanContaining("count_distinct(str::SYMBOL::STRING)")
                .returns("""
                        d\tc
                        0\t2
                        1\t2
                        """);
    }

    @Test
    public void testCastOfDeferredComputedSymbolCountsText() throws Exception {
        // The binder builds l::SYMBOL with the call over it, and a SYMBOL computed from a value has no static symbol
        // table, so count_distinct() keeps counting the text.
        assertQuery("SELECT d, count_distinct(l::SYMBOL::STRING) c FROM x ORDER BY d")
                .ddl("CREATE TABLE x AS (SELECT x % 2 d, CASE x % 3 WHEN 0 THEN '0x02'::LONG256 WHEN 1 THEN '0x01'::LONG256 END l FROM long_sequence(9))")
                .expectSize()
                .withPlanContaining("count_distinct(l::symbol::string)")
                .withBatchPlanContaining("count_distinct(l::SYMBOL::STRING)")
                .returns("""
                        d\tc
                        0\t2
                        1\t2
                        """);
    }

    @Test
    public void testCastOfNonStaticSymbolCountsText() throws Exception {
        // 'a' has two rnd_symbol keys; the key column avoids the rewrite into GROUP BY.
        assertQuery("SELECT x % 1 k, count_distinct(rnd_symbol('a', 'a', 'b')::STRING) c FROM long_sequence(100)")
                .expectSize()
                .withPlanContaining("count_distinct(rnd_symbol")
                .withBatchPlanContaining("count_distinct(rnd_symbol('a', 'a', 'b')::STRING)")
                .returns("""
                        k\tc
                        0\t2
                        """);
    }

    @Test
    public void testCastToStringUsesKeyComparison() throws Exception {
        assertQuery("SELECT d, count_distinct(s::STRING) c FROM x ORDER BY d")
                .ddl("CREATE TABLE x AS (SELECT x % 2 d, (CASE x % 3 WHEN 0 THEN 'b' WHEN 1 THEN 'a' END)::SYMBOL s FROM long_sequence(9))")
                .expectSize()
                .withPlanContaining("count_distinct(s)")
                .withBatchPlanContaining("count_distinct(s) AS c")
                .returns("""
                        d\tc
                        0\t2
                        1\t2
                        """);
    }

    @Test
    public void testConstant() throws Exception {
        String expected = """
                a\tcount_distinct
                a\t1
                b\t1
                c\t1
                """;
        assertQuery("select a, count_distinct('a'::symbol) from x order by a")
                .ddl("create table x as (select * from (select rnd_symbol('a','b','c') a from long_sequence(20)))")
                .expectSize()
                .returns(expected);
        assertQuery("select a, count(distinct 'a'::symbol) from x order by a")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testExpression() throws Exception {
        assertMemoryLeak(() -> {
            final String expected = """
                    a\tcount_distinct
                    1\t1
                    3\t1
                    4\t2
                    5\t2
                    6\t2
                    7\t3
                    8\t2
                    """;
            assertQuery("select a, count_distinct(concat(s, 'foobar')::symbol) from x order by a")
                    .noLeakCheck()
                    .ddl("create table x as (select * from (select rnd_int(1, 8, 0) a, rnd_symbol('a','b','c') s from long_sequence(20)))")
                    .expectSize()
                    .returns(expected);
            assertQuery("select a, count(distinct concat(s, 'foobar')::symbol) from x order by a")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            // concatenation shouldn't affect the number of distinct values,
            // so the result should stay the same
            assertQuery("select a, count_distinct(s) from x order by a")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("select a, count(distinct s) from x order by a")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testGroupKeyed() throws Exception {
        String expected = """
                a\tcount_distinct
                0\t3
                1\t3
                3\t3
                4\t3
                5\t1
                6\t2
                8\t3
                """;
        assertQuery("select a, count_distinct(s) from x order by a")
                .ddl("create table x as (select * from (select rnd_int(0, 9, 0) a, rnd_symbol('a','b','c','d','e','f') s, timestamp_sequence(0, 100000) ts from long_sequence(20)) timestamp(ts))")
                .expectSize()
                .returns(expected);
        assertQuery("select a, count(distinct s) from x order by a")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testGroupNotKeyed() throws Exception {
        String expected = """
                count_distinct
                922
                """;
        assertQuery("select count_distinct(s) from x")
                .ddl("create table x as (select * from (select rnd_symbol(1000, 1, 10, 0) s, timestamp_sequence(0, 100000) ts from long_sequence(10000)) timestamp(ts))")
                .noRandomAccess()
                .expectSize()
                .returns(expected);
        assertQuery("select count(distinct s) from x")
                .noRandomAccess()
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testGroupNotKeyedMultipleFunctions() throws Exception {
        String expected = """
                count_distinct\tcount_distinct1
                96\t921
                """;
        assertQuery("select count_distinct(s1), count_distinct(s2) from x")
                .ddl("create table x as (select * from (select rnd_symbol(100, 1, 10, 0) s1, rnd_symbol(1000, 1, 10, 0) s2, timestamp_sequence(0, 100000) ts from long_sequence(10000)) timestamp(ts))")
                .noRandomAccess()
                .expectSize()
                .returns(expected);
        assertQuery("select count(distinct s1), count(distinct s2) from x")
                .noRandomAccess()
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testGroupNotKeyedWithNulls() throws Exception {
        assertMemoryLeak(() -> {
            String expected = """
                    count_distinct
                    62
                    """;
            assertQuery("select count_distinct(s) from x")
                    .noLeakCheck()
                    .ddl("create table x as (select * from (select rnd_symbol(100, 10, 10, 0) s, timestamp_sequence(10, 100000) ts from long_sequence(100)) timestamp(ts)) timestamp(ts) PARTITION BY YEAR")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select count(distinct s) from x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);

            execute("insert into x values(cast(null as SYMBOL), '2021-05-21')");
            execute("insert into x values(cast(null as SYMBOL), '1970-01-01')");
            assertQuery("select count_distinct(s) from x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select count(distinct s) from x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testNullConstant() throws Exception {
        String expected = """
                s\tcount_distinct
                a\t0
                b\t0
                c\t0
                """;
        assertQuery("select s, count_distinct(cast(null as SYMBOL)) from x order by s")
                .ddl("create table x as (select * from (select rnd_symbol('a','b','c') s from long_sequence(20)))")
                .expectSize()
                .returns(expected);
        assertQuery("select s, count(distinct cast(null as SYMBOL)) from x order by s")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testSampleKeyed() throws Exception {
        final String expected = """
                count_distinct\tts
                6\t1970-01-01T00:00:00.000000Z
                6\t1970-01-01T00:00:05.000000Z
                """;
        final String queryA = "select count_distinct(s), ts from x sample by 5s";
        final String queryB = "select count(distinct s), ts from x sample by 5s";
        final String ddl = "create table x as (select * from (select rnd_symbol('a','b','c','d','e','f') s, timestamp_sequence(0, 100000) ts from long_sequence(100)) timestamp(ts))";
        assertMemoryLeak(() -> {
            assertQuery(queryA)
                    .noLeakCheck()
                    .ddl(ddl)
                    .timestamp("ts")
                    .expectSize()
                    .returns(expected);
            assertQuery(queryA + " align to first observation")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(expected);
            assertQuery(queryB + " align to first observation")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(expected);
            assertQuery(queryA + " align to calendar")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(expected);
            assertQuery(queryB + " align to calendar")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(expected);
        });
    }
}
