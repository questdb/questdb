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

package io.questdb.test.griffin;

import io.questdb.test.AbstractCairoTest;
import org.junit.Before;
import org.junit.Test;

public class SelectAliasResolutionTest extends AbstractCairoTest {
    private static final String[][] CONTEXTS = {
            {"SELECT k AS {A}, sum(v) s FROM t GROUP BY {R} ORDER BY s", "SELECT k AS {A}, sum(v) s FROM t GROUP BY 1 ORDER BY s"},
            {"SELECT v % 2 AS {A}, count() c FROM t GROUP BY {R} ORDER BY c", "SELECT v % 2 AS {A}, count() c FROM t GROUP BY 1 ORDER BY c"},
            {"SELECT v AS {A} FROM t ORDER BY {R} DESC LIMIT 2", "SELECT v AS {A} FROM t ORDER BY 1 DESC LIMIT 2"},
            {"SELECT v * 10 AS {A} FROM t ORDER BY {R} DESC LIMIT 2", "SELECT v * 10 AS {A} FROM t ORDER BY 1 DESC LIMIT 2"},
            {"SELECT v AS {A}, row_number() OVER (ORDER BY v) rn FROM t ORDER BY {R} DESC LIMIT 2", "SELECT v AS {A}, row_number() OVER (ORDER BY v) rn FROM t ORDER BY 1 DESC LIMIT 2"},
            {"SELECT v, row_number() OVER (ORDER BY v DESC) AS {A} FROM t ORDER BY {R} LIMIT 2", "SELECT v, row_number() OVER (ORDER BY v DESC) AS {A} FROM t ORDER BY 2 LIMIT 2"},
            {"SELECT ts, sum(v) AS {A} FROM t SAMPLE BY 1h ORDER BY {R} DESC", "SELECT ts, sum(v) AS {A} FROM t SAMPLE BY 1h ORDER BY 2 DESC"},
            {"SELECT DISTINCT k AS {A} FROM t ORDER BY {R} DESC", "SELECT DISTINCT k AS {A} FROM t ORDER BY 1 DESC"},
            {"SELECT k, sum(v) AS {A} FROM t GROUP BY k ORDER BY {R} DESC", "SELECT k, sum(v) AS {A} FROM t GROUP BY k ORDER BY 2 DESC"},
            {"SELECT k AS {A}, sum(v) s FROM t GROUP BY k ORDER BY {R} DESC", "SELECT k AS {A}, sum(v) s FROM t GROUP BY k ORDER BY 1 DESC"},
            {"SELECT count() AS {A} FROM t ORDER BY {R}", "SELECT count() AS {A} FROM t"},
            {"SELECT v AS {A}, {R} + 1 AS w FROM t ORDER BY v LIMIT 2", "SELECT v AS {A}, v + 1 AS w FROM t ORDER BY v LIMIT 2"},
            {"SELECT v AS {A}, sum({R}) OVER () w FROM t ORDER BY v LIMIT 2", "SELECT v AS {A}, sum(v) OVER () w FROM t ORDER BY v LIMIT 2"},
            {"SELECT k AS {A}, v, sum(v) OVER (PARTITION BY {R}) w FROM t ORDER BY v LIMIT 3", "SELECT k AS {A}, v, sum(v) OVER (PARTITION BY k) w FROM t ORDER BY v LIMIT 3"},
            {"SELECT v AS {A}, row_number() OVER (ORDER BY {R} DESC) rn FROM t ORDER BY v LIMIT 2", "SELECT v AS {A}, row_number() OVER (ORDER BY v DESC) rn FROM t ORDER BY v LIMIT 2"},
            {"SELECT v * 10 AS {A}, sum({R}) OVER () w FROM t ORDER BY v LIMIT 2", "SELECT v * 10 AS {A}, sum(v * 10) OVER () w FROM t ORDER BY v LIMIT 2"},
            {"SELECT v * 10 AS {A}, sum({R} + 1) OVER (PARTITION BY k) w FROM t ORDER BY v LIMIT 3", "SELECT v * 10 AS {A}, sum(v * 10 + 1) OVER (PARTITION BY k) w FROM t ORDER BY v LIMIT 3"},
            {"SELECT concat(k, '!') AS {A}, v, sum(v) OVER (PARTITION BY {R}) w FROM t ORDER BY v LIMIT 3", "SELECT concat(k, '!') AS {A}, v, sum(v) OVER (PARTITION BY concat(k, '!')) w FROM t ORDER BY v LIMIT 3"},
            {"SELECT k, v * 10 AS {A}, sum({R}) OVER () w FROM t ORDER BY v LIMIT 2", "SELECT k, v * 10 AS {A}, sum(v * 10) OVER () w FROM t ORDER BY v LIMIT 2"},
            {"SELECT v AS {A}, {R} + 1 AS y, sum(v) OVER () w FROM t ORDER BY v LIMIT 2", "SELECT v AS {A}, v + 1 AS y, sum(v) OVER () w FROM t ORDER BY v LIMIT 2"},
            {"SELECT v * 10 AS {A}, {R} + 1 AS y, sum(v) OVER () w FROM t ORDER BY v LIMIT 2", "SELECT v * 10 AS {A}, v * 10 + 1 AS y, sum(v) OVER () w FROM t ORDER BY v LIMIT 2"},
            {"SELECT DISTINCT k AS {A}, concat({R}, '!') AS z FROM t ORDER BY 1", "SELECT DISTINCT k AS {A}, concat(k, '!') AS z FROM t ORDER BY 1"},
            {"SELECT k AS {A}, v FROM t LATEST ON ts PARTITION BY k ORDER BY {R} DESC", "SELECT k AS {A}, v FROM t LATEST ON ts PARTITION BY k ORDER BY 1 DESC"},
            {"SELECT v AS {A} FROM t UNION ALL SELECT v FROM t ORDER BY {R} DESC LIMIT 3", "SELECT v AS {A} FROM t UNION ALL SELECT v FROM t ORDER BY 1 DESC LIMIT 3"},
    };
    // alias as written in SELECT, and the spelling a later clause uses to name it
    private static final String[][] SPELLINGS = {
            {"x", "x"},
            {"x", "X"},
            {"x", "\"X\""},
            {"\"a.b\"", "\"a.b\""},
            {"\"a.b\"", "\"A.B\""},
            {"\"My Col\"", "\"my col\""},
            {"\"a-b\"", "\"a-b\""},
    };

    @Before
    public void createTable() throws Exception {
        execute("CREATE TABLE t (k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                ('a', 1, '2024-01-01T00:00:00.000000Z'),
                ('b', 2, '2024-01-01T00:30:00.000000Z'),
                ('a', 3, '2024-01-01T01:00:00.000000Z'),
                ('b', 4, '2024-01-01T01:30:00.000000Z'),
                ('c', 5, '2024-01-01T02:00:00.000000Z')
                """);
    }

    @Test
    public void testDottedAliasInLaterSelectItem() throws Exception {
        for (String reference : new String[]{"\"a.b\"", "\"A.B\""}) {
            assertQuery("SELECT v AS \"a.b\", " + reference + " + 1 AS w FROM t ORDER BY v LIMIT 2")
                    .expectSize()
                    .returns("""
                            a.b\tw
                            1\t2
                            2\t3
                            """);
        }
    }

    @Test
    public void testDottedAliasInWindowArgument() throws Exception {
        for (String reference : new String[]{"\"a.b\"", "\"A.B\""}) {
            assertQuery("SELECT v AS \"a.b\", sum(" + reference + ") OVER () w FROM t ORDER BY v LIMIT 2")
                    .expectSize()
                    .returns("""
                            a.b\tw
                            1\t15.0
                            2\t15.0
                            """);
        }
    }

    @Test
    public void testDottedAliasInWindowOrderBy() throws Exception {
        for (String reference : new String[]{"\"a.b\"", "\"A.B\""}) {
            assertQuery("SELECT v AS \"a.b\", row_number() OVER (ORDER BY " + reference + " DESC) rn FROM t ORDER BY v LIMIT 2")
                    .expectSize()
                    .returns("""
                            a.b\trn
                            1\t5
                            2\t4
                            """);
        }
    }

    @Test
    public void testDottedAliasInWindowPartitionBy() throws Exception {
        for (String reference : new String[]{"\"a.b\"", "\"A.B\""}) {
            assertQuery("SELECT k AS \"a.b\", v, sum(v) OVER (PARTITION BY " + reference + ") w FROM t ORDER BY v LIMIT 3")
                    .expectSize()
                    .returns("""
                            a.b\tv\tw
                            a\t1\t4.0
                            b\t2\t6.0
                            a\t3\t4.0
                            """);
        }
    }

    @Test
    public void testDottedNameOfLaterAliasStaysUnresolved() throws Exception {
        assertException("SELECT \"a.b\" + 1 AS w, v AS \"a.b\" FROM t", 7, "Invalid table name or alias");
        assertException("SELECT v AS \"a.b\", \"c.d\" + 1 AS w FROM t", 19, "Invalid table name or alias");
    }

    @Test
    public void testQualifiedColumnWinsOverDottedAliasInLaterSelectItem() throws Exception {
        assertQuery("SELECT v * 10 AS \"t.v\", \"t.v\" + 1 AS w FROM t ORDER BY v LIMIT 2")
                .expectSize()
                .returns("""
                        t.v\tw
                        10\t2
                        20\t3
                        """);
        assertQuery("SELECT v * 10 AS \"t.v\", v * 100 AS y, y + 1 AS z, \"t.v\" + 1 AS w FROM t ORDER BY v LIMIT 2")
                .expectSize()
                .returns("""
                        t.v\ty\tz\tw
                        10\t100\t101\t2
                        20\t200\t201\t3
                        """);
    }

    @Test
    public void testQualifiedColumnWinsOverDottedAliasInWindow() throws Exception {
        assertQuery("SELECT v * 10 AS \"t.v\", sum(\"t.v\") OVER () w FROM t ORDER BY v LIMIT 2")
                .expectSize()
                .returns("""
                        t.v\tw
                        10\t15.0
                        20\t15.0
                        """);
        assertQuery("SELECT v * 10 AS \"t.v\", \"t.v\" + 1 AS y, sum(v) OVER () w FROM t ORDER BY v LIMIT 2")
                .expectSize()
                .returns("""
                        t.v\ty\tw
                        10\t2\t15.0
                        20\t3\t15.0
                        """);
        assertQuery("SELECT k, \"t.v\" + 1 AS y, count() OVER () c FROM t ORDER BY y LIMIT 2")
                .expectSize()
                .returns("""
                        k\ty\tc
                        a\t2\t5
                        b\t3\t5
                        """);
        assertQuery("SELECT k, sum(\"t.v\") OVER (PARTITION BY \"t.k\") w FROM t ORDER BY w, k LIMIT 2")
                .expectSize()
                .returns("""
                        k\tw
                        a\t4.0
                        a\t4.0
                        """);
        assertQuery("SELECT v * 10 AS \"t.v\", sum(t.v) OVER () w FROM t ORDER BY v LIMIT 2")
                .expectSize()
                .returns("""
                        t.v\tw
                        10\t15.0
                        20\t15.0
                        """);
        assertQuery("SELECT \"t.v\" * 10 AS \"t.v\", sum(\"t.v\") OVER () w FROM (SELECT v AS \"t.v\", v * 2 AS v FROM t) t ORDER BY 1 LIMIT 2")
                .expectSize()
                .returns("""
                        t.v\tw
                        10\t15.0
                        20\t15.0
                        """);
        assertQuery("SELECT v * 10 AS \"t.v\", sum(v) OVER (PARTITION BY \"t.k\") w FROM t ORDER BY v LIMIT 2")
                .expectSize()
                .returns("""
                        t.v\tw
                        10\t4.0
                        20\t6.0
                        """);
        assertQuery("SELECT v * 10 AS \"t.v\", row_number() OVER (ORDER BY \"t.v\" DESC) rn FROM t ORDER BY v LIMIT 2")
                .expectSize()
                .returns("""
                        t.v\trn
                        10\t5
                        20\t4
                        """);
    }

    @Test
    public void testSpellingsResolveAliasInEveryContext() throws Exception {
        assertMemoryLeak(() -> {
            for (String[] context : CONTEXTS) {
                for (String[] spelling : SPELLINGS) {
                    final String actual = context[0].replace("{A}", spelling[0]).replace("{R}", spelling[1]);
                    final String reference = context[1].replace("{A}", spelling[0]);
                    try {
                        assertSqlCursors(reference, actual);
                    } catch (Throwable th) {
                        throw new AssertionError("alias " + spelling[0] + " named as " + spelling[1] + " in: " + actual, th);
                    }
                }
            }
        });
    }
}
