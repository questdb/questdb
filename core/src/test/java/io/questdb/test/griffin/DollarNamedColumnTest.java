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
import org.junit.Test;

public class DollarNamedColumnTest extends AbstractCairoTest {

    @Test
    public void testDollarNamedColumnBesideABindVariable() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            bindVariableService.clear();
            bindVariableService.setLong(0, 42);
            assertQuery("SELECT \"$1\", $1 b FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            $1\tb
                            5\t42
                            6\t42
                            """);
        });
    }

    @Test
    public void testDollarNamedColumnInJoinKeys() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT a.x, b.x FROM t a JOIN t b ON (\"$1\")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x\tx1
                            1\t1
                            2\t2
                            """);
            assertQuery("SELECT a.x, b.x FROM t a ASOF JOIN t b ON (\"$1\")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            x\tx1
                            1\t1
                            2\t2
                            """);
        });
    }

    @Test
    public void testDollarNamedColumnInHorizonJoinKeys() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT h.offset, count() c, sum(y) s FROM t HORIZON JOIN (SELECT ts, \"$2\", d, y FROM v) ON (t.\"$1\" = \"$2\" AND t.\"$1\" = d) LIST (0s) AS h")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            offset\tc\ts
                            0\t2\t10
                            """);
            assertQuery("SELECT h.offset, count() c, sum(y) s FROM t HORIZON JOIN (SELECT ts, \"$2\", k, y FROM v) ON (t.\"$1\" = \"$2\" AND t.\"$1\" = k) LIST (0s) AS h")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            offset\tc\ts
                            0\t2\t30
                            """);
        });
    }

    @Test
    public void testDollarNamedColumnInOuterJoinKeys() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT a.x, b.y FROM t a RIGHT JOIN v b ON \"$1\" = b.k AND \"$1\" = b.d")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x\ty
                            1\t10
                            null\t20
                            """);
            assertQuery("SELECT a.x, b.y FROM t a FULL JOIN v b ON \"$1\" = b.k AND \"$1\" = b.d")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x\ty
                            1\t10
                            2\tnull
                            null\t20
                            """);
        });
    }

    @Test
    public void testDollarNamedColumnInWindowJoinShorthand() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT x, sum(y) s FROM t WINDOW JOIN (SELECT ts, k \"$1\", y FROM v) ON (\"$1\") RANGE BETWEEN 1 day PRECEDING AND 1 day FOLLOWING")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x\ts
                            1\t10
                            2\t20
                            """);
        });
    }

    @Test
    public void testDollarNamedColumnInWindows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT ts, \"$1\", sum(x) OVER (ORDER BY ts) s FROM t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\t$1\ts
                            2024-01-01T00:00:00.000000Z\t5\t1.0
                            2024-01-01T00:00:01.000000Z\t6\t3.0
                            """);
            assertQuery("SELECT ts, sum(x) OVER (PARTITION BY \"$1\" ORDER BY ts) s FROM t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            2024-01-01T00:00:00.000000Z\t1.0
                            2024-01-01T00:00:01.000000Z\t2.0
                            """);
            assertQuery("SELECT \"$1\", x, first_value(x) OVER (ORDER BY \"$1\") f FROM u")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("$1")
                    .returns("""
                            $1\tx\tf
                            2024-01-01T00:00:00.000000Z\t1\t1
                            2024-01-01T01:00:00.000000Z\t2\t1
                            2024-01-02T00:00:00.000000Z\t4\t1
                            """);
        });
    }

    @Test
    public void testDollarNamedDesignatedTimestampInSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String expected = """
                    $1\tsum
                    2024-01-01T00:00:00.000000Z\t3
                    2024-01-02T00:00:00.000000Z\t4
                    """;
            assertQuery("SELECT \"$1\", sum(x) FROM u SAMPLE BY 1d")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("$1")
                    .returns(expected);
            assertQuery("SELECT \"$1\", sum(x) FROM u SAMPLE BY 1d FILL(NULL)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("$1")
                    .returns(expected);
        });
    }

    @Test
    public void testDollarNamedDesignatedTimestampInSubsample() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT \"$1\", x FROM u SUBSAMPLE lttb(x, 2)")
                    .noLeakCheck()
                    .timestamp("$1")
                    .returns("""
                            $1\tx
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t4
                            """);
        });
    }

    private void createTables() throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, x INT, \"$1\" LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO t VALUES ('2024-01-01T00:00:00Z', 'a', 1, 5), ('2024-01-01T00:00:01Z', 'a', 2, 6)");
        execute("CREATE TABLE u (\"$1\" TIMESTAMP, x INT) TIMESTAMP(\"$1\") PARTITION BY DAY");
        execute("INSERT INTO u VALUES ('2024-01-01T00:00:00Z', 1), ('2024-01-01T01:00:00Z', 2), ('2024-01-02T00:00:00Z', 4)");
        execute("CREATE TABLE v (ts TIMESTAMP, k LONG, d DOUBLE, y INT, \"$2\" LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO v VALUES ('2023-12-31T00:00:00Z', 5, 5.0, 10, 5), ('2023-12-31T00:00:01Z', 6, 7.0, 20, 6)");
    }
}
