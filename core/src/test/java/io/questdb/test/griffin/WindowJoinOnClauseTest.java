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

public class WindowJoinOnClauseTest extends AbstractCairoTest {
    private static final String RANGE = " RANGE BETWEEN 1 day PRECEDING AND 1 day FOLLOWING";

    @Test
    public void testExpressionMustBeBoolean() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertExceptionNoLeakCheck("SELECT t.x, sum(y) s FROM t WINDOW JOIN v w ON (t.m + w.m)" + RANGE, 52, "boolean expression expected");
        });
    }

    @Test
    public void testExpressionOnAliasedSides() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT t.x, sum(y) s FROM t WINDOW JOIN v w ON (t.m = w.m AND w.a = t.x)" + RANGE)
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
    public void testNoOnClause() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT t.x, sum(y) s FROM t WINDOW JOIN v" + RANGE + " EXCLUDE PREVAILING")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x\ts
                            1\t30
                            2\t20
                            """);
        });
    }

    @Test
    public void testShorthandColumnMissingFromASide() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertExceptionNoLeakCheck("SELECT t.x, sum(y) s FROM t WINDOW JOIN (SELECT ts, k m, y FROM v) ON (zz)" + RANGE,
                    71, "Invalid column: zz");
            assertExceptionNoLeakCheck("SELECT sum(y) s FROM t WINDOW JOIN (SELECT ts, k m, y FROM v) ON (x)" + RANGE,
                    66, "Invalid column: x");
            assertExceptionNoLeakCheck("SELECT t.x, sum(y) s FROM t WINDOW JOIN (SELECT ts, k m, y FROM v) ON (y)" + RANGE,
                    71, "Invalid column: y");
        });
    }

    @Test
    public void testShorthandEquatesEachColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT t.x, sum(y) s FROM t WINDOW JOIN (SELECT ts, m, y, a x FROM v) ON (m, x)" + RANGE)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x\ts
                            1\t10
                            2\t20
                            """);
            assertQuery("SELECT t.x, sum(y) s FROM t WINDOW JOIN (SELECT ts, m, y, b x FROM v) ON (m, x)" + RANGE)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x\ts
                            1\tnull
                            2\tnull
                            """);
        });
    }

    @Test
    public void testShorthandOnUnaliasedSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String expected = """
                    x\ts
                    1\t10
                    2\t20
                    """;
            final String[] queries = {
                    "SELECT x, sum(y) s FROM t WINDOW JOIN (SELECT ts, k m, y FROM v) ON (m)",
                    "SELECT x, sum(y) s FROM t WINDOW JOIN (SELECT ts, k m, y FROM v) w ON (m)",
                    "SELECT x, sum(y) s FROM (SELECT ts, x, m FROM t) WINDOW JOIN (SELECT ts, k m, y FROM v) ON (m)",
                    "SELECT x, sum(y) s FROM (SELECT ts, x, m FROM t) WINDOW JOIN v ON (m)",
            };
            for (String query : queries) {
                assertQuery(query + RANGE)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testShorthandUnderAnyNames() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String expected = """
                    x\ts
                    1\t10
                    2\t20
                    """;
            final String[] queries = {
                    "SELECT x, sum(y) s FROM t \"a\"\"b\" WINDOW JOIN v \"c\"\"d\" ON (m)",
                    "SELECT x, sum(y) s FROM t \"\"\"a\"\"\" WINDOW JOIN v \"\"\"c\"\"\" ON (m)",
                    "SELECT x, sum(y) s FROM t \"a.b\" WINDOW JOIN v \"c.d\" ON (m)",
                    "SELECT x, sum(y) s FROM t \"Select\" WINDOW JOIN v \"From\" ON (m)",
                    "SELECT x, sum(y) s FROM t \"$1\" WINDOW JOIN v \"$2\" ON (\"M\")",
                    "SELECT x, sum(y) s FROM (SELECT ts, x, m \"m.m\" FROM t) a WINDOW JOIN (SELECT ts, m \"m.m\", y FROM v) b ON (\"m.m\")",
                    "SELECT x, sum(y) s FROM (SELECT ts, x, m \"m\"\"m\" FROM t) a WINDOW JOIN (SELECT ts, m \"m\"\"m\", y FROM v) b ON (\"m\"\"m\")",
                    "SELECT x, sum(y) s FROM (SELECT ts, x, m \"$1\" FROM t) \"a\"\"b\" WINDOW JOIN (SELECT ts, m \"$1\", y FROM v) ON (\"$1\")",
            };
            for (String query : queries) {
                assertQuery(query + RANGE)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(expected);
            }
        });
    }

    private void createTables() throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, x INT, m LONG, l LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO t VALUES ('2024-01-01T00:00:00Z', 1, 5, 5), ('2024-01-01T00:00:01Z', 2, 6, 6)");
        execute("CREATE TABLE v (ts TIMESTAMP, k LONG, m LONG, y INT, a INT, b INT) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO v VALUES ('2023-12-31T00:00:00Z', 5, 5, 10, 1, 2), ('2023-12-31T00:00:01Z', 6, 6, 20, 2, 3)");
    }
}
