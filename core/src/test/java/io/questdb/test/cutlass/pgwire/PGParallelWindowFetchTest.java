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

package io.questdb.test.cutlass.pgwire;

import org.junit.Assert;
import org.junit.Test;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;

/**
 * A window function over a filter with a bind variable, on a table above
 * {@code cairo.sql.parallel.window.min.rows}, as a prepared statement fetched in batches of
 * 1,000 rows and executed twice with different binds. Each batch boundary returns to the client
 * while the window's rounds may still compute; each execution must return the rows of its own
 * bind, the same rows the statement returns in one fetch.
 */
public class PGParallelWindowFetchTest extends BasePGTest {
    private static final long ROW_COUNT = 300_000;
    private static final int SYMBOL_COUNT = 10;

    @Test
    public void testParallelWindowWithBindVariablesBatchedFetch() throws Exception {
        sharedQueryWorkerCount = 4;
        try {
            assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
                execute("""
                        CREATE TABLE t AS (
                            SELECT (x * 1_000_000)::TIMESTAMP ts, ('k' || (x % 10))::SYMBOL sym, x
                            FROM long_sequence(300_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """);
                // a batched fetch needs a transaction: outside one the driver fetches every row at once
                connection.setAutoCommit(false);
                try (PreparedStatement statement = connection.prepareStatement("SELECT ts, sym, sum(x) OVER (PARTITION BY sym) FROM t WHERE x > ?")) {
                    for (long lowerBound : new long[]{100_000, 250_000}) {
                        statement.setLong(1, lowerBound);
                        statement.setFetchSize(0);
                        final List<String> reference = fetch(statement);
                        statement.setFetchSize(1000);
                        final List<String> batched = fetch(statement);
                        assertRows(lowerBound, reference);
                        Assert.assertEquals("bind " + lowerBound + ": row count", reference.size(), batched.size());
                        for (int i = 0, n = reference.size(); i < n; i++) {
                            Assert.assertEquals("bind " + lowerBound + ", row " + i, reference.get(i), batched.get(i));
                        }
                    }
                }
                connection.commit();
                connection.setAutoCommit(true);
            });
        } finally {
            sharedQueryWorkerCount = 0;
        }
    }

    // The rows of x > lowerBound in table order: x = lowerBound + 1 + i, its symbol k(x % 10), and
    // the sum of the selected x of that symbol.
    private static void assertRows(long lowerBound, List<String> rows) {
        final long[] sums = new long[SYMBOL_COUNT];
        for (long x = lowerBound + 1; x <= ROW_COUNT; x++) {
            sums[(int) (x % SYMBOL_COUNT)] += x;
        }
        Assert.assertEquals("bind " + lowerBound + ": row count", ROW_COUNT - lowerBound, rows.size());
        for (int i = 0, n = rows.size(); i < n; i++) {
            final long x = lowerBound + 1 + i;
            final String row = rows.get(i);
            final String expectedSuffix = "|k" + (x % SYMBOL_COUNT) + '|' + sums[(int) (x % SYMBOL_COUNT)];
            Assert.assertTrue("bind " + lowerBound + ", row " + i + ": expected ..." + expectedSuffix + ", got " + row, row.endsWith(expectedSuffix));
        }
    }

    private static List<String> fetch(PreparedStatement statement) throws Exception {
        final List<String> rows = new ArrayList<>();
        try (ResultSet rs = statement.executeQuery()) {
            while (rs.next()) {
                rows.add(rs.getString(1) + '|' + rs.getString(2) + '|' + rs.getLong(3));
            }
        }
        return rows;
    }
}
