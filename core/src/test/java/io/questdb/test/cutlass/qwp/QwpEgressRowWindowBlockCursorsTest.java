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

package io.questdb.test.cutlass.qwp;

import io.questdb.PropertyKey;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.QwpQueryDetails;
import io.questdb.client.cutlass.qwp.client.QwpQueryOptions;
import io.questdb.cutlass.qwp.server.egress.QwpEgressMetrics;
import io.questdb.cutlass.qwp.server.egress.QwpEgressUpgradeProcessor;
import io.questdb.std.Chars;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.function.Consumer;

/**
 * A QWP row window over a cursor that offers record blocks. A row window streams the result
 * through its RecordCursor: the stream skips the rows before the window with {@code skipRows},
 * fills the batches from the cursor's blocks ({@code peekRecordBlock}) and, when the client asks
 * for the row count, counts the rest with {@code calculateSize} after those blocks. Each test pages
 * one such cursor through the real client, 1,000 rows at a time: the first page, the page that
 * starts at row 1,500 and the last, partial page. Each page must equal the same rows of the whole
 * result, which the reference streams row by row with the block fill off, and the row count must
 * equal the size of the result, which the test knows from the data.
 */
public class QwpEgressRowWindowBlockCursorsTest extends AbstractBootstrapTest {
    private static final int PAGE_ROWS = 1_000;
    private QwpEgressMetrics metrics;

    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration());
        dbPath.parent().$();
    }

    @After
    public void resetBlockFill() {
        QwpEgressUpgradeProcessor.DEBUG_DISABLE_BLOCK_FILL = false;
    }

    @Test
    public void testKeyedAsOfJoin() throws Exception {
        // every row of the left table, matched on sym; k5 and k6 have no right rows and join NULL
        assertPages(
                serverMain -> {
                    serverMain.execute("CREATE TABLE aj_q (ts TIMESTAMP, sym SYMBOL, y LONG) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
                    serverMain.execute("INSERT INTO aj_q SELECT (120_000_000 + x * 1_000_000)::TIMESTAMP, 'k' || (x % 5), x FROM long_sequence(30_000)");
                    serverMain.execute("CREATE TABLE aj_t (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
                    serverMain.execute("INSERT INTO aj_t SELECT (x * 3_700_000)::TIMESTAMP, 'k' || (x % 7), x FROM long_sequence(9_123)");
                },
                "SELECT /*+ asof_parallel(aj_t aj_q) */ aj_t.x, aj_q.y FROM aj_t ASOF JOIN aj_q ON (sym)",
                "Async AsOf Join",
                9_123
        );
    }

    @Test
    public void testSingleKeyCoveringScan() throws Exception {
        // the key R at every 9th row: 6,666 rows in the generation the index was built with, 333 in
        // the generation of the rows written after it
        assertPages(
                serverMain -> {
                    serverMain.execute("CREATE TABLE cv (ts TIMESTAMP, sym SYMBOL, x LONG, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    serverMain.execute("INSERT INTO cv SELECT (x * 3_000_000)::TIMESTAMP, "
                            + "CASE WHEN x % 9 = 0 THEN 'R' ELSE 'k' || (x % 13) END, x, x * 3 FROM long_sequence(60_000)");
                    serverMain.execute("ALTER TABLE cv ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (x, v)");
                    serverMain.execute("INSERT INTO cv SELECT ((x + 60_000) * 3_000_000)::TIMESTAMP, "
                            + "CASE WHEN x % 9 = 0 THEN 'R' ELSE 'k' || (x % 13) END, x + 60_000, (x + 60_000) * 3 FROM long_sequence(3_000)");
                },
                "SELECT x, v FROM cv WHERE sym = 'R'",
                "CoveringIndex",
                6_999
        );
    }

    @Test
    public void testSortByLongColumn() throws Exception {
        // v is x * 7,919 modulo the prime 100,003: distinct values in an order unrelated to x. Over a
        // table scan the sort sorts row ids (Encode sort light), which offers no blocks; over a base
        // without random access, here a UNION ALL of 33,415 rows, it copies the rows and offers them
        assertPages(
                QwpEgressRowWindowBlockCursorsTest::createLongTable,
                "SELECT x, v FROM (SELECT x, v FROM bc WHERE x % 3 = 0 UNION ALL SELECT x, v FROM bc WHERE x % 3 = 1) ORDER BY v",
                "Encode sort\n",
                33_415
        );
    }

    @Test
    public void testStreamingWindowFunction() throws Exception {
        // a moving window per key over 300,000 rows, read key by key from the index: 101 keys of
        // 2,970 or 2,971 rows, k0 (2,970 rows) left out of the IN list
        final StringBuilder keys = new StringBuilder();
        for (int k = 1; k < 101; k++) {
            keys.append(k > 1 ? ", 'k" : "'k").append(k).append('\'');
        }
        assertPages(
                serverMain -> {
                    serverMain.execute("CREATE TABLE w (sym SYMBOL INDEX TYPE POSTING, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
                    serverMain.execute("INSERT INTO w SELECT 'k' || (x % 101), x, (x * 100_000)::TIMESTAMP FROM long_sequence(300_000)");
                },
                "SELECT x, mn FROM (SELECT sym, x, min(x) OVER (PARTITION BY sym ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) mn "
                        + "FROM w WHERE sym IN (" + keys + ") ORDER BY sym)",
                "Async Window",
                297_030
        );
    }

    @Test
    public void testUnionAllOfTwoFilters() throws Exception {
        // 16,707 rows with x % 3 = 0, then 16,708 with x % 3 = 1
        assertPages(
                QwpEgressRowWindowBlockCursorsTest::createLongTable,
                "SELECT x, v FROM bc WHERE x % 3 = 0 UNION ALL SELECT x, v FROM bc WHERE x % 3 = 1",
                "Union All",
                33_415
        );
    }

    private static void createLongTable(TestServerMain serverMain) {
        serverMain.execute("CREATE TABLE bc (ts TIMESTAMP, x LONG, v LONG) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
        serverMain.execute("INSERT INTO bc SELECT (x * 1_000_000)::TIMESTAMP, x, x * 7_919 % 100_003 FROM long_sequence(50_123)");
    }

    private static Collector fetch(QwpQueryClient client, String sql, QwpQueryOptions options) {
        final Collector c = new Collector();
        client.execute(sql, c, options);
        Assert.assertNull(sql, c.errorMessage);
        return c;
    }

    private static String planOf(TestServerMain serverMain, String sql) throws Exception {
        final StringSink sink = new StringSink();
        TestUtils.printSql(serverMain.getEngine(), serverMain.getSqlExecutionContext(), "EXPLAIN " + sql, sink);
        return sink.toString();
    }

    /**
     * Pages {@code sql}, whose plan contains {@code planFragment} and whose result has
     * {@code expectedRows} rows of LONG columns, through row windows of {@link #PAGE_ROWS} rows.
     */
    private void assertPages(Consumer<TestServerMain> createTables, String sql, String planFragment, long expectedRows) throws Exception {
        Assert.assertTrue("the result must have a page past row 1,500 and end in a partial page",
                expectedRows > 1_500 + PAGE_ROWS && expectedRows % PAGE_ROWS != 0);
        TestUtils.assertMemoryLeak(() -> {
            try (
                    TestServerMain serverMain = start();
                    QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";")
            ) {
                client.connect();
                createTables.accept(serverMain);
                final String plan = planOf(serverMain, sql);
                Assert.assertTrue("plan must contain [" + planFragment + "]: " + plan, Chars.contains(plan, planFragment));

                // the reference: the whole result, row by row
                QwpEgressUpgradeProcessor.DEBUG_DISABLE_BLOCK_FILL = true;
                final long blockRowsBeforeReference = metrics.blockFillRowsCount();
                final Collector all = fetch(client, sql, new QwpQueryOptions().countRows(true));
                Assert.assertEquals("the reference must not use blocks", blockRowsBeforeReference, metrics.blockFillRowsCount());
                QwpEgressUpgradeProcessor.DEBUG_DISABLE_BLOCK_FILL = false;
                Assert.assertEquals(sql, expectedRows, all.totalRows);
                Assert.assertEquals(sql, expectedRows, all.rowCount);
                Assert.assertEquals(sql, expectedRows * all.columnCount, all.values.size());

                // The pages, of which at least one must fill from the cursor's blocks: not every one
                // has to, as an Async Window streams the rows of its prefix on the query's thread.
                final long[] starts = {0, 1_500, expectedRows / PAGE_ROWS * PAGE_ROWS};
                final long blockRowsBeforePages = metrics.blockFillRowsCount();
                for (long start : starts) {
                    final String msg = sql + " [skip=" + start + ", max=" + PAGE_ROWS + ']';
                    final Collector page = fetch(client, sql, new QwpQueryOptions().skipRows(start).maxRows(PAGE_ROWS).countRows(true));
                    final long hi = Math.min(start + PAGE_ROWS, expectedRows);
                    Assert.assertEquals(msg, all.columnCount, page.columnCount);
                    final LongList expected = new LongList();
                    expected.add(all.values, (int) start * all.columnCount, (int) hi * all.columnCount);
                    TestUtils.assertEquals(expected, page.values);
                    Assert.assertEquals(msg, hi - start, page.totalRows);
                    Assert.assertTrue(msg, page.hasRowCount);
                    Assert.assertEquals(msg, expectedRows, page.rowCount);
                }
                Assert.assertTrue(sql + ": the pages must fill from the cursor's blocks, plan: " + plan,
                        metrics.blockFillRowsCount() > blockRowsBeforePages);
            }
        });
    }

    private TestServerMain start() {
        final TestServerMain serverMain = startWithEnvVariables(
                PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS.getEnvVarName(), "1000",
                PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS.getEnvVarName(), "64",
                PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS.getEnvVarName(), "500",
                PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS.getEnvVarName(), "64",
                PropertyKey.SHARED_QUERY_WORKER_COUNT.getEnvVarName(), "2",
                PropertyKey.CAIRO_SQL_PARALLEL_WINDOW_TASK_ROWS.getEnvVarName(), "500",
                PropertyKey.CAIRO_SQL_PARALLEL_WINDOW_MAX_KEY_ROWS.getEnvVarName(), "4000",
                PropertyKey.CAIRO_SQL_PARALLEL_WINDOW_MIN_ROWS.getEnvVarName(), "1000",
                PropertyKey.CAIRO_SQL_PARALLEL_WINDOW_ROUND_ROWS.getEnvVarName(), "3000",
                "QDB_METRICS_ENABLED", "true"
        );
        metrics = serverMain.getEngine().getMetrics().qwpEgressMetrics();
        return serverMain;
    }

    /**
     * Collects a result of LONG columns row by row, NULL as {@link Numbers#LONG_NULL}, and what
     * the terminal callback receives.
     */
    private static final class Collector implements QwpColumnBatchHandler {
        final LongList values = new LongList();
        int columnCount;
        String errorMessage;
        boolean hasRowCount;
        long rowCount = -1;
        long totalRows = -1;

        @Override
        public void onBatch(QwpColumnBatch batch) {
            columnCount = batch.getColumnCount();
            for (int row = 0, n = batch.getRowCount(); row < n; row++) {
                for (int col = 0; col < columnCount; col++) {
                    values.add(batch.isNull(col, row) ? Numbers.LONG_NULL : batch.getLongValue(col, row));
                }
            }
        }

        @Override
        public void onEnd(long totalRows) {
            Assert.fail("the client must call onEnd(requestId, totalRows, details)");
        }

        @Override
        public void onEnd(long requestId, long totalRows, QwpQueryDetails details) {
            this.totalRows = totalRows;
            hasRowCount = details.hasRowCount();
            rowCount = details.getRowCount();
        }

        @Override
        public void onError(byte status, String message) {
            Assert.fail("the client must call onError(requestId, status, message, position)");
        }

        @Override
        public void onError(long requestId, byte status, String message, int position) {
            errorMessage = message;
        }
    }
}
