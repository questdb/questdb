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

package io.questdb.test.griffin.engine.window;

import io.questdb.PropertyKey;
import io.questdb.griffin.engine.LimitOverflowException;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class CachedWindowMemoryCapTest extends AbstractCairoTest {

    private static final long BATCH_LARGE_WINDOW_LIMIT = 256 * 1024L;

    @Test
    public void testCacheCapErrorNamesLegacyStorePagesWhenBytesUnset() throws Exception {
        // When the legacy cairo.sql.window.store.max.pages is the only explicit cap, the runtime
        // error must name it so the user can raise the right key. The new bytes key would have no
        // effect here because store.max.pages drives the resolved cap.
        final boolean isBatch = isBatchEngine();
        if (!isBatch) {
            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_STORE_PAGE_SIZE, 4096);
            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_STORE_MAX_PAGES, 2);
        }

        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT" +
                    " ('s' || (x % 8))::SYMBOL AS sym," +
                    " (x * 1_000_000_000L)::TIMESTAMP AS ts" +
                    " FROM long_sequence(50_000)) TIMESTAMP(ts)");

            final String sql = "SELECT sym, ts, lag(ts, 1) OVER (PARTITION BY sym ORDER BY ts DESC) FROM tab";
            if (!isBatch) {
                // CAIRO_SQL_WINDOW_STORE_MAX_PAGES caps LEGACY's window store VirtualMemory only.
                assertExceptionNoLeakCheck(
                        sql,
                        0,
                        "breached in VirtualMemory (raise cairo.sql.window.store.max.pages)"
                );
            }
            // BATCH enforces CAIRO_QUERY_MEMORY_LIMIT_BYTES instead of LEGACY's window store page cap.
            assertBatchMemoryLimit(sql, BATCH_LARGE_WINDOW_LIMIT);
        });
    }

    @Test
    public void testCacheCapFires() throws Exception {
        final boolean isBatch = isBatchEngine();
        if (!isBatch) {
            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_STORE_PAGE_SIZE, 4096);
            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHE_MAX_BYTES, 8192);
        }

        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT" +
                    " ('s' || (x % 8))::SYMBOL AS sym," +
                    " (x * 1_000_000_000L)::TIMESTAMP AS ts" +
                    " FROM long_sequence(50_000)) TIMESTAMP(ts)");

            final String sql = "SELECT sym, ts, lag(ts, 1) OVER (PARTITION BY sym ORDER BY ts DESC) FROM tab";
            if (!isBatch) {
                // CAIRO_SQL_WINDOW_CACHE_MAX_BYTES caps LEGACY's window store VirtualMemory only.
                assertExceptionNoLeakCheck(
                        sql,
                        0,
                        "breached in VirtualMemory (raise cairo.sql.window.cache.max.bytes)"
                );
            }
            // BATCH enforces CAIRO_QUERY_MEMORY_LIMIT_BYTES instead of LEGACY's window cache cap.
            assertBatchMemoryLimit(sql, BATCH_LARGE_WINDOW_LIMIT);
        });
    }

    @Test
    public void testCacheCapRaisedUnblocksQuery() throws Exception {
        // testCacheCapFires uses the same query/dataset and fails at the 8 KiB cap.
        // Raising cairo.sql.window.cache.max.bytes (on LEGACY) or CAIRO_QUERY_MEMORY_LIMIT_BYTES
        // (on BATCH) lets the same workload complete.
        final boolean isBatch = isBatchEngine();
        node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHE_MAX_BYTES, 16L * 1024 * 1024);
        if (isBatch) {
            node1.setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L * 1024 * 1024);
        }

        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT" +
                    " ('s' || (x % 8))::SYMBOL AS sym," +
                    " (x * 1_000_000_000L)::TIMESTAMP AS ts" +
                    " FROM long_sequence(50_000)) TIMESTAMP(ts)");

            final String sql = "SELECT sym, ts, lag(ts, 1) OVER (PARTITION BY sym ORDER BY ts DESC) FROM tab LIMIT 3";
            final String expected = """
                    sym\tts\tlag
                    s1\t1970-01-01T00:16:40.000000Z\t1970-01-01T02:30:00.000000Z
                    s2\t1970-01-01T00:33:20.000000Z\t1970-01-01T02:46:40.000000Z
                    s3\t1970-01-01T00:50:00.000000Z\t1970-01-01T03:03:20.000000Z
                    """;
            if (isBatch) {
                assertQuery(sql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(expected);
            } else {
                assertQuery(sql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(expected);
            }
        });
    }

    @Test
    public void testDenseRankStreamingSinkCapNamesDenseRankOwner() throws Exception {
        // DenseRankFunctionFactory reuses RankFunctionFactory.RankFunction, which owns the
        // SingleRecordSink pair, so the budget message is produced by shared code that only sees
        // the dense flag. It used to hard-code the RANK() owner, which told a DENSE_RANK() user to
        // go look at a function their query never mentioned.
        //
        // Same shape as testRankStreamingSinkCapNamesRankOwner, which pins the rank() owner.
        final boolean isBatch = isBatchEngine();
        if (!isBatch) {
            setUpStreamingSinkCap();
        }

        assertMemoryLeak(() -> {
            createStreamingSinkCapTable();
            if (!isBatch) {
                assertSinkCapMessage("dense_rank", "DENSE_RANK() window function");
            }
            // BATCH enforces CAIRO_QUERY_MEMORY_LIMIT_BYTES instead of LEGACY's SingleRecordSink cap.
            assertBatchMemoryLimit(streamingRankSql("dense_rank"), 64);
        });
    }

    @Test
    public void testEncodedSortCapFires() throws Exception {
        // An encoded-eligible ORDER BY key (the designated timestamp) takes the encoded sort
        // buffer, not the tree. The buffer must still honor the window-specific memory caps, so a
        // user who lowers them to bound window sort memory keeps that bound on the encoded path.
        // The encoded buffer interleaves keys and rowIds, so its budget is the sum of both caps.
        final boolean isBatch = isBatchEngine();
        if (!isBatch) {
            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_TREE_MAX_BYTES, 4096);
            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_ROWID_MAX_BYTES, 4096);
        }

        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT" +
                    " ('s' || (x % 8))::SYMBOL AS sym," +
                    " (x * 1_000_000_000L)::TIMESTAMP AS ts" +
                    " FROM long_sequence(50_000)) TIMESTAMP(ts)");

            final String sql = "SELECT sym, ts, lag(ts, 1) OVER (PARTITION BY sym ORDER BY ts DESC) FROM tab";
            if (!isBatch) {
                // CAIRO_SQL_WINDOW_TREE/ROWID_MAX_BYTES cap LEGACY's window encoded sort only.
                assertExceptionNoLeakCheck(
                        sql,
                        0,
                        "memory exceeded in window encoded sort (raise cairo.sql.window.tree.max.bytes / cairo.sql.window.rowid.max.bytes)"
                );
            }
            // BATCH enforces CAIRO_QUERY_MEMORY_LIMIT_BYTES instead of LEGACY's window tree/rowid caps.
            assertBatchMemoryLimit(sql, BATCH_LARGE_WINDOW_LIMIT);
        });
    }

    @Test
    public void testEncodedSortVarcharCapFires() throws Exception {
        // A VARCHAR ORDER BY key takes the encoded buffer too, spilling its bytes into the key
        // heap; the window memory caps still bound that path.
        final boolean isBatch = isBatchEngine();
        if (!isBatch) {
            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_TREE_MAX_BYTES, 4096);
            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_ROWID_MAX_BYTES, 4096);
        }

        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT" +
                    " ('s' || (x % 8))::SYMBOL AS sym," +
                    " (x * 1_000_000_000L)::TIMESTAMP AS ts," +
                    " ('v' || x)::VARCHAR AS v" +
                    " FROM long_sequence(50_000)) TIMESTAMP(ts)");

            final String sql = "SELECT sym, ts, lag(ts, 1) OVER (PARTITION BY sym ORDER BY v) FROM tab";
            if (!isBatch) {
                // CAIRO_SQL_WINDOW_TREE/ROWID_MAX_BYTES cap LEGACY's window encoded sort only.
                assertExceptionNoLeakCheck(
                        sql,
                        0,
                        "memory exceeded in window encoded sort (raise cairo.sql.window.tree.max.bytes / cairo.sql.window.rowid.max.bytes)"
                );
            }
            // BATCH enforces CAIRO_QUERY_MEMORY_LIMIT_BYTES instead of LEGACY's window tree/rowid caps.
            assertBatchMemoryLimit(sql, BATCH_LARGE_WINDOW_LIMIT);
        });
    }

    @Test
    public void testEncodedSortVarcharResults() throws Exception {
        // A VARCHAR ORDER BY key exercises the encoded buffer's variable sort; verify the ordering.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT" +
                    " ('p' || (x % 2))::SYMBOL AS sym," +
                    " (x * 1_000_000L)::TIMESTAMP AS ts," +
                    " ('k' || (100 - x))::VARCHAR AS k," +
                    " x::LONG AS n" +
                    " FROM long_sequence(6)) TIMESTAMP(ts)");

            final String sql = "SELECT sym, ts, n, lag(n, 1) OVER (PARTITION BY sym ORDER BY k) AS prev_n FROM tab";
            final String expected = """
                    sym\tts\tn\tprev_n
                    p1\t1970-01-01T00:00:01.000000Z\t1\t3
                    p0\t1970-01-01T00:00:02.000000Z\t2\t4
                    p1\t1970-01-01T00:00:03.000000Z\t3\t5
                    p0\t1970-01-01T00:00:04.000000Z\t4\t6
                    p1\t1970-01-01T00:00:05.000000Z\t5\tnull
                    p0\t1970-01-01T00:00:06.000000Z\t6\tnull
                    """;
            if (isBatchEngine()) {
                assertQuery(sql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(expected);
            } else {
                assertQuery(sql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testHappyPathUnchanged() throws Exception {
        // The default uncapped configuration must not regress small queries.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT" +
                    " ('s' || (x % 4))::SYMBOL AS sym," +
                    " timestamp_sequence(0, 1_000_000L) AS ts," +
                    " x::LONG AS v" +
                    " FROM long_sequence(12)) TIMESTAMP(ts)");

            final String sql = "SELECT sym, ts, v, lag(v, 1) OVER (PARTITION BY sym ORDER BY ts) AS prev_v FROM tab";
            final String expected = """
                    sym\tts\tv\tprev_v
                    s1\t1970-01-01T00:00:00.000000Z\t1\tnull
                    s2\t1970-01-01T00:00:01.000000Z\t2\tnull
                    s3\t1970-01-01T00:00:02.000000Z\t3\tnull
                    s0\t1970-01-01T00:00:03.000000Z\t4\tnull
                    s1\t1970-01-01T00:00:04.000000Z\t5\t1
                    s2\t1970-01-01T00:00:05.000000Z\t6\t2
                    s3\t1970-01-01T00:00:06.000000Z\t7\t3
                    s0\t1970-01-01T00:00:07.000000Z\t8\t4
                    s1\t1970-01-01T00:00:08.000000Z\t9\t5
                    s2\t1970-01-01T00:00:09.000000Z\t10\t6
                    s3\t1970-01-01T00:00:10.000000Z\t11\t7
                    s0\t1970-01-01T00:00:11.000000Z\t12\t8
                    """;
            if (isBatchEngine()) {
                assertQuery(sql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(expected);
            } else {
                assertQuery(sql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testRankStreamingSinkCapNamesRankOwner() throws Exception {
        // The streaming RANK() path serializes each window ORDER BY key into a SingleRecordSink,
        // whose limit message names the owning feature. RankFunctionFactory threads that name in;
        // the message used to be hard-coded to "ASOF join", so RANK reported an ASOF join error.
        //
        // Reaching the sink's budget needs a key wider than its 8-byte initial capacity. A single
        // indexed-SYMBOL key scan over an interval claims "ORDER BY sym, ts ASC" advice - the key
        // is constant across the result and a forward index walk inside ascending frames is
        // globally ascending - so the window ORDER BY stays two-column (SYMBOL, TIMESTAMP), which
        // serializes to 12 bytes and therefore enters resize().
        final boolean isBatch = isBatchEngine();
        if (!isBatch) {
            setUpStreamingSinkCap();
        }

        assertMemoryLeak(() -> {
            createStreamingSinkCapTable();
            if (!isBatch) {
                assertSinkCapMessage("rank", "RANK() window function");
            }
            // BATCH enforces CAIRO_QUERY_MEMORY_LIMIT_BYTES instead of LEGACY's SingleRecordSink cap.
            assertBatchMemoryLimit(streamingRankSql("rank"), 64);

            // Negative control: a single 8-byte key fits the initial capacity, so the same budget
            // never reaches resize(). This pins that the assertion above is driven by key width.
            final String controlSql = "SELECT ts, rank() OVER (ORDER BY ts) FROM tab";
            final String controlExpected = """
                    ts\trank
                    2024-01-01T00:00:00.000000Z\t1
                    2024-01-01T00:00:01.000000Z\t2
                    2024-01-01T00:00:02.000000Z\t3
                    2024-01-01T00:00:03.000000Z\t4
                    """;
            if (isBatch) {
                assertQuery(controlSql)
                        .timestamp("ts")
                        .inferRandomAccess()
                        .sizeMayVary()
                        .noLeakCheck()
                        .returns(controlExpected);
            } else {
                assertQuery(controlSql)
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .noLeakCheck()
                        .returns(controlExpected);
            }
        });
    }

    @Test
    public void testRepeatedCursorsStayUnderCap() throws Exception {
        // The cap is enforced per cursor execution. Running the same query twice in a row,
        // with each run staying under the cap, must succeed both times - the second run
        // must not see leftover state from the first.
        final boolean isBatch = isBatchEngine();
        final long perCursorBytes = 16L * 1024 * 1024;
        node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_TREE_MAX_BYTES, perCursorBytes);
        node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_ROWID_MAX_BYTES, perCursorBytes);
        node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHE_MAX_BYTES, perCursorBytes);
        if (isBatch) {
            node1.setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, perCursorBytes);
        }

        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT" +
                    " ('s' || (x % 8))::SYMBOL AS sym," +
                    " (x * 1_000_000_000L)::TIMESTAMP AS ts" +
                    " FROM long_sequence(5_000)) TIMESTAMP(ts)");

            final String query = "SELECT sym, ts, lag(ts, 1) OVER (PARTITION BY sym ORDER BY ts DESC) FROM tab LIMIT 3";
            final String expected = """
                    sym\tts\tlag
                    s1\t1970-01-01T00:16:40.000000Z\t1970-01-01T02:30:00.000000Z
                    s2\t1970-01-01T00:33:20.000000Z\t1970-01-01T02:46:40.000000Z
                    s3\t1970-01-01T00:50:00.000000Z\t1970-01-01T03:03:20.000000Z
                    """;

            if (isBatch) {
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("ts")
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(expected);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("ts")
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(expected);
            } else {
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(expected);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(expected);
            }
        });
    }

    @Test
    public void testRowIdCapFires() throws Exception {
        // Disabling the encoded sort routes the window sort to the LongTreeChain; the rowid
        // cap bounds its value heap.
        final boolean isBatch = isBatchEngine();
        if (!isBatch) {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_ROWID_PAGE_SIZE, 4096);
            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_ROWID_MAX_BYTES, 8192);
        }

        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT" +
                    " ('s' || (x % 8))::SYMBOL AS sym," +
                    " (x * 1_000_000_000L)::TIMESTAMP AS ts," +
                    " ('v' || x)::VARCHAR AS v" +
                    " FROM long_sequence(50_000)) TIMESTAMP(ts)");

            final String sql = "SELECT sym, ts, lag(ts, 1) OVER (PARTITION BY sym ORDER BY v) FROM tab";
            if (!isBatch) {
                // CAIRO_SQL_WINDOW_ROWID_MAX_BYTES caps LEGACY's LongTreeChain only.
                assertExceptionNoLeakCheck(
                        sql,
                        0,
                        "memory exceeded in LongTreeChain (raise cairo.sql.window.rowid.max.bytes)"
                );
            }
            // BATCH enforces CAIRO_QUERY_MEMORY_LIMIT_BYTES instead of LEGACY's LongTreeChain cap.
            assertBatchMemoryLimit(sql, BATCH_LARGE_WINDOW_LIMIT);
        });
    }

    @Test
    public void testTreeKeyCapFires() throws Exception {
        // Disabling the encoded sort routes the window sort to the LongTreeChain; the tree-key
        // cap bounds its key heap.
        final boolean isBatch = isBatchEngine();
        if (!isBatch) {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_TREE_PAGE_SIZE, 4096);
            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_TREE_MAX_BYTES, 8192);
        }

        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT" +
                    " ('s' || (x % 8))::SYMBOL AS sym," +
                    " (x * 1_000_000_000L)::TIMESTAMP AS ts," +
                    " ('v' || x)::VARCHAR AS v" +
                    " FROM long_sequence(50_000)) TIMESTAMP(ts)");

            final String sql = "SELECT sym, ts, lag(ts, 1) OVER (PARTITION BY sym ORDER BY v) FROM tab";
            if (!isBatch) {
                // CAIRO_SQL_WINDOW_TREE_MAX_BYTES caps LEGACY's RedBlackTree only.
                assertExceptionNoLeakCheck(
                        sql,
                        0,
                        "memory exceeded in RedBlackTree (raise cairo.sql.window.tree.max.bytes)"
                );
            }
            // BATCH enforces CAIRO_QUERY_MEMORY_LIMIT_BYTES instead of LEGACY's RedBlackTree cap.
            assertBatchMemoryLimit(sql, BATCH_LARGE_WINDOW_LIMIT);
        });
    }

    private static String streamingRankSql(String function) {
        return "SELECT sym, ts, " + function + "() OVER (ORDER BY sym, ts) FROM tab"
                + " WHERE sym = 'a' AND ts IN '2024-01-01' ORDER BY sym, ts";
    }

    // Both sink-cap tests configure window.store.max.pages = 0, so the budget is the product 64 * 0
    // floored at the sink's 8-byte allocation unit. Assert that number rather than just the tail of
    // the message: without it, dropping the floor in SingleRecordSink's constructor still matches
    // the substring and reports "limit of 0". RankFunctionFactory's / 2 stays unpinned here - the
    // product is 0 with or without it - and no reachable configuration prints a halved budget,
    // since at stock settings the limit works out to ~1 PB.
    // Catches explicitly rather than going through assertExceptionNoLeakCheck(), so that the
    // thrown type is asserted alongside the message.
    private void assertSinkCapMessage(String function, String owner) throws Exception {
        try {
            printSql(streamingRankSql(function));
            Assert.fail("expected LimitOverflowException");
        } catch (LimitOverflowException e) {
            TestUtils.assertContains(e.getFlyweightMessage(),
                    "limit of 8 memory exceeded in " + owner
                            + " (raise cairo.sql.window.store.page.size or cairo.sql.window.store.max.pages)");
        }
    }

    private void createStreamingSinkCapTable() throws Exception {
        execute("""
                CREATE TABLE tab (sym SYMBOL INDEX, l LONG, ts TIMESTAMP)
                  TIMESTAMP(ts) PARTITION BY DAY""");
        execute("""
                INSERT INTO tab VALUES
                  ('a', 1, '2024-01-01T00:00:00.000000Z'),
                  ('b', 2, '2024-01-01T00:00:01.000000Z'),
                  ('a', 3, '2024-01-01T00:00:02.000000Z'),
                  ('b', 4, '2024-01-01T00:00:03.000000Z')""");
    }

    // A 64-byte page times zero pages floors the sink budget at its 8-byte initial capacity, so
    // any window ORDER BY key wider than 8 bytes enters resize() and reports the cap.
    private void setUpStreamingSinkCap() {
        node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_STORE_PAGE_SIZE, 64);
        node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_STORE_MAX_PAGES, 0);
    }
}
