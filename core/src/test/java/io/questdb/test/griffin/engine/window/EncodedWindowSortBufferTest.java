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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.griffin.engine.window.CachedWindowLightRecordCursorFactory;
import io.questdb.griffin.engine.window.CachedWindowRecordCursorFactory;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.PerQueryMemoryTrackerProvider;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

// Pins how the encoded sort buffer of the cached window factories allocates its entries across runs of a compiled
// query. The buffer declares max(cairo.sql.window.tree.page.size / 8, 1) longs of initial capacity and stays closed
// until a run needs it; every run after the first reopens it at that capacity.
public class EncodedWindowSortBufferTest extends AbstractCairoTest {

    @Test
    public void testFirstRunGrowsEntryBufferLikeLaterRuns() throws Exception {
        // Over input of unknown size, the first run of a compiled query grows the closed buffer from its first entry:
        // one realloc() call to the initial capacity, then the doublings a later run makes after it reopens the buffer
        // at that capacity with one malloc() call. So the first run makes exactly one realloc() call more than each
        // later one, at every page size, the 32-byte minimum (24 rounded up) and the 512 KiB server default included.
        // An empty input puts no entry, so its runs make the same calls.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, "false");
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.setParallelFilterEnabled(false);
            // window tree page size, light window factory enabled, query, window factory, rows,
            // realloc() calls of the first run minus those of each later run
            final Object[][] shapes = {
                    {32, false, "SELECT a.k, row_number() OVER (ORDER BY a.k DESC) rn FROM a JOIN b ON (j)", CachedWindowRecordCursorFactory.class, 2_000, 1},
                    {4_096, false, "SELECT a.k, row_number() OVER (ORDER BY a.k DESC) rn FROM a JOIN b ON (j)", CachedWindowRecordCursorFactory.class, 2_000, 1},
                    {524_288, false, "SELECT a.k, row_number() OVER (ORDER BY a.k DESC) rn FROM a JOIN b ON (j)", CachedWindowRecordCursorFactory.class, 2_000, 1},
                    // a VARCHAR sort key, 'v' followed by 10_000 + k
                    {4_096, false, "SELECT a.k, row_number() OVER (ORDER BY a.vc DESC) rn FROM a JOIN b ON (j)", CachedWindowRecordCursorFactory.class, 2_000, 1},
                    {4_096, true, "SELECT k, row_number() OVER (ORDER BY k DESC) rn FROM a WHERE k > 1", CachedWindowLightRecordCursorFactory.class, 1_999, 1},
                    {4_096, false, "SELECT k, row_number() OVER (ORDER BY k DESC) rn FROM (SELECT k FROM e UNION ALL SELECT k FROM e)", CachedWindowRecordCursorFactory.class, 0, 0},
            };
            for (Object[] shape : shapes) {
                final int pageSize = (int) shape[0];
                final String sql = (String) shape[2];
                final String description = "page size " + pageSize + ": " + sql;
                // The buffer takes the page size when the factory compiles.
                setProperty(PropertyKey.CAIRO_SQL_WINDOW_TREE_PAGE_SIZE, pageSize);
                setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, String.valueOf(shape[1]));
                try (RecordCursorFactory factory = select(sql)) {
                    TestUtils.assertFactoryInTree(factory, (Class<?>) shape[3], description);
                    long firstReallocCount = 0;
                    for (int run = 0; run < 3; run++) {
                        final long reallocCountBefore = Unsafe.getReallocCount();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertRowNumbers(description + ", run " + run, cursor, (int) shape[4]);
                        }
                        final long reallocCount = Unsafe.getReallocCount() - reallocCountBefore;
                        if (run == 0) {
                            firstReallocCount = reallocCount;
                        } else {
                            Assert.assertEquals(description + ", realloc() calls of the first run minus run " + run, (int) shape[5], firstReallocCount - reallocCount);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testMemoryLimitBelowPageSizeFailsEveryRun() throws Exception {
        // At the server-default page size, 512 KiB, the buffer's initial capacity is 524_288 bytes. The first run grows
        // the closed buffer to it at its first entry, as every later run reopens it at that capacity, so a per-query
        // limit of 384 KiB fails every run of the compiled query alike - the first one included, although its 1_999 or
        // 2_000 entries of 16 bytes and the rest of the query would fit - and each failed run returns its tracker
        // empty. Once the limit admits the buffer, every run passes. The window store pages shrink from 1 MiB to
        // 64 KiB, so that the rest of the query fits under a limit below the buffer.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_TREE_PAGE_SIZE, 524_288);
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_STORE_PAGE_SIZE, 65_536);
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.setParallelFilterEnabled(false);
            final PerQueryMemoryTrackerProvider trackerProvider = (PerQueryMemoryTrackerProvider) engine.getMemoryTrackerProvider();
            final LongList usedAtRelease = new LongList();
            trackerProvider.setReleaseListener(tracker -> usedAtRelease.add(tracker.getUsed()));
            try {
                // light window factory enabled, query, window factory, rows
                final Object[][] shapes = {
                        {true, "SELECT k, row_number() OVER (ORDER BY k DESC) rn FROM a WHERE k > 1", CachedWindowLightRecordCursorFactory.class, 1_999},
                        {false, "SELECT a.k, row_number() OVER (ORDER BY a.k DESC) rn FROM a JOIN b ON (j)", CachedWindowRecordCursorFactory.class, 2_000},
                };
                for (Object[] shape : shapes) {
                    final String sql = (String) shape[1];
                    setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, String.valueOf(shape[0]));
                    try (RecordCursorFactory factory = select(sql)) {
                        TestUtils.assertFactoryInTree(factory, (Class<?>) shape[2], sql);
                        if ((boolean) shape[0]) {
                            TestUtils.assertFactoryInTree(factory, FilteredRecordCursorFactory.class, sql);
                        }
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 384 * 1024L);
                        for (int run = 0; run < 3; run++) {
                            usedAtRelease.clear();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                    // drain until the breach
                                }
                                Assert.fail(sql + ", run " + run + ": expected a per-query memory limit breach");
                            } catch (CairoException e) {
                                Assert.assertTrue(sql + ", run " + run + ": " + e.getFlyweightMessage(), e.isOutOfMemory());
                                TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                                TestUtils.assertContains(e.getFlyweightMessage(), "size=524288, memoryTag=" + MemoryTag.NATIVE_DEFAULT + ']');
                            }
                            Assert.assertEquals(sql + ", run " + run + ": tracker usage at release", "[0]", usedAtRelease.toString());
                            Assert.assertEquals(sql + ", run " + run + ": busy readers", 0, engine.getBusyReaderCount());
                        }
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                        for (int run = 0; run < 3; run++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                assertRowNumbers(sql + ", run " + run, cursor, (int) shape[3]);
                            }
                        }
                    }
                }
            } finally {
                trackerProvider.setReleaseListener(null);
            }
        });
    }

    // Asserts the rows of a window function over a.k, k = 1..2_000 (or 2..2_000), numbered in descending key order.
    private static void assertRowNumbers(String description, RecordCursor cursor, int expectedRows) {
        final Record record = cursor.getRecord();
        int rows = 0;
        while (cursor.hasNext()) {
            Assert.assertEquals(description, 2_001 - record.getLong(0), record.getLong(1));
            rows++;
        }
        Assert.assertEquals(description, expectedRows, rows);
    }

    private static void createTables() throws Exception {
        execute("CREATE TABLE a AS (SELECT x k, x % 7 j, ('v' || (10_000 + x))::VARCHAR vc FROM long_sequence(2_000))");
        execute("CREATE TABLE b AS (SELECT x k, x % 7 j FROM long_sequence(7))");
        execute("CREATE TABLE e AS (SELECT x k FROM long_sequence(2_000) WHERE x < 0)");
    }
}
