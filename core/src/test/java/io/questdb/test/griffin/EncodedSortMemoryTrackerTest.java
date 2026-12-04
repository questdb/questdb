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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordBlock;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.engine.orderby.EncodedSortLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortLimitedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortRecordCursorFactory;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * SQL-level tests that exercise the per-query memory limit through the
 * tracker-aware encoded-sort cursors in {@link io.questdb.griffin.engine.orderby}.
 * A full ORDER BY on an encodable (fixed-width) sort key over a random-access
 * base routes to {@link EncodedSortLightRecordCursorFactory}, whose entry buffer
 * ({@code DirectLongList}) holds one (key, rowId) entry per input row; over a
 * non-random-access base (e.g. UNION ALL) it routes to
 * {@link EncodedSortRecordCursorFactory}, which additionally materializes every
 * record into a {@code RecordChain}. Both buffers grow one entry per row and,
 * with the production default of {@code cairo.sql.sort.*.max.pages} =
 * Integer.MAX_VALUE, are bounded only by the heap, so a runaway sort is a
 * genuine per-query memory vector. The cursors bind the active workload's
 * MemoryTracker on the entry buffer (and record chain) in of() before the first
 * allocation, so malloc/free stay symmetric and a runaway sort breaches the
 * limit at the offending allocation.
 * <p>
 * The per-query limit and the record-chain page size are applied per test in
 * {@link #setUpPageSizes()} (re-applied because tearDown clears property
 * overrides) so the non-light path's materialized pages fit under the limit;
 * the provider reads the limit live on each tracker acquisition.
 */
public class EncodedSortMemoryTrackerTest extends AbstractCairoTest {

    @Before
    public void setUpPageSizes() {
        // The entry buffer reopens to a fixed 128 KiB DirectLongList, so the
        // limit must clear that for the small-input / leak-loop cases while a
        // 100k-row sort that grows the buffer past it breaches. Re-applied per
        // test because tearDown clears property overrides; read live by the
        // provider on each acquisition.
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024L);
        // Shrink the record-chain page size so the non-light EncodedSort's
        // materialized chain fits a couple of pages under the per-query limit.
        // maxEntryMemBytes keys off sort.key.page.size, not the value page size,
        // so this does not lower the LimitOverflow ceiling.
        setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_PAGE_SIZE, 16 * 1024L);
    }

    @Test
    public void testEncodedSortFailsOnLargeInput() throws Exception {
        // A UNION ALL base does not support random access, so the sort
        // materializes records into a RecordChain alongside the entry buffer.
        // UNION ALL itself allocates nothing tracker-charged, so the breach is
        // attributable to the encoded-sort buffers.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x AS k FROM long_sequence(100_000))");
            execute("CREATE TABLE b AS (SELECT x AS k FROM long_sequence(100_000))");
            drainWalQueue();
            final String sql = "SELECT k FROM (SELECT k FROM a UNION ALL SELECT k FROM b) ORDER BY k";
            assertUsesFactory(sql, EncodedSortRecordCursorFactory.class);
            assertQueryBreaches(sql);
        });
    }

    @Test
    public void testEncodedSortLightBuildBreachDoesNotLeakReader() throws Exception {
        // EncodedSort sizes its (key, rowId) entry buffer in the build pass on the first
        // hasNext() (entryMem.setCapacity to the row count), not in of(), so the breach
        // lands mid-build with the base cursor held. close() after a breaching build must
        // free that base cursor; tests keep leaked readers, so a leak shows as a busy reader.
        assertMemoryLeak(() -> {
            // 100k rows size the entry buffer well past the 256 KiB limit, so the build
            // breaches at setCapacity on the first hasNext().
            execute("CREATE TABLE tab AS (SELECT x AS k FROM long_sequence(100_000))");
            drainWalQueue();
            final String sql = "SELECT * FROM tab ORDER BY k";
            assertUsesFactory(sql, EncodedSortLightRecordCursorFactory.class);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 5; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                            // drain until the build-pass breach
                        }
                        Assert.fail("expected per-query memory breach during build at iteration " + i);
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                    }
                }
            }
            // Every breaching build must have returned its base cursor's reader.
            Assert.assertEquals("busy reader count", 0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testEncodedSortLightFailsOnLargeInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x AS k FROM long_sequence(100_000))");
            drainWalQueue();
            final String sql = "SELECT * FROM tab ORDER BY k";
            assertUsesFactory(sql, EncodedSortLightRecordCursorFactory.class);
            assertQueryBreaches(sql);
        });
    }

    @Test
    public void testEncodedSortLightRepeatedCursorRunsReleaseAllocations() throws Exception {
        // Repeat the same encodable sort many times; the assertMemoryLeak around
        // the loop is the load-bearing check that the entry buffer's reopen/close
        // cycles release every byte. With the per-query limit active,
        // recordPerQueryMemAlloc's assert also guards malloc/free symmetry on the
        // per-query counter.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (50 - x) AS k FROM long_sequence(50))");
            drainWalQueue();
            final String sql = "SELECT * FROM tab ORDER BY k";
            assertUsesFactory(sql, EncodedSortLightRecordCursorFactory.class);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 20; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(50, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testEncodedSortLightSucceedsOnSmallInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (5 - x) AS k FROM long_sequence(5))");
            drainWalQueue();
            assertUsesFactory("SELECT * FROM tab ORDER BY k", EncodedSortLightRecordCursorFactory.class);
            assertQuery("SELECT * FROM tab ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("k\n0\n1\n2\n3\n4\n");
        });
    }

    @Test
    public void testEncodedSortLimitedCopyBlocksReleaseAllocations() throws Exception {
        // A UNION ALL base makes the top-K copy the rows it keeps and offer them as record blocks.
        // Each block lists its rows in a buffer of the cursor's own, charged to the query like the
        // entries and the copies. A cursor closed inside a block gives the buffer back, and so does
        // one read to the end through blocks: assertMemoryLeak and, with the per-query limit active,
        // recordPerQueryMemAlloc's assert check both on every run.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x AS k, x * 0.5 AS d FROM long_sequence(2_000))");
            execute("CREATE TABLE b AS (SELECT x + 2_000 AS k, x * 0.25 AS d FROM long_sequence(2_000))");
            drainWalQueue();
            final String sql = "SELECT k, d FROM (SELECT k, d FROM a UNION ALL SELECT k, d FROM b) ORDER BY k DESC LIMIT 1_000";
            assertUsesFactory(sql, EncodedSortLimitedLightRecordCursorFactory.class);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 10; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.supportsRecordBlocks());
                        final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        // the first peek builds the top-K and lists one row
                        RecordBlock block = cursor.peekRecordBlock(1);
                        Assert.assertNotNull(block);
                        Assert.assertEquals(1, block.getRowCount());
                        final long usedBefore = tracker.getUsed();
                        block = cursor.peekRecordBlock(700);
                        Assert.assertNotNull(block);
                        Assert.assertEquals(700, block.getRowCount());
                        Assert.assertTrue("the block's row list is charged to the query", tracker.getUsed() > usedBefore);
                        // the 700 largest k, from 4_000 down; b holds d = (k - 2_000) / 4
                        for (int r = 0; r < 700; r++) {
                            final long rowIndex = Unsafe.getLong(block.getRowIndexesAddress() + 8L * r);
                            Assert.assertEquals(4_000 - r, Unsafe.getLong(block.getColumnAddress(0) + rowIndex * block.getColumnStride(0)));
                            Assert.assertEquals((2_000 - r) * 0.25, Unsafe.getDouble(block.getColumnAddress(1) + rowIndex * block.getColumnStride(1)), 0);
                            Assert.assertEquals(4_000 - r, block.getRecordAt(r).getLong(0));
                        }
                        if (i % 2 == 0) {
                            // close the cursor inside the block
                            cursor.skipRecordBlock(300);
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(3_700, cursor.getRecord().getLong(0));
                            continue;
                        }
                        cursor.skipRecordBlock(700);
                        // the other 300 rows through blocks, to the end
                        long k = 3_300;
                        while ((block = cursor.peekRecordBlock(64)) != null) {
                            for (int r = 0, n = block.getRowCount(); r < n; r++) {
                                Assert.assertEquals(k--, block.getRecordAt(r).getLong(0));
                            }
                            cursor.skipRecordBlock(block.getRowCount());
                        }
                        Assert.assertEquals(3_000, k);
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            }
        });
    }

    @Test
    public void testEncodedSortLimitedCopyFailsOnWideRows() throws Exception {
        // The top-K copies every row until its first compaction at 4_096 entries, so 3_000
        // wide rows breach through the row copies alone: the entry buffer stays far below
        // the limit.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x AS k, rnd_str(200, 200, 0) s FROM long_sequence(1_500))");
            execute("CREATE TABLE b AS (SELECT x AS k, rnd_str(200, 200, 0) s FROM long_sequence(1_500))");
            drainWalQueue();
            final String sql = "SELECT k, s FROM (SELECT k, s FROM a UNION ALL SELECT k, s FROM b) ORDER BY k LIMIT 3";
            assertUsesFactory(sql, EncodedSortLimitedLightRecordCursorFactory.class);
            assertQueryBreaches(sql);
        });
    }

    @Test
    public void testEncodedSortLimitedCopyMemoryFollowsInputNotLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (v VARCHAR)");
            execute("CREATE TABLE t2 (v VARCHAR)");
            execute("INSERT INTO t1 VALUES ('z'), ('a'), ('10'), ('aa')");
            execute("INSERT INTO t2 VALUES ('b'), ('a'), ('2'), ('ab')");
            execute("CREATE TABLE t AS (SELECT x AS id FROM long_sequence(3))");
            drainWalQueue();
            final String rows = "SELECT v FROM (SELECT v FROM t1 UNION ALL SELECT v FROM t2) ORDER BY v LIMIT 1_000_000";
            final String empty = "SELECT id FROM (SELECT id FROM t WHERE id < 0 UNION ALL SELECT id FROM t WHERE id < 0) ORDER BY id LIMIT 1_000_000";
            assertUsesFactory(rows, EncodedSortLimitedLightRecordCursorFactory.class);
            assertUsesFactory(empty, EncodedSortLimitedLightRecordCursorFactory.class);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory rowsFactory = compiler.compile(rows, sqlExecutionContext).getRecordCursorFactory();
                 RecordCursorFactory emptyFactory = compiler.compile(empty, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 2; i++) {
                    try (RecordCursor cursor = rowsFactory.getCursor(sqlExecutionContext)) {
                        assertCursor("v\n10\n2\na\na\naa\nab\nb\nz\n", cursor, rowsFactory.getMetadata(), true);
                    }
                    try (RecordCursor cursor = emptyFactory.getCursor(sqlExecutionContext)) {
                        assertCursor("id\n", cursor, emptyFactory.getMetadata(), true);
                    }
                }
            }
        });
    }

    @Test
    public void testEncodedSortLimitedCopyRepeatedCursorRunsReleaseAllocations() throws Exception {
        // A UNION ALL base makes the top-K copy the rows it keeps; 10_000 ascending rows
        // under a descending order compact the copies repeatedly on every run.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x AS k FROM long_sequence(5_000))");
            execute("CREATE TABLE b AS (SELECT x + 5_000 AS k FROM long_sequence(5_000))");
            drainWalQueue();
            final String sql = "SELECT k FROM (SELECT k FROM a UNION ALL SELECT k FROM b) ORDER BY k DESC LIMIT 3";
            assertUsesFactory(sql, EncodedSortLimitedLightRecordCursorFactory.class);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 20; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor("k\n10000\n9999\n9998\n", cursor, factory.getMetadata(), true);
                    }
                }
            }
        });
    }

    @Test
    public void testEncodedSortRepeatedCursorRunsReleaseAllocations() throws Exception {
        // Non-light variant: the leak loop also cycles the materialized
        // RecordChain, so it covers the record-chain tracker binding in addition
        // to the entry buffer.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x AS k FROM long_sequence(30))");
            execute("CREATE TABLE b AS (SELECT x AS k FROM long_sequence(30))");
            drainWalQueue();
            final String sql = "SELECT k FROM (SELECT k FROM a UNION ALL SELECT k FROM b) ORDER BY k";
            assertUsesFactory(sql, EncodedSortRecordCursorFactory.class);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 20; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(60, rows);
                    }
                }
            }
        });
    }

    private void assertQueryBreaches(String sql) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                while (cursor.hasNext()) {
                    // drain until breach
                }
                Assert.fail("expected per-query memory breach");
            } catch (CairoException e) {
                Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
            }
        }
    }

    private void assertUsesFactory(String sql, Class<?> factoryClass) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler();
             RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            RecordCursorFactory cur = factory;
            while (cur != null) {
                if (factoryClass.isInstance(cur)) {
                    return;
                }
                RecordCursorFactory next = cur.getBaseFactory();
                if (next == cur) {
                    break;
                }
                cur = next;
            }
            Assert.fail("expected " + factoryClass.getSimpleName() + " in base chain of " + factory.getClass().getSimpleName());
        }
    }
}
