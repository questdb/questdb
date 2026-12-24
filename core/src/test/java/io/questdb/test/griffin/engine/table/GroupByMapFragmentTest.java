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

package io.questdb.test.griffin.engine.table;

import io.questdb.PropertyKey;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.AsyncGroupByAtom;
import io.questdb.griffin.engine.table.GroupByMapFragment;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * White-box coverage for {@link GroupByMapFragment} shard allocation under a per-query
 * memory limit. The first time a fragment shards, {@code reopenShards()} opens 256 lazy
 * shard maps; each shard's {@code reopen()} allocates the hash-table backing (memStart)
 * and the key sink under {@code NATIVE_UNORDERED_MAP}, then its key-arena chunk index
 * under {@code NATIVE_GROUP_BY_FUNCTION}. When the per-query limit trips on the chunk
 * index, the shard is already partially allocated; it must still be released at
 * {@link GroupByMapFragment#close()}.
 * <p>
 * The matching end-to-end probe is
 * {@code ParallelGroupByMemoryTrackerTest#testParallelKeyedGroupByFailsOnLargeKeySet},
 * but the breach lands on the leaking allocation only for some thread interleavings, so
 * it catches this leak intermittently. Driving the fragment directly makes the breach
 * point deterministic.
 */
public class GroupByMapFragmentTest extends AbstractCairoTest {

    @Test
    public void testPresizeDisabledDoesNotPresizeDestShards() throws Exception {
        final int pageSize = 1_024;
        for (boolean presizeEnabled : new boolean[]{false, true}) {
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_PRESIZE_ENABLED, String.valueOf(presizeEnabled));
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 10);
            setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, pageSize);
            setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 16);
            assertMemoryLeak(() -> {
                execute("DROP TABLE IF EXISTS tab");
                execute("CREATE TABLE tab (v STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                final String pad = "x".repeat(700);
                execute("INSERT INTO tab SELECT ('" + pad + "_' || (x % 100))::STRING, timestamp_sequence(0, 1_000_000) FROM long_sequence(100)");
                execute("INSERT INTO tab SELECT ('" + pad + "_' || (x % 100))::STRING, timestamp_sequence(86_400_000_000, 1_000_000) FROM long_sequence(100)");

                final TestWorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
                TestUtils.setupWorkerPool(pool, engine);
                pool.start(LOG);
                try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 4)) {
                    final String query = "SELECT v, count() c FROM tab GROUP BY v";
                    try (RecordCursorFactory factory = select(query, ctx)) {
                        final AsyncGroupByAtom atom = (AsyncGroupByAtom) TestUtils.findAtom(factory, query);
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            long rowCount = 0;
                            while (cursor.hasNext()) {
                                Assert.assertEquals(2L, cursor.getRecord().getLong(1));
                                rowCount++;
                            }
                            Assert.assertEquals(100L, rowCount);
                            Assert.assertTrue("query should have sharded", atom.isSharded());
                            final ObjList<Map> destShards = atom.getDestShards();
                            Assert.assertEquals(GroupByMapFragment.NUM_SHARDS, destShards.size());
                            int nonPow2Shards = 0;
                            int nonEmptyShards = 0;
                            for (int i = 0; i < GroupByMapFragment.NUM_SHARDS; i++) {
                                final Map shard = destShards.getQuick(i);
                                final long heapSize = shard.getHeapSize();
                                if (shard.size() > 0) {
                                    nonEmptyShards++;
                                } else {
                                    Assert.assertEquals(pageSize, heapSize);
                                }
                                if (Long.bitCount(heapSize) != 1) {
                                    nonPow2Shards++;
                                }
                            }
                            Assert.assertTrue(nonEmptyShards > 0);
                            if (presizeEnabled) {
                                Assert.assertTrue("expected presized dest shards when presize is enabled", nonPow2Shards > 0);
                            } else {
                                Assert.assertEquals("dest shards must not presize when presize is disabled", 0, nonPow2Shards);
                            }
                        }
                    }
                } finally {
                    pool.halt();
                }
            });
        }
    }

    @Test
    public void testPresizeDisabledDoesNotPresizeShardsFromPopulatedMap() throws Exception {
        final int pageSize = 1_024;
        for (boolean presizeEnabled : new boolean[]{false, true}) {
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_PRESIZE_ENABLED, String.valueOf(presizeEnabled));
            setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, pageSize);
            setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 16);
            assertMemoryLeak(() -> {
                final ArrayColumnTypes keyTypes = new ArrayColumnTypes().add(ColumnType.STRING);
                final ArrayColumnTypes valueTypes = new ArrayColumnTypes().add(ColumnType.LONG);
                final String pad = "a".repeat(4_000);
                try (GroupByMapFragment fragment = new GroupByMapFragment(configuration, keyTypes, valueTypes, 1, 0)) {
                    final Map map = fragment.getMap();
                    map.reopen();
                    // 64 keys of ~8 KiB each give usedHeap > 512 KiB (usedHeap / 256 > 2 KiB > pageSize)
                    // while leaving at least 192 shards empty so empty-shard initial heap sizes are observable.
                    for (int i = 0; i < 64; i++) {
                        final MapKey key = map.withKey();
                        key.putStr(pad + i);
                        key.createValue().putLong(0, i);
                    }
                    Assert.assertTrue(map.getUsedHeapSize() / GroupByMapFragment.NUM_SHARDS > pageSize);

                    fragment.shard();

                    int emptyShards = 0;
                    for (int i = 0; i < GroupByMapFragment.NUM_SHARDS; i++) {
                        final Map shard = fragment.getShards().getQuick(i);
                        if (shard.size() == 0) {
                            emptyShards++;
                            if (presizeEnabled) {
                                Assert.assertTrue("expected presized shard heap > " + pageSize + ", got " + shard.getHeapSize(), shard.getHeapSize() > pageSize);
                            } else {
                                Assert.assertEquals("shard must keep default page size when presize is disabled", pageSize, shard.getHeapSize());
                            }
                        }
                    }
                    Assert.assertTrue(emptyShards >= GroupByMapFragment.NUM_SHARDS - 64);
                }
            });
        }
    }

    @Test
    public void testShardOpenBreachReleasesPartialShardMap() throws Exception {
        assertMemoryLeak(() -> {
            final ArrayColumnTypes keyTypes = new ArrayColumnTypes().add(ColumnType.VARCHAR);
            final ArrayColumnTypes valueTypes = new ArrayColumnTypes().add(ColumnType.LONG);

            // Measure one shard map's memStart with no tracker bound. reopenShards() opens each
            // shard's memStart first, so a limit of exactly this size lets shard 0's memStart
            // through (used == limit) and trips its very next tracker-charged allocation, the
            // key-arena chunk index. The key sink allocated in between is global-only (it never
            // touches the tracker), so it does not move used and does not trip the limit.
            final long shardMemStart;
            try (Map probe = MapFactory.createUnorderedMap(configuration, keyTypes, valueTypes, true, false)) {
                probe.reopen();
                shardMemStart = probe.getHeapSize();
            }

            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(shardMemStart)) {
                final GroupByMapFragment fragment = new GroupByMapFragment(configuration, keyTypes, valueTypes, 4, 0);
                fragment.setMemoryTracker(tracker);
                try {
                    try {
                        fragment.shard();
                        Assert.fail("expected a per-query memory breach during shard open");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    }
                } finally {
                    fragment.close();
                }
                // close() must release the partially-opened shard 0. Before the fix the shard was
                // registered only after reopen() returned, so the breach orphaned it: assertMemoryLeak
                // saw a NATIVE_UNORDERED_MAP leak (memStart plus the global-only key sink, 3104 B) and
                // the per-query counter never returned to zero (memStart alone, 3072 B).
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testShardReuseAfterBreachReopensAllShards() throws Exception {
        assertMemoryLeak(() -> {
            final ArrayColumnTypes keyTypes = new ArrayColumnTypes().add(ColumnType.VARCHAR);
            final ArrayColumnTypes valueTypes = new ArrayColumnTypes().add(ColumnType.LONG);

            // See testShardOpenBreachReleasesPartialShardMap: a limit of exactly one shard's
            // memStart trips shard 0's next tracker-charged allocation, the key-arena chunk index.
            final long shardMemStart;
            try (Map probe = MapFactory.createUnorderedMap(configuration, keyTypes, valueTypes, true, false)) {
                probe.reopen();
                shardMemStart = probe.getHeapSize();
            }

            final GroupByMapFragment fragment = new GroupByMapFragment(configuration, keyTypes, valueTypes, 4, 0);

            // First shard() breaches mid-open. reopenShards() registers all 256 shards before
            // opening any, so the breach leaves the shards list full, not partially filled. A
            // partially filled list is what makes the reuse below index past the end.
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(shardMemStart)) {
                fragment.setMemoryTracker(tracker);
                try {
                    try {
                        fragment.shard();
                        Assert.fail("expected a per-query memory breach during shard open");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                    }
                    Assert.assertTrue("a breached shard() must not mark the fragment sharded", fragment.isNotSharded());
                    Assert.assertEquals(GroupByMapFragment.NUM_SHARDS, fragment.getShards().size());
                } finally {
                    fragment.close();
                }
                Assert.assertEquals(0, tracker.getUsed());
            }

            // Reuse the same fragment under a generous limit. This takes the reuse branch of
            // reopenShards(), which reopens every shard via shards.getQuick(i). Before the fix the
            // breach left a partial list, so this read past the end and threw AssertionError (or
            // NPE without -ea) on the second shard().
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(64 * 1024 * 1024L)) {
                fragment.setMemoryTracker(tracker);
                try {
                    fragment.shard();
                    Assert.assertFalse("fragment should be sharded after reuse", fragment.isNotSharded());
                    Assert.assertEquals(GroupByMapFragment.NUM_SHARDS, fragment.getShards().size());
                } finally {
                    fragment.close();
                }
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testSuccessfulShardReleasesAllShards() throws Exception {
        assertMemoryLeak(() -> {
            final ArrayColumnTypes keyTypes = new ArrayColumnTypes().add(ColumnType.VARCHAR);
            final ArrayColumnTypes valueTypes = new ArrayColumnTypes().add(ColumnType.LONG);

            // A generous limit lets every shard open. close() must return every tracker-charged byte.
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(64 * 1024 * 1024L)) {
                final GroupByMapFragment fragment = new GroupByMapFragment(configuration, keyTypes, valueTypes, 4, 0);
                fragment.setMemoryTracker(tracker);
                fragment.shard();
                Assert.assertFalse("fragment should be sharded", fragment.isNotSharded());
                fragment.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testWarmOrderedMapDoesNotResizeOnReopen() throws Exception {
        // B1 regression: presizing OrderedMap from exact getUsedHeapSize() caused every warm run
        // to trigger a doubling resize (U -> 2*U) on probeBatchFixedSize() pre-reservation and
        // var-size key lookup staging. Verify both unsharded fixed-size batched OrderedMap and
        // unsharded STRING OrderedMap keep stable, non-doubling heap sizes on Run 2 and Run 3.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_PRESIZE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 100_000);
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 32 * 1024);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_warm (k1 LONG, k2 LONG, s STRING, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tab_warm SELECT x % 4_000, (x % 4_000) * 3, 'key_' || (x % 4_000) || '_payload', x,"
                    + " timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(8_000)");
            execute("INSERT INTO tab_warm SELECT x % 4_000, (x % 4_000) * 3, 'key_' || (x % 4_000) || '_payload', x,"
                    + " timestamp_sequence('2024-01-02', 1_000_000L) FROM long_sequence(8_000)");

            final TestWorkerPool pool = new TestWorkerPool(2, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.setupWorkerPool(pool, engine);
            pool.start(LOG);
            try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 2)) {
                for (String query : new String[]{
                        "SELECT k1, k2, sum(v) FROM tab_warm GROUP BY k1, k2",
                        "SELECT s, sum(v) FROM tab_warm GROUP BY s"
                }) {
                    try (RecordCursorFactory factory = select(query, ctx)) {
                        final AsyncGroupByAtom atom = (AsyncGroupByAtom) TestUtils.findAtom(factory, query);
                        long run2Heap = -1;
                        long run2Used = -1;
                        long run3Heap = -1;
                        for (int run = 1; run <= 3; run++) {
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                long count = 0;
                                while (cursor.hasNext()) {
                                    count++;
                                }
                                Assert.assertEquals(4_000L, count);
                                Assert.assertFalse("query must stay unsharded: " + query, atom.isSharded());
                                final Map ownerMap = atom.getFragment(-1).getMap();
                                final long heap = ownerMap.getHeapSize();
                                final long used = ownerMap.getUsedHeapSize();
                                Assert.assertTrue(used > 0);
                                if (run == 2) {
                                    run2Heap = heap;
                                    run2Used = used;
                                } else if (run == 3) {
                                    run3Heap = heap;
                                }
                            }
                        }
                        Assert.assertEquals("warm Run 2 and Run 3 heap sizes must be identical for " + query, run2Heap, run3Heap);
                        Assert.assertTrue(
                                "warm OrderedMap should not double heap [query=" + query
                                        + ", heap=" + run2Heap + ", used=" + run2Used + "]",
                                run2Heap < run2Used * 2L
                        );
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }
}
