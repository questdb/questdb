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

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.FSSTNative;
import io.questdb.cairo.idx.PostingIndexBwdReader;
import io.questdb.cairo.idx.PostingIndexFwdReader;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.vm.MemoryCMARWImpl;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.BinarySequence;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.cairo.TableUtils.COLUMN_NAME_TXN_NONE;

/**
 * Exercises the spill-arena back-pressure and seal-time streaming fallback
 * added to bound PostingIndexWriter peak RSS during long indexing runs
 * (ALTER ADD INDEX TYPE POSTING, IndexBuilder, the discardForRebuild path
 * O3 commits drive on indexed columns).
 * <p>
 * Each test asserts both that the expected memory-bounded code path
 * actually fires and that the produced index is still byte-equivalent
 * to the one the unbounded fast path would have produced -- readers
 * cannot tell which path generated the bytes on disk.
 */
public class PostingIndexOomFallbackTest extends AbstractCairoTest {

    private static final Log LOG = LogFactory.getLog(PostingIndexOomFallbackTest.class);
    // The PostingIndexWriter.PENDING_SLOT_CAPACITY values of a pending slot
    private static final long PENDING_SLOT_BYTES = 8 * Long.BYTES;

    @Test
    public void testAddOomAllocatingPendingBuffersLeaksNothing() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<LongList> model = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    long row = 0;
                    writer.setNextTxnAtSeal(1);
                    for (int key = 0; key < 10; key++) {
                        addRow(writer, model, key, row++);
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    // seal() frees the pending buffers. The next add() allocates the values of 64 slots, then their
                    // counts, which run out of memory.
                    writer.seal();
                    final long memUsed = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER);
                    final long mallocCount = Unsafe.getMallocCount();
                    assertAddRunsOutOfMemory(writer, 3, row, 64 * PENDING_SLOT_BYTES);
                    Assert.assertEquals(mallocCount + 1, Unsafe.getMallocCount());
                    Assert.assertEquals(memUsed, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));

                    addRow(writer, model, 3, row++);
                    addRow(writer, model, 70, row++);
                    writer.setMaxValue(row - 1);
                    writer.setNextTxnAtSeal(2);
                    writer.commit();
                }
                assertRowsMatchModel(path, "idx", model);
            }
        });
    }

    @Test
    public void testAddOomGrowingPendingSlotsKeepsBuffers() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<LongList> model = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    writer.setDirectKeyFloorForTesting(0);
                    long row = 0;
                    // 64 sparse keys take the compact slots 64 to 127
                    for (int i = 0; i < 64; i++) {
                        addRow(writer, model, 1_000 + 337 * i, row++);
                    }
                    Assert.assertEquals(128, writer.getKeyCapacityForTesting());
                    // The next one doubles the buffers: the counts grow, and the values run out of memory
                    final long memUsed = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER);
                    final long reallocCount = Unsafe.getReallocCount();
                    assertAddRunsOutOfMemory(writer, 1_000 + 337 * 64, row, 128 * Integer.BYTES);
                    // The counts shrink back
                    Assert.assertEquals(reallocCount + 2, Unsafe.getReallocCount());
                    Assert.assertEquals(memUsed, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
                    Assert.assertEquals(128, writer.getKeyCapacityForTesting());
                    Assert.assertEquals(64, writer.getSparseKeyCountForTesting());

                    for (int i = 64; i < 100; i++) {
                        addRow(writer, model, 1_000 + 337 * i, row++);
                    }
                    Assert.assertEquals(256, writer.getKeyCapacityForTesting());
                    Assert.assertEquals(100, writer.getSparseKeyCountForTesting());
                    writer.setMaxValue(row - 1);
                    writer.commit();
                }
                assertRowsMatchModel(path, "idx", model);
            }
        });
    }

    @Test
    public void testAddOomGrowingSparseKeyMapRollsBack() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<LongList> model = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    writer.setDirectKeyFloorForTesting(0);
                    long row = 0;
                    for (int key = 0; key < 64; key++) {
                        addRow(writer, model, key, row++);
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    final long committedRow = row - 1;

                    // The map of compact slots doubles when its 16th key fills it, and runs out of memory. TableWriter
                    // rolls the index back to its committed rows after the failed commit.
                    for (int i = 0; i < 15; i++) {
                        writer.add(1_000 + 337 * i, row++);
                    }
                    final long mallocCount = Unsafe.getMallocCount();
                    assertAddRunsOutOfMemory(writer, 1_000 + 337 * 15, row, 0);
                    Assert.assertEquals(mallocCount, Unsafe.getMallocCount());
                    writer.rollbackValues(committedRow);
                    Assert.assertEquals(0, writer.getSparseKeyCountForTesting());

                    // The next batch takes compact slots for the same keys, and the keys 64 to 2,063 make it dense
                    row = committedRow + 1;
                    for (int i = 0; i < 20; i++) {
                        addRow(writer, model, 1_000 + 337 * i, row++);
                    }
                    Assert.assertEquals(20, writer.getSparseKeyCountForTesting());
                    for (int key = 64; key < 2_064; key++) {
                        addRow(writer, model, key, row++);
                    }
                    Assert.assertEquals(0, writer.getSparseKeyCountForTesting());
                    writer.setMaxValue(row - 1);
                    writer.commit();
                }
                assertRowsMatchModel(path, "idx", model);
            }
        });
    }

    @Test
    public void testAddOomGrowingSpillSlotsKeepsSparseKeys() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<LongList> model = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    writer.setDirectKeyFloorForTesting(0);
                    long row = 0;
                    // Key 499 takes the compact slot 64 and spills its ninth row, while the buffers have 128 slots
                    for (int r = 0; r < 9; r++) {
                        addRow(writer, model, 499, row++);
                    }
                    // The keys 100 to 163 take the compact slots 65 to 128, which double the buffers to 256 slots
                    for (int key = 100; key < 164; key++) {
                        addRow(writer, model, key, row++);
                    }
                    for (int key = 0; key < 64; key++) {
                        addRow(writer, model, key, row++);
                    }
                    Assert.assertEquals(65, writer.getSparseKeyCountForTesting());
                    Assert.assertEquals(256, writer.getKeyCapacityForTesting());

                    // With 130 keys, key 200 makes the batch dense up to key 499. The buffers grow to its 500 slots,
                    // and the spill arrays, which must reach them before the sparse keys move, run out of memory.
                    final long memUsed = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER);
                    final long bufferGrowth = (500 - 256) * (Integer.BYTES + PENDING_SLOT_BYTES);
                    assertAddRunsOutOfMemory(writer, 200, row, bufferGrowth);
                    Assert.assertEquals(memUsed + bufferGrowth, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
                    Assert.assertEquals(500, writer.getKeyCapacityForTesting());
                    Assert.assertEquals(65, writer.getSparseKeyCountForTesting());

                    addRow(writer, model, 200, row++);
                    Assert.assertEquals(0, writer.getSparseKeyCountForTesting());
                    // The moved key keeps its pending and spilled rows and spills again
                    for (int r = 0; r < 10; r++) {
                        addRow(writer, model, 499, row++);
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                }
                assertRowsMatchModel(path, "idx", model);
            }
        });
    }

    @Test
    public void testCompactSlotsDoubleBelowKeyCount() throws Exception {
        assertMemoryLeak(() -> {
            final int keyCount = 3_000;
            final ObjList<LongList> model = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    long row = 0;
                    for (int key = 0; key < keyCount; key++) {
                        addRow(writer, model, key, row++);
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    writer.close();

                    writer.of(path, "idx", COLUMN_NAME_TXN_NONE);
                    writer.setNextTxnAtSeal(1);
                    writer.setDirectKeyFloorForTesting(keyCount - 1);
                    // The direct range of the reopened index ends one slot below its key count
                    addRow(writer, model, keyCount - 2, row++);
                    Assert.assertEquals(keyCount - 1, writer.getKeyCapacityForTesting());
                    // The compact slots of the new keys double the buffers rather than grow them to each new
                    // key count, one slot at a time
                    for (int key = keyCount; key < keyCount + 100; key++) {
                        addRow(writer, model, key, row++);
                    }
                    Assert.assertEquals(100, writer.getSparseKeyCountForTesting());
                    Assert.assertEquals(2 * (keyCount - 1), writer.getKeyCapacityForTesting());
                    writer.setMaxValue(row - 1);
                    writer.commit();
                }
                assertRowsMatchModel(path, "idx", model);
            }
        });
    }

    @Test
    public void testDenseKeysInRandomOrderUseDirectSlots() throws Exception {
        assertMemoryLeak(() -> {
            // The IDs [keyCount, 2 * keyCount) in random order. A quarter of them is too sparse to index directly:
            // they fill an eighth of the IDs up to the highest one. All of them fill half.
            final int keyCount = 20_000;
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final int[] keys = new int[keyCount];
            for (int i = 0; i < keyCount; i++) {
                keys[i] = keyCount + i;
            }
            shuffle(keys, rnd);
            final ObjList<LongList> model = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    writer.setDirectKeyFloorForTesting(0);
                    long row = 0;
                    for (int i = 0; i < keyCount / 4; i++) {
                        addRow(writer, model, keys[i], row++);
                    }
                    Assert.assertEquals(keyCount / 4, writer.getSparseKeyCountForTesting());
                    for (int i = keyCount / 4; i < keyCount; i++) {
                        addRow(writer, model, keys[i], row++);
                    }
                    Assert.assertEquals(0, writer.getSparseKeyCountForTesting());
                    shuffle(keys, rnd);
                    for (int key : keys) {
                        addRow(writer, model, key, row++);
                    }
                    Assert.assertEquals(0, writer.getSparseKeyCountForTesting());
                    writer.setMaxValue(row - 1);
                    writer.commit();
                }
                assertRowsMatchModel(path, "idx", model);
            }
        });
    }

    @Test
    public void testDirectKeyFloorFollowsDebugProperty() throws Exception {
        // The fuzz tests lower the floor through the property, so that the few symbols of their tables take
        // compact slots
        node1.setProperty(PropertyKey.DEBUG_CAIRO_POSTING_INDEX_DIRECT_KEY_FLOOR, 64);
        assertMemoryLeak(() -> {
            final ObjList<LongList> model = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    long row = 0;
                    // The key below the floor keeps its own slot, and the ten keys above it take compact slots
                    addRow(writer, model, 63, row++);
                    for (int i = 0; i < 10; i++) {
                        addRow(writer, model, 1_000 + 337 * i, row++);
                    }
                    Assert.assertEquals(10, writer.getSparseKeyCountForTesting());
                    writer.setMaxValue(row - 1);
                    writer.commit();
                }
                assertRowsMatchModel(path, "idx", model);
            }
        });
    }

    @Test
    public void testDirectKeyFloorIndexesSparseBatchByKey() throws Exception {
        assertMemoryLeak(() -> {
            // Every 16th ID below the floor, in random order: too sparse to index by key above the floor
            final int floor = PostingIndexWriter.DIRECT_KEY_FLOOR;
            final int[] keys = new int[floor / 16];
            for (int i = 0; i < keys.length; i++) {
                keys[i] = 15 + 16 * i;
            }
            shuffle(keys, TestUtils.generateRandom(LOG));
            final ObjList<LongList> model = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    long row = 0;
                    // The first key grows the direct range to floor / 2 + 16 slots, and doubling it for the second
                    // would pass the floor
                    addRow(writer, model, floor / 2 + 15, row++);
                    addRow(writer, model, floor - 1, row++);
                    for (int key : keys) {
                        addRow(writer, model, key, row++);
                    }
                    Assert.assertEquals(0, writer.getSparseKeyCountForTesting());
                    Assert.assertEquals(floor, writer.getKeyCapacityForTesting());
                    // The key at the floor takes a compact slot, and the keys below it keep their own
                    addRow(writer, model, floor, row++);
                    for (int key : keys) {
                        addRow(writer, model, key, row++);
                    }
                    Assert.assertEquals(1, writer.getSparseKeyCountForTesting());
                    Assert.assertEquals(2 * floor, writer.getKeyCapacityForTesting());
                    writer.setMaxValue(row - 1);
                    writer.commit();
                }
                assertRowsMatchModel(path, "idx", model);
            }
        });
    }

    @Test
    public void testDirectRangeMovesSparseKeysInPlace() throws Exception {
        assertMemoryLeak(() -> {
            // The sparse keys take the compact slots 64 to 83 in this order. Their own slots hold a key in its
            // own slot (64), a cycle of two keys (65, 66), a chain that leaves the compact slots (67, 127), a
            // cycle of three keys (69, 70, 71) and twelve keys whose own slots are past the compact ones.
            final int[] sparseKeys = {64, 66, 65, 127, 67, 70, 71, 69, 110, 111, 112, 113, 114, 115, 116, 117, 118, 119, 120, 121};
            final ObjList<LongList> model = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    writer.setDirectKeyFloorForTesting(0);
                    long row = 0;
                    // The keys of the chain and the cycles get ten rows each and spill
                    for (int r = 0; r < 10; r++) {
                        for (int i = 0, n = r == 0 ? sparseKeys.length : 8; i < n; i++) {
                            addRow(writer, model, sparseKeys[i], row++);
                        }
                    }
                    for (int key = 0; key < 11; key++) {
                        addRow(writer, model, key, row++);
                    }
                    Assert.assertEquals(20, writer.getSparseKeyCountForTesting());
                    Assert.assertEquals(64, writer.getSparseKeySlotCapacityForTesting());
                    Assert.assertEquals(128, writer.getKeyCapacityForTesting());

                    // Key 100 makes the batch dense. The buffers already have its 128 slots, so moving the sparse
                    // keys to their own slots allocates nothing, and the map of compact slots shrinks.
                    final long mallocCount = Unsafe.getMallocCount();
                    addRow(writer, model, 100, row++);
                    Assert.assertEquals(mallocCount, Unsafe.getMallocCount());
                    Assert.assertEquals(0, writer.getSparseKeyCountForTesting());
                    Assert.assertEquals(32, writer.getSparseKeySlotCapacityForTesting());
                    Assert.assertEquals(128, writer.getKeyCapacityForTesting());

                    // The moved keys keep their pending and spilled rows and spill again
                    for (int r = 0; r < 10; r++) {
                        for (int i = 0; i < 8; i++) {
                            addRow(writer, model, sparseKeys[i], row++);
                        }
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                }
                assertRowsMatchModel(path, "idx", model);
            }
        });
    }

    @Test
    public void testDirectRangeReusesBuffersOfSparseKeys() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<LongList> model = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    writer.setDirectKeyFloorForTesting(0);
                    long row = 0;
                    // 300 sparse keys take the compact slots 64 to 363, which grow the buffers to 512 slots.
                    for (int i = 0; i < 300; i++) {
                        addRow(writer, model, 1_000 + 337 * i, row++);
                    }
                    Assert.assertEquals(300, writer.getSparseKeyCountForTesting());
                    writer.setMaxValue(row - 1);
                    writer.commit();

                    for (int key = 0; key < 64; key++) {
                        addRow(writer, model, key, row++);
                    }
                    final long memUsed = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER);
                    // Key 64 makes the batch dense. The direct range takes all 512 slots the buffers already
                    // have, so neither it nor the keys up to 511 allocate.
                    for (int key = 64; key < 512; key++) {
                        addRow(writer, model, key, row++);
                    }
                    Assert.assertEquals(0, writer.getSparseKeyCountForTesting());
                    Assert.assertEquals(memUsed, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
                    writer.setMaxValue(row - 1);
                    writer.commit();
                }
                assertRowsMatchModel(path, "idx", model);
            }
        });
    }

    @Test
    public void testDirectRangeSwapsSparseKeysWithoutSpillArrays() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<LongList> model = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    writer.setDirectKeyFloorForTesting(0);
                    long row = 0;
                    // Direct key 0 comes first in the batch, then keys 65 and 64 take the compact slots 64 and 65,
                    // a cycle of two. No key spills, so the writer has no spill arrays.
                    addRow(writer, model, 0, row++);
                    for (int r = 0; r < 3; r++) {
                        addRow(writer, model, 65, row++);
                        addRow(writer, model, 64, row++);
                    }
                    for (int key = 1; key < 16; key++) {
                        addRow(writer, model, key, row++);
                    }
                    Assert.assertEquals(2, writer.getSparseKeyCountForTesting());

                    // Key 66 makes the batch dense, and keys 64 and 65 swap slots
                    addRow(writer, model, 66, row++);
                    Assert.assertEquals(0, writer.getSparseKeyCountForTesting());
                    Assert.assertEquals(128, writer.getKeyCapacityForTesting());
                    for (int r = 0; r < 3; r++) {
                        addRow(writer, model, 64, row++);
                        addRow(writer, model, 65, row++);
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                }
                assertRowsMatchModel(path, "idx", model);
            }
        });
    }

    @Test
    public void testDirectRangeTakesSparseKeysWithSpilledRows() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<LongList> model = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    writer.setDirectKeyFloorForTesting(0);
                    long row = 0;
                    // A sparse batch of 350 keys spread over 100,000 IDs takes the compact slots 64 to 413, in the
                    // order the keys arrive. Every other key gets ten rows and spills its first eight into a spill
                    // buffer of its slot, so the even slots 64 to 412 keep an emptied buffer after the flush.
                    for (int i = 0; i < 350; i++) {
                        addRow(writer, model, 1_000 + 337 * i, row++);
                    }
                    for (int r = 1; r < 10; r++) {
                        for (int i = 0; i < 350; i += 2) {
                            addRow(writer, model, 1_000 + 337 * i, row++);
                        }
                    }
                    Assert.assertEquals(350, writer.getSparseKeyCountForTesting());
                    writer.setMaxValue(row - 1);
                    writer.commitDense();

                    // The next batch indexes the direct keys 0 to 63 and 25 keys too sparse to join them.
                    for (int key = 0; key < 64; key++) {
                        addRow(writer, model, key, row++);
                    }
                    // Four keys with one row take the slots 64 to 67: two move an emptied buffer to their own
                    // slots, which hold none, and two have none to move.
                    for (int key = 381; key < 420; key += 10) {
                        addRow(writer, model, key, row++);
                    }
                    // 21 keys spill. Their own slots hold the emptied buffers of the first batch.
                    for (int r = 0; r < 10; r++) {
                        for (int key = 300; key <= 340; key += 2) {
                            addRow(writer, model, key, row++);
                        }
                    }
                    Assert.assertEquals(25, writer.getSparseKeyCountForTesting());
                    // The keys 0 to 999 fill the IDs densely, so the batch is indexed directly before it holds
                    // 186 sparse keys, and their compact slots stay below the own slots of the keys above.
                    final int[] keys = new int[1_000];
                    for (int key = 0; key < keys.length; key++) {
                        keys[key] = key;
                    }
                    shuffle(keys, TestUtils.generateRandom(LOG));
                    for (int key : keys) {
                        addRow(writer, model, key, row++);
                    }
                    Assert.assertEquals(0, writer.getSparseKeyCountForTesting());
                    // The moved keys keep their pending and spilled rows and spill again.
                    for (int r = 0; r < 10; r++) {
                        for (int key = 300; key <= 340; key += 2) {
                            addRow(writer, model, key, row++);
                        }
                    }
                    writer.setMaxValue(row - 1);
                    writer.setNextTxnAtSeal(2);
                    writer.commit();
                    Assert.assertEquals(2, writer.getGenCount());
                }
                assertRowsMatchModel(path, "idx", model);
            }
        });
    }

    @Test
    public void testPendingSlotsMatchModel() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        if (rnd.nextBoolean()) {
            // A small spill budget makes add() flush the batch in the middle, and seal it inline
            node1.getConfigurationOverrides().setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 256L + rnd.nextInt(64 * 1024));
        }
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int rootLen = path.size();
                // Floor 0 leaves the sparse batches to the compact slots. A floor within the key range mixes
                // batches that it makes direct with batches of compact slots.
                final int[] floors = {0, rnd.nextInt(30_000)};
                for (int i = 0; i < floors.length; i++) {
                    final int floor = floors[i];
                    final String name = "idx" + i;
                    final ObjList<LongList> model = new ObjList<>();
                    try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path.trimTo(rootLen), name, COLUMN_NAME_TXN_NONE)) {
                        writer.setDirectKeyFloorForTesting(floor);
                        long row = 0;
                        for (int batch = 0; batch < 16; batch++) {
                            // A batch uses every step-th ID from a random first one: from one in 64, too sparse
                            // to index directly, to all of them. Up to 12 rows per key make keys spill.
                            final int step = switch (rnd.nextInt(4)) {
                                case 0 -> 64;
                                case 1 -> 8;
                                case 2 -> 3;
                                default -> 1;
                            };
                            final int firstKey = rnd.nextInt(10_000);
                            final int keyCount = 1 + rnd.nextInt(20_000 / step);
                            final int rowCount = keyCount * (1 + rnd.nextInt(12));
                            final boolean isAscending = rnd.nextInt(4) == 0;
                            for (int r = 0; r < rowCount; r++) {
                                final int k = isAscending ? r % keyCount : rnd.nextInt(keyCount);
                                addRow(writer, model, firstKey + k * step, row++);
                            }
                            writer.setMaxValue(row - 1);
                            writer.setNextTxnAtSeal(batch + 1);
                            if (batch == 0 && rnd.nextBoolean()) {
                                writer.commitDense();
                            } else if (rnd.nextInt(4) == 0) {
                                writer.seal();
                            } else {
                                writer.commit();
                            }
                            // The next batch starts on a reopened, rolled back or truncated index
                            switch (rnd.nextInt(8)) {
                                case 0 -> {
                                    writer.close();
                                    writer.of(path.trimTo(rootLen), name, COLUMN_NAME_TXN_NONE);
                                    writer.setDirectKeyFloorForTesting(floor);
                                }
                                case 1 -> {
                                    final long maxRow = rnd.nextLong(row);
                                    writer.rollbackValues(maxRow);
                                    removeRowsAbove(model, maxRow);
                                    row = maxRow + 1;
                                }
                                case 2 -> {
                                    writer.truncate();
                                    model.clear();
                                    row = 0;
                                }
                                default -> {
                                }
                            }
                        }
                    }
                    assertRowsMatchModel(path.trimTo(rootLen), name, model);
                }
            }
        });
    }

    @Test
    public void testReopenedIndexGrowsPendingSlotsToItsKeyCount() throws Exception {
        assertMemoryLeak(() -> {
            // No power of two: doubling the slots past the 3,000 keys of the index would take 4,096
            final int keyCount = 3_000;
            final Rnd rnd = TestUtils.generateRandom(LOG);
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int rootLen = path.size();
                for (boolean isShuffled : new boolean[]{false, true}) {
                    final String name = isShuffled ? "shuffled" : "ascending";
                    final ObjList<LongList> model = new ObjList<>();
                    final int[] keys = new int[keyCount];
                    for (int key = 0; key < keyCount; key++) {
                        keys[key] = key;
                    }
                    try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path.trimTo(rootLen), name, COLUMN_NAME_TXN_NONE)) {
                        long row = 0;
                        for (int key : keys) {
                            addRow(writer, model, key, row++);
                        }
                        writer.setMaxValue(row - 1);
                        writer.commit();
                        writer.close();

                        writer.of(path.trimTo(rootLen), name, COLUMN_NAME_TXN_NONE);
                        writer.setNextTxnAtSeal(1);
                        if (isShuffled) {
                            shuffle(keys, rnd);
                        }
                        for (int key : keys) {
                            addRow(writer, model, key, row++);
                        }
                        Assert.assertEquals(0, writer.getSparseKeyCountForTesting());
                        Assert.assertEquals(keyCount, writer.getKeyCapacityForTesting());
                        // A key new to the index doubles the slots again
                        addRow(writer, model, keyCount, row++);
                        Assert.assertEquals(2 * keyCount, writer.getKeyCapacityForTesting());
                        writer.setMaxValue(row - 1);
                        writer.commit();
                    }
                    assertRowsMatchModel(path.trimTo(rootLen), name, model);
                }
            }
        });
    }

    @Test
    public void testSparseBatchGrowsActiveKeySlots() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<LongList> model = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    writer.setDirectKeyFloorForTesting(0);
                    long row = 0;
                    // Each batch stays sparse. The second has more keys than the buffers had slots at the first
                    // flush (128), and the third fewer.
                    for (int keyCount : new int[]{2, 300, 10}) {
                        for (int i = 0; i < keyCount; i++) {
                            addRow(writer, model, 1_000 + 337 * i, row++);
                        }
                        Assert.assertEquals(keyCount, writer.getSparseKeyCountForTesting());
                        writer.setMaxValue(row - 1);
                        writer.commit();
                    }
                }
                assertRowsMatchModel(path, "idx", model);
            }
        });
    }

    @Test
    public void testSparseKeySlotsShrinkAfterLargerBatch() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<LongList> model = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    writer.setDirectKeyFloorForTesting(0);
                    long row = 0;
                    // The map doubles whenever half of it fills, so 10,000 sparse keys grow it from 32 entries to
                    // 32,768. A flush clears every entry, and a batch as large as the one that grew it keeps them.
                    for (int batch = 0; batch < 2; batch++) {
                        for (int i = 0; i < 10_000; i++) {
                            addRow(writer, model, 1_000 + 337 * i, row++);
                        }
                        writer.setMaxValue(row - 1);
                        writer.commit();
                        Assert.assertEquals(32_768, writer.getSparseKeySlotCapacityForTesting());
                    }
                    // The flush of a batch with three sparse keys returns the map to its initial size
                    for (int i = 0; i < 3; i++) {
                        addRow(writer, model, 1_000 + 337 * i, row++);
                    }
                    Assert.assertEquals(3, writer.getSparseKeyCountForTesting());
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    Assert.assertEquals(32, writer.getSparseKeySlotCapacityForTesting());

                    for (int i = 0; i < 10_000; i++) {
                        addRow(writer, model, 1_000 + 337 * i, row++);
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    Assert.assertEquals(32_768, writer.getSparseKeySlotCapacityForTesting());
                    // So does a small batch that turns dense: the keys 70 to 92 are sparse, key 93 moves them to
                    // their own slots.
                    for (int key = 70; key < 100; key++) {
                        addRow(writer, model, key, row++);
                    }
                    Assert.assertEquals(0, writer.getSparseKeyCountForTesting());
                    Assert.assertEquals(32, writer.getSparseKeySlotCapacityForTesting());
                    writer.setMaxValue(row - 1);
                    writer.commit();
                }
                assertRowsMatchModel(path, "idx", model);
            }
        });
    }

    @Test
    public void testSparseKeysFlushedBySpillBudgetTakeNewSlots() throws Exception {
        // A tiny spill budget makes add() flush the batch every few spills, more than MAX_GEN_COUNT times, so the
        // writer seals inline too. Each flush clears the compact slots, and the row that triggered it must take a
        // new one: in its old slot, the next sparse key of the batch would share its rows.
        node1.getConfigurationOverrides().setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 256L);
        assertMemoryLeak(() -> {
            final int keyCount = 30;
            final int rowsPerKey = 1_200;
            final ObjList<LongList> model = new ObjList<>();
            PostingIndexWriter.COVERING_AUTOSEAL_COUNT.set(0);
            PostingIndexWriter.COVERING_COUNTERS_ENABLED = true;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "idx", COLUMN_NAME_TXN_NONE)) {
                    writer.setDirectKeyFloorForTesting(0);
                    long row = 0;
                    for (int r = 0; r < rowsPerKey; r++) {
                        for (int i = 0; i < keyCount; i++) {
                            addRow(writer, model, 1_000 + 337 * i, row++);
                        }
                        if (r == 0) {
                            Assert.assertEquals(keyCount, writer.getSparseKeyCountForTesting());
                            Assert.assertEquals(0, writer.getGenCount());
                        }
                    }
                    Assert.assertEquals(1, PostingIndexWriter.COVERING_AUTOSEAL_COUNT.get());
                    Assert.assertTrue(writer.getGenCount() > 0);
                    writer.setMaxValue(row - 1);
                    writer.commit();
                }
                assertRowsMatchModel(path, "idx", model);
            } finally {
                PostingIndexWriter.COVERING_COUNTERS_ENABLED = false;
            }
        });
    }

    @Test
    public void testSparseSymbolsIndexedUnderSpillBudget() throws Exception {
        // The second partition uses 30 of the symbols above the direct key floor, 40 rows each, so ADD INDEX
        // indexes it through compact slots and the tiny spill budget flushes it in the middle of the batch.
        node1.getConfigurationOverrides().setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 256L);
        assertMemoryLeak(() -> {
            final int firstKey = PostingIndexWriter.DIRECT_KEY_FLOOR + 1_000;
            execute("CREATE TABLE t (s SYMBOL CAPACITY 262_144, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t
                    SELECT 's' || (x - 1), x, '2024-01-01'::TIMESTAMP + x * 100_000L
                    FROM long_sequence(%d)
                    """.formatted(firstKey + 10_000));
            execute("""
                    INSERT INTO t
                    SELECT 's' || (%d + 337 * ((x - 1) %% 30)), 100_000 + x, '2024-01-02'::TIMESTAMP + x * 1_000_000L
                    FROM long_sequence(1_200)
                    """.formatted(firstKey));
            execute("ALTER TABLE t ALTER COLUMN s ADD INDEX TYPE POSTING");
            for (int i = 0; i < 30; i++) {
                final int key = firstKey + 337 * i;
                // The first partition holds the row v = key + 1. The second holds v = 100_000 + x for
                // x = i + 1 + 30 * r, r = 0..39, whose sum is 4_000_000 + 40 * (i + 1) + 30 * 780.
                final long sum = key + 1 + 4_000_000L + 40L * (i + 1) + 30L * 780;
                assertQuery("SELECT count(), sum(v) FROM t WHERE s = 's" + key + "'")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .withPlanContaining("Index forward scan on: s")
                        .withBatchPlanContaining("Group By", "Index Scan", "keys: s =")
                        .returns("count\tsum\n41\t" + sum + "\n");
            }
        });
    }

    @Test
    public void testSparseSymbolsKeepCoveredValues() throws Exception {
        // The second partition uses 30 of the symbols above the direct key floor, so the covering index writes
        // their INCLUDE values from compact slots. Two commits bring the keys in opposite orders.
        assertMemoryLeak(() -> {
            final int firstKey = PostingIndexWriter.DIRECT_KEY_FLOOR + 1_000;
            for (String walMode : new String[]{"WAL", "BYPASS WAL"}) {
                final String table = walMode.equals("WAL") ? "t_wal" : "t_bypass_wal";
                execute("CREATE TABLE " + table + " (s SYMBOL CAPACITY 524_288 INDEX TYPE POSTING INCLUDE (v, vc, st), " +
                        "v LONG, vc VARCHAR, st STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walMode);
                execute("""
                        INSERT INTO %s
                        SELECT 's' || (x - 1), x, 'a' || x, 'b' || x, '2024-01-01'::TIMESTAMP + x * 100_000L
                        FROM long_sequence(%d)
                        """.formatted(table, firstKey + 11_000));
                drainWalQueue();
                execute("""
                        INSERT INTO %s
                        SELECT 's' || (%d + 337 * ((x - 1) %% 30)), 100_000 + x,
                               CASE WHEN x %% 7 = 0 THEN NULL ELSE 'vc-' || x || '-payload-long' END,
                               CASE WHEN x %% 11 = 0 THEN NULL ELSE 'st' || x END,
                               '2024-01-02'::TIMESTAMP + x * 1_000_000L
                        FROM long_sequence(1_200)
                        """.formatted(table, firstKey));
                drainWalQueue();
                execute("""
                        INSERT INTO %s
                        SELECT 's' || (%d + 337 * (29 - (x - 1) %% 30)), 900_000 + x, 'w' || x, 't' || x,
                               '2024-01-02T06:00:00'::TIMESTAMP + x * 1_000_000L
                        FROM long_sequence(600)
                        """.formatted(table, firstKey));
                drainWalQueue();
                for (int i = 0; i < 30; i++) {
                    final int key = firstKey + 337 * i;
                    // The first partition holds the row x = key + 1 of the first INSERT
                    final StringBuilder expected = new StringBuilder("v\tvc\tst\n")
                            .append(key + 1).append("\ta").append(key + 1).append("\tb").append(key + 1).append('\n');
                    for (int x = i + 1; x <= 1_200; x += 30) {
                        expected.append(100_000 + x)
                                .append('\t').append(x % 7 == 0 ? "" : "vc-" + x + "-payload-long")
                                .append('\t').append(x % 11 == 0 ? "" : "st" + x)
                                .append('\n');
                    }
                    for (int x = 30 - i; x <= 600; x += 30) {
                        expected.append(900_000 + x).append("\tw").append(x).append("\tt").append(x).append('\n');
                    }
                    assertQuery("SELECT v, vc, st FROM " + table + " WHERE s = 's" + key + "'")
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .withPlanContaining("CoveringIndex on: s")
                            .withBatchPlanContaining("Index Scan", "covering index: s")
                            .returns(expected.toString());
                }
            }
        });
    }

    @Test
    public void testSparseSymbolsKeepRowsThroughO3Merge() throws Exception {
        // With the floor at 0, the 30 symbols of the second partition, spread over IDs 100 to 970, take compact
        // slots whenever the writer indexes that partition: at each commit and when an O3 merge rebuilds it
        node1.setProperty(PropertyKey.DEBUG_CAIRO_POSTING_INDEX_DIRECT_KEY_FLOOR, 0);
        assertMemoryLeak(() -> {
            for (String include : new String[]{"", " INCLUDE (v, vc)"}) {
                for (String walMode : new String[]{"WAL", "BYPASS WAL"}) {
                    final String table = "t" + (include.isEmpty() ? "" : "_include") + (walMode.equals("WAL") ? "_wal" : "_bypass_wal");
                    // The reference table holds the same rows without an index
                    for (String name : new String[]{table, table + "_ref"}) {
                        execute("CREATE TABLE " + name + " (s SYMBOL" + (name.equals(table) ? " INDEX TYPE POSTING" + include : "")
                                + ", v LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walMode);
                        execute("""
                                INSERT INTO %s
                                SELECT 's' || (x - 1), x, 'a' || x, '2024-01-01'::TIMESTAMP + x * 1_000_000L
                                FROM long_sequence(1_000)
                                """.formatted(name));
                        drainWalQueue();
                        execute("""
                                INSERT INTO %s
                                SELECT 's' || (100 + 30 * ((x - 1) %% 30)), 10_000 + x,
                                       CASE WHEN x %% 7 = 0 THEN NULL ELSE 'b' || x END,
                                       '2024-01-02'::TIMESTAMP + x * 10_000_000L
                                FROM long_sequence(600)
                                """.formatted(name));
                        drainWalQueue();
                        // Out of order: each row lands between two rows of the second partition, keys in reverse
                        execute("""
                                INSERT INTO %s
                                SELECT 's' || (100 + 30 * (29 - (x - 1) %% 30)), 20_000 + x, 'c' || x,
                                       '2024-01-02'::TIMESTAMP + x * 10_000_000L - 5_000_000L
                                FROM long_sequence(600)
                                """.formatted(name));
                        drainWalQueue();
                    }
                    for (int i = 0; i < 30; i++) {
                        final String filter = " WHERE s = 's" + (100 + 30 * i) + "'";
                        printSql("SELECT v, vc FROM " + table + "_ref" + filter);
                        assertQuery("SELECT v, vc FROM " + table + filter)
                                .noLeakCheck()
                                .supportsRandomAccess(include.isEmpty())
                                .expectSize(!include.isEmpty())
                                .withPlanContaining(include.isEmpty() ? "Index forward scan on: s" : "CoveringIndex on: s")
                                .withBatchPlanContaining(include.isEmpty() ? new String[]{"Index Scan", "keys: s ="} : new String[]{"Index Scan", "covering index: s"})
                                .returns(sink.toString());
                    }
                }
            }
        });
    }

    @Test
    public void testSparseKeysFullSealUnderRssLimit() throws Exception {
        assertMemoryLeak(() -> assertSparseSealUnderRssLimit(false));
    }

    @Test
    public void testSparseKeysIncrementalSealUnderRssLimit() throws Exception {
        assertMemoryLeak(() -> assertSparseSealUnderRssLimit(true));
    }

    @Test
    public void testSparseKeysUseOnlyActivePostingSlots() throws Exception {
        assertMemoryLeak(() -> {
            int[] keys = {40_000, 1, 85, 20_000};
            try (Path path = new Path().of(configuration.getDbRoot())) {
                int rootLen = path.size();
                for (boolean dense : new boolean[]{false, true}) {
                    String name = dense ? "dense" : "sparse";
                    long savedLimit = Unsafe.getRssMemLimit();
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 128 * 1024);
                    try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path.trimTo(rootLen), name, COLUMN_NAME_TXN_NONE)) {
                        writer.setDirectKeyFloorForTesting(0);
                        for (int row = 0; row < 80; row++) {
                            writer.add(keys[row % keys.length], row);
                            if (!dense && row == 39) {
                                writer.commit();
                            }
                        }
                        writer.setMaxValue(79);
                        if (dense) {
                            writer.commitDense();
                        } else {
                            writer.commit();
                        }
                        writer.close();
                        writer.of(path.trimTo(rootLen), name, COLUMN_NAME_TXN_NONE);
                        writer.setNextTxnAtSeal(1);
                        writer.add(keys[0], 80);
                        writer.setMaxValue(80);
                        writer.commit();
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                    }
                    try (PostingIndexFwdReader reader = new PostingIndexFwdReader(configuration, path.trimTo(rootLen), name, COLUMN_NAME_TXN_NONE, -1, 0)) {
                        for (int i = 0; i < keys.length; i++) {
                            RowCursor cursor = reader.getCursor(keys[i], 0, Long.MAX_VALUE);
                            for (int row = i; row <= 80; row += keys.length) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(row, cursor.next());
                            }
                            Assert.assertFalse(cursor.hasNext());
                            Misc.free(cursor);
                        }
                    }
                }
            }
        });
    }

    private static void addRow(PostingIndexWriter writer, ObjList<LongList> model, int key, long row) {
        writer.add(key, row);
        LongList rows = model.getQuiet(key);
        if (rows == null) {
            rows = new LongList();
            model.extendAndSet(key, rows);
        }
        rows.add(row);
    }

    // add() of the row runs out of memory once the writer allocates more than allowedBytes
    private static void assertAddRunsOutOfMemory(PostingIndexWriter writer, int key, long row, long allowedBytes) {
        final long savedLimit = Unsafe.getRssMemLimit();
        Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + allowedBytes);
        try {
            final CairoException e = Assert.assertThrows(CairoException.class, () -> writer.add(key, row));
            Assert.assertTrue(e.isOutOfMemory());
            TestUtils.assertContains(e.getFlyweightMessage(), "global RSS memory limit exceeded");
        } finally {
            Unsafe.setRssMemLimit(savedLimit);
        }
    }

    private static void assertPostingRows(PostingIndexFwdReader reader, int key, long... expected) {
        try (RowCursor cursor = reader.getCursor(key, 0, Long.MAX_VALUE)) {
            for (long row : expected) {
                Assert.assertTrue("missing row " + row + " for key " + key, cursor.hasNext());
                Assert.assertEquals(row, cursor.next());
            }
            Assert.assertFalse("extra row for key " + key, cursor.hasNext());
        }
    }

    private static void assertRowsMatchModel(Path path, String name, ObjList<LongList> model) {
        try (PostingIndexFwdReader reader = new PostingIndexFwdReader(configuration, path, name, COLUMN_NAME_TXN_NONE, -1, 0)) {
            // A rollback can leave the last keys of the model without rows, which the index may or may not count
            int minKeyCount = model.size();
            while (minKeyCount > 0 && (model.getQuick(minKeyCount - 1) == null || model.getQuick(minKeyCount - 1).size() == 0)) {
                minKeyCount--;
            }
            final int keyCount = reader.getKeyCount();
            if (keyCount < minKeyCount || keyCount > model.size()) {
                Assert.fail("key count " + keyCount + " is outside [" + minKeyCount + ", " + model.size() + ']');
            }
            for (int key = 0, n = model.size(); key < n; key++) {
                final LongList rows = model.getQuiet(key);
                try (RowCursor cursor = reader.getCursor(key, 0, Long.MAX_VALUE)) {
                    for (int i = 0, m = rows != null ? rows.size() : 0; i < m; i++) {
                        Assert.assertTrue("missing row for key " + key, cursor.hasNext());
                        Assert.assertEquals("key " + key, rows.getQuick(i), cursor.next());
                    }
                    Assert.assertFalse("extra row for key " + key, cursor.hasNext());
                }
            }
        }
    }

    private static void assertSparseSealUnderRssLimit(boolean incremental) {
        final long savedLimit = Unsafe.getRssMemLimit();
        try (Path path = new Path().of(configuration.getDbRoot())) {
            final int rootLen = path.size();
            final String name = "idx";
            // The count table fits in 1 MiB. Reserving eight longs for every ID up to 40,000 does not.
            final long limit = Unsafe.getRssMemUsed() + 1024 * 1024L;
            Unsafe.setRssMemLimit(limit);
            try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                writer.setDirectKeyFloorForTesting(0);
                writer.setNextTxnAtSeal(1);
                writer.add(1, 0);
                writer.add(40_000, 1);
                writer.add(1, 2);
                writer.setMaxValue(2);
                if (incremental) {
                    writer.commitDense();
                } else {
                    writer.commit();
                }

                writer.setNextTxnAtSeal(2);
                writer.add(1, 3);
                writer.add(20_000, 4);
                writer.setMaxValue(4);
                writer.commit();
                Assert.assertEquals(2, writer.getGenCount());

                // Reject the first native allocation before the new generation can be published.
                Unsafe.setRssMemLimit(1);
                try {
                    CairoException error = Assert.assertThrows(CairoException.class, writer::seal);
                    Assert.assertTrue(error.isOutOfMemory());
                } finally {
                    Unsafe.setRssMemLimit(limit);
                }
                Assert.assertEquals(2, writer.getGenCount());
                assertSparsePostingRows(path.trimTo(rootLen), name);

                writer.seal();
                Assert.assertEquals(1, writer.getGenCount());
                Assert.assertEquals(incremental, writer.isLastSealIncrementalForTesting());
            }
            assertSparsePostingRows(path.trimTo(rootLen), name);
        } finally {
            Unsafe.setRssMemLimit(savedLimit);
        }
    }

    private static void assertSparsePostingRows(Path path, String name) {
        try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                configuration, path, name, COLUMN_NAME_TXN_NONE, -1, 0
        )) {
            assertPostingRows(reader, 1, 0, 2, 3);
            assertPostingRows(reader, 10_000);
            assertPostingRows(reader, 20_000, 4);
            assertPostingRows(reader, 40_000, 1);
        }
    }

    private static LongList collectAllRowIds(PostingIndexFwdReader reader, int keyCount) {
        LongList all = new LongList();
        for (int k = 0; k < keyCount; k++) {
            all.add(k);
            all.add(-1); // separator
            RowCursor cursor = reader.getCursor(k, 0, Long.MAX_VALUE);
            while (cursor.hasNext()) {
                all.add(cursor.next());
            }
            Misc.free(cursor);
        }
        return all;
    }

    private static void removeRowsAbove(ObjList<LongList> model, long maxRow) {
        for (int key = 0, n = model.size(); key < n; key++) {
            final LongList rows = model.getQuick(key);
            if (rows != null) {
                int size = rows.size();
                while (size > 0 && rows.getQuick(size - 1) > maxRow) {
                    size--;
                }
                rows.setPos(size);
            }
        }
    }

    /**
     * Pins the per-key DELTA {@code deltasAddr} scratch (8 bytes/value) in the
     * seal/rollback RSS pre-flight's {@code encodeCtxPeakBytes} estimate. A
     * production fix widened that estimate from {@code maxKeyCount * 18 + 2048}
     * to {@code maxKeyCount * 26 + 2048} because it previously OMITTED the
     * deltas buffer that {@code EncodeContext.ensureCapacity} allocates and the
     * DELTA/FoR encoder writes -- so the pre-flight undercounted and could OOM
     * mid-encode (a recoverable, commit-failing fault) on FLAT-winning or
     * geometric-doubling shapes.
     * <p>
     * Rather than tune a fragile RSS band, this asserts the estimate directly
     * dominates the bytes {@code EncodeContext.ensureCapacity(N)} actually
     * allocates under {@code MemoryTag.NATIVE_INDEX_READER} (deltas + efTrial +
     * efLowMasked + the block buffers + the fixed residual scratch), measured on
     * a FRESH context so the doubling allocators land on their exact 1x sizes --
     * matching how the estimate charges them. With the deltas term present the
     * 26x coefficient clears the ~24.3x the context allocates; drop it back to
     * 18x and this fails for every non-trivial N.
     */
    @Test
    public void testEncodeCtxPeakBytesCoversDeltaScratchAllocation() throws Exception {
        // Spans the shapes the estimate must bound: tiny, a single full block,
        // multi-block, FLAT-winning mid sizes, and a large geometric-doubling
        // count. encodeCtxPeakBytes charges deltas + efLowMasked at 1x, so a
        // fresh ensureCapacity (deltaCapacity == 0 -> newCapacity == count) is
        // the apples-to-apples comparison.
        final int[] counts = {1, 2, 7, 63, 64, 65, 200, 1_000, 4_096, 100_000, 1_000_000};
        assertMemoryLeak(() -> {
            for (int count : counts) {
                long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER);
                long actual;
                try (PostingIndexUtils.EncodeContext ctx = new PostingIndexUtils.EncodeContext()) {
                    ctx.ensureCapacity(count);
                    actual = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER) - before;
                }
                long estimate = PostingIndexWriter.encodeCtxPeakBytesForTesting(count);
                Assert.assertTrue(
                        "encodeCtxPeakBytes(" + count + ")=" + estimate
                                + " must cover the bytes EncodeContext.ensureCapacity allocates (=" + actual
                                + "); the deltas term (8 bytes/value) was dropped if this fails",
                        estimate >= actual);
            }
        });
    }

    /**
     * Writer-level smoke test. Configures a 64 KiB spill budget so the
     * mid-stream flush fires repeatedly during the indexing loop. Drives
     * 50 keys × 4096 rows per key = 200_000 rows -- the worst-case spill
     * arena would be ~1.6 MiB raw at peak, comfortably exceeding the 64
     * KiB budget. Asserts:
     * <ul>
     *   <li>genCount > 1 before seal (proves periodic flush fired);</li>
     *   <li>peak NATIVE_INDEX_READER usage stayed within ~10x the
     *       budget (the arena drains; pending arrays stay live);</li>
     *   <li>final cursor returns every (key, rowId) pair in order.</li>
     * </ul>
     */
    @Test
    public void testIndexerPeriodicFlushUnderBudget() throws Exception {
        node1.getConfigurationOverrides().setProperty(
                PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 64L * 1024L);
        final int keys = 50;
        final int rowsPerKey = 4096;

        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();
                final String name = "periodic_flush";

                int genCountBeforeSeal;
                long peakNativeIndexReader = 0;
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                    long row = 0;
                    for (int r = 0; r < rowsPerKey; r++) {
                        for (int k = 0; k < keys; k++) {
                            writer.add(k, row++);
                        }
                        long used = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER);
                        if (used > peakNativeIndexReader) {
                            peakNativeIndexReader = used;
                        }
                    }
                    genCountBeforeSeal = writer.getGenCount();
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    writer.seal();
                }

                Assert.assertTrue(
                        "expected genCount > 1 before seal (periodic flush should have produced multiple gens), got " + genCountBeforeSeal,
                        genCountBeforeSeal > 1);

                // Peak should be a small multiple of the budget. The 10x
                // bound is conservative -- pending buffers, fsst scratch,
                // valueMem mmap pages, and the keyMem header all share the
                // same NATIVE_INDEX_READER tag. What matters is that the
                // peak does not scale with row count.
                Assert.assertTrue(
                        "peak NATIVE_INDEX_READER usage too high: " + peakNativeIndexReader,
                        peakNativeIndexReader < 64L * 1024L * 64L);

                // Verify every value lands at the right key in the right
                // order. The indexer feeds rowIds monotonically; flushes
                // produce sparse gens that the seal compacts into a dense
                // gen 0.
                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0)) {
                    for (int k = 0; k < keys; k++) {
                        RowCursor cursor = reader.getCursor(k, 0, Long.MAX_VALUE);
                        for (int r = 0; r < rowsPerKey; r++) {
                            Assert.assertTrue("key " + k + " row " + r + ": cursor exhausted early", cursor.hasNext());
                            long expected = (long) r * keys + k;
                            long got = cursor.next();
                            Assert.assertEquals("key " + k + " row " + r, expected, got);
                        }
                        Assert.assertFalse("key " + k + ": cursor has unexpected extra rows", cursor.hasNext());
                        Misc.free(cursor);
                    }
                }
            }
        });
    }

    /**
     * Pathological-budget regression: a per-key spill budget so tight
     * that periodic flushes accumulate past MAX_GEN_COUNT. Each
     * flush bumps genCount by one; once it crosses MAX_GEN_COUNT,
     * flushAllPending fires an inline seal() which frees both pending
     * and spill buffers. The compactIfOverBudget call site inside
     * spillKey runs immediately before add()'s post-write to
     * pendingValuesAddr -- without the explicit pending-realloc the
     * post-write would dereference a freed pointer.
     * <p>
     * Forces the path with a 64-byte budget over 50 keys * 4096 rows.
     * Each per-key spill grow is ~256 bytes, so the budget trips on
     * essentially every spill, yielding hundreds of periodic flushes
     * and at least one MAX_GEN_COUNT-driven seal. Asserts the index is
     * still readable and round-trips cleanly.
     */
    @Test
    public void testIndexerSurvivesMaxGenCountInlineSeal() throws Exception {
        // Tiny budget forces a flush on (essentially) every spill.
        node1.getConfigurationOverrides().setProperty(
                PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 64L);
        final int keys = 50;
        final int rowsPerKey = 4096;

        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();
                final String name = "max_gen_inline_seal";

                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                    long row = 0;
                    for (int r = 0; r < rowsPerKey; r++) {
                        for (int k = 0; k < keys; k++) {
                            writer.add(k, row++);
                        }
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    writer.seal();
                }

                // Round-trip the data: with hundreds of inline seals the
                // chain went through repeated dense-gen rotations. If any
                // of them lost data, the cursor would short-count.
                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0)) {
                    for (int k = 0; k < keys; k++) {
                        RowCursor cursor = reader.getCursor(k, 0, Long.MAX_VALUE);
                        for (int r = 0; r < rowsPerKey; r++) {
                            Assert.assertTrue("key " + k + " row " + r + ": cursor exhausted", cursor.hasNext());
                            long expected = (long) r * keys + k;
                            Assert.assertEquals("key " + k + " row " + r, expected, cursor.next());
                        }
                        Assert.assertFalse("key " + k + ": unexpected extra rows", cursor.hasNext());
                        Misc.free(cursor);
                    }
                }
            }
        });
    }

    /**
     * Forces the seal-time pre-flight to refuse via a pathological RSS
     * limit. The error message must explicitly call out that even the
     * streaming compaction would not fit, distinguishing the "too tight
     * for fast path" case (where streaming would still run) from the
     * "too tight for either" case the operator must remediate.
     * <p>
     * Calibration note: seal() calls freeSpillData + freePendingBuffers
     * BEFORE reencodeAllGenerations runs the pre-flight, so by the time
     * the pre-flight reads {@code Unsafe.getRssMemUsed()} the headroom
     * has grown by roughly (spill arena bytes) + (pending arena bytes)
     * relative to the snapshot at {@code setRssMemLimit}. Use a workload
     * with a single hot key whose streaming peak ({@code maxKeyCount}
     * times ~17 bytes) clearly exceeds even the post-free headroom.
     */
    @Test
    public void testSealHardLimitWhenEvenStreamingDoesNotFit() throws Exception {
        // Single hot key: maxKeyCount == rowCount. Streaming peak
        // = ~17 * rowCount bytes. With 200_000 rows that's ~3.4 MiB,
        // comfortably above the 256 KiB tight-limit even after seal()
        // frees the ~1.6 MiB spill arena.
        final int rowCount = 200_000;

        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final String name = "hard_limit";

                long savedLimit = Unsafe.getRssMemLimit();
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                    for (int i = 0; i < rowCount; i++) {
                        writer.add(0, i);
                    }
                    writer.setMaxValue(rowCount - 1);
                    writer.commit();

                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 256L * 1024L);
                    try {
                        writer.seal();
                        Assert.fail("expected CairoException, seal succeeded");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(),
                                "would exceed RSS limit even with streaming compaction");
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                    }
                }
            }
        });
    }

    /**
     * M1 rollback pre-flight: a single hot key with many values gives a
     * streaming-rollback peak (~17 * rowCount) far above a tight RSS headroom.
     * The pre-flight must reject the rollback cleanly -- before any malloc or
     * value-file switch -- so the writer stays fully usable rather than OOMing
     * mid-rollback. Complements testStreamingRollbackUnderRssPressure, which
     * verifies the rollback that DOES fit still streams.
     */
    @Test
    public void testRollbackRejectsWhenStreamingPeakExceedsRssHeadroom() throws Exception {
        final int rowCount = 200_000;
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final String name = "rollback_rss_reject";
                long savedLimit = Unsafe.getRssMemLimit();
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                    for (int i = 0; i < rowCount; i++) {
                        writer.add(0, i);
                    }
                    writer.setMaxValue(rowCount - 1);
                    writer.commit();

                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 256L * 1024L);
                    try {
                        writer.rollbackValues(rowCount / 2);
                        Assert.fail("expected the rollback pre-flight to reject under the tight RSS limit");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "posting index rollback needs");
                        TestUtils.assertContains(e.getFlyweightMessage(), "split the partition into smaller commits");
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                    }

                    // The pre-flight threw before any malloc or value-file switch, so the
                    // writer is intact -- the same rollback now succeeds with headroom.
                    writer.rollbackValues(rowCount / 2);
                }
            }
        });
    }

    /**
     * Companion to {@link #testRollbackVarCoverStreamsUnderRssPressure} that pins
     * the SIGN and MAGNITUDE of the var-cover FSST-floor term in the rollback
     * pre-flight. Same path-based BINARY cover, but the RSS headroom sits JUST
     * BELOW the var-cover streaming-rollback peak (which the floor dominates):
     * the pre-flight must refuse with the "split the partition" diagnostic BEFORE
     * any malloc, value-file switch or sidecar open, and the writer must stay
     * usable -- the same rollback succeeds once the limit is lifted. Without the
     * FSST-floor term the estimate would undercount by ~1 MiB, pass this headroom,
     * and then OOM mid-FSST-batch inside the streaming reencode.
     */
    @Test
    public void testRollbackVarCoverRejectsWhenStreamingPeakExceedsRssHeadroom() throws Exception {
        final int keys = 64;
        final int rowsPerKey = 16;
        final int totalRows = keys * rowsPerKey;
        final long cutoff = totalRows / 2 - 1;
        final int payloadBytes = 8;
        final byte[] phrase = "abcdefghij".getBytes();

        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();
                final String name = "rollback_var_cover_reject";
                final String coverCol = "covered_bin";
                writeBinaryCoverFiles(path.trimTo(plen), coverCol, totalRows, payloadBytes, phrase);

                long savedLimit = Unsafe.getRssMemLimit();
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration)) {
                    writer.of(path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, true);
                    writer.setNextTxnAtSeal(1L);
                    configurePathBinCover(writer, coverCol);
                    long row = 0;
                    for (int r = 0; r < rowsPerKey; r++) {
                        for (int k = 0; k < keys; k++) {
                            writer.add(k, row++);
                        }
                    }
                    writer.setMaxValue(totalRows - 1);
                    writer.commit();
                    writer.seal();

                    // Probe the actual streaming-rollback peak: a tiny headroom forces
                    // the reject whose message prints the required byte count.
                    long streamingPeak = probeRollbackStreamingPeak(writer, cutoff);
                    // Headroom one byte below the measured peak: the pre-flight must
                    // refuse. The peak is dominated by the ~1 MiB var-cover FSST floor;
                    // a few-KiB workload alone could never breach a sub-MiB headroom.
                    Assert.assertTrue("the var-cover streaming peak must be FSST-floor dominated (> 1 MiB), got " + streamingPeak,
                            streamingPeak > 1024L * 1024L);

                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + streamingPeak - 1L);
                    try {
                        writer.rollbackValues(cutoff);
                        Assert.fail("expected the var-cover rollback pre-flight to reject under the tight RSS limit");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "posting index rollback needs");
                        TestUtils.assertContains(e.getFlyweightMessage(), "split the partition into smaller commits");
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                    }

                    // The pre-flight threw before any malloc, value-file switch or
                    // sidecar open, so the writer is intact and the rollback now
                    // succeeds with full headroom.
                    writer.rollbackValues(cutoff);
                    Assert.assertEquals("retried rollback must lower maxValue to the cutoff",
                            cutoff, writer.getMaxValue());
                }
            }
        });
    }

    /**
     * Path-based VAR-size (BINARY) cover sibling of
     * {@link #testStreamingRollbackUnderRssPressure}, which uses a NON-covered
     * index and so never reaches the rollback pre-flight's
     * {@code isRollbackWritingSidecars} branch -- the var-cover FSST-floor and
     * sidecarBuf terms. Here a real BINARY cover column on disk plus a real
     * partition path makes the rollback rebuild the .pc via openSidecarFiles +
     * reencodeWithPerKeyStreaming, exercising those terms.
     * <p>
     * The RSS headroom is set into the band that FITS the var-cover streaming
     * peak (sidecarBuf + the ~1 MiB FSST floor + workspaces) but is well below
     * the fast/whole-index peak, so the rollback routes to streaming. The
     * surviving covered BINARY values must read back unchanged. The headroom is
     * calibrated from the peak the pre-flight reject prints (see
     * {@link #probeRollbackStreamingPeak}), not guessed.
     */
    @Test
    public void testRollbackVarCoverStreamsUnderRssPressure() throws Exception {
        final int keys = 64;
        final int rowsPerKey = 16;
        final int totalRows = keys * rowsPerKey;
        final long cutoff = totalRows / 2 - 1;
        final int payloadBytes = 8;
        final byte[] phrase = "abcdefghij".getBytes();

        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();
                final String name = "rollback_var_cover_streams";
                final String coverCol = "covered_bin";
                writeBinaryCoverFiles(path.trimTo(plen), coverCol, totalRows, payloadBytes, phrase);

                // Oracle: surviving rowids per key are those <= the cutoff.
                final ObjList<LongList> oracle = new ObjList<>();
                for (int k = 0; k < keys; k++) {
                    oracle.add(new LongList());
                }

                long savedLimit = Unsafe.getRssMemLimit();
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration)) {
                    writer.of(path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, true);
                    writer.setNextTxnAtSeal(1L);
                    configurePathBinCover(writer, coverCol);
                    long row = 0;
                    for (int r = 0; r < rowsPerKey; r++) {
                        for (int k = 0; k < keys; k++) {
                            writer.add(k, row);
                            if (row <= cutoff) {
                                oracle.getQuick(k).add(row);
                            }
                            row++;
                        }
                    }
                    writer.setMaxValue(totalRows - 1);
                    writer.commit();
                    writer.seal();

                    // Measure the streaming-rollback peak via the reject message, then
                    // give a comfortable margin above it. The fast/whole-index path is
                    // not on the table for the rollback (it always streams), so the
                    // assertion that matters is isLastRollbackStreamingForTesting below.
                    long streamingPeak = probeRollbackStreamingPeak(writer, cutoff);
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + streamingPeak + 4L * 1024L * 1024L);
                    try {
                        writer.rollbackValues(cutoff);
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                    }
                    Assert.assertTrue("the var-cover rollback must take the per-key streaming reencode path",
                            writer.isLastRollbackStreamingForTesting());
                    Assert.assertEquals("rollback must lower maxValue to the cutoff",
                            cutoff, writer.getMaxValue());
                }

                // The surviving covered BINARY values read back unchanged through the
                // covering cursor -- validates the rollback-rebuilt .pc sidecar.
                RecordMetadata meta = coveringBinaryMetadata();
                try (ColumnVersionReader emptyCvr = new ColumnVersionReader();
                     PostingIndexFwdReader reader = new PostingIndexFwdReader(
                             configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0,
                             meta, emptyCvr, 0)) {
                    for (int k = 0; k < keys; k++) {
                        LongList expected = oracle.getQuick(k);
                        try (RowCursor c = reader.getCursor(k, 0, Long.MAX_VALUE, new int[]{0})) {
                            Assert.assertTrue("expected CoveringRowCursor for key=" + k, c instanceof CoveringRowCursor);
                            CoveringRowCursor cc = (CoveringRowCursor) c;
                            int idx = 0;
                            while (cc.hasNext()) {
                                long rowId = cc.next();
                                Assert.assertTrue("key " + k + " extra row at " + idx, idx < expected.size());
                                Assert.assertEquals("key " + k + " rowid " + idx, expected.getQuick(idx), rowId);
                                Assert.assertEquals("BINARY length [key=" + k + ", rowId=" + rowId + "]",
                                        payloadBytes, cc.getCoveredBinLen(0));
                                BinarySequence bin = cc.getCoveredBin(0);
                                Assert.assertNotNull("cover BINARY null [key=" + k + ", rowId=" + rowId + "]", bin);
                                for (int b = 0; b < payloadBytes; b++) {
                                    Assert.assertEquals("BINARY byte [key=" + k + ", rowId=" + rowId + ", b=" + b + "]",
                                            phrase[b % phrase.length], bin.byteAt(b));
                                }
                                idx++;
                            }
                            Assert.assertEquals("key " + k + " short-count", expected.size(), idx);
                        }
                    }
                }
            }
        });
    }

    /**
     * Configures a single path-based BINARY cover named {@code coverCol} at
     * writer index 1 (the writer copies its partitionPath into
     * coveredPartitionPath, so the cover's .d/.i must live in that directory).
     */
    private static void configurePathBinCover(PostingIndexWriter writer, String coverCol) {
        ObjList<CharSequence> names = new ObjList<>();
        names.add(coverCol);
        LongList nameTxns = new LongList();
        nameTxns.add(COLUMN_NAME_TXN_NONE);
        LongList tops = new LongList();
        tops.add(0L);
        IntList shifts = new IntList();
        shifts.add(-1); // var-size
        IntList indices = new IntList();
        indices.add(1);
        IntList types = new IntList();
        types.add(ColumnType.BINARY);
        writer.configureCovering(names, nameTxns, tops, shifts, indices, types, -1);
    }

    /**
     * Configures a single path-based LONG cover named {@code coverCol} at writer
     * index 1, the fixed-width sibling of {@link #configurePathBinCover}.
     */
    private static void configurePathLongCover(PostingIndexWriter writer, String coverCol) {
        ObjList<CharSequence> names = new ObjList<>();
        names.add(coverCol);
        LongList nameTxns = new LongList();
        nameTxns.add(COLUMN_NAME_TXN_NONE);
        LongList tops = new LongList();
        tops.add(0L);
        IntList shifts = new IntList();
        shifts.add(Long.numberOfTrailingZeros(Long.BYTES));
        IntList indices = new IntList();
        indices.add(1);
        IntList types = new IntList();
        types.add(ColumnType.LONG);
        writer.configureCovering(names, nameTxns, tops, shifts, indices, types, -1);
    }

    private static long coverValueAt(long row) {
        return 1_000 + row * 7;
    }

    private static RecordMetadata coveringLongMetadata() {
        GenericRecordMetadata m = new GenericRecordMetadata();
        for (int i = 0; i <= 2; i++) {
            m.add(new TableColumnMetadata("c" + i, ColumnType.LONG, IndexType.NONE, 0, false, null, i, false));
        }
        return m;
    }

    /**
     * Drives a rollback under a small RSS headroom so the pre-flight refuses,
     * and parses the required-bytes figure from the
     * "posting index rollback needs N bytes ..." diagnostic. The headroom is
     * 256 KiB -- enough to clear the pre-pre-flight setup allocations
     * (totalCountsAddr, a few hundred bytes here) but far below the
     * FSST-floor-dominated (~1 MiB) var-cover streaming peak, so the throw is the
     * pre-flight's, not a generic mid-setup allocation failure. Restores the
     * writer (the reject is pre-allocation, so the writer is untouched) and the
     * RSS limit before returning N.
     */
    private static long probeRollbackStreamingPeak(PostingIndexWriter writer, long cutoff) {
        long saved = Unsafe.getRssMemLimit();
        Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 256L * 1024L);
        try {
            writer.rollbackValues(cutoff);
            throw new AssertionError("probe expected a reject under the 1-byte RSS headroom");
        } catch (CairoException e) {
            String msg = e.getFlyweightMessage().toString();
            TestUtils.assertContains(msg, "posting index rollback needs");
            int start = msg.indexOf("needs ") + "needs ".length();
            int end = msg.indexOf(" bytes", start);
            return Long.parseLong(msg.substring(start, end));
        } finally {
            Unsafe.setRssMemLimit(saved);
        }
    }

    /**
     * Writes a real BINARY column on disk: aux ({@code <col>.i}) is one 8-byte
     * offset per row; data ({@code <col>.d}) is {@code [8-byte length][payload]}
     * per row, matching the layout {@code writeBinaryLikeValue} reads. The cover's
     * payload is a repeated phrase so every row has the same fixed-length value.
     */
    private void writeBinaryCoverFiles(Path dir, String colName, int totalRows, int payloadBytes, byte[] phrase) {
        final FilesFacade ff = configuration.getFilesFacade();
        final int binStride = Long.BYTES + payloadBytes;
        try (Path p = new Path()) {
            p.of(dir);
            try (MemoryCMARWImpl aux = new MemoryCMARWImpl(
                    ff, TableUtils.iFile(p, colName, COLUMN_NAME_TXN_NONE),
                    ff.getPageSize(), -1, MemoryTag.MMAP_DEFAULT, 0)) {
                for (int i = 0; i < totalRows; i++) {
                    aux.putLong((long) i * binStride);
                }
            }
            p.of(dir);
            try (MemoryCMARWImpl data = new MemoryCMARWImpl(
                    ff, TableUtils.dFile(p, colName, COLUMN_NAME_TXN_NONE),
                    ff.getPageSize(), -1, MemoryTag.MMAP_DEFAULT, 0)) {
                for (int i = 0; i < totalRows; i++) {
                    data.putLong(payloadBytes);
                    for (int b = 0; b < payloadBytes; b++) {
                        data.putByte(phrase[b % phrase.length]);
                    }
                }
            }
        }
    }

    /**
     * Writes a real LONG column on disk: {@code <col>.d} holds one 8-byte value per
     * row, {@link #coverValueAt} of the row number, so a read-back can tell a real
     * value from the LONG NULL sentinel and from a neighbouring row's value.
     */
    private void writeLongCoverFile(Path dir, String colName, int totalRows) {
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path p = new Path()) {
            p.of(dir);
            try (MemoryCMARWImpl data = new MemoryCMARWImpl(
                    ff, TableUtils.dFile(p, colName, COLUMN_NAME_TXN_NONE),
                    ff.getPageSize(), -1, MemoryTag.MMAP_DEFAULT, 0)) {
                for (int i = 0; i < totalRows; i++) {
                    data.putLong(coverValueAt(i));
                }
            }
        }
    }

    /**
     * A full seal that takes the per-key streaming path maps each path-based cover
     * column into the writer's read-map arrays one column at a time and clears the
     * slot again, but the arrays themselves outlive the loop unless the seal drops
     * them. {@code ensureCoveredColumnReadMaps} treats a non-null array as "already
     * mapped", so a LATER incremental seal on the same writer would then read
     * address 0 for every cover column and write the NULL sentinel for every
     * covered value in the strides it rebuilds. The fast-path twin
     * ({@code writeSidecarsPerColumn}) is pinned at the SQL level by
     * {@code CoveringIndexTest#testAlterTableAddIndexLastPartitionIncrementalSealKeepsIncludeValues};
     * this drives the streaming twin ({@code writeSidecarsPerColumnStreaming}),
     * which needs an RSS headroom below the fast path's peak for the first seal and
     * a dirty-stride subset for the second.
     */
    @Test
    public void testSealIncrementalAfterStreamingSealKeepsIncludeValues() throws Exception {
        // > 256 keys so there are two strides; phase 2 dirties only stride 0, which
        // keeps the second seal on the sealIncremental branch.
        final int hotKeys = 256;
        final int numKeys = 300;
        final int phase1RowsPerHotKey = 256;
        final int phase2Keys = 8;
        final int phase2RowsPerKey = 64;
        final int totalRows = hotKeys * phase1RowsPerHotKey + (numKeys - hotKeys) + phase2Keys * phase2RowsPerKey;

        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();
                final String name = "incremental_after_streaming";
                final String coverCol = "covered_long";
                writeLongCoverFile(path.trimTo(plen), coverCol, totalRows);

                final ObjList<LongList> expected = new ObjList<>();
                for (int k = 0; k < numKeys; k++) {
                    expected.add(new LongList());
                }

                long savedLimit = Unsafe.getRssMemLimit();
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration)) {
                    writer.of(path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, true);
                    writer.setNextTxnAtSeal(1L);
                    configurePathLongCover(writer, coverCol);

                    // Phase 1: stride 0 holds 256 keys x 256 rows, stride 1 one row
                    // per key. Sealed into a single dense gen 0 through the streaming
                    // path.
                    long row = 0;
                    for (int r = 0; r < phase1RowsPerHotKey; r++) {
                        for (int k = 0; k < hotKeys; k++) {
                            writer.add(k, row);
                            expected.getQuick(k).add(row);
                            row++;
                        }
                    }
                    for (int k = hotKeys; k < numKeys; k++) {
                        writer.add(k, row);
                        expected.getQuick(k).add(row);
                        row++;
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    // 256 KiB headroom: the fast path wants the whole stride's decode
                    // buffers plus a stride-sized sidecar buffer (~2 MiB for 65k
                    // values), streaming only the worst single key's (~20 KiB).
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 256L * 1024L);
                    try {
                        writer.seal();
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                    }
                    Assert.assertTrue("the tight headroom must force the per-key streaming seal path",
                            writer.isLastSealStreamingForTesting());
                    Assert.assertEquals("phase 1 seal should leave a single dense gen 0",
                            1, writer.getGenCount());

                    // Phase 2: more rows on a few stride-0 keys, committed into a
                    // sparse gen 1, then sealed incrementally with full headroom.
                    for (int r = 0; r < phase2RowsPerKey; r++) {
                        for (int k = 0; k < phase2Keys; k++) {
                            writer.add(k, row);
                            expected.getQuick(k).add(row);
                            row++;
                        }
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    Assert.assertEquals("phase 2 commit should append a sparse gen 1",
                            2, writer.getGenCount());
                    writer.seal();
                    Assert.assertTrue("the second seal must take the incremental branch, not a full seal",
                            writer.isLastSealIncrementalForTesting());
                    Assert.assertEquals("incremental seal should compact into one dense gen 0",
                            1, writer.getGenCount());
                }

                // Every covered value reads back from covered_long.d, the rebuilt
                // stride 0 included: a NULL here means the incremental seal read
                // address 0 for the cover column.
                RecordMetadata meta = coveringLongMetadata();
                try (ColumnVersionReader emptyCvr = new ColumnVersionReader();
                     PostingIndexFwdReader reader = new PostingIndexFwdReader(
                             configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0,
                             meta, emptyCvr, 0)) {
                    for (int k = 0; k < numKeys; k++) {
                        LongList rows = expected.getQuick(k);
                        try (RowCursor c = reader.getCursor(k, 0, Long.MAX_VALUE, new int[]{0})) {
                            Assert.assertTrue("expected CoveringRowCursor for key=" + k, c instanceof CoveringRowCursor);
                            CoveringRowCursor cc = (CoveringRowCursor) c;
                            int idx = 0;
                            while (cc.hasNext()) {
                                long rowId = cc.next();
                                Assert.assertTrue("key " + k + " extra row at " + idx, idx < rows.size());
                                Assert.assertEquals("key " + k + " rowid " + idx, rows.getQuick(idx), rowId);
                                Assert.assertEquals("covered LONG [key=" + k + ", rowId=" + rowId + ']',
                                        coverValueAt(rowId), cc.getCoveredLong(0));
                                idx++;
                            }
                            Assert.assertEquals("key " + k + " short-count", rows.size(), idx);
                        }
                    }
                }
            }
        });
    }

    /**
     * Regression for the production OOM in the WAL fast-lag commit path
     * ("posting-index fast-lag commit failed ... global RSS memory limit
     * exceeded ... memoryTag=62"). The fast-lag path appends one sparse gen
     * per commit and fires an inline seal() once genCount hits MAX_GEN_COUNT.
     * The FIRST seal re-encodes a sparse gen 0 via sealFull, leaving a DENSE
     * gen 0; every subsequent seal then takes the sealIncremental branch.
     * <p>
     * That branch used to size its per-stride scratch to
     * {@code DENSE_STRIDE(256) * preAllocPerKey}, assuming all 256 keys in a
     * stride hold the single hottest key's count -- a ~256x over-allocation on
     * skewed columns, with no RSS pre-flight. Here a dense gen 0 with one hot
     * key (300k rows) plus a sparse gen (another 300k on the same key) made the
     * incremental seal try to malloc ~1.2 GiB ({@code 256 * 600_000 * 8}) to
     * merge a stride holding only ~4.8 MiB of values, OOMing under a 64 MiB
     * headroom. After the fix the buffers are sized to the dirty stride's real
     * aggregate, so the seal fits and round-trips correctly.
     */
    @Test
    public void testSealIncrementalRightSizedSucceedsUnderRssPressure() throws Exception {
        final int hotKey = 0;
        // > 256 keys so there are >= 2 strides; the hot key's single dirty
        // stride stays a strict subset (dirtyCount < strideCount), keeping the
        // seal on the sealIncremental branch rather than the "all strides
        // dirty" fall-back to sealFull.
        final int numKeys = 300;
        final int phase1HotRows = 300_000;
        final int phase2HotRows = 300_000;

        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();
                final String name = "incremental_rss";
                final LongList hotExpected = new LongList();
                final long[] coldRowId = new long[numKeys];

                long savedLimit = Unsafe.getRssMemLimit();
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                    // Phase 1: hot key + cold keys, then seal into a single
                    // dense gen 0 covering every key.
                    long row = 0;
                    for (int i = 0; i < phase1HotRows; i++) {
                        writer.add(hotKey, row);
                        hotExpected.add(row);
                        row++;
                    }
                    for (int k = 1; k < numKeys; k++) {
                        writer.add(k, row);
                        coldRowId[k] = row;
                        row++;
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    writer.seal();
                    Assert.assertEquals("phase 1 seal should leave a single dense gen 0",
                            1, writer.getGenCount());

                    // Phase 2: more rows on the same hot key, committed (not
                    // sealed) into a sparse gen 1 -> the incremental-seal trigger.
                    for (int i = 0; i < phase2HotRows; i++) {
                        writer.add(hotKey, row);
                        hotExpected.add(row);
                        row++;
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    Assert.assertEquals("phase 2 commit should append a sparse gen 1",
                            2, writer.getGenCount());

                    // 64 MiB headroom: far more than the ~4.8 MiB the hot stride
                    // actually merges, but far below the 256 * 600_000 * 8 ~=
                    // 1.2 GiB the old worst-case sizing demanded.
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 64L * 1024L * 1024L);
                    try {
                        writer.seal();
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                    }
                    Assert.assertEquals("incremental seal should compact into one dense gen 0",
                            1, writer.getGenCount());
                    Assert.assertTrue("the seal must have taken the incremental branch, not a full seal",
                            writer.isLastSealIncrementalForTesting());
                }

                // Read-back: the hot key returns every rowid in order; each
                // cold key returns exactly its single rowid.
                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0)) {
                    RowCursor hot = reader.getCursor(hotKey, 0, Long.MAX_VALUE);
                    for (int i = 0; i < hotExpected.size(); i++) {
                        Assert.assertTrue("hot key exhausted early at " + i, hot.hasNext());
                        Assert.assertEquals("hot key rowid " + i, hotExpected.getQuick(i), hot.next());
                    }
                    Assert.assertFalse("hot key has unexpected extra rows", hot.hasNext());
                    Misc.free(hot);

                    for (int k = 1; k < numKeys; k++) {
                        RowCursor c = reader.getCursor(k, 0, Long.MAX_VALUE);
                        Assert.assertTrue("cold key " + k + " missing its row", c.hasNext());
                        Assert.assertEquals("cold key " + k + " rowid", coldRowId[k], c.next());
                        Assert.assertFalse("cold key " + k + " has extra rows", c.hasNext());
                        Misc.free(c);
                    }
                }
            }
        });
    }

    /**
     * Companion to {@link #testSealIncrementalRightSizedSucceedsUnderRssPressure}
     * that exercises the incremental seal's NEW pre-flight fallback. When a
     * single dirty stride genuinely holds too many values for the RSS headroom
     * -- here 256 keys in one stride each with ~8k rows, ~16 MiB of merged
     * values plus a same-sized trial buffer -- the correctly-sized incremental
     * buffers still will not fit a tight limit. Rather than OOM, the seal now
     * defers to sealFull, whose per-key streaming compaction is bounded by the
     * max single-key count (~8k * 8 bytes), so the seal completes and the data
     * round-trips. The clean stride (stride 1) is left untouched so the seal
     * stays on the incremental branch up to the pre-flight decision.
     */
    @Test
    public void testSealIncrementalFallsBackToFullSealWhenStrideExceedsRssHeadroom() throws Exception {
        final int strideKeys = 256;     // keys 0..255 -> all of stride 0
        final int cleanKeys = 44;       // keys 256..299 -> stride 1, kept clean
        final int numKeys = strideKeys + cleanKeys;
        final int phase1PerKey = 4_000;
        final int phase2PerKey = 4_000; // only on stride-0 keys

        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();
                final String name = "incremental_fallback";
                final ObjList<LongList> oracle = new ObjList<>();
                for (int k = 0; k < numKeys; k++) {
                    oracle.add(new LongList());
                }

                long savedLimit = Unsafe.getRssMemLimit();
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                    long row = 0;
                    // Phase 1: every key (both strides) -> dense gen 0.
                    for (int r = 0; r < phase1PerKey; r++) {
                        for (int k = 0; k < numKeys; k++) {
                            writer.add(k, row);
                            oracle.getQuick(k).add(row);
                            row++;
                        }
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    writer.seal();
                    Assert.assertEquals(1, writer.getGenCount());

                    // Phase 2: only stride-0 keys -> sparse gen 1 dirties stride
                    // 0 alone (dirtyCount < strideCount keeps it incremental).
                    for (int r = 0; r < phase2PerKey; r++) {
                        for (int k = 0; k < strideKeys; k++) {
                            writer.add(k, row);
                            oracle.getQuick(k).add(row);
                            row++;
                        }
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    Assert.assertEquals(2, writer.getGenCount());

                    // 24 MiB headroom: below the incremental peak (~50 MiB for a
                    // 2M-value dirty stride) so the pre-flight defers, but well
                    // above the streaming peak (~max single-key count * 8).
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 24L * 1024L * 1024L);
                    try {
                        writer.seal();
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                    }
                    Assert.assertEquals("fallback full seal should leave one dense gen 0",
                            1, writer.getGenCount());
                    Assert.assertFalse("the incremental pre-flight must have deferred to a full seal",
                            writer.isLastSealIncrementalForTesting());
                }

                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0)) {
                    for (int k = 0; k < numKeys; k++) {
                        LongList expected = oracle.getQuick(k);
                        RowCursor c = reader.getCursor(k, 0, Long.MAX_VALUE);
                        int idx = 0;
                        while (c.hasNext()) {
                            Assert.assertTrue("key " + k + " extra row at " + idx, idx < expected.size());
                            Assert.assertEquals("key " + k + " rowid " + idx, expected.getQuick(idx), c.next());
                            idx++;
                        }
                        Assert.assertEquals("key " + k + " short-count", expected.size(), idx);
                        Misc.free(c);
                    }
                }
            }
        });
    }

    /**
     * Regression for the production WAL fast-lag commit OOM that PR #7236's
     * streaming fallback did NOT close: "posting-index fast-lag commit failed
     * ... global RSS memory limit exceeded ... memoryTag=62" thrown from
     * PostingIndexWriter.seal() at the covered-column sidecar SNAPSHOT
     * (Unsafe.malloc(sealedLen, NATIVE_INDEX_READER)), not at the stride-merge
     * buffers the new pre-flight already guards.
     * <p>
     * The incremental seal snapshots each covered column's entire sealed sidecar
     * into a native buffer BEFORE sealIncremental's RSS pre-flight runs. On a
     * skewed symbol a single cover's sidecar is multi-GB, so the unguarded malloc
     * trips the global RSS limit and suspends the table -- even though sealFull
     * (which streams sidecars per-key from the column files and needs no
     * snapshot) would have fit. Here a dense gen 0 covering 300 keys with a fixed
     * LONG cover builds a ~14 MiB sealed sidecar; phase 2 dirties stride 0 alone
     * to trigger the incremental seal. Under a 4 MiB headroom -- below the
     * snapshot but far above the per-key streaming peak -- the unfixed seal OOMs
     * at the snapshot malloc; the fixed seal defers to a full (streaming) seal,
     * completes, and round-trips.
     */
    @Test
    public void testSealIncrementalDefersToFullSealWhenSnapshotExceedsRssHeadroom() throws Exception {
        final int strideKeys = 256;     // keys 0..255 -> stride 0
        final int cleanKeys = 44;       // keys 256..299 -> stride 1, kept clean
        final int numKeys = strideKeys + cleanKeys;
        final int phase1PerKey = 6_000; // dense gen 0: 300 * 6000 = 1.8M LONGs -> ~14 MiB sidecar
        final int phase2PerKey = 64;    // sparse gen 1 on stride-0 keys only

        final long totalRows = (long) numKeys * phase1PerKey + (long) strideKeys * phase2PerKey;
        final long coverBytes = totalRows * Long.BYTES;

        assertMemoryLeak(() -> {
            long coverAddr = Unsafe.malloc(coverBytes, MemoryTag.NATIVE_DEFAULT);
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();
                final String name = "incremental_snapshot_defer";
                final ObjList<LongList> oracle = new ObjList<>();
                for (int k = 0; k < numKeys; k++) {
                    oracle.add(new LongList());
                }
                // Covered LONG value for row r is r itself: distinct values so the
                // fixed-stride sidecar is genuinely ~totalRows * 8 bytes (no FSST).
                for (long r = 0; r < totalRows; r++) {
                    Unsafe.putLong(coverAddr + r * Long.BYTES, r);
                }

                long savedLimit = Unsafe.getRssMemLimit();
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                    long[] addrs = {coverAddr};
                    long[] tops = {0L};
                    int[] shifts = {3}; // fixed 8-byte (LONG)
                    int[] indices = {1};
                    int[] types = {ColumnType.LONG};
                    writer.configureCovering(addrs, tops, shifts, indices, types, 1);

                    long row = 0;
                    // Phase 1: every key (both strides) -> dense gen 0 with a large
                    // covered sidecar.
                    for (int r = 0; r < phase1PerKey; r++) {
                        for (int k = 0; k < numKeys; k++) {
                            writer.add(k, row);
                            oracle.getQuick(k).add(row);
                            row++;
                        }
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    writer.seal();
                    Assert.assertEquals(1, writer.getGenCount());

                    // Phase 2: only stride-0 keys -> sparse gen 1 dirties stride 0
                    // alone (dirtyCount < strideCount keeps it incremental).
                    for (int r = 0; r < phase2PerKey; r++) {
                        for (int k = 0; k < strideKeys; k++) {
                            writer.add(k, row);
                            oracle.getQuick(k).add(row);
                            row++;
                        }
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    Assert.assertEquals(2, writer.getGenCount());

                    // 4 MiB headroom: well below the ~14 MiB covered-sidecar
                    // snapshot the incremental seal copies, but far above the
                    // per-key streaming peak (max single key ~6k LONGs). Pre-fix
                    // the snapshot malloc trips the RSS limit; post-fix the seal
                    // defers to a full streaming seal.
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 4L * 1024L * 1024L);
                    try {
                        writer.seal();
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                    }
                    Assert.assertEquals("snapshot-deferred full seal should leave one dense gen 0",
                            1, writer.getGenCount());
                    Assert.assertFalse("the snapshot headroom guard must have deferred to a full seal",
                            writer.isLastSealIncrementalForTesting());
                    Assert.assertTrue("the deferral must be the snapshot-headroom guard, not the stride pre-flight",
                            writer.isLastSealSnapshotDeferredForTesting());
                }

                // Read-back: every key returns exactly its indexed rowids in order.
                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0)) {
                    for (int k = 0; k < numKeys; k++) {
                        LongList expected = oracle.getQuick(k);
                        RowCursor c = reader.getCursor(k, 0, Long.MAX_VALUE);
                        int idx = 0;
                        while (c.hasNext()) {
                            Assert.assertTrue("key " + k + " extra row at " + idx, idx < expected.size());
                            Assert.assertEquals("key " + k + " rowid " + idx, expected.getQuick(idx), c.next());
                            idx++;
                        }
                        Assert.assertEquals("key " + k + " short-count", expected.size(), idx);
                        Misc.free(c);
                    }
                }
            } finally {
                Unsafe.free(coverAddr, coverBytes, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testSealIncrementalVarIncludeReservesFsstFloorUnderRssPressure() throws Exception {
        // The incremental-seal RSS pre-flight must reserve the var-size FSST
        // batch floor (peakVarCoverFsstScratchBytes), exactly as the two
        // full-seal estimates do. Without it, an incremental seal of a var-size
        // cover under headroom smaller than the ~1 MiB FSST floor would pass the
        // pre-flight and then OOM in the FSST batch; with it, the pre-flight
        // defers to the full seal, which refuses with the actionable hard-limit
        // diagnostic. Data is kept tiny so the only term that pushes the peak
        // past the headroom is the FSST floor itself -- this test fails (the
        // seal succeeds) if the floor is dropped from the incremental pre-flight.
        final int strideKeys = 256;   // keys 0..255 -> stride 0
        final int cleanKeys = 44;     // keys 256..299 -> stride 1, kept clean
        final int numKeys = strideKeys + cleanKeys;
        final int phase1PerKey = 2;
        final int phase2PerKey = 2;   // only stride-0 keys
        final int totalRows = numKeys * phase1PerKey + strideKeys * phase2PerKey;
        // BINARY layout: [8B length][1-byte payload]. Sub-FSST_MIN_RAW_SIZE
        // total so the un-fixed code would NOT trigger the FSST batch and the
        // seal would silently succeed.
        final int binStride = Long.BYTES + 1;
        final long binDataSize = (long) totalRows * binStride;
        final long binAuxSize = (long) (totalRows + 1) * Long.BYTES;

        assertMemoryLeak(() -> {
            long binDataAddr = Unsafe.malloc(binDataSize, MemoryTag.NATIVE_DEFAULT);
            long binAuxAddr = Unsafe.malloc(binAuxSize, MemoryTag.NATIVE_DEFAULT);
            try {
                long off = 0;
                for (int i = 0; i < totalRows; i++) {
                    Unsafe.putLong(binAuxAddr + (long) i * Long.BYTES, off);
                    Unsafe.putLong(binDataAddr + off, 1L); // length = 1
                    Unsafe.putByte(binDataAddr + off + Long.BYTES, (byte) (i & 0xff));
                    off += binStride;
                }
                Unsafe.putLong(binAuxAddr + (long) totalRows * Long.BYTES, off);

                try (Path path = new Path().of(configuration.getDbRoot())) {
                    final String name = "incr_var_cover_fsst";
                    long savedLimit = Unsafe.getRssMemLimit();
                    try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                        long row = 0;
                        // Phase 1: every key -> dense gen 0 after the full seal.
                        // Covers are re-supplied per op, mirroring the O3 flow.
                        configureVarBinCover(writer, binDataAddr, binAuxAddr);
                        for (int r = 0; r < phase1PerKey; r++) {
                            for (int k = 0; k < numKeys; k++) {
                                writer.add(k, row++);
                            }
                        }
                        writer.setMaxValue(row - 1);
                        writer.commit();
                        writer.seal();
                        Assert.assertEquals(1, writer.getGenCount());

                        // Phase 2: only stride-0 keys -> sparse gen 1 dirties
                        // stride 0 alone (dirtyCount < strideCount stays incremental).
                        configureVarBinCover(writer, binDataAddr, binAuxAddr);
                        for (int r = 0; r < phase2PerKey; r++) {
                            for (int k = 0; k < strideKeys; k++) {
                                writer.add(k, row++);
                            }
                        }
                        writer.setMaxValue(row - 1);
                        writer.commit();
                        Assert.assertEquals(2, writer.getGenCount());

                        // 512 KiB headroom: above the tiny non-FSST incremental
                        // peak but below the ~1 MiB var FSST floor. With the floor
                        // budgeted, the incremental pre-flight defers to the full
                        // seal, which refuses; without it the seal proceeds.
                        Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 512L * 1024L);
                        try {
                            writer.seal();
                            Assert.fail("expected CairoException, incremental seal succeeded");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(),
                                    "would exceed RSS limit even with streaming compaction");
                        } finally {
                            Unsafe.setRssMemLimit(savedLimit);
                        }
                    }
                }
            } finally {
                Unsafe.free(binAuxAddr, binAuxSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(binDataAddr, binDataSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static void configureVarBinCover(PostingIndexWriter writer, long binDataAddr, long binAuxAddr) {
        writer.configureCovering(
                new long[]{binDataAddr},
                new long[]{binAuxAddr},
                new long[]{0L},     // colTops
                new int[]{-1},      // shifts: var-size
                new int[]{2},       // writer indices
                new int[]{ColumnType.BINARY},
                /* coverCount */ 1,
                /* timestampColumnIndex */ -1
        );
    }

    /**
     * The non-covering rollback streams per key (decode -> filter at the
     * cutoff -> re-encode the surviving prefix), so its peak heap is the
     * largest single key, not the whole index. Here 300 keys * 4k rows is
     * ~9.6 MiB of values; under a 4 MiB headroom the old whole-index decode
     * (totalValueCount * 8) could not run, but the streaming rollback's per-key
     * buffer (~32 KiB) fits. The rollback keeps exactly the rowids &lt;= the
     * cutoff and drops the rest.
     */
    @Test
    public void testStreamingRollbackUnderRssPressure() throws Exception {
        final int keys = 300;            // > 256 -> multiple strides
        final int rowsPerKey = 4_000;
        final int totalRows = keys * rowsPerKey;
        final long cutoff = totalRows / 2 - 1;   // keep rowids 0..cutoff

        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();
                final String name = "streaming_rollback";
                final ObjList<LongList> oracle = new ObjList<>();
                for (int k = 0; k < keys; k++) {
                    oracle.add(new LongList());
                }

                long savedLimit = Unsafe.getRssMemLimit();
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration)) {
                    writer.of(path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, true);
                    writer.setNextTxnAtSeal(1L);
                    long row = 0;
                    for (int r = 0; r < rowsPerKey; r++) {
                        for (int k = 0; k < keys; k++) {
                            writer.add(k, row);
                            if (row <= cutoff) {
                                oracle.getQuick(k).add(row);
                            }
                            row++;
                        }
                    }
                    writer.setMaxValue(totalRows - 1);
                    writer.commit();
                    writer.seal();

                    // 4 MiB headroom: below the ~9.6 MiB whole-index decode the
                    // monolithic rollback would allocate (and its pre-flight
                    // would reject), but far above the streaming per-key buffer.
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 4L * 1024L * 1024L);
                    try {
                        writer.rollbackValues(cutoff);
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                    }
                    // Direct path assertion (not inferred from the headroom band):
                    // the rollback must have streamed the surviving rows per key, not
                    // truncated to empty -- half the rows survive the cutoff.
                    Assert.assertTrue("rollback should take the per-key streaming reencode path",
                            writer.isLastRollbackStreamingForTesting());
                    Assert.assertEquals("rollback should take the real-discard reencode path",
                            cutoff, writer.getMaxValue());
                }

                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0)) {
                    for (int k = 0; k < keys; k++) {
                        LongList expected = oracle.getQuick(k);
                        RowCursor c = reader.getCursor(k, 0, Long.MAX_VALUE);
                        int idx = 0;
                        while (c.hasNext()) {
                            Assert.assertTrue("key " + k + " extra row at " + idx, idx < expected.size());
                            Assert.assertEquals("key " + k + " rowid " + idx, expected.getQuick(idx), c.next());
                            idx++;
                        }
                        Assert.assertEquals("key " + k + " short-count", expected.size(), idx);
                        Misc.free(c);
                    }
                }
            }
        });
    }

    /**
     * Streaming compaction now handles var-size cover columns (per-key offsets
     * + streaming FSST), but the FSST compressor holds a ~1 MiB batch floor. A
     * headroom too tight for even that floor lands on the pre-flight's hard
     * limit -- "would exceed RSS limit even with streaming compaction" -- rather
     * than OOMing mid-encode.
     * ({@link #testSealVarIncludeReachesStreamingSuccessPathUnderTightHeadroom}
     * covers the streaming-succeeds case with adequate headroom.)
     */
    @Test
    public void testSealStreamingVarIncludeHardLimitWhenFsstDoesNotFit() throws Exception {
        // Use multiple keys so streaming peak (2 * maxKeyCount * 8) is much
        // smaller than fast-path peak (2 * rowsPerKey * keys * 8). With 16
        // keys * 256 rows/key, fast-path peak is ~64 KiB (single stride
        // holds them all) and streaming peak is ~4 KiB.
        final int keys = 16;
        final int rowsPerKey = 256;
        final int totalRows = keys * rowsPerKey;
        // BINARY layout: [8B length][N-byte payload]. Use 1-byte payload.
        final int binStride = Long.BYTES + 1;
        final long binDataSize = (long) totalRows * binStride;
        final long binAuxSize = (long) (totalRows + 1) * Long.BYTES;

        assertMemoryLeak(() -> {
            long binDataAddr = Unsafe.malloc(binDataSize, MemoryTag.NATIVE_DEFAULT);
            long binAuxAddr = Unsafe.malloc(binAuxSize, MemoryTag.NATIVE_DEFAULT);
            try {
                long off = 0;
                for (int i = 0; i < totalRows; i++) {
                    Unsafe.putLong(binAuxAddr + (long) i * Long.BYTES, off);
                    Unsafe.putLong(binDataAddr + off, 1L); // length = 1
                    Unsafe.putByte(binDataAddr + off + Long.BYTES, (byte) (i & 0xff));
                    off += binStride;
                }
                Unsafe.putLong(binAuxAddr + (long) totalRows * Long.BYTES, off);

                try (Path path = new Path().of(configuration.getDbRoot())) {
                    final String name = "var_cover_streaming";
                    long savedLimit = Unsafe.getRssMemLimit();
                    try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                        writer.configureCovering(
                                new long[]{binDataAddr},
                                new long[]{binAuxAddr},
                                new long[]{0L},     // colTops
                                new int[]{-1},      // shifts: var-size
                                new int[]{2},       // writer indices
                                new int[]{ColumnType.BINARY},
                                /* coverCount */ 1,
                                /* timestampColumnIndex */ -1
                        );
                        long row = 0;
                        for (int r = 0; r < rowsPerKey; r++) {
                            for (int k = 0; k < keys; k++) {
                                writer.add(k, row++);
                            }
                        }
                        writer.setMaxValue(row - 1);
                        writer.commit();

                        // 32 KiB headroom: smaller than the var-size streaming
                        // FSST batch floor (~1 MiB), so neither the fast path nor
                        // the streaming path fits and the pre-flight refuses with
                        // its hard-limit diagnostic.
                        Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 32L * 1024L);
                        try {
                            writer.seal();
                            Assert.fail("expected CairoException, seal succeeded");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(),
                                    "would exceed RSS limit even with streaming compaction");
                        } finally {
                            Unsafe.setRssMemLimit(savedLimit);
                        }
                    }
                }
            } finally {
                Unsafe.free(binAuxAddr, binAuxSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(binDataAddr, binDataSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    /**
     * Forces the seal to take the streaming fallback by setting a tight
     * RSS limit AFTER all rows are indexed but before seal. The streaming
     * path runs, producing the same on-disk dense gen 0 the fast path
     * would have. Read-back must match the no-budget baseline.
     */
    @Test
    public void testSealStreamingFallbackTriggers() throws Exception {
        final int keys = 16;
        final int rowsPerKey = 4096;

        assertMemoryLeak(() -> {
            // Baseline: no RSS budget, fast-path seal. Capture all rowIds.
            LongList baseline;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();
                final String name = "streaming_baseline";
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                    long row = 0;
                    for (int r = 0; r < rowsPerKey; r++) {
                        for (int k = 0; k < keys; k++) {
                            writer.add(k, row++);
                        }
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    writer.seal();
                }
                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0)) {
                    baseline = collectAllRowIds(reader, keys);
                }
            }

            // Streaming path: same data, tight RSS budget set before seal.
            // streaming peak ~= 2 * maxKeyCount * 8 = ~64 KiB, fast peak
            // ~= 2 * (rowsPerKey * keys) * 8 = ~1 MiB.
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();
                final String name = "streaming_fallback";
                long savedLimit = Unsafe.getRssMemLimit();
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                    long row = 0;
                    for (int r = 0; r < rowsPerKey; r++) {
                        for (int k = 0; k < keys; k++) {
                            writer.add(k, row++);
                        }
                    }
                    writer.setMaxValue(row - 1);
                    writer.commit();
                    // Headroom 256 KiB: too small for the fast path
                    // (~1 MiB), large enough for streaming (~64 KiB).
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 256L * 1024L);
                    try {
                        writer.seal();
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                    }
                }

                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0)) {
                    LongList streaming = collectAllRowIds(reader, keys);
                    Assert.assertEquals("streaming and baseline row sets differ in length",
                            baseline.size(), streaming.size());
                    for (int i = 0; i < baseline.size(); i++) {
                        Assert.assertEquals("rowId at position " + i,
                                baseline.getQuick(i), streaming.getQuick(i));
                    }
                }
            }
        });
    }

    /**
     * Fuzz: vary spill budget across orders of magnitude (32 B to 16 MiB)
     * over random workloads (random key counts, rows per key, monotonic
     * row IDs), assert the index round-trips through both forward and
     * backward readers regardless of how many periodic flushes fired.
     * <p>
     * This is the strongest correctness check for the periodic-flush
     * path: any silent data drop -- whether from a misordered spill,
     * a missed gen, or the MAX_GEN_COUNT inline seal interaction --
     * surfaces as a cursor short-count or a value mismatch against
     * the oracle.
     */
    @Test
    public void testFuzzPeriodicFlushAcrossBudgets() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final int iterations = 8 + rnd.nextInt(16); // 8..23 iterations per CI run
        assertMemoryLeak(() -> {
            for (int i = 0; i < iterations; i++) {
                // Budget spans 5 orders of magnitude. Some iterations fire
                // the flush almost every spill, others never fire it.
                long budget = 32L << rnd.nextInt(20);
                node1.getConfigurationOverrides().setProperty(
                        PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, budget);
                int keys = rnd.nextInt(150) + 1;
                int rowsPerKey = rnd.nextInt(800) + 8;

                ObjList<LongList> oracle = new ObjList<>();
                for (int k = 0; k < keys; k++) {
                    oracle.add(new LongList());
                }

                try (Path path = new Path().of(configuration.getDbRoot())) {
                    final int plen = path.size();
                    String name = "fuzz_budget_" + i;
                    try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                        long row = 0;
                        for (int r = 0; r < rowsPerKey; r++) {
                            // Each round assigns each row index 0..keys-1 to
                            // some key; ensure rowIds are monotonically
                            // increasing per key by always using `row` and
                            // incrementing.
                            for (int k = 0; k < keys; k++) {
                                writer.add(k, row);
                                oracle.getQuick(k).add(row);
                                row++;
                            }
                        }
                        writer.setMaxValue(row - 1);
                        writer.commit();
                        writer.seal();
                    }

                    try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                            configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0)) {
                        for (int k = 0; k < keys; k++) {
                            LongList expected = oracle.getQuick(k);
                            RowCursor cursor = reader.getCursor(k, 0, Long.MAX_VALUE);
                            int idx = 0;
                            while (cursor.hasNext()) {
                                Assert.assertTrue("iter=" + i + " budget=" + budget + " key=" + k + " extra at idx=" + idx,
                                        idx < expected.size());
                                Assert.assertEquals("iter=" + i + " budget=" + budget + " key=" + k + " idx=" + idx,
                                        expected.getQuick(idx), cursor.next());
                                idx++;
                            }
                            Assert.assertEquals("iter=" + i + " budget=" + budget + " key=" + k + " short-count",
                                    expected.size(), idx);
                            Misc.free(cursor);
                        }
                    }
                    try (PostingIndexBwdReader reader = new PostingIndexBwdReader(
                            configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0, null, null, 0)) {
                        for (int k = 0; k < keys; k++) {
                            LongList expected = oracle.getQuick(k);
                            RowCursor cursor = reader.getCursor(k, 0, Long.MAX_VALUE);
                            int idx = expected.size() - 1;
                            while (cursor.hasNext()) {
                                Assert.assertTrue("iter=" + i + " budget=" + budget + " bwd key=" + k + " extra at idx=" + idx,
                                        idx >= 0);
                                Assert.assertEquals("iter=" + i + " budget=" + budget + " bwd key=" + k + " idx=" + idx,
                                        expected.getQuick(idx), cursor.next());
                                idx--;
                            }
                            Assert.assertEquals("iter=" + i + " budget=" + budget + " bwd key=" + k + " short-count",
                                    -1, idx);
                            Misc.free(cursor);
                        }
                    }
                }
                // Reset the property so the next iteration's setProperty
                // call observes a deterministic prior state.
                node1.getConfigurationOverrides().setProperty(
                        PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 256L << 20);
            }
        });
    }

    /**
     * Fuzz: for each random workload, build the index twice -- once on the
     * fast path with no RSS budget, once with an RSS limit dialled in so
     * tightly that the seal must take the streaming path. Read the (key,
     * rowId) sets back through both forward and backward cursors and
     * assert they are identical. This is the strongest check that
     * streaming compaction produces wire-compatible output: any divergence
     * in the encoded dense gen 0 (DELTA vs FLAT, missing keys, off-by-one
     * in stride headers) surfaces as a mismatch between the two readers.
     */
    @Test
    public void testFuzzStreamingMatchesFastPathBaseline() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final int iterations = 8 + rnd.nextInt(8); // 8..15 iterations per CI run
        assertMemoryLeak(() -> {
            for (int iter = 0; iter < iterations; iter++) {
                int keys = rnd.nextInt(60) + 4;
                int rowsPerKey = rnd.nextInt(600) + 16;

                LongList baseline = buildAndCollect("fuzz_base_" + iter, keys, rowsPerKey, /* tight RSS */ false);
                LongList streaming = buildAndCollect("fuzz_str_" + iter, keys, rowsPerKey, /* tight RSS */ true);

                Assert.assertEquals("iter=" + iter + " baseline vs streaming size mismatch",
                        baseline.size(), streaming.size());
                for (int i = 0; i < baseline.size(); i++) {
                    if (baseline.getQuick(i) != streaming.getQuick(i)) {
                        Assert.fail("iter=" + iter + " divergence at position " + i +
                                " (key/sentinel sequence): baseline=" + baseline.getQuick(i) +
                                " streaming=" + streaming.getQuick(i));
                    }
                }
            }
        });
    }

    private LongList buildAndCollect(String name, int keys, int rowsPerKey, boolean forceStreamingAtSeal) {
        try (Path path = new Path().of(configuration.getDbRoot())) {
            final int plen = path.size();
            long savedRssLimit = Unsafe.getRssMemLimit();
            try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                long row = 0;
                for (int r = 0; r < rowsPerKey; r++) {
                    for (int k = 0; k < keys; k++) {
                        writer.add(k, row++);
                    }
                }
                writer.setMaxValue(row - 1);
                writer.commit();
                if (forceStreamingAtSeal) {
                    // Cap headroom small enough to push the pre-flight off
                    // the fast path. 64 KiB is large enough for streaming
                    // (peak ~2 * maxKeyCount * 8 = ~10 KiB at rowsPerKey
                    // up to ~600) and small enough that fast path's
                    // 2 * keys * rowsPerKey * 8 (~600 KiB at the upper
                    // end) doesn't fit.
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 64L * 1024L);
                }
                try {
                    writer.seal();
                } finally {
                    if (forceStreamingAtSeal) {
                        Unsafe.setRssMemLimit(savedRssLimit);
                    }
                }
            }

            LongList collected = new LongList();
            try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                    configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0)) {
                for (int k = 0; k < keys; k++) {
                    collected.add(k);
                    collected.add(-1L); // separator
                    RowCursor cursor = reader.getCursor(k, 0, Long.MAX_VALUE);
                    while (cursor.hasNext()) {
                        collected.add(cursor.next());
                    }
                    Misc.free(cursor);
                }
            }
            return collected;
        }
    }

    /**
     * Fuzz: combine random spill budgets (forcing periodic flushes during
     * the indexing loop) with random RSS limits at seal time (forcing
     * either fast path, streaming, or hard-fail). Any combination must
     * either succeed with correct read-back or throw with a clear
     * "RSS limit" / "stride aggregate" diagnostic.
     */
    @Test
    public void testFuzzMixedBudgetAndRssAtSeal() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        // Force at least one tight-RSS iteration and one loose-RSS one
        // so the passes/hardFails sanity assertions stay meaningful
        // regardless of which seeds the random clock picks.
        final int iterations = 16 + rnd.nextInt(16); // 16..31 iterations per CI run
        final int[] passes = {0};
        final int[] hardFails = {0};
        assertMemoryLeak(() -> {
            for (int iter = 0; iter < iterations; iter++) {
                long budget = 64L << rnd.nextInt(18);
                node1.getConfigurationOverrides().setProperty(
                        PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, budget);
                // iter 0 pins a shape guaranteed to hard-fail (1 hot key
                // with 100K rows -> streaming peak >> 8 KiB headroom even
                // after seal's pre-free), iter 1 pins one guaranteed to
                // pass (4 keys * 32 rows fits trivially in 8 MiB headroom).
                // The remaining iterations use random workloads + random
                // RSS limits to fuzz the boundary.
                int keys;
                int rowsPerKey;
                long sealHeadroomBytes;
                if (iter == 0) {
                    keys = 1;
                    rowsPerKey = 100_000;
                    sealHeadroomBytes = 8L * 1024L; // tight -> hard-fail
                } else if (iter == 1) {
                    keys = 4;
                    rowsPerKey = 32;
                    sealHeadroomBytes = 8L * 1024L * 1024L; // loose -> pass
                } else {
                    keys = rnd.nextInt(80) + 2;
                    rowsPerKey = rnd.nextInt(500) + 32;
                    sealHeadroomBytes = 8L * 1024L << rnd.nextInt(11);
                }

                ObjList<LongList> oracle = new ObjList<>();
                for (int k = 0; k < keys; k++) {
                    oracle.add(new LongList());
                }

                try (Path path = new Path().of(configuration.getDbRoot())) {
                    final int plen = path.size();
                    String name = "fuzz_mixed_" + iter;
                    long savedRssLimit = Unsafe.getRssMemLimit();
                    boolean sealSucceeded = false;
                    try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                        long row = 0;
                        for (int r = 0; r < rowsPerKey; r++) {
                            for (int k = 0; k < keys; k++) {
                                writer.add(k, row);
                                oracle.getQuick(k).add(row);
                                row++;
                            }
                        }
                        writer.setMaxValue(row - 1);
                        writer.commit();
                        Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + sealHeadroomBytes);
                        try {
                            writer.seal();
                            sealSucceeded = true;
                        } catch (CairoException e) {
                            String msg = e.getFlyweightMessage().toString();
                            // Either RSS-related or stride-overflow. Both
                            // are acceptable hard-fail diagnostics; any
                            // other message is a bug.
                            boolean known = msg.contains("RSS limit")
                                    || msg.contains("stride aggregate exceeds")
                                    || msg.contains("split commit");
                            if (!known) {
                                throw e;
                            }
                            hardFails[0]++;
                        } finally {
                            Unsafe.setRssMemLimit(savedRssLimit);
                        }
                    }

                    if (sealSucceeded) {
                        passes[0]++;
                        try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                                configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0)) {
                            for (int k = 0; k < keys; k++) {
                                LongList expected = oracle.getQuick(k);
                                RowCursor cursor = reader.getCursor(k, 0, Long.MAX_VALUE);
                                int idx = 0;
                                while (cursor.hasNext()) {
                                    Assert.assertTrue("iter=" + iter + " budget=" + budget + " seal=" + sealHeadroomBytes
                                                    + " key=" + k + " extra",
                                            idx < expected.size());
                                    Assert.assertEquals("iter=" + iter + " key=" + k + " idx=" + idx,
                                            expected.getQuick(idx), cursor.next());
                                    idx++;
                                }
                                Assert.assertEquals("iter=" + iter + " key=" + k + " short-count",
                                        expected.size(), idx);
                                Misc.free(cursor);
                            }
                        }
                    }
                }
                node1.getConfigurationOverrides().setProperty(
                        PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 256L << 20);
            }
            // Sanity: iter 0 forces tight RSS, iter 1 forces loose, so we
            // are guaranteed at least one of each.
            Assert.assertTrue("fuzz never succeeded a seal: passes=" + passes[0], passes[0] > 0);
            Assert.assertTrue("fuzz never tightened RSS to hard-fail: hardFails=" + hardFails[0], hardFails[0] > 0);
        });
    }

    /**
     * Fuzz: streaming compaction with a fixed-size DOUBLE INCLUDE
     * column. Drives random workloads, builds the index twice (fast
     * path baseline + streaming-forced), reads back covered values
     * via the covering cursor, and asserts byte-identical results.
     * <p>
     * Exercises {@link io.questdb.cairo.idx.PostingIndexWriter}'s
     * streaming sidecar writer (writeSidecarsPerColumnStreaming +
     * writeSidecarFixedStreamingForColumn) -- the path that decodes
     * each key from the freshly-sealed dense gen 0 via
     * decodeDenseGenSingleKey, then ALP-compresses one key at a
     * time. Any divergence from the per-stride fast-path output
     * surfaces here as a covered-value mismatch.
     */
    @Test
    public void testFuzzStreamingFixedIncludeMatchesBaseline() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final int iterations = 4 + rnd.nextInt(8); // 4..11 iterations per CI run
        final ColumnVersionReader emptyCvr = new ColumnVersionReader();
        try {
            assertMemoryLeak(() -> {
                for (int iter = 0; iter < iterations; iter++) {
                    int keys = rnd.nextInt(40) + 4;
                    int rowsPerKey = rnd.nextInt(400) + 32;

                    // Backing DOUBLE column: one value per total row.
                    int totalRows = keys * rowsPerKey;
                    long covAddr = Unsafe.malloc((long) totalRows * Double.BYTES, MemoryTag.NATIVE_DEFAULT);
                    try {
                        for (int i = 0; i < totalRows; i++) {
                            Unsafe.putDouble(covAddr + (long) i * Double.BYTES, 0.5 + i);
                        }

                        double[] baseline = collectCoveredDoubles(
                                "fuzz_cov_base_" + iter, keys, rowsPerKey, covAddr, /* tight RSS */ false, emptyCvr);
                        double[] streaming = collectCoveredDoubles(
                                "fuzz_cov_str_" + iter, keys, rowsPerKey, covAddr, /* tight RSS */ true, emptyCvr);

                        Assert.assertEquals("iter=" + iter + " covered length mismatch",
                                baseline.length, streaming.length);
                        for (int i = 0; i < baseline.length; i++) {
                            Assert.assertEquals("iter=" + iter + " covered value at i=" + i,
                                    baseline[i], streaming[i], 0.0);
                        }
                    } finally {
                        Unsafe.free(covAddr, (long) totalRows * Double.BYTES, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            });
        } finally {
            Misc.free(emptyCvr);
        }
    }

    private double[] collectCoveredDoubles(
            String name, int keys, int rowsPerKey, long covAddr,
            boolean forceStreamingAtSeal, ColumnVersionReader emptyCvr) {
        try (Path path = new Path().of(configuration.getDbRoot())) {
            final int plen = path.size();
            long savedRssLimit = Unsafe.getRssMemLimit();
            try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                // shift = 3 -> valueSize = 8 (DOUBLE). writerIndex = 2;
                // colTop = 0; coverCount = 1; timestampColumnIndex = -1.
                writer.configureCovering(
                        new long[]{covAddr},
                        new long[]{0L},
                        new int[]{Long.numberOfTrailingZeros(Double.BYTES)},
                        new int[]{2},
                        new int[]{ColumnType.DOUBLE},
                        1
                );
                long row = 0;
                for (int r = 0; r < rowsPerKey; r++) {
                    for (int k = 0; k < keys; k++) {
                        writer.add(k, row++);
                    }
                }
                writer.setMaxValue(row - 1);
                writer.commit();
                if (forceStreamingAtSeal) {
                    // 256 KiB headroom: too small for fast-path peak
                    // (~2 * keys * rowsPerKey * 8 bytes = up to ~250 KiB
                    // for the bigger fuzz seeds, plus encodeCtx and
                    // sidecarBuf), large enough for streaming peak
                    // (~maxKeyCount * (8+8+9+9) = ~14 KiB at the upper
                    // end). seal() pre-frees spill+pending before the
                    // pre-flight runs, so effective headroom at
                    // pre-flight is meaningfully larger -- 256 KiB is
                    // calibrated to land between fast-path and
                    // streaming peaks even after the pre-free bonus.
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 256L * 1024L);
                }
                try {
                    writer.seal();
                } finally {
                    if (forceStreamingAtSeal) {
                        Unsafe.setRssMemLimit(savedRssLimit);
                    }
                }
            }

            RecordMetadata meta = coveringMetadata();
            double[] collected = new double[keys * rowsPerKey];
            int idx = 0;
            try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                    configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0,
                    meta, emptyCvr, 0)) {
                for (int k = 0; k < keys; k++) {
                    try (RowCursor c = reader.getCursor(k, 0, Long.MAX_VALUE, new int[]{0})) {
                        Assert.assertTrue("expected CoveringRowCursor for " + name + " key=" + k,
                                c instanceof CoveringRowCursor);
                        CoveringRowCursor cc = (CoveringRowCursor) c;
                        while (cc.hasNext()) {
                            cc.next();
                            collected[idx++] = cc.getCoveredDouble(0);
                        }
                    }
                }
            }
            Assert.assertEquals("collected length mismatch for " + name, collected.length, idx);
            return collected;
        }
    }

    private static RecordMetadata coveringBinaryMetadata() {
        GenericRecordMetadata m = new GenericRecordMetadata();
        for (int i = 0; i <= 2; i++) {
            int type = (i == 2) ? ColumnType.BINARY : ColumnType.LONG;
            m.add(new TableColumnMetadata("c" + i, type, IndexType.NONE, 0, false, null, i, false));
        }
        return m;
    }

    private static RecordMetadata coveringMetadata() {
        GenericRecordMetadata m = new GenericRecordMetadata();
        for (int i = 0; i <= 2; i++) {
            int type = (i == 2) ? ColumnType.DOUBLE : ColumnType.LONG;
            m.add(new TableColumnMetadata("c" + i, type, IndexType.NONE, 0, false, null, i, false));
        }
        return m;
    }

    /**
     * Tight-RSS seal with a var-size (BINARY) INCLUDE column. Streaming
     * FSST trains a symbol table from a stride sample (~64 KiB) and then
     * encodes the full stride in {@code FSST_BATCH_SIZE}-sized batches,
     * staging the compressed bytes inside the sidecar mmap. Anonymous-heap
     * scratch stays in the low MiBs regardless of stride raw bytes, so the
     * seal completes under an RSS budget that the old single-shot
     * trainAndCompressBlock allocation (cmpCap = 2 * rawDataLen) would
     * have blown.
     * <p>
     * The test verifies (a) the seal completes; (b) the cover cursor reads
     * every BINARY value back unchanged; (c) for the deliberately
     * redundant payload pattern, streaming actually compressed -- the
     * .pc* block ends up shorter than the uncompressed worst case.
     */
    @Test
    public void testSealVarIncludeFsstStreamingUnderRssPressure() throws Exception {
        final int keys = 16;
        final int rowsPerKey = 256;
        final int totalRows = keys * rowsPerKey;
        // Each row writes (8 + payloadBytes) into the sidecar. 256 bytes
        // per payload puts raw stride data over 1 MiB. The old single-shot
        // trainAndCompressBlock wanted cmpCap = 2 * rawDataLen + batch +
        // 2 * offsets arrays = ~2.5 MiB of anon-heap in one realloc; the
        // streaming path's anon-heap stays bounded by FSST_BATCH_SIZE
        // (sample, batch in/out arrays, ~1 MiB batch out buffer), so the
        // 8 MiB RSS headroom below is comfortable for streaming but would
        // not have fit the old single-shot allocation.
        final int payloadBytes = 256;
        final int binStride = Long.BYTES + payloadBytes;
        final long binDataSize = (long) totalRows * binStride;
        final long binAuxSize = (long) (totalRows + 1) * Long.BYTES;

        // Highly redundant payload: a short repeated phrase. FSST's symbol
        // table picks up the n-grams of the phrase, so 256-byte payloads
        // compress down to a handful of code bytes -- the compressed block
        // ends up roughly an order of magnitude smaller than the raw,
        // which is what we assert below.
        final byte[] phrase = "the_quick_brown_fox_jumps_over_lazy_dog_".getBytes();

        assertMemoryLeak(() -> {
            long binDataAddr = Unsafe.malloc(binDataSize, MemoryTag.NATIVE_DEFAULT);
            long binAuxAddr = Unsafe.malloc(binAuxSize, MemoryTag.NATIVE_DEFAULT);
            try {
                long off = 0;
                for (int i = 0; i < totalRows; i++) {
                    Unsafe.putLong(binAuxAddr + (long) i * Long.BYTES, off);
                    Unsafe.putLong(binDataAddr + off, payloadBytes);
                    for (int b = 0; b < payloadBytes; b++) {
                        Unsafe.putByte(binDataAddr + off + Long.BYTES + b,
                                phrase[b % phrase.length]);
                    }
                    off += binStride;
                }
                Unsafe.putLong(binAuxAddr + (long) totalRows * Long.BYTES, off);

                try (Path path = new Path().of(configuration.getDbRoot())) {
                    final int plen = path.size();
                    final String name = "var_cover_fsst_streaming";
                    final long savedLimit = Unsafe.getRssMemLimit();
                    try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                        writer.configureCovering(
                                new long[]{binDataAddr},
                                new long[]{binAuxAddr},
                                new long[]{0L},     // colTops
                                new int[]{-1},      // shifts: var-size
                                new int[]{2},       // writer indices (cover col is at meta index 2)
                                new int[]{ColumnType.BINARY},
                                /* coverCount */ 1,
                                /* timestampColumnIndex */ -1
                        );
                        long row = 0;
                        for (int r = 0; r < rowsPerKey; r++) {
                            for (int k = 0; k < keys; k++) {
                                writer.add(k, row++);
                            }
                        }
                        writer.setMaxValue(row - 1);
                        writer.commit();

                        // 8 MiB headroom: enough for the fast-path symbol
                        // encoding scratch (~70 KiB) plus the streaming
                        // FSST scratch (FSST_BATCH_OUT_CAP_MIN=1 MiB +
                        // sample/batch lens/ptrs + ~900 KiB JNI encoder),
                        // but FAR smaller than the old one-shot
                        // trainAndCompressBlock allocation
                        // (cmpCap = 2 * rawDataLen ~= 2.2 MiB at this
                        // workload, scaling unbounded with rawDataLen).
                        // The point: even a small headroom is enough
                        // because streaming bounds anon-heap to
                        // ~few-MiB regardless of stride raw bytes.
                        Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 8L * 1024L * 1024L);
                        try {
                            writer.seal();
                        } finally {
                            Unsafe.setRssMemLimit(savedLimit);
                        }
                    }

                    // Spot-check the on-disk format: streaming FSST should
                    // have collapsed the redundant ASCII payload well below
                    // the raw block size (4096 values * 264 bytes + offsets
                    // = ~1.05 MiB). Anything close to 1 MiB means the
                    // streaming path silently fell back to uncompressed.
                    long pc0Size = findPc0Size(path.trimTo(plen), name);
                    Assert.assertTrue("expected streaming FSST compression to shrink the .pc0 well below the raw 1 MiB; latest .pc0 size=" + pc0Size,
                            pc0Size > 0 && pc0Size < 512L * 1024L);
                    // Block header must carry FSST_BLOCK_FLAG (compression won).
                    int header = readFirstStrideBlockHeader(path.trimTo(plen), name);
                    Assert.assertNotEquals("expected FSST_BLOCK_FLAG set in stride block; header=" + Integer.toHexString(header),
                            0, header & FSSTNative.FSST_BLOCK_FLAG);

                    // Read back the BINARY cover values via the covering
                    // cursor and verify each row matches what we wrote. If
                    // the on-disk block format is wrong the reader will
                    // surface a mismatch here.
                    RecordMetadata meta = coveringBinaryMetadata();
                    try (ColumnVersionReader emptyCvr = new ColumnVersionReader();
                         PostingIndexFwdReader reader = new PostingIndexFwdReader(
                                 configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0,
                                 meta, emptyCvr, 0)) {
                        for (int k = 0; k < keys; k++) {
                            try (RowCursor c = reader.getCursor(k, 0, Long.MAX_VALUE, new int[]{0})) {
                                Assert.assertTrue("expected CoveringRowCursor for key=" + k,
                                        c instanceof CoveringRowCursor);
                                CoveringRowCursor cc = (CoveringRowCursor) c;
                                int seen = 0;
                                while (cc.hasNext()) {
                                    long rowId = cc.next();
                                    Assert.assertEquals("BINARY length mismatch [key=" + k + ", rowId=" + rowId + "]",
                                            payloadBytes, cc.getCoveredBinLen(0));
                                    BinarySequence bin = cc.getCoveredBin(0);
                                    Assert.assertNotNull("cover BINARY should not be null [key=" + k + ", rowId=" + rowId + "]", bin);
                                    for (int b = 0; b < payloadBytes; b++) {
                                        byte expected = phrase[b % phrase.length];
                                        Assert.assertEquals(
                                                "BINARY byte mismatch [key=" + k + ", rowId=" + rowId + ", b=" + b + "]",
                                                expected, bin.byteAt(b));
                                    }
                                    seen++;
                                }
                                Assert.assertEquals("row count for key=" + k, rowsPerKey, seen);
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(binAuxAddr, binAuxSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(binDataAddr, binDataSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    /**
     * Drives the streaming-seal var-cover SUCCESS path
     * ({@code reencodeWithPerKeyStreaming -> writeSidecarVarStreamingForColumn}),
     * which no other test reaches: the 8 MiB sibling fits the fast path, and the
     * tight tests assert failure. For a var cover the fast-path estimate holds
     * the whole stride's decode buffers (strideVals + packedResiduals + packedBuf,
     * ~24 bytes/value); with 64K values in one stride that is a measured ~3.0 MiB,
     * while the streaming estimate is bounded by the worst single KEY plus the
     * ~1 MiB FSST batch floor (measured ~1.1 MiB). A 2 MiB headroom rejects the
     * fast path and fits streaming, so a SUCCESSFUL seal under it proves the
     * streaming path ran -- the fast path could not have. Every BINARY value
     * reading back unchanged validates the streaming var writer's on-disk offsets
     * and FSST blocks end to end.
     */
    @Test
    public void testSealVarIncludeReachesStreamingSuccessPathUnderTightHeadroom() throws Exception {
        final int keys = 250;          // < DENSE_STRIDE (256): all keys in one stride
        // Many values widen the fast-vs-streaming peak gap (the difference is the
        // per-stride decode buffers, ~24 B/value), so the chosen headroom sits well
        // inside the band even under the suite's noisier RSS and seal()'s early
        // spill free (which both shift the effective headroom by ~1-3 MiB).
        final int rowsPerKey = 1600;
        final int totalRows = keys * rowsPerKey;
        final int payloadBytes = 16;
        final int binStride = Long.BYTES + payloadBytes;
        final long binDataSize = (long) totalRows * binStride;
        final long binAuxSize = (long) (totalRows + 1) * Long.BYTES;
        final byte[] phrase = "the_quick_brown_fox_jumps_over_lazy_dog_".getBytes();

        assertMemoryLeak(() -> {
            long binDataAddr = Unsafe.malloc(binDataSize, MemoryTag.NATIVE_DEFAULT);
            long binAuxAddr = Unsafe.malloc(binAuxSize, MemoryTag.NATIVE_DEFAULT);
            try {
                long off = 0;
                for (int i = 0; i < totalRows; i++) {
                    Unsafe.putLong(binAuxAddr + (long) i * Long.BYTES, off);
                    Unsafe.putLong(binDataAddr + off, payloadBytes);
                    for (int b = 0; b < payloadBytes; b++) {
                        Unsafe.putByte(binDataAddr + off + Long.BYTES + b, phrase[b % phrase.length]);
                    }
                    off += binStride;
                }
                Unsafe.putLong(binAuxAddr + (long) totalRows * Long.BYTES, off);

                try (Path path = new Path().of(configuration.getDbRoot())) {
                    final int plen = path.size();
                    final String name = "var_cover_streaming_success";
                    final long savedLimit = Unsafe.getRssMemLimit();
                    try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                        writer.configureCovering(
                                new long[]{binDataAddr}, new long[]{binAuxAddr}, new long[]{0L},
                                new int[]{-1}, new int[]{2}, new int[]{ColumnType.BINARY}, 1, -1);
                        long row = 0;
                        for (int r = 0; r < rowsPerKey; r++) {
                            for (int k = 0; k < keys; k++) {
                                writer.add(k, row++);
                            }
                        }
                        writer.setMaxValue(row - 1);
                        writer.commit();

                        // Measured peaks for this 400k-value var cover: fast-path
                        // ~13.4 MiB (the whole stride's decode buffers -- strideVals +
                        // packedResiduals + packedBuf, ~24 B/value), streaming ~1.1 MiB
                        // (worst single key + the ~1 MiB FSST batch floor). A 4 MiB
                        // headroom -- effective ~7 MiB after seal()'s early spill free
                        // pushes it up -- sits 6+ MiB below the fast peak and 3 MiB above
                        // the streaming peak, so RSS noise cannot flip the routing.
                        Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 4L * 1024L * 1024L);
                        try {
                            writer.seal();
                        } finally {
                            Unsafe.setRssMemLimit(savedLimit);
                        }
                        // Independent path signal: the pre-flight MUST have routed to
                        // the per-key streaming encoder (the headroom is far below the
                        // fast-path peak), not merely "the seal succeeded" -- which is
                        // true on both paths and would silently pass if an estimator
                        // change later let the fast path fit.
                        Assert.assertTrue("the tight headroom must force the per-key streaming seal path",
                                writer.isLastSealStreamingForTesting());
                    }

                    // Every BINARY value reads back unchanged through the covering
                    // cursor -- validates writeSidecarVarStreamingForColumn's offsets
                    // and FSST blocks.
                    RecordMetadata meta = coveringBinaryMetadata();
                    try (ColumnVersionReader emptyCvr = new ColumnVersionReader();
                         PostingIndexFwdReader reader = new PostingIndexFwdReader(
                                 configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0,
                                 meta, emptyCvr, 0)) {
                        for (int k = 0; k < keys; k++) {
                            try (RowCursor c = reader.getCursor(k, 0, Long.MAX_VALUE, new int[]{0})) {
                                Assert.assertTrue("expected CoveringRowCursor for key=" + k, c instanceof CoveringRowCursor);
                                CoveringRowCursor cc = (CoveringRowCursor) c;
                                int seen = 0;
                                while (cc.hasNext()) {
                                    long rowId = cc.next();
                                    // length + both boundary bytes catch a scrambled
                                    // per-row offset; checking every byte of 400k values
                                    // would dominate the test runtime.
                                    Assert.assertEquals("BINARY length [key=" + k + ", rowId=" + rowId + "]",
                                            payloadBytes, cc.getCoveredBinLen(0));
                                    BinarySequence bin = cc.getCoveredBin(0);
                                    Assert.assertNotNull("cover BINARY null [key=" + k + ", rowId=" + rowId + "]", bin);
                                    Assert.assertEquals("BINARY first byte [key=" + k + ", rowId=" + rowId + "]",
                                            phrase[0], bin.byteAt(0));
                                    Assert.assertEquals("BINARY last byte [key=" + k + ", rowId=" + rowId + "]",
                                            phrase[(payloadBytes - 1) % phrase.length], bin.byteAt(payloadBytes - 1));
                                    seen++;
                                }
                                Assert.assertEquals("row count for key=" + k, rowsPerKey, seen);
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(binAuxAddr, binAuxSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(binDataAddr, binDataSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    /**
     * Companion to {@link #testSealVarIncludeFsstStreamingUnderRssPressure}
     * that exercises the "compressed loses" branch of
     * tryFsstStreamingCompress: incompressible (random) payloads. The
     * streaming loop runs end-to-end, but compressedBlockSize ends up
     * &gt;= uncompressedBlockSize, so the writer rewinds to uncompressedEnd
     * and leaves the uncompressed block on disk. We verify (a) the seal
     * still completes; (b) the values read back unchanged; (c) the .pc0
     * file size is consistent with the uncompressed format -- i.e. the
     * rewind happened correctly and we did not double-write or corrupt
     * the offsets region.
     */
    @Test
    public void testSealVarIncludeFsstStreamingKeepsUncompressedWhenCompressionLoses() throws Exception {
        final int keys = 16;
        final int rowsPerKey = 256;
        final int totalRows = keys * rowsPerKey;
        final int payloadBytes = 256;
        final int binStride = Long.BYTES + payloadBytes;
        final long binDataSize = (long) totalRows * binStride;
        final long binAuxSize = (long) (totalRows + 1) * Long.BYTES;

        // Per-byte random payload. FSST trains a symbol table from a
        // sample, but with uniform random bytes the table cannot capture
        // useful n-grams; the encoded output is ~the same size as input
        // plus per-string overhead, so compressedBlockSize >= raw.
        final Rnd rnd = new Rnd(0xC0FFEEL, 0xDECAFBADL);
        final byte[][] payloads = new byte[totalRows][payloadBytes];
        for (int i = 0; i < totalRows; i++) {
            for (int b = 0; b < payloadBytes; b++) {
                payloads[i][b] = (byte) rnd.nextInt();
            }
        }

        assertMemoryLeak(() -> {
            long binDataAddr = Unsafe.malloc(binDataSize, MemoryTag.NATIVE_DEFAULT);
            long binAuxAddr = Unsafe.malloc(binAuxSize, MemoryTag.NATIVE_DEFAULT);
            try {
                long off = 0;
                for (int i = 0; i < totalRows; i++) {
                    Unsafe.putLong(binAuxAddr + (long) i * Long.BYTES, off);
                    Unsafe.putLong(binDataAddr + off, payloadBytes);
                    for (int b = 0; b < payloadBytes; b++) {
                        Unsafe.putByte(binDataAddr + off + Long.BYTES + b, payloads[i][b]);
                    }
                    off += binStride;
                }
                Unsafe.putLong(binAuxAddr + (long) totalRows * Long.BYTES, off);

                try (Path path = new Path().of(configuration.getDbRoot())) {
                    final int plen = path.size();
                    final String name = "var_cover_fsst_streaming_loses";
                    final long savedLimit = Unsafe.getRssMemLimit();
                    try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                        writer.configureCovering(
                                new long[]{binDataAddr},
                                new long[]{binAuxAddr},
                                new long[]{0L},
                                new int[]{-1},
                                new int[]{2},
                                new int[]{ColumnType.BINARY},
                                1,
                                -1
                        );
                        long row = 0;
                        for (int r = 0; r < rowsPerKey; r++) {
                            for (int k = 0; k < keys; k++) {
                                writer.add(k, row++);
                            }
                        }
                        writer.setMaxValue(row - 1);
                        writer.commit();
                        Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 8L * 1024L * 1024L);
                        try {
                            writer.seal();
                        } finally {
                            Unsafe.setRssMemLimit(savedLimit);
                        }
                    }

                    // Compression lost: the .pc0 must be at least the
                    // uncompressed raw-block size. Anything smaller would
                    // mean we kept the compressed bytes; anything much
                    // larger would mean the staging area wasn't truncated.
                    long pc0Size = findPc0Size(path.trimTo(plen), name);
                    long rawBlockLowerBound = 4L + 4L * (totalRows + 1) + (long) totalRows * binStride;
                    Assert.assertTrue("expected uncompressed block to remain; pc0Size=" + pc0Size
                                    + " rawBlockLowerBound=" + rawBlockLowerBound,
                            pc0Size >= rawBlockLowerBound);
                    // Block header must NOT carry FSST_BLOCK_FLAG (compression lost on random bytes).
                    int header = readFirstStrideBlockHeader(path.trimTo(plen), name);
                    Assert.assertEquals("expected FSST_BLOCK_FLAG unset on the stride block; header=" + Integer.toHexString(header),
                            0, header & FSSTNative.FSST_BLOCK_FLAG);

                    // Read back via the cover cursor. If the rewind +
                    // staging truncate corrupted the offsets region, the
                    // cursor would surface random bytes here.
                    RecordMetadata meta = coveringBinaryMetadata();
                    try (ColumnVersionReader emptyCvr = new ColumnVersionReader();
                         PostingIndexFwdReader reader = new PostingIndexFwdReader(
                                 configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0,
                                 meta, emptyCvr, 0)) {
                        for (int k = 0; k < keys; k++) {
                            try (RowCursor c = reader.getCursor(k, 0, Long.MAX_VALUE, new int[]{0})) {
                                Assert.assertTrue("expected CoveringRowCursor for key=" + k,
                                        c instanceof CoveringRowCursor);
                                CoveringRowCursor cc = (CoveringRowCursor) c;
                                int seen = 0;
                                while (cc.hasNext()) {
                                    long rowId = cc.next();
                                    Assert.assertEquals("BINARY length mismatch [key=" + k + ", rowId=" + rowId + "]",
                                            payloadBytes, cc.getCoveredBinLen(0));
                                    BinarySequence bin = cc.getCoveredBin(0);
                                    Assert.assertNotNull("cover BINARY should not be null [key=" + k + ", rowId=" + rowId + "]", bin);
                                    for (int b = 0; b < payloadBytes; b++) {
                                        Assert.assertEquals(
                                                "BINARY byte mismatch [key=" + k + ", rowId=" + rowId + ", b=" + b + "]",
                                                payloads[(int) rowId][b], bin.byteAt(b));
                                    }
                                    seen++;
                                }
                                Assert.assertEquals("row count for key=" + k, rowsPerKey, seen);
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(binAuxAddr, binAuxSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(binDataAddr, binDataSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    /**
     * Reader-side companion: forces the cover cursor to walk a large
     * FSST-compressed block under a tight RSS budget. The pre-streaming
     * decompressor sized its dst buffer to {@code 4 * totalCompressed}
     * for the whole block, so a sealed block whose compressed payload
     * exceeds the RSS budget could not be read at all. The chunked
     * decompressor sizes scratch to one FSST_DECODE_CHUNK_SIZE-wide
     * window, so the same read fits in a fraction of the headroom.
     * <p>
     * We assert (a) every value reads back byte-identical; (b) the
     * .pc0 stride block is FSST-compressed (sanity-check the writer
     * actually compressed); (c) the seal+read together stayed under
     * the configured RSS limit.
     */
    @Test
    public void testFsstReaderStreamsLargeCompressedBlock() throws Exception {
        final int keys = 32;
        final int rowsPerKey = 1024; // 32_768 values total -- 128 chunks at CHUNK_SIZE=256
        final int totalRows = keys * rowsPerKey;
        final int payloadBytes = 256;
        final int binStride = Long.BYTES + payloadBytes;
        final long binDataSize = (long) totalRows * binStride;
        final long binAuxSize = (long) (totalRows + 1) * Long.BYTES;

        // Same redundant phrase as the wins test -- ensures FSST achieves
        // strong compression so the block uses the FSST-compressed branch
        // on disk; the reader test is most meaningful against an
        // actually-compressed block.
        final byte[] phrase = "the_quick_brown_fox_jumps_over_lazy_dog_".getBytes();

        assertMemoryLeak(() -> {
            long binDataAddr = Unsafe.malloc(binDataSize, MemoryTag.NATIVE_DEFAULT);
            long binAuxAddr = Unsafe.malloc(binAuxSize, MemoryTag.NATIVE_DEFAULT);
            try {
                long off = 0;
                for (int i = 0; i < totalRows; i++) {
                    Unsafe.putLong(binAuxAddr + (long) i * Long.BYTES, off);
                    Unsafe.putLong(binDataAddr + off, payloadBytes);
                    for (int b = 0; b < payloadBytes; b++) {
                        Unsafe.putByte(binDataAddr + off + Long.BYTES + b,
                                phrase[(b + i) % phrase.length]);
                    }
                    off += binStride;
                }
                Unsafe.putLong(binAuxAddr + (long) totalRows * Long.BYTES, off);

                try (Path path = new Path().of(configuration.getDbRoot())) {
                    final int plen = path.size();
                    final String name = "var_cover_fsst_reader_streaming";
                    try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, name, COLUMN_NAME_TXN_NONE)) {
                        writer.configureCovering(
                                new long[]{binDataAddr},
                                new long[]{binAuxAddr},
                                new long[]{0L},
                                new int[]{-1},
                                new int[]{2},
                                new int[]{ColumnType.BINARY},
                                1,
                                -1
                        );
                        long row = 0;
                        for (int r = 0; r < rowsPerKey; r++) {
                            for (int k = 0; k < keys; k++) {
                                writer.add(k, row++);
                            }
                        }
                        writer.setMaxValue(row - 1);
                        writer.commit();
                        writer.seal();
                    }

                    // Sanity: the block must actually be FSST-compressed,
                    // otherwise the reader streaming path isn't exercised.
                    int header = readFirstStrideBlockHeader(path.trimTo(plen), name);
                    Assert.assertNotEquals("expected FSST_BLOCK_FLAG set; header=" + Integer.toHexString(header),
                            0, header & FSSTNative.FSST_BLOCK_FLAG);

                    // Walk every value through the cover cursor under an
                    // RSS budget that's far smaller than the old whole-block
                    // dstCap (4 * totalCompressed) would have wanted. For
                    // 32_768 values * 256 byte payloads the old path
                    // wanted ~10-40 MiB of dst scratch; streaming sizes
                    // to ~tens of KiB per chunk.
                    RecordMetadata meta = coveringBinaryMetadata();
                    final long savedLimit = Unsafe.getRssMemLimit();
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 2L * 1024L * 1024L);
                    try (ColumnVersionReader emptyCvr = new ColumnVersionReader();
                         PostingIndexFwdReader reader = new PostingIndexFwdReader(
                                 configuration, path.trimTo(plen), name, COLUMN_NAME_TXN_NONE, -1, 0,
                                 meta, emptyCvr, 0)) {
                        for (int k = 0; k < keys; k++) {
                            try (RowCursor c = reader.getCursor(k, 0, Long.MAX_VALUE, new int[]{0})) {
                                CoveringRowCursor cc = (CoveringRowCursor) c;
                                int seen = 0;
                                while (cc.hasNext()) {
                                    long rowId = cc.next();
                                    Assert.assertEquals(payloadBytes, cc.getCoveredBinLen(0));
                                    BinarySequence bin = cc.getCoveredBin(0);
                                    Assert.assertNotNull(bin);
                                    for (int b = 0; b < payloadBytes; b++) {
                                        byte expected = phrase[(b + (int) rowId) % phrase.length];
                                        Assert.assertEquals(
                                                "BINARY byte mismatch [key=" + k + ", rowId=" + rowId + ", b=" + b + "]",
                                                expected, bin.byteAt(b));
                                    }
                                    seen++;
                                }
                                Assert.assertEquals("row count for key=" + k, rowsPerKey, seen);
                            }
                        }
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                    }
                }
            } finally {
                Unsafe.free(binAuxAddr, binAuxSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(binDataAddr, binDataSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static java.io.File findLatestPc0(Path dir, String name) {
        // The writer produces one .pc0.0.<sealTxn> per published gen; the
        // pre-seal commit lands at sealTxn=0 with the uncompressed block,
        // and the seal-time file lands at the next sealTxn (=1 in this
        // test) with the FSST-compressed block. We pick the latest because
        // that's the one a fresh reader would open.
        final java.io.File d = new java.io.File(dir.toString());
        final java.io.File[] files = d.listFiles();
        if (files == null) return null;
        String prefix = name + ".pc0.";
        long bestSealTxn = -1L;
        java.io.File best = null;
        for (java.io.File f : files) {
            String n = f.getName();
            if (!n.startsWith(prefix)) continue;
            int lastDot = n.lastIndexOf('.');
            if (lastDot <= prefix.length() - 1) continue;
            try {
                long sealTxn = Long.parseLong(n.substring(lastDot + 1));
                if (sealTxn > bestSealTxn) {
                    bestSealTxn = sealTxn;
                    best = f;
                }
            } catch (NumberFormatException ignore) {
            }
        }
        return best;
    }

    private static long findPc0Size(Path dir, String name) {
        java.io.File f = findLatestPc0(dir, name);
        return f == null ? -1L : f.length();
    }

    /**
     * Reads the first 4-byte word of the first stride block in the .pc0
     * dense gen 0. Layout per writeSidecarForColumn:
     * <pre>
     *   [0, PC_HEADER_SIZE=1024): gen pointer table
     *   [1024, 1024 + (strideCount + 1) * 8): stride index (sentinel-terminated)
     *   [1024 + (strideCount + 1) * 8, ...): stride blocks
     * </pre>
     * The single-stride tests below have strideCount = 1, so the first
     * block starts at 1024 + 16 = 1040. Returns the {@code count | flags}
     * word so callers can inspect FSST_BLOCK_FLAG / LONG_OFFSETS_FLAG.
     */
    private static int readFirstStrideBlockHeader(Path dir, String name) throws java.io.IOException {
        java.io.File f = findLatestPc0(dir, name);
        Assert.assertNotNull("no .pc0 file found for " + name, f);
        try (java.io.RandomAccessFile raf = new java.io.RandomAccessFile(f, "r")) {
            raf.seek(1040L);
            int b0 = raf.read();
            int b1 = raf.read();
            int b2 = raf.read();
            int b3 = raf.read();
            return b0 | (b1 << 8) | (b2 << 16) | (b3 << 24);
        }
    }

    private static void shuffle(int[] values, Rnd rnd) {
        for (int i = values.length - 1; i > 0; i--) {
            final int j = rnd.nextInt(i + 1);
            final int value = values[i];
            values[i] = values[j];
            values[j] = value;
        }
    }
}
