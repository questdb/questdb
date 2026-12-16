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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.PostingIndexFwdReader;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.std.BinarySequence;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

import static io.questdb.cairo.TableUtils.COLUMN_NAME_TXN_NONE;

public class PostingCoverStreamingTest extends AbstractCairoTest {
    private static final int BATCH_ROWS = 4096;
    private static final int BINARY_SLOT = 3 * Long.BYTES;
    // The covers' writer indices by slot, -1 for a removed cover: the live covers, then a removed one.
    private static final int[] COVERS = {1, 2, 3, -1};
    // Removed covers first, between the live ones and last; the first live cover takes writer index 0.
    private static final int[] COVERS_AROUND_REMOVED = {-1, 0, -1, 2, 3, -1};
    private static final int FIXED_WORDS = 5;
    private static final int KEY_COUNT = 64;
    private static final int ROW_COUNT = 262_144;

    @Test
    public void testAllCoversRemoved() throws Exception {
        assertMemoryLeak(() -> checkBatches(SealBudget.UNLIMITED, 0, -1, -1));
    }

    @Test
    public void testBorrowedBatches() throws Exception {
        assertMemoryLeak(() -> checkBatches(SealBudget.UNLIMITED, 0, COVERS));
    }

    @Test
    public void testLowMemorySeal() throws Exception {
        assertMemoryLeak(() -> checkBatches(SealBudget.LIMITED, 0, COVERS));
    }

    @Test
    public void testRemovedCoversAroundLiveCovers() throws Exception {
        assertMemoryLeak(() -> checkBatches(SealBudget.UNLIMITED, 1, COVERS_AROUND_REMOVED));
    }

    @Test
    public void testRemovedCoversAroundLiveCoversLowMemorySeal() throws Exception {
        assertMemoryLeak(() -> checkBatches(SealBudget.LIMITED, 1, COVERS_AROUND_REMOVED));
    }

    /**
     * Streams the batches through a writer whose cover slots take {@code writerIndices}, seals it halfway and at the
     * end, and reads every key back. The live covers are a LONG, a LONG256 and a BINARY, in slot order, with the values
     * {@link #fillBatch} writes. The key column takes writer index {@code keyWriterIndex}.
     */
    private static void checkBatches(SealBudget budget, int keyWriterIndex, int... writerIndices) {
        final int coverCount = writerIndices.length;
        long fixed = 0;
        long binary = 0;
        long aux = 0;
        try {
            fixed = Unsafe.malloc((long) FIXED_WORDS * BATCH_ROWS * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            binary = Unsafe.malloc((long) BATCH_ROWS * BINARY_SLOT, MemoryTag.NATIVE_DEFAULT);
            aux = Unsafe.malloc((BATCH_ROWS + 1L) * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            long[] liveAddrs = {fixed, fixed + (long) BATCH_ROWS * Long.BYTES, binary};
            long[] liveAuxAddrs = {0, 0, aux};
            int[] liveShifts = {3, 5, -1};
            int[] liveTypes = {ColumnType.LONG, ColumnType.LONG256, ColumnType.BINARY};
            long[] liveSizes = {(long) BATCH_ROWS * Long.BYTES, 4L * BATCH_ROWS * Long.BYTES, (long) BATCH_ROWS * BINARY_SLOT};
            long[] liveAuxSizes = {0, 0, (BATCH_ROWS + 1L) * Long.BYTES};
            int[] liveSlots = new int[liveTypes.length];
            long[] addrs = new long[coverCount];
            long[] auxAddrs = new long[coverCount];
            long[] tops = new long[coverCount];
            int[] shifts = new int[coverCount];
            int[] types = new int[coverCount];
            int[] slots = new int[coverCount];
            LongList sizes = new LongList();
            LongList auxSizes = new LongList();
            int liveCount = 0;
            for (int c = 0; c < coverCount; c++) {
                slots[c] = c;
                if (writerIndices[c] < 0) {
                    // A removed cover retains its ordinal without a sidecar.
                    shifts[c] = 3;
                    types[c] = ColumnType.LONG;
                    sizes.add(0);
                    auxSizes.add(0);
                    continue;
                }
                int live = liveCount++;
                liveSlots[live] = c;
                addrs[c] = liveAddrs[live];
                auxAddrs[c] = liveAuxAddrs[live];
                shifts[c] = liveShifts[live];
                types[c] = liveTypes[live];
                sizes.add(liveSizes[live]);
                auxSizes.add(liveAuxSizes[live]);
            }
            try (Path path = new Path().of(configuration.getDbRoot())) {
                int rootLen = path.size();
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, path, "stream", COLUMN_NAME_TXN_NONE)) {
                    writer.enableCoverStreaming();
                    for (int first = 0; first < ROW_COUNT; first += BATCH_ROWS) {
                        fillBatch(fixed, binary, aux, first);
                        Arrays.fill(tops, first);
                        writer.configureCovering(addrs, auxAddrs, tops, shifts, writerIndices, types, coverCount, -1);
                        writer.setCoveredColumnAddrSizes(sizes, auxSizes);
                        for (int i = 0; i < BATCH_ROWS; i++) {
                            writer.add((first + i) % KEY_COUNT, first + i);
                        }
                        writer.commit();
                        writer.releaseCoveredColumnReadMappings();
                        // Destroy each batch before sealing or decoding the next one.
                        Unsafe.setMemory(fixed, (long) FIXED_WORDS * BATCH_ROWS * Long.BYTES, (byte) 0xa5);
                        Unsafe.setMemory(binary, (long) BATCH_ROWS * BINARY_SLOT, (byte) 0xa5);
                        Unsafe.setMemory(aux, (BATCH_ROWS + 1L) * Long.BYTES, (byte) 0xa5);
                        if (first + BATCH_ROWS == ROW_COUNT / 2) {
                            writer.seal();
                        }
                    }
                    // Merge previously compressed covers with newer raw generations.
                    long savedLimit = Unsafe.getRssMemLimit();
                    try {
                        if (budget == SealBudget.LIMITED) {
                            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 4L * 1024 * 1024);
                        }
                        writer.seal();
                        Assert.assertEquals(budget == SealBudget.LIMITED, writer.isLastSealStreamingForTesting());
                        Assert.assertEquals(1, writer.getGenCount());
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                    }
                }
                GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("sym", ColumnType.SYMBOL, IndexType.NONE, 0, true, null, keyWriterIndex, false));
                for (int c = 0; c < coverCount; c++) {
                    if (writerIndices[c] >= 0) {
                        metadata.add(new TableColumnMetadata("c" + writerIndices[c], types[c], IndexType.NONE, 0, false, null, writerIndices[c], false));
                    }
                }
                try (ColumnVersionReader versions = new ColumnVersionReader();
                     PostingIndexFwdReader reader = new PostingIndexFwdReader(configuration, path.trimTo(rootLen),
                             "stream", COLUMN_NAME_TXN_NONE, 0, 0, metadata, versions, 0)) {
                    for (int key = 0; key < KEY_COUNT; key++) {
                        try (CoveringRowCursor cursor = (CoveringRowCursor) reader.getCursor(key, 0, Long.MAX_VALUE, slots)) {
                            for (int c = 0; c < coverCount; c++) {
                                Assert.assertEquals(writerIndices[c] >= 0, cursor.isCoveredAvailable(c));
                            }
                            for (long row = key; row < ROW_COUNT; row += KEY_COUNT) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(row, cursor.next());
                                if (liveCount == 0) {
                                    continue;
                                }
                                Assert.assertEquals(row % 11 == 0 ? Long.MIN_VALUE : row, cursor.getCoveredLong(liveSlots[0]));
                                Assert.assertEquals(row, cursor.getCoveredLong256_0(liveSlots[1]));
                                Assert.assertEquals(~row, cursor.getCoveredLong256_1(liveSlots[1]));
                                Assert.assertEquals(row * 7, cursor.getCoveredLong256_2(liveSlots[1]));
                                Assert.assertEquals(~(row * 7), cursor.getCoveredLong256_3(liveSlots[1]));
                                BinarySequence value = cursor.getCoveredBin(liveSlots[2]);
                                if (row % 17 == 0) {
                                    Assert.assertNull(value);
                                } else {
                                    int len = row % 19 == 0 ? 0 : 2 * Long.BYTES;
                                    Assert.assertNotNull(value);
                                    Assert.assertEquals(len, value.length());
                                    for (int i = 0; i < len; i++) {
                                        Assert.assertEquals(i < Long.BYTES ? (byte) (row >>> (i * Byte.SIZE)) : 0, value.byteAt(i));
                                    }
                                }
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
            }
        } finally {
            if (aux != 0) {
                Unsafe.free(aux, (BATCH_ROWS + 1L) * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
            if (binary != 0) {
                Unsafe.free(binary, (long) BATCH_ROWS * BINARY_SLOT, MemoryTag.NATIVE_DEFAULT);
            }
            if (fixed != 0) {
                Unsafe.free(fixed, (long) FIXED_WORDS * BATCH_ROWS * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        }
    }

    private static void fillBatch(long fixed, long binary, long aux, int first) {
        for (int i = 0; i < BATCH_ROWS; i++) {
            long row = first + i;
            Unsafe.putLong(fixed + (long) i * Long.BYTES, row % 11 == 0 ? Long.MIN_VALUE : row);
            long wide = fixed + ((long) BATCH_ROWS + 4L * i) * Long.BYTES;
            Unsafe.putLong(wide, row);
            Unsafe.putLong(wide + Long.BYTES, ~row);
            Unsafe.putLong(wide + 2 * Long.BYTES, row * 7);
            Unsafe.putLong(wide + 3 * Long.BYTES, ~(row * 7));
            Unsafe.putLong(aux + (long) i * Long.BYTES, (long) i * BINARY_SLOT);
            long value = binary + (long) i * BINARY_SLOT;
            Unsafe.putLong(value, row % 17 == 0 ? -1 : row % 19 == 0 ? 0 : 2 * Long.BYTES);
            Unsafe.putLong(value + Long.BYTES, row);
            Unsafe.putLong(value + 2 * Long.BYTES, 0);
        }
        Unsafe.putLong(aux + (long) BATCH_ROWS * Long.BYTES, (long) BATCH_ROWS * BINARY_SLOT);
    }

    private enum SealBudget {
        LIMITED, UNLIMITED
    }
}
