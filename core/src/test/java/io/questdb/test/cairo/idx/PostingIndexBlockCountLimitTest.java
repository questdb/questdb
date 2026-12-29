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

package io.questdb.test.cairo.idx;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class PostingIndexBlockCountLimitTest extends AbstractCairoTest {

    @Test
    public void testDecodeKeyAcceptsOverOneMillionBlocks() throws Exception {
        assertMemoryLeak(() -> {
            final int blockCount = 1_000_001;
            final long blobBytes = PostingIndexUtils.deltaHeaderSize(blockCount);
            final long blob = Unsafe.malloc(blobBytes, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.setMemory(blob, blobBytes, (byte) 0);
                Unsafe.putInt(blob, blockCount);
                final long counts = blob + Integer.BYTES;
                final long firstValues = counts + blockCount;
                for (int b = 0; b < blockCount; b++) {
                    Unsafe.putByte(counts + b, (byte) 1);
                    Unsafe.putLong(firstValues + (long) b * Long.BYTES, b * 3L);
                }

                final long[] dest = new long[blockCount];
                PostingIndexUtils.decodeKey(blob, dest);
                for (int b = 0; b < blockCount; b++) {
                    Assert.assertEquals(b * 3L, dest[b]);
                }
            } finally {
                Unsafe.free(blob, blobBytes, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testDecodeKeyGuardsCorruptBlobs() throws Exception {
        assertMemoryLeak(() -> {
            final long blobBytes = 256;
            final long blob = Unsafe.malloc(blobBytes, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.setMemory(blob, blobBytes, (byte) 0);
                final long[] dest = new long[]{99L};
                PostingIndexUtils.decodeKey(blob, dest);
                Assert.assertEquals(99L, dest[0]);

                Unsafe.putInt(blob, 2);
                assertDecodeKeyFails(blob, dest, "invalid blockCount");

                Unsafe.putInt(blob, 1);
                Unsafe.putByte(blob + Integer.BYTES, (byte) 5);
                assertDecodeKeyFails(blob, new long[4], "decoded value count exceeds buffer");
            } finally {
                Unsafe.free(blob, blobBytes, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testDecodeKeyToNativeGuardsCorruptAndTruncatedBlobs() throws Exception {
        assertMemoryLeak(() -> {
            final long blobBytes = 256;
            final long blob = Unsafe.malloc(blobBytes, MemoryTag.NATIVE_DEFAULT);
            final long dest = Unsafe.malloc(64L * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try (PostingIndexUtils.DecodeContext dctx = new PostingIndexUtils.DecodeContext()) {
                assertDecodeToNativeFails(blob, dest, dctx, 10, 3, "truncated key blob");
                assertDecodeToNativeFails(blob, dest, dctx, 10, -1, "truncated key blob");

                Unsafe.setMemory(blob, blobBytes, (byte) 0);
                Unsafe.putLong(dest, 777L);
                PostingIndexUtils.decodeKeyToNative(blob, dest, dctx, 0, Integer.BYTES);
                Assert.assertEquals(777L, Unsafe.getLong(dest));

                assertDecodeToNativeFails(blob, dest, dctx, -1, Integer.BYTES, "invalid blockCount");

                Unsafe.putInt(blob, -2);
                assertDecodeToNativeFails(blob, dest, dctx, 10, blobBytes, "invalid blockCount");

                Unsafe.putInt(blob, PostingIndexUtils.MAX_DELTA_BLOCK_COUNT + 1);
                assertDecodeToNativeFails(blob, dest, dctx, Integer.MAX_VALUE, Long.MAX_VALUE, "invalid blockCount");

                Unsafe.putInt(blob, 5);
                assertDecodeToNativeFails(blob, dest, dctx, 4, blobBytes, "invalid blockCount");

                // 2 blocks need a 56-byte header (4 + 2 * 26).
                Unsafe.putInt(blob, 2);
                assertDecodeToNativeFails(blob, dest, dctx, 128, 55, "invalid blockCount");

                Unsafe.setMemory(blob, blobBytes, (byte) 0);
                Unsafe.putInt(blob, 1);
                assertDecodeToNativeFails(blob, dest, dctx, 1, blobBytes, "zero-count block");

                Unsafe.putByte(blob + Integer.BYTES, (byte) (PostingIndexUtils.BLOCK_CAPACITY + 1));
                assertDecodeToNativeFails(blob, dest, dctx, 128, blobBytes, "block value count exceeds capacity");

                // Single-block layout: bitWidths[0] sits at offset 4 + 1 + 8 + 8 = 21.
                Unsafe.setMemory(blob, blobBytes, (byte) 0);
                Unsafe.putInt(blob, 1);
                Unsafe.putByte(blob + Integer.BYTES, (byte) 2);
                Unsafe.putByte(blob + 21, (byte) 65);
                assertDecodeToNativeFails(blob, dest, dctx, 2, blobBytes, "invalid bit width");

                // Single-block header (22B) + 8 deltas at 8 bits (8B) = 30B required.
                Unsafe.setMemory(blob, blobBytes, (byte) 0);
                Unsafe.putInt(blob, 1);
                Unsafe.putByte(blob + Integer.BYTES, (byte) 9);
                Unsafe.putByte(blob + 21, (byte) 8);
                assertDecodeToNativeFails(blob, dest, dctx, 9, 29, "encoded data exceeds blob size");
            } finally {
                Unsafe.free(dest, 64L * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(blob, blobBytes, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testDeltaGeometryHelpersAreOverflowSafe() {
        Assert.assertEquals(0, PostingIndexUtils.deltaBlockCount(Integer.MIN_VALUE));
        Assert.assertEquals(0, PostingIndexUtils.deltaBlockCount(-1));
        Assert.assertEquals(0, PostingIndexUtils.deltaBlockCount(0));
        Assert.assertEquals(1, PostingIndexUtils.deltaBlockCount(1));
        Assert.assertEquals(1, PostingIndexUtils.deltaBlockCount(PostingIndexUtils.BLOCK_CAPACITY));
        Assert.assertEquals(2, PostingIndexUtils.deltaBlockCount(PostingIndexUtils.BLOCK_CAPACITY + 1));
        Assert.assertEquals(1_000_000, PostingIndexUtils.deltaBlockCount(64_000_000));
        Assert.assertEquals(1_000_001, PostingIndexUtils.deltaBlockCount(64_000_001));
        Assert.assertEquals(PostingIndexUtils.MAX_DELTA_BLOCK_COUNT - 1, PostingIndexUtils.deltaBlockCount(Integer.MAX_VALUE - 63));
        Assert.assertEquals(PostingIndexUtils.MAX_DELTA_BLOCK_COUNT, PostingIndexUtils.deltaBlockCount(Integer.MAX_VALUE - 62));
        Assert.assertEquals(PostingIndexUtils.MAX_DELTA_BLOCK_COUNT, PostingIndexUtils.deltaBlockCount(Integer.MAX_VALUE));

        Assert.assertEquals(4L, PostingIndexUtils.deltaHeaderSize(-1));
        Assert.assertEquals(4L, PostingIndexUtils.deltaHeaderSize(0));
        Assert.assertEquals(22L, PostingIndexUtils.deltaHeaderSize(1));
        Assert.assertEquals(56L, PostingIndexUtils.deltaHeaderSize(2));
        Assert.assertEquals(26_000_030L, PostingIndexUtils.deltaHeaderSize(1_000_001));
        Assert.assertEquals(
                4L + (long) PostingIndexUtils.MAX_DELTA_BLOCK_COUNT * 26L,
                PostingIndexUtils.deltaHeaderSize(PostingIndexUtils.MAX_DELTA_BLOCK_COUNT)
        );
    }

    @Test
    public void testEncodeDecodeExceedsOneMillionBlocks() throws Exception {
        assertMemoryLeak(() -> {
            final int count = 1_000_000 * PostingIndexUtils.BLOCK_CAPACITY + 1;
            final long valuesBytes = (long) count * Long.BYTES;
            final long maxEncodedBytes = PostingIndexUtils.computeMaxEncodedSize(count);
            final long valuesBuf = Unsafe.malloc(valuesBytes, MemoryTag.NATIVE_DEFAULT);
            final long encoded = Unsafe.malloc(maxEncodedBytes, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i < count; i++) {
                    Unsafe.putLong(valuesBuf + (long) i * Long.BYTES, i);
                }
                final int encodedSize;
                try (PostingIndexUtils.EncodeContext encodeCtx = new PostingIndexUtils.EncodeContext()) {
                    encodeCtx.setAdaptiveDeltaAtOrAbove(2_000);
                    encodeCtx.ensureCapacity(count);
                    encodedSize = PostingIndexUtils.encodeKeyNative(valuesBuf, count, encoded, encodeCtx, PostingIndexUtils.ENCODING_ADAPTIVE);
                }

                final int blockCount = Unsafe.getInt(encoded);
                Assert.assertEquals(1_000_001, blockCount);

                Unsafe.setMemory(valuesBuf, valuesBytes, (byte) 0xFF);
                try (PostingIndexUtils.DecodeContext decodeCtx = new PostingIndexUtils.DecodeContext()) {
                    PostingIndexUtils.decodeKeyToNative(encoded, valuesBuf, decodeCtx, count, encodedSize);
                }
                for (int i = 0; i < count; i++) {
                    Assert.assertEquals(i, Unsafe.getLong(valuesBuf + (long) i * Long.BYTES));
                }

                Assert.assertEquals(0L, AbstractPostingIndexReader.selectFromDeltaBlobForTesting(0, encoded, blockCount, blockCount, encodedSize, 0));
                Assert.assertEquals(32_000_000L, AbstractPostingIndexReader.selectFromDeltaBlobForTesting(0, encoded, blockCount, blockCount, encodedSize, 32_000_000));
                Assert.assertEquals((long) (count - 1), AbstractPostingIndexReader.selectFromDeltaBlobForTesting(0, encoded, blockCount, blockCount, encodedSize, count - 1));
                Assert.assertEquals(Numbers.LONG_NULL, AbstractPostingIndexReader.selectFromDeltaBlobForTesting(0, encoded, blockCount, blockCount, encodedSize, count));
            } finally {
                Unsafe.free(encoded, maxEncodedBytes, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(valuesBuf, valuesBytes, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testSelectFromDeltaBlobRejectsCorruptBounds() throws Exception {
        assertMemoryLeak(() -> {
            final long blobBytes = 256;
            final long blob = Unsafe.malloc(blobBytes, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.setMemory(blob, blobBytes, (byte) 0);
                // 2-block blob: headerSize = 56, block 1 carries 3 deltas at 8 bits (3 bytes) -> 59 bytes total.
                final int blockCount = 2;
                Unsafe.putInt(blob, blockCount);
                final long counts = blob + Integer.BYTES;
                final long firstValues = counts + blockCount;
                final long minDeltas = firstValues + (long) blockCount * Long.BYTES;
                final long bitWidths = minDeltas + (long) blockCount * Long.BYTES;
                final long packedOffsets = bitWidths + blockCount;
                Unsafe.putByte(counts, (byte) PostingIndexUtils.BLOCK_CAPACITY);
                Unsafe.putByte(counts + 1, (byte) 4);
                Unsafe.putLong(firstValues, 10L);
                Unsafe.putLong(firstValues + Long.BYTES, 100L);
                Unsafe.putByte(bitWidths + 1, (byte) 8);
                Unsafe.putLong(packedOffsets + Long.BYTES, 0L);

                Assert.assertEquals(100L, AbstractPostingIndexReader.selectFromDeltaBlobForTesting(0, blob, blockCount, 2, 59, 65));

                Assert.assertEquals(Numbers.LONG_NULL, AbstractPostingIndexReader.selectFromDeltaBlobForTesting(0, blob, 0, 2, blobBytes, 0));
                Assert.assertEquals(Numbers.LONG_NULL, AbstractPostingIndexReader.selectFromDeltaBlobForTesting(0, blob, blockCount, 1, blobBytes, 0));
                Assert.assertEquals(Numbers.LONG_NULL, AbstractPostingIndexReader.selectFromDeltaBlobForTesting(0, blob, PostingIndexUtils.MAX_DELTA_BLOCK_COUNT + 1, Integer.MAX_VALUE, Long.MAX_VALUE, 0));
                Assert.assertEquals(Numbers.LONG_NULL, AbstractPostingIndexReader.selectFromDeltaBlobForTesting(0, blob, blockCount, 2, blobBytes, -1));
                Assert.assertEquals(Numbers.LONG_NULL, AbstractPostingIndexReader.selectFromDeltaBlobForTesting(0, blob, blockCount, 2, 55, 0));
                Assert.assertEquals(Numbers.LONG_NULL, AbstractPostingIndexReader.selectFromDeltaBlobForTesting(0, blob, blockCount, 2, 58, 65));

                Unsafe.putLong(packedOffsets + Long.BYTES, -1L);
                Assert.assertEquals(Numbers.LONG_NULL, AbstractPostingIndexReader.selectFromDeltaBlobForTesting(0, blob, blockCount, 2, blobBytes, 65));

                Unsafe.putLong(packedOffsets + Long.BYTES, 500L);
                Assert.assertEquals(Numbers.LONG_NULL, AbstractPostingIndexReader.selectFromDeltaBlobForTesting(0, blob, blockCount, 2, blobBytes, 65));

                Unsafe.putLong(packedOffsets + Long.BYTES, 0L);
                Unsafe.putByte(bitWidths + 1, (byte) 65);
                Assert.assertEquals(Numbers.LONG_NULL, AbstractPostingIndexReader.selectFromDeltaBlobForTesting(0, blob, blockCount, 2, blobBytes, 65));
            } finally {
                Unsafe.free(blob, blobBytes, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testWalO3CompositeSurvivesOverOneMillionBlocks() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO, "100.0");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX TYPE POSTING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t
                    SELECT 's0'::SYMBOL,
                           CASE WHEN x = 4_000_001 THEN '2026-01-01T00:00:01.000000Z'::TIMESTAMP
                                ELSE '2026-01-01T00:00:00.000000Z'::TIMESTAMP END
                    FROM long_sequence(4_000_001)
                    """);
            drainWalQueue();

            // 32 O3 commits cross the default 16-gen seal threshold twice: seal #1 writes >1M blocks, seal #2 decodes them.
            for (int i = 0; i < 32; i++) {
                execute("INSERT INTO t VALUES ('s0', '2026-01-01T00:00:00.000000Z')");
                drainWalQueue();
            }

            final TableToken token = engine.verifyTableName("t");
            Assert.assertFalse("WAL table must not suspend", engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT count() FROM t WHERE s = 's0'").expectSize().noRandomAccess().returns("count\n4000033\n");
            assertQuery("SELECT ts FROM t WHERE s = 's0' LIMIT 1").timestamp("ts").returns("ts\n2026-01-01T00:00:00.000000Z\n");
            assertQuery("SELECT ts FROM t WHERE s = 's0' LIMIT -1").timestamp("ts").expectSize().returns("ts\n2026-01-01T00:00:01.000000Z\n");
        });
    }

    @Test
    public void testWalSqlSurvivesOverOneMillionBlocks() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX TYPE POSTING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t SELECT 's0'::SYMBOL, '2026-01-01T00:00:00.000000Z'::TIMESTAMP FROM long_sequence(64_000_001)");
            drainWalQueue();

            for (int i = 0; i < 24; i++) {
                execute("INSERT INTO t VALUES ('s0', '2026-01-01T00:00:01.000000Z')");
                drainWalQueue();
            }

            final TableToken token = engine.verifyTableName("t");
            Assert.assertFalse("WAL table must not suspend", engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT count() FROM t WHERE s = 's0'").expectSize().noRandomAccess().returns("count\n64000025\n");
            assertQuery("SELECT ts FROM t WHERE s = 's0' LIMIT 1").timestamp("ts").returns("ts\n2026-01-01T00:00:00.000000Z\n");
            assertQuery("SELECT ts FROM t WHERE s = 's0' LIMIT -1").timestamp("ts").expectSize().returns("ts\n2026-01-01T00:00:01.000000Z\n");
        });
    }

    private static void assertDecodeKeyFails(long blob, long[] dest, String expectedMessage) {
        try {
            PostingIndexUtils.decodeKey(blob, dest);
            Assert.fail("expected CairoException containing: " + expectedMessage);
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
        }
    }

    private static void assertDecodeToNativeFails(
            long blob,
            long dest,
            PostingIndexUtils.DecodeContext dctx,
            int maxValues,
            long encodedSize,
            String expectedMessage
    ) {
        try {
            PostingIndexUtils.decodeKeyToNative(blob, dest, dctx, maxValues, encodedSize);
            Assert.fail("expected CairoException containing: " + expectedMessage);
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
        }
    }
}
