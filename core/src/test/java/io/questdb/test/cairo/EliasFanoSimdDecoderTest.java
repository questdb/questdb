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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.idx.NativeEliasFano;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.std.MemoryTag;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class EliasFanoSimdDecoderTest extends AbstractCairoTest {
    private static final int EF_HEADER_SIZE = 17;

    @Test
    public void testCorruptInputsAndRecovery() throws Exception {
        assertMemoryLeak(() -> {
            final long[] validValues = new long[]{10, 20, 30, 40};
            final long validBlobSize = encodedBlobSize(validValues, 4);
            final long validBlob = Unsafe.malloc(validBlobSize, MemoryTag.NATIVE_DEFAULT);
            final long dest = Unsafe.malloc(4L * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long scratch = Unsafe.malloc(EF_HEADER_SIZE, MemoryTag.NATIVE_DEFAULT);
            try {
                encodeEfWithL(validValues, 4, validBlob);
                final int lowBytes = efLowBytesAligned(validValues.length, 4);
                final int numHighWords = efNumHighWords(validValues, 4);

                // 1. Null srcAddr rejected by both PostingIndexUtils and NativeEliasFano
                assertCriticalThrows(() -> PostingIndexUtils.decodeKeyEFToNative(0, dest, 4), "null");
                assertCriticalThrows(() -> NativeEliasFano.decodeAll(0, dest, 4), "null");

                // 2. Wrong sentinel
                Unsafe.copyMemory(validBlob, scratch, EF_HEADER_SIZE);
                Unsafe.putInt(scratch, 1);
                assertCriticalThrows(() -> PostingIndexUtils.decodeKeyEFToNative(scratch, dest, 4), "invalid EF sentinel");
                assertCriticalThrows(() -> NativeEliasFano.decodeAll(scratch, dest, 4), "invalid EF sentinel");

                // 3. Negative count
                Unsafe.copyMemory(validBlob, scratch, EF_HEADER_SIZE);
                Unsafe.putInt(scratch + 4, -1);
                assertCriticalThrows(() -> PostingIndexUtils.decodeKeyEFToNative(scratch, dest, 4), "EF value count out of range");
                assertCriticalThrows(() -> NativeEliasFano.decodeAll(scratch, dest, 4), "EF value count out of range");

                // 4. Count > maxValues and negative maxValues
                assertCriticalThrows(() -> PostingIndexUtils.decodeKeyEFToNative(validBlob, dest, 3), "EF value count out of range");
                assertCriticalThrows(() -> PostingIndexUtils.decodeKeyEFToNative(validBlob, dest, -1), "EF value count out of range");
                assertCriticalThrows(() -> NativeEliasFano.decodeAll(validBlob, dest, 3), "EF value count out of range");
                assertCriticalThrows(() -> NativeEliasFano.decodeAll(validBlob, dest, -1), "max values");

                // 5. Invalid bitsL > 63
                for (int badL : new int[]{64, 65, 255}) {
                    Unsafe.copyMemory(validBlob, scratch, EF_HEADER_SIZE);
                    Unsafe.putByte(scratch + 8, (byte) badL);
                    assertCriticalThrows(() -> PostingIndexUtils.decodeKeyEFToNative(scratch, dest, 4), "invalid EF bitsL");
                    assertCriticalThrows(() -> NativeEliasFano.decodeAll(scratch, dest, 4), "invalid EF bitsL");
                }

                // 6. Low region overflow (> Integer.MAX_VALUE bytes)
                Unsafe.putInt(scratch, PostingIndexUtils.EF_FORMAT_SENTINEL);
                Unsafe.putInt(scratch + 4, 500_000_000);
                Unsafe.putByte(scratch + 8, (byte) 63);
                Unsafe.putLong(scratch + 9, 1L);
                assertCriticalThrows(() -> PostingIndexUtils.decodeKeyEFToNative(scratch, dest, 500_000_000), "EF low region too large");
                assertCriticalThrows(() -> NativeEliasFano.decodeAll(scratch, dest, 500_000_000), "EF low region too large");

                // 7. High word count overflow (including L == 0 with negative signed Java u)
                for (long badU : new long[]{Long.MAX_VALUE, -1L, Long.MIN_VALUE}) {
                    Unsafe.putInt(scratch, PostingIndexUtils.EF_FORMAT_SENTINEL);
                    Unsafe.putInt(scratch + 4, 1);
                    Unsafe.putByte(scratch + 8, (byte) 0);
                    Unsafe.putLong(scratch + 9, badU);
                    assertCriticalThrows(() -> PostingIndexUtils.decodeKeyEFToNative(scratch, dest, 1), "EF index too large");
                    assertCriticalThrows(() -> NativeEliasFano.decodeAll(scratch, dest, 1), "EF index too large");
                }

                // 8. Null destAddr rejected when n > 0, allowed when n == 0
                assertCriticalThrows(() -> PostingIndexUtils.decodeKeyEFToNative(validBlob, 0, 4), "null");
                assertCriticalThrows(() -> NativeEliasFano.decodeAll(validBlob, 0, 4), "null");

                Unsafe.putInt(scratch, PostingIndexUtils.EF_FORMAT_SENTINEL);
                Unsafe.putInt(scratch + 4, 0);
                Unsafe.putByte(scratch + 8, (byte) 0);
                Unsafe.putLong(scratch + 9, 0L);
                PostingIndexUtils.decodeKeyEFToNative(scratch, 0, 0);
                Assert.assertEquals(0, NativeEliasFano.decodeAll(scratch, 0, 0));

                // 9. Truncated high-bit vector (fewer set bits than header count) -> stops cleanly
                final long sparseBlob = Unsafe.malloc(validBlobSize, MemoryTag.NATIVE_DEFAULT);
                try {
                    Unsafe.copyMemory(validBlob, sparseBlob, validBlobSize);
                    final long highAddr = sparseBlob + EF_HEADER_SIZE + lowBytes;
                    Unsafe.setMemory(highAddr, (long) numHighWords * Long.BYTES, (byte) 0);
                    Unsafe.putLong(highAddr, 1L); // only 1 set bit while header claims 4
                    for (int i = 0; i < 4; i++) {
                        Unsafe.putLong(dest + (long) i * Long.BYTES, 0x7777L);
                    }
                    final int got = NativeEliasFano.decodeAll(sparseBlob, dest, 4);
                    Assert.assertEquals(1, got);
                    Assert.assertEquals(0x7777L, Unsafe.getLong(dest + Long.BYTES));
                } finally {
                    Unsafe.free(sparseBlob, validBlobSize, MemoryTag.NATIVE_DEFAULT);
                }

                // 10. decodeChunk validation: capacity smaller than first non-zero word's popcount,
                // capacity == 0 (non-zero vs all-zero words), L == 0 capacity < chunk_count,
                // no-op boundary calls, and invalid/negative params
                final long lowAddr = validBlob + EF_HEADER_SIZE;
                final long highAddr = lowAddr + lowBytes;
                assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                        lowAddr, lowBytes, highAddr, numHighWords, 4, 4, 0, 0, Integer.MAX_VALUE, dest, 2
                ), "capacity too small");
                assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                        lowAddr, lowBytes, highAddr, numHighWords, 4, 4, 0, 0, Integer.MAX_VALUE, dest, 0
                ), "capacity too small");
                assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                        lowAddr, lowBytes, highAddr, numHighWords, 4, 4, 0, 0, Integer.MAX_VALUE, 0, 0
                ), "capacity too small");

                final long[] l0Values = new long[]{1, 2, 3, 4};
                final long l0BlobSize = encodedBlobSize(l0Values, 0);
                final long l0Blob = Unsafe.malloc(l0BlobSize, MemoryTag.NATIVE_DEFAULT);
                final long zeroHighBytes = 5L * Long.BYTES;
                final long zeroHighAddr = Unsafe.malloc(zeroHighBytes, MemoryTag.NATIVE_DEFAULT);
                try {
                    encodeEfWithL(l0Values, 0, l0Blob);
                    final int l0LowBytes = efLowBytesAligned(l0Values.length, 0);
                    final int l0NumHighWords = efNumHighWords(l0Values, 0);
                    final long l0LowAddr = l0Blob + EF_HEADER_SIZE;
                    final long l0HighAddr = l0LowAddr + l0LowBytes;
                    assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                            l0LowAddr, l0LowBytes, l0HighAddr, l0NumHighWords, 4, 0, 0, 0, Integer.MAX_VALUE, dest, 2
                    ), "capacity too small");
                    assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                            l0LowAddr, l0LowBytes, l0HighAddr, l0NumHighWords, 4, 0, 0, 0, Integer.MAX_VALUE, dest, 0
                    ), "capacity too small");
                    assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                            l0LowAddr, l0LowBytes, l0HighAddr, l0NumHighWords, 4, 0, 0, 0, Integer.MAX_VALUE, 0, 0
                    ), "capacity too small");

                    // capacity == 0 on all-zero high words advances w to end_word with 0 decoded (both L=0 and L=4)
                    Unsafe.setMemory(zeroHighAddr, zeroHighBytes, (byte) 0);
                    for (int bl : new int[]{0, 4}) {
                        final long lp = bl == 0 ? l0LowAddr : lowAddr;
                        final int lb = bl == 0 ? l0LowBytes : lowBytes;
                        final long packedAll = NativeEliasFano.decodeChunk(
                                lp, lb, zeroHighAddr, 5, 4, bl, 0, 0, Integer.MAX_VALUE, 0, 0
                        );
                        Assert.assertEquals(5, NativeEliasFano.unpackNextWordIdx(packedAll));
                        Assert.assertEquals(0, NativeEliasFano.unpackDecodedCount(packedAll));

                        final long packedBounded = NativeEliasFano.decodeChunk(
                                lp, lb, zeroHighAddr, 5, 4, bl, 1, 0, 2, 0, 0
                        );
                        Assert.assertEquals(3, NativeEliasFano.unpackNextWordIdx(packedBounded));
                        Assert.assertEquals(0, NativeEliasFano.unpackDecodedCount(packedBounded));
                    }
                } finally {
                    Unsafe.free(l0Blob, l0BlobSize, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(zeroHighAddr, zeroHighBytes, MemoryTag.NATIVE_DEFAULT);
                }

                // No-op boundary calls: maxWords == 0, startWordIdx == numHighWords, startOutputIdx == totalCount
                final long packedZeroMaxWords = NativeEliasFano.decodeChunk(
                        lowAddr, lowBytes, highAddr, numHighWords, 4, 4, 0, 0, 0, 0, 0
                );
                Assert.assertEquals(0, NativeEliasFano.unpackNextWordIdx(packedZeroMaxWords));
                Assert.assertEquals(0, NativeEliasFano.unpackDecodedCount(packedZeroMaxWords));

                final long packedAtEndWord = NativeEliasFano.decodeChunk(
                        lowAddr, lowBytes, highAddr, numHighWords, 4, 4, numHighWords, 0, Integer.MAX_VALUE, 0, 0
                );
                Assert.assertEquals(numHighWords, NativeEliasFano.unpackNextWordIdx(packedAtEndWord));
                Assert.assertEquals(0, NativeEliasFano.unpackDecodedCount(packedAtEndWord));

                final long packedAtEndOutput = NativeEliasFano.decodeChunk(
                        lowAddr, lowBytes, highAddr, numHighWords, 4, 4, 0, 4, Integer.MAX_VALUE, 0, 0
                );
                Assert.assertEquals(0, NativeEliasFano.unpackNextWordIdx(packedAtEndOutput));
                Assert.assertEquals(0, NativeEliasFano.unpackDecodedCount(packedAtEndOutput));

                assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                        lowAddr, lowBytes - 1, highAddr, numHighWords, 4, 4, 0, 0, Integer.MAX_VALUE, dest, 4
                ), "truncated");
                assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                        lowAddr, -1, highAddr, numHighWords, 4, 4, 0, 0, Integer.MAX_VALUE, dest, 4
                ), "low bytes");
                assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                        lowAddr, lowBytes, highAddr, numHighWords, 4, 4, 0, 0, Integer.MAX_VALUE, dest, -1
                ), "capacity");
                assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                        lowAddr, lowBytes, highAddr, numHighWords, 4, 64, 0, 0, Integer.MAX_VALUE, dest, 4
                ), "invalid EF bitsL");
                assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                        lowAddr, lowBytes, highAddr, numHighWords, 4, 4, numHighWords + 1, 0, Integer.MAX_VALUE, dest, 4
                ), "start word");
                assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                        lowAddr, lowBytes, highAddr, numHighWords, 4, 4, 0, 5, Integer.MAX_VALUE, dest, 4
                ), "start output");
                assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                        0, lowBytes, highAddr, numHighWords, 4, 4, 0, 0, Integer.MAX_VALUE, dest, 4
                ), "null");
                assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                        lowAddr, lowBytes, 0, numHighWords, 4, 4, 0, 0, Integer.MAX_VALUE, dest, 4
                ), "null");
                assertCriticalThrows(() -> NativeEliasFano.decodeChunk(
                        lowAddr, lowBytes, highAddr, numHighWords, 4, 4, 0, 0, -1, dest, 4
                ), "max words");

                // 11. Recovery: subsequent valid decode still succeeds cleanly
                PostingIndexUtils.decodeKeyEFToNative(validBlob, dest, validValues.length);
                for (int i = 0; i < validValues.length; i++) {
                    Assert.assertEquals(validValues[i], Unsafe.getLong(dest + (long) i * Long.BYTES));
                }
            } finally {
                Unsafe.free(validBlob, validBlobSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(dest, 4L * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(scratch, EF_HEADER_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testDecodeAllAndChunkAcrossAllBitWidthsAndSizes() throws Exception {
        assertMemoryLeak(() -> {
            final int[] widths = {
                    0, 1, 2, 3, 4, 5, 7, 8, 9, 13, 15, 16, 17, 21, 24, 25, 26,
                    31, 32, 33, 45, 48, 56, 57, 58, 59, 60, 62, 63
            };
            final int[] sizes = {
                    0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 63, 64, 65, 191, 192, 193, 255, 256, 257, 1000
            };
            final long seed = 0x517C_C1B7_2722_0A95L;
            final Rnd rnd = new Rnd(seed, seed ^ 0x9E37_79B9_7F4A_7C15L);

            for (int bitsL : widths) {
                for (int n : sizes) {
                    final long[] values = new long[n];
                    long acc = 0;
                    final long maxStep = bitsL == 0
                            ? 3L
                            : (bitsL <= 54 ? (1L << bitsL) * 2L : (1L << 54));
                    for (int i = 0; i < n; i++) {
                        final long step = (rnd.nextPositiveLong() % (maxStep + 1));
                        if (acc <= Long.MAX_VALUE - 1 - step) {
                            acc += step;
                        } else {
                            acc = Long.MAX_VALUE - 1;
                        }
                        values[i] = acc;
                    }
                    assertMatchesOracle(values, bitsL, "seed=" + seed + " L=" + bitsL + " n=" + n);
                }
            }
        });
    }

    @Test
    public void testDecodeChunkFwdAndBwdStreamingModes() throws Exception {
        assertMemoryLeak(() -> {
            final int n = 2_053;
            final Rnd rnd = new Rnd(12345L, 67890L);
            final long[] values = new long[n];
            long acc = 0;
            for (int i = 0; i < n; i++) {
                acc += 1L + (rnd.nextPositiveLong() & 0x3FFFL);
                values[i] = acc;
            }

            final int[] widths = {0, 5, 7, 8, 13, 15, 16, 17, 21, 25, 26, 32, 45, 57, 58, 60, 63};
            final int[] capacities = {64, 65, 128, 256, 2048};

            for (int bitsL : widths) {
                final long blobSize = encodedBlobSize(values, bitsL);
                final long blob = Unsafe.malloc(blobSize, MemoryTag.NATIVE_DEFAULT);
                try {
                    encodeEfWithL(values, bitsL, blob);
                    final int lowBytes = efLowBytesAligned(n, bitsL);
                    final int numHighWords = efNumHighWords(values, bitsL);
                    final long lowAddr = blob + EF_HEADER_SIZE;
                    final long highAddr = lowAddr + lowBytes;

                    // FwdReader streaming mode: maxWords = Integer.MAX_VALUE
                    for (int cap : capacities) {
                        final long chunkBuf = Unsafe.malloc((long) cap * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                        try {
                            int wordIdx = 0;
                            int outIdx = 0;
                            while (wordIdx < numHighWords && outIdx < n) {
                                final long packed = NativeEliasFano.decodeChunk(
                                        lowAddr,
                                        lowBytes,
                                        highAddr,
                                        numHighWords,
                                        n,
                                        bitsL,
                                        wordIdx,
                                        outIdx,
                                        Integer.MAX_VALUE,
                                        chunkBuf,
                                        cap
                                );
                                final int nextWord = NativeEliasFano.unpackNextWordIdx(packed);
                                final int count = NativeEliasFano.unpackDecodedCount(packed);
                                Assert.assertTrue("no progress L=" + bitsL + " cap=" + cap, nextWord > wordIdx);
                                Assert.assertTrue(count <= cap);
                                for (int i = 0; i < count; i++) {
                                    Assert.assertEquals(
                                            "fwd mismatch L=" + bitsL + " cap=" + cap + " idx=" + (outIdx + i),
                                            values[outIdx + i],
                                            Unsafe.getLong(chunkBuf + (long) i * Long.BYTES)
                                    );
                                }
                                wordIdx = nextWord;
                                outIdx += count;
                            }
                            Assert.assertEquals("fwd total L=" + bitsL + " cap=" + cap, n, outIdx);
                        } finally {
                            Unsafe.free(chunkBuf, (long) cap * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                        }
                    }

                    // BwdReader streaming mode: maxWords = 1 per high word in reverse order
                    final int[] rankBefore = new int[numHighWords];
                    int rank = 0;
                    for (int w = 0; w < numHighWords; w++) {
                        rankBefore[w] = rank;
                        rank += Long.bitCount(Unsafe.getLong(highAddr + (long) w * Long.BYTES));
                    }
                    final long chunkBuf = Unsafe.malloc(64L * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    try {
                        int expectedIdx = n - 1;
                        for (int w = numHighWords - 1; w >= 0; w--) {
                            final long packed = NativeEliasFano.decodeChunk(
                                    lowAddr,
                                    lowBytes,
                                    highAddr,
                                    numHighWords,
                                    n,
                                    bitsL,
                                    w,
                                    rankBefore[w],
                                    1,
                                    chunkBuf,
                                    64
                            );
                            Assert.assertEquals(w + 1, NativeEliasFano.unpackNextWordIdx(packed));
                            final int count = NativeEliasFano.unpackDecodedCount(packed);
                            for (int i = count - 1; i >= 0; i--) {
                                Assert.assertEquals(
                                        "bwd mismatch L=" + bitsL + " idx=" + expectedIdx,
                                        values[expectedIdx],
                                        Unsafe.getLong(chunkBuf + (long) i * Long.BYTES)
                                );
                                expectedIdx--;
                            }
                        }
                        Assert.assertEquals(-1, expectedIdx);
                    } finally {
                        Unsafe.free(chunkBuf, 64L * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    }
                } finally {
                    Unsafe.free(blob, blobSize, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    @Test
    public void testDistributionsAndStandardEncodeWithAndWithoutRankTrailer() throws Exception {
        assertMemoryLeak(() -> {
            final boolean prevTrailer = PostingIndexUtils.isEfRankTrailerEnabled;
            try {
                // Consecutive (L=0)
                final long[] consecutive = new long[10_000];
                for (int i = 0; i < consecutive.length; i++) {
                    consecutive[i] = i;
                }
                // Constant values (all-ones high words u64::MAX)
                final long[] constant = new long[10_000];
                for (int i = 0; i < constant.length; i++) {
                    constant[i] = 123_456_789L;
                }
                // Sparse clusters with huge gaps
                final long[] clustered = new long[10_000];
                for (int c = 0; c < 100; c++) {
                    final long base = (long) c * 500_000L;
                    for (int j = 0; j < 100; j++) {
                        clustered[c * 100 + j] = base + j;
                    }
                }
                // Extreme 62-bit values
                final long[] extreme = new long[]{
                        0L,
                        1L << 58,
                        (1L << 60) + 999L,
                        (1L << 61) + 0x1234_5678L,
                        Long.MAX_VALUE - 1
                };
                final long[] singleMax = new long[]{Long.MAX_VALUE - 1};

                final long[][] cases = {consecutive, constant, clustered, extreme, singleMax};
                for (boolean ranked : new boolean[]{true, false}) {
                    PostingIndexUtils.isEfRankTrailerEnabled = ranked;
                    for (long[] values : cases) {
                        assertStandardEncodeDecodeRoundTrip(values, "ranked=" + ranked + " n=" + values.length);
                    }
                }
            } finally {
                PostingIndexUtils.isEfRankTrailerEnabled = prevTrailer;
            }
        });
    }

    @Test
    public void testUnalignedSourceAndDestinationAddresses() throws Exception {
        assertMemoryLeak(() -> {
            final int n = 523;
            final Rnd rnd = new Rnd(777L, 888L);
            final long[] values = new long[n];
            long acc = 0;
            for (int i = 0; i < n; i++) {
                acc += 1L + (rnd.nextPositiveLong() & 0x7FFFL);
                values[i] = acc;
            }

            for (int bitsL : new int[]{0, 5, 8, 13, 16, 21, 32, 45, 60, 63}) {
                final long blobSize = encodedBlobSize(values, bitsL);
                final long srcAlloc = Unsafe.malloc(blobSize + 8, MemoryTag.NATIVE_DEFAULT);
                final long dstAlloc = Unsafe.malloc((long) n * Long.BYTES + 8, MemoryTag.NATIVE_DEFAULT);
                try {
                    for (int srcOff = 0; srcOff < 8; srcOff++) {
                        encodeEfWithL(values, bitsL, srcAlloc + srcOff);
                        for (int dstOff : new int[]{0, 1, 3, 5, 7}) {
                            PostingIndexUtils.decodeKeyEFToNative(srcAlloc + srcOff, dstAlloc + dstOff, n);
                            for (int i = 0; i < n; i++) {
                                Assert.assertEquals(
                                        "unaligned mismatch L=" + bitsL + " srcOff=" + srcOff + " dstOff=" + dstOff + " i=" + i,
                                        values[i],
                                        Unsafe.getLong(dstAlloc + dstOff + (long) i * Long.BYTES)
                                );
                            }
                        }
                    }
                } finally {
                    Unsafe.free(srcAlloc, blobSize + 8, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(dstAlloc, (long) n * Long.BYTES + 8, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    private static void assertCriticalThrows(Runnable action, String expectedFragment) {
        try {
            action.run();
            Assert.fail("expected CairoException containing: " + expectedFragment);
        } catch (CairoException e) {
            Assert.assertTrue("expected critical CairoException: " + e.getFlyweightMessage(), e.isCritical());
            TestUtils.assertContains(e.getFlyweightMessage(), expectedFragment);
        }
    }

    private static void assertMatchesOracle(long[] values, int bitsL, String label) {
        final int n = values.length;
        final long blobSize = encodedBlobSize(values, bitsL);
        final long blob = Unsafe.malloc(blobSize, MemoryTag.NATIVE_DEFAULT);
        final long destSize = Math.max(1L, (long) n * Long.BYTES);
        final long dest = Unsafe.malloc(destSize, MemoryTag.NATIVE_DEFAULT);
        try {
            encodeEfWithL(values, bitsL, blob);
            final long[] oracle = new long[n];
            PostingIndexUtils.decodeKeyEF(blob, oracle);
            for (int i = 0; i < n; i++) {
                Assert.assertEquals("oracle mismatch " + label + " i=" + i, values[i], oracle[i]);
            }

            PostingIndexUtils.decodeKeyEFToNative(blob, dest, n);
            for (int i = 0; i < n; i++) {
                Assert.assertEquals(
                        "decodeKeyEFToNative mismatch " + label + " i=" + i,
                        oracle[i],
                        Unsafe.getLong(dest + (long) i * Long.BYTES)
                );
            }

            final int decoded = NativeEliasFano.decodeAll(blob, dest, n);
            Assert.assertEquals("decodeAll count " + label, n, decoded);
            for (int i = 0; i < n; i++) {
                Assert.assertEquals(
                        "decodeAll mismatch " + label + " i=" + i,
                        oracle[i],
                        Unsafe.getLong(dest + (long) i * Long.BYTES)
                );
            }
        } finally {
            Unsafe.free(blob, blobSize, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(dest, destSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void assertStandardEncodeDecodeRoundTrip(long[] values, String label) {
        final int n = values.length;
        final long srcAddr = Unsafe.malloc((long) n * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        final long encMax = PostingIndexUtils.computeMaxEncodedSize(n);
        final long encAddr = Unsafe.malloc(encMax, MemoryTag.NATIVE_DEFAULT);
        final long dstAddr = Unsafe.malloc((long) n * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        try (PostingIndexUtils.EncodeContext ctx = new PostingIndexUtils.EncodeContext()) {
            for (int i = 0; i < n; i++) {
                Unsafe.putLong(srcAddr + (long) i * Long.BYTES, values[i]);
            }
            ctx.ensureCapacity(n);
            final int size = PostingIndexUtils.encodeKeyEF(srcAddr, n, encAddr, ctx);
            Assert.assertTrue(size > 0);
            Assert.assertEquals(PostingIndexUtils.EF_FORMAT_SENTINEL, Unsafe.getInt(encAddr));

            final long[] oracle = new long[n];
            PostingIndexUtils.decodeKeyEF(encAddr, oracle);
            PostingIndexUtils.decodeKeyEFToNative(encAddr, dstAddr, n);
            for (int i = 0; i < n; i++) {
                Assert.assertEquals(label + " oracle at " + i, values[i], oracle[i]);
                Assert.assertEquals(label + " native at " + i, values[i], Unsafe.getLong(dstAddr + (long) i * Long.BYTES));
            }
        } finally {
            Unsafe.free(srcAddr, (long) n * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(encAddr, encMax, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(dstAddr, (long) n * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static int efLowBytesAligned(int n, int bitsL) {
        return (int) ((((long) n * bitsL + 63L) >>> 6) << 3);
    }

    private static int efNumHighWords(long[] values, int bitsL) {
        final int n = values.length;
        final long u = n == 0 ? 0L : values[n - 1] + 1L;
        return (int) ((n + (u >>> bitsL) + 63L) >>> 6);
    }

    private static void encodeEfWithL(long[] values, int bitsL, long destAddr) {
        final int n = values.length;
        final long u = n == 0 ? 0L : values[n - 1] + 1L;
        final int lowBytes = efLowBytesAligned(n, bitsL);
        final int numHighWords = efNumHighWords(values, bitsL);
        final long totalBytes = EF_HEADER_SIZE + (long) lowBytes + (long) numHighWords * Long.BYTES;
        Unsafe.setMemory(destAddr, totalBytes, (byte) 0);

        Unsafe.putInt(destAddr, PostingIndexUtils.EF_FORMAT_SENTINEL);
        Unsafe.putInt(destAddr + 4, n);
        Unsafe.putByte(destAddr + 8, (byte) bitsL);
        Unsafe.putLong(destAddr + 9, u);

        final long lowStart = destAddr + EF_HEADER_SIZE;
        if (bitsL > 0) {
            final long lowMask = (1L << bitsL) - 1L;
            for (int i = 0; i < n; i++) {
                final long lo = values[i] & lowMask;
                final long bitPos = (long) i * bitsL;
                final long wordAddr = lowStart + ((bitPos >>> 6) << 3);
                final int bitOff = (int) (bitPos & 63);
                Unsafe.putLong(wordAddr, Unsafe.getLong(wordAddr) | (lo << bitOff));
                if (bitOff + bitsL > 64) {
                    Unsafe.putLong(wordAddr + 8, Unsafe.getLong(wordAddr + 8) | (lo >>> (64 - bitOff)));
                }
            }
        }

        final long highStart = lowStart + lowBytes;
        long bitPos = 0;
        long prevHigh = 0;
        for (int i = 0; i < n; i++) {
            final long high = values[i] >>> bitsL;
            bitPos += (high - prevHigh);
            final long wordAddr = highStart + ((bitPos >>> 6) << 3);
            Unsafe.putLong(wordAddr, Unsafe.getLong(wordAddr) | (1L << (bitPos & 63)));
            bitPos++;
            prevHigh = high;
        }
    }

    private static long encodedBlobSize(long[] values, int bitsL) {
        return EF_HEADER_SIZE
                + (long) efLowBytesAligned(values.length, bitsL)
                + (long) efNumHighWords(values, bitsL) * Long.BYTES;
    }
}
