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

package io.questdb.test.log;

import io.questdb.log.HeapLogRecordUtf8Sink;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecordUtf8Sink;
import io.questdb.std.MemoryTag;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

public class HeapLogRecordUtf8SinkTest {
    private static final Log LOG = LogFactory.getLog(HeapLogRecordUtf8SinkTest.class);
    // 1, 2, 3 and 4-byte UTF-8 characters
    private static final String[] CHARS = {"a", "Z", "7", " ", "\u03c0", "\u00e9", "\u20ac", "\u4e2d", "\ud83d\ude00"};

    @Test
    public void testCopyFromReplacesSlotContents() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int capacity = 64;
            final long slotPtr = Unsafe.malloc(capacity, MemoryTag.NATIVE_DEFAULT);
            try {
                final LogRecordUtf8Sink slot = new LogRecordUtf8Sink(slotPtr, capacity);
                slot.put("previous record, longer than the next one");

                final HeapLogRecordUtf8Sink staging = new HeapLogRecordUtf8Sink(capacity);
                staging.of(capacity);
                staging.put("next \u03c0 record").putEOL();

                slot.copyFrom(staging);
                Assert.assertEquals(staging.size(), slot.size());
                Assert.assertEquals(staging.toString(), slot.toString());
                Assert.assertEquals(capacity, slot.capacity());
            } finally {
                Unsafe.free(slotPtr, capacity, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testLongAsciiCharSequencePutNearCapacity() {
        final int capacity = 64;
        final int payloadMax = capacity - LogRecordUtf8Sink.EOL_LENGTH;
        final HeapLogRecordUtf8Sink sink = new HeapLogRecordUtf8Sink(capacity);

        // Null CharSequence is a no-op.
        sink.of(capacity);
        sink.put((CharSequence) null);
        Assert.assertEquals(0, sink.size());

        // Length > payloadMax / 3 exercises the direct fast-loop + 4-byte tail path.
        final String exactFit = "a".repeat(payloadMax);
        sink.of(capacity);
        sink.put(exactFit);
        Assert.assertEquals(exactFit, sink.toString());

        // Overflow by 1 ASCII char truncates cleanly at payloadMax.
        final String oneOver = "b".repeat(payloadMax + 1);
        sink.of(capacity);
        sink.put(oneOver);
        Assert.assertEquals("b".repeat(payloadMax), sink.toString());

        // Multi-byte UTF-8 straddling the 4-byte boundary stops cleanly without partial bytes.
        final String prefix = "c".repeat(payloadMax - 2);
        sink.of(capacity);
        sink.put(prefix + "\u20ac!"); // EUR sign is 3 UTF-8 bytes, does not fit in 2 bytes
        Assert.assertEquals(prefix, sink.toString());
        Assert.assertTrue(Utf8s.validateUtf8(sink) > -1);

        // Oversized input must stop reading once isDone latches (O(min(N, rem)), not O(N)).
        final int[] charAtCalls = new int[1];
        final CharSequence oversized = new CharSequence() {
            @Override
            public char charAt(int index) {
                charAtCalls[0]++;
                return 'z';
            }

            @Override
            public int length() {
                return 10_000;
            }

            @Override
            public @NotNull CharSequence subSequence(int start, int end) {
                throw new UnsupportedOperationException();
            }
        };
        sink.of(capacity);
        sink.put(oversized);
        Assert.assertEquals(payloadMax, sink.size());
        Assert.assertEquals(payloadMax + 1, charAtCalls[0]);
    }

    @Test
    public void testOfLimitsRecordWithoutGrowing() {
        final HeapLogRecordUtf8Sink staging = new HeapLogRecordUtf8Sink(16);
        Assert.assertEquals(16, staging.capacity());

        // a smaller slot limits the record to the slot size
        staging.of(8);
        Assert.assertEquals(8, staging.capacity());
        staging.put("0123456789");
        Assert.assertEquals(8 - LogRecordUtf8Sink.EOL_LENGTH, staging.size());

        // a larger slot caps the record at the buffer size
        staging.of(32);
        Assert.assertEquals(16, staging.capacity());
        Assert.assertEquals(0, staging.size());
        staging.put("0123456789abcdefghij");
        Assert.assertEquals(16 - LogRecordUtf8Sink.EOL_LENGTH, staging.size());
        staging.putEOL();
        Assert.assertEquals(16, staging.size());
    }

    @Test
    public void testPutSafeMatchesUtf8sPutSafeAndIsBounded() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final int maxCapacity = 96;
            final long nativePtr = Unsafe.malloc(maxCapacity, MemoryTag.NATIVE_DEFAULT);
            final long srcPtr = Unsafe.malloc(maxCapacity * 4L, MemoryTag.NATIVE_DEFAULT);
            final byte[] sampleBytes = new byte[]{
                    0x00, 0x09, 0x0A, 0x0D, 0x1F, ' ', 'a', 'Z', '~', 0x7F,
                    (byte) 0x80, (byte) 0xC0, (byte) 0xC3, (byte) 0xA9, (byte) 0xE2, (byte) 0x82, (byte) 0xAC,
                    (byte) 0xED, (byte) 0xA0, (byte) 0x80, (byte) 0xF0, (byte) 0x9F, (byte) 0x98, (byte) 0x80,
                    (byte) 0xFF
            };
            try {
                final HeapLogRecordUtf8Sink heap = new HeapLogRecordUtf8Sink(maxCapacity);
                final DirectUtf8String dus = new DirectUtf8String();
                for (int iteration = 0; iteration < 5_000; iteration++) {
                    final int capacity = 4 + rnd.nextInt(maxCapacity - 4);
                    final LogRecordUtf8Sink expected = new LogRecordUtf8Sink(nativePtr, capacity);
                    heap.of(capacity);

                    final int opCount = 1 + rnd.nextInt(4);
                    for (int op = 0; op < opCount; op++) {
                        final int len = rnd.nextInt(40);
                        final byte[] bytes = new byte[len];
                        for (int i = 0; i < len; i++) {
                            final byte b = sampleBytes[rnd.nextInt(sampleBytes.length)];
                            bytes[i] = b;
                            Unsafe.putByte(srcPtr + i, b);
                        }
                        switch (rnd.nextInt(3)) {
                            case 0 -> {
                                Utf8s.putSafe(srcPtr, srcPtr + len, expected);
                                heap.putSafe(srcPtr, srcPtr + len);
                            }
                            case 1 -> {
                                dus.of(srcPtr, srcPtr + len);
                                Utf8s.putSafe(dus, expected);
                                heap.putSafe(dus);
                            }
                            default -> {
                                final Utf8String seq = new Utf8String(bytes, false);
                                Utf8s.putSafe(seq, expected);
                                heap.putSafe(seq);
                            }
                        }
                        assertSameBytes(expected, heap, iteration);
                    }
                    expected.putEOL();
                    heap.putEOL();
                    assertSameBytes(expected, heap, iteration);
                    Assert.assertTrue(Utf8s.validateUtf8(heap) > -1);
                }

                // Deterministic 4-byte UTF-8 boundary-straddle checks across all remaining-byte offsets (0..4):
                // pins both fastLimit = limit - EOL_LENGTH - 4 (valid 4-byte UTF-8 overflowing at left==3
                // followed by printable ASCII must latch isDone rather than writing the ASCII byte) and
                // maxRead = rem + 4L (4-byte UTF-8 starting at rem - 1 must not be truncated mid-sequence).
                final byte[] emojiTail = new byte[]{
                        (byte) 0xF0, (byte) 0x9F, (byte) 0x98, (byte) 0x80, 'Z', 'Y', 'X', 'W'
                };
                final int boundaryCap = 24;
                final int boundaryPayloadMax = boundaryCap - LogRecordUtf8Sink.EOL_LENGTH;
                for (int rem = 0; rem <= 5; rem++) {
                    final int prefixLen = boundaryPayloadMax - rem;
                    final byte[] input = new byte[prefixLen + emojiTail.length];
                    for (int i = 0; i < prefixLen; i++) {
                        input[i] = 'a';
                    }
                    System.arraycopy(emojiTail, 0, input, prefixLen, emojiTail.length);
                    for (int i = 0; i < input.length; i++) {
                        Unsafe.putByte(srcPtr + i, input[i]);
                    }
                    final LogRecordUtf8Sink expected = new LogRecordUtf8Sink(nativePtr, boundaryCap);
                    // Direct (long, long)
                    Utf8s.putSafe(srcPtr, srcPtr + input.length, expected);
                    heap.of(boundaryCap);
                    heap.putSafe(srcPtr, srcPtr + input.length);
                    assertSameBytes(expected, heap, rem);
                    // DirectUtf8Sequence
                    expected.clear();
                    dus.of(srcPtr, srcPtr + input.length);
                    Utf8s.putSafe(dus, expected);
                    heap.of(boundaryCap);
                    heap.putSafe(dus);
                    assertSameBytes(expected, heap, rem);
                    // Heap Utf8Sequence
                    expected.clear();
                    final Utf8String heapInput = new Utf8String(input, false);
                    Utf8s.putSafe(heapInput, expected);
                    heap.of(boundaryCap);
                    heap.putSafe(heapInput);
                    assertSameBytes(expected, heap, rem);
                }

                // Oversized printable ASCII, control, and invalid-byte Utf8Sequences must stop reading
                // once capacity / isDone is reached (O(min(N, capacity)), never O(N)).
                final int cap = 64;
                final int payloadMax = cap - LogRecordUtf8Sink.EOL_LENGTH;
                final byte[] fillBytes = new byte[]{'a', '\n', (byte) 0xFF};
                final int[] maxAllowedReads = new int[]{payloadMax + 1, (payloadMax / 4) + 2, payloadMax + 4};
                for (int fIdx = 0; fIdx < fillBytes.length; fIdx++) {
                    final byte fillByte = fillBytes[fIdx];
                    final int[] byteAtCalls = new int[1];
                    final Utf8Sequence oversized = new Utf8Sequence() {
                        @Override
                        public @NotNull CharSequence asAsciiCharSequence() {
                            throw new UnsupportedOperationException();
                        }

                        @Override
                        public byte byteAt(int index) {
                            byteAtCalls[0]++;
                            return fillByte;
                        }

                        @Override
                        public int size() {
                            return 100_000;
                        }
                    };
                    heap.of(cap);
                    heap.putSafe(oversized);
                    Assert.assertTrue(
                            "expected 1.." + maxAllowedReads[fIdx] + " reads for fill=" + fillByte + ", got " + byteAtCalls[0],
                            byteAtCalls[0] > 0 && byteAtCalls[0] <= maxAllowedReads[fIdx]
                    );
                    Assert.assertTrue("expected non-empty staged output", heap.size() > 0);
                    Assert.assertTrue(Utf8s.validateUtf8(heap) > -1);

                    // Once isDone has latched, a subsequent putSafe must perform zero reads.
                    byteAtCalls[0] = 0;
                    heap.putSafe(oversized);
                    Assert.assertEquals("putSafe must not read after isDone", 0, byteAtCalls[0]);
                }

                // Oversized direct buffer through putSafe(long, long) and putSafe(DirectUtf8Sequence).
                final int largeLen = 4096;
                final long largePtr = Unsafe.malloc(largeLen, MemoryTag.NATIVE_DEFAULT);
                try {
                    for (int i = 0; i < largeLen; i++) {
                        Unsafe.putByte(largePtr + i, (i & 1) == 0 ? (byte) 'a' : (byte) 0xFF);
                    }
                    final LogRecordUtf8Sink expected = new LogRecordUtf8Sink(nativePtr, cap);
                    Utf8s.putSafe(largePtr, largePtr + largeLen, expected);
                    heap.of(cap);
                    heap.putSafe(largePtr, largePtr + largeLen);
                    assertSameBytes(expected, heap, 0);
                    heap.of(cap);
                    dus.of(largePtr, largePtr + largeLen);
                    heap.putSafe(dus);
                    assertSameBytes(expected, heap, 1);
                } finally {
                    Unsafe.free(largePtr, largeLen, MemoryTag.NATIVE_DEFAULT);
                }

                // Null and empty inputs are no-ops.
                heap.of(cap);
                heap.putSafe((Utf8Sequence) null);
                heap.putSafe(srcPtr, srcPtr);
                Assert.assertEquals(0, heap.size());
            } finally {
                Unsafe.free(nativePtr, maxCapacity, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(srcPtr, maxCapacity * 4L, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testTruncationMatchesNativeRecord() throws Exception {
        // HeapLogRecordUtf8Sink stages records for the log ring, so its truncation
        // must produce the exact bytes that LogRecordUtf8Sink produces.
        TestUtils.assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final int maxCapacity = 96;
            final long nativePtr = Unsafe.malloc(maxCapacity, MemoryTag.NATIVE_DEFAULT);
            final long srcPtr = Unsafe.malloc(maxCapacity * 4L, MemoryTag.NATIVE_DEFAULT);
            try {
                final HeapLogRecordUtf8Sink heap = new HeapLogRecordUtf8Sink(maxCapacity);
                final StringSink text = new StringSink();
                for (int iteration = 0; iteration < 10_000; iteration++) {
                    final int capacity = 4 + rnd.nextInt(maxCapacity - 4);
                    final LogRecordUtf8Sink expected = new LogRecordUtf8Sink(nativePtr, capacity);
                    heap.of(capacity);

                    final int opCount = 1 + rnd.nextInt(6);
                    for (int op = 0; op < opCount; op++) {
                        text.clear();
                        final int charCount = rnd.nextInt(24);
                        for (int i = 0; i < charCount; i++) {
                            text.put(CHARS[rnd.nextInt(CHARS.length)]);
                        }
                        final String str = text.toString();
                        switch (rnd.nextInt(6)) {
                            case 0 -> {
                                expected.put(str);
                                heap.put(str);
                            }
                            case 4 -> {
                                // ASCII only
                                final String ascii = str.replaceAll("[^\\x00-\\x7f]", "x");
                                expected.putAscii(ascii);
                                heap.putAscii(ascii);
                            }
                            case 5 -> {
                                final int lo = str.isEmpty() ? 0 : rnd.nextInt(str.length());
                                final int hi = lo + rnd.nextInt(str.length() - lo + 1);
                                expected.put(str, lo, hi);
                                heap.put(str, lo, hi);
                            }
                            case 1 -> {
                                final Utf8String utf8 = new Utf8String(str);
                                expected.put(utf8);
                                heap.put(utf8);
                            }
                            case 2 -> {
                                final byte[] bytes = str.getBytes(StandardCharsets.UTF_8);
                                for (int i = 0; i < bytes.length; i++) {
                                    Unsafe.putByte(srcPtr + i, bytes[i]);
                                }
                                expected.putNonAscii(srcPtr, srcPtr + bytes.length);
                                heap.putNonAscii(srcPtr, srcPtr + bytes.length);
                            }
                            default -> {
                                final long value = rnd.nextLong();
                                expected.put(value);
                                heap.put(value);
                            }
                        }
                        assertSameBytes(expected, heap, iteration);
                    }
                    expected.putEOL();
                    heap.putEOL();
                    assertSameBytes(expected, heap, iteration);
                    Assert.assertTrue(Utf8s.validateUtf8(heap) > -1);
                }
            } finally {
                Unsafe.free(nativePtr, maxCapacity, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(srcPtr, maxCapacity * 4L, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testTruncationStopsAfterMultiByteOverflowForAllPutMethods() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int capacity = 16;
            final int payloadMax = capacity - LogRecordUtf8Sink.EOL_LENGTH;
            final long nativePtr = Unsafe.malloc(capacity, MemoryTag.NATIVE_DEFAULT);
            final long tailPtr = Unsafe.malloc(4, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.putByte(tailPtr, (byte) 'x');
                final String prefix = "a".repeat(payloadMax - 2);
                final Utf8String shortUtf8 = new Utf8String("xy");

                // 3-byte EUR sign does not fit in remaining 2 bytes, setting isDone/done = true.
                // Both sinks must ignore subsequent short put(Utf8Sequence), putNonAscii,
                // put(CharSequence), and putAscii calls rather than writing into the remaining 2 bytes.
                final HeapLogRecordUtf8Sink heap = new HeapLogRecordUtf8Sink(capacity);
                final LogRecordUtf8Sink nativeSink = new LogRecordUtf8Sink(nativePtr, capacity);
                heap.of(capacity);

                heap.put(prefix).put("\u20ac").put(shortUtf8).putNonAscii(tailPtr, tailPtr + 1).put("z").putAscii("w");
                heap.putSafe(shortUtf8);
                heap.putSafe(tailPtr, tailPtr + 1);
                nativeSink.put(prefix).put("\u20ac").put(shortUtf8).putNonAscii(tailPtr, tailPtr + 1).put("z").putAscii("w");

                Assert.assertEquals(prefix, heap.toString());
                Assert.assertEquals(prefix, nativeSink.toString());
                assertSameBytes(nativeSink, heap, 0);
            } finally {
                Unsafe.free(nativePtr, capacity, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(tailPtr, 4, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static void assertSameBytes(LogRecordUtf8Sink expected, HeapLogRecordUtf8Sink actual, int iteration) {
        Assert.assertEquals("iteration " + iteration, expected.toString(), actual.toString());
        Assert.assertEquals("iteration " + iteration, expected.size(), actual.size());
        for (int i = 0, n = expected.size(); i < n; i++) {
            Assert.assertEquals("iteration " + iteration + ", byte " + i, expected.byteAt(i), actual.byteAt(i));
        }
    }
}
