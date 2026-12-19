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

package io.questdb.test.std;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DedupColumnCommitAddresses;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriterSegmentCopyInfo;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.cairo.vm.MemoryCMARWImpl;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.network.Net;
import io.questdb.std.Chars;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongHashSet;
import io.questdb.std.LongIntHashMap;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.util.Arrays;

import static io.questdb.std.Vect.BIN_SEARCH_SCAN_DOWN;
import static io.questdb.std.Vect.BIN_SEARCH_SCAN_UP;

public class VectFuzzTest {
    @ClassRule
    public static final TemporaryFolder temp = new TemporaryFolder();
    private Rnd rnd = new Rnd();

    @Before
    public void setUp() {
        rnd.reset();
    }

    @Test
    public void testAggregateBoundary() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            abstract class TestCase {
                final long sizeBytes;

                TestCase(long sizeBytes) {
                    this.sizeBytes = sizeBytes;
                }

                abstract void run(long ptr, long count, long countPtr);
            }

            final int nMax = 1024;
            final TestCase[] testCases = new TestCase[]{
                    new TestCase(Short.BYTES) {
                        @Override
                        void run(long ptr, long count, long countPtr) {
                            if (count == 0) {
                                Assert.assertEquals("short sum, count: 0", Numbers.LONG_NULL, Vect.sumShort(ptr, 0));
                                Assert.assertEquals("short min, count: 0", Numbers.INT_NULL, Vect.minShort(ptr, 0));
                                Assert.assertEquals("short max, count: 0", Numbers.INT_NULL, Vect.maxShort(ptr, 0));
                            } else {
                                Assert.assertEquals("short sum, count: " + count, 0, Vect.sumShort(ptr, count));
                                Assert.assertEquals("short min, count: " + count, 0, Vect.minShort(ptr, count));
                                Assert.assertEquals("short max, count: " + count, 0, Vect.maxShort(ptr, count));
                            }
                        }
                    },
                    new TestCase(Integer.BYTES) {
                        @Override
                        void run(long ptr, long count, long countPtr) {
                            if (count == 0) {
                                Assert.assertEquals("int sum, count: 0", Numbers.LONG_NULL, Vect.sumInt(ptr, 0));
                                Assert.assertEquals("int sum acc, count: 0", Double.NaN, Vect.sumIntAcc(ptr, 0, countPtr), 0.001);
                                Assert.assertEquals("int min, count: 0", Numbers.INT_NULL, Vect.minInt(ptr, 0));
                                Assert.assertEquals("int max, count: 0", Numbers.INT_NULL, Vect.maxInt(ptr, 0));
                                Assert.assertEquals("int count, count: 0", 0, Vect.countInt(ptr, 0));
                                Assert.assertEquals("int min max count, count: 0", 0, Vect.minMaxCountInt(ptr, 0, countPtr));
                                Assert.assertEquals("int min max count min, count: 0", Numbers.INT_NULL, Unsafe.getInt(countPtr));
                                Assert.assertEquals("int min max count max, count: 0", Numbers.INT_NULL, Unsafe.getInt(countPtr + Integer.BYTES));
                            } else {
                                Assert.assertEquals("int sum, count: " + count, 0, Vect.sumInt(ptr, count));
                                Assert.assertEquals("int sum acc, count: " + count, 0, Vect.sumIntAcc(ptr, count, countPtr), 0.001);
                                Assert.assertEquals("int min, count: " + count, 0, Vect.minInt(ptr, count));
                                Assert.assertEquals("int max, count: " + count, 0, Vect.maxInt(ptr, count));
                                Assert.assertEquals("int count, count: " + count, count, Vect.countInt(ptr, count));
                                Assert.assertEquals("int min max count, count: " + count, count, Vect.minMaxCountInt(ptr, count, countPtr));
                                Assert.assertEquals("int min max count min, count: " + count, 0, Unsafe.getInt(countPtr));
                                Assert.assertEquals("int min max count max, count: " + count, 0, Unsafe.getInt(countPtr + Integer.BYTES));
                            }
                        }
                    },
                    new TestCase(Long.BYTES) {
                        @Override
                        void run(long ptr, long count, long countPtr) {
                            if (count == 0) {
                                Assert.assertEquals("long sum, count: 0", Numbers.LONG_NULL, Vect.sumLong(ptr, 0));
                                Assert.assertEquals("long sum acc, count: 0", Double.NaN, Vect.sumLongAcc(ptr, 0, countPtr), 0.001);
                                Assert.assertEquals("long min, count: 0", Numbers.LONG_NULL, Vect.minLong(ptr, 0));
                                Assert.assertEquals("long max, count: 0", Numbers.LONG_NULL, Vect.maxLong(ptr, 0));
                                Assert.assertEquals("long count, count: 0", 0, Vect.countLong(ptr, 0));
                            } else {
                                Assert.assertEquals("long sum, count: " + count, 0, Vect.sumLong(ptr, count));
                                Assert.assertEquals("long sum acc, count: " + count, 0, Vect.sumLongAcc(ptr, count, countPtr), 0.001);
                                Assert.assertEquals("long min, count: " + count, 0, Vect.minLong(ptr, count));
                                Assert.assertEquals("long max, count: " + count, 0, Vect.maxLong(ptr, count));
                                Assert.assertEquals("long count, count: " + count, count, Vect.countLong(ptr, count));
                            }
                        }
                    },
                    new TestCase(Double.BYTES) {
                        @Override
                        void run(long ptr, long count, long countPtr) {
                            if (count == 0) {
                                Assert.assertTrue("double sum, count: 0", Double.isNaN(Vect.sumDouble(ptr, 0)));
                                Assert.assertTrue("double sum acc, count: 0", Double.isNaN(Vect.sumDoubleAcc(ptr, 0, countPtr)));
                                Assert.assertTrue("double Kahan sum, count: 0", Double.isNaN(Vect.sumDoubleKahan(ptr, 0)));
                                Assert.assertTrue("double Neumaier sum, count: 0", Double.isNaN(Vect.sumDoubleNeumaier(ptr, 0, countPtr)));
                                Assert.assertTrue("double min, count: 0", Double.isNaN(Vect.minDouble(ptr, 0)));
                                Assert.assertTrue("double max, count: 0", Double.isNaN(Vect.maxDouble(ptr, 0)));
                                Assert.assertEquals("double count, count: 0", 0, Vect.countDouble(ptr, 0));
                            } else {
                                Assert.assertEquals("double sum, count: " + count, 0.0, Vect.sumDouble(ptr, count), 0.001);
                                Assert.assertEquals("double sum acc, count: " + count, 0.0, Vect.sumDoubleAcc(ptr, count, countPtr), 0.001);
                                Assert.assertEquals("double Kahan sum, count: " + count, 0.0, Vect.sumDoubleKahan(ptr, count), 0.001);
                                Assert.assertEquals("double Neumaier sum, count: " + count, 0.0, Vect.sumDoubleNeumaier(ptr, count, countPtr), 0.001);
                                Assert.assertEquals("double min, count: " + count, 0.0, Vect.minDouble(ptr, count), 0.001);
                                Assert.assertEquals("double max, count: " + count, 0.0, Vect.maxDouble(ptr, count), 0.001);
                                Assert.assertEquals("double count, count: " + count, count, Vect.countDouble(ptr, count));
                            }
                        }
                    }
            };

            for (TestCase testCase : testCases) {
                for (int i = 0; i < nMax; i++) {
                    final long size = i * testCase.sizeBytes;
                    final long ptr = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
                    final long countPtr = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    Vect.memset(ptr, size, 0);
                    try {
                        testCase.run(ptr, i, countPtr);
                    } finally {
                        Unsafe.free(ptr, size, MemoryTag.NATIVE_DEFAULT);
                        Unsafe.free(countPtr, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            }
        });
    }

    @Test
    public void testCompensatedSumsSkipInfinity() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int maxCount = 40;
            final long size = maxCount * (long) Double.BYTES;
            final long ptr = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
            final long cPtr = Unsafe.malloc(Double.BYTES, MemoryTag.NATIVE_DEFAULT);
            final double[] notFinite = {Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.NaN};
            try {
                for (int count = 1; count <= maxCount; count++) {
                    double sum = Double.NaN;
                    for (int i = 0; i < count; i++) {
                        final boolean isFinite = i % 4 == 3;
                        final double value = isFinite ? i : notFinite[i % 4];
                        Unsafe.putDouble(ptr + i * (long) Double.BYTES, value);
                        if (isFinite) {
                            sum = Double.isNaN(sum) ? value : sum + value;
                        }
                    }
                    Assert.assertEquals("Kahan, count: " + count, sum, Vect.sumDoubleKahan(ptr, count), 0);
                    final double neumaier = Vect.sumDoubleNeumaier(ptr, count, cPtr);
                    Assert.assertEquals("Neumaier, count: " + count, sum, neumaier + Unsafe.getDouble(cPtr), 0);
                }
            } finally {
                Unsafe.free(ptr, size, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(cPtr, Double.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testMinMaxDoubleSkipInfinity() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int maxCount = 40;
            final long size = maxCount * (long) Double.BYTES;
            final long ptr = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
            final double[] notFinite = {Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.NaN};
            try {
                // The lengths cover the SIMD body and the scalar tail, and the signs put each extreme in either.
                for (int sign : new int[]{1, -1}) {
                    for (int count = 1; count <= maxCount; count++) {
                        double min = Double.NaN;
                        double max = Double.NaN;
                        for (int i = 0; i < count; i++) {
                            final boolean isFinite = i % 4 == 3;
                            final double value = isFinite ? sign * i : notFinite[i % 4];
                            Unsafe.putDouble(ptr + i * (long) Double.BYTES, value);
                            if (isFinite) {
                                min = Double.isNaN(min) || value < min ? value : min;
                                max = Double.isNaN(max) || value > max ? value : max;
                            }
                        }
                        Assert.assertEquals("min, count: " + count, min, Vect.minDouble(ptr, count), 0);
                        Assert.assertEquals("max, count: " + count, max, Vect.maxDouble(ptr, count), 0);
                    }
                }
            } finally {
                Unsafe.free(ptr, size, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testBinarySearchIndexT() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int count = 1000;
            final int size = count * 2 * Long.BYTES;
            final long addr = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);

            try {
                // 0,0,0,2,2,2,4,4,4 ...
                for (int i = 0; i < count; i++) {
                    long value = (i / 3) * 2;
                    Unsafe.putLong(addr + i * 2 * Long.BYTES, value);
                }

                // Existing
                Assert.assertEquals(2, Vect.binarySearchIndexT(addr, 0, 0, count - 1, BIN_SEARCH_SCAN_DOWN));
                Assert.assertEquals(0, Vect.binarySearchIndexT(addr, 0, 0, count - 1, BIN_SEARCH_SCAN_UP));

                // Non-existing
                Assert.assertEquals(3, -Vect.binarySearchIndexT(addr, 1, 0, count - 1, BIN_SEARCH_SCAN_DOWN) - 1);
                Assert.assertEquals(3, -Vect.binarySearchIndexT(addr, 1, 0, count - 1, BIN_SEARCH_SCAN_UP) - 1);

                // Generalize
                for (int i = 0; i < count / 3; i++) {
                    int existingValue = i * 2;
                    Assert.assertEquals(i * 3 + 2, Vect.binarySearchIndexT(addr, existingValue, 0, count - 1, BIN_SEARCH_SCAN_DOWN));
                    Assert.assertEquals(i * 3, Vect.binarySearchIndexT(addr, existingValue, 0, count - 1, BIN_SEARCH_SCAN_UP));

                    int nonExisting = i * 2 + 1;
                    Assert.assertEquals(i * 3 + 3, -Vect.binarySearchIndexT(addr, nonExisting, 0, count - 1, BIN_SEARCH_SCAN_DOWN) - 1);
                    Assert.assertEquals(i * 3 + 3, -Vect.binarySearchIndexT(addr, nonExisting, 0, count - 1, BIN_SEARCH_SCAN_UP) - 1);
                }
            } finally {
                Unsafe.free(addr, size, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testBoundedBinarySearchIndexT() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int count = 1000;
            final int size = count * 2 * Long.BYTES;
            final long addr = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);

            try {
                // 0,0,0,2,2,2,4,4,4 ...
                for (int i = 0; i < count; i++) {
                    long value = (i / 3) * 2;
                    Unsafe.putLong(addr + i * 2 * Long.BYTES, value);
                }

                // Existing
                Assert.assertEquals(2, Vect.boundedBinarySearchIndexT(addr, 0, 0, count - 1, BIN_SEARCH_SCAN_DOWN));
                Assert.assertEquals(0, Vect.boundedBinarySearchIndexT(addr, 0, 0, count - 1, BIN_SEARCH_SCAN_UP));

                // Non-existing
                Assert.assertEquals(2, Vect.boundedBinarySearchIndexT(addr, 1, 0, count - 1, BIN_SEARCH_SCAN_DOWN));
                Assert.assertEquals(2, Vect.boundedBinarySearchIndexT(addr, 1, 0, count - 1, BIN_SEARCH_SCAN_UP));

                // Generalize
                for (int i = 0; i < count / 3; i++) {
                    int existingValue = i * 2;
                    Assert.assertEquals(i * 3 + 2, Vect.boundedBinarySearchIndexT(addr, existingValue, 0, count - 1, BIN_SEARCH_SCAN_DOWN));
                    Assert.assertEquals(i * 3, Vect.boundedBinarySearchIndexT(addr, existingValue, 0, count - 1, BIN_SEARCH_SCAN_UP));

                    int nonExisting = i * 2 + 1;
                    Assert.assertEquals(i * 3 + 2, Vect.boundedBinarySearchIndexT(addr, nonExisting, 0, count - 1, BIN_SEARCH_SCAN_DOWN));
                    Assert.assertEquals(i * 3 + 2, Vect.boundedBinarySearchIndexT(addr, nonExisting, 0, count - 1, BIN_SEARCH_SCAN_UP));
                }
            } finally {
                Unsafe.free(addr, size, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testDedupTimestampOnly() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Rnd rnd = TestUtils.generateRandom(null);
            assertDedupTimestampOnly(rnd, rnd.nextInt(100_000), false);
        });
    }

    @Test
    public void testDedupTimestampOnlyBoundaries() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Rnd rnd = new Rnd(1, 2);
            for (boolean isSkipMode : new boolean[]{false, true}) {
                assertDedupTimestampOnly(rnd, 0, isSkipMode);
                assertDedupTimestampOnly(rnd, 1, isSkipMode);
                assertDedupTimestampOnly(rnd, 2, isSkipMode);
            }
        });
    }

    @Test
    public void testDedupTimestampOnlySkip() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Rnd rnd = TestUtils.generateRandom(null);
            assertDedupTimestampOnly(rnd, rnd.nextInt(100_000), true);
        });
    }

    @Test
    public void testDedupWithKey() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Rnd rnd = TestUtils.generateRandom(null);
            assertDedupWithKey(rnd, rnd.nextInt(100_000), false);
        });
    }

    @Test
    public void testDedupWithKeyBoundaries() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Rnd rnd = new Rnd(1, 2);
            for (boolean isSkipMode : new boolean[]{false, true}) {
                assertDedupWithKey(rnd, 0, isSkipMode);
                assertDedupWithKey(rnd, 1, isSkipMode);
                assertDedupWithKey(rnd, 2, isSkipMode);
            }
        });
    }

    @Test
    public void testDedupWithKeySkip() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Rnd rnd = TestUtils.generateRandom(null);
            assertDedupWithKey(rnd, rnd.nextInt(100_000), true);
        });
    }

    @Test
    public void testMemeq() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int maxSize = 1024 * 1024;
            int[] sizes = {16, 1024, maxSize};
            long a = Unsafe.malloc(maxSize, MemoryTag.NATIVE_DEFAULT);
            long b = Unsafe.malloc(maxSize, MemoryTag.NATIVE_DEFAULT);

            try {
                for (int i = 0; i < maxSize; i += Integer.BYTES) {
                    Unsafe.putInt(a + i, i);
                    Unsafe.putInt(b + i, i);
                }

                for (int size : sizes) {
                    Assert.assertTrue(Vect.memeq(a, b, size));
                }

                Unsafe.putInt(b, -1);

                for (int size : sizes) {
                    Assert.assertFalse(Vect.memeq(a, b, size));
                }
            } finally {
                Unsafe.free(a, maxSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(b, maxSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testMemmove() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int maxSize = 1024 * 1024;
            int[] sizes = {1024, 4096, maxSize};
            int buffSize = 1024 + 4096 + maxSize;
            long from = Unsafe.malloc(buffSize, MemoryTag.NATIVE_DEFAULT);
            long to = Unsafe.malloc(maxSize, MemoryTag.NATIVE_DEFAULT);

            try {
                // initialize from buffer
                // with 1, 4, 8, 12 ... integers
                for (int i = 0; i < buffSize; i += Integer.BYTES) {
                    Unsafe.putInt(from + i, i);
                }

                int offset = 0;
                for (int size : sizes) {
                    // move next portion of from into to
                    Vect.memmove(to, from + offset, size);

                    for (int i = 0; i < size; i += Integer.BYTES) {
                        int actual = Unsafe.getInt(to + i);
                        Assert.assertEquals(i + offset, actual);
                    }

                    offset += size;
                }
            } finally {
                Unsafe.free(from, buffSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(to, maxSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testMergeDedupColumnTopKeyNullValueAlignment() throws Exception {
        // Two existing rows of the merge sit in the column top of a dedup key, so the merge compares the
        // null value that dedup_column holds for the key. dedup_column is a packed record, and the null
        // value is 16-byte aligned in some records and not in others. The test places the records at both
        // 8-byte offsets mod 16, with the key in either slot, so that every key width meets a misaligned
        // null value in the single-key merge and in the multi-key merge. A read of the null value that
        // assumes alignment crashes here only if the compiler emits aligned loads for it, as GCC 16 does
        // for 32-byte keys; dedup_tests in core/src/test/c/dedup catches the read with any compiler.
        TestUtils.assertMemoryLeak(() -> {
            final int[] keyTypes = {ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.UUID, ColumnType.LONG256};
            for (int keyType : keyTypes) {
                for (int keyCount = 1; keyCount < 3; keyCount++) {
                    for (int keySlot = 0; keySlot < keyCount; keySlot++) {
                        for (int recordShift = 0; recordShift < 16; recordShift += 8) {
                            assertMergeDedupColumnTopKey(keyType, keyCount, keySlot, recordShift, false);
                            assertMergeDedupColumnTopKey(keyType, keyCount, keySlot, recordShift, true);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testMergeDedupKeyOrderedEqualSrcKeys() throws Exception {
        // Explicit test for runs of equal keys among existing partition rows (src) when srcKeyOrdered=true:
        // equal src keys at start, middle and end of a tied timestamp group, both matching an O3 row and
        // unmatched, in UPSERT and SKIP modes, single-key and multi-key.
        TestUtils.assertMemoryLeak(() -> {
            try (
                    DirectLongList srcTs = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                    DirectLongList srcInt = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                    DirectLongList o3Idx = new DirectLongList(32, MemoryTag.NATIVE_DEFAULT);
                    DirectLongList o3Int = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                    DirectLongList destOld = new DirectLongList(64, MemoryTag.NATIVE_DEFAULT);
                    DirectLongList destNew = new DirectLongList(64, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl srcVarAux = new MemoryCARWImpl(1024, 16, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl srcVarData = new MemoryCARWImpl(1024, 16, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl o3VarAux = new MemoryCARWImpl(1024, 16, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl o3VarData = new MemoryCARWImpl(1024, 16, MemoryTag.NATIVE_DEFAULT);
                    DedupColumnCommitAddresses colBuffs = new DedupColumnCommitAddresses()
            ) {
                // ts=10: src has equal-key runs at start [1, 1], middle [3, 3], end [5, 5]
                // ts=20: src has single equal-key run [2, 2, 2]
                // ts=30: src has [4, 4] (unmatched)
                long[] sTs = {10, 10, 10, 10, 10, 10, 20, 20, 20, 30, 30};
                int[] sKey1 = {1, 1, 3, 3, 5, 5, 2, 2, 2, 4, 4};
                String[] sKey2 = {"a", "a", "b", "b", "c", "c", "x", "x", "x", "m", "m"};
                Utf8StringSink utf8Sink = new Utf8StringSink();
                for (int i = 0; i < sTs.length; i++) {
                    srcTs.add(sTs[i]);
                    srcInt.add(sKey1[i]);
                    utf8Sink.clear();
                    utf8Sink.put(sKey2[i]);
                    VarcharTypeDriver.appendValue(srcVarAux, srcVarData, utf8Sink);
                }
                // Write int32 array densely into srcInt buffer
                for (int i = 0; i < sKey1.length; i++) {
                    Unsafe.putInt(srcInt.getAddress() + (long) i * Integer.BYTES, sKey1[i]);
                }

                // O3 rows sorted by (ts, key1, key2) with unique keys per ts:
                // ts=10: (0,"a") new before, (1,"a") matches [1,1], (2,"a") new between, (5,"c") matches [5,5], (6,"a") new after
                // ts=20: (2,"x") matches [2,2,2]
                // ts=30: (1,"a") new before, (9,"z") new after
                long[] oTs = {10, 10, 10, 10, 10, 20, 30, 30};
                int[] oKey1 = {0, 1, 2, 5, 6, 2, 1, 9};
                String[] oKey2 = {"a", "a", "a", "c", "a", "x", "a", "z"};
                for (int i = 0; i < oTs.length; i++) {
                    o3Idx.add(oTs[i]);
                    o3Idx.add(i);
                    o3Int.add(oKey1[i]);
                    utf8Sink.clear();
                    utf8Sink.put(oKey2[i]);
                    VarcharTypeDriver.appendValue(o3VarAux, o3VarData, utf8Sink);
                }
                for (int i = 0; i < oKey1.length; i++) {
                    Unsafe.putInt(o3Int.getAddress() + (long) i * Integer.BYTES, oKey1[i]);
                }

                for (int keyCount = 1; keyCount <= 2; keyCount++) {
                    colBuffs.clear();
                    colBuffs.setDedupColumnCount(keyCount);
                    long block = colBuffs.allocateBlock();
                    long addr0 = DedupColumnCommitAddresses.setColValues(block, 0, ColumnType.INT, Integer.BYTES, 0);
                    DedupColumnCommitAddresses.setColAddressValues(addr0, srcInt.getAddress());
                    DedupColumnCommitAddresses.setO3DataAddressValues(addr0, o3Int.getAddress());
                    if (keyCount == 2) {
                        long addr1 = DedupColumnCommitAddresses.setColValues(block, 1, ColumnType.VARCHAR, -1, 0);
                        DedupColumnCommitAddresses.setColAddressValues(addr1, srcVarAux.addressOf(0), srcVarData.addressOf(0), srcVarData.getAppendOffset());
                        DedupColumnCommitAddresses.setO3DataAddressValues(addr1, o3VarAux.addressOf(0), o3VarData.addressOf(0), o3VarData.getAppendOffset());
                    }
                    long buffsAddr = DedupColumnCommitAddresses.getAddress(block);

                    for (int m = 0; m < 2; m++) {
                        boolean skipMode = m == 1;
                        destOld.setPos((sTs.length + oTs.length) * 2L);
                        destNew.setPos((sTs.length + oTs.length) * 2L);

                        long oldCount = Vect.mergeDedupTimestampWithLongIndexIntKeys(
                                srcTs.getAddress(), 0, sTs.length - 1,
                                o3Idx.getAddress(), 0, oTs.length - 1,
                                destOld.getAddress(), keyCount, buffsAddr, skipMode, false
                        );
                        Vect.dedupMergeIndexSortKeys(destOld.getAddress(), oldCount, keyCount, buffsAddr, true);

                        long newCount = Vect.mergeDedupTimestampWithLongIndexIntKeys(
                                srcTs.getAddress(), 0, sTs.length - 1,
                                o3Idx.getAddress(), 0, oTs.length - 1,
                                destNew.getAddress(), keyCount, buffsAddr, skipMode, true
                        );

                        Assert.assertEquals(oldCount, newCount);
                        Assert.assertEquals(0, Vect.dedupMergeIndexSortKeys(destNew.getAddress(), newCount, keyCount, buffsAddr, false));
                        destOld.setPos(oldCount * 2);
                        destNew.setPos(newCount * 2);
                        Assert.assertEquals(
                                "keyCount=" + keyCount + ", skipMode=" + skipMode,
                                printMergeIndex(destOld),
                                printMergeIndex(destNew)
                        );
                        String expected = skipMode
                                ? "10 0:i, 10 0:s, 10 1:s, 10 2:i, 10 2:s, 10 3:s, 10 4:s, 10 5:s, 10 4:i, 20 6:s, 20 7:s, 20 8:s, 30 6:i, 30 9:s, 30 10:s, 30 7:i"
                                : "10 0:i, 10 1:i, 10 1:i, 10 2:i, 10 2:s, 10 3:s, 10 3:i, 10 3:i, 10 4:i, 20 5:i, 20 5:i, 20 5:i, 30 6:i, 30 9:s, 30 10:s, 30 7:i";
                        Assert.assertEquals(expected, printMergeIndex(destNew));
                    }
                }
            }
        });
    }

    @Test
    public void testMergeDedupKeyOrderedFuzz() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final Rnd r = TestUtils.generateRandom(null);
            final int[] allTypes = {
                    ColumnType.BYTE,
                    ColumnType.SHORT,
                    ColumnType.INT,
                    ColumnType.SYMBOL,
                    ColumnType.FLOAT,
                    ColumnType.LONG,
                    ColumnType.DOUBLE,
                    ColumnType.UUID,
                    ColumnType.LONG256,
                    ColumnType.VARCHAR,
                    ColumnType.STRING,
                    ColumnType.BINARY
            };

            // Every single-key specialized kernel path
            for (int type : allTypes) {
                assertMergeDedupKeyOrderedRandom(r, new int[]{type}, false);
                assertMergeDedupKeyOrderedRandom(r, new int[]{type}, true);
            }

            // Randomized multi-key combinations mixing fixed, float/double NaNs, var-size and column tops
            for (int iter = 0; iter < 24; iter++) {
                int keyCount = 2 + r.nextInt(2);
                int[] types = new int[keyCount];
                for (int k = 0; k < keyCount; k++) {
                    types[k] = allTypes[r.nextInt(allTypes.length)];
                }
                assertMergeDedupKeyOrderedRandom(r, types, (iter & 1) != 0);
            }
        });
    }

    @Test
    public void testMergeDedupIndex() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int srcLen = 10;
            try (DirectLongList src = new DirectLongList(srcLen, MemoryTag.NATIVE_DEFAULT)) {
                int indexLen = 10;
                try (DirectLongList index = new DirectLongList(indexLen * 2, MemoryTag.NATIVE_DEFAULT)) {
                    try (DirectLongList dest = new DirectLongList((srcLen + indexLen) * 2, MemoryTag.NATIVE_DEFAULT)) {
                        src.setPos(srcLen);
                        for (int i = 0; i < srcLen; i++) {
                            src.set(i, (i + 1) * 10);
                        }
                        Assert.assertEquals("[10, 20, 30, 40, 50, 60, 70, 80, 90, 100]", src.toString());

                        index.setPos(indexLen * 2);
                        for (int i = 0; i < indexLen * 2; i += 2) {
                            index.set(i, (i + 1) * 10L);
                            index.set(i + 1, i / 2);
                        }
                        Assert.assertEquals("[10, 0, 30, 1, 50, 2, 70, 3, 90, 4, 110, 5, 130, 6, 150, 7, 170, 8, 190, 9]", index.toString());

                        long mergedCount = Vect.mergeDedupTimestampWithLongIndexAsc(
                                src.getAddress(),
                                0,
                                srcLen - 1,
                                index.getAddress(),
                                0,
                                indexLen - 1,
                                dest.getAddress(),
                                false
                        );
                        dest.setPos(mergedCount * 2);
                        Assert.assertEquals("10 0:i, 20 1:s, 30 1:i, 40 3:s, 50 2:i, 60 5:s, 70 3:i, 80 7:s, 90 4:i, 100 9:s, 110 5:i, 130 6:i, 150 7:i, 170 8:i, 190 9:i", printMergeIndex(dest));
                    }
                }
            }
        });
    }

    @Test
    public void testMergeDedupIndexEmptyIndex() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int srcLen = 10;
            try (DirectLongList src = new DirectLongList(srcLen, MemoryTag.NATIVE_DEFAULT)) {
                int indexLen = 0;
                try (DirectLongList index = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT)) {
                    try (DirectLongList dest = new DirectLongList((srcLen + indexLen) * 2, MemoryTag.NATIVE_DEFAULT)) {
                        src.setPos(srcLen);
                        for (int i = 0; i < srcLen; i++) {
                            src.set(i, (i + 1) * 10);
                        }
                        Assert.assertEquals("[10, 20, 30, 40, 50, 60, 70, 80, 90, 100]", src.toString());

                        index.setPos(0);
                        Assert.assertEquals("[]", index.toString());

                        long mergedCount = Vect.mergeDedupTimestampWithLongIndexAsc(
                                src.getAddress(),
                                0,
                                srcLen - 1,
                                index.getAddress(),
                                0,
                                indexLen - 1,
                                dest.getAddress(),
                                false
                        );
                        dest.setPos(mergedCount * 2);
                        Assert.assertEquals("10 0:s, 20 1:s, 30 2:s, 40 3:s, 50 4:s, 60 5:s, 70 6:s, 80 7:s, 90 8:s, 100 9:s", printMergeIndex(dest));
                    }
                }
            }
        });
    }

    @Test
    public void testMergeDedupIndexEmptySrc() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int srcLen = 10000;
            Rnd rnd = TestUtils.generateRandom(null);
            try (DirectLongList src = new DirectLongList(srcLen, MemoryTag.NATIVE_DEFAULT)) {
                int indexLen = 20000;
                try (DirectLongList index = new DirectLongList(indexLen * 2, MemoryTag.NATIVE_DEFAULT)) {
                    try (DirectLongList dest = new DirectLongList((srcLen + indexLen) * 2, MemoryTag.NATIVE_DEFAULT)) {

                        long lastTs = 0;
                        for (int i = 0; i < srcLen; i++) {
                            lastTs += 1 + rnd.nextLong(1_000L);
                            src.add(lastTs);
                        }

                        lastTs = 1;
                        for (int i = 0; i < indexLen * 2; i += 2) {
                            while (src.binarySearch(lastTs, BIN_SEARCH_SCAN_UP) >= 0) {
                                lastTs += rnd.nextLong(1_000L);
                            }
                            index.add(lastTs);
                            lastTs += 1 + rnd.nextLong(1_000L);
                            index.add(rnd.nextPositiveLong());
                        }

                        long mergedCount = Vect.mergeDedupTimestampWithLongIndexAsc(
                                src.getAddress(),
                                0,
                                srcLen - 1,
                                index.getAddress(),
                                0,
                                indexLen - 1,
                                dest.getAddress(),
                                false
                        );
                        // Assert no dups found
                        Assert.assertEquals(srcLen + indexLen, mergedCount);
                        dest.setPos(mergedCount * 2);

                        int timestampIndexSize = (srcLen + indexLen) * Long.BYTES * 2;
                        long ptr = Unsafe.malloc(timestampIndexSize, MemoryTag.NATIVE_O3);
                        Vect.mergeTwoLongIndexesAsc(
                                src.getAddress(),
                                0,
                                srcLen,
                                index.getAddress(),
                                indexLen,
                                ptr
                        );

                        try {
                            // Assert memory equal
                            assertEqualLongs(
                                    ptr,
                                    dest.getAddress(),
                                    timestampIndexSize / Long.BYTES
                            );
                        } finally {
                            Unsafe.free(ptr, timestampIndexSize, MemoryTag.NATIVE_O3);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testMergeDedupIndexRepeated() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int srcLen = 10;
            try (DirectLongList src = new DirectLongList(srcLen, MemoryTag.NATIVE_DEFAULT)) {
                int indexLen = 5;
                try (DirectLongList index = new DirectLongList(indexLen * 2, MemoryTag.NATIVE_DEFAULT)) {
                    try (DirectLongList dest = new DirectLongList((srcLen + indexLen) * 2, MemoryTag.NATIVE_DEFAULT)) {
                        src.setPos(srcLen);
                        for (int i = 0; i < srcLen; i++) {
                            src.set(i, (i + 1) / 2 * 2 * 10);
                        }
                        Assert.assertEquals("[0, 20, 20, 40, 40, 60, 60, 80, 80, 100]", src.toString());

                        index.setPos(indexLen * 2);
                        for (int i = 0; i < indexLen * 2; i += 2) {
                            index.set(i, (4 + i / 2 * 2) * 10);
                            index.set(i + 1, i / 2);
                        }
                        Assert.assertEquals("[40, 0, 60, 1, 80, 2, 100, 3, 120, 4]", index.toString());

                        long mergedCount = Vect.mergeDedupTimestampWithLongIndexAsc(
                                src.getAddress(),
                                0,
                                srcLen - 1,
                                index.getAddress(),
                                0,
                                indexLen - 1,
                                dest.getAddress(),
                                false
                        );
                        dest.setPos(mergedCount * 2);
                        Assert.assertEquals("0 0:s, 20 1:s, 20 2:s, 40 0:i, 40 0:i, 60 1:i, 60 1:i, 80 2:i, 80 2:i, 100 3:i, 120 4:i", printMergeIndex(dest));
                    }
                }
            }
        });
    }

    @Test
    public void testMergeDedupIndexRepeatedSkip() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int srcLen = 10;
            try (DirectLongList src = new DirectLongList(srcLen, MemoryTag.NATIVE_DEFAULT)) {
                int indexLen = 5;
                try (DirectLongList index = new DirectLongList(indexLen * 2, MemoryTag.NATIVE_DEFAULT)) {
                    try (DirectLongList dest = new DirectLongList((srcLen + indexLen) * 2, MemoryTag.NATIVE_DEFAULT)) {
                        src.setPos(srcLen);
                        for (int i = 0; i < srcLen; i++) {
                            src.set(i, (i + 1) / 2 * 2 * 10);
                        }
                        Assert.assertEquals("[0, 20, 20, 40, 40, 60, 60, 80, 80, 100]", src.toString());

                        index.setPos(indexLen * 2);
                        for (int i = 0; i < indexLen * 2; i += 2) {
                            index.set(i, (4 + i / 2 * 2) * 10);
                            index.set(i + 1, i / 2);
                        }
                        Assert.assertEquals("[40, 0, 60, 1, 80, 2, 100, 3, 120, 4]", index.toString());

                        long mergedCount = Vect.mergeDedupTimestampWithLongIndexAsc(
                                src.getAddress(),
                                0,
                                srcLen - 1,
                                index.getAddress(),
                                0,
                                indexLen - 1,
                                dest.getAddress(),
                                true
                        );
                        dest.setPos(mergedCount * 2);
                        // all existing rows stay, including the pre-existing duplicates, only the new row at 120 is added
                        Assert.assertEquals("0 0:s, 20 1:s, 20 2:s, 40 3:s, 40 4:s, 60 5:s, 60 6:s, 80 7:s, 80 8:s, 100 9:s, 120 4:i", printMergeIndex(dest));
                    }
                }
            }
        });
    }

    @Test
    public void testMergeDedupIndexSkip() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int srcLen = 10;
            try (DirectLongList src = new DirectLongList(srcLen, MemoryTag.NATIVE_DEFAULT)) {
                int indexLen = 10;
                try (DirectLongList index = new DirectLongList(indexLen * 2, MemoryTag.NATIVE_DEFAULT)) {
                    try (DirectLongList dest = new DirectLongList((srcLen + indexLen) * 2, MemoryTag.NATIVE_DEFAULT)) {
                        src.setPos(srcLen);
                        for (int i = 0; i < srcLen; i++) {
                            src.set(i, (i + 1) * 10);
                        }
                        Assert.assertEquals("[10, 20, 30, 40, 50, 60, 70, 80, 90, 100]", src.toString());

                        index.setPos(indexLen * 2);
                        for (int i = 0; i < indexLen * 2; i += 2) {
                            index.set(i, (i + 1) * 10L);
                            index.set(i + 1, i / 2);
                        }
                        Assert.assertEquals("[10, 0, 30, 1, 50, 2, 70, 3, 90, 4, 110, 5, 130, 6, 150, 7, 170, 8, 190, 9]", index.toString());

                        long mergedCount = Vect.mergeDedupTimestampWithLongIndexAsc(
                                src.getAddress(),
                                0,
                                srcLen - 1,
                                index.getAddress(),
                                0,
                                indexLen - 1,
                                dest.getAddress(),
                                true
                        );
                        dest.setPos(mergedCount * 2);
                        // the existing rows at 10, 30, 50, 70 and 90 stay, the new rows with the same timestamps are dropped
                        Assert.assertEquals("10 0:s, 20 1:s, 30 2:s, 40 3:s, 50 4:s, 60 5:s, 70 6:s, 80 7:s, 90 8:s, 100 9:s, 110 5:i, 130 6:i, 150 7:i, 170 8:i, 190 9:i", printMergeIndex(dest));
                    }
                }
            }
        });
    }

    @Test
    public void testMergeDedupIndexWithKey() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (DirectLongList src = new DirectLongList(100, MemoryTag.NATIVE_DEFAULT);
                 DirectLongList srcDedupCol = new DirectLongList(100, MemoryTag.NATIVE_DEFAULT)) {
                try (DirectLongList index = new DirectLongList(100, MemoryTag.NATIVE_DEFAULT);
                     DirectLongList indexDedupCol = new DirectLongList(100, MemoryTag.NATIVE_DEFAULT)) {
                    try (DirectLongList dest = new DirectLongList(100, MemoryTag.NATIVE_DEFAULT)) {
                        src.add(10);
                        src.add(20);
                        src.add(20);
                        src.add(30);
                        src.add(40);
                        src.add(40);
                        src.add(50);
                        srcDedupCol.add(Numbers.encodeLowHighInts(1, 0));
                        srcDedupCol.add(Numbers.encodeLowHighInts(0, 1));
                        srcDedupCol.add(Numbers.encodeLowHighInts(0, 1));
                        srcDedupCol.add(Numbers.encodeLowHighInts(0, 1));
                        Assert.assertEquals("10:1, 20:0, 20:0, 30:1, 40:0, 40:1, 50:0", printTsWithDedupKey(src, srcDedupCol));

                        index.add(10);
                        index.add(0);
                        index.add(20);
                        index.add(1);
                        index.add(30);
                        index.add(2);
                        index.add(40);
                        index.add(3);
                        indexDedupCol.add(Numbers.encodeLowHighInts(0, 0));
                        indexDedupCol.add(Numbers.encodeLowHighInts(0, 0));
                        Assert.assertEquals("10:0, 20:0, 30:0, 40:0", printTsIndexWithDedupKey(index, indexDedupCol));

                        try (DedupColumnCommitAddresses colBuffs = new DedupColumnCommitAddresses()) {
                            colBuffs.setDedupColumnCount(1);
                            long address = colBuffs.allocateBlock();

                            long addr = DedupColumnCommitAddresses.setColValues(
                                    address,
                                    0,
                                    ColumnType.SYMBOL,
                                    4,
                                    0
                            );

                            DedupColumnCommitAddresses.setColAddressValues(addr, srcDedupCol.getAddress());
                            DedupColumnCommitAddresses.setO3DataAddressValues(addr, indexDedupCol.getAddress());

                            dest.setPos(index.size() + src.size() * 2);
                            long mergedCount = Vect.mergeDedupTimestampWithLongIndexIntKeys(
                                    src.getAddress(),
                                    0,
                                    src.size() - 1,
                                    index.getAddress(),
                                    0,
                                    index.size() / 2 - 1,
                                    dest.getAddress(),
                                    1,
                                    DedupColumnCommitAddresses.getAddress(address),
                                    false,
                                    false
                            );
                            dest.setPos(mergedCount * 2);
                            Assert.assertEquals("10 0:s, 10 0:i, 20 1:i, 20 1:i, 30 3:s, 30 2:i, 40 3:i, 40 5:s, 50 6:s", printMergeIndex(dest));

                            dest.setPos(index.size() + src.size() * 2);
                            mergedCount = Vect.mergeDedupTimestampWithLongIndexIntKeys(
                                    src.getAddress(),
                                    0,
                                    src.size() - 1,
                                    index.getAddress(),
                                    0,
                                    index.size() / 2 - 1,
                                    dest.getAddress(),
                                    1,
                                    DedupColumnCommitAddresses.getAddress(address),
                                    true,
                                    false
                            );
                            dest.setPos(mergedCount * 2);
                            // SKIP: the existing rows that match a new row on (ts, key), 20:0 (twice) and 40:0,
                            // stay and the matching new rows are dropped; the new rows 10:0 and 30:0 have no
                            // existing match and are added
                            Assert.assertEquals("10 0:s, 10 0:i, 20 1:s, 20 2:s, 30 3:s, 30 2:i, 40 4:s, 40 5:s, 50 6:s", printMergeIndex(dest));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testMergeDedupStringKeyOffsetAbove2GiB() throws Exception {
        // Regression test for the SIGSEGV in the native dedup merge with a STRING dedup key.
        // MergeStrBinColumnComparer<int32_t, 2> reads the existing-column var-data offset into
        // a 32-bit int, so an offset >= 2^31 is sign-flipped negative and
        // (var_data_base + offset) lands ~2 GiB BELOW the mapped buffer.
        //
        // With the bug present this crashes the JVM inside merge_dedup_long_index_int_keys
        // (hs_err_pid log, problematic frame "libquestdb.so ... MergeStrBinColumnComparer<int, 2>").
        // In the rare case the wild address is mapped, the comparison goes wrong instead and the
        // assertion below fails - either way the test is red on the buggy library. With the offset
        // read as int64_t the comparer reads the real string and the merge returns the single row.
        TestUtils.assertMemoryLeak(() -> {
            final long bigOffset = 1L << 31;          // 2_147_483_648 -> INT_MIN when truncated to int32
            final long colVarLen = bigOffset + 16;    // room for [int32 len][1 UTF-16 char] at bigOffset
            // Sparse: only the page at bigOffset is touched, so RSS stays ~one page despite the 2 GiB span.
            final long colVar = Unsafe.malloc(colVarLen, MemoryTag.NATIVE_DEFAULT);
            try {
                // Existing-column STRING value "A" parked at the >2 GiB offset: len=1 char, then 'A'.
                Unsafe.putInt(colVar + bigOffset, 1);
                Unsafe.putChar(colVar + bigOffset + 4, 'A');

                try (DirectLongList src = new DirectLongList(1, MemoryTag.NATIVE_DEFAULT);       // existing-column timestamps
                     DirectLongList colAux = new DirectLongList(1, MemoryTag.NATIVE_DEFAULT);    // STRING .i: int64 offsets
                     DirectLongList index = new DirectLongList(2, MemoryTag.NATIVE_DEFAULT);     // O3 (ts, rowIndex) pairs
                     DirectLongList o3Aux = new DirectLongList(1, MemoryTag.NATIVE_DEFAULT);     // O3 STRING .i
                     DirectLongList o3Var = new DirectLongList(1, MemoryTag.NATIVE_DEFAULT);     // O3 STRING .d
                     DirectLongList dest = new DirectLongList(4, MemoryTag.NATIVE_DEFAULT)) {

                    // One existing row at ts=1000, its string sitting at the huge offset.
                    src.add(1000);
                    colAux.add(bigOffset);

                    // One O3 row at the SAME ts=1000 -> forces the dedup conflict path -> invokes the comparer.
                    index.add(1000);   // ts
                    index.add(0);      // O3 row index -> comparer's index_index

                    // O3 STRING value "A" at offset 0, so a correct comparison yields equal.
                    Unsafe.putInt(o3Var.getAddress(), 1);
                    Unsafe.putChar(o3Var.getAddress() + 4, 'A');
                    o3Aux.add(0);

                    dest.setPos(4);
                    try (DedupColumnCommitAddresses colBuffs = new DedupColumnCommitAddresses()) {
                        colBuffs.setDedupColumnCount(1);
                        long block = colBuffs.allocateBlock();
                        long addr = DedupColumnCommitAddresses.setColValues(
                                block,
                                0,
                                ColumnType.STRING,
                                -1, // var-len marker
                                0   // column top
                        );
                        DedupColumnCommitAddresses.setColAddressValues(addr, colAux.getAddress(), colVar, colVarLen);
                        DedupColumnCommitAddresses.setO3DataAddressValues(addr, o3Aux.getAddress(), o3Var.getAddress(), 6);

                        long mergedCount = Vect.mergeDedupTimestampWithLongIndexIntKeys(
                                src.getAddress(),
                                0,
                                src.size() - 1,
                                index.getAddress(),
                                0,
                                index.size() / 2 - 1,
                                dest.getAddress(),
                                1,
                                DedupColumnCommitAddresses.getAddress(block),
                                false,
                                false
                        );

                        // Timestamps collide and the STRING keys are equal, so the O3 row (index 0)
                        // wins -> exactly one merged row {ts=1000, i=0}.
                        dest.setPos(mergedCount * 2);
                        Assert.assertEquals("1000 0:i", printMergeIndex(dest));
                    }
                }
            } finally {
                Unsafe.free(colVar, colVarLen, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testMergeFourSameSize() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int count = 1_000_000;
            long indexPtr1 = seedAndSort(count);
            long indexPtr2 = seedAndSort(count);
            long indexPtr3 = seedAndSort(count);
            long indexPtr4 = seedAndSort(count);

            long struct = Unsafe.malloc(Long.BYTES * 8, MemoryTag.NATIVE_DEFAULT);
            Unsafe.putLong(struct, indexPtr1);
            Unsafe.putLong(struct + Long.BYTES, count);

            Unsafe.putLong(struct + 2 * Long.BYTES, indexPtr2);
            Unsafe.putLong(struct + 3 * Long.BYTES, count);

            Unsafe.putLong(struct + 4 * Long.BYTES, indexPtr3);
            Unsafe.putLong(struct + 5 * Long.BYTES, count);

            Unsafe.putLong(struct + 6 * Long.BYTES, indexPtr4);
            Unsafe.putLong(struct + 7 * Long.BYTES, count);

            long targetSize = 4 * count * 2L * Long.BYTES;
            long targetAddr = Unsafe.malloc(targetSize, MemoryTag.NATIVE_DEFAULT);

            try {
                Vect.mergeLongIndexesAsc(struct, 4, targetAddr);
                assertIndexAsc(count * 4, targetAddr);
            } finally {
                Unsafe.free(indexPtr1, count * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(indexPtr2, count * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(indexPtr3, count * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(indexPtr4, count * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(struct, Long.BYTES * 8, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(targetAddr, targetSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testMergeOne() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            long indexPtr = seedAndSort(150);
            try {
                assertIndexAsc(150, indexPtr);
            } finally {
                Unsafe.free(indexPtr, 150 * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testMergeThreeDifferentSizes() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int count1 = 1_000_000;
            final int count2 = 500_000;
            final int count3 = 750_000;
            long indexPtr1 = seedAndSort(count1);
            long indexPtr2 = seedAndSort(count2);
            long indexPtr3 = seedAndSort(count3);

            long struct = Unsafe.malloc(Long.BYTES * 6, MemoryTag.NATIVE_DEFAULT);
            Unsafe.putLong(struct, indexPtr1);
            Unsafe.putLong(struct + Long.BYTES, count1);
            Unsafe.putLong(struct + 2 * Long.BYTES, indexPtr2);
            Unsafe.putLong(struct + 3 * Long.BYTES, count2);
            Unsafe.putLong(struct + 4 * Long.BYTES, indexPtr3);
            Unsafe.putLong(struct + 5 * Long.BYTES, count3);

            long targetSize = (count1 + count2 + count3) * 2L * Long.BYTES;
            long targetAddr = Unsafe.malloc(targetSize, MemoryTag.NATIVE_DEFAULT);

            try {
                Vect.mergeLongIndexesAsc(struct, 3, targetAddr);
                assertIndexAsc(count1 + count2 + count3, targetAddr);
            } finally {
                Unsafe.free(indexPtr1, count1 * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(indexPtr2, count2 * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(indexPtr3, count3 * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(struct, Long.BYTES * 6, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(targetAddr, targetSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testMergeTwoDifferentSizesAB() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int count1 = 1_000_000;
            final int count2 = 500_000;
            long indexPtr1 = seedAndSort(count1);
            long indexPtr2 = seedAndSort(count2);

            long struct = Unsafe.malloc(Long.BYTES * 4, MemoryTag.NATIVE_DEFAULT);
            Unsafe.putLong(struct, indexPtr1);
            Unsafe.putLong(struct + Long.BYTES, count1);
            Unsafe.putLong(struct + 2 * Long.BYTES, indexPtr2);
            Unsafe.putLong(struct + 3 * Long.BYTES, count2);

            long targetSize = (count1 + count2) * 2L * Long.BYTES;
            long targetAddr = Unsafe.malloc(targetSize, MemoryTag.NATIVE_DEFAULT);

            try {
                Vect.mergeLongIndexesAsc(struct, 2, targetAddr);
                assertIndexAsc(count1 + count2, targetAddr);
            } finally {
                Unsafe.free(indexPtr1, count1 * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(indexPtr2, count2 * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(struct, Long.BYTES * 4, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(targetAddr, targetSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testMergeTwoDifferentSizesBA() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int count1 = 1_000_000;
            final int count2 = 2_000_000;
            long indexPtr1 = seedAndSort(count1);
            long indexPtr2 = seedAndSort(count2);

            long struct = Unsafe.malloc(Long.BYTES * 4, MemoryTag.NATIVE_DEFAULT);
            Unsafe.putLong(struct, indexPtr1);
            Unsafe.putLong(struct + Long.BYTES, count1);
            Unsafe.putLong(struct + 2 * Long.BYTES, indexPtr2);
            Unsafe.putLong(struct + 3 * Long.BYTES, count2);

            long targetSize = (count1 + count2) * 2L * Long.BYTES;
            long targetAddr = Unsafe.malloc(targetSize, MemoryTag.NATIVE_DEFAULT);

            try {
                Vect.mergeLongIndexesAsc(struct, 2, targetAddr);
                assertIndexAsc(count1 + count2, targetAddr);
            } finally {
                Unsafe.free(indexPtr1, count1 * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(indexPtr2, count2 * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(struct, Long.BYTES * 4, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(targetAddr, targetSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testMergeTwoSameSize() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int count = 1_000_000;
            long indexPtr1 = seedAndSort(count);
            long indexPtr2 = seedAndSort(count);

            long struct = Unsafe.malloc(Long.BYTES * 4, MemoryTag.NATIVE_DEFAULT);
            Unsafe.putLong(struct, indexPtr1);
            Unsafe.putLong(struct + Long.BYTES, count);
            Unsafe.putLong(struct + 2 * Long.BYTES, indexPtr2);
            Unsafe.putLong(struct + 3 * Long.BYTES, count);

            long targetSize = (2 * count) * 2L * Long.BYTES;
            long targetAddr = Unsafe.malloc(targetSize, MemoryTag.NATIVE_DEFAULT);

            try {
                Vect.mergeLongIndexesAsc(struct, 2, targetAddr);
                assertIndexAsc(count * 2, targetAddr);
            } finally {
                Unsafe.free(indexPtr1, count * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(indexPtr2, count * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(struct, Long.BYTES * 4, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(targetAddr, targetSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testMergeZero() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try {
                Vect.mergeLongIndexesAsc(0, 0, 0);
                Assert.fail();
            } catch (IllegalArgumentException e) {
                TestUtils.assertContains(e.getMessage(), "Count of indexes to merge should at least be 2.");
            }
        });
    }

    @Test
    public void testMinMaxCountInt() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long minMax = Unsafe.malloc(2L * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                final int[] counts = new int[302];
                for (int i = 0; i < 300; i++) {
                    counts[i] = i + 1;
                }
                counts[300] = 10_007;
                counts[301] = 1_048_577;
                for (int count : counts) {
                    for (int nullPeriod : new int[]{0, 1, 7}) {
                        final long size = (long) count * Integer.BYTES;
                        final long ptr = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
                        try {
                            int expectedMin = Numbers.INT_NULL;
                            int expectedMax = Numbers.INT_NULL;
                            long expectedCount = 0;
                            for (int i = 0; i < count; i++) {
                                final int v = nullPeriod != 0 && i % nullPeriod == 0 ? Numbers.INT_NULL : rnd.nextInt();
                                Unsafe.putInt(ptr + (long) i * Integer.BYTES, v);
                                if (v != Numbers.INT_NULL) {
                                    expectedMin = expectedCount++ == 0 ? v : Math.min(expectedMin, v);
                                }
                                expectedMax = Math.max(expectedMax, v);
                            }
                            final String name = "count: " + count + ", nullPeriod: " + nullPeriod;
                            Assert.assertEquals(name, expectedCount, Vect.minMaxCountInt(ptr, count, minMax));
                            Assert.assertEquals(name, expectedMin, Unsafe.getInt(minMax));
                            Assert.assertEquals(name, expectedMax, Unsafe.getInt(minMax + Integer.BYTES));
                        } finally {
                            Unsafe.free(ptr, size, MemoryTag.NATIVE_DEFAULT);
                        }
                    }
                }
            } finally {
                Unsafe.free(minMax, 2L * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testOooMergeCopyStrColumn() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int rowCount = 10_000;
            FilesFacade ff = TestFilesFacadeImpl.INSTANCE;
            long pageSize = Files.PAGE_SIZE;
            try (Path dataPathA = new Path().of(temp.newFile().getAbsolutePath());
                 Path auxPathA = new Path().of(temp.newFile().getAbsolutePath());
                 Path dataPathB = new Path().of(temp.newFile().getAbsolutePath());
                 Path auxPathB = new Path().of(temp.newFile().getAbsolutePath());
                 DirectLongList index = new DirectLongList(rowCount * 4, MemoryTag.NATIVE_DEFAULT);
                 MemoryCMARW dataMemA = new MemoryCMARWImpl(ff, dataPathA.$(), pageSize, -1, MemoryTag.NATIVE_DEFAULT, CairoConfiguration.O_NONE);
                 MemoryCMARW auxMemA = new MemoryCMARWImpl(ff, auxPathA.$(), pageSize, -1, MemoryTag.NATIVE_DEFAULT, CairoConfiguration.O_NONE);
                 MemoryCMARW dataMemB = new MemoryCMARWImpl(ff, dataPathB.$(), pageSize, -1, MemoryTag.NATIVE_DEFAULT, CairoConfiguration.O_NONE);
                 MemoryCMARW auxMemB = new MemoryCMARWImpl(ff, auxPathB.$(), pageSize, -1, MemoryTag.NATIVE_DEFAULT, CairoConfiguration.O_NONE)) {
                auxMemA.putLong(0);
                auxMemB.putLong(0);

                StringSink sink = new StringSink();
                int maxLen = 50; // exclusive
                int nullModA = 17;
                int nullModB = 23;
                for (int i = 0; i < rowCount; i++) {
                    int len = i % maxLen;

                    if (i % nullModA == 0) {
                        auxMemA.putLong(dataMemA.putStr(null));
                    } else {
                        sink.clear();
                        sink.repeat("a", len);
                        auxMemA.putLong(dataMemA.putStr(sink));
                    }

                    if (i % nullModB == 0) {
                        auxMemB.putLong(dataMemB.putStr(null));
                    } else {
                        sink.clear();
                        sink.repeat("b", len);
                        auxMemB.putLong(dataMemB.putStr(sink));
                    }
                    index.add(i * 2); // rowA synthetic timestamp
                    index.add(i); // rowA index

                    index.add(i * 2 + 1); // rowB synthetic timestamp
                    index.add(i | 1L << 63); // rowB index
                }

                String[] strings = strColAsStringArray(dataMemA, auxMemA, rowCount);
                for (int i = 0; i < rowCount; i++) {
                    if (i % nullModA == 0) {
                        Assert.assertNull(strings[i]);
                    } else {
                        sink.clear();
                        sink.repeat("a", i % maxLen);
                        TestUtils.assertEquals(sink, strings[i]);
                    }
                }

                strings = strColAsStringArray(dataMemB, auxMemB, rowCount);
                for (int i = 0; i < rowCount; i++) {
                    if (i % nullModB == 0) {
                        Assert.assertNull(strings[i]);
                    } else {
                        sink.clear();
                        sink.repeat("b", i % maxLen);
                        TestUtils.assertEquals(sink, strings[i]);
                    }
                }

                try (Path dataPathDest = new Path().of(temp.newFile().getAbsolutePath());
                     Path auxPathDest = new Path().of(temp.newFile().getAbsolutePath());
                     MemoryCMARW dataMemDest = new MemoryCMARWImpl(ff, dataPathDest.$(), pageSize, -1, MemoryTag.NATIVE_DEFAULT, CairoConfiguration.O_NONE);
                     MemoryCMARW auxMemDest = new MemoryCMARWImpl(ff, auxPathDest.$(), pageSize, -1, MemoryTag.NATIVE_DEFAULT, CairoConfiguration.O_NONE)) {

                    auxMemDest.extend(2 * rowCount * 8L + 8L);
                    dataMemDest.extend(dataMemA.getAppendOffset() + dataMemB.getAppendOffset());

                    Vect.oooMergeCopyStrColumn(index.getAddress(), 2 * rowCount,
                            auxMemA.addressOf(0), dataMemA.addressOf(0),
                            auxMemB.addressOf(0), dataMemB.addressOf(0),
                            auxMemDest.addressOf(0), dataMemDest.addressOf(0),
                            0);


                    strings = strColAsStringArray(dataMemDest, auxMemDest, rowCount * 2);
                    for (int i = 0; i < rowCount; i++) {
                        if (i % nullModB == 0) {
                            Assert.assertNull(strings[i * 2]);
                        } else {
                            sink.clear();
                            sink.repeat("b", i % maxLen);
                            TestUtils.assertEquals(sink, strings[i * 2]);
                        }

                        if (i % nullModA == 0) {
                            Assert.assertNull(strings[i * 2 + 1]);
                        } else {
                            sink.clear();
                            sink.repeat("a", i % maxLen);
                            TestUtils.assertEquals(sink, strings[i * 2 + 1]);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testOooMergeCopyVarcharColumn() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // todo: shuffle vectors
            int rowCount = 10_000;
            FilesFacade ff = TestFilesFacadeImpl.INSTANCE;
            long pageSize = Files.PAGE_SIZE;
            try (Path dataPathA = new Path().of(temp.newFile().getAbsolutePath());
                 Path auxPathA = new Path().of(temp.newFile().getAbsolutePath());
                 Path dataPathB = new Path().of(temp.newFile().getAbsolutePath());
                 Path auxPathB = new Path().of(temp.newFile().getAbsolutePath());
                 DirectLongList index = new DirectLongList(rowCount * 4, MemoryTag.NATIVE_DEFAULT);
                 MemoryCMARW dataMemA = new MemoryCMARWImpl(ff, dataPathA.$(), pageSize, -1, MemoryTag.NATIVE_DEFAULT, CairoConfiguration.O_NONE);
                 MemoryCMARW auxMemA = new MemoryCMARWImpl(ff, auxPathA.$(), pageSize, -1, MemoryTag.NATIVE_DEFAULT, CairoConfiguration.O_NONE);
                 MemoryCMARW dataMemB = new MemoryCMARWImpl(ff, dataPathB.$(), pageSize, -1, MemoryTag.NATIVE_DEFAULT, CairoConfiguration.O_NONE);
                 MemoryCMARW auxMemB = new MemoryCMARWImpl(ff, auxPathB.$(), pageSize, -1, MemoryTag.NATIVE_DEFAULT, CairoConfiguration.O_NONE)) {

                StringSink sink = new StringSink();
                Utf8StringSink utf8Sink = new Utf8StringSink();
                int maxLen = 50; // exclusive
                int nullModA = 17;
                int nullModB = 23;
                for (int i = 0; i < rowCount; i++) {
                    int len = i % maxLen;

                    if (i % nullModA == 0) {
                        VarcharTypeDriver.appendValue(auxMemA, dataMemA, null);
                    } else {
                        utf8Sink.clear();
                        utf8Sink.repeat('a', len);
                        VarcharTypeDriver.appendValue(auxMemA, dataMemA, utf8Sink);
                    }

                    if (i % nullModB == 0) {
                        VarcharTypeDriver.appendValue(auxMemB, dataMemB, null);
                    } else {
                        utf8Sink.clear();
                        utf8Sink.repeat('b', len);
                        VarcharTypeDriver.appendValue(auxMemB, dataMemB, utf8Sink);
                    }
                    index.add(i * 2); // rowA synthetic timestamp
                    index.add(i); // rowA index

                    index.add(i * 2 + 1); // rowB synthetic timestamp
                    index.add(i | 1L << 63); // rowB index
                }

                String[] strings = varcharColAsStringArray(dataMemA, auxMemA, rowCount);
                for (int i = 0; i < rowCount; i++) {
                    if (i % nullModA == 0) {
                        Assert.assertNull(strings[i]);
                    } else {
                        sink.clear();
                        sink.repeat("a", i % maxLen);
                        TestUtils.assertEquals(sink, strings[i]);
                    }
                }

                strings = varcharColAsStringArray(dataMemB, auxMemB, rowCount);
                for (int i = 0; i < rowCount; i++) {
                    if (i % nullModB == 0) {
                        Assert.assertNull(strings[i]);
                    } else {
                        sink.clear();
                        sink.repeat("b", i % maxLen);
                        TestUtils.assertEquals(sink, strings[i]);
                    }
                }

                try (Path dataPathDest = new Path().of(temp.newFile().getAbsolutePath());
                     Path auxPathDest = new Path().of(temp.newFile().getAbsolutePath());
                     MemoryCMARW dataMemDest = new MemoryCMARWImpl(ff, dataPathDest.$(), pageSize, -1, MemoryTag.NATIVE_DEFAULT, CairoConfiguration.O_NONE);
                     MemoryCMARW auxMemDest = new MemoryCMARWImpl(ff, auxPathDest.$(), pageSize, -1, MemoryTag.NATIVE_DEFAULT, CairoConfiguration.O_NONE)) {

                    auxMemDest.extend(2 * rowCount * 16L);
                    dataMemDest.extend(dataMemA.getAppendOffset() + dataMemB.getAppendOffset());

                    Vect.oooMergeCopyVarcharColumn(index.getAddress(), 2 * rowCount,
                            auxMemA.addressOf(0), dataMemA.addressOf(0),
                            auxMemB.addressOf(0), dataMemB.addressOf(0),
                            auxMemDest.addressOf(0), dataMemDest.addressOf(0),
                            0);

                    strings = varcharColAsStringArray(dataMemDest, auxMemDest, rowCount * 2);
                    for (int i = 0; i < rowCount; i++) {
                        if (i % nullModB == 0) {
                            Assert.assertNull(strings[i * 2]);
                        } else {
                            sink.clear();
                            sink.repeat("b", i % maxLen);
                            TestUtils.assertEquals(sink, strings[i * 2]);
                        }

                        if (i % nullModA == 0) {
                            Assert.assertNull(strings[i * 2 + 1]);
                        } else {
                            sink.clear();
                            sink.repeat("a", i % maxLen);
                            TestUtils.assertEquals(sink, strings[i * 2 + 1]);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testQuickSort1M() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            rnd = TestUtils.generateRandom(null);
            testQuickSort(1 + rnd.nextInt(1_000_000));
        });
    }

    @Test
    public void testReshuffleInt64() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int[] sizes = new int[]{0, 1, 3, 4, 5, 1024 * 1024 + 2};
            int typeBytes = Long.BYTES;
            int maxSize = sizes[sizes.length - 1];
            long buffSize = maxSize * typeBytes;

            int indexBuffSize = maxSize * Long.BYTES * 2;
            long index = Unsafe.malloc(indexBuffSize, MemoryTag.NATIVE_DEFAULT);
            long dst = Unsafe.malloc(buffSize, MemoryTag.NATIVE_DEFAULT);
            long src = Unsafe.malloc(buffSize, MemoryTag.NATIVE_DEFAULT);

            for (int i = 0; i < maxSize; i++) {
                long offset = (2 * i + 1) * Long.BYTES;
                long expected = (i % 2 == 0) ? i + 1 : i - 1;
                Unsafe.putLong(index + offset, expected);
            }

            for (int i = 0; i < maxSize; i++) {
                Unsafe.putLong(src + i * Long.BYTES, i);
            }

            try {
                for (int size : sizes) {
                    Vect.indexReshuffle64Bit(src, dst, index, size);

                    for (int i = 0; i < size; i++) {
                        long actual = Unsafe.getLong(dst + i * typeBytes);
                        long expected = (i % 2 == 0) ? i + 1 : i - 1;
                        if (expected != actual) {
                            Assert.assertEquals("Failed to init reshuffle size=" + size
                                    + ", expected=" + expected + ", pos=" + i, expected, actual);
                        }
                    }
                }
            } finally {
                Unsafe.free(index, indexBuffSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(src, buffSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(dst, buffSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testSetMemoryVanillaDouble() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int[] sizes = new int[]{0, 1, 3, 4, 5, 7, 15, 20, 1024 * 1024, 1024 * 1024 + 1, 2_000_000, 10_000_000};
            double[] values = new double[]{-1, 0, 1, Double.MIN_VALUE, Double.MAX_VALUE, Double.NaN, 1.0023455};
            int typeBytes = Double.BYTES;
            long buffSize = sizes[sizes.length - 1] * typeBytes;
            long buffer = Unsafe.malloc(buffSize, MemoryTag.NATIVE_DEFAULT);

            try {
                for (int size : sizes) {
                    for (double val : values) {
                        Vect.setMemoryDouble(buffer, val, size);
                        for (int i = 0; i < size; i++) {
                            double actual = Unsafe.getDouble(buffer + i * typeBytes);
                            if (val != actual && !(Double.isNaN(val) && Double.isNaN(actual))) {
                                Assert.assertEquals("Failed to set for size=" + size + ", value=" + val + ", pos=" + i, val, actual, 1E-24);
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(buffer, buffSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testSetMemoryVanillaFloat() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int[] sizes = new int[]{0, 1, 3, 4, 5, 6, 7, 8, 10, 12, 15, 19, 1024 * 1024, 1024 * 1024 + 1, 2_000_000, 10_000_000};
            float[] values = new float[]{-1, 0, 1, Float.MIN_VALUE, Float.MAX_VALUE, Float.NaN, 1.0023455f};
            int typeBytes = Float.BYTES;
            long buffSize = sizes[sizes.length - 1] * typeBytes;
            long buffer = Unsafe.malloc(buffSize, MemoryTag.NATIVE_DEFAULT);

            try {
                for (int size : sizes) {
                    for (float val : values) {
                        Vect.setMemoryFloat(buffer, val, size);
                        for (int i = 0; i < size; i++) {
                            float actual = Unsafe.getFloat(buffer + i * typeBytes);
                            if (val != actual && !(Float.isNaN(val) && Float.isNaN(actual))) {
                                Assert.assertEquals("Failed to set for size=" + size + ", value=" + val + ", pos=" + i, val, actual, 1E-20);
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(buffer, buffSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testSetMemoryVanillaInt() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int[] sizes = new int[]{0, 1, 3, 4, 5, 6, 7, 8, 10, 12, 15, 19, 1024 * 1024, 1024 * 1024 + 1, 2_000_000, 10_000_000};
            int[] values = new int[]{-1, 0, 1, Integer.MIN_VALUE, Integer.MAX_VALUE, 0xabcd};
            int typeBytes = Integer.BYTES;
            long buffSize = sizes[sizes.length - 1] * typeBytes;
            long buffer = Unsafe.malloc(buffSize, MemoryTag.NATIVE_DEFAULT);

            try {
                for (int size : sizes) {
                    for (int val : values) {
                        Vect.setMemoryInt(buffer, val, size);
                        for (int i = 0; i < size; i++) {
                            long actual = Unsafe.getInt(buffer + i * typeBytes);
                            if (val != actual) {
                                Assert.assertEquals("Failed to set for size=" + size + ", value=" + val + ", pos=" + i, val, actual);
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(buffer, buffSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testSetMemoryVanillaLong() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int[] sizes = new int[]{0, 1, 3, 4, 5, 7, 9, 15, 20, 1024 * 1024 - 1, 1024 * 1024, 1024 * 1024 + 1, 2_000_000, 10_000_000};
            long[] values = new long[]{-1, 0, 1, Long.MIN_VALUE, Long.MAX_VALUE, 0xabcd};
            long buffSize = sizes[sizes.length - 1] * Long.BYTES;
            long buffer = Unsafe.malloc(buffSize, MemoryTag.NATIVE_DEFAULT);

            try {
                for (int size : sizes) {
                    for (long val : values) {
                        Vect.setMemoryLong(buffer, val, size);
                        for (int i = 0; i < size; i++) {
                            long actual = Unsafe.getLong(buffer + i * Long.BYTES);
                            if (val != actual) {
                                Assert.assertEquals("Failed to set for size=" + size + ", value=" + val + ", pos=" + i, val, actual);
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(buffer, buffSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testSetMemoryVanillaLong128() throws Exception {
        // Reproducer for SIMD bulk-fill bug in set_memory_vanilla_int128.
        // Vec8uq::size() returns 8 (number of 64-bit lanes), but one 512-bit store
        // only covers 4 long_128bit elements (64 bytes / 16 bytes each). The loop
        // advances by 8 elements, leaving holes every other group of 4.
        TestUtils.assertMemoryLeak(() -> {
            // Sizes chosen to exercise: scalar-only path (< 8), bulk path entry (8, 9, 16),
            // and large buffers where the bug is most visible.
            int[] sizes = new int[]{0, 1, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 64, 100, 1024, 10_000};
            // Byte offsets into the allocation to exercise the alignment head path.
            // 0 = naturally aligned, 16/32/48 = 1/2/3 elements into a 64-byte cache line.
            // 8 = not element-aligned (8 % 16 != 0), exercises scalar fallback path.
            int[] offsetBytes = new int[]{0, 8, 16, 32, 48};
            long long0 = 0xDEAD_BEEF_CAFE_BABEL;
            long long1 = 0x0123_4567_89AB_CDEFL;
            int elementBytes = 2 * Long.BYTES; // 16 bytes per long_128bit
            int maxOffset = 48;
            // +1 element for overflow sentinel
            long buffSize = (long) (sizes[sizes.length - 1] + 1) * elementBytes + maxOffset;
            long buffer = Unsafe.malloc(buffSize, MemoryTag.NATIVE_DEFAULT);

            try {
                for (int offset : offsetBytes) {
                    long addr = buffer + offset;
                    for (int size : sizes) {
                        // Pre-fill with a poison pattern so we can detect unfilled holes
                        // and overflow past the filled region (+1 sentinel element)
                        long poison = 0xBADB_ADBA_DBAD_BAD0L;
                        for (int i = 0; i <= size; i++) {
                            Unsafe.putLong(addr + (long) i * elementBytes, poison);
                            Unsafe.putLong(addr + (long) i * elementBytes + Long.BYTES, poison);
                        }

                        Vect.setMemoryLong128(addr, long0, long1, size);

                        for (int i = 0; i < size; i++) {
                            long actualLo = Unsafe.getLong(addr + (long) i * elementBytes);
                            long actualHi = Unsafe.getLong(addr + (long) i * elementBytes + Long.BYTES);
                            if (actualLo != long0 || actualHi != long1) {
                                Assert.fail("setMemoryLong128 failed at element " + i + " of " + size
                                        + " (offset=" + offset + ")"
                                        + ": expected [0x" + Long.toHexString(long0) + ", 0x" + Long.toHexString(long1)
                                        + "] but got [0x" + Long.toHexString(actualLo) + ", 0x" + Long.toHexString(actualHi) + "]");
                            }
                        }

                        // Verify no overflow past the filled region
                        if (size > 0) {
                            long overflowLo = Unsafe.getLong(addr + (long) size * elementBytes);
                            long overflowHi = Unsafe.getLong(addr + (long) size * elementBytes + Long.BYTES);
                            if (overflowLo != poison || overflowHi != poison) {
                                Assert.fail("setMemoryLong128 overflow at element " + size + " of " + size
                                        + " (offset=" + offset + ")"
                                        + ": sentinel was corrupted [0x" + Long.toHexString(overflowLo)
                                        + ", 0x" + Long.toHexString(overflowHi) + "]");
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(buffer, buffSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testSetMemoryVanillaLong256() throws Exception {
        // Reproducer for SIMD bulk-fill bug in set_memory_vanilla_int256.
        // Vec8uq::size() returns 8, but one 512-bit store only covers 2 long_256bit
        // elements (64 bytes / 32 bytes each). The loop advances by 8, leaving
        // 6 out of every 8 elements untouched.
        TestUtils.assertMemoryLeak(() -> {
            int[] sizes = new int[]{0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 64, 100, 1024, 10_000};
            // Byte offsets: 0 = aligned, 32 = one long_256bit element into a cache line.
            // 16 = not element-aligned (16 % 32 != 0), exercises scalar fallback path.
            int[] offsetBytes = new int[]{0, 16, 32};
            long long0 = 0xDEAD_BEEF_CAFE_BABEL;
            long long1 = 0x0123_4567_89AB_CDEFL;
            long long2 = 0xFEDC_BA98_7654_3210L;
            long long3 = 0xAAAA_BBBB_CCCC_DDDDL;
            int elementBytes = 4 * Long.BYTES; // 32 bytes per long_256bit
            int maxOffset = 32;
            // +1 element for overflow sentinel
            long buffSize = (long) (sizes[sizes.length - 1] + 1) * elementBytes + maxOffset;
            long buffer = Unsafe.malloc(buffSize, MemoryTag.NATIVE_DEFAULT);

            try {
                for (int offset : offsetBytes) {
                    long addr = buffer + offset;
                    for (int size : sizes) {
                        // Pre-fill with poison so holes are detectable
                        // and overflow past the filled region (+1 sentinel element)
                        long poison = 0xBADB_ADBA_DBAD_BAD0L;
                        for (int i = 0; i <= size; i++) {
                            long base = addr + (long) i * elementBytes;
                            Unsafe.putLong(base, poison);
                            Unsafe.putLong(base + Long.BYTES, poison);
                            Unsafe.putLong(base + 2 * Long.BYTES, poison);
                            Unsafe.putLong(base + 3 * Long.BYTES, poison);
                        }

                        Vect.setMemoryLong256(addr, long0, long1, long2, long3, size);

                        for (int i = 0; i < size; i++) {
                            long base = addr + (long) i * elementBytes;
                            long a0 = Unsafe.getLong(base);
                            long a1 = Unsafe.getLong(base + Long.BYTES);
                            long a2 = Unsafe.getLong(base + 2 * Long.BYTES);
                            long a3 = Unsafe.getLong(base + 3 * Long.BYTES);
                            if (a0 != long0 || a1 != long1 || a2 != long2 || a3 != long3) {
                                Assert.fail("setMemoryLong256 failed at element " + i + " of " + size
                                        + " (offset=" + offset + ")"
                                        + ": expected [0x" + Long.toHexString(long0)
                                        + ", 0x" + Long.toHexString(long1)
                                        + ", 0x" + Long.toHexString(long2)
                                        + ", 0x" + Long.toHexString(long3)
                                        + "] but got [0x" + Long.toHexString(a0)
                                        + ", 0x" + Long.toHexString(a1)
                                        + ", 0x" + Long.toHexString(a2)
                                        + ", 0x" + Long.toHexString(a3) + "]");
                            }
                        }

                        // Verify no overflow past the filled region
                        if (size > 0) {
                            long base = addr + (long) size * elementBytes;
                            long o0 = Unsafe.getLong(base);
                            long o1 = Unsafe.getLong(base + Long.BYTES);
                            long o2 = Unsafe.getLong(base + 2 * Long.BYTES);
                            long o3 = Unsafe.getLong(base + 3 * Long.BYTES);
                            if (o0 != poison || o1 != poison || o2 != poison || o3 != poison) {
                                Assert.fail("setMemoryLong256 overflow at element " + size + " of " + size
                                        + " (offset=" + offset + ")"
                                        + ": sentinel was corrupted [0x" + Long.toHexString(o0)
                                        + ", 0x" + Long.toHexString(o1)
                                        + ", 0x" + Long.toHexString(o2)
                                        + ", 0x" + Long.toHexString(o3) + "]");
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(buffer, buffSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testSetMemoryVanillaShort() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int[] sizes = new int[]{1, 3, 4, 5, 6, 7, 8, 10, 12, 15, 19, 1024 * 1024, 1024 * 1024 + 1, 2_000_000, 10_000_000};
            int[] offsetBytes = new int[]{4};
            int maxOffset = 16;

            short[] values = new short[]{-1, 0, 1, Short.MIN_VALUE, Short.MAX_VALUE, 0xabc};
            int typeBytes = Short.BYTES;
            long buffSize = sizes[sizes.length - 1] * typeBytes + maxOffset;
            long buffer = Unsafe.malloc(buffSize, MemoryTag.NATIVE_DEFAULT);

            try {
                for (int offset : offsetBytes) {
                    for (int size : sizes) {
                        for (short val : values) {
                            Vect.setMemoryShort(buffer + offset, val, size);
                            for (int i = 0; i < size; i++) {
                                short actual = Unsafe.getShort(buffer + offset + i * typeBytes);
                                if (val != actual) {
                                    Assert.assertEquals("Failed to set for size=" + size + ", value=" + val + ", pos=" + i, val, actual);
                                }
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(buffer, buffSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testSort1M() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            rnd = TestUtils.generateRandom(null);
            testSort(10_000_000);
        });
    }

    @Test
    public void testSort1Segment1Commit() throws Exception {
        Rnd rnd = TestUtils.generateRandom(null);
        TestUtils.assertMemoryLeak(() -> {
            int segmentCount = 1;
            int rowsPerCommit = 1 + rnd.nextInt(10000);
            int commits = 1;
            long increment = Math.min((long) (Micros.DAY_MICROS * rnd.nextDouble()), (1L << 50) / rowsPerCommit / segmentCount);

            testSortManySegments(
                    rnd.nextLong(123124512354523L),
                    increment,
                    rowsPerCommit,
                    commits,
                    segmentCount,
                    false,
                    0
            );
        });
    }

    @Test
    public void testSort1Segment1CommitSameTimestamp() throws Exception {
        Rnd rnd = TestUtils.generateRandom(null);
        TestUtils.assertMemoryLeak(() -> {
            int segmentCount = 1;
            int rowsPerCommit = 1 + rnd.nextInt(1000);
            int commits = 1;
            long increment = 0;

            testSortManySegments(
                    rnd.nextLong(123124512354523L),
                    increment,
                    rowsPerCommit,
                    commits,
                    segmentCount,
                    false,
                    -1
            );
        });
    }

    @Test
    public void testSortAB10M() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            rnd = TestUtils.generateRandom(null);
            int split = rnd.nextInt(10_000_000);
            testSortAB(
                    10_000_000 - split,
                    split,
                    -rnd.nextLong(Micros.DAY_MICROS * 365 * 10),
                    rnd.nextLong(Micros.DAY_MICROS * 365 * 10),
                    0
            );
        });
    }

    @Test
    public void testSortABEquals() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            rnd = TestUtils.generateRandom(null);
            int split = rnd.nextInt(100);
            long min = rnd.nextLong(Micros.DAY_MICROS * 365 * 10);
            testSortAB(
                    100 - split,
                    split,
                    min,
                    // Set min == max, e.g. all timestamp to be equal
                    min,
                    0
            );
        });
    }

    @Test
    public void testSortABMinGreaterThanMax() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            rnd = TestUtils.generateRandom(null);
            int split = 10;
            testSortAB(
                    50 - split,
                    split,
                    101,
                    100,
                    -1
            );
        });
    }

    @Test
    public void testSortABMinMaxDifferenceOverflow() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            rnd = TestUtils.generateRandom(null);
            int split = 10;
            testSortAB(
                    50 - split,
                    split,
                    -100,
                    Long.MAX_VALUE - 80,
                    -2
            );
        });
    }

    @Test
    public void testSortABSmallDifferenceEqual() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            rnd = TestUtils.generateRandom(null);
            int split = rnd.nextInt(100);
            long min = rnd.nextLong(Micros.DAY_MICROS * 365 * 10);
            long max = min + rnd.nextInt(260);
            testSortAB(
                    100 - split,
                    split,
                    min,
                    max,
                    0
            );
        });
    }

    @Test
    public void testSortAEmptyA() throws Exception {
        TestUtils.assertMemoryLeak(() ->
                testSortAB(
                        10_000,
                        0,
                        -rnd.nextLong(Micros.DAY_MICROS * 365 * 10),
                        rnd.nextLong(Micros.DAY_MICROS * 365 * 10),
                        0
                )
        );
    }

    @Test
    public void testSortAEmptyB() throws Exception {
        TestUtils.assertMemoryLeak(() ->
                testSortAB(
                        1_000,
                        0,
                        -rnd.nextLong(Micros.DAY_MICROS * 365 * 10),
                        rnd.nextLong(Micros.DAY_MICROS * 365 * 10),
                        0
                )
        );
    }

    @Test
    public void testSortFour() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (int i = 0; i < 100; i++) {
                testSort(4);
            }
        });
    }

    @Test
    public void testSortLongIndexPatterns() throws Exception {
        // sizes around the switch from pdqsort to radix sort at 600 pairs
        final int[] counts = {0, 1, 2, 3, 17, 598, 599, 600, 601, 1_000};
        TestUtils.assertMemoryLeak(() -> {
            rnd = TestUtils.generateRandom(null);
            for (int count : counts) {
                for (int pattern = 0; pattern < 7; pattern++) {
                    testSortLongIndexPattern(count, pattern, false);
                    testSortLongIndexPattern(count, pattern, true);
                }
            }
        });
    }

    @Test
    public void testSortManySegments() throws Exception {
        Rnd rnd = TestUtils.generateRandom(null);
        TestUtils.assertMemoryLeak(() -> {
            int segmentCount = 1 + rnd.nextInt(200);
            int rowsPerCommit = 1 + rnd.nextInt(10000);
            int commits = Math.min(rnd.nextInt(1000), Math.max(1, 1_000_000 / rowsPerCommit / segmentCount));
            long increment = Math.min((long) (Micros.DAY_MICROS * rnd.nextDouble()), (1L << 50) / rowsPerCommit / segmentCount);

            testSortManySegments(
                    rnd.nextLong(123124512354523L),
                    increment,
                    rowsPerCommit,
                    commits,
                    segmentCount,
                    false,
                    0
            );
        });
    }

    @Test
    public void testSortManySegmentsLowNumbers() throws Exception {
        Rnd rnd = TestUtils.generateRandom(null);
        TestUtils.assertMemoryLeak(() -> {
            int segmentCount = 1 + rnd.nextInt(30);
            int rowsPerCommit = 1 + rnd.nextInt(10);
            int commits = 1 + rnd.nextInt(10);
            long increment = Math.min((long) (1 + rnd.nextDouble()), (1L << 50) / rowsPerCommit / segmentCount);

            testSortManySegments(
                    rnd.nextLong(123124512354523L),
                    increment,
                    rowsPerCommit,
                    commits,
                    segmentCount,
                    false,
                    0
            );
        });
    }

    @Test
    public void testSortManySegmentsWithLag() throws Exception {
        Rnd rnd = TestUtils.generateRandom(null);
        TestUtils.assertMemoryLeak(() -> {
            int segmentCount = 1 + rnd.nextInt(200);
            int rowsPerCommit = 1 + rnd.nextInt(10000);

            int commits = 1 + Math.min(rnd.nextInt(1000), 1_000_000 / (rowsPerCommit * segmentCount));
            long increment = Math.min((long) (Micros.DAY_MICROS * rnd.nextDouble()), (1L << 50) / rowsPerCommit / segmentCount);

            testSortManySegments(
                    rnd.nextLong(123124512354523L),
                    increment,
                    rowsPerCommit,
                    commits,
                    segmentCount,
                    true,
                    0
            );
        });
    }

    @Test
    public void testSortOne() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long indexAddr = Unsafe.malloc(2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                seedMem2Longs(1, indexAddr);
                long expected = Unsafe.getLong(indexAddr);
                Vect.sortLongIndexAscInPlace(indexAddr, 1);
                Assert.assertEquals(expected, Unsafe.getLong(indexAddr));
            } finally {
                Unsafe.free(indexAddr, 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static void assertMergeDedupColumnTopKey(int keyType, int keyCount, int keySlot, int recordShift, boolean isSkipMode) {
        final int keySize = ColumnType.sizeOf(keyType);
        try (
                // dedup_column records of up to 2 keys, with room to shift them by up to 16 bytes
                DirectLongList records = new DirectLongList(128, MemoryTag.NATIVE_DEFAULT);
                DirectLongList src = new DirectLongList(4, MemoryTag.NATIVE_DEFAULT);
                DirectLongList keyData = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                DirectLongList index = new DirectLongList(8, MemoryTag.NATIVE_DEFAULT);
                DirectLongList keyO3 = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                DirectLongList otherKeyData = new DirectLongList(2, MemoryTag.NATIVE_DEFAULT);
                DirectLongList otherKeyO3 = new DirectLongList(2, MemoryTag.NATIVE_DEFAULT);
                DirectLongList dest = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT)
        ) {
            // existing rows: ts 10, 20, 20, 30; rows 0 and 1 are in the column top of the key, rows 2 and 3 hold key 1
            src.add(10);
            src.add(20);
            src.add(20);
            src.add(30);
            TableUtils.setNull(keyType, keyData.getAddress(), 4);
            putDedupKey(keySize, keyData.getAddress(), 2, 1);
            putDedupKey(keySize, keyData.getAddress(), 3, 1);

            // new rows, sorted by timestamp and key: 15; 20 with a null key; 20 with key 1; 20 with key 2
            index.add(15);
            index.add(0);
            index.add(20);
            index.add(1);
            index.add(20);
            index.add(2);
            index.add(20);
            index.add(3);
            TableUtils.setNull(keyType, keyO3.getAddress(), 4);
            putDedupKey(keySize, keyO3.getAddress(), 2, 1);
            putDedupKey(keySize, keyO3.getAddress(), 3, 2);

            // the other key is equal on all rows, so the multi-key merge compares the column-top key in either slot
            otherKeyData.add(Numbers.encodeLowHighInts(7, 7));
            otherKeyData.add(Numbers.encodeLowHighInts(7, 7));
            otherKeyO3.add(Numbers.encodeLowHighInts(7, 7));
            otherKeyO3.add(Numbers.encodeLowHighInts(7, 7));

            Vect.memset(records.getAddress(), records.getCapacity() * Long.BYTES, 0);
            final long recordsAddr = ((records.getAddress() + 15) & ~15L) + recordShift;
            if (keyCount == 2) {
                final long otherKeyAddr = DedupColumnCommitAddresses.setColValues(recordsAddr, 1 - keySlot, ColumnType.INT, Integer.BYTES, 0);
                DedupColumnCommitAddresses.setColAddressValues(otherKeyAddr, otherKeyData.getAddress());
                DedupColumnCommitAddresses.setO3DataAddressValues(otherKeyAddr, otherKeyO3.getAddress());
            }
            final long keyAddr = DedupColumnCommitAddresses.setColValues(recordsAddr, keySlot, keyType, keySize, 2);
            DedupColumnCommitAddresses.setColAddressValues(keyAddr, keyData.getAddress());
            DedupColumnCommitAddresses.setO3DataAddressValues(keyAddr, keyO3.getAddress());

            for (int k = 0; k < 2; k++) {
                final boolean srcKeyOrdered = k == 1;
                dest.setPos(dest.getCapacity());
                final long mergedCount = Vect.mergeDedupTimestampWithLongIndexIntKeys(
                        src.getAddress(),
                        0,
                        src.size() - 1,
                        index.getAddress(),
                        0,
                        index.size() / 2 - 1,
                        dest.getAddress(),
                        keyCount,
                        recordsAddr,
                        isSkipMode,
                        srcKeyOrdered
                );
                dest.setPos(mergedCount * 2);
                // existing row 1 matches new row 1 on the null key and existing row 2 matches new row 2 on key 1:
                // UPSERT takes the new rows, SKIP keeps the existing ones
                Assert.assertEquals(
                        ColumnType.nameOf(keyType) + " key, keyCount=" + keyCount + ", keySlot=" + keySlot
                                + ", recordShift=" + recordShift + ", isSkipMode=" + isSkipMode
                                + ", srcKeyOrdered=" + srcKeyOrdered,
                        isSkipMode
                                ? "10 0:s, 15 0:i, 20 1:s, 20 2:s, 20 3:i, 30 3:s"
                                : "10 0:s, 15 0:i, 20 1:i, 20 2:i, 20 3:i, 30 3:s",
                        printMergeIndex(dest)
                );
            }
        }
    }

    private void assertMergeDedupKeyOrderedRandom(Rnd r, int[] keyTypes, boolean withColumnTops) {
        final int keyCount = keyTypes.length;
        // Build timestamps with a mix of untied src-only, untied o3-only, and tied groups sized 1..500.
        final int groupCount = 4 + r.nextInt(8);
        final DirectLongList srcTs = new DirectLongList(2048, MemoryTag.NATIVE_DEFAULT);
        final DirectLongList o3RawIdx = new DirectLongList(4096, MemoryTag.NATIVE_DEFAULT);
        final DirectLongList o3DedupIdx = new DirectLongList(4096, MemoryTag.NATIVE_DEFAULT);
        final DirectLongList o3TmpIdx = new DirectLongList(4096, MemoryTag.NATIVE_DEFAULT);
        final DirectLongList destOld = new DirectLongList(8192, MemoryTag.NATIVE_DEFAULT);
        final DirectLongList destNew = new DirectLongList(8192, MemoryTag.NATIVE_DEFAULT);
        final DirectLongList sortIdx = new DirectLongList(4096, MemoryTag.NATIVE_DEFAULT);

        // Per-key buffers for src (unsorted then reordered to sorted) and o3
        final long[] srcFixed = new long[keyCount];
        final long[] srcFixedSize = new long[keyCount];
        final long[] srcFixedSorted = new long[keyCount];
        final long[] o3Fixed = new long[keyCount];
        final long[] o3FixedSize = new long[keyCount];
        final MemoryCARWImpl[] srcAux = new MemoryCARWImpl[keyCount];
        final MemoryCARWImpl[] srcData = new MemoryCARWImpl[keyCount];
        final MemoryCARWImpl[] srcAuxSorted = new MemoryCARWImpl[keyCount];
        final MemoryCARWImpl[] srcDataSorted = new MemoryCARWImpl[keyCount];
        final MemoryCARWImpl[] o3Aux = new MemoryCARWImpl[keyCount];
        final MemoryCARWImpl[] o3Data = new MemoryCARWImpl[keyCount];
        final long[] columnTops = new long[keyCount];

        try (
                DedupColumnCommitAddresses o3DedupBuffs = new DedupColumnCommitAddresses();
                DedupColumnCommitAddresses sortBuffs = new DedupColumnCommitAddresses();
                DedupColumnCommitAddresses mergeBuffs = new DedupColumnCommitAddresses()
        ) {
            long ts = 100L;
            final int largeGroupIdx = r.nextInt(groupCount);
            for (int g = 0; g < groupCount; g++) {
                ts += 1 + r.nextInt(50);
                int mode = g == largeGroupIdx ? 2 : r.nextInt(4);
                int sLen;
                int oLen;
                if (g == largeGroupIdx) {
                    sLen = 100 + r.nextInt(401); // 100..500
                    oLen = 50 + r.nextInt(251);
                } else if (mode == 0) {
                    sLen = 1 + r.nextInt(8);
                    oLen = 0;
                } else if (mode == 1) {
                    sLen = 0;
                    oLen = 1 + r.nextInt(8);
                } else {
                    sLen = 1 + r.nextInt(25);
                    oLen = 1 + r.nextInt(25);
                }
                for (int i = 0; i < sLen; i++) {
                    srcTs.add(ts);
                }
                for (int i = 0; i < oLen; i++) {
                    long rowId = o3RawIdx.size() / 2;
                    o3RawIdx.add(ts);
                    o3RawIdx.add(rowId);
                }
            }

            final int srcCount = (int) srcTs.size();
            final int o3RawCount = (int) (o3RawIdx.size() / 2);
            if (srcCount == 0 || o3RawCount == 0) {
                return;
            }

            // Pick a small key domain per column so there are plenty of matches, misses, NULLs, NaNs, and equal-key runs in src.
            final int[] domainSizes = new int[keyCount];
            for (int k = 0; k < keyCount; k++) {
                domainSizes[k] = 3 + r.nextInt(12);
                int type = keyTypes[k];
                if (ColumnType.isVarSize(type)) {
                    srcAux[k] = new MemoryCARWImpl(4096, 64, MemoryTag.NATIVE_DEFAULT);
                    srcData[k] = new MemoryCARWImpl(4096, 64, MemoryTag.NATIVE_DEFAULT);
                    srcAuxSorted[k] = new MemoryCARWImpl(4096, 64, MemoryTag.NATIVE_DEFAULT);
                    srcDataSorted[k] = new MemoryCARWImpl(4096, 64, MemoryTag.NATIVE_DEFAULT);
                    o3Aux[k] = new MemoryCARWImpl(4096, 64, MemoryTag.NATIVE_DEFAULT);
                    o3Data[k] = new MemoryCARWImpl(4096, 64, MemoryTag.NATIVE_DEFAULT);
                } else {
                    int sz = ColumnType.sizeOf(type);
                    srcFixedSize[k] = (long) srcCount * sz;
                    srcFixed[k] = Unsafe.malloc(srcFixedSize[k], MemoryTag.NATIVE_DEFAULT);
                    srcFixedSorted[k] = Unsafe.malloc(srcFixedSize[k], MemoryTag.NATIVE_DEFAULT);
                    o3FixedSize[k] = (long) o3RawCount * sz;
                    o3Fixed[k] = Unsafe.malloc(o3FixedSize[k], MemoryTag.NATIVE_DEFAULT);
                }
            }

            // Choose column tops on timestamp boundaries so rows < top are all NULL without contradicting key order
            // for types where NULL is not the minimum (e.g. FLOAT/DOUBLE NaN or BYTE/SHORT 0).
            if (withColumnTops) {
                for (int k = 0; k < keyCount; k++) {
                    int pick = r.nextInt(3);
                    if (pick == 0) {
                        columnTops[k] = 0;
                    } else if (pick == 1) {
                        columnTops[k] = srcCount;
                    } else {
                        int cut = r.nextInt(srcCount);
                        long cutTs = srcTs.get(cut);
                        while (cut > 0 && srcTs.get(cut - 1) == cutTs) {
                            cut--;
                        }
                        columnTops[k] = cut;
                    }
                }
            }

            // Populate unsorted src and raw o3 key columns
            final StringSink strSink = new StringSink();
            final Utf8StringSink utf8Sink = new Utf8StringSink();
            final int[][] srcTokens = new int[keyCount][srcCount];
            final int[][] o3Tokens = new int[keyCount][o3RawCount];
            for (int k = 0; k < keyCount; k++) {
                int type = keyTypes[k];
                int dom = domainSizes[k];
                for (int i = 0; i < srcCount; i++) {
                    int tok = r.nextInt(dom);
                    srcTokens[k][i] = tok;
                    writeRandomKeyValue(type, tok, r, srcFixed[k], srcAux[k], srcData[k], i, strSink, utf8Sink);
                }
                for (int i = 0; i < o3RawCount; i++) {
                    int tok = r.nextInt(dom);
                    o3Tokens[k][i] = tok;
                    writeRandomKeyValue(type, tok, r, o3Fixed[k], o3Aux[k], o3Data[k], i, strSink, utf8Sink);
                }
            }

            // Sort and deduplicate O3 rows using the production O3 dedup comparator
            o3DedupBuffs.setDedupColumnCount(keyCount);
            long o3Block = o3DedupBuffs.allocateBlock();
            for (int k = 0; k < keyCount; k++) {
                int type = keyTypes[k];
                int valSize = ColumnType.isVarSize(type) ? -1 : ColumnType.sizeOf(type);
                long addr = DedupColumnCommitAddresses.setColValues(o3Block, k, type, valSize, 0);
                if (valSize > 0) {
                    DedupColumnCommitAddresses.setColAddressValues(addr, o3Fixed[k]);
                    DedupColumnCommitAddresses.setO3DataAddressValues(addr, 0);
                } else {
                    DedupColumnCommitAddresses.setColAddressValues(addr, o3Aux[k].addressOf(0), o3Data[k].addressOf(0), o3Data[k].getAppendOffset());
                    DedupColumnCommitAddresses.setO3DataAddressValues(addr, 0, 0, 0);
                }
            }
            o3DedupIdx.setPos(o3RawCount * 2L);
            o3TmpIdx.setPos(o3RawCount * 2L);
            long o3DedupCount = Vect.dedupSortedTimestampIndexIntKeysChecked(
                    o3RawIdx.getAddress(),
                    o3RawCount,
                    o3DedupIdx.getAddress(),
                    o3TmpIdx.getAddress(),
                    keyCount,
                    DedupColumnCommitAddresses.getAddress(o3Block),
                    false
            );
            final long o3IdxAddr;
            final int o3Count;
            if (o3DedupCount == -2) {
                o3IdxAddr = o3RawIdx.getAddress();
                o3Count = o3RawCount;
            } else {
                Assert.assertTrue(o3DedupCount > 0);
                o3IdxAddr = o3DedupIdx.getAddress();
                o3Count = (int) o3DedupCount;
            }

            // Sort src rows within each timestamp using dedupMergeIndexSortKeys (with column tops applied),
            // preserving equal-key runs in src.
            sortBuffs.setDedupColumnCount(keyCount);
            long sortBlock = sortBuffs.allocateBlock();
            for (int k = 0; k < keyCount; k++) {
                int type = keyTypes[k];
                int valSize = ColumnType.isVarSize(type) ? -1 : ColumnType.sizeOf(type);
                long addr = DedupColumnCommitAddresses.setColValues(sortBlock, k, type, valSize, columnTops[k]);
                if (valSize > 0) {
                    DedupColumnCommitAddresses.setColAddressValues(addr, srcFixed[k]);
                    DedupColumnCommitAddresses.setO3DataAddressValues(addr, 0);
                } else {
                    DedupColumnCommitAddresses.setColAddressValues(addr, srcAux[k].addressOf(0), srcData[k].addressOf(0), srcData[k].getAppendOffset());
                    DedupColumnCommitAddresses.setO3DataAddressValues(addr, 0, 0, 0);
                }
            }
            for (int i = 0; i < srcCount; i++) {
                sortIdx.add(srcTs.get(i));
                sortIdx.add(i | (1L << 63));
            }
            Vect.dedupMergeIndexSortKeys(sortIdx.getAddress(), srcCount, keyCount, DedupColumnCommitAddresses.getAddress(sortBlock), true);

            // Materialize sorted src columns in the sorted order; rows < columnTop keep sentinel/garbage values
            // because the comparer must read null_value for them without touching the column buffer.
            for (int k = 0; k < keyCount; k++) {
                int type = keyTypes[k];
                for (int newRow = 0; newRow < srcCount; newRow++) {
                    int oldRow = (int) (sortIdx.get(newRow * 2L + 1) & ~(1L << 63));
                    int tok = newRow < columnTops[k] ? -999 : srcTokens[k][oldRow];
                    writeRandomKeyValue(type, tok, r, srcFixedSorted[k], srcAuxSorted[k], srcDataSorted[k], newRow, strSink, utf8Sink);
                }
            }

            // Configure merge descriptors pointing to sorted src + o3
            mergeBuffs.setDedupColumnCount(keyCount);
            long mergeBlock = mergeBuffs.allocateBlock();
            for (int k = 0; k < keyCount; k++) {
                int type = keyTypes[k];
                int valSize = ColumnType.isVarSize(type) ? -1 : ColumnType.sizeOf(type);
                long addr = DedupColumnCommitAddresses.setColValues(mergeBlock, k, type, valSize, columnTops[k]);
                if (valSize > 0) {
                    DedupColumnCommitAddresses.setColAddressValues(addr, srcFixedSorted[k]);
                    DedupColumnCommitAddresses.setO3DataAddressValues(addr, o3Fixed[k]);
                } else {
                    DedupColumnCommitAddresses.setColAddressValues(addr, srcAuxSorted[k].addressOf(0), srcDataSorted[k].addressOf(0), srcDataSorted[k].getAppendOffset());
                    DedupColumnCommitAddresses.setO3DataAddressValues(addr, o3Aux[k].addressOf(0), o3Data[k].addressOf(0), o3Data[k].getAppendOffset());
                }
            }
            long mergeBuffsAddr = DedupColumnCommitAddresses.getAddress(mergeBlock);

            // Confirm src precondition holds
            Assert.assertEquals(-1, Vect.dedupColumnFindKeyDisorder(srcTs.getAddress(), 0, srcCount - 1, keyCount, mergeBuffsAddr));

            // Test both full range and a non-zero subrange
            long[][] ranges = {
                    {0, srcCount - 1, 0, o3Count - 1},
                    {srcCount / 4, srcCount - 1 - srcCount / 4, o3Count / 4, o3Count - 1 - o3Count / 4}
            };
            for (long[] range : ranges) {
                long sLo = range[0];
                long sHi = range[1];
                long oLo = range[2];
                long oHi = range[3];
                if (sLo > sHi || oLo > oHi) {
                    continue;
                }
                long maxRows = (sHi - sLo + 1) + (oHi - oLo + 1);
                destOld.setPos(maxRows * 2);
                destNew.setPos(maxRows * 2);

                for (int m = 0; m < 2; m++) {
                    boolean skipMode = m == 1;
                    long oldCount = Vect.mergeDedupTimestampWithLongIndexIntKeys(
                            srcTs.getAddress(), sLo, sHi,
                            o3IdxAddr, oLo, oHi,
                            destOld.getAddress(), keyCount, mergeBuffsAddr, skipMode, false
                    );
                    Vect.dedupMergeIndexSortKeys(destOld.getAddress(), oldCount, keyCount, mergeBuffsAddr, true);

                    long newCount = Vect.mergeDedupTimestampWithLongIndexIntKeys(
                            srcTs.getAddress(), sLo, sHi,
                            o3IdxAddr, oLo, oHi,
                            destNew.getAddress(), keyCount, mergeBuffsAddr, skipMode, true
                    );

                    Assert.assertEquals("merged count mismatch", oldCount, newCount);
                    Assert.assertEquals(
                            "key-ordered merge output not sorted",
                            0,
                            Vect.dedupMergeIndexSortKeys(destNew.getAddress(), newCount, keyCount, mergeBuffsAddr, false)
                    );
                    assertEqualLongs(destOld.getAddress(), destNew.getAddress(), (int) (newCount * 2));
                }
            }
        } finally {
            Misc.free(srcTs);
            Misc.free(o3RawIdx);
            Misc.free(o3DedupIdx);
            Misc.free(o3TmpIdx);
            Misc.free(destOld);
            Misc.free(destNew);
            Misc.free(sortIdx);
            for (int k = 0; k < keyCount; k++) {
                if (srcFixed[k] != 0) {
                    Unsafe.free(srcFixed[k], srcFixedSize[k], MemoryTag.NATIVE_DEFAULT);
                }
                if (srcFixedSorted[k] != 0) {
                    Unsafe.free(srcFixedSorted[k], srcFixedSize[k], MemoryTag.NATIVE_DEFAULT);
                }
                if (o3Fixed[k] != 0) {
                    Unsafe.free(o3Fixed[k], o3FixedSize[k], MemoryTag.NATIVE_DEFAULT);
                }
                Misc.free(srcAux[k]);
                Misc.free(srcData[k]);
                Misc.free(srcAuxSorted[k]);
                Misc.free(srcDataSorted[k]);
                Misc.free(o3Aux[k]);
                Misc.free(o3Data[k]);
            }
        }
    }

    private static void writeRandomKeyValue(
            int columnType,
            int tok,
            Rnd r,
            long fixedBuf,
            MemoryCARWImpl auxMem,
            MemoryCARWImpl dataMem,
            int row,
            StringSink strSink,
            Utf8StringSink utf8Sink
    ) {
        // tok == -999 writes sentinel garbage for rows below columnTop (must never be read as key value)
        switch (columnType) {
            case ColumnType.BYTE: {
                byte v = tok == -999 ? (byte) 123 : (tok == 0 ? 0 : (byte) (tok - 5));
                Unsafe.putByte(fixedBuf + row, v);
                break;
            }
            case ColumnType.SHORT: {
                short v = tok == -999 ? (short) 12345 : (tok == 0 ? 0 : (short) ((tok - 5) * 300));
                Unsafe.putShort(fixedBuf + (long) row * Short.BYTES, v);
                break;
            }
            case ColumnType.INT:
            case ColumnType.SYMBOL: {
                int v = tok == -999 ? 0x5a5a5a5a : (tok == 0 ? Numbers.INT_NULL : (tok - 5) * 1000);
                Unsafe.putInt(fixedBuf + (long) row * Integer.BYTES, v);
                break;
            }
            case ColumnType.FLOAT: {
                int bits;
                if (tok == -999) {
                    bits = Float.floatToRawIntBits(42.5f);
                } else if (tok == 0) {
                    // Mix quiet/signaling/negative NaN payloads: all must compare equal as one NaN
                    int[] nanBits = {0x7fc00000, 0x7fc00001, 0xffc00000, 0x7f800001, 0xffffffff};
                    bits = nanBits[r.nextInt(nanBits.length)];
                } else if (tok == 1) {
                    bits = Float.floatToRawIntBits(Float.NEGATIVE_INFINITY);
                } else if (tok == 2) {
                    bits = Float.floatToRawIntBits(-0.0f);
                } else if (tok == 3) {
                    bits = Float.floatToRawIntBits(0.0f);
                } else if (tok == 4) {
                    bits = Float.floatToRawIntBits(Float.POSITIVE_INFINITY);
                } else {
                    bits = Float.floatToRawIntBits((tok - 8) * 1.25f);
                }
                Unsafe.putInt(fixedBuf + (long) row * Float.BYTES, bits);
                break;
            }
            case ColumnType.LONG: {
                long v = tok == -999 ? 0x5a5a5a5a5a5a5a5aL : (tok == 0 ? Numbers.LONG_NULL : (tok - 5) * 1_000_000L);
                Unsafe.putLong(fixedBuf + (long) row * Long.BYTES, v);
                break;
            }
            case ColumnType.DOUBLE: {
                long bits;
                if (tok == -999) {
                    bits = Double.doubleToRawLongBits(42.5);
                } else if (tok == 0) {
                    long[] nanBits = {
                            0x7ff8000000000000L,
                            0x7ff8000000000001L,
                            0xfff8000000000000L,
                            0x7ff0000000000001L,
                            0xffffffffffffffffL
                    };
                    bits = nanBits[r.nextInt(nanBits.length)];
                } else if (tok == 1) {
                    bits = Double.doubleToRawLongBits(Double.NEGATIVE_INFINITY);
                } else if (tok == 2) {
                    bits = Double.doubleToRawLongBits(-0.0);
                } else if (tok == 3) {
                    bits = Double.doubleToRawLongBits(0.0);
                } else if (tok == 4) {
                    bits = Double.doubleToRawLongBits(Double.POSITIVE_INFINITY);
                } else {
                    bits = Double.doubleToRawLongBits((tok - 8) * 1.25);
                }
                Unsafe.putLong(fixedBuf + (long) row * Double.BYTES, bits);
                break;
            }
            case ColumnType.UUID: {
                long off = (long) row * 16;
                if (tok == -999) {
                    Unsafe.putLong(fixedBuf + off, 999L);
                    Unsafe.putLong(fixedBuf + off + 8, 999L);
                } else if (tok == 0) {
                    Unsafe.putLong(fixedBuf + off, Numbers.LONG_NULL);
                    Unsafe.putLong(fixedBuf + off + 8, Numbers.LONG_NULL);
                } else {
                    Unsafe.putLong(fixedBuf + off, tok * 17L);
                    Unsafe.putLong(fixedBuf + off + 8, (tok / 3) - 2L);
                }
                break;
            }
            case ColumnType.LONG256: {
                long off = (long) row * 32;
                if (tok == -999) {
                    for (int w = 0; w < 4; w++) {
                        Unsafe.putLong(fixedBuf + off + (long) w * 8, 777L);
                    }
                } else if (tok == 0) {
                    for (int w = 0; w < 4; w++) {
                        Unsafe.putLong(fixedBuf + off + (long) w * 8, Numbers.LONG_NULL);
                    }
                } else {
                    Unsafe.putLong(fixedBuf + off, tok);
                    Unsafe.putLong(fixedBuf + off + 8, tok / 2);
                    Unsafe.putLong(fixedBuf + off + 16, tok / 3);
                    Unsafe.putLong(fixedBuf + off + 24, (tok / 4) - 2L);
                }
                break;
            }
            case ColumnType.VARCHAR: {
                if (tok == -999) {
                    utf8Sink.clear();
                    utf8Sink.put("sentinel-below-top");
                    VarcharTypeDriver.appendValue(auxMem, dataMem, utf8Sink);
                } else if (tok == 0) {
                    VarcharTypeDriver.appendValue(auxMem, dataMem, null);
                } else if (tok == 1) {
                    utf8Sink.clear();
                    VarcharTypeDriver.appendValue(auxMem, dataMem, utf8Sink);
                } else if (tok <= 6) {
                    // Inlined (1..9 bytes)
                    utf8Sink.clear();
                    utf8Sink.repeat((char) ('a' + (tok % 5)), tok - 1);
                    VarcharTypeDriver.appendValue(auxMem, dataMem, utf8Sink);
                } else {
                    // Non-inlined (>9 bytes)
                    utf8Sink.clear();
                    utf8Sink.put("long-prefix-").put(tok);
                    VarcharTypeDriver.appendValue(auxMem, dataMem, utf8Sink);
                }
                break;
            }
            case ColumnType.STRING: {
                auxMem.putLong(dataMem.getAppendOffset());
                if (tok == -999) {
                    dataMem.putStr("sentinel");
                } else if (tok == 0) {
                    dataMem.putNullStr();
                } else if (tok == 1) {
                    dataMem.putStr("");
                } else {
                    strSink.clear();
                    char ch = (char) ('a' + (tok % 4));
                    for (int c = 0; c < tok; c++) {
                        strSink.put(ch);
                    }
                    dataMem.putStr(strSink);
                }
                break;
            }
            case ColumnType.BINARY: {
                auxMem.putLong(dataMem.getAppendOffset());
                if (tok == -999) {
                    dataMem.putLong(4);
                    dataMem.putInt(0x12345678);
                } else if (tok == 0) {
                    dataMem.putNullBin();
                } else if (tok == 1) {
                    dataMem.putLong(0);
                } else {
                    int len = tok;
                    dataMem.putLong(len);
                    for (int b = 0; b < len; b++) {
                        dataMem.putByte((byte) ((tok * 31 + b) & 0xff));
                    }
                }
                break;
            }
            default:
                throw new AssertionError("unsupported type: " + columnType);
        }
    }

    private static long getIndexChecked(DirectLongList keyList, long p) {
        Assert.assertTrue("key index not in expected range", p >= 0 && p < keyList.size());
        return keyList.get(p);
    }

    private static String printMergeIndex(DirectLongList dest) {
        StringSink sink = new StringSink();
        for (int i = 0; i < dest.size(); i += 2) {
            long bit_index = getIndexChecked(dest, i + 1);
            char bit = bit_index < 0 ? 's' : 'i';
            long index = bit_index & ~(1L << 63);
            if (i > 0) {
                sink.put(", ");
            }
            sink.put(getIndexChecked(dest, i)).put(' ').put(index).put(':').put(bit);
        }
        return sink.toString();
    }

    private static void putDedupKey(int keySize, long keysAddr, int row, int value) {
        final long keyAddr = keysAddr + (long) row * keySize;
        Vect.memset(keyAddr, keySize, 0);
        switch (keySize) {
            case Byte.BYTES -> Unsafe.putByte(keyAddr, (byte) value);
            case Short.BYTES -> Unsafe.putShort(keyAddr, (short) value);
            case Integer.BYTES -> Unsafe.putInt(keyAddr, value);
            // the low 8 bytes of a wider key
            default -> Unsafe.putLong(keyAddr, value);
        }
    }

    private void assertDedupTimestampOnly(Rnd rnd, int indexLen, boolean isSkipMode) {
        try (
                DirectLongList index = new DirectLongList(indexLen * 2L, MemoryTag.NATIVE_DEFAULT);
                DirectLongList copy = new DirectLongList(indexLen * 2L, MemoryTag.NATIVE_DEFAULT)
        ) {
            // Row ids are assigned in commit order. Rows with the same timestamp are duplicates:
            // UPSERT keeps the last of them, SKIP keeps the first.
            LongList expected = new LongList();
            long tsVal = 1000;
            for (int i = 0; i < indexLen; i++) {
                if (i > 0 && rnd.nextDouble() < 0.3) {
                    tsVal += 1 + rnd.nextInt(50);
                }
                index.add(tsVal);
                index.add(i);
                int last = expected.size() - 2;
                if (last < 0 || expected.getQuick(last) != tsVal) {
                    expected.add(tsVal, i);
                } else if (!isSkipMode) {
                    expected.setQuick(last + 1, i);
                }
            }
            copy.setPos(indexLen * 2L);

            long dedupCount = Vect.dedupSortedTimestampIndexIntKeysChecked(
                    index.getAddress(),
                    indexLen,
                    index.getAddress(),
                    copy.getAddress(),
                    0,
                    0,
                    isSkipMode
            );
            Assert.assertEquals(expected.size() / 2, dedupCount);
            for (int i = 0; i < dedupCount; i++) {
                Assert.assertEquals("timestamp at " + i, expected.getQuick(2 * i), getIndexChecked(index, 2L * i));
                Assert.assertEquals("row id at " + i, expected.getQuick(2 * i + 1), getIndexChecked(index, 2L * i + 1));
            }
        }
    }

    private void assertDedupWithKey(Rnd rnd, int indexLen, boolean isSkipMode) {
        int keyCount = 1 + rnd.nextInt(3);
        assert keyCount > 0 && keyCount < 5;

        ObjList<DirectLongList> keys = new ObjList<>();
        int keyMax = 1 + rnd.nextInt(4);

        try (DirectLongList index = new DirectLongList(indexLen * 2L, MemoryTag.NATIVE_DEFAULT)) {
            for (int i = 0; i < keyCount; i++) {
                keys.add(new DirectLongList(indexLen, MemoryTag.NATIVE_DEFAULT));
            }

            LongHashSet distinctKeys = new LongHashSet();
            // Row ids are assigned in commit order. Rows with the same timestamp and keys are duplicates:
            // UPSERT keeps the last of them, SKIP keeps the first.
            LongIntHashMap expectedRowByTsAndKey = new LongIntHashMap();
            LongList tsAndKey = new LongList();

            // Generate data
            int tsVal = 1000;
            for (int i = 0; i < indexLen; i++) {
                if (rnd.nextDouble() < 0.1) {
                    tsVal += rnd.nextInt(50);
                }
                index.add(tsVal);
                index.add(i);

                // Encode keys in 4 byte integer
                int combinedKey = 0;
                for (int k = 0; k < keyCount; k++) {
                    int keyVal = rnd.nextInt(keyMax);
                    keys.get(k).add(keyVal);
                    combinedKey = combinedKey << 8;
                    combinedKey += keyVal;
                }
                long distinctKey = Numbers.encodeLowHighInts(tsVal, combinedKey);
                distinctKeys.add(distinctKey);
                if (!isSkipMode || expectedRowByTsAndKey.excludes(distinctKey)) {
                    expectedRowByTsAndKey.put(distinctKey, i);
                }
                tsAndKey.add(Numbers.encodeLowHighInts(combinedKey, tsVal));
            }

            // Squash keys from longs to ints
            for (int k = 0; k < keyCount; k++) {
                DirectLongList keyList = keys.get(k);
                for (int i = 0; i < (indexLen + 1) / 2; i++) {
                    int high = 2 * i + 1 < indexLen ? (int) getIndexChecked(keyList, 2L * i + 1) : 0;
                    int low = 2 * i < indexLen ? (int) getIndexChecked(keyList, 2L * i) : 0;
                    keyList.set(i, Numbers.encodeLowHighInts(low, high));
                }
            }

            try (DedupColumnCommitAddresses colBuffs = new DedupColumnCommitAddresses()) {
                try (DirectLongList copy = new DirectLongList(indexLen * 2L, MemoryTag.NATIVE_DEFAULT)) {
                    colBuffs.setDedupColumnCount(keyCount);
                    long dedupColBuffPtr = colBuffs.allocateBlock();
                    for (int k = 0; k < keyCount; k++) {
                        long addr = DedupColumnCommitAddresses.setColValues(
                                dedupColBuffPtr,
                                k,
                                ColumnType.SYMBOL,
                                4,
                                0
                        );

                        DedupColumnCommitAddresses.setColAddressValues(
                                addr,
                                keys.get(k).getAddress(),
                                0L,
                                0L
                        );

                        DedupColumnCommitAddresses.setO3DataAddressValues(
                                addr,
                                0L,
                                0L,
                                0L
                        );

                        DedupColumnCommitAddresses.setReservedValuesSet2(
                                addr,
                                0L,
                                0L
                        );
                    }
                    copy.setPos(indexLen * 2L);

                    long dedupCount = Vect.dedupSortedTimestampIndexIntKeysChecked(
                            index.getAddress(),
                            indexLen,
                            index.getAddress(),
                            copy.getAddress(),
                            keyCount,
                            DedupColumnCommitAddresses.getAddress(dedupColBuffPtr),
                            isSkipMode
                    );
                    if (distinctKeys.size() == indexLen && dedupCount == -2) {
                        // No duplicates detected and that's correct. Assert that index is not messed up.
                        dedupCount = indexLen;
                    } else {
                        Assert.assertEquals(distinctKeys.size(), dedupCount);
                    }

                    // assert indexes of the rows are distinct and in correct range
                    boolean[] indexFound = new boolean[(int) indexLen];
                    tsAndKey.sort();
                    int expectedValueIndex = -1;
                    long expectedValue = -1;

                    for (int i = 0; i < dedupCount; i++) {
                        expectedValueIndex = getNextDistinctIndex(tsAndKey, expectedValueIndex, expectedValue);
                        expectedValue = tsAndKey.get(expectedValueIndex);

                        long rowIndex = getIndexChecked(index, i * 2L + 1L);
                        Assert.assertTrue("row index not in expected range", rowIndex >= 0 && rowIndex < indexLen);
                        Assert.assertFalse("row index is not distinct", indexFound[(int) rowIndex]);
                        indexFound[(int) rowIndex] = true;

                        Assert.assertEquals(Numbers.decodeHighInt(expectedValue), getIndexChecked(index, i * 2L));
                        int expectedCombinedKey = Numbers.decodeLowInt(expectedValue);

                        int combinedKey = 0;
                        for (int k = 0; k < keyCount; k++) {
                            DirectLongList keyList = keys.get(k);
                            Assert.assertTrue("key index not in expected range", rowIndex / 2L < keyList.size());
                            long keyLong = getIndexChecked(keyList, rowIndex / 2L);
                            int key = rowIndex % 2 == 0 ? Numbers.decodeLowInt(keyLong) : Numbers.decodeHighInt(keyLong);
                            Assert.assertTrue(key < 256);
                            combinedKey = combinedKey << 8;
                            combinedKey += key;
                        }

                        Assert.assertEquals(expectedCombinedKey, combinedKey);
                        Assert.assertEquals(
                                "unexpected row kept for a duplicate group",
                                expectedRowByTsAndKey.get(Numbers.encodeLowHighInts(Numbers.decodeHighInt(expectedValue), combinedKey)),
                                rowIndex
                        );
                    }
                }
            }
        } finally {
            Misc.freeObjList(keys);
        }
    }

    private void assertEqualLongs(long expected, long actual, int longCount) {
        for (int i = 0; i < longCount; i++) {
            if (Unsafe.getLong(expected + i * 8L) != Unsafe.getLong(actual + i * 8L)) {
                Assert.assertEquals("Longs at " + i + " are not equal", Unsafe.getLong(expected + i * 8L), Unsafe.getLong(actual + i * 8L));
            }
        }
    }

    private void assertIndexAsc(int count, long indexAddr) {
        long v = Unsafe.getLong(indexAddr);
        for (int i = 1; i < count; i++) {
            long next = Unsafe.getLong(indexAddr + i * 2L * Long.BYTES);
            Assert.assertTrue(next >= v);
            v = next;
        }
    }

    private void assertIndexAsc(int count, long indexAddr, long initialAddrA, long initialAddrB, long min, long max) {
        long v = Unsafe.getLong(indexAddr);
        Assert.assertTrue(v >= min && v <= max);
        for (int i = 1; i < count; i++) {
            long ts = Unsafe.getLong(indexAddr + i * 2L * Long.BYTES);
            long idx = Unsafe.getLong(indexAddr + i * 2L * Long.BYTES + Long.BYTES);
            Assert.assertTrue(ts >= min && ts <= max);
            Assert.assertTrue(ts >= v);
            if (idx < 0) {
                Assert.assertEquals(ts, Unsafe.getLong(initialAddrA + idx * Long.BYTES));
            } else {
                idx = (idx << 1) >> 1;
                Assert.assertEquals(ts, Unsafe.getLong(initialAddrB + idx * 2L * Long.BYTES));
            }

            v = ts;
        }
    }

    private int getNextDistinctIndex(LongList sortedList, int nextIndex, long expectedValue) {
        //noinspection StatementWithEmptyBody
        while (sortedList.get(++nextIndex) == expectedValue) ;
        return nextIndex;
    }

    private String printTsIndexWithDedupKey(DirectLongList tsIndex, DirectLongList key) {
        StringSink sink = new StringSink();
        for (int i = 0; i < tsIndex.size() / 2; i++) {
            if (i > 0) {
                sink.put(", ");
            }

            long tsVal = getIndexChecked(tsIndex, i * 2L);
            long value = getIndexChecked(key, i / 2);
            int keyVal = i % 2 == 1 ? Numbers.decodeHighInt(value) : Numbers.decodeLowInt(value);
            sink.put(tsVal).put(':').put(keyVal);
        }
        return sink.toString();
    }

    private String printTsWithDedupKey(DirectLongList ts, DirectLongList key) {
        StringSink sink = new StringSink();
        for (int i = 0; i < ts.size(); i++) {
            if (i > 0) {
                sink.put(", ");
            }

            long tsVal = getIndexChecked(ts, i);
            long value = getIndexChecked(key, i / 2);
            int keyVal = i % 2 == 1 ? Numbers.decodeHighInt(value) : Numbers.decodeLowInt(value);
            sink.put(tsVal).put(':').put(keyVal);
        }
        return sink.toString();
    }

    private long seedAndSort(int count) {
        final long indexAddr = Unsafe.malloc(count * 2L * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        seedMem2Longs(count, indexAddr);
        Vect.sortLongIndexAscInPlace(indexAddr, count);
        return indexAddr;
    }

    private void seedMem1Long(int count, long p, long min, long max) {
        for (int i = 0; i < count; i++) {
            final long z = min + (max > min ? rnd.nextLong(max - min) : 0);
            Unsafe.putLong(p + (long) i * Long.BYTES, z);
        }
    }

    private void seedMem2Longs(int count, long p) {
        for (int i = 0; i < count; i++) {
            final long z = rnd.nextPositiveLong();
            Unsafe.putLong(p + i * 2L * Long.BYTES, z);
            Unsafe.putLong(p + i * 2L * Long.BYTES + 8, i);
        }
    }

    private void seedMem2Longs(int count, long p, long min, long max) {
        for (int i = 0; i < count; i++) {
            final long z = min + (max > min ? rnd.nextLong(max - min) : 0);
            Unsafe.putLong(p + i * 2L * Long.BYTES, z);
            Unsafe.putLong(p + i * 2L * Long.BYTES + 8, i);
        }
    }

    private String[] strColAsStringArray(MemoryCMARW dataMemA, MemoryCMARW auxMemA, int rowCount) {
        String[] strings = new String[rowCount];
        for (int i = 0; i < rowCount; i++) {
            CharSequence cs = dataMemA.getStrA(auxMemA.getLong(i * 8L));
            strings[i] = Chars.toString(cs);
        }
        return strings;
    }

    private void testQuickSort(int count) {
        final int size = count * 2 * Long.BYTES;
        final long indexAddr = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            seedMem2Longs(count, indexAddr);
            Vect.quickSortLongIndexAscInPlace(indexAddr, count);
            assertIndexAsc(count, indexAddr);
        } finally {
            Unsafe.free(indexAddr, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private void testSort(int count) {
        final int size = count * 2 * Long.BYTES;
        final long indexAddr = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            seedMem2Longs(count, indexAddr);
            Vect.sortLongIndexAscInPlace(indexAddr, count);
            assertIndexAsc(count, indexAddr);
        } finally {
            Unsafe.free(indexAddr, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private void testSortAB(int aCount, int bCount, long min, long max, long errorResult) {
        final int sizeA = aCount * 2 * Long.BYTES;
        final int sizeB = bCount * 2 * Long.BYTES;

        final int resultSize = sizeA + sizeB;
        final long aAddr = Unsafe.malloc(resultSize, MemoryTag.NATIVE_DEFAULT);
        final long bAddr = Unsafe.malloc(sizeB, MemoryTag.NATIVE_DEFAULT);
        final long cpyAddr = Unsafe.malloc(resultSize, MemoryTag.NATIVE_DEFAULT);

        final long aAddrCopy = Unsafe.malloc(sizeA, MemoryTag.NATIVE_DEFAULT);
        final long bAddrCopy = Unsafe.malloc(sizeB, MemoryTag.NATIVE_DEFAULT);

        try {
            seedMem1Long(aCount, aAddr, min, max);
            seedMem2Longs(bCount, bAddr, min, max);

            Vect.memcpy(aAddrCopy, aAddr, sizeA);
            Vect.memcpy(bAddrCopy, bAddr, sizeB);

            long rowCount = Vect.radixSortABLongIndexAsc(aAddr, aCount, bAddr, bCount, aAddr, cpyAddr, min, max);
            if (errorResult < 0) {
                // The test expects an error
                Assert.assertEquals(errorResult, rowCount);
                return;
            }

            Assert.assertEquals(aCount + bCount, rowCount);
            assertIndexAsc(aCount + bCount, aAddr, aAddrCopy, bAddrCopy, min, max);
        } finally {
            Unsafe.free(aAddr, resultSize, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(bAddr, sizeB, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(cpyAddr, resultSize, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(aAddrCopy, sizeA, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(bAddrCopy, sizeB, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private void testSortLongIndexPattern(int count, int pattern, boolean isIndexDescending) {
        final long size = Math.max(1, count) * 2L * Long.BYTES;
        final long indexAddr = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            final long[][] expected = new long[count][];
            for (int i = 0; i < count; i++) {
                final long key = switch (pattern) {
                    case 0 -> 42;
                    case 1 -> i;
                    case 2 -> count - i;
                    // organ pipe
                    case 3 -> Math.min(i, count - i);
                    // sawtooth
                    case 4 -> i % 8;
                    // ascending signed values with the sign bit flipped, the way TableWriterSegmentCopyInfo
                    // sorts timestamps, the unsigned order must match the signed order of the values
                    case 5 -> (i - count / 2L) ^ Long.MIN_VALUE;
                    // full 64-bit range, half of the keys have the sign bit set
                    default -> rnd.nextLong();
                };
                final long index = isIndexDescending ? count - i : i;
                Unsafe.putLong(indexAddr + i * 2L * Long.BYTES, key);
                Unsafe.putLong(indexAddr + i * 2L * Long.BYTES + Long.BYTES, index);
                expected[i] = new long[]{key, index};
            }
            // arrays under 600 pairs order equal keys by index, larger arrays keep the input order of equal keys
            final boolean isTieByIndex = count < 600;
            Arrays.sort(expected, (l, r) -> {
                final int cmp = Long.compareUnsigned(l[0], r[0]);
                return cmp != 0 || !isTieByIndex ? cmp : Long.compareUnsigned(l[1], r[1]);
            });

            Vect.sortLongIndexAscInPlace(indexAddr, count);

            for (int i = 0; i < count; i++) {
                final String message = "count " + count + ", pattern " + pattern
                        + ", descending index " + isIndexDescending + ", pair " + i;
                Assert.assertEquals(message, expected[i][0], Unsafe.getLong(indexAddr + i * 2L * Long.BYTES));
                Assert.assertEquals(message, expected[i][1], Unsafe.getLong(indexAddr + i * 2L * Long.BYTES + Long.BYTES));
            }
        } finally {
            Unsafe.free(indexAddr, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private void testSortManySegments(long startTs, long tsIncrement, long rowsPerCommit, long commits, int segmentCount, boolean withLag, int expectedFailure) {
        // To simplify assertion, make lag rows same as very other segment
        long lagRows = withLag ? commits * rowsPerCommit : 0;
        long maxTs = startTs + tsIncrement * rowsPerCommit * commits;
        int tsBytes = (int) Math.ceil((Long.SIZE - Long.numberOfLeadingZeros(maxTs - startTs)) / 8.0);
        int oneForLag = withLag ? 1 : 0;
        int txnBytes = (int) Math.ceil((Long.SIZE - Long.numberOfLeadingZeros(commits * segmentCount - 1 + oneForLag)) / 8.0);

        Assume.assumeTrue(tsBytes + txnBytes <= 8);

        int segmentBytes = (int) Math.ceil((Long.SIZE - Long.numberOfLeadingZeros(segmentCount - 1 + oneForLag)) / 8.0);

        long rowsPerSegment = rowsPerCommit * commits;
        long totalRows = rowsPerSegment * segmentCount + lagRows;

        Assume.assumeTrue(totalRows < 2E6 && totalRows > 0);

        try (DirectLongList segmentAddresses = new DirectLongList(4, MemoryTag.NATIVE_DEFAULT)) {
            long allocationSize = totalRows * 3L * Long.BYTES + Long.BYTES;
            long buf1 = Unsafe.malloc(allocationSize, MemoryTag.NATIVE_DEFAULT);
            long buf2 = Unsafe.malloc(allocationSize, MemoryTag.NATIVE_DEFAULT);
            for (int s = 0; s < segmentCount; s++) {
                segmentAddresses.add(Unsafe.malloc(rowsPerSegment * 2L * Long.BYTES, MemoryTag.NATIVE_DEFAULT));
            }
            long lagBuf = Unsafe.malloc(lagRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);

            try (TableWriterSegmentCopyInfo segmentCopyInfo = new TableWriterSegmentCopyInfo()) {

                for (int s = 0; s < segmentCount; s++) {
                    long segmentAddr = segmentAddresses.get(s);
                    long ts = startTs;
                    for (int c = 0; c < commits; c++) {
                        for (int r = 0; r < rowsPerCommit; r++) {
                            Unsafe.putLong(segmentAddr + (c * rowsPerCommit + r) * 2L * Long.BYTES, ts);
                            ts += tsIncrement;
                        }
                        segmentCopyInfo.addTxn((long) c * rowsPerCommit, c * segmentCount + s, rowsPerCommit, s, startTs, ts - tsIncrement, true);
                    }
                    segmentCopyInfo.addSegment(1, s, 0, commits * rowsPerCommit, false);
                }

                for (int lr = 0; lr < lagRows; lr++) {
                    Unsafe.putLong(lagBuf + (long) lr * Long.BYTES, startTs + tsIncrement * lr);
                }

                long indexFormat = Vect.radixSortManySegmentsIndexAsc(
                        buf1,
                        buf2,
                        segmentAddresses.getAddress(),
                        segmentCount,
                        segmentCopyInfo.getTxnInfoAddress(),
                        commits * segmentCount,
                        rowsPerCommit,
                        lagBuf,
                        lagRows,
                        startTs,
                        maxTs,
                        totalRows,
                        Vect.SHUFFLE_INDEX_FORMAT
                );

                if (expectedFailure < 0) {
                    Assert.assertEquals(indexFormat, expectedFailure);
                    return;
                }
                Assert.assertTrue("Internal sort failure: " + indexFormat, Vect.isIndexSuccess(indexFormat));

                // Assert the data
                long lastTs = startTs;
                long segmentIdMask = (1L << (segmentBytes * 8)) - 1;
                for (long r = 0; r < totalRows; r++) {
                    long ts = Unsafe.getLong(buf1 + r * 2L * Long.BYTES);
                    long idx = Unsafe.getLong(buf1 + r * 2L * Long.BYTES + Long.BYTES);

                    if (ts < lastTs) {
                        Assert.fail("Micros are not in order, row=" + r + ", actual=" + ts + ", last=" + lastTs);
                    }
                    lastTs = ts;

                    int divider = segmentCount + (withLag ? 1 : 0);
                    long segmentId = idx & segmentIdMask;
                    long segmentRow = idx >> (segmentBytes * 8);

                    if (startTs + (r / divider) * tsIncrement != ts) {
                        Assert.assertEquals(Long.toString(r), startTs + (r / divider) * tsIncrement, ts);
                    }

                    if (withLag) {
                        if (r % divider == 0) {
                            // Lag rows should have segmentId as segmentCount, e.g. last virtual segment
                            Assert.assertEquals(segmentCount, segmentId);
                        } else {
                            Assert.assertEquals(r % divider - 1, segmentId);
                        }
                    } else {
                        Assert.assertEquals(r % divider, segmentId);
                    }
                    Assert.assertEquals(segmentRow, r / divider);

                }

            } finally {
                for (int s = 0; s < segmentCount; s++) {
                    Unsafe.free(segmentAddresses.get(s), rowsPerSegment * 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                }
                Unsafe.free(lagBuf, lagRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(buf1, allocationSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(buf2, allocationSize, MemoryTag.NATIVE_DEFAULT);
            }
        }
    }

    private String[] varcharColAsStringArray(MemoryCMARW dataMemA, MemoryCMARW auxMemA, int rowCount) {
        String[] strings = new String[rowCount];
        StringSink sink = new StringSink();
        for (int i = 0; i < rowCount; i++) {
            Utf8Sequence utf8Sequence = VarcharTypeDriver.getSplitValue(auxMemA, dataMemA, i, 1);
            if (utf8Sequence == null) {
                strings[i] = null;
            } else {
                sink.clear();
                sink.put(utf8Sequence);
                strings[i] = Chars.toString(sink);
            }
        }
        return strings;
    }

    static {
        Os.init();
        Net.init();
    }
}
