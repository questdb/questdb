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

package io.questdb.test.griffin.batch.kernel;

import io.questdb.cairo.CairoException;
import io.questdb.griffin.batch.kernel.NativeKeySet;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The JNI contract of the key-set kernel that the batch engine's SEMI and ANTI joins use: its descriptor layout, the
 * lookups of each key kind and width, NULL keys, row mappings, the errors of misuse, and a build that lanes collect and
 * partitions finalize on several threads at once, for each content: keys, rows and summaries. Expected rows come from
 * a hash set of the keys, a map of the build rows of each key, and comparisons of {@link Numbers#lessThan}.
 */
public class NativeKeySetTest extends AbstractCairoTest {
    private static final long ALLOCATOR = Unsafe.getNativeAllocator(MemoryTag.NATIVE_JOIN_MAP);

    @Test
    public void testByteKeysOfVariableWidth() throws Exception {
        assertMemoryLeak(() -> {
            final long set = NativeKeySet.create(ALLOCATOR, 0, NativeKeySet.KEY_KIND_BYTES, 3, 1, null);
            try {
                final long lane = NativeKeySet.createLane(set, null);
                // the empty key is a key like any other
                try (KeyBatch build = KeyBatch.ofStrings("a", "", "bc", "a", "\u00e9\u20ac")) {
                    NativeKeySet.collect(lane, build.address, null);
                    finalizeAll(set, lane);
                } finally {
                    NativeKeySet.destroyLane(lane);
                }
                Assert.assertEquals(4, NativeKeySet.distinctCount(set));
                try (KeyBatch probe = KeyBatch.ofStrings("b", "", "a", "bc ", "bc", "\u00e9\u20ac")) {
                    assertProbe(set, probe, NativeKeySet.MODE_SEMI, 1, 2, 4, 5);
                    assertProbe(set, probe, NativeKeySet.MODE_ANTI, 0, 3);
                }
            } finally {
                NativeKeySet.destroy(set);
            }
        });
    }

    @Test
    public void testDenseAndUnchainedIntegerKeys() throws Exception {
        assertMemoryLeak(() -> {
            // keys over a compact range take the bitmap, keys spread over the whole range the hash table; NULL, the
            // type's smallest value, matches NULL in both and does not widen the range of the bitmap
            assertIntegerKeys(new long[]{5, 7, Numbers.LONG_NULL, 9, 5, 12}, NativeKeySet.REPRESENTATION_DENSE);
            assertIntegerKeys(new long[]{-4_000_000_000_000L, 7, Numbers.LONG_NULL, Long.MAX_VALUE, 5, -1}, NativeKeySet.REPRESENTATION_UNCHAINED);
        });
    }

    @Test
    public void testErrors() throws Exception {
        assertMemoryLeak(() -> {
            assertCreateFails(8, 5, "invalid key kind [kind=5]");
            assertCreateFails(3, NativeKeySet.KEY_KIND_INTEGER, "integer keys must be 1, 2, 4 or 8 bytes wide [width=3]");
            final long set = NativeKeySet.create(ALLOCATOR, 8, NativeKeySet.KEY_KIND_INTEGER, 2, 1, null);
            try (KeyBatch keys = KeyBatch.ofLongs(1, 2)) {
                final long out = Unsafe.malloc(2 * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                try {
                    NativeKeySet.probe(set, keys.address, NativeKeySet.MODE_SEMI, out);
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "key set is probed before all its partitions are finalized");
                } finally {
                    Unsafe.free(out, 2 * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                NativeKeySet.destroy(set);
            }
        });
    }

    @Test
    public void testKeyBatchLayout() {
        Assert.assertEquals(NativeKeySet.KEY_BATCH_SIZE, NativeKeySet.keyBatchSize());
        Assert.assertEquals(NativeKeySet.ROW_CURSOR_SIZE, NativeKeySet.rowCursorSize());
    }

    @Test
    public void testContentErrors() throws Exception {
        assertMemoryLeak(() -> {
            assertSummaryCreateFails(5, 8, "invalid comparison operator [op=5]");
            assertSummaryCreateFails(NativeKeySet.OP_LT, 3, "summary values must be 1, 2, 4 or 8 bytes wide [width=3]");
            final long keys = NativeKeySet.create(ALLOCATOR, 8, NativeKeySet.KEY_KIND_INTEGER, 2, 1, null);
            final long rows = NativeKeySet.createRows(ALLOCATOR, 8, NativeKeySet.KEY_KIND_INTEGER, 2, 1, null);
            final long summary = NativeKeySet.createSummary(ALLOCATOR, 8, NativeKeySet.KEY_KIND_INTEGER, 2, 1, NativeKeySet.OP_NE, 8, true, null);
            final long keysLane = NativeKeySet.createLane(keys, null);
            final long rowsLane = NativeKeySet.createLane(rows, null);
            final long references = Unsafe.calloc(2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long out = Unsafe.calloc(2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long cursor = Unsafe.calloc(NativeKeySet.ROW_CURSOR_SIZE, MemoryTag.NATIVE_DEFAULT);
            try (KeyBatch batch = KeyBatch.ofLongs(1, 2); KeyBatch payload = KeyBatch.ofLongs(0, 0); KeyBatch ints = KeyBatch.ofInts(0, 0)) {
                // each call reads the content it needs, whatever content the set holds
                assertFails(() -> NativeKeySet.collect(rowsLane, batch.address, null), "a key set with row references or summaries collects keys with their payload");
                assertFails(() -> NativeKeySet.collectPayload(keysLane, batch.address, payload.address, null), "a key set of keys alone collects no payload");
                NativeKeySet.collect(keysLane, batch.address, null);
                assertFails(() -> NativeKeySet.collectPayload(rowsLane, batch.address, 0, null), "payload batch pointer is null");
                assertFails(() -> NativeKeySet.collectPayload(rowsLane, batch.address, ints.address, null),
                        "payload column does not match the key set and batch [width=4, expectedWidth=8, rows=2, batchRows=2]");
                NativeKeySet.collectPayload(rowsLane, batch.address, payload.address, null);
                finalizeAll(keys, keysLane);
                finalizeAll(rows, rowsLane);
                finalizeAll(summary, 0);
                assertFails(() -> NativeKeySet.probe(rows, batch.address, NativeKeySet.MODE_SEMI, out), "the call needs a key set of keys");
                assertFails(() -> NativeKeySet.probe(summary, batch.address, NativeKeySet.MODE_SEMI, out), "the call needs a key set of keys");
                assertFails(() -> NativeKeySet.probeRows(keys, batch.address, cursor, 0, out, references, 2), "the call needs a key set of row references");
                assertFails(() -> NativeKeySet.probeRows(summary, batch.address, cursor, 0, out, references, 2), "the call needs a key set of row references");
                assertFails(() -> NativeKeySet.probeSummary(keys, batch.address, payload.address, NativeKeySet.MODE_SEMI, out), "the call needs a key set of summaries");
                assertFails(() -> NativeKeySet.probeSummary(rows, batch.address, payload.address, NativeKeySet.MODE_SEMI, out), "the call needs a key set of summaries");
                assertFails(() -> NativeKeySet.probeSummary(summary, batch.address, payload.address, 2, out), "invalid probe mode [mode=2]");
                // an empty summary keeps no key: SEMI selects no row and ANTI every row
                Assert.assertEquals(0, NativeKeySet.probeSummary(summary, batch.address, payload.address, NativeKeySet.MODE_SEMI, out));
                Assert.assertEquals(2, NativeKeySet.probeSummary(summary, batch.address, payload.address, NativeKeySet.MODE_ANTI, out));
            } finally {
                NativeKeySet.destroyLane(keysLane);
                NativeKeySet.destroyLane(rowsLane);
                Unsafe.free(references, 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(out, 2 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(cursor, NativeKeySet.ROW_CURSOR_SIZE, MemoryTag.NATIVE_DEFAULT);
                NativeKeySet.destroy(keys);
                NativeKeySet.destroy(rows);
                NativeKeySet.destroy(summary);
            }
        });
    }

    @Test
    public void testMaxBuildBytes() throws Exception {
        assertMemoryLeak(() -> {
            assertFails(() -> NativeKeySet.maxBuildBytes(3, 8, 1, 1), "invalid key set content [content=3]");
            assertFails(() -> NativeKeySet.maxBuildBytes(NativeKeySet.CONTENT_KEYS, 0, 1, 1), "variable-width keys have no fixed size");
            assertFails(() -> NativeKeySet.maxBuildBytes(NativeKeySet.CONTENT_KEYS, NativeKeySet.MAX_KEY_WIDTH + 1, 1, 1),
                    "invalid key width [width=65, max=" + NativeKeySet.MAX_KEY_WIDTH + "]");
            for (int rowCount : new int[]{0, 1, 1_000, 100_000}) {
                final long[] compact = new long[rowCount];
                final long[] spread = new long[rowCount];
                for (int i = 0; i < rowCount; i++) {
                    compact[i] = i;
                    spread[i] = i * 1_000_000_007_000L;
                }
                for (int content : new int[]{NativeKeySet.CONTENT_KEYS, NativeKeySet.CONTENT_ROWS, NativeKeySet.CONTENT_SUMMARY}) {
                    assertBuildWithinBound(content, compact);
                    assertBuildWithinBound(content, spread);
                }
            }
        });
    }

    @Test
    public void testRowsPairsAndDecisions() throws Exception {
        assertMemoryLeak(() -> {
            // keys over a compact range take the dense layout, keys spread over the whole range the hash table, and
            // keys of variable width the hash table too; NULL keys match NULL keys in each
            assertRows(new long[]{5, 7, Numbers.LONG_NULL, 9, 5, 12, 5, 7, Numbers.LONG_NULL}, NativeKeySet.REPRESENTATION_DENSE);
            assertRows(new long[]{-4_000_000_000_000L, 7, Numbers.LONG_NULL, Long.MAX_VALUE, 7, -1, 7, Numbers.LONG_NULL},
                    NativeKeySet.REPRESENTATION_UNCHAINED);
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final long[] many = new long[5_000];
            for (int i = 0; i < many.length; i++) {
                many[i] = rnd.nextInt(40) == 0 ? Numbers.LONG_NULL : rnd.nextLong(300);
            }
            assertRows(many, NativeKeySet.REPRESENTATION_DENSE);
            for (int i = 0; i < many.length; i++) {
                many[i] = rnd.nextInt(40) == 0 ? Numbers.LONG_NULL : rnd.nextLong(300) * 1_000_000_007_000L;
            }
            assertRows(many, NativeKeySet.REPRESENTATION_UNCHAINED);
        });
    }

    @Test
    public void testSummaryOperators() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            // per value width, the values of its type: its smallest and largest values and one step inside each, zero,
            // and NULL, the smallest value of a type that holds one
            final long[][] domains = {
                    {Byte.MIN_VALUE, Byte.MIN_VALUE + 1, -1, 0, 1, Byte.MAX_VALUE - 1, Byte.MAX_VALUE},
                    {Short.MIN_VALUE, Short.MIN_VALUE + 1, -1, 0, 1, Short.MAX_VALUE - 1, Short.MAX_VALUE},
                    {Numbers.INT_NULL, Integer.MIN_VALUE + 1, -1, 0, 1, Integer.MAX_VALUE - 1, Integer.MAX_VALUE},
                    {Numbers.LONG_NULL, Long.MIN_VALUE + 1, -1, 0, 1, Long.MAX_VALUE - 1, Long.MAX_VALUE}
            };
            final int[] widths = {Byte.BYTES, Short.BYTES, Integer.BYTES, Long.BYTES};
            for (int w = 0; w < widths.length; w++) {
                for (int op = NativeKeySet.OP_NE; op <= NativeKeySet.OP_GE; op++) {
                    // compact keys take the dense layout, spread keys the hash table
                    assertSummary(rnd, widths[w], widths[w] >= Integer.BYTES, op, domains[w], 1, NativeKeySet.REPRESENTATION_DENSE);
                    assertSummary(rnd, widths[w], widths[w] >= Integer.BYTES, op, domains[w], 1_000_000_007_000L, NativeKeySet.REPRESENTATION_UNCHAINED);
                }
            }
        });
    }

    @Test
    public void testParallelBuildAndProbe() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final int laneCount = 4;
            final int rowsPerLane = 100_000;
            final long set = NativeKeySet.create(ALLOCATOR, 8, NativeKeySet.KEY_KIND_INTEGER, (long) laneCount * rowsPerLane, laneCount, null);
            final long lanes = Unsafe.malloc((long) laneCount * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final HashSet<Long> expected = new HashSet<>();
            final KeyBatch[] batches = new KeyBatch[laneCount];
            try {
                for (int i = 0; i < laneCount; i++) {
                    final long[] keys = new long[rowsPerLane];
                    for (int k = 0; k < rowsPerLane; k++) {
                        // sparse keys, so that the set hashes them, with NULL and duplicates among them
                        keys[k] = rnd.nextInt(100) == 0 ? Numbers.LONG_NULL : rnd.nextLong() & 0x7FFF_FFFF_FFFF_FFFFL | 1L << 40;
                        expected.add(keys[k]);
                    }
                    batches[i] = KeyBatch.ofLongs(keys);
                    Unsafe.putLong(lanes + (long) i * Long.BYTES, NativeKeySet.createLane(set, null));
                }
                final int partitionCount = NativeKeySet.partitionCount(set);
                Assert.assertTrue(partitionCount >= 2 * laneCount);
                // each lane collects on a thread of its own, then each thread finalizes every laneCount-th partition
                runOnThreads(laneCount, lane -> NativeKeySet.collect(Unsafe.getLong(lanes + (long) lane * Long.BYTES), batches[lane].address, null));
                runOnThreads(laneCount, thread -> {
                    for (int p = thread; p < partitionCount; p += laneCount) {
                        NativeKeySet.finalizePartition(set, p, lanes, laneCount, null);
                    }
                });
                Assert.assertEquals(NativeKeySet.REPRESENTATION_UNCHAINED, NativeKeySet.representation(set));
                Assert.assertEquals(expected.size(), NativeKeySet.distinctCount(set));
                // half the probe keys hit, each thread probes the whole batch
                final long[] probeKeys = new long[10_000];
                for (int k = 0; k < probeKeys.length; k++) {
                    probeKeys[k] = (k & 1) == 0 ? batches[k % laneCount].keyAt(rnd.nextInt(rowsPerLane)) : rnd.nextLong() | 1L << 62;
                }
                try (KeyBatch probe = KeyBatch.ofLongs(probeKeys)) {
                    runOnThreads(laneCount, thread -> {
                        final int mode = (thread & 1) == 0 ? NativeKeySet.MODE_SEMI : NativeKeySet.MODE_ANTI;
                        final long out = Unsafe.malloc((long) probeKeys.length * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                        try {
                            final int count = NativeKeySet.probe(set, probe.address, mode, out);
                            int written = 0;
                            for (int k = 0; k < probeKeys.length; k++) {
                                if (expected.contains(probeKeys[k]) == (mode == NativeKeySet.MODE_SEMI)) {
                                    Assert.assertEquals(k, Unsafe.getInt(out + (long) written++ * Integer.BYTES));
                                }
                            }
                            Assert.assertEquals(written, count);
                        } finally {
                            Unsafe.free(out, (long) probeKeys.length * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                        }
                    });
                }
            } finally {
                for (int i = 0; i < laneCount; i++) {
                    final long lane = Unsafe.getLong(lanes + (long) i * Long.BYTES);
                    if (lane != 0) {
                        NativeKeySet.destroyLane(lane);
                    }
                    if (batches[i] != null) {
                        batches[i].close();
                    }
                }
                Unsafe.free(lanes, (long) laneCount * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                NativeKeySet.destroy(set);
            }
        });
    }

    @Test
    public void testRowMapping() throws Exception {
        assertMemoryLeak(() -> {
            final long set = NativeKeySet.create(ALLOCATOR, 4, NativeKeySet.KEY_KIND_INTEGER, 2, 1, null);
            try {
                final long lane = NativeKeySet.createLane(set, null);
                try (KeyBatch build = KeyBatch.ofInts(10, 20)) {
                    NativeKeySet.collect(lane, build.address, null);
                    finalizeAll(set, lane);
                } finally {
                    NativeKeySet.destroyLane(lane);
                }
                // rows 0..3 read keys 3, 0, 3 and 1 of the key vector: 20, 5, 20 and 10
                try (KeyBatch probe = KeyBatch.ofInts(5, 10, 15, 20).mapRows(3, 0, 3, 1)) {
                    assertProbe(set, probe, NativeKeySet.MODE_SEMI, 0, 2, 3);
                    assertProbe(set, probe, NativeKeySet.MODE_ANTI, 1);
                }
            } finally {
                NativeKeySet.destroy(set);
            }
        });
    }

    private static void assertFails(Runnable call, String message) {
        try {
            call.run();
            Assert.fail();
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "join key set: ");
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    /**
     * Builds a set of rows from build keys {@code buildKeys}, row {@code i} referenced by {@code 1000 + i}, and probes it
     * with every build key, a key no build row has and NULL, in calls of a few pairs, deciding a probe row after a call
     * that emitted a pair of it whose reference is odd, as a residual would: the pairs of each row are rows of its key,
     * all of them unless the row was decided, and the decided rows are those whose key has a row of an odd reference.
     */
    private static void assertRows(long[] buildKeys, int representation) {
        final long set = NativeKeySet.createRows(ALLOCATOR, 8, NativeKeySet.KEY_KIND_INTEGER, buildKeys.length, 1, null);
        final long[] references = new long[buildKeys.length];
        try {
            final HashMap<Long, List<Long>> rowsOfKey = new HashMap<>();
            for (int i = 0; i < buildKeys.length; i++) {
                references[i] = 1000 + i;
                rowsOfKey.computeIfAbsent(buildKeys[i], k -> new ArrayList<>()).add(1000L + i);
            }
            final long lane = NativeKeySet.createLane(set, null);
            try (KeyBatch build = KeyBatch.ofLongs(buildKeys); KeyBatch payload = KeyBatch.ofLongs(references)) {
                NativeKeySet.collectPayload(lane, build.address, payload.address, null);
                finalizeAll(set, lane);
            } finally {
                NativeKeySet.destroyLane(lane);
            }
            Assert.assertEquals(representation, NativeKeySet.representation(set));
            Assert.assertEquals(buildKeys.length, NativeKeySet.distinctCount(set));
            final HashSet<Long> distinct = new HashSet<>(rowsOfKey.keySet());
            final long[] probeKeys = new long[distinct.size() * 2 + 2];
            int k = 0;
            for (long key : distinct) {
                probeKeys[k++] = key;
                probeKeys[k++] = key;
            }
            probeKeys[k++] = Long.MAX_VALUE - 7;
            probeKeys[k] = Numbers.LONG_NULL;
            for (int capacity : new int[]{1, 3, 64}) {
                assertRowPairs(set, probeKeys, rowsOfKey, capacity);
            }
        } finally {
            NativeKeySet.destroy(set);
        }
    }

    private static void assertRowPairs(long set, long[] probeKeys, HashMap<Long, List<Long>> rowsOfKey, int capacity) {
        final int count = probeKeys.length;
        final long doneSize = (long) ((count + 63) / 64) * Long.BYTES;
        final long done = Unsafe.calloc(doneSize, MemoryTag.NATIVE_DEFAULT);
        final long cursor = Unsafe.calloc(NativeKeySet.ROW_CURSOR_SIZE, MemoryTag.NATIVE_DEFAULT);
        final long outRows = Unsafe.malloc((long) capacity * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
        final long outRefs = Unsafe.malloc((long) capacity * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        try (KeyBatch probe = KeyBatch.ofLongs(probeKeys)) {
            final List<List<Long>> pairs = new ArrayList<>();
            for (int r = 0; r < count; r++) {
                pairs.add(new ArrayList<>());
            }
            int lastRow = -1;
            while (true) {
                final int written = NativeKeySet.probeRows(set, probe.address, cursor, done, outRows, outRefs, capacity);
                Assert.assertTrue(written <= capacity);
                for (int i = 0; i < written; i++) {
                    final int row = Unsafe.getInt(outRows + (long) i * Integer.BYTES);
                    // rows ascend, and a row decided before the call has no further pair
                    Assert.assertTrue(row >= lastRow);
                    lastRow = row;
                    Assert.assertFalse(isDone(done, row));
                    pairs.get(row).add(Unsafe.getLong(outRefs + (long) i * Long.BYTES));
                }
                // the residual decides the rows of the call's pairs between calls
                for (int i = 0; i < written; i++) {
                    if ((Unsafe.getLong(outRefs + (long) i * Long.BYTES) & 1) == 1) {
                        final int row = Unsafe.getInt(outRows + (long) i * Integer.BYTES);
                        final long word = done + (long) (row >>> 6) * Long.BYTES;
                        Unsafe.putLong(word, Unsafe.getLong(word) | 1L << row);
                    }
                }
                if (written < capacity || Unsafe.getInt(cursor + NativeKeySet.ROW_CURSOR_ROW_OFFSET) == count) {
                    break;
                }
            }
            for (int r = 0; r < count; r++) {
                final List<Long> rows = rowsOfKey.get(probeKeys[r]);
                final List<Long> emitted = pairs.get(r);
                boolean hasOdd = false;
                if (rows != null) {
                    for (long reference : rows) {
                        hasOdd |= (reference & 1) == 1;
                    }
                    // the row's pairs are rows of its key, each once, and all of them unless one decided the row
                    Assert.assertTrue(rows.containsAll(emitted));
                    Assert.assertEquals(new HashSet<>(emitted).size(), emitted.size());
                    if (!hasOdd) {
                        Assert.assertEquals(rows.size(), emitted.size());
                    }
                } else {
                    Assert.assertTrue(emitted.isEmpty());
                }
                Assert.assertEquals(hasOdd, isDone(done, r));
            }
        } finally {
            Unsafe.free(done, doneSize, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(cursor, NativeKeySet.ROW_CURSOR_SIZE, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(outRows, (long) capacity * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(outRefs, (long) capacity * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Builds a summary of {@code op} over values {@code width} bytes wide, whose smallest value is NULL with
     * {@code hasNull}, of rows whose keys are multiples of {@code keyStep}, each key with random values of
     * {@code domain}, and probes it with every key, a key no row has and NULL, each with every value of the domain:
     * SEMI selects the rows for which some build row of the key passes {@code build OP probe}, ANTI the others. The
     * values are stored in the reverse order of the keys, which a row mapping of their own turns back.
     */
    private static void assertSummary(Rnd rnd, int width, boolean hasNull, int op, long[] domain, long keyStep, int representation) {
        final int keyCount = 12;
        final ArrayList<Long> buildKeys = new ArrayList<>();
        final ArrayList<Long> buildValues = new ArrayList<>();
        final HashMap<Long, List<Long>> valuesOfKey = new HashMap<>();
        for (int k = 0; k <= keyCount; k++) {
            final long key = k == keyCount ? Numbers.LONG_NULL : k * keyStep;
            // a key of one value, of every value, and of a random few, NULL among them
            final int rowCount = k == 0 ? 1 : k == 1 ? domain.length : 1 + rnd.nextInt(4);
            for (int i = 0; i < rowCount; i++) {
                final long value = k == 1 ? domain[i] : domain[rnd.nextInt(domain.length)];
                buildKeys.add(key);
                buildValues.add(value);
                valuesOfKey.computeIfAbsent(key, x -> new ArrayList<>()).add(value);
            }
        }
        final long set = NativeKeySet.createSummary(ALLOCATOR, 8, NativeKeySet.KEY_KIND_INTEGER, buildKeys.size(), 1, op, width, hasNull, null);
        try {
            final long[] keys = new long[buildKeys.size()];
            final long[] values = new long[keys.length];
            for (int i = 0; i < keys.length; i++) {
                keys[i] = buildKeys.get(i);
                values[i] = buildValues.get(i);
            }
            final long lane = NativeKeySet.createLane(set, null);
            try (KeyBatch build = KeyBatch.ofLongs(keys); KeyBatch payload = KeyBatch.ofReversedValues(width, values)) {
                NativeKeySet.collectPayload(lane, build.address, payload.address, null);
                finalizeAll(set, lane);
            } finally {
                NativeKeySet.destroyLane(lane);
            }
            Assert.assertEquals(representation, NativeKeySet.representation(set));
            Assert.assertEquals(valuesOfKey.size(), NativeKeySet.distinctCount(set));
            final int probeCount = (keyCount + 2) * domain.length;
            final long[] probeKeys = new long[probeCount];
            final long[] probeValues = new long[probeCount];
            for (int k = 0, r = 0; k <= keyCount + 1; k++) {
                final long key = k == keyCount ? Numbers.LONG_NULL : k == keyCount + 1 ? -keyStep : k * keyStep;
                for (long value : domain) {
                    probeKeys[r] = key;
                    probeValues[r++] = value;
                }
            }
            final long out = Unsafe.malloc((long) probeCount * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            try (KeyBatch probe = KeyBatch.ofLongs(probeKeys); KeyBatch probed = KeyBatch.ofReversedValues(width, probeValues)) {
                for (int mode : new int[]{NativeKeySet.MODE_SEMI, NativeKeySet.MODE_ANTI}) {
                    final int count = NativeKeySet.probeSummary(set, probe.address, probed.address, mode, out);
                    int written = 0;
                    for (int r = 0; r < probeCount; r++) {
                        boolean isPassed = false;
                        final List<Long> keyValues = valuesOfKey.get(probeKeys[r]);
                        if (keyValues != null) {
                            for (long value : keyValues) {
                                isPassed |= compare(op, width, hasNull, value, probeValues[r]);
                            }
                        }
                        if (isPassed == (mode == NativeKeySet.MODE_SEMI)) {
                            Assert.assertEquals("op=" + op + ", width=" + width + ", key=" + probeKeys[r] + ", value=" + probeValues[r],
                                    r, Unsafe.getInt(out + (long) written++ * Integer.BYTES));
                        }
                    }
                    Assert.assertEquals(written, count);
                }
            } finally {
                Unsafe.free(out, (long) probeCount * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        } finally {
            NativeKeySet.destroy(set);
        }
    }

    private static void assertSummaryCreateFails(int op, int width, String message) {
        try {
            NativeKeySet.createSummary(ALLOCATOR, 8, NativeKeySet.KEY_KIND_INTEGER, 1, 1, op, width, true, null);
            Assert.fail();
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    /**
     * {@code build OP probe} as QuestDB compares values of a type: a type that holds NULL compares as
     * {@link Numbers#lessThan} does, where {@code <>} reads NULL as a value, and a type without NULL compares values.
     */
    private static boolean compare(int op, int width, boolean hasNull, long build, long probe) {
        if (!hasNull) {
            return switch (op) {
                case NativeKeySet.OP_NE -> build != probe;
                case NativeKeySet.OP_LT -> build < probe;
                case NativeKeySet.OP_LE -> build <= probe;
                case NativeKeySet.OP_GT -> build > probe;
                default -> build >= probe;
            };
        }
        if (width == Integer.BYTES) {
            final int b = (int) build;
            final int p = (int) probe;
            return switch (op) {
                case NativeKeySet.OP_NE -> b != p;
                case NativeKeySet.OP_LT -> Numbers.lessThan(b, p, false);
                case NativeKeySet.OP_LE -> Numbers.lessThan(p, b, true);
                case NativeKeySet.OP_GT -> Numbers.lessThan(p, b, false);
                default -> Numbers.lessThan(b, p, true);
            };
        }
        return switch (op) {
            case NativeKeySet.OP_NE -> build != probe;
            case NativeKeySet.OP_LT -> Numbers.lessThan(build, probe, false);
            case NativeKeySet.OP_LE -> Numbers.lessThan(probe, build, true);
            case NativeKeySet.OP_GT -> Numbers.lessThan(probe, build, false);
            default -> Numbers.lessThan(build, probe, true);
        };
    }

    private static boolean isDone(long done, int row) {
        return (Unsafe.getLong(done + (long) (row >>> 6) * Long.BYTES) & 1L << row) != 0;
    }

    private static void putValue(long address, int width, long value) {
        switch (width) {
            case Byte.BYTES -> Unsafe.putByte(address, (byte) value);
            case Short.BYTES -> Unsafe.putShort(address, (short) value);
            case Integer.BYTES -> Unsafe.putInt(address, (int) value);
            default -> Unsafe.putLong(address, value);
        }
    }

    private static void assertCreateFails(int width, int kind, String message) {
        try {
            NativeKeySet.create(ALLOCATOR, width, kind, 1, 1, null);
            Assert.fail();
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    /**
     * Builds a set of {@code content} over {@code keys} on one lane, and asserts that the lane, and the set once
     * finalized, take at most {@link NativeKeySet#maxBuildBytes}, and that the finalized partitions of the lane are free.
     */
    private static void assertBuildWithinBound(int content, long[] keys) {
        final long bound = NativeKeySet.maxBuildBytes(content, Long.BYTES, keys.length, 1);
        final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
        final int kind = NativeKeySet.KEY_KIND_INTEGER;
        final long set = switch (content) {
            case NativeKeySet.CONTENT_KEYS -> NativeKeySet.create(ALLOCATOR, Long.BYTES, kind, keys.length, 1, null);
            case NativeKeySet.CONTENT_ROWS -> NativeKeySet.createRows(ALLOCATOR, Long.BYTES, kind, keys.length, 1, null);
            default -> NativeKeySet.createSummary(ALLOCATOR, Long.BYTES, kind, keys.length, 1, NativeKeySet.OP_NE, Long.BYTES, true, null);
        };
        try {
            final long empty = NativeKeySet.createLane(set, null);
            final long emptyLaneBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) - before - NativeKeySet.memoryUsed(set);
            NativeKeySet.destroyLane(empty);
            final long lane = NativeKeySet.createLane(set, null);
            try (KeyBatch build = KeyBatch.ofLongs(keys)) {
                if (content == NativeKeySet.CONTENT_KEYS) {
                    NativeKeySet.collect(lane, build.address, null);
                } else {
                    NativeKeySet.collectPayload(lane, build.address, build.address, null);
                }
                final long collected = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) - before;
                Assert.assertTrue("collected=" + collected + ", bound=" + bound, collected <= bound);
                finalizeAll(set, lane);
                final long finalized = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) - before;
                Assert.assertTrue("finalized=" + finalized + ", bound=" + bound, finalized <= bound);
                Assert.assertEquals(emptyLaneBytes, finalized - NativeKeySet.memoryUsed(set));
            } finally {
                NativeKeySet.destroyLane(lane);
            }
            Assert.assertEquals(keys.length, NativeKeySet.distinctCount(set));
        } finally {
            NativeKeySet.destroy(set);
        }
    }

    private static void assertIntegerKeys(long[] buildKeys, int representation) {
        final long set = NativeKeySet.create(ALLOCATOR, 8, NativeKeySet.KEY_KIND_INTEGER, buildKeys.length, 1, null);
        try {
            final long lane = NativeKeySet.createLane(set, null);
            try (KeyBatch build = KeyBatch.ofLongs(buildKeys)) {
                NativeKeySet.collect(lane, build.address, null);
                finalizeAll(set, lane);
            } finally {
                NativeKeySet.destroyLane(lane);
            }
            Assert.assertEquals(representation, NativeKeySet.representation(set));
            final HashSet<Long> distinct = new HashSet<>();
            for (long key : buildKeys) {
                distinct.add(key);
            }
            Assert.assertEquals(distinct.size(), NativeKeySet.distinctCount(set));
            final long[] probeKeys = {Numbers.LONG_NULL, 5, 6, 7, 8, 12, 13, -1, Long.MAX_VALUE, Long.MIN_VALUE + 1, 0};
            try (KeyBatch probe = KeyBatch.ofLongs(probeKeys)) {
                for (int mode : new int[]{NativeKeySet.MODE_SEMI, NativeKeySet.MODE_ANTI}) {
                    final long out = Unsafe.malloc((long) probeKeys.length * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                    try {
                        final int count = NativeKeySet.probe(set, probe.address, mode, out);
                        int written = 0;
                        for (int k = 0; k < probeKeys.length; k++) {
                            if (distinct.contains(probeKeys[k]) == (mode == NativeKeySet.MODE_SEMI)) {
                                Assert.assertEquals(k, Unsafe.getInt(out + (long) written++ * Integer.BYTES));
                            }
                        }
                        Assert.assertEquals(written, count);
                    } finally {
                        Unsafe.free(out, (long) probeKeys.length * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            }
        } finally {
            NativeKeySet.destroy(set);
        }
    }

    private static void assertProbe(long set, KeyBatch probe, int mode, int... expected) {
        final long out = Unsafe.malloc((long) probe.count * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
        try {
            final int count = NativeKeySet.probe(set, probe.address, mode, out);
            final int[] actual = new int[count];
            for (int i = 0; i < count; i++) {
                actual[i] = Unsafe.getInt(out + (long) i * Integer.BYTES);
            }
            Assert.assertArrayEquals(expected, actual);
        } finally {
            Unsafe.free(out, (long) probe.count * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Finalizes every partition of the set from {@code lane}, or from no lane when it is 0.
     */
    private static void finalizeAll(long set, long lane) {
        final long lanes = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        try {
            Unsafe.putLong(lanes, lane);
            for (int p = 0, n = NativeKeySet.partitionCount(set); p < n; p++) {
                NativeKeySet.finalizePartition(set, p, lanes, lane != 0 ? 1 : 0, null);
            }
        } finally {
            Unsafe.free(lanes, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void runOnThreads(int threadCount, ThreadWork work) throws Exception {
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread[] threads = new Thread[threadCount];
        for (int i = 0; i < threadCount; i++) {
            final int index = i;
            threads[i] = new Thread(() -> {
                try {
                    work.run(index);
                } catch (Throwable th) {
                    failure.compareAndSet(null, th);
                }
            });
            threads[i].start();
        }
        for (Thread thread : threads) {
            thread.join();
        }
        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }
    }

    @FunctionalInterface
    private interface ThreadWork {
        void run(int index);
    }

    /**
     * A key batch descriptor over keys of its own native memory.
     */
    private static final class KeyBatch implements AutoCloseable {
        final long address = Unsafe.calloc(NativeKeySet.KEY_BATCH_SIZE, MemoryTag.NATIVE_DEFAULT);
        final int count;
        private final long keys;
        private final long keysSize;
        private final long offsets;
        private final long offsetsSize;
        private final int width;
        private long rows;
        private long rowsSize;

        private KeyBatch(long keys, long keysSize, long offsets, long offsetsSize, int count, int width) {
            this.keys = keys;
            this.keysSize = keysSize;
            this.offsets = offsets;
            this.offsetsSize = offsetsSize;
            this.count = count;
            this.width = width;
            Unsafe.putLong(address + NativeKeySet.KEY_BATCH_KEYS_OFFSET, keys);
            Unsafe.putLong(address + NativeKeySet.KEY_BATCH_OFFSETS_OFFSET, offsets);
            Unsafe.putInt(address + NativeKeySet.KEY_BATCH_COUNT_OFFSET, count);
            Unsafe.putInt(address + NativeKeySet.KEY_BATCH_WIDTH_OFFSET, width);
            Unsafe.putInt(address + NativeKeySet.KEY_BATCH_KEY_COUNT_OFFSET, count);
        }

        static KeyBatch ofInts(int... values) {
            final long size = (long) values.length * Integer.BYTES;
            final long keys = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
            for (int i = 0; i < values.length; i++) {
                Unsafe.putInt(keys + (long) i * Integer.BYTES, values[i]);
            }
            return new KeyBatch(keys, size, 0, 0, values.length, Integer.BYTES);
        }

        static KeyBatch ofLongs(long... values) {
            final long size = (long) values.length * Long.BYTES;
            final long keys = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
            for (int i = 0; i < values.length; i++) {
                Unsafe.putLong(keys + (long) i * Long.BYTES, values[i]);
            }
            return new KeyBatch(keys, size, 0, 0, values.length, Long.BYTES);
        }

        /**
         * {@code values}, {@code width} bytes each, stored in reverse order, with the row mapping that reads them in order.
         */
        static KeyBatch ofReversedValues(int width, long... values) {
            final int count = values.length;
            final long size = (long) count * width;
            final long keys = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
            final int[] rows = new int[count];
            for (int i = 0; i < count; i++) {
                rows[i] = count - 1 - i;
                putValue(keys + (long) rows[i] * width, width, values[i]);
            }
            return new KeyBatch(keys, size, 0, 0, count, width).mapRows(rows);
        }

        static KeyBatch ofStrings(String... values) {
            long size = 0;
            for (String value : values) {
                size += value.getBytes(StandardCharsets.UTF_8).length;
            }
            final long keys = Unsafe.malloc(Math.max(size, 1), MemoryTag.NATIVE_DEFAULT);
            final long offsetsSize = (long) (values.length + 1) * Integer.BYTES;
            final long offsets = Unsafe.malloc(offsetsSize, MemoryTag.NATIVE_DEFAULT);
            int offset = 0;
            Unsafe.putInt(offsets, 0);
            for (int i = 0; i < values.length; i++) {
                for (byte b : values[i].getBytes(StandardCharsets.UTF_8)) {
                    Unsafe.putByte(keys + offset++, b);
                }
                Unsafe.putInt(offsets + (long) (i + 1) * Integer.BYTES, offset);
            }
            return new KeyBatch(keys, Math.max(size, 1), offsets, offsetsSize, values.length, 0);
        }

        @Override
        public void close() {
            Unsafe.free(keys, keysSize, MemoryTag.NATIVE_DEFAULT);
            if (offsets != 0) {
                Unsafe.free(offsets, offsetsSize, MemoryTag.NATIVE_DEFAULT);
            }
            if (rows != 0) {
                Unsafe.free(rows, rowsSize, MemoryTag.NATIVE_DEFAULT);
            }
            Unsafe.free(address, NativeKeySet.KEY_BATCH_SIZE, MemoryTag.NATIVE_DEFAULT);
        }

        long keyAt(int index) {
            return Unsafe.getLong(keys + (long) index * width);
        }

        /**
         * Maps row {@code i} to key {@code keyIndexes[i]}.
         */
        KeyBatch mapRows(int... keyIndexes) {
            rowsSize = (long) keyIndexes.length * Integer.BYTES;
            rows = Unsafe.malloc(rowsSize, MemoryTag.NATIVE_DEFAULT);
            for (int i = 0; i < keyIndexes.length; i++) {
                Unsafe.putInt(rows + (long) i * Integer.BYTES, keyIndexes[i]);
            }
            Unsafe.putLong(address + NativeKeySet.KEY_BATCH_ROWS_OFFSET, rows);
            Unsafe.putInt(address + NativeKeySet.KEY_BATCH_COUNT_OFFSET, keyIndexes.length);
            return this;
        }
    }
}
