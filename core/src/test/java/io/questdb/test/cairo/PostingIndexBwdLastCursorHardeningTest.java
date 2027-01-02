/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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
import io.questdb.cairo.idx.BitpackUtils;
import io.questdb.cairo.idx.CoveredValues;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PostingIndexBwdReader;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.std.DirectBitSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.io.RandomAccessFile;

import static io.questdb.cairo.TableUtils.COLUMN_NAME_TXN_NONE;

/**
 * Hardening tests for {@link PostingIndexBwdReader} single-row last-cursor reads,
 * {@link BitpackUtils#sumUnpackedValues}, implicit/explicit NULL cursors, foreign cursor reuse,
 * empty key range collection, active cover-column invalidation, and corrupt/truncated file guards.
 */
public class PostingIndexBwdLastCursorHardeningTest extends AbstractCairoTest {

    @Test
    public void testBitpackSumUnpackedValuesAllWidthsAndInvalidParams() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = new Rnd(12345L, 67890L);
            final int count = 127;
            final long valsAddr = Unsafe.malloc((long) count * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long packedAddr = Unsafe.malloc((long) count * Long.BYTES + 16, MemoryTag.NATIVE_DEFAULT);
            try {
                final int[] widths = {0, 1, 7, 8, 16, 32, 57, 63, 64};
                for (int w : widths) {
                    final long minVal = w == 64 ? 0L : 1_000_000L;
                    final long maxDelta = w == 0 ? 0L : (w == 64 ? Long.MAX_VALUE : (1L << w) - 1);
                    long expectedSum = 0;
                    for (int i = 0; i < count; i++) {
                        final long delta;
                        if (w == 0) {
                            delta = 0;
                        } else if (i == 0) {
                            delta = 0;
                        } else if (i == 1) {
                            delta = maxDelta;
                        } else {
                            delta = rnd.nextPositiveLong() & (w == 64 ? -1L : maxDelta);
                        }
                        final long val = minVal + delta;
                        Unsafe.putLong(valsAddr + (long) i * Long.BYTES, val);
                        expectedSum += val;
                    }
                    if (w > 0) {
                        packValues(valsAddr, count, w, minVal, packedAddr);
                    }
                    final long actual = BitpackUtils.sumUnpackedValues(packedAddr, count, w, minVal);
                    Assert.assertEquals("bitWidth=" + w, expectedSum, actual);
                    // Empty count always returns 0.
                    Assert.assertEquals(0L, BitpackUtils.sumUnpackedValues(packedAddr, 0, w, minVal));
                }
                // Invalid parameters must throw CairoException rather than reading OOB or wrapping shifts.
                for (int[] bad : new int[][]{{-1, 8}, {10, -1}, {10, 65}, {10, 128}}) {
                    try {
                        BitpackUtils.sumUnpackedValues(packedAddr, bad[0], bad[1], 0L);
                        Assert.fail("expected CairoException for count=" + bad[0] + ", bitWidth=" + bad[1]);
                    } catch (CairoException expected) {
                        Assert.assertTrue(expected.isCritical());
                    }
                }
            } finally {
                Unsafe.free(packedAddr, (long) count * Long.BYTES + 16, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(valsAddr, (long) count * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testCollectDistinctKeysEmptyRangeForeignReuseAndNullCursorNextRows() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();

                // Index 1: columnTop = 10, explicit key-0 rows at 12 and 15, key-1 rows at 11 and 14.
                try (PostingIndexWriter w1 = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_DELTA)) {
                    w1.of(path.trimTo(plen), "idx1", COLUMN_NAME_TXN_NONE, true);
                    w1.setNextTxnAtSeal(0L);
                    w1.add(1, 11);
                    w1.add(0, 12);
                    w1.add(1, 14);
                    w1.add(0, 15);
                    w1.commit();
                    w1.seal();
                }

                // Index 2: completely different rows for key 1 (100, 200).
                try (PostingIndexWriter w2 = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_DELTA)) {
                    w2.of(path.trimTo(plen), "idx2", COLUMN_NAME_TXN_NONE, true);
                    w2.setNextTxnAtSeal(0L);
                    w2.add(1, 100);
                    w2.add(1, 200);
                    w2.commit();
                    w2.seal();
                }

                try (
                        PostingIndexBwdReader r1 = new PostingIndexBwdReader(
                                configuration, path.trimTo(plen), "idx1", COLUMN_NAME_TXN_NONE, -1, 10, null, null, 0
                        );
                        PostingIndexBwdReader r2 = new PostingIndexBwdReader(
                                configuration, path.trimTo(plen), "idx2", COLUMN_NAME_TXN_NONE, -1, 0, null, null, 0
                        )
                ) {
                    // 1. S2 #22: collectDistinctKeysInRange(found, 0, 0, ...) must return 0 and NOT set bit 0.
                    try (DirectBitSet found = new DirectBitSet(64, MemoryTag.NATIVE_DEFAULT, false)) {
                        final int count = r1.collectDistinctKeysInRange(found, 0, 0, 0, 15);
                        Assert.assertEquals(0, count);
                        Assert.assertFalse("bit 0 must stay unset for empty [0, 0) key range", found.get(0));
                    }

                    // 2. Passing r1's detached cursor to r2 rebinds the static cursor to r2 cleanly
                    // without leaking r1's rows or native scratch across readers.
                    final CoveringRowCursor c1 = r1.getDetachedLastCursor(1, 0, 500, null, null);
                    try {
                        Assert.assertEquals(14, c1.readSingle());
                        final CoveringRowCursor c2 = r2.getDetachedLastCursor(1, 0, 500, null, c1);
                        try {
                            Assert.assertSame("detached cursor must be rebound across readers", c1, c2);
                            Assert.assertEquals(200, c2.readSingle());
                            final CoveringRowCursor c3 = r1.getDetachedLastCursor(1, 0, 500, null, c2);
                            Assert.assertSame("detached cursor must rebind back to r1", c1, c3);
                            Assert.assertEquals(14, c3.readSingle());
                        } finally {
                            if (c2 != c1) {
                                Misc.free(c2);
                            }
                        }
                    } finally {
                        Misc.free(c1);
                    }

                    // 3. S2 #21: NullCursor.nextRows drains explicit + implicit NULLs cleanly without double-decrement.
                    final long outAddr = Unsafe.malloc(64L * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                    try {
                        // Single bulk call for all 12 rows (explicit 15, 12 + implicit 9..0).
                        try (CoveringRowCursor nc = r1.getDetachedCursor(0, 0, 20, null, null)) {
                            final int n = nc.nextRows(outAddr, 32, 0);
                            Assert.assertEquals(12, n);
                            final int[] expected = {15, 12, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0};
                            for (int i = 0; i < expected.length; i++) {
                                Assert.assertEquals("idx " + i, expected[i], Unsafe.getInt(outAddr + ((long) i << 2)));
                            }
                            Assert.assertEquals(0, nc.nextRows(outAddr, 8, 0));
                        }
                        // Chunked calls of 3 rows each across the explicit->implicit boundary.
                        try (CoveringRowCursor nc = r1.getDetachedCursor(0, 0, 20, null, null)) {
                            final IntList got = new IntList();
                            int n;
                            while ((n = nc.nextRows(outAddr, 3, 100)) > 0) {
                                for (int i = 0; i < n; i++) {
                                    got.add(Unsafe.getInt(outAddr + ((long) i << 2)));
                                }
                            }
                            final int[] expected = {115, 112, 109, 108, 107, 106, 105, 104, 103, 102, 101, 100};
                            Assert.assertEquals(expected.length, got.size());
                            for (int i = 0; i < expected.length; i++) {
                                Assert.assertEquals("chunked idx " + i, expected[i], got.getQuick(i));
                            }
                        }
                    } finally {
                        Unsafe.free(outAddr, 64L * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                    }

                    // 4. H2: readSingleForKey(0, ...) on a plain Cursor (not NullCursor) with columnTop > 0.
                    try (CoveringRowCursor plain = r1.getDetachedLastCursor(1, 0, 20, null, null)) {
                        Assert.assertEquals(14, plain.readSingle());
                        // Range includes explicit key-0 row 15 -> returns 15.
                        Assert.assertEquals(15, plain.readSingleForKey(0, 0, 20));
                        // Range [0, 11] excludes explicit rows (12, 15) -> returns newest implicit NULL (9).
                        Assert.assertEquals(9, plain.readSingleForKey(0, 0, 11));
                        // Range [2, 6] inside columnTop -> returns 6 - 2 = 4.
                        Assert.assertEquals(4, plain.readSingleForKey(0, 2, 6));
                        // Range [16, 20] above columnTop with no explicit key-0 -> returns -1.
                        Assert.assertEquals(-1, plain.readSingleForKey(0, 16, 20));
                    }
                }
            }
        });
    }

    @Test
    public void testFlatStrideEfMaxValueClippingNoStaleBlockStateAndActiveCoverInvalidation() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();

                // 1. STRIDE_MODE_FLAT: many keys with 1 row each in a sealed dense stride triggers FLAT mode.
                try (PostingIndexWriter flat = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_ADAPTIVE)) {
                    flat.of(path.trimTo(plen), "flat_idx", COLUMN_NAME_TXN_NONE, true);
                    flat.setNextTxnAtSeal(0L);
                    for (int k = 0; k < 200; k++) {
                        flat.add(k, 100L + k * 3L);
                    }
                    flat.commit();
                    flat.seal();
                }
                try (PostingIndexBwdReader reader = new PostingIndexBwdReader(
                        configuration, path.trimTo(plen), "flat_idx", COLUMN_NAME_TXN_NONE, -1, 0, null, null, 0
                )) {
                    // Prime block state via normal multi-row cursor, then call readSingleForKey and verify
                    // no stale block state leaks into a subsequent hasNext().
                    try (CoveringRowCursor cur = reader.getDetachedCursor(0, 0, 10_000, null, null)) {
                        Assert.assertTrue(cur.hasNext());
                        Assert.assertEquals(100L, cur.next());
                        Assert.assertEquals(100 + 50 * 3, cur.readSingleForKey(50, 0, 10_000));
                        Assert.assertFalse("stale block state after flat readSingleForKey", cur.hasNext());
                        // maxValue clipping below single flat row returns -1.
                        Assert.assertEquals(-1, cur.readSingleForKey(50, 0, 200));
                        Assert.assertEquals(100 + 50 * 3 - 50, cur.readSingleForKey(50, 50, 250));
                    }
                }

                // 2. EF with maxValue clipping + no stale block state.
                try (PostingIndexWriter ef = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_EF)) {
                    ef.of(path.trimTo(plen), "ef_idx", COLUMN_NAME_TXN_NONE, true);
                    ef.setNextTxnAtSeal(0L);
                    for (int i = 0; i < 600; i++) {
                        ef.add(1, i * 10L);
                    }
                    ef.commit();
                    ef.seal();
                }
                try (PostingIndexBwdReader reader = new PostingIndexBwdReader(
                        configuration, path.trimTo(plen), "ef_idx", COLUMN_NAME_TXN_NONE, -1, 0, null, null, 0
                )) {
                    try (CoveringRowCursor cur = reader.getDetachedCursor(1, 0, 100_000, null, null)) {
                        // Start iterating multi-row EF cursor so live block state is active.
                        Assert.assertTrue(cur.hasNext());
                        Assert.assertEquals(5990L, cur.next());
                        // Unclipped single-row fast path.
                        Assert.assertEquals(5990, cur.readSingleForKey(1, 0, 100_000));
                        Assert.assertFalse("stale block state after EF readSingleForKey", cur.hasNext());
                        // Clipped maxValue (lastVal=5990 > 2005) falls back cleanly to exact 2000.
                        Assert.assertEquals(2000, cur.readSingleForKey(1, 0, 2005));
                        // Clipped below all values returns -1.
                        Assert.assertEquals(-1, cur.readSingleForKey(1, 6000, 10_000));
                    }
                }
            }

            // 3. Frozen covering reader: changing activeCoverColumns on reused cursor invalidates singleCachedStride,
            //    and non-frozen explicit NULL key with columnTop > 0 opens required sidecars (S2 #8).
            execute("CREATE TABLE cov_switch (ts TIMESTAMP, a DOUBLE, b LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO cov_switch VALUES ('2024-01-01T00:00:00.000000Z', 1.0, 10), ('2024-01-01T00:01:00.000000Z', 2.0, 20)");
            execute("ALTER TABLE cov_switch ADD COLUMN sym SYMBOL CAPACITY 32");
            execute("ALTER TABLE cov_switch ALTER COLUMN sym ADD INDEX TYPE POSTING_DELTA INCLUDE (a, b)");
            execute("INSERT INTO cov_switch VALUES ('2024-01-01T00:02:00.000000Z', 33.5, 330, NULL), ('2024-01-01T00:03:00.000000Z', 44.5, 440, 'k1')");

            try (var reader = engine.getReader("cov_switch")) {
                final int symCol = reader.getMetadata().getColumnIndex("sym");
                reader.openPartition(0);
                final PostingIndexBwdReader bwd = (PostingIndexBwdReader) reader.getIndexReader(0, symCol, IndexReader.DIR_BACKWARD);
                // S2 #8: explicit NULL row (row 2) with columnTop=2 must open required sidecars.
                try (CoveringRowCursor nullCur = bwd.getDetachedLastCursor(0, 0, 10, new int[]{0, 1}, null)) {
                    Assert.assertEquals(2, nullCur.readSingle());
                    Assert.assertEquals(33.5, nullCur.getCoveredDouble(0), 0.0);
                    Assert.assertEquals(330L, nullCur.getCoveredLong(1));
                }
                // H2: changing activeCoverColumns on reused frozen cursor must invalidate singleCachedStride.
                bwd.warmForKeys(new int[]{0, 1}, new int[]{0, 1});
                bwd.setFrozen(true);
                CoveringRowCursor c = bwd.getDetachedLastCursor(1, 0, 10, new int[]{0}, null);
                try {
                    Assert.assertEquals(3, c.readSingle());
                    Assert.assertEquals(44.5, c.getCoveredDouble(0), 0.0);
                    c = bwd.getDetachedLastCursor(1, 0, 10, new int[]{1}, c);
                    Assert.assertEquals(3, c.readSingle());
                    Assert.assertEquals(440L, c.getCoveredLong(1));
                } finally {
                    bwd.setFrozen(false);
                    Misc.free(c);
                }
            }

            // Also verify activeCoverColumns switch on a SEALED dense covering partition (exercises singleCachedStride!).
            execute("CREATE TABLE cov_dense (ts TIMESTAMP, sym SYMBOL CAPACITY 32 INDEX TYPE POSTING_DELTA INCLUDE (a, b), a DOUBLE, b LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO cov_dense VALUES ('2024-01-01T00:00:00Z', 'k0', 11.25, 110), ('2024-01-01T00:01:00Z', 'k1', 22.5, 220), ('2024-01-02T00:00:00Z', 'k0', 99.0, 990)");
            try (var reader = engine.getReader("cov_dense")) {
                final int symCol = reader.getMetadata().getColumnIndex("sym");
                reader.openPartition(0);
                final PostingIndexBwdReader bwd = (PostingIndexBwdReader) reader.getIndexReader(0, symCol, IndexReader.DIR_BACKWARD);
                bwd.warmForKeys(new int[]{1, 2}, new int[]{0, 1});
                bwd.setFrozen(true);
                CoveringRowCursor c = bwd.getDetachedLastCursor(1, 0, 10, new int[]{0}, null);
                try {
                    Assert.assertEquals(0, c.readSingle());
                    Assert.assertEquals(11.25, c.getCoveredDouble(0), 0.0);
                    // Switch activeCoverColumns on same stride (stride 0) -> singleCachedStride must invalidate so col 1 is cached.
                    c = bwd.getDetachedLastCursor(2, 0, 10, new int[]{1}, c);
                    Assert.assertEquals(1, c.readSingle());
                    Assert.assertEquals(220L, c.getCoveredLong(1));
                } finally {
                    bwd.setFrozen(false);
                    Misc.free(c);
                }
            }
        });
    }

    @Test
    public void testMultiGenerationSparseEfSingleRowLastCursor() throws Exception {
        // M4-C1: advanceToPrevRelevantGen() must recognize constantDeltaRemaining > 0 set by the EF
        // isSingleRow fast path on uncached sparse generations instead of silently dropping the match.
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();
                try (PostingIndexWriter w = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_EF)) {
                    w.of(path.trimTo(plen), "sparse_ef_multi", COLUMN_NAME_TXN_NONE, true);
                    // Gen 0 (sparse EF): key 1 -> [10..200], key 2 -> [15..205]
                    for (int i = 1; i <= 20; i++) {
                        w.add(1, i * 10L);
                        w.add(2, i * 10L + 5);
                    }
                    w.commit();
                    // Gen 1 (sparse EF): key 1 -> [300..500], key 3 -> [305..505]
                    for (int i = 30; i <= 50; i++) {
                        w.add(1, i * 10L);
                        w.add(3, i * 10L + 5);
                    }
                    w.commit();
                    // Gen 2 (sparse EF): key 1 -> [600..800], key 4 -> [605..805]
                    for (int i = 60; i <= 80; i++) {
                        w.add(1, i * 10L);
                        w.add(4, i * 10L + 5);
                    }
                    w.commit();
                }

                // 1. Fresh uncached reader (isCacheReplayMode == false): exercises loadSparseGenByPrefixSum path!
                try (PostingIndexBwdReader reader = new PostingIndexBwdReader(
                        configuration, path.trimTo(plen), "sparse_ef_multi", COLUMN_NAME_TXN_NONE, -1, 0, null, null, 0
                )) {
                    CoveringRowCursor cur = null;
                    try {
                        cur = reader.getDetachedLastCursor(1, 0, 10_000, null, cur);
                        Assert.assertEquals("newest sparse EF gen must not be dropped", 800, cur.readSingle());
                        Assert.assertEquals("key only in middle sparse EF gen", 505, cur.readSingleForKey(3, 0, 10_000));
                        Assert.assertEquals("key only in oldest sparse EF gen", 205, cur.readSingleForKey(2, 0, 10_000));
                        Assert.assertEquals("key only in newest sparse EF gen", 805, cur.readSingleForKey(4, 0, 10_000));
                        // Clipped maxValue spans across gens (gen 2 has > 455, gen 1 matches 450).
                        Assert.assertEquals(450, cur.readSingleForKey(1, 0, 455));
                        // Non-zero minValue inside newest gen.
                        Assert.assertEquals(800 - 650, cur.readSingleForKey(1, 650, 10_000));
                        // minValue above all rows in every gen must return -1 without leaking constantDeltaRemaining.
                        Assert.assertEquals(-1, cur.readSingleForKey(1, 850, 10_000));
                        // Subsequent lookup after miss must still succeed.
                        Assert.assertEquals(800, cur.readSingleForKey(1, 0, 10_000));
                    } finally {
                        Misc.free(cur);
                    }

                    // 2. Warmed & frozen reader (cache replay path) must agree on every single query.
                    reader.warmForKeys(new int[]{1, 2, 3, 4}, null);
                    reader.setFrozen(true);
                    CoveringRowCursor frozenCur = null;
                    try {
                        frozenCur = reader.getDetachedLastCursor(1, 0, 10_000, null, frozenCur);
                        Assert.assertEquals(800, frozenCur.readSingle());
                        Assert.assertEquals(505, frozenCur.readSingleForKey(3, 0, 10_000));
                        Assert.assertEquals(205, frozenCur.readSingleForKey(2, 0, 10_000));
                        Assert.assertEquals(805, frozenCur.readSingleForKey(4, 0, 10_000));
                        Assert.assertEquals(450, frozenCur.readSingleForKey(1, 0, 455));
                        Assert.assertEquals(800 - 650, frozenCur.readSingleForKey(1, 650, 10_000));
                        Assert.assertEquals(-1, frozenCur.readSingleForKey(1, 850, 10_000));
                    } finally {
                        reader.setFrozen(false);
                        Misc.free(frozenCur);
                    }
                }
            }
        });
    }

    @Test
    public void testCorruptDenseBoundsAndSidecarRejectedCleanly() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();

                // Build sealed Delta, EF, and Flat indexes, corrupt specific header fields, and
                // assert `readSingleForKey` throws critical CairoException instead of OOB/SIGSEGV.
                // 1. Corrupt Delta bitWidth = 65 -> must throw CairoException.critical.
                try (PostingIndexWriter w = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_DELTA)) {
                    w.of(path.trimTo(plen), "corrupt_delta", COLUMN_NAME_TXN_NONE, true);
                    w.setNextTxnAtSeal(0L);
                    for (int i = 0; i < 100; i++) {
                        w.add(0, i * 17L + (i % 5));
                    }
                    w.commit();
                    w.seal();
                }
                final String deltaPv = findPvFile(path.trimTo(plen).toString(), "corrupt_delta");
                corruptDeltaBitWidth(deltaPv, (byte) 65);
                assertCorruptThrows(path.trimTo(plen), "corrupt_delta", 0);

                // 2. Corrupt EF bitsL = 65 -> must throw CairoException.critical.
                try (PostingIndexWriter w = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_EF)) {
                    w.of(path.trimTo(plen), "corrupt_ef", COLUMN_NAME_TXN_NONE, true);
                    w.setNextTxnAtSeal(0L);
                    for (int i = 0; i < 400; i++) {
                        w.add(0, i * 13L);
                    }
                    w.commit();
                    w.seal();
                }
                final String efPv = findPvFile(path.trimTo(plen).toString(), "corrupt_ef");
                corruptEfBitsL(efPv, (byte) 65);
                assertCorruptThrows(path.trimTo(plen), "corrupt_ef", 0);

                // 3. Corrupt Flat bitWidth = 65 -> must throw CairoException.critical.
                try (PostingIndexWriter w = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_ADAPTIVE)) {
                    w.of(path.trimTo(plen), "corrupt_flat", COLUMN_NAME_TXN_NONE, true);
                    w.setNextTxnAtSeal(0L);
                    for (int k = 0; k < 200; k++) {
                        w.add(k, 10L + k * 5L);
                    }
                    w.commit();
                    w.seal();
                }
                final String flatPv = findPvFile(path.trimTo(plen).toString(), "corrupt_flat");
                corruptFlatBitWidth(flatPv, (byte) 65);
                assertCorruptThrows(path.trimTo(plen), "corrupt_flat", 10);

                // 4. Corrupt stride mode = 2 on stride 1 (while stride 0 stays clean) -> must throw
                //    critical CairoException on BOTH readSingleForKey AND getDetachedCursor (-ea and -da).
                try (PostingIndexWriter w = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_DELTA)) {
                    w.of(path.trimTo(plen), "corrupt_mode", COLUMN_NAME_TXN_NONE, true);
                    w.setNextTxnAtSeal(0L);
                    w.add(0, 10L);
                    for (int i = 0; i < 10; i++) {
                        w.add(300, 100L + i * 7L);
                    }
                    w.commit();
                    w.seal();
                }
                final String modePv = findPvFile(path.trimTo(plen).toString(), "corrupt_mode");
                corruptStrideMode(modePv, 1, 301, (byte) 2);
                assertCorruptThrowsBothPaths(path.trimTo(plen), "corrupt_mode", 0, 300);

                // 5. Corrupt EF efTotalCount = -1, bitsL = 62, u = 2L << 62 on key 1 (while key 0 stays clean)
                //    -> must throw critical CairoException on BOTH readSingleForKey AND getDetachedCursor.
                try (PostingIndexWriter w = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_EF)) {
                    w.of(path.trimTo(plen), "corrupt_ef_neg", COLUMN_NAME_TXN_NONE, true);
                    w.setNextTxnAtSeal(0L);
                    w.add(0, 1L);
                    for (int i = 0; i < 400; i++) {
                        w.add(1, 10L + i * 13L);
                    }
                    w.commit();
                    w.seal();
                }
                final String efNegPv = findPvFile(path.trimTo(plen).toString(), "corrupt_ef_neg");
                corruptEfHeader(efNegPv, 1, 2, -1, (byte) 62, 2L << 62);
                assertCorruptThrowsBothPaths(path.trimTo(plen), "corrupt_ef_neg", 0, 1);
            }

            // 6. Corrupt non-FSST sidecar offsets (non-monotonic adjacent offset) -> throws CairoException.
            execute("CREATE TABLE bad_var (ts TIMESTAMP, sym SYMBOL CAPACITY 16 INDEX TYPE POSTING_DELTA INCLUDE (s), s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            // Insert day 1 and day 2 so day 1's partition seals into dense format with a .pc0 sidecar.
            execute("INSERT INTO bad_var VALUES ('2024-01-01T00:00:00Z', 'a', 'hello'), ('2024-01-01T00:01:00Z', 'a', 'world'), ('2024-01-01T00:02:00Z', 'a', 'quest'), ('2024-01-02T00:00:00Z', 'a', 'seal')");
            engine.releaseInactive();
            final java.io.File partDir = findPartitionDir(configuration.getDbRoot(), "bad_var");
            final java.io.File pcFile = findPcFile(partDir);
            Assert.assertNotNull("expected .pc0 sidecar file", pcFile);
            corruptNonMonotonicVarOffset(pcFile);
            try (var reader = engine.getReader("bad_var")) {
                final int symCol = reader.getMetadata().getColumnIndex("sym");
                reader.openPartition(0);
                final PostingIndexBwdReader bwd = (PostingIndexBwdReader) reader.getIndexReader(0, symCol, IndexReader.DIR_BACKWARD);
                final CoveredValues values = new CoveredValues();
                try (CoveringRowCursor cur = bwd.getDetachedCursor(1, 0, 10, new int[]{0}, null)) {
                    final long rowsAddr = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
                    try {
                        final int n = cur.readRun(rowsAddr, 4, 0);
                        Assert.assertEquals(3, n);
                        cur.locateTexts(0, 0, 3, values);
                        Assert.fail("expected CairoException on non-monotonic sidecar offsets");
                    } catch (CairoException expected) {
                        Assert.assertTrue(expected.isCritical());
                    } finally {
                        Unsafe.free(rowsAddr, 16, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            }
        });
    }

    @Test
    public void testImplicitNullReadSingleForKeyCoveredAccessorsReturnNulls() throws Exception {
        assertMemoryLeak(() -> {
            // Exercise BOTH unsealed sparse (single partition) and sealed dense (partition switch seals day 1)
            // covering readers with columnTop > 0: a plain Cursor opened on key 1 calling readSingleForKey(0, 0, 1)
            // lands on an implicit NULL (cachedSidecarIdx = runFirst = -1) and every covered accessor / locate*
            // must return its NULL sentinel cleanly without OOB/AssertionError/SIGSEGV in -ea and -da.
            for (boolean sealedDense : new boolean[]{false, true}) {
                final String table = sealedDense ? "cov_imp_dense" : "cov_imp_sparse";
                execute("CREATE TABLE " + table + " ("
                        + "ts TIMESTAMP, l LONG, d DOUBLE, s VARCHAR, i INT, f FLOAT, b BYTE, sh SHORT, u UUID, l256 LONG256"
                        + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO " + table + " VALUES "
                        + "('2024-01-01T00:00:00Z', 10, 1.5, 'r0', 1, 1.0f, 1, 10, '11111111-1111-1111-1111-111111111111', '0x01'::LONG256),"
                        + "('2024-01-01T00:01:00Z', 20, 2.5, 'r1', 2, 2.0f, 2, 20, '22222222-2222-2222-2222-222222222222', '0x02'::LONG256)");
                execute("ALTER TABLE " + table + " ADD COLUMN sym SYMBOL CAPACITY 16");
                execute("ALTER TABLE " + table + " ALTER COLUMN sym ADD INDEX TYPE POSTING_DELTA INCLUDE (l, d, s, i, f, b, sh, u, l256)");
                execute("INSERT INTO " + table + " VALUES "
                        + "('2024-01-01T00:02:00Z', 30, 3.5, 'r2', 3, 3.0f, 3, 30, '33333333-3333-3333-3333-333333333333', '0x03'::LONG256, NULL),"
                        + "('2024-01-01T00:03:00Z', 40, 4.5, 'r3', 4, 4.0f, 4, 40, '44444444-4444-4444-4444-444444444444', '0x04'::LONG256, 'k1')");
                if (sealedDense) {
                    execute("INSERT INTO " + table + " VALUES "
                            + "('2024-01-02T00:00:00Z', 50, 5.5, 'r4', 5, 5.0f, 5, 50, '55555555-5555-5555-5555-555555555555', '0x05'::LONG256, 'k1')");
                }

                final int[] allCols = {0, 1, 2, 3, 4, 5, 6, 7, 8};
                try (var reader = engine.getReader(table)) {
                    final int symCol = reader.getMetadata().getColumnIndex("sym");
                    reader.openPartition(0);
                    final PostingIndexBwdReader bwd = (PostingIndexBwdReader) reader.getIndexReader(0, symCol, IndexReader.DIR_BACKWARD);
                    // Open a plain Cursor on key 1 ('k1'), NOT a NullCursor.
                    try (CoveringRowCursor cur = bwd.getDetachedLastCursor(1, 0, 10, allCols, null)) {
                        Assert.assertEquals("sealedDense=" + sealedDense, 3, cur.readSingle());
                        Assert.assertEquals(40L, cur.getCoveredLong(0));
                        Assert.assertEquals(4.5, cur.getCoveredDouble(1), 0.0);
                        Assert.assertEquals("r3", cur.getCoveredVarcharA(2).toString());

                        // Switch to key 0 in range [0, 1] inside columnTop=2 -> hits implicit NULL at row 1!
                        Assert.assertEquals("sealedDense=" + sealedDense, 1, cur.readSingleForKey(0, 0, 1));
                        Assert.assertEquals(Numbers.LONG_NULL, cur.getCoveredLong(0));
                        Assert.assertTrue(Double.isNaN(cur.getCoveredDouble(1)));
                        Assert.assertNull(cur.getCoveredVarcharA(2));
                        Assert.assertEquals(Numbers.INT_NULL, cur.getCoveredInt(3));
                        Assert.assertTrue(Float.isNaN(cur.getCoveredFloat(4)));
                        Assert.assertEquals((byte) 0, cur.getCoveredByte(5));
                        Assert.assertEquals((short) 0, cur.getCoveredShort(6));
                        Assert.assertEquals(Numbers.LONG_NULL, cur.getCoveredLong128Lo(7));
                        Assert.assertEquals(Numbers.LONG_NULL, cur.getCoveredLong128Hi(7));
                        Assert.assertEquals(Numbers.LONG_NULL, cur.getCoveredLong256_0(8));
                        Assert.assertEquals(Numbers.LONG_NULL, cur.getCoveredLong256_1(8));
                        Assert.assertEquals(Numbers.LONG_NULL, cur.getCoveredLong256_2(8));
                        Assert.assertEquals(Numbers.LONG_NULL, cur.getCoveredLong256_3(8));

                        final CoveredValues vals = new CoveredValues();
                        cur.locateValues(0, 0, 1, vals);
                        Assert.assertEquals(0L, vals.address);
                        Assert.assertEquals(1, vals.count);
                        cur.locateTexts(2, 0, 1, vals);
                        Assert.assertEquals(0L, vals.address);
                        Assert.assertEquals(1, vals.count);
                    }
                }
            }
        });
    }

    private static void assertCorruptThrowsBothPaths(Path path, String name, int cleanKey, int corruptKey) {
        try (PostingIndexBwdReader reader = new PostingIndexBwdReader(
                configuration, path, name, COLUMN_NAME_TXN_NONE, -1, 0, null, null, 0
        )) {
            // Path 1: readSingleForKey via a plain cursor opened on a clean key.
            try (CoveringRowCursor cur = reader.getDetachedLastCursor(cleanKey, 0, Long.MAX_VALUE, null, null)) {
                Assert.assertTrue(cur.readSingle() >= 0);
                cur.readSingleForKey(corruptKey, 0, Long.MAX_VALUE);
                Assert.fail("expected CairoException on readSingleForKey for " + name);
            } catch (CairoException expected) {
                Assert.assertTrue(expected.isCritical());
            }
            // Path 2: getDetachedCursor directly on the corrupt key (loadDenseGen / readDeltaBlockMetadata).
            try (CoveringRowCursor cur = reader.getDetachedCursor(corruptKey, 0, Long.MAX_VALUE, null, null)) {
                while (cur.hasNext()) {
                    cur.next();
                }
                Assert.fail("expected CairoException on getDetachedCursor for " + name);
            } catch (CairoException expected) {
                Assert.assertTrue(expected.isCritical());
            }
        }
    }

    private static void corruptStrideMode(String pvFile, int stride, int keyCount, byte badMode) throws Exception {
        try (RandomAccessFile raf = new RandomAccessFile(pvFile, "rw")) {
            final int siSize = PostingIndexUtils.strideIndexSize(keyCount);
            raf.seek((long) stride * Long.BYTES);
            final long strideOff = Long.reverseBytes(raf.readLong());
            raf.seek(siSize + strideOff);
            raf.writeByte(badMode);
        }
    }

    private static void corruptEfHeader(String pvFile, int localKey, int ks, int badTotalCount, byte badBitsL, long badU) throws Exception {
        try (RandomAccessFile raf = new RandomAccessFile(pvFile, "rw")) {
            final int siSize = PostingIndexUtils.strideIndexSize(ks);
            final long strideOff = Long.reverseBytes(raf.readLong());
            final long stridePos = siSize + strideOff;
            raf.seek(stridePos);
            Assert.assertEquals(PostingIndexUtils.STRIDE_MODE_DELTA, raf.readByte());
            raf.seek(stridePos + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE + (long) ks * Integer.BYTES + (long) localKey * Long.BYTES);
            final long dataOff = Long.reverseBytes(raf.readLong());
            final long encodedPos = stridePos + PostingIndexUtils.strideDeltaHeaderSize(ks) + dataOff;
            raf.seek(encodedPos);
            Assert.assertEquals(PostingIndexUtils.EF_FORMAT_SENTINEL, Integer.reverseBytes(raf.readInt()));
            // EF header: 4B sentinel + 4B efTotalCount + 1B bitsL + 8B u
            raf.writeInt(Integer.reverseBytes(badTotalCount));
            raf.writeByte(badBitsL);
            raf.writeLong(Long.reverseBytes(badU));
        }
    }

    private static void assertCorruptThrows(Path path, String name, int key) {
        try (PostingIndexBwdReader reader = new PostingIndexBwdReader(
                configuration, path, name, COLUMN_NAME_TXN_NONE, -1, 0, null, null, 0
        )) {
            try (CoveringRowCursor cur = reader.getDetachedLastCursor(key, 0, Long.MAX_VALUE, null, null)) {
                cur.readSingleForKey(key, 0, Long.MAX_VALUE);
                Assert.fail("expected CairoException on corrupt " + name);
            } catch (CairoException expected) {
                Assert.assertTrue(expected.isCritical());
            }
        }
    }

    private static void corruptDeltaBitWidth(String pvFile, byte badBitWidth) throws Exception {
        try (RandomAccessFile raf = new RandomAccessFile(pvFile, "rw")) {
            // Sealed single-gen dense file starts at offset 0: strideIndex (2 longs = 16 bytes),
            // stride header (STRIDE_MODE_PREFIX_SIZE=4B + ks*4 counts + (ks+1)*8 offsets),
            // block header (4B blockCount + 1B count + 8B firstVal + 8B minDelta + 1B bitWidth).
            final long strideOff = Long.reverseBytes(raf.readLong());
            final long stridePos = 16L + strideOff;
            raf.seek(stridePos);
            Assert.assertEquals(PostingIndexUtils.STRIDE_MODE_DELTA, raf.readByte());
            final int ks = 1;
            final long dataOffPos = stridePos + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE + (long) ks * Integer.BYTES;
            raf.seek(dataOffPos);
            final long dataOff = Long.reverseBytes(raf.readLong());
            final long encodedPos = stridePos + PostingIndexUtils.strideDeltaHeaderSize(ks) + dataOff;
            raf.seek(encodedPos);
            final int blockCount = Integer.reverseBytes(raf.readInt());
            Assert.assertTrue("expected >= 1 delta blocks", blockCount >= 1);
            // Layout: 4B blockCount + blockCount*1B counts + blockCount*8B firstVals + blockCount*8B minDeltas + blockCount*1B bitWidths.
            // Corrupt the LAST block's bitWidth (read by readSingleForKey!).
            final long lastBitWidthPos = encodedPos + 4L + blockCount + (long) blockCount * 16L + (blockCount - 1);
            raf.seek(lastBitWidthPos);
            raf.writeByte(badBitWidth);
        }
    }

    private static void corruptEfBitsL(String pvFile, byte badBitsL) throws Exception {
        try (RandomAccessFile raf = new RandomAccessFile(pvFile, "rw")) {
            final long strideOff = Long.reverseBytes(raf.readLong());
            final long stridePos = 16L + strideOff;
            raf.seek(stridePos);
            Assert.assertEquals(PostingIndexUtils.STRIDE_MODE_DELTA, raf.readByte());
            final int ks = 1;
            raf.seek(stridePos + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE + (long) ks * Integer.BYTES);
            final long dataOff = Long.reverseBytes(raf.readLong());
            final long encodedPos = stridePos + PostingIndexUtils.strideDeltaHeaderSize(ks) + dataOff;
            // EF header: 4B sentinel + 4B totalCount + 1B bitsL -> offset +8.
            raf.seek(encodedPos + 8);
            raf.writeByte(badBitsL);
        }
    }

    private static void corruptFlatBitWidth(String pvFile, byte badBitWidth) throws Exception {
        try (RandomAccessFile raf = new RandomAccessFile(pvFile, "rw")) {
            // 200 keys -> 1 stride -> strideIndex = 16 bytes. Flat mode byte at stridePos, bitWidth at stridePos+1.
            final long strideOff = Long.reverseBytes(raf.readLong());
            final long stridePos = 16L + strideOff;
            raf.seek(stridePos);
            Assert.assertEquals(PostingIndexUtils.STRIDE_MODE_FLAT, raf.readByte());
            raf.seek(stridePos + 1);
            raf.writeByte(badBitWidth);
        }
    }

    private static void corruptNonMonotonicVarOffset(java.io.File pcFile) throws Exception {
        try (RandomAccessFile raf = new RandomAccessFile(pcFile, "rw")) {
            raf.seek(0);
            final long gen0Off = Long.reverseBytes(raf.readLong());
            final long blockBase;
            if (gen0Off >= PostingIndexUtils.PC_HEADER_SIZE) {
                // Sparse/unsealed gen 0 block starts directly at gen0Off.
                blockBase = gen0Off;
            } else {
                // Sealed dense varlen sidecar: [PC_HEADER_SIZE][strideIndex][stride data].
                raf.seek(PostingIndexUtils.PC_HEADER_SIZE);
                final long strideOff = Long.reverseBytes(raf.readLong());
                final int siSize = PostingIndexUtils.strideIndexSize(2);
                blockBase = siSize + strideOff;
            }
            raf.seek(blockBase);
            final int rawCount = Integer.reverseBytes(raf.readInt());
            final int count = rawCount & ~(io.questdb.cairo.idx.FSSTNative.FSST_BLOCK_FLAG | PostingIndexUtils.LONG_OFFSETS_FLAG);
            Assert.assertEquals("expected 3 strings in varlen sidecar block (" + pcFile.getName() + ", gen0Off=" + gen0Off + ")", 3, count);
            final boolean isLong = (rawCount & PostingIndexUtils.LONG_OFFSETS_FLAG) != 0;
            final long off1Pos = blockBase + Integer.BYTES + (isLong ? Long.BYTES : Integer.BYTES);
            raf.seek(off1Pos);
            if (isLong) {
                raf.writeLong(Long.reverseBytes(10_000L));
            } else {
                raf.writeInt(Integer.reverseBytes(10_000));
            }
        }
    }

    private static java.io.File findPartitionDir(CharSequence dbRoot, String tableName) {
        final String dirName = engine.verifyTableName(tableName).getDirName();
        final java.io.File tableDir = new java.io.File(dbRoot.toString(), dirName);
        final java.io.File[] dirs = tableDir.listFiles(f -> f.isDirectory() && f.getName().startsWith("2024-01-01"));
        Assert.assertNotNull(dirs);
        Assert.assertTrue(dirs.length > 0);
        return dirs[0];
    }

    private static java.io.File findPcFile(java.io.File dir) {
        final java.io.File[] files = dir.listFiles((d, n) -> n.contains(".pc0."));
        if (files != null && files.length > 0) {
            java.util.Arrays.sort(files, java.util.Comparator.comparing(java.io.File::getName));
            return files[files.length - 1];
        }
        final java.io.File[] unsealed = dir.listFiles((d, n) -> n.endsWith(".pc0"));
        return unsealed != null && unsealed.length > 0 ? unsealed[0] : null;
    }

    private static String findPvFile(String dir, String prefix) {
        final java.io.File[] sealed = new java.io.File(dir).listFiles((d, n) -> n.startsWith(prefix + ".pv."));
        Assert.assertNotNull(sealed);
        Assert.assertTrue("expected sealed .pv.<txn> file for " + prefix, sealed.length > 0);
        java.util.Arrays.sort(sealed, java.util.Comparator.comparing(java.io.File::getName));
        return sealed[sealed.length - 1].getAbsolutePath();
    }

    private static void packValues(long valsAddr, int count, int bitWidth, long minVal, long packedAddr) {
        final int totalBytes = (count * bitWidth + 7) >>> 3;
        for (int b = 0; b < totalBytes; b++) {
            Unsafe.putByte(packedAddr + b, (byte) 0);
        }
        final long mask = bitWidth == 64 ? -1L : (1L << bitWidth) - 1L;
        for (int i = 0; i < count; i++) {
            final long delta = (Unsafe.getLong(valsAddr + (long) i * Long.BYTES) - minVal) & mask;
            final int bitPos = i * bitWidth;
            final int bytePos = bitPos >>> 3;
            final int bitOff = bitPos & 7;
            long lo = Unsafe.getLong(packedAddr + bytePos);
            lo |= delta << bitOff;
            Unsafe.putLong(packedAddr + bytePos, lo);
            if (bitOff + bitWidth > 64) {
                long hi = Unsafe.getLong(packedAddr + bytePos + 8);
                hi |= delta >>> (64 - bitOff);
                Unsafe.putLong(packedAddr + bytePos + 8, hi);
            }
        }
    }
}
