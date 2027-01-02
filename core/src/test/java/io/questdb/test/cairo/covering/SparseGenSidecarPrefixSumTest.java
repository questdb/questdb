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

package io.questdb.test.cairo.covering;

import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicReference;

public class SparseGenSidecarPrefixSumTest {

    @Test
    public void testFrozenUnprimedLookupPromotesOnceAndServesConcurrently() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int activeKeyCount = 2_000;
            final int genCount = 3;
            final long cacheVersion = 7L;
            final long countsBase = Unsafe.malloc((long) activeKeyCount * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                final int[] expected = new int[activeKeyCount];
                int acc = 0;
                for (int i = 0; i < activeKeyCount; i++) {
                    final int count = (i % 7) + 1;
                    Unsafe.putInt(countsBase + (long) i * Integer.BYTES, count);
                    expected[i] = acc;
                    acc += count;
                }

                final AbstractPostingIndexReader.SparseGenSidecarPrefixSum memo =
                        new AbstractPostingIndexReader.SparseGenSidecarPrefixSum();
                memo.prepareForFreeze(cacheVersion, genCount, null);

                // Prime only 2 keys (< FULL_PREFIX_PROMOTION_SLOTS = 16) before freezing, mirroring an ASOF join
                // whose first left batch touches only a few symbols.
                Assert.assertEquals(expected[5], memo.baseOrdinal(cacheVersion, genCount, 1, 5, countsBase, activeKeyCount, false));
                Assert.assertEquals(expected[10], memo.baseOrdinal(cacheVersion, genCount, 1, 10, countsBase, activeKeyCount, false));
                Assert.assertFalse(memo.isFullPrefix(1));
                final long bytesBeforeFreeze = memo.rowBytesRetained();
                final long scansBeforeFreeze = memo.getComputeOrdinalCalls();

                // Primed lookups while frozen stay O(1) without promoting or allocating a full prefix array.
                for (int i = 0; i < 100; i++) {
                    Assert.assertEquals(expected[5], memo.baseOrdinal(cacheVersion, genCount, 1, 5, countsBase, activeKeyCount, true));
                    Assert.assertEquals(expected[10], memo.baseOrdinal(cacheVersion, genCount, 1, 10, countsBase, activeKeyCount, true));
                }
                Assert.assertFalse(memo.isFullPrefix(1));
                Assert.assertEquals(bytesBeforeFreeze, memo.rowBytesRetained());
                Assert.assertEquals(scansBeforeFreeze, memo.getComputeOrdinalCalls());

                // Concurrent unprimed lookups while frozen promote gen 1 once and serve all subsequent lookups in O(1)
                // without falling back to repeated O(slot) computeOrdinal scans.
                final int threadCount = 8;
                final CyclicBarrier barrier = new CyclicBarrier(threadCount);
                final AtomicReference<Throwable> error = new AtomicReference<>();
                final Thread[] threads = new Thread[threadCount];
                for (int t = 0; t < threadCount; t++) {
                    final int tid = t;
                    threads[t] = new Thread(() -> {
                        try {
                            barrier.await();
                            for (int pass = 0; pass < 4; pass++) {
                                for (int slot = 1 + tid; slot < activeKeyCount; slot += threadCount) {
                                    final int actual = memo.baseOrdinal(cacheVersion, genCount, 1, slot, countsBase, activeKeyCount, true);
                                    if (actual != expected[slot]) {
                                        throw new AssertionError("slot=" + slot + " expected=" + expected[slot] + " actual=" + actual);
                                    }
                                }
                            }
                        } catch (Throwable th) {
                            error.compareAndSet(null, th);
                        }
                    });
                    threads[t].start();
                }
                for (Thread thread : threads) {
                    thread.join();
                }
                if (error.get() != null) {
                    throw new AssertionError(error.get());
                }

                Assert.assertTrue("gen 1 must promote to a full prefix array on first unprimed frozen lookup", memo.isFullPrefix(1));
                Assert.assertEquals((long) activeKeyCount * Integer.BYTES, memo.rowBytesRetained());
                Assert.assertEquals("unprimed frozen lookups must not perform repeated O(slot) scans",
                        scansBeforeFreeze, memo.getComputeOrdinalCalls());

                // Re-freezing on the same snapshot folds the promoted array cleanly into perGen.
                memo.prepareForFreeze(cacheVersion, genCount, null);
                Assert.assertTrue(memo.isFullPrefix(1));
                Assert.assertEquals(expected[1_999], memo.baseOrdinal(cacheVersion, genCount, 1, 1_999, countsBase, activeKeyCount, true));

                // A new cache version or clear() drops the promoted prefix array cleanly.
                memo.prepareForFreeze(cacheVersion + 1, genCount, null);
                Assert.assertFalse(memo.isFullPrefix(1));
                Assert.assertEquals(0L, memo.rowBytesRetained());

                memo.clear();
                Assert.assertFalse(memo.isFullPrefix(1));
            } finally {
                Unsafe.free(countsBase, (long) activeKeyCount * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }
}
