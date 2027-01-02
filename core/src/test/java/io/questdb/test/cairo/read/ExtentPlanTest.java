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

package io.questdb.test.cairo.read;

import io.questdb.cairo.read.ExtentPlan;
import io.questdb.std.LongList;
import org.junit.Assert;
import org.junit.Test;

public class ExtentPlanTest {
    private static final long BLOCK = 4_096;

    @Test
    public void testAlignedReadsThatTouchOrOverlapMerge() {
        // two ranges in one block, and a third in the block right after it: one read with no gap
        assertPlan(new Ranges(0, 1, 4_000, 4_001, 4_096, 4_100), BLOCK, 0, 6, 0, 4_100, 0, 8_192);
    }

    @Test
    public void testCapDoublesTheGapUntilTheReadsFit() {
        // MAX_EXTENTS + 500 ranges of a long, 64 bytes apart, and one far away: more reads than the cap allows,
        // which doubles the gap from a long to 64 bytes, where the clustered ranges take one read and the far one another
        final int clustered = ExtentPlan.MAX_EXTENTS + 500;
        final Ranges ranges = new Ranges();
        for (int i = 0; i < clustered; i++) {
            ranges.add(64L * i, 64L * i + 8);
        }
        final long farLo = 64L * clustered + 1_000_000L;
        ranges.add(farLo, farLo + 8);
        final long clusterEnd = 64L * (clustered - 1) + 8;
        assertPlan(ranges, Long.BYTES, 0, (clustered + 1L) * 8, 0, clusterEnd, 0, clusterEnd, farLo, farLo + 8, farLo, farLo + 8);
    }

    @Test
    public void testCapHoldsTheMostReads() {
        final Ranges ranges = new Ranges();
        for (int i = 0; i < ExtentPlan.MAX_EXTENTS; i++) {
            ranges.add(64L * i, 64L * i + 8);
        }
        final ExtentPlan plan = new ExtentPlan();
        plan.of(ranges, Long.BYTES, 0);
        Assert.assertEquals(ExtentPlan.MAX_EXTENTS, plan.getExtentCount());
        Assert.assertEquals(8L * ExtentPlan.MAX_EXTENTS, plan.getReadBytes());
        Assert.assertEquals(64L * (ExtentPlan.MAX_EXTENTS - 1), plan.getAlignedLo(ExtentPlan.MAX_EXTENTS - 1));

        // one more range doubles the gap until a read spans the 56 bytes between two ranges
        ranges.add(64L * ExtentPlan.MAX_EXTENTS, 64L * ExtentPlan.MAX_EXTENTS + 8);
        plan.of(ranges, Long.BYTES, 0);
        Assert.assertEquals(1, plan.getExtentCount());
        Assert.assertEquals(64L * ExtentPlan.MAX_EXTENTS + 8, plan.getReadBytes());
    }

    @Test
    public void testEmptyRangesNeedNoRead() {
        assertPlan(new Ranges(8, 8, 16, 16), Long.BYTES, 0, 0);
        assertPlan(new Ranges(), BLOCK, 16_384, 0);
        // an empty range between two others does not join their reads
        assertPlan(new Ranges(0, 8, 32, 32, 64, 72), Long.BYTES, 0, 16, 0, 8, 0, 8, 64, 72, 64, 72);
    }

    @Test
    public void testGapAtMostTheLimitIsReadAlong() {
        // the aligned reads of the two ranges lie 16_384 bytes apart, then a block more
        assertPlan(new Ranges(0, 100, 20_480, 20_580), BLOCK, 16_384, 200, 0, 20_580, 0, 24_576);
        assertPlan(new Ranges(0, 100, 24_576, 24_676), BLOCK, 16_384, 200, 0, 100, 0, 4_096, 24_576, 24_676, 24_576, 28_672);
        assertPlan(new Ranges(0, 8, 24, 32), Long.BYTES, 16, 16, 0, 32, 0, 32);
        assertPlan(new Ranges(0, 8, 32, 40), Long.BYTES, 16, 16, 0, 8, 0, 8, 32, 40, 32, 40);
    }

    @Test
    public void testNeededBytesCountEachByteOnce() {
        // aux entries of consecutive rows of an N+1 column share an entry
        assertPlan(new Ranges(40, 56, 48, 64, 56, 72), Long.BYTES, 0, 32, 40, 72, 40, 72);
    }

    @Test
    public void testReadsSpanTheRangesOnceTheyWouldTakeMostOfTheSpan() {
        // the reads would take 792, 720 and 712 of the 800 bytes between the first range and the last: 90% and more
        // take them all in one read
        assertPlan(new Ranges(0, 80, 88, 800), Long.BYTES, 0, 792, 0, 800, 0, 800);
        assertPlan(new Ranges(0, 80, 160, 800), Long.BYTES, 0, 720, 0, 800, 0, 800);
        assertPlan(new Ranges(0, 80, 168, 800), Long.BYTES, 0, 712, 0, 80, 0, 80, 168, 800, 168, 800);
    }

    @Test
    public void testReadsWidenToTheAlignment() {
        assertPlan(new Ranges(4_097, 4_099), BLOCK, 0, 2, 4_097, 4_099, 4_096, 8_192);
        assertPlan(new Ranges(4_097, 4_099), Long.BYTES, 0, 2, 4_097, 4_099, 4_096, 4_104);
    }

    @Test
    public void testOverlappingAndNestedRangesCoalesce() {
        // Strictly nested [20, 50) inside [0, 100) and overlapping [80, 120) must coalesce cleanly without
        // shrinking hi/alignedHi or failing alignment assertions.
        assertPlan(new Ranges(0, 100, 20, 50, 80, 120), Long.BYTES, 0, 120, 0, 120, 0, 120);
        assertPlan(new Ranges(0, 8_192, 1_000, 2_000, 4_000, 9_000), BLOCK, 0, 9_000, 0, 9_000, 0, 12_288);
    }

    @Test
    public void testGapDoublingNearLongMaxDoesNotOverflow() {
        final ExtentPlan plan = new ExtentPlan();
        // Large gap near Long.MAX_VALUE / 2 with MAX_EXTENTS + 1 widely spaced ranges must double cleanly
        // without overflowing signed 64-bit arithmetic into a negative gap.
        final Ranges wide = new Ranges();
        final long step = (Long.MAX_VALUE / ExtentPlan.MAX_EXTENTS) & ~7L;
        for (int i = 0; i <= ExtentPlan.MAX_EXTENTS; i++) {
            final long lo = step * i;
            wide.add(lo, lo + Long.BYTES);
        }
        plan.of(wide, Long.BYTES, step / 2);
        Assert.assertEquals(1, plan.getExtentCount());
        Assert.assertEquals(0L, plan.getAlignedLo(0));
        Assert.assertEquals(step * ExtentPlan.MAX_EXTENTS + Long.BYTES, plan.getAlignedHi(0));

        // Explicit Long.MAX_VALUE / 2 and Long.MAX_VALUE gaps must also coalesce cleanly into 1 extent.
        plan.of(new Ranges(0, 8, 1L << 60, (1L << 60) + 8), Long.BYTES, Long.MAX_VALUE / 2);
        Assert.assertEquals(1, plan.getExtentCount());
        plan.of(new Ranges(0, 8, 1L << 60, (1L << 60) + 8), Long.BYTES, Long.MAX_VALUE);
        Assert.assertEquals(1, plan.getExtentCount());
    }

    /**
     * Asserts that {@code ranges} need {@code neededBytes} and that the plan reads them in extents of the
     * {@code extents} quadruples: the first and last needed byte, and the aligned bytes read.
     */
    private static void assertPlan(Ranges ranges, long alignment, long gapBytes, long neededBytes, long... extents) {
        final ExtentPlan plan = new ExtentPlan();
        plan.of(ranges, alignment, gapBytes);
        Assert.assertEquals(neededBytes, plan.getNeededBytes());
        Assert.assertEquals(extents.length / 4, plan.getExtentCount());
        long readBytes = 0;
        for (int i = 0; i < plan.getExtentCount(); i++) {
            Assert.assertEquals(extents[4 * i], plan.getNeededLo(i));
            Assert.assertEquals(extents[4 * i + 1], plan.getNeededHi(i));
            Assert.assertEquals(extents[4 * i + 2], plan.getAlignedLo(i));
            Assert.assertEquals(extents[4 * i + 3], plan.getAlignedHi(i));
            readBytes += extents[4 * i + 3] - extents[4 * i + 2];
        }
        Assert.assertEquals(readBytes, plan.getReadBytes());
    }

    private static final class Ranges implements ExtentPlan.Ranges {
        private final LongList bounds = new LongList();

        private Ranges(long... bounds) {
            for (long bound : bounds) {
                this.bounds.add(bound);
            }
        }

        @Override
        public int count() {
            return bounds.size() / 2;
        }

        @Override
        public long hi(int index) {
            return bounds.getQuick(2 * index + 1);
        }

        @Override
        public long lo(int index) {
            return bounds.getQuick(2 * index);
        }

        private void add(long lo, long hi) {
            bounds.add(lo, hi);
        }
    }
}
