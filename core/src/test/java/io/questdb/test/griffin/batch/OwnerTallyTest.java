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

package io.questdb.test.griffin.batch;

import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.OwnerTally;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

public class OwnerTallyTest {
    private final OwnerTally tally = new OwnerTally();

    @Test
    public void testAnAddressServesAnotherPage() {
        final Owner first = new Owner(10).share(0xA0, 100);
        Assert.assertEquals(110, tally.add(first, 1));
        assertFreed(tally.remove(list(first)), 1, 10, 1, 100);
        // another page lies there now
        final Owner second = new Owner(20).share(0xA0, 300);
        Assert.assertEquals(320, tally.add(second, 2));
        Assert.assertEquals(320, tally.getCapacity());
        assertFreed(tally.remove(list(second)), 2, 20, 2, 300);
        assertEmpty();
    }

    @Test
    public void testAnOwnerCountsWithTheCapacityItHadAtFirst() {
        final Owner owner = new Owner(10);
        Assert.assertFalse(tally.isCounted(owner));
        Assert.assertEquals(10, tally.add(owner, 1));
        owner.own = 50;
        Assert.assertEquals(0, tally.add(owner, 2));
        Assert.assertTrue(tally.isCounted(owner));
        assertFreed(tally.remove(list(owner)));
        Assert.assertEquals(10, tally.getCapacity());
        assertFreed(tally.remove(list(owner)), 1, 10);
        Assert.assertFalse(tally.isCounted(owner));
        assertEmpty();
        // it comes again
        Assert.assertEquals(50, tally.add(owner, 3));
        assertFreed(tally.remove(list(owner)), 3, 50);
        assertEmpty();
    }

    @Test
    public void testAPageStaysUntilItsLastOwnerLeaves() {
        final Owner first = new Owner(10).share(0xA0, 100);
        final Owner second = new Owner(20).share(0xB0, 200).share(0xA0, 100);
        for (int order = 0; order < 2; order++) {
            Assert.assertEquals(110, tally.add(first, 1));
            Assert.assertEquals(220, tally.add(second, 2));
            Assert.assertEquals(330, tally.getCapacity());
            if (order == 0) {
                assertFreed(tally.remove(list(first)), 1, 10);
                Assert.assertEquals(320, tally.getCapacity());
                assertFreed(tally.remove(list(second)), 2, 20, 2, 200, 1, 100);
            } else {
                assertFreed(tally.remove(list(second)), 2, 20, 2, 200);
                Assert.assertEquals(110, tally.getCapacity());
                assertFreed(tally.remove(list(first)), 1, 10, 1, 100);
            }
            assertEmpty();
        }
        // both in one call
        Assert.assertEquals(330, tally.add(list(first, second), 3));
        assertFreed(tally.remove(list(second, first)), 3, 20, 3, 200, 3, 10, 3, 100);
        assertEmpty();
    }

    @Test
    public void testMoveTag() {
        final Owner first = new Owner(10).share(0xA0, 100);
        final Owner second = new Owner(20).share(0xA0, 100);
        final Owner other = new Owner(40);
        tally.add(first, 1);
        tally.add(second, 2);
        tally.add(other, 3);
        // the page keeps the tag it came with
        Assert.assertEquals(110, tally.moveTag(1, 2));
        Assert.assertEquals(0, tally.moveTag(1, 2));
        Assert.assertEquals(130, tally.moveTag(2, 4));
        Assert.assertEquals(170, tally.getCapacity());
        assertFreed(tally.remove(list(other, first, second)), 3, 40, 4, 10, 4, 20, 4, 100);
        // what left has no tag to move
        Assert.assertEquals(0, tally.moveTag(4, 5));
        assertEmpty();
    }

    @Test
    public void testOwnersThatADriverHoldsCountApart() {
        final Owner held = new Owner(1_000);
        held.isHeld = true;
        final Owner window = new Owner(10);
        Assert.assertEquals(10, tally.add(list(window, held), 7));
        Assert.assertEquals(0, tally.add(held, 8));
        Assert.assertEquals(10, tally.getCapacity());
        Assert.assertEquals(1_010, tally.getTotalCapacity());
        Assert.assertEquals(1_000, tally.getHeldBytes(7));
        Assert.assertEquals(0, tally.getHeldBytes(8));
        Assert.assertEquals(10, tally.moveTag(7, 8));
        Assert.assertEquals(1_000, tally.moveTag(~7, ~8));
        Assert.assertEquals(1_000, tally.getHeldBytes(8));
        Assert.assertEquals(10, tally.getCapacity());
        assertFreed(tally.remove(list(held)));
        assertFreed(tally.remove(list(window, held)), 8, 10, ~8, 1_000);
        assertEmpty();
        // the driver lets go of it while a reference is there
        tally.add(list(window, held), 0);
        Assert.assertEquals(1_000, tally.moveTag(~0, 0));
        Assert.assertEquals(0, tally.getHeldBytes(0));
        Assert.assertEquals(1_010, tally.getCapacity());
        Assert.assertEquals(1_010, tally.getTotalCapacity());
        assertFreed(tally.remove(list(window, held)), 0, 10, 0, 1_000);
        assertEmpty();
    }

    @Test
    public void testTwoColumnsOfAnOwnerShareAPage() {
        final Owner first = new Owner(10).share(0xA0, 100).share(0xA0, 100);
        final Owner second = new Owner(20).share(0xA0, 100);
        Assert.assertEquals(110, tally.add(first, 1));
        Assert.assertEquals(20, tally.add(second, 2));
        assertFreed(tally.remove(list(first)), 1, 10);
        Assert.assertEquals(120, tally.getCapacity());
        assertFreed(tally.remove(list(second)), 2, 20, 1, 100);
        assertEmpty();
    }

    @Test
    public void testZeroByteOwnerMovesTagAndResetsOnClear() {
        final Owner zero = new Owner(0);
        Assert.assertFalse(tally.hasZeroCapacity());
        Assert.assertEquals(0, tally.add(zero, 1));
        Assert.assertTrue(tally.hasZeroCapacity());
        Assert.assertEquals(0, tally.getCapacity());
        // moveTag must still retag zero-byte entries even though capacity is 0
        Assert.assertEquals(0, tally.moveTag(1, 2));
        assertFreed(tally.remove(list(zero)), 2, 0);
        assertEmpty();

        final Owner zeroHeld = new Owner(0);
        zeroHeld.isHeld = true;
        Assert.assertEquals(0, tally.add(zeroHeld, 3));
        Assert.assertEquals(0, tally.moveTag(~3, ~4));
        assertFreed(tally.remove(list(zeroHeld)), ~4, 0);
        assertEmpty();

        tally.clear();
        Assert.assertFalse(tally.hasZeroCapacity());
        final Owner nonZero = new Owner(16);
        Assert.assertEquals(16, tally.add(nonZero, 5));
        Assert.assertFalse(tally.hasZeroCapacity());
        Assert.assertEquals(16, tally.moveTag(5, 6));
        assertFreed(tally.remove(list(nonZero)), 6, 16);
        assertEmpty();
    }

    private static void assertFreed(LongList freed, long... expected) {
        final LongList list = new LongList();
        for (long value : expected) {
            list.add(value);
        }
        Assert.assertEquals(list, freed);
    }

    private static ObjList<BufferOwner> list(BufferOwner... owners) {
        return new ObjList<>(owners);
    }

    private void assertEmpty() {
        Assert.assertEquals(0, tally.getCapacity());
        Assert.assertEquals(0, tally.getTotalCapacity());
    }

    /**
     * Storage of {@link #own} bytes and of the pages it shares.
     */
    private static class Owner extends BufferOwner {
        private final LongList pages = new LongList();
        private boolean isHeld;
        private long own;

        private Owner(long own) {
            this.own = own;
        }

        @Override
        public long getCapacity() {
            long capacity = own;
            for (int i = 0, n = pages.size(); i < n; i += 2) {
                capacity += pages.getQuick(i + 1);
            }
            return capacity;
        }

        @Override
        protected @Nullable Throwable free(@Nullable Throwable failure) {
            return failure;
        }

        @Override
        protected @Nullable MemoryTracker getMemoryTracker() {
            return null;
        }

        @Override
        protected LongList getSharedPages() {
            return pages;
        }

        @Override
        protected boolean isHeldByDriver() {
            return isHeld;
        }

        private Owner share(long address, long capacity) {
            pages.add(address, capacity);
            return this;
        }
    }
}
