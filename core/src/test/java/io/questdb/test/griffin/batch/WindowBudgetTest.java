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

import io.questdb.griffin.batch.scan.WindowBudget;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for {@link WindowBudget} invariants across {@code minFloor = 1} and {@code 2},
 * unbounded ({@code 0}) handling, dynamic shrink/recovery, emergency {@code forceLimit}, and
 * row alignment overflow protection under both {@code -ea} and {@code -da}.
 */
public class WindowBudgetTest {

    @Test
    public void testAlignedRowsAndOverflowProtection() {
        // Basic alignment down to batchRows multiples and sub-batch floor clamping.
        Assert.assertEquals(128, WindowBudget.alignedRows(1_024L, 8L, 64));
        Assert.assertEquals(128, WindowBudget.alignedRows(1_500L, 8L, 64));
        Assert.assertEquals(64, WindowBudget.alignedRows(100L, 8L, 64));
        Assert.assertEquals(64, WindowBudget.alignedRows(0L, 8L, 64));
        Assert.assertEquals(64, WindowBudget.alignedRows(-4_096L, 8L, 64));
        Assert.assertEquals(64, WindowBudget.alignedRows(Long.MIN_VALUE, 8L, 64));

        // Non-positive rowBytes clamps safely to 1 byte/row without ArithmeticException.
        Assert.assertEquals(1_024, WindowBudget.alignedRows(1_024L, 0L, 64));
        Assert.assertEquals(1_024, WindowBudget.alignedRows(1_024L, -16L, 64));
        Assert.assertEquals(1_024, WindowBudget.alignedRows(1_024L, Long.MIN_VALUE, 64));

        // Huge budget clamps cleanly to largest Integer.MAX_VALUE batch multiple without overflow.
        final int expectedMaxAligned = (Integer.MAX_VALUE / 64) * 64;
        Assert.assertEquals(expectedMaxAligned, WindowBudget.alignedRows(Long.MAX_VALUE, 1L, 64));
        Assert.assertEquals(expectedMaxAligned, WindowBudget.alignedRows(Long.MAX_VALUE, 0L, 64));

        // Instance alignedRows, alignedHalfRows, and alignedRowsLong.
        final WindowBudget budget = new WindowBudget(2L);
        budget.setBase(8_192L);
        Assert.assertEquals(1_024, budget.alignedRows(8L, 64));
        Assert.assertEquals(512, budget.alignedHalfRows(8L, 64));
        Assert.assertEquals(1_024L, budget.alignedRowsLong(8L, 64));

        // Minimum floor = 2 guarantees halfBudget() == 1, aligning to at least batchRows.
        budget.setBase(1L);
        Assert.assertEquals(2L, budget.effective());
        Assert.assertEquals(1L, budget.halfBudget());
        Assert.assertEquals(64, budget.alignedHalfRows(1L, 64));

        // Long overflow protection with Long.MAX_VALUE effective budget.
        budget.setBase(Long.MAX_VALUE);
        final long expectedMaxLongAligned = (Long.MAX_VALUE / 64L) * 64L;
        Assert.assertEquals(expectedMaxLongAligned, budget.alignedRowsLong(1L, 64));
        Assert.assertEquals(expectedMaxLongAligned, budget.alignedRowsLong(0L, 64));

        // Unbounded (effective == 0) budget aligns cleanly to batchRows.
        final WindowBudget unbounded = new WindowBudget(2L);
        Assert.assertEquals(64, unbounded.alignedRows(8L, 64));
        Assert.assertEquals(64, unbounded.alignedHalfRows(8L, 64));
        Assert.assertEquals(64L, unbounded.alignedRowsLong(8L, 64));
    }

    @Test
    public void testForceLimitWithMaxLimitAndZeroBase() {
        final WindowBudget budget = new WindowBudget(4_096L, 2L);
        Assert.assertEquals(0L, budget.effective());
        Assert.assertEquals(0L, budget.forceLimit(0L));
        Assert.assertEquals(2L, budget.effective());
        // With baseLimit == 0 and maxLimit > 0, forceLimit caps recovery at maxLimit.
        Assert.assertEquals(4_096L, budget.forceLimit(16_384L));
        Assert.assertEquals(4_096L, budget.effective());
        Assert.assertEquals(1_024L, budget.forceLimit(1_024L));
        Assert.assertEquals(1_024L, budget.effective());
    }

    @Test
    public void testMaxLimitSmallerThanMinFloorAndBaseOneCap() {
        final WindowBudget tinyMax = new WindowBudget(1L, 2L);
        Assert.assertEquals(1L, tinyMax.setBase(0L));
        Assert.assertEquals(2L, tinyMax.effective());
        Assert.assertEquals(1L, tinyMax.halfBudget());
        Assert.assertEquals(1L, tinyMax.setBase(100L));
        Assert.assertEquals(2L, tinyMax.effective());
        Assert.assertEquals(1L, tinyMax.limit(100L));
        Assert.assertEquals(2L, tinyMax.effective());
        Assert.assertEquals(1L, tinyMax.forceLimit(100L));
        Assert.assertEquals(2L, tinyMax.effective());

        // limit(large) caps raw return at baseLimit == 1 while keeping effective == minFloor == 2.
        final WindowBudget baseOne = new WindowBudget(2L);
        Assert.assertEquals(1L, baseOne.setBase(1L));
        Assert.assertEquals(2L, baseOne.effective());
        Assert.assertEquals(1L, baseOne.limit(1_000_000L));
        Assert.assertEquals(2L, baseOne.effective());
    }

    @Test
    public void testForceLimitEmergencyShrinkAndRecovery() {
        // Emergency shrink works even when starting unbounded (IoDeltaMorselSource M6-R2-H1).
        final WindowBudget deltaBudget = new WindowBudget(2L);
        Assert.assertEquals(0L, deltaBudget.effective());
        Assert.assertEquals(0L, deltaBudget.forceLimit(0L));
        Assert.assertEquals(2L, deltaBudget.effective());
        Assert.assertEquals(1L, deltaBudget.halfBudget());

        // With active baseLimit, forceLimit shrinks to minFloor and caps recovery at baseLimit.
        Assert.assertEquals(262_144L, deltaBudget.setBase(262_144L));
        Assert.assertEquals(262_144L, deltaBudget.effective());
        Assert.assertEquals(0L, deltaBudget.forceLimit(0L));
        Assert.assertEquals(2L, deltaBudget.effective());
        Assert.assertEquals(0L, deltaBudget.forceLimit(-100L));
        Assert.assertEquals(2L, deltaBudget.effective());
        Assert.assertEquals(65_536L, deltaBudget.forceLimit(65_536L));
        Assert.assertEquals(65_536L, deltaBudget.effective());
        Assert.assertEquals(262_144L, deltaBudget.forceLimit(1_048_576L));
        Assert.assertEquals(262_144L, deltaBudget.effective());

        // Updating baseLimit raises the recovery ceiling.
        Assert.assertEquals(524_288L, deltaBudget.setBase(524_288L));
        Assert.assertEquals(0L, deltaBudget.forceLimit(0L));
        Assert.assertEquals(2L, deltaBudget.effective());
        Assert.assertEquals(524_288L, deltaBudget.forceLimit(2_097_152L));
        Assert.assertEquals(524_288L, deltaBudget.effective());

        // minFloor = 1 clamps emergency shrink to 1.
        final WindowBudget decodeBudget = new WindowBudget(1L);
        Assert.assertEquals(0L, decodeBudget.forceLimit(0L));
        Assert.assertEquals(1L, decodeBudget.effective());
    }

    @Test
    public void testMaxLimitCappingConfigureAndReset() {
        final WindowBudget budget = new WindowBudget(4_096L, 2L);
        Assert.assertEquals(0L, budget.effective());
        Assert.assertFalse(budget.isLimited());

        // Zero baseLimit falls back to maxLimit when maxLimit > 0.
        Assert.assertEquals(4_096L, budget.setBase(0L));
        Assert.assertEquals(4_096L, budget.effective());
        Assert.assertEquals(2_048L, budget.halfBudget());

        // Base larger than maxLimit clamps to maxLimit.
        Assert.assertEquals(4_096L, budget.setBase(16_384L));
        Assert.assertEquals(4_096L, budget.effective());

        // Smaller base becomes the active recovery cap for dynamic limit().
        Assert.assertEquals(1_024L, budget.setBase(1_024L));
        Assert.assertEquals(1_024L, budget.effective());
        Assert.assertEquals(512L, budget.limit(512L));
        Assert.assertEquals(512L, budget.effective());
        Assert.assertEquals(1_024L, budget.limit(4_096L));
        Assert.assertEquals(1_024L, budget.effective());

        // reset() clears effective/base to unbounded without changing maxLimit.
        budget.reset();
        Assert.assertEquals(0L, budget.effective());
        Assert.assertFalse(budget.isLimited());
        Assert.assertEquals(-1L, budget.limit(256L));
        Assert.assertEquals(0L, budget.effective());
        Assert.assertEquals(4_096L, budget.setBase(0L));
        Assert.assertEquals(4_096L, budget.effective());

        // configure(0, 0) clears maxLimit and returns to unbounded.
        Assert.assertEquals(0L, budget.configure(0L, 0L));
        Assert.assertEquals(0L, budget.effective());
        Assert.assertFalse(budget.isLimited());
    }

    @Test
    public void testPositiveBudgetFloorClampingForMinFloor1And2() {
        final WindowBudget floor1 = new WindowBudget(1L);
        Assert.assertEquals(1L, floor1.setBase(1L));
        Assert.assertEquals(1L, floor1.effective());
        Assert.assertTrue(floor1.isLimited());
        Assert.assertEquals(0L, floor1.limit(0L));
        Assert.assertEquals(1L, floor1.effective());
        Assert.assertEquals(0L, floor1.limit(-50L));
        Assert.assertEquals(1L, floor1.effective());

        // minFloor = 2 (IoMorselSource M4-H3): setBase(1) and limit(0)/limit(1) clamp effective to 2.
        final WindowBudget floor2 = new WindowBudget(2L);
        Assert.assertEquals(1L, floor2.setBase(1L));
        Assert.assertEquals(2L, floor2.effective());
        Assert.assertEquals(1L, floor2.halfBudget());
        Assert.assertEquals(0L, floor2.limit(0L));
        Assert.assertEquals(2L, floor2.effective());
        Assert.assertEquals(1L, floor2.halfBudget());
        Assert.assertEquals(1L, floor2.limit(1L));
        Assert.assertEquals(2L, floor2.effective());
        Assert.assertEquals(1L, floor2.halfBudget());

        // Large base then shrink to 0/1 preserves raw return value while clamping effective >= 2.
        Assert.assertEquals(8_192L, floor2.setBase(8_192L));
        Assert.assertEquals(0L, floor2.limit(0L));
        Assert.assertEquals(2L, floor2.effective());
        Assert.assertEquals(1L, floor2.limit(1L));
        Assert.assertEquals(2L, floor2.effective());
        Assert.assertEquals(4_096L, floor2.limit(4_096L));
        Assert.assertEquals(4_096L, floor2.effective());
    }

    @Test
    public void testUnboundedBudgetRemainsUnboundedOnDynamicLimit() {
        for (long floor : new long[]{1L, 2L}) {
            final WindowBudget budget = new WindowBudget(floor);
            Assert.assertEquals(0L, budget.effective());
            Assert.assertEquals(0L, budget.halfBudget());
            Assert.assertFalse(budget.isLimited());

            // R2-H1 invariant: limit() never enables windowing when unbounded.
            Assert.assertEquals(-1L, budget.limit(0L));
            Assert.assertEquals(0L, budget.effective());
            Assert.assertEquals(-1L, budget.limit(1L));
            Assert.assertEquals(0L, budget.effective());
            Assert.assertEquals(-1L, budget.limit(1_048_576L));
            Assert.assertEquals(0L, budget.effective());

            // Negative or zero setBase keeps budget unbounded when maxLimit == 0.
            Assert.assertEquals(0L, budget.setBase(0L));
            Assert.assertEquals(0L, budget.effective());
            Assert.assertEquals(0L, budget.setBase(-4_096L));
            Assert.assertEquals(0L, budget.effective());
            Assert.assertFalse(budget.isLimited());
        }
    }
}
