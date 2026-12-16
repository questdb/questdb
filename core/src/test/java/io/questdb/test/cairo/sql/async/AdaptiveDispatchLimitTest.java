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

package io.questdb.test.cairo.sql.async;

import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.async.AdaptiveDispatchLimit;
import org.junit.Assert;
import org.junit.Test;

// The expected limits follow from the rules in the javadoc of AdaptiveDispatchLimit: the larger of
// the initial limit, the collected frames rounded down to a power of two and, under a known row
// count, min(ceil(neededRows * collectedFrames / max(foundRows, 1)), initialLimit + collectedFrames);
// under an unknown row count, initialLimit + collectedFrames once the frames of the initial limit
// held no row.
public class AdaptiveDispatchLimitTest {
    private static final int INITIAL_LIMIT = 4;

    @Test
    public void testAnnouncedEveryRowIsUnbounded() {
        // LIMIT 5, 9223372036854775807 reads every row past the fifth
        final AdaptiveDispatchLimit limit = limitedRead();
        limit.onSkip(0, 5, Long.MAX_VALUE - 5);
        Assert.assertEquals(Integer.MAX_VALUE, limit.get());

        // a bound past the last representable row saturates to every row
        final AdaptiveDispatchLimit saturated = limitedRead();
        saturated.onSkip(0, 5, Long.MAX_VALUE - 1);
        Assert.assertEquals(Integer.MAX_VALUE, saturated.get());
    }

    @Test
    public void testCursorLimitAndAnnouncedRowsTakeTheSmaller() {
        // LIMIT 10 on the cursor, the reader announces 100 rows: 10 rows count
        final AdaptiveDispatchLimit cursorSmaller = new AdaptiveDispatchLimit(INITIAL_LIMIT);
        cursorSmaller.of(10);
        cursorSmaller.onSkip(0, 0, 100);
        collect(cursorSmaller, 4, 1);
        // 6 rows needed at 1 row per frame
        Assert.assertEquals(6, cursorSmaller.get());

        // LIMIT 100 on the cursor, the reader announces 10 rows: 10 rows count
        final AdaptiveDispatchLimit announcedSmaller = new AdaptiveDispatchLimit(INITIAL_LIMIT);
        announcedSmaller.of(100);
        announcedSmaller.onSkip(0, 0, 10);
        collect(announcedSmaller, 4, 1);
        Assert.assertEquals(6, announcedSmaller.get());

        // a reader that announces every row leaves the LIMIT of the cursor in charge
        final AdaptiveDispatchLimit everyRow = new AdaptiveDispatchLimit(INITIAL_LIMIT);
        everyRow.of(10);
        everyRow.onSkip(0, 0, Long.MAX_VALUE);
        everyRow.onSkip(0, 1, Long.MAX_VALUE - 1);
        Assert.assertEquals(INITIAL_LIMIT, everyRow.get());
        collect(everyRow, 4, 1);
        Assert.assertEquals(6, everyRow.get());
    }

    @Test
    public void testInitialLimitBelowOneStays() {
        // a dispatch limit below one makes the owner thread reduce every frame, at any yield
        for (int initialLimit = -1; initialLimit < 1; initialLimit++) {
            final AdaptiveDispatchLimit limit = new AdaptiveDispatchLimit(initialLimit);
            limit.of(1_000);
            Assert.assertEquals(initialLimit, limit.get());
            collect(limit, 64, 0);
            Assert.assertEquals(initialLimit, limit.get());
        }
    }

    @Test
    public void testIsLimitedRead() {
        final AdaptiveDispatchLimit limit = new AdaptiveDispatchLimit(INITIAL_LIMIT);
        Assert.assertFalse(limit.isLimitedRead());
        // a read without a LIMIT of its own is limited once its parent announces it
        limit.of(Long.MAX_VALUE);
        Assert.assertFalse(limit.isLimitedRead());
        limit.expectLimitedRead();
        Assert.assertTrue(limit.isLimitedRead());
        // toTop() keeps the read limited, and opening it again drops the parent's announcement
        limit.toTop();
        Assert.assertTrue(limit.isLimitedRead());
        limit.of(Long.MAX_VALUE);
        Assert.assertFalse(limit.isLimitedRead());
        // a LIMIT of its own makes the read limited
        limit.of(10);
        Assert.assertTrue(limit.isLimitedRead());
    }

    @Test
    public void testKnownRowCountSizesToTheFramesStillNeeded() {
        final AdaptiveDispatchLimit limit = new AdaptiveDispatchLimit(INITIAL_LIMIT);
        // LIMIT 10 on the cursor
        limit.of(10);
        Assert.assertEquals(INITIAL_LIMIT, limit.get());
        // 4 frames, 1 row each: 6 rows needed take 6 frames
        collect(limit, 4, 1);
        Assert.assertEquals(6, limit.get());
        // 6 frames, 6 rows: 4 rows take 4 frames
        collect(limit, 2, 1);
        Assert.assertEquals(4, limit.get());
        // 9 frames, 9 rows: 1 row takes 1 frame, the 9 collected frames keep the limit at 8
        collect(limit, 3, 1);
        Assert.assertEquals(8, limit.get());
        // 10 rows found: the reader needs no more, yet asks; 1 row at 10 rows per 10 frames, 8 frames stay
        collect(limit, 1, 1);
        Assert.assertEquals(8, limit.get());
    }

    @Test
    public void testNeededFramesRoundUp() {
        final AdaptiveDispatchLimit limit = new AdaptiveDispatchLimit(1);
        limit.of(600);
        // 6 frames, 300 rows: 300 rows needed at 50 rows per frame take exactly 6 frames (< ramp cap 7)
        collect(limit, 6, 50);
        Assert.assertEquals(6, limit.get());
        // 7 frames, 301 rows: 299 * 7 / 301 = 6.95 frames, rounded up to 7 (< ramp cap 8)
        limit.onFrameCollected(1);
        Assert.assertEquals(7, limit.get());

        // when the yield estimate exceeds initialLimit + collectedFrames, the ramp cap bounds it
        final AdaptiveDispatchLimit capped = new AdaptiveDispatchLimit(1);
        capped.of(1_000);
        collect(capped, 3, 100);
        // 700 rows needed at 100 rows per frame take 7 frames, capped at 1 + 3 = 4
        Assert.assertEquals(4, capped.get());
        capped.onFrameCollected(1);
        // 699 * 4 / 301 = 9.29 -> 10 frames, capped at 1 + 4 = 5
        Assert.assertEquals(5, capped.get());
    }

    @Test
    public void testNoRowFoundCountsAsOne() {
        final AdaptiveDispatchLimit limit = new AdaptiveDispatchLimit(INITIAL_LIMIT);
        limit.of(10);
        // 4 empty frames: 10 rows at 1 row per 4 frames project 40 frames, capped at 4 + 4 = 8
        collect(limit, 4, 0);
        Assert.assertEquals(8, limit.get());
        // one row in 5 frames: 9 rows project 45 frames, capped at 4 + 5 = 9
        limit.onFrameCollected(1);
        Assert.assertEquals(9, limit.get());

        // below the ramp cap, zero rows still count as one when projecting needed frames
        final AdaptiveDispatchLimit small = new AdaptiveDispatchLimit(INITIAL_LIMIT);
        small.of(2);
        // 3 empty frames: 2 rows at 1 row per 3 frames take 6 frames (< ramp cap 4 + 3 = 7)
        collect(small, 3, 0);
        Assert.assertEquals(6, small.get());
        // 1 row in 4 frames: 1 row needed takes 4 frames
        small.onFrameCollected(1);
        Assert.assertEquals(4, small.get());
    }

    @Test
    public void testOfOpensAnUnlimitedRead() {
        final AdaptiveDispatchLimit limit = limitedRead();
        limit.onSkip(0, 0, 10);
        collect(limit, 8, 0);
        // a read without a LIMIT and without a parent's call dispatches every frame
        limit.of(Long.MAX_VALUE);
        Assert.assertEquals(Integer.MAX_VALUE, limit.get());
        limit.onSkip(0, 0, 10);
        Assert.assertEquals(Integer.MAX_VALUE, limit.get());
        collect(limit, 4, 1);
        Assert.assertEquals(Integer.MAX_VALUE, limit.get());
    }

    @Test
    public void testOverflowSaturates() {
        // LIMIT 9223372036854775806: rows needed times frames collected overflows a long,
        // saturates to Long.MAX_VALUE, and is bounded by initialLimit + collectedFrames
        final AdaptiveDispatchLimit limit = new AdaptiveDispatchLimit(INITIAL_LIMIT);
        limit.of(Long.MAX_VALUE - 1);
        collect(limit, 3, 0);
        Assert.assertEquals(INITIAL_LIMIT + 3, limit.get());

        // one frame: (2^63 - 2) * 1 / 1 fits a long, exceeds int, and is bounded by initialLimit + 1
        final AdaptiveDispatchLimit oneFrame = new AdaptiveDispatchLimit(INITIAL_LIMIT);
        oneFrame.of(Long.MAX_VALUE - 1);
        oneFrame.onFrameCollected(0);
        Assert.assertEquals(INITIAL_LIMIT + 1, oneFrame.get());

        // rampCap = (long) initialLimit + collectedFrameCount must not overflow int
        final AdaptiveDispatchLimit maxInitial = new AdaptiveDispatchLimit(Integer.MAX_VALUE, Integer.MAX_VALUE);
        maxInitial.of(Long.MAX_VALUE - 1);
        collect(maxInitial, 10, 0);
        Assert.assertEquals(Integer.MAX_VALUE, maxInitial.get());

        // skipped and consumed rows that sum past a long saturate the announced rows
        final AdaptiveDispatchLimit skip = limitedRead();
        skip.onFrameCollected(Long.MAX_VALUE / 2);
        skip.onSkip(0, Long.MAX_VALUE / 2 + 2, 0);
        Assert.assertEquals(Integer.MAX_VALUE, skip.get());
    }

    @Test
    public void testRampCapBoundsSparseLeadingFrames() {
        // 12-worker default configuration: a single empty frame on LIMIT 100 grows by +1 (to 13),
        // not straight to 100 / QCAP, while zero-match scans still ramp to full QCAP (64) by frame 52.
        final AdaptiveDispatchLimit limit100 = new AdaptiveDispatchLimit(12, 12);
        limit100.of(100);
        Assert.assertEquals(12, limit100.get());
        limit100.onFrameCollected(0);
        Assert.assertEquals(13, limit100.get());
        collect(limit100, 4, 0); // 5 empty frames
        Assert.assertEquals(17, limit100.get());
        collect(limit100, 10, 0); // 15 empty frames
        Assert.assertEquals(27, limit100.get());
        collect(limit100, 37, 0); // 52 empty frames -> reaches QCAP=64
        Assert.assertEquals(64, limit100.get());

        // LIMIT 10 with empty leading frames: stays below rampCap on frame 1 (10 < 13 -> 12),
        // then tracks initialLimit + collectedFrameCount instead of jumping to 70/150.
        final AdaptiveDispatchLimit limit10 = new AdaptiveDispatchLimit(12, 12);
        limit10.of(10);
        limit10.onFrameCollected(0);
        Assert.assertEquals(12, limit10.get());
        limit10.onFrameCollected(0); // 2 empty frames: min(20, 14) = 14
        Assert.assertEquals(14, limit10.get());
        collect(limit10, 5, 0); // 7 empty frames: min(70, 19) = 19
        Assert.assertEquals(19, limit10.get());
        collect(limit10, 8, 0); // 15 empty frames: min(150, 27) = 27
        Assert.assertEquals(27, limit10.get());

        // Sparse leading frames (1 match/frame) on LIMIT 100 also stay bounded by initialLimit + c
        final AdaptiveDispatchLimit sparse1 = new AdaptiveDispatchLimit(12, 12);
        sparse1.of(100);
        sparse1.onFrameCollected(1);
        Assert.assertEquals(13, sparse1.get());
        collect(sparse1, 14, 1);
        Assert.assertEquals(27, sparse1.get());

        // Unknown-row-count (e.g. JOIN ... LIMIT 10) ramps smoothly at initialLimit empty frames
        // instead of jumping directly to Integer.MAX_VALUE
        final AdaptiveDispatchLimit unknown = new AdaptiveDispatchLimit(12, 12);
        unknown.of(Long.MAX_VALUE);
        unknown.expectLimitedRead();
        collect(unknown, 11, 0);
        Assert.assertEquals(12, unknown.get());
        unknown.onFrameCollected(0); // 12 empty frames: 12 + 12 = 24
        Assert.assertEquals(24, unknown.get());
        collect(unknown, 3, 0); // 15 empty frames: 12 + 15 = 27
        Assert.assertEquals(27, unknown.get());
        collect(unknown, 37, 0); // 52 empty frames -> reaches QCAP=64
        Assert.assertEquals(64, unknown.get());

        // Lower operator initialLimit shifts the entire ramp curve down
        final AdaptiveDispatchLimit lowInit = new AdaptiveDispatchLimit(1, 12);
        lowInit.of(100);
        Assert.assertEquals(1, lowInit.get());
        lowInit.onFrameCollected(0);
        Assert.assertEquals(2, lowInit.get());
        collect(lowInit, 14, 0);
        Assert.assertEquals(16, lowInit.get());
    }

    @Test
    public void testRowWeightedEffectiveFrameCountBoundsRampedFrames() {
        // Tiny ramped leading frames ahead of full-size upcoming frames must not inflate rampCap,
        // highestOneBit, known-row-count projections, or unknown-row-count zero-match ramping.
        final int init = 16;
        final long fullFrameRows = 250_000;

        final AdaptiveDispatchLimit known = new AdaptiveDispatchLimit(init, init);
        Assert.assertEquals(init, known.getInitialLimit());
        known.of(10);

        final AdaptiveDispatchLimit unknown = new AdaptiveDispatchLimit(init, init);
        unknown.of(Long.MAX_VALUE);
        unknown.expectLimitedRead();

        // 50 empty tiny frames of 1_000 rows each -> 50_000 scanned rows < 250_000 upcoming rows,
        // so effectiveFrameCount = 0 and both known and unknown stay at initialLimit = 16
        // (whereas raw collectedFrameCount = 50 would inflate rampCap to 66).
        for (int i = 0; i < 50; i++) {
            known.onFrameCollected(0, 1_000);
            unknown.onFrameCollected(0, 1_000);
        }
        Assert.assertEquals(init, known.get(200, fullFrameRows));
        Assert.assertEquals(init, unknown.get(200, fullFrameRows));
        // Without upcoming row count (0 or negative), callers fall back to raw collectedFrameCount.
        Assert.assertEquals(init + 50, known.get(200, 0));
        Assert.assertEquals(init + 50, known.get(200, -1));
        Assert.assertEquals(init + 50, unknown.get(200, 0));

        // 10 more empty frames of 100_000 rows each -> 1_050_000 scanned rows, effectiveFrameCount = 4.
        // Known: needed 10 * 4 / 1 = 40, capped by rampCap = 16 + 4 = 20.
        // Unknown: effectiveFrameCount (4) < initialLimit (16), so zero-match ramp does not trigger.
        for (int i = 0; i < 10; i++) {
            known.onFrameCollected(0, 100_000);
            unknown.onFrameCollected(0, 100_000);
        }
        Assert.assertEquals(init + 4, known.get(200, fullFrameRows));
        Assert.assertEquals(init, unknown.get(200, fullFrameRows));

        // 12 more empty full-size frames -> 4_050_000 scanned rows, effectiveFrameCount = 16 == initialLimit.
        // Unknown now crosses effectiveFrameCount >= initialLimit and ramps cleanly to 16 + 16 = 32.
        for (int i = 0; i < 12; i++) {
            known.onFrameCollected(0, fullFrameRows);
            unknown.onFrameCollected(0, fullFrameRows);
        }
        Assert.assertEquals(init + 16, known.get(200, fullFrameRows));
        Assert.assertEquals(init + 16, unknown.get(200, fullFrameRows));

        // toTop() resets collectedScannedRowCount alongside collectedFrameCount.
        known.toTop();
        unknown.toTop();
        Assert.assertEquals(init, known.get(200, fullFrameRows));
        Assert.assertEquals(init, unknown.get(200, fullFrameRows));
        // A legacy caller that does not report scanned rows (scannedRowCount = 0) falls back to raw count.
        collect(known, 5, 0);
        Assert.assertEquals(init + 5, known.get(200, fullFrameRows));

        // Uniform frames match raw collectedFrameCount identically.
        final AdaptiveDispatchLimit uniform = new AdaptiveDispatchLimit(INITIAL_LIMIT, INITIAL_LIMIT);
        uniform.of(100);
        for (int i = 1; i <= 12; i++) {
            uniform.onFrameCollected(0, 10_000);
            Assert.assertEquals(uniform.get(200), uniform.get(200, 10_000));
        }

        // Large leading frames ahead of small upcoming frames are capped by collectedFrameCount.
        final AdaptiveDispatchLimit shrinking = new AdaptiveDispatchLimit(INITIAL_LIMIT, INITIAL_LIMIT);
        shrinking.of(100);
        shrinking.onFrameCollected(0, 1_000_000);
        shrinking.onFrameCollected(0, 1_000_000);
        Assert.assertEquals(INITIAL_LIMIT + 2, shrinking.get(200, 1_000));

        // Wave-1 single-tail rule checks raw collectedFrameCount == 0 and never re-triggers after a tiny frame.
        final AdaptiveDispatchLimit tail = new AdaptiveDispatchLimit(INITIAL_LIMIT, INITIAL_LIMIT);
        tail.of(10);
        Assert.assertEquals(INITIAL_LIMIT + 1, tail.get(INITIAL_LIMIT + 1, fullFrameRows));
        tail.onFrameCollected(0, 100);
        Assert.assertEquals(INITIAL_LIMIT, tail.get(INITIAL_LIMIT + 1, fullFrameRows));

        // Scanned row accumulation saturates at Long.MAX_VALUE without overflowing negative.
        final AdaptiveDispatchLimit saturated = new AdaptiveDispatchLimit(INITIAL_LIMIT, INITIAL_LIMIT);
        saturated.of(100);
        saturated.onFrameCollected(0, Long.MAX_VALUE / 2 + 10);
        saturated.onFrameCollected(0, Long.MAX_VALUE / 2 + 10);
        Assert.assertEquals(INITIAL_LIMIT + 2, saturated.get(200, 1_000));
    }

    @Test
    public void testSingleTailTaskDispatchesInFirstWave() {
        // F = initialLimit + 1 <= workerCount + 1 absorbs the single stranded tail task on Wave 1
        final AdaptiveDispatchLimit limit = new AdaptiveDispatchLimit(INITIAL_LIMIT, INITIAL_LIMIT);
        limit.of(Long.MAX_VALUE);
        limit.expectLimitedRead();
        Assert.assertEquals(INITIAL_LIMIT, limit.get());
        Assert.assertEquals(INITIAL_LIMIT, limit.get(0));
        Assert.assertEquals(INITIAL_LIMIT, limit.get(1));
        Assert.assertEquals(INITIAL_LIMIT, limit.get(INITIAL_LIMIT));
        Assert.assertEquals(INITIAL_LIMIT + 1, limit.get(INITIAL_LIMIT + 1));
        Assert.assertEquals(INITIAL_LIMIT, limit.get(INITIAL_LIMIT + 2));

        // once frame 0 is collected, normal adaptive rules apply
        limit.onFrameCollected(1);
        Assert.assertEquals(INITIAL_LIMIT, limit.get(INITIAL_LIMIT + 1));

        // toTop() restarts Wave 1
        limit.toTop();
        Assert.assertEquals(INITIAL_LIMIT + 1, limit.get(INITIAL_LIMIT + 1));

        // cursor-owned LIMIT also absorbs a single tail task
        final AdaptiveDispatchLimit cursorLimit = new AdaptiveDispatchLimit(INITIAL_LIMIT, INITIAL_LIMIT);
        cursorLimit.of(10);
        Assert.assertEquals(INITIAL_LIMIT + 1, cursorLimit.get(INITIAL_LIMIT + 1));
        Assert.assertEquals(INITIAL_LIMIT, cursorLimit.get(INITIAL_LIMIT + 2));

        // >32-core host: default cap 32 with 64 workers absorbs 33rd task, leaves 34 capped at 32
        final AdaptiveDispatchLimit largeHost = new AdaptiveDispatchLimit(32, 64);
        largeHost.of(Long.MAX_VALUE);
        largeHost.expectLimitedRead();
        Assert.assertEquals(33, largeHost.get(33));
        Assert.assertEquals(32, largeHost.get(34));

        // initialLimit > workerCount does not expand beyond workerCount + 1
        final AdaptiveDispatchLimit overConfigured = new AdaptiveDispatchLimit(INITIAL_LIMIT, INITIAL_LIMIT - 1);
        overConfigured.of(Long.MAX_VALUE);
        overConfigured.expectLimitedRead();
        Assert.assertEquals(INITIAL_LIMIT, overConfigured.get(INITIAL_LIMIT + 1));

        // initialLimit == 1 stays strictly non-speculative (never prefetches task 1)
        final AdaptiveDispatchLimit nonSpeculative = new AdaptiveDispatchLimit(1, 4);
        nonSpeculative.of(Long.MAX_VALUE);
        nonSpeculative.expectLimitedRead();
        Assert.assertEquals(1, nonSpeculative.get(2));

        // initialLimit < 1 stays owner-local
        for (int initial = -1; initial < 1; initial++) {
            final AdaptiveDispatchLimit localOnly = new AdaptiveDispatchLimit(initial, 4);
            localOnly.of(10);
            Assert.assertEquals(initial, localOnly.get(1));
        }

        // overflow safety near Integer.MAX_VALUE
        final AdaptiveDispatchLimit maxInitial = new AdaptiveDispatchLimit(Integer.MAX_VALUE, Integer.MAX_VALUE);
        maxInitial.of(10);
        Assert.assertEquals(Integer.MAX_VALUE, maxInitial.get(Integer.MAX_VALUE));
        Assert.assertEquals(Integer.MAX_VALUE, maxInitial.get(Integer.MIN_VALUE));
        Assert.assertEquals(Integer.MAX_VALUE, maxInitial.get());

        final AdaptiveDispatchLimit nearMax = new AdaptiveDispatchLimit(Integer.MAX_VALUE - 1, Integer.MAX_VALUE);
        nearMax.of(10);
        Assert.assertEquals(Integer.MAX_VALUE - 1, nearMax.get());
        Assert.assertEquals(Integer.MAX_VALUE, nearMax.get(Integer.MAX_VALUE));
    }

    @Test
    public void testSingleTailTaskDispatchesAfterLocalPrefix() {
        // After a 1-frame local prefix (e.g., 1_000-row Parquet prefix), remainingTasks = taskCount - 1 = 5
        // equals initialLimit + 1 (4 + 1 <= workerCount + 1), so Wave 1 absorbs the 5th task instead of
        // stranding it behind task 1 completion.
        final AdaptiveDispatchLimit limit = new AdaptiveDispatchLimit(INITIAL_LIMIT, INITIAL_LIMIT);
        limit.of(Long.MAX_VALUE);
        limit.expectLimitedRead();
        limit.onFrameCollected(0, 1_000, true);
        Assert.assertEquals(INITIAL_LIMIT, limit.get(1 + INITIAL_LIMIT, 100_000));
        Assert.assertEquals(INITIAL_LIMIT + 1, limit.get(1 + INITIAL_LIMIT + 1, 100_000));
        Assert.assertEquals(INITIAL_LIMIT, limit.get(1 + INITIAL_LIMIT + 2, 100_000));
        // Boundary: taskCount <= localCollectedFrameCount stays at initialLimit without underflow.
        Assert.assertEquals(INITIAL_LIMIT, limit.get(0, 100_000));
        Assert.assertEquals(INITIAL_LIMIT, limit.get(1, 100_000));

        // Multiple local frames (e.g., two small leading partitions) still absorb remaining == initialLimit + 1.
        limit.onFrameCollected(0, 500, true);
        Assert.assertEquals(INITIAL_LIMIT + 1, limit.get(2 + INITIAL_LIMIT + 1, 100_000));
        Assert.assertEquals(INITIAL_LIMIT, limit.get(2 + INITIAL_LIMIT + 2, 100_000));

        // Collecting the first parallel frame disables Wave-1 single-tail absorption.
        limit.onFrameCollected(0, 100_000, false);
        Assert.assertEquals(INITIAL_LIMIT, limit.get(2 + INITIAL_LIMIT + 1, 100_000));

        // toTop() resets localCollectedFrameCount alongside collectedFrameCount.
        limit.toTop();
        Assert.assertEquals(INITIAL_LIMIT + 1, limit.get(INITIAL_LIMIT + 1, 100_000));
        Assert.assertEquals(INITIAL_LIMIT, limit.get(1 + INITIAL_LIMIT + 1, 100_000));

        // initialLimit == 1 stays strictly non-speculative even after a local prefix.
        final AdaptiveDispatchLimit nonSpeculative = new AdaptiveDispatchLimit(1, 4);
        nonSpeculative.of(Long.MAX_VALUE);
        nonSpeculative.expectLimitedRead();
        nonSpeculative.onFrameCollected(0, 1_000, true);
        Assert.assertEquals(1, nonSpeculative.get(3, 100_000));

        // initialLimit > workerCount never expands beyond workerCount + 1 after a local prefix.
        final AdaptiveDispatchLimit overConfigured = new AdaptiveDispatchLimit(INITIAL_LIMIT, INITIAL_LIMIT - 1);
        overConfigured.of(Long.MAX_VALUE);
        overConfigured.expectLimitedRead();
        overConfigured.onFrameCollected(0, 1_000, true);
        Assert.assertEquals(INITIAL_LIMIT, overConfigured.get(1 + INITIAL_LIMIT + 1, 100_000));
    }

    @Test
    public void testSkipCountsTheRowsTheReaderConsumed() {
        final AdaptiveDispatchLimit limit = limitedRead();
        // one frame of 100 rows, of which the reader read 30
        limit.onFrameCollected(100);
        limit.onSkip(70, 5, 10);
        // 30 + 5 + 10 = 45 rows, fewer than the frame holds: the collected frame keeps the initial limit
        Assert.assertEquals(INITIAL_LIMIT, limit.get());
        // 1 more row needed at 100 rows per frame takes 1 frame
        collect(limit, 7, 0);
        // 8 frames, 100 rows: max(1 * 8 / 100 rounded up, 8) = 8
        Assert.assertEquals(8, limit.get());

        // pending rows above the collected ones count as no row consumed
        final AdaptiveDispatchLimit pending = limitedRead();
        pending.onSkip(5, 0, 12);
        collect(pending, 4, 2);
        // 12 rows announced, 8 found in 4 frames: 4 rows take 2 frames
        Assert.assertEquals(INITIAL_LIMIT, pending.get());
        collect(pending, 4, 0);
        // 8 frames, 8 rows: 4 rows take 4 frames, 8 frames collected
        Assert.assertEquals(8, pending.get());
    }

    @Test
    public void testSkipSizesTheRead() {
        // LIMIT 50, 60 announces 60 rows
        final AdaptiveDispatchLimit limit = limitedRead();
        limit.onSkip(0, 50, 10);
        Assert.assertEquals(INITIAL_LIMIT, limit.get());
        collect(limit, 4, 1);
        // 56 rows at 1 row per frame project 56 frames, capped at 4 + 4 = 8
        Assert.assertEquals(8, limit.get());
        // the latest bound replaces the earlier one: 4 consumed + 2 skipped + 2 = 8 rows
        limit.onSkip(0, 2, 2);
        Assert.assertEquals(INITIAL_LIMIT, limit.get());
        // a bound the reader does not know leaves the last one in charge
        limit.onSkip(0, 0, RecordCursor.UNBOUNDED_ROW_COUNT);
        Assert.assertEquals(INITIAL_LIMIT, limit.get());
        collect(limit, 3, 0);
        // 7 frames, 4 rows: 4 rows take 7 frames (< ramp cap 4 + 7 = 11)
        Assert.assertEquals(7, limit.get());
    }

    @Test
    public void testToTopAfterFullScanLiftsTheLimit() {
        final AdaptiveDispatchLimit limit = limitedRead();
        collect(limit, 6, 1);
        Assert.assertEquals(INITIAL_LIMIT, limit.get());

        // a partial-scan rewind keeps the read limited
        limit.toTop(false);
        Assert.assertTrue(limit.isLimitedRead());
        Assert.assertEquals(INITIAL_LIMIT, limit.get());

        // a rewind after exhausting every frame lifts the cap for subsequent passes
        collect(limit, 6, 1);
        limit.toTop(true);
        Assert.assertFalse(limit.isLimitedRead());
        Assert.assertEquals(Integer.MAX_VALUE, limit.get());
        // a later partial rewind stays unlimited until the next execution opens with of()
        limit.toTop(false);
        Assert.assertFalse(limit.isLimitedRead());
        Assert.assertEquals(Integer.MAX_VALUE, limit.get());

        // reopening with of() restores the limit for a cursor-owned LIMIT too
        final AdaptiveDispatchLimit cursorLimit = new AdaptiveDispatchLimit(INITIAL_LIMIT);
        cursorLimit.of(10);
        collect(cursorLimit, 4, 1);
        cursorLimit.toTop(true);
        Assert.assertFalse(cursorLimit.isLimitedRead());
        Assert.assertEquals(Integer.MAX_VALUE, cursorLimit.get());
        cursorLimit.of(10);
        Assert.assertTrue(cursorLimit.isLimitedRead());
        Assert.assertEquals(INITIAL_LIMIT, cursorLimit.get());
    }

    @Test
    public void testToTopRestartsALimitedRead() {
        final AdaptiveDispatchLimit limit = limitedRead();
        limit.onSkip(0, 0, 100);
        collect(limit, 4, 1);
        // 96 rows at 1 row per frame project 96 frames, capped at 4 + 4 = 8
        Assert.assertEquals(8, limit.get());
        limit.toTop();
        // still limited, with no frame collected and no bound announced yet
        Assert.assertEquals(INITIAL_LIMIT, limit.get());
        collect(limit, 4, 1);
        Assert.assertEquals(INITIAL_LIMIT, limit.get());

        // toTop() keeps the LIMIT of the cursor
        final AdaptiveDispatchLimit cursorLimit = new AdaptiveDispatchLimit(INITIAL_LIMIT);
        cursorLimit.of(10);
        collect(cursorLimit, 4, 1);
        cursorLimit.toTop();
        Assert.assertEquals(INITIAL_LIMIT, cursorLimit.get());
        collect(cursorLimit, 4, 1);
        Assert.assertEquals(6, cursorLimit.get());
    }

    @Test
    public void testUnknownRowCountDoublesWithTheCollectedFrames() {
        final AdaptiveDispatchLimit limit = limitedRead();
        // the collected frames rounded down to a power of two, at least the initial limit
        final int[] expected = {
                4, 4, 4, 4, 4, 4, 4, 4, // 0..7 frames
                8, 8, 8, 8, 8, 8, 8, 8, // 8..15 frames
                16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, // 16..31 frames
                32
        };
        for (int frames = 0; frames < expected.length; frames++) {
            Assert.assertEquals("frames: " + frames, expected[frames], limit.get());
            // the yield of the frames does not count without a known row count
            limit.onFrameCollected(frames % 3 == 0 ? 0 : 1_000);
        }
    }

    @Test
    public void testUnknownRowCountWithoutRowsRampsTheLimit() {
        final AdaptiveDispatchLimit limit = limitedRead();
        // fewer empty frames than the initial limit keep the limit
        collect(limit, 3, 0);
        Assert.assertEquals(INITIAL_LIMIT, limit.get());
        // the frames of the initial limit held no row: ramp smoothly via initialLimit + collectedFrames
        limit.onFrameCollected(0);
        Assert.assertEquals(INITIAL_LIMIT + 4, limit.get());
        collect(limit, 20, 0);
        Assert.assertEquals(INITIAL_LIMIT + 24, limit.get());
        // a row found later returns to doubling: 25 frames rounded down to 16
        limit.onFrameCollected(1);
        Assert.assertEquals(16, limit.get());
        // toTop() restarts the read
        limit.toTop();
        Assert.assertEquals(INITIAL_LIMIT, limit.get());

        // a row in the frames of the initial limit keeps doubling
        final AdaptiveDispatchLimit row = limitedRead();
        collect(row, 3, 0);
        row.onFrameCollected(1);
        Assert.assertEquals(INITIAL_LIMIT, row.get());
        collect(row, 4, 0);
        Assert.assertEquals(8, row.get());

        // a known row count projects the yield instead, bounded by initialLimit + collectedFrames
        final AdaptiveDispatchLimit known = new AdaptiveDispatchLimit(INITIAL_LIMIT);
        known.of(10);
        collect(known, 4, 0);
        Assert.assertEquals(8, known.get());
    }

    @Test
    public void testUnlimitedReadIsUnbounded() {
        final AdaptiveDispatchLimit limit = new AdaptiveDispatchLimit(INITIAL_LIMIT);
        Assert.assertEquals(Integer.MAX_VALUE, limit.get());
        limit.of(Long.MAX_VALUE);
        Assert.assertEquals(Integer.MAX_VALUE, limit.get());
        // a skip bound alone does not make the read limited: a negative LIMIT reads to the end
        limit.onSkip(0, 0, 10);
        collect(limit, 4, 1);
        Assert.assertEquals(Integer.MAX_VALUE, limit.get());
        limit.toTop();
        Assert.assertEquals(Integer.MAX_VALUE, limit.get());
    }

    private static void collect(AdaptiveDispatchLimit limit, int frameCount, long rowsPerFrame) {
        for (int i = 0; i < frameCount; i++) {
            limit.onFrameCollected(rowsPerFrame);
        }
    }

    private static AdaptiveDispatchLimit limitedRead() {
        final AdaptiveDispatchLimit limit = new AdaptiveDispatchLimit(INITIAL_LIMIT);
        limit.of(Long.MAX_VALUE);
        limit.expectLimitedRead();
        return limit;
    }
}
