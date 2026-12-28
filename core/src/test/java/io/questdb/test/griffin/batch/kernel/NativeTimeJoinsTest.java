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
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.batch.kernel.NativeAggregates;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeSweepJoins;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.griffin.batch.kernel.NativeWindowJoins;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

import static io.questdb.griffin.batch.kernel.NativeTimeJoins.*;

/**
 * The calls of the kernels of the joins by time, each driven through its whole protocol: ASOF JOIN with a collected right
 * side and with a table in frames, HORIZON JOIN over both, WINDOW JOIN; the layout of their descriptors; and the errors of
 * misuse. The sides are rows of a LONG key, a TIMESTAMP and a LONG value, and the expected rows come from loops over all
 * pairs. SQL reaches the kernels of {@link NativeSweepJoins}, so other tests cover their protocol.
 */
public class NativeTimeJoinsTest extends AbstractCairoTest {
    private static final long ALLOCATOR = Unsafe.getNativeAllocator(MemoryTag.NATIVE_JOIN_MAP);
    private static final int BATCH_ROWS = 2_048;
    private static final int KEY = 0;
    private static final int TIME = 1;
    private static final int VALUE = 2;
    private static final int[] TYPES = {ColumnType.LONG, ColumnType.TIMESTAMP, ColumnType.LONG};

    @Test
    public void testAsofWithCollectedRows() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            try (Rows left = new Rows(rnd, 3_000, 40); Rows right = new Rows(rnd, 5_000, 40); Memory memory = new Memory()) {
                final long spec = NativeTimeJoins.createRightSpec(memory.right(), ALLOCATOR);
                final long side = NativeTimeJoins.createRight(spec, 0, ALLOCATOR, right.count, 2);
                final long driver = NativeTimeJoins.createAsof(spec, ALLOCATOR, memory.asof(false, 500));
                try {
                    collect(right, spec, 0, side, memory);
                    Assert.assertFalse(NativeTimeJoins.hasNullTime(side));
                    for (int lo = 0; lo < left.count; lo += BATCH_ROWS) {
                        final int rows = Math.min(BATCH_ROWS, left.count - lo);
                        NativeTimeJoins.joinAsof(driver, side, left.describe(lo), TYPES.length, rows, memory.batch);
                        Assert.assertEquals(rows, NativeRowBatch.rowCount(memory.batch));
                        for (int row = 0; row < rows; row++) {
                            assertRow(left, lo + row, memory, row);
                            final int match = right.latest(left, lo + row, left.get(TIME, lo + row), 500);
                            Assert.assertEquals(right.valueOf(match), memory.cell(TYPES.length, row));
                        }
                    }
                } finally {
                    NativeTimeJoins.destroyAsof(driver);
                    NativeTimeJoins.destroyRight(side);
                    NativeTimeJoins.destroyRightSpec(spec);
                }
            }
        });
    }

    @Test
    public void testAsofWithTable() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            // a frame of the table has the rows of the side that are not a multiple of 3
            try (Rows left = new Rows(rnd, 3_000, 40); Rows right = new Rows(rnd, 5_000, 40); Memory memory = new Memory()) {
                final long spec = NativeTimeJoins.createTableSpec(memory.table(true), ALLOCATOR);
                final long table = NativeTimeJoins.createTable(spec, ALLOCATOR, memory.frames(right), Memory.FRAME_COUNT, memory.longs(new long[SYMBOL_MAP_SIZE / Long.BYTES]), 1);
                final long driver = NativeTimeJoins.createTableAsof(spec, ALLOCATOR, memory.asof(true, -1));
                try {
                    int opened = 0;
                    for (int lo = 0; lo < left.count; lo += BATCH_ROWS) {
                        final int rows = Math.min(BATCH_ROWS, left.count - lo);
                        NativeTimeJoins.beginTableAsof(driver, table, left.describe(lo), TYPES.length, rows);
                        int progress;
                        while ((progress = NativeTimeJoins.nextTableAsof(driver, table, memory.batch)) != NativeRowBatch.PROGRESS_HAS_OUTPUT) {
                            if (progress == NativeRowBatch.PROGRESS_EVALUATE) {
                                NativeTimeJoins.resolveAsof(driver, memory.filter(false));
                            } else {
                                Assert.assertEquals(NativeRowBatch.PROGRESS_NEEDS_INPUT, progress);
                                final int frame = (int) NativeTimeJoins.asofFrame(driver);
                                // a test tells the filter of the second frame before the kernel reads it
                                NativeTimeJoins.openAsofFrame(driver, table, memory.openFrame(right, frame, frame == 1));
                                opened++;
                            }
                        }
                        NativeTimeJoins.closeAsofFrame(driver);
                        Assert.assertEquals(rows, NativeRowBatch.rowCount(memory.batch));
                        for (int row = 0; row < rows; row++) {
                            assertRow(left, lo + row, memory, row);
                            final int match = right.latest(left, lo + row, left.get(TIME, lo + row) - 1, Long.MAX_VALUE, 3);
                            Assert.assertEquals(right.valueOf(match), memory.cell(TYPES.length + VALUE, row));
                        }
                    }
                    Assert.assertTrue(opened >= Memory.FRAME_COUNT);
                } finally {
                    NativeTimeJoins.destroyTableAsof(driver);
                    NativeTimeJoins.destroyTable(table);
                    NativeTimeJoins.destroyTableSpec(spec);
                }
            }
        });
    }

    @Test
    public void testAsofWithTableAndPairs() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            // a frame of the table has the rows of the side that are not a multiple of 3
            try (Rows left = new Rows(rnd, 3_000, 40); Rows right = new Rows(rnd, 5_000, 40); Memory memory = new Memory()) {
                final long spec = NativeTimeJoins.createTableSpec(memory.table(true), ALLOCATOR);
                final long table = NativeTimeJoins.createTable(spec, ALLOCATOR, memory.frames(right), Memory.FRAME_COUNT, memory.longs(new long[SYMBOL_MAP_SIZE / Long.BYTES]), 1);
                final long driver = NativeTimeJoins.createTableAsof(spec, ALLOCATOR, memory.asofOfPairs(100));
                try {
                    int pairs = 0;
                    for (int lo = 0; lo < left.count; lo += BATCH_ROWS) {
                        final int rows = Math.min(BATCH_ROWS, left.count - lo);
                        NativeTimeJoins.beginTableAsof(driver, table, left.describe(lo), TYPES.length, rows);
                        int progress;
                        while ((progress = NativeTimeJoins.nextTableAsof(driver, table, memory.batch)) != NativeRowBatch.PROGRESS_HAS_OUTPUT) {
                            if (progress == NativeRowBatch.PROGRESS_EVALUATE) {
                                final boolean hasPairs = NativeTimeJoins.asofHasPairs(driver);
                                pairs += hasPairs ? NativeRowBatch.rowCount(memory.batch) : 0;
                                NativeTimeJoins.resolveAsof(driver, memory.filter(hasPairs));
                            } else {
                                Assert.assertEquals(NativeRowBatch.PROGRESS_NEEDS_INPUT, progress);
                                final int frame = (int) NativeTimeJoins.asofFrame(driver);
                                NativeTimeJoins.openAsofFrame(driver, table, memory.openFrame(right, frame, false));
                            }
                        }
                        NativeTimeJoins.closeAsofFrame(driver);
                        Assert.assertEquals(rows, NativeRowBatch.rowCount(memory.batch));
                        for (int row = 0; row < rows; row++) {
                            assertRow(left, lo + row, memory, row);
                            int match = right.count - 1;
                            while (match >= 0 && !(right.get(TIME, match) < left.get(TIME, lo + row) - 100
                                    && right.get(KEY, match) == left.get(KEY, lo + row) && isMatch(left.get(VALUE, lo + row), right.get(VALUE, match)))) {
                                match--;
                            }
                            Assert.assertEquals(right.valueOf(match), memory.cell(TYPES.length + VALUE, row));
                        }
                    }
                    // a third of the latest rows of the keys do not pass
                    Assert.assertTrue(pairs > left.count);
                } finally {
                    NativeTimeJoins.destroyTableAsof(driver);
                    NativeTimeJoins.destroyTable(table);
                    NativeTimeJoins.destroyTableSpec(spec);
                }
            }
        });
    }

    @Test
    public void testErrors() throws Exception {
        assertMemoryLeak(() -> {
            try (Rows rows = new Rows(new Rnd(), 10, 3); Memory memory = new Memory()) {
                final long spec = NativeTimeJoins.createRightSpec(memory.right(), ALLOCATOR);
                final long side = NativeTimeJoins.createRight(spec, 0, ALLOCATOR, 10, 1);
                final long driver = NativeTimeJoins.createAsof(spec, ALLOCATOR, memory.asof(false, -1));
                final long sideDriver = NativeTimeJoins.createRightDriver(spec, 0, ALLOCATOR, 0);
                final long brokenDriver = NativeTimeJoins.createRightDriver(spec, 0, ALLOCATOR, 1);
                final long error = Unsafe.calloc(NativeExpressions.CELL_ERROR_SIZE, MemoryTag.NATIVE_DEFAULT);
                try {
                    assertFails(() -> NativeTimeJoins.joinAsof(driver, side, rows.describe(0), TYPES.length, 10, memory.batch), "a result that is read before it is ready");
                    assertFails(() -> NativeTimeJoins.pushRight(side, sideDriver, rows.describe(0), 2, memory.lasting, 10, 0, 0),
                            "a right side with 2 columns instead of 3");
                    assertFails(() -> NativeTimeJoins.createHorizonSpec(memory.horizon(new long[]{5, 4}, spec, false), ALLOCATOR), "offsets that do not ascend");
                    rows.put(TIME, 7, Numbers.LONG_NULL);
                    Assert.assertTrue(NativeTimeJoins.pushRight(side, sideDriver, rows.describe(0), TYPES.length, memory.lasting, 10, 0, 0));
                    Assert.assertEquals(0, NativeTimeJoins.rightFailure(sideDriver));
                    Assert.assertFalse(NativeTimeJoins.pushRight(side, brokenDriver, rows.describeWithError(KEY, 4, error), TYPES.length, memory.lasting, 10, 0, 10));
                    final long failure = NativeTimeJoins.rightFailure(brokenDriver);
                    Assert.assertEquals(42, Unsafe.getInt(failure + NativeExpressions.CELL_ERROR_POSITION_OFFSET));
                    Assert.assertEquals(NativeExpressions.ERROR_INCONVERTIBLE_CHAR, Unsafe.getShort(failure + NativeExpressions.CELL_ERROR_KIND_OFFSET));
                    assertFails(() -> NativeTimeJoins.finishRight(side, brokenDriver), "a driver of a build goes on after it failed");
                    // H4: negative first_token must fail cleanly.
                    assertFails(() -> NativeTimeJoins.pushRight(side, sideDriver, rows.describe(0), TYPES.length, memory.lasting, 10, 0, -1), "token");
                    NativeTimeJoins.finishRight(side, sideDriver);
                    Assert.assertTrue(NativeTimeJoins.hasNullTime(side));
                } finally {
                    Unsafe.free(error, NativeExpressions.CELL_ERROR_SIZE, MemoryTag.NATIVE_DEFAULT);
                    NativeTimeJoins.destroyRightDriver(brokenDriver);
                    NativeTimeJoins.destroyRightDriver(sideDriver);
                    NativeTimeJoins.destroyAsof(driver);
                    NativeTimeJoins.destroyRight(side);
                    NativeTimeJoins.destroyRightSpec(spec);
                }
            }
        });
    }

    @Test
    public void testHostileBatchRowsAndSpecValidation() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            try (Rows left = new Rows(rnd, 32, 4); Rows right = new Rows(rnd, 32, 4); Memory memory = new Memory()) {
                // H2: RightSpec with output non-empty and dense empty lacks all-row timestamps (has_all_times = false).
                final long asofOnlyRightSpec = NativeTimeJoins.createRightSpec(memory.rightAsofOnly(), ALLOCATOR);
                final long windowRightSpec = NativeTimeJoins.createRightSpec(memory.right(), ALLOCATOR);
                final long validWindowSpec = NativeWindowJoins.createSpec(memory.window(windowRightSpec, 100, 100), ALLOCATOR);
                final long tableSpec = NativeTimeJoins.createTableSpec(memory.table(false), ALLOCATOR);
                final long table = NativeTimeJoins.createTable(tableSpec, ALLOCATOR, memory.frames(right), Memory.FRAME_COUNT,
                        memory.longs(new long[SYMBOL_MAP_SIZE / Long.BYTES]), 1);
                final long asofSide = NativeTimeJoins.createRight(asofOnlyRightSpec, 0, ALLOCATOR, right.count, 1);
                final long winSide = NativeTimeJoins.createRight(windowRightSpec, validWindowSpec, ALLOCATOR, right.count, 1);
                final long asofDriver = NativeTimeJoins.createAsof(asofOnlyRightSpec, ALLOCATOR, memory.asof(false, -1));
                final long tableAsofDriver = NativeTimeJoins.createTableAsof(tableSpec, ALLOCATOR, memory.asof(false, -1));
                final long winDriver = NativeWindowJoins.create(validWindowSpec, ALLOCATOR);
                final long horizonSpec = NativeTimeJoins.createHorizonSpec(memory.horizon(new long[]{0}, windowRightSpec, false, tableSpec, true), ALLOCATOR);
                final long horizonDriver = NativeTimeJoins.createHorizon(horizonSpec, ALLOCATOR);
                final long twoSides = memory.sides(winSide, false, table, true);
                final long oneSide = memory.sides(winSide, false);
                try {
                    // H2: WindowSpec::new and Side::new must reject an ASOF-only RightSpec.
                    assertFails(() -> NativeWindowJoins.createSpec(memory.window(asofOnlyRightSpec, 100, 100), ALLOCATOR), "timestamp");
                    assertFails(() -> NativeTimeJoins.createRight(asofOnlyRightSpec, validWindowSpec, ALLOCATOR, right.count, 1), "timestamp");

                    collect(right, asofOnlyRightSpec, 0, asofSide, memory);
                    collect(right, windowRightSpec, validWindowSpec, winSide, memory);

                    // C2: rows > BATCH_ROWS rejected across ASOF, TableAsof, Horizon, and Window FFI entrypoints.
                    final int tooManyRows = BATCH_ROWS + 1;
                    assertFails(() -> NativeTimeJoins.joinAsof(asofDriver, asofSide, left.describe(0), TYPES.length, tooManyRows, memory.batch), "batch");
                    assertFails(() -> NativeTimeJoins.beginTableAsof(tableAsofDriver, table, left.describe(0), TYPES.length, tooManyRows), "batch");
                    assertFails(() -> NativeTimeJoins.beginHorizon(horizonDriver, twoSides, 2, left.describe(0), TYPES.length, tooManyRows), "batch");
                    assertFails(() -> NativeWindowJoins.begin(winDriver, winSide, left.describe(0), TYPES.length, tooManyRows), "batch");

                    // H3: HorizonDriver::begin must reject a mismatched side count.
                    assertFails(() -> NativeTimeJoins.beginHorizon(horizonDriver, oneSide, 1, left.describe(0), TYPES.length, left.count), "side");
                } finally {
                    NativeTimeJoins.destroyHorizon(horizonDriver);
                    NativeTimeJoins.destroyHorizonSpec(horizonSpec);
                    NativeWindowJoins.destroy(winDriver);
                    NativeTimeJoins.destroyTableAsof(tableAsofDriver);
                    NativeTimeJoins.destroyAsof(asofDriver);
                    NativeTimeJoins.destroyRight(winSide);
                    NativeTimeJoins.destroyRight(asofSide);
                    NativeTimeJoins.destroyTable(table);
                    NativeTimeJoins.destroyTableSpec(tableSpec);
                    NativeWindowJoins.destroySpec(validWindowSpec);
                    NativeTimeJoins.destroyRightSpec(windowRightSpec);
                    NativeTimeJoins.destroyRightSpec(asofOnlyRightSpec);
                }
            }
        });
    }

    @Test
    public void testHorizon() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final long[] offsets = {-300, 0, 0, 40, 2_000};
            try (Rows left = new Rows(rnd, 900, 40); Rows right = new Rows(rnd, 2_500, 40); Memory memory = new Memory()) {
                final long rightSpec = NativeTimeJoins.createRightSpec(memory.right(), ALLOCATOR);
                final long side = NativeTimeJoins.createRight(rightSpec, 0, ALLOCATOR, 0, 2);
                final long tableSpec = NativeTimeJoins.createTableSpec(memory.table(false), ALLOCATOR);
                final long table = NativeTimeJoins.createTable(tableSpec, ALLOCATOR, memory.frames(right), Memory.FRAME_COUNT, memory.longs(new long[SYMBOL_MAP_SIZE / Long.BYTES]), 1);
                final long spec = NativeTimeJoins.createHorizonSpec(memory.horizon(offsets, rightSpec, false, tableSpec, true), ALLOCATOR);
                final long driver = NativeTimeJoins.createHorizon(spec, ALLOCATOR);
                final long sides = memory.sides(side, false, table, true);
                try {
                    collect(right, rightSpec, 0, side, memory);
                    NativeTimeJoins.beginHorizon(driver, sides, 2, left.describe(0), TYPES.length, left.count);
                    int output = 0;
                    while (true) {
                        final int progress = NativeTimeJoins.nextHorizon(driver, sides, 2, memory.batch);
                        if (progress == NativeRowBatch.PROGRESS_NEEDS_INPUT) {
                            if (NativeTimeJoins.horizonSide(driver) < 0) {
                                break;
                            }
                            Assert.assertEquals(1, NativeTimeJoins.horizonSide(driver));
                            final int frame = (int) NativeTimeJoins.horizonFrame(driver);
                            NativeTimeJoins.openHorizonFrame(driver, table, memory.openFrame(right, frame, false));
                            continue;
                        }
                        Assert.assertEquals(NativeRowBatch.PROGRESS_HAS_OUTPUT, progress);
                        for (int row = 0, n = NativeRowBatch.rowCount(memory.batch); row < n; row++, output++) {
                            final int leftRow = output / offsets.length;
                            final long offset = offsets[output % offsets.length];
                            assertRow(left, leftRow, memory, row);
                            Assert.assertEquals(offset, memory.cell(TYPES.length, row));
                            final long time = left.get(TIME, leftRow) + offset;
                            Assert.assertEquals(time, memory.cell(TYPES.length + 1, row));
                            final long expected = right.valueOf(right.latest(left, leftRow, time, Long.MAX_VALUE));
                            Assert.assertEquals(expected, memory.cell(TYPES.length + 2, row));
                            Assert.assertEquals(expected, memory.cell(TYPES.length + 3 + VALUE, row));
                        }
                    }
                    NativeTimeJoins.closeHorizonFrames(driver);
                    Assert.assertEquals(left.count * offsets.length, output);
                } finally {
                    NativeTimeJoins.destroyHorizon(driver);
                    NativeTimeJoins.destroyHorizonSpec(spec);
                    NativeTimeJoins.destroyTable(table);
                    NativeTimeJoins.destroyTableSpec(tableSpec);
                    NativeTimeJoins.destroyRight(side);
                    NativeTimeJoins.destroyRightSpec(rightSpec);
                }
            }
        });
    }

    @Test
    public void testMarkoutOffsetErrorEndsImmediatelyAndRenewReuses() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final long error = Unsafe.calloc(NativeExpressions.CELL_ERROR_SIZE, MemoryTag.NATIVE_DEFAULT);
            try (Rows left = new Rows(rnd, 8, 2); Rows offsets = new Rows(rnd, 8, 2); Memory memory = new Memory()) {
                final long sweep = memory.block(NativeSweepJoins.SWEEP_SIZE);
                final long leftOut = memory.block(NativeColumns.COLUMN_SIZE);
                final long rightOut = memory.block(NativeColumns.COLUMN_SIZE);
                NativeColumns.putColumn(leftOut, VALUE, ColumnType.LONG);
                NativeColumns.putColumn(rightOut, KEY, ColumnType.LONG);
                Unsafe.putLong(sweep + NativeSweepJoins.SWEEP_LEFT_OFFSET, leftOut);
                Unsafe.putLong(sweep + NativeSweepJoins.SWEEP_LEFT_COUNT_OFFSET, 1);
                NativeColumns.putColumn(sweep + NativeSweepJoins.SWEEP_LEFT_TIME_OFFSET, TIME, ColumnType.TIMESTAMP);
                Unsafe.putLong(sweep + NativeSweepJoins.SWEEP_RIGHT_OFFSET, rightOut);
                Unsafe.putLong(sweep + NativeSweepJoins.SWEEP_RIGHT_COUNT_OFFSET, 1);
                NativeColumns.putColumn(sweep + NativeSweepJoins.SWEEP_RIGHT_TIME_OFFSET, KEY, ColumnType.LONG);

                final long markout = NativeSweepJoins.createMarkout(sweep, ALLOCATOR);
                final long driver = NativeSweepJoins.createMarkoutDriver(ALLOCATOR);
                try {
                    // C2: rows > BATCH_ROWS rejected on pushMarkoutOffsets and pushMarkout.
                    assertFails(() -> NativeSweepJoins.pushMarkoutOffsets(markout, offsets.describe(0), TYPES.length, memory.lasting, BATCH_ROWS + 1), "batch");
                    assertFails(() -> NativeSweepJoins.pushMarkout(markout, left.describe(0), TYPES.length, memory.lasting, BATCH_ROWS + 1), "batch");

                    // M7: A CellError on the offset column makes pushMarkoutOffsets return isEnded == true immediately.
                    for (int i = 0; i < offsets.count; i++) {
                        offsets.put(KEY, i, (i + 1) * 10L);
                    }
                    Assert.assertTrue(NativeSweepJoins.pushMarkoutOffsets(markout, offsets.describeWithError(KEY, 3, error),
                            TYPES.length, memory.lasting, offsets.count));
                    final long failure = NativeSweepJoins.markoutFailure(markout);
                    Assert.assertNotEquals(0, failure);
                    Assert.assertEquals(42, Unsafe.getInt(failure + NativeExpressions.CELL_ERROR_POSITION_OFFSET));

                    // M9: renewMarkout + renewMarkoutDriver reset cleanly for a second valid execution.
                    NativeSweepJoins.renewMarkoutDriver(driver, 0);
                    NativeSweepJoins.renewMarkout(markout, 0);
                    Assert.assertEquals(0, NativeSweepJoins.markoutFailure(markout));
                    Assert.assertFalse(NativeSweepJoins.pushMarkoutOffsets(markout, offsets.describe(0), TYPES.length, memory.lasting, 3));
                    Assert.assertTrue(NativeSweepJoins.pushMarkout(markout, left.describe(0), TYPES.length, memory.lasting, 4));
                    NativeSweepJoins.finishMarkout(markout);
                    int emitted = 0;
                    int tasks;
                    while ((tasks = NativeSweepJoins.beginMarkoutStage(markout, 1)) > 0) {
                        for (int t = 0; t < tasks; t++) {
                            NativeSweepJoins.beginMarkout(driver, markout, t);
                            while (NativeSweepJoins.nextMarkout(driver, markout, memory.batch) == NativeRowBatch.PROGRESS_HAS_OUTPUT) {
                                emitted += NativeRowBatch.rowCount(memory.batch);
                            }
                        }
                    }
                    Assert.assertEquals(12, emitted);
                    Assert.assertEquals(0, NativeSweepJoins.markoutFailure(markout));
                } finally {
                    NativeSweepJoins.destroyMarkoutDriver(driver);
                    NativeSweepJoins.destroyMarkout(markout);
                }
            } finally {
                Unsafe.free(error, NativeExpressions.CELL_ERROR_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testLayout() {
        Assert.assertEquals(RIGHT_SIZE, NativeTimeJoins.sizeOf(DESC_RIGHT));
        Assert.assertEquals(ASOF_SIZE, NativeTimeJoins.sizeOf(DESC_ASOF));
        Assert.assertEquals(TABLE_SIZE, NativeTimeJoins.sizeOf(DESC_TABLE));
        Assert.assertEquals(HORIZON_SIZE, NativeTimeJoins.sizeOf(DESC_HORIZON));
        Assert.assertEquals(HORIZON_AGG_STAGE_SIZE, NativeTimeJoins.sizeOf(DESC_HORIZON_AGG_STAGE));
        Assert.assertEquals(SIDE_SIZE, NativeTimeJoins.sizeOf(DESC_SIDE));
        Assert.assertEquals(FRAME_SIZE, NativeTimeJoins.sizeOf(DESC_FRAME));
        Assert.assertEquals(OPEN_FRAME_SIZE, NativeTimeJoins.sizeOf(DESC_OPEN_FRAME));
        Assert.assertEquals(SYMBOL_MAP_SIZE, NativeTimeJoins.sizeOf(DESC_SYMBOL_MAP));
        Assert.assertEquals(NativeSweepJoins.SWEEP_SIZE, NativeTimeJoins.sizeOf(DESC_SWEEP));
        Assert.assertEquals(NativeSweepJoins.RANGES_SIZE, NativeTimeJoins.sizeOf(DESC_RANGES));
        Assert.assertEquals(NativeSweepJoins.STORE_SIZE, NativeTimeJoins.sizeOf(DESC_STORE));
        Assert.assertEquals(NativeWindowJoins.SLICES_SIZE, NativeTimeJoins.sizeOf(DESC_SLICES));
        Assert.assertEquals(NativeWindowJoins.WINDOW_SIZE, NativeTimeJoins.sizeOf(DESC_WINDOW));
        Assert.assertEquals(NativeWindowJoins.CALL_SIZE, NativeTimeJoins.sizeOf(DESC_WINDOW_CALL));
    }

    @Test
    public void testWindow() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            try (Rows left = new Rows(rnd, 900, 4); Rows right = new Rows(rnd, 6_000, 4); Memory memory = new Memory()) {
                final long rightSpec = NativeTimeJoins.createRightSpec(memory.right(), ALLOCATOR);
                // the sum of the values from 700 before to 20 behind the time of a row, with the row that prevails
                final long spec = NativeWindowJoins.createSpec(memory.window(rightSpec, 700, 20), ALLOCATOR);
                final long side = NativeTimeJoins.createRight(rightSpec, spec, ALLOCATOR, right.count, 2);
                final long driver = NativeWindowJoins.create(spec, ALLOCATOR);
                try {
                    collect(right, rightSpec, spec, side, memory);
                    Assert.assertFalse(NativeTimeJoins.hasNullTime(side));
                    NativeWindowJoins.begin(driver, side, left.describe(0), TYPES.length, left.count);
                    int output = 0;
                    int progress;
                    while ((progress = NativeWindowJoins.next(driver, side, memory.batch)) != NativeRowBatch.PROGRESS_NEEDS_INPUT) {
                        if (progress == NativeRowBatch.PROGRESS_NOT_DONE) {
                            continue;
                        }
                        Assert.assertEquals(NativeRowBatch.PROGRESS_HAS_OUTPUT, progress);
                        for (int row = 0, n = NativeRowBatch.rowCount(memory.batch); row < n; row++, output++) {
                            assertRow(left, output, memory, row);
                            Assert.assertEquals(right.sum(left, output, 700, 20), memory.cell(TYPES.length, row));
                        }
                    }
                    Assert.assertEquals(left.count, output);
                } finally {
                    NativeWindowJoins.destroy(driver);
                    NativeTimeJoins.destroyRight(side);
                    NativeWindowJoins.destroySpec(spec);
                    NativeTimeJoins.destroyRightSpec(rightSpec);
                }
            }
        });
    }

    private static void assertFails(Runnable call, String message) {
        try {
            call.run();
            Assert.fail();
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    /**
     * Asserts that the first columns of row {@code outputRow} of the output are those of {@code row}.
     */
    private static void assertRow(Rows left, int row, Memory memory, int outputRow) {
        for (int column = 0; column < TYPES.length; column++) {
            Assert.assertEquals(left.get(column, row), memory.cell(column, outputRow));
        }
    }

    /**
     * Collects {@code rows} by two drivers that take turns. {@code window}: the specification of the window join that reads
     * them, or 0.
     */
    private static void collect(Rows rows, long spec, long window, long side, Memory memory) {
        final long[] drivers = {NativeTimeJoins.createRightDriver(spec, window, ALLOCATOR, 0), NativeTimeJoins.createRightDriver(spec, window, ALLOCATOR, 1)};
        try {
            for (int lo = 0; lo < rows.count; lo += 1_000) {
                final int count = Math.min(1_000, rows.count - lo);
                final long driver = drivers[lo / 1_000 % 2];
                Assert.assertTrue(NativeTimeJoins.pushRight(side, driver, rows.describe(lo), TYPES.length, memory.lasting, count, 0, lo));
            }
            for (long driver : drivers) {
                NativeTimeJoins.finishRight(side, driver);
            }
            int taskCount;
            while ((taskCount = NativeTimeJoins.nextRightRound(side, memory.noDictionaries, TYPES.length)) > 0) {
                for (int task = 0; task < taskCount; task++) {
                    NativeTimeJoins.mergeRight(side, drivers[task % 2], task);
                }
            }
        } finally {
            for (long driver : drivers) {
                NativeTimeJoins.destroyRightDriver(driver);
            }
        }
    }

    /**
     * The filter over the values of both sides, which has that of the table in it.
     */
    private static boolean isMatch(long leftValue, long rightValue) {
        return rightValue % 3 != 0 && (leftValue + rightValue) % 3 != 0;
    }

    /**
     * The descriptions that the calls read, and the batch that they write.
     */
    private static class Memory implements QuietCloseable {
        private static final int FRAME_COUNT = 3;
        private final long batch = NativeRowBatch.create(ALLOCATOR);
        private final long lasting;
        private final long noDictionaries;
        // the address and the size of each block
        private final LongList blocks = new LongList();

        private Memory() {
            lasting = block(TYPES.length);
            noDictionaries = block(TYPES.length * Long.BYTES);
        }

        @Override
        public void close() {
            NativeRowBatch.destroy(batch);
            for (int i = 0; i < blocks.size(); i += 2) {
                Unsafe.free(blocks.getQuick(i), blocks.getQuick(i + 1), MemoryTag.NATIVE_DEFAULT);
            }
        }

        private long asof(boolean isBefore, long tolerance) {
            final long asof = block(ASOF_SIZE);
            putColumn(asof + ASOF_TIME_OFFSET, TIME);
            Unsafe.putInt(asof + ASOF_IS_BEFORE_OFFSET, isBefore ? 1 : 0);
            Unsafe.putInt(asof + ASOF_CHECK_OFFSET, -1);
            Unsafe.putLong(asof + ASOF_TOLERANCE_OFFSET, tolerance);
            putReach(asof + ASOF_BEFORE_OFFSET, 0);
            Unsafe.putLong(asof + ASOF_PAIR_LEFT_COUNT_OFFSET, -1);
            return asof;
        }

        /**
         * An ASOF JOIN of the rows before those {@code before} the time of a row, which has a filter over the values of both
         * sides.
         */
        private long asofOfPairs(long before) {
            final long asof = asof(true, -1);
            putReach(asof + ASOF_BEFORE_OFFSET, before);
            final long left = block(Integer.BYTES);
            Unsafe.putInt(left, VALUE);
            final long right = block(NativeColumns.COLUMN_SIZE);
            putColumn(right, VALUE);
            Unsafe.putLong(asof + ASOF_PAIR_LEFT_OFFSET, left);
            Unsafe.putLong(asof + ASOF_PAIR_LEFT_COUNT_OFFSET, 1);
            Unsafe.putLong(asof + ASOF_PAIR_RIGHT_OFFSET, right);
            Unsafe.putLong(asof + ASOF_PAIR_RIGHT_COUNT_OFFSET, 1);
            return asof;
        }

        private long block(int size) {
            final long address = Unsafe.calloc(size, MemoryTag.NATIVE_DEFAULT);
            blocks.add(address, size);
            return address;
        }

        /**
         * The value of a row of a column of the output.
         */
        private long cell(int column, int row) {
            final long descriptor = NativeRowBatch.column(batch, column);
            final long index = Unsafe.getLong(descriptor + NativeExpressions.COLUMN_DESC_INDEX_OFFSET);
            final int start = Unsafe.getInt(descriptor + NativeExpressions.COLUMN_DESC_IDENTITY_START_OFFSET);
            final int step = Unsafe.getInt(descriptor + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET);
            final long at = index != 0 ? Unsafe.getInt(index + (long) row * Integer.BYTES) : start + (long) row * step;
            // a row without a match may read no value
            return at < 0 ? Numbers.LONG_NULL : Unsafe.getLong(Unsafe.getLong(descriptor + NativeExpressions.COLUMN_DESC_DATA_OFFSET) + at * Long.BYTES);
        }

        /**
         * The value of the filter that each candidate asks for, a BOOLEAN column: that of a row of the table, or of a pair of
         * a row with one of the table for {@code hasPairs}.
         */
        private long filter(boolean hasPairs) {
            final int rows = NativeRowBatch.rowCount(batch);
            final long values = block(rows);
            for (int row = 0; row < rows; row++) {
                final boolean isPassing = hasPairs ? isMatch(cell(0, row), cell(1, row)) : cell(VALUE, row) % 3 != 0;
                Unsafe.putByte(values + row, (byte) (isPassing ? 1 : 0));
            }
            final long descriptor = block(NativeExpressions.COLUMN_DESC_SIZE);
            putDescriptor(descriptor, ColumnType.BOOLEAN, values, rows);
            return descriptor;
        }

        private int frameLo(Rows rows, int frame) {
            return frame * (rows.count / FRAME_COUNT);
        }

        private int frameRows(Rows rows, int frame) {
            return (frame == FRAME_COUNT - 1 ? rows.count : frameLo(rows, frame + 1)) - frameLo(rows, frame);
        }

        private long frames(Rows rows) {
            final long frames = block(FRAME_COUNT * FRAME_SIZE);
            for (int i = 0; i < FRAME_COUNT; i++) {
                final long frame = frames + (long) i * FRAME_SIZE;
                Unsafe.putLong(frame + FRAME_TIME_OFFSET, rows.get(TIME, frameLo(rows, i)));
                Unsafe.putLong(frame + FRAME_LAST_TIME_OFFSET, Long.MAX_VALUE);
                Unsafe.putLong(frame + FRAME_ROWS_OFFSET, frameRows(rows, i));
                Unsafe.putLong(frame + FRAME_IS_EXACT_OFFSET, 0);
            }
            return frames;
        }

        /**
         * Frame {@code frame} of {@code rows}, whose rows that are a multiple of 3 fail the filter if {@code isTested}.
         */
        private long openFrame(Rows rows, int frame, boolean isTested) {
            final int lo = frameLo(rows, frame);
            final int count = frameRows(rows, frame);
            final long open = block(OPEN_FRAME_SIZE);
            Unsafe.putLong(open + OPEN_FRAME_COLUMNS_OFFSET, rows.describe(lo));
            Unsafe.putInt(open + OPEN_FRAME_COLUMN_COUNT_OFFSET, TYPES.length);
            Unsafe.putLong(open + OPEN_FRAME_LASTING_OFFSET, lasting);
            Unsafe.putInt(open + OPEN_FRAME_ROWS_OFFSET, count);
            if (isTested) {
                final long passing = block((count + 63) / 64 * Long.BYTES);
                for (int row = 0; row < count; row++) {
                    if (rows.get(VALUE, lo + row) % 3 != 0) {
                        final long word = passing + (long) (row / 64) * Long.BYTES;
                        Unsafe.putLong(word, Unsafe.getLong(word) | 1L << row);
                    }
                }
                Unsafe.putLong(open + OPEN_FRAME_PASSING_OFFSET, passing);
                Unsafe.putLong(open + OPEN_FRAME_IS_DECIDED_OFFSET, 1);
            }
            return open;
        }

        /**
         * A horizon join of the specifications {@code sides}, see {@link #sides}.
         */
        private long horizon(long[] offsets, Object... sides) {
            final long horizon = block(HORIZON_SIZE);
            Unsafe.putLong(horizon + HORIZON_OFFSETS_OFFSET, longs(offsets));
            Unsafe.putLong(horizon + HORIZON_OFFSET_COUNT_OFFSET, offsets.length);
            Unsafe.putLong(horizon + HORIZON_SIDES_OFFSET, sides(sides));
            Unsafe.putLong(horizon + HORIZON_SIDE_COUNT_OFFSET, sides.length / 2);
            putColumn(horizon + HORIZON_TIME_OFFSET, TIME);
            return horizon;
        }

        /**
         * The key of both sides.
         */
        private long key() {
            final long key = block(NativeColumns.KEY_SIZE);
            NativeColumns.putKey(key, TYPES[KEY], KEY, KEY, true);
            return key;
        }

        private long longs(long... values) {
            final long address = block(values.length * Long.BYTES);
            for (int i = 0; i < values.length; i++) {
                Unsafe.putLong(address + (long) i * Long.BYTES, values[i]);
            }
            return address;
        }

        /**
         * A collected right side that returns its values.
         */
        private long right() {
            final long value = block(NativeColumns.COLUMN_SIZE);
            putColumn(value, VALUE);
            final long right = block(RIGHT_SIZE);
            Unsafe.putLong(right + RIGHT_KEYS_OFFSET, key());
            Unsafe.putLong(right + RIGHT_KEY_COUNT_OFFSET, 1);
            Unsafe.putLong(right + RIGHT_OUTPUT_OFFSET, value);
            Unsafe.putLong(right + RIGHT_OUTPUT_COUNT_OFFSET, 1);
            Unsafe.putLong(right + RIGHT_DENSE_OFFSET, value);
            Unsafe.putLong(right + RIGHT_DENSE_COUNT_OFFSET, 1);
            putColumn(right + RIGHT_TIME_OFFSET, TIME);
            Unsafe.putInt(right + RIGHT_COLUMN_COUNT_OFFSET, TYPES.length);
            return right;
        }

        private long rightAsofOnly() {
            final long value = block(NativeColumns.COLUMN_SIZE);
            putColumn(value, VALUE);
            final long right = block(RIGHT_SIZE);
            Unsafe.putLong(right + RIGHT_KEYS_OFFSET, key());
            Unsafe.putLong(right + RIGHT_KEY_COUNT_OFFSET, 1);
            Unsafe.putLong(right + RIGHT_OUTPUT_OFFSET, value);
            Unsafe.putLong(right + RIGHT_OUTPUT_COUNT_OFFSET, 1);
            putColumn(right + RIGHT_TIME_OFFSET, TIME);
            Unsafe.putInt(right + RIGHT_COLUMN_COUNT_OFFSET, TYPES.length);
            return right;
        }

        /**
         * The sides of a horizon join: the address of each, and whether it is a table.
         */
        private long sides(Object... sides) {
            final long address = block(sides.length / 2 * SIDE_SIZE);
            for (int i = 0; i < sides.length; i += 2) {
                final long side = address + (long) i / 2 * SIDE_SIZE;
                Unsafe.putLong(side + SIDE_ADDRESS_OFFSET, (long) sides[i]);
                Unsafe.putInt(side + SIDE_IS_TABLE_OFFSET, (boolean) sides[i + 1] ? 1 : 0);
                Unsafe.putInt(side + SIDE_CHECK_OFFSET, -1);
            }
            return address;
        }

        /**
         * A table that returns all of its columns.
         */
        private long table(boolean isFiltered) {
            final long output = block(TYPES.length * NativeColumns.COLUMN_SIZE);
            for (int i = 0; i < TYPES.length; i++) {
                putColumn(output + (long) i * NativeColumns.COLUMN_SIZE, i);
            }
            final long table = block(TABLE_SIZE);
            Unsafe.putLong(table + TABLE_KEYS_OFFSET, key());
            Unsafe.putLong(table + TABLE_KEY_COUNT_OFFSET, 1);
            Unsafe.putLong(table + TABLE_OUTPUT_OFFSET, output);
            Unsafe.putLong(table + TABLE_OUTPUT_COUNT_OFFSET, TYPES.length);
            putColumn(table + TABLE_TIME_OFFSET, TIME);
            Unsafe.putInt(table + TABLE_CHECK_OFFSET, -1);
            Unsafe.putInt(table + TABLE_IS_FILTERED_OFFSET, isFiltered ? 1 : 0);
            return table;
        }

        private long window(long rightSpec, long before, long after) {
            final long call = block(NativeWindowJoins.CALL_SIZE);
            Unsafe.putInt(call + NativeWindowJoins.CALL_FUNCTION_OFFSET, NativeAggregates.function("SUM"));
            Unsafe.putInt(call + NativeWindowJoins.CALL_RESULT_OFFSET, ColumnType.LONG);
            // its argument is the first column that the right side keeps by position
            Unsafe.putLong(call + NativeWindowJoins.CALL_ARGS_OFFSET, block(Integer.BYTES));
            Unsafe.putInt(call + NativeWindowJoins.CALL_ARG_COUNT_OFFSET, 1);
            Unsafe.putInt(call + NativeWindowJoins.CALL_CONDITION_OFFSET, -1);
            final long window = block(NativeWindowJoins.WINDOW_SIZE);
            Unsafe.putLong(window + NativeWindowJoins.WINDOW_RIGHT_OFFSET, rightSpec);
            Unsafe.putLong(window + NativeWindowJoins.WINDOW_CALLS_OFFSET, call);
            Unsafe.putLong(window + NativeWindowJoins.WINDOW_CALL_COUNT_OFFSET, 1);
            Unsafe.putLong(window + NativeWindowJoins.WINDOW_PAIR_ARG_COUNT_OFFSET, -1);
            putReach(window + NativeWindowJoins.WINDOW_BEFORE_OFFSET, before);
            putReach(window + NativeWindowJoins.WINDOW_AFTER_OFFSET, after);
            putColumn(window + NativeWindowJoins.WINDOW_TIME_OFFSET, TIME);
            Unsafe.putInt(window + NativeWindowJoins.WINDOW_HAS_PREVAILING_OFFSET, 1);
            Unsafe.putInt(window + NativeWindowJoins.WINDOW_PREVAILING_TIME_OFFSET, -1);
            return window;
        }

        private static void putColumn(long address, int column) {
            NativeColumns.putColumn(address, column, TYPES[column]);
        }

        private static void putDescriptor(long address, int type, long data, int rows) {
            Unsafe.putInt(address + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, NativeExpressions.LAYOUT_FIXED);
            Unsafe.putInt(address + NativeExpressions.COLUMN_DESC_TYPE_OFFSET, type);
            Unsafe.putLong(address + NativeExpressions.COLUMN_DESC_DATA_OFFSET, data);
            Unsafe.putLong(address + NativeExpressions.COLUMN_DESC_DATA_SIZE_OFFSET, (long) rows * ColumnType.sizeOf(type));
            Unsafe.putInt(address + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET, 1);
        }

        private static void putReach(long address, long length) {
            Unsafe.putLong(address + NativeWindowJoins.REACH_LENGTH_OFFSET, length);
            Unsafe.putInt(address + NativeWindowJoins.REACH_COLUMN_OFFSET, -1);
            Unsafe.putInt(address + NativeWindowJoins.REACH_PER_OFFSET, 1);
        }
    }

    /**
     * The rows of a side in time order, some of which share their time.
     */
    private static class Rows implements QuietCloseable {
        private final long address;
        private final int count;
        private final long descriptors;

        private Rows(Rnd rnd, int count, int keys) {
            this.count = count;
            this.address = Unsafe.malloc((long) TYPES.length * count * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            this.descriptors = Unsafe.calloc((long) TYPES.length * NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
            final long[] times = new long[count];
            for (int i = 0; i < count; i++) {
                times[i] = rnd.nextLong(20_000);
            }
            Arrays.sort(times);
            for (int i = 0; i < count; i++) {
                put(KEY, i, rnd.nextInt(keys) == 0 ? Numbers.LONG_NULL : rnd.nextInt(keys));
                put(TIME, i, times[i]);
                put(VALUE, i, i);
            }
        }

        @Override
        public void close() {
            Unsafe.free(address, (long) TYPES.length * count * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(descriptors, (long) TYPES.length * NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
        }

        /**
         * The descriptors of the columns from row {@code lo} on, until the next call.
         */
        private long describe(int lo) {
            for (int i = 0; i < TYPES.length; i++) {
                final long data = address + ((long) i * count + lo) * Long.BYTES;
                Memory.putDescriptor(descriptors + (long) i * NativeExpressions.COLUMN_DESC_SIZE, TYPES[i], data, count - lo);
            }
            return descriptors;
        }

        /**
         * The descriptors of the columns, with an error at {@code error} for the cell of {@code column} at {@code row}.
         */
        private long describeWithError(int column, int row, long error) {
            Unsafe.putInt(error + NativeExpressions.CELL_ERROR_ROW_OFFSET, row);
            Unsafe.putShort(error + NativeExpressions.CELL_ERROR_KIND_OFFSET, (short) NativeExpressions.ERROR_INCONVERTIBLE_CHAR);
            Unsafe.putInt(error + NativeExpressions.CELL_ERROR_POSITION_OFFSET, 42);
            final long descriptor = describe(0) + (long) column * NativeExpressions.COLUMN_DESC_SIZE;
            Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_ERRORS_OFFSET, error);
            Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_ERROR_COUNT_OFFSET, 1);
            return descriptors;
        }

        private long get(int column, int row) {
            return Unsafe.getLong(address + ((long) column * count + row) * Long.BYTES);
        }

        private int latest(Rows left, int leftRow, long through, long tolerance) {
            return latest(left, leftRow, through, tolerance, Integer.MAX_VALUE);
        }

        /**
         * The last row with the key of {@code leftRow} up to the time {@code through} that is at most {@code tolerance}
         * older than this row and whose value is no multiple of {@code divisor}, or -1.
         */
        private int latest(Rows left, int leftRow, long through, long tolerance, int divisor) {
            for (int row = count - 1; row >= 0; row--) {
                final boolean isCounted = divisor == Integer.MAX_VALUE || get(VALUE, row) % divisor != 0;
                if (isCounted && get(TIME, row) <= through && get(KEY, row) == left.get(KEY, leftRow)) {
                    return left.get(TIME, leftRow) - get(TIME, row) <= tolerance ? row : -1;
                }
            }
            return -1;
        }

        private void put(int column, int row, long value) {
            Unsafe.putLong(address + ((long) column * count + row) * Long.BYTES, value);
        }

        /**
         * The sum of the values in the window of {@code leftRow}, with the row that prevails at its begin.
         */
        private long sum(Rows left, int leftRow, long before, long after) {
            final long time = left.get(TIME, leftRow);
            long sum = Numbers.LONG_NULL;
            boolean hasFirst = false;
            for (int row = 0; row < count; row++) {
                final long rowTime = get(TIME, row);
                if (get(KEY, row) == left.get(KEY, leftRow) && rowTime >= time - before && rowTime <= time + after) {
                    sum = sum == Numbers.LONG_NULL ? get(VALUE, row) : sum + get(VALUE, row);
                    hasFirst |= rowTime == time - before;
                }
            }
            final int prevailing = hasFirst ? -1 : latest(left, leftRow, time - before, Long.MAX_VALUE);
            if (prevailing >= 0) {
                sum = sum == Numbers.LONG_NULL ? prevailing : sum + prevailing;
            }
            return sum;
        }

        private long valueOf(int row) {
            return row >= 0 ? get(VALUE, row) : Numbers.LONG_NULL;
        }
    }
}
