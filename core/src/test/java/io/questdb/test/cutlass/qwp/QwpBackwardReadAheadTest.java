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

package io.questdb.test.cutlass.qwp;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.StringTypeDriver;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.cutlass.qwp.server.egress.QwpBackwardReadAhead;
import io.questdb.mp.CarrierIdentity;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.Files;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.Utf8String;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Comparator;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongUnaryOperator;

/**
 * Pins {@link QwpBackwardReadAhead}, which keeps the rows of a backward page-frame stream
 * on their way into memory ahead of its walk down. With MADV_WILLNEED the stream asks for
 * windows of rows below the slice it appends: the first window holds the top rows of the
 * frame, the rows of the first batch; the next ones double up to a byte cap; every row of
 * every column that is not in memory is asked for once, before the stream reads it. After
 * its first window, the top rows of its first frame, the stream checks whether a window is
 * in memory, backs off checking while windows are not, and trusts its windows after a
 * streak in memory, reading each one forward, until its thread reads from storage. Without
 * MADV_WILLNEED the stream reads the same windows itself, each when the walk reaches it,
 * checks nothing, and asks the OS for nothing, so it counts none of those bytes as read ahead.
 */
public class QwpBackwardReadAheadTest {
    // frames a stream walks in a round of an allocation measurement, and before the first round
    private static final int ALLOCATION_ROUND_FRAMES = 1_000;
    private static final int ALLOCATION_ROUNDS = 5;
    private static final int ALLOCATION_WARM_UP_FRAMES = 10_000;
    // the egress walks a frame down in slices of at most this many rows
    private static final int SLICE_ROWS = 1_024;
    private static final int TRUST_STREAK = QwpBackwardReadAhead.TRUST_STREAK;

    @Test
    public void testColdChecksBackOff() throws Exception {
        // After a check finds pages missing, the stream advises the next frames without
        // checking them: 1, then 3, 7, 15, 31 and at most 63 frames between two checks. It
        // asks for every frame in full all the same.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade ff = new RecordingFacade(true);
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkFirstFrame(readAhead, frame);
                final IntList checkedFrames = new IntList();
                for (int f = 0; f < 300; f++) {
                    final int checks = ff.residencyChecks;
                    Assert.assertEquals(frame.frameBytes(), walk(readAhead, frame));
                    if (ff.residencyChecks > checks) {
                        // a check asks about each of the two columns
                        Assert.assertEquals(checks + 2, ff.residencyChecks);
                        checkedFrames.add(f);
                    }
                }
                Assert.assertEquals("[0,2,6,14,30,62,126,190,254]", checkedFrames.toString());
                Assert.assertEquals(0, ff.faultReads);
            }
        });
    }

    @Test
    public void testEachStreamStartsAfresh() throws Exception {
        // of() and clear() start a new stream: its first frame goes out unchecked, it checks
        // the frame after it even when the stream before had stopped checking, and it trusts
        // after the first streak, not the longer one the stream before needed.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade ff = new RecordingFacade(true);
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                for (int stream = 0; stream < 3; stream++) {
                    if (stream == 2) {
                        readAhead.clear();
                    }
                    readAhead.of(frame.metadata());
                    ff.isResident = true;
                    final int checks = ff.residencyChecks;
                    walkFirstFrame(readAhead, frame);
                    Assert.assertEquals(checks, ff.residencyChecks);
                    for (int f = 0; f < TRUST_STREAK; f++) {
                        Assert.assertEquals(0, walk(readAhead, frame));
                        Assert.assertEquals(checks + 2 * (f + 1), ff.residencyChecks);
                    }
                    // trusted
                    Assert.assertEquals(0, walk(readAhead, frame));
                    Assert.assertEquals(checks + 2 * TRUST_STREAK, ff.residencyChecks);
                    // A read from storage ends the trust, and the next frame is out of memory:
                    // the stream would advise the frame after it unchecked, and would need a
                    // streak twice as long to trust again.
                    ff.majorFaults++;
                    ff.isResident = false;
                    Assert.assertEquals(frame.frameBytes(), walk(readAhead, frame));
                    Assert.assertEquals(checks + 2 * TRUST_STREAK + 2, ff.residencyChecks);
                }
            }
        });
    }

    @Test
    public void testFaultInATrustedWindowEndsTheTrust() throws Exception {
        // A major fault since the stream started trusting, in the walk of a trusted window or in
        // the read of the next one, ends the trust at that next window: the stream reads it, finds
        // the fault, then checks a window from there and asks for its missing pages. It trusts
        // again only after twice the streak, here nine frames of two checked windows later.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = new TestFrame(new int[]{ColumnType.LONG, ColumnType.DOUBLE}, false, 0, 20_000)) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkUntilTrusting(readAhead, ff, frame, frame.rows);
                walk(readAhead, frame);
                // the DOUBLE values of rows [5,000, 6,000) are not in memory
                final long[] missing = frame.rowRange(1, 5_000, 6_000);
                ff.miss(missing[0], missing[1]);
                ff.clear();
                final int checks = ff.residencyChecks;
                final int faultReads = ff.faultReads;
                readAhead.ofFrame(frame, frame.rows);
                // the first slice reads the trusted window of rows [11,808, 20,000)
                Assert.assertEquals(0, readAhead.advise(frame.rows - SLICE_ROWS, 0));
                Assert.assertEquals(faultReads + 1, ff.faultReads);
                Assert.assertEquals(2, ff.trustedReadCount());
                // the walk of that window reads from storage
                ff.majorFaults++;
                long advised = 0;
                for (long emitted = SLICE_ROWS; emitted < frame.rows; emitted += SLICE_ROWS) {
                    advised += readAhead.advise(Math.max(0, frame.rows - emitted - SLICE_ROWS), 0);
                }
                // the stream read the window of rows [3,616, 11,808) and the faults, ended the trust,
                // then checked rows [0, 11,808) and asked for the DOUBLE values there
                Assert.assertEquals(faultReads + 2, ff.faultReads);
                Assert.assertEquals(4, ff.trustedReadCount());
                final long[] read = frame.rowRange(0, 3_616, 11_808);
                Assert.assertEquals(read[1] - read[0], ff.trustedCoveredWithin(read[0], read[1]));
                Assert.assertEquals(checks + 2, ff.residencyChecks);
                final long[] asked = frame.rowRange(1, 0, 11_808);
                Assert.assertTrue(ff.contains(asked[0], asked[1]));
                Assert.assertEquals(asked[1] - asked[0], advised);
                ff.clearMisses();
                // a cold check: the next window goes out unchecked, then 16 windows in memory, two a frame
                int frames = 0;
                while (ff.faultReads == faultReads + 2) {
                    Assert.assertTrue(frames < 20);
                    walk(readAhead, frame);
                    frames++;
                }
                Assert.assertEquals(9, frames);
                // the window after the fault, then the doubled streak, of two columns each
                Assert.assertEquals(checks + 2 + 2 * (2 * TRUST_STREAK), ff.residencyChecks);
            }
        });
    }

    @Test
    public void testFirstBatchChecksItsLaterWindows() throws Exception {
        // A first batch whose rows take more than one window goes out as soon as one that fits a
        // window does: the stream asks for its first window unchecked and checks the later ones,
        // as it checks the windows after the batch. Over data in memory, it asks for one window.
        TestUtils.assertMemoryLeak(() -> {
            final long rows = 20_000;
            final long batchRows = QwpBackwardReadAhead.INITIAL_WINDOW_ROWS;
            try (SyntheticFrame frame = new SyntheticFrame(new int[]{ColumnType.LONG, ColumnType.VARCHAR}, rows)) {
                frame.values(1, 0, r -> 4_000);
                // 8 bytes of LONG, a 16-byte aux entry and 4,000 bytes of data a row
                final long fitRows = QwpBackwardReadAhead.MAX_WINDOW_BYTES / (8 + 16 + 4_000);
                Assert.assertEquals(4_169, fitRows);
                for (boolean isResident : new boolean[]{true, false}) {
                    final RecordingFacade ff = new RecordingFacade(true);
                    ff.isResident = isResident;
                    final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                    readAhead.of(frame.metadata());
                    readAhead.ofFrame(frame, rows);
                    long bytes = 0;
                    for (long emitted = 0; emitted < batchRows; emitted += SLICE_ROWS) {
                        bytes += readAhead.advise(rows - emitted - SLICE_ROWS, 0);
                    }
                    Assert.assertEquals(ff.requestedBytes(), bytes);
                    if (isResident) {
                        // the first window: the aux entries of the batch, which fitting the window
                        // reads, and the LONG values and the data of the rows that fit
                        Assert.assertEquals(16 * batchRows + (8 + 4_000) * fitRows, bytes);
                        Assert.assertTrue("checks=" + ff.residencyChecks, ff.residencyChecks > 0);
                    } else {
                        frame.assertCovered("cold first batch", ff, rows - batchRows, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testFirstBatchChecksTheFramesAfterTheFirst() throws Exception {
        // The first batch goes out as soon as its rows are in memory: the stream asks for its
        // first window, the top rows of the frame that holds its top row, without checking
        // whether they are in memory. It checks every window after it, those of the frames the
        // first batch reaches included, from the frame right after the first, whose top row
        // goes out at row 3,000, or at row 1 after a first frame of one row.
        TestUtils.assertMemoryLeak(() -> {
            try (
                    TestFrame small = smallFrame();
                    TestFrame oneRow = new TestFrame(new int[]{ColumnType.LONG, ColumnType.DOUBLE}, false, 0, 1)
            ) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                int checks = 0;
                for (TestFrame first : new TestFrame[]{small, oneRow}) {
                    readAhead.of(small.metadata());
                    ff.clear();
                    // the stream's first frame: asked for whole, a request a column, unchecked
                    Assert.assertEquals(first.frameBytes(), walk(readAhead, first));
                    Assert.assertEquals(2, ff.requestCount());
                    Assert.assertEquals(checks, ff.residencyChecks);
                    // the next frame, in the first batch: in memory, so not asked for
                    Assert.assertEquals(0, walk(readAhead, small));
                    Assert.assertEquals(2, ff.requestCount());
                    Assert.assertEquals(checks += 2, ff.residencyChecks);
                }
                Assert.assertEquals(0, ff.faultReads);
            }
        });
    }

    @Test
    public void testFirstBatchOverSmallFrames() throws Exception {
        // A first batch over small frames, the partitions of a table that takes a few rows an
        // hour or a day, reaches thousands of them, here 4,096 frames of 4 rows. A request or a
        // check of each of their ranges would cost more than the walk. Over data in memory, the
        // stream asks for the first frame, checks the next TRUST_STREAK, and trusts the rest.
        // Over data out of memory, it asks for every frame whole, and checks only frames 1, 3, 7,
        // 15, 31 and 63, then every 64th: 69 frames.
        TestUtils.assertMemoryLeak(() -> {
            // a LONG, a DOUBLE, a STRING, a VARCHAR, an inline VARCHAR and a column top
            try (TestFrame frame = new TestFrame(new int[]{ColumnType.LONG, ColumnType.DOUBLE}, true, 0, 4)) {
                final int frames = (int) (QwpBackwardReadAhead.INITIAL_WINDOW_ROWS / frame.rows);
                // values, aux entries and data: 7 ranges, a request or a check each
                final int ranges = frame.rangeCount();
                Assert.assertEquals(7, ranges);
                for (boolean isResident : new boolean[]{true, false}) {
                    final RecordingFacade ff = new RecordingFacade(true);
                    ff.isResident = isResident;
                    final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                    readAhead.of(frame.metadata());
                    for (int f = 0; f < frames; f++) {
                        Assert.assertEquals("frame " + f, f == 0 || !isResident ? frame.frameBytes() : 0, walk(readAhead, frame));
                    }
                    if (isResident) {
                        Assert.assertEquals(ranges, ff.requestCount());
                        Assert.assertEquals(TRUST_STREAK * ranges, ff.residencyChecks);
                        // the last frame of the streak reads the faults the trust starts from,
                        // and each trusted frame reads them again
                        Assert.assertEquals(frames - TRUST_STREAK, ff.faultReads);
                    } else {
                        Assert.assertEquals(frames * ranges, ff.requestCount());
                        Assert.assertEquals(69 * ranges, ff.residencyChecks);
                        Assert.assertEquals(0, ff.faultReads);
                    }
                }
            }
        });
    }

    @Test
    public void testFirstWindowHoldsTheTopRowsOfEveryColumn() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int rows = 100_000;
            final int lo = 5_000;
            final int[] fixedTypes = {
                    ColumnType.LONG, ColumnType.INT, ColumnType.SHORT, ColumnType.BYTE,
                    ColumnType.SYMBOL, ColumnType.UUID, ColumnType.LONG256
            };
            for (boolean isWillNeed : new boolean[]{true, false}) {
                try (TestFrame frame = new TestFrame(fixedTypes, true, lo, lo + rows)) {
                    final RecordingFacade ff = new RecordingFacade(isWillNeed);
                    final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                    readAhead.of(frame.metadata());
                    readAhead.ofFrame(frame, rows);

                    final long top = rows - QwpBackwardReadAhead.INITIAL_WINDOW_ROWS;
                    Assert.assertEquals(frame.bytesOfRows(top, rows), advise(readAhead, ff, rows - SLICE_ROWS));
                    // one range a column for the window's rows, values or aux entries, and one
                    // for the data of a var-size column that stores any; none for the column top
                    int requests = 0;
                    for (int ci = 0; ci < frame.getColumnCount(); ci++) {
                        final long[] range = frame.rowRange(ci, top, rows);
                        if (range[1] > range[0]) {
                            Assert.assertTrue("column " + ci, ff.contains(range[0], range[1]));
                            requests++;
                        }
                        if (frame.isVarSize(ci)) {
                            final long[] dataRange = frame.dataRange(ci, top, rows);
                            if (dataRange[1] > dataRange[0]) {
                                Assert.assertTrue("data of column " + ci, ff.contains(dataRange[0], dataRange[1]));
                                requests++;
                            }
                        }
                    }
                    // 7 fixed-size columns, STRING and VARCHAR aux and data, the inline VARCHAR's aux
                    Assert.assertEquals(12, requests);
                    Assert.assertEquals(requests, ff.requestCount());
                }
            }
        });
    }

    @Test
    public void testFramesWithoutReadAheadAdvanceTheStream() throws Exception {
        // Parquet frames and frames of column tops ask for nothing, but their rows go out all
        // the same: a native frame after one such row, or 20,000, does not hold the stream's top
        // row, so the stream checks it. A frame without rows moves the stream nowhere: the frame
        // after it holds the top row, and goes out unchecked.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                int checks = 0;
                for (long rowsBefore : new long[]{1, 20_000}) {
                    readAhead.of(frame.metadata());
                    frame.format = PartitionFormat.PARQUET;
                    readAhead.ofFrame(frame, rowsBefore);
                    Assert.assertEquals(0, readAhead.advise(Math.max(0, rowsBefore - SLICE_ROWS), 0));
                    frame.format = PartitionFormat.NATIVE;
                    Assert.assertEquals(0, walk(readAhead, frame));
                    Assert.assertEquals(checks += 2, ff.residencyChecks);

                    // rows of column tops
                    readAhead.of(frame.metadata());
                    final TestFrame.Saved saved = frame.clearAll();
                    readAhead.ofFrame(frame, rowsBefore);
                    Assert.assertEquals(0, readAhead.advise(Math.max(0, rowsBefore - SLICE_ROWS), 0));
                    frame.restore(saved);
                    Assert.assertEquals(0, walk(readAhead, frame));
                    Assert.assertEquals(checks += 2, ff.residencyChecks);
                }
                Assert.assertEquals(0, ff.requestCount());

                // a frame without rows moves the stream nowhere
                readAhead.of(frame.metadata());
                readAhead.ofFrame(frame, 0);
                Assert.assertEquals(0, readAhead.advise(0, 0));
                Assert.assertEquals(frame.frameBytes(), walk(readAhead, frame));
                Assert.assertEquals(checks, ff.residencyChecks);
                Assert.assertEquals(2, ff.requestCount());
            }
        });
    }

    @Test
    public void testInMemoryCheckEndsTheBackOff() throws Exception {
        // A check that finds the frame in memory ends the back-off: the stream checks every
        // frame after it again.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade ff = new RecordingFacade(true);
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkFirstFrame(readAhead, frame);
                final IntList checkedFrames = new IntList();
                for (int f = 0; f < 21; f++) {
                    // the data comes into memory while the stream advises frames 7 to 13 unchecked
                    ff.isResident = f >= 7;
                    final int checks = ff.residencyChecks;
                    Assert.assertEquals(f < 14 ? frame.frameBytes() : 0, walk(readAhead, frame));
                    if (ff.residencyChecks > checks) {
                        checkedFrames.add(f);
                    }
                }
                Assert.assertEquals("[0,2,6,14,15,16,17,18,19,20]", checkedFrames.toString());
                // seven frames in memory in a row: one short of trusting
                Assert.assertEquals(0, ff.faultReads);
            }
        });
    }

    @Test
    public void testLargeFramesAreTrustedWindowByWindow() throws Exception {
        // A frame whose ranges take more than SMALL_FRAME_RANGE_BYTES earns trust as small frames
        // do, window by window: after TRUST_STREAK windows in a row in memory, the stream checks
        // no window and asks for none. It reads each trusted window forward instead, in windows of
        // at most SMALL_FRAME_RANGE_BYTES of any range, and the faults of its thread once a window.
        TestUtils.assertMemoryLeak(() -> {
            // 20,000 LONG rows, 160,000 bytes: windows of 16,384 and 3,616 rows while the stream
            // checks them, of 8,192, 64 KiB, once it trusts them
            try (TestFrame frame = new TestFrame(new int[]{ColumnType.LONG}, false, 0, 20_000)) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                // the first window goes out unchecked, the second is checked
                Assert.assertEquals(16_384 * 8L, walk(readAhead, frame));
                Assert.assertEquals(1, ff.residencyChecks);
                // two checked windows a frame: the first window of the fifth frame completes the streak
                for (int f = 1; f < 4; f++) {
                    Assert.assertEquals(0, walk(readAhead, frame));
                    Assert.assertEquals(1 + 2 * f, ff.residencyChecks);
                }
                Assert.assertEquals(0, ff.faultReads);
                Assert.assertEquals(0, walk(readAhead, frame));
                Assert.assertEquals(TRUST_STREAK, ff.residencyChecks);
                // the faults the trust starts from, and those before the trusted window of rows [0, 3,616)
                Assert.assertEquals(2, ff.faultReads);
                final long[] column = frame.rowRange(0, 0, frame.rows);
                ff.assertTrustedTiles("fifth frame", column[0], column[0] + 3_616 * 8L);
                for (int f = 0; f < 50; f++) {
                    ff.clear();
                    final int faultReads = ff.faultReads;
                    Assert.assertEquals(0, walk(readAhead, frame));
                    // windows of rows [11,808, 20,000), [3,616, 11,808) and [0, 3,616), each read once
                    Assert.assertEquals(faultReads + 3, ff.faultReads);
                    Assert.assertEquals(3, ff.trustedReadCount());
                    ff.assertTrustedTiles("frame " + f, column[0], column[1]);
                    Assert.assertEquals(QwpBackwardReadAhead.SMALL_FRAME_RANGE_BYTES, ff.trustedReadMaxLength());
                }
                Assert.assertEquals(TRUST_STREAK, ff.residencyChecks);
                Assert.assertEquals(0, ff.requestCount());
            }
        });
    }

    @Test
    public void testLargeWindowsInMemoryAreNotAskedFor() throws Exception {
        // The stream checks each window after its first one and asks for none that is in
        // memory: of a 200,000-row frame, whose windows hold 16,384, 32,768, 65,536 and the
        // last 85,312 rows, it asks for the first only.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = new TestFrame(new int[]{ColumnType.LONG}, false, 0, 200_000)) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                Assert.assertEquals(16_384 * 8L, walk(readAhead, frame));
                final long[] firstWindow = frame.rowRange(0, 200_000 - 16_384, 200_000);
                Assert.assertTrue(ff.contains(firstWindow[0], firstWindow[1]));
                Assert.assertEquals(1, ff.requestCount());
                Assert.assertEquals(3, ff.residencyChecks);
                Assert.assertEquals(0, ff.faultReads);
            }
        });
    }

    @Test
    public void testLongValuesAreCheckedWhileTrusted() throws Exception {
        // A slice of 2,000-byte VARCHARs takes more data than a trusted window may: while it
        // trusts, the stream checks such a window as it would without trust, and trusts on when
        // it is in memory. Missing pages there end the trust before the walk reads them, so the
        // stream trusts again after the usual streak, not a doubled one.
        TestUtils.assertMemoryLeak(() -> {
            try (
                    MemoryCARWImpl longAux = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl longData = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl shortAux = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl shortData = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
            ) {
                final int rows = 1_000;
                final String longValue = "x".repeat(2_000);
                final String shortValue = "y".repeat(50);
                for (int r = 0; r < rows; r++) {
                    VarcharTypeDriver.appendValue(longAux, longData, new Utf8String(longValue));
                    VarcharTypeDriver.appendValue(shortAux, shortData, new Utf8String(shortValue));
                }
                final GenericRecordMetadata metadata = metadata(new int[]{ColumnType.VARCHAR});
                final AddressedFrame longs = new AddressedFrame(1, rows);
                setVarSizeColumn(longs, 0, VarcharTypeDriver.INSTANCE, longAux, longData, 0, rows);
                final AddressedFrame shorts = new AddressedFrame(1, rows);
                setVarSizeColumn(shorts, 0, VarcharTypeDriver.INSTANCE, shortAux, shortData, 0, rows);
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(metadata);
                walkUntilTrusting(readAhead, ff, shorts, rows);
                Assert.assertEquals(0, walk(readAhead, shorts, rows));
                final int faultReads = ff.faultReads;
                final int checks = ff.residencyChecks;
                // the window of long values: checked, aux entries and data, and in memory
                Assert.assertEquals(0, walk(readAhead, longs, rows));
                Assert.assertEquals(checks + 2, ff.residencyChecks);
                Assert.assertEquals(faultReads, ff.faultReads);
                // still trusted: the short values go in a trusted window
                Assert.assertEquals(0, walk(readAhead, shorts, rows));
                Assert.assertEquals(checks + 2, ff.residencyChecks);
                Assert.assertEquals(faultReads + 1, ff.faultReads);

                // the data of the long values is not in memory: the stream asks for it
                ff.miss(longs.getPageAddress(0), longs.getPageAddress(0) + longs.getPageSize(0));
                Assert.assertEquals(longs.getPageSize(0), walk(readAhead, longs, rows));
                ff.clearMisses();
                // the frame after a cold check goes out unchecked, then TRUST_STREAK checked frames earn the trust
                int frames = 0;
                while (ff.faultReads == faultReads + 1) {
                    Assert.assertTrue(frames < 4 * TRUST_STREAK);
                    walk(readAhead, shorts, rows);
                    frames++;
                }
                Assert.assertEquals(1 + TRUST_STREAK, frames);
            }
        });
    }

    @Test
    public void testMissingRangesAreAskedFor() throws Exception {
        // A window that is in memory only in part asks for the ranges that are not, and the
        // window after it goes out unchecked; the one after that is in memory again.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = new TestFrame(new int[]{ColumnType.LONG, ColumnType.DOUBLE}, false, 0, 200_000)) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                // the DOUBLE values of the second window, rows [150,848, 183,616)
                final long[] missing = frame.rowRange(1, 150_848, 183_616);
                ff.miss(missing[0], missing[1]);
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                // 16,384 rows of both columns, the missing 32,768 DOUBLEs, then 65,536 rows of both, unchecked
                Assert.assertEquals(16_384 * 16L + 32_768 * 8L + 65_536 * 16L, walk(readAhead, frame));
                Assert.assertEquals(5, ff.requestCount());
                Assert.assertTrue(ff.contains(missing[0], missing[1]));
                final long[] inMemory = frame.rowRange(0, 150_848, 183_616);
                Assert.assertEquals(inMemory[1], ff.lowestWithin(inMemory[0], inMemory[1]));
                final long[] third = frame.rowRange(0, 85_312, 150_848);
                Assert.assertTrue(ff.contains(third[0], third[1]));
                // the second window and the last ask about both columns
                Assert.assertEquals(4, ff.residencyChecks);
            }
        });
    }

    @Test
    public void testNoTrustWithoutThreadFaults() throws Exception {
        // Where the OS does not count the major faults of a thread, the stream could not tell
        // that a trusted frame read from storage, so it checks every frame, and asks for the
        // count only once.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                ff.majorFaults = -1;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkFirstFrame(readAhead, frame);
                for (int f = 0; f < 100; f++) {
                    Assert.assertEquals(0, walk(readAhead, frame));
                    Assert.assertEquals(2 * (f + 1), ff.residencyChecks);
                }
                Assert.assertEquals(1, ff.faultReads);
            }
        });
    }

    @Test
    public void testNothingToReadAhead() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = new TestFrame(new int[]{ColumnType.LONG}, true, 0, 3_000)) {
                for (boolean isWillNeed : new boolean[]{true, false}) {
                    final RecordingFacade ff = new RecordingFacade(isWillNeed);
                    final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                    // no frame yet
                    Assert.assertEquals(0, readAhead.advise(0, 0));
                    readAhead.of(frame.metadata());
                    Assert.assertEquals(0, readAhead.advise(0, 0));

                    // the stream decodes a parquet frame into memory when it navigates to it
                    frame.format = PartitionFormat.PARQUET;
                    readAhead.ofFrame(frame, 3_000);
                    Assert.assertEquals(0, readAhead.advise(3_000 - SLICE_ROWS, 0));
                    frame.format = PartitionFormat.NATIVE;

                    // A custom (Delta) frame reports NATIVE, but its addresses point at its
                    // base, not at its rows: the stream materializes it into memory when it
                    // navigates to it, as it decodes a parquet frame.
                    frame.partitionFrameState = 1;
                    readAhead.ofFrame(frame, 3_000);
                    Assert.assertEquals(0, readAhead.advise(3_000 - SLICE_ROWS, 0));
                    frame.partitionFrameState = 0;

                    // a frame without rows
                    readAhead.ofFrame(frame, 0);
                    Assert.assertEquals(0, readAhead.advise(0, 0));

                    // a frame whose every column is a column top
                    final TestFrame.Saved saved = frame.clearAll();
                    readAhead.ofFrame(frame, 3_000);
                    Assert.assertEquals(0, readAhead.advise(3_000 - SLICE_ROWS, 0));
                    frame.restore(saved);

                    // a bound frame, then cleared
                    readAhead.ofFrame(frame, 3_000);
                    readAhead.clear();
                    Assert.assertEquals(0, readAhead.advise(3_000 - SLICE_ROWS, 0));
                    // the stream asked for none of the frames, nor read any itself
                    Assert.assertEquals(0, ff.requestCount());
                }
            }
        });
    }

    @Test
    public void testOfFrameRestartsTheWindow() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (boolean isWillNeed : new boolean[]{true, false}) {
                try (
                        TestFrame first = new TestFrame(new int[]{ColumnType.LONG}, false, 0, 50_000);
                        TestFrame second = new TestFrame(new int[]{ColumnType.LONG}, false, 0, 40_000)
                ) {
                    final RecordingFacade ff = new RecordingFacade(isWillNeed);
                    final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                    readAhead.of(first.metadata());
                    readAhead.ofFrame(first, 50_000);
                    Assert.assertEquals(8L * QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, advise(readAhead, ff, 50_000 - SLICE_ROWS));
                    // the stream leaves the first frame part way and moves to the next
                    readAhead.ofFrame(second, 40_000);
                    ff.clear();
                    Assert.assertEquals(8L * QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, advise(readAhead, ff, 40_000 - SLICE_ROWS));
                    final long[] range = second.rowRange(0, 40_000 - QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, 40_000);
                    Assert.assertTrue(ff.contains(range[0], range[1]));
                    Assert.assertEquals(1, ff.requestCount());
                }
            }
        });
    }

    @Test
    public void testParkAndResumeOutsideTrustReadNothing() throws Exception {
        // park() and resume() read the faults of a thread only for a stream that trusts its
        // frames. A read-ahead that streams nothing, a stream that reads its windows itself, one
        // that checks its frames and one that advises them after a cold check read none, and
        // stream on as if they had not parked, whichever thread they resume on: checks and advice
        // depend on no thread. A stream that ends while parked trusting leaves the next one
        // nothing to trust.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade idleFf = new RecordingFacade(true);
                final QwpBackwardReadAhead idle = new QwpBackwardReadAhead(idleFf);
                idle.park();
                idle.resume();
                Assert.assertEquals(0, idleFf.faultReads);

                // the facade fails the test when a stream that reads its windows itself reads faults
                final RecordingFacade readFf = new RecordingFacade(false);
                final QwpBackwardReadAhead reading = new QwpBackwardReadAhead(readFf);
                reading.of(frame.metadata());
                for (int f = 0; f < 2 * TRUST_STREAK; f++) {
                    Assert.assertEquals(0, walkOnAnotherThread(reading, frame));
                }
                Assert.assertEquals(2L * TRUST_STREAK * frame.frameBytes(), readFf.requestedBytes());
                Assert.assertEquals(0, readFf.faultReads);

                // a stream that checks its frames: the streak goes on across the parks
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkFirstFrame(readAhead, frame);
                for (int f = 0; f < TRUST_STREAK - 1; f++) {
                    Assert.assertEquals(0, walkOnAnotherThread(readAhead, frame));
                    Assert.assertEquals(2 * (f + 1), ff.residencyChecks);
                }
                Assert.assertEquals(0, ff.faultReads);
                // the last frame of the streak reads the faults the trust starts from
                Assert.assertEquals(0, walk(readAhead, frame));
                Assert.assertEquals(2 * TRUST_STREAK, ff.residencyChecks);
                Assert.assertEquals(1, ff.faultReads);

                // a stream that advises its frames after a cold check: the back-off goes on across the parks
                final RecordingFacade coldFf = new RecordingFacade(true);
                final QwpBackwardReadAhead cold = new QwpBackwardReadAhead(coldFf);
                cold.of(frame.metadata());
                walkFirstFrame(cold, frame);
                final IntList checkedFrames = new IntList();
                for (int f = 0; f < 31; f++) {
                    final int checks = coldFf.residencyChecks;
                    Assert.assertEquals(frame.frameBytes(), walkOnAnotherThread(cold, frame));
                    if (coldFf.residencyChecks > checks) {
                        checkedFrames.add(f);
                    }
                }
                Assert.assertEquals("[0,2,6,14,30]", checkedFrames.toString());
                Assert.assertEquals(0, coldFf.faultReads);

                // a stream that ends while parked trusting, as a query its client cancels does
                final RecordingFacade endedFf = new RecordingFacade(true);
                endedFf.isResident = true;
                final QwpBackwardReadAhead ended = new QwpBackwardReadAhead(endedFf);
                ended.of(frame.metadata());
                walkUntilTrusted(ended, endedFf, frame);
                ended.park();
                Assert.assertEquals(3, endedFf.faultReads);
                ended.clear();
                ended.of(frame.metadata());
                ended.resume();
                Assert.assertEquals(3, endedFf.faultReads);
                // the next stream asks for its first frame unchecked, and checks the one after it
                walkFirstFrame(ended, frame);
                Assert.assertEquals(2 * TRUST_STREAK, endedFf.residencyChecks);
                Assert.assertEquals(0, walk(ended, frame));
                Assert.assertEquals(2 * TRUST_STREAK + 2, endedFf.residencyChecks);
            }
        });
    }

    @Test
    public void testParkEndsTrustAfterAFault() throws Exception {
        // A walk of a trusted frame that read from storage since the stream's last check ends
        // the trust when the stream parks, as the next frame's check would have, and doubles the
        // streak the stream needs to trust again; so does a count the OS no longer reports. The
        // stream resumes checking, whichever thread it resumes on, and reads no faults until the
        // streak is over.
        TestUtils.assertMemoryLeak(() -> {
            for (long faultsAtPark : new long[]{1, -1}) {
                try (TestFrame frame = smallFrame()) {
                    final String context = "faults at park " + faultsAtPark;
                    final RecordingFacade ff = new RecordingFacade(true);
                    ff.isResident = true;
                    final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                    readAhead.of(frame.metadata());
                    walkUntilTrusted(readAhead, ff, frame);
                    ff.majorFaults = faultsAtPark;
                    readAhead.park();
                    Assert.assertEquals(context, 3, ff.faultReads);
                    // the thread the stream resumes on counts its own faults
                    ff.majorFaults = 0;
                    onAnotherThread(() -> {
                        readAhead.resume();
                        Assert.assertEquals(context, 3, ff.faultReads);
                        for (int f = 0; f < 2 * TRUST_STREAK; f++) {
                            Assert.assertEquals(context, 0, walk(readAhead, frame));
                            Assert.assertEquals(context, 2 * TRUST_STREAK + 2 * (f + 1), ff.residencyChecks);
                        }
                        // the last frame of the doubled streak reads the faults the trust starts from
                        Assert.assertEquals(context, 4, ff.faultReads);
                        // trusted
                        Assert.assertEquals(context, 0, walk(readAhead, frame));
                        Assert.assertEquals(context, 6 * TRUST_STREAK, ff.residencyChecks);
                        Assert.assertEquals(context, 5, ff.faultReads);
                    });
                }
            }
        });
    }

    @Test
    public void testParkOffTheTrustedThreadEndsTrust() throws Exception {
        // A stream that moved to another thread without parking, as a query fiber may after a
        // yield, and parks there cannot tell whether it read from storage on the thread it left:
        // park() ends the trust without reading faults or doubling the streak. Wherever the
        // stream resumes, on the thread it trusted too, it checks its next frames, and trusts
        // after the usual streak.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkUntilTrusted(readAhead, ff, frame);
                onAnotherThread(readAhead::park);
                Assert.assertEquals(2, ff.faultReads);
                // back on the thread the stream trusted, whose faults have not moved
                readAhead.resume();
                Assert.assertEquals(2, ff.faultReads);
                for (int f = 0; f < TRUST_STREAK; f++) {
                    Assert.assertEquals(0, walk(readAhead, frame));
                    Assert.assertEquals(2 * TRUST_STREAK + 2 * (f + 1), ff.residencyChecks);
                }
                Assert.assertEquals(3, ff.faultReads);
                // trusted again, after a streak no longer than the first
                Assert.assertEquals(0, walk(readAhead, frame));
                Assert.assertEquals(4 * TRUST_STREAK, ff.residencyChecks);
            }
        });
    }

    @Test
    public void testResumeWithoutThreadFaultsStopsTrusting() throws Exception {
        // A stream that parked trusting resumes on a thread whose major faults the OS does not
        // count: it could not tell when to stop trusting, so it checks every frame from there,
        // and reads the faults no more.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkUntilTrusted(readAhead, ff, frame);
                readAhead.park();
                Assert.assertEquals(3, ff.faultReads);
                ff.majorFaults = -1;
                onAnotherThread(() -> {
                    readAhead.resume();
                    Assert.assertEquals(4, ff.faultReads);
                    for (int f = 0; f < 100; f++) {
                        Assert.assertEquals(0, walk(readAhead, frame));
                        Assert.assertEquals(2 * TRUST_STREAK + 2 * (f + 1), ff.residencyChecks);
                    }
                    Assert.assertEquals(4, ff.faultReads);
                });
            }
        });
    }

    @Test
    public void testSmallFrameBounds() throws Exception {
        // A frame is small when no range it publishes holds more than SMALL_FRAME_RANGE_BYTES:
        // values, aux entries and data alike. The stream checks a small frame in one window, and
        // trusts it in one window; one row more takes two trusted windows. A column top publishes
        // no range, whatever size it hints at.
        TestUtils.assertMemoryLeak(() -> {
            final int limit = (int) QwpBackwardReadAhead.SMALL_FRAME_RANGE_BYTES;
            try (
                    TestFrame atLimit = new TestFrame(new int[]{ColumnType.LONG}, false, 0, limit / 8);
                    TestFrame pastLimit = new TestFrame(new int[]{ColumnType.LONG}, false, 0, limit / 8 + 1);
                    // more rows than the first window holds: a small frame of them goes in one window
                    TestFrame bytesAtLimit = new TestFrame(new int[]{ColumnType.BYTE}, false, 0, limit);
                    TestFrame bytesPastLimit = new TestFrame(new int[]{ColumnType.BYTE}, false, 0, limit + 1)
            ) {
                Assert.assertEquals(1, trustedWindowsOfFrame(atLimit, atLimit.metadata()));
                Assert.assertEquals(2, trustedWindowsOfFrame(pastLimit, pastLimit.metadata()));
                Assert.assertEquals(1, checkedWindowsOfFrame(bytesAtLimit, bytesAtLimit.metadata()));
                // windows of 16,384, 32,768 and 16,385 rows
                Assert.assertEquals(3, checkedWindowsOfFrame(bytesPastLimit, bytesPastLimit.metadata()));
                Assert.assertEquals(1, trustedWindowsOfFrame(bytesAtLimit, bytesAtLimit.metadata()));
                Assert.assertEquals(2, trustedWindowsOfFrame(bytesPastLimit, bytesPastLimit.metadata()));
            }
            // VARCHAR values that sit inline in their 16-byte aux entries leave no data
            assertVarSizeBounds(ColumnType.VARCHAR, 16, "v");
            // a STRING of 30 chars takes 64 bytes of data, 4 of them for the length, and 8 of aux
            assertVarSizeBounds(ColumnType.STRING, 64, "012345678901234567890123456789");
            // a column top next to a small LONG range
            try (MemoryCARWImpl longs = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
                for (int r = 0; r < 1_000; r++) {
                    longs.putLong(r);
                }
                final AddressedFrame frame = new AddressedFrame(2, 1_000);
                frame.set(0, 0, limit + 1, 0, 0);
                frame.set(1, longs.addressOf(0), 8_000, 0, 0);
                Assert.assertEquals(1, trustedWindowsOfFrame(frame, metadata(new int[]{ColumnType.LONG, ColumnType.LONG})));
            }
        });
    }

    @Test
    public void testSmallFrameGoesInOneWindow() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (boolean isWillNeed : new boolean[]{true, false}) {
                try (TestFrame frame = new TestFrame(new int[]{ColumnType.INT, ColumnType.DOUBLE}, true, 300, 1_000)) {
                    final RecordingFacade ff = new RecordingFacade(isWillNeed);
                    final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                    readAhead.of(frame.metadata());
                    readAhead.ofFrame(frame, 700);
                    Assert.assertEquals(frame.frameBytes(), advise(readAhead, ff, 0));
                    Assert.assertEquals(0, advise(readAhead, ff, 0));
                    assertEachColumnTiled(frame, ff);
                }
            }
        });
    }

    @Test
    public void testSmallFramesInMemoryAreTrusted() throws Exception {
        // After the stream's first frame, TRUST_STREAK small frames in a row found in memory
        // make the stream trust the next ones: it no longer checks them or asks for them. Before
        // each it reads the frame forward, every byte its walk reads, and the major faults of its
        // thread.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                ff.majorFaults = 5;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkFirstFrame(readAhead, frame);
                Assert.assertEquals(2, ff.requestCount());
                for (int f = 0; f < TRUST_STREAK; f++) {
                    Assert.assertEquals(0, walk(readAhead, frame));
                }
                Assert.assertEquals(2 * TRUST_STREAK, ff.residencyChecks);
                // the last frame of the streak reads the faults the trust starts from
                Assert.assertEquals(1, ff.faultReads);
                Assert.assertEquals(0, ff.trustedReadCount());
                final long sink = readAhead.getTouchSink();
                for (int f = 0; f < 100; f++) {
                    Assert.assertEquals(0, walk(readAhead, frame));
                    // a read of each column, the frame in one window
                    Assert.assertEquals(2 * (f + 1), ff.trustedReadCount());
                }
                Assert.assertEquals(2 * TRUST_STREAK, ff.residencyChecks);
                Assert.assertEquals(101, ff.faultReads);
                Assert.assertEquals(100 * frame.frameBytes(), ff.trustedReadBytes());
                // the facade reads nothing and returns the bytes it was asked to read
                Assert.assertEquals(sink + 100 * frame.frameBytes(), readAhead.getTouchSink());
                Assert.assertEquals(2, ff.requestCount());
                ff.clear();
                Assert.assertEquals(0, walk(readAhead, frame));
                for (int ci = 0; ci < frame.getColumnCount(); ci++) {
                    final long[] range = frame.rowRange(ci, 0, frame.rows);
                    ff.assertTrustedTiles("column " + ci, range[0], range[1]);
                }
            }
        });
    }

    @Test
    public void testStreamAllocatesNothingPerFrame() throws Exception {
        // The read-ahead runs on the egress data path, frame after frame: once warm, it allocates
        // nothing, whether it checks windows, trusts and reads them, or reads its windows itself,
        // whether the stream parks after every frame or not, on a worker thread, which binds as a
        // carrier, and on a thread that does not.
        TestUtils.assertMemoryLeak(() -> {
            final ExecutorService carrier = newCarrier();
            try (
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    TestFrame small = smallFrame();
                    // 160,000 bytes a column: a window holds part of the frame
                    TestFrame large = new TestFrame(new int[]{ColumnType.LONG, ColumnType.DOUBLE}, false, 0, 20_000)
            ) {
                final com.sun.management.ThreadMXBean threadMXBean = scope.getBean();
                for (TestFrame frame : new TestFrame[]{small, large}) {
                    // the pages of the frame are in memory
                    for (int ci = 0, n = frame.getColumnCount(); ci < n; ci++) {
                        Vect.memset(frame.getPageAddress(ci), frame.getPageSize(ci), 0);
                    }
                }
                for (boolean isWillNeedSupported : new boolean[]{true, false}) {
                    for (TestFrame frame : new TestFrame[]{small, large}) {
                        for (boolean isCarrier : new boolean[]{false, true}) {
                            for (boolean isParking : new boolean[]{false, true}) {
                                final String context = (isWillNeedSupported ? "advised windows" : "windows read")
                                        + ", rows=" + frame.rows + ", carrier=" + isCarrier + ", parking=" + isParking;
                                final ReadAheadFilesFacade ff = new ReadAheadFilesFacade(isWillNeedSupported);
                                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                                readAhead.of(frame.metadata());
                                final Callable<Long> stream = () -> leastAllocatedPerRound(threadMXBean, readAhead, frame, isParking);
                                Assert.assertEquals(context, 0, (long) (isCarrier ? runOn(carrier, stream) : stream.call()));
                                if (!isWillNeedSupported) {
                                    Assert.assertEquals(context, 0, ff.residencyCheckCount());
                                } else if (Os.isLinux()) {
                                    // The stream trusted the windows in memory, parked or not: fewer checks than
                                    // frames, where a stream that checked every window would ask about both
                                    // columns of each.
                                    final long frames = ALLOCATION_WARM_UP_FRAMES + (long) ALLOCATION_ROUNDS * ALLOCATION_ROUND_FRAMES;
                                    Assert.assertTrue(context + ", checks=" + ff.residencyCheckCount(), ff.residencyCheckCount() < frames);
                                } else {
                                    Assert.assertTrue(context, ff.residencyCheckCount() > 0);
                                }
                            }
                        }
                    }
                }
            } finally {
                stop(carrier);
            }
        });
    }

    @Test
    public void testTouchPathCapsWindowRows() throws Exception {
        // Without MADV_WILLNEED the stream reads each window itself, so over narrow rows it caps
        // windows at MAX_TOUCH_WINDOW_ROWS (65,536 rows, 2.5 MiB for five 8-byte columns),
        // keeping pauses between batches and circuit-breaker checks bounded, while MADV_WILLNEED
        // still grows the same 1,000,000-row frame up to MAX_WINDOW_BYTES (419,430 rows, 16 MiB).
        // The cap also holds when adviseRows() resizes maxWindowRows from var-size extents.
        TestUtils.assertMemoryLeak(() -> {
            final long rows = 1_000_000;
            final int[] fiveLongs = {ColumnType.LONG, ColumnType.LONG, ColumnType.LONG, ColumnType.LONG, ColumnType.TIMESTAMP};
            final AddressedFrame frame = new AddressedFrame(fiveLongs.length, rows);
            final long colBytes = 8L * rows;
            for (int ci = 0; ci < fiveLongs.length; ci++) {
                frame.set(ci, (ci + 1L) * (1L << 30), colBytes, 0, 0);
            }
            for (boolean isWillNeed : new boolean[]{true, false}) {
                final RecordingFacade ff = new RecordingFacade(isWillNeed);
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(metadata(fiveLongs));
                readAhead.ofFrame(frame, rows);
                final long col0 = frame.getPageAddress(0);
                long advisedLo = rows;
                long maxWindowRows = 0;
                for (long emitted = 0; emitted < rows; ) {
                    final long slice = Math.min(SLICE_ROWS, rows - emitted);
                    final long lo = rows - emitted - slice;
                    final long batchLo = emitted < QwpBackwardReadAhead.INITIAL_WINDOW_ROWS
                            ? Math.max(0, rows - QwpBackwardReadAhead.INITIAL_WINDOW_ROWS)
                            : 0;
                    readAhead.advise(lo, batchLo);
                    final long lowest = (ff.lowestWithin(col0, col0 + colBytes) - col0) / 8;
                    if (lowest < advisedLo) {
                        maxWindowRows = Math.max(maxWindowRows, advisedLo - lowest);
                        advisedLo = lowest;
                    }
                    emitted += slice;
                }
                Assert.assertEquals(0, advisedLo);
                for (int ci = 0; ci < fiveLongs.length; ci++) {
                    ff.assertTiles("col " + ci, frame.getPageAddress(ci), frame.getPageAddress(ci) + colBytes);
                }
                Assert.assertEquals(
                        isWillNeed ? QwpBackwardReadAhead.MAX_WINDOW_BYTES / 40 : QwpBackwardReadAhead.MAX_TOUCH_WINDOW_ROWS,
                        maxWindowRows
                );
            }

            // Var-size frame with a burst of long values followed by short values: adviseRows()
            // recomputes maxWindowRows from the observed extent, and must keep the touch cap.
            try (SyntheticFrame varFrame = new SyntheticFrame(new int[]{ColumnType.LONG, ColumnType.VARCHAR}, 250_000)) {
                varFrame.values(1, 0, r -> r >= 230_000 ? 4_000 : 10);
                final LongList windows = assertWindowsHoldEveryByte(
                        "var-size burst then short",
                        varFrame,
                        (int) QwpBackwardReadAhead.INITIAL_WINDOW_ROWS,
                        false
                );
                long max = 0;
                for (int i = 0, n = windows.size(); i < n; i++) {
                    max = Math.max(max, windows.getQuick(i));
                }
                Assert.assertEquals(QwpBackwardReadAhead.MAX_TOUCH_WINDOW_ROWS, max);
            }
        });
    }

    @Test
    public void testTouchPathChecksNothing() throws Exception {
        // Without MADV_WILLNEED the stream reads every frame, in memory or not: a read of a page
        // in memory costs a load, so the stream checks nothing, trusts nothing and needs no
        // fault counts. It asks the OS for nothing, so it counts none of the bytes it reads as
        // read ahead, and it keeps the sums its reads return, which stop the JIT from dropping
        // the loads.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = smallFrame()) {
                for (boolean isResident : new boolean[]{true, false}) {
                    final RecordingFacade ff = new RecordingFacade(false);
                    ff.isResident = isResident;
                    final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                    readAhead.of(frame.metadata());
                    for (int f = 1; f <= 50; f++) {
                        Assert.assertEquals(0, walk(readAhead, frame));
                        // each frame once, its 3,000 rows in one window: a range a column
                        Assert.assertEquals(f * frame.frameBytes(), ff.requestedBytes());
                        Assert.assertEquals(2 * f, ff.requestCount());
                    }
                    // the facade returns the length of each range it reads
                    Assert.assertEquals(ff.requestedBytes(), readAhead.getTouchSink());
                    Assert.assertEquals(0, ff.residencyChecks);
                    Assert.assertEquals(0, ff.faultReads);
                }
            }
        });
    }

    @Test
    public void testTouchPathCoversTheFrameBytesOnly() throws Exception {
        // Without MADV_WILLNEED the first slice reads the first window, which holds the whole
        // 500-row frame: exactly the frame's rows of every column, aux and data alike, and
        // nothing of a column top, as MADV_WILLNEED asks for.
        TestUtils.assertMemoryLeak(() -> {
            final int rowCount = 1_000;
            final int lo = 200;
            final int hi = 700;
            final int[] types = {
                    ColumnType.LONG, ColumnType.STRING, ColumnType.VARCHAR, ColumnType.VARCHAR,
                    ColumnType.INT, ColumnType.VARCHAR, ColumnType.DOUBLE, ColumnType.STRING
            };
            try (
                    MemoryCARWImpl fixedLong = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl fixedInt = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl strAux = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl strData = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl vcAux = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl vcData = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl inlineAux = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl inlineData = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
            ) {
                for (int r = 0; r < rowCount; r++) {
                    fixedLong.putLong(r);
                    fixedInt.putInt(r);
                }
                StringTypeDriver.INSTANCE.configureAuxMemO3RSS(strAux);
                for (int r = 0; r < rowCount; r++) {
                    if (r % 7 == 0) {
                        StringTypeDriver.INSTANCE.appendNull(strAux, strData);
                    } else {
                        StringTypeDriver.appendValue(strAux, strData, "string value " + r);
                    }
                    VarcharTypeDriver.appendValue(
                            vcAux,
                            vcData,
                            r % 5 == 0 ? null : new Utf8String(r % 3 == 0 ? "short" : "a varchar too long to inline " + r)
                    );
                    // short enough to sit inline in the aux vector, so the data vector stays empty
                    VarcharTypeDriver.appendValue(inlineAux, inlineData, new Utf8String("v" + (r % 10)));
                }
                Assert.assertEquals(0, inlineData.getAppendOffset());

                // rows [lo, hi) addressed the way the backward page-frame cursor publishes them
                final AddressedFrame frame = new AddressedFrame(types.length, hi - lo);
                frame.set(0, fixedLong.addressOf(8L * lo), 8L * (hi - lo), 0, 0);
                setVarSizeColumn(frame, 1, StringTypeDriver.INSTANCE, strAux, strData, lo, hi);
                setVarSizeColumn(frame, 2, VarcharTypeDriver.INSTANCE, vcAux, vcData, lo, hi);
                setVarSizeColumn(frame, 3, VarcharTypeDriver.INSTANCE, inlineAux, inlineData, lo, hi);
                frame.set(4, fixedInt.addressOf(4L * lo), 4L * (hi - lo), 0, 0);
                // column tops: no addresses, only the size hint a top frame publishes
                frame.set(5, 0, hi - lo, 0, 0);
                frame.set(6, 0, 8L * (hi - lo), 0, 0);
                frame.set(7, 0, hi - lo, 0, 0);

                final long strAuxBytes = 8L * (hi - lo);
                final long strDataBytes = StringTypeDriver.INSTANCE.getDataVectorSizeAt(strAux.addressOf(0), hi - 1)
                        - StringTypeDriver.INSTANCE.getDataVectorOffset(strAux.addressOf(0), lo);
                final long vcAuxBytes = 16L * (hi - lo);
                final long vcDataBytes = VarcharTypeDriver.INSTANCE.getDataVectorSizeAt(vcAux.addressOf(0), hi - 1)
                        - VarcharTypeDriver.INSTANCE.getDataVectorOffset(vcAux.addressOf(0), lo);
                Assert.assertTrue(strDataBytes > 0 && strDataBytes < strData.getAppendOffset());
                Assert.assertTrue(vcDataBytes > 0 && vcDataBytes < vcData.getAppendOffset());
                final long frameBytes = 8L * (hi - lo) + strAuxBytes + strDataBytes + vcAuxBytes + vcDataBytes + 16L * (hi - lo) + 4L * (hi - lo);

                final RecordingFacade ff = new RecordingFacade(false);
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(metadata(types));
                readAhead.ofFrame(frame, hi - lo);
                // the read asks the OS for nothing, so it counts no byte as read ahead
                Assert.assertEquals(0, readAhead.advise(hi - lo - SLICE_ROWS / 4, 0));
                Assert.assertEquals(frameBytes, ff.requestedBytes());
                ff.assertWithinExtents("read", frame);
                // once per frame
                Assert.assertEquals(0, readAhead.advise(0, 0));
                Assert.assertEquals(frameBytes, ff.requestedBytes());

                // the same frame through MADV_WILLNEED asks for the same ranges, each once
                final RecordingFacade willNeed = new RecordingFacade(true);
                final QwpBackwardReadAhead windows = new QwpBackwardReadAhead(willNeed);
                windows.of(metadata(types));
                windows.ofFrame(frame, hi - lo);
                Assert.assertEquals(frameBytes, windows.advise(hi - lo - SLICE_ROWS / 4, 0));
                Assert.assertEquals(frameBytes, willNeed.requestedBytes());
                Assert.assertEquals(willNeed.requestCount(), ff.requestCount());

                frame.format = PartitionFormat.PARQUET;
                readAhead.ofFrame(frame, hi - lo);
                Assert.assertEquals(0, readAhead.advise(0, 0));
                Assert.assertEquals(frameBytes, ff.requestedBytes());
            }
        });
    }

    @Test
    public void testTouchPathFirstBatchReadsItsOwnRowsOnly() throws Exception {
        // Without MADV_WILLNEED a read waits for storage, so the first batch reads no row below the
        // lowest one it takes, but at least a slice of rows. Rows of 1,124 bytes, a LONG, a 16-byte
        // aux entry and 1,100 bytes of data, fit 14,926 to a window: the first batch of 16,384 rows
        // reads a window and the 1,458 rows it leaves, not a second window. The batch after it
        // reads whole windows, which span batches. Rows of 1,074 bytes fit 15,621 to a window, and
        // the 763 rows the batch leaves are fewer than a slice, so it reads 1,024 rows.
        TestUtils.assertMemoryLeak(() -> {
            final long rows = 40_000;
            final long batchRows = QwpBackwardReadAhead.INITIAL_WINDOW_ROWS;
            final long batchLo = rows - batchRows;
            for (int valueBytes : new int[]{1_100, 1_050}) {
                final long fitRows = QwpBackwardReadAhead.MAX_WINDOW_BYTES / (8 + 16 + valueBytes);
                Assert.assertEquals(valueBytes == 1_100 ? 14_926 : 15_621, fitRows);
                try (SyntheticFrame frame = new SyntheticFrame(new int[]{ColumnType.LONG, ColumnType.VARCHAR}, rows)) {
                    frame.values(1, 0, r -> valueBytes);
                    final RecordingFacade ff = new RecordingFacade(false);
                    final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                    readAhead.of(frame.metadata());
                    final long firstBatchBytes = walkStream(readAhead, ff, frame, rows, 1, batchRows);
                    final long firstBatchLo = valueBytes == 1_100 ? batchLo : rows - fitRows - SLICE_ROWS;
                    Assert.assertEquals("values of " + valueBytes, frame.bytesOfRows(firstBatchLo, rows), firstBatchBytes);
                    frame.assertTiled("values of " + valueBytes, ff);
                    ff.assertWithinExtents("values of " + valueBytes, frame);
                }
            }

            // the batch after the first reads a whole window below it, cut by nothing but the byte cap
            try (SyntheticFrame frame = new SyntheticFrame(new int[]{ColumnType.LONG, ColumnType.VARCHAR}, rows)) {
                frame.values(1, 0, r -> 1_100);
                final RecordingFacade ff = new RecordingFacade(false);
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                readAhead.ofFrame(frame, rows);
                for (long emitted = 0; emitted < batchRows; emitted += SLICE_ROWS) {
                    Assert.assertEquals(0, readAhead.advise(rows - emitted - SLICE_ROWS, batchLo));
                }
                Assert.assertEquals(frame.bytesOfRows(batchLo, rows), ff.requestedBytes());
                Assert.assertEquals(0, readAhead.advise(batchLo - SLICE_ROWS, 0));
                Assert.assertEquals(frame.bytesOfRows(batchLo - 14_926, rows), ff.requestedBytes());
            }

            // MADV_WILLNEED advises a window ahead of the walk, whatever the batch takes
            try (SyntheticFrame frame = new SyntheticFrame(new int[]{ColumnType.LONG, ColumnType.VARCHAR}, rows)) {
                frame.values(1, 0, r -> 1_100);
                final RecordingFacade toBatch = new RecordingFacade(true);
                final RecordingFacade ignoringBatch = new RecordingFacade(true);
                final QwpBackwardReadAhead toBatchAhead = new QwpBackwardReadAhead(toBatch);
                final QwpBackwardReadAhead ignoringBatchAhead = new QwpBackwardReadAhead(ignoringBatch);
                toBatchAhead.of(frame.metadata());
                ignoringBatchAhead.of(frame.metadata());
                toBatchAhead.ofFrame(frame, rows);
                ignoringBatchAhead.ofFrame(frame, rows);
                for (long emitted = 0; emitted < batchRows; emitted += SLICE_ROWS) {
                    Assert.assertEquals(
                            ignoringBatchAhead.advise(rows - emitted - SLICE_ROWS, 0),
                            toBatchAhead.advise(rows - emitted - SLICE_ROWS, batchLo)
                    );
                }
                Assert.assertEquals(ignoringBatch.rangesToString(), toBatch.rangesToString());
                // the advice of the first batch reaches past it
                Assert.assertTrue(toBatch.lowestWithin(frame.getPageAddress(0), frame.getPageAddress(0) + 8 * rows) < frame.getPageAddress(0) + 8 * batchLo);
            }
        });
    }

    @Test
    public void testTouchPathFirstBatchSpanningFramesReadsItsOwnRowsOnly() throws Exception {
        // A first batch of 16,384 rows over frames of 3,000 rows takes five frames whole and the top
        // 1,384 rows of the sixth, and reads no other row of the sixth; the next batch reads the rest.
        TestUtils.assertMemoryLeak(() -> {
            try (SyntheticFrame frame = new SyntheticFrame(new int[]{ColumnType.LONG, ColumnType.VARCHAR}, 3_000)) {
                frame.values(1, 0, r -> 1_100);
                final RecordingFacade ff = new RecordingFacade(false);
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                final long firstBatchBytes = walkStream(readAhead, ff, frame, 3_000, 7, QwpBackwardReadAhead.INITIAL_WINDOW_ROWS);
                Assert.assertEquals(5 * frame.bytesOfRows(0, 3_000) + frame.bytesOfRows(1_616, 3_000), firstBatchBytes);
                // the frames of the stream, the same memory seven times, each read once
                Assert.assertEquals(7 * frame.bytesOfRows(0, 3_000), ff.requestedBytes());
            }
        });
    }

    @Test
    public void testTouchPathReadsEachWindowWhenTheWalkReachesIt() throws Exception {
        // Without MADV_WILLNEED a read waits for storage, so the stream reads a window only when
        // the slice it appends reaches below the rows it has read. The first window holds the
        // first batch, and the next ones double up to MAX_TOUCH_WINDOW_ROWS and MAX_WINDOW_BYTES.
        // Down 200,000 rows of a LONG and a DOUBLE they hold 16,384, 32,768, 65,536, 65,536 and
        // the last 19,776 rows, and down rows of 320 bytes the byte cap stops them at 52,428
        // rows. A first batch of 1,000 or 7 rows reads 1,024, a slice, and the windows after it
        // double from the 16,384 rows the stream planned to read.
        TestUtils.assertMemoryLeak(() -> {
            final int[] wide = new int[40];
            Arrays.fill(wide, ColumnType.LONG);
            for (int[] types : new int[][]{{ColumnType.LONG, ColumnType.DOUBLE}, wide}) {
                for (int batchRows : new int[]{(int) QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, 1_000, 7}) {
                    try (SyntheticFrame frame = new SyntheticFrame(types, 200_000)) {
                        final String context = types.length + " columns, batches of " + batchRows + " rows";
                        final LongList windows = assertWindowsHoldEveryByte(context, frame, batchRows, false);
                        final String expected;
                        if (batchRows == QwpBackwardReadAhead.INITIAL_WINDOW_ROWS) {
                            expected = types.length == 2 ? "[16384,32768,65536,65536,19776]" : "[16384,32768,52428,52428,45992]";
                        } else {
                            expected = types.length == 2 ? "[1024,32768,65536,65536,35136]" : "[1024,32768,52428,52428,52428,8924]";
                        }
                        Assert.assertEquals(context, expected, windows.toString());
                    }
                }
            }
        });
    }

    @Test
    public void testTouchPathReadsASliceForASmallFirstBatch() throws Exception {
        // A first batch of fewer rows than a slice reads a slice of rows, not the first window, of
        // 16,384 rows: the batch takes 1,000 rows, the stream reads 1,024. The next batch reads the
        // window after it, twice the one the first batch did not read whole.
        TestUtils.assertMemoryLeak(() -> {
            final int rows = 200_000;
            try (TestFrame frame = new TestFrame(new int[]{ColumnType.LONG, ColumnType.DOUBLE}, false, 0, rows)) {
                final RecordingFacade ff = new RecordingFacade(false);
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                readAhead.ofFrame(frame, rows);
                Assert.assertEquals(0, readAhead.advise(rows - 1_000, rows - 1_000));
                Assert.assertEquals(frame.bytesOfRows(rows - SLICE_ROWS, rows), ff.requestedBytes());
                Assert.assertEquals(0, readAhead.advise(rows - 2_000, 0));
                final long secondWindowLo = rows - SLICE_ROWS - 2 * QwpBackwardReadAhead.INITIAL_WINDOW_ROWS;
                Assert.assertEquals(frame.bytesOfRows(secondWindowLo, rows), ff.requestedBytes());
                assertEachColumnRead(frame, ff, secondWindowLo);
            }
        });
    }

    @Test
    public void testTouchPathReadsNothingOutsideThePublishedExtents() throws Exception {
        // Extents that describe no bytes read nothing, so a frame source that publishes an
        // empty extent or an aux entry pointing outside the data extent cannot steer the
        // read-ahead out of bounds, on either path.
        TestUtils.assertMemoryLeak(() -> {
            final int[] types = {ColumnType.VARCHAR, ColumnType.STRING, ColumnType.STRING, ColumnType.LONG};
            try (
                    MemoryCARWImpl vcAux = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl vcData = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl strAux = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl strData = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
            ) {
                // 100 values too long to inline, then 100 that inline: a frame over the second
                // hundred has a data extent that ends where its first row's data would start
                for (int r = 0; r < 200; r++) {
                    VarcharTypeDriver.appendValue(vcAux, vcData, new Utf8String(r < 100 ? "a varchar too long to inline " + r : "v" + (r % 10)));
                }
                StringTypeDriver.INSTANCE.configureAuxMemO3RSS(strAux);
                for (int r = 0; r < 10; r++) {
                    StringTypeDriver.appendValue(strAux, strData, "s" + r);
                }
                // an aux entry whose data offset is negative
                Unsafe.putLong(strAux.addressOf(8L * 5), -8);

                final AddressedFrame frame = new AddressedFrame(types.length, 100);
                setVarSizeColumn(frame, 0, VarcharTypeDriver.INSTANCE, vcAux, vcData, 100, 200);
                Assert.assertEquals(
                        VarcharTypeDriver.INSTANCE.getDataVectorOffset(vcAux.addressOf(0), 100),
                        frame.getPageSize(0)
                );
                // aux entries of rows 5 to 9 only, the first one pointing below the data extent
                frame.set(1, strData.addressOf(0), strData.getAppendOffset(), strAux.addressOf(8L * 5), 8L * 5);
                // an aux address with an empty aux extent
                frame.set(2, strData.addressOf(0), strData.getAppendOffset(), strAux.addressOf(0), 0);
                // a fixed-size address with an empty extent
                frame.set(3, strData.addressOf(0), 0, 0, 0);

                final RecordingFacade ff = new RecordingFacade(false);
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(metadata(types));
                readAhead.ofFrame(frame, 100);
                // only the aux entries of columns 0 and 1, none of them counted as read ahead
                Assert.assertEquals(0, readAhead.advise(0, 0));
                Assert.assertEquals(16L * 100 + 8L * 5, ff.requestedBytes());
                Assert.assertEquals(2, ff.requestCount());
                Assert.assertTrue(ff.contains(vcAux.addressOf(16L * 100), vcAux.addressOf(16L * 200)));
                Assert.assertTrue(ff.contains(strAux.addressOf(8L * 5), strAux.addressOf(8L * 10)));

                // MADV_WILLNEED asks for the same aux entries, and for no data: the varchar
                // data extent is empty, and the string aux entries stop before the window's
                // bottom row
                final RecordingFacade willNeed = new RecordingFacade(true);
                final QwpBackwardReadAhead windows = new QwpBackwardReadAhead(willNeed);
                windows.of(metadata(types));
                windows.ofFrame(frame, 100);
                Assert.assertEquals(16L * 100 + 8L * 5, windows.advise(0, 0));
                Assert.assertEquals(2, willNeed.requestCount());
                Assert.assertTrue(willNeed.contains(vcAux.addressOf(16L * 100), vcAux.addressOf(16L * 200)));
                Assert.assertTrue(willNeed.contains(strAux.addressOf(8L * 5), strAux.addressOf(8L * 10)));
            }
        });
    }

    @Test
    public void testTouchPathReadsTheFirstBatchOnly() throws Exception {
        // Without MADV_WILLNEED a read waits for storage, so the first batch waits for its own
        // rows only: the slices of the first batch of a 200,000-row frame read its top 16,384 rows
        // of every column, values, aux entries and data, at the first slice, and the first slice
        // of the next batch reads the next window, of 32,768 rows.
        TestUtils.assertMemoryLeak(() -> {
            final int rows = 200_000;
            final long batchRows = QwpBackwardReadAhead.INITIAL_WINDOW_ROWS;
            try (TestFrame frame = new TestFrame(new int[]{ColumnType.LONG, ColumnType.DOUBLE}, true, 0, rows)) {
                final RecordingFacade ff = new RecordingFacade(false);
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                readAhead.ofFrame(frame, rows);
                for (long emitted = 0; emitted < batchRows; emitted += SLICE_ROWS) {
                    Assert.assertEquals(0, readAhead.advise(rows - emitted - SLICE_ROWS, 0));
                    Assert.assertEquals("after " + emitted + " rows", frame.bytesOfRows(rows - batchRows, rows), ff.requestedBytes());
                }
                // a range a column for the window's rows, values or aux entries, and one for the
                // data of a var-size column that stores any; none for the column top
                int ranges = 0;
                for (int ci = 0; ci < frame.getColumnCount(); ci++) {
                    final long[] range = frame.rowRange(ci, rows - batchRows, rows);
                    if (range[1] > range[0]) {
                        Assert.assertTrue("column " + ci, ff.contains(range[0], range[1]));
                        ranges++;
                    }
                    if (frame.isVarSize(ci)) {
                        final long[] dataRange = frame.dataRange(ci, rows - batchRows, rows);
                        if (dataRange[1] > dataRange[0]) {
                            Assert.assertTrue("data of column " + ci, ff.contains(dataRange[0], dataRange[1]));
                            ranges++;
                        }
                    }
                }
                // LONG, DOUBLE, STRING and VARCHAR aux and data, the inline VARCHAR's aux
                Assert.assertEquals(7, ranges);
                Assert.assertEquals(ranges, ff.requestCount());

                Assert.assertEquals(0, readAhead.advise(rows - batchRows - SLICE_ROWS, 0));
                Assert.assertEquals(frame.bytesOfRows(rows - 3 * batchRows, rows), ff.requestedBytes());
                Assert.assertEquals(2 * ranges, ff.requestCount());
            }
        });
    }

    @Test
    public void testTrustEndsAtAMajorFault() throws Exception {
        // A major fault of the thread since the stream started trusting, in the walk of a
        // trusted frame or in the read of the next one, ends the trust: the stream checks that
        // next frame, and trusts again only after twice the streak it needed.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkFirstFrame(readAhead, frame);
                int checks = 0;
                int streak = TRUST_STREAK;
                for (int round = 0; round < 3; round++) {
                    for (int f = 0; f < streak; f++) {
                        Assert.assertEquals(0, walk(readAhead, frame));
                        Assert.assertEquals(checks += 2, ff.residencyChecks);
                    }
                    // trusted
                    final int faultReads = ff.faultReads;
                    Assert.assertEquals(0, walk(readAhead, frame));
                    Assert.assertEquals(checks, ff.residencyChecks);
                    Assert.assertEquals(faultReads + 1, ff.faultReads);
                    // the walk of that frame read from storage, and the next frame is not in memory
                    ff.majorFaults++;
                    ff.isResident = false;
                    Assert.assertEquals(frame.frameBytes(), walk(readAhead, frame));
                    Assert.assertEquals(checks += 2, ff.residencyChecks);
                    Assert.assertEquals(faultReads + 2, ff.faultReads);
                    // the frame after a cold check goes out unchecked
                    ff.isResident = true;
                    Assert.assertEquals(frame.frameBytes(), walk(readAhead, frame));
                    Assert.assertEquals(checks, ff.residencyChecks);
                    streak *= 2;
                }
            }
        });
    }

    @Test
    public void testTrustEndsWhenTheFiberMovesCarrier() throws Exception {
        // A query fiber that yields between two frames can resume on another carrier, the OS
        // thread whose major faults the stream reads: the stream checks the next frame, and
        // trusts after the usual streak. A fiber that resumes on the carrier it yielded on keeps
        // the trust. Both carriers stay bound throughout, as the workers of a pool do.
        TestUtils.assertMemoryLeak(() -> {
            final ExecutorService first = newCarrier();
            final ExecutorService second = newCarrier();
            final FiberRuntime runtime = new FiberRuntime(1, 1);
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                // the carrier of each stretch the fiber runs between two yields
                final IntList stretchCarriers = new IntList();
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final FiberTask stream = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        failure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        stretchCarriers.add(CarrierIdentity.current());
                        walkFirstFrame(readAhead, frame);
                        for (int f = 0; f < TRUST_STREAK; f++) {
                            Assert.assertEquals(0, walk(readAhead, frame));
                        }
                        // trusted on the first carrier
                        Assert.assertEquals(0, walk(readAhead, frame));
                        Assert.assertEquals(2 * TRUST_STREAK, ff.residencyChecks);
                        Assert.assertEquals(2, ff.faultReads);

                        yieldAndRecordCarrier(stretchCarriers);
                        // back on the first carrier: still trusted
                        Assert.assertEquals(0, walk(readAhead, frame));
                        Assert.assertEquals(2 * TRUST_STREAK, ff.residencyChecks);
                        Assert.assertEquals(3, ff.faultReads);

                        yieldAndRecordCarrier(stretchCarriers);
                        // on the second carrier, whose faults say nothing about the frames before
                        for (int f = 0; f < TRUST_STREAK; f++) {
                            Assert.assertEquals(0, walk(readAhead, frame));
                            Assert.assertEquals(2 * TRUST_STREAK + 2 * (f + 1), ff.residencyChecks);
                        }
                        Assert.assertEquals(4, ff.faultReads);
                        // trusted on the second carrier, after a streak no longer than the first
                        Assert.assertEquals(0, walk(readAhead, frame));
                        Assert.assertEquals(4 * TRUST_STREAK, ff.residencyChecks);
                        Assert.assertEquals(5, ff.faultReads);

                        yieldAndRecordCarrier(stretchCarriers);
                        // on the first carrier again
                        Assert.assertEquals(0, walk(readAhead, frame));
                        Assert.assertEquals(4 * TRUST_STREAK + 2, ff.residencyChecks);
                        Assert.assertEquals(5, ff.faultReads);
                        return true;
                    }
                };
                Assert.assertEquals(LaunchResult.LAUNCHED, runOn(first, () -> runtime.launch(stream)));
                // each drain runs the fiber from where it yielded last to its next yield
                for (ExecutorService carrier : new ExecutorService[]{first, first, second, first}) {
                    final int drained = runOn(carrier, () -> runtime.drain(1));
                    if (failure.get() != null) {
                        throw new AssertionError(failure.get());
                    }
                    Assert.assertEquals(1, drained);
                }
                Assert.assertTrue(stream.isDone());
                final int firstId = runOn(first, CarrierIdentity::current);
                final int secondId = runOn(second, CarrierIdentity::current);
                Assert.assertNotEquals(firstId, secondId);
                Assert.assertEquals("[" + firstId + ',' + firstId + ',' + secondId + ',' + firstId + ']', stretchCarriers.toString());
            } finally {
                try {
                    close(runtime);
                } finally {
                    stop(first);
                    stop(second);
                }
            }
        });
    }

    @Test
    public void testTrustEndsWhenTheStreamMovesThread() throws Exception {
        // A stream that goes on on another thread without parking first, see park() and resume(),
        // runs on a thread whose major faults say nothing about the frames before: the stream
        // checks again, and trusts after the usual streak.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkFirstFrame(readAhead, frame);
                for (int f = 0; f < TRUST_STREAK; f++) {
                    walk(readAhead, frame);
                }
                // trusted on this thread
                Assert.assertEquals(0, walk(readAhead, frame));
                Assert.assertEquals(2 * TRUST_STREAK, ff.residencyChecks);
                Assert.assertEquals(2, ff.faultReads);
                onAnotherThread(() -> {
                    for (int f = 0; f < TRUST_STREAK; f++) {
                        Assert.assertEquals(0, walk(readAhead, frame));
                        Assert.assertEquals(2 * TRUST_STREAK + 2 * (f + 1), ff.residencyChecks);
                    }
                    // trusted on the other thread, after a streak no longer than the first
                    Assert.assertEquals(0, walk(readAhead, frame));
                    Assert.assertEquals(4 * TRUST_STREAK, ff.residencyChecks);
                });
                // the faults of the thread the stream trusted are not this thread's
                Assert.assertEquals(4, ff.faultReads);
                Assert.assertEquals(0, walk(readAhead, frame));
                Assert.assertEquals(4 * TRUST_STREAK + 2, ff.residencyChecks);
                Assert.assertEquals(4, ff.faultReads);
            }
        });
    }

    @Test
    public void testTrustSurvivesAParkInsideAFrame() throws Exception {
        // A stream parks between batches, which can fall between two trusted windows of a frame:
        // the stream that resumes on another thread trusts the rest of the frame, and the frames
        // after it, without a check. A read from storage after it resumed still ends the trust.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = new TestFrame(new int[]{ColumnType.LONG, ColumnType.DOUBLE}, false, 0, 20_000)) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkUntilTrusting(readAhead, ff, frame, frame.rows);
                walk(readAhead, frame);
                final int checks = ff.residencyChecks;
                final int faultReads = ff.faultReads;
                readAhead.ofFrame(frame, frame.rows);
                // the trusted window of rows [11,808, 20,000), then a park after the first slice
                Assert.assertEquals(0, readAhead.advise(frame.rows - SLICE_ROWS, 0));
                readAhead.park();
                Assert.assertEquals(faultReads + 2, ff.faultReads);
                // the other thread has read from storage for other work
                ff.majorFaults = 3;
                onAnotherThread(() -> {
                    readAhead.resume();
                    for (long emitted = SLICE_ROWS; emitted < frame.rows; emitted += SLICE_ROWS) {
                        Assert.assertEquals(0, readAhead.advise(Math.max(0, frame.rows - emitted - SLICE_ROWS), 0));
                    }
                    // the faults read at the resume, and before the windows of rows [3,616, 11,808) and [0, 3,616)
                    Assert.assertEquals(faultReads + 5, ff.faultReads);
                    Assert.assertEquals(0, walk(readAhead, frame));
                    Assert.assertEquals(faultReads + 8, ff.faultReads);
                    Assert.assertEquals(checks, ff.residencyChecks);
                    // the walk of that frame read from storage: the stream checks its next window
                    ff.majorFaults++;
                    Assert.assertEquals(0, walk(readAhead, frame));
                    Assert.assertTrue(ff.residencyChecks > checks);
                });
            }
        });
    }

    @Test
    public void testTrustSurvivesAParkWhenTheFiberMovesCarrier() throws Exception {
        // A query fiber whose stream parks before the fiber yields keeps the trust on whichever
        // carrier the fiber resumes: resume() reads the faults of the carrier that runs it, which
        // CarrierLocal names whatever Thread compiled code still holds after the yield. Both
        // carriers stay bound throughout, as the workers of a pool do.
        TestUtils.assertMemoryLeak(() -> {
            final ExecutorService first = newCarrier();
            final ExecutorService second = newCarrier();
            final FiberRuntime runtime = new FiberRuntime(1, 1);
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                // the carrier of each stretch the fiber runs between two yields
                final IntList stretchCarriers = new IntList();
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final FiberTask stream = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        failure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        stretchCarriers.add(CarrierIdentity.current());
                        walkUntilTrusted(readAhead, ff, frame);
                        for (int move = 0; move < 2; move++) {
                            readAhead.park();
                            yieldAndRecordCarrier(stretchCarriers);
                            readAhead.resume();
                            // trusted on the carrier the fiber resumed on: the faults read at the
                            // park, at the resume and before the frame, and no check
                            Assert.assertEquals(0, walk(readAhead, frame));
                            Assert.assertEquals(5 + 3 * move, ff.faultReads);
                            Assert.assertEquals(2 * TRUST_STREAK, ff.residencyChecks);
                        }
                        return true;
                    }
                };
                Assert.assertEquals(LaunchResult.LAUNCHED, runOn(first, () -> runtime.launch(stream)));
                // each drain runs the fiber from where it yielded last to its next yield
                for (ExecutorService carrier : new ExecutorService[]{first, second, first}) {
                    final int drained = runOn(carrier, () -> runtime.drain(1));
                    if (failure.get() != null) {
                        throw new AssertionError(failure.get());
                    }
                    Assert.assertEquals(1, drained);
                }
                Assert.assertTrue(stream.isDone());
                final int firstId = runOn(first, CarrierIdentity::current);
                final int secondId = runOn(second, CarrierIdentity::current);
                Assert.assertNotEquals(firstId, secondId);
                Assert.assertEquals("[" + firstId + ',' + secondId + ',' + firstId + ']', stretchCarriers.toString());
            } finally {
                try {
                    close(runtime);
                } finally {
                    stop(first);
                    stop(second);
                }
            }
        });
    }

    @Test
    public void testTrustSurvivesParks() throws Exception {
        // A stream that waits for its client parks on the thread that ran it and resumes on any
        // worker: park() compares the major faults of the thread it leaves, and resume() counts
        // those of the thread it resumes on from there. The stream trusts on across the moves and
        // checks no frame after them, whatever faults the thread it resumes on took for other
        // work, before the stream came or while it was parked. A read from storage after the
        // stream resumed still ends the trust.
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkUntilTrusted(readAhead, ff, frame);
                readAhead.park();
                Assert.assertEquals(3, ff.faultReads);
                // the other thread has read from storage for other work
                ff.majorFaults = 7;
                onAnotherThread(() -> {
                    readAhead.resume();
                    Assert.assertEquals(4, ff.faultReads);
                    for (int f = 0; f < TRUST_STREAK; f++) {
                        Assert.assertEquals(0, walk(readAhead, frame));
                    }
                    // trusted throughout: the faults read before each frame, and no check
                    Assert.assertEquals(4 + TRUST_STREAK, ff.faultReads);
                    Assert.assertEquals(2 * TRUST_STREAK, ff.residencyChecks);
                    readAhead.park();
                    Assert.assertEquals(5 + TRUST_STREAK, ff.faultReads);
                });
                // this thread read from storage for other connections while the stream ran elsewhere
                ff.majorFaults = 12;
                readAhead.resume();
                Assert.assertEquals(0, walk(readAhead, frame));
                Assert.assertEquals(7 + TRUST_STREAK, ff.faultReads);
                // and while the stream was parked on it
                readAhead.park();
                ff.majorFaults = 15;
                readAhead.resume();
                Assert.assertEquals(0, walk(readAhead, frame));
                Assert.assertEquals(10 + TRUST_STREAK, ff.faultReads);
                Assert.assertEquals(2 * TRUST_STREAK, ff.residencyChecks);
                // the walk of that frame read from storage: the stream checks the next one
                ff.majorFaults++;
                Assert.assertEquals(0, walk(readAhead, frame));
                Assert.assertEquals(2 * TRUST_STREAK + 2, ff.residencyChecks);
            }
        });
    }

    @Test
    public void testTrustedWindowsAreReadForward() throws Exception {
        // Before its walk reads a trusted window down, the stream reads every range of it
        // forward: values of a fixed-size column, aux entries and data of a var-size one. Column
        // tops, empty ranges and values inline in their aux entries leave nothing to read.
        TestUtils.assertMemoryLeak(() -> {
            try (
                    MemoryCARWImpl longs = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl vcAux = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl vcData = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl inlineAux = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl inlineData = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
            ) {
                final int rows = 1_000;
                for (int r = 0; r < rows; r++) {
                    longs.putLong(r);
                    VarcharTypeDriver.appendValue(vcAux, vcData, new Utf8String("a varchar too long to inline " + r));
                    VarcharTypeDriver.appendValue(inlineAux, inlineData, new Utf8String("v" + (r % 10)));
                }
                final GenericRecordMetadata metadata = metadata(new int[]{ColumnType.LONG, ColumnType.VARCHAR, ColumnType.VARCHAR});
                final AddressedFrame frame = new AddressedFrame(3, rows);
                frame.set(0, longs.addressOf(0), 8L * rows, 0, 0);
                setVarSizeColumn(frame, 1, VarcharTypeDriver.INSTANCE, vcAux, vcData, 0, rows);
                setVarSizeColumn(frame, 2, VarcharTypeDriver.INSTANCE, inlineAux, inlineData, 0, rows);
                Assert.assertEquals(0, frame.getPageAddress(2));
                final long dataSize = frame.getPageSize(1);
                Assert.assertTrue(dataSize > 0);

                RecordingFacade ff = trustedFrameReads(frame, metadata);
                ff.assertTrustedTiles("values", longs.addressOf(0), longs.addressOf(8L * rows));
                ff.assertTrustedTiles("aux entries", vcAux.addressOf(0), vcAux.addressOf(16L * rows));
                ff.assertTrustedTiles("data", vcData.addressOf(0), vcData.addressOf(dataSize));
                ff.assertTrustedTiles("inline aux entries", inlineAux.addressOf(0), inlineAux.addressOf(16L * rows));
                Assert.assertEquals(4, ff.trustedReadCount());

                // a column top, or a published address with no bytes, publishes no range
                frame.set(0, 0, 8L * rows, 0, 0);
                ff = trustedFrameReads(frame, metadata);
                Assert.assertEquals(3, ff.trustedReadCount());
                Assert.assertEquals(16L * rows + dataSize + 16L * rows, ff.trustedReadBytes());
                frame.set(0, longs.addressOf(0), 0, 0, 0);
                ff = trustedFrameReads(frame, metadata);
                Assert.assertEquals(3, ff.trustedReadCount());
                Assert.assertEquals(0, ff.trustedCoveredWithin(longs.addressOf(0), longs.addressOf(8L * rows)));
                // a var-size column top, and data that sits in an empty extent
                frame.set(0, longs.addressOf(0), 8L * rows, 0, 0);
                frame.set(1, 0, 0, 0, 0);
                ff = trustedFrameReads(frame, metadata);
                Assert.assertEquals(2, ff.trustedReadCount());
                Assert.assertEquals(8L * rows + 16L * rows, ff.trustedReadBytes());
                frame.set(1, vcData.addressOf(0), 0, vcAux.addressOf(0), 16L * rows);
                ff = trustedFrameReads(frame, metadata);
                Assert.assertEquals(3, ff.trustedReadCount());
                Assert.assertEquals(0, ff.trustedCoveredWithin(vcData.addressOf(0), vcData.addressOf(dataSize)));
                // data whose aux entries the frame publishes an address but no bytes for: nothing tells its rows apart
                frame.set(1, vcData.addressOf(0), dataSize, vcAux.addressOf(0), 0);
                ff = trustedFrameReads(frame, metadata);
                Assert.assertEquals(2, ff.trustedReadCount());
                Assert.assertEquals(8L * rows + 16L * rows, ff.trustedReadBytes());
            }
        });
    }

    @Test
    public void testTrustedWindowsReadNothingOutsideThePublishedExtents() throws Exception {
        // A frame source that publishes fewer bytes than the frame's rows take cannot steer the
        // reads of trusted windows out of bounds: they read the published bytes the rows cover,
        // once, and nothing else. Aux entries that do not tell where the data of their rows
        // starts keep the windows that hold those rows from being trusted, so the stream checks
        // them as before.
        TestUtils.assertMemoryLeak(() -> {
            final int rows = 40_000;
            final int[] types = {ColumnType.LONG, ColumnType.VARCHAR, ColumnType.VARCHAR, ColumnType.VARCHAR};
            try (
                    MemoryCARWImpl longs = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl inlineAux = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl inlineData = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl emptyAux = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl emptyData = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl vcAux = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl vcData = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
            ) {
                longs.jumpTo(8 * 100);
                for (int r = 0; r < rows; r++) {
                    VarcharTypeDriver.appendValue(inlineAux, inlineData, new Utf8String("v" + (r % 10)));
                    VarcharTypeDriver.appendValue(emptyAux, emptyData, new Utf8String("a varchar too long to inline " + r));
                    VarcharTypeDriver.appendValue(vcAux, vcData, new Utf8String("a varchar too long to inline " + r));
                }
                final AddressedFrame frame = new AddressedFrame(types.length, rows);
                // values of the first 100 rows only
                frame.set(0, longs.addressOf(0), 8L * 100, 0, 0);
                // inline values whose aux entries the frame publishes for the first 10 rows only
                frame.set(1, 0, 0, inlineAux.addressOf(0), 16L * 10);
                // a data address with an empty data extent
                frame.set(2, emptyData.addressOf(0), 0, emptyAux.addressOf(0), 16L * rows);
                setVarSizeColumn(frame, 3, VarcharTypeDriver.INSTANCE, vcAux, vcData, 0, rows);
                final long dataSize = frame.getPageSize(3);

                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(metadata(types));
                walkUntilTrusting(readAhead, ff, frame, rows);
                walk(readAhead, frame, rows);
                ff.clear();
                final int checks = ff.residencyChecks;
                Assert.assertEquals(0, walk(readAhead, frame, rows));
                Assert.assertEquals(checks, ff.residencyChecks);
                ff.assertWithinExtents("short extents", frame);
                ff.assertTrustedTiles("values", longs.addressOf(0), longs.addressOf(8L * 100));
                ff.assertTrustedTiles("inline aux entries", inlineAux.addressOf(0), inlineAux.addressOf(16L * 10));
                // the empty data extent publishes no data to read, though its aux entries tell where it would sit
                ff.assertTrustedTiles("aux entries over an empty data extent", emptyAux.addressOf(0), emptyAux.addressOf(16L * rows));
                Assert.assertEquals(0, ff.trustedCoveredWithin(emptyData.addressOf(0), emptyData.addressOf(emptyData.getAppendOffset())));
                ff.assertTrustedTiles("aux entries", vcAux.addressOf(0), vcAux.addressOf(16L * rows));
                ff.assertTrustedTiles("data", vcData.addressOf(0), vcData.addressOf(dataSize));
                Assert.assertEquals(
                        8L * 100 + 16L * 10 + 2 * 16L * rows + dataSize,
                        ff.trustedReadBytes()
                );
                Assert.assertTrue(ff.trustedReadMaxLength() <= QwpBackwardReadAhead.SMALL_FRAME_RANGE_BYTES);
            }

            // aux entries of the upper half of the rows point past the data extent: the stream
            // checks the windows that start or end in that half, and trusts windows below it
            try (SyntheticFrame frame = new SyntheticFrame(new int[]{ColumnType.LONG, ColumnType.VARCHAR}, 20_000)) {
                final long dataSize = 20_000L * 100;
                frame.offsets(1, dataSize, r -> r < 10_000 ? r * 100 : dataSize + 1_000_000);
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkUntilTrusting(readAhead, ff, frame, frame.rows);
                ff.clear();
                final int checks = ff.residencyChecks;
                Assert.assertEquals(0, walk(readAhead, frame, frame.rows));
                Assert.assertTrue(ff.residencyChecks > checks);
                Assert.assertTrue(ff.trustedReadCount() > 0);
                ff.assertWithinExtents("aux entries that point away", frame);
                // trusted windows read data of the lower half of the rows only, whose aux entries tell where it starts
                final long data = frame.getPageAddress(1);
                final long dataRead = ff.trustedCoveredWithin(data, data + dataSize);
                Assert.assertTrue(dataRead > 0);
                Assert.assertEquals(dataRead, ff.trustedCoveredWithin(data, data + 10_000L * 100));
            }

            // data without aux entries to tell its rows apart, with no aux address or one with no
            // bytes: trusted windows read none of it, and fit to the LONG values only
            try (SyntheticFrame frame = new SyntheticFrame(new int[]{ColumnType.LONG, ColumnType.VARCHAR, ColumnType.VARCHAR}, 20_000)) {
                final long dataSize = 20_000L * 3_000;
                frame.dataWithoutAux(1, dataSize, false);
                frame.dataWithoutAux(2, dataSize, true);
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkUntilTrusting(readAhead, ff, frame, frame.rows);
                walk(readAhead, frame, frame.rows);
                ff.clear();
                final int faultReads = ff.faultReads;
                Assert.assertEquals(0, walk(readAhead, frame, frame.rows));
                // windows of 8,192, 8,192 and 3,616 rows of LONG values
                Assert.assertEquals(faultReads + 3, ff.faultReads);
                Assert.assertEquals(3, ff.trustedReadCount());
                ff.assertTrustedTiles("values", frame.getPageAddress(0), frame.getPageAddress(0) + 8L * 20_000);
                ff.assertWithinExtents("data without aux entries", frame);
            }

            // rows that hold no data, NULLs at the bottom of the frame: the window that holds only
            // them reads aux entries and values, and no data
            try (SyntheticFrame frame = new SyntheticFrame(new int[]{ColumnType.LONG, ColumnType.VARCHAR}, 10_000)) {
                frame.values(1, 0, r -> r < 5_000 ? 0 : 10);
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkUntilTrusting(readAhead, ff, frame, frame.rows);
                walk(readAhead, frame, frame.rows);
                ff.clear();
                Assert.assertEquals(0, walk(readAhead, frame, frame.rows));
                // windows of rows [5,904, 10,000), [1,808, 5,904) and [0, 1,808): a read of the LONG
                // values and the aux entries each, and of the data of the two windows that hold any
                Assert.assertEquals(3 + 3 + 2, ff.trustedReadCount());
                final long data = frame.getPageAddress(1);
                ff.assertTrustedTiles("data", data, data + 5_000L * 10);
                ff.assertTrustedTiles("aux entries", frame.getAuxPageAddress(1), frame.getAuxPageAddress(1) + 16L * 10_000);
                ff.assertTrustedTiles("values", frame.getPageAddress(0), frame.getPageAddress(0) + 8L * 10_000);
            }
        });
    }

    @Test
    public void testTrustedWindowsStayWithinTheCap() throws Exception {
        // Trusted windows take at most SMALL_FRAME_RANGE_BYTES of any range: as many rows as fit
        // the widest value, a LONG256 here, and fewer where the data of a var-size column would
        // take more. A model of that rule predicts how many windows a frame takes, and the reads
        // cover every byte of every range once.
        TestUtils.assertMemoryLeak(() -> {
            final int[] fixedTypes = {ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.UUID, ColumnType.LONG256};
            try (TestFrame frame = new TestFrame(fixedTypes, true, 0, 40_000)) {
                final long cap = QwpBackwardReadAhead.SMALL_FRAME_RANGE_BYTES;
                final long capRows = cap / 32;
                // the model: each window ends where the one above it starts, and starts as low as
                // the cap allows; the walk's slices hold fewer rows than any window
                int windows = 0;
                for (long rowHi = frame.rows; rowHi > 0; windows++) {
                    long rowLo = Math.max(0, rowHi - capRows);
                    while (varDataBytes(frame, rowLo, rowHi) > cap) {
                        rowLo++;
                    }
                    rowHi = rowLo;
                }
                Assert.assertTrue("windows=" + windows, windows > frame.rows / capRows + 1);
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkUntilTrusting(readAhead, ff, frame, frame.rows);
                walk(readAhead, frame);
                ff.clear();
                final int checks = ff.residencyChecks;
                final int faultReads = ff.faultReads;
                Assert.assertEquals(0, walk(readAhead, frame));
                Assert.assertEquals(checks, ff.residencyChecks);
                Assert.assertEquals(0, ff.requestCount());
                Assert.assertEquals(windows, ff.faultReads - faultReads);
                Assert.assertTrue(ff.trustedReadMaxLength() <= cap);
                for (int ci = 0; ci < frame.getColumnCount(); ci++) {
                    final long[] range = frame.rowRange(ci, 0, frame.rows);
                    if (range[1] > range[0]) {
                        ff.assertTrustedTiles("column " + ci, range[0], range[1]);
                    }
                    if (frame.isVarSize(ci)) {
                        final long[] dataRange = frame.dataRange(ci, 0, frame.rows);
                        if (dataRange[1] > dataRange[0]) {
                            ff.assertTrustedTiles("data of column " + ci, dataRange[0], dataRange[1]);
                        }
                    }
                }
                ff.assertWithinExtents("trusted windows", frame);
            }
        });
    }

    @Test
    public void testUnpairedParksAndResumes() throws Exception {
        // A second park() before resume() reads no faults: the stream has compared them, and has
        // not run since. resume() reads faults only after park(): on the thread it trusts, the
        // stream trusts on, and a stream that moved without parking cannot tell what it read on
        // the thread it left, so it checks its next frame, as it would without resume().
        TestUtils.assertMemoryLeak(() -> {
            try (TestFrame frame = smallFrame()) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkUntilTrusted(readAhead, ff, frame);
                readAhead.park();
                readAhead.park();
                Assert.assertEquals(3, ff.faultReads);
                readAhead.resume();
                readAhead.resume();
                Assert.assertEquals(4, ff.faultReads);
                Assert.assertEquals(0, walk(readAhead, frame));
                Assert.assertEquals(5, ff.faultReads);
                Assert.assertEquals(2 * TRUST_STREAK, ff.residencyChecks);
                onAnotherThread(() -> {
                    readAhead.resume();
                    Assert.assertEquals(5, ff.faultReads);
                    Assert.assertEquals(0, walk(readAhead, frame));
                    Assert.assertEquals(2 * TRUST_STREAK + 2, ff.residencyChecks);
                });
            }
        });
    }

    @Test
    public void testWideFrameAdviceKeepsPerColumnRequestSize() throws Exception {
        // Wide tables scale the byte cap with the published range count on both paths:
        // - Linux MADV_WILLNEED (> 128 ranges): snaps to power-of-two rows in [128 KiB, 256 KiB)
        //   per range so each column keeps a full 128 KiB request without runt splits.
        // - Non-Linux touchPages (> 64 ranges): keeps 256 KiB per range (up to
        //   MAX_TOUCH_WINDOW_ROWS) so OS clustered paging stays large across wide schemas.
        // Column tops publish no ranges and must not inflate the range count on either path.
        TestUtils.assertMemoryLeak(() -> {
            final long rows = 100_000;
            final int[] longCols = new int[1_001];
            longCols[0] = ColumnType.TIMESTAMP;
            Arrays.fill(longCols, 1, longCols.length, ColumnType.LONG);

            // Linux MADV_WILLNEED: 1,001 columns -> 16,384-row windows (128 KiB per column),
            // 7 windows (6 full + 1 tail of 1,696 rows) instead of 48 windows of 16.7 KB.
            final AddressedFrame frame = fixedAddressedFrame(longCols, rows);
            final RecordingFacade linuxFf = new RecordingFacade(true);
            final LongList linuxWindows = walkFixedWindows(frame, longCols, linuxFf);
            Assert.assertEquals(7, linuxWindows.size());
            for (int w = 0; w < 6; w++) {
                Assert.assertEquals(QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, linuxWindows.getQuick(w));
            }
            Assert.assertEquals(rows - 6 * QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, linuxWindows.getQuick(6));
            Assert.assertEquals(7 * longCols.length, linuxFf.requestCount());
            Assert.assertEquals(rows * 8L * longCols.length, linuxFf.requestedBytes());
            linuxFf.assertWithinExtents("wide linux", frame);
            assertFixedFrameTiled(frame, linuxFf);

            // Non-Linux touch path: 1,001 columns -> 16,384 (128 KiB/col for batch 1), then
            // doubles to 32,768 (256 KiB/col) -> 4 windows instead of 48 windows of 16.4 KiB.
            final RecordingFacade touchFf = new RecordingFacade(false);
            final LongList touchWindows = walkFixedWindows(frame, longCols, touchFf);
            Assert.assertEquals(4, touchWindows.size());
            Assert.assertEquals(16_384, touchWindows.getQuick(0));
            Assert.assertEquals(32_768, touchWindows.getQuick(1));
            Assert.assertEquals(32_768, touchWindows.getQuick(2));
            Assert.assertEquals(rows - 16_384 - 2 * 32_768, touchWindows.getQuick(3));
            Assert.assertEquals(4 * longCols.length, touchFf.requestCount());
            assertFixedFrameTiled(frame, touchFf);

            // Non-Linux touch path on 301 LONGs, 200,000 rows: 16,384 then 32,768 (256 KiB/col),
            // 7 windows instead of 30 windows of 54 KiB.
            final int[] cols301 = new int[301];
            cols301[0] = ColumnType.TIMESTAMP;
            Arrays.fill(cols301, 1, cols301.length, ColumnType.LONG);
            final AddressedFrame frame301 = fixedAddressedFrame(cols301, 200_000);
            final RecordingFacade touch301Ff = new RecordingFacade(false);
            final LongList touch301Windows = walkFixedWindows(frame301, cols301, touch301Ff);
            Assert.assertEquals(7, touch301Windows.size());
            Assert.assertEquals(16_384, touch301Windows.getQuick(0));
            for (int w = 1; w < 6; w++) {
                Assert.assertEquals(32_768, touch301Windows.getQuick(w));
            }
            Assert.assertEquals(200_000 - 16_384 - 5 * 32_768, touch301Windows.getQuick(6));
            assertFixedFrameTiled(frame301, touch301Ff);

            // Continuous across the 128 -> 129 range threshold on Linux: both use 16,384-row windows.
            for (int cols : new int[]{128, 129}) {
                final int[] types = new int[cols];
                Arrays.fill(types, ColumnType.LONG);
                final AddressedFrame boundaryFrame = fixedAddressedFrame(types, rows);
                final RecordingFacade ff = new RecordingFacade(true);
                final LongList windows = walkFixedWindows(boundaryFrame, types, ff);
                Assert.assertEquals("cols=" + cols, 7, windows.size());
                Assert.assertEquals("cols=" + cols, QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, windows.getQuick(0));
                Assert.assertEquals("cols=" + cols, QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, windows.getQuick(1));
                assertFixedFrameTiled(boundaryFrame, ff);
            }

            // Continuous across the 64 -> 65 range threshold on non-Linux: both double to 32,768 rows.
            for (int cols : new int[]{64, 65}) {
                final int[] types = new int[cols];
                Arrays.fill(types, ColumnType.LONG);
                final AddressedFrame boundaryFrame = fixedAddressedFrame(types, rows);
                final RecordingFacade ff = new RecordingFacade(false);
                final LongList windows = walkFixedWindows(boundaryFrame, types, ff);
                Assert.assertEquals("cols=" + cols, 4, windows.size());
                Assert.assertEquals("cols=" + cols, 16_384, windows.getQuick(0));
                Assert.assertEquals("cols=" + cols, 32_768, windows.getQuick(1));
                assertFixedFrameTiled(boundaryFrame, ff);
            }

            // Column tops (address == 0) publish no ranges and must not trigger wide-window scaling.
            final int[] sparseTypes = new int[240];
            Arrays.fill(sparseTypes, ColumnType.LONG);
            final AddressedFrame sparseFrame = new AddressedFrame(sparseTypes.length, 200_000);
            for (int ci = 0; ci < 40; ci++) {
                sparseFrame.set(ci, (ci + 1L) << 30, 8L * 200_000, 0, 0);
            }
            final long narrowCap = QwpBackwardReadAhead.MAX_WINDOW_BYTES / (40L * 8);
            for (boolean isWillNeed : new boolean[]{true, false}) {
                final RecordingFacade sparseFf = new RecordingFacade(isWillNeed);
                final LongList sparseWindows = walkFixedWindows(sparseFrame, sparseTypes, sparseFf);
                // 16,384 -> 32,768 -> 52,428 -> 52,428 -> 45,992 (same as 40 published columns)
                Assert.assertEquals("isWillNeed=" + isWillNeed, narrowCap, sparseWindows.getQuick(2));
                for (int ci = 0; ci < 40; ci++) {
                    sparseFf.assertTiles("col " + ci, sparseFrame.getPageAddress(ci), sparseFrame.getPageAddress(ci) + sparseFrame.getPageSize(ci));
                }
            }
        });
    }

    @Test
    public void testWideFrameCapBoundsExtremeColumnCount() throws Exception {
        // MAX_WIDE_WINDOW_BYTES bounds in-flight read-ahead on extreme column counts on both
        // paths while keeping up to ~4,095 8-byte columns at 128 KiB on Linux and up to ~2,048
        // 8-byte columns at 256 KiB on non-Linux.
        TestUtils.assertMemoryLeak(() -> {
            final long rows = 100_000;
            // 4,001 LONGs on Linux: 16,384 rows = 500.1 MiB <= MAX_WIDE_WINDOW_BYTES (512 MiB)
            final int[] fourK = new int[4_001];
            Arrays.fill(fourK, ColumnType.LONG);
            final AddressedFrame fourKFrame = fixedAddressedFrame(fourK, rows);
            final RecordingFacade fourKFf = new RecordingFacade(true);
            final LongList fourKWindows = walkFixedWindows(fourKFrame, fourK, fourKFf);
            Assert.assertEquals(7, fourKWindows.size());
            Assert.assertEquals(QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, fourKWindows.getQuick(0));
            Assert.assertEquals(QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, fourKWindows.getQuick(1));
            Assert.assertEquals(rows * 8L * fourK.length, fourKFf.requestedBytes());

            // 4,001 LONGs on non-Linux: capped at MAX_WIDE_WINDOW_BYTES -> 16,773 rows/window
            final RecordingFacade fourKTouchFf = new RecordingFacade(false);
            final LongList fourKTouchWindows = walkFixedWindows(fourKFrame, fourK, fourKTouchFf);
            final long expectedFourKTouchRows = QwpBackwardReadAhead.MAX_WIDE_WINDOW_BYTES / (8L * fourK.length);
            Assert.assertEquals(QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, fourKTouchWindows.getQuick(0));
            Assert.assertEquals(expectedFourKTouchRows, fourKTouchWindows.getQuick(1));
            for (int w = 0, n = fourKTouchWindows.size(); w < n; w++) {
                Assert.assertTrue(fourKTouchWindows.getQuick(w) * 8L * fourK.length <= QwpBackwardReadAhead.MAX_WIDE_WINDOW_BYTES);
            }
            Assert.assertEquals(rows * 8L * fourK.length, fourKTouchFf.requestedBytes());

            // 8,001 LONGs on Linux: capped at MAX_WIDE_WINDOW_BYTES -> snaps to 8,192 rows (64 KiB/col)
            final int[] eightK = new int[8_001];
            Arrays.fill(eightK, ColumnType.LONG);
            final AddressedFrame eightKFrame = fixedAddressedFrame(eightK, rows);
            final RecordingFacade eightKFf = new RecordingFacade(true);
            final LongList eightKWindows = walkFixedWindows(eightKFrame, eightK, eightKFf);
            Assert.assertEquals(13, eightKWindows.size());
            for (int w = 0; w < 12; w++) {
                Assert.assertEquals(8_192, eightKWindows.getQuick(w));
                Assert.assertTrue(eightKWindows.getQuick(w) * 8L * eightK.length <= QwpBackwardReadAhead.MAX_WIDE_WINDOW_BYTES);
            }
            Assert.assertEquals(rows - 12 * 8_192L, eightKWindows.getQuick(12));
            Assert.assertEquals(rows * 8L * eightK.length, eightKFf.requestedBytes());
        });
    }

    @Test
    public void testWideFrameMixedFixedWidthsStayPowerOfTwo() throws Exception {
        // Mixed fixed-width wide tables snap to a power-of-two row count so power-of-two column
        // widths hit exact multiples of Files.MADV_WILLNEED_REQUEST_SIZE (128 KiB) with no runt
        // splits, and a single wide column does not shrink the window for all other columns.
        TestUtils.assertMemoryLeak(() -> {
            final long rows = 100_000;

            // 100 INT (4 B) + 900 LONG (8 B): first window 16,384, next windows double to 32,768
            // (256 KiB per LONG, 128 KiB per INT) instead of 17,246 (128 KiB + 6.7 KiB runt split).
            final int[] mixed = new int[1_000];
            Arrays.fill(mixed, 0, 100, ColumnType.INT);
            Arrays.fill(mixed, 100, 1_000, ColumnType.LONG);
            final AddressedFrame mixedFrame = fixedAddressedFrame(mixed, rows);
            final RecordingFacade mixedFf = new RecordingFacade(true);
            final LongList mixedWindows = walkFixedWindows(mixedFrame, mixed, mixedFf);
            Assert.assertEquals(4, mixedWindows.size());
            Assert.assertEquals(16_384, mixedWindows.getQuick(0));
            Assert.assertEquals(32_768, mixedWindows.getQuick(1));
            Assert.assertEquals(32_768, mixedWindows.getQuick(2));
            Assert.assertEquals(rows - 16_384 - 2 * 32_768, mixedWindows.getQuick(3));
            Assert.assertEquals(0, (mixedWindows.getQuick(1) * 8L) % Files.MADV_WILLNEED_REQUEST_SIZE);
            Assert.assertEquals(0, (mixedWindows.getQuick(1) * 4L) % Files.MADV_WILLNEED_REQUEST_SIZE);
            assertFixedFrameTiled(mixedFrame, mixedFf);

            // A single wider column (UUID 16 B or LONG256 32 B) next to 1,000 LONGs must keep
            // 16,384-row windows (128 KiB per LONG) rather than shrinking to 8,192 or 4,096.
            for (int wideType : new int[]{ColumnType.UUID, ColumnType.LONG256}) {
                final int[] oneWide = new int[1_001];
                oneWide[0] = wideType;
                Arrays.fill(oneWide, 1, oneWide.length, ColumnType.LONG);
                final AddressedFrame oneWideFrame = fixedAddressedFrame(oneWide, rows);
                final RecordingFacade ff = new RecordingFacade(true);
                final LongList windows = walkFixedWindows(oneWideFrame, oneWide, ff);
                Assert.assertEquals("type=" + ColumnType.nameOf(wideType), 7, windows.size());
                Assert.assertEquals(16_384, windows.getQuick(0));
                Assert.assertEquals(16_384, windows.getQuick(1));
                assertFixedFrameTiled(oneWideFrame, ff);
            }
        });
    }

    @Test
    public void testWideFrameVarSizeUsesWideCapAndFitsLongValues() throws Exception {
        // Wide tables with var-size columns count both aux and data ranges (70 LONG + 40 VARCHAR
        // = 150 ranges > 128 -> 37.5 MiB cap on Linux), keep 16,384-row windows over short values,
        // and still binary-search down to fitWindow() over medium or burst long values.
        TestUtils.assertMemoryLeak(() -> {
            final int rows = 40_000;
            final int[] types = new int[110];
            Arrays.fill(types, 0, 70, ColumnType.LONG);
            Arrays.fill(types, 70, 110, ColumnType.VARCHAR);
            final long expectedWideCap = 150L * 2L * Files.MADV_WILLNEED_REQUEST_SIZE;

            // Short values (20 B): 16,384 rows take ~32 MiB <= 37.5 MiB, so windows stay 16,384.
            try (SyntheticFrame frame = new SyntheticFrame(types, rows)) {
                for (int ci = 70; ci < 110; ci++) {
                    frame.values(ci, 0, r -> 20);
                }
                final RecordingFacade ff = new RecordingFacade(true);
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                readAhead.ofFrame(frame, rows);
                final long longs = frame.getPageAddress(0);
                long advisedLo = rows;
                final LongList windows = new LongList();
                for (long emitted = 0; emitted < rows; emitted += SLICE_ROWS) {
                    final long hi = rows - emitted;
                    final long lo = Math.max(0, hi - SLICE_ROWS);
                    advise(readAhead, ff, lo);
                    final long windowLo = (ff.lowestWithin(longs, longs + 8L * rows) - longs) / 8;
                    if (windowLo < advisedLo) {
                        windows.add(advisedLo - windowLo);
                        advisedLo = windowLo;
                    }
                    frame.assertCovered("short wide var-size", ff, lo, hi);
                }
                Assert.assertEquals(3, windows.size());
                Assert.assertEquals(16_384, windows.getQuick(0));
                Assert.assertEquals(16_384, windows.getQuick(1));
                Assert.assertEquals(rows - 2 * 16_384, windows.getQuick(2));
                frame.assertTiled("short wide var-size", ff);
                ff.assertWithinExtents("short wide var-size", frame);
            }

            // Medium values (600 B -> ~25.2 KB/row) with a 40 KB burst: fitWindow trims windows to
            // stay within the wide cap (or one slice over the burst), tiling every byte once.
            try (SyntheticFrame frame = new SyntheticFrame(types, rows)) {
                for (int ci = 70; ci < 110; ci++) {
                    frame.values(ci, 0, r -> r >= 15_000 && r < 17_000 ? 40_000 : 600);
                }
                final RecordingFacade ff = new RecordingFacade(true);
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                readAhead.ofFrame(frame, rows);
                final long longs = frame.getPageAddress(0);
                long advisedLo = rows;
                int fitWindows = 0;
                int oneSliceOverCap = 0;
                for (long emitted = 0; emitted < rows; emitted += SLICE_ROWS) {
                    final long hi = rows - emitted;
                    final long lo = Math.max(0, hi - SLICE_ROWS);
                    advise(readAhead, ff, lo);
                    final long windowLo = (ff.lowestWithin(longs, longs + 8L * rows) - longs) / 8;
                    if (windowLo < advisedLo) {
                        final long windowRows = advisedLo - windowLo;
                        final long windowBytes = frame.bytesOfRows(windowLo, advisedLo);
                        final boolean isOneSlice = windowRows <= Math.max(SLICE_ROWS, advisedLo - lo);
                        Assert.assertTrue(
                                "window [" + windowLo + ", " + advisedLo + ") takes " + windowBytes + " > " + expectedWideCap,
                                windowBytes <= expectedWideCap || isOneSlice
                        );
                        if (windowBytes > expectedWideCap) {
                            oneSliceOverCap++;
                        } else if (windowRows < QwpBackwardReadAhead.INITIAL_WINDOW_ROWS && windowLo > 0) {
                            fitWindows++;
                        }
                        advisedLo = windowLo;
                    }
                    frame.assertCovered("long wide var-size", ff, lo, hi);
                }
                Assert.assertTrue("expected fitWindow to shrink medium windows", fitWindows > 0);
                Assert.assertTrue("expected burst to hit one-slice cap", oneSliceOverCap > 0);
                frame.assertTiled("long wide var-size", ff);
                ff.assertWithinExtents("long wide var-size", frame);
            }
        });
    }

    @Test
    public void testWideFramesInMemoryNeedNoChecksOnceTrusted() throws Exception {
        // Partitions of a few thousand rows of a wide table, here a LONG and 30 INTs over 9,000
        // rows, a 72,000-byte LONG range: the stream checks each such frame in one window, a check
        // a column, 31 a frame, until it trusts them; then it reads each in two windows of at most
        // 64 KiB a range, with a read of the faults of its thread each, and checks nothing.
        TestUtils.assertMemoryLeak(() -> {
            final int[] types = new int[31];
            types[0] = ColumnType.LONG;
            for (int i = 1; i < types.length; i++) {
                types[i] = ColumnType.INT;
            }
            try (TestFrame frame = new TestFrame(types, false, 0, 9_000)) {
                final RecordingFacade ff = new RecordingFacade(true);
                ff.isResident = true;
                final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                readAhead.of(frame.metadata());
                walkFirstFrame(readAhead, frame);
                for (int f = 0; f < TRUST_STREAK; f++) {
                    Assert.assertEquals(0, walk(readAhead, frame));
                    Assert.assertEquals(31 * (f + 1), ff.residencyChecks);
                }
                Assert.assertEquals(1, ff.faultReads);
                for (int f = 0; f < 10; f++) {
                    ff.clear();
                    Assert.assertEquals(0, walk(readAhead, frame));
                    // windows of rows [808, 9,000) and [0, 808)
                    Assert.assertEquals(2 + 2 * f, ff.faultReads - 1);
                    Assert.assertEquals(2 * 31, ff.trustedReadCount());
                    for (int ci = 0; ci < types.length; ci++) {
                        final long[] range = frame.rowRange(ci, 0, frame.rows);
                        ff.assertTrustedTiles("column " + ci, range[0], range[1]);
                    }
                }
                Assert.assertEquals(31 * TRUST_STREAK, ff.residencyChecks);
            }
        });
    }

    @Test
    public void testWideSmallFramesProbeAbortsMidFrameOnMajorFault() throws Exception {
        // When all three sentinels are in memory but an interior column takes a major fault during
        // the forward probe, the checkpoint aborts touchPages() and advises the remaining columns
        // asynchronously with MADV_WILLNEED, then enters cold back-off.
        TestUtils.assertMemoryLeak(() -> {
            final int cols = 200;
            final long rows = 500;
            final long colBytes = rows * 8L;
            final int[] types = new int[cols];
            Arrays.fill(types, ColumnType.LONG);
            final AddressedFrame frame = fixedAddressedFrame(types, rows);

            // Fault on interior column 40: caught at the touchedCols == 64 checkpoint (ci == 63).
            final RecordingFacade ff = new RecordingFacade(true);
            ff.isResident = true;
            ff.faultOnMissingTouch = true;
            ff.miss(frame.getPageAddress(40), frame.getPageAddress(40) + colBytes);
            final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
            readAhead.of(metadata(types));

            final long advised = walk(readAhead, frame, rows);
            Assert.assertEquals(3, ff.residencyChecks);
            // startFaults + checkpoints at touchedCols = 2, 4, 8, 16, 32, 64
            Assert.assertEquals(1 + 6, ff.faultReads);
            Assert.assertEquals(64, ff.trustedReadCount());
            Assert.assertEquals(cols - 64, ff.requestCount());
            Assert.assertEquals((cols - 64) * colBytes, advised);
            Assert.assertEquals(advised, ff.requestedBytes());
            ff.assertWithinExtents("mid-probe abort col 40", frame);
            for (int ci = 0; ci < cols; ci++) {
                final long lo = frame.getPageAddress(ci);
                Assert.assertEquals("col " + ci, colBytes, ff.anyCoveredWithin(lo, lo + colBytes));
            }
            // cold back-off armed (uncheckedWindows = 1): next frame goes out unchecked
            Assert.assertEquals(cols * colBytes, walk(readAhead, frame, rows));
            Assert.assertEquals(3, ff.residencyChecks);
            Assert.assertEquals(cols - 64 + cols, ff.requestCount());

            // Fault on column 1 (the 2nd published column): caught immediately at touchedCols == 2.
            final RecordingFacade earlyFf = new RecordingFacade(true);
            earlyFf.isResident = true;
            earlyFf.faultOnMissingTouch = true;
            earlyFf.miss(frame.getPageAddress(1), frame.getPageAddress(1) + colBytes);
            final QwpBackwardReadAhead earlyReadAhead = new QwpBackwardReadAhead(earlyFf);
            earlyReadAhead.of(metadata(types));
            final long earlyAdvised = walk(earlyReadAhead, frame, rows);
            Assert.assertEquals(3, earlyFf.residencyChecks);
            // startFaults + checkpoint at touchedCols == 2
            Assert.assertEquals(2, earlyFf.faultReads);
            Assert.assertEquals(2, earlyFf.trustedReadCount());
            Assert.assertEquals(cols - 2, earlyFf.requestCount());
            Assert.assertEquals((cols - 2) * colBytes, earlyAdvised);
        });
    }

    @Test
    public void testWideSmallFramesProbeColdAndPartialSentinels() throws Exception {
        // On cold or partially cached wide small frames, the three sentinel mincore(2) checks
        // detect missing pages with zero disk faults and immediately issue async MADV_WILLNEED
        // for all columns, keeping cold back-off and hot-head/cold-tail protection intact.
        TestUtils.assertMemoryLeak(() -> {
            final int cols = 200;
            final long rows = 500;
            final long colBytes = rows * 8L;
            final long frameBytes = cols * colBytes;
            final int[] types = new int[cols];
            Arrays.fill(types, ColumnType.LONG);
            final AddressedFrame frame = fixedAddressedFrame(types, rows);

            // 1. All cold across 20 frames: sentinel #1 misses in 1 mincore, 0 touchPages/faultReads;
            // cold back-off probes only frames 0, 2, 6 and 14 (4 mincore calls total).
            final RecordingFacade coldFf = new RecordingFacade(true);
            coldFf.isResident = false;
            final QwpBackwardReadAhead coldReadAhead = new QwpBackwardReadAhead(coldFf);
            coldReadAhead.of(metadata(types));
            for (int f = 0; f < 20; f++) {
                Assert.assertEquals(frameBytes, walk(coldReadAhead, frame, rows));
            }
            Assert.assertEquals(4, coldFf.residencyChecks);
            Assert.assertEquals(0, coldFf.faultReads);
            Assert.assertEquals(0, coldFf.trustedReadCount());
            Assert.assertEquals(20 * cols, coldFf.requestCount());

            // 2. Column 0 (ts) warm, remaining 199 columns cold: caught by last sentinel in 2 mincores.
            final RecordingFacade tsWarmFf = new RecordingFacade(true);
            tsWarmFf.isResident = true;
            for (int ci = 1; ci < cols; ci++) {
                tsWarmFf.miss(frame.getPageAddress(ci), frame.getPageAddress(ci) + colBytes);
            }
            final QwpBackwardReadAhead tsWarmReadAhead = new QwpBackwardReadAhead(tsWarmFf);
            tsWarmReadAhead.of(metadata(types));
            Assert.assertEquals(frameBytes, walk(tsWarmReadAhead, frame, rows));
            Assert.assertEquals(2, tsWarmFf.residencyChecks);
            Assert.assertEquals(0, tsWarmFf.faultReads);
            Assert.assertEquals(0, tsWarmFf.trustedReadCount());
            Assert.assertEquals(cols, tsWarmFf.requestCount());

            // 3. First and last columns warm, middle column cold: caught by middle sentinel in 3 mincores.
            final RecordingFacade endsWarmFf = new RecordingFacade(true);
            endsWarmFf.isResident = true;
            endsWarmFf.miss(frame.getPageAddress(99), frame.getPageAddress(99) + colBytes);
            final QwpBackwardReadAhead endsWarmReadAhead = new QwpBackwardReadAhead(endsWarmFf);
            endsWarmReadAhead.of(metadata(types));
            Assert.assertEquals(frameBytes, walk(endsWarmReadAhead, frame, rows));
            Assert.assertEquals(3, endsWarmFf.residencyChecks);
            Assert.assertEquals(0, endsWarmFf.faultReads);
            Assert.assertEquals(0, endsWarmFf.trustedReadCount());
            Assert.assertEquals(cols, endsWarmFf.requestCount());

            // 4. Hot-head / cold-tail (3 hot frames < TRUST_STREAK, then cold frames): cold transition
            // catches missing pages in 1 mincore with 0 touchPages on the cold frame.
            final RecordingFacade mixedFf = new RecordingFacade(true);
            mixedFf.isResident = true;
            final QwpBackwardReadAhead mixedReadAhead = new QwpBackwardReadAhead(mixedFf);
            mixedReadAhead.of(metadata(types));
            for (int f = 0; f < 3; f++) {
                Assert.assertEquals(0, walk(mixedReadAhead, frame, rows));
            }
            final int hotTouches = mixedFf.trustedReadCount();
            final int hotFaultReads = mixedFf.faultReads;
            Assert.assertEquals(9, mixedFf.residencyChecks);
            Assert.assertEquals(0, mixedFf.requestCount());
            mixedFf.isResident = false;
            Assert.assertEquals(frameBytes, walk(mixedReadAhead, frame, rows));
            Assert.assertEquals(10, mixedFf.residencyChecks);
            Assert.assertEquals(hotTouches, mixedFf.trustedReadCount());
            Assert.assertEquals(hotFaultReads, mixedFf.faultReads);
            Assert.assertEquals(cols, mixedFf.requestCount());
            // uncheckedWindows == 1: next cold frame skips even the sentinel check
            Assert.assertEquals(frameBytes, walk(mixedReadAhead, frame, rows));
            Assert.assertEquals(10, mixedFf.residencyChecks);
            Assert.assertEquals(2 * cols, mixedFf.requestCount());
        });
    }

    @Test
    public void testWideSmallFramesProbeResidentAndEarnTrust() throws Exception {
        // Cached wide small frames (> WIDE_PROBE_MIN_RANGES published ranges, all <=
        // SMALL_FRAME_RANGE_BYTES) probe three sentinel columns and touch forward with bounded
        // fault checkpoints instead of paying (1 + TRUST_STREAK) * ranges madvise/mincore calls,
        // then enter steady-state trusted mode (1 fault read per frame) after TRUST_STREAK frames.
        TestUtils.assertMemoryLeak(() -> {
            final int cols = 200;
            final long rows = 500;
            final long colBytes = rows * 8L;
            final int frames = 20;
            final int[] types = new int[cols];
            Arrays.fill(types, ColumnType.LONG);
            final AddressedFrame frame = fixedAddressedFrame(types, rows);

            final RecordingFacade ff = new RecordingFacade(true);
            ff.isResident = true;
            final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
            readAhead.of(metadata(types));
            final long sink = readAhead.getTouchSink();
            for (int f = 0; f < frames; f++) {
                Assert.assertEquals(0, walk(readAhead, frame, rows));
            }
            Assert.assertEquals(0, ff.requestCount());
            Assert.assertEquals(3 * TRUST_STREAK, ff.residencyChecks);
            // Each of the TRUST_STREAK probed frames reads startFaults + 11 checkpoints
            // (2, 4, 8, 16, 32, 64, 96, 128, 160, 192, 200); trustFromHere() adds 1; each of the
            // remaining (frames - TRUST_STREAK) trusted frames reads faults once.
            Assert.assertEquals(12 * TRUST_STREAK + 1 + (frames - TRUST_STREAK), ff.faultReads);
            Assert.assertEquals(frames * cols, ff.trustedReadCount());
            Assert.assertEquals((long) frames * cols * colBytes, ff.trustedReadBytes());
            Assert.assertEquals(sink + (long) frames * cols * colBytes, readAhead.getTouchSink());
            ff.assertWithinExtents("wide small resident", frame);

            // Exact threshold boundary: WIDE_PROBE_MIN_RANGES stays on the standard per-range path,
            // while WIDE_PROBE_MIN_RANGES + 1 uses the sentinel probe.
            final int atCap = QwpBackwardReadAhead.WIDE_PROBE_MIN_RANGES;
            final int[] capTypes = new int[atCap];
            Arrays.fill(capTypes, ColumnType.LONG);
            final AddressedFrame capFrame = fixedAddressedFrame(capTypes, rows);
            final RecordingFacade capFf = new RecordingFacade(true);
            capFf.isResident = true;
            final QwpBackwardReadAhead capReadAhead = new QwpBackwardReadAhead(capFf);
            capReadAhead.of(metadata(capTypes));
            Assert.assertEquals(atCap * colBytes, walk(capReadAhead, capFrame, rows));
            Assert.assertEquals(atCap, capFf.requestCount());
            Assert.assertEquals(0, capFf.residencyChecks);
            Assert.assertEquals(0, capFf.faultReads);

            final int aboveCap = atCap + 1;
            final int[] aboveTypes = new int[aboveCap];
            Arrays.fill(aboveTypes, ColumnType.LONG);
            final AddressedFrame aboveFrame = fixedAddressedFrame(aboveTypes, rows);
            final RecordingFacade aboveFf = new RecordingFacade(true);
            aboveFf.isResident = true;
            final QwpBackwardReadAhead aboveReadAhead = new QwpBackwardReadAhead(aboveFf);
            aboveReadAhead.of(metadata(aboveTypes));
            Assert.assertEquals(0, walk(aboveReadAhead, aboveFrame, rows));
            Assert.assertEquals(0, aboveFf.requestCount());
            Assert.assertEquals(3, aboveFf.residencyChecks);
            // startFaults + checkpoints at 2, 4, 8, 16, 32, 33
            Assert.assertEquals(1 + 6, aboveFf.faultReads);
        });
    }

    @Test
    public void testWideSmallFramesProbeVarSizeColumnTopsHostileAndNoFaults() throws Exception {
        // Exercises the wide small-frame probe with var-size columns, inline VARCHARs, leading and
        // trailing column tops, mid-probe fault fallback ordering (aux advised before data),
        // hostile aux entries on sentinels and interior columns, and unavailable major fault counts.
        TestUtils.assertMemoryLeak(() -> {
            final long rows = 200;
            final int cols = 44;
            final int[] types = new int[cols];
            for (int ci = 0; ci < cols; ci++) {
                if (ci < 3 || ci >= 41) {
                    types[ci] = ColumnType.VARCHAR; // column tops (unpublished)
                } else if (ci <= 20) {
                    types[ci] = ColumnType.LONG;
                } else if (ci <= 35) {
                    types[ci] = ColumnType.VARCHAR;
                } else {
                    types[ci] = ColumnType.STRING;
                }
            }
            try (SyntheticFrame frame = new SyntheticFrame(types, rows)) {
                for (int ci = 21; ci <= 30; ci++) {
                    frame.values(ci, 0, r -> 20);
                }
                for (int ci = 31; ci <= 35; ci++) {
                    frame.values(ci, 0, r -> r % 8); // inline VARCHARs: aux only, no data range
                }
                for (int ci = 36; ci <= 40; ci++) {
                    frame.values(ci, 0, r -> 10);
                }

                // 1. Warm probe skips leading/trailing column tops (firstCi=3, lastCi=40, midCi=21)
                // and checks faults on lastCi even when trailing columns are column tops.
                final RecordingFacade warmFf = new RecordingFacade(true);
                warmFf.isResident = true;
                final QwpBackwardReadAhead warmReadAhead = new QwpBackwardReadAhead(warmFf);
                warmReadAhead.of(frame.metadata());
                Assert.assertEquals(0, walk(warmReadAhead, frame, rows));
                Assert.assertEquals(0, warmFf.requestCount());
                // firstCi=3 (LONG: 1) + lastCi=40 (STRING: aux+data=2) + midCi=21 (VARCHAR: aux+data=2) = 5
                Assert.assertEquals(5, warmFf.residencyChecks);
                // 38 published cols -> startFaults + checkpoints at 2, 4, 8, 16, 32, 38 (lastCi) = 7
                Assert.assertEquals(7, warmFf.faultReads);
                warmFf.assertWithinExtents("wide mixed warm", frame);
                final LongList allRanges = frame.rangesOfRows(0, rows);
                for (int i = 0, m = allRanges.size(); i < m; i += 2) {
                    final long lo = allRanges.getQuick(i);
                    final long hi = allRanges.getQuick(i + 1);
                    Assert.assertEquals("range " + i, hi - lo, warmFf.trustedCoveredWithin(lo, hi));
                }

                // 2. Mid-probe fault on col 4 (2nd published col) advises remaining columns 5..40
                // with all var-size aux ranges advised before any var-size data ranges.
                final RecordingFacade abortFf = new RecordingFacade(true);
                abortFf.isResident = true;
                abortFf.faultOnMissingTouch = true;
                abortFf.miss(frame.getPageAddress(4), frame.getPageAddress(4) + frame.getPageSize(4));
                final QwpBackwardReadAhead abortReadAhead = new QwpBackwardReadAhead(abortFf);
                abortReadAhead.of(frame.metadata());
                final long advised = walk(abortReadAhead, frame, rows);
                Assert.assertEquals(5, abortFf.residencyChecks);
                Assert.assertEquals(2, abortFf.faultReads);
                Assert.assertEquals(2, abortFf.trustedReadCount()); // cols 3 and 4
                Assert.assertEquals(abortFf.requestedBytes(), advised);
                abortFf.assertWithinExtents("wide mixed abort", frame);
                for (int i = 0, m = allRanges.size(); i < m; i += 2) {
                    final long lo = allRanges.getQuick(i);
                    final long hi = allRanges.getQuick(i + 1);
                    Assert.assertEquals("covered range " + i, hi - lo, abortFf.anyCoveredWithin(lo, hi));
                }
                // All 20 remaining var-size aux ranges (cols 21..40) must precede all fixed/data ranges.
                for (int ci = 21; ci <= 40; ci++) {
                    final long auxLo = frame.getAuxPageAddress(ci);
                    final long auxHi = auxLo + frame.getAuxPageSize(ci);
                    final int auxIdx = abortFf.indexOf(auxLo, auxHi);
                    Assert.assertTrue("aux of col " + ci + " at " + auxIdx, auxIdx >= 0 && auxIdx < 20);
                }
            }

            // 3. Hostile aux entry on sentinel col 40 falls back cleanly without asserting or OOB.
            try (SyntheticFrame hostileSentinel = new SyntheticFrame(types, rows)) {
                for (int ci = 21; ci <= 30; ci++) {
                    hostileSentinel.values(ci, 0, r -> 20);
                }
                for (int ci = 31; ci <= 35; ci++) {
                    hostileSentinel.values(ci, 0, r -> r % 8);
                }
                for (int ci = 36; ci <= 39; ci++) {
                    hostileSentinel.values(ci, 0, r -> 10);
                }
                hostileSentinel.offsets(40, 4_000, r -> 10_000L); // out-of-bounds offset on sentinel
                final RecordingFacade hsFf = new RecordingFacade(true);
                hsFf.isResident = true;
                final QwpBackwardReadAhead hsReadAhead = new QwpBackwardReadAhead(hsFf);
                hsReadAhead.of(hostileSentinel.metadata());
                Assert.assertTrue(walk(hsReadAhead, hostileSentinel, rows) > 0);
                Assert.assertEquals(0, hsFf.faultReads);
                hsFf.assertWithinExtents("hostile sentinel", hostileSentinel);
            }

            // 4. Hostile aux entry on interior col 25 skips invalid data range cleanly.
            try (SyntheticFrame hostileInterior = new SyntheticFrame(types, rows)) {
                for (int ci = 21; ci <= 30; ci++) {
                    if (ci == 25) {
                        hostileInterior.offsets(ci, 4_000, r -> 10_000L);
                    } else {
                        hostileInterior.values(ci, 0, r -> 20);
                    }
                }
                for (int ci = 31; ci <= 35; ci++) {
                    hostileInterior.values(ci, 0, r -> r % 8);
                }
                for (int ci = 36; ci <= 40; ci++) {
                    hostileInterior.values(ci, 0, r -> 10);
                }
                final RecordingFacade hiFf = new RecordingFacade(true);
                hiFf.isResident = true;
                final QwpBackwardReadAhead hiReadAhead = new QwpBackwardReadAhead(hiFf);
                hiReadAhead.of(hostileInterior.metadata());
                Assert.assertEquals(0, walk(hiReadAhead, hostileInterior, rows));
                Assert.assertEquals(0, hiFf.requestCount());
                hiFf.assertWithinExtents("hostile interior", hostileInterior);
            }

            // 5. Unavailable thread major faults (-1): reads faults once, disables probe, falls back.
            final int wideCols = 200;
            final int[] wideTypes = new int[wideCols];
            Arrays.fill(wideTypes, ColumnType.LONG);
            final AddressedFrame wideFrame = fixedAddressedFrame(wideTypes, rows);
            final RecordingFacade noFaultFf = new RecordingFacade(true);
            noFaultFf.isResident = true;
            noFaultFf.majorFaults = -1;
            final QwpBackwardReadAhead noFaultReadAhead = new QwpBackwardReadAhead(noFaultFf);
            noFaultReadAhead.of(metadata(wideTypes));
            Assert.assertEquals(wideCols * rows * 8L, walk(noFaultReadAhead, wideFrame, rows));
            Assert.assertEquals(1, noFaultFf.faultReads);
            Assert.assertEquals(3, noFaultFf.residencyChecks);
            Assert.assertEquals(wideCols, noFaultFf.requestCount());
            for (int f = 0; f < 5; f++) {
                Assert.assertEquals(0, walk(noFaultReadAhead, wideFrame, rows));
            }
            Assert.assertEquals(1, noFaultFf.faultReads);
            Assert.assertEquals(3 + 5 * wideCols, noFaultFf.residencyChecks);
            Assert.assertEquals(wideCols, noFaultFf.requestCount());
        });
    }

    @Test
    public void testWideTouchWindowsCheckCircuitBreakerEveryByteCap() throws Exception {
        // Wide synchronous touch windows (> MAX_WINDOW_BYTES) check the circuit breaker every
        // MAX_WINDOW_BYTES touched so timeouts and cancellations stop mid-window rather than
        // stalling across all columns. Narrow windows (<= MAX_WINDOW_BYTES) and Linux MADV_WILLNEED
        // windows pay zero mid-window checks.
        TestUtils.assertMemoryLeak(() -> {
            final long rows = 100_000;
            final int[] wideCols = new int[1_001];
            Arrays.fill(wideCols, ColumnType.LONG);
            final AddressedFrame wideFrame = fixedAddressedFrame(wideCols, rows);

            // Wide touch path: Window 1 (16,384 rows = 128 KiB/col) hits 16 MiB every 128 columns
            // -> 7 checks across 1,001 columns; Window 2 (32,768 rows = 256 KiB/col) hits 16 MiB
            // every 64 columns -> 15 checks.
            final RecordingFacade ff = new RecordingFacade(false);
            final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
            final CountingSqlExecutionCircuitBreaker countingBreaker =
                    new CountingSqlExecutionCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            readAhead.of(metadata(wideCols));
            readAhead.ofFrame(wideFrame, rows);
            readAhead.advise(rows - SLICE_ROWS, rows - QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, countingBreaker);
            Assert.assertEquals(7, countingBreaker.getCheckCount());
            readAhead.advise(rows - QwpBackwardReadAhead.INITIAL_WINDOW_ROWS - SLICE_ROWS, 0, countingBreaker);
            Assert.assertEquals(7 + 15, countingBreaker.getCheckCount());

            // Tripping on the 2nd check aborts mid-window after 256 columns (32 MiB) instead of
            // touching all 1,001 columns (125 MiB), without advancing advisedLo.
            final RecordingFacade abortFf = new RecordingFacade(false);
            final QwpBackwardReadAhead abortReadAhead = new QwpBackwardReadAhead(abortFf);
            final int[] checks = {0};
            final SqlExecutionCircuitBreaker trippingBreaker =
                    new CountingSqlExecutionCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER) {
                        @Override
                        public void statefulThrowExceptionIfTrippedTimeThrottled() {
                            if (++checks[0] == 2) {
                                throw CairoException.queryCancelled();
                            }
                        }
                    };
            abortReadAhead.of(metadata(wideCols));
            abortReadAhead.ofFrame(wideFrame, rows);
            try {
                abortReadAhead.advise(rows - SLICE_ROWS, rows - QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, trippingBreaker);
                Assert.fail("expected mid-window cancellation");
            } catch (CairoException e) {
                Assert.assertTrue(e.isCancellation());
            }
            Assert.assertEquals(2, checks[0]);
            Assert.assertEquals(256, abortFf.requestCount());
            Assert.assertEquals(2 * QwpBackwardReadAhead.MAX_WINDOW_BYTES, abortFf.requestedBytes());
            // advisedLo was not advanced: retrying with a healthy breaker completes Window 1 cleanly
            abortFf.clear();
            abortReadAhead.advise(rows - SLICE_ROWS, rows - QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            Assert.assertEquals(wideCols.length, abortFf.requestCount());

            // Narrow touch windows (40 LONGs <= 16 MiB/window): zero mid-window checks.
            final int[] narrowCols = new int[40];
            Arrays.fill(narrowCols, ColumnType.LONG);
            final AddressedFrame narrowFrame = fixedAddressedFrame(narrowCols, rows);
            final RecordingFacade narrowFf = new RecordingFacade(false);
            final QwpBackwardReadAhead narrowReadAhead = new QwpBackwardReadAhead(narrowFf);
            final CountingSqlExecutionCircuitBreaker narrowBreaker =
                    new CountingSqlExecutionCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            narrowReadAhead.of(metadata(narrowCols));
            narrowReadAhead.ofFrame(narrowFrame, rows);
            for (long emitted = 0; emitted < rows; emitted += SLICE_ROWS) {
                narrowReadAhead.advise(Math.max(0, rows - emitted - SLICE_ROWS), 0, narrowBreaker);
            }
            Assert.assertEquals(0, narrowBreaker.getCheckCount());

            // Linux MADV_WILLNEED: asynchronous, zero mid-window checks even on 1,001 columns.
            final RecordingFacade linuxFf = new RecordingFacade(true);
            final QwpBackwardReadAhead linuxReadAhead = new QwpBackwardReadAhead(linuxFf);
            final CountingSqlExecutionCircuitBreaker linuxBreaker =
                    new CountingSqlExecutionCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            linuxReadAhead.of(metadata(wideCols));
            linuxReadAhead.ofFrame(wideFrame, rows);
            for (long emitted = 0; emitted < rows; emitted += SLICE_ROWS) {
                linuxReadAhead.advise(Math.max(0, rows - emitted - SLICE_ROWS), 0, linuxBreaker);
            }
            Assert.assertEquals(0, linuxBreaker.getCheckCount());
        });
    }

    @Test
    public void testWindowFitStaysInsideHostileExtents() throws Exception {
        // Fitting windows to the byte cap reads aux entries that a damaged or hostile frame source
        // can point anywhere. They cannot steer the windows out of the frame: the walk asks for,
        // or reads, nothing outside the published extents, and every value and aux entry once.
        TestUtils.assertMemoryLeak(() -> {
            final long rows = 30_000;
            final int array = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
            final int[] types = {ColumnType.LONG, ColumnType.VARCHAR, ColumnType.STRING, array, ColumnType.VARCHAR, ColumnType.BINARY};
            for (boolean isWillNeed : new boolean[]{true, false}) {
                try (SyntheticFrame frame = new SyntheticFrame(types, rows)) {
                    final long dataSize = rows * 3_000;
                    // every 1,000th entry points past the data extent
                    frame.offsets(1, dataSize, r -> r % 1_000 == 999 ? dataSize + 1_000_000 : r * 3_000);
                    // offsets that fall: each row's data would end before it starts
                    frame.offsets(2, dataSize, r -> (rows - r) * 3_000);
                    // offsets that jump back and forth
                    frame.offsets(3, dataSize, r -> (r * 7_919) % rows * 3_000);
                    // data without aux entries to tell its rows apart
                    frame.dataWithoutAux(4, dataSize, false);
                    frame.dataWithoutAux(5, dataSize, true);
                    final RecordingFacade ff = new RecordingFacade(isWillNeed);
                    final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                    readAhead.of(frame.metadata());
                    readAhead.ofFrame(frame, rows);
                    for (long emitted = 0; emitted < rows; emitted += SLICE_ROWS) {
                        advise(readAhead, ff, Math.max(0, rows - emitted - SLICE_ROWS));
                    }
                    ff.assertWithinExtents("hostile aux entries", frame);
                    // values and aux entries: the data of these columns means nothing
                    frame.assertTiled("hostile aux entries", ff);
                    // data whose rows the frame does not tell apart is not asked for
                    Assert.assertEquals(0, ff.coveredWithin(frame.getPageAddress(4), frame.getPageAddress(4) + dataSize));
                    Assert.assertEquals(0, ff.coveredWithin(frame.getPageAddress(5), frame.getPageAddress(5) + dataSize));
                }
            }
        });
    }

    @Test
    public void testWindowsAskForNothingOutsideThePublishedExtents() throws Exception {
        // A frame source that publishes fewer bytes than the frame's rows take, or aux entries
        // that point outside the data extent, cannot steer the windows out of bounds: down a
        // 40,000-row frame they ask for, or read, the published bytes the rows cover and nothing
        // else, and read no aux entry outside the published aux extent.
        TestUtils.assertMemoryLeak(() -> {
            for (boolean isWillNeed : new boolean[]{true, false}) {
                assertWindowsStayInsideShortExtents(isWillNeed);
            }
        });
    }

    @Test
    public void testWindowsCoverEveryRowOnceAheadOfTheWalk() throws Exception {
        // Walk a frame down in slices as the egress does: before each slice, every row of it
        // has been asked for, or read; the first window holds the first batch, each next one is
        // at most twice the last; and at the end every byte of every column was asked for, or
        // read, once.
        TestUtils.assertMemoryLeak(() -> {
            final int rows = 200_000;
            final int[] fixedTypes = {
                    ColumnType.LONG, ColumnType.TIMESTAMP, ColumnType.DOUBLE, ColumnType.INT, ColumnType.FLOAT,
                    ColumnType.IPv4, ColumnType.SHORT, ColumnType.CHAR, ColumnType.BYTE, ColumnType.BOOLEAN,
                    ColumnType.SYMBOL, ColumnType.UUID, ColumnType.LONG256, ColumnType.getGeoHashTypeWithBits(40),
                    ColumnType.getDecimalType(30, 6)
            };
            for (boolean isWillNeed : new boolean[]{true, false}) {
                try (TestFrame frame = new TestFrame(fixedTypes, true, 1_000, 1_000 + rows)) {
                    final RecordingFacade ff = new RecordingFacade(isWillNeed);
                    final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                    readAhead.of(frame.metadata());
                    readAhead.ofFrame(frame, rows);

                    // the LONG column, column 0, tells how far down the advice reaches
                    final long longColumn = frame.getPageAddress(0);
                    long advisedLo = rows;
                    long previousWindow = 0;
                    int windows = 0;
                    long firstBatchBytes = 0;
                    for (long emitted = 0; emitted < rows; ) {
                        final long sliceRows = Math.min(SLICE_ROWS, rows - emitted);
                        final long lo = rows - emitted - sliceRows;
                        final long before = ff.requestedBytes();
                        final long bytes = readAhead.advise(lo, 0);
                        // only what the stream asks the OS for counts
                        Assert.assertEquals(isWillNeed ? ff.requestedBytes() - before : 0, bytes);
                        final long lowest = (ff.lowestWithin(longColumn, longColumn + 8L * rows) - longColumn) / 8;
                        if (lowest < advisedLo) {
                            final long window = advisedLo - lowest;
                            if (windows == 0) {
                                Assert.assertEquals(QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, window);
                            } else if (lowest > 0) {
                                // the last window may stop at the bottom of the frame
                                Assert.assertTrue("window " + windows + ": " + window, window <= 2 * previousWindow);
                            }
                            previousWindow = window;
                            advisedLo = lowest;
                            windows++;
                        }
                        // the slice about to be appended is advised
                        Assert.assertTrue("lo=" + lo + " advisedLo=" + advisedLo, advisedLo <= lo);
                        emitted += sliceRows;
                        if (emitted == QwpBackwardReadAhead.INITIAL_WINDOW_ROWS) {
                            firstBatchBytes = ff.requestedBytes();
                        }
                    }
                    Assert.assertEquals(0, advisedLo);
                    // 16,384 rows, then doubling up to the 16 MiB cap: a handful of windows
                    Assert.assertTrue("windows=" + windows, windows <= 10);
                    // By the end of the first batch the stream has asked for its own rows and, from
                    // the middle of them on, for the next window of twice as many: the top 49,152
                    // rows, not the frame. A stream that reads its windows itself waits for each
                    // read, so it has read the rows of the batch only.
                    final long firstBatchRows = (isWillNeed ? 3 : 1) * QwpBackwardReadAhead.INITIAL_WINDOW_ROWS;
                    Assert.assertEquals(frame.bytesOfRows(rows - firstBatchRows, rows), firstBatchBytes);
                    assertEachColumnTiled(frame, ff);
                    Assert.assertEquals(frame.frameBytes(), ff.requestedBytes());
                }
            }
        });
    }

    @Test
    public void testWindowsHoldEveryByteOfLongValues() throws Exception {
        // Down frames whose rows take more than the byte cap, in batches of the egress's size and
        // of 7 rows, the stream asks for every byte of every column once, or reads it itself,
        // before the walk reads its row. A window takes at most the cap, unless it holds one slice
        // of rows, and at most twice the rows of the window before it.
        TestUtils.assertMemoryLeak(() -> {
            final int array = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
            for (boolean isWillNeed : new boolean[]{true, false}) {
                for (int batchRows : new int[]{(int) QwpBackwardReadAhead.INITIAL_WINDOW_ROWS, 7}) {
                    final String batch = ", batches of " + batchRows + " rows" + (isWillNeed ? ", advised" : ", read");
                    // the first batch holds 74 MB of 4,505-byte VARCHARs, from 1,000 bytes into the data
                    try (SyntheticFrame frame = new SyntheticFrame(new int[]{ColumnType.LONG, ColumnType.VARCHAR}, 20_000)) {
                        frame.values(1, 1_000, r -> 4_505);
                        assertWindowsHoldEveryByte("4,505-byte VARCHARs" + batch, frame, batchRows, isWillNeed);
                    }
                    // one slice of 20,000-byte values takes more than the cap: windows of one slice
                    try (SyntheticFrame frame = new SyntheticFrame(new int[]{ColumnType.LONG, ColumnType.BINARY}, 5_000)) {
                        frame.values(1, 0, r -> 20_000);
                        assertWindowsHoldEveryByte("20,000-byte BINARYs" + batch, frame, batchRows, isWillNeed);
                    }
                    // short values with a burst of long ones: the windows the burst falls in fit it
                    try (SyntheticFrame frame = new SyntheticFrame(new int[]{ColumnType.LONG, ColumnType.STRING}, 100_000)) {
                        frame.values(1, 0, r -> r >= 40_000 && r < 43_000 ? 40_000 : 100);
                        assertWindowsHoldEveryByte("a burst of 40,000-byte STRINGs" + batch, frame, batchRows, isWillNeed);
                    }
                    // var-size columns that each fit the cap, but not all of them together
                    try (SyntheticFrame frame = new SyntheticFrame(new int[]{ColumnType.LONG, ColumnType.STRING, ColumnType.BINARY, ColumnType.VARCHAR, array}, 30_000)) {
                        for (int ci = 1; ci < 5; ci++) {
                            frame.values(ci, 0, r -> 900);
                        }
                        assertWindowsHoldEveryByte("four columns of 900-byte values" + batch, frame, batchRows, isWillNeed);
                    }
                    // a column top and a VARCHAR column stored inline next to long VARCHARs
                    try (SyntheticFrame frame = new SyntheticFrame(new int[]{ColumnType.LONG, ColumnType.VARCHAR, ColumnType.VARCHAR, ColumnType.VARCHAR}, 20_000)) {
                        frame.values(2, 0, r -> r % 10);
                        frame.values(3, 0, r -> 4_000);
                        assertWindowsHoldEveryByte("a column top and inline VARCHARs" + batch, frame, batchRows, isWillNeed);
                    }
                    // a frame of fewer rows than a slice whose values take more than the cap
                    try (SyntheticFrame frame = new SyntheticFrame(new int[]{ColumnType.LONG, array}, 500)) {
                        frame.values(1, 0, r -> 40_000);
                        assertWindowsHoldEveryByte("a 500-row frame of 40,000-byte arrays" + batch, frame, batchRows, isWillNeed);
                    }
                }
            }
        });
    }

    @Test
    public void testWindowsStayWithinTheByteCap() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (boolean isWillNeed : new boolean[]{true, false}) {
                // 40 LONG columns: 320 bytes a row caps a window at 16 MiB / 320 rows
                final int[] wide = new int[40];
                Arrays.fill(wide, ColumnType.LONG);
                final int rows = 200_000;
                try (TestFrame frame = new TestFrame(wide, false, 0, rows)) {
                    final RecordingFacade ff = new RecordingFacade(isWillNeed);
                    final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                    readAhead.of(frame.metadata());
                    readAhead.ofFrame(frame, rows);
                    final long capRows = QwpBackwardReadAhead.MAX_WINDOW_BYTES / 320;
                    for (long emitted = 0; emitted < rows; emitted += SLICE_ROWS) {
                        final long bytes = advise(readAhead, ff, Math.max(0, rows - emitted - SLICE_ROWS));
                        Assert.assertTrue("bytes=" + bytes, bytes <= capRows * 320);
                        Assert.assertEquals(0, bytes % 320);
                    }
                    assertEachColumnTiled(frame, ff);
                }

                // Long values: 16,384 rows of 2 KiB VARCHARs hold 32 MiB. The first window asks for the
                // aux entries of those rows, which tell where their data starts, and holds the top rows
                // that fit the cap: 2,064 bytes a row with its aux entry, so 8,128 rows. The windows
                // after it hold the rest, every byte once.
                final int longRows = 20_000;
                try (
                        MemoryCARWImpl aux = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                        MemoryCARWImpl data = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
                ) {
                    final Utf8String value = new Utf8String("x".repeat(2_048));
                    for (int r = 0; r < longRows; r++) {
                        VarcharTypeDriver.appendValue(aux, data, value);
                    }
                    final AddressedFrame frame = new AddressedFrame(1, longRows);
                    setVarSizeColumn(frame, 0, VarcharTypeDriver.INSTANCE, aux, data, 0, longRows);
                    final RecordingFacade ff = new RecordingFacade(isWillNeed);
                    final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
                    readAhead.of(metadata(new int[]{ColumnType.VARCHAR}));
                    readAhead.ofFrame(frame, longRows);

                    final long first = advise(readAhead, ff, longRows - SLICE_ROWS);
                    final long dataEnd = frame.getPageAddress(0) + frame.getPageSize(0);
                    final long fitRows = QwpBackwardReadAhead.MAX_WINDOW_BYTES / (16 + 2_048);
                    Assert.assertEquals(8_128, fitRows);
                    Assert.assertEquals(16L * QwpBackwardReadAhead.INITIAL_WINDOW_ROWS + fitRows * 2_048, first);
                    Assert.assertTrue(ff.contains(dataEnd - fitRows * 2_048, dataEnd));
                    for (long emitted = SLICE_ROWS; emitted < longRows; emitted += SLICE_ROWS) {
                        final long bytes = advise(readAhead, ff, Math.max(0, longRows - emitted - SLICE_ROWS));
                        Assert.assertTrue("bytes=" + bytes, bytes <= QwpBackwardReadAhead.MAX_WINDOW_BYTES);
                    }
                    // every byte of the data and of the aux entries was asked for, or read, once
                    ff.assertTiles("data", frame.getPageAddress(0), dataEnd);
                    ff.assertTiles("aux", frame.getAuxPageAddress(0), frame.getAuxPageAddress(0) + frame.getAuxPageSize(0));
                }
            }
        });
    }

    // Advises the slice of the current frame that starts at row lo, as the egress does, and
    // returns the bytes the stream asked for or, where it reads its windows itself, read. Only
    // what the stream asks the OS for counts as read ahead.
    private static long advise(QwpBackwardReadAhead readAhead, RecordingFacade ff, long lo) {
        final long before = ff.requestedBytes();
        final long counted = readAhead.advise(lo, 0);
        final long bytes = ff.requestedBytes() - before;
        Assert.assertEquals(ff.isWillNeedSupported ? bytes : 0, counted);
        return bytes;
    }

    // a column of the type takes bytesPerRow in its widest range: a trusted window holds one frame
    // of it at the limit, and two of one row more
    private static void assertVarSizeBounds(int columnType, int bytesPerRow, String value) {
        final int rowsAtLimit = (int) (QwpBackwardReadAhead.SMALL_FRAME_RANGE_BYTES / bytesPerRow);
        for (int rows : new int[]{rowsAtLimit, rowsAtLimit + 1}) {
            try (
                    MemoryCARWImpl aux = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl data = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
            ) {
                if (columnType == ColumnType.STRING) {
                    StringTypeDriver.INSTANCE.configureAuxMemO3RSS(aux);
                }
                for (int r = 0; r < rows; r++) {
                    if (columnType == ColumnType.STRING) {
                        StringTypeDriver.appendValue(aux, data, value);
                    } else {
                        VarcharTypeDriver.appendValue(aux, data, new Utf8String(value));
                    }
                }
                final AddressedFrame frame = new AddressedFrame(1, rows);
                setVarSizeColumn(frame, 0, ColumnType.getDriver(columnType), aux, data, 0, rows);
                final String context = ColumnType.nameOf(columnType) + " rows=" + rows;
                Assert.assertEquals(context, (long) rows * bytesPerRow, Math.max(frame.getPageSize(0), frame.getAuxPageSize(0)));
                Assert.assertEquals(context, rows == rowsAtLimit ? 1 : 2, trustedWindowsOfFrame(frame, metadata(new int[]{columnType})));
            }
        }
    }

    // the rows [rowLo, frame.rows) of every column, and nothing else, have been read, each byte once
    private static void assertEachColumnRead(TestFrame frame, RecordingFacade ff, long rowLo) {
        long bytes = 0;
        for (int ci = 0; ci < frame.getColumnCount(); ci++) {
            final long[] range = frame.rowRange(ci, rowLo, frame.rows);
            if (range[1] > range[0]) {
                ff.assertTiles("column " + ci, range[0], range[1]);
                bytes += range[1] - range[0];
            }
        }
        Assert.assertEquals(bytes, ff.requestedBytes());
    }

    private static void assertEachColumnTiled(TestFrame frame, RecordingFacade ff) {
        for (int ci = 0; ci < frame.getColumnCount(); ci++) {
            if (frame.getPageAddress(ci) == 0 && frame.getAuxPageAddress(ci) == 0) {
                continue;
            }
            final long[] range = frame.rowRange(ci, 0, frame.rows);
            ff.assertTiles("column " + ci, range[0], range[1]);
            if (frame.isVarSize(ci)) {
                final long[] dataRange = frame.dataRange(ci, 0, frame.rows);
                ff.assertTiles("data of column " + ci, dataRange[0], dataRange[1]);
            }
        }
    }

    private static void assertFixedFrameTiled(AddressedFrame frame, RecordingFacade ff) {
        for (int ci = 0; ci < frame.getColumnCount(); ci++) {
            final long addr = frame.getPageAddress(ci);
            final long size = frame.getPageSize(ci);
            if (addr != 0 && size > 0) {
                ff.assertTiles("column " + ci, addr, addr + size);
            }
        }
    }

    // Walks the frame down as the egress appends it, in batches of batchRows rows and slices of
    // at most SLICE_ROWS, over data out of memory, and returns the rows of each window, top window
    // first. Before each slice, every byte of its rows has been asked for, or read; each window
    // takes at most the byte cap, unless it holds one slice of rows, and at most twice the rows of
    // the window before it; at the end, every byte of every column has been asked for, or read,
    // once, and nothing outside the published extents. As the egress does, the walk tells the
    // read-ahead the lowest row the first batch takes. A stream that reads its windows itself
    // reads one only when the slice reaches below the rows it has read, reads no row below the
    // first batch but to hold a slice of rows, doubles the window after one the first batch cut
    // from the window it planned, and counts none of it as read ahead. Column 0 is a LONG, whose
    // ranges tell where each window starts.
    private static LongList assertWindowsHoldEveryByte(String context, SyntheticFrame frame, int batchRows, boolean isWillNeed) {
        final RecordingFacade ff = new RecordingFacade(isWillNeed);
        final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
        readAhead.of(frame.metadata());
        readAhead.ofFrame(frame, frame.rows);
        final long longs = frame.getPageAddress(0);
        final LongList windows = new LongList();
        long advisedLo = frame.rows;
        long previousWindowRows = 0;
        // the first batch cut the window before, so the window after it doubles what was planned
        boolean isPreviousCut = false;
        long batchLeft = batchRows;
        for (long emitted = 0; emitted < frame.rows; ) {
            if (batchLeft == 0) {
                batchLeft = batchRows;
            }
            final long slice = Math.min(Math.min(batchLeft, frame.rows - emitted), SLICE_ROWS);
            final long lo = frame.rows - emitted - slice;
            final long batchLo = emitted < batchRows ? Math.max(0, lo + slice - batchLeft) : 0;
            final long requested = ff.requestedBytes();
            final long bytes = readAhead.advise(lo, batchLo);
            Assert.assertEquals(context, isWillNeed ? ff.requestedBytes() - requested : 0, bytes);
            if (!isWillNeed) {
                Assert.assertEquals(
                        context + ": slice [" + lo + ", " + (lo + slice) + ") below rows read from " + advisedLo,
                        lo < advisedLo,
                        ff.requestedBytes() > requested
                );
            }
            final long windowLo = (ff.lowestWithin(longs, longs + 8 * frame.rows) - longs) / 8;
            if (windowLo < advisedLo) {
                final long windowRows = advisedLo - windowLo;
                final long windowBytes = frame.bytesOfRows(windowLo, advisedLo);
                Assert.assertTrue(
                        context + ": window [" + windowLo + ", " + advisedLo + ") takes " + windowBytes + " bytes",
                        windowBytes <= QwpBackwardReadAhead.MAX_WINDOW_BYTES || windowRows <= Math.max(SLICE_ROWS, advisedLo - lo)
                );
                if (!isWillNeed) {
                    Assert.assertTrue(
                            context + ": window [" + windowLo + ", " + advisedLo + ") holds " + windowRows + " rows",
                            windowRows <= QwpBackwardReadAhead.MAX_TOUCH_WINDOW_ROWS
                    );
                }
                // a read reaches no row below the first batch, but to hold a slice of rows
                final long cutLo = Math.min(batchLo, advisedLo - SLICE_ROWS);
                if (!isWillNeed && batchLo > 0) {
                    Assert.assertTrue(context + ": window [" + windowLo + ", " + advisedLo + ") below the first batch from " + batchLo, windowLo >= cutLo);
                }
                if (previousWindowRows > 0 && windowLo > 0 && !isPreviousCut) {
                    Assert.assertTrue(context + ": window of " + windowRows + " rows after " + previousWindowRows, windowRows <= 2 * previousWindowRows);
                }
                isPreviousCut = !isWillNeed && batchLo > 0 && windowLo == cutLo;
                windows.add(windowRows);
                previousWindowRows = windowRows;
                advisedLo = windowLo;
            }
            frame.assertCovered(context + ": slice [" + lo + ", " + (lo + slice) + ")", ff, lo, lo + slice);
            emitted += slice;
            batchLeft -= slice;
        }
        frame.assertTiled(context, ff);
        ff.assertWithinExtents(context, frame);
        return windows;
    }

    // Down a 40,000-row frame whose columns publish fewer bytes than its rows take, or aux
    // entries that point outside the data extent, the stream asks for, or reads, the published
    // bytes the rows cover and nothing else.
    private static void assertWindowsStayInsideShortExtents(boolean isWillNeed) {
        final int rows = 40_000;
        final int[] types = {ColumnType.STRING, ColumnType.LONG, ColumnType.VARCHAR, ColumnType.STRING};
        try (
                MemoryCARWImpl shortAux = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                MemoryCARWImpl shortData = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                MemoryCARWImpl longs = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                MemoryCARWImpl vcAux = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                MemoryCARWImpl vcData = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                MemoryCARWImpl strAux = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                MemoryCARWImpl strData = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
        ) {
            StringTypeDriver.INSTANCE.configureAuxMemO3RSS(shortAux);
            for (int r = 0; r < 10; r++) {
                StringTypeDriver.appendValue(shortAux, shortData, "s" + r);
            }
            longs.jumpTo(8 * 100);
            StringTypeDriver.INSTANCE.configureAuxMemO3RSS(strAux);
            for (int r = 0; r < rows; r++) {
                VarcharTypeDriver.appendValue(vcAux, vcData, new Utf8String("a varchar too long to inline " + r));
                StringTypeDriver.appendValue(strAux, strData, "string value " + r);
            }
            final AddressedFrame frame = new AddressedFrame(types.length, rows);
            // aux entries of the first 10 rows only
            frame.set(0, shortData.addressOf(0), shortData.getAppendOffset(), shortAux.addressOf(0), 8L * 10);
            // values of the first 100 rows only
            frame.set(1, longs.addressOf(0), 8L * 100, 0, 0);
            // a data address with an empty data extent
            frame.set(2, vcData.addressOf(0), 0, vcAux.addressOf(0), 16L * rows);
            // aux entries that point past a 10-byte data extent
            frame.set(3, strData.addressOf(0), 10, strAux.addressOf(0), 8L * rows);

            final RecordingFacade ff = new RecordingFacade(isWillNeed);
            final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
            readAhead.of(metadata(types));
            readAhead.ofFrame(frame, rows);
            long bytes = 0;
            for (long emitted = 0; emitted < rows; emitted += SLICE_ROWS) {
                bytes += advise(readAhead, ff, Math.max(0, rows - emitted - SLICE_ROWS));
            }
            ff.assertWithinExtents("hostile frame", frame);
            // the short aux extent and the short LONG extent, at the bottom of the frame,
            // and every aux entry of the two columns that publish them all; no data
            Assert.assertEquals(8L * 10 + 8L * 100 + 16L * rows + 8L * rows, bytes);
            Assert.assertEquals(bytes, ff.requestedBytes());
            ff.assertTiles("varchar aux", vcAux.addressOf(0), vcAux.addressOf(16L * rows));
            ff.assertTiles("string aux", strAux.addressOf(0), strAux.addressOf(8L * rows));
            Assert.assertTrue(ff.contains(shortAux.addressOf(0), shortAux.addressOf(8L * 10)));
            Assert.assertTrue(ff.contains(longs.addressOf(0), longs.addressOf(8L * 100)));
        }

        // a frame whose only column publishes its first 100 rows: windows above them have
        // nothing to ask for, and keep the window sizes they had
        try (MemoryCARWImpl longs = new MemoryCARWImpl(4_096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
            longs.jumpTo(8 * 100);
            final AddressedFrame frame = new AddressedFrame(1, rows);
            frame.set(0, longs.addressOf(0), 8L * 100, 0, 0);
            final RecordingFacade ff = new RecordingFacade(isWillNeed);
            final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
            readAhead.of(metadata(new int[]{ColumnType.LONG}));
            readAhead.ofFrame(frame, rows);
            long bytes = 0;
            for (long emitted = 0; emitted < rows; emitted += SLICE_ROWS) {
                bytes += advise(readAhead, ff, Math.max(0, rows - emitted - SLICE_ROWS));
            }
            Assert.assertEquals(8L * 100, bytes);
            Assert.assertEquals(1, ff.requestCount());
        }
    }

    // the windows a stream that never trusts checks a frame in memory in: its checks, a column at a time
    private static int checkedWindowsOfFrame(TestFrame frame, GenericRecordMetadata metadata) {
        final RecordingFacade ff = new RecordingFacade(true);
        ff.isResident = true;
        // without the faults of its thread, the stream trusts nothing
        ff.majorFaults = -1;
        final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
        readAhead.of(metadata);
        // the first window of the first frame goes out unchecked
        walk(readAhead, frame);
        final int checks = ff.residencyChecks;
        Assert.assertEquals(0, walk(readAhead, frame));
        Assert.assertEquals(0, (ff.residencyChecks - checks) % frame.getColumnCount());
        return (ff.residencyChecks - checks) / frame.getColumnCount();
    }

    private static void close(FiberRuntime runtime) {
        runtime.beginQuiesce();
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (runtime.state() != FiberRuntimeState.CLOSED && System.nanoTime() < deadline) {
            runtime.drain(64);
        }
        Assert.assertTrue(runtime.awaitClosed(deadline));
        runtime.closeAfterDrained();
    }

    // Builds an AddressedFrame of fixed-size columns with disjoint synthetic page-aligned
    // addresses (1 GiB stride), allocating no native memory.
    private static AddressedFrame fixedAddressedFrame(int[] types, long rows) {
        final AddressedFrame frame = new AddressedFrame(types.length, rows);
        for (int ci = 0; ci < types.length; ci++) {
            final long size = (long) ColumnType.sizeOf(types[ci]) * rows;
            frame.set(ci, (ci + 1L) << 30, size, 0, 0);
        }
        return frame;
    }

    // The fewest bytes the calling thread allocates in a round of frames of the stream, after
    // a warm-up: a round that allocates nothing shows that the compiled code allocates nothing
    // per frame. A parking stream parks and resumes after every frame.
    private static long leastAllocatedPerRound(com.sun.management.ThreadMXBean threadMXBean, QwpBackwardReadAhead readAhead, TestFrame frame, boolean isParking) {
        for (int f = 0; f < ALLOCATION_WARM_UP_FRAMES; f++) {
            walkAndPark(readAhead, frame, isParking);
        }
        long leastAllocated = Long.MAX_VALUE;
        for (int round = 0; round < ALLOCATION_ROUNDS; round++) {
            final long allocatedBefore = threadMXBean.getCurrentThreadAllocatedBytes();
            for (int f = 0; f < ALLOCATION_ROUND_FRAMES; f++) {
                walkAndPark(readAhead, frame, isParking);
            }
            leastAllocated = Math.min(leastAllocated, threadMXBean.getCurrentThreadAllocatedBytes() - allocatedBefore);
        }
        return leastAllocated;
    }

    private static GenericRecordMetadata metadata(int[] types) {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        for (int i = 0; i < types.length; i++) {
            // the short constructor refuses SYMBOL columns, which need symbol table parameters
            metadata.add(new TableColumnMetadata("c" + i, types[i], IndexType.NONE, 0, false, null));
        }
        return metadata;
    }

    // a carrier thread, bound for its whole life as the worker of a pool is, that runs what the test hands it
    private static ExecutorService newCarrier() {
        return Executors.newSingleThreadExecutor(worker -> {
            final Thread thread = new Thread(() -> {
                CarrierIdentity.bind();
                try {
                    worker.run();
                } finally {
                    CarrierIdentity.unbind();
                }
            });
            thread.setDaemon(true);
            return thread;
        });
    }

    private static void onAnotherThread(Runnable task) throws InterruptedException {
        final Throwable[] failure = {null};
        final Thread thread = new Thread(() -> {
            try {
                task.run();
            } catch (Throwable th) {
                failure[0] = th;
            }
        });
        thread.start();
        thread.join();
        if (failure[0] != null) {
            throw new AssertionError(failure[0]);
        }
    }

    private static <T> T runOn(ExecutorService carrier, Callable<T> task) throws Exception {
        try {
            return carrier.submit(task).get(30, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            throw new AssertionError(e.getCause());
        }
    }

    private static void setVarSizeColumn(
            AddressedFrame frame,
            int column,
            ColumnTypeDriver driver,
            MemoryCARWImpl aux,
            MemoryCARWImpl data,
            int lo,
            int hi
    ) {
        final long auxBase = aux.addressOf(0);
        frame.set(
                column,
                data.getAppendOffset() > 0 ? data.addressOf(0) : 0,
                driver.getDataVectorSizeAt(auxBase, hi - 1),
                auxBase + driver.getAuxVectorOffset(lo),
                driver.getAuxVectorOffset(hi) - driver.getAuxVectorOffset(lo)
        );
    }

    // two columns, LONG and DOUBLE, of 3,000 rows: 48,000 bytes in two 24,000-byte ranges
    private static TestFrame smallFrame() {
        return new TestFrame(new int[]{ColumnType.LONG, ColumnType.DOUBLE}, false, 0, 3_000);
    }

    private static void stop(ExecutorService carrier) throws InterruptedException {
        carrier.shutdown();
        Assert.assertTrue(carrier.awaitTermination(30, TimeUnit.SECONDS));
    }

    // The reads of the next frame of a stream that trusts its windows: the stream walks the frame
    // until it trusts it, then once more, and the facade records the reads of that last walk.
    private static RecordingFacade trustedFrameReads(PageFrame frame, GenericRecordMetadata metadata) {
        final RecordingFacade ff = new RecordingFacade(true);
        ff.isResident = true;
        final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
        readAhead.of(metadata);
        final long rows = frame.getPartitionHi() - frame.getPartitionLo();
        walkUntilTrusting(readAhead, ff, frame, rows);
        walk(readAhead, frame, rows);
        ff.clear();
        final int checks = ff.residencyChecks;
        Assert.assertEquals(0, walk(readAhead, frame, rows));
        Assert.assertEquals(checks, ff.residencyChecks);
        Assert.assertEquals(0, ff.requestCount());
        return ff;
    }

    // the windows a stream that trusts its windows reads a frame in memory in, a read of the thread's faults each
    private static int trustedWindowsOfFrame(PageFrame frame, GenericRecordMetadata metadata) {
        final RecordingFacade ff = new RecordingFacade(true);
        ff.isResident = true;
        final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
        readAhead.of(metadata);
        final long rows = frame.getPartitionHi() - frame.getPartitionLo();
        walkUntilTrusting(readAhead, ff, frame, rows);
        walk(readAhead, frame, rows);
        final int checks = ff.residencyChecks;
        final int faultReads = ff.faultReads;
        Assert.assertEquals(0, walk(readAhead, frame, rows));
        Assert.assertEquals(checks, ff.residencyChecks);
        return ff.faultReads - faultReads;
    }

    // the most bytes of data the rows [rowLo, rowHi) of the frame take in one var-size column
    private static long varDataBytes(TestFrame frame, long rowLo, long rowHi) {
        long bytes = 0;
        for (int ci = 0; ci < frame.getColumnCount(); ci++) {
            if (frame.isVarSize(ci) && frame.getAuxPageAddress(ci) != 0) {
                final long[] dataRange = frame.dataRange(ci, rowLo, rowHi);
                bytes = Math.max(bytes, dataRange[1] - dataRange[0]);
            }
        }
        return bytes;
    }

    // navigates to the frame and advises it slice by slice, top slice first, as the egress does
    private static long walk(QwpBackwardReadAhead readAhead, PageFrame frame, long rows) {
        readAhead.ofFrame(frame, rows);
        long bytes = 0;
        for (long emitted = 0; emitted < rows; ) {
            final long slice = Math.min(SLICE_ROWS, rows - emitted);
            bytes += readAhead.advise(rows - emitted - slice, 0);
            emitted += slice;
        }
        return bytes;
    }

    private static long walk(QwpBackwardReadAhead readAhead, TestFrame frame) {
        return walk(readAhead, frame, frame.rows);
    }

    private static void walkAndPark(QwpBackwardReadAhead readAhead, TestFrame frame, boolean isParking) {
        walk(readAhead, frame);
        if (isParking) {
            readAhead.park();
            readAhead.resume();
        }
    }

    // Walks frames of a stream down as the egress appends them, in batches of batchRows rows and
    // slices of at most SLICE_ROWS, and tells the read-ahead the lowest row of each frame the first
    // batch takes; returns the bytes the stream asked for, or read, by the end of the first batch.
    private static long walkStream(QwpBackwardReadAhead readAhead, RecordingFacade ff, PageFrame frame, long frameRows, int frames, long batchRows) {
        long firstBatchBytes = -1;
        long streamRows = 0;
        long batchLeft = batchRows;
        for (int f = 0; f < frames; f++) {
            readAhead.ofFrame(frame, frameRows);
            for (long emitted = 0; emitted < frameRows; ) {
                if (batchLeft == 0) {
                    batchLeft = batchRows;
                }
                final long slice = Math.min(Math.min(batchLeft, frameRows - emitted), SLICE_ROWS);
                final long lo = frameRows - emitted - slice;
                final boolean isFirstBatch = streamRows < batchRows;
                readAhead.advise(lo, isFirstBatch ? Math.max(0, lo + slice - batchLeft) : 0);
                emitted += slice;
                streamRows += slice;
                batchLeft -= slice;
                if (streamRows == batchRows) {
                    firstBatchBytes = ff.requestedBytes();
                }
            }
        }
        return firstBatchBytes;
    }

    // the stream's first frame, which it asks for whole without checking whether it is in memory
    private static void walkFirstFrame(QwpBackwardReadAhead readAhead, TestFrame frame) {
        Assert.assertEquals(frame.frameBytes(), walk(readAhead, frame));
    }

    // Walks a fixed-size AddressedFrame down in slices as the egress does, and returns the row
    // count of each window observed on column 0, top window first.
    private static LongList walkFixedWindows(AddressedFrame frame, int[] types, RecordingFacade ff) {
        final long rows = frame.getPartitionHi();
        final QwpBackwardReadAhead readAhead = new QwpBackwardReadAhead(ff);
        readAhead.of(metadata(types));
        readAhead.ofFrame(frame, rows);
        final long col0 = frame.getPageAddress(0);
        final int col0Size = ColumnType.sizeOf(types[0]);
        final LongList windows = new LongList();
        long advisedLo = rows;
        for (long emitted = 0; emitted < rows; emitted += SLICE_ROWS) {
            final long lo = Math.max(0, rows - emitted - SLICE_ROWS);
            advise(readAhead, ff, lo);
            final long windowLo = (ff.lowestWithin(col0, col0 + (long) col0Size * rows) - col0) / col0Size;
            if (windowLo < advisedLo) {
                windows.add(advisedLo - windowLo);
                advisedLo = windowLo;
            }
            Assert.assertTrue("lo=" + lo + " advisedLo=" + advisedLo, advisedLo <= lo);
        }
        Assert.assertEquals(0, advisedLo);
        return windows;
    }

    // Parks the stream on the calling thread, resumes it on another, walks the frame there, and
    // parks it there to resume it on the calling thread, as the egress moves a stream that waits
    // for its client from worker to worker; returns the bytes the walk asked for.
    private static long walkOnAnotherThread(QwpBackwardReadAhead readAhead, TestFrame frame) throws InterruptedException {
        final long[] bytes = {-1};
        readAhead.park();
        onAnotherThread(() -> {
            readAhead.resume();
            bytes[0] = walk(readAhead, frame);
            readAhead.park();
        });
        readAhead.resume();
        return bytes[0];
    }

    // Walks a new stream of small frames in memory on the calling thread until the stream
    // trusts them: its first frame, unchecked, the TRUST_STREAK frames it checks, and one
    // frame it trusts, which reads the faults of the thread as the last frame of the streak did.
    private static void walkUntilTrusted(QwpBackwardReadAhead readAhead, RecordingFacade ff, TestFrame frame) {
        walkFirstFrame(readAhead, frame);
        for (int f = 0; f < TRUST_STREAK; f++) {
            Assert.assertEquals(0, walk(readAhead, frame));
        }
        Assert.assertEquals(0, walk(readAhead, frame));
        Assert.assertEquals(2 * TRUST_STREAK, ff.residencyChecks);
        Assert.assertEquals(2, ff.faultReads);
    }

    // Walks frames of a new stream until it starts to trust its windows, which reads the faults of
    // its thread for the first time; returns the frames it walked.
    private static int walkUntilTrusting(QwpBackwardReadAhead readAhead, RecordingFacade ff, PageFrame frame, long rows) {
        int frames = 0;
        while (ff.faultReads == 0) {
            Assert.assertTrue("never trusted", frames < 4 * TRUST_STREAK);
            walk(readAhead, frame, rows);
            frames++;
        }
        return frames;
    }

    // yields the fiber that runs the code, and records the carrier it resumes on
    private static void yieldAndRecordCarrier(IntList carriers) {
        Assert.assertTrue(Fiber.yieldCooperatively());
        carriers.add(CarrierIdentity.current());
    }

    /**
     * Page frame whose column addresses and sizes the test sets directly.
     */
    static class AddressedFrame implements PageFrame {
        private final long[] auxAddresses;
        private final long[] auxSizes;
        private final long[] pageAddresses;
        private final long[] pageSizes;
        private final long rowCount;
        byte format = PartitionFormat.NATIVE;
        long partitionFrameState;

        AddressedFrame(int columnCount, long rowCount) {
            this.rowCount = rowCount;
            pageAddresses = new long[columnCount];
            pageSizes = new long[columnCount];
            auxAddresses = new long[columnCount];
            auxSizes = new long[columnCount];
        }

        @Override
        public long getAuxPageAddress(int columnIndex) {
            return auxAddresses[columnIndex];
        }

        @Override
        public long getAuxPageSize(int columnIndex) {
            return auxSizes[columnIndex];
        }

        @Override
        public int getColumnCount() {
            return pageAddresses.length;
        }

        @Override
        public byte getFormat() {
            return format;
        }

        @Override
        public IndexReader getIndexReader(int columnIndex, int direction) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getPageAddress(int columnIndex) {
            return pageAddresses[columnIndex];
        }

        @Override
        public long getPageSize(int columnIndex) {
            return pageSizes[columnIndex];
        }

        @Override
        public int getParquetRowGroup() {
            return -1;
        }

        @Override
        public int getParquetRowGroupHi() {
            return -1;
        }

        @Override
        public int getParquetRowGroupLo() {
            return -1;
        }

        @Override
        public long getPartitionFrameState() {
            return partitionFrameState;
        }

        @Override
        public long getPartitionHi() {
            return rowCount;
        }

        @Override
        public int getPartitionIndex() {
            return 0;
        }

        @Override
        public long getPartitionLo() {
            return 0;
        }

        void set(int column, long pageAddress, long pageSize, long auxAddress, long auxSize) {
            pageAddresses[column] = pageAddress;
            pageSizes[column] = pageSize;
            auxAddresses[column] = auxAddress;
            auxSizes[column] = auxSize;
        }
    }

    /**
     * Records the ranges the read-ahead asks the OS for, without asking it, or, where the OS
     * does not read advised pages, the ranges it reads itself, without reading them. It
     * reports every range out of memory, unless a test says otherwise, and the major faults a
     * test sets.
     */
    static final class RecordingFacade extends TestFilesFacadeImpl {
        private final boolean isWillNeedSupported;
        // [lo, hi) address pairs a test reports out of memory, whatever isResident says
        private final LongList missingRanges = new LongList();
        // [lo, hi) address pairs the stream advised, or read itself, in request order
        private final LongList ranges = new LongList();
        // [lo, hi) address pairs of the windows the stream read itself while it trusted them, in read order
        private final LongList trustedReads = new LongList();
        boolean faultOnMissingTouch;
        int faultReads;
        boolean isResident;
        long majorFaults;
        int residencyChecks;

        RecordingFacade(boolean isWillNeedSupported) {
            this.isWillNeedSupported = isWillNeedSupported;
        }

        @Override
        public long getThreadMajorFaults() {
            // a stream that reads its windows itself trusts none, so it needs no faults
            Assert.assertTrue("read the faults of a stream that reads its windows itself", isWillNeedSupported);
            faultReads++;
            return majorFaults;
        }

        @Override
        public boolean isMadviseWillNeedSupported() {
            return isWillNeedSupported;
        }

        @Override
        public boolean isPageCacheResident(long address, long len) {
            Assert.assertTrue("len=" + len, len > 0);
            // a stream that reads its windows itself checks none: a page in memory costs a load
            Assert.assertTrue("checked a window it reads itself", isWillNeedSupported);
            residencyChecks++;
            for (int i = 0, n = missingRanges.size(); i < n; i += 2) {
                if (address < missingRanges.getQuick(i + 1) && address + len > missingRanges.getQuick(i)) {
                    return false;
                }
            }
            return isResident;
        }

        @Override
        public int madviseWillNeed(long address, long len) {
            Assert.assertTrue("len=" + len, len > 0);
            Assert.assertTrue("advised where the OS does not read advised pages", isWillNeedSupported);
            ranges.add(address, address + len);
            return 1;
        }

        // Records the range without reading it, so a frame can stand for data at an address that
        // maps nothing, and returns its length, which the stream adds to its touch sink. Where the
        // OS reads advised pages, the stream reads only the windows it trusts.
        @Override
        public long touchPages(long address, long len) {
            Assert.assertTrue("len=" + len, len > 0);
            if (faultOnMissingTouch) {
                for (int i = 0, n = missingRanges.size(); i < n; i += 2) {
                    if (address < missingRanges.getQuick(i + 1) && address + len > missingRanges.getQuick(i)) {
                        majorFaults++;
                        break;
                    }
                }
            }
            (isWillNeedSupported ? trustedReads : ranges).add(address, address + len);
            return len;
        }

        // bytes of [lo, hi) the requests, or the reads of trusted windows, cover
        long anyCoveredWithin(long lo, long hi) {
            final LongList all = new LongList();
            all.add(ranges);
            all.add(trustedReads);
            return coveredWithin(all, lo, hi);
        }

        void assertTiles(String context, long lo, long hi) {
            assertTiles(context, ranges, lo, hi);
        }

        // the reads of trusted windows within [lo, hi) cover it once, without gaps or overlaps
        void assertTrustedTiles(String context, long lo, long hi) {
            assertTiles(context + ", trusted", trustedReads, lo, hi);
        }

        // every request, and every read of a trusted window, lies inside one of the frame's published page or aux extents
        void assertWithinExtents(String context, PageFrame frame) {
            assertWithinExtents(context, frame, ranges);
            assertWithinExtents(context + ", trusted", frame, trustedReads);
        }

        void clear() {
            ranges.clear();
            trustedReads.clear();
        }

        // reports nothing out of memory any more, beyond what isResident says
        void clearMisses() {
            missingRanges.clear();
        }

        boolean contains(long lo, long hi) {
            for (int i = 0, n = ranges.size(); i < n; i += 2) {
                if (ranges.getQuick(i) == lo && ranges.getQuick(i + 1) == hi) {
                    return true;
                }
            }
            return false;
        }

        // bytes of [lo, hi) the requests cover
        long coveredWithin(long lo, long hi) {
            return coveredWithin(ranges, lo, hi);
        }

        int indexOf(long lo, long hi) {
            for (int i = 0, n = ranges.size(); i < n; i += 2) {
                if (ranges.getQuick(i) == lo && ranges.getQuick(i + 1) == hi) {
                    return i / 2;
                }
            }
            return -1;
        }

        long lowestWithin(long lo, long hi) {
            long lowest = hi;
            for (int i = 0, n = ranges.size(); i < n; i += 2) {
                if (ranges.getQuick(i) >= lo && ranges.getQuick(i + 1) <= hi) {
                    lowest = Math.min(lowest, ranges.getQuick(i));
                }
            }
            return lowest;
        }

        // reports [lo, hi) out of memory
        void miss(long lo, long hi) {
            missingRanges.add(lo, hi);
        }

        String rangesToString() {
            return ranges.toString();
        }

        int requestCount() {
            return ranges.size() / 2;
        }

        long requestedBytes() {
            return bytes(ranges);
        }

        // bytes of [lo, hi) the reads of trusted windows cover
        long trustedCoveredWithin(long lo, long hi) {
            return coveredWithin(trustedReads, lo, hi);
        }

        long trustedReadBytes() {
            return bytes(trustedReads);
        }

        int trustedReadCount() {
            return trustedReads.size() / 2;
        }

        // the longest read of a trusted window
        long trustedReadMaxLength() {
            long max = 0;
            for (int i = 0, n = trustedReads.size(); i < n; i += 2) {
                max = Math.max(max, trustedReads.getQuick(i + 1) - trustedReads.getQuick(i));
            }
            return max;
        }

        private static void assertTiles(String context, LongList ranges, long lo, long hi) {
            final LongList within = new LongList();
            for (int i = 0, n = ranges.size(); i < n; i += 2) {
                if (ranges.getQuick(i) >= lo && ranges.getQuick(i + 1) <= hi) {
                    within.add(ranges.getQuick(i), ranges.getQuick(i + 1));
                }
            }
            // sort the pairs by their start; requests come top down, so reverse insertion
            final int pairs = within.size() / 2;
            final long[][] sorted = new long[pairs][];
            for (int p = 0; p < pairs; p++) {
                sorted[p] = new long[]{within.getQuick(2 * p), within.getQuick(2 * p + 1)};
            }
            Arrays.sort(sorted, Comparator.comparingLong(a -> a[0]));
            long next = lo;
            for (long[] r : sorted) {
                Assert.assertEquals(context + ": gap or overlap at " + (r[0] - lo), next, r[0]);
                next = r[1];
            }
            Assert.assertEquals(context + ": requests end short", hi, next);
        }

        private static void assertWithinExtents(String context, PageFrame frame, LongList ranges) {
            for (int i = 0, n = ranges.size(); i < n; i += 2) {
                final long lo = ranges.getQuick(i);
                final long hi = ranges.getQuick(i + 1);
                boolean isInside = false;
                for (int ci = 0, cn = frame.getColumnCount(); ci < cn && !isInside; ci++) {
                    isInside = isInside(lo, hi, frame.getPageAddress(ci), frame.getPageSize(ci))
                            || isInside(lo, hi, frame.getAuxPageAddress(ci), frame.getAuxPageSize(ci));
                }
                Assert.assertTrue(context + ": request [" + lo + ", " + hi + ") outside the frame", isInside);
            }
        }

        private static long bytes(LongList ranges) {
            long bytes = 0;
            for (int i = 0, n = ranges.size(); i < n; i += 2) {
                bytes += ranges.getQuick(i + 1) - ranges.getQuick(i);
            }
            return bytes;
        }

        private static long coveredWithin(LongList ranges, long lo, long hi) {
            final int n = ranges.size() / 2;
            final long[][] clipped = new long[n][];
            int k = 0;
            for (int i = 0; i < n; i++) {
                final long a = Math.max(lo, ranges.getQuick(2 * i));
                final long b = Math.min(hi, ranges.getQuick(2 * i + 1));
                if (b > a) {
                    clipped[k++] = new long[]{a, b};
                }
            }
            Arrays.sort(clipped, 0, k, Comparator.comparingLong(r -> r[0]));
            long covered = 0;
            long end = lo;
            for (int i = 0; i < k; i++) {
                final long a = Math.max(end, clipped[i][0]);
                if (clipped[i][1] > a) {
                    covered += clipped[i][1] - a;
                    end = clipped[i][1];
                }
            }
            return covered;
        }

        private static boolean isInside(long lo, long hi, long address, long size) {
            return address != 0 && lo >= address && hi <= address + size;
        }
    }

    /**
     * Rows of columns of the given types, published as a backward page frame publishes them, with
     * value sizes a test picks. Fixed-size columns hold values in memory. A var-size column holds
     * aux entries in memory, laid out as its type's driver reads them, over data at an address
     * that maps nothing: the advise path passes data addresses to the facade and never reads them,
     * so a frame can stand for gigabytes of long values. A var-size column starts as a column top.
     */
    static final class SyntheticFrame extends AddressedFrame implements AutoCloseable {
        private static final long FAKE_DATA_ADDRESS = 1L << 44;
        final long rows;
        // columns whose aux entries point anywhere, so their data ranges mean nothing
        private final IntList hostileColumns = new IntList();
        private final ObjList<MemoryCARWImpl> memories = new ObjList<>();
        private final int[] types;

        SyntheticFrame(int[] types, long rows) {
            super(types.length, rows);
            this.types = types;
            this.rows = rows;
            for (int ci = 0; ci < types.length; ci++) {
                if (!ColumnType.isVarSize(types[ci])) {
                    final long size = ColumnType.sizeOf(types[ci]) * rows;
                    final MemoryCARWImpl values = memory();
                    values.jumpTo(size);
                    set(ci, values.addressOf(0), size, 0, 0);
                }
            }
        }

        @Override
        public void close() {
            Misc.freeObjList(memories);
        }

        // every byte the rows [rowLo, rowHi) take, of every column, has been asked for
        void assertCovered(String context, RecordingFacade ff, long rowLo, long rowHi) {
            final LongList ranges = rangesOfRows(rowLo, rowHi);
            for (int i = 0, n = ranges.size(); i < n; i += 2) {
                final long lo = ranges.getQuick(i);
                final long hi = ranges.getQuick(i + 1);
                Assert.assertEquals(context + ": range of " + (hi - lo) + " bytes", hi - lo, ff.coveredWithin(lo, hi));
            }
        }

        // every byte of every column has been asked for once
        void assertTiled(String context, RecordingFacade ff) {
            final LongList ranges = rangesOfRows(0, rows);
            for (int i = 0, n = ranges.size(); i < n; i += 2) {
                ff.assertTiles(context, ranges.getQuick(i), ranges.getQuick(i + 1));
            }
        }

        // bytes the rows [rowLo, rowHi) take over all columns: values, aux entries and data
        long bytesOfRows(long rowLo, long rowHi) {
            final LongList ranges = rangesOfRows(rowLo, rowHi);
            long bytes = 0;
            for (int i = 0, n = ranges.size(); i < n; i += 2) {
                bytes += ranges.getQuick(i + 1) - ranges.getQuick(i);
            }
            return bytes;
        }

        // Sets var-size column ci to data that the frame publishes without aux entries to tell
        // its rows apart: with no aux address at all, or with one and no bytes behind it.
        SyntheticFrame dataWithoutAux(int ci, long dataSize, boolean hasAuxAddress) {
            long auxAddress = 0;
            if (hasAuxAddress) {
                // memory has an address once something is written to it
                final MemoryCARWImpl aux = memory();
                aux.putLong(0);
                auxAddress = aux.addressOf(0);
            }
            set(ci, dataAddress(ci), dataSize, auxAddress, 0);
            hostileColumns.add(ci);
            return this;
        }

        GenericRecordMetadata metadata() {
            return QwpBackwardReadAheadTest.metadata(types);
        }

        // Sets var-size column ci to aux entries that point at offsetOfRow(row), inside a data
        // extent of dataSize bytes or not, as a damaged or hostile frame source may publish them.
        SyntheticFrame offsets(int ci, long dataSize, LongUnaryOperator offsetOfRow) {
            final MemoryCARWImpl aux = memory();
            for (long r = 0; r < rows; r++) {
                putAuxEntry(aux, types[ci], offsetOfRow.applyAsLong(r), 1_000);
            }
            set(ci, dataAddress(ci), dataSize, aux.addressOf(0), aux.getAppendOffset());
            hostileColumns.add(ci);
            return this;
        }

        // The address ranges the rows [rowLo, rowHi) take in every column, as [lo, hi) pairs:
        // values, aux entries, and data, but for that of columns whose aux entries point anywhere.
        LongList rangesOfRows(long rowLo, long rowHi) {
            final LongList ranges = new LongList();
            for (int ci = 0; ci < types.length; ci++) {
                final int type = types[ci];
                if (!ColumnType.isVarSize(type)) {
                    final int size = ColumnType.sizeOf(type);
                    addRange(ranges, getPageAddress(ci) + rowLo * size, getPageAddress(ci) + rowHi * size);
                    continue;
                }
                final long auxAddress = getAuxPageAddress(ci);
                // a column top publishes no aux entries, and without them no row has data
                if (auxAddress == 0 || getAuxPageSize(ci) <= 0) {
                    continue;
                }
                final ColumnTypeDriver driver = ColumnType.getDriver(type);
                addRange(ranges, auxAddress + driver.getAuxVectorOffset(rowLo), auxAddress + driver.getAuxVectorOffset(rowHi));
                if (getPageAddress(ci) != 0 && !hostileColumns.contains(ci)) {
                    final long dataHi = rowHi < rows ? driver.getDataVectorOffset(auxAddress, rowHi) : getPageSize(ci);
                    addRange(ranges, getPageAddress(ci) + driver.getDataVectorOffset(auxAddress, rowLo), getPageAddress(ci) + dataHi);
                }
            }
            return ranges;
        }

        // Sets var-size column ci to rows whose values take valueBytes(row) bytes each, their data
        // from dataLo bytes into the column's data, where the frame of the rows before them ends.
        // VARCHARs of up to 9 bytes sit inline in the aux vector, and one of no bytes is NULL.
        SyntheticFrame values(int ci, long dataLo, LongUnaryOperator valueBytes) {
            final int type = types[ci];
            final MemoryCARWImpl aux = memory();
            long offset = dataLo;
            for (long r = 0; r < rows; r++) {
                final long size = valueBytes.applyAsLong(r);
                putAuxEntry(aux, type, offset, size);
                if (!ColumnType.isVarchar(type) || size > VarcharTypeDriver.VARCHAR_MAX_BYTES_FULLY_INLINED) {
                    offset += size;
                }
            }
            // as a backward page frame does, publish data up to where the frame's last row ends,
            // and no data address when no row of the column up to there takes data
            set(ci, offset > 0 ? dataAddress(ci) : 0, offset, aux.addressOf(0), aux.getAppendOffset());
            return this;
        }

        private static void addRange(LongList ranges, long lo, long hi) {
            if (hi > lo) {
                ranges.add(lo, hi);
            }
        }

        private static long dataAddress(int ci) {
            return FAKE_DATA_ADDRESS + ((long) ci << 40);
        }

        private static void putAuxEntry(MemoryCARWImpl aux, int type, long offset, long size) {
            if (ColumnType.isVarchar(type)) {
                // a header of the size and the flags, NULL 4 or inlined 1 above 4 flag bits; the
                // offset in the top 48 bits of the second long
                final long header = size == 0
                        ? VarcharTypeDriver.VARCHAR_HEADER_FLAG_NULL
                        : (size << 4) | (size <= VarcharTypeDriver.VARCHAR_MAX_BYTES_FULLY_INLINED ? 1 : 0);
                aux.putLong(header);
                aux.putLong(offset << 16);
            } else if (ColumnType.isArray(type)) {
                aux.putLong(offset);
                aux.putLong(size);
            } else {
                // STRING and BINARY: the offset alone
                aux.putLong(offset);
            }
        }

        private MemoryCARWImpl memory() {
            final MemoryCARWImpl memory = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
            memories.add(memory);
            return memory;
        }
    }

    /**
     * Rows {@code [lo, hi)} of fixed-size columns of the given types, followed, when asked,
     * by a STRING, a VARCHAR, a VARCHAR whose values all sit inline in its aux vector, and a
     * LONG column top; addressed the way the backward page-frame cursor publishes them.
     */
    private static final class TestFrame extends AddressedFrame implements AutoCloseable {
        final long rows;
        private final MemoryCARWImpl[] memories;
        private final int[] types;

        TestFrame(int[] fixedTypes, boolean withVarSize, int lo, int hi) {
            super(fixedTypes.length + (withVarSize ? 4 : 0), hi - lo);
            this.rows = hi - lo;
            final int columnCount = fixedTypes.length + (withVarSize ? 4 : 0);
            types = new int[columnCount];
            System.arraycopy(fixedTypes, 0, types, 0, fixedTypes.length);
            memories = new MemoryCARWImpl[fixedTypes.length + (withVarSize ? 6 : 0)];
            for (int ci = 0; ci < fixedTypes.length; ci++) {
                final int size = ColumnType.sizeOf(fixedTypes[ci]);
                final MemoryCARWImpl mem = memories[ci] = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                mem.jumpTo((long) size * hi);
                set(ci, mem.addressOf((long) size * lo), (long) size * (hi - lo), 0, 0);
            }
            if (withVarSize) {
                final int base = fixedTypes.length;
                types[base] = ColumnType.STRING;
                types[base + 1] = ColumnType.VARCHAR;
                types[base + 2] = ColumnType.VARCHAR;
                types[base + 3] = ColumnType.LONG;
                for (int m = base; m < memories.length; m++) {
                    memories[m] = new MemoryCARWImpl(1 << 20, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                }
                final MemoryCARWImpl strAux = memories[base];
                final MemoryCARWImpl strData = memories[base + 1];
                final MemoryCARWImpl vcAux = memories[base + 2];
                final MemoryCARWImpl vcData = memories[base + 3];
                final MemoryCARWImpl inlineAux = memories[base + 4];
                final MemoryCARWImpl inlineData = memories[base + 5];
                StringTypeDriver.INSTANCE.configureAuxMemO3RSS(strAux);
                for (int r = 0; r < hi; r++) {
                    if (r % 7 == 0) {
                        StringTypeDriver.INSTANCE.appendNull(strAux, strData);
                    } else {
                        StringTypeDriver.appendValue(strAux, strData, "string value " + r);
                    }
                    VarcharTypeDriver.appendValue(
                            vcAux,
                            vcData,
                            r % 5 == 0 ? null : new Utf8String(r % 3 == 0 ? "short" : "a varchar too long to inline " + r)
                    );
                    VarcharTypeDriver.appendValue(inlineAux, inlineData, new Utf8String("v" + (r % 10)));
                }
                setVarSizeColumn(this, base, StringTypeDriver.INSTANCE, strAux, strData, lo, hi);
                setVarSizeColumn(this, base + 1, VarcharTypeDriver.INSTANCE, vcAux, vcData, lo, hi);
                setVarSizeColumn(this, base + 2, VarcharTypeDriver.INSTANCE, inlineAux, inlineData, lo, hi);
                // a column top: no addresses, only the size hint a top frame publishes
                set(base + 3, 0, 8L * (hi - lo), 0, 0);
            }
        }

        @Override
        public void close() {
            for (MemoryCARWImpl mem : memories) {
                if (mem != null) {
                    mem.close();
                }
            }
        }

        // bytes of rows [rowLo, rowHi) over all columns: values, aux entries and data
        long bytesOfRows(long rowLo, long rowHi) {
            long bytes = 0;
            for (int ci = 0; ci < types.length; ci++) {
                final long[] range = rowRange(ci, rowLo, rowHi);
                bytes += range[1] - range[0];
                if (isVarSize(ci)) {
                    final long[] dataRange = dataRange(ci, rowLo, rowHi);
                    bytes += dataRange[1] - dataRange[0];
                }
            }
            return bytes;
        }

        // the data of rows [rowLo, rowHi) of a var-size column
        long[] dataRange(int ci, long rowLo, long rowHi) {
            final ColumnTypeDriver driver = ColumnType.getDriver(types[ci]);
            final long auxAddress = getAuxPageAddress(ci);
            final long dataLo = driver.getDataVectorOffset(auxAddress, rowLo);
            final long dataHi = rowHi < rows ? driver.getDataVectorOffset(auxAddress, rowHi) : getPageSize(ci);
            final long base = getPageAddress(ci);
            return base == 0 ? new long[]{0, 0} : new long[]{base + dataLo, base + dataHi};
        }

        // bytes of the frame's own rows over all columns: what reading the frame covers
        long frameBytes() {
            return bytesOfRows(0, rows);
        }

        // the ranges of the frame's rows that hold bytes, of values, aux entries and data
        int rangeCount() {
            int ranges = 0;
            for (int ci = 0; ci < types.length; ci++) {
                final long[] range = rowRange(ci, 0, rows);
                if (range[1] > range[0]) {
                    ranges++;
                }
                if (isVarSize(ci)) {
                    final long[] dataRange = dataRange(ci, 0, rows);
                    if (dataRange[1] > dataRange[0]) {
                        ranges++;
                    }
                }
            }
            return ranges;
        }

        boolean isVarSize(int ci) {
            return ColumnType.isVarSize(types[ci]);
        }

        GenericRecordMetadata metadata() {
            return QwpBackwardReadAheadTest.metadata(types);
        }

        // bytes of rows [rowLo, rowHi) of a fixed-size column, or of a var-size column's aux entries
        long[] rowRange(int ci, long rowLo, long rowHi) {
            if (isVarSize(ci)) {
                final ColumnTypeDriver driver = ColumnType.getDriver(types[ci]);
                final long auxAddress = getAuxPageAddress(ci);
                final long auxHi = rowHi < rows ? driver.getAuxVectorOffset(rowHi) : getAuxPageSize(ci);
                return new long[]{auxAddress + driver.getAuxVectorOffset(rowLo), auxAddress + auxHi};
            }
            final long address = getPageAddress(ci);
            if (address == 0) {
                return new long[]{0, 0};
            }
            final int size = ColumnType.sizeOf(types[ci]);
            return new long[]{address + rowLo * size, address + rowHi * size};
        }

        Saved clearAll() {
            final Saved saved = new Saved(getColumnCount());
            for (int ci = 0; ci < getColumnCount(); ci++) {
                saved.values[ci] = new long[]{getPageAddress(ci), getPageSize(ci), getAuxPageAddress(ci), getAuxPageSize(ci)};
                set(ci, 0, getPageSize(ci), 0, 0);
            }
            return saved;
        }

        void restore(Saved saved) {
            for (int ci = 0; ci < getColumnCount(); ci++) {
                final long[] v = saved.values[ci];
                set(ci, v[0], v[1], v[2], v[3]);
            }
        }

        static final class Saved {
            final long[][] values;

            Saved(int columnCount) {
                values = new long[columnCount][];
            }
        }
    }
}
