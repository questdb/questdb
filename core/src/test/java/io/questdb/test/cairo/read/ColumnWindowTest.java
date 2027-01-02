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

import io.questdb.PropertyKey;
import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.FullPartitionFrameCursorFactory;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.read.ChunkWindow;
import io.questdb.cairo.read.ColumnWindow;
import io.questdb.cairo.read.ExtentPlan;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.read.FileWindow;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.griffin.SqlException;
import io.questdb.std.DirectIntList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.Utf8SplitString;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The reads of a {@link ColumnWindow} of the column files of a table, through the page cache and past it: what its
 * buffers hold, checked against the values the table was written with or against the files, and what its reads ask the
 * files for.
 */
@RunWith(Parameterized.class)
public class ColumnWindowTest extends AbstractCairoTest {
    // the columns of table t, in the order the windows read them
    private static final int I = 1;
    private static final int L = 2;
    private static final PhaseCompletions PHASES = new PhaseCompletions();
    private static final int S = 4;
    private static final int TS = 0;
    private static final int V = 3;
    private static final int VARCHAR_BYTES = 20;
    private final boolean isDirect;

    public ColumnWindowTest(boolean isDirect) {
        this.isDirect = isDirect;
    }

    @Parameterized.Parameters(name = "direct={0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{{false}, {true}});
    }

    @Test
    public void testReadMemoryAlignmentGrowthAndZeroByteFree() throws Exception {
        // Reusing a window from buffered alignment (8) to direct alignment (4096) where rawSize fits the smaller
        // direct read must recompute the 4096-aligned address; opening a 0-extent ChunkWindow must free memory cleanly
        // without issuing a 0-byte malloc (mallocCount == freeCount).
        if (isDirect) {
            return;
        }
        assertMemoryLeak(() -> {
            createTable(4_096);
            try (Fixture buffered = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE)) {
                final ColumnWindow window = new ColumnWindow();
                final IoTableReader directIo = new IoTableReader(configuration);
                final IntList allCols = new IntList();
                for (int i = 0; i < 5; i++) {
                    allCols.add(i);
                }
                directIo.of(buffered.reader, allCols, false, true);
                final IoPartition directPart = directIo.acquirePartition(0);
                try {
                    // 1. Allocate 8 KiB at alignment 8 (2048 ints).
                    window.of(buffered.io, buffered.queue, buffered.tracker, completing(ignore -> {
                    }), false, 0, 0);
                    window.read(buffered.partition, 0, 2_048, columnSet(I), null);
                    await(window);
                    Assert.assertTrue(window.release(new RecordingOwner(false)));

                    // 2. Reuse the same window at alignment 4096 for 4 KiB (1024 ints) -> rawSize (8 KiB) already fits
                    //    size (4 KiB + 4 KiB slack = 8 KiB) so ReadMemory reuses raw and MUST recompute 4096-alignment.
                    window.of(directIo, buffered.queue, buffered.tracker, completing(ignore -> {
                    }), false, 0, 0);
                    window.read(directPart, 0, 1_024, columnSet(I), null);
                    await(window);
                    final long alignment = directIo.getReadAlignment();
                    Assert.assertEquals(0, window.getDataAddress(I) % alignment);
                    assertRows(window, I, 0, 1_024);
                    Assert.assertTrue(window.release(new RecordingOwner(false)));
                } finally {
                    window.close();
                    directPart.release();
                    directIo.close();
                }
            }

            // 3. Zero-extent ChunkWindow calls ReadMemory.allocate(0, alignment): must free with 0 extra mallocs.
            execute("CREATE TABLE pq_zero (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO pq_zero SELECT x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(100)");
            execute("INSERT INTO pq_zero VALUES (999, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pq_zero CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            try (Fixture pq = new Fixture("pq_zero", 2, TestFilesFacadeImpl.INSTANCE);
                 ChunkWindow chunk = new ChunkWindow()) {
                chunk.of(pq.io, pq.queue, pq.tracker, ignore -> {
                });
                chunk.open(pq.partition, 0, columnSet(0));
                final long mallocBefore = Unsafe.getMallocCount();
                final long freeBefore = Unsafe.getFreeCount();
                chunk.open(pq.partition, 0, new IntHashSet());
                Assert.assertEquals("0-byte allocate must not call malloc", mallocBefore, Unsafe.getMallocCount());
                Assert.assertTrue("0-byte allocate must free previous memory", Unsafe.getFreeCount() >= freeBefore);
            }
        });
    }

    @Test
    public void testKeepRestFreesOldMemoryWhenEmptyAndClearsSelectedRows() throws Exception {
        assertMemoryLeak(() -> {
            createTable(2_048);
            try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE);
                 DirectIntList selected = rows(1, 3, 5, 7, 9)) {
                final ColumnWindow rest = fixture.newWindow();
                // Populate rest with a selected-rows read so rows != null, slots != empty, and buffers are allocated.
                rest.readRows(fixture.partition, 0, 100, columnSet(I, L), selected);
                await(rest);
                Assert.assertEquals(selected.size(), rest.getRowCount());
                Assert.assertTrue(rest.getSlotAddress(I) != 0);
                Assert.assertTrue(rest.getCapacity() > 0);

                // Read an exact alignment-aligned full-range window [0, 1024) of LONG (8_192 bytes, multiple of 4096)
                // so the carried rest past requestedHi is empty (lo == hi).
                final ColumnWindow aligned = fixture.newWindow();
                aligned.read(fixture.partition, 0, 1_024, columnSet(L), null);
                await(aligned);
                Assert.assertEquals(0L, aligned.keepRestBytes());

                rest.keepRest(aligned);
                // M4-M3: empty rest must release rest's previous native buffers and clear stale selected rows/slots.
                Assert.assertEquals("empty keepRest must free previous native memory", 0L, rest.getCapacity());
                Assert.assertEquals(1_024L, rest.getRowCount());
                Assert.assertEquals(0L, rest.getSlotAddress(I));
                Assert.assertEquals(0L, rest.getSlotAddress(L));
                Assert.assertEquals(aligned.getCapacity(), fixture.tracker.getUsed());

                // Narrowed window with unread trailing aux bytes: keepRestBytes() must match rest.getCapacity()
                // after keepRest(), for both forward and backward scan directions.
                for (boolean isBackward : new boolean[]{false, true}) {
                    final ColumnWindow narrowed = fixture.newWindow(isBackward, 512, 1);
                    narrowed.read(fixture.partition, 0, 1_024, columnSet(V, S), null);
                    await(narrowed);
                    Assert.assertTrue(narrowed.getRowCount() < 1_024L);
                    final long expectedRestBytes = narrowed.keepRestBytes();
                    Assert.assertTrue("expected non-zero keepRestBytes for narrowed window", expectedRestBytes > 0);
                    final ColumnWindow copy = fixture.newWindow(isBackward, 0, 0);
                    copy.keepRest(narrowed);
                    Assert.assertEquals(expectedRestBytes, copy.getCapacity());
                }
            }
        });
    }

    @Test
    public void testWindowPhaseSubmitsAllExtentsUnderSinglePoolLock() throws Exception {
        assertMemoryLeak(() -> {
            createTable(2_048);
            try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE, 2);
                 DirectIntList selected = rows(0, 500, 1_000, 1_500, 2_000)) {
                final ColumnWindow window = fixture.newWindow();
                // All 5 columns (TS, I, L fixed + V, S var-size): Phase 1 submits 5 extents, Phase 2 submits 2 data extents.
                // Batch submit must acquire FileReadPool.lock ONCE per phase (2 total), NOT 7 times!
                final long locksBefore = fixture.pool.getSubmitLockCount();
                window.read(fixture.partition, 0, 2_048, null, null);
                await(window);
                final long locksDelta = fixture.pool.getSubmitLockCount() - locksBefore;
                Assert.assertEquals("5-column 2-phase window must acquire FileReadPool lock once per phase", 2L, locksDelta);
                assertRows(window, TS, 0, 2_048);
                assertRows(window, I, 0, 2_048);
                assertRows(window, L, 0, 2_048);
                assertRows(window, V, 0, 2_048);
                assertRows(window, S, 0, 2_048);

                // Selected-rows read with 5 spaced rows across all 5 columns (many extents per phase): still 2 lock acquisitions!
                final long selLocksBefore = fixture.pool.getSubmitLockCount();
                window.readRows(fixture.partition, 0, 2_048, null, selected);
                await(window);
                final long selLocksDelta = fixture.pool.getSubmitLockCount() - selLocksBefore;
                Assert.assertEquals("multi-extent selected-rows window must acquire FileReadPool lock once per phase", 2L, selLocksDelta);
                assertSelectedRows(window, 0, selected);
            }
        });
    }

    @Test
    public void testWindowReadsSetListenerConcurrentRace() throws Exception {
        // Stresses Dekker ordering between ChunkWindow.setListener() and WindowReads.complete() across 200 phases:
        // every single phase must either observe advance() == true or fire the newly installed listener (0 missed wakes).
        if (isDirect) {
            return;
        }
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pq_race (x LONG, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO pq_race SELECT x, rpad(x::VARCHAR, 120, '.'), ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(2_000)");
            execute("INSERT INTO pq_race VALUES (9999, 'tail', '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pq_race CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            try (Fixture pq = new Fixture("pq_race", 3, TestFilesFacadeImpl.INSTANCE, 2);
                 ChunkWindow chunk = new ChunkWindow()) {
                final IntHashSet cols = columnSet(0, 1, 2);
                for (int iter = 0; iter < 200; iter++) {
                    final CountDownLatch done = new CountDownLatch(1);
                    final FileWindow.Listener initial = ignore -> {
                    };
                    final FileWindow.Listener swapped = ignore -> done.countDown();
                    chunk.of(pq.io, pq.queue, pq.tracker, initial);
                    chunk.open(pq.partition, 0, cols);
                    chunk.readColumns(cols);
                    // Race setListener() against the pool threads completing readColumns(), then check advance()
                    // just like IoMorselReader.transferPrefetch() -> awaitReads() does.
                    chunk.setListener(swapped);
                    if (!chunk.advance()) {
                        Assert.assertTrue("missed listener wakeup at iter=" + iter, done.await(10, TimeUnit.SECONDS));
                        Assert.assertTrue(chunk.advance());
                    }
                    Assert.assertTrue(chunk.release(new RecordingOwner(false)));
                    chunk.detachPartition();
                }
            }
        });
    }

    @Test
    public void testAdjacentSelectedRowsShareTheBytesTheyBothNeed() throws Exception {
        assertMemoryLeak(() -> {
            createTable(100);
            try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE); DirectIntList rows = rows(5, 6, 7)) {
                final ColumnWindow window = fixture.newWindow();
                window.readRows(fixture.partition, 0, 100, null, rows);
                await(window);
                assertSelectedRows(window, 0, rows);
                // the three STRING rows need four entries of their N+1 aux file, and their data adjoins
                Assert.assertEquals(3 * (Long.BYTES + Integer.BYTES + Long.BYTES + 16 + VARCHAR_BYTES) + 4 * Long.BYTES
                        + stringOffset(8) - stringOffset(5), window.getNeededBytes());
            }
        });
    }

    @Test
    public void testBufferKeepsItsMemoryForReadsOfHalfItsBytesAndMore() throws Exception {
        assertMemoryLeak(() -> {
            createTable(8_000);
            try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE)) {
                final ColumnWindow window = fixture.newWindow();
                window.read(fixture.partition, 0, 8_000, columnSet(I), null);
                await(window);
                final long capacity = window.getCapacity();
                window.read(fixture.partition, 0, 4_000, columnSet(I), null);
                await(window);
                assertRows(window, I, 0, 4_000);
                Assert.assertEquals(capacity, window.getCapacity());
                // a read of a quarter of the bytes gives the memory back
                window.read(fixture.partition, 0, 2_000, columnSet(I), null);
                await(window);
                assertRows(window, I, 0, 2_000);
                Assert.assertTrue(window.getCapacity() < capacity);
                Assert.assertEquals(window.getCapacity(), fixture.tracker.getUsed());
            }
        });
    }

    @Test
    public void testColumnOfItsSetBelowItsTopReadsNothing() throws Exception {
        assertMemoryLeak(() -> {
            createTable(3_000);
            execute("ALTER TABLE t ADD COLUMN n LONG");
            execute("ALTER TABLE t ADD COLUMN m VARCHAR");
            execute("INSERT INTO t (ts, i, l, v, s, n, m) SELECT ((3_000 + x) * 1_000_000)::TIMESTAMP, 0, 0, '', '', x, 'm' || x FROM long_sequence(100)");
            try (Fixture fixture = new Fixture("t", 7, TestFilesFacadeImpl.INSTANCE); DirectIntList rows = rows(1, 5)) {
                final ColumnWindow window = fixture.newWindow();
                window.read(fixture.partition, 0, 2_048, columnSet(I, 5), null);
                await(window);
                Assert.assertTrue(window.isRead(5));
                Assert.assertTrue(window.isAbsent(5));
                Assert.assertEquals(0, window.getDataAddress(5));
                Assert.assertEquals(0, window.getDataSize(5));
                assertRows(window, I, 0, 2_048);
                Assert.assertEquals(2_048 * Integer.BYTES, window.getNeededBytes());
                Assert.assertEquals(aligned(0, 2_048 * Integer.BYTES), window.getReadBytes());

                window.readRows(fixture.partition, 0, 2_048, columnSet(I, 5), rows);
                await(window);
                Assert.assertTrue(window.isAbsent(5));
                Assert.assertEquals(0, window.getSlotAddress(5));
                assertSelectedRows(window, 0, rows, I);
                Assert.assertEquals(2 * Integer.BYTES, window.getNeededBytes());

                // a window whose rows exceed its limit holds fewer rows, of which a VARCHAR below its top has no data
                final ColumnWindow narrow = fixture.newWindow(false, 2 * (16 + VARCHAR_BYTES));
                narrow.read(fixture.partition, 0, 2_048, columnSet(V, 6), null);
                await(narrow);
                Assert.assertEquals(2, narrow.getRowCount());
                Assert.assertTrue(narrow.isAbsent(6));
                assertRows(narrow, V, 0, 2);
            }
        });
    }

    @Test
    public void testCorruptDataOffsetFailsTheWindow() throws Exception {
        assertMemoryLeak(() -> {
            createTable(8_193);
            final FaultyReads ff = new FaultyReads();
            try (Fixture fixture = new Fixture("t", 5, ff); DirectIntList rows = rows(0, 2_048, 4_096, 6_144, 8_192)) {
                final ColumnWindow window = fixture.newWindow();
                final long auxFd = fixture.partition.getAuxFd(S);
                // the start of the data of row 4_096 negative, or below that of the row before; its end, the start of
                // the row after, below its start, or a terabyte past it
                final long start = stringOffset(4_096);
                final long end = stringOffset(4_097);
                final long[][] corruptions = {{4_096, -5, -5, end}, {4_096, stringOffset(1_000), stringOffset(1_000), end},
                        {4_097, start - 1, start, start - 1}, {4_097, start + (1L << 40), start, start + (1L << 40)}};
                for (long[] corruption : corruptions) {
                    ff.corrupt(auxFd, corruption[0] * Long.BYTES, corruption[1]);
                    window.readRows(fixture.partition, 0, 8_193, columnSet(I, S), rows);
                    assertInvalidOffsets(window, "rowLo=4096, rowHi=4097, dataLo=" + corruption[2] + ", dataHi=" + corruption[3] + ']');
                }
                // a window of every row of rows [100, 2_100): its first start negative, its end below it, or a terabyte
                // past it
                final long[][] rangeCorruptions = {{100, -5, -5, stringOffset(2_100)}, {2_100, stringOffset(99), stringOffset(100), stringOffset(99)},
                        {2_100, stringOffset(100) + (1L << 40), stringOffset(100), stringOffset(100) + (1L << 40)}};
                for (long[] corruption : rangeCorruptions) {
                    ff.corrupt(auxFd, corruption[0] * Long.BYTES, corruption[1]);
                    window.read(fixture.partition, 100, 2_100, columnSet(I, S), null);
                    assertInvalidOffsets(window, "rowLo=100, rowHi=2100, dataLo=" + corruption[2] + ", dataHi=" + corruption[3] + ']');
                }
                ff.corrupt(-1, 0, 0);
                window.readRows(fixture.partition, 0, 8_193, columnSet(I, S), rows);
                await(window);
                assertSelectedRows(window, 0, rows, I, S);
            }
        });
    }

    @Test
    public void testDroppedQueuedReadsOfExtentsLeaveOnlyTheReadInProgress() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, 0);
        assertMemoryLeak(() -> {
            createTable(8_193);
            final FaultyReads ff = new FaultyReads();
            final CountDownLatch gate = new CountDownLatch(1);
            final CountDownLatch gateEntered = new CountDownLatch(1);
            ff.hold(gate, gateEntered);
            try (Fixture fixture = new Fixture("t", 5, ff, 1); DirectIntList rows = rows(0, 2_048, 4_096, 6_144, 8_192)) {
                // the one thread of the pool holds the read of the first of the five extents of i, the rest wait queued
                final ColumnWindow window = fixture.newWindow();
                window.readRows(fixture.partition, 0, 8_193, columnSet(I), rows);
                Assert.assertTrue(gateEntered.await(60, TimeUnit.SECONDS));
                window.dropQueuedReads();
                Assert.assertEquals(aligned(0, Integer.BYTES), window.getReadBytes());

                // a window whose reads all wait queued has none in flight once it drops them
                final ColumnWindow queued = fixture.newWindow();
                queued.readRows(fixture.partition, 0, 8_193, columnSet(L), rows);
                queued.dropQueuedReads();
                Assert.assertEquals(0, queued.getReadBytes());
                Assert.assertTrue(queued.isSettled());

                gate.countDown();
                awaitSettled(window);
                Assert.assertFalse(window.advance());
                Assert.assertEquals(1, ff.countReads(fixture.partition.getDataFd(I)));
                Assert.assertEquals(0, ff.countReads(fixture.partition.getDataFd(L)));
                window.readRows(fixture.partition, 0, 8_193, columnSet(I), rows);
                await(window);
                assertSelectedRows(window, 0, rows, I);
                queued.readRows(fixture.partition, 0, 8_193, columnSet(L), rows);
                await(queued);
                assertSelectedRows(queued, 0, rows, L);

                // the window, which copies the block of i whole from the window before, reads only l, which the thread
                // of the pool holds: none of its reads waits queued
                final ColumnWindow before = fixture.newWindow();
                before.read(fixture.partition, 0, 2_049, columnSet(I), null);
                await(before);
                final CountDownLatch carriedGate = new CountDownLatch(1);
                final CountDownLatch carriedGateEntered = new CountDownLatch(1);
                ff.hold(carriedGate, carriedGateEntered);
                window.read(fixture.partition, 2_049, 2_050, columnSet(I, L), before);
                Assert.assertTrue(carriedGateEntered.await(60, TimeUnit.SECONDS));
                window.dropQueuedReads();
                Assert.assertEquals(aligned(2_049 * Long.BYTES, 2_050 * Long.BYTES), window.getReadBytes());
                carriedGate.countDown();
                awaitSettled(window);
                window.read(fixture.partition, 2_049, 2_050, columnSet(I, L), before);
                await(window);
                assertRows(window, I, 2_049, 2_050);
                assertRows(window, L, 2_049, 2_050);
            }
        });
    }

    @Test
    public void testFullyCarriedRangeTakesNoRead() throws Exception {
        assertMemoryLeak(() -> {
            createTable(4_097);
            try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE)) {
                final ColumnWindow first = fixture.newWindow();
                final ColumnWindow second = fixture.newWindow();
                final ColumnWindow third = fixture.newWindow();
                first.read(fixture.partition, 0, 2_049, columnSet(I), null);
                await(first);
                // row 2_049 of i lies in the block at the end of the first window, which the second copies whole
                second.read(fixture.partition, 2_049, 2_050, columnSet(I), first);
                await(second);
                Assert.assertEquals(Integer.BYTES, second.getNeededBytes());
                Assert.assertEquals(0, second.getReadBytes());
                assertRows(second, I, 2_049, 2_050);
                // past the page cache, the third copies the block from what the second copied; through it, row 2_050
                // starts a long of its own
                third.read(fixture.partition, 2_050, 4_097, columnSet(I), second);
                await(third);
                Assert.assertEquals(aligned(2_050 * Integer.BYTES, 4_097 * Integer.BYTES) - (isDirect ? fixture.io.getReadAlignment() : 0),
                        third.getReadBytes());
                assertRows(third, I, 2_050, 4_097);
            }
        });
    }

    @Test
    public void testManySelectedRowsTakeAtMostTheCappedReads() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, 0);
        assertMemoryLeak(() -> {
            final int selectedCount = ExtentPlan.MAX_EXTENTS + 500;
            final int tableRows = selectedCount * 8;
            final int lastRowEnd = (selectedCount - 1) * 8 + 1;
            createTable(tableRows);
            final FaultyReads ff = new FaultyReads();
            // selectedCount rows 8 rows apart, whose values of i lie 28 bytes apart: through the page cache, more reads than the
            // cap allows, which merges them
            final DirectIntList rows = new DirectIntList(selectedCount, MemoryTag.NATIVE_DEFAULT);
            try (Fixture fixture = new Fixture("t", 5, ff); rows) {
                for (int row = 0; row < tableRows; row += 8) {
                    rows.add(row);
                }
                final ColumnWindow window = fixture.newWindow();
                window.readRows(fixture.partition, 0, tableRows, columnSet(I, V), rows);
                await(window);
                assertSelectedRows(window, 0, rows, I, V);
                for (long fd : new long[]{fixture.partition.getDataFd(I), fixture.partition.getAuxFd(V), fixture.partition.getDataFd(V)}) {
                    Assert.assertTrue(ff.countReads(fd) <= ExtentPlan.MAX_EXTENTS);
                }
                Assert.assertEquals(1, ff.countReads(fixture.partition.getDataFd(I)));
                Assert.assertEquals(aligned(0, (long) lastRowEnd * Integer.BYTES) + aligned(0, (long) lastRowEnd * 16) + aligned(0, (long) lastRowEnd * VARCHAR_BYTES),
                        window.getReadBytes());
            }
        });
    }

    @Test
    public void testMemoryLimitFailsTheWindowWithoutALeak() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, 0);
        assertMemoryLeak(() -> {
            createTable(8_193);
            // the tracker of the fixture takes the limit
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16 * 1024);
            try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE); DirectIntList rows = rows(0, 2_048, 4_096, 6_144, 8_192)) {
                final ColumnWindow window = fixture.newWindow();
                try {
                    // buffers of at least 4 KiB each for seven files exceed the limit
                    window.readRows(fixture.partition, 0, 8_193, null, rows);
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
                awaitSettled(window);
                Assert.assertEquals(window.getCapacity(), fixture.tracker.getUsed());
            }
        });
    }

    @Test
    public void testReadFailureOfADataExtentFailsTheWindow() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, 0);
        assertMemoryLeak(() -> {
            createTable(8_193);
            final FaultyReads ff = new FaultyReads();
            try (Fixture fixture = new Fixture("t", 5, ff); DirectIntList rows = rows(0, 2_048, 4_096, 6_144, 8_192)) {
                // the data of v of row 4_096
                ff.fail(fixture.partition.getDataFd(V), 4_096L * VARCHAR_BYTES, -1);
                assertFailureThenRecovery(fixture, rows, "column=v, partitionIndex=0, offset=81920, size=20, read=-1]");
            }
        });
    }

    @Test
    public void testReadFailureOfAColumnOfItsSetFailsTheWindowWhichReadsAgain() throws Exception {
        assertMemoryLeak(() -> {
            createTable(3_000);
            final FaultyReads ff = new FaultyReads();
            try (Fixture fixture = new Fixture("t", 5, ff)) {
                ff.fail(fixture.partition.getDataFd(I), -1, -1);
                final ColumnWindow window = fixture.newWindow();
                window.read(fixture.partition, 100, 2_100, columnSet(I, L), null);
                try {
                    await(window);
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not read column file [table=t, column=i, partitionIndex=0, offset=400, size=8000, read=-1]");
                }
                awaitSettled(window);
                window.read(fixture.partition, 100, 2_100, columnSet(I, L), null);
                await(window);
                assertRows(window, I, 100, 2_100);
                assertRows(window, L, 100, 2_100);
            }
        });
    }

    @Test
    public void testReadFailureOfAnExtentFailsTheWindow() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, 0);
        assertMemoryLeak(() -> {
            createTable(8_193);
            final FaultyReads ff = new FaultyReads();
            try (Fixture fixture = new Fixture("t", 5, ff); DirectIntList rows = rows(0, 2_048, 4_096, 6_144, 8_192)) {
                // the value of i of row 4_096
                ff.fail(fixture.partition.getDataFd(I), 4_096L * Integer.BYTES, -1);
                assertFailureThenRecovery(fixture, rows, "column=i, partitionIndex=0, offset=16384, size=4, read=-1]");
            }
        });
    }

    @Test
    public void testReadsNoFileOfAColumnOutsideItsSet() throws Exception {
        assertMemoryLeak(() -> {
            createTable(3_000);
            final FaultyReads ff = new FaultyReads();
            try (Fixture fixture = new Fixture("t", 5, ff); DirectIntList rows = rows(3, 1_500, 2_999)) {
                // every read of the file of l fails
                ff.fail(fixture.partition.getDataFd(L), -1, -1);
                ff.failures.set(Integer.MAX_VALUE);
                final ColumnWindow window = fixture.newWindow();
                window.read(fixture.partition, 0, 3_000, columnSet(I, V, S), null);
                await(window);
                assertRows(window, I, 0, 3_000);
                assertRows(window, V, 0, 3_000);
                assertRows(window, S, 0, 3_000);
                window.readRows(fixture.partition, 0, 3_000, columnSet(I, V, S), rows);
                await(window);
                assertSelectedRows(window, 0, rows, I, V, S);
                Assert.assertEquals(0, window.getSlotAddress(L));
                Assert.assertEquals(0, ff.countReads(fixture.partition.getDataFd(L)));
                window.read(fixture.partition, 0, 3_000, columnSet(L), null);
                try {
                    await(window);
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not read column file [table=t, column=l, partitionIndex=0, offset=0, size=24000, read=-1]");
                }
                Assert.assertEquals(1, ff.countReads(fixture.partition.getDataFd(L)));
            }
        });
    }

    @Test
    public void testReadsOfSelectedRowsAreAligned() throws Exception {
        assertMemoryLeak(() -> {
            createMixedTable(20_000);
            try (DirectIntList rows = mixedRows(20_000)) {
                for (long gapBytes : new long[]{0, 16_384}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, gapBytes);
                    final FaultyReads ff = new FaultyReads();
                    try (Fixture fixture = new Fixture("w", 6, ff)) {
                        final ColumnWindow window = fixture.newWindow();
                        window.readRows(fixture.partition, 0, 20_000, null, rows);
                        await(window);
                        assertSelectedRowsMatchTheFiles(fixture, window, 0, rows);
                        final long alignment = fixture.io.getReadAlignment();
                        Assert.assertFalse(ff.reads.isEmpty());
                        for (long[] read : ff.reads) {
                            Assert.assertEquals(0, read[0] % alignment);
                            Assert.assertEquals(0, read[1] % alignment);
                            Assert.assertEquals(0, read[2] % alignment);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testReadsOnlyTheColumnsOfItsSet() throws Exception {
        assertMemoryLeak(() -> {
            createTable(3_000);
            try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE)) {
                final ColumnWindow window = fixture.newWindow();
                window.read(fixture.partition, 100, 2_100, null, null);
                await(window);
                Assert.assertEquals(2_000, window.getRowCount());
                for (int column = 0; column < 5; column++) {
                    Assert.assertTrue(window.isRead(column));
                    Assert.assertEquals(0, window.getSlotAddress(column));
                    assertRows(window, column, 100, 2_100);
                }
                final long everyColumnBytes = window.getCapacity();
                Assert.assertEquals(everyColumnBytes, fixture.tracker.getUsed());

                window.read(fixture.partition, 100, 2_100, columnSet(I, V), null);
                await(window);
                assertRows(window, I, 100, 2_100);
                assertRows(window, V, 100, 2_100);
                for (int column : new int[]{TS, L, S}) {
                    Assert.assertFalse(window.isRead(column));
                    Assert.assertEquals(0, window.getDataAddress(column));
                    Assert.assertEquals(0, window.getDataSize(column));
                    Assert.assertEquals(0, window.getAuxAddress(column));
                    Assert.assertEquals(0, window.getAuxSize(column));
                    Assert.assertEquals(0, window.getNeededBytes(column));
                }
                Assert.assertEquals(2_000 * Integer.BYTES, window.getNeededBytes(I));
                Assert.assertEquals(2_000 * (16 + VARCHAR_BYTES), window.getNeededBytes(V));
                // the columns it no longer reads gave their memory back
                Assert.assertTrue(window.getCapacity() < everyColumnBytes);
                Assert.assertEquals(window.getCapacity(), fixture.tracker.getUsed());
                Assert.assertEquals(2_000 * (Integer.BYTES + 16 + VARCHAR_BYTES), window.getNeededBytes());
                Assert.assertEquals(aligned(400, 8_400) + aligned(1_600, 33_600) + aligned(2_000, 42_000), window.getReadBytes());
            }
        });
    }

    @Test
    public void testReleaseAsTheLastReadCompletesSettlesOnTheReleasingThread() throws Exception {
        assertMemoryLeak(() -> {
            createTable(3_000);
            final FaultyReads ff = new FaultyReads();
            final CountDownLatch gate = new CountDownLatch(1);
            final CountDownLatch gateEntered = new CountDownLatch(1);
            ff.hold(gate, gateEntered);
            try (Fixture fixture = new Fixture("t", 5, ff)) {
                final CountDownLatch completed = new CountDownLatch(1);
                final ColumnWindow window = fixture.newWindow(ignore -> completed.countDown());
                window.read(fixture.partition, 0, 2_048, columnSet(I), null);
                Assert.assertTrue(gateEntered.await(60, TimeUnit.SECONDS));
                // the read completes once the release found it in flight and before the release lets go
                final AtomicReference<Thread> settledOn = new AtomicReference<>();
                fixture.pool.setReleaseObserver(new FileWindow.ReleaseObserver() {
                    @Override
                    public void onHandOff(FileWindow released) {
                        ff.hold(null, null);
                        gate.countDown();
                        awaitQuietly(completed);
                    }

                    @Override
                    public void onSettled(FileWindow released) {
                        settledOn.set(Thread.currentThread());
                    }
                });
                final RecordingOwner owner = new RecordingOwner(false);
                try {
                    Assert.assertFalse(window.release(owner));
                } finally {
                    fixture.pool.setReleaseObserver(null);
                }
                // the releasing thread settled the window before the release returned
                Assert.assertEquals(1, owner.settles.get());
                Assert.assertSame(Thread.currentThread(), owner.settleThread);
                Assert.assertSame(Thread.currentThread(), settledOn.get());
                Assert.assertNull(owner.failure);
                Assert.assertEquals(0, fixture.tracker.getUsed());
                fixture.rebind(window);
                window.read(fixture.partition, 0, 2_048, columnSet(I), null);
                await(window);
                assertRows(window, I, 0, 2_048);
            }
        });
    }

    @Test
    public void testReleaseDropsTheQueuedReadsOfTheWindow() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, 0);
        assertMemoryLeak(() -> {
            createTable(8_193);
            final FaultyReads ff = new FaultyReads();
            final CountDownLatch gate = new CountDownLatch(1);
            final CountDownLatch gateEntered = new CountDownLatch(1);
            ff.hold(gate, gateEntered);
            try (Fixture fixture = new Fixture("t", 5, ff, 1); DirectIntList rows = rows(0, 2_048, 4_096, 6_144, 8_192)) {
                // the one thread of the pool holds the read of the first of the five extents of i, the rest wait queued
                final ColumnWindow window = fixture.newWindow();
                window.readRows(fixture.partition, 0, 8_193, columnSet(I), rows);
                Assert.assertTrue(gateEntered.await(60, TimeUnit.SECONDS));
                final RecordingOwner owner = new RecordingOwner(false);
                Assert.assertFalse(window.release(owner));
                // the release took the queued reads back before it handed the window to the read in progress
                Assert.assertEquals(aligned(0, Integer.BYTES), owner.handOffReadBytes);
                gate.countDown();
                owner.awaitSettled();
                Assert.assertEquals(1, ff.countReads(fixture.partition.getDataFd(I)));
                Assert.assertNull(owner.failure);
                fixture.rebind(window);
                ff.hold(null, null);
                window.readRows(fixture.partition, 0, 8_193, columnSet(I), rows);
                await(window);
                assertSelectedRows(window, 0, rows, I);
            }
        });
    }

    @Test
    public void testReleaseOfAWindowWithNoReadInFlightReturnsItAtOnce() throws Exception {
        assertMemoryLeak(() -> {
            createTable(3_000);
            try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE)) {
                final RecordingOwner owner = new RecordingOwner(false);
                final ColumnWindow window = fixture.newWindow();
                window.read(fixture.partition, 0, 2_048, columnSet(I, V), null);
                await(window);
                final long capacity = window.getCapacity();
                Assert.assertTrue(window.release(owner));
                // the owner, which the window never handed off, keeps the buffers, and binds the window again to read
                Assert.assertEquals(0, owner.handOffs.get());
                Assert.assertEquals(0, owner.settles.get());
                Assert.assertEquals(capacity, fixture.tracker.getUsed());
                fixture.rebind(window);
                window.read(fixture.partition, 0, 2_048, columnSet(I, V), null);
                await(window);
                assertRows(window, I, 0, 2_048);
                assertRows(window, V, 0, 2_048);
                Assert.assertEquals(capacity, window.getCapacity());
                // as does a window that never read
                final ColumnWindow fresh = fixture.newWindow();
                Assert.assertTrue(fresh.release(owner));
                Assert.assertEquals(0, owner.handOffs.get());
                fixture.rebind(fresh);
            }
        });
    }

    @Test
    public void testReleaseWhileAReadIsInFlightHandsTheWindowToTheRead() throws Exception {
        assertMemoryLeak(() -> {
            createTable(3_000);
            final FaultyReads ff = new FaultyReads();
            final CountDownLatch gate = new CountDownLatch(1);
            final CountDownLatch gateEntered = new CountDownLatch(1);
            ff.hold(gate, gateEntered);
            try (Fixture fixture = new Fixture("t", 5, ff)) {
                final ColumnWindow window = fixture.newWindow();
                window.read(fixture.partition, 0, 2_048, columnSet(I), null);
                Assert.assertTrue(gateEntered.await(60, TimeUnit.SECONDS));
                final long capacity = window.getCapacity();
                final long fds = Files.getOpenFileCount();
                final RecordingOwner owner = new RecordingOwner(false);
                // the release returns while the pool holds the read, which then holds the window
                Assert.assertFalse(window.release(owner));
                Assert.assertEquals(1, owner.handOffs.get());
                Assert.assertSame(Thread.currentThread(), owner.handOffThread);
                Assert.assertEquals(0, owner.settles.get());
                Assert.assertEquals(capacity, fixture.tracker.getUsed());
                // the read keeps the files of the partition open once the fixture lets go of them
                fixture.partition.release();
                Assert.assertEquals(fds, Files.getOpenFileCount());
                ff.hold(null, null);
                gate.countDown();
                owner.awaitSettled();
                // the thread of the pool that completed the read handed the window back, whose owner freed it, and let
                // go of the files of the seven column files: ts, i, l, and the data and aux of v and s
                Assert.assertEquals(1, owner.settles.get());
                Assert.assertTrue(owner.settleThread.getName().startsWith(FileReadPool.WORKER_NAME_PREFIX));
                Assert.assertNull(owner.failure);
                Assert.assertEquals(0, fixture.tracker.getUsed());
                Assert.assertEquals(fds - 7, Files.getOpenFileCount());
                fixture.reacquirePartition();
                fixture.rebind(window);
                window.read(fixture.partition, 0, 2_048, columnSet(I), null);
                await(window);
                assertRows(window, I, 0, 2_048);
                Assert.assertEquals(capacity, fixture.tracker.getUsed());
            }
        });
    }

    @Test
    public void testReleasedWindowLetsGoOfItsFilesWhenItsOwnerFails() throws Exception {
        assertMemoryLeak(() -> {
            createTable(3_000);
            final FaultyReads ff = new FaultyReads();
            final CountDownLatch gate = new CountDownLatch(1);
            final CountDownLatch gateEntered = new CountDownLatch(1);
            ff.hold(gate, gateEntered);
            try (Fixture fixture = new Fixture("t", 5, ff)) {
                final ColumnWindow window = fixture.newWindow();
                window.read(fixture.partition, 0, 2_048, columnSet(I), null);
                Assert.assertTrue(gateEntered.await(60, TimeUnit.SECONDS));
                final long fds = Files.getOpenFileCount();
                final CountDownLatch settled = new CountDownLatch(1);
                fixture.pool.setReleaseObserver(new FileWindow.ReleaseObserver() {
                    @Override
                    public void onHandOff(FileWindow released) {
                    }

                    @Override
                    public void onSettled(FileWindow released) {
                        settled.countDown();
                    }
                });
                try {
                    Assert.assertFalse(window.release(new FileWindow.Owner() {
                        @Override
                        public void onHandOff(FileWindow released) {
                        }

                        @Override
                        public void onReadsSettled(FileWindow released) {
                            throw CairoException.critical(0).put("owner failed");
                        }
                    }));
                    fixture.partition.release();
                    ff.hold(null, null);
                    gate.countDown();
                    Assert.assertTrue(settled.await(60, TimeUnit.SECONDS));
                } finally {
                    fixture.pool.setReleaseObserver(null);
                }
                // the thread of the pool logged the failure of the owner, and let go of the files of the partition
                Assert.assertEquals(fds - 7, Files.getOpenFileCount());
                // the owner never freed the window, which the test frees
                window.close();
                Assert.assertEquals(0, fixture.tracker.getUsed());
                fixture.reacquirePartition();
                fixture.rebind(window);
            }
        });
    }

    @Test
    public void testReleasedWindowOfAnUntrackedOwnerFreesItsBuffersWithoutTheTracker() throws Exception {
        assertMemoryLeak(() -> {
            createTable(3_000);
            final FaultyReads ff = new FaultyReads();
            final CountDownLatch gate = new CountDownLatch(1);
            final CountDownLatch gateEntered = new CountDownLatch(1);
            ff.hold(gate, gateEntered);
            try (Fixture fixture = new Fixture("t", 5, ff)) {
                final ColumnWindow window = fixture.newWindow();
                window.read(fixture.partition, 0, 2_048, columnSet(I, V), null);
                Assert.assertTrue(gateEntered.await(60, TimeUnit.SECONDS));
                final long capacity = window.getCapacity();
                Assert.assertEquals(capacity, fixture.tracker.getUsed());
                final long held = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER);
                // an owner whose tracker cannot outlive its own owner has the window credit the tracker at the hand-off
                final RecordingOwner owner = new RecordingOwner(true);
                Assert.assertFalse(window.release(owner));
                Assert.assertEquals(0, fixture.tracker.getUsed());
                Assert.assertEquals(held, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER));
                ff.hold(null, null);
                gate.countDown();
                owner.awaitSettled();
                // the owner freed the buffers without the tracker, which it credited once
                Assert.assertNull(owner.failure);
                Assert.assertEquals(held - capacity, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER));
                Assert.assertEquals(0, fixture.tracker.getUsed());
                // bound to the tracker again, the window charges it for what it reads
                fixture.rebind(window);
                window.read(fixture.partition, 0, 2_048, columnSet(I, V), null);
                await(window);
                assertRows(window, V, 0, 2_048);
                Assert.assertEquals(window.getCapacity(), fixture.tracker.getUsed());
            }
        });
    }

    @Test
    public void testSelectedRowsFarApartTakeAReadEach() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, 0);
        assertMemoryLeak(() -> {
            createTable(8_193);
            try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE); DirectIntList rows = rows(0, 2_048, 4_096, 6_144, 8_192)) {
                final ColumnWindow window = fixture.newWindow();
                window.readRows(fixture.partition, 0, 8_193, null, rows);
                await(window);
                Assert.assertEquals(5, window.getRowCount());
                assertSelectedRows(window, 0, rows);
                // no two rows share a block of a file, and each value fills part of one block, or of two for some STRING
                long neededBytes = 0;
                long readBytes = 0;
                long stringNeededBytes = 0;
                for (int k = 0; k < 5; k++) {
                    final long row = rows.get(k);
                    stringNeededBytes += 2 * Long.BYTES + stringOffset(row + 1) - stringOffset(row);
                    neededBytes += 2 * Long.BYTES + Integer.BYTES + 16 + VARCHAR_BYTES + 2 * Long.BYTES + stringOffset(row + 1) - stringOffset(row);
                    readBytes += aligned(row * Long.BYTES, (row + 1) * Long.BYTES) * 2 + aligned(row * Integer.BYTES, (row + 1) * Integer.BYTES)
                            + aligned(row * 16, (row + 1) * 16) + aligned(row * VARCHAR_BYTES, (row + 1) * VARCHAR_BYTES)
                            + aligned(row * Long.BYTES, (row + 2) * Long.BYTES) + aligned(stringOffset(row), stringOffset(row + 1));
                }
                Assert.assertEquals(neededBytes, window.getNeededBytes());
                Assert.assertEquals(readBytes, window.getReadBytes());
                // the bytes of the values of each column, and of their aux entries, the two of each row of the STRING
                Assert.assertEquals(5 * Long.BYTES, window.getNeededBytes(TS));
                Assert.assertEquals(5 * Integer.BYTES, window.getNeededBytes(I));
                Assert.assertEquals(5 * Long.BYTES, window.getNeededBytes(L));
                Assert.assertEquals(5 * (16 + VARCHAR_BYTES), window.getNeededBytes(V));
                Assert.assertEquals(stringNeededBytes, window.getNeededBytes(S));
            }
        });
    }

    @Test
    public void testSelectedRowsWithinTheGapTakeOneReadOfEachFile() throws Exception {
        assertMemoryLeak(() -> {
            createTable(3_000);
            final DirectIntList rows = new DirectIntList(200, MemoryTag.NATIVE_DEFAULT);
            try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE); rows) {
                // rows 100, 110, ... 2_090 of the table, from window row 100
                for (int row = 0; row < 2_000; row += 10) {
                    rows.add(row);
                }
                final ColumnWindow window = fixture.newWindow();
                window.readRows(fixture.partition, 100, 2_100, null, rows);
                await(window);
                assertSelectedRows(window, 100, rows);
                Assert.assertEquals(200 * (2 * Long.BYTES + Integer.BYTES + 16 + VARCHAR_BYTES + 2 * Long.BYTES) + stringBytes(100, 2_100, 10),
                        window.getNeededBytes());
                Assert.assertEquals(2 * aligned(100 * Long.BYTES, 2_091 * Long.BYTES) + aligned(100 * Integer.BYTES, 2_091 * Integer.BYTES)
                                + aligned(100 * 16, 2_091 * 16) + aligned(100 * VARCHAR_BYTES, 2_091 * VARCHAR_BYTES)
                                + aligned(100 * Long.BYTES, 2_092 * Long.BYTES) + aligned(stringOffset(100), stringOffset(2_091)),
                        window.getReadBytes());
            }
        });
    }

    @Test
    public void testSelectionMustAscendWithinTheRange() throws Exception {
        assertMemoryLeak(() -> {
            createTable(100);
            try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE)) {
                final ColumnWindow window = fixture.newWindow();
                for (int[] selection : new int[][]{{}, {3, 3}, {5, 4}, {-1, 2}, {2, 50}}) {
                    try (DirectIntList rows = rows(selection)) {
                        window.readRows(fixture.partition, 0, 50, null, rows);
                        Assert.fail(Arrays.toString(selection));
                    } catch (AssertionError e) {
                        Assert.assertEquals("rows do not ascend within the range", e.getMessage());
                    }
                }
            }
        });
    }

    @Test
    public void testShortReadOfAnAuxExtentFailsTheWindow() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, 0);
        assertMemoryLeak(() -> {
            createTable(8_193);
            final FaultyReads ff = new FaultyReads();
            try (Fixture fixture = new Fixture("t", 5, ff); DirectIntList rows = rows(0, 2_048, 4_096, 6_144, 8_192)) {
                // half the aux entry of v of row 4_096
                ff.fail(fixture.partition.getAuxFd(V), 4_096L * 16, 8);
                assertFailureThenRecovery(fixture, rows, "column=v, partitionIndex=0, offset=65536, size=16, read=8]");
            }
        });
    }

    @Test
    public void testValuesInTheirAuxEntriesNeedNoDataRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE e (ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO e SELECT (x * 1_000_000)::TIMESTAMP, CASE WHEN x % 3 = 0 THEN NULL ELSE 'in' || x END FROM long_sequence(1_000)");
            try (Fixture fixture = new Fixture("e", 2, TestFilesFacadeImpl.INSTANCE); DirectIntList rows = rows(0, 3, 500, 999)) {
                final ColumnWindow window = fixture.newWindow();
                window.read(fixture.partition, 0, 1_000, columnSet(1), null);
                await(window);
                Assert.assertEquals(1_000, window.getRowCount());
                Assert.assertEquals(0, window.getDataSize(1));
                Assert.assertEquals(aligned(0, 1_000 * 16), window.getReadBytes());
                for (long row = 0; row < 1_000; row++) {
                    assertSameValue(fixture, window, 1, row, row);
                }
                window.readRows(fixture.partition, 0, 1_000, columnSet(1), rows);
                await(window);
                Assert.assertEquals(0, window.getDataSize(1));
                Assert.assertEquals(4 * 16, window.getNeededBytes());
                for (int k = 0; k < 4; k++) {
                    assertSameValue(fixture, window, 1, Unsafe.getInt(window.getSlotAddress(1) + 4L * k), rows.get(k));
                }
            }
        });
    }

    @Test
    public void testValuesOfSelectedRowsOfEveryTypeMatchTheFiles() throws Exception {
        assertMemoryLeak(() -> {
            createMixedTable(20_000);
            try (DirectIntList rows = mixedRows(19_000)) {
                for (long gapBytes : new long[]{0, 64}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, gapBytes);
                    try (Fixture fixture = new Fixture("w", 6, TestFilesFacadeImpl.INSTANCE)) {
                        final ColumnWindow window = fixture.newWindow();
                        window.readRows(fixture.partition, 1_000, 20_000, null, rows);
                        await(window);
                        assertSelectedRowsMatchTheFiles(fixture, window, 1_000, rows);
                    }
                }
            }
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, 16_384);
            try (Fixture fixture = new Fixture("w", 6, TestFilesFacadeImpl.INSTANCE); DirectIntList rows = mixedRows(19_000)) {
                final ColumnWindow window = fixture.newWindow();
                final ColumnWindow next = fixture.newWindow();
                window.readRows(fixture.partition, 1_000, 20_000, null, rows);
                await(window);
                assertSelectedRowsMatchTheFiles(fixture, window, 1_000, rows);
                // the window reads every row of a range again, which a window that continues it carries blocks from
                window.read(fixture.partition, 0, 10_001, null, null);
                await(window);
                next.read(fixture.partition, 10_001, 20_000, null, window);
                await(next);
                for (int column = 0; column < 6; column++) {
                    for (long row = 0; row < 10_001; row++) {
                        assertSameValue(fixture, window, column, row, row);
                    }
                    for (long row = 10_001; row < 20_000; row++) {
                        assertSameValue(fixture, next, column, row - 10_001, row);
                    }
                }
            }
        });
    }

    @Test
    public void testWindowHoldsTheRowsWhoseBytesFitItsByteLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable(1_000);
            try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE)) {
                for (boolean isBackward : new boolean[]{false, true}) {
                    // 300 rows take 12_000 bytes: their values of i, entries of v and data of v; the window reads the
                    // values and entries of every row first
                    final ColumnWindow window = fixture.newWindow(isBackward, 300 * (Integer.BYTES + 16 + VARCHAR_BYTES));
                    window.read(fixture.partition, 0, 1_000, columnSet(I, V), null);
                    await(window);
                    final long lo = isBackward ? 700 : 0;
                    Assert.assertEquals(300, window.getRowCount());
                    Assert.assertEquals(lo, window.getRowLo());
                    assertRows(window, I, lo, lo + 300);
                    assertRows(window, V, lo, lo + 300);
                    Assert.assertEquals(300 * Integer.BYTES, window.getDataSize(I));
                    Assert.assertEquals(300 * 16, window.getAuxSize(V));
                    Assert.assertEquals(300 * VARCHAR_BYTES, window.getDataSize(V));
                    // the window needs the bytes of its rows, though it read the values and entries of every row
                    Assert.assertEquals(300 * (Integer.BYTES + 16 + VARCHAR_BYTES), window.getNeededBytes());
                    Assert.assertEquals(aligned(0, 4_000) + aligned(0, 16_000) + aligned(lo * VARCHAR_BYTES, (lo + 300) * VARCHAR_BYTES),
                            window.getReadBytes());

                    // the next window reads the rest: it copies the values of i and the entries of v the first read for
                    // the rows it gave up, and reads the data of v but for the block the first holds at their boundary
                    final ColumnWindow next = fixture.newWindow(isBackward, 0);
                    final long nextLo = isBackward ? 0 : 300;
                    final long nextHi = isBackward ? 700 : 1_000;
                    next.read(fixture.partition, nextLo, nextHi, columnSet(I, V), window);
                    await(next);
                    assertRows(next, I, nextLo, nextHi);
                    assertRows(next, V, nextLo, nextHi);
                    Assert.assertEquals(700 * (Integer.BYTES + 16 + VARCHAR_BYTES), next.getNeededBytes());
                    final long alignment = isDirect ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
                    Assert.assertEquals(isBackward ? 14_000 / alignment * alignment : aligned((6_000 + alignment - 1) / alignment * alignment, 20_000),
                            next.getReadBytes());

                    // at least its least rows, 500, whose data alone takes 10_000 bytes
                    final ColumnWindow least = fixture.newWindow(isBackward, 300 * (Integer.BYTES + 16 + VARCHAR_BYTES), 500);
                    least.read(fixture.partition, 0, 1_000, columnSet(I, V), null);
                    await(least);
                    Assert.assertEquals(500, least.getRowCount());
                    Assert.assertEquals(isBackward ? 500 : 0, least.getRowLo());
                    assertRows(least, V, isBackward ? 500 : 0, isBackward ? 1_000 : 500);

                    // the data of its least rows, 1_000, takes 20_000 bytes, more than the limit: it holds the 600 rows
                    // whose data takes at most the limit
                    final ColumnWindow wide = fixture.newWindow(isBackward, 300 * (Integer.BYTES + 16 + VARCHAR_BYTES), 1_000);
                    wide.read(fixture.partition, 0, 1_000, columnSet(I, V), null);
                    await(wide);
                    Assert.assertEquals(600, wide.getRowCount());
                    Assert.assertEquals(isBackward ? 400 : 0, wide.getRowLo());
                    assertRows(wide, I, isBackward ? 400 : 0, isBackward ? 1_000 : 600);

                    // no limit holds every row
                    final ColumnWindow unlimited = fixture.newWindow(isBackward, 0);
                    unlimited.read(fixture.partition, 0, 1_000, columnSet(V), null);
                    await(unlimited);
                    Assert.assertEquals(1_000, unlimited.getRowCount());
                    assertRows(unlimited, V, 0, 1_000);

                    // a limit below the data of a row holds a row
                    final ColumnWindow narrow = fixture.newWindow(isBackward, VARCHAR_BYTES - 1);
                    narrow.read(fixture.partition, 0, 1_000, columnSet(I, V), null);
                    await(narrow);
                    final long row = isBackward ? 999 : 0;
                    Assert.assertEquals(1, narrow.getRowCount());
                    Assert.assertEquals(row, narrow.getRowLo());
                    Assert.assertEquals(Integer.BYTES, narrow.getDataSize(I));
                    assertRows(narrow, I, row, row + 1);
                    assertRows(narrow, V, row, row + 1);
                }
            }
        });
    }

    @Test
    public void testWindowOfSelectedRowsHoldsThoseWhoseDataFitsWhatTheirAuxEntriesLeft() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, 0);
        assertMemoryLeak(() -> {
            createTable(8_193);
            // the aux entry and the value of v of each row take a read of their own, as many bytes for each row
            final long auxBytes = aligned(0, 16);
            final long dataBytes = aligned(0, VARCHAR_BYTES);
            for (boolean isBackward : new boolean[]{false, true}) {
                try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE); DirectIntList rows = rows(0, 2_048, 4_096, 6_144, 8_192)) {
                    // the aux entries of the five rows, and the values of two of them, but not of three
                    final ColumnWindow window = fixture.newWindow(isBackward, 5 * auxBytes + 3 * dataBytes - 1);
                    window.readRows(fixture.partition, 0, 8_193, columnSet(V), rows);
                    await(window);
                    // the first two in the order of the scan
                    Assert.assertEquals(2, rows.size());
                    Assert.assertEquals(isBackward ? 6_144 : 0, rows.get(0));
                    Assert.assertEquals(isBackward ? 8_192 : 2_048, rows.get(1));
                    assertSelectedRows(window, 0, rows, V);
                    Assert.assertEquals(5 * auxBytes + 2 * dataBytes, window.getReadBytes());
                    Assert.assertEquals(2 * (16 + VARCHAR_BYTES), window.getNeededBytes());
                }
            }
        });
    }

    @Test
    public void testWindowOfSelectedRowsHoldsThoseWhoseValuesAndAuxEntriesFitItsByteLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, 0);
        assertMemoryLeak(() -> {
            createTable(8_193);
            // the values of ts, i and l of each row take a read of each file of their own, as many bytes for each row
            final long rowBytes = aligned(0, Long.BYTES) + aligned(0, Integer.BYTES) + aligned(0, Long.BYTES);
            for (boolean isBackward : new boolean[]{false, true}) {
                try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE); DirectIntList rows = rows(0, 2_048, 4_096, 6_144, 8_192)) {
                    // the values of three of the rows, but not of four
                    final ColumnWindow window = fixture.newWindow(isBackward, 4 * rowBytes - 1);
                    window.readRows(fixture.partition, 0, 8_193, columnSet(TS, I, L), rows);
                    // the first three in the order of the scan, before their reads complete
                    Assert.assertEquals(3, rows.size());
                    Assert.assertEquals(isBackward ? 4_096 : 0, rows.get(0));
                    Assert.assertEquals(isBackward ? 8_192 : 4_096, rows.get(2));
                    await(window);
                    assertSelectedRows(window, 0, rows, TS, I, L);
                    Assert.assertEquals(3 * rowBytes, window.getReadBytes());
                    Assert.assertEquals(3 * (Long.BYTES + Integer.BYTES + Long.BYTES), window.getNeededBytes());
                }
                // the first row whatever its reads take
                try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE); DirectIntList rows = rows(0, 2_048, 4_096, 6_144, 8_192)) {
                    final ColumnWindow window = fixture.newWindow(isBackward, 1);
                    window.readRows(fixture.partition, 0, 8_193, columnSet(TS, I, V), rows);
                    await(window);
                    Assert.assertEquals(1, rows.size());
                    Assert.assertEquals(isBackward ? 8_192 : 0, rows.get(0));
                    assertSelectedRows(window, 0, rows, TS, I, V);
                    Assert.assertEquals(aligned(0, Long.BYTES) + aligned(0, Integer.BYTES) + aligned(0, 16) + aligned(0, VARCHAR_BYTES),
                            window.getReadBytes());
                }
            }
        });
    }

    @Test
    public void testWindowSettlesWhileTheListenerOfItsReadsRuns() throws Exception {
        assertMemoryLeak(() -> {
            createTable(3_000);
            try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE)) {
                final CountDownLatch entered = new CountDownLatch(1);
                final CountDownLatch release = new CountDownLatch(1);
                final AtomicBoolean isHolding = new AtomicBoolean(true);
                final ColumnWindow window = fixture.newWindow(ignore -> {
                    // the window's thread completes the data phase, which reads nothing, and is not held
                    if (isHolding.compareAndSet(true, false)) {
                        entered.countDown();
                        awaitQuietly(release);
                    }
                });
                try {
                    // the thread of the pool that completes the read runs the listener, which holds it
                    window.read(fixture.partition, 0, 2_048, columnSet(I), null);
                    Assert.assertTrue(entered.await(60, TimeUnit.SECONDS));
                    // the window settled before the listener ran, so its owner reads its rows and lets go of it at once
                    Assert.assertTrue(window.isSettled());
                    Assert.assertTrue(window.advance());
                    assertRows(window, I, 0, 2_048);
                    final RecordingOwner owner = new RecordingOwner(false);
                    Assert.assertTrue(window.release(owner));
                    Assert.assertEquals(0, owner.handOffs.get());
                } finally {
                    release.countDown();
                }
                fixture.rebind(window);
            }
        });
    }

    @Test
    public void testWindowCarriesTheBlocksOfColumnsBothWindowsRead() throws Exception {
        assertMemoryLeak(() -> {
            createTable(4_097);
            try (Fixture fixture = new Fixture("t", 5, TestFilesFacadeImpl.INSTANCE)) {
                final long alignment = fixture.io.getReadAlignment();
                // row 2_049 starts inside a block of i, and of the aux and data files of v
                final long expectedBytes = aligned(2_049 * Integer.BYTES, 4_097 * Integer.BYTES) - alignment
                        + aligned(2_049 * 16, 4_097 * 16) + aligned(2_049 * VARCHAR_BYTES, 4_097 * VARCHAR_BYTES);
                final long expectedBackwardBytes = aligned(0, 2_049 * Integer.BYTES) - alignment
                        + aligned(0, 2_049 * 16) + aligned(0, 2_049 * VARCHAR_BYTES);
                // when both read v, the data carries its block too, and so do the aux entries past the page cache, where the
                // boundary entry lies inside a block the earlier window read as the file has it
                final long carriedAux = isDirect ? alignment : 0;
                for (boolean isForward : new boolean[]{true, false}) {
                    for (boolean isFirstReadingV : new boolean[]{false, true}) {
                        final ColumnWindow first = fixture.newWindow(!isForward, 0);
                        final ColumnWindow second = fixture.newWindow(!isForward, 0);
                        final long firstLo = isForward ? 0 : 2_049;
                        final long firstHi = isForward ? 2_049 : 4_097;
                        final long secondLo = isForward ? 2_049 : 0;
                        final long secondHi = isForward ? 4_097 : 2_049;
                        first.read(fixture.partition, firstLo, firstHi, isFirstReadingV ? columnSet(I, V) : columnSet(I, L), null);
                        await(first);
                        second.read(fixture.partition, secondLo, secondHi, columnSet(I, V), first);
                        await(second);
                        assertRows(second, I, secondLo, secondHi);
                        assertRows(second, V, secondLo, secondHi);
                        Assert.assertEquals(2_048 * (Integer.BYTES + 16 + VARCHAR_BYTES) + (isForward ? 0 : Integer.BYTES + 16 + VARCHAR_BYTES),
                                second.getNeededBytes());
                        Assert.assertEquals((isForward ? expectedBytes : expectedBackwardBytes) - (isFirstReadingV ? carriedAux + alignment : 0),
                                second.getReadBytes());
                    }
                }
            }
        });
    }

    private static void assertRows(ColumnWindow window, int column, long rowLo, long rowHi) {
        final Utf8SplitString view = new Utf8SplitString();
        for (long row = rowLo; row < rowHi; row++) {
            assertValue(window, column, row - rowLo, row + 1, view);
        }
    }

    /**
     * Asserts that a window of selected rows from {@code rowLo} holds the values of {@code columns} of table t, every
     * column when none is given, of the rows {@code rows} selects.
     */
    private static void assertSelectedRows(ColumnWindow window, long rowLo, DirectIntList rows, int... columns) {
        final Utf8SplitString view = new Utf8SplitString();
        Assert.assertEquals(rows.size(), window.getRowCount());
        for (int column : columns.length > 0 ? columns : new int[]{TS, I, L, V, S}) {
            final long slots = window.getSlotAddress(column);
            Assert.assertNotEquals(0, slots);
            for (int k = 0, n = (int) rows.size(); k < n; k++) {
                assertValue(window, column, Unsafe.getInt(slots + 4L * k), rowLo + rows.get(k) + 1, view);
            }
        }
    }

    /**
     * Asserts that the value at {@code slot} of {@code column} is the one table t holds in the row of {@code x}.
     */
    private static void assertValue(ColumnWindow window, int column, long slot, long x, Utf8SplitString view) {
        final long data = window.getDataAddress(column);
        final long aux = window.getAuxAddress(column);
        switch (column) {
            case TS -> Assert.assertEquals(x * 1_000_000, Unsafe.getLong(data + slot * Long.BYTES));
            case I -> Assert.assertEquals(x, Unsafe.getInt(data + slot * Integer.BYTES));
            case L -> Assert.assertEquals(3 * x, Unsafe.getLong(data + slot * Long.BYTES));
            case V -> TestUtils.assertEquals(varchar(x),
                    VarcharTypeDriver.getSplitValue(aux, aux + window.getAuxSize(column), data, data + window.getDataSize(column), slot, view));
            case S -> {
                final long offset = Unsafe.getLong(aux + slot * Long.BYTES);
                final int length = Unsafe.getInt(data + offset);
                final char[] chars = new char[length];
                for (int i = 0; i < length; i++) {
                    chars[i] = Unsafe.getChar(data + offset + Integer.BYTES + 2L * i);
                }
                Assert.assertEquals("s" + x, new String(chars));
            }
            default -> Assert.fail("column " + column);
        }
    }

    private static void assertInvalidOffsets(ColumnWindow window, String message) {
        try {
            await(window);
            Assert.fail();
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "invalid data offsets in column aux file [table=t, column=s, partitionIndex=0, " + message);
        }
        awaitSettled(window);
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Waits until the window holds its rows: each time it does not, until another phase of a window completes.
     */
    private static void await(ColumnWindow window) {
        for (long seen = PHASES.get(); !window.advance(); seen = PHASES.get()) {
            PHASES.awaitAfter(seen);
        }
    }

    /**
     * Waits until no read of the window, which its owner holds, is in flight, as its buffers may then be freed or read
     * into again.
     */
    private static void awaitSettled(ColumnWindow window) {
        for (long seen = PHASES.get(); !window.isSettled(); seen = PHASES.get()) {
            PHASES.awaitAfter(seen);
        }
    }

    private static IntHashSet columnSet(int... columns) {
        final IntHashSet set = new IntHashSet();
        for (int column : columns) {
            set.add(column);
        }
        return set;
    }

    /**
     * The listener of a window of a test: {@code listener}, then the count of the phases the windows completed, which
     * wakes the threads that wait for a window, see {@link #await} and {@link #awaitSettled}.
     */
    private static ColumnWindow.Listener completing(ColumnWindow.Listener listener) {
        return window -> {
            listener.onReadsComplete(window);
            PHASES.complete();
        };
    }

    /**
     * Table w of {@code rows} rows of one partition, of NULL, inlined and longer values of the types of variable size.
     */
    private static void createMixedTable(int rows) throws Exception {
        execute("CREATE TABLE w (ts TIMESTAMP, v VARCHAR, s STRING, b BINARY, a DOUBLE[], d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO w SELECT (x * 1_000_000)::TIMESTAMP,
                CASE WHEN x % 5 = 0 THEN NULL WHEN x % 5 = 1 THEN 'in' || (x % 100) ELSE rpad(x::VARCHAR, 11 + (x % 29)::INT, '.') END,
                CASE WHEN x % 7 = 0 THEN NULL ELSE rpad('s' || x, 1 + (x % 13)::INT, '-') END,
                rnd_bin(1, 40, 4),
                CASE WHEN x % 6 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, 0.5, x * 2.0] END,
                x * 0.5
                FROM long_sequence(""" + rows + ")");
    }

    /**
     * Table t of {@code rows} rows of one partition, whose row of x holds values of x, those of v 20 bytes long.
     */
    private static void createTable(int rows) throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, i INT, l LONG, v VARCHAR, s STRING) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO t SELECT (x * 1_000_000)::TIMESTAMP, x::INT, 3 * x, rpad(x::VARCHAR, " + VARCHAR_BYTES + ", '.'), 's' || x "
                + "FROM long_sequence(" + rows + ")");
    }

    /**
     * Rows of all kinds of runs: single rows far apart, rows close together and runs of adjacent rows, below
     * {@code rowCount}.
     */
    private static DirectIntList mixedRows(int rowCount) {
        final DirectIntList rows = new DirectIntList(rowCount, MemoryTag.NATIVE_DEFAULT);
        for (int row = 0; row < rowCount; row++) {
            if (row % 997 == 0 || row % 61 < 3 || row % 400 == 200) {
                rows.add(row);
            }
        }
        return rows;
    }

    private static DirectIntList rows(int... rows) {
        final DirectIntList list = new DirectIntList(rows.length, MemoryTag.NATIVE_DEFAULT);
        for (int row : rows) {
            list.add(row);
        }
        return list;
    }

    /**
     * The bytes of the STRING values of table t of rows {@code [rowLo, rowHi)}, {@code step} rows apart.
     */
    private static long stringBytes(long rowLo, long rowHi, long step) {
        long bytes = 0;
        for (long row = rowLo; row < rowHi; row += step) {
            bytes += stringOffset(row + 1) - stringOffset(row);
        }
        return bytes;
    }

    /**
     * The offset of the value of the STRING column of table t in the row of index {@code row}: each value of 's' || x
     * takes its length and two bytes a char.
     */
    private static long stringOffset(long row) {
        long offset = 0;
        for (long x = 1; x <= row; x++) {
            offset += Integer.BYTES + 2L * (1 + Long.toString(x).length());
        }
        return offset;
    }

    private static String varchar(long x) {
        final String value = Long.toString(x);
        return value + ".".repeat(VARCHAR_BYTES - value.length());
    }

    /**
     * The bytes of a read of {@code [lo, hi)} of a file from the aligned offset below it to the aligned offset above it.
     */
    private long aligned(long lo, long hi) {
        final long alignment = isDirect ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
        return (hi + alignment - 1) / alignment * alignment - lo / alignment * alignment;
    }

    /**
     * Asserts that a window of the rows of table t {@code rows} selects fails with {@code message}, then reads them.
     */
    private void assertFailureThenRecovery(Fixture fixture, DirectIntList rows, String message) {
        final ColumnWindow window = fixture.newWindow();
        window.readRows(fixture.partition, 0, 8_193, null, rows);
        try {
            await(window);
            Assert.fail();
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "could not read column file [table=t, " + message);
        }
        awaitSettled(window);
        window.readRows(fixture.partition, 0, 8_193, null, rows);
        await(window);
        assertSelectedRows(window, 0, rows);
    }

    /**
     * Asserts that the value of {@code column} at {@code slot} of the window is the one the files of table w hold in
     * {@code fileRow}, through the mappings of a table reader.
     */
    private void assertSameValue(Fixture fixture, ColumnWindow window, int column, long slot, long fileRow) {
        final int type = fixture.mapped.getMetadata().getColumnType(column);
        final int primary = TableReader.getPrimaryColumnIndex(fixture.mapped.getColumnBase(0), column);
        final MemoryCR fileData = fixture.mapped.getColumn(primary);
        final long data = window.getDataAddress(column);
        if (!ColumnType.isVarSize(type)) {
            final int size = ColumnType.sizeOf(type);
            Assert.assertTrue(Vect.memeq(data + slot * size, fileData.addressOf(fileRow * size), size));
            return;
        }
        final ColumnTypeDriver driver = ColumnType.getDriver(type);
        final long aux = window.getAuxAddress(column);
        final long fileAux = fixture.mapped.getColumn(primary + 1).addressOf(0);
        final long fileLo = driver.getDataVectorOffset(fileAux, fileRow);
        final long fileHi = driver.getDataVectorSizeAt(fileAux, fileRow);
        final long lo = driver.getDataVectorOffset(aux, slot);
        Assert.assertEquals(fileHi - fileLo, driver.getDataVectorSizeAt(aux, slot) - lo);
        // a value whose aux entry holds it has no data, whose offset it never reads
        if (fileHi > fileLo) {
            Assert.assertTrue(lo >= 0 && lo + fileHi - fileLo <= window.getDataSize(column));
            Assert.assertTrue(Vect.memeq(data + lo, fileData.addressOf(fileLo), fileHi - fileLo));
        }
        if (ColumnType.isVarchar(type)) {
            // a file of values that all lie in their aux entries maps no data
            final long fileDataAddress = fileHi > 0 ? fileData.addressOf(0) : 0;
            Assert.assertEquals(
                    Utf8s.toString(VarcharTypeDriver.getSplitValue(fileAux, fileAux + driver.getAuxVectorSize(fileRow + 1), fileDataAddress,
                            fileDataAddress + fileHi, fileRow, new Utf8SplitString())),
                    Utf8s.toString(VarcharTypeDriver.getSplitValue(aux, aux + window.getAuxSize(column), data, data + window.getDataSize(column),
                            slot, new Utf8SplitString()))
            );
        }
    }

    private void assertSelectedRowsMatchTheFiles(Fixture fixture, ColumnWindow window, long rowLo, DirectIntList rows) {
        for (int column = 0; column < 6; column++) {
            final long slots = window.getSlotAddress(column);
            for (int k = 0, n = (int) rows.size(); k < n; k++) {
                assertSameValue(fixture, window, column, Unsafe.getInt(slots + 4L * k), rowLo + rows.get(k));
            }
        }
    }

    /**
     * Records each read of a column file, holds each read until a gate opens when one is set, and fails the reads of
     * one file, at one offset or any, with -1 or a short count, or corrupts a long of one file once read.
     */
    private static final class FaultyReads extends TestFilesFacadeImpl {
        private final Map<Long, AtomicInteger> readsByFd = new ConcurrentHashMap<>();
        // the offset, the length and the address of each read
        private final ConcurrentLinkedQueue<long[]> reads = new ConcurrentLinkedQueue<>();
        private final AtomicInteger failures = new AtomicInteger();
        private volatile long corruptFd = -1;
        private volatile long corruptOffset;
        private volatile long corruptValue;
        private volatile long failingFd = -1;
        private volatile long failingOffset;
        private volatile long failingResult;
        private volatile @Nullable CountDownLatch gate;
        private volatile @Nullable CountDownLatch gateEntered;

        @Override
        public long read(long fd, long buf, long len, long offset) {
            final CountDownLatch gate = this.gate;
            if (gate != null) {
                gateEntered.countDown();
                awaitQuietly(gate);
            }
            reads.add(new long[]{offset, len, buf});
            readsByFd.computeIfAbsent(fd, ignore -> new AtomicInteger()).incrementAndGet();
            final long result = super.read(fd, buf, len, offset);
            if (fd == failingFd && (failingOffset < 0 || failingOffset >= offset && failingOffset < offset + len) && failures.getAndDecrement() > 0) {
                return failingResult < 0 ? -1 : failingOffset - offset + failingResult;
            }
            if (fd == corruptFd && corruptOffset >= offset && corruptOffset < offset + result) {
                Unsafe.putLong(buf + corruptOffset - offset, corruptValue);
            }
            return result;
        }

        /**
         * Holds each read until {@code gate} opens; {@code gateEntered} counts down as each read starts to wait.
         */
        private void hold(CountDownLatch gate, CountDownLatch gateEntered) {
            this.gateEntered = gateEntered;
            this.gate = gate;
        }

        private int countReads(long fd) {
            final AtomicInteger count = readsByFd.get(fd);
            return count != null ? count.get() : 0;
        }

        private void corrupt(long fd, long offset, long value) {
            corruptOffset = offset;
            corruptValue = value;
            corruptFd = fd;
        }

        /**
         * Fails the next read of {@code fd} that covers {@code offset}, any when it is negative: it returns -1, or reads
         * {@code result} bytes from the offset when that is not negative.
         */
        private void fail(long fd, long offset, long result) {
            failingOffset = offset;
            failingResult = result;
            failures.set(1);
            failingFd = fd;
        }
    }

    /**
     * Counts the phases the windows of the fixtures complete, which wakes the threads that wait for a window to advance
     * or to settle.
     */
    private static final class PhaseCompletions {
        private long count;

        private synchronized void awaitAfter(long seen) {
            // a guard, so that a test whose read never completes fails rather than hangs
            final long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(60);
            while (count == seen) {
                final long left = deadline - System.currentTimeMillis();
                Assert.assertTrue("no phase of a window completed", left > 0);
                try {
                    wait(left);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }
        }

        private synchronized void complete() {
            count++;
            notifyAll();
        }

        private synchronized long get() {
            return count;
        }
    }

    /**
     * The owner of a released window: it records the threads it learns of the hand-off and of the settle on, frees the
     * buffers the reads hand back and records what that raised, and has the window credit its tracker at the hand-off
     * when {@code isUntracking}.
     */
    private static final class RecordingOwner implements FileWindow.Owner {
        private final AtomicInteger handOffs = new AtomicInteger();
        private final boolean isUntracking;
        private final CountDownLatch settled = new CountDownLatch(1);
        private final AtomicInteger settles = new AtomicInteger();
        private volatile @Nullable Throwable failure;
        private volatile long handOffReadBytes;
        private volatile Thread handOffThread;
        private volatile Thread settleThread;

        private RecordingOwner(boolean isUntracking) {
            this.isUntracking = isUntracking;
        }

        @Override
        public void onHandOff(FileWindow window) {
            handOffThread = Thread.currentThread();
            handOffReadBytes = window.getReadBytes();
            handOffs.incrementAndGet();
            if (isUntracking) {
                window.untrack();
                // a window credits its tracker once
                window.untrack();
            }
        }

        @Override
        public void onReadsSettled(FileWindow window) {
            settleThread = Thread.currentThread();
            settles.incrementAndGet();
            try {
                window.close();
            } catch (Throwable th) {
                failure = th;
            }
            settled.countDown();
        }

        private void awaitSettled() throws InterruptedException {
            Assert.assertTrue(settled.await(60, TimeUnit.SECONDS));
        }
    }

    /**
     * Windows of the columns of a table, read as a scan reads them, through the reader of a snapshot the scans of an
     * execution share, by a pool of {@code workerCount} threads that reads with {@code ff}, and charged to a tracker of
     * their own. A table reader of its own maps the files, which the values of the windows are checked against. The
     * close waits for the reads of the windows and frees them.
     */
    private final class Fixture implements QuietCloseable {
        private final FullPartitionFrameCursorFactory frames;
        private final IoTableReader io = new IoTableReader(configuration);
        private final TableReader mapped;
        private IoPartition partition;
        private final FileReadPool pool;
        private final FileReadQueue queue;
        private final TableReader reader;
        private final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
        private final MemoryTracker tracker;
        private final ObjList<ColumnWindow> windows = new ObjList<>();

        private Fixture(String table, int columnCount, FilesFacade ff) throws SqlException {
            this(table, columnCount, ff, 2);
        }

        private Fixture(String table, int columnCount, FilesFacade ff, int workerCount) throws SqlException {
            mapped = engine.getReader(table);
            mapped.openPartition(0);
            final IntList columnIndexes = new IntList();
            for (int i = 0; i < columnCount; i++) {
                columnIndexes.add(i);
            }
            frames = new FullPartitionFrameCursorFactory(mapped.getTableToken(), mapped.getMetadataVersion(), TestUtils.tableDescriptor(mapped.getMetadata()),
                    PartitionFrameCursorFactory.ORDER_ASC, null, false);
            frames.setSnapshotColumns(columnIndexes, true);
            frames.setSnapshot(snapshot);
            reader = frames.openReader(sqlExecutionContext, columnIndexes);
            io.of(reader, columnIndexes, false, isDirect);
            partition = io.acquirePartition(0);
            pool = new FileReadPool(ff, workerCount);
            queue = pool.acquireQueue();
            tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
        }

        @Override
        public void close() {
            for (int i = 0, n = windows.size(); i < n; i++) {
                final ColumnWindow window = windows.getQuick(i);
                awaitSettled(window);
                window.close();
            }
            Assert.assertEquals(0, tracker.getUsed());
            tracker.close();
            queue.close();
            pool.close();
            partition.release();
            io.close();
            reader.releaseFrameCursor();
            snapshot.close();
            frames.close();
            mapped.close();
        }

        private ColumnWindow newWindow() {
            return newWindow(false, 0, ignore -> {
            });
        }

        /**
         * Takes a reference to the files of the partition again, once the fixture let go of its own.
         */
        private void reacquirePartition() {
            partition = io.acquirePartition(0);
        }

        private ColumnWindow newWindow(ColumnWindow.Listener listener) {
            return newWindow(false, 0, listener);
        }

        private ColumnWindow newWindow(boolean isBackward, long byteLimit) {
            return newWindow(isBackward, byteLimit, 0);
        }

        private ColumnWindow newWindow(boolean isBackward, long byteLimit, long minRows) {
            return newWindow(isBackward, byteLimit, minRows, ignore -> {
            });
        }

        private ColumnWindow newWindow(boolean isBackward, long byteLimit, ColumnWindow.Listener listener) {
            return newWindow(isBackward, byteLimit, 0, listener);
        }

        private ColumnWindow newWindow(boolean isBackward, long byteLimit, long minRows, ColumnWindow.Listener listener) {
            final ColumnWindow window = new ColumnWindow();
            window.of(io, queue, tracker, completing(listener), isBackward, byteLimit, minRows);
            windows.add(window);
            return window;
        }

        /**
         * Binds a window the fixture made again, once its owner let go of it, see {@link ColumnWindow#release}.
         */
        private void rebind(ColumnWindow window) {
            window.of(io, queue, tracker, completing(ignore -> {
            }), false, 0, 0);
        }
    }
}
