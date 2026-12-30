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

package io.questdb.test.cairo.composite;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.frm.FrameColumn;
import io.questdb.cairo.frm.file.ContiguousFileFixFrameColumn;
import io.questdb.cairo.frm.file.ContiguousFileVarFrameColumn;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.MmapTestUtils;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

public class CompositeFrameGrowthTest extends AbstractCairoTest {
    private static final long ROWS = Files.PAGE_SIZE / 4;
    private static final int TAG = MemoryTag.MMAP_O3;
    private boolean isCacheEnabled;
    private boolean isGrowthEnabled;

    @Before
    public void setUpCache() {
        isCacheEnabled = Files.FS_CACHE_ENABLED;
        isGrowthEnabled = Files.isMmapGrowthEnabled;
        Files.FS_CACHE_ENABLED = true;
        Files.isMmapGrowthEnabled = true;
    }

    @After
    public void tearDownCache() {
        Files.isMmapGrowthEnabled = isGrowthEnabled;
        Files.FS_CACHE_ENABLED = isCacheEnabled;
    }

    @Test
    public void testCachedBoundsInteriorCut() throws Exception {
        checkCut(0, 0, 28_191, "true");
    }

    @Test
    public void testCachedBoundsReplaceHighCut() throws Exception {
        checkCut(19_000, 24_096, 22_001, "x > 2048");
    }

    @Test
    public void testCachedBoundsReplaceLowCut() throws Exception {
        checkCut(32_288, 40_000, 33_001, "x <= 6144");
    }

    @Test
    public void testFixedWidthSource() throws Exception {
        checkSource(ColumnType.LONG);
    }

    @Test
    public void testGrowthDisabled() throws Exception {
        Files.isMmapGrowthEnabled = false;
        checkSource(ColumnType.STRING);
    }

    @Test
    public void testPlannerSharesTimestampsWithCachedMergeSource() throws Exception {
        checkPlanner(false);
    }

    @Test
    public void testPlannerSharesTimestampsWithCachedMergeSourceAsync() throws Exception {
        checkPlanner(true);
    }

    @Test
    public void testStringSource() throws Exception {
        checkSource(ColumnType.STRING);
    }

    @Test
    public void testVarcharSource() throws Exception {
        checkSource(ColumnType.VARCHAR);
    }

    private static void assertContents(int type, long rows, long data, long aux) {
        switch (type) {
            case ColumnType.LONG -> {
                Assert.assertEquals(1, Unsafe.getLong(data));
                Assert.assertEquals(rows, Unsafe.getLong(data + (rows - 1) * Long.BYTES));
            }
            case ColumnType.STRING -> {
                // Odd rows contain NULL. Each pair takes 4 bytes for NULL and 8 for 'ok'.
                Assert.assertEquals(-1, Unsafe.getInt(data));
                Assert.assertEquals(6 * rows, Unsafe.getLong(aux + rows * Long.BYTES));
                Assert.assertEquals('k', Unsafe.getChar(data + 6 * rows - 2));
            }
            case ColumnType.VARCHAR -> {
                // One 16-byte out-of-line value in each pair.
                Assert.assertEquals('0', Unsafe.getByte(data));
                Assert.assertEquals('f', Unsafe.getByte(data + 8 * rows - 1));
                Assert.assertEquals(8 * rows - 16, Unsafe.getLong(aux + rows * 16 - 8) >>> 16);
            }
            default -> throw new AssertionError(type);
        }
    }

    private static void assertProbe(long fd, long length, long source, boolean isShared) {
        final long address = pin(fd, length);
        try {
            Assert.assertEquals(isShared, source == address);
        } finally {
            Files.munmap(address, length, TAG);
        }
    }

    private static long pin(long fd, long length) {
        final long addr = Files.mmap(fd, length, 0, Files.MAP_RO, TAG);
        Assert.assertNotEquals(FilesFacade.MAP_FAILED, addr);
        return addr;
    }

    private void checkCut(long lo, long hi, long timestamp, String keepRows) throws Exception {
        final TimestampProbe probe = new TimestampProbe();
        assertMemoryLeak(probe, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "2");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, lo < hi ? 1_000_000 : 128);
            engine.resetFrameFactory();
            final String columns = " (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY";
            execute("CREATE TABLE t" + columns + " WAL");
            execute("CREATE TABLE ref" + columns + " BYPASS WAL");
            // Two consecutive appends populate the plain bounds. Keep the
            // timestamps within one cluster bin to isolate the requested cut.
            execute("INSERT INTO t SELECT timestamp_sequence(20_000, 2L), x FROM long_sequence(4096)");
            drainWalQueue();
            execute("INSERT INTO t SELECT timestamp_sequence(28_192, 2L), 4096 + x FROM long_sequence(4096)");
            drainWalQueue();
            execute("INSERT INTO ref SELECT (19_998 + 2 * x)::TIMESTAMP, x FROM long_sequence(8192) WHERE " + keepRows);
            execute("INSERT INTO ref VALUES (" + timestamp + ", -1)");

            probe.isTracking = true;
            try (WalWriter writer = engine.getWalWriter(engine.verifyTableName("t"))) {
                final TableWriter.Row row = writer.newRow(timestamp);
                row.putLong(1, -1);
                row.append();
                if (lo < hi) {
                    writer.commitWithParams(lo, hi, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
                } else {
                    writer.commit();
                }
            }
            drainWalQueue();
            probe.isTracking = false;
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
            Assert.assertEquals(1, probe.columnRequests);
        });
    }

    private void checkPlanner(boolean isAsync) throws Exception {
        Assume.assumeTrue(Os.isLinux());
        final TimestampProbe probe = new TimestampProbe();
        assertMemoryLeak(probe, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "2");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO, "10.0");
            final String columns = " (ts TIMESTAMP, v LONG, s SYMBOL INDEX TYPE BITMAP CAPACITY 256) TIMESTAMP(ts) PARTITION BY DAY";
            execute("CREATE TABLE t" + columns + " WAL");
            execute("CREATE TABLE ref" + columns + " BYPASS WAL");
            final boolean isSupported = MmapTestUtils.hasGrowthSupport(configuration.getDbRoot());
            for (int i = 0; i <= 4; i++) {
                // Span several one-minute bins so the planner probes for cuts even after the first split.
                final String times = i == 0 ? "0, 6000L" : (600_000_000 + i) + ", 234_000L";
                final String select = " SELECT timestamp_sequence(" + times + "), x + " + i * 1_000_000
                        + ", 's' || (x % 13) FROM long_sequence(" + (i == 0 ? 262_144 : 512) + ")";
                execute("INSERT INTO ref" + select);
                probe.isTracking = i >= 3;
                final boolean isPreviouslyAsync = Files.ASYNC_MUNMAP_ENABLED;
                try {
                    Files.ASYNC_MUNMAP_ENABLED = isAsync;
                    execute("INSERT INTO t" + select);
                    drainWalQueue();
                } finally {
                    Files.ASYNC_MUNMAP_ENABLED = isPreviouslyAsync;
                    Files.getMmapCache().asyncMunmap();
                }
                probe.isTracking = false;
            }
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
            Assert.assertEquals(2, probe.probes);
            Assert.assertEquals(isSupported ? 2 : 0, probe.hits);
        });
    }

    private void checkSource(int type) throws Exception {
        Assume.assumeTrue(Os.isLinux());
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES (0)");
            execute("ALTER TABLE t ADD COLUMN v " + ColumnType.nameOf(type));
            final String value = switch (type) {
                case ColumnType.LONG -> "x";
                case ColumnType.STRING -> "CASE WHEN x % 2 = 0 THEN 'ok' END";
                case ColumnType.VARCHAR -> "CASE WHEN x % 2 = 0 THEN '0123456789abcdef' END";
                default -> throw new AssertionError(type);
            };
            execute("INSERT INTO t SELECT x::TIMESTAMP, " + value + " FROM long_sequence(" + 3 * ROWS + ")");
            final long txn;
            try (TableReader reader = getReader("t")) {
                txn = reader.getColumnVersionReader().getColumnNameTxn(0, 1);
            }
            engine.releaseAllReaders();
            try (
                    Path path = new Path();
                    FrameColumn column = type == ColumnType.LONG
                            ? new ContiguousFileFixFrameColumn(configuration)
                            : new ContiguousFileVarFrameColumn(configuration)
            ) {
                path.of(configuration.getDbRoot()).concat(engine.verifyTableName("t").getDirName()).concat("1970-01-01");
                if (column instanceof ContiguousFileFixFrameColumn fixed) {
                    fixed.ofRO(path, "v", txn, type, 1, 1, false);
                } else {
                    ((ContiguousFileVarFrameColumn) column).ofRO(path, "v", txn, type, 1, 1, false);
                }
                checkWindows(column, type);
            }
        });
    }

    private void checkWindows(FrameColumn column, int type) throws Exception {
        final boolean hasAux = type != ColumnType.LONG;
        final long dataSize = (type == ColumnType.STRING ? 6 : 8) * ROWS;
        final long auxSize = type == ColumnType.STRING ? 8 * (ROWS + 1) : 16 * ROWS;
        final long fd = column.getPrimaryFd();
        final long fileSize = Files.length(fd);
        final long auxFd = hasAux ? column.getSecondaryFd() : -1;
        final long auxFileSize = hasAux ? Files.length(auxFd) : 0;
        final boolean isShared = MmapTestUtils.hasGrowthSupport(fd);

        column.setReadWindow(1, 1);
        Assert.assertEquals(0, column.getContiguousDataAddr(1));
        column.setReadWindow(ROWS + 1, ROWS + 1);
        final long data = column.getContiguousDataAddr(ROWS + 1);
        final long aux = column.getContiguousAuxAddr(ROWS + 1);
        assertContents(type, ROWS, data, aux);
        Assert.assertEquals(dataSize, Files.getMmapCache().getMappingCapacity(data));
        final long pinned = pin(fd, dataSize);
        try {
            final long pinnedAux = hasAux ? pin(auxFd, auxSize) : 0;
            try {
                Assert.assertEquals(data, pinned);
                Assert.assertEquals(aux, pinnedAux);
                // The second plan covers more rows. Keep aliases of the original views throughout.
                column.setReadWindow(2 * ROWS + 1, 2 * ROWS + 1);
                final long grown = column.getContiguousDataAddr(ROWS + 2);
                final long grownAux = column.getContiguousAuxAddr(ROWS + 2);
                Assert.assertNotEquals(data, grown);
                assertContents(type, 2 * ROWS, grown, grownAux);
                // A planner may consult the next committed prefix before the frame itself grows again.
                assertProbe(fd, 3 * dataSize, grown, isShared);
                if (hasAux) {
                    Assert.assertNotEquals(aux, grownAux);
                    assertProbe(auxFd, type == ColumnType.STRING ? 8 * (3 * ROWS + 1) : 3 * auxSize, grownAux, isShared);
                }
                column.setReadWindow(3 * ROWS + 1, 3 * ROWS + 1);
                final long end = column.getContiguousDataAddr(3 * ROWS + 1);
                final long endAux = column.getContiguousAuxAddr(3 * ROWS + 1);
                if (isShared) {
                    Assert.assertEquals(grown, end);
                    Assert.assertEquals(grownAux, endAux);
                }
                assertContents(type, 3 * ROWS, end, endAux);
                assertContents(type, ROWS, pinned, pinnedAux);
                Assert.assertEquals(fileSize, Files.length(fd));
                if (hasAux) {
                    Assert.assertEquals(auxFileSize, Files.length(auxFd));
                }
            } finally {
                if (hasAux) {
                    Files.munmap(pinnedAux, auxSize, TAG);
                }
            }
        } finally {
            Files.munmap(pinned, dataSize, TAG);
        }
    }

    private static class TimestampProbe extends TestFilesFacadeImpl {
        private int columnRequests;
        private int hits;
        private boolean isTracking;
        private int probes;

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            final long before = Files.getMmapReuseCount();
            final long address = super.mmap(fd, len, offset, flags, memoryTag);
            if (isTracking && flags == Files.MAP_RO_COLUMN && memoryTag == TAG && len == 8192L * Long.BYTES) {
                columnRequests++;
            }
            if (isTracking && (flags & Files.MAP_RO) != 0 && memoryTag == TAG && len >= 262_144L * Long.BYTES) {
                probes++;
                if (Files.getMmapReuseCount() > before) {
                    hits++;
                }
            }
            return address;
        }
    }
}
