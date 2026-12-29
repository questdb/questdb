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

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.idx.IndexFactory;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.MmapTestUtils;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import static io.questdb.cairo.idx.IndexReader.DIR_BACKWARD;
import static io.questdb.cairo.idx.IndexReader.DIR_FORWARD;

public class TableReaderBitmapReloadTest extends AbstractCairoTest {
    private static final String CREATE = "CREATE TABLE x (sym SYMBOL INDEX TYPE BITMAP CAPACITY 32, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR ";
    private boolean isCacheEnabled;

    @Before
    public void setUpFsCache() {
        isCacheEnabled = Files.FS_CACHE_ENABLED;
        Files.FS_CACHE_ENABLED = true;
    }

    @After
    public void tearDownFsCache() {
        Files.FS_CACHE_ENABLED = isCacheEnabled;
    }

    @Test
    public void testActiveColumnAfterInsertingEarlierPartition() throws Exception {
        Assume.assumeTrue(Os.isLinux());
        assertMemoryLeak(() -> {
            execute(CREATE + "BYPASS WAL");
            execute("INSERT INTO x VALUES ('s', 3_600_000_000)");
            try (TableReader reader = getReader("x")) {
                Assert.assertEquals(1, reader.openPartition(0));
                execute("INSERT INTO x VALUES ('s', 1)");
                execute("ALTER TABLE x ADD COLUMN v LONG");
                execute("INSERT INTO x SELECT 's', (3_600_000_000 + x)::TIMESTAMP, x FROM long_sequence(32_768)");
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(1, reader.openPartition(0));
                Assert.assertEquals(32_769, reader.openPartition(1));
                final int base = reader.getColumnBase(1);
                final MemoryR column = reader.getColumn(TableReader.getPrimaryColumnIndex(base, 2));
                Assert.assertEquals(1, reader.getColumnTop(base, 2));
                Assert.assertEquals(32_768L * Long.BYTES, column.size());
                Assert.assertEquals(1, column.getLong(0));
                Assert.assertEquals(32_768, column.getLong(column.size() - Long.BYTES));
                assertCapacity(column, MmapTestUtils.hasGrowthSupport(configuration.getDbRoot()));
            }
        });
    }

    @Test
    public void testAddedColumnGrowsFromNullColumnTop() throws Exception {
        Assume.assumeTrue(Os.isLinux());
        assertMemoryLeak(() -> {
            execute(CREATE + "BYPASS WAL");
            execute("INSERT INTO x VALUES ('s', 1)");
            execute("ALTER TABLE x ADD COLUMN v LONG");
            try (TableReader reader = getReader("x")) {
                final int base = reader.getColumnBase(0);
                Assert.assertEquals(1, reader.openPartition(0));
                Assert.assertEquals(1, reader.getColumnTop(base, 2));
                execute("INSERT INTO x SELECT 's', (x + 1)::TIMESTAMP, x FROM long_sequence(32_768)");
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(32_769, reader.openPartition(0));
                final MemoryR column = reader.getColumn(TableReader.getPrimaryColumnIndex(base, 2));
                Assert.assertEquals(1, reader.getColumnTop(base, 2));
                Assert.assertEquals(32_768L * Long.BYTES, column.size());
                Assert.assertEquals(1, column.getLong(0));
                Assert.assertEquals(32_768, column.getLong(column.size() - Long.BYTES));
                assertCapacity(column, MmapTestUtils.hasGrowthSupport(configuration.getDbRoot()));
            }
        });
    }

    @Test
    public void testAppendAndTruncate() throws Exception {
        final MappingTracker tracker = new MappingTracker();
        assertMemoryLeak(tracker, () -> {
            execute(CREATE + "BYPASS WAL");
            execute("INSERT INTO x VALUES ('a', 1), (NULL, 2)");
            try (TableReader reader = getReader("x")) {
                Assert.assertEquals(2, reader.openPartition(0));
                final IndexReader index = reader.getIndexReader(0, 0, DIR_FORWARD);
                tracker.watch(index);
                for (int i = 1; i <= 3; i++) {
                    final int row = 2 * i;
                    execute("INSERT INTO x VALUES ('a', " + (row + 1) + "), (NULL, " + (row + 2) + ")");
                    Assert.assertTrue(reader.reload());
                    Assert.assertFalse(index.isOpen());
                    Assert.assertEquals(0, index.getKeyMemorySize());
                    Assert.assertEquals(0, index.getValueMemorySize());
                    Assert.assertEquals(0, index.getKeyBaseAddress());
                    Assert.assertEquals(0, index.getValueBaseAddress());
                    tracker.assertReleases(i - 1, 0);
                    Assert.assertSame(index, reader.getIndexReader(0, 0, DIR_FORWARD));
                    tracker.assertReused(index, i);
                    for (int key = 0; key < 2; key++) {
                        try (RowCursor cursor = index.getCursor(key, 0, row + 1)) {
                            for (int j = 1 - key; j <= row + 1; j += 2) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(j, cursor.next());
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
            }
            execute("TRUNCATE TABLE x");
            execute("INSERT INTO x VALUES (NULL, 1), ('z', 2)");
            assertQuery("SELECT count() FROM x WHERE sym = 'a'").noRandomAccess().expectSize().returns("count\n0\n");
            assertQuery("SELECT count() FROM x WHERE sym = 'z'").noRandomAccess().expectSize().returns("count\n1\n");
            assertQuery("SELECT count() FROM x WHERE sym IS NULL").noRandomAccess().expectSize().returns("count\n1\n");
        });
    }

    @Test
    public void testBothDirectionsAndColumns() throws Exception {
        final MappingTracker tracker = new MappingTracker();
        assertMemoryLeak(tracker, () -> {
            execute("CREATE TABLE x (a SYMBOL INDEX TYPE BITMAP, b SYMBOL INDEX TYPE BITMAP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO x VALUES ('x', 'y', 1), ('x', NULL, 2)");
            try (TableReader reader = getReader("x")) {
                Assert.assertEquals(2, reader.openPartition(0));
                final IndexReader forward = reader.getIndexReader(0, 0, DIR_FORWARD);
                final IndexReader backward = reader.getIndexReader(0, 1, DIR_BACKWARD);
                final IndexReader other = reader.getIndexReader(0, 1, DIR_FORWARD);
                tracker.watch(backward);
                final long first = forward.getValueBaseAddress();
                execute("INSERT INTO x VALUES ('x', 'y', 3)");
                Assert.assertTrue(reader.reload());
                Assert.assertFalse(forward.isOpen());
                Assert.assertFalse(backward.isOpen());
                Assert.assertFalse(other.isOpen());
                tracker.assertReleases(0, 0);
                Assert.assertSame(forward, reader.getIndexReader(0, 0, DIR_FORWARD));
                Assert.assertSame(backward, reader.getIndexReader(0, 1, DIR_BACKWARD));
                Assert.assertEquals(first, forward.getValueBaseAddress());
                tracker.assertReleases(1, 0);
                assertRows(forward, 1, 3, 0, 1, 2);
                assertRows(backward, 1, 3, 2, 0);
                reader.goPassive();
                tracker.assertReused(backward, 2);
                Assert.assertFalse(other.isOpen());
                reader.goActive();
                Assert.assertSame(other, reader.getIndexReader(0, 1, DIR_FORWARD));
                assertRows(other, 0, 3, 1);
            }
        });
    }

    @Test
    public void testColumnVersionChangeClosesImmediately() throws Exception {
        final MappingTracker tracker = new MappingTracker();
        assertMemoryLeak(tracker, () -> {
            execute("CREATE TABLE x (sym SYMBOL INDEX TYPE BITMAP, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO x VALUES ('a', 11, 1), ('b', 12, 86_400_000_000)");
            try (TableReader reader = getReader("x")) {
                Assert.assertEquals(1, reader.openPartition(0));
                final IndexReader first = reader.getIndexReader(0, 0, DIR_FORWARD);
                tracker.watch(first);
                final long version = reader.getTxFile().getColumnVersion();
                execute("UPDATE x SET v = 13 WHERE ts IN '1970-01-02'");
                Assert.assertTrue(reader.reload());
                Assert.assertTrue(reader.getTxFile().getColumnVersion() > version);
                Assert.assertFalse(first.isOpen());
                tracker.assertReleases(1, 2);
                assertRows(reader.getIndexReader(0, 0, DIR_FORWARD), 1, 1, 0);
                Assert.assertEquals(1, reader.openPartition(1));
                final IndexReader second = reader.getIndexReader(1, 0, DIR_FORWARD);
                tracker.watch(second);
                execute("INSERT INTO x VALUES ('b', 14, 86_400_000_001)");
                Assert.assertTrue(reader.reload());
                Assert.assertSame(second, reader.getIndexReader(1, 0, DIR_FORWARD));
                tracker.assertReused(second, 1);
                assertRows(second, 2, 2, 0, 1);
            }
            assertQuery("SELECT sum(v) FROM x WHERE sym = 'b'").noRandomAccess().expectSize().returns("sum\n27\n");
        });
    }

    @Test
    public void testDedupReplacesIndexWithSameRowCount() throws Exception {
        checkDedup(false);
    }

    @Test
    public void testDedupReplacesPieceWithSameRowCount() throws Exception {
        checkDedup(true);
    }

    @Test
    public void testDisabledFileCacheClosesImmediately() throws Exception {
        final boolean isCaching = Files.FS_CACHE_ENABLED;
        try {
            for (int i = 0; i < 2; i++) {
                final boolean isEnabled = i == 1;
                Files.FS_CACHE_ENABLED = isEnabled;
                final String table = isEnabled ? "cached" : "uncached";
                final MappingTracker tracker = new MappingTracker();
                assertMemoryLeak(tracker, () -> {
                    execute(CREATE.replace("TABLE x", "TABLE " + table) + "BYPASS WAL");
                    execute("INSERT INTO " + table + " VALUES ('a', 1)");
                    try (TableReader reader = getReader(table)) {
                        Assert.assertEquals(1, reader.openPartition(0));
                        final IndexReader first = reader.getIndexReader(0, 0, DIR_FORWARD);
                        tracker.watch(first);
                        execute("INSERT INTO " + table + " VALUES ('a', 2)");
                        Assert.assertTrue(reader.reload());
                        Assert.assertFalse(first.isOpen());
                        tracker.assertReleases(isEnabled ? 0 : 1, isEnabled ? 0 : 2);
                        assertRows(reader.getIndexReader(0, 0, DIR_FORWARD), 1, 2, 0, 1);
                    }
                });
            }
        } finally {
            Files.FS_CACHE_ENABLED = isCaching;
        }
    }

    @Test
    public void testExplicitPartitionCloseAndReaderClose() throws Exception {
        final MappingTracker tracker = new MappingTracker();
        assertMemoryLeak(tracker, () -> {
            execute(CREATE + "BYPASS WAL");
            execute("INSERT INTO x VALUES ('a', 1)");
            try (TableReader reader = newOffPoolReader(configuration, "x")) {
                Assert.assertEquals(1, reader.openPartition(0));
                final IndexReader index = reader.getIndexReader(0, 0, DIR_BACKWARD);
                tracker.watch(index);
                execute("INSERT INTO x VALUES ('a', 2)");
                Assert.assertTrue(reader.reload());
                tracker.assertReleases(0, 0);
                reader.closePartitionByIndex(0);
                tracker.assertReleases(1, 2);
                Assert.assertEquals(2, reader.openPartition(0));
                Assert.assertSame(index, reader.getIndexReader(0, 0, DIR_BACKWARD));
                tracker.watch(index);
                assertRows(index, 1, 2, 1, 0);
                reader.goPassive();
                tracker.assertReleases(0, 0);
                reader.goActive();
                execute("INSERT INTO x VALUES ('a', 3)");
                Assert.assertTrue(reader.reload());
                tracker.assertReleases(0, 0);
            }
            tracker.assertReleases(1, 2);
        });
    }

    @Test
    public void testFailedCleanupBeforeActiveAtTxn() throws Exception {
        checkFailedCleanupBeforeReload(true);
    }

    @Test
    public void testFailedCleanupBeforeReload() throws Exception {
        checkFailedCleanupBeforeReload(false);
    }

    @Test
    public void testFailedPooledCloseExpelsReader() throws Exception {
        final MappingTracker tracker = new MappingTracker();
        assertMemoryLeak(tracker, () -> {
            execute(CREATE + "BYPASS WAL");
            execute("INSERT INTO x VALUES ('a', 1)");
            final TableReader reader = getReader("x");
            try (reader) {
                Assert.assertEquals(1, reader.openPartition(0));
                tracker.watch(reader.getIndexReader(0, 0, DIR_FORWARD));
                execute("INSERT INTO x VALUES ('a', 2)");
                Assert.assertTrue(reader.reload());
                tracker.assertReleases(0, 0);
                tracker.isFailValueRelease = true;
            } catch (IllegalStateException e) {
                Assert.assertEquals("value release", e.getMessage());
                Assert.assertEquals(0, e.getSuppressed().length);
                Assert.assertFalse(reader.isOpen());
                tracker.assertReleases(1, 2);
                try (TableReader fresh = getReader("x")) {
                    Assert.assertNotSame(reader, fresh);
                    Assert.assertEquals(2, fresh.openPartition(0));
                    assertRows(fresh.getIndexReader(0, 0, DIR_FORWARD), 1, 2, 0, 1);
                }
                return;
            }
            Assert.fail("expected release failure");
        });
    }

    @Test
    public void testFailedPreviousClose() throws Exception {
        checkFailedClose(true, true);
    }

    @Test
    public void testFailedPreviousValueClose() throws Exception {
        checkFailedClose(true, false);
    }

    @Test
    public void testFailedReopenAndRetry() throws Exception {
        final MappingTracker tracker = new MappingTracker();
        assertMemoryLeak(tracker, () -> {
            execute(CREATE + "BYPASS WAL");
            execute("INSERT INTO x VALUES ('a', 1), (NULL, 2)");
            try (TableReader reader = getReader("x")) {
                Assert.assertEquals(2, reader.openPartition(0));
                final IndexReader first = reader.getIndexReader(0, 0, DIR_FORWARD);
                tracker.watch(first);
                execute("INSERT INTO x VALUES ('a', 3)");
                Assert.assertTrue(reader.reload());
                tracker.assertReleases(0, 0);
                tracker.isFailValueOpen = true;
                try {
                    reader.getIndexReader(0, 0, DIR_FORWARD);
                    Assert.fail("expected the replacement to open the value file");
                } catch (CairoException e) {
                    Assert.assertEquals(5, e.getErrno());
                    Assert.assertNotNull(tracker.failedPath);
                    Assert.assertEquals("could not open read-only [file=" + tracker.failedPath + "]", e.getFlyweightMessage().toString());
                } finally {
                    tracker.isFailValueOpen = false;
                    tracker.failedPath = null;
                }
                Assert.assertFalse(first.isOpen());
                Assert.assertEquals(2, tracker.keyDrops);
                Assert.assertEquals(1, tracker.valueDrops);
                Assert.assertEquals(2, tracker.lastDrops);
                Assert.assertSame(first, reader.getIndexReader(0, 0, DIR_FORWARD));
                assertRows(first, 1, 3, 0, 2);
                assertRows(first, 0, 3, 1);
            }
        });
    }

    @Test
    public void testExistingPartitionBecomesHistoricalDuringMetadataChange() throws Exception {
        Assume.assumeTrue(Os.isLinux());
        assertMemoryLeak(() -> {
            execute(CREATE + "BYPASS WAL");
            execute("INSERT INTO x VALUES ('s', 1), ('s', 3_600_000_000)");
            try (TableReader reader = getReader("x")) {
                Assert.assertEquals(1, reader.openPartition(1));
                execute("ALTER TABLE x ADD COLUMN v LONG");
                execute("INSERT INTO x SELECT 's', (3_600_000_000 + x)::TIMESTAMP, x FROM long_sequence(32_768)");
                execute("ALTER TABLE x DROP PARTITION LIST '1970-01-01T00'");
                execute("INSERT INTO x VALUES ('s', 7_200_000_000, -1)");
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(32_769, reader.openPartition(0));
                Assert.assertEquals(1, reader.openPartition(1));
                final int base = reader.getColumnBase(0);
                final MemoryR column = reader.getColumn(TableReader.getPrimaryColumnIndex(base, 2));
                Assert.assertEquals(1, reader.getColumnTop(base, 2));
                Assert.assertEquals(32_768L * Long.BYTES, column.size());
                Assert.assertEquals(1, column.getLong(0));
                Assert.assertEquals(32_768, column.getLong(column.size() - Long.BYTES));
                assertCapacity(column, false);
            }
        });
    }

    @Test
    public void testFailedUnusedClose() throws Exception {
        checkFailedClose(false, true);
    }

    @Test
    public void testGrowthAfterRelease() throws Exception {
        checkGrowthAfterRelease(false);
    }

    @Test
    public void testGrowthAfterReleaseFailureAndRetry() throws Exception {
        checkGrowthAfterRelease(true);
    }

    @Test
    public void testGrowthBeyondReservationWithUnusedDirection() throws Exception {
        checkGrowthWithUnusedDirection(12, 1, 2, false, 1_048_576);
    }

    @Test
    public void testGrowthCrossesReservationOnFirstExcessValueBlock() throws Exception {
        checkGrowthWithUnusedDirection(12, 1, 2, false, firstExcessValueRow());
    }

    @Test
    public void testGrowthDropsUnusedDirectionOnNoMemory() throws Exception {
        checkGrowthWithUnusedDirection(12, 1, 2, false);
    }

    @Test
    public void testGrowthFitsReservationWithUnusedDirection() throws Exception {
        final boolean hasReservation = MmapTestUtils.hasGrowthSupport(configuration.getDbRoot());
        checkGrowthWithUnusedDirection(12, 1, hasReservation ? 0 : 2, false, 65_536);
    }

    @Test
    public void testGrowthFitsThroughLastCompleteValueBlock() throws Exception {
        final boolean hasReservation = MmapTestUtils.hasGrowthSupport(configuration.getDbRoot());
        checkGrowthWithUnusedDirection(12, 1, hasReservation ? 0 : 2, false, firstExcessValueRow() - 1);
    }

    @Test
    public void testGrowthKeepsFirstIoFailure() throws Exception {
        checkGrowthWithUnusedDirection(5, 1, 1, true);
    }

    @Test
    public void testGrowthRetriesOnlyOnce() throws Exception {
        checkGrowthWithUnusedDirection(12, 2, 2, true);
    }

    @Test
    public void testGrowthTakesOnlyOnePageBeforeRelease() throws Exception {
        checkGrowthWithUnusedDirection(0, 0, 1, false);
    }

    @Test
    public void testNextReloadClosesUnusedIndex() throws Exception {
        final MappingTracker tracker = new MappingTracker();
        assertMemoryLeak(tracker, () -> {
            execute(CREATE + "BYPASS WAL");
            execute("INSERT INTO x VALUES ('a', 1)");
            try (TableReader reader = getReader("x")) {
                Assert.assertEquals(1, reader.openPartition(0));
                final IndexReader index = reader.getIndexReader(0, 0, DIR_FORWARD);
                tracker.watch(index);
                execute("INSERT INTO x VALUES ('a', 2)");
                Assert.assertTrue(reader.reload());
                tracker.assertReleases(0, 0);
                execute("INSERT INTO x VALUES ('b', 3)");
                Assert.assertTrue(reader.reload());
                tracker.assertReleases(1, 2);
                Assert.assertFalse(index.isOpen());
                Assert.assertSame(index, reader.getIndexReader(0, 0, DIR_FORWARD));
                assertRows(index, 2, 3, 2);
            }
        });
    }

    @Test
    public void testO3MultipleHours() throws Exception {
        checkO3(false);
    }

    @Test
    public void testO3MultipleHoursWal() throws Exception {
        checkO3(true);
    }

    @Test
    public void testPinnedSnapshot() throws Exception {
        final MappingTracker tracker = new MappingTracker();
        assertMemoryLeak(tracker, () -> {
            execute(CREATE + "BYPASS WAL");
            execute("INSERT INTO x VALUES ('a', 1), ('a', 2)");
            try (TableReader reader = getReader("x"); TableReader snapshot = getReader("x")) {
                Assert.assertEquals(2, reader.openPartition(0));
                Assert.assertEquals(2, snapshot.openPartition(0));
                final IndexReader old = reader.getIndexReader(0, 0, DIR_FORWARD);
                final IndexReader pinned = snapshot.getIndexReader(0, 0, DIR_FORWARD);
                tracker.watch(old);
                Assert.assertEquals(old.getValueBaseAddress(), pinned.getValueBaseAddress());
                execute("INSERT INTO x VALUES ('a', 3), ('b', 4), (NULL, 5)");
                Assert.assertTrue(reader.reload());
                tracker.assertReleases(0, 0);
                final IndexReader next = reader.getIndexReader(0, 0, DIR_FORWARD);
                assertRows(next, 0, 5, 4);
                assertRows(next, 1, 5, 0, 1, 2);
                assertRows(next, 2, 5, 3);
                assertRows(pinned, 1, 2, 0, 1);
                assertRows(pinned, 2, 2);
                tracker.assertReleases(1, 0);
                Assert.assertTrue(pinned.isOpen());
            }
        });
    }

    @Test
    public void testGrowthEligibilityAcrossPartitions() throws Exception {
        Assume.assumeTrue(Os.isLinux());
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE x (sym SYMBOL INDEX TYPE BITMAP CAPACITY 32, v LONG, s STRING, ts TIMESTAMP)
                    TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL
                    """);
            execute("""
                    INSERT INTO x
                    SELECT CASE WHEN x % 8_192 = 0 THEN NULL ELSE 's' || (x % 8_192) END,
                           x, 'value' || x, timestamp_sequence(0, 100_000)
                    FROM long_sequence(72_000)
                    """);
            final boolean hasReservation = MmapTestUtils.hasGrowthSupport(configuration.getDbRoot());
            try (TableReader reader = getReader("x")) {
                for (int p = 0; p < 2; p++) {
                    Assert.assertEquals(36_000, reader.openPartition(p));
                    final int base = reader.getColumnBase(p);
                    final boolean isGrowing = hasReservation && p == 1;
                    final MemoryR column = reader.getColumn(TableReader.getPrimaryColumnIndex(base, 1));
                    Assert.assertEquals(36_000L * Long.BYTES, column.size());
                    Assert.assertEquals(p * 36_000L + 1, column.getLong(0));
                    assertCapacity(column, isGrowing);
                    final int stringIndex = TableReader.getPrimaryColumnIndex(base, 2);
                    assertCapacity(reader.getColumn(stringIndex), isGrowing);
                    assertCapacity(reader.getColumn(stringIndex + 1), isGrowing);
                    for (int dir : new int[]{DIR_FORWARD, DIR_BACKWARD}) {
                        final IndexReader index = reader.getIndexReader(p, 0, dir);
                        assertCapacity(index.getKeyBaseAddress(), index.getKeyMemorySize(), isGrowing);
                        assertCapacity(index.getValueBaseAddress(), index.getValueMemorySize(), isGrowing);
                    }
                }
                final var symbols = reader.getSymbolMapReader(0);
                Assert.assertEquals(8_191, symbols.getSymbolCount());
                assertCapacity(symbols.getSymbolOffsetsColumn(), hasReservation);
                assertCapacity(symbols.getSymbolValuesColumn(), hasReservation);
            }
            assertQuery("SELECT count() FROM x WHERE sym IS NULL").noRandomAccess().expectSize().returns("count\n8\n");
        });
    }

    @Test
    public void testHistoricalReopenWithPinnedBitmap() throws Exception {
        Assume.assumeTrue(Os.isLinux());
        assertMemoryLeak(() -> {
            execute(CREATE + "BYPASS WAL");
            execute("""
                    INSERT INTO x
                    SELECT CASE WHEN x % 8 = 0 THEN NULL ELSE 'sym' || (x % 8) END, x::TIMESTAMP
                    FROM long_sequence(32_768)
                    """);
            execute("INSERT INTO x VALUES (NULL, 3_600_000_000)");
            try (TableReader old = getReader("x")) {
                Assert.assertEquals(32_768, old.openPartition(0));
                final MemoryR column = old.getColumn(TableReader.getPrimaryColumnIndex(old.getColumnBase(0), 1));
                final long original = column.addressOf(0);
                final IndexReader pinned = old.getIndexReader(0, 0, DIR_BACKWARD);
                final long values = pinned.getValueBaseAddress();
                assertCapacity(column, false);
                Assert.assertEquals(32_768 / 32 * 272, pinned.getValueMemorySize());
                assertCapacity(values, pinned.getValueMemorySize(), false);
                assertRange(pinned, 0, 32_752, 32_767, 15, 7);

                execute("""
                        INSERT INTO x
                        SELECT CASE WHEN x % 8 = 0 THEN NULL ELSE 'sym' || (x % 8) END, (x + 32_768)::TIMESTAMP
                        FROM long_sequence(512)
                        """);
                try (TableReader latest = getReader("x")) {
                    Assert.assertEquals(33_280, latest.openPartition(0));
                    Assert.assertEquals(old.getPartitionNameTxnByIndex(0), latest.getPartitionNameTxnByIndex(0));
                    final MemoryR newer = latest.getColumn(TableReader.getPrimaryColumnIndex(latest.getColumnBase(0), 1));
                    final IndexReader index = latest.getIndexReader(0, 0, DIR_BACKWARD);
                    Assert.assertNotEquals(original, newer.addressOf(0));
                    Assert.assertNotEquals(values, index.getValueBaseAddress());
                    Assert.assertEquals(33_280, newer.getLong(33_279L * Long.BYTES));
                    Assert.assertEquals(33_280 / 32 * 272, index.getValueMemorySize());
                    assertRange(index, 0, 33_264, 33_279, 15, 7);
                    // The pinned cursor may have to follow a newer block back to its own rows.
                    assertRange(pinned, 0, 32_752, 32_767, 15, 7);
                    Assert.assertEquals(32_768, old.openPartition(0));
                    Assert.assertEquals(original, column.addressOf(0));
                    Assert.assertEquals(32_768L * Long.BYTES, column.size());
                    Assert.assertEquals(32_768, column.getLong(column.size() - Long.BYTES));
                    final boolean hasReservation = MmapTestUtils.hasGrowthSupport(configuration.getDbRoot());
                    assertCapacity(newer, hasReservation);
                    assertCapacity(index.getValueBaseAddress(), index.getValueMemorySize(), hasReservation);
                }
            }
        });
    }

    @Test
    public void testLastReadOnlyPartitionUsesExactExtent() throws Exception {
        Assume.assumeTrue(Os.isLinux());
        assertMemoryLeak(() -> {
            execute(CREATE + "BYPASS WAL");
            execute("INSERT INTO x SELECT 's' || (x % 8192), x::TIMESTAMP FROM long_sequence(36_000)");
            try (TableWriter writer = getWriter("x")) {
                writer.getTxWriter().setPartitionReadOnlyByTimestamp(0, true);
                writer.bumpPartitionTableVersion();
                writer.commit();
            }
            try (TableReader reader = getReader("x")) {
                Assert.assertTrue(reader.getTxFile().isPartitionReadOnly(0));
                Assert.assertEquals(36_000, reader.openPartition(0));
                assertCapacity(reader.getColumn(TableReader.getPrimaryColumnIndex(reader.getColumnBase(0), 0)), false);
                final IndexReader index = reader.getIndexReader(0, 0, DIR_BACKWARD);
                assertCapacity(index.getKeyBaseAddress(), index.getKeyMemorySize(), false);
                assertCapacity(index.getValueBaseAddress(), index.getValueMemorySize(), false);
            }
        });
    }

    @Test
    public void testLateProjectionOfBothIndexTypes() throws Exception {
        Assume.assumeTrue(Os.isLinux());
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE x (b SYMBOL INDEX TYPE BITMAP CAPACITY 32, p SYMBOL INDEX TYPE POSTING, ts TIMESTAMP)
                    TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL
                    """);
            execute("""
                    INSERT INTO x
                    SELECT CASE WHEN x % 8192 = 0 THEN NULL ELSE 'present' END,
                           CASE WHEN x % 8192 = 0 THEN NULL ELSE 'present' END, x::TIMESTAMP
                    FROM long_sequence(32_768)
                    """);
            assertQuery("SELECT count(b) AS nb, count(p) AS np FROM x")
                    .noRandomAccess().expectSize().returns("nb\tnp\n32764\t32764\n");
            engine.releaseAllReaders();
            try (TableReader reader = getReader("x")) {
                reader.setActiveColumns(IntList.createWithValues(2));
                Assert.assertEquals(32_768, reader.openPartition(0));
                final boolean hasGrowth = MmapTestUtils.hasGrowthSupport(configuration.getDbRoot());
                for (int i = 0; i < 2; i++) {
                    final IndexReader index = reader.getIndexReader(0, i, DIR_BACKWARD);
                    assertRows(index, 0, 32_768, 32_767, 24_575, 16_383, 8191);
                    reader.openPageFrameColumn(0, i);
                    Assert.assertSame(index, reader.getIndexReader(0, i, DIR_BACKWARD));
                    assertRows(index, 0, 32_768, 32_767, 24_575, 16_383, 8191);
                    assertCapacity(reader.getColumn(TableReader.getPrimaryColumnIndex(reader.getColumnBase(0), i)), hasGrowth);
                    if (i == 0) {
                        assertCapacity(index.getValueBaseAddress(), index.getValueMemorySize(), hasGrowth);
                    }
                }
                execute("INSERT INTO x VALUES (NULL, NULL, 32_769)");
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(32_769, reader.openPartition(0));
                for (int i = 0; i < 2; i++) {
                    final IndexReader index = reader.getIndexReader(0, i, DIR_BACKWARD);
                    assertRows(index, 0, 32_769, 32_768, 32_767, 24_575, 16_383, 8191);
                }
            }
        });
    }

    @Test
    public void testParquetUsesExactExtent() throws Exception {
        Assume.assumeTrue(Os.isLinux());
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE x AS (
                        SELECT x * 7_919 AS v, timestamp_sequence(0, 1_000_000) AS ts
                        FROM long_sequence(90_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            try (TableReader reader = getReader("x")) {
                Assert.assertEquals(86_400, reader.openPartition(0));
                assertCapacity(reader.getParquetAddr(0), reader.getParquetFileSize(0), false);
            }
        });
    }

    @Test
    public void testStandaloneBitmapUsesExactExtent() throws Exception {
        Assume.assumeTrue(Os.isLinux());
        assertMemoryLeak(() -> {
            execute(CREATE + "BYPASS WAL");
            execute("INSERT INTO x SELECT 's' || (x % 8192), x::TIMESTAMP FROM long_sequence(32_768)");
            try (
                    TableReader reader = getReader("x");
                    io.questdb.std.str.Path path = new io.questdb.std.str.Path().of(configuration.getDbRoot()).concat(reader.getTableToken().getDirName())
            ) {
                final long ts = reader.getPartitionTimestampByIndex(0);
                final long nameTxn = reader.getPartitionNameTxnByIndex(0);
                TableUtils.setPathForNativePartition(path, reader.getMetadata().getTimestampType(), reader.getPartitionedBy(), ts, nameTxn);
                final long columnTxn = reader.getColumnVersionReader().getColumnNameTxn(ts, 0);
                try (IndexReader index = IndexFactory.createReader(
                        IndexType.BITMAP, DIR_BACKWARD, configuration, path, "sym", columnTxn,
                        nameTxn, 0, reader.getMetadata(), reader.getColumnVersionReader(), ts, Long.MAX_VALUE
                )) {
                    assertRows(index, 1, 32_768, 24_576, 16_384, 8192, 0);
                    assertCapacity(index.getKeyBaseAddress(), index.getKeyMemorySize(), false);
                    assertCapacity(index.getValueBaseAddress(), index.getValueMemorySize(), false);
                }
                Files.getMmapCache().asyncMunmap();
                try (IndexReader index = IndexFactory.createReader(
                        IndexType.BITMAP, DIR_BACKWARD, configuration, path, "sym", columnTxn,
                        nameTxn, 0, reader.getMetadata(), reader.getColumnVersionReader(), ts, Long.MAX_VALUE, true
                )) {
                    assertCapacity(index.getValueBaseAddress(), index.getValueMemorySize(), MmapTestUtils.hasGrowthSupport(configuration.getDbRoot()));
                    index.close();
                    Files.getMmapCache().asyncMunmap();
                    // Reusing the reader for a standalone lookup must forget the active partition hint.
                    index.of(configuration, path, "sym", columnTxn, nameTxn, 0, reader.getMetadata(), reader.getColumnVersionReader(), ts);
                    assertRows(index, 1, 32_768, 24_576, 16_384, 8192, 0);
                    assertCapacity(index.getKeyBaseAddress(), index.getKeyMemorySize(), false);
                    assertCapacity(index.getValueBaseAddress(), index.getValueMemorySize(), false);
                }
            }
        });
    }

    private static void assertCapacity(MemoryR memory, boolean isGrowing) {
        assertCapacity(memory.addressOf(0), memory.size(), isGrowing);
    }

    private static void assertCapacity(long address, long size, boolean isGrowing) {
        Assert.assertTrue(size > Files.PAGE_SIZE);
        final long capacity = Files.getMmapCache().getMappingCapacity(address);
        if (isGrowing) {
            Assert.assertTrue("capacity=" + capacity + ", size=" + size, capacity > size);
        } else {
            Assert.assertEquals(size, capacity);
        }
    }

    private static int firstExcessValueRow() {
        // The index stores 32 row IDs and two links per block. The initial
        // 32,768 rows fill exactly 1,024 blocks for the same key.
        final int blockSize = (32 + 2) * Long.BYTES;
        final long pages = (1024L * blockSize + Files.PAGE_SIZE - 1) / Files.PAGE_SIZE;
        final long capacity = pages * Files.PAGE_SIZE + 512 * 1024;
        return (int) (capacity / blockSize) * 32;
    }

    private static void assertRange(IndexReader reader, int key, long lo, long hi, long... positions) {
        try (RowCursor cursor = reader.getCursor(key, lo, hi)) {
            for (long position : positions) {
                Assert.assertTrue(reader.getClass().getName() + " row " + position, cursor.hasNext());
                Assert.assertEquals(position, cursor.next());
            }
            Assert.assertFalse(cursor.hasNext());
        }
    }

    private static void assertRows(IndexReader reader, int key, long rows, long... positions) {
        assertRange(reader, key, 0, rows - 1, positions);
    }

    private void checkDedup(boolean isMergeAppend) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, Boolean.toString(isMergeAppend));
        assertMemoryLeak(() -> {
            execute(CREATE + "WAL DEDUP UPSERT KEYS(ts)");
            execute("INSERT INTO x VALUES ('a', 1), ('b', 2), (NULL, 3)");
            drainWalQueue();
            try (TableReader old = getReader("x"); TableReader reader = getReader("x")) {
                Assert.assertEquals(3, old.openPartition(0));
                Assert.assertEquals(3, reader.openPartition(0));
                final IndexReader pinned = old.getIndexReader(0, 0, DIR_FORWARD);
                assertRows(reader.getIndexReader(0, 0, DIR_FORWARD), 1, 3, 0);
                assertRows(reader.getIndexReader(0, 0, DIR_BACKWARD), 0, 3, 2);
                execute("INSERT INTO x VALUES (NULL, 1), ('a', 2), ('a', 3)");
                drainWalQueue();
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(3, reader.openPartition(0));
                // Merge-append keeps the old three physical rows for the pinned
                // reader. The live piece starts after them, with the same row count.
                final int lo = isMergeAppend ? 3 : 0;
                Assert.assertEquals(lo + 3, reader.getPartitionPhysicalRowCount(0));
                if (isMergeAppend) {
                    Assert.assertEquals(1, reader.getGeometry().getPieceCount(0));
                    Assert.assertEquals(lo, reader.getGeometry().getPieceRowOffset(0, 0));
                }
                assertRange(reader.getIndexReader(0, 0, DIR_FORWARD), 0, lo, lo + 2, 0);
                assertRange(reader.getIndexReader(0, 0, DIR_FORWARD), 1, lo, lo + 2, 1, 2);
                assertRange(reader.getIndexReader(0, 0, DIR_BACKWARD), 1, lo, lo + 2, 2, 1);
                assertRange(reader.getIndexReader(0, 0, DIR_BACKWARD), 2, lo, lo + 2);
                assertRows(pinned, 0, 3, 2);
                assertRows(pinned, 1, 3, 0);
                assertRows(pinned, 2, 3, 1);
            }
            assertQuery("SELECT ts::LONG AS t FROM x WHERE sym = 'a' ORDER BY ts").returns("t\n2\n3\n");
            assertQuery("SELECT ts::LONG AS t FROM x WHERE sym IS NULL").returns("t\n1\n");
        });
    }

    private void checkFailedCleanupBeforeReload(boolean isCopy) throws Exception {
        final MappingTracker tracker = new MappingTracker();
        assertMemoryLeak(tracker, () -> {
            execute(CREATE + "BYPASS WAL");
            execute("INSERT INTO x VALUES ('a', 1)");
            try (TableReader reader = getReader("x")) {
                Assert.assertEquals(1, reader.openPartition(0));
                tracker.watch(reader.getIndexReader(0, 0, DIR_FORWARD));
                execute("INSERT INTO x VALUES ('a', 2)");
                Assert.assertTrue(reader.reload());
                final long txn = reader.getTxn();
                execute("INSERT INTO x VALUES ('b', 3)");
                try (TableReader src = getReader("x")) {
                    tracker.isFailValueRelease = true;
                    try {
                        if (isCopy) {
                            reader.goActiveAtTxn(src);
                        } else {
                            reader.reload();
                        }
                        Assert.fail("expected release failure");
                    } catch (IllegalStateException e) {
                        Assert.assertEquals("value release", e.getMessage());
                    }
                    Assert.assertEquals(txn, reader.getTxn());
                    Assert.assertTrue(reader.isActive());
                    Assert.assertEquals(2, reader.size());
                    Assert.assertEquals(2, reader.openPartition(0));
                    if (isCopy) {
                        reader.goActiveAtTxn(src);
                    } else {
                        Assert.assertTrue(reader.reload());
                    }
                    tracker.assertReleases(1, 2);
                    Assert.assertEquals(src.getTxn(), reader.getTxn());
                    Assert.assertEquals(3, reader.size());
                    Assert.assertEquals(3, reader.openPartition(0));
                    final IndexReader index = reader.getIndexReader(0, 0, DIR_FORWARD);
                    assertRows(index, 1, 3, 0, 1);
                    assertRows(index, 2, 3, 2);
                }
            }
        });
    }

    private void checkFailedClose(boolean isReopening, boolean isFailKey) throws Exception {
        final MappingTracker tracker = new MappingTracker();
        assertMemoryLeak(tracker, () -> {
            execute(CREATE + "BYPASS WAL");
            execute("INSERT INTO x VALUES ('a', 1)");
            try (TableReader reader = newOffPoolReader(configuration, "x")) {
                Assert.assertEquals(1, reader.openPartition(0));
                final IndexReader index = reader.getIndexReader(0, 0, DIR_BACKWARD);
                tracker.watch(index);
                execute("INSERT INTO x VALUES ('a', 2)");
                Assert.assertTrue(reader.reload());
                tracker.assertReleases(0, 0);
                tracker.isFailKeyRelease = isFailKey;
                tracker.isFailValueRelease = true;
                try {
                    if (isReopening) {
                        reader.getIndexReader(0, 0, DIR_BACKWARD);
                    } else {
                        reader.goPassive();
                    }
                    Assert.fail("expected release failure");
                } catch (IllegalStateException e) {
                    Assert.assertEquals(isFailKey ? "key release" : "value release", e.getMessage());
                    Assert.assertEquals(isFailKey ? 1 : 0, e.getSuppressed().length);
                    if (isFailKey) {
                        Assert.assertEquals("value release", e.getSuppressed()[0].getMessage());
                    }
                }
                Assert.assertFalse(index.isOpen());
                if (isFailKey) {
                    tracker.assertReleases(isReopening ? 1 : 0, 0);
                } else {
                    Assert.assertEquals(2, tracker.keyDrops);
                    Assert.assertEquals(1, tracker.valueDrops);
                    Assert.assertEquals(1, tracker.lastDrops);
                }
                reader.goPassive();
                tracker.assertReleases(isReopening ? 2 : 1, 2);
                reader.goActive();
                Assert.assertSame(index, reader.getIndexReader(0, 0, DIR_BACKWARD));
                assertRows(index, 1, 2, 1, 0);
            }
        });
    }

    private void checkGrowthAfterRelease(boolean isFailGrowth) throws Exception {
        final GrowthTracker tracker = new GrowthTracker();
        // Keep the symbol capacity fixed. A dictionary rebuild changes the column version
        // and invalidates the old files before the next lookup.
        assertMemoryLeak(tracker, () -> {
            execute("""
                    CREATE TABLE x (sym SYMBOL CAPACITY 4096 INDEX TYPE BITMAP CAPACITY 32, ts TIMESTAMP)
                    TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL
                    """);
            execute("INSERT INTO x VALUES ('a', 1)");
            try (TableReader reader = getReader("x")) {
                Assert.assertEquals(1, reader.openPartition(0));
                final IndexReader index = reader.getIndexReader(0, 0, DIR_FORWARD);
                tracker.key = index.getKeyBaseAddress();
                tracker.value = index.getValueBaseAddress();
                execute("INSERT INTO x SELECT 's' || x, (x + 1)::TIMESTAMP FROM long_sequence(512)");
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(513, reader.openPartition(0));
                tracker.failures = isFailGrowth ? 1 : 0;
                tracker.isTracking = true;
                try {
                    Assert.assertSame(index, reader.getIndexReader(0, 0, DIR_FORWARD));
                    Assert.assertFalse("expected value growth to fail", isFailGrowth);
                } catch (CairoException e) {
                    Assert.assertTrue(isFailGrowth);
                    Assert.assertEquals(12, e.getErrno());
                    Assert.assertEquals(
                            "could not remap file [previousSize=272, newSize=139536, offset=0, fd=" + tracker.failedFd + "]",
                            e.getFlyweightMessage().toString()
                    );
                    Assert.assertFalse(index.isOpen());
                } finally {
                    tracker.isTracking = false;
                }
                Assert.assertEquals(1, tracker.keyResizes);
                Assert.assertEquals(1, tracker.valueResizes);
                Assert.assertEquals(0, tracker.sharedResizes);
                Assert.assertSame(index, reader.getIndexReader(0, 0, DIR_FORWARD));
                // 64-byte header plus 514 entries including key zero. Each present
                // key owns one block with 32 row ids and two 8-byte links.
                Assert.assertEquals(64 + 514 * 32, index.getKeyMemorySize());
                Assert.assertEquals(513 * (32 * 8 + 16), index.getValueMemorySize());
                assertRows(index, 0, 513);
                assertRows(index, 1, 513, 0);
                assertRows(index, 513, 513, 512);
            }
        });
    }

    private void checkGrowthWithUnusedDirection(int errno, int failures, int attempts, boolean isFailureExpected) throws Exception {
        // Keep the one-row fault injection deterministic on all platforms.
        // The large batch below crosses even a reserved Linux mapping.
        final boolean isGrowthEnabled = Files.isMmapGrowthEnabled;
        try {
            Files.isMmapGrowthEnabled = false;
            checkGrowthWithUnusedDirection(errno, failures, attempts, isFailureExpected, 32_768);
        } finally {
            Files.isMmapGrowthEnabled = isGrowthEnabled;
        }
    }

    private void checkGrowthWithUnusedDirection(int errno, int failures, int attempts, boolean isFailureExpected, int last) throws Exception {
        final GrowthTracker tracker = new GrowthTracker();
        final int valueSize = (last / 32 + 1) * (32 * 8 + 16);
        assertMemoryLeak(tracker, () -> {
            execute(CREATE + "BYPASS WAL");
            execute("INSERT INTO x SELECT 'a', x::TIMESTAMP FROM long_sequence(32_768)");
            try (TableReader reader = getReader("x")) {
                Assert.assertEquals(32_768, reader.openPartition(0));
                final IndexReader index = reader.getIndexReader(0, 0, DIR_BACKWARD);
                final IndexReader unused = reader.getIndexReader(0, 0, DIR_FORWARD);
                tracker.value = index.getValueBaseAddress();
                Assert.assertEquals(tracker.value, unused.getValueBaseAddress());
                execute(last == 32_768
                        ? "INSERT INTO x VALUES ('a', 32_769)"
                        : "INSERT INTO x SELECT 'a', (x + 32_768)::TIMESTAMP FROM long_sequence(" + (last - 32_768 + 1) + ")");
                Assert.assertTrue(reader.reload());
                tracker.failures = failures;
                tracker.error = errno;
                tracker.isTracking = true;
                try {
                    Assert.assertSame(index, reader.getIndexReader(0, 0, DIR_BACKWARD));
                    Assert.assertFalse("expected growth to fail", isFailureExpected);
                } catch (CairoException e) {
                    Assert.assertTrue(isFailureExpected);
                    Assert.assertEquals(errno, e.getErrno());
                    Assert.assertEquals(
                            "could not remap file [previousSize=" + Files.PAGE_SIZE + ", newSize=" + valueSize + ", offset=0, fd=" + tracker.failedFd + "]",
                            e.getFlyweightMessage().toString()
                    );
                    Assert.assertFalse(index.isOpen());
                } finally {
                    tracker.isTracking = false;
                }
                Assert.assertEquals(attempts, tracker.valueResizes);
                Assert.assertEquals(attempts > 0 ? 1 : 0, tracker.sharedResizes);
                Assert.assertEquals(Files.PAGE_SIZE, tracker.largestMap);
                Assert.assertSame(index, reader.getIndexReader(0, 0, DIR_BACKWARD));
                Assert.assertEquals(valueSize, index.getValueMemorySize());
                assertRange(index, 1, last, last, 0);
                Assert.assertSame(unused, reader.getIndexReader(0, 0, DIR_FORWARD));
                assertRange(unused, 1, last, last, 0);
            }
        });
    }

    private void checkO3(boolean isWal) throws Exception {
        final MappingTracker tracker = new MappingTracker();
        assertMemoryLeak(tracker, () -> {
            execute(CREATE + (isWal ? "WAL" : "BYPASS WAL"));
            execute("""
                    INSERT INTO x VALUES
                        ('a', 100), (NULL, 10_000),
                        ('a', 3_600_000_001), (NULL, 3_600_000_002), ('b', 3_600_000_003), ('a', 3_600_000_004),
                        (NULL, 7_200_000_001), ('b', 7_200_000_002), ('a', 7_200_000_003)
                    """);
            if (isWal) {
                drainWalQueue();
            }
            engine.releaseAllWriters();
            try (TableReader reader = getReader("x")) {
                Assert.assertEquals(4, reader.openPartition(1));
                Assert.assertEquals(3, reader.openPartition(2));
                final IndexReader earlier = reader.getIndexReader(1, 0, DIR_FORWARD);
                final IndexReader later = reader.getIndexReader(2, 0, DIR_FORWARD);
                assertRows(earlier, 1, 4, 0, 3);
                assertRows(later, 0, 3, 0);
                tracker.watch(later);
                final long first = earlier.getValueBaseAddress();
                for (int i = 1; i <= 2; i++) {
                    execute("INSERT INTO x VALUES ('b', " + (499 + i) + ")");
                    if (isWal) {
                        drainWalQueue();
                    }
                    engine.releaseAllWriters();
                    Assert.assertTrue(reader.reload());
                    Assert.assertFalse(earlier.isOpen());
                    Assert.assertFalse(later.isOpen());
                    tracker.assertReleases(i - 1, 0);
                    Assert.assertSame(earlier, reader.getIndexReader(1, 0, DIR_FORWARD));
                    Assert.assertSame(later, reader.getIndexReader(2, 0, DIR_FORWARD));
                    Assert.assertEquals(first, earlier.getValueBaseAddress());
                    tracker.assertReused(later, i);
                    assertRows(earlier, 0, 4, 1);
                    assertRows(later, 0, 3, 0);
                    assertRows(later, 1, 3, 2);
                    assertRows(later, 2, 3, 1);
                    reader.goPassive();
                    tracker.assertReleases(i, 0);
                    reader.goActive();
                }
            }
            assertQuery("SELECT ts::LONG AS t FROM x WHERE sym = 'b' AND ts < '1970-01-01T01:00:00.000000Z' ORDER BY ts")
                    .returns("t\n500\n501\n");
        });
    }

    // A single reader should not have to fit two full versions of either file in its address space.
    private static final class GrowthTracker extends TestFilesFacadeImpl {
        private int error = 12;
        private long failedFd;
        private int failures;
        private boolean isTracking;
        private long key;
        private int keyResizes;
        private long largestMap;
        private int sharedResizes;
        private long value;
        private int valueResizes;

        @Override
        public int errno() {
            return isTracking && failedFd > 0 ? error : super.errno();
        }

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            if (isTracking && memoryTag == MemoryTag.MMAP_INDEX_READER) {
                largestMap = Math.max(largestMap, len);
            }
            return super.mmap(fd, len, offset, flags, memoryTag);
        }

        @Override
        public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
            if (isTracking && memoryTag == MemoryTag.MMAP_INDEX_READER && (addr == key || addr == value)) {
                if (!Files.getMmapCache().isSingleUse(addr)) {
                    sharedResizes++;
                }
                if (addr == key) {
                    keyResizes++;
                } else {
                    valueResizes++;
                    if (valueResizes <= failures) {
                        failedFd = fd;
                        return FilesFacade.MAP_FAILED;
                    }
                }
            }
            return super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
        }
    }

    // Count releases of the actual old mappings. Equal addresses alone can result from OS reuse.
    private static final class MappingTracker extends TestFilesFacadeImpl {
        private String failedPath;
        private boolean isFailKeyRelease;
        private boolean isFailValueOpen;
        private boolean isFailValueRelease;
        private long key;
        private int keyDrops;
        private int lastDrops;
        private long value;
        private int valueDrops;

        @Override
        public int errno() {
            return failedPath != null ? 5 : super.errno();
        }

        @Override
        public void munmap(long address, long size, int memoryTag) {
            if (memoryTag == MemoryTag.MMAP_INDEX_READER && (address == key || address == value)) {
                if (address == key) {
                    if (isFailKeyRelease) {
                        isFailKeyRelease = false;
                        throw new IllegalStateException("key release");
                    }
                    keyDrops++;
                } else {
                    if (isFailValueRelease) {
                        isFailValueRelease = false;
                        throw new IllegalStateException("value release");
                    }
                    valueDrops++;
                }
                if (Files.getMmapCache().isSingleUse(address)) {
                    lastDrops++;
                }
            }
            super.munmap(address, size, memoryTag);
        }

        @Override
        public long openRO(LPSZ path) {
            if (isFailValueOpen && Utf8s.endsWithAscii(path, "sym.v")) {
                failedPath = Utf8s.stringFromUtf8Bytes(path);
                isFailValueOpen = false;
                return -1;
            }
            return super.openRO(path);
        }

        private void assertReleases(int n, int last) {
            Assert.assertEquals("key releases", n, keyDrops);
            Assert.assertEquals("value releases", n, valueDrops);
            Assert.assertEquals("last references", last, lastDrops);
        }

        private void assertReused(IndexReader reader, int releases) {
            Assert.assertEquals(key, reader.getKeyBaseAddress());
            Assert.assertEquals(value, reader.getValueBaseAddress());
            assertReleases(releases, 0);
            Assert.assertTrue(Files.getMmapCache().isSingleUse(key));
            Assert.assertTrue(Files.getMmapCache().isSingleUse(value));
        }

        private void watch(IndexReader reader) {
            key = reader.getKeyBaseAddress();
            value = reader.getValueBaseAddress();
            Assert.assertTrue(reader.getKeyMemorySize() > 0);
            Assert.assertNotEquals(0, key);
            Assert.assertNotEquals(0, value);
            keyDrops = valueDrops = lastDrops = 0;
        }
    }
}
