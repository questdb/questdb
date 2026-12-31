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

package io.questdb.test.cairo.wal;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalEventReader;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static io.questdb.cairo.wal.WalUtils.*;

/**
 * {@link WalEventReader#of(Path, int, int, long)}, which keeps a segment's event files mapped for the walk's next
 * transactions of the segment. Each test writes {@link #TXN_COUNT} data commits of one row each into the segment wal1/0
 * of a WAL table, commit i holding row i, and reads them back. The facade counts the opens of the segments' event files.
 */
public class WalEventReaderSegmentWalkTest extends AbstractCairoTest {
    private static final int TXN_COUNT = 5;
    // the mapping size of the event index that the facade fails, see testWalPastFailedIndexMappingReopensAbove()
    private final AtomicLong failedIndexMapSize = new AtomicLong(-1);
    private final AtomicInteger eventOpens = new AtomicInteger();
    private final FilesFacade ff = new TestFilesFacadeImpl() {
        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            // Off Linux, Files.POSIX_MADV_RANDOM is -1, so the reader maps the event index through the mapping cache.
            // A map past the file's end succeeds there on macOS, and the reader's read past the end crashes on SIGBUS.
            if (isFailedIndexMap(len, memoryTag)) {
                return FilesFacade.MAP_FAILED;
            }
            return super.mmap(fd, len, offset, flags, memoryTag);
        }

        @Override
        public long mmapNoCache(long fd, long len, long offset, int flags, int memoryTag) {
            // On Linux, the reader maps the event index with an madvise option, which bypasses the mapping cache.
            if (isFailedIndexMap(len, memoryTag)) {
                return FilesFacade.MAP_FAILED;
            }
            return super.mmapNoCache(fd, len, offset, flags, memoryTag);
        }

        private boolean isFailedIndexMap(long len, int memoryTag) {
            return len == failedIndexMapSize.get() && memoryTag == MemoryTag.MMAP_TABLE_WAL_READER;
        }

        @Override
        public long openRO(LPSZ name) {
            if (Utf8s.endsWithAscii(name, Files.SEPARATOR + EVENT_FILE_NAME)) {
                eventOpens.incrementAndGet();
            }
            return super.openRO(name);
        }
    };

    @Test
    public void testWalAcrossSegmentsOpensEachSegmentOnEntry() throws Exception {
        // Two segments of two WALs: a walk that alternates between them opens a segment each time it enters it.
        assertMemoryLeak(ff, () -> {
            final TableToken tableToken = createTableWithCommits();
            try (WalWriter first = engine.getWalWriter(tableToken); WalWriter second = engine.getWalWriter(tableToken)) {
                Assert.assertEquals(1, first.getWalId());
                Assert.assertEquals(2, second.getWalId());
                final TableWriter.Row row = second.newRow(0);
                row.putInt(0, 0);
                row.append();
                second.commit();
            }
            try (WalEventReader reader = new WalEventReader(configuration); Path path = new Path()) {
                eventOpens.set(0);
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 3, 3);
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 2, 2);
                Assert.assertEquals(1, eventOpens.get());
                assertDataTxn(reader, segmentPath(path, tableToken, 2, 0), 2, 0, 0);
                Assert.assertEquals(2, eventOpens.get());
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 1, 1);
                Assert.assertEquals(3, eventOpens.get());
                // the same WAL, another segment id, which does not exist
                try {
                    reader.of(segmentPath(path, tableToken, 1, 9), 1, 9, 0);
                    Assert.fail("the segment does not exist");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not open");
                }
                Assert.assertEquals(4, eventOpens.get());
                // the failure closed the reader, so the next call opens the segment again
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 0, 0);
                Assert.assertEquals(5, eventOpens.get());
            }
        });
    }

    @Test
    public void testWalAfterCloseOpensAgain() throws Exception {
        // Closing the reader forgets the segment, and so does of(Path, long), which keeps nothing mapped.
        assertMemoryLeak(ff, () -> {
            final TableToken tableToken = createTableWithCommits();
            try (WalEventReader reader = new WalEventReader(configuration); Path path = new Path()) {
                eventOpens.set(0);
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 4, 4);
                reader.close();
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 3, 3);
                Assert.assertEquals(2, eventOpens.get());
                final WalEventCursor cursor = reader.of(segmentPath(path, tableToken, 1, 0), 2);
                Assert.assertEquals(2, cursor.getTxn());
                Assert.assertEquals(3, eventOpens.get());
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 1, 1);
                Assert.assertEquals(4, eventOpens.get());
            }
        });
    }

    @Test
    public void testWalDownAndUpOpensSegmentOnce() throws Exception {
        // The first call maps the whole segment: a walk from the newest transaction down, and one from the oldest up,
        // read every record of the segment with one open of its event files.
        assertMemoryLeak(ff, () -> {
            final TableToken tableToken = createTableWithCommits();
            try (WalEventReader reader = new WalEventReader(configuration); Path path = new Path()) {
                eventOpens.set(0);
                for (int txn = TXN_COUNT - 1; txn > -1; txn--) {
                    assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, txn, txn);
                }
                Assert.assertEquals(1, eventOpens.get());
                reader.close();
                for (int txn = 0; txn < TXN_COUNT; txn++) {
                    assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, txn, txn);
                }
                Assert.assertEquals(2, eventOpens.get());
            }
        });
    }

    @Test
    public void testWalPastCorruptIndexEntryReopens() throws Exception {
        // The index entries of two transactions that the mapping covers point outside the event file, before its first
        // record and past its end: each call fails, as of() does on such an entry, and closes the reader, and the next
        // call opens the segment again.
        assertMemoryLeak(ff, () -> {
            final TableToken tableToken = createTableWithCommits();
            try (Path path = new Path()) {
                segmentPath(path, tableToken, 1, 0);
                putIndexEntry(path, 3, 1_000_000);
                putIndexEntry(path, 2, 0);
            }
            try (WalEventReader reader = new WalEventReader(configuration); Path path = new Path()) {
                eventOpens.set(0);
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 4, 4);
                assertCorruptTxn(reader, segmentPath(path, tableToken, 1, 0), 3, "does not have txn with id 3, offset=1000000");
                Assert.assertEquals(1, eventOpens.get());
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 4, 4);
                Assert.assertEquals(2, eventOpens.get());
                assertCorruptTxn(reader, segmentPath(path, tableToken, 1, 0), 2, "does not have txn with id 2, offset=0");
                Assert.assertEquals(2, eventOpens.get());
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 1, 1);
                Assert.assertEquals(3, eventOpens.get());
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 0, 0);
                Assert.assertEquals(3, eventOpens.get());
            }
        });
    }

    @Test
    public void testWalPastFailedIndexMappingReopensAbove() throws Exception {
        // The event file's header names a last transaction far past the index, and the mapping of the index up to it
        // fails, as on Windows. The reader maps the index up to the transaction it reads, so a later call for a lower
        // transaction reads the mapping, and one for a higher transaction opens the segment again.
        assertMemoryLeak(ff, () -> {
            final TableToken tableToken = createTableWithCommits();
            final int maxTxn = 200_000;
            try (Path path = new Path()) {
                putMaxTxn(segmentPath(path, tableToken, 1, 0), maxTxn);
            }
            failedIndexMapSize.set((maxTxn + 2L) * Long.BYTES);
            try (WalEventReader reader = new WalEventReader(configuration); Path path = new Path()) {
                eventOpens.set(0);
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 2, 2);
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 1, 1);
                Assert.assertEquals(1, eventOpens.get());
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 3, 3);
                Assert.assertEquals(2, eventOpens.get());
            } finally {
                failedIndexMapSize.set(-1);
            }
        });
    }

    @Test
    public void testWalPastUnflushedIndexTailReopensAbove() throws Exception {
        // The event file's header names a last transaction past the index entries that reached the disk, whose space
        // reads as zeros. The reader maps the event file up to the record of the transaction it reads, so a later call
        // for a lower transaction reads the mapping, and one for a higher transaction opens the segment again.
        assertMemoryLeak(ff, () -> {
            final TableToken tableToken = createTableWithCommits();
            final int maxTxn = 200_000;
            try (Path path = new Path()) {
                segmentPath(path, tableToken, 1, 0);
                putMaxTxn(path, maxTxn);
                // the zeros of unflushed pages up to the entry past the last transaction
                putIndexEntry(path, maxTxn + 1, 0);
            }
            try (WalEventReader reader = new WalEventReader(configuration); Path path = new Path()) {
                eventOpens.set(0);
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 2, 2);
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 0, 0);
                Assert.assertEquals(1, eventOpens.get());
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 4, 4);
                Assert.assertEquals(2, eventOpens.get());
                assertDataTxn(reader, segmentPath(path, tableToken, 1, 0), 1, 3, 3);
                Assert.assertEquals(2, eventOpens.get());
            }
        });
    }

    private static void assertCorruptTxn(WalEventReader reader, Path segmentPath, int segmentTxn, String message) {
        try {
            reader.of(segmentPath, 1, 0, segmentTxn);
            Assert.fail("the index entry of the txn is corrupt");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    // Reads the transaction of the segment and asserts that it is the data commit that holds the row.
    private static void assertDataTxn(WalEventReader reader, Path segmentPath, int walId, int segmentTxn, long rowId) {
        final WalEventCursor cursor = reader.of(segmentPath, walId, 0, segmentTxn);
        Assert.assertEquals(segmentTxn, cursor.getTxn());
        Assert.assertEquals(WalTxnType.DATA, cursor.getType());
        Assert.assertEquals(rowId, cursor.getDataInfo().getStartRowID());
        Assert.assertEquals(rowId + 1, cursor.getDataInfo().getEndRowID());
    }

    // A WAL table and TXN_COUNT data commits of one row each in its segment wal1/0.
    private static TableToken createTableWithCommits() {
        final TableToken tableToken = createTable(
                new TableModel(configuration, "t", PartitionBy.HOUR)
                        .col("a", ColumnType.INT)
                        .timestamp("ts")
                        .wal()
        );
        try (WalWriter writer = engine.getWalWriter(tableToken)) {
            Assert.assertEquals(1, writer.getWalId());
            for (int i = 0; i < TXN_COUNT; i++) {
                final TableWriter.Row row = writer.newRow(i);
                row.putInt(0, i);
                row.append();
                writer.commit();
            }
        }
        return tableToken;
    }

    private static void putIndexEntry(Path segmentPath, long txn, long value) {
        final int len = segmentPath.size();
        try (MemoryMARW mem = Vm.getCMARWInstance()) {
            mem.of(
                    configuration.getFilesFacade(),
                    segmentPath.concat(EVENT_INDEX_FILE_NAME).$(),
                    configuration.getWalEventAppendPageSize(),
                    -1,
                    MemoryTag.MMAP_TABLE_WAL_WRITER,
                    CairoConfiguration.O_NONE,
                    Files.POSIX_MADV_RANDOM
            );
            mem.putLong(txn * Long.BYTES, value);
            // keep the file's length
            mem.close(false);
        } finally {
            segmentPath.trimTo(len);
        }
    }

    private static void putMaxTxn(Path segmentPath, int maxTxn) {
        final int len = segmentPath.size();
        try (MemoryMARW mem = Vm.getCMARWInstance()) {
            mem.of(
                    configuration.getFilesFacade(),
                    segmentPath.concat(EVENT_FILE_NAME).$(),
                    configuration.getWalEventAppendPageSize(),
                    -1,
                    MemoryTag.MMAP_TABLE_WAL_WRITER,
                    CairoConfiguration.O_NONE,
                    Files.POSIX_MADV_RANDOM
            );
            mem.putInt(WALE_MAX_TXN_OFFSET_32, maxTxn);
            mem.close(false);
        } finally {
            segmentPath.trimTo(len);
        }
    }

    private static Path segmentPath(Path path, TableToken tableToken, int walId, int segmentId) {
        return path.of(configuration.getDbRoot()).concat(tableToken).concat(WAL_NAME_BASE).put(walId).slash().put(segmentId);
    }
}
