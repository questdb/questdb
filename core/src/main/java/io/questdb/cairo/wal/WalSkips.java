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

package io.questdb.cairo.wal;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.file.AppendableBlock;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.file.ReadableBlock;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.str.Path;

/**
 * What a table writer knows about the transactions {@code ALTER TABLE ... RESUME WAL FROM TXN} skipped: the SKIP
 * records ({@link WalUtils#SKIP_WAL_ID}) that the sequencer log holds past the applied transaction, and the
 * transactions this node skipped so far. Only the thread that holds the writer uses it.
 * <p>
 * A SKIP record at seqTxn N names transactions before N. WAL apply therefore looks for the records ahead of the
 * transactions it applies. {@link #scan} reads each log record once for the writer's lifetime, and costs a compare
 * while the log has nothing new.
 * <p>
 * A node may reach a SKIP record after it applied a transaction the record skips, for example a replica that applied
 * it before the operator skipped it on the primary. Its data then differs from the other nodes' for good, so the
 * node has to know what it skipped, also after a restart and in a backup of its data. The {@link #FILE_NAME} file in
 * the table directory keeps that, only for as long as a SKIP record is ahead that the node has to check. The file
 * describes this node's data: it is never in the sequencer directory, and does not travel with the WAL.
 */
public class WalSkips {
    public static final String FILE_NAME = "_wal_skipped";
    private static final int BLOCK_TYPE_RANGES = 1;
    private static final int RANGE_FROM_OFFSET = 0;
    private static final int RANGE_LONGS = 3;
    private static final int RANGE_RECORD_TXN_OFFSET = 2;
    private static final int RANGE_TO_OFFSET = 1;
    private final CairoConfiguration configuration;
    // Ranges the log's SKIP records past the applied transaction name: from, to, the record's seqTxn.
    private final LongList recorded = new LongList();
    // Ranges this node skipped: from, to, the seqTxn of the last SKIP record that names a part of the range, or 0
    // when none does, as after RESUME WAL FROM TXN on a replica.
    private final LongList skipped = new LongList();
    private boolean isFilePresent;
    private boolean isLoaded;
    private long scannedTxn = -1;

    public WalSkips(CairoConfiguration configuration) {
        this.configuration = configuration;
    }

    /**
     * Copies the file of a table to a checkpoint. A no-op when the table has none.
     */
    public static void copyFile(CairoConfiguration configuration, Path srcDir, int srcDirLen, Path dstDir, int dstDirLen) {
        final FilesFacade ff = configuration.getFilesFacade();
        try {
            if (!ff.exists(srcDir.trimTo(srcDirLen).concat(FILE_NAME).$())) {
                return;
            }
            final LongList ranges = new LongList();
            // Through the reader and not as bytes: WAL apply can write the file meanwhile, or remove it.
            try {
                read(configuration, srcDir, ranges);
            } catch (CairoException e) {
                if (ff.exists(srcDir.$())) {
                    throw e;
                }
                return;
            }
            if (ranges.size() > 0) {
                write(ff, dstDir.trimTo(dstDirLen).concat(FILE_NAME), ranges, CommitMode.NOSYNC);
            }
        } finally {
            srcDir.trimTo(srcDirLen);
            dstDir.trimTo(dstDirLen);
        }
    }

    /**
     * Returns the first transaction that the SKIP record under the cursor skips.
     */
    public static long getSkipFrom(TransactionLogCursor cursor) {
        return cursor.getTxn() - cursor.getSegmentId();
    }

    /**
     * Returns the last transaction that the SKIP record under the cursor skips.
     */
    public static long getSkipTo(TransactionLogCursor cursor) {
        return cursor.getTxn() - cursor.getSegmentTxn();
    }

    /**
     * Returns the end of the contiguous run of recorded skips that starts at {@code seqTxn}, or {@code seqTxn - 1}
     * when no SKIP record names {@code seqTxn}.
     */
    public long getSkipEnd(long seqTxn) {
        long end = seqTxn - 1;
        for (int i = 0, n = recorded.size(); i < n; ) {
            if (recorded.getQuick(i + RANGE_FROM_OFFSET) <= end + 1 && recorded.getQuick(i + RANGE_TO_OFFSET) > end) {
                end = recorded.getQuick(i + RANGE_TO_OFFSET);
                i = 0;
            } else {
                i += RANGE_LONGS;
            }
        }
        return end;
    }

    /**
     * Returns the last transaction before {@code skipEnd} that a skip from {@code seqTxn} on may reach without
     * passing over a SKIP record past {@code seqTxn}, or {@code skipEnd}. A later RESUME WAL FROM TXN can skip a range
     * that has the record of an earlier one in it. The node still has to check that record: the later one does not
     * name the transactions of the earlier one.
     */
    public long getSkipStop(long seqTxn, long skipEnd) {
        long stop = skipEnd;
        for (int i = 0, n = recorded.size(); i < n; i += RANGE_LONGS) {
            final long recordTxn = recorded.getQuick(i + RANGE_RECORD_TXN_OFFSET);
            if (recordTxn > seqTxn && recordTxn <= stop) {
                stop = recordTxn - 1;
            }
        }
        return stop;
    }

    /**
     * Returns the last log record that {@link #scan} has read, -1 before the first call.
     */
    public long getScannedTxn() {
        return scannedTxn;
    }

    /**
     * Returns whether this node skipped every transaction in {@code [from, to]}.
     */
    public boolean hasSkipped(long from, long to) {
        long next = from;
        for (int i = 0, n = skipped.size(); i < n && next <= to; ) {
            if (skipped.getQuick(i + RANGE_FROM_OFFSET) <= next && skipped.getQuick(i + RANGE_TO_OFFSET) >= next) {
                next = skipped.getQuick(i + RANGE_TO_OFFSET) + 1;
                i = 0;
            } else {
                i += RANGE_LONGS;
            }
        }
        return next > to;
    }

    /**
     * Returns whether a SKIP record names {@code seqTxn}.
     */
    public boolean isSkipRecorded(long seqTxn) {
        return isSkipRecorded(seqTxn, Long.MAX_VALUE);
    }

    /**
     * Returns whether a SKIP record at or below {@code maxRecordTxn} names {@code seqTxn}.
     */
    public boolean isSkipRecorded(long seqTxn, long maxRecordTxn) {
        for (int i = 0, n = recorded.size(); i < n; i += RANGE_LONGS) {
            if (recorded.getQuick(i + RANGE_FROM_OFFSET) <= seqTxn
                    && recorded.getQuick(i + RANGE_TO_OFFSET) >= seqTxn
                    && recorded.getQuick(i + RANGE_RECORD_TXN_OFFSET) <= maxRecordTxn) {
                return true;
            }
        }
        return false;
    }

    /**
     * Drops what no SKIP record ahead has to check any more: the ranges whose record is at or below
     * {@code settledSeqTxn}, a transaction the table cannot fall back behind.
     */
    public void release(Path tableDir, int tableDirLen, long settledSeqTxn, int commitMode) {
        if (skipped.size() == 0) {
            return;
        }
        int kept = 0;
        for (int i = 0, n = skipped.size(); i < n; i += RANGE_LONGS) {
            final long recordTxn = skipped.getQuick(i + RANGE_RECORD_TXN_OFFSET);
            if (recordTxn == 0 || recordTxn > settledSeqTxn) {
                copyRange(skipped, i, kept);
                kept += RANGE_LONGS;
            }
        }
        if (kept < skipped.size()) {
            skipped.setPos(kept);
            store(tableDir, tableDirLen, commitMode);
        }
    }

    /**
     * Reads the log records that no earlier call has read, from {@code appliedSeqTxn} on, up to the last one the
     * cursor sees now. Moves the cursor when there are any.
     *
     * @return true when it found a SKIP record that names a transaction past {@code appliedSeqTxn}
     */
    public boolean scan(TransactionLogCursor cursor, long appliedSeqTxn) {
        final long maxTxn = cursor.getMaxTxn();
        if (maxTxn <= scannedTxn) {
            return false;
        }
        dropApplied(appliedSeqTxn);
        boolean hasNewSkip = false;
        long txn = Math.max(scannedTxn, appliedSeqTxn);
        cursor.setPosition(txn);
        while (txn < maxTxn && cursor.hasNext()) {
            txn++;
            if (cursor.getWalId() == WalUtils.SKIP_WAL_ID) {
                final long from = getSkipFrom(cursor);
                final long to = getSkipTo(cursor);
                if (from < 1 || to < from || to >= txn) {
                    throw CairoException.critical(0)
                            .put("broken SKIP record in sequencer log [seqTxn=").put(txn)
                            .put(", from=").put(from)
                            .put(", to=").put(to)
                            .put(']');
                }
                // The record is the one to check for what this node skipped already, see release().
                for (int i = 0, n = skipped.size(); i < n; i += RANGE_LONGS) {
                    if (skipped.getQuick(i + RANGE_FROM_OFFSET) <= to
                            && skipped.getQuick(i + RANGE_TO_OFFSET) >= from
                            && skipped.getQuick(i + RANGE_RECORD_TXN_OFFSET) < txn) {
                        skipped.setQuick(i + RANGE_RECORD_TXN_OFFSET, txn);
                    }
                }
                addRange(recorded, from, to, txn);
                hasNewSkip |= to > appliedSeqTxn;
            }
        }
        scannedTxn = Math.max(scannedTxn, txn);
        return hasNewSkip;
    }

    /**
     * Loads the file once per writer. {@code committedSeqTxn} is the table's transaction on disk: a crash can leave
     * the file ahead of it, and those transactions are not skipped yet.
     *
     * @return true when this call loaded it
     */
    public boolean load(Path tableDir, int tableDirLen, long committedSeqTxn, int commitMode) {
        if (isLoaded) {
            return false;
        }
        final FilesFacade ff = configuration.getFilesFacade();
        try {
            isFilePresent = ff.exists(tableDir.trimTo(tableDirLen).concat(FILE_NAME).$());
            if (isFilePresent) {
                skipped.clear();
                read(configuration, tableDir, skipped);
            }
        } finally {
            tableDir.trimTo(tableDirLen);
        }
        int kept = 0;
        boolean isChanged = false;
        for (int i = 0, n = skipped.size(); i < n; i += RANGE_LONGS) {
            if (skipped.getQuick(i + RANGE_FROM_OFFSET) > committedSeqTxn) {
                isChanged = true;
                continue;
            }
            copyRange(skipped, i, kept);
            if (skipped.getQuick(kept + RANGE_TO_OFFSET) > committedSeqTxn) {
                skipped.setQuick(kept + RANGE_TO_OFFSET, committedSeqTxn);
                isChanged = true;
            }
            kept += RANGE_LONGS;
        }
        skipped.setPos(kept);
        if (isChanged) {
            // Before the table applies one of them, after which the file would tell a lie.
            store(tableDir, tableDirLen, commitMode);
        }
        isLoaded = true;
        return true;
    }

    /**
     * Records in the file that this node skips {@code [from, to]}. Called before the skip commits: the file must
     * not miss a skip that the table's transaction shows.
     */
    public void recordSkipped(Path tableDir, int tableDirLen, long from, long to, int commitMode) {
        long recordTxn = 0;
        for (int i = 0, n = recorded.size(); i < n; i += RANGE_LONGS) {
            if (recorded.getQuick(i + RANGE_FROM_OFFSET) <= to && recorded.getQuick(i + RANGE_TO_OFFSET) >= from) {
                recordTxn = Math.max(recordTxn, recorded.getQuick(i + RANGE_RECORD_TXN_OFFSET));
            }
        }
        final int size = skipped.size();
        addRange(skipped, from, to, recordTxn);
        try {
            store(tableDir, tableDirLen, commitMode);
        } catch (Throwable th) {
            skipped.setPos(size);
            throw th;
        }
    }

    /**
     * Makes the next {@link #scan} read the log from the applied transaction again. For a writer whose applied
     * transaction moved back.
     */
    public void rescan() {
        recorded.clear();
        scannedTxn = -1;
    }

    private static void addRange(LongList ranges, long from, long to, long recordTxn) {
        ranges.add(from);
        ranges.add(to);
        ranges.add(recordTxn);
    }

    private static void copyRange(LongList ranges, int src, int dst) {
        ranges.setQuick(dst + RANGE_FROM_OFFSET, ranges.getQuick(src + RANGE_FROM_OFFSET));
        ranges.setQuick(dst + RANGE_TO_OFFSET, ranges.getQuick(src + RANGE_TO_OFFSET));
        ranges.setQuick(dst + RANGE_RECORD_TXN_OFFSET, ranges.getQuick(src + RANGE_RECORD_TXN_OFFSET));
    }

    private static void read(CairoConfiguration configuration, Path filePath, LongList ranges) {
        try (BlockFileReader reader = new BlockFileReader(configuration)) {
            // A file without a committed block is one a crash left before its first commit: no skip followed it.
            if (reader.ofCommitted(filePath.$())) {
                final BlockFileReader.BlockCursor cursor = reader.getCursor();
                while (cursor.hasNext()) {
                    final ReadableBlock block = cursor.next();
                    if (block.type() == BLOCK_TYPE_RANGES) {
                        for (long offset = 0, n = block.length(); offset < n; offset += RANGE_LONGS * Long.BYTES) {
                            addRange(
                                    ranges,
                                    block.getLong(offset),
                                    block.getLong(offset + Long.BYTES),
                                    block.getLong(offset + 2 * Long.BYTES)
                            );
                        }
                    }
                }
            }
        }
    }

    private static void write(FilesFacade ff, Path filePath, LongList ranges, int commitMode) {
        try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
            writer.of(filePath.$());
            final AppendableBlock block = writer.append();
            for (int i = 0, n = ranges.size(); i < n; i++) {
                block.putLong(ranges.getQuick(i));
            }
            block.commit(BLOCK_TYPE_RANGES);
            writer.commit();
        }
    }

    private void dropApplied(long appliedSeqTxn) {
        int kept = 0;
        for (int i = 0, n = recorded.size(); i < n; i += RANGE_LONGS) {
            if (recorded.getQuick(i + RANGE_RECORD_TXN_OFFSET) > appliedSeqTxn) {
                copyRange(recorded, i, kept);
                kept += RANGE_LONGS;
            }
        }
        recorded.setPos(kept);
    }

    private void store(Path tableDir, int tableDirLen, int commitMode) {
        final FilesFacade ff = configuration.getFilesFacade();
        try {
            tableDir.trimTo(tableDirLen).concat(FILE_NAME);
            if (skipped.size() == 0) {
                // A file that stays names ranges with no record ahead, which the next load releases.
                isFilePresent = isFilePresent && !ff.removeQuiet(tableDir.$());
                return;
            }
            write(ff, tableDir, skipped, commitMode);
            if (!isFilePresent && (commitMode == CommitMode.SYNC || commitMode == CommitMode.ADAPTIVE)) {
                TableUtils.fsyncDirDurable(ff, tableDir.trimTo(tableDirLen).$());
            }
            isFilePresent = true;
        } finally {
            tableDir.trimTo(tableDirLen);
        }
    }
}
