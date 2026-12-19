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

package io.questdb.griffin.batch;

import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.IntervalPartitionFrameCursorFactory;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.FwdTableReaderPageFrameCursor;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The scan of the native partitions of a table that reads their column files with explicit reads rather than through
 * the mappings of the table reader. It takes the reader of the execution from its frames, which authorize the read and
 * join the execution's snapshot, and opens no partition of it: the {@link IoTableReader} starts to open the files of a
 * partition as its rows are first claimed, on a thread of the read pool, and closes them once the last morsel of the
 * partition has been read. A morsel waits for the open before it reads, and a claim of the rows of an interval waits
 * for their search, both with saved state: no driver holds its thread for the disk, and the other drivers claim on
 * while a partition opens. The reads and tasks of an execution share a queue of the read pool, see
 * {@link FileReadQueue}. A morsel lies in one piece of a composite partition and, for every column, entirely below or
 * above the column's top. It also lies in one page frame of the partition, sized as the execution sizes those of a scan
 * of mapped frames, so that both split a partition into the same morsels.
 * <p>
 * A consumer may keep the rows of the scan by locator, see {@link #retainRows}: the batches the scan serves then carry
 * the row id of each row, its partition counted from one and its row there, and the consumer reads the columns it does
 * not copy back from the files of the execution's snapshot, see {@link IoRetainedRows}.
 */
final class IoTableScan implements MorselScan, RowRetention, SymbolTableSource {
    // the claims of the drivers and the read-backs of retained rows bind partitions to the snapshot under it, one at a
    // time, as the snapshot builds some of what a bind reads as it is first asked for
    private final Object bindLock = new Object();
    private final IntList columnIndexes;
    private final CairoConfiguration configuration;
    private final AbstractPartitionFrameCursorFactory frames;
    private final @Nullable RuntimeIntrinsicIntervalModel intervalModel;
    private final IoTableReader ioReader;
    private final boolean isBackward;
    // a partition splits into frames as for one driver, see TableScanDescriptor#fixFrames
    private final boolean isFrameSplitFixed;
    private final boolean isLateRead;
    private final RecordMetadata metadata;
    // the readers of the drivers, which the completion of an open or a search wakes
    private final ObjList<IoMorselSource> readers = new ObjList<>();
    // the far end, in claim order, of the page frame the next morsel lies in
    private long frameEdge;
    private long frameRowLimit;
    // the next interval of the scan, in claim order
    private int intervalCursor;
    private @Nullable LongList intervals;
    // the direction of the claims: the scan's, or the other one while the scan serves its tail, see openTail
    private boolean isClaimBackward;
    private int pageFrameMaxRows;
    private int pageFrameMinRows;
    // the partition whose rows the scan hands out, which it holds a reference to, and those rows, rangeLo to rangeHi
    private @Nullable IoPartition partition;
    // the partitions of the current interval the scan has yet to visit
    private int partitionCursor;
    private int partitionCursorHi;
    // the queue of the reads and tasks of the execution
    private @Nullable FileReadQueue queue;
    // the rows of the scan a consumer keeps by locator, or null
    private @Nullable IoRetainedRows retainer;
    private long rangeHi;
    private long rangeLo;
    // the partition of the range the scan hands out, or whose range it searches
    private int rangePartitionIndex;
    private TableReader reader;
    private long rowHi;
    private long rowLo;
    private long rowsLeft;
    // the search of the rows of the interval in the partition of the next range, which the claim waits for, or null
    private @Nullable FileTask search;
    private int frameSplitDrivers;
    private long skipLeft;

    /**
     * The scan of the {@code metadata} columns, whose indexes in the table are {@code columnIndexes}, of the partitions
     * of {@code frames}, which the scan owns, from the last row to the first when {@code isBackward}, that
     * {@code readPath} reads explicitly, see {@link ReadPathPolicy}. Where the read path reads late, the scan's readers
     * read the columns of the filter of the first predicate over the scan first, see {@link IoMorselSource#openLateFilter}.
     * {@code isFrameSplitFixed}: see {@link TableScanDescriptor#fixFrames}.
     */
    IoTableScan(ReadPathPolicy.ReadPath readPath, CairoConfiguration configuration, RecordMetadata metadata, AbstractPartitionFrameCursorFactory frames,
                IntList columnIndexes, boolean isBackward, boolean isFrameSplitFixed) {
        readPath.onBuild(ReadPathPolicy.Path.EXPLICIT);
        this.configuration = configuration;
        this.metadata = metadata;
        this.frames = frames;
        this.columnIndexes = columnIndexes;
        this.isBackward = isBackward;
        this.isFrameSplitFixed = isFrameSplitFixed;
        this.isLateRead = readPath.isLateRead();
        this.isClaimBackward = isBackward;
        this.intervalModel = frames instanceof IntervalPartitionFrameCursorFactory intervalFrames ? intervalFrames.getIntervalModel() : null;
        this.ioReader = new IoTableReader(configuration, this::wakeReaders);
        // the scan reads the execution's snapshot of the table, which copies of its symbols pin to keep their keys
        frames.setSnapshotColumns(columnIndexes, true);
    }

    @Override
    public long calculateSize() {
        // the search of the intervals' rows shares the state of the reader's searches with the claims
        assert partition == null && rowsLeft == rowHi - rowLo : "the size is counted before the first claim";
        if (intervals == null) {
            return reportedSize();
        }
        long rows = 0;
        for (int i = 0, n = intervals.size() / 2; i < n; i++) {
            for (int p = firstPartition(i), last = lastPartition(i); p <= last; p++) {
                final long rowCount = reader.getPartitionRowCountFromMetadata(p);
                if (rowCount > 0) {
                    rows += ioReader.findRow(p, intervals.getQuick(2 * i + 1), 0, rowCount, false)
                            - ioReader.findRow(p, intervals.getQuick(2 * i), 0, rowCount, true);
                }
            }
        }
        return limit(rows);
    }

    @Override
    public void close() {
        release();
        retainer = Misc.free(retainer);
        Misc.free(frames);
        Misc.free(ioReader);
    }

    @Override
    public @Nullable TableScan getFrameScan() {
        return null;
    }

    /**
     * The symbol table of the reader of the scan's table, which every execution over the reader shares.
     */
    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return reader.getSymbolTable(columnIndexes.getQuick(columnIndex));
    }

    @Override
    public boolean hasMappedPages() {
        return false;
    }

    @Override
    public boolean isIndexed() {
        return false;
    }

    @Override
    public boolean isUpdate() {
        return false;
    }

    @Override
    public boolean isUsingIndex() {
        return false;
    }

    @Override
    public void limitRows(long lo, long hi) {
        assert 0 <= lo && lo <= hi;
        rowLo = lo;
        rowHi = hi;
        rewind();
    }

    @Override
    public MorselReader newReader(CairoConfiguration configuration, int batchRowCount, @Nullable BatchLatestPredicate predicate) {
        assert predicate == null;
        final IoMorselSource source = new IoMorselSource(this, batchRowCount, configuration.getBatchReadWindowByteLimit(),
                configuration.getBatchReadLateFractionLimit());
        readers.add(source);
        return source;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return reader.newSymbolTable(columnIndexes.getQuick(columnIndex));
    }

    @Override
    public void open(SqlExecutionContext executionContext) throws SqlException {
        reader = frames.openReader(executionContext, columnIndexes);
        try {
            // the plan reads native partitions alone; a table that has since converted one plans again
            if (reader.hasParquetPartitions()) {
                throw TableReferenceOutOfDateException.of(reader.getTableToken());
            }
            // the conditions publish the bounds of sub-queries that the filters over the scan read, as a frame cursor's
            // open does; a native partition prunes nothing by them
            final ObjList<PushdownFilterCondition> conditions = frames.getPushdownFilterConditions();
            if (conditions != null) {
                for (int i = 0, n = conditions.size(); i < n; i++) {
                    conditions.getQuick(i).init(executionContext);
                }
            }
            intervals = intervalModel != null ? intervalModel.calculateIntervals(executionContext) : null;
            queue = executionContext.getCairoEngine().getFileReadPool().acquireQueue();
            ioReader.of(reader, columnIndexes, intervals != null, configuration.isBatchReadDirectIoEnabled(), queue);
            if (retainer != null) {
                // before the drivers read: the retainer decides which columns the scan's batches leave to it, whose
                // files the partitions then leave closed
                retainer.bind(reader);
                ioReader.setReadColumns(getReadColumns());
            }
            pageFrameMinRows = executionContext.getPageFrameMinRows();
            pageFrameMaxRows = executionContext.getPageFrameMaxRows();
            frameSplitDrivers = isFrameSplitFixed ? 1 : BatchRuntime.executionDriverCount(executionContext);
        } catch (Throwable th) {
            release(th);
            throw th;
        }
        rowLo = 0;
        rowHi = Long.MAX_VALUE;
        rewind();
    }

    /**
     * The claims run from the other end of the scan, as those of a {@link TableScan} over its tail cursor do: the
     * partitions in reverse, each cut into page frames from that end, and the morsels of a frame in reverse, while each
     * morsel reads its rows in scan order.
     */
    @Override
    public boolean openTail(SqlExecutionContext context) {
        if (rowLo != 0 || rowHi != Long.MAX_VALUE) {
            return false;
        }
        assert partition == null && isClaimBackward == isBackward;
        isClaimBackward = !isBackward;
        rewind();
        return true;
    }

    @Override
    public void release() {
        CairoException.rethrowCleanupFailure(release(null));
    }

    @Override
    public long reportedSize() {
        if (intervals != null) {
            return -1;
        }
        long rows = 0;
        for (int p = 0, n = ioReader.getPartitionCount(); p < n; p++) {
            rows += Math.max(0, reader.getPartitionRowCountFromMetadata(p));
        }
        return limit(rows);
    }

    /**
     * Keeps the rows of the scan for one consumer by locator, see {@link IoRetainedRows}, which the scan owns; a second
     * consumer that asks fails.
     */
    @Override
    public RetainedRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, boolean isScanOrder) {
        if (retainer != null) {
            throw new IllegalStateException("table scan rows are retained already");
        }
        retainer = new IoRetainedRows(this, configuration, columns, earlyColumns, isScanOrder);
        return retainer;
    }

    @Override
    public void rewind() {
        assert search == null : "rewind while a claim waits for a search";
        releasePartition();
        rangeLo = rangeHi = 0;
        skipLeft = rowLo;
        rowsLeft = rowHi - rowLo;
        if (intervals != null) {
            intervalCursor = isClaimBackward ? intervals.size() / 2 - 1 : 0;
            partitionCursor = partitionCursorHi = 0;
        } else {
            final int partitionCount = reader != null ? ioReader.getPartitionCount() : 0;
            partitionCursor = isClaimBackward ? partitionCount - 1 : 0;
            partitionCursorHi = isClaimBackward ? -1 : partitionCount;
        }
    }

    @Override
    public RowRetention rowRetention() {
        return this;
    }

    @Override
    public boolean supportsFilteredRewind() {
        return true;
    }

    @Override
    public boolean waitsAtOpen() {
        return false;
    }

    /**
     * Takes a reference to partition {@code partitionIndex} of {@code reader}, a reader of the execution's snapshot,
     * binding it as a claim binds the partitions of the scan, see {@link IoTableReader#acquirePartition}.
     */
    IoPartition acquireRetained(IoTableReader reader, int partitionIndex) {
        synchronized (bindLock) {
            return reader.acquirePartition(partitionIndex);
        }
    }

    /**
     * The indexes of the columns of the scan in the table.
     */
    IntList getColumnIndexes() {
        return columnIndexes;
    }

    IoTableReader getIoReader() {
        return ioReader;
    }

    /**
     * The scan columns the windows of the open execution read, all but those a consumer keeps by locator and reads back
     * itself, see {@link IoRetainedRows#getReadColumns()}, or null when they read every column.
     */
    @Nullable IntHashSet getReadColumns() {
        return retainer != null && !retainer.isReadingEveryColumn() ? retainer.getReadColumns() : null;
    }

    RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * The bytes a row of the columns the windows of the open execution read takes on average, as the retainer of the
     * scan's rows measured them, see {@link IoRetainedRows#getReadRowBytes()}; -1 without a retainer or a measure.
     */
    long getReadRowBytes() {
        return retainer != null ? retainer.getReadRowBytes() : -1;
    }

    FileReadQueue getQueue() {
        return queue;
    }

    /**
     * The table reader of the open execution, whose snapshot the scan reads.
     */
    TableReader getTableReader() {
        return reader;
    }

    boolean isBackward() {
        return isBackward;
    }

    boolean isDirectIo() {
        return configuration.isBatchReadDirectIoEnabled();
    }

    boolean isLateRead() {
        return isLateRead;
    }

    /**
     * Whether the batches the scan serves carry the row id of each row, its partition counted from one and its row
     * there: a consumer keeps rows of the scan by locator, see {@link IoRetainedRows#hasLocatedColumns()}.
     */
    boolean isServingRowIds() {
        return retainer != null && retainer.hasLocatedColumns();
    }

    /**
     * Hands the next morsel of at most {@code maxRows} rows to {@code target}; false when the scan has no more rows.
     * Claims are serialized by the caller. A claim that needs the search of the rows of an interval in the next
     * partition waits for it through {@code target}, with saved state under a task wait, and claims again as the search
     * completes.
     */
    boolean nextMorsel(IoMorselSource target, int maxRows) {
        if (rowsLeft == 0) {
            return false;
        }
        if (rangeLo == rangeHi && !nextRange(target)) {
            return false;
        }
        final IoPartition claimed = partition;
        if ((isClaimBackward ? rangeHi : rangeLo) == frameEdge) {
            frameEdge = nextFrameEdge(claimed);
        }
        final long lo;
        final long hi;
        if (isClaimBackward) {
            hi = rangeHi;
            lo = Math.max(frameEdge, hi - Math.min(maxRows, rowsLeft));
            rangeHi = lo;
        } else {
            lo = rangeLo;
            hi = Math.min(frameEdge, lo + Math.min(maxRows, rowsLeft));
            rangeLo = hi;
        }
        rowsLeft -= hi - lo;
        synchronized (bindLock) {
            ioReader.acquirePartition(claimed.getPartitionIndex());
        }
        target.claim(claimed, lo, hi);
        return true;
    }

    /**
     * The first partition that interval {@code interval} reaches within the timestamps of the table; past
     * {@link #lastPartition} when it reaches none. The one partition of a table that is not partitioned, which records
     * no bounds of its timestamps, holds the rows of every interval, which the search of its timestamps finds.
     */
    private int firstPartition(int interval) {
        if (!PartitionBy.isPartitioned(reader.getPartitionedBy())) {
            return 0;
        }
        final long timestampLo = Math.max(intervals.getQuick(2 * interval), reader.getMinTimestamp());
        return timestampLo > reader.getMaxTimestamp() ? Integer.MAX_VALUE : Math.max(0, reader.getPartitionIndexByTimestamp(timestampLo));
    }

    private int lastPartition(int interval) {
        if (!PartitionBy.isPartitioned(reader.getPartitionedBy())) {
            return ioReader.getPartitionCount() - 1;
        }
        final long timestampHi = Math.min(intervals.getQuick(2 * interval + 1), reader.getMaxTimestamp());
        return timestampHi < reader.getMinTimestamp() ? -1 : Math.min(ioReader.getPartitionCount() - 1, reader.getPartitionIndexByTimestamp(timestampHi));
    }

    private long limit(long rows) {
        return Math.max(0, Math.min(rows, rowHi) - rowLo);
    }

    /**
     * The far end, in claim order, of the page frame that starts at the next row of the range, which ends where the
     * piece of a composite partition or the rows below a column's top end, as a frame of a mapped scan does.
     */
    private long nextFrameEdge(IoPartition claimed) {
        if (isClaimBackward) {
            final long hi = rangeHi;
            final int piece = ioReader.findPiece(claimed, hi - 1);
            long lo = Math.max(Math.max(rangeLo, hi - frameRowLimit), ioReader.getPieceRowLo(claimed, piece));
            final long shift = ioReader.getPieceShift(claimed, piece);
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                final long top = claimed.getTop(i) - shift;
                if (lo < top && top < hi) {
                    lo = top;
                }
            }
            return lo;
        }
        final long lo = rangeLo;
        final int piece = ioReader.findPiece(claimed, lo);
        long hi = Math.min(Math.min(rangeHi, lo + frameRowLimit), ioReader.getPieceRowHi(claimed, piece));
        final long shift = ioReader.getPieceShift(claimed, piece);
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final long top = claimed.getTop(i) - shift;
            if (lo < top && top < hi) {
                hi = top;
            }
        }
        return hi;
    }

    /**
     * The index of the next partition of the scan, of the next interval that reaches it when the scan has intervals,
     * or -1 at the end of the scan.
     */
    private int nextPartition() {
        if (intervals == null) {
            if (partitionCursor == partitionCursorHi) {
                return -1;
            }
            final int partitionIndex = partitionCursor;
            partitionCursor += isClaimBackward ? -1 : 1;
            return partitionIndex;
        }
        while (partitionCursor == partitionCursorHi) {
            if (intervalCursor < 0 || intervalCursor == intervals.size() / 2) {
                return -1;
            }
            final int interval = intervalCursor;
            intervalCursor += isClaimBackward ? -1 : 1;
            final int partitionLo = firstPartition(interval);
            final int partitionHi = lastPartition(interval);
            if (partitionLo > partitionHi) {
                continue;
            }
            partitionCursor = isClaimBackward ? partitionHi : partitionLo;
            partitionCursorHi = isClaimBackward ? partitionLo - 1 : partitionHi + 1;
        }
        final int partitionIndex = partitionCursor;
        partitionCursor += isClaimBackward ? -1 : 1;
        return partitionIndex;
    }

    /**
     * Moves to the next range of rows of a partition in claim order, holding the partition; false at the end of the
     * scan. Rows that the scan skips for its limit are passed over here. The range of an interval waits for the search
     * of its rows through {@code target}, see {@link IoMorselSource#await}, which a claim that resumes the wait finds
     * where it left it. The scan takes a partition, whose files start to open, once its range holds rows.
     */
    private boolean nextRange(IoMorselSource target) {
        while (true) {
            if (search == null) {
                releasePartition();
                rangePartitionIndex = nextPartition();
                if (rangePartitionIndex < 0) {
                    return false;
                }
                final long rowCount = reader.getPartitionRowCountFromMetadata(rangePartitionIndex);
                if (rowCount <= 0) {
                    continue;
                }
                if (intervals != null) {
                    final int interval = isClaimBackward ? intervalCursor + 1 : intervalCursor - 1;
                    synchronized (bindLock) {
                        search = ioReader.searchInterval(rangePartitionIndex, rowCount, intervals.getQuick(2 * interval),
                                intervals.getQuick(2 * interval + 1));
                    }
                } else {
                    rangeLo = 0;
                    rangeHi = rowCount;
                }
            }
            if (search != null) {
                target.await(search);
                search = null;
                rangeLo = ioReader.getSearchRowLo();
                rangeHi = ioReader.getSearchRowHi();
            }
            frameRowLimit = FwdTableReaderPageFrameCursor.calculatePageFrameRowLimit(rangeLo, rangeHi, pageFrameMinRows, pageFrameMaxRows,
                    frameSplitDrivers);
            final long skipped = Math.min(skipLeft, rangeHi - rangeLo);
            skipLeft -= skipped;
            if (isClaimBackward) {
                rangeHi -= skipped;
                frameEdge = rangeHi;
            } else {
                rangeLo += skipped;
                frameEdge = rangeLo;
            }
            // a partition whose rows the interval leaves out or the limit skips whole stays closed
            if (rangeLo < rangeHi) {
                synchronized (bindLock) {
                    partition = ioReader.acquirePartition(rangePartitionIndex);
                }
                return true;
            }
        }
    }

    /**
     * Lets go of the partition and the reader of the execution, also when a step fails, and returns the failure, which
     * folds onto {@code primary} when it is not null.
     */
    private @Nullable Throwable release(@Nullable Throwable primary) {
        Throwable failure = primary;
        try {
            releasePartition();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        if (retainer != null) {
            // the read-back lets go of its partitions before the reader of the scan forgets the snapshot and the queue
            // closes
            failure = retainer.release(failure);
        }
        isClaimBackward = isBackward;
        intervals = null;
        search = null;
        if (reader != null) {
            final TableReader released = reader;
            reader = null;
            try {
                ioReader.clear();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            try {
                released.releaseFrameCursor();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        if (queue != null) {
            final FileReadQueue released = queue;
            queue = null;
            released.close();
        }
        return failure;
    }

    private void releasePartition() {
        if (partition != null) {
            final IoPartition released = partition;
            partition = null;
            released.release();
        }
    }

    /**
     * Wakes the readers of the drivers as an open or a search of the scan completes, on the thread that ran it: each
     * that waits for one checks whether its own completed.
     */
    private void wakeReaders() {
        for (int i = 0, n = readers.size(); i < n; i++) {
            readers.getQuick(i).wake();
        }
    }
}
