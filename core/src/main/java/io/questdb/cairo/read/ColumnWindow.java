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

package io.questdb.cairo.read;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Rows of columns of an {@link IoTableReader}, read from the files of one partition into buffers of the window's own:
 * every row of a range {@code [rowLo, rowHi)}, or the rows of the range a selection names. A window reads the columns
 * it is asked for and leaves the others unread. The pool's threads only read and count down, see {@link WindowReads}:
 * the thread that owns the window starts the reads, and, once the aux reads have completed, finds the data each column
 * of variable size needs and reads it, in {@link #advance()}. The listener learns when the reads of a phase complete.
 * Each column keeps its buffers, see {@link WindowColumn} and {@link WindowBuffer}.
 * <p>
 * A window of every row of its range holds each column in row order: row 0 of each column it reads is the window's
 * first row, and the aux entries of a column of variable size address its data from the start of the window's data.
 * Once the aux entries tell the bytes of that data, a window whose rows would take more than its byte limit, their
 * values, aux entries and data, holds fewer rows, from the first in the order of the scan: the source sizes the window
 * by the bytes it expects a row to take, which the data of variable size may exceed by far. It holds at least its
 * least rows, which the source keeps to a batch, unless the data of those alone takes more than the limit, and at
 * least one. A window that continues the one read before it, in the order of the scan, copies from it the bytes of
 * each file both read that it holds as the file has them, rather than read them again: the block at their boundary,
 * and the rest of the values and entries a window that held fewer rows read for the rows it gave up. The aux entries
 * of a STRING or BINARY column are read again, as the window before rewrote the entry of the first row of this one,
 * which ends its own last row.
 * <p>
 * A window of selected rows reads, of each file, the bytes its rows need, see {@link SelectedRows}. The values of a
 * column then lie at slots of its buffers, one for each selected row, see {@link #getSlotAddress}. A window whose reads
 * would take more than its byte limit holds fewer of the selected rows, from the first in the order of the scan, at
 * least one, and the caller's list of the rows keeps those alone: before it reads their values and aux entries, and
 * again once the aux entries tell the bytes of their data.
 */
public final class ColumnWindow extends FileWindow {
    private static final long OVERSIZED_DATA_THRESHOLD = 64L << 10;
    private static final int PHASE_DATA = 3;
    private static final int PHASE_DATA_FITTED = 2;
    private static final int PHASE_FIXED_AND_AUX = 1;
    private static final int PHASE_IDLE = 0;
    private static final int PHASE_READY = 4;
    private final ObjList<WindowColumn> columns = new ObjList<>();
    private final IntList columnTypes = new IntList();
    private final SelectedRows selectedRows = new SelectedRows(this);
    private long alignment;
    // the bytes the rows of a window take at most, see fitByteLimit and SelectedRows; 0 for no limit
    private long byteLimit;
    // whether the scan reads the rows of the window from the last to the first
    private boolean isBackward;
    private boolean isGapOfRows;
    // the rows a window of every row of its range holds at least, unless their data alone takes more than the byte limit
    private long minRows;
    private int phase = PHASE_IDLE;
    // the window read before this one, which the caller keeps until this one has started its data reads
    private @Nullable ColumnWindow previous;
    private IoTableReader reader;
    private long rowHi;
    private long rowLo;
    // the rows of a window of selected rows, as ascending offsets from its first row, which the caller keeps until the
    // window is ready; null for a window of every row of its range
    private @Nullable DirectIntList rows;

    /**
     * Whether every read of the window has completed, and the window holds its rows. Call it on the window's thread,
     * which it may use to start the data reads of the columns of variable size; it throws when a read failed.
     */
    public boolean advance() {
        if (phase == PHASE_READY) {
            return true;
        }
        if (phase == PHASE_IDLE || !reads.isComplete()) {
            return false;
        }
        if (phase == PHASE_FIXED_AND_AUX || phase == PHASE_DATA_FITTED) {
            final boolean isFitted = phase == PHASE_DATA_FITTED;
            phase = PHASE_DATA;
            reads.beginPhase();
            boolean isSubmitted = false;
            try {
                if (!isFitted) {
                    if (rows == null) {
                        fitByteLimit();
                    } else {
                        selectedRows.fitData(columns, byteLimit);
                    }
                }
                for (int i = 0, n = columns.size(); i < n; i++) {
                    readData(columns.getQuick(i));
                }
                previous = null;
                isSubmitted = true;
                reads.endPhaseStart();
            } finally {
                if (!isSubmitted) {
                    previous = null;
                    phase = PHASE_IDLE;
                    reads.abortPhaseStart();
                }
            }
            if (!reads.isComplete()) {
                return false;
            }
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            checkData(columns.getQuick(i));
        }
        phase = PHASE_READY;
        return true;
    }

    /**
     * Frees the buffers of the window, which no read holds: its owner's, or those its reads handed back, see
     * {@link #release}.
     */
    @Override
    public void close() {
        assert reads.isIdle() : "window still reads";
        for (int i = 0, n = columns.size(); i < n; i++) {
            columns.getQuick(i).free();
        }
        phase = PHASE_IDLE;
        partition = null;
        previous = null;
        rows = null;
    }

    /**
     * Takes back the reads of the window that no thread of the pool has started, which then never fill its buffers:
     * only the reads in progress hold it. The window holds no rows until it reads again.
     */
    @Override
    public void dropQueuedReads() {
        previous = null;
        if (reads.isComplete()) {
            return;
        }
        final int activePhase = phase;
        phase = PHASE_IDLE;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final WindowColumn column = columns.getQuick(i);
            if (activePhase == PHASE_FIXED_AND_AUX) {
                column.aux.dropQueuedReads(reads);
            }
            column.data.dropQueuedReads(reads);
        }
    }

    public long getAuxAddress(int columnIndex) {
        return columns.getQuick(columnIndex).auxAddress;
    }

    public long getAuxSize(int columnIndex) {
        return columns.getQuick(columnIndex).auxSize;
    }

    /**
     * The bytes the rows of the window take at most, see {@link #of}; 0 for no limit.
     */
    public long getByteLimit() {
        return byteLimit;
    }

    @Override
    public long getCapacity() {
        long capacity = 0;
        for (int i = 0, n = columns.size(); i < n; i++) {
            capacity += columns.getQuick(i).getCapacity();
        }
        return capacity;
    }

    public long getDataAddress(int columnIndex) {
        return columns.getQuick(columnIndex).dataAddress;
    }

    public long getDataSize(int columnIndex) {
        return columns.getQuick(columnIndex).dataSize;
    }

    /**
     * The bytes of the column files that the last read of the window needs, before alignment, each counted once.
     */
    @Override
    public long getNeededBytes() {
        long bytes = 0;
        for (int i = 0, n = columns.size(); i < n; i++) {
            bytes += columns.getQuick(i).neededBytes;
        }
        return bytes;
    }

    /**
     * The bytes of the files of the column that the last read of the window needs, see {@link #getNeededBytes()}: those
     * of the values of its rows, and of their aux entries for a column of variable size.
     */
    public long getNeededBytes(int columnIndex) {
        return columns.getQuick(columnIndex).neededBytes;
    }

    /**
     * The rows the window holds: those it selected, or every row of its range.
     */
    public long getRowCount() {
        return rows != null ? rows.size() : rowHi - rowLo;
    }

    public long getRowLo() {
        return rowLo;
    }

    /**
     * The slots of the values of the column in a window of selected rows, an int for each row in the order of the
     * selection, which index the values of a column of fixed size and the aux entries of one of variable size; 0 in a
     * window of every row of its range, whose row i lies at slot i, or for a column the window holds no value of.
     */
    public long getSlotAddress(int columnIndex) {
        final WindowColumn column = columns.getQuick(columnIndex);
        return rows != null && column.isReading() ? column.slots.getAddress() : 0;
    }

    /**
     * Whether the column has no value in the rows of the window: the partition has no file of it, or the window lies
     * above its top.
     */
    public boolean isAbsent(int columnIndex) {
        return columns.getQuick(columnIndex).isAbsent;
    }

    /**
     * Whether the window read only the aux (.i) file of the VARCHAR column, leaving its .d data buffer empty.
     */
    public boolean isAuxOnly(int columnIndex) {
        return columns.getQuick(columnIndex).isAuxOnly;
    }

    /**
     * Whether the window read the column, whose buffers then hold its values unless it is absent.
     */
    public boolean isPrevious(@Nullable ColumnWindow window) {
        return window != null && previous == window;
    }

    public boolean isRead(int columnIndex) {
        return columns.getQuick(columnIndex).isRead;
    }

    /**
     * Takes a copy of what the window that continues {@code window}, a ready one of every row, may copy from it. That
     * window then takes this one as the one before, see {@link #read}, and the memory of {@code window} is free for it.
     */
    public void keepRest(ColumnWindow window) {
        assert window.phase == PHASE_READY && window.rows == null && window.reader == reader && window.isBackward == isBackward;
        partition = window.partition;
        rowLo = window.rowLo;
        rowHi = window.rowHi;
        previous = null;
        rows = null;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final WindowColumn column = columns.getQuick(i);
            final WindowColumn before = window.columns.getQuick(i);
            column.isAuxOnly = before.isAuxOnly;
            column.aux.keepRest(before.aux, isBackward);
            column.data.keepRest(before.data, isBackward);
            column.slots.close();
        }
        phase = PHASE_READY;
    }

    /**
     * Returns the native bytes that {@link #keepRest(ColumnWindow)} would allocate to preserve trailing unread bytes
     * from this ready window, or {@code 0} when there are none.
     */
    public long keepRestBytes() {
        assert phase == PHASE_READY && rows == null;
        long bytes = 0;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final WindowColumn column = columns.getQuick(i);
            bytes += column.aux.keepRestBytes(isBackward);
            bytes += column.data.keepRestBytes(isBackward);
        }
        return bytes;
    }

    /**
     * Binds the window to the columns of {@code reader}, read through {@code queue} into buffers that {@code tracker}
     * charges; {@code listener} learns when the reads of a phase complete. A scan that reads the rows of the windows
     * from the last to the first is {@code isBackward}; the rows of a window of every row of its range take at most
     * {@code byteLimit} bytes, any when it is 0, but for its first {@code minRows} rows, whose data alone may not
     * exceed it, and its first row; the reads of a window of selected rows take at most {@code byteLimit} bytes but for
     * its first row. Frees the buffers a different tracker charged.
     */
    public void of(IoTableReader reader, FileReadQueue queue, @Nullable MemoryTracker tracker, Listener listener, boolean isBackward, long byteLimit,
                   long minRows) {
        of(reader, queue, tracker, listener, isBackward, byteLimit, minRows, false);
    }

    /**
     * Binds the window as {@link #of(IoTableReader, FileReadQueue, MemoryTracker, Listener, boolean, long, long)} does;
     * with {@code isGapOfRows}, a read of a window of selected rows spans gaps of at most twice the bytes a selected row
     * takes of its file, but at least the read alignment, and no larger than the reader's gap: a read then asks for at
     * most about three times the bytes its rows need, and the alignment of each row more, however far apart the rows lie.
     */
    public void of(IoTableReader reader, FileReadQueue queue, @Nullable MemoryTracker tracker, Listener listener, boolean isBackward, long byteLimit,
                   long minRows, boolean isGapOfRows) {
        reads.of(queue, listener);
        if (this.tracker != tracker) {
            close();
            for (int i = 0, n = columns.size(); i < n; i++) {
                columns.getQuick(i).setMemoryTracker(tracker);
            }
        }
        if (!hasSameColumns(reader)) {
            close();
            columns.clear();
            columnTypes.clear();
            for (int i = 0, n = reader.getColumnCount(); i < n; i++) {
                final int type = reader.getColumnType(i);
                columns.add(new WindowColumn(i, type, tracker));
                columnTypes.add(type);
            }
        }
        this.reader = reader;
        this.tracker = tracker;
        this.isBackward = isBackward;
        this.isGapOfRows = isGapOfRows;
        this.byteLimit = byteLimit;
        this.minRows = minRows;
        alignment = reader.getReadAlignment();
        selectedRows.of(alignment, reader.getGapBytes(), isBackward, isGapOfRows);
        phase = PHASE_IDLE;
        previous = null;
        rows = null;
    }

    /**
     * For a window under a positive {@code byteLimit}, fits the window once its aux reads have completed and returns
     * the variable-size data bytes to read when they exceed {@code byteLimit} (for example a single wide row), or
     * {@code 0} when within the limit or still awaiting aux reads.
     */
    public long pendingOversizedDataBytes() {
        if (byteLimit == 0) {
            return 0;
        }
        if (phase == PHASE_FIXED_AND_AUX) {
            if (!reads.isComplete()) {
                return 0;
            }
            boolean isFitted = false;
            try {
                if (rows == null) {
                    fitByteLimit();
                } else {
                    selectedRows.fitData(columns, byteLimit);
                }
                phase = PHASE_DATA_FITTED;
                isFitted = true;
            } finally {
                if (!isFitted) {
                    previous = null;
                    phase = PHASE_IDLE;
                }
            }
        }
        if (phase == PHASE_DATA_FITTED) {
            final long dataBytes = rows == null
                    ? getDataBytes(rowHi - rowLo)
                    : selectedRows.getDataBytes(columns);
            return dataBytes > byteLimit && dataBytes >= OVERSIZED_DATA_THRESHOLD ? dataBytes : 0;
        }
        return 0;
    }

    /**
     * Starts the reads of rows {@code [rowLo, rowHi)} of the columns in {@code columnSet} of {@code partition}, of
     * every column when it is null. The rows lie in one piece of the partition and, for each column, entirely below or
     * above its top. The window must not be reading; the columns it does not read give their memory back.
     * {@code previous}, when not null, is the ready window of every row of the rows of the same piece right before these
     * in the order of the scan, which the caller keeps until this window is ready: this window copies the blocks of the
     * files both read from it.
     */
    public void read(IoPartition partition, long rowLo, long rowHi, @Nullable IntHashSet columnSet, @Nullable ColumnWindow previous) {
        read(partition, rowLo, rowHi, columnSet, null, previous);
    }

    /**
     * As {@link #read(IoPartition, long, long, IntHashSet, ColumnWindow)}, reading only the aux file for any
     * variable-size column listed in {@code auxOnlyOverride} during this window.
     */
    public void read(
            IoPartition partition,
            long rowLo,
            long rowHi,
            @Nullable IntHashSet columnSet,
            @Nullable IntHashSet auxOnlyOverride,
            @Nullable ColumnWindow previous
    ) {
        assert previous == null || previous.phase == PHASE_READY && previous.partition == partition && previous.rows == null
                && (isBackward ? previous.rowLo == rowHi : previous.rowHi == rowLo) : "window does not continue the previous one";
        begin(partition, rowLo, rowHi, columnSet, auxOnlyOverride, previous, null);
    }

    /**
     * Starts the reads of the rows {@code rows} selects of rows {@code [rowLo, rowHi)} of the columns in
     * {@code columnSet} of {@code partition}, of every column when it is null, as {@link #read} does for every row of
     * the range. {@code rows} holds ascending offsets from {@code rowLo}, at least one, which the caller keeps until the
     * window is ready.
     */
    public void readRows(IoPartition partition, long rowLo, long rowHi, @Nullable IntHashSet columnSet, DirectIntList rows) {
        assert SelectedRows.isSelection(rows, rowHi - rowLo) : "rows do not ascend within the range";
        begin(partition, rowLo, rowHi, columnSet, null, null, rows);
    }

    public void replacePrevious(@Nullable ColumnWindow replacement) {
        previous = replacement;
    }

    @Override
    public void untrack() {
        if (tracker != null) {
            for (int i = 0, n = columns.size(); i < n; i++) {
                columns.getQuick(i).untrack(tracker);
            }
            tracker = null;
        }
    }

    /**
     * Fails the window when the read of an extent of {@code buffer} of {@code column} did not return every byte the
     * extent holds.
     */
    void checkRead(WindowColumn column, WindowBuffer buffer) {
        final int extent = buffer.findIncompleteRead();
        if (extent > -1) {
            throw readFailure(column, buffer, extent);
        }
    }

    CairoException invalidDataOffsets(int columnIndex, long fileRowLo, long fileRowHi, long dataLo, long dataHi) {
        return CairoException.critical(0).put("invalid data offsets in column aux file [table=")
                .put(reader.getTableReader().getTableToken().getTableName())
                .put(", column=").put(reader.getColumnName(columnIndex))
                .put(", partitionIndex=").put(partition.getPartitionIndex())
                .put(", rowLo=").put(fileRowLo)
                .put(", rowHi=").put(fileRowHi)
                .put(", dataLo=").put(dataLo)
                .put(", dataHi=").put(dataHi)
                .put(']');
    }

    private void begin(IoPartition partition, long rowLo, long rowHi, @Nullable IntHashSet columnSet,
                       @Nullable IntHashSet auxOnlyOverride, @Nullable ColumnWindow previous, @Nullable DirectIntList rows) {
        assert reads.isComplete() && rowLo < rowHi;
        this.partition = partition;
        final long partAlignment = partition.getReadAlignment();
        if (partAlignment != alignment) {
            alignment = partAlignment;
            selectedRows.of(alignment, reader.getGapBytes(), isBackward, isGapOfRows);
        }
        this.previous = previous;
        this.rowLo = rowLo;
        this.rowHi = rowHi;
        this.rows = rows;
        reads.resetReadBytes();
        final long shift = reader.getPieceShift(partition, reader.findPiece(partition, rowLo));
        for (int i = 0, n = columns.size(); i < n; i++) {
            final boolean isRead = columnSet == null || columnSet.contains(i);
            final boolean isAuxOverride = isRead && auxOnlyOverride != null && auxOnlyOverride.contains(i);
            columns.getQuick(i).prepare(partition, shift, rowLo, rowHi, isRead, isAuxOverride);
        }
        if (rows != null) {
            selectedRows.begin(rows, columns, byteLimit);
        }
        phase = PHASE_FIXED_AND_AUX;
        reads.beginPhase();
        boolean isSubmitted = false;
        try {
            for (int i = 0, n = columns.size(); i < n; i++) {
                readFixedOrAux(columns.getQuick(i));
            }
            isSubmitted = true;
            reads.endPhaseStart();
        } finally {
            if (!isSubmitted) {
                phase = PHASE_IDLE;
                reads.abortPhaseStart();
            }
        }
    }

    /**
     * Fails a window of every row of its range when the aux read of a column of variable size did not return every byte
     * the window needs; the buffer holds the bytes it read, which a window that continues this one may copy.
     */
    private void checkAux(WindowColumn column) {
        checkRead(column, column.aux);
        column.aux.hold();
    }

    private void checkData(WindowColumn column) {
        checkRead(column, column.data);
        if (rows == null) {
            column.data.hold();
        }
    }

    /**
     * Holds the most rows, from the first in the order of the scan, whose values, aux entries and data take at most the
     * byte limit, once the aux reads have completed: at least the least rows of the window unless their data alone takes
     * more, then those whose data takes at most the limit, and at least one.
     */
    private void fitByteLimit() {
        boolean hasData = false;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final WindowColumn column = columns.getQuick(i);
            if (column.isReadingData()) {
                checkAux(column);
                hasData = true;
            }
        }
        final long rowCount = rowHi - rowLo;
        if (!hasData || byteLimit == 0 || getRowBytes(rowCount) <= byteLimit) {
            return;
        }
        long fitRows = getFitRows(rowCount, false);
        final long leastRows = Math.min(rowCount, minRows);
        if (fitRows < leastRows) {
            fitRows = getDataBytes(leastRows) <= byteLimit ? leastRows : Math.max(fitRows, getFitRows(leastRows, true));
        }
        if (fitRows == rowCount) {
            return;
        }
        if (isBackward) {
            rowLo = rowHi - fitRows;
        } else {
            rowHi = rowLo + fitRows;
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            columns.getQuick(i).fitRows(rowLo, rowHi);
        }
    }

    /**
     * The bytes of the data of the columns of variable size of the first {@code rowCount} rows of the window in the
     * order of the scan.
     */
    private long getDataBytes(long rowCount) {
        long bytes = 0;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final WindowColumn column = columns.getQuick(i);
            if (column.isReadingData()) {
                bytes += column.getDataBytes(rowCount, isBackward);
            }
        }
        return bytes;
    }

    /**
     * The most rows, at least one, of the first {@code rowCount} rows of the window in the order of the scan whose data
     * of the columns of variable size takes at most the byte limit with {@code isDataOnly}, or whose bytes do, see
     * {@link #getRowBytes}.
     */
    private long getFitRows(long rowCount, boolean isDataOnly) {
        long fitRows = 1;
        long lo = 2;
        long hi = rowCount;
        while (lo <= hi) {
            final long mid = (lo + hi) >>> 1;
            if ((isDataOnly ? getDataBytes(mid) : getRowBytes(mid)) <= byteLimit) {
                fitRows = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return fitRows;
    }

    /**
     * The bytes of the first {@code rowCount} rows of the window in the order of the scan: the values of the columns of
     * fixed size, and the aux entries and data of the others.
     */
    private long getRowBytes(long rowCount) {
        long bytes = 0;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final WindowColumn column = columns.getQuick(i);
            if (column.isReading()) {
                bytes += column.getRowBytes(rowCount, isBackward);
            }
        }
        return bytes;
    }

    private @Nullable WindowBuffer previousData(WindowColumn column) {
        return previous != null ? previous.columns.getQuick(column.index).data : null;
    }

    private boolean hasSameColumns(IoTableReader reader) {
        if (this.reader != reader || columns.size() != reader.getColumnCount()) {
            return false;
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columnTypes.getQuick(i) != reader.getColumnType(i)) {
                return false;
            }
        }
        return true;
    }

    private void readData(WindowColumn column) {
        if (!column.isReading()) {
            return;
        }
        if (column.driver == null) {
            checkData(column);
            final WindowBuffer data = column.data;
            column.dataAddress = rows == null ? data.payload() : data.getAddress();
            column.dataSize = rows == null ? (column.fileRowHi - column.fileRowLo) << column.slotShift : data.getUsed();
            return;
        }
        if (column.isAuxOnly) {
            if (rows == null) {
                checkAux(column);
                column.auxAddress = column.aux.payload();
                column.auxSize = column.aux.getRequestedHi(0) - column.aux.getRequestedLo(0);
            } else {
                checkRead(column, column.aux);
                column.auxAddress = column.aux.getAddress();
                column.auxSize = column.aux.getUsed();
            }
            column.dataAddress = 0;
            column.dataSize = 0;
            return;
        }
        if (rows == null) {
            checkAux(column);
            readRangeData(column);
        } else {
            selectedRows.readData(column, partition.getDataFd(column.index), reads);
        }
    }

    private CairoException readFailure(WindowColumn column, WindowBuffer buffer, int extent) {
        final FileRead read = buffer.getRead(extent);
        final long result = read.getResult();
        final long requestedLo = buffer.getRequestedLo(extent);
        return CairoException.critical(result < 0 ? read.getErrno() : 0).put("could not read column file [table=")
                .put(reader.getTableReader().getTableToken().getTableName())
                .put(", column=").put(reader.getColumnName(column.index))
                .put(", partitionIndex=").put(partition.getPartitionIndex())
                .put(", offset=").put(requestedLo)
                .put(", size=").put(buffer.getRequestedHi(extent) - requestedLo)
                .put(", read=").put(result < 0 ? result : Math.max(0, buffer.getReadOffset(extent) + result - requestedLo))
                .put(']');
    }

    private void readFixedOrAux(WindowColumn column) {
        if (!column.isReading()) {
            return;
        }
        final ColumnTypeDriver driver = column.driver;
        final WindowBuffer buffer = driver == null ? column.data : column.aux;
        final long fd = driver == null ? partition.getDataFd(column.index) : partition.getAuxFd(column.index);
        if (rows != null) {
            selectedRows.readSlots(column, buffer, fd, reads);
        } else if (driver == null) {
            readRange(column, column.data, previousData(column), false, fd, column.fileRowLo << column.slotShift,
                    (column.fileRowHi - column.fileRowLo) << column.slotShift);
        } else {
            final long auxLo = driver.getAuxVectorOffset(column.fileRowLo);
            final WindowColumn prevCol = previous != null ? previous.columns.getQuick(column.index) : null;
            // non-aux-only windows rewrote the aux entries they served; aux-only windows leave aux untouched
            readRange(column, column.aux, prevCol != null ? prevCol.aux : null, prevCol != null && !prevCol.isAuxOnly, fd, auxLo,
                    driver.getAuxVectorSize(column.fileRowHi) - auxLo);
        }
    }

    private void readRange(WindowColumn column, WindowBuffer buffer, @Nullable WindowBuffer before, boolean isBeforeRewritten, long fd,
                           long fileOffset, long length) {
        buffer.reserve(fileOffset, length, alignment, isBackward, before, isBeforeRewritten);
        column.neededBytes += length;
        buffer.submit(fd, reads);
    }

    private void readRangeData(WindowColumn column) {
        final ColumnTypeDriver driver = column.driver;
        assert driver != null;
        final WindowBuffer aux = column.aux;
        final long fileRowLo = column.fileRowLo;
        final long fileRowHi = column.fileRowHi;
        column.auxAddress = aux.payload();
        column.auxSize = aux.getRequestedHi(0) - aux.getRequestedLo(0);
        final long auxBase = column.auxAddress - driver.getAuxVectorOffset(fileRowLo);
        final long dataLo = driver.getDataVectorOffset(auxBase, fileRowLo);
        final long dataHi = driver.getDataVectorSizeAt(auxBase, fileRowHi - 1);
        if (dataLo < 0 || dataHi < dataLo || dataHi - dataLo >= 1L << 40) {
            throw invalidDataOffsets(column.index, fileRowLo, fileRowHi, dataLo, dataHi);
        }
        // the entries address the data of the window from its first byte
        driver.shiftCopyAuxVector(dataLo, auxBase, fileRowLo, fileRowHi - 1, column.auxAddress, column.auxSize);
        if (dataHi > dataLo) {
            readRange(column, column.data, previousData(column), false, partition.getDataFd(column.index), dataLo, dataHi - dataLo);
            column.dataAddress = column.data.payload();
            column.dataSize = dataHi - dataLo;
        }
    }
}
