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
import io.questdb.std.ObjList;

/**
 * The reads of a {@link ColumnWindow} of selected rows: of each file, the bytes its rows need, in the reads an
 * {@link ExtentPlan} groups them in, each into an aligned region of one buffer. The values of a column then lie at
 * slots of its buffers, one for each selected row in the order of the selection, and the aux entries of a column of
 * variable size address its data from the start of its data buffer.
 * <p>
 * Over the slots of the selected rows the data offsets of a column of variable size never decrease and stay within the
 * data the window reads, which a consumer that copies the values of consecutive slots at once relies on.
 */
final class SelectedRows {
    // Floor on the per-row read gap for buffered I/O (alignment == 1): coalesces sub-page gaps across
    // nearby selected rows instead of issuing one pread per row.
    private static final long MIN_BUFFERED_GAP_BYTES = 4_096;
    // the data of the values of the selected rows of a column of variable size
    private final DataRanges dataRanges = new DataRanges();
    // plans the reads of one file at a time
    private final ExtentPlan plan = new ExtentPlan();
    // the values of the selected rows of a column of fixed size, or their aux entries
    private final SlotRanges slotRanges = new SlotRanges();
    private final ColumnWindow window;
    private long alignment;
    private long gapBytes;
    // whether the scan reads the rows from the last to the first
    private boolean isBackward;
    // whether the reads of a file span gaps of at most twice the bytes a selected row takes of it, see #gapOf
    private boolean isGapOfRows;
    // the selected rows the plans cover, from the one at planLo, all of them when planCount is negative, see
    // getReadBytes
    private int planCount = -1;
    private int planLo;
    // ascending offsets from the first row of the window's range, which the caller keeps until the window is ready
    private DirectIntList rows;

    SelectedRows(ColumnWindow window) {
        this.window = window;
    }

    /**
     * Whether {@code rows} holds at least one ascending offset below {@code rowCount}.
     */
    static boolean isSelection(DirectIntList rows, long rowCount) {
        if (rows.size() == 0) {
            return false;
        }
        for (long i = 0, n = rows.size(); i < n; i++) {
            final int row = rows.get(i);
            if (row < 0 || row >= rowCount || i > 0 && row <= rows.get(i - 1)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Selects {@code rows}, and keeps the most of them, from the first in the order of the scan, whose reads of values
     * and aux entries of {@code columns} take at most {@code byteLimit} bytes, at least one; any when it is 0.
     */
    void begin(DirectIntList rows, ObjList<WindowColumn> columns, long byteLimit) {
        this.rows = rows;
        if (byteLimit > 0) {
            keepRows(getFitRows(columns, byteLimit, false));
        }
    }

    long getDataBytes(ObjList<WindowColumn> columns) {
        return getReadBytes(columns, (int) rows.size(), true);
    }

    /**
     * Checks the aux entries of the selected rows of {@code columns}, once read, and keeps the most of the rows, from
     * the first in the order of the scan, whose data the reads of {@code byteLimit} that the reads of their values and
     * aux entries left take, at least one; any when it is 0.
     */
    void fitData(ObjList<WindowColumn> columns, long byteLimit) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            final WindowColumn column = columns.getQuick(i);
            if (column.isReadingData()) {
                window.checkRead(column, column.aux);
                checkData(column);
            }
        }
        if (byteLimit > 0) {
            final int count = (int) rows.size();
            keepRows(getFitRows(columns, byteLimit - getReadBytes(columns, count, false), true));
            for (int i = 0, n = columns.size(); i < n; i++) {
                fitSlots(columns.getQuick(i), count);
            }
        }
    }

    /**
     * Binds the reads to {@code alignment}, a power of two, and to gaps of at most {@code gapBytes}, which, with
     * {@code isGapOfRows}, the bytes the selected rows take of each file bound further, see {@link #gapOf}.
     */
    void of(long alignment, long gapBytes, boolean isBackward, boolean isGapOfRows) {
        this.alignment = alignment;
        this.gapBytes = gapBytes;
        this.isBackward = isBackward;
        this.isGapOfRows = isGapOfRows;
    }

    /**
     * Reads the data of the selected rows of a column of variable size, whose aux entries the window has read, from
     * {@code fd}, and rewrites the entries to address it in the data buffer: the entries of the rows of a run of
     * consecutive slots whose data lies in one extent by the shift of that extent.
     */
    void readData(WindowColumn column, long fd, WindowReads reads) {
        assert column.driver != null;
        final WindowBuffer data = column.data;
        final DirectIntList slots = column.slots;
        column.auxAddress = column.aux.getAddress();
        column.auxSize = column.aux.getUsed();
        final int count = (int) rows.size();
        plan.of(dataRanges.of(column), alignment, gapOf(dataRanges));
        data.reserve(plan, 1, alignment);
        column.neededBytes += plan.getNeededBytes();
        if (plan.getExtentCount() > 0) {
            int runLo = 0;
            int runExtent = dataExtentOf(column, 0, 0);
            for (int i = 1; i < count; i++) {
                final int extent = dataExtentOf(column, i, runExtent);
                if (extent != runExtent || slots.get(i) - slots.get(i - 1) != rows.get(i) - rows.get(i - 1)) {
                    shiftAux(column, runLo, i - 1, runExtent);
                    runLo = i;
                    runExtent = extent;
                }
            }
            shiftAux(column, runLo, count - 1, runExtent);
        }
        alignEmptyValues(column, count);
        data.submit(fd, reads);
        column.dataAddress = data.getAddress();
        column.dataSize = data.getUsed();
    }

    /**
     * Reads the slots of the selected rows of {@code column} from {@code fd} into {@code buffer}: the values of a
     * column of fixed size or the aux entries of one of variable size, and records the slot of each row.
     */
    void readSlots(WindowColumn column, WindowBuffer buffer, long fd, WindowReads reads) {
        plan.of(slotRanges.of(column), alignment, gapOf(slotRanges.of(column)));
        buffer.reserve(plan, 1L << column.slotShift, alignment);
        column.neededBytes += plan.getNeededBytes();
        final int count = (int) rows.size();
        final DirectIntList slots = column.slots;
        if (slots.getCapacity() < count) {
            slots.setCapacity(count);
        }
        for (int i = 0, extent = 0; i < count; i++) {
            final long lo = slotRanges.lo(i);
            while (lo >= buffer.getRequestedHi(extent)) {
                extent++;
            }
            final long slot = (buffer.addressOf(extent, lo) - buffer.getAddress()) >> column.slotShift;
            if (slot < 0 || slot > Integer.MAX_VALUE) {
                throw CairoException.critical(0)
                        .put("selected row slot offset overflow [slot=").put(slot)
                        .put(", column=").put(column.index)
                        .put(']');
            }
            slots.add((int) slot);
        }
        buffer.submit(fd, reads);
    }

    /**
     * Gives each of the {@code count} selected rows whose value takes no data, a NULL, empty or inlined VARCHAR or a
     * NULL or empty array, the end of the data of the row before it as its offset, 0 for the first. Such a row lies in
     * no extent, and the shift of the extent of the row before it moves its offset out of the data the window reads
     * whenever the rows the window skips between them hold data, as the offsets of a window that reads no extent stay
     * those of the file.
     */
    private void alignEmptyValues(WindowColumn column, int count) {
        final ColumnTypeDriver driver = column.driver;
        assert driver != null;
        final long auxAddress = column.aux.getAddress();
        final DirectIntList slots = column.slots;
        long end = 0;
        for (int i = 0; i < count; i++) {
            final long slot = slots.get(i);
            long lo = driver.getDataVectorOffset(auxAddress, slot);
            long hi = driver.getDataVectorSizeAt(auxAddress, slot);
            if (lo == hi && lo != end) {
                final long entryLo = driver.getAuxVectorOffset(slot);
                driver.shiftCopyAuxVector(lo - end, auxAddress, slot, slot, auxAddress + entryLo, driver.getAuxVectorSize(slot + 1) - entryLo);
                lo = hi = end;
            }
            assert lo >= end && hi >= lo && hi <= column.data.getUsed() : "data of selected row out of order [row=" + rows.get(i) + ", lo=" + lo
                    + ", hi=" + hi + ", end=" + end + ", used=" + column.data.getUsed() + ']';
            end = hi;
        }
    }

    /**
     * Fails the window when the aux entries of the selected rows of a column of variable size tell data that does not
     * follow the data of the rows before them.
     */
    private void checkData(WindowColumn column) {
        assert column.driver != null;
        dataRanges.of(column);
        long lastLo = 0;
        long lastHi = 0;
        for (int i = 0, n = (int) rows.size(); i < n; i++) {
            final long lo = dataRanges.lo(i);
            final long hi = dataRanges.hi(i);
            if (lo < lastLo || hi < Math.max(lo, lastHi) || hi - lo >= 1L << 40) {
                final long fileRow = column.fileRowLo + rows.get(i);
                throw window.invalidDataOffsets(column.index, fileRow, fileRow + 1, lo, hi);
            }
            lastLo = lo;
            lastHi = hi;
        }
    }

    /**
     * The data extent of {@code column} that holds the data of selected row {@code row}, the data extent of the row
     * before when the row has no data.
     */
    private int dataExtentOf(WindowColumn column, int row, int extentBefore) {
        dataRanges.of(column);
        final long lo = dataRanges.lo(row);
        if (lo == dataRanges.hi(row)) {
            return extentBefore;
        }
        int extent = extentBefore;
        while (lo >= column.data.getRequestedHi(extent)) {
            extent++;
        }
        return extent;
    }

    /**
     * Keeps the slots of {@code column} of the selected rows the window holds of the {@code count} whose values or aux
     * entries it read, from the first in the order of the scan: the column then needs the bytes of their values or aux
     * entries alone.
     */
    private void fitSlots(WindowColumn column, int count) {
        if (column.isReading()) {
            if (isBackward) {
                column.slots.removeIndexBlock(0, count - rows.size());
            } else {
                column.slots.setPos(rows.size());
            }
            plan.of(slotRanges.of(column), alignment, gapOf(slotRanges.of(column)));
            column.neededBytes = plan.getNeededBytes();
        }
    }

    /**
     * The most of the selected rows, from the first in the order of the scan, whose reads of values and aux entries of
     * {@code columns}, or of data with {@code isData}, take at most {@code byteLimit} bytes, see
     * {@link #getReadBytes}; at least one.
     */
    private int getFitRows(ObjList<WindowColumn> columns, long byteLimit, boolean isData) {
        final int count = (int) rows.size();
        if (getReadBytes(columns, count, isData) <= byteLimit) {
            return count;
        }
        int fitRows = 1;
        int lo = 2;
        int hi = count - 1;
        while (lo <= hi) {
            final int mid = (lo + hi) >>> 1;
            if (getReadBytes(columns, mid, isData) <= byteLimit) {
                fitRows = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return fitRows;
    }

    private int getPlanCount() {
        return planCount < 0 ? (int) rows.size() : planCount;
    }

    /**
     * The largest gap a read of the file of {@code ranges} spans: the gap of the reads, or, where the bytes the selected
     * rows take of each file bound it, twice the bytes a selected row takes of the file, rounded up, but at least the
     * read alignment. A read then asks for at most about three times the bytes its rows need, and the alignment more.
     */
    private long gapOf(ExtentPlan.Ranges ranges) {
        final int count = ranges.count();
        if (!isGapOfRows || count == 0) {
            return gapBytes;
        }
        long bytes = 0;
        for (int i = 0; i < count; i++) {
            bytes += ranges.hi(i) - ranges.lo(i);
        }
        return Math.min(gapBytes, Math.max(Math.max(alignment, MIN_BUFFERED_GAP_BYTES), 2 * ((bytes + count - 1) / count)));
    }

    /**
     * The bytes that the reads of the values and aux entries of {@code columns} of the first {@code rowCount} selected
     * rows in the order of the scan ask the files for, or, with {@code isData}, the reads of their data, as an
     * {@link ExtentPlan} plans them.
     */
    private long getReadBytes(ObjList<WindowColumn> columns, int rowCount, boolean isData) {
        planLo = isBackward ? (int) rows.size() - rowCount : 0;
        planCount = rowCount;
        try {
            long bytes = 0;
            for (int i = 0, n = columns.size(); i < n; i++) {
                final WindowColumn column = columns.getQuick(i);
                if (isData ? column.isReadingData() : column.isReading()) {
                    final ExtentPlan.Ranges ranges = isData ? dataRanges.of(column) : slotRanges.of(column);
                    plan.of(ranges, alignment, gapOf(ranges));
                    bytes += plan.getReadBytes();
                }
            }
            return bytes;
        } finally {
            planLo = 0;
            planCount = -1;
        }
    }

    /**
     * Keeps the first {@code rowCount} selected rows in the order of the scan.
     */
    private void keepRows(int rowCount) {
        if (isBackward) {
            rows.removeIndexBlock(0, rows.size() - rowCount);
        } else {
            rows.setPos(rowCount);
        }
    }

    private void shiftAux(WindowColumn column, int rowLo, int rowHi, int extent) {
        final ColumnTypeDriver driver = column.driver;
        assert driver != null;
        final long auxAddress = column.aux.getAddress();
        final WindowBuffer data = column.data;
        final long slotLo = column.slots.get(rowLo);
        final long slotHi = column.slots.get(rowHi);
        final long entriesLo = driver.getAuxVectorOffset(slotLo);
        // a data offset of the file lies at offset - shift of the data buffer
        driver.shiftCopyAuxVector(data.getAddress() - data.addressOf(extent, 0), auxAddress, slotLo, slotHi, auxAddress + entriesLo,
                driver.getAuxVectorSize(slotHi + 1) - entriesLo);
    }

    /**
     * The ranges of the data of the selected rows of one column of variable size in its data file, which its aux
     * entries, read into the slots of the rows, tell.
     */
    private final class DataRanges implements ExtentPlan.Ranges {
        private WindowColumn column;

        @Override
        public int count() {
            return getPlanCount();
        }

        @Override
        public long hi(int index) {
            return column.driver.getDataVectorSizeAt(column.aux.getAddress(), column.slots.get(planLo + index));
        }

        @Override
        public long lo(int index) {
            return column.driver.getDataVectorOffset(column.aux.getAddress(), column.slots.get(planLo + index));
        }

        DataRanges of(WindowColumn column) {
            this.column = column;
            return this;
        }
    }

    /**
     * The ranges of the values of the selected rows of one column of fixed size in its data file, or of their aux
     * entries in the aux file of one of variable size.
     */
    private final class SlotRanges implements ExtentPlan.Ranges {
        private WindowColumn column;

        @Override
        public int count() {
            return getPlanCount();
        }

        @Override
        public long hi(int index) {
            final long fileRow = column.fileRowLo + rows.get(planLo + index) + 1;
            return column.driver == null ? fileRow << column.slotShift : column.driver.getAuxVectorSize(fileRow);
        }

        @Override
        public long lo(int index) {
            return (column.fileRowLo + rows.get(planLo + index)) << column.slotShift;
        }

        SlotRanges of(WindowColumn column) {
            this.column = column;
            return this;
        }
    }
}
