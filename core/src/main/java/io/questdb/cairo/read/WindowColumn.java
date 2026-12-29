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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * One column of a {@link ColumnWindow}: the buffers of its files, the rows of the files the window reads, and where its
 * values lie once read. A column of fixed size reads its values into the data buffer; one of variable size reads its
 * aux entries into the aux buffer and its data into the data buffer.
 */
final class WindowColumn {
    final WindowBuffer aux;
    final WindowBuffer data;
    final @Nullable ColumnTypeDriver driver;
    final int index;
    // the slots of the selected rows in a window of selected rows
    final DirectIntList slots = new DirectIntList(0, MemoryTag.NATIVE_TABLE_READER, true);
    // the bytes of a slot, as a power of two: a value of a column of fixed size, an aux entry of one of variable size
    final int slotShift;
    long auxAddress;
    long auxSize;
    long dataAddress;
    long dataSize;
    long fileRowHi;
    long fileRowLo;
    boolean isAbsent;
    boolean isAuxOnly;
    boolean isRead;
    // the bytes of the ranges of the files of the column the window needs
    long neededBytes;
    // what a row of the window adds to become a row of the file of the column
    private long fileShift;

    WindowColumn(int index, int type, @Nullable MemoryTracker tracker) {
        this.index = index;
        if (ColumnType.isVarSize(type)) {
            driver = ColumnType.getDriver(type);
            slotShift = Long.numberOfTrailingZeros(driver.getAuxVectorOffset(1));
        } else {
            driver = null;
            slotShift = ColumnType.pow2SizeOf(type);
        }
        aux = new WindowBuffer(tracker);
        data = new WindowBuffer(tracker);
        slots.setMemoryTracker(tracker);
    }

    /**
     * Narrows the column to rows {@code [rowLo, rowHi)} of the window, of which a window of every row of its range has
     * read the fixed values or the aux entries: the window needs the bytes of its rows alone, and the window after it
     * copies those it read for the rest.
     */
    void fitRows(long rowLo, long rowHi) {
        fileRowLo = rowLo + fileShift;
        fileRowHi = rowHi + fileShift;
        if (isReading()) {
            final WindowBuffer buffer = driver == null ? data : aux;
            final long lo = driver == null ? fileRowLo << slotShift : driver.getAuxVectorOffset(fileRowLo);
            final long hi = driver == null ? fileRowHi << slotShift : driver.getAuxVectorSize(fileRowHi);
            buffer.fit(lo, hi);
            neededBytes = hi - lo;
        }
    }

    void free() {
        aux.free();
        data.free();
        slots.close();
        auxAddress = auxSize = dataAddress = dataSize = 0;
    }

    /**
     * The bytes of memory the buffers of the column hold.
     */
    long getCapacity() {
        return aux.getCapacity() + data.getCapacity() + slots.getCapacity() * Integer.BYTES;
    }

    /**
     * The bytes of the data of the first {@code rowCount} rows of a window of every row of its range in the order of the
     * scan, from the last row to the first when {@code isBackward}, which the aux entries the window has read tell.
     */
    long getDataBytes(long rowCount, boolean isBackward) {
        assert driver != null;
        final long auxBase = aux.payload() - driver.getAuxVectorOffset(fileRowLo);
        final long firstRow = isBackward ? fileRowHi - rowCount : fileRowLo;
        return driver.getDataVectorSizeAt(auxBase, firstRow + rowCount - 1) - driver.getDataVectorOffset(auxBase, firstRow);
    }

    /**
     * The bytes of the first {@code rowCount} rows of a window of every row of its range in the order of the scan: their
     * values, or their aux entries and data.
     */
    long getRowBytes(long rowCount, boolean isBackward) {
        if (driver == null) {
            return rowCount << slotShift;
        }
        final long firstRow = isBackward ? fileRowHi - rowCount : fileRowLo;
        final long auxBytes = driver.getAuxVectorSize(firstRow + rowCount) - driver.getAuxVectorOffset(firstRow);
        return isAuxOnly ? auxBytes : auxBytes + getDataBytes(rowCount, isBackward);
    }

    /**
     * Whether the window reads values of the column into its buffers: it reads the column, which has values in the rows
     * of the window.
     */
    boolean isReading() {
        return isRead && !isAbsent;
    }

    /**
     * Whether the window reads the data of a column of variable size, see {@link #isReading()}.
     */
    boolean isReadingData() {
        return isReading() && driver != null && !isAuxOnly;
    }

    /**
     * Readies the column for rows {@code [rowLo, rowHi)} of {@code partition}, whose file rows are the rows of the
     * partition shifted by {@code shift}, which the window reads when {@code isRead}, and gives back its memory when not.
     * With {@code isAuxOnlyOverride}, a variable-size column reads only its aux entries for this window even when the
     * partition itself opens its data file.
     */
    void prepare(IoPartition partition, long shift, long rowLo, long rowHi, boolean isRead, boolean isAuxOnlyOverride) {
        fileShift = shift - partition.getTop(index);
        fileRowLo = rowLo + fileShift;
        fileRowHi = rowHi + fileShift;
        isAbsent = fileRowHi <= 0 || !partition.hasFile(index);
        isAuxOnly = partition.isAuxOnly(index) || (isAuxOnlyOverride && driver != null);
        assert !isRead || isAbsent || fileRowLo >= 0 : "window straddles the top of a column";
        this.isRead = isRead;
        if (!isRead) {
            free();
        }
        aux.reset();
        data.reset();
        slots.clear();
        auxAddress = auxSize = dataAddress = dataSize = neededBytes = 0;
    }

    /**
     * Binds the column, which holds no memory, to the tracker that charges the memory it takes from now on.
     */
    void setMemoryTracker(@Nullable MemoryTracker tracker) {
        aux.setMemoryTracker(tracker);
        data.setMemoryTracker(tracker);
        slots.setMemoryTracker(tracker);
    }

    /**
     * Credits {@code tracker}, which charges the buffers of the column, with the bytes they hold, and frees them later
     * without a tracker.
     */
    void untrack(MemoryTracker tracker) {
        aux.untrack();
        data.untrack();
        Unsafe.releaseHeldMemory(slots.getCapacity() * Integer.BYTES, tracker);
        slots.setMemoryTracker(null);
    }
}
