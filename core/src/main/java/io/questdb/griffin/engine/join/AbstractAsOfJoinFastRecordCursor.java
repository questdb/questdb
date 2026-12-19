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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TimeFrame;
import io.questdb.cairo.sql.TimeFrameCursor;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;

/**
 * Abstract base class for ASOF join record cursors with fast path optimization.
 */
public abstract class AbstractAsOfJoinFastRecordCursor implements NoRandomAccessRecordCursor {
    // The column index where slave columns start.
    protected final int columnSplit;
    // Number of rows to look ahead in linear scan.
    protected final int lookahead;
    // Index of the timestamp column in the master cursor.
    protected final int masterTimestampIndex;
    // Scale factor for master timestamps to normalize to nanoseconds.
    protected final long masterTimestampScale;
    // The combined record containing master and slave columns.
    protected final OuterJoinRecord record;
    // Index of the timestamp column in the slave cursor.
    protected final int slaveTimestampIndex;
    // Scale factor for slave timestamps to normalize to nanoseconds.
    protected final long slaveTimestampScale;
    private final ObjList<NullIncludingSymbolTable> nullSymbolTables = new ObjList<>(0);
    // Circuit breaker for cancellation checks during frame scans.
    protected SqlExecutionCircuitBreaker circuitBreaker;
    // The lookahead timestamp value.
    protected long lookaheadTimestamp = Long.MIN_VALUE;
    // The master record cursor.
    protected RecordCursor masterCursor;
    // The current master record.
    protected Record masterRecord;
    // Current slave frame index.
    protected int slaveFrameIndex = -1;
    // Current row within the slave frame.
    protected long slaveFrameRow = Long.MIN_VALUE;
    // Slave record A, used for internal navigation.
    protected Record slaveRecA;
    // Slave record B, used inside the user-facing OuterJoinRecord.
    protected Record slaveRecB;
    // Current slave time frame.
    protected TimeFrame slaveTimeFrame;
    // The slave time frame cursor.
    protected TimeFrameCursor slaveTimeFrameCursor;

    /**
     * Constructs a new ASOF join cursor.
     *
     * @param columnSplit          the column index where slave columns start
     * @param nullRecord           the null record to use when no slave match is found
     * @param masterTimestampIndex the timestamp column index in master
     * @param masterTimestampType  the timestamp column type in master
     * @param slaveTimestampIndex  the timestamp column index in slave
     * @param slaveTimestampType   the timestamp column type in slave
     * @param lookahead            number of rows to look ahead in linear scan
     */
    public AbstractAsOfJoinFastRecordCursor(
            int columnSplit,
            Record nullRecord,
            int masterTimestampIndex,
            int masterTimestampType,
            int slaveTimestampIndex,
            int slaveTimestampType,
            int lookahead
    ) {
        this.columnSplit = columnSplit;
        this.record = new OuterJoinRecord(columnSplit, nullRecord);
        this.masterTimestampIndex = masterTimestampIndex;
        this.slaveTimestampIndex = slaveTimestampIndex;
        this.lookahead = lookahead;
        if (masterTimestampType == slaveTimestampType) {
            masterTimestampScale = slaveTimestampScale = 1L;
        } else {
            masterTimestampScale = ColumnType.getTimestampDriver(masterTimestampType).toNanosScale();
            slaveTimestampScale = ColumnType.getTimestampDriver(slaveTimestampType).toNanosScale();
        }
    }

    /**
     * The error of a slave whose first row has a NULL designated timestamp, which only a sub-query that declares its
     * designated timestamp can produce. NULL sorts first, so the first row is the only one of an ordered slave that
     * can hold it.
     */
    public static CairoException nullSlaveTimestamp() {
        return CairoException.nonCritical().put("designated timestamp column cannot be NULL");
    }

    /**
     * Scales a timestamp by the given scale factor.
     *
     * @param timestamp the timestamp to scale
     * @param scale     the scale factor, always positive
     * @return the scaled timestamp, clamped to Long.MAX_VALUE or Long.MIN_VALUE on overflow
     */
    public static long scaleTimestamp(long timestamp, long scale) {
        if (scale == 1 || timestamp == Long.MIN_VALUE) {
            return timestamp;
        }
        try {
            return Math.multiplyExact(timestamp, scale);
        } catch (ArithmeticException e) {
            // May "overflow" when micros scale to nanos. Saturate towards the limit the value
            // overflowed towards - a window's lower bound reaches below the epoch once its frame
            // saturates, and clamping that to the end of time would invert the window.
            return timestamp > 0 ? Long.MAX_VALUE : Long.MIN_VALUE;
        }
    }

    /**
     * The factor that brings timestamps of {@code type} to the unit in which they compare with timestamps of
     * {@code otherType}: 1 when the types are the same, the nanosecond factor of {@code type} otherwise.
     */
    public static long timestampScale(int type, int otherType) {
        return type == otherType ? 1 : ColumnType.getTimestampDriver(type).toNanosScale();
    }

    @Override
    public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
        masterCursor.calculateSize(circuitBreaker, counter);
    }

    @Override
    public void close() {
        final RecordCursor master = masterCursor;
        masterCursor = null;
        final TimeFrameCursor slave = slaveTimeFrameCursor;
        slaveTimeFrameCursor = null;
        nullSymbolTables.clear();
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, master), slave));
    }

    @Override
    public void expectLimitedIteration() {
        masterCursor.expectLimitedIteration();
    }

    @Override
    public Record getRecord() {
        return record;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        if (columnIndex < columnSplit) {
            return masterCursor.getSymbolTable(columnIndex);
        }
        final int slaveCol = columnIndex - columnSplit;
        return NullIncludingSymbolTable.wrapBorrowed(
                slaveTimeFrameCursor.getSymbolTable(slaveCol),
                slaveCol,
                nullSymbolTables
        );
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        if (columnIndex < columnSplit) {
            return masterCursor.newSymbolTable(columnIndex);
        }
        return NullIncludingSymbolTable.wrapOwned(
                slaveTimeFrameCursor.newSymbolTable(columnIndex - columnSplit)
        );
    }

    /**
     * Initializes this cursor with the master and slave cursors.
     *
     * @param masterCursor   the master record cursor
     * @param slaveCursor    the slave time frame cursor
     * @param circuitBreaker the query execution circuit breaker
     */
    public void of(RecordCursor masterCursor, TimeFrameCursor slaveCursor, SqlExecutionCircuitBreaker circuitBreaker) {
        this.masterCursor = masterCursor;
        this.slaveTimeFrameCursor = slaveCursor;
        this.slaveTimeFrame = slaveCursor.getTimeFrame();
        this.circuitBreaker = circuitBreaker;
        masterRecord = masterCursor.getRecord();
        slaveRecA = slaveCursor.getRecord();
        slaveRecB = slaveCursor.getRecordB();
        record.of(masterRecord, slaveRecB);
        lookaheadTimestamp = Long.MIN_VALUE;
        slaveFrameRow = Long.MIN_VALUE;
        slaveFrameIndex = -1;
        toTop();
    }

    /**
     * Binds the per-query native memory tracker for any native heap this cursor
     * owns directly (for example, the master and slave {@code SingleRecordSink}
     * targets in keyed ASOF variants). The factory calls this before
     * {@link #of(RecordCursor, TimeFrameCursor, SqlExecutionCircuitBreaker)} so the first {@code reopen()}
     * triggered inside {@code of()} allocates under the bound tracker.
     * <p>
     * Default no-op for cursors that do not own native heap state.
     */
    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
    }

    @Override
    public boolean isSizeCheap() {
        return masterCursor == null || masterCursor.isSizeCheap();
    }

    @Override
    public long size() {
        return masterCursor.size();
    }

    @Override
    public long sizeEstimate() {
        return masterCursor != null ? masterCursor.sizeEstimate() : -1;
    }

    @Override
    public long sizeUpperBound() {
        return masterCursor != null ? masterCursor.sizeUpperBound() : -1;
    }

    @Override
    public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
        masterCursor.skipRows(rowCount, maxRowsAfterSkip);
    }

    @Override
    public void toTop() {
        lookaheadTimestamp = Long.MIN_VALUE;
        slaveFrameIndex = -1;
        slaveFrameRow = Long.MIN_VALUE;
        record.hasSlave(false);
        masterCursor.toTop();
        slaveTimeFrameCursor.toTop();
    }

    private long binarySearchScanDown(long v, long low, long high, long totalRowLo) {
        for (long i = high - 1; i >= low; i--) {
            slaveTimeFrameCursor.recordAtRowIndex(slaveRecA, i);
            long that = scaleTimestamp(slaveRecA.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
            // Here the code differs from the original C code:
            // We want to find the last row with value less *or equal* to v
            // while the original code find the first row with value greater than v.
            if (that <= v) {
                return i;
            }
        }
        // all values are greater than v, return totalRowLo - 1
        return totalRowLo - 1;
    }

    private long binarySearchScrollDown(long low, long high, long value) {
        long data;
        do {
            if (low < high) {
                low++;
            } else {
                return low;
            }
            slaveTimeFrameCursor.recordAtRowIndex(slaveRecA, low);
            data = scaleTimestamp(slaveRecA.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
        } while (data == value);
        return low - 1;
    }

    /**
     * Returns true if the slave cursor has been advanced to a row with timestamp greater than the master timestamp.
     * This means we do not have to scan the slave cursor further, e.g., by binary search.
     *
     * @param masterTimestamp master timestamp
     * @return true if the slave cursor has been advanced to a row with timestamp greater than the master timestamp, false otherwise
     */
    private boolean linearScan(long masterTimestamp) {
        final long scanHi = Math.min(slaveFrameRow + lookahead, slaveTimeFrame.getRowHi());
        while (slaveFrameRow < scanHi || (lookaheadTimestamp == masterTimestamp && slaveFrameRow < slaveTimeFrame.getRowHi())) {
            slaveTimeFrameCursor.recordAt(slaveRecA, Rows.toRowID(slaveFrameIndex, slaveFrameRow));
            lookaheadTimestamp = scaleTimestamp(slaveRecA.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
            if (lookaheadTimestamp > masterTimestamp) {
                return true;
            }
            record.hasSlave(true);
            slaveTimeFrameCursor.recordAt(slaveRecB, Rows.toRowID(slaveFrameIndex, slaveFrameRow));
            slaveFrameRow++;
        }
        return false;
    }

    private boolean openSlaveFrame(long masterTimestamp) {
        if (slaveFrameIndex == -1) {
            // First lookup: use seekEstimate to skip to the target's vicinity,
            // avoiding O(N) linear scan through all preceding frames.
            final long nativeTimestamp = slaveTimestampScale == 1 ? masterTimestamp : masterTimestamp / slaveTimestampScale;
            slaveTimeFrameCursor.seekEstimate(nativeTimestamp);
        }

        // Forward scan: use estimated timestamp boundaries and only open promising frames.
        while (slaveTimeFrameCursor.next()) {
            if (masterTimestamp < scaleTimestamp(slaveTimeFrame.getTimestampEstimateLo(), slaveTimestampScale)) {
                // Reached a frame after the searched timestamp; scan previous frames.
                break;
            }
            if (masterTimestamp < scaleTimestamp(slaveTimeFrame.getTimestampEstimateHi(), slaveTimestampScale)) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                if (slaveTimeFrameCursor.open() < 1) {
                    // Empty frame, keep scanning forward.
                    continue;
                }
                if (masterTimestamp < scaleTimestamp(slaveTimeFrame.getTimestampLo(), slaveTimestampScale)) {
                    // The frame is after the master timestamp; scan previous frames.
                    break;
                }
                // The frame is what we need, so we can search through its rows.
                slaveFrameIndex = slaveTimeFrame.getFrameIndex();
                slaveFrameRow = masterTimestamp < scaleTimestamp(slaveTimeFrame.getTimestampHi(), slaveTimestampScale) - 1
                        ? slaveTimeFrame.getRowLo()
                        : slaveTimeFrame.getRowHi() - 1;
                return true;
            }
            circuitBreaker.statefulThrowExceptionIfTripped();
        }

        // Backward scan: we passed the searched timestamp or reached the last frame.
        while (slaveTimeFrameCursor.prev() && slaveFrameIndex != slaveTimeFrame.getFrameIndex()) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            if (slaveTimeFrameCursor.open() > 0) {
                // We were scanning backwards, so position to the last row.
                slaveFrameIndex = slaveTimeFrame.getFrameIndex();
                slaveFrameRow = slaveTimeFrame.getRowHi() - 1;
                return true;
            }
        }
        return false;
    }

    /**
     * Finds the last value less or equal to the master timestamp.
     * Both rowLo and rowHi are inclusive.
     * When multiple rows have the same matching timestamp, the last one is returned.
     * When all rows have timestamps greater than the master timestamp, rowLo - 1 is returned.
     *
     * @param masterTimestamp the master timestamp to search for
     * @param rowLo           the low row index (inclusive)
     * @param rowHi           the high row index (inclusive)
     * @return the row index of the last matching value
     */
    protected long binarySearch(long masterTimestamp, long rowLo, long rowHi) {
        // this is the same algorithm as implemented in C (util.h)
        // template<class T, class V>
        // inline int64_t binary_search(T *data, V value, int64_t low, int64_t high, int32_t scan_dir)
        // please ensure these implementations are in sync
        //
        // there is a notable difference in the algo: the original C code returns an insertion point
        // when there is no match, while we return the last row with value less than or equal to v

        // we expect to use binary search only after linearSearch()
        // this means we expect the slaveRecA to be already set to the right frame.
        // this invariant allows us to avoid calling slaveCursor.recordAt()
        // and we can call cheaper slaveCursor.recordAtRowIndex()
        assert Rows.toPartitionIndex(slaveRecA.getRowId()) == slaveFrameIndex;

        long low = rowLo;
        long high = rowHi;
        while (high - low > 65) {
            final long mid = (low + high) >>> 1;
            slaveTimeFrameCursor.recordAtRowIndex(slaveRecA, mid);
            long midVal = scaleTimestamp(slaveRecA.getTimestamp(slaveTimestampIndex), slaveTimestampScale);

            if (midVal < masterTimestamp) {
                low = mid;
            } else if (midVal > masterTimestamp) {
                high = mid - 1;
            } else {
                // In case of multiple equal values, find the last
                return binarySearchScrollDown(mid, high, midVal);
            }
        }

        return binarySearchScanDown(masterTimestamp, low, high + 1, rowLo);
    }

    /**
     * Advances the slave cursor to find the matching record for the given master timestamp.
     *
     * @param masterTimestamp the master timestamp to match
     */
    protected void nextSlave(long masterTimestamp) {
        while (true) {
            if (slaveTimeFrame.isOpen() && slaveTimeFrame.getFrameIndex() == slaveFrameIndex) {
                // Scan a few rows to speed up self-join/identical tables cases.
                if (linearScan(masterTimestamp)) {
                    return;
                }
                if (slaveFrameRow < slaveTimeFrame.getRowHi()) {
                    // Fall back to binary search.
                    // Find the last value less or equal to the master timestamp.
                    long foundRow = binarySearch(masterTimestamp, slaveFrameRow, slaveTimeFrame.getRowHi() - 1);
                    if (foundRow < slaveFrameRow) {
                        // All searched timestamps are greater than the master timestamp.
                        // Linear scan must have found the row.
                        return;
                    }
                    slaveFrameRow = foundRow;
                    record.hasSlave(true);
                    slaveTimeFrameCursor.recordAt(slaveRecB, Rows.toRowID(slaveFrameIndex, slaveFrameRow));
                    long slaveTimestamp = scaleTimestamp(slaveRecB.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
                    if (slaveFrameRow < slaveTimeFrame.getRowHi() - 1) {
                        // Set lookaheadTimestamp to the first one larger than masterTimestamp, and return
                        slaveTimeFrameCursor.recordAt(slaveRecA, Rows.toRowID(slaveFrameIndex, slaveFrameRow + 1));
                        lookaheadTimestamp = scaleTimestamp(slaveRecA.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
                        return;
                    }
                    lookaheadTimestamp = slaveTimestamp;
                    if (slaveTimestamp == masterTimestamp) {
                        // We've found the row, so there is no point in checking the next partition.
                        return;
                    }
                }
            }
            if (!openSlaveFrame(masterTimestamp)) {
                return;
            }
        }
    }
}
