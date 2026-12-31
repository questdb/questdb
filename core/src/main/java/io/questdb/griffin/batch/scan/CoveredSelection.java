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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.SourceRowCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The claimed rows of keys {@code [keyLo, keyHi)} of a covering index read, whose values the frozen posting reader of the
 * partition has, too. The index lists the rows of one key in the order of the read, with their values in the same order, so
 * each batch takes its rows into storage of its own, as those of {@link StreamedRowsSelection} do. The rows of several keys
 * are put in order all at once, for which the storage of the morsel holds them, and the batches read them by their places
 * there. A covered latest read hands its read over once it has the row of each key, see {@link #order}.
 */
final class CoveredSelection extends RowSelection {
    private final KeySelections selections;
    private @Nullable CoveredIndexRows covered;
    // the rows of the only key, or null where the storage holds all rows of the morsel
    private @Nullable CoveringRowCursor cursor;
    private long indexRowLo;
    // whether storage.values.getIntList(0) holds row permutation places; false for dense latest output
    private boolean isIndexed;
    private boolean isLatestMode;
    // true when storage.values was already populated under the claim lock from a residual Delta SourceRowCursor
    private boolean isPreDrained;
    // pending residual Delta latest candidate filtering (evaluated in next() outside the claim lock so WAL waits suspend safely)
    private @Nullable IndexScan deltaLatestScan;
    private int deltaLatestSerial;
    private int deltaLatestCursor;
    private boolean isDeltaLatestPrepared;
    private int keyHi;
    private int keyLo;
    private DirectIntList keys;
    private @Nullable AbstractPostingIndexReader reader;
    private int @Nullable [] requiredIncludes;
    // the rows the storage holds that the source has not published yet
    private int row;
    private int rowHi;
    // the rows of several keys, one key after the other
    private @Nullable DirectIntList unsorted;

    CoveredSelection(MorselSource source, KeySelections selections) {
        super(source);
        this.selections = selections;
    }

    @Override
    boolean isWindowable() {
        return false;
    }

    @Override
    @Nullable BatchView next() {
        final MorselSource source = this.source;
        if (deltaLatestScan != null) {
            filterDeltaLatestCandidates();
        }
        if (cursor != null) {
            return nextOfKey();
        }
        if (row == rowHi) {
            return null;
        }
        final int rowCount = Math.min(source.batchRows, rowHi - row);
        if (!isIndexed && covered.usesLatestSlab()) {
            source.publishCoveredSlab(covered, row, rowCount);
        } else {
            final long places = isIndexed ? source.storages.storage().values.getIntList(0).getAddress() + ((long) row << 2) : 0;
            source.publishCovered(covered, places, row, rowCount);
        }
        row += rowCount;
        return source.batch;
    }

    /**
     * Reads the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} and the values of {@code requiredIncludes}
     * through the frozen posting reader {@code reader} when the morsel opens.
     */
    CoveredSelection of(AbstractPostingIndexReader reader, DirectIntList keys, int keyLo, int keyHi, long indexRowLo, int[] requiredIncludes) {
        this.reader = reader;
        this.keys = keys;
        this.keyLo = keyLo;
        this.keyHi = keyHi;
        this.indexRowLo = indexRowLo;
        this.requiredIncludes = requiredIncludes;
        this.isPreDrained = false;
        this.deltaLatestScan = null;
        this.isDeltaLatestPrepared = false;
        return this;
    }

    /**
     * Drains up to {@code maxRows} covered rows from a residual Delta {@link SourceRowCursor} under the scan claim
     * lock into this driver's writable storage so downstream stages can process the chunk in parallel.
     *
     * @param isPositioned true when {@code sourceCursor} already sits on an unconsumed hit from a prior {@code hasNext()} call
     * @return true when {@code sourceCursor} has another hit positioned for the next chunk
     */
    boolean drainSourceCursor(
            SourceRowCursor sourceCursor,
            int maxRows,
            boolean isPositioned,
            @Nullable SqlExecutionCircuitBreaker cb
    ) {
        final MorselSource source = this.source;
        final FrameStorages.FrameStorage storage = source.storages.storage();
        cursor = null;
        isIndexed = false;
        isLatestMode = false;
        isPreDrained = true;
        deltaLatestScan = null;
        isDeltaLatestPrepared = false;
        covered.begin(storage.values);
        final DirectIntList rows = storage.rows;
        rows.clear();
        final boolean isBackward = source.scan.isRowBackward();
        int count = 0;
        boolean hasRow = isPositioned;
        boolean isExhausted = false;
        while (count < maxRows) {
            if (!hasRow && !sourceCursor.hasNext()) {
                isExhausted = true;
                break;
            }
            if ((count & 255) == 0 && cb != null) {
                cb.statefulThrowExceptionIfTripped();
            }
            hasRow = false;
            final long ordinal = sourceCursor.nextOrdinal();
            covered.appendCoveringRow(storage.values, sourceCursor, sourceCursor.getCursorSymbolKey());
            rows.add(isBackward ? Integer.MAX_VALUE - (int) ordinal : (int) ordinal);
            count++;
        }
        row = 0;
        rowHi = count;
        return !isExhausted && (hasRow || sourceCursor.hasNext());
    }

    /**
     * Drains up to {@code maxRows} latest covered rows from a backward residual Delta {@link SourceRowCursor} under
     * the scan claim lock. When {@code hasCandidatePredicate} is false, deduplicates keys directly during drain;
     * when true, retains candidate rows for predicate filtering in {@link #next()} outside the claim lock.
     *
     * @param isPositioned true when {@code sourceCursor} already sits on an unconsumed hit from a prior {@code hasNext()} call
     * @return true when {@code sourceCursor} has another hit positioned for the next chunk and {@code latest} is not complete
     */
    boolean drainSourceCursorLatest(
            SourceRowCursor sourceCursor,
            int maxRows,
            boolean isPositioned,
            @Nullable SqlExecutionCircuitBreaker cb,
            IndexScan latest,
            int serial,
            boolean hasCandidatePredicate
    ) {
        final MorselSource source = this.source;
        final FrameStorages.FrameStorage storage = source.storages.storage();
        cursor = null;
        isIndexed = false;
        isLatestMode = true;
        isPreDrained = true;
        deltaLatestScan = null;
        isDeltaLatestPrepared = false;
        covered.begin(storage.values);
        final DirectIntList rows = storage.rows;
        rows.clear();
        final DirectIntList keyPositions = hasCandidatePredicate ? storage.values.getIntList(0) : null;
        if (keyPositions != null) {
            keyPositions.clear();
        }
        int count = 0;
        boolean hasRow = isPositioned;
        boolean isExhausted = false;
        while (count < maxRows && !latest.isComplete()) {
            if (!hasRow && !sourceCursor.hasNext()) {
                isExhausted = true;
                break;
            }
            if ((count & 255) == 0 && cb != null) {
                cb.statefulThrowExceptionIfTripped();
            }
            hasRow = false;
            final long ordinal = sourceCursor.nextOrdinal();
            final int symbolKey = sourceCursor.getCursorSymbolKey();
            final int pos = latest.findKeyPosition(TableUtils.toIndexKey(symbolKey));
            if (pos < 0) {
                continue;
            }
            if (!hasCandidatePredicate) {
                final int claim = latest.claimFound(pos, serial);
                if (claim != IndexScan.LATEST_REJECTED) {
                    if (claim == IndexScan.LATEST_FIRST) {
                        latest.addFound(pos, 1);
                    }
                    covered.appendCoveringRow(storage.values, sourceCursor, symbolKey);
                    rows.add(Integer.MAX_VALUE - (int) ordinal);
                    count++;
                }
            } else if (!latest.isFoundBefore(pos, serial)) {
                covered.appendCoveringRow(storage.values, sourceCursor, symbolKey);
                rows.add(Integer.MAX_VALUE - (int) ordinal);
                keyPositions.add(pos);
                count++;
            }
        }
        row = 0;
        rowHi = count;
        if (hasCandidatePredicate && count > 0) {
            deltaLatestScan = latest;
            deltaLatestSerial = serial;
            deltaLatestCursor = 0;
        }
        return !isExhausted && !latest.isComplete() && (hasRow || sourceCursor.hasNext());
    }

    @Override
    void open() {
        if (isPreDrained) {
            return;
        }
        final MorselSource source = this.source;
        if (keyHi - keyLo == 1) {
            cursor = cursorOf(keyLo);
            return;
        }
        final DirectIntList rows = begin();
        for (int i = keyLo; i < keyHi; i++) {
            final CoveringRowCursor cursor = cursorOf(i);
            int count;
            do {
                count = appendRun(cursor, symbolOf(keys.get(i)), rows, BatchRuntime.BATCH_ROW_COUNT);
            } while (count > 0);
        }
        order();
    }

    @Override
    @Nullable Throwable release(@Nullable Throwable failure) {
        if (covered != null) {
            covered.release();
        }
        cursor = null;
        isIndexed = false;
        isLatestMode = false;
        isPreDrained = false;
        deltaLatestScan = null;
        deltaLatestSerial = 0;
        deltaLatestCursor = 0;
        isDeltaLatestPrepared = false;
        keys = null;
        reader = null;
        requiredIncludes = null;
        unsorted = null;
        row = rowHi = 0;
        return failure;
    }

    static int symbolOf(int key) {
        return key == 0 ? SymbolTable.VALUE_IS_NULL : key - 1;
    }

    /**
     * Appends row {@code first} of the run that {@code cursor} read last, row {@code row} of the frame, to the rows of the
     * morsel.
     */
    void append(CoveringRowCursor cursor, int symbolKey, int first, int row) {
        covered.append(source.storages.storage().values, cursor, symbolKey, first, 1, source.scan.isRowBackward());
        unsorted.add(row);
    }

    /**
     * Begins the rows of the morsel, the values of all of which its storage holds, and returns the empty list of them.
     */
    DirectIntList begin() {
        cursor = null;
        isIndexed = true;
        isLatestMode = false;
        isPreDrained = false;
        deltaLatestScan = null;
        isDeltaLatestPrepared = false;
        covered.begin(source.storages.storage().values);
        unsorted = selections.keyRows.beginSort();
        return unsorted;
    }

    void close() {
        covered = Misc.free(covered);
    }

    /**
     * Begins dense single-row latest collection into pre-sized storage buffers without sorting.
     */
    void beginLatest(int expectedRows) {
        cursor = null;
        isIndexed = false;
        isLatestMode = true;
        isPreDrained = false;
        deltaLatestScan = null;
        isDeltaLatestPrepared = false;
        final FrameStorages.FrameStorage storage = source.storages.storage();
        if (!covered.beginLatest(storage.values, expectedRows)) {
            storage.rows.clear();
            if (expectedRows > 0) {
                storage.rows.ensureCapacity(expectedRows);
            }
        }
    }

    /**
     * Appends one latest covered row directly into the dense buffers opened by {@link #beginLatest}.
     */
    void appendLatest(CoveringRowCursor cursor, int symbolKey, int row) {
        covered.appendLatest(cursor, symbolKey, row);
        if (!covered.usesLatestSlab()) {
            source.storages.storage().rows.add(row);
        }
    }

    /**
     * Finishes dense latest collection and publishes directly without indirection or sorting.
     */
    void finishLatest() {
        final MorselSource source = this.source;
        covered.finishLatest();
        source.selection = this;
        row = 0;
        rowHi = covered.usesLatestSlab() ? covered.latestCount() : (int) source.storages.storage().rows.size();
    }

    boolean isLatestMode() {
        return isLatestMode;
    }

    /**
     * Opens the covered values of an execution, of the {@code symbolTables} of the source's columns.
     */
    void openRows(int[] coveringMapping, ObjList<SymbolTable> symbolTables, @Nullable BufferOwner symbolOwner, @Nullable ExecutionMemory memory, @Nullable MemoryTracker tracker, boolean allowLatestSlab) {
        if (covered == null) {
            covered = new CoveredIndexRows(source.metadata, coveringMapping);
        }
        covered.open(symbolTables, symbolOwner, memory, tracker, allowLatestSlab);
    }

    /**
     * Puts the rows appended since {@link #begin()} in the order of the read, and reads the batches of the morsel from
     * them: the selection of the source from now on.
     */
    void order() {
        final MorselSource source = this.source;
        source.selection = this;
        final FrameStorages.FrameStorage storage = source.storages.storage();
        selections.keyRows.sort(storage.rows, storage.values.getIntList(0), source.claimedRowLo, source.claimedRowHi, source.scan.isRowBackward());
        row = 0;
        rowHi = (int) storage.rows.size();
    }

    CoveredIndexRows rows() {
        return covered;
    }

    /**
     * Appends the next run of {@code cursor}, at most {@code limit} rows, to {@code rows} and their values to the storage,
     * and returns the number of its rows.
     */
    private int appendRun(CoveringRowCursor cursor, int symbolKey, DirectIntList rows, int limit) {
        rows.ensureCapacity(limit);
        final int count = cursor.readRun(rows.getAddress() + (rows.size() << 2), limit, source.claimedRowLo);
        if (count > 0) {
            rows.setPos(rows.size() + count);
            covered.append(source.storages.storage().values, cursor, symbolKey, 0, count, source.scan.isRowBackward());
        }
        return count;
    }

    private CoveringRowCursor cursorOf(int keyIndex) {
        return selections.posting.of(reader, keys.get(keyIndex), indexRowLo + source.claimedRowLo, indexRowLo + source.claimedRowHi - 1, requiredIncludes);
    }

    /**
     * The next batch of the only key, in storage of its own.
     */
    private @Nullable BatchView nextOfKey() {
        final MorselSource source = this.source;
        final FrameStorages.FrameStorage storage = source.storages.takeWindow();
        covered.begin(storage.values);
        final DirectIntList rows = storage.rows;
        rows.clear();
        final int limit = source.batchRows;
        int count = 1;
        while (count > 0 && rows.size() < limit) {
            count = appendRun(cursor, symbolOf(keys.get(keyLo)), rows, limit - (int) rows.size());
        }
        if (rows.size() == 0) {
            return null;
        }
        source.publishCovered(covered, 0, 0, (int) rows.size());
        return source.batch;
    }

    /**
     * Filters pre-drained residual Delta latest candidates through the latest candidate predicate outside the claim
     * lock, compacting winning row indices into {@code storage.values.getIntList(0)} and their frame row ids into
     * {@code storage.rows}.
     */
    private void filterDeltaLatestCandidates() {
        final MorselSource source = this.source;
        final FrameStorages.FrameStorage storage = source.storages.storage();
        final DirectIntList rows = storage.rows;
        final DirectIntList places = storage.values.getIntList(0);
        final BatchLatestPredicate predicate = selections.latest.predicate();
        assert predicate != null;
        covered.publish(storage.values, source.batch, 0, 0, rowHi, storage);
        predicate.prepare(source.batch);
        if (!isDeltaLatestPrepared) {
            isDeltaLatestPrepared = true;
            row = 0;
        }
        int winners = row;
        for (int i = deltaLatestCursor; i < rowHi; i++) {
            deltaLatestCursor = i;
            final int pos = places.get(i);
            if (!deltaLatestScan.isFoundBefore(pos, deltaLatestSerial) && predicate.holds(i)) {
                final int claim = deltaLatestScan.claimFound(pos, deltaLatestSerial);
                if (claim != IndexScan.LATEST_REJECTED) {
                    if (claim == IndexScan.LATEST_FIRST) {
                        deltaLatestScan.addFound(pos, 1);
                    }
                    places.set(winners, i);
                    rows.set(winners, rows.get(i));
                    winners++;
                    row = winners;
                }
            }
            deltaLatestCursor = i + 1;
        }
        deltaLatestScan = null;
        isDeltaLatestPrepared = false;
        isIndexed = true;
        row = 0;
        rowHi = winners;
    }
}
