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

import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The latest candidate of each key of a latest read that no newer frame has found, among the claimed rows: the newest
 * row of the key that passes the candidate predicate, the residual of the scan, which the driver evaluates newest
 * first, in runs that double while no candidate passes. The keys come from the published bitmap index snapshot of the
 * partition, or from its frozen backward posting reader, whose covering sidecar a covered read reads; a claim reads them
 * now through a reader that needs a single owner. The read of the keys takes the first read of the morsel, and hands the
 * read over to the rows it found, in the order of the read: to a {@link CoveredSelection} for a covered read, see
 * {@link MorselSource#readKeyRows()} otherwise. The columns of the candidate predicate of a Parquet frame decode once for
 * the morsel, in storage of their own that no batch reads, and the winners publish copies of their values.
 */
final class LatestSelection extends RowSelection {
    private final BitmapSnapshot bitmap;
    // the rows the candidates of a latest read evaluate, bound to the columns of the candidate predicate; null without
    // a predicate
    private final @Nullable BatchView candidates;
    private final @Nullable BatchLatestPredicate predicate;
    private final KeySelections selections;
    // the latest candidates of the keys read so far
    private final DirectIntList winners = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private @Nullable int[] heapWinners;
    private int heapWinnerCount;
    private boolean isUsingHeapWinners;
    // whether the candidates are bound to the columns of the morsel
    private boolean isColumnsBound;
    // the storage the columns of the candidate predicate decode into for the morsel, which no batch reads: the winners
    // publish copies of their values; null while the source reads no candidates
    private @Nullable FrameStorages.FrameStorage candidateStorage;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the candidates of the key read last, which its predicate has not evaluated yet
    private int count;
    // the rows of the open key of a claim that reads the rows, which their reader gets back
    private @Nullable RowCursor cursor;
    private long indexRowLo;
    // whether the read of the key at keyIndex has begun
    private boolean isKeyOpen;
    private int keyHi;
    private int keyIndex;
    private int keyLo;
    // null once the claim has read the rows
    private @Nullable DirectIntList keys;
    private @Nullable int[] heapKeys;
    private IndexScan latest;
    // the candidates of the key the predicate evaluates next
    private int limit;
    // the frozen backward posting reader of the partition, or null
    private @Nullable AbstractPostingIndexReader postingReader;
    // the reader of a claim that reads the rows, which a wait of the candidate predicate leaves here, or null
    private @Nullable IndexReader reader;
    // the covered columns a covered read reads from the sidecar of the posting reader, or null
    private @Nullable int[] requiredIncludes;
    // the rows of the key and their covered values, which a covered read reads
    private CoveringRowCursor sidecar;

    /**
     * Owns {@code predicate}, the candidate predicate, or null.
     */
    LatestSelection(MorselSource source, KeySelections selections, @Nullable BatchLatestPredicate predicate) {
        super(source);
        this.selections = selections;
        this.bitmap = new BitmapSnapshot(source.configuration);
        this.predicate = predicate;
        this.candidates = predicate != null ? new BatchView(source.metadata.getColumnCount()) : null;
    }

    @Override
    boolean isWindowable() {
        return super.isWindowable() && requiredIncludes == null;
    }

    @Override
    @Nullable BatchView next() {
        read();
        return source.selection.next();
    }

    /**
     * Reads the latest candidates of the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} from the published
     * bitmap index snapshot at {@code slot} of {@code snapshots} when the morsel opens.
     */
    LatestSelection ofBitmap(LongList snapshots, int slot, DirectIntList keys, int keyLo, int keyHi, long indexRowLo, IndexScan latest) {
        bitmap.of(snapshots, slot, indexRowLo);
        return of(null, keys, keyLo, keyHi, indexRowLo, null, latest);
    }

    /**
     * Reads the latest candidates of the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} through the frozen
     * backward posting reader {@code reader} when the morsel opens, and the values of {@code requiredIncludes} from its
     * covering sidecar unless null.
     */
    LatestSelection ofPosting(AbstractPostingIndexReader reader, DirectIntList keys, int keyLo, int keyHi, long indexRowLo, @Nullable int[] requiredIncludes, IndexScan latest) {
        this.heapKeys = null;
        return of(reader, keys, keyLo, keyHi, indexRowLo, requiredIncludes, latest);
    }

    LatestSelection ofPosting(AbstractPostingIndexReader reader, int[] heapKeys, int keyLo, int keyHi, long indexRowLo, @Nullable int[] requiredIncludes, IndexScan latest) {
        this.heapKeys = heapKeys;
        return of(reader, null, keyLo, keyHi, indexRowLo, requiredIncludes, latest);
    }

    @Override
    void open() {
        if (keys == null && heapKeys == null) {
            // the claim has read the rows
            source.readKeyRows();
            return;
        }
        begin();
        if (isCovered()) {
            if (isFastDenseLatest()) {
                selections.covered.beginLatest(keyHi - keyLo);
            } else {
                selections.covered.begin();
            }
        }
    }

    @Override
    @Nullable Throwable release(@Nullable Throwable failure) {
        bitmap.close();
        winners.close();
        heapWinnerCount = 0;
        isUsingHeapWinners = false;
        failure = Misc.freeBestEffort(failure, cursor);
        cursor = null;
        reader = null;
        keys = null;
        heapKeys = null;
        latest = null;
        postingReader = null;
        requiredIncludes = null;
        sidecar = null;
        return failure;
    }

    /**
     * The columns the candidate predicate reads, or null for a read without a predicate or one that reads no column.
     */
    @Nullable IntHashSet candidateColumns() {
        return predicate != null && predicate.columns.size() > 0 ? predicate.columns : null;
    }

    @Nullable BatchLatestPredicate predicate() {
        return predicate;
    }

    /**
     * Frees the candidate predicate.
     */
    @Nullable Throwable closePredicate(@Nullable Throwable failure) {
        failure = Misc.freeBestEffort(failure, predicate);
        Misc.free(candidates);
        return failure;
    }

    /**
     * Copies the values of the columns of the candidate predicate of the {@code count} rows of the packed window the
     * source decoded last, in their packed order, out of the columns the candidates decoded, into storage of the window,
     * which its batches read.
     */
    void copyCandidates(int count) {
        final DirectLongList packedRows = windows.getPackedRows();
        final BatchMapping rows = candidates.getIntList(0);
        rows.clear();
        for (int i = 0; i < count; i++) {
            rows.add((int) packedRows.get(i));
        }
        final BatchView values = source.storages.storage().values;
        for (int i = 0, n = predicate.columns.size(); i < n; i++) {
            final int columnIndex = predicate.columns.get(i);
            final ColumnView column = candidates.getColumn(columnIndex);
            column.mapIndexed(rows);
            final ColumnBuffer buffer = values.getBuffer(columnIndex, source.metadata.getColumnType(columnIndex));
            buffer.clear();
            buffer.appendColumn(column, 0, count);
            windows.addCopiedBytes(buffer.getAppendedBytes());
        }
    }

    /**
     * Resets per-morsel candidate predicate and active key-read state when a driver leaves its morsel early.
     */
    @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        if (predicate != null) {
            try {
                predicate.leaveMorsel();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        failure = Misc.freeBestEffort(failure, cursor);
        cursor = null;
        reader = null;
        keys = null;
        heapKeys = null;
        return releaseCandidates(failure);
    }

    /**
     * Prepares the read for the execution of {@code executionContext}.
     */
    void open(SqlExecutionContext executionContext) {
        winners.setMemoryTracker(executionContext.getMemoryTracker());
        circuitBreaker = executionContext.getCircuitBreaker();
    }

    /**
     * Opens the candidate predicate, if any, for an execution.
     */
    void openPredicate(SqlExecutionContext executionContext) throws SqlException {
        if (predicate != null) {
            candidates.open(executionContext.getMemoryTracker());
            predicate.open(source, executionContext);
        }
    }

    /**
     * Reads the latest candidates of the claimed rows of {@code keys} through {@code reader}, which reads backward and
     * needs a single owner, now. After a wait of the candidate predicate the same claim goes on where it stopped.
     */
    LatestSelection readNow(IndexReader reader, DirectIntList keys, long indexRowLo, IndexScan latest) {
        if (this.reader == null) {
            this.heapKeys = null;
            of(null, keys, 0, (int) keys.size(), indexRowLo, null, latest);
            this.reader = reader;
            begin();
        }
        readKeys();
        this.reader = null;
        this.keys = null;
        this.heapKeys = null;
        beginWinners();
        return this;
    }

    LatestSelection readNow(IndexReader reader, int[] heapKeys, int keyCount, long indexRowLo, IndexScan latest) {
        if (this.reader == null) {
            this.heapKeys = heapKeys;
            of(null, null, 0, keyCount, indexRowLo, null, latest);
            this.reader = reader;
            begin();
        }
        readKeys();
        this.reader = null;
        this.keys = null;
        this.heapKeys = null;
        beginWinners();
        return this;
    }

    /**
     * Lets go of the columns the candidates of the morsel decoded into.
     */
    @Nullable Throwable releaseCandidates(@Nullable Throwable failure) {
        if (candidateStorage != null) {
            final FrameStorages.FrameStorage released = candidateStorage;
            candidateStorage = null;
            return released.release(failure);
        }
        return failure;
    }

    /**
     * Lets go of what the candidate predicate holds for the execution.
     */
    @Nullable Throwable releasePredicate(@Nullable Throwable failure) {
        if (predicate != null) {
            failure = predicate.release(failure);
            failure = candidates.release(failure);
        }
        return failure;
    }

    /**
     * Adds {@code row}, the latest candidate of the key at {@code position} of the latest read.
     */
    private void addLatest(int position, int row) {
        winners.add(row);
        latest.found(position, source.claimedSerial);
    }

    private boolean isFastDenseLatest() {
        return predicate == null && postingReader != null && latest != null && latest.isListedLatestOrder() && source.isDirectLocal();
    }

    private int keyAt(int index) {
        return heapKeys != null ? heapKeys[index] : keys.get(index);
    }

    private void begin() {
        // a latest read claims whole frames, so that its rows, which end at the last row claimed, are the newest ones
        assert source.claimedRowLo == 0;
        isColumnsBound = false;
        isKeyOpen = false;
        keyIndex = keyLo;
        count = 0;
        winners.clear();
        heapWinnerCount = 0;
        isUsingHeapWinners = false;
    }

    /**
     * Puts the rows found in the order of the read.
     */
    private void beginWinners() {
        if (isUsingHeapWinners) {
            selections.keyRows.beginRows(heapWinners, heapWinnerCount, source.claimedRowHi, source.scan.isRowBackward());
            heapWinnerCount = 0;
            isUsingHeapWinners = false;
            return;
        }
        selections.keyRows.beginRows(winners, source.claimedRowHi, source.scan.isRowBackward());
    }

    /**
     * The rows of the candidates that the predicate evaluates next.
     */
    private DirectIntList candidateRows() {
        assert predicate != null;
        return candidates.getIntList(0);
    }

    private boolean isCovered() {
        return requiredIncludes != null;
    }

    /**
     * Whether the kernel reads the rows of the keys from the bitmap index: there is no predicate that tells the latest one.
     */
    private boolean isKernelRead() {
        return postingReader == null && predicate == null;
    }

    private void mapCandidates(BatchMapping rows) {
        for (int i = 0; i < predicate.columns.size(); i++) {
            candidates.getColumn(predicate.columns.get(i)).mapIndexed(rows);
        }
        mapCandidateIds(rows);
        candidates.setRowCount((int) rows.size());
    }

    private void mapCandidateIds(BatchMapping rows) {
        candidates.setRowIds(source.morselFrame.getRowIdOffset(), -1).mapIndexed(rows);
    }

    private LatestSelection of(@Nullable AbstractPostingIndexReader reader, @Nullable DirectIntList keys, int keyLo, int keyHi, long indexRowLo,
                               @Nullable int[] requiredIncludes, IndexScan latest) {
        this.postingReader = reader;
        this.keys = keys;
        this.keyLo = keyLo;
        this.keyHi = keyHi;
        this.indexRowLo = indexRowLo;
        this.requiredIncludes = requiredIncludes;
        this.latest = latest;
        return this;
    }

    /**
     * Binds the candidates to the columns their predicate reads, of the claimed rows, in storage of their own that no
     * batch reads: the rows of a decoded frame decode once, through the progress of the morsel.
     */
    private void openCandidates() {
        final IntHashSet columns = candidateColumns();
        if (columns != null) {
            // a morsel binds its candidates once, and its end lets go of their storage
            assert candidateStorage == null;
            final MorselSource source = this.source;
            final FrameStorages.FrameStorage storage = source.storages.takeSpare(false);
            candidateStorage = storage;
            final PageFrameMemory memory;
            if (source.isDecoded) {
                windows.beginProgress(source.scan.isRowBackward());
                memory = windows.decodeColumns(storage, columns, source.claimedRowLo, source.claimedRowHi);
            } else {
                memory = source.morselFrame;
            }
            for (int i = 0; i < columns.size(); i++) {
                final int col = columns.get(i);
                source.publish(col, source.claimedRowHi, candidates.getColumn(col), memory, storage, null);
            }
        }
    }

    /**
     * Begins the rows of the key at {@code keyIndex}, from the newest.
     */
    private void openKey() {
        final MorselSource source = this.source;
        final int rowHi = source.claimedRowHi;
        final int key = keyAt(keyIndex);
        if (isCovered()) {
            sidecar = predicate == null
                    ? selections.posting.ofLast(postingReader, key, indexRowLo, indexRowLo + rowHi - 1, requiredIncludes)
                    : selections.posting.of(postingReader, key, indexRowLo, indexRowLo + rowHi - 1, requiredIncludes);
        } else if (reader != null) {
            cursor = reader.getCursor(key, indexRowLo, indexRowLo + rowHi - 1);
            selections.keyRows.beginCursor(cursor);
        } else if (postingReader != null) {
            if (predicate == null) {
                selections.keyRows.beginPostingLast(postingReader, key, indexRowLo, rowHi);
            } else {
                selections.keyRows.beginPostingKey(postingReader, key, indexRowLo, 0, rowHi);
            }
        } else {
            selections.keyRows.beginBitmap(bitmap, keys, keyIndex, keyIndex + 1, 0, rowHi, true);
        }
        isKeyOpen = true;
        limit = 1;
    }

    /**
     * Reads the latest candidate of each key from the one the read reached on, and hands the read over to the rows
     * found. A wait of the candidate predicate leaves the read where it stopped, which the next read resumes.
     */
    private void read() {
        final MorselSource source = this.source;
        if (isKernelRead()) {
            latest.readLatest(bitmap, keyLo, keyHi, source.claimedSerial, source.claimedRowHi, winners);
        } else {
            readKeys();
        }
        if (isCovered()) {
            if (selections.covered.isLatestMode()) {
                selections.covered.finishLatest();
            } else {
                selections.covered.order();
            }
        } else {
            beginWinners();
            source.readKeyRows();
        }
    }

    /**
     * Evaluates the candidates of the key at {@code keyIndex}, a run after another, until one passes.
     */
    private void readKey() {
        if (predicate == null) {
            if (isCovered()) {
                final int row = sidecar.readSingle();
                if (row >= 0) {
                    selections.covered.append(sidecar, CoveredSelection.symbolOf(keyAt(keyIndex)), 0, row);
                    latest.found(keyIndex, source.claimedSerial);
                }
                return;
            }
            final long found = winners.size();
            selections.keyRows.next(winners, 1);
            if (winners.size() > found) {
                latest.found(keyIndex, source.claimedSerial);
            }
            return;
        }
        while (count > 0 || readRun()) {
            final int winner = predicate.first(candidates);
            count = 0;
            if (winner >= 0) {
                final int row = candidateRows().get(winner);
                if (isCovered()) {
                    selections.covered.append(sidecar, CoveredSelection.symbolOf(keyAt(keyIndex)), winner, row);
                    latest.found(keyIndex, source.claimedSerial);
                } else {
                    addLatest(keyIndex, row);
                }
                return;
            }
            limit = Math.min(limit * 2, BatchRuntime.BATCH_ROW_COUNT);
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        }
    }

    /**
     * Reads the latest candidate of each key from the one the read reached on.
     */
    private void readKeys() {
        final int serial = source.claimedSerial;
        if (predicate == null && postingReader != null && !isKeyOpen) {
            readPostingKeys(serial);
            return;
        }
        for (; keyIndex < keyHi; keyIndex++) {
            if (!isKeyOpen) {
                if (latest.isFoundBefore(keyIndex, serial)) {
                    continue;
                }
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                openKey();
            }
            readKey();
            cursor = Misc.free(cursor);
            isKeyOpen = false;
        }
    }

    private void readPostingKeys(int serial) {
        final MorselSource source = this.source;
        final AbstractPostingIndexReader postingReader = this.postingReader;
        final PostingCursor posting = selections.posting;
        final DirectIntList keys = this.keys;
        final int[] heapKeys = this.heapKeys;
        final IndexScan latest = this.latest;
        final long lo = indexRowLo;
        final long hi = lo + source.claimedRowHi - 1;
        final boolean covered = isCovered();
        final boolean fastDenseLatest = covered && selections.covered.isLatestMode();
        final int[] includes = this.requiredIncludes;
        final int remainingKeys = keyHi - keyIndex;
        int[] hw = null;
        if (!covered && remainingKeys > 0) {
            if (remainingKeys <= 256) {
                if (heapWinners == null || heapWinners.length < remainingKeys) {
                    heapWinners = new int[Math.max(16, remainingKeys)];
                }
                hw = heapWinners;
                isUsingHeapWinners = true;
                heapWinnerCount = 0;
            } else {
                winners.ensureCapacity(remainingKeys);
            }
        }
        int unitStart = keyIndex;
        int newlyFound = 0;
        try {
            for (; keyIndex < keyHi; keyIndex++) {
                if (latest.isFoundBefore(keyIndex, serial)) {
                    continue;
                }
                if (((keyIndex - keyLo) & 63) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                final int key = heapKeys != null ? heapKeys[keyIndex] : keys.get(keyIndex);
                final int row = posting.readLast(postingReader, key, lo, hi, includes);
                if (row >= 0) {
                    if (fastDenseLatest) {
                        selections.covered.appendLatest(posting.current(), CoveredSelection.symbolOf(key), row);
                    } else if (covered) {
                        selections.covered.append(posting.current(), CoveredSelection.symbolOf(key), 0, row);
                    } else if (hw != null) {
                        hw[heapWinnerCount++] = row;
                    } else {
                        winners.add(row);
                    }
                    if (latest.markFound(keyIndex, serial)) {
                        if ((keyIndex >>> IndexScan.LATEST_UNIT_SHIFT) != (unitStart >>> IndexScan.LATEST_UNIT_SHIFT)) {
                            latest.addFound(unitStart, newlyFound);
                            unitStart = keyIndex;
                            newlyFound = 1;
                        } else {
                            newlyFound++;
                        }
                    }
                }
            }
        } finally {
            if (newlyFound > 0) {
                latest.addFound(unitStart, newlyFound);
            }
        }
    }

    /**
     * Reads the next run of candidates of the key, at most {@code limit}, for the predicate; false when it has no more.
     */
    private boolean readRun() {
        final MorselSource source = this.source;
        final DirectIntList rows = candidateRows();
        rows.clear();
        if (isCovered()) {
            rows.ensureCapacity(limit);
            count = sidecar.readRun(rows.getAddress(), limit, 0);
            rows.setPos(count);
            if (count > 0) {
                selections.covered.rows().bindCandidates(candidates, predicate.columns, sidecar, CoveredSelection.symbolOf(keyAt(keyIndex)), count);
                mapCandidateIds(candidates.getIntList(0));
            }
            return count > 0;
        }
        selections.keyRows.next(rows, limit);
        count = (int) rows.size();
        if (count > 0) {
            if (!isColumnsBound) {
                openCandidates();
                isColumnsBound = true;
            }
            mapCandidates(candidates.getIntList(0));
        }
        return count > 0;
    }
}
