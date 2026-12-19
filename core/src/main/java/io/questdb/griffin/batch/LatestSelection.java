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

import io.questdb.cairo.EmptyRowCursor;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The latest candidate of each key of a latest read that no newer frame has found, among the claimed rows: the newest
 * row of the key that passes the candidate predicate, the residual of the scan, which the driver evaluates newest
 * first, in runs that double while no candidate passes. The keys come from the published bitmap index snapshot of the
 * partition, its frozen backward posting reader, whose covering sidecar a covered read reads, or the implicit NULL
 * key of a partition without an index; a claim reads them now through a reader that needs a single owner. The read
 * of the keys takes the first read of the morsel, and hands the read over to the rows it found: a
 * {@link CoveredSelection} for a covered read, a {@link MergedRowsSelection} otherwise. The columns of the candidate
 * predicate of a Parquet frame decode once for the morsel, in storage of their own that no batch reads, and the winners
 * publish copies of their values.
 */
final class LatestSelection extends RowSelection {
    private final BitmapSnapshot bitmap;
    // the rows the candidates of a latest read evaluate, bound to the columns of the candidate predicate; null without
    // a predicate
    private final @Nullable BatchView candidates;
    private final NullRows nullRows = new NullRows();
    private final @Nullable BatchLatestPredicate predicate;
    // whether the candidates are bound to the columns of the morsel
    private boolean areColumnsBound;
    // the storage the columns of the candidate predicate decode into for the morsel, which no batch reads: the winners
    // publish copies of their values; null while the source reads no candidates
    private @Nullable FrameStorages.FrameStorage candidateStorage;
    // the candidates of the key read last, which its predicate has not evaluated yet
    private int count;
    private @Nullable RowCursor cursor;
    private long indexRowLo;
    // whether the partition has no index, so that every row has the NULL key
    private boolean isImplicitNulls;
    private int keyHi;
    private int keyIndex;
    private int keyLo;
    private IntList keys;
    private IndexScan latest;
    // the candidates of the key the predicate evaluates next
    private int limit;
    // the frozen backward posting reader of the partition, or null
    private @Nullable IndexReader postingReader;
    // the covered columns a covered read reads from the sidecar of the posting reader, or null
    private @Nullable int[] requiredIncludes;

    /**
     * Owns {@code predicate}, the candidate predicate, or null.
     */
    LatestSelection(MorselSource source, @Nullable BatchLatestPredicate predicate) {
        super(source);
        this.bitmap = new BitmapSnapshot(source);
        this.predicate = predicate;
        this.candidates = predicate != null ? new BatchView(source.scan.getColumnCount()) : null;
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
     * Reads the latest candidates of the claimed rows of {@code keys} from the published bitmap index snapshot at
     * {@code slot} of {@code snapshots} when the morsel opens.
     */
    LatestSelection ofBitmap(LongList snapshots, int slot, IntList keys, long indexRowLo, IndexScan latest) {
        bitmap.of(snapshots, slot, indexRowLo);
        return of(null, keys, 0, keys.size(), indexRowLo, null, false, latest);
    }

    /**
     * Reads the latest candidates of the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} of a partition
     * without an index, whose rows all have the NULL key, when the morsel opens.
     */
    LatestSelection ofImplicitNulls(IntList keys, int keyLo, int keyHi, IndexScan latest) {
        return of(null, keys, keyLo, keyHi, 0, null, true, latest);
    }

    /**
     * Reads the latest candidates of the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} through the frozen
     * backward posting reader {@code reader} when the morsel opens, and the values of {@code requiredIncludes} from its
     * covering sidecar unless null.
     */
    LatestSelection ofPosting(IndexReader reader, IntList keys, int keyLo, int keyHi, long indexRowLo, @Nullable int[] requiredIncludes, IndexScan latest) {
        return of(reader, keys, keyLo, keyHi, indexRowLo, requiredIncludes, false, latest);
    }

    @Override
    void open() {
        assert cursor == null;
        areColumnsBound = false;
        keyIndex = keyLo;
        count = 0;
        limit = 1;
        if (isCovered()) {
            source.covered.begin();
        } else {
            source.merged.beginRows(keyHi - keyLo);
        }
    }

    @Override
    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = Misc.freeBestEffort(failure, cursor);
        cursor = null;
        keys = null;
        latest = null;
        postingReader = null;
        requiredIncludes = null;
        return failure;
    }

    /**
     * The columns the candidate predicate reads, or null for a read without a predicate or one that reads no column.
     */
    @Nullable IntHashSet candidateColumns() {
        return predicate != null && predicate.columns.size() > 0 ? predicate.columns : null;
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
     * Opens the candidate predicate for an execution.
     */
    void openPredicate(SqlExecutionContext executionContext) throws SqlException {
        if (predicate != null) {
            candidates.open(executionContext.getMemoryTracker());
            predicate.open(source, executionContext);
        }
    }

    /**
     * Reads the latest candidates of the claimed rows of {@code keys} through {@code reader}, which reads backward and
     * needs a single owner, now, and returns the rows found.
     */
    MergedRowsSelection readNow(IndexReader reader, IntList keys, long indexRowLo, IndexScan latest) {
        this.latest = latest;
        final MorselSource source = this.source;
        final MergedRowsSelection merged = source.merged;
        final int keyCount = keys.size();
        merged.beginRows(keyCount);
        openCandidates();
        final int rowLo = source.claimedRowLo;
        final int serial = source.claimedSerial;
        final long lo = indexRowLo + rowLo;
        final long hi = indexRowLo + source.claimedRowHi - 1;
        for (int i = 0; i < keyCount; i++) {
            if (latest.isFoundBefore(i, serial)) {
                continue;
            }
            int found = -1;
            try (RowCursor rows = rowIdCursor(reader, keys.getQuick(i), lo, hi)) {
                while (found < 0 && rows.hasNext()) {
                    final int candidateRow = rowLo + (int) rows.next();
                    if (predicate == null) {
                        found = candidateRow;
                    } else {
                        final BatchMapping candidateRows = candidates.getIntList(0);
                        candidateRows.clear();
                        candidateRows.add(candidateRow);
                        mapCandidates(candidateRows);
                        if (predicate.first(candidates) == 0) {
                            found = candidateRow;
                        }
                    }
                }
            }
            addLatest(i, found);
        }
        merged.endRows(true);
        return merged;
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
            candidates.release();
        }
        return failure;
    }

    /**
     * Adds {@code row}, the latest candidate of the key at {@code position} of the latest read, unless -1.
     */
    private void addLatest(int position, int row) {
        if (row >= 0) {
            source.merged.addRow(row);
            latest.found(position, source.claimedSerial);
        }
    }

    private boolean isCovered() {
        return requiredIncludes != null;
    }

    private void mapCandidates(BatchMapping rows) {
        for (int i = 0; i < predicate.columns.size(); i++) {
            candidates.getColumn(predicate.columns.get(i)).mapIndexed(rows);
        }
        final MorselSource source = this.source;
        candidates.setRowIds(source.morselFrame.getRowIdOffset(), -1).mapIndexed(rows);
        candidates.setRowCount((int) rows.size());
    }

    private LatestSelection of(@Nullable IndexReader reader, IntList keys, int keyLo, int keyHi, long indexRowLo,
                               @Nullable int[] requiredIncludes, boolean isImplicitNulls, IndexScan latest) {
        this.postingReader = reader;
        this.keys = keys;
        this.keyLo = keyLo;
        this.keyHi = keyHi;
        this.indexRowLo = indexRowLo;
        this.requiredIncludes = requiredIncludes;
        this.isImplicitNulls = isImplicitNulls;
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

    private RowCursor openKey(int key) {
        if (postingReader != null) {
            final MorselSource source = this.source;
            return postingReader.getDetachedCursor(key, indexRowLo + source.claimedRowLo, indexRowLo + source.claimedRowHi - 1, requiredIncludes);
        }
        if (isImplicitNulls) {
            return key == 0 ? nullRows.of(source.claimedRowHi - source.claimedRowLo) : EmptyRowCursor.INSTANCE;
        }
        return bitmap.cursor(0, key, true);
    }

    /**
     * Reads the latest candidate of each key from the one the read reached on, and hands the read over to the rows
     * found. A wait of the candidate predicate leaves the read where it stopped, which the next read resumes.
     */
    private void read() {
        final boolean isCovered = isCovered();
        final int serial = source.claimedSerial;
        while (keyIndex < keyHi) {
            final int key = keys.getQuick(keyIndex);
            if (cursor == null) {
                if (latest.isFoundBefore(keyIndex, serial)) {
                    keyIndex++;
                    continue;
                }
                cursor = openKey(key);
                limit = 1;
            }
            if (isCovered || predicate != null) {
                if (readKey(key == 0 ? SymbolTable.VALUE_IS_NULL : key - 1, isCovered)) {
                    continue;
                }
            } else if (cursor.hasNext()) {
                addLatest(keyIndex, source.claimedRowLo + (int) cursor.next());
            }
            cursor = Misc.free(cursor);
            keyIndex++;
        }
        if (isCovered) {
            source.covered.order(keyHi - keyLo > 1);
        } else {
            final MergedRowsSelection merged = source.merged;
            merged.endRows(true);
            merged.deliver();
        }
    }

    /**
     * Evaluates the next run of candidates of the key read last, of SYMBOL key {@code symbolKey}, and returns whether
     * the key has more to evaluate: none passed and the cursor has more.
     */
    private boolean readKey(int symbolKey, boolean isCovered) {
        final MorselSource source = this.source;
        final CoveredIndexRows covered = isCovered ? source.covered.rows() : null;
        final CoveringRowCursor sidecar;
        if (isCovered) {
            if (!(cursor instanceof CoveringRowCursor coveringCursor)) {
                return false;
            }
            sidecar = coveringCursor;
            if (count == 0) {
                count = covered.readRun(sidecar, limit);
                if (count > 0 && predicate != null) {
                    covered.bindCandidates(sidecar, symbolKey, candidates, predicate.columns, count,
                            source.morselFrame.getRowIdOffset() + source.claimedRowLo);
                }
            }
        } else {
            sidecar = null;
            if (count == 0) {
                final BatchMapping rows = candidates.getIntList(0);
                rows.clear();
                while (rows.size() < limit && cursor.hasNext()) {
                    rows.add(source.claimedRowLo + (int) cursor.next());
                }
                count = (int) rows.size();
                if (count > 0) {
                    if (!areColumnsBound) {
                        openCandidates();
                        areColumnsBound = true;
                    }
                    mapCandidates(rows);
                }
            }
        }
        if (count == 0) {
            return false;
        }
        final int winner = predicate == null ? 0 : predicate.first(candidates);
        count = 0;
        if (winner < 0) {
            limit = Math.min(limit * 2, BatchRuntime.BATCH_ROW_COUNT);
            return true;
        }
        if (sidecar != null) {
            covered.append(sidecar, symbolKey, source.claimedRowLo, winner, 1, true);
            latest.found(keyIndex, source.claimedSerial);
        } else {
            addLatest(keyIndex, candidates.getIntList(0).get(winner));
        }
        return false;
    }

    /**
     * Every claimed row, relative to the first, from the last: the rows of the NULL key of a partition without an index.
     */
    private static final class NullRows implements RowCursor {
        private int next;

        @Override
        public boolean hasNext() {
            return next >= 0;
        }

        @Override
        public long next() {
            return next--;
        }

        private NullRows of(int rows) {
            next = rows - 1;
            return this;
        }
    }
}
