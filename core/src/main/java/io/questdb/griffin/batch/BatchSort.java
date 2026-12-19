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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.orderby.SortColumn;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * ORDER BY and its LIMIT. Encodes the sort keys and a locator of each row, and reads the other columns of the rows it
 * emits only: over a scan that retains its rows and publishes every column of a row from its locator, such as a scan
 * of mapped frames, a row is its scan row id, which its entry holds; over a scan of explicit reads a row keeps its wide
 * columns by locator, which it reads back as it emits the row, and a copy of the others; otherwise a row keeps the
 * storage its batch reads where the batch's owners let it, and is copied otherwise, see {@link BatchPageRows}. A
 * projection the sort's payload computes is computed for the rows it emits, in batches whose rows take at most a share
 * of the query's memory limit. A limited sort periodically compacts its candidates and rejects rows beyond their
 * boundary.
 */
public final class BatchSort implements BatchOperator {
    // a sort with a LIMIT ends before its input when the LIMIT keeps no row
    static final BatchTraits LIMITED_TRAITS = BatchTraits.BLOCKING.earlyEnd();
    private static final int MIN_COMPACTION_ROWS = 4096;
    private final @Nullable LimitBounds bounds;
    private final BatchCopier copier;
    // the rows of the batches the sort emits
    private final EmittedBatches emission = new EmittedBatches();
    // the sort's own rows of the batch the payload computes its columns for
    private final @Nullable BatchView emitted;
    private final EncodedSortEntries encoded;
    // the entries of encoded, which the sort compacts and turns into the locators of the rows it emits
    private final DirectLongList entries;
    // publishes the columns of the rows the sort keeps by locator, or null
    private final @Nullable RowFetch fetch;
    private final BatchPageRows pageRows;
    // the input is the scan of a segment that keeps its native pages mapped, which rows may reference
    private final boolean canReferenceNativePages;
    private final boolean hasCandidateFilters;
    // the entries hold the scan row ids of the rows, whose locators publish every column, see countLocatedColumns
    private final boolean hasInlineLocators;
    // a copy of a retained row holds all its columns, of fixed-size values, which reference no storage
    private final boolean isCopiedWhole;
    // the rows keep the columns the scan locates by locator and a copy of the others, see BatchPageRows.Policy#LOCATE
    private final boolean isLocating;
    private final boolean isPresorted;
    private final boolean useSourceRowId;
    private final RecordMetadata metadata;
    // the projection the sort computes for the rows it emits, and its columns, or null
    private final @Nullable BatchOperator payload;
    private final @Nullable RecordMetadata payloadMetadata;
    private final BatchRecord record = new BatchRecord();
    // the rows of the scan the sort keeps by locator, whose columns it publishes through fetch as it emits them, or null
    private final @Nullable RetainedRows retainedRows;
    private final DirectIntList slots = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private SqlExecutionCircuitBreaker circuitBreaker;
    private long compactionTrigger;
    private int emitCount;
    private int emitPosition;
    private long groupKey;
    private boolean hasBoundary;
    // the sort stopped reading its input before it ended in this execution, see isEarlyStop
    private boolean hasStoppedEarly;
    private SymbolTableSource input;
    private long inputSize;
    private boolean isEarlyStop;
    private boolean isEmitting;
    private boolean isFirstN;
    // the payload computes the batch the sort emitted last
    private boolean isProjecting;
    private long keepCount;
    private MemoryTracker memoryTracker;
    // the rows of the input the sort read in this execution
    private long readRows;
    // the rows a copy of the retained rows takes at most, as the input reports its rows, 0 when the sort cannot tell or
    // keeps no copy of whole rows, see reserveRows
    private long reservedCopyRows;
    private BatchView rows;
    private long rowsBeforeGroup;
    private long rowsInGroup;
    private long skipFirst;
    private long skipLast;
    private BatchView spareRows;
    // the rows the sort keeps at most until a compaction, as the input reports its rows, which the first batch of the
    // input makes room for; 0 once it did, or when the sort cannot tell them, see openBounds
    private long unreservedRows;

    /**
     * {@code keys}: the 1-based indexes of the key columns, negative for DESC. {@code isPresorted}: the input
     * delivers the order of the first key. {@code workers}: the drivers of the execution, which sort the buckets of a
     * large sort in parallel. Owns {@code bounds} once constructed.
     */
    BatchSort(CairoConfiguration configuration, RecordMetadata metadata, IntList keys, @Nullable LimitBounds bounds,
              boolean isPresorted, int workers) throws SqlException {
        this(configuration, metadata, keys, bounds, isPresorted, false, null, null, null, null, workers);
    }

    /**
     * {@code candidates}: the top-k candidates of the drivers under the sort, which read the boundary of its LIMIT, or
     * null. {@code scanSegment}: the segment whose scan the sort is the first stage over, or null. A sort over it whose
     * columns are columns of the scan keeps the scan's rows by locator where the scan retains them, to publish the
     * located columns of the rows it emits, see {@link RowRetention}, and references its native pages where it keeps
     * them mapped. {@code payload}: the projection over the sorted rows that the sort computes for the
     * rows it emits, whose columns {@code payloadMetadata} describes, or null. Owns {@code bounds} and {@code payload}
     * once constructed.
     */
    BatchSort(CairoConfiguration configuration, RecordMetadata metadata, IntList keys, @Nullable LimitBounds bounds,
              boolean isPresorted, boolean useSourceRowId, @Nullable ObjList<BatchTopKCandidates> candidates,
              @Nullable DriverSegment scanSegment, @Nullable BatchOperator payload, @Nullable RecordMetadata payloadMetadata, int workers)
            throws SqlException {
        assert (payload == null) == (payloadMetadata == null);
        // an early stop compares the first word of the entries, which only an 8-byte leading key fills
        assert !isPresorted || ColumnType.sizeOf(metadata.getColumnType(SortColumn.columnIndex(keys.getQuick(0)))) == Long.BYTES;
        this.payload = payload;
        this.payloadMetadata = payloadMetadata;
        this.metadata = metadata;
        this.useSourceRowId = useSourceRowId;
        this.isPresorted = isPresorted;
        this.copier = BatchCopier.forExecution(metadata);
        this.pageRows = new BatchPageRows(metadata);
        this.rows = new BatchView(metadata.getColumnCount());
        this.spareRows = new BatchView(metadata.getColumnCount());
        this.bounds = bounds;
        this.hasCandidateFilters = candidates != null;
        if (candidates != null) {
            assert bounds != null;
            for (int i = 0; i < candidates.size(); i++) {
                candidates.getQuick(i).setBounds(bounds.getValues(), useSourceRowId);
            }
        }
        this.canReferenceNativePages = scanSegment != null && scanSegment.retainsNativePages();
        this.emitted = payload != null ? BatchView.ofBatches(metadata.getColumnCount()) : null;
        // last, as the scan owns the rows it keeps for the sort; the entries allocate nothing until they open
        final RetainedRows retained = scanSegment != null ? scanSegment.retainScanRows(null, keyColumns(keys), false) : null;
        final int columnCount = metadata.getColumnCount();
        this.hasInlineLocators = retained != null && countLocatedColumns(retained, columnCount) == columnCount;
        this.isLocating = retained != null && !hasInlineLocators && countLocatedColumns(retained, columnCount) > 0;
        // a scan that locates no column of the sort's rows leaves them to the sort's copy
        this.retainedRows = hasInlineLocators || isLocating ? retained : null;
        this.fetch = retainedRows != null ? retainedRows.newFetch() : null;
        this.encoded = new EncodedSortEntries(configuration, metadata, keys, useSourceRowId && !hasInlineLocators, workers);
        this.entries = encoded.getEntries();
        this.isCopiedWhole = !hasInlineLocators && copier.isFixedSize();
    }

    /**
     * The columns of the sort's keys {@code sortKeys}, which a scan that keeps the sort's rows decodes first.
     */
    private static IntHashSet keyColumns(IntList sortKeys) {
        final IntHashSet columns = new IntHashSet();
        for (int i = 0; i < sortKeys.size(); i++) {
            columns.add(SortColumn.columnIndex(sortKeys.getQuick(i)));
        }
        return columns;
    }

    /**
     * How many of the {@code columnCount} columns of the rows the locator of a row publishes, see
     * {@link RetainedRows#isLocated}: where it publishes every column, an entry holds the row id of its row and the sort
     * keeps no copy.
     */
    private static int countLocatedColumns(RetainedRows rows, int columnCount) {
        int count = 0;
        for (int i = 0; i < columnCount; i++) {
            if (rows.isLocated(i)) {
                count++;
            }
        }
        return count;
    }

    /**
     * The bytes the rows of {@code view}, which {@code types} describes, take in the columns that {@code traits} declares
     * computed, except those that map pages of the scan.
     */
    private static long computedBytes(BatchView view, RecordMetadata types, BatchTraits traits) {
        final int rowCount = view.getRowCount();
        // a payload that consumed its batch emits its rows
        assert rowCount > 0;
        long bytes = 0;
        for (int i = 0, n = types.getColumnCount(); i < n; i++) {
            final ColumnView column = view.getColumn(i);
            if (traits.inputColumn(i) == BatchTraits.COMPUTED && !column.isNativePage()) {
                bytes += BatchCopier.copyBytes(column, types.getColumnType(i), 0, rowCount);
            }
        }
        return bytes;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, payload);
        failure = Misc.freeBestEffort(failure, emitted);
        failure = Misc.freeBestEffort(failure, pageRows);
        failure = Misc.freeBestEffort(failure, record);
        failure = Misc.freeBestEffort(failure, encoded);
        failure = Misc.freeBestEffort(failure, bounds);
        failure = Misc.freeBestEffort(failure, rows);
        failure = Misc.freeBestEffort(failure, spareRows);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (isEmitting) {
            return emit(output);
        }
        output.setRowCount(0);
        if (unreservedRows > 0) {
            reserveRows();
        }
        final int rowCount = input.getRowCount();
        readRows += rowCount;
        final int slotBase = retainedRowCount();
        if ((long) slotBase + rowCount > Integer.MAX_VALUE) {
            // a slot and the output's row mappings are ints
            throw CairoException.nonCritical().put("ORDER BY cannot retain more than ").put(Integer.MAX_VALUE).put(" rows");
        }
        final int entrySize = encoded.getEntrySize();
        final int longsPerEntry = encoded.getLongsPerEntry();
        entries.ensureCapacity((long) rowCount * longsPerEntry);
        final long staged = entries.getAppendAddress();
        final int stagedCount = encodeFixedColumns(input, staged, slotBase);
        int runLo = 0;
        int row;
        if (stagedCount >= 0 && !hasBoundary) {
            row = stagedCount;
            entries.skip((long) row * longsPerEntry);
        } else {
            if (stagedCount < 0) {
                record.of(input);
            }
            final int count = stagedCount < 0 ? rowCount : stagedCount;
            int accepted = 0;
            for (row = 0; row < count; row++) {
                final long retained = entries.getAppendAddress();
                final long entry;
                if (stagedCount >= 0) {
                    entry = staged + (long) row * entrySize;
                } else {
                    entry = retained;
                    record.setRow(row);
                    encoded.encodeRow(record, entry, hasInlineLocators ? input.getRowId(row) : slotBase + accepted);
                    if (isEarlyStop && isPastLastGroup(Unsafe.getLong(entry))) {
                        encoded.reclaimKey(entry);
                        break;
                    }
                }
                if (hasBoundary && isBeyondBoundary(entry)) {
                    encoded.reclaimKey(entry);
                    if (runLo < row && !hasInlineLocators) {
                        appendRows(input, runLo, row);
                    }
                    runLo = row + 1;
                    continue;
                }
                if (entry != retained) {
                    Vect.memcpy(retained, entry, entrySize);
                    if (!hasInlineLocators) {
                        Unsafe.putLong(retained + entrySize - Long.BYTES, slotBase + accepted);
                    }
                }
                entries.skip(longsPerEntry);
                accepted++;
            }
        }
        if (runLo < row && !hasInlineLocators) {
            appendRows(input, runLo, row);
        }
        if (retainedRowCount() >= compactionTrigger) {
            compact();
        }
        if (row < rowCount) {
            hasStoppedEarly = true;
            startEmission();
            return emit(output);
        }
        return Progress.NEED_INPUT;
    }

    /**
     * Encodes the keys of the rows of {@code batch} into the entries from {@code entries} on, a key column at a time,
     * and returns the rows the sort keeps, those before an early stop; -1 where the keys encode a row at a time.
     */
    private int encodeFixedColumns(BatchView batch, long entries, int slotBase) {
        if (!encoded.canEncodeColumns(batch)) {
            return -1;
        }
        final int rowCount = batch.getRowCount();
        encoded.encodeColumns(batch, entries, 0, rowCount, 0, slotBase, useSourceRowId || hasInlineLocators);
        if (isEarlyStop) {
            for (int r = 0, entrySize = encoded.getEntrySize(); r < rowCount; r++) {
                if (isPastLastGroup(Unsafe.getLong(entries + (long) r * entrySize))) {
                    return r;
                }
            }
        }
        return rowCount;
    }

    private boolean isPastLastGroup(long leadingWord) {
        if (leadingWord != groupKey) {
            groupKey = leadingWord;
            rowsBeforeGroup += rowsInGroup;
            rowsInGroup = 0;
            if (rowsBeforeGroup >= keepCount) {
                return true;
            }
        }
        rowsInGroup++;
        return false;
    }

    @Override
    public Progress finish(BatchView output) {
        if (!isEmitting) {
            startEmission();
        }
        return emit(output);
    }

    @Override
    public int getColumnCount() {
        return payload != null ? payload.getColumnCount() : metadata.getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return payload != null ? payload.getSymbolTable(columnIndex) : input.getSymbolTable(columnIndex);
    }

    @Override
    public BatchTraits traits() {
        return bounds != null ? LIMITED_TRAITS : BatchTraits.BLOCKING;
    }

    @Override
    public boolean prepareInput() {
        return keepCount != 0;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return payload != null ? payload.newSymbolTable(columnIndex) : input.newSymbolTable(columnIndex);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        this.input = input;
        this.inputSize = inputSize;
        memoryTracker = executionContext.getMemoryTracker();
        pageRows.open(executionContext, canReferenceNativePages, retainedRows, isLocating ? BatchPageRows.Policy.LOCATE : BatchPageRows.Policy.PIN);
        if (retainedRows != null) {
            retainedRows.open(executionContext);
        }
        rows.open(memoryTracker);
        spareRows.open(memoryTracker);
        if (emitted != null) {
            emitted.open(memoryTracker);
        }
        slots.setMemoryTracker(memoryTracker);
        circuitBreaker = executionContext.getCircuitBreaker();
        encoded.open(input, executionContext);
        if (bounds == null) {
            isFirstN = true;
            keepCount = Long.MAX_VALUE;
            skipFirst = 0;
            skipLast = 0;
            openBounds(open);
        } else {
            bounds.initFunctions(input, executionContext);
            if (bounds.isWaiting()) {
                open.await(this::openBounds);
            } else {
                openBounds(open);
            }
        }
        if (payload != null) {
            if (payload.waitsAtOpen()) {
                open.await(this::openPayload);
            } else {
                open.then(this::openPayload);
            }
        }
    }

    private void openBounds(BatchOpen open) throws SqlException {
        if (bounds != null) {
            bounds.evaluate();
            final LimitBounds.Values values = bounds.getValues();
            isFirstN = values.isFirstN();
            keepCount = values.getLimit() < 0 ? Long.MAX_VALUE : values.getLimit();
            skipFirst = values.getSkipFirst();
            skipLast = values.getSkipLast();
        }
        isEarlyStop = isPresorted && isFirstN;
        final int minimum = hasCandidateFilters && keepCount <= BatchRuntime.BATCH_ROW_COUNT ? 0 : MIN_COMPACTION_ROWS;
        compactionTrigger = keepCount < Integer.MAX_VALUE ? Math.max(2 * keepCount, minimum) : Long.MAX_VALUE;
        reset();
        // the sort keeps an entry, and a locator and a copy of a row it does not keep by its scan row id, for each row of
        // its input until a compaction, which follows the batch that reaches the trigger: an input that tells its rows
        // gets room for that many once it delivers its first batch, where lists that double as they grow could take
        // twice what the rows take. A LIMIT 0 reads no row
        reservedCopyRows = 0;
        unreservedRows = 0;
        if (inputSize > 0 && keepCount > 0) {
            final long mostRows = compactionTrigger < Long.MAX_VALUE ? compactionTrigger - 1 + BatchRuntime.BATCH_ROW_COUNT : inputSize;
            unreservedRows = Math.min(inputSize, mostRows);
        }
    }

    private void openPayload(BatchOpen open) throws SqlException {
        payload.beginOpen(input, reportedSize(inputSize), open);
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        // an execution that ended before it emitted measured no batch
        sink.addEmittedBatch(isEmitting ? emission.getPeakBytes() : 0);
        if (hasStoppedEarly) {
            sink.addEarlyStoppedSort();
        }
        if (hasInlineLocators) {
            retainedRows.readEvidence(sink);
        } else {
            sink.addRowStore(rows.getOwnedSize() + spareRows.getOwnedSize() + pageRows.getLocatorBytes());
            sink.addRowStorePins(pageRows.getPeakOwnerCapacity(), pageRows.getOwnerCompactions());
            if (isLocating) {
                retainedRows.readEvidence(sink);
            }
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (retainedRows != null) {
            failure = retainedRows.release(failure);
        }
        try {
            pageRows.release();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        failure = rows.release(failure);
        failure = spareRows.release(failure);
        if (emitted != null) {
            failure = emitted.release(failure);
        }
        failure = Misc.freeBestEffort(failure, encoded);
        failure = Misc.freeBestEffort(failure, slots);
        input = null;
        memoryTracker = null;
        isProjecting = false;
        if (bounds != null) {
            failure = bounds.release(failure);
        }
        if (payload != null) {
            try {
                failure = payload.release(failure);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    @Override
    public long reportedSize(long inputSize) {
        return bounds == null ? inputSize : -1;
    }

    @Override
    public boolean retainsInput() {
        return true;
    }

    private void appendRows(BatchView input, int lo, int hi) {
        pageRows.append(input, lo, hi, copier, rows);
    }

    /**
     * Makes room for the entries of the rows the sort keeps until a compaction, and for their locators and copies where
     * it keeps any, at once: an execution whose input the sort never reads, under a LIMIT that keeps no row, takes none.
     */
    private void reserveRows() {
        entries.setCapacity(unreservedRows * encoded.getLongsPerEntry());
        if (!hasInlineLocators) {
            // the sort fails past the rows a slot can number
            final int copiedRows = (int) Math.min(unreservedRows, Integer.MAX_VALUE);
            pageRows.setCapacity(copiedRows);
            if (isCopiedWhole) {
                reservedCopyRows = copiedRows;
                copier.reserve(rows, copiedRows);
            }
        }
        unreservedRows = 0;
    }

    private int retainedRowCount() {
        return hasInlineLocators ? (int) (entries.size() / encoded.getLongsPerEntry()) : pageRows.size();
    }

    /**
     * Keeps the rows the LIMIT selects from the retained ones, renumbers their slots in input order, and makes the
     * one that ranks worst among them the boundary that later rows must beat.
     */
    private void compact() {
        final int rowCount = retainedRowCount();
        final int entrySize = encoded.getEntrySize();
        assert entries.size() == (long) rowCount * encoded.getLongsPerEntry() && keepCount < rowCount;
        encoded.sortEntries(rowCount, circuitBreaker, true);
        final long base = entries.getAddress();
        if (!isFirstN) {
            Vect.memmove(base, base + (rowCount - keepCount) * entrySize, keepCount * entrySize);
        }
        entries.setPos(keepCount * encoded.getLongsPerEntry());
        if (!hasInlineLocators) {
            final int slotOffset = entrySize - Long.BYTES;
            slots.setCapacity(rowCount);
            slots.setPos(rowCount);
            slots.zero(-1);
            for (long entry = base + slotOffset, hi = entry + keepCount * entrySize; entry < hi; entry += entrySize) {
                slots.set(Unsafe.getLong(entry), 0);
            }
            if (reservedCopyRows > 0) {
                // the copy the compaction fills keeps the rows the LIMIT selects, and then takes those the input has left
                copier.reserve(spareRows, Math.min(reservedCopyRows, keepCount + inputSize - readRows));
            }
            pageRows.compact(slots, copier, rows, spareRows);
            final BatchView compacted = spareRows;
            spareRows = rows;
            rows = compacted;
            for (long entry = base + slotOffset, hi = entry + keepCount * entrySize; entry < hi; entry += entrySize) {
                Unsafe.putLong(entry, slots.get(Unsafe.getLong(entry)));
            }
        }
        encoded.compactKeyHeap(keepCount);
        hasBoundary = true;
    }

    /**
     * Emits the next batch of the sorted rows, through the payload when there is one; a payload that waits or has more
     * output for the batch is called again with the same batch.
     */
    private Progress emit(BatchView output) {
        if (payload == null) {
            if (publish(output) > 0) {
                sizeEmission(output, null);
            }
            return emitPosition < emitCount ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
        }
        if (!isProjecting) {
            if (publish(emitted) == 0) {
                output.setRowCount(0);
                return Progress.FINISHED;
            }
            isProjecting = true;
        }
        isProjecting = payload.execute(emitted, output) == Progress.HAVE_MORE_OUTPUT;
        if (!isProjecting) {
            sizeEmission(emitted, output);
        }
        return isProjecting || emitPosition < emitCount ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
    }

    /**
     * Publishes the next sorted rows, at most the rows of the next batch of {@link #emission}, into {@code target} and
     * returns their count.
     */
    private int publish(BatchView target) {
        int rowCount = Math.min(emission.getRows(), emitCount - emitPosition);
        if (rowCount > 0) {
            if (hasInlineLocators) {
                fetch.fetch(entries, emitPosition, rowCount, target, 0, 0);
            } else {
                rowCount = pageRows.publish(entries.getAddress() + ((long) emitPosition << 2), rowCount, rows, target, 0, 0, fetch);
            }
            emitPosition += rowCount;
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        }
        target.setRowCount(rowCount);
        return rowCount;
    }

    /**
     * Sizes the batches the sort emits next, see {@link EmittedBatches}, from the batch it emitted last: the values it
     * published by locator into {@code published}, with the memory of the fetch that read them back, and those the
     * payload computed into {@code projected}.
     */
    private void sizeEmission(BatchView published, @Nullable BatchView projected) {
        final int rowCount = published.getRowCount();
        long valueBytes = projected != null ? computedBytes(projected, payloadMetadata, payload.traits()) : 0;
        long heldBytes = 0;
        if (retainedRows != null) {
            valueBytes += EmittedBatches.valueBytes(published, 0, metadata, rowCount, retainedRows);
            heldBytes = fetch.getHeldBytes();
        }
        emission.measure(rowCount, valueBytes, heldBytes);
    }

    /**
     * Whether the entry ranks after the boundary for FIRST N, before it for LAST N. Both hold key heap offsets.
     */
    private boolean isBeyondBoundary(long entry) {
        final int entrySize = encoded.getEntrySize();
        final boolean isVariable = encoded.isVariable();
        final long boundary = entries.getAddress() + (isFirstN ? keepCount - 1 : 0) * entrySize;
        int cmp = 0;
        for (int i = 0, n = isVariable ? 2 : encoded.getKeyLongs(); i < n && cmp == 0; i++) {
            cmp = Long.compareUnsigned(Unsafe.getLong(entry + ((long) i << 3)), Unsafe.getLong(boundary + ((long) i << 3)));
        }
        if (cmp == 0) {
            // Terminators delimit the variable columns, so keys equal in the prefix words are equal or both longer.
            if (isVariable && Unsafe.getLong(entry + EncodedSortEntries.VAR_LENGTH_OFFSET) > SortKeyEncoder.KEY_PREFIX_BYTES) {
                // the key tails decide; the next compaction ranks the row
                return false;
            }
            // equal keys: the tie words decide, a slot that follows every retained slot or a scan row id
            final long tieOffset = entrySize - Long.BYTES;
            cmp = Long.compareUnsigned(Unsafe.getLong(entry + tieOffset), Unsafe.getLong(boundary + tieOffset));
        }
        return isFirstN == cmp >= 0;
    }

    /**
     * Sorts the entries, keeps those the LIMIT selects and puts their scan row ids, or their slots, which the output
     * maps the copy through, in front of the entries, whose memory beyond them it frees. An emission of more than one
     * batch keeps the Parquet frames it decodes for the batches after, see {@link RetainedRows#revisit}.
     */
    private void startEmission() {
        final int rowCount = retainedRowCount();
        encoded.sortEntries(rowCount, circuitBreaker, true);
        final int entrySize = encoded.getEntrySize();
        final long sliceLo = isFirstN ? 0 : Math.max(rowCount - keepCount, 0);
        final long sliceHi = isFirstN ? Math.min(keepCount, rowCount) : rowCount;
        final long lo = Math.min(sliceLo + skipFirst, sliceHi);
        final long hi = Math.max(sliceHi - skipLast, lo);
        final long base = entries.getAddress();
        final long slotOffset = entrySize - Long.BYTES;
        emitCount = (int) (hi - lo);
        if (hasInlineLocators) {
            for (long i = lo; i < hi; i++) {
                final long id = Unsafe.getLong(base + i * entrySize + slotOffset);
                entries.set(i - lo, RetainedRows.locator(id));
            }
            entries.setPos(emitCount);
        } else {
            for (long i = lo; i < hi; i++) {
                Unsafe.putInt(base + ((i - lo) << 2), (int) Unsafe.getLong(base + i * entrySize + slotOffset));
            }
            entries.setPos((emitCount + 1) / 2);
        }
        entries.shrink(entries.size());
        isEmitting = true;
        encoded.freeKeyHeap();
        final long gatheredRowBytes = retainedRows != null ? copier.fixedRowBytes() : 0;
        final long payloadRowBytes = payload != null ? payload.traits().ownedRowBytes() : 0;
        emission.open(memoryTracker, gatheredRowBytes >= 0 && payloadRowBytes >= 0 ? gatheredRowBytes + payloadRowBytes : -1);
        if (hasInlineLocators && emitCount > emission.getRows()) {
            // the sorted rows interleave the frames, so each batch returns to the frames of the batches before it; the
            // frames kept decoded take at most half the memory the limit leaves
            final long available = memoryTracker != null ? memoryTracker.getAvailableBytes() : Long.MAX_VALUE;
            retainedRows.revisit(available == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(available, 0) / 2);
        }
    }

    private void reset() {
        if (!hasInlineLocators) {
            copier.clear(rows);
        }
        encoded.clear();
        emitCount = 0;
        emitPosition = 0;
        groupKey = 0;
        hasBoundary = false;
        hasStoppedEarly = false;
        isEmitting = false;
        isProjecting = false;
        readRows = 0;
        rowsBeforeGroup = 0;
        rowsInGroup = 0;
    }
}
