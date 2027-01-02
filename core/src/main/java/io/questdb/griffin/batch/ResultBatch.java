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

import io.questdb.griffin.batch.kernel.NativeEncode;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.DelegatingRecord;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.BitSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.Objects;
import java.util.function.Consumer;

/**
 * The output position owned by a consumer until it requests the next execution batch or closes its cursor.
 * <p>
 * A poll returns READY, PENDING, END or FAILED, or throws what the source throws; any of these leaves every resource
 * where it was. After END or FAILED the consumer frees what it charged to the query and then closes the cursor, and
 * that close alone ends the execution: it releases the pipeline, unregisters the query and returns its memory tracker.
 */
public final class ResultBatch extends SubqueryRows implements Consumer<BatchView> {
    private static final IntList EMPTY_INT_LIST = new IntList(0);
    private static final long PARALLEL_ENCODE_MIN_ROWS = 4L * BatchRuntime.BATCH_ROW_COUNT;

    private final Output output;
    private final Source source;
    private final TaskWait.Sink waitSink;
    private @Nullable EncodedBlock activeEncodedBlock;
    private @Nullable ParallelEncodeContext attachedParallelEncode;
    private BatchView batch;
    private long batchSeq;
    private long encodedSliceByteEnd;
    private long encodedSliceBytePos;
    private int encodedSliceRows;
    private RuntimeException failure;
    private boolean isParallelConfigured;
    private boolean isPendingParallelAttach;
    private boolean isPendingQuoteLargeNum;
    private int nextRow;
    private int pendingColumnCount;
    private char pendingCsvDelimiter;
    private int pendingFormat;
    private int pendingFormatCodeCount;
    private @Nullable BitSet pendingFormatCodes;
    private @Nullable RecordMetadata pendingMetadata;
    private @Nullable IntList pendingSkewList;
    private int rowCount;
    private Status status;

    private ResultBatch(Source source, Output output, @Nullable TaskWait.Sink waitSink) {
        this.waitSink = waitSink;
        this.source = source;
        this.output = output;
    }

    public static @Nullable ResultBatch of(RecordCursor cursor) {
        return of(cursor, null);
    }

    public static @Nullable ResultBatch ofNetworkCursor(RecordCursor cursor) {
        return of(cursor, TaskWait.currentTaskSink());
    }

    /**
     * The batches of {@code cursor}, whose consumer parks on the waits of the result through {@code waitSink}: a poll
     * that meets a wait, including one of the cursor's pending open, passes it to the sink and returns PENDING. Without
     * a sink of its own, a consumer such as the reader of a sub-query parks through the thread's task-wait sink at each
     * poll, and waits in place where there is none.
     */
    public static @Nullable ResultBatch of(RecordCursor cursor, @Nullable TaskWait.Sink waitSink) {
        if (cursor instanceof Source source) {
            final Output output = source.getResultOutput();
            if (output != null) {
                return new ResultBatch(source, output, waitSink);
            }
        }
        return null;
    }

    @Override
    public void accept(BatchView batch) {
        output.of(batch);
        this.batch = batch;
        batchSeq++;
        rowCount = batch.getRowCount();
        nextRow = 0;
        clearActiveEncodedSlice();
    }

    /**
     * Moves to the next row for a consumer that reads row by row and may stop at any of them, see {@link Source#pollResult}.
     */
    public boolean advanceRow() {
        if (hasRows(poll(1))) {
            nextRow();
            return true;
        }
        return false;
    }

    public long contiguousAddress(int column, int shift) {
        if (!output.hasDirectColumns || batch.getEncodedBlock() != null || batch.deferredProjection != null) {
            return 0;
        }
        final long address = batch.getColumn(column).contiguousAddress(shift);
        return address == 0 ? 0 : address + ((long) nextRow << shift);
    }

    /**
     * Current row offset within the active {@link BatchView}.
     */
    public int getNextRow() {
        return nextRow;
    }

    /**
     * Appends a range of the current SELECT batch without advancing its consumption position.
     */
    public void copyTo(BatchCopier copier, int lo, int hi, BatchView target) {
        final BatchView source = selectBatch();
        Objects.checkFromToIndex(lo, hi, rowCount);
        copier.append(source, lo, hi, target);
    }

    public @Nullable ColumnView denseColumn(int index) {
        if (!output.hasDirectColumns || batch.getEncodedBlock() != null || batch.deferredProjection != null) {
            return null;
        }
        final ColumnView column = batch.getColumn(index);
        return column.isIdentity() && column.getIdentityStep() == 1 && !column.hasRowErrors() ? column : null;
    }

    /**
     * The column {@code index} of the batch with the mapping of its rows, or null where the batch is no set of columns.
     */
    public @Nullable ColumnView mappedColumn(int index) {
        return output.hasDirectColumns && batch.getEncodedBlock() == null && batch.deferredProjection == null ? batch.getColumn(index) : null;
    }

    /**
     * Whether the current output can be read by column without changing the order of evaluation or row errors.
     */
    public boolean canReadByColumn() {
        return output.hasDirectColumns && batch.getEncodedBlock() == null && batch.deferredProjection == null && !batch.hasRowErrors();
    }

    /**
     * Completes an active pre-encoded byte slice, advancing {@link #nextRow} and returning the
     * exact number of rows emitted by that slice.
     */
    public int consumeCompletedEncodedRows() {
        assert isEncodedSliceComplete();
        final int rows = encodedSliceRows;
        nextRow += rows;
        clearActiveEncodedSlice();
        return rows;
    }

    /**
     * Begins or resumes copying pre-encoded wire bytes for up to {@code maxRows} from the current
     * batch into {@code [dstAddr, dstAddr + dstCap)}.
     * <p>
     * When {@code isSkipFirstByte} is true and a new slice begins, skips byte 0 of the slice
     * (used by HTTP JSON to strip the leading comma before the first row in {@code dataset}).
     */
    public int copyEncodedBytes(int maxRows, boolean isSkipFirstByte, long dstAddr, long dstCap) {
        assert maxRows > 0 && dstCap >= 0;
        if (dstCap <= 0) {
            return 0;
        }
        final EncodedBlock block;
        if (activeEncodedBlock != null) {
            block = activeEncodedBlock;
        } else {
            block = batch.getEncodedBlock();
            assert block != null;
            final int rows = Math.min(maxRows, remaining());
            final int rowLo = batch.getEncodedRowOffset() + nextRow;
            final int rowHi = rowLo + rows;
            long start = block.rowStartOffset(rowLo);
            final long end = block.rowEndOffset(rowHi - 1);
            if (isSkipFirstByte) {
                assert start < end && Unsafe.getByte(block.getDataAddress() + start) == ',';
                start++;
            }
            activeEncodedBlock = block;
            encodedSliceRows = rows;
            encodedSliceBytePos = start;
            encodedSliceByteEnd = end;
        }
        final long remainingBytes = encodedSliceByteEnd - encodedSliceBytePos;
        if (remainingBytes <= 0) {
            return 0;
        }
        final int toCopy = (int) Math.min(remainingBytes, Math.min(dstCap, Integer.MAX_VALUE));
        Vect.memcpy(dstAddr, block.getDataAddress() + encodedSliceBytePos, toCopy);
        encodedSliceBytePos += toCopy;
        return toCopy;
    }

    /**
     * Stops parallel drivers from pre-encoding further batches (for example when counting
     * remaining rows after an HTTP LIMIT stop).
     */
    public void disableParallelEncoding() {
        isPendingParallelAttach = false;
        pendingMetadata = null;
        pendingSkewList = null;
        pendingFormatCodes = null;
        if (attachedParallelEncode != null) {
            attachedParallelEncode.disable();
        }
    }

    /**
     * Enables parallel driver-side CSV block encoding when this cursor runs on multiple drivers
     * and the target row range warrants parallel setup.
     */
    public void enableParallelCsv(RecordMetadata metadata, char delimiter, long skip, long stop) {
        if (isParallelConfigured || batchSeq > 0) {
            return;
        }
        isParallelConfigured = true;
        if (stop != Long.MAX_VALUE && stop - skip <= PARALLEL_ENCODE_MIN_ROWS) {
            return;
        }
        if (source.isOpenPending()) {
            pendingFormat = NativeEncode.FORMAT_CSV;
            pendingMetadata = metadata;
            pendingCsvDelimiter = delimiter;
            isPendingParallelAttach = true;
            return;
        }
        attachParallelCsv(metadata, delimiter);
    }

    /**
     * Enables parallel driver-side HTTP JSON block encoding when this cursor runs on multiple
     * drivers and the target row range warrants parallel setup.
     */
    public void enableParallelJson(
            RecordMetadata metadata,
            IntList columnSkewList,
            int columnCount,
            boolean isQuoteLargeNum,
            long skip,
            long stop
    ) {
        if (isParallelConfigured || batchSeq > 0) {
            return;
        }
        isParallelConfigured = true;
        if (stop != Long.MAX_VALUE && stop - skip <= PARALLEL_ENCODE_MIN_ROWS) {
            return;
        }
        if (source.isOpenPending()) {
            pendingFormat = NativeEncode.FORMAT_JSON;
            pendingMetadata = metadata;
            pendingColumnCount = columnCount;
            isPendingQuoteLargeNum = isQuoteLargeNum;
            if (columnSkewList.size() > 0) {
                pendingSkewList = new IntList(columnSkewList.size());
                pendingSkewList.addAll(columnSkewList);
            } else {
                pendingSkewList = null;
            }
            isPendingParallelAttach = true;
            return;
        }
        attachParallelJson(metadata, columnSkewList, columnCount, isQuoteLargeNum);
    }

    /**
     * Enables parallel driver-side PGWire DataRow block encoding when this cursor runs on
     * multiple drivers and the query row bound warrants parallel setup.
     */
    public void enableParallelPg(
            RecordMetadata metadata,
            int columnCount,
            int formatCodeCount,
            @Nullable BitSet formatCodes
    ) {
        if (isParallelConfigured || batchSeq > 0) {
            return;
        }
        isParallelConfigured = true;
        if (source.isOpenPending()) {
            pendingFormat = NativeEncode.FORMAT_PG;
            pendingMetadata = metadata;
            pendingColumnCount = columnCount;
            pendingFormatCodeCount = formatCodeCount;
            if (formatCodes != null && formatCodeCount > 0) {
                pendingFormatCodes = new BitSet();
                for (int i = 0; i < formatCodeCount; i++) {
                    if (formatCodes.get(i)) {
                        pendingFormatCodes.set(i);
                    }
                }
            } else {
                pendingFormatCodes = null;
            }
            isPendingParallelAttach = true;
            return;
        }
        attachParallelPg(metadata, columnCount, formatCodeCount, formatCodes);
    }

    /**
     * Whether the current batch carries driver-encoded wire bytes with remaining unconsumed rows.
     */
    public boolean hasEncodedBlock() {
        return batch != null && batch.getEncodedBlock() != null && remaining() > 0;
    }

    /**
     * Whether the active pre-encoded slice has finished copying all its bytes into the output buffer.
     */
    public boolean isEncodedSliceComplete() {
        return activeEncodedBlock != null && encodedSliceBytePos >= encodedSliceByteEnd;
    }

    @Nullable MemoryTracker getMemoryTracker() {
        return source.getMemoryTracker();
    }

    /**
     * Returns whether parallel driver-side block encoding is active for this execution.
     */
    public boolean isParallelEncodeEnabled() {
        return attachedParallelEncode != null && attachedParallelEncode.isActive();
    }

    public @Nullable TableScan getProjectionScan() {
        return source.getProjectionScan();
    }

    /**
     * Returns the pipeline's symbol table for output column {@code column}, settling any pending open
     * in place first. Unlike {@link #getSymbolTable(int)}, this works before the first batch is polled.
     */
    public @Nullable SymbolTable getPipelineSymbolTable(int column) {
        if (source.isOpenPending()) {
            final Status settled = settleOpenInPlace();
            if (settled == Status.FAILED) {
                throw failure;
            }
        }
        return output.pipeline.getSymbolTable(column);
    }

    /**
     * The dictionary the keys of a SYMBOL column of the current batch belong to, or null when the rows of the batch
     * are evaluated as they are read. A column can publish another dictionary in every batch.
     */
    public @Nullable SymbolTable getSymbolTable(int column) {
        if (!output.hasDirectColumns || batch.getEncodedBlock() != null || batch.deferredProjection != null) {
            return null;
        }
        return batch.getColumn(column).getSymbolTable();
    }

    @Override
    public boolean ensureRows() {
        return hasRows(poll());
    }

    public boolean ensureRows(long maxRows) {
        if (maxRows <= 0) {
            throw new IllegalArgumentException("maxRows must be positive: " + maxRows);
        }
        return hasRows(poll(maxRows));
    }

    public Status poll() {
        return poll(Long.MAX_VALUE);
    }

    public RuntimeException getFailure() {
        assert failure != null;
        return failure;
    }

    public Status failed(RuntimeException failure) {
        this.failure = failure;
        rowCount = nextRow = 0;
        clearActiveEncodedSlice();
        return Status.FAILED;
    }

    public long getUpdateTxn() {
        return batch.getRowIdTxn();
    }

    /**
     * Whether the cursor's open waits, which a poll or {@link #settleOpen} completes.
     */
    public boolean isOpenPending() {
        return source.isOpenPending();
    }

    public boolean isPending() {
        return status == Status.PENDING;
    }

    /**
     * Completes the cursor's pending open without reading a batch: READY once it is open, PENDING after passing its
     * wait to the consumer's task-wait sink, to call again once the wait fires, FAILED with the failure the open met.
     */
    public Status settleOpen() {
        return settleOpen(waitSink());
    }

    /**
     * Completes the cursor's pending open as {@link #settleOpen} does, waiting in place.
     */
    public Status settleOpenInPlace() {
        return settleOpen(null);
    }

    private boolean hasRows(Status status) {
        return switch (status) {
            case READY -> true;
            case END -> false;
            case PENDING -> throw QueryPendingException.INSTANCE;
            case FAILED -> throw failure;
        };
    }

    private Status poll(long rows) {
        if (remaining() > 0) {
            return Status.READY;
        }
        if (status == Status.FAILED) {
            return status;
        }
        return status = source.pollResult(this, rows, waitSink());
    }

    private Status settleOpen(@Nullable TaskWait.Sink sink) {
        if (status == Status.FAILED) {
            return status;
        }
        return status = source.settleOpen(this, sink);
    }

    private @Nullable TaskWait.Sink waitSink() {
        return waitSink != null ? waitSink : TaskWait.current();
    }

    public Record peekRow(int offset) {
        Objects.checkIndex(offset, remaining());
        return output.at(nextRow + offset);
    }

    @Override
    public Record nextRow() {
        assert remaining() > 0;
        return output.at(nextRow++);
    }

    private BatchView selectBatch() {
        if (status != Status.READY || !output.hasBatchColumns) {
            throw new IllegalStateException("no SELECT batch available");
        }
        return batch;
    }

    public int remaining() {
        return rowCount - nextRow;
    }

    public void skip(int count) {
        assert activeEncodedBlock == null : "cannot skip rows mid-encoded slice";
        assert count >= 0 && count <= remaining();
        nextRow += count;
    }

    void onOpenSettled() {
        if (!isPendingParallelAttach) {
            return;
        }
        isPendingParallelAttach = false;
        final RecordMetadata metadata = pendingMetadata;
        final IntList skewList = pendingSkewList;
        final BitSet formatCodes = pendingFormatCodes;
        pendingMetadata = null;
        pendingSkewList = null;
        pendingFormatCodes = null;
        if (metadata == null) {
            return;
        }
        switch (pendingFormat) {
            case NativeEncode.FORMAT_CSV -> attachParallelCsv(metadata, pendingCsvDelimiter);
            case NativeEncode.FORMAT_JSON -> attachParallelJson(
                    metadata,
                    skewList != null ? skewList : EMPTY_INT_LIST,
                    pendingColumnCount,
                    isPendingQuoteLargeNum
            );
            case NativeEncode.FORMAT_PG -> attachParallelPg(
                    metadata,
                    pendingColumnCount,
                    pendingFormatCodeCount,
                    formatCodes
            );
            default -> {
            }
        }
    }

    private void attachParallelCsv(RecordMetadata metadata, char delimiter) {
        final ParallelEncodeContext ctx = findParallelEncodeContext();
        if (ctx != null && ctx.configureCsv(metadata, delimiter)) {
            attachedParallelEncode = ctx;
        }
    }

    private void attachParallelJson(
            RecordMetadata metadata,
            IntList columnSkewList,
            int columnCount,
            boolean isQuoteLargeNum
    ) {
        final ParallelEncodeContext ctx = findParallelEncodeContext();
        if (ctx != null && ctx.configureJson(metadata, columnSkewList, columnCount, isQuoteLargeNum)) {
            attachedParallelEncode = ctx;
        }
    }

    private void attachParallelPg(
            RecordMetadata metadata,
            int columnCount,
            int formatCodeCount,
            @Nullable BitSet formatCodes
    ) {
        final ParallelEncodeContext ctx = findParallelEncodeContext();
        if (ctx != null && ctx.configurePg(metadata, columnCount, formatCodeCount, formatCodes)) {
            attachedParallelEncode = ctx;
        }
    }

    private void clearActiveEncodedSlice() {
        activeEncodedBlock = null;
        encodedSliceRows = 0;
        encodedSliceBytePos = 0;
        encodedSliceByteEnd = 0;
    }

    private @Nullable ParallelEncodeContext findParallelEncodeContext() {
        if (!output.hasDirectColumns) {
            return null;
        }
        final BatchPipeline pipeline = output.pipeline;
        if (!(pipeline.source instanceof DriverSegment segment)) {
            return null;
        }
        final int opCount = pipeline.operators.size();
        if (opCount > 1 || (opCount == 1 && !pipeline.operators.getQuick(0).isForwardSliceOnly())) {
            return null;
        }
        if (segment.getActiveDriverCount() <= 1 || segment.isAloneOpen() || segment.isSingleFrame()) {
            return null;
        }
        final long bound = pipeline.rowBound();
        if (bound >= 0 && bound <= PARALLEL_ENCODE_MIN_ROWS) {
            return null;
        }
        return segment.getDelivery().getParallelEncodeContext();
    }

    BatchView currentBatch() {
        return batch;
    }

    long currentBatchSeq() {
        return batchSeq;
    }

    int currentRowIndex() {
        return nextRow;
    }

    /**
     * Keeps evaluated result columns across retries until their consumer commits the range.
     */
    public final class StagedRows implements QuietCloseable {
        private final BatchCopier copier;
        // the buffers of the staged rows, which a pin of a dense column of theirs holds
        private final BufferPool pool = new BufferPool();
        private BatchRecord stagedRecord;
        private final BatchView rows;
        private int firstRow = -1;
        private boolean suspended;
        private boolean canPin;

        public StagedRows(RecordMetadata metadata, MemoryTracker tracker) throws SqlException {
            copier = BatchCopier.forExecution(metadata);
            rows = new BatchView(metadata.getColumnCount(), 1, pool);
            pool.open(tracker);
            rows.open(tracker);
        }

        @Override
        public void close() {
            final Throwable failure = pool.release(Misc.freeBestEffort(null, rows));
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, stagedRecord));
        }

        public void committed() {
            if (!suspended && nextRow == firstRow + rows.getRowCount()) {
                firstRow = -1;
            }
        }

        public @Nullable ColumnView denseColumn(int index) {
            return firstRow < 0 ? ResultBatch.this.denseColumn(index) : canPin ? rows.getColumn(index) : null;
        }

        public int position() {
            return firstRow < 0 ? nextRow : nextRow - firstRow;
        }

        public void prepare(int count) {
            if (batch.deferredProjection == null || count == 0) {
                return;
            }
            if (firstRow < 0) {
                copier.clear(rows);
                firstRow = nextRow;
            }
            final int end = nextRow + count;
            final int ready = firstRow + rows.getRowCount();
            if (ready < end) {
                try {
                    copyTo(copier, ready, end, rows);
                    suspended = false;
                } catch (QueryPendingException pending) {
                    suspended = true;
                    throw pending;
                } finally {
                    // the copy moves the columns as they grow
                    if (stagedRecord != null) {
                        stagedRecord.of(rows);
                    }
                }
            }
            canPin = !suspended && end == firstRow + rows.getRowCount();
        }

        public Record rowAt(int offset) {
            if (firstRow < 0) {
                return peekRow(offset);
            }
            if (stagedRecord == null) {
                stagedRecord = new BatchRecord(true);
                stagedRecord.of(rows);
            }
            return stagedRecord.at(nextRow + offset - firstRow);
        }
    }

    public enum Status {
        READY, PENDING, END, FAILED
    }

    /**
     * The current batch and the row facade shared by row-oriented consumers of this cursor, and the symbol tables of
     * its columns: those of the pipeline's columns, see {@link SelectOutput}, or of the values an UPDATE's assignments
     * compute, see {@link UpdateOutput}.
     */
    public abstract static class Output implements QuietCloseable {
        // the batch's columns are the output's, which a consumer of whole batches reads
        final boolean hasBatchColumns;
        public final boolean hasDirectColumns;
        // the pipeline the output reads the rows of
        public final BatchPipeline pipeline;
        private BatchView batch;
        // the facade when it reads the rows of a deferred projection as well, which each row binds, or null
        private @Nullable DelegatingRecord deferred;
        private Record facade;
        private BatchRecord record;

        public Output(BatchPipeline pipeline, boolean hasBatchColumns, boolean hasDirectColumns) {
            assert hasBatchColumns || !hasDirectColumns;
            this.pipeline = pipeline;
            this.hasBatchColumns = hasBatchColumns;
            this.hasDirectColumns = hasDirectColumns;
        }

        @Override
        public void close() {
            of(null);
            deferred = null;
            facade = null;
            record = Misc.free(record);
        }

        public final boolean hasRowFacade() {
            return record != null;
        }

        final Record at(int row) {
            final Record result = getRecord();
            moveTo(row);
            return result;
        }

        /**
         * Moves the record of the rows to {@code row}, when a consumer reads through it.
         */
        final void moveTo(int row) {
            if (record != null) {
                if (deferred != null) {
                    deferred.of(record.at(row));
                } else {
                    record.setRow(row);
                }
            }
        }

        /**
         * Forgets the symbol tables the closed cursor handed out, so that the next cursor hands out its own.
         */
        public void clearSymbolTables() {
        }

        final Record getRecord() {
            if (facade == null) {
                final BatchRecord rows = new BatchRecord(hasBatchColumns);
                rows.of(batch);
                facade = newFacade(rows);
                deferred = facade instanceof DelegatingRecord delegating ? delegating : null;
                record = rows;
            }
            return facade;
        }

        /**
         * The symbol table of output column {@code columnIndex}, which a cursor's consumer keeps across the
         * executions of the cursor.
         */
        public abstract SymbolTable getSymbolTable(int columnIndex);

        /**
         * The record a consumer reads the output's row through, over {@code record}, the record of the batch's rows.
         */
        public abstract Record newFacade(BatchRecord record);

        public abstract SymbolTable newSymbolTable(int columnIndex);

        final void of(@Nullable BatchView batch) {
            this.batch = batch;
            if (record != null) {
                final BatchView recordBatch = batch != null && batch.getEncodedBlock() != null ? null : batch;
                record.of(recordBatch);
                if (recordBatch == null && deferred != null) {
                    deferred.of(null);
                }
            }
        }

        /**
         * The last step of an open of the execution, once the pipeline is open. A step that waits runs again from its
         * start.
         */
        public abstract void open(SqlExecutionContext executionContext) throws SqlException;

        /**
         * Ends an execution of the output: it reads no batch until it opens again. Returns {@code failure} with a
         * cleanup failure folded in.
         */
        public @Nullable Throwable release(@Nullable Throwable failure) {
            of(null);
            return failure;
        }
    }

    public interface Source {
        /**
         * Delivers the next batch to {@code sink}, whose consumer still reads {@code rows} rows of the result, see
         * {@link BatchOperator#demand}. {@code waitSink}: the consumer's task-wait sink, which the poll runs
         * under and passes the waits it meets to, or null.
         */
        Status pollResult(ResultBatch sink, long rows, @Nullable TaskWait.Sink waitSink);

        boolean isOpenPending();

        /**
         * Whether this open batch cursor is proven tiny and single-driver and may drain inline on the caller's
         * network thread without handing off to the query host.
         */
        default boolean isInlineReady() {
            return false;
        }

        /**
         * Completes a pending open as {@link #pollResult} does before it reads a batch, and returns READY once open.
         */
        Status settleOpen(ResultBatch sink, @Nullable TaskWait.Sink waitSink);

        @Nullable TableScan getProjectionScan();

        @Nullable Output getResultOutput();

        /**
         * Returns the runtime scan direction of this cursor's execution, or
         * {@link RecordCursorFactory#SCAN_DIRECTION_OTHER} when unknown.
         */
        default int getScanDirection() {
            return RecordCursorFactory.SCAN_DIRECTION_OTHER;
        }

        default @Nullable MemoryTracker getMemoryTracker() {
            return null;
        }
    }
}
