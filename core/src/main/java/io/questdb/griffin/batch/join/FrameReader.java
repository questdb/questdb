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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchDriver;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.SharedOpen;
import io.questdb.griffin.batch.expr.NativeExpressionState;
import io.questdb.griffin.batch.expr.NativePredicate;
import io.questdb.griffin.batch.scan.DictionaryConjuncts;
import io.questdb.griffin.batch.scan.MorselSource;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameState;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * One driver's reading of a {@link FrameTable} for the kernel that searches it: opens the frames that the kernel asks for,
 * one at a time, and evaluates the filter over the rows that may match.
 * <p>
 * In a driver's pipeline under a memory limit, the Parquet frames a reader keeps decoded join the driver's reservation of
 * decode pages, see {@link BatchDriver.FrameAdmission}: the reader keeps no more of them than its reservation leaves
 * beside the pages of a decode, and measures what they take, so the reservation bounds what they hold. The driver keeps
 * them as it goes straight on to its next morsel, while their reservation fits.
 */
public final class FrameReader implements TimeSlave {
    static final int ROW_EVAL_ERROR = -2;
    static final int ROW_EVAL_FALSE = 0;
    static final int ROW_EVAL_TRUE = 1;
    private static final int DESCRIPTIONS_SIZE = NativeTimeJoins.OPEN_FRAME_SIZE + NativeExpressions.COLUMN_DESC_SIZE;
    // describes the open frame for the kernel, and behind that the values of the filter
    private final KeptBlock description;
    // tests the rows of a Parquet frame before it is decoded, or null
    private final @Nullable DictionaryConjuncts dictionaries;
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final @Nullable NativeExpressionState filter;
    private final @Nullable IntList filterReadCols;
    // the values of the filter
    private final ColumnView filterValues = new ColumnView();
    private final NativeBatch frame;
    private final SharedOpen.Hold<SqlExecutionContext> hold;
    // the rows that the filter reads
    private final @Nullable BatchView rows;
    private final MorselSource source;
    private final JoinedColumns symbols;
    private final FrameTable table;
    // cached address of description during an execution
    private long address;
    // the TableRows reading through this reader, used to verify no pending stage holds freed frames
    private @Nullable TableRows attachedRows;
    // optional auxiliary decode pool (e.g., timestamp-only pool in BatchIndexedAsofJoin) whose decoded buffers follow this reader's lifecycle
    private @Nullable PageFrameMemoryPool extraPool;
    // whether this reader has been closed so close() is idempotent
    private boolean isClosed;
    // whether the decoded frames of the reader are under its driver's frame pages until it releases them, see capFrames()
    private boolean isHoldingFrames;
    // whether the execution has a memory limit, under which a reader of a driver admits its frames, see enterStep()
    private boolean isLimited;
    // whether the frame that the kernel has open is gone, see takeReleased()
    private boolean isReleased;
    private @Nullable PlanAnalysis metrics;
    // the most bytes that the decoded frames of the reader needed in this execution, see measureFrames()
    private long observedFrameBytes;
    // the rows of the frame that the reader opened last
    private BatchView openRows;
    private long reportedDecodes;

    /**
     * The reader of {@code table}, whose rows {@code predicate} selects, or all when null. {@code hasDictionaries}: the
     * dictionaries of Parquet files can decide a conjunct of the predicate. {@code memory}: that of the descriptions of the
     * rows, which stay for the next execution then, or null. Takes the table and the predicate, also when it
     * fails to build.
     */
    FrameReader(CairoConfiguration configuration, FrameTable table, @Nullable NativePredicate predicate, boolean hasDictionaries,
                @Nullable ExecutionMemory memory) {
        this.table = table;
        this.filter = predicate != null ? predicate.getState() : null;
        if (predicate != null) {
            final IntHashSet readCols = new IntHashSet();
            final int colCount = table.getMetadata().getColumnCount();
            if (predicate.addReadColumns(readCols)) {
                final IntList cols = new IntList(readCols.size());
                for (int i = 0, n = readCols.size(); i < n; i++) {
                    cols.add(readCols.get(i));
                }
                this.filterReadCols = cols;
            } else {
                final IntList cols = new IntList(colCount);
                for (int i = 0; i < colCount; i++) {
                    cols.add(i);
                }
                this.filterReadCols = cols;
            }
        } else {
            this.filterReadCols = null;
        }
        table.retainReader();
        KeptBlock description = null;
        DictionaryConjuncts dictionaries = null;
        SharedOpen.Hold<SqlExecutionContext> hold = null;
        NativeBatch frame = null;
        JoinedColumns symbols = null;
        BatchView rows = null;
        MorselSource source = null;
        try {
            description = new KeptBlock(memory);
            dictionaries = hasDictionaries ? new DictionaryConjuncts(predicate, null) : null;
            hold = table.newHold();
            frame = new NativeBatch(table.getMetadata(), memory);
            symbols = new JoinedColumns(table.getMetadata());
            rows = this.filter != null ? new BatchView(table.getMetadata().getColumnCount()) : null;
            source = new MorselSource(configuration, table.getScan(), BatchRuntime.BATCH_ROW_COUNT, table.getAddressCache(), memory != null);
        } catch (Throwable th) {
            Misc.free(source, th);
            Misc.free(frame, th);
            Misc.free(this.filter, th);
            Misc.free(description, th);
            table.releaseReader(th);
            throw th;
        }
        this.description = description;
        this.dictionaries = dictionaries;
        this.hold = hold;
        this.frame = frame;
        this.symbols = symbols;
        this.rows = rows;
        this.source = source;
    }

    @Override
    public void close() {
        if (isClosed) {
            return;
        }
        isClosed = true;
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, description);
        failure = Misc.freeBestEffort(failure, source);
        failure = Misc.freeBestEffort(failure, filter);
        failure = Misc.freeBestEffort(failure, frame);
        CairoException.rethrowCleanupFailure(table.releaseReader(failure));
    }

    @Override
    public @Nullable KeptRecords getRecords() {
        return null;
    }

    /**
     * See {@link FrameTable#getTable()}.
     */
    @Override
    public long getRows() {
        return table.getTable();
    }

    @Override
    public long getSpec() {
        return table.getSpec();
    }

    @Override
    public SymbolTableSource getSymbols() {
        return table;
    }

    @Override
    public boolean isSmall() {
        return true;
    }

    @Override
    public void open(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        hold.attach(executionContext);
        metrics = PlanAnalysis.metricsOf(executionContext);
        reportedDecodes = 0;
        final MemoryTracker tracker = executionContext.getMemoryTracker();
        isLimited = tracker != null && tracker.hasLimit();
        // the source reads the frames of the execution
        table.frames();
        source.beginOpen(open);
        frame.open(tracker);
        address = description.get(DESCRIPTIONS_SIZE, tracker);
        if (filter != null) {
            symbols.open(table, null);
            filter.open(table, executionContext);
        }
        if (dictionaries != null && !executionContext.getCairoEngine().getBatchTestHooks().isDictionaryFilterDeclined()) {
            dictionaries.open(tracker, metrics);
            source.openDictionaries(dictionaries);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (!hold.isAttached()) {
            return failure;
        }
        reportDecodes();
        metrics = null;
        reportedDecodes = 0;
        error.clear();
        if (dictionaries != null) {
            dictionaries.release();
        }
        if (filter != null) {
            failure = filter.release(failure);
        }
        address = 0;
        description.release();
        failure = symbols.release(failure);
        failure = frame.release(failure);
        failure = source.release(failure);
        extraPool = null;
        isHoldingFrames = false;
        isLimited = false;
        isReleased = false;
        observedFrameBytes = 0;
        return hold.detach(failure);
    }

    void attachExtraPool(@Nullable PageFrameMemoryPool pool) {
        this.extraPool = pool;
    }

    /**
     * Keeps decoded at most {@code bytes} of the frames that the kernel does not read now, see
     * {@link PageFrameMemoryPool#setParquetDecodeHint(ParquetDecodeHint, long)}: the open frame stays decoded however much
     * it takes. The one read last goes last, as a search takes turns between two frames. The frames are under the frame pages
     * of the reader's driver from now until {@link #releaseFrames()}.
     */
    public void capFrames(long bytes) {
        source.viewPool().setParquetDecodeHint(ParquetDecodeHint.SCATTERED, bytes);
        if (extraPool != null) {
            extraPool.setParquetDecodeHint(ParquetDecodeHint.SCATTERED, 0);
        }
        isHoldingFrames = true;
    }

    /**
     * Starts a step of the driver, a call that reads frames, which {@link #exitStep()} ends.
     */
    void enterStep() {
        if (isLimited && !isHoldingFrames && TaskWait.current() instanceof BatchDriver.FrameAdmission admission && !admission.admitFrames(this)) {
            // the driver waits for the pages of the frames, and the step starts again
            throw QueryPendingException.INSTANCE;
        }
    }

    /**
     * Evaluates the filter over the rows that a kernel wrote to {@code candidates}, which have the columns of the table, and
     * returns the address of the description of its values, a BOOLEAN column.
     */
    long evaluate(NativeOutputs candidates) {
        final long batch = candidates.getAddress();
        for (int i = 0, n = symbols.getColumnCount(); i < n; i++) {
            rows.getColumn(i).ofDescriptor(NativeRowBatch.column(batch, i), candidates.allocation, symbols.getSymbolTable(i));
        }
        final int rowCount = NativeRowBatch.rowCount(batch);
        rows.setRowCount(rowCount);
        final int completed = filter.evaluate(rows, rowCount, error);
        if (error.hasError()) {
            error.throwError();
        }
        filter.publish(0, completed, filterValues);
        final long description = address + NativeTimeJoins.OPEN_FRAME_SIZE;
        filterValues.describe(description, ColumnType.BOOLEAN);
        return description;
    }

    /**
     * Evaluates the reader's filter predicate on a single row {@code localRow} of the currently open frame
     * whose column descriptors start at {@code colsDesc}, returning {@link #ROW_EVAL_TRUE}, {@link #ROW_EVAL_FALSE},
     * or {@link #ROW_EVAL_ERROR} after recording the row error in {@code outError} without throwing.
     */
    int evaluateOpenFrameRow(long colsDesc, int localRow, AsyncQueryErrorState outError) {
        assert filter != null && rows != null && filterReadCols != null;
        for (int i = 0, n = filterReadCols.size(); i < n; i++) {
            final int col = filterReadCols.getQuick(i);
            final ColumnView cv = rows.getColumn(col);
            cv.ofDescriptor(
                    colsDesc + (long) col * NativeExpressions.COLUMN_DESC_SIZE,
                    null,
                    symbols.getSymbolTable(col)
            );
            cv.mapIdentity(localRow, 1);
        }
        rows.setRowCount(1);
        error.clear();
        final int completed = filter.evaluate(rows, 1, error);
        if (error.hasError()) {
            outError.copyFrom(error);
            error.clear();
            return ROW_EVAL_ERROR;
        }
        if (completed == 0) {
            return ROW_EVAL_FALSE;
        }
        filter.publish(0, completed, filterValues);
        return Unsafe.getByte(filterValues.getDataAddress() + filterValues.physicalRow(0)) == 1
                ? ROW_EVAL_TRUE
                : ROW_EVAL_FALSE;
    }

    boolean hasFilter() {
        return filter != null;
    }

    /**
     * Ends the step {@link #enterStep()} started: a reader whose frames are under its driver's frame pages has the driver
     * measure what they take, see {@link BatchDriver.FrameAdmission#measureFrames}.
     */
    void exitStep() {
        if (isHoldingFrames && TaskWait.current() instanceof BatchDriver.FrameAdmission admission) {
            admission.measureFrames(this);
        }
    }

    /**
     * The Parquet frames that the reader decoded in this execution.
     */
    long getDecodeCount() {
        return hold.isAttached() ? source.viewPool().getDecodeCount() : 0;
    }

    /**
     * The decompressed pages that the decode of a frame holds while it decodes, see {@link FrameTable#getDecodePageBytes}.
     */
    public long getDecodePageBytes() {
        return table.getDecodePageBytes(source.viewPool());
    }

    /**
     * The most native bytes the decoded frames of a reader of the table took at once in this execution, 0 before any
     * reader measured them, see {@link #measureFrames()}.
     */
    public long getFrameBytes() {
        return table.getFrameBytes();
    }

    RecordMetadata getMetadata() {
        return table.getMetadata();
    }

    long getRowCount() {
        return table.getRowCount();
    }

    int getWorkerCount() {
        return table.getWorkerCount();
    }

    boolean isLimited() {
        return isLimited;
    }

    void setAttachedRows(TableRows rows) {
        attachedRows = rows;
    }

    /**
     * The owner of the pages of the table on which the values of column {@code column} of the open frame lie, which stay
     * mapped, or null when they lie elsewhere.
     */
    @Nullable BufferOwner getPages(int column) {
        return Unsafe.getByte(frame.getLasting() + column) != 0 ? openRows.getColumn(column).getDataOwner() : null;
    }

    /**
     * The owner whose snapshot keeps the dictionaries of the table's SYMBOL columns valid, or null without a snapshot.
     */
    @Nullable BufferOwner getSymbolOwner() {
        return source.getSnapshotPages();
    }

    /**
     * The column of a frame that has its times.
     */
    public int getTimeColumn() {
        return table.getMetadata().getTimestampIndex();
    }

    /**
     * The columns of the table in rows of its frames that a kernel puts out.
     */
    JoinedColumns newColumns() {
        return new JoinedColumns(table.getMetadata());
    }

    /**
     * The native bytes that the decoded frames of the reader need, which the readers of the table share as what the frames
     * of one take, see {@link #getFrameBytes()}: the most they took at once since the last measure, and at least those of
     * two frames, as a search goes back and forth between the frame of its rows and the one before it.
     */
    public long measureFrames() {
        final PageFrameMemoryPool pool = source.viewPool();
        final long taken = pool.takeCachedNativePeak();
        final long mainBytes = pool.getCachedFrameCount() == 1 && table.frames().getFrameCount() > 1 ? Math.max(taken, 2 * pool.getCachedNativeBytes()) : taken;
        final long extraBytes = extraPool != null ? extraPool.takeCachedNativePeak() : 0;
        final long bytes = mainBytes + extraBytes;
        if (bytes > observedFrameBytes) {
            observedFrameBytes = bytes;
            table.observeFrameBytes(bytes);
        }
        return bytes;
    }

    /**
     * Opens frame {@code index} and returns the address of its description for a kernel, which stays with all that it
     * points at until the next call, see {@link NativeTimeJoins#openAsofFrame}. A Parquet frame is not decoded when the
     * dictionaries of its columns tell that no row passes the filter. A wait for the partition of the frame raises its
     * exception, and the call comes again.
     */
    long openFrame(int index) {
        final ConcurrentTimeFrameState frames = table.frames();
        if (!frames.tryEnsurePartitionOpened(frames.getFramePartitionIndexes().get(index))) {
            throw QueryPendingException.INSTANCE;
        }
        final boolean isTested = source.testFrame(index);
        final int rowCount = isTested && dictionaries.getKeptRowCount() == 0 ? 0 : (int) frames.getFrameRowCounts().get(index);
        if (rowCount > 0) {
            openRows = source.viewFrame(index, 0, rowCount);
            reportDecodes();
            // the table stays open, and its pages mapped, for as long as a reader of it
            frame.findLasting(openRows);
            Unsafe.putLong(address + NativeTimeJoins.OPEN_FRAME_COLUMNS_OFFSET, frame.describe(openRows, 0));
            Unsafe.putLong(address + NativeTimeJoins.OPEN_FRAME_LASTING_OFFSET, frame.getLasting());
        }
        Unsafe.putLong(address + NativeTimeJoins.OPEN_FRAME_PASSING_OFFSET, isTested ? dictionaries.getKeptRows() : 0);
        Unsafe.putInt(address + NativeTimeJoins.OPEN_FRAME_ROWS_OFFSET, rowCount);
        Unsafe.putInt(address + NativeTimeJoins.OPEN_FRAME_COLUMN_COUNT_OFFSET, rowCount > 0 ? frame.getColumnCount() : 0);
        Unsafe.putLong(address + NativeTimeJoins.OPEN_FRAME_IS_DECIDED_OFFSET, isTested && dictionaries.isDecided() ? 1 : 0);
        return address;
    }

    /**
     * Lets go of the decoded Parquet frames of the reader once its driver lets go of them between morsels, see
     * {@link BatchDriver.FrameAdmission}: when its next morsel may not read them, or when the driver waits or ends. The
     * next step opens the frames it reads again.
     */
    public void releaseFrames() {
        assert attachedRows == null || !attachedRows.hasPendingFrameBatch()
                : "releasing decoded Parquet frames while a stage still holds raw frame columns";
        source.viewPool().releaseDecodedFrameBuffers();
        if (extraPool != null) {
            extraPool.releaseDecodedFrameBuffers();
        }
        isHoldingFrames = false;
        isReleased = true;
    }

    /**
     * Whether the frame that the kernel has open is gone since the last call, which the caller then closes, see
     * {@link #releaseFrames()}.
     */
    boolean takeReleased() {
        final boolean wasReleased = isReleased;
        isReleased = false;
        return wasReleased;
    }

    private void reportDecodes() {
        if (metrics != null) {
            final long decodes = source.viewPool().getDecodeCount();
            if (decodes > reportedDecodes) {
                metrics.addMetric(PlanAnalysis.Metric.FRAME_DECODES, decodes - reportedDecodes);
                reportedDecodes = decodes;
            }
        }
    }
}
