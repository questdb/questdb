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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.batch.BatchLease;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.OwnerTally;
import io.questdb.griffin.batch.ProgressWait;
import io.questdb.griffin.batch.SegmentDelivery;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * A window whose calls need no later row, over rows that come in its order, see {@link NativeWindow}: it passes each batch
 * on with the results. The drivers of a segment run one {@link StreamedWindow} together, morsel by morsel in the order of
 * the input. A driver whose morsel has the turn passes its batches on as they come. The others keep theirs, up to
 * {@link #MOST_KEPT} and a share of the memory of the query, and whoever has the turn computes the results of the morsels
 * that ended meanwhile, so drivers wait only when the work of the others is behind theirs. A driver whose morsels hold the partitions whole has a window of its
 * own, which starts over with each morsel, as does a stage of a serial pipeline, which has one morsel.
 */
final class WindowStream implements BatchOperator {
    // a consumer that needs no more rows ends the input
    static final BatchTraits TRAITS = BatchTraits.BLOCKING.demandTransparent();
    // the most batches that a driver keeps before it waits for the turn: those of a morsel whose stages drop no row
    private static final int MOST_KEPT = TableScan.MORSEL_ROW_LIMIT / BatchRuntime.BATCH_ROW_COUNT;
    private final NativeBatch batch;
    private final NativeWindowInput description;
    private final int driver;
    // whether consecutive morsels belong to one continuous window stream rather than resetting per morsel
    private final boolean isAcrossMorsels;
    // whether PhysicalOperator#keepsBatches() expects retainsInput() to be true
    private final boolean isRetainingInput;
    // whether the stages of other drivers run the window too
    private final boolean isShared;
    // the batches of the morsel without results: the first takenCount of keptCount are out
    private final ObjList<Kept> kept = new ObjList<>();
    // the storage that the kept batches read. The driver holds the pages of the file until its morsel ends, so to wait for
    // the turn frees none of them, and they count apart
    private final OwnerTally keptOwners = new OwnerTally();
    // of the kept batches
    private final BufferPool pool;
    private final WindowSymbols symbols;
    private final ProgressWait wait = new ProgressWait();
    private final StreamedWindow window;
    private boolean hasTurn;
    // whether the morsel, which the driver read to its end, has its results
    private boolean isDone;
    // whether the driver read its morsel to the end
    private boolean isEnded;
    // whether the rows before an error are out, and the error follows
    private boolean isFailing;
    // whether an error among the kept rows ends the morsel
    private boolean isKeptFailing;
    private boolean isOpen;
    // whether this open execution shares the stream across multiple active drivers
    private boolean isRunShared;
    // whether beginOpen() opened the shared pool and progress wait
    private boolean isSharedOpen;
    private int keptCount;
    // the bytes of the results of the kept batches
    private long keptOutputBytes;
    // the bytes of kept batches from which on the driver waits for the turn
    private long mostKeptBytes;
    private long stream;
    private int takenCount;

    /**
     * {@code isShared}: the stages of the other drivers run {@code window} too, which their segment owns. Otherwise it is
     * that of the operator, which takes it. {@code memory}: that of the descriptions of the rows, which stay for the next
     * execution then, or null.
     */
    WindowStream(StreamedWindow window, boolean isShared, boolean isAcrossMorsels, @Nullable ExecutionMemory memory) {
        this(window, isShared, isAcrossMorsels, isShared, memory);
    }

    WindowStream(StreamedWindow window, boolean isShared, boolean isAcrossMorsels, boolean isRetainingInput, @Nullable ExecutionMemory memory) {
        this.window = window;
        this.isShared = isShared;
        this.isAcrossMorsels = isAcrossMorsels;
        this.isRetainingInput = isRetainingInput;
        this.driver = window.addDriver(this);
        this.pool = isShared ? new BufferPool() : null;
        this.batch = new NativeBatch(window.getStep().getInput(), window.getReadColumns(), memory);
        this.description = new NativeWindowInput(memory);
        this.symbols = new WindowSymbols(window.getStep());
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext context = open.getExecutionContext();
        isOpen = true;
        window.open(context);
        batch.open(context.getMemoryTracker());
        symbols.open(input);
        isSharedOpen = isShared && window.getDriverCount() > 1;
        isRunShared = isSharedOpen;
        if (isSharedOpen) {
            pool.open(context);
            wait.of(context);
            mostKeptBytes = SegmentDelivery.Headless.decodeWindowBytes(context.getMemoryTracker(), window.getDriverCount());
        }
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, batch);
        failure = Misc.freeBestEffort(failure, description);
        failure = Misc.freeObjListBestEffort(failure, kept);
        CairoException.rethrowCleanupFailure(isShared ? failure : Misc.freeBestEffort(failure, window));
    }

    @Override
    public long demand(long outputRows) {
        return outputRows;
    }

    @Override
    public Progress drainBeforeError(BatchView output) {
        return endMorsel(output);
    }

    @Override
    public Progress endMorsel(BatchView output) {
        if (isRunShared) {
            if (!isEnded) {
                NativeWindow.endStream(stream, driver);
                isEnded = true;
            }
            while (!isDone && !findResults()) {
                wait.await();
            }
            if (takenCount < keptCount) {
                take(output);
                return Progress.HAVE_MORE_OUTPUT;
            }
            CairoException.rethrowCleanupFailure(dropKept(null));
        }
        output.setRowCount(0);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (stream == 0) {
            // the rows of a serial stage are one morsel
            openMorsel(0);
        }
        if (!hasTurn && !takeTurn()) {
            keep(input);
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }
        if (takenCount < keptCount) {
            take(output);
            return Progress.HAVE_MORE_OUTPUT;
        }
        CairoException.rethrowCleanupFailure(dropKept(null));
        final NativeOutputs outputs = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        final long rows = outputs.getAddress();
        final int progress = isFailing ? NativeWindow.nextStream(stream, driver, rows)
                : NativeWindow.pushStream(stream, driver, description.describe(batch, input, 0, input.getRowCount(), 0), rows);
        return publish(progress, input, outputs, output) ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return window.getStep().getMetadata().getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return symbols.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return symbols.newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        isFailing = false;
        isKeptFailing = false;
        if (isRunShared && stream != 0) {
            if (!isEnded) {
                // Before endStream(), no other driver can inspect this driver's kept batches; release them now and
                // wake sibling drivers waiting on the stream so they observe endInput()/failure promptly.
                isEnded = true;
                hasTurn = false;
                failure = dropKept(failure);
                window.wakeAll();
            } else if (isDone || NativeWindow.isStreamDone(stream, driver)) {
                isDone = true;
                failure = dropKept(failure);
            } else {
                // Another driver's lane may still be reading our kept batches; defer release to release() after join.
                window.wakeAll();
            }
        }
        return failure;
    }

    @Override
    public void openMorsel(int ordinal) {
        if (keptCount > 0) {
            CairoException.rethrowCleanupFailure(dropKept(null));
        }
        isDone = isEnded = isFailing = isKeptFailing = false;
        isRunShared = isSharedOpen && window.getDriverCount() > 1;
        stream = isAcrossMorsels ? window.begin() : window.restart();
        NativeWindow.beginStream(stream, driver, isRunShared ? ordinal : 0);
        hasTurn = !isRunShared || NativeWindow.hasTurn(stream, driver);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (!isOpen) {
            return failure;
        }
        isOpen = false;
        final boolean wasSharedOpen = isSharedOpen;
        isSharedOpen = false;
        isRunShared = false;
        hasTurn = isFailing = false;
        stream = 0;
        if (wasSharedOpen) {
            wait.close();
            for (int i = 0, n = kept.size(); i < n; i++) {
                failure = kept.getQuick(i).release(failure);
            }
            forgetKept();
        }
        window.release();
        description.release();
        failure = batch.release(symbols.release(failure));
        return wasSharedOpen ? pool.release(failure) : failure;
    }

    @Override
    public long reportedSize(long inputSize) {
        return inputSize;
    }

    @Override
    public boolean retainsInput() {
        return isRetainingInput;
    }

    @Override
    public long rowBound(long inputBound) {
        return inputBound;
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    /**
     * Has the driver look again whether it has the turn, or its results, if it waits for them.
     */
    void wake() {
        wait.signal();
    }

    /**
     * Computes what the driver can once it ended its morsel, for others as well, and returns whether the results of the
     * morsel are there. If not, whoever has the turn before it wakes the driver.
     */
    private boolean findResults() {
        wait.resume();
        wait.observe();
        int woken;
        while ((woken = NativeWindow.runStream(stream, driver)) >= 0) {
            window.wake(woken);
        }
        isDone = NativeWindow.isStreamDone(stream, driver);
        return isDone;
    }

    private @Nullable Throwable dropKept(@Nullable Throwable failure) {
        for (int i = 0; i < keptCount; i++) {
            failure = kept.getQuick(i).release(failure);
        }
        forgetKept();
        return failure;
    }

    private void forgetKept() {
        keptCount = takenCount = 0;
        keptOutputBytes = 0;
        keptOwners.clear();
    }

    /**
     * Whether the driver keeps as many batches as it may, by their number or by the bytes of their storage, their results
     * and what the stream keeps of them.
     */
    private boolean hasEnoughKept() {
        return keptCount == MOST_KEPT
                || keptCount > 0 && keptOwners.getCapacity() + keptOutputBytes + NativeWindow.keptStreamBytes(stream, driver) >= mostKeptBytes;
    }

    /**
     * Keeps the rows of {@code input} until their results are there.
     */
    private void keep(BatchView input) {
        if (isKeptFailing) {
            return;
        }
        if (keptCount == kept.size()) {
            kept.add(new Kept(input.getColumnCount()));
        }
        final Kept next = kept.getQuick(keptCount);
        final long rows = next.take(input, pool);
        keptCount++;
        final int progress = NativeWindow.keepStream(stream, driver, description.describe(batch, input, 0, input.getRowCount(), 0), rows);
        isKeptFailing = progress == NativeRowBatch.PROGRESS_HAS_OUTPUT;
        keptOwners.add(next.input.getStorageOwners(), 0);
        keptOutputBytes += next.getOutputBytes();
    }

    /**
     * Makes the rows of {@code outputs}, which a call that returned {@code progress} wrote for those of {@code input}, the
     * output, and returns whether more of the same input follow.
     */
    private boolean publish(int progress, BatchView input, NativeOutputs outputs, BatchView output) {
        final long rows = outputs.getAddress();
        if (progress == NativeRowBatch.PROGRESS_FAILED) {
            throw NativeExpressions.cellError(NativeRowBatch.failure(rows));
        }
        final WindowStep step = window.getStep();
        for (int i = 0, n = step.getMetadata().getColumnCount(); i < n; i++) {
            final ColumnView column = output.getColumn(i);
            if (step.isDead(i)) {
                column.ofAbsent();
                continue;
            }
            final int source = step.getSource(i);
            if (source >= 0) {
                column.copyFrom(input.getColumn(source));
            } else {
                column.ofDescriptor(NativeRowBatch.column(rows, window.outputOf(source)), outputs.allocation, symbols.getSymbolTable(i));
            }
        }
        output.setRowCount(NativeRowBatch.rowCount(rows));
        isFailing = progress == NativeRowBatch.PROGRESS_HAS_OUTPUT;
        return isFailing;
    }

    /**
     * Puts out the next kept batch, whose results are there. It stays until the next call.
     */
    private void take(BatchView output) {
        if (takenCount > 0) {
            CairoException.rethrowCleanupFailure(kept.getQuick(takenCount - 1).release(null));
        }
        final Kept next = kept.getQuick(takenCount);
        final int progress = NativeWindow.nextStream(stream, driver, next.outputs.getAddress());
        if (!publish(progress, next.input.getView(), next.outputs, output)) {
            takenCount++;
        }
    }

    /**
     * Whether the morsel has the turn, which a driver that kept enough batches waits for. The results of the kept batches
     * are there then.
     */
    private boolean takeTurn() {
        wait.resume();
        hasTurn = NativeWindow.hasTurn(stream, driver);
        while (!hasTurn && hasEnoughKept()) {
            wait.observe();
            hasTurn = NativeWindow.awaitTurn(stream, driver);
            if (!hasTurn) {
                wait.await();
            }
        }
        if (hasTurn) {
            final int woken = NativeWindow.runStream(stream, driver);
            assert woken < 0 : "the turn goes on before the end of the morsel";
        }
        return hasTurn;
    }

    /**
     * A batch of the input whose results come later.
     */
    @Override
    public boolean mayWaitDuringExecution() {
        return true;
    }

    private static final class Kept implements QuietCloseable {
        // the rows, whose storage it holds
        private final BatchLease input;
        private @Nullable NativeOutputs outputs;

        private Kept(int columnCount) {
            input = new BatchLease(null, columnCount);
        }

        @Override
        public void close() {
            input.close();
        }

        private long getOutputBytes() {
            return outputs != null ? outputs.getCapacity() : 0;
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            if (outputs != null) {
                failure = outputs.allocation.release(failure);
                outputs = null;
            }
            return input.releaseOwners(failure);
        }

        /**
         * Holds the rows of {@code batch}, and returns the address of the memory for their results.
         */
        private long take(BatchView batch, BufferPool pool) {
            assert batch.deferredProjection == null : "a driver computes the rows it passes on";
            outputs = pool.takeOutputs(NativeOutputs.Kind.ROWS);
            input.accept(batch);
            return outputs.getAddress();
        }
    }
}
