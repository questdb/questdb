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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.IntStack;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * A source and the stages over it, as both kinds of pipeline run them: a {@link DriverPipeline} runs a copy of the
 * stages of a driver segment over the morsels of one driver, and a {@link BatchPipeline} pulls its stages for its
 * consumer to the end of its input. The chain holds the stages, the outputs of the stages it writes through and their
 * pooling, the demand of its consumer, the stack of the stages that resume first and the stage whose finish runs next,
 * and opens and releases its source and its stages. The operators from {@link #ownedCount} on are borrowed, see
 * {@link SegmentSpec#borrowFrom}: the chain releases them and never closes them.
 */
public abstract sealed class StageChain implements SymbolTableSource, QuietCloseable permits BatchPipeline, DriverPipeline {
    final ObjList<BatchOperator> operators;
    // the outputs of the stages, which the chain writes through unless a driver publishes its batches to leases
    final ObjList<BatchView> outputs;
    final ObjList<BatchView> pendingInputs;
    final IntStack resumableStages = new IntStack();
    final BatchSource source;
    private final int ownedCount;
    // the rows the consumer of the current drive still reads from the last stage
    long demand = Long.MAX_VALUE;
    // the stage whose finish runs next once an operator ended the input early or the input ended, or -1
    int finishStage = -1;
    boolean needsInputCheck;
    // the pending injection of the engine's test hooks, which the execution read as it opened, or null
    @Nullable BatchTestHooks.PendingInjection pendingInjection;
    // the stage whose input check runs next, downstream to upstream; a task wait resumes the checks there
    int prepareStage;
    long reportedSize = -1;
    private boolean hasOpened;
    // the consumer of the chain keeps its output batches, see BatchPipeline#retainOutput
    private boolean isOutputRetained;
    // the pool of the stage outputs a later stage or the consumer retains, see BatchOperator#retainsInput
    private @Nullable BufferPool outputPool;

    /**
     * The chain of {@code operators} over {@code source}, of which it owns the first {@code ownedCount}, writing
     * through stage outputs of its own with {@code ownsOutputs}.
     */
    StageChain(BatchSource source, ObjList<BatchOperator> operators, int ownedCount, boolean ownsOutputs) {
        assert ownedCount >= 0 && ownedCount <= operators.size();
        this.source = source;
        this.operators = operators;
        this.ownedCount = ownedCount;
        final int n = operators.size();
        this.outputs = new ObjList<>(ownsOutputs ? n : 0);
        if (ownsOutputs) {
            for (int i = 0; i < n; i++) {
                outputs.add(BatchView.ofBatches(operators.getQuick(i).getColumnCount()));
            }
        }
        this.pendingInputs = new ObjList<>(n);
        poolRetainedOutputs();
    }

    @Override
    public void close() {
        Throwable failure = freeOutputs(releaseChain(null, false));
        if (operators.size() > ownedCount) {
            operators.setPos(ownedCount);
        }
        failure = Misc.freeObjListBestEffort(failure, operators);
        operators.clear();
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, source));
    }

    public int getFrameColumnIndex(int columnIndex) {
        for (int i = operators.size() - 1; i >= 0; i--) {
            columnIndex = operators.getQuick(i).traits().inputColumn(columnIndex);
            if (columnIndex < 0) {
                return -1;
            }
        }
        return source.getFrameColumnIndex(columnIndex);
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return output().getSymbolTable(columnIndex);
    }

    SymbolTable getStageSymbolTable(int stageIndex, int columnIndex) {
        return operators.getQuick(stageIndex).getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return output().newSymbolTable(columnIndex);
    }

    SymbolTable newStageSymbolTable(int stageIndex, int columnIndex) {
        return operators.getQuick(stageIndex).newSymbolTable(columnIndex);
    }

    public void readEvidence(ExchangeEvidence sink) {
        source.readEvidence(sink);
        for (int i = 0, n = operators.size(); i < n; i++) {
            operators.getQuick(i).readEvidence(sink);
        }
    }

    /**
     * Opens the source, then the stages in order, as steps of {@code open}.
     */
    final void beginChain(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        hasOpened = true;
        pendingInjection = executionContext.getCairoEngine().getBatchTestHooks().getPendingInjection();
        if (outputPool != null) {
            outputPool.open(executionContext.getMemoryTracker());
        }
        source.beginOpen(open);
        if (open.isPending()) {
            open.then(next -> openStages(next, 0));
        } else {
            openStages(open, 0);
        }
    }

    /**
     * The size after the open operators before {@code index}. Only a direct COUNT can use its source's overflow value.
     */
    final long calculatedSize(int index, boolean directCount) {
        for (int i = 0; directCount && i < index; i++) {
            // the source counts the rows a projection, or the probe of the join it sizes, emits
            final BatchTraits.Rows rows = operators.getQuick(i).traits().rows();
            directCount = rows == BatchTraits.Rows.SAME || rows == BatchTraits.Rows.EXPANDING;
        }
        long size = directCount ? source.calculateSizeForCount() : source.calculateSize();
        for (int i = 0; i < index && size >= 0; i++) {
            size = operators.getQuick(i).reportedSize(size);
        }
        return size;
    }

    /**
     * Gives up the source and the operators, which a chain that replaces this one took before it opened, see
     * {@link BatchPipeline#of}, and frees the outputs of the stages.
     */
    final void disown() {
        assert !hasOpened && ownedCount == operators.size();
        operators.clear();
        CairoException.rethrowCleanupFailure(freeOutputs(null));
    }

    /**
     * Maps each output column in {@code mapping} to the column of the scan it reads unchanged, and adds the columns of
     * the scan the operators read to choose their rows to {@code readColumns}; false when an operator computes a column
     * or cannot tell what it reads.
     */
    final boolean mapScanColumns(IntList mapping, IntHashSet readColumns) {
        final IntHashSet selectionColumns = new IntHashSet();
        for (int i = operators.size() - 1; i >= 0; i--) {
            final BatchOperator operator = operators.getQuick(i);
            final BatchTraits traits = operator.traits();
            if (!traits.isStream() || !traits.isSelection() || !operator.addSelectionColumns(selectionColumns)) {
                return false;
            }
            for (int k = 0; k < mapping.size(); k++) {
                mapping.setQuick(k, traits.inputColumn(mapping.getQuick(k)));
            }
            for (int k = 0, n = selectionColumns.size(); k < n; k++) {
                final int column = scanColumn(selectionColumns.get(k), i);
                if (column < 0) {
                    return false;
                }
                readColumns.add(column);
            }
            selectionColumns.clear();
        }
        return true;
    }

    /**
     * Releases the stages, from the last, their outputs and the source; with {@code retainFixedColumns} the stages and
     * outputs keep the scratch memory a repeated execution would allocate again.
     */
    final @Nullable Throwable releaseChain(@Nullable Throwable failure, boolean retainFixedColumns) {
        for (int i = operators.size() - 1; i >= 0; i--) {
            try {
                final BatchOperator operator = operators.getQuick(i);
                failure = retainFixedColumns && operator instanceof LiveViewWalInput.ScratchRetaining retaining
                        ? retaining.releaseScratch(failure, true) : operator.release(failure);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            if (outputs.size() > 0) {
                failure = outputs.getQuick(i).release(retainFixedColumns, failure);
            }
        }
        if (outputPool != null) {
            failure = outputPool.release(failure);
        }
        failure = BatchSource.releaseSafely(source, failure);
        resetStages();
        reportedSize = -1;
        return failure;
    }

    final void releaseOutputBuffers() {
        for (int i = 0; i < outputs.size(); i++) {
            outputs.getQuick(i).release();
        }
    }

    final void resetStages() {
        finishStage = -1;
        resumableStages.clear();
        pendingInputs.clear();
    }

    /**
     * Tells the pipeline that its consumer keeps output batches past the call that delivered them, holding the owners
     * of the storage they read, as {@link BatchOperator#retainsInput} tells it of a stage.
     */
    final void retainOutput() {
        isOutputRetained = true;
        poolRetainedOutputs();
    }

    /**
     * Runs the pending injection of the engine's test hooks, if any, at {@code stage}, see
     * {@link ProgressWait#injectPending}.
     */
    final void injectPending(int stage) {
        if (pendingInjection != null) {
            ProgressWait.injectPending(pendingInjection, this, TaskWait.current(), stage);
        }
    }

    /**
     * Runs the stages from {@code stage} up to {@code stageCount} over {@code input}, or finishes the stage when it is
     * null, each over the output of the one before: the output of the last stage, or null once a stage produced no row. A
     * stage with more output for its input, or that meets a wait, resumes first in the next run, see
     * {@link #resumableStages}. An operator that ends early leaves the stages after it to finish and stops the source,
     * see {@link BatchTraits#hasEarlyEnd()}.
     */
    final @Nullable BatchView runStages(int stage, @Nullable BatchView input, ObjList<BatchView> stageOutputs, int stageCount) {
        // an operator's demand follows from the operators after it, which change it only as they run themselves
        tellDemand(stage, stageCount);
        while (stage < stageCount) {
            final BatchOperator operator = operators.getQuick(stage);
            final BatchView output = stageOutputs.getQuick(stage);
            final BatchOperator.Progress progress;
            try {
                injectPending(stage);
                progress = input != null ? operator.execute(input, output) : operator.finish(output);
            } catch (QueryPendingException pending) {
                if (input != null) {
                    resumableStages.push(stage);
                    pendingInputs.add(input);
                }
                throw pending;
            }
            switch (progress) {
                case HAVE_MORE_OUTPUT -> {
                    if (input != null) {
                        resumableStages.push(stage);
                        pendingInputs.add(input);
                    }
                }
                case INPUT_DONE, FINISHED -> {
                    assert input != null || progress == BatchOperator.Progress.FINISHED;
                    resumableStages.clear();
                    pendingInputs.clear();
                    finishStage = progress == BatchOperator.Progress.INPUT_DONE ? stage : stage + 1;
                    source.stop();
                }
                case NEED_INPUT -> {
                    assert input != null;
                }
            }
            if (output.getRowCount() == 0) {
                return null;
            }
            input = output;
            stage++;
        }
        return input;
    }

    /**
     * The access of stage {@code stage} to the scan its input reads in order, see {@link ScanAccess}, or null.
     */
    abstract @Nullable ScanAccess scanAccess(int stage);

    /**
     * Tells the operators from the last of {@code stageCount} down to {@code stage}, which runs next, the rows their
     * consumers still read, and returns the rows the stage reads from its input; a prefix that a count drives has a
     * consumer that reads all of them.
     */
    final long tellDemand(int stage, int stageCount) {
        long rows = stageCount == operators.size() ? demand : Long.MAX_VALUE;
        for (int i = stageCount - 1; i >= stage; i--) {
            rows = operators.getQuick(i).demand(rows);
        }
        return rows;
    }

    private static void openStage(BatchOperator operator, SymbolTableSource input, long inputSize, @Nullable ScanAccess access, BatchOpen open)
            throws SqlException {
        open.setInputScanAccess(access);
        try {
            operator.beginOpen(input, inputSize, open);
        } finally {
            open.setInputScanAccess(null);
        }
    }

    /**
     * Frees the outputs of the stages and their pool.
     */
    private @Nullable Throwable freeOutputs(@Nullable Throwable failure) {
        failure = Misc.freeObjListBestEffort(failure, outputs);
        outputs.clear();
        if (outputPool != null) {
            failure = outputPool.release(failure);
            outputPool = null;
        }
        return failure;
    }

    private void openStages(BatchOpen open, int start) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        SymbolTableSource input = start == 0 ? source : operators.getQuick(start - 1);
        long size = start == 0 ? source.reportedSize() : operators.getQuick(start - 1).reportedSize(reportedSize);
        for (int i = start, n = operators.size(); i < n; i++) {
            final BatchOperator operator = operators.getQuick(i);
            if (outputs.size() > 0) {
                outputs.getQuick(i).open(executionContext.getMemoryTracker());
            }
            final long inputSize = size < 0 && operator.isInputSizeCalculated() ? calculatedSize(i, operator.isDirectCount()) : size;
            final ScanAccess access = scanAccess(i);
            if (operator.waitsAtOpen()) {
                final SymbolTableSource operatorInput = input;
                open.await(resumed -> openStage(operator, operatorInput, inputSize, access, resumed));
            } else {
                openStage(operator, input, inputSize, access, open);
            }
            if (open.isPending()) {
                final int next = i + 1;
                reportedSize = size;
                open.then(resumed -> openStages(resumed, next));
                return;
            }
            size = operator.reportedSize(size);
            input = operator;
        }
        reportedSize = size;
        resetStages();
        needsInputCheck = true;
        prepareStage = operators.size() - 1;
    }

    private SymbolTableSource output() {
        final int n = operators.size();
        return n > 0 ? operators.getQuick(n - 1) : source;
    }

    /**
     * Makes each stage output that a later stage retains, directly or through stages that pass input columns on, a
     * view that publishes buffers of a pool of the chain, so the batches that stage keeps own their storage and the
     * stage that wrote them writes the next batch elsewhere. The chain decides it while it is built, before a stage
     * writes its first batch.
     */
    private void poolRetainedOutputs() {
        assert !hasOpened : "stage outputs are pooled before the chain opens";
        boolean isRetained = isOutputRetained;
        for (int i = Math.min(outputs.size(), operators.size()) - 1; i >= 0; i--) {
            if (i < operators.size() - 1) {
                final BatchOperator next = operators.getQuick(i + 1);
                isRetained = next.retainsInput() || isRetained && next.traits().isStream();
            }
            final BatchView stageOutput = outputs.getQuick(i);
            if (isRetained && !stageOutput.isPooled()) {
                if (outputPool == null) {
                    outputPool = new BufferPool();
                }
                outputs.setQuick(i, new BatchView(stageOutput.getColumnCount(), BatchRuntime.BATCH_ROW_COUNT, outputPool));
                stageOutput.close();
            }
        }
    }

    /**
     * The column of the chain's source that input column {@code column} of operator {@code stage} carries.
     */
    private int scanColumn(int column, int stage) {
        for (int i = stage - 1; i >= 0 && column >= 0; i--) {
            column = operators.getQuick(i).traits().inputColumn(column);
        }
        return column;
    }
}
