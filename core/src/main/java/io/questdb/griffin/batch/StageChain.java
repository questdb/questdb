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

import io.questdb.griffin.batch.scan.ScanAccess;
import io.questdb.griffin.batch.expr.NativeRun;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.IntStack;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * A source and the stages over it, as both kinds of pipeline run them: a {@link DriverPipeline} runs a copy of the
 * stages of a driver segment over the morsels of one driver, and a {@link BatchPipeline} pulls its stages for its
 * consumer to the end of its input. The chain holds the stages, the outputs of the stages it writes through and their
 * pooling, the demand of its consumer, the stack of the stages that resume first and the stage whose finish runs next,
 * and opens and releases its source and its stages. The operators from {@link #ownedCount} on are borrowed, see
 * {@link SegmentSpec#borrowFrom}: the chain releases them and never closes them.
 */
public abstract sealed class StageChain implements SymbolTableSource, QuietCloseable permits BatchPipeline, DriverPipeline {
    // sentinels returned by chain step helpers
    static final BatchView DRAIN_STARTED = new BatchView(0);
    static final BatchView NO_ROWS = new BatchView(0);
    // sentinel in pendingSlices recording that a pending input was explicitly kept unsliced
    private static final SlicedInput UNSLICED = new SlicedInput();
    final ObjList<BatchOperator> operators;
    private final BatchOpen.Step openFromStart = this::openFromStart;
    private final BatchOpen.Step openNextStages = this::openNextStages;
    private final BatchOpen.Step openWaitingStage = this::openWaitingStage;
    // the outputs of the stages, which the chain writes through unless a driver publishes its batches to leases
    final ObjList<BatchView> outputs;
    final ObjList<BatchView> pendingInputs;
    // the NativeRun chosen when each pending input arrived at its stage, or null when running apart (lockstep with resumableStages/pendingInputs)
    final ObjList<@Nullable NativeRun> pendingRuns;
    // the SlicedInput chosen for each pending input (UNSLICED when kept unsliced, null when not yet decided; lockstep with pendingRuns)
    final ObjList<@Nullable SlicedInput> pendingSlices;
    final IntStack resumableStages = new IntStack();
    public final BatchSource source;
    private final boolean hasLimit;
    // the first LIMIT, if the stages before it can evaluate the rows of the tail first, or -1
    private final int limitStage;
    // of the outputs and the runs, or null for a driver that leaves nothing to the next execution
    private final @Nullable ExecutionMemory memory;
    private final int ownedCount;
    private final boolean ownsOutputs;
    private final AsyncQueryErrorState rowError = new AsyncQueryErrorState();
    // of each stage that writes values for the rows it reads, the parts of a batch it reads under a memory limit
    private final ObjList<@Nullable SlicedInput> slicedInputs;
    // the last stage that puts out any number of rows for one of its input, or -1
    private final int multiplyingStage;
    // the bytes that a stage may write at once in a query without a memory limit, 0 for any number
    private final long unlimitedBatchBytes;
    // the bytes that a stage may write at once, 0 without a memory limit
    public long batchByteLimit;
    // the error of an upstream stage waiting while stages behind it drain complete buffered rows
    final AsyncQueryErrorState deferredError = new AsyncQueryErrorState();
    // the rows the consumer of the current drive still reads from the last stage
    long demand = Long.MAX_VALUE;
    // the stage draining buffered rows after an upstream row error, or -1
    int drainingStage = -1;
    // the stage ending the morsel once its input ended in DriverPipeline, or -1
    int endingStage = -1;
    // the rows that are enough for that consumer, see BatchSource#demand
    long enoughRows = Long.MAX_VALUE;
    // the last stage of runStages, pullSource, or advanceTail that threw an exception
    int failedStage = -1;
    // the stage whose finish runs next once an operator ended the input early or the input ended, or -1
    int finishStage = -1;
    // the last finishStage entered in BatchPipeline, to avoid polling on no-op trailing stages after upstream already finished
    int lastFinishStage = -1;
    // the next stage after advanceTail emitted rows
    int tailNextStage;
    // counts the rows and times the work of the source and the stages as EXPLAIN ANALYZE runs the execution, else null
    @Nullable StageMeter meter;
    boolean needsInputCheck;
    // the pending injection of the engine's test hooks, which the execution read as it opened, or null
    @Nullable BatchTestHooks.PendingInjection pendingInjection;
    // the stage whose input check runs next, downstream to upstream; a task wait resumes the checks there
    int prepareStage;
    long reportedSize = -1;
    private @Nullable SqlExecutionContext executionContext;
    // stands for the row that failed last, see BatchView#getRowError, or null before the first one
    private @Nullable BatchView failedRow;
    private boolean hasOpened;
    // true once tellDemand(0, operators.size()) saw Long.MAX_VALUE at every stage
    private boolean isDemandSteadyUnlimited;
    // whether the current open opens stage outputs (false for DriverPipeline executions using StageOutputs)
    private boolean isOpeningOutputs;
    // whether stage outputs (and outputPool) were opened in the current execution
    private boolean isOutputsOpen;
    // reusable state for suspended stage open continuations (avoids capturing lambdas in openStages)
    private @Nullable ScanAccess openingAccess;
    private @Nullable SymbolTableSource openingInput;
    private long openingInputSize;
    private int openingNextStage;
    private @Nullable BatchOperator openingOperator;
    // the batch last pulled from nextInput() after caller propagated stage-0 demand/enoughRows
    private @Nullable BatchView propagatedInput;
    // the stages that go on after the error of a row in this execution, see BatchOperator#resumeAfterErrors, or null
    // before the first one
    private @Nullable IntHashSet resumingStages;
    // the source gave a batch in this execution
    private boolean hasReadBatch;
    // whether the chain's consumer reads only row counts and no column values
    private boolean isCountOnly;
    // trailing fused GroupDriver::push sink on parallel DriverPipeline, or null
    private @Nullable NativeRun.GroupPushTarget tailGroupTarget;
    private int tailGroupDriver;
    private int tailGroupMorsel;
    // true when a stage in the trailing native stretch produces a non-shared NativeSymbolTable
    // or is a writing stage under a query memory limit
    private boolean isTailGroupBlocked;
    // the consumer of the chain keeps its output batches, see BatchPipeline#retainOutput
    private boolean isOutputRetained;
    // the pool of the stage outputs a later stage or the consumer retains, see BatchOperator#retainsInput
    private @Nullable BufferPool outputPool;
    // per-stage slicers for long batches (> BATCH_ROW_COUNT) entering stages that do not read long batches, lazily allocated
    private @Nullable ObjList<@Nullable SlicedInput> longInputs;
    // the rows that the chain put out in the execution
    private long rowsOut;
    // by stage: the run that starts there, without steps while the execution has none there, or null
    private final ObjList<NativeRun> runs = new ObjList<>(0);
    // by stage: exclusive end of the contiguous native stretch starting at this stage (or 0 when not eligible to fuse)
    private final IntList nativeRunEnds = new IntList(0);

    /**
     * The chain of {@code operators} over {@code source}, of which it owns the first {@code ownedCount}, writing
     * through stage outputs of its own with {@code ownsOutputs}. {@code memory}: that of the consumer or the driver that runs
     * it, see {@link ExecutionScope#getDriverMemory}.
     */
    StageChain(BatchSource source, ObjList<BatchOperator> operators, int ownedCount, boolean ownsOutputs, @Nullable ExecutionMemory memory) {
        assert ownedCount >= 0 && ownedCount <= operators.size();
        this.source = source;
        this.operators = operators;
        this.ownedCount = ownedCount;
        this.ownsOutputs = ownsOutputs;
        this.memory = memory;
        final int n = operators.size();
        this.outputs = new ObjList<>(ownsOutputs ? n : 0);
        // see poolRetainedOutputs()
        outputs.setPos(ownsOutputs ? n : 0);
        this.pendingInputs = new ObjList<>(n);
        this.pendingRuns = new ObjList<>(n);
        this.pendingSlices = new ObjList<>(n);
        this.slicedInputs = new ObjList<>(n);
        int limitStage = -1;
        int multiplyingStage = -1;
        boolean isWritingArrays = false;
        for (int i = 0; i < n; i++) {
            final BatchOperator operator = operators.getQuick(i);
            final BatchTraits traits = operator.traits();
            slicedInputs.add(traits.isWriting() ? new SlicedInput() : null);
            isWritingArrays |= traits.isWritingArrays();
            if (traits.rows() == BatchTraits.Rows.EXPANDING) {
                multiplyingStage = i;
            }
            if (limitStage < 0 && operator.isLimit()) {
                limitStage = i;
            }
        }
        this.multiplyingStage = multiplyingStage;
        this.unlimitedBatchBytes = isWritingArrays ? OrderedGather.DEFAULT_SLOT_BYTE_LIMIT : 0;
        this.hasLimit = limitStage >= 0;
        this.limitStage = hasLimit && ChainTraits.ofOperators(operators, limitStage).canReadTail() ? limitStage : -1;
        poolRetainedOutputs();
        if (n > 0 && operators.getQuick(0).readsLongBatches()) {
            source.serveLongBatches();
        }
    }

    @Override
    public void close() {
        // an execution that ended released the chain
        Throwable failure = freeOutputs(executionContext != null ? releaseChain(null, false) : null);
        failure = Misc.freeObjListBestEffort(failure, runs);
        if (operators.size() > ownedCount) {
            operators.setPos(ownedCount);
        }
        failure = Misc.freeObjListBestEffort(failure, operators);
        operators.clear();
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, source));
    }

    /**
     * See {@link BatchOperator#looksUpFrames()}.
     */
    boolean looksUpFrames() {
        for (int i = 0, n = operators.size(); i < n; i++) {
            if (operators.getQuick(i).looksUpFrames()) {
                return true;
            }
        }
        return false;
    }

    public boolean hasNoStages() {
        return operators.size() == 0;
    }

    /**
     * Returns whether {@link #pendingInputs} currently holds {@code target} waiting for a stage to drain it.
     */
    public boolean hasPendingInput(BatchView target) {
        for (int i = 0, n = pendingInputs.size(); i < n; i++) {
            if (pendingInputs.getQuick(i) == target) {
                return true;
            }
        }
        return false;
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

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return output().newSymbolTable(columnIndex);
    }

    /**
     * The consumer of the chain took {@code rows} rows of it.
     */
    final void addOutput(int rows) {
        rowsOut += rows;
        if (enoughRows != Long.MAX_VALUE) {
            enoughRows = Math.max(1, enoughRows - rows);
        }
    }

    /**
     * Opens the source, then the stages in order, as steps of {@code open}.
     */
    final void beginChain(BatchOpen open) throws SqlException {
        beginChain(open, ownsOutputs);
    }

    /**
     * Opens the source, then the stages in order, as steps of {@code open}, opening stage outputs only when
     * {@code openOutputs} is true.
     */
    final void beginChain(BatchOpen open, boolean openOutputs) throws SqlException {
        executionContext = open.getExecutionContext();
        hasOpened = true;
        isCountOnly = false;
        tailGroupTarget = null;
        tailGroupDriver = 0;
        tailGroupMorsel = 0;
        isTailGroupBlocked = false;
        isOpeningOutputs = openOutputs && outputs.size() > 0;
        isOutputsOpen = false;
        openingOperator = null;
        openingInput = null;
        openingAccess = null;
        propagatedInput = null;
        pendingInjection = executionContext.getCairoEngine().getBatchTestHooks().getPendingInjection();
        final PlanAnalysis metrics = PlanAnalysis.metricsOf(executionContext);
        for (int i = 0, n = slicedInputs.size(); i < n; i++) {
            final SlicedInput slicedInput = slicedInputs.getQuick(i);
            if (slicedInput != null) {
                slicedInput.open(metrics);
            }
        }
        if (longInputs != null) {
            for (int i = 0, n = longInputs.size(); i < n; i++) {
                final SlicedInput longInput = longInputs.getQuick(i);
                if (longInput != null) {
                    longInput.open(metrics);
                }
            }
        }
        if (isOpeningOutputs) {
            isOutputsOpen = true;
            if (outputPool != null) {
                outputPool.open(executionContext);
            }
        }
        final PlanAnalysis analysis = PlanAnalysis.of(executionContext);
        meter = analysis != null ? new StageMeter(analysis, physicalSource(), operators) : null;
        final int caller = enterStage(-1);
        try {
            source.beginOpen(open);
        } finally {
            leaveStage(caller);
        }
        if (open.isPending()) {
            open.then(openFromStart);
        } else {
            openStages(open, 0, isOpeningOutputs);
        }
    }

    private void openFromStart(BatchOpen next) throws SqlException {
        openStages(next, 0, isOpeningOutputs);
    }

    private void openNextStages(BatchOpen next) throws SqlException {
        openingOperator = null;
        openingInput = null;
        openingAccess = null;
        openStages(next, openingNextStage, isOpeningOutputs);
    }

    private void openWaitingStage(BatchOpen resumed) throws SqlException {
        openStage(openingOperator, openingInput, openingInputSize, openingAccess, resumed);
    }

    /**
     * Finds the neighbouring stages that the Rust engine takes a batch through in one call, once every stage is open and
     * prepared. EXPLAIN ANALYZE counts the rows between the stages, and the injected waits come between them, so these
     * executions have none.
     */
    final void beginRuns() {
        assert executionContext != null;
        nativeRunEnds.clear();
        isTailGroupBlocked = false;
        if (finishStage >= 0 || meter != null || pendingInjection != null
                || executionContext.getCairoEngine().getBatchTestHooks().isStageRunDeclined()) {
            return;
        }
        final MemoryTracker tracker = executionContext.getMemoryTracker();
        final boolean isMemoryLimited = tracker != null && tracker.hasLimit();
        final int count = operators.size();
        int hi;
        for (int lo = 0; lo < count; lo = hi + 1) {
            hi = lo;
            while (hi < count && operators.getQuick(hi).isNative()) {
                hi++;
            }
            // Under a query memory limit, fused GroupDriver::push suppresses output.getWrittenBytes()
            // (setting rowCount to 0), which blinds SlicedInput's byte feedback for writing stages.
            final boolean isTailBlocked = hi > lo && (
                    hasNonSharedNativeSymbolTable(lo, hi)
                            || (isMemoryLimited && hasWritingStage(lo, hi))
            );
            final boolean isDriverTailGroup = hi == count && tailGroupTarget != null;
            if (isDriverTailGroup && isTailBlocked) {
                isTailGroupBlocked = true;
            }
            final boolean hasTailGroup = hi > lo && !isTailBlocked && (
                    isDriverTailGroup
                            || (tailGroupTarget == null && this instanceof BatchPipeline && hi < count && operators.getQuick(hi).asGroupPushTarget() != null)
            );
            final int end = hasTailGroup && hi < count ? hi + 1 : hi;
            if (hi > lo && (lo == 0 || end - lo > 1 || hasTailGroup)) {
                if (nativeRunEnds.size() == 0) {
                    nativeRunEnds.setAll(count, 0);
                }
                for (int k = lo; k < hi; k++) {
                    if (k == 0 || end - k > 1 || hasTailGroup) {
                        nativeRunEnds.setQuick(k, end);
                    }
                }
            }
        }
    }

    /**
     * The object that the plan describes the source of the chain as.
     */
    public Object physicalSource() {
        return source;
    }

    /**
     * The current thread works for stage {@code stage}, or for the source where that is -1, until {@link #leaveStage}
     * ends what this returns, as EXPLAIN ANALYZE runs the execution; any other execution measures nothing.
     */
    final @Nullable ExecutionMemory getMemory() {
        return memory;
    }

    final int enterStage(int stage) {
        return meter != null ? meter.enter(stage) : 0;
    }

    final void leaveStage(int caller) {
        if (meter != null) {
            meter.leave(caller);
        }
    }

    final void setCountOnly() {
        isCountOnly = true;
    }

    final void setTailGroupMorsel(int morsel) {
        tailGroupMorsel = morsel;
    }

    final void setTailGroupTarget(NativeRun.GroupPushTarget target, int driver) {
        tailGroupTarget = target;
        tailGroupDriver = driver;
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
            final BatchOperator operator = operators.getQuick(i);
            size = directCount ? operator.reportedSizeForCount(size) : operator.reportedSize(size);
        }
        return size;
    }

    /**
     * The rows that {@code stages} put out at most over an input of at most {@code inputBound} rows, see
     * {@link BatchOperator#rowBound}, or -1.
     */
    static long rowBound(ObjList<BatchOperator> stages, long inputBound) {
        long bound = inputBound;
        for (int i = 0, n = stages.size(); i < n; i++) {
            bound = stages.getQuick(i).rowBound(bound);
        }
        return bound;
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
     * Maps each output column in {@code mapping} to the column of the scan it reads unchanged, or to
     * {@link BatchTraits#COMPUTED}, and adds the columns of the scan that the operators read themselves, those that they
     * compute columns from among them, to {@code readColumns}; false when an operator does not pass its rows on in order,
     * or cannot tell what it reads. When {@code decidedReadColumns} is non-null, it receives the subset of
     * {@code readColumns} read by stages other than the dictionary-filtered stage.
     */
    final boolean mapScanColumns(IntList mapping, IntHashSet readColumns) {
        return mapScanColumns(mapping, readColumns, null);
    }

    /**
     * Maps output column {@code outputColumn} backward through identity-order stream stages to its scan column index,
     * or returns {@link BatchTraits#COMPUTED} when an operator is not a stream or alters the column's values or order.
     */
    final int mapIdentityOrderScanColumn(int outputColumn) {
        int column = outputColumn;
        for (int i = operators.size() - 1; i >= 0; i--) {
            final BatchOperator operator = operators.getQuick(i);
            if (!operator.traits().isStream()) {
                return BatchTraits.COMPUTED;
            }
            column = operator.identityOrderInputColumn(column);
            if (column < 0) {
                return BatchTraits.COMPUTED;
            }
        }
        return column;
    }

    final boolean mapScanColumns(IntList mapping, IntHashSet readColumns, @Nullable IntHashSet decidedReadColumns) {
        final IntHashSet columns = new IntHashSet();
        for (int i = operators.size() - 1; i >= 0; i--) {
            final BatchOperator operator = operators.getQuick(i);
            final BatchTraits traits = operator.traits();
            if (!traits.isStream() || !operator.addReadColumns(columns)) {
                return false;
            }
            for (int k = 0; k < mapping.size(); k++) {
                final int column = mapping.getQuick(k);
                mapping.setQuick(k, column < 0 ? BatchTraits.COMPUTED : traits.inputColumn(column));
            }
            final boolean isDecidedStage = i == 0 && decidedReadColumns != null && operator.hasDictionaryFilter();
            for (int k = 0, n = columns.size(); k < n; k++) {
                final int column = scanColumn(columns.get(k), i);
                // what an operator below computes the others from is among the columns it reads
                if (column >= 0) {
                    readColumns.add(column);
                    if (decidedReadColumns != null && !isDecidedStage) {
                        decidedReadColumns.add(column);
                    }
                }
            }
            columns.clear();
        }
        return true;
    }

    /**
     * Releases the stages, from the last, their outputs and the source; with {@code retainFixedColumns} the stages and
     * outputs keep the scratch memory a repeated execution would allocate again.
     */
    final @Nullable Throwable releaseChain(@Nullable Throwable failure, boolean retainFixedColumns) {
        for (int i = 0, n = runs.size(); i < n; i++) {
            if (runs.getQuick(i) != null) {
                failure = runs.getQuick(i).release(failure, retainFixedColumns);
            }
        }
        executionContext = null;
        meter = null;
        nativeRunEnds.clear();
        hasReadBatch = false;
        isCountOnly = false;
        tailGroupTarget = null;
        tailGroupDriver = 0;
        tailGroupMorsel = 0;
        isTailGroupBlocked = false;
        isOpeningOutputs = false;
        openingOperator = null;
        openingInput = null;
        openingAccess = null;
        propagatedInput = null;
        final boolean releaseOutputs = isOutputsOpen;
        isOutputsOpen = false;
        for (int i = operators.size() - 1; i >= 0; i--) {
            try {
                final BatchOperator operator = operators.getQuick(i);
                failure = retainFixedColumns && operator instanceof LiveViewWalInput.ScratchRetaining retaining
                        ? retaining.releaseScratch(failure, true) : operator.release(failure);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            if (releaseOutputs && outputs.size() > 0) {
                failure = outputs.getQuick(i).release(retainFixedColumns, failure);
            }
        }
        if (releaseOutputs && outputPool != null) {
            failure = outputPool.release(failure);
        }
        failure = BatchSource.releaseSafely(source, failure);
        if (resumingStages != null) {
            resumingStages.clear();
        }
        resetStages();
        reportedSize = -1;
        return failure;
    }

    /**
     * The next batch of the source, or null at its end.
     */
    final @Nullable BatchView nextInput() {
        propagatedInput = null;
        final BatchView batch;
        if (meter == null) {
            batch = source.next();
        } else {
            final int caller = meter.enter(-1);
            try {
                batch = source.next();
            } finally {
                meter.leave(caller);
            }
            meter.addRows(-1, batch);
        }
        if (batch != null && batch.getRowError() == null && batch.getRowCount() > 0) {
            propagatedInput = batch;
        }
        return batch;
    }

    /**
     * Checks {@link BatchOperator#prepareInput()} once per open from downstream to upstream, resumes error handling
     * before a tail LIMIT on consumer pipelines, and opens native stage runs.
     */
    final void prepareChain(boolean isDriver) {
        if (needsInputCheck) {
            for (int i = prepareStage; i >= 0; i = --prepareStage) {
                final int caller = enterStage(i);
                final boolean hasInput;
                try {
                    hasInput = operators.getQuick(i).prepareInput();
                } finally {
                    leaveStage(caller);
                }
                if (!hasInput) {
                    assert !isDriver : "an operator of a driver ended its output early";
                    finishStage = i;
                    break;
                }
            }
            needsInputCheck = false;
            if (!isDriver) {
                resumeBeforeLimit();
            }
            beginRuns();
        }
    }

    final @Nullable BatchView pullOrDrain(int stageCount) {
        source.demand(tellDemand(0, stageCount), enoughRows(0, stageCount));
        injectPending(-1);
        try {
            return nextInput();
        } catch (QueryPendingException pending) {
            throw pending;
        } catch (RuntimeException e) {
            failAndStartDrain(-1, e, stageCount);
            return DRAIN_STARTED;
        }
    }

    final @Nullable BatchView runOrDrain(
            int stage,
            @Nullable BatchView input,
            ObjList<BatchView> stageOutputs,
            int stageCount,
            boolean isResumed,
            @Nullable NativeRun resumedRun,
            @Nullable SlicedInput resumedSlice
    ) {
        if (input != null && input.getRowError() != null) {
            return passError(input);
        }
        try {
            return runStages(stage, input, stageOutputs, stageCount, isResumed, resumedRun, resumedSlice);
        } catch (QueryPendingException pending) {
            throw pending;
        } catch (RuntimeException e) {
            failAndStartDrain(failedStage, e, stageCount);
            return DRAIN_STARTED;
        }
    }

    final boolean deliverOutput(Consumer<BatchView> sink, @Nullable BatchView output, int stageCount) {
        if (output == null) {
            return false;
        }
        try {
            injectPending(stageCount);
            sink.accept(output);
        } catch (QueryPendingException pending) {
            pushResumable(stageCount, output, null, null);
            throw pending;
        }
        addOutput(output.getRowCount());
        return true;
    }

    final void pushResumable(int stage, BatchView input, @Nullable NativeRun run, @Nullable SlicedInput slice) {
        resumableStages.push(stage);
        pendingInputs.add(input);
        pendingRuns.add(run);
        pendingSlices.add(slice);
        assert resumableStages.size() == pendingInputs.size()
                && pendingInputs.size() == pendingRuns.size()
                && pendingRuns.size() == pendingSlices.size();
    }

    final void failAndStartDrain(int stage, RuntimeException failure, int stageCount) {
        assert !(failure instanceof QueryPendingException);
        endingStage = -1;
        finishStage = -1;
        lastFinishStage = -1;
        if (!BatchOperator.isRowError(failure) || DriverSegment.isDefect(failure) || stage + 1 >= stageCount) {
            clearDrain();
            dropInputs();
            throw failure;
        }
        deferredError.clear();
        deferredError.setError(failure);
        dropInputs();
        drainingStage = stage + 1;
    }

    final @Nullable BatchView advanceTailOrDrain(ObjList<BatchView> stageOutputs, int stageCount, boolean isDrain) {
        final int stage = isDrain ? drainingStage : endingStage;
        final BatchView output = stageOutputs.getQuick(stage);
        injectPending(stage);
        tellDemand(stage, stageCount);
        final BatchOperator.Progress progress;
        final int caller = enterStage(stage);
        try {
            final BatchOperator operator = operators.getQuick(stage);
            progress = isDrain ? operator.drainBeforeError(output) : operator.endMorsel(output);
        } catch (QueryPendingException pending) {
            throw pending;
        } catch (RuntimeException e) {
            failAndStartDrain(stage, e, stageCount);
            return DRAIN_STARTED;
        } finally {
            leaveStage(caller);
        }
        if (progress == BatchOperator.Progress.NEED_INPUT) {
            if (isDrain) {
                drainingStage++;
            } else {
                endingStage++;
            }
        }
        if (meter != null) {
            meter.addRows(stage, output);
        }
        if (output.getRowCount() > 0) {
            tailNextStage = stage + 1;
            return output;
        }
        return progress == BatchOperator.Progress.NEED_INPUT ? null : NO_ROWS;
    }

    final void releaseOutputBuffers() {
        for (int i = 0; i < outputs.size(); i++) {
            outputs.getQuick(i).release();
        }
    }

    /**
     * Hands {@code failedRow}, a batch in the place of a row that failed, to the LIMIT that keeps the last rows, or returns it
     * for the consumer of the chain, which then does.
     */
    final @Nullable BatchView passError(BatchView failedRow) {
        if (limitStage < 0) {
            return failedRow;
        }
        operators.getQuick(limitStage).passError(failedRow.getRowError());
        return null;
    }

    /**
     * Has the stages before a LIMIT that keeps the last rows, and the source, go on after the errors of rows, once the LIMIT
     * knows its rows.
     */
    final void resumeBeforeLimit() {
        if (limitStage >= 0 && finishStage < 0 && operators.getQuick(limitStage).keepsLastRows()) {
            resumeAfterErrors(limitStage);
        }
    }

    /**
     * Has the source and the first {@code stageCount} stages go on after the errors of rows, see
     * {@link BatchOperator#resumeAfterErrors}.
     */
    final void resumeAfterErrors(int stageCount) {
        source.resumeAfterErrors();
        for (int i = 0; i < stageCount; i++) {
            if (operators.getQuick(i).resumeAfterErrors()) {
                if (resumingStages == null) {
                    resumingStages = new IntHashSet();
                }
                resumingStages.add(i);
            }
        }
    }

    /**
     * Forgets the rows of a pass that counted them, as the chain reads its input again.
     */
    final void rewindMeter() {
        if (meter != null) {
            meter.rewind();
        }
    }

    final void clearDrain() {
        drainingStage = -1;
        deferredError.clear();
    }

    final void rethrowDeferredError() {
        drainingStage = -1;
        try {
            deferredError.throwError();
        } finally {
            deferredError.clear();
        }
    }

    public final void resetStages() {
        endingStage = -1;
        finishStage = -1;
        lastFinishStage = -1;
        failedStage = -1;
        clearDrain();
        enoughRows = Long.MAX_VALUE;
        isDemandSteadyUnlimited = false;
        rowsOut = 0;
        dropInputs();
    }

    /**
     * Tells the pipeline that its consumer keeps output batches past the call that delivered them, holding the owners
     * of the storage they read, as {@link BatchOperator#retainsInput} tells it of a stage.
     */
    public final void retainOutput() {
        isOutputRetained = true;
        poolRetainedOutputs();
    }

    /**
     * Whether a stage keeps batches, see {@link BatchOperator#retainsInput()}.
     */
    final boolean retainsBatches() {
        for (int i = 0, n = operators.size(); i < n; i++) {
            if (operators.getQuick(i).retainsInput()) {
                return true;
            }
        }
        return false;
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
     * null, each over the output of the one before, or together where a {@link NativeRun} starts: the output of the last
     * stage, or null once a stage produced no row. A stage with more output for its input, that read a part of it, see
     * {@link SlicedInput}, or that meets a wait resumes first in the next run, see {@link #resumableStages}. An operator
     * that ends early leaves the stages after it to finish and stops the source, see {@link BatchTraits#hasEarlyEnd()}.
     */
    final @Nullable BatchView runStages(
            int stage,
            @Nullable BatchView input,
            ObjList<BatchView> stageOutputs,
            int stageCount,
            boolean isResumed,
            @Nullable NativeRun resumedRun,
            @Nullable SlicedInput resumedSlice
    ) {
        final boolean isDemandPropagated = stage == 0 && !isResumed && input != null && input == propagatedInput;
        propagatedInput = null;
        // what an operator hears of its consumer follows from the operators after it, which change it only as they run themselves
        if (!isDemandPropagated) {
            tellDemand(stage, stageCount);
            enoughRows(stage, stageCount);
        }
        final long byteLimit = batchByteLimit > 0 ? batchByteLimit : unlimitedBatchBytes;
        boolean isFreshInput = !isResumed;
        boolean isForcedApart = false;
        while (stage < stageCount) {
            final BatchOperator operator = operators.getQuick(stage);
            final NativeRun run;
            try {
                if (input == null || isForcedApart) {
                    run = null;
                } else if (isFreshInput) {
                    run = chooseRun(stage, stageCount, input);
                } else {
                    run = resumedRun;
                }
            } catch (QueryPendingException pending) {
                if (input != null) {
                    pushResumable(stage, input, null, null);
                }
                throw pending;
            } catch (RuntimeException e) {
                failedStage = stage;
                throw e;
            }
            final boolean wasForcedApart = isForcedApart;
            isForcedApart = false;
            final int next = run != null ? stage + run.getStageCount() : stage + 1;
            final BatchView output = stageOutputs.getQuick(next - 1);
            final SlicedInput slicedInput;
            if (input == null) {
                slicedInput = null;
            } else if (!isFreshInput && !wasForcedApart && resumedSlice != null) {
                slicedInput = resumedSlice == UNSLICED ? null : resumedSlice;
            } else {
                slicedInput = slicedInput(stage, next, input, run, byteLimit);
            }
            final BatchOperator.Progress progress;
            final int caller = enterStage(stage);
            try {
                injectPending(stage);
                final BatchView rows = slicedInput != null
                        ? slicedInput.of(input, byteLimit, ownedRowBytes(stage, next), rowLimit(slicedInput, next, stageCount, run)) : input;
                if (slicedInput != null && input.getRowCount() > 0 && output.isPooled()) {
                    output.limitPooledRows(slicedInput.getMaxRows());
                }
                if (run != null && run.hasGroupPush()) {
                    run.setGroupMorsel(tailGroupMorsel);
                }
                progress = run != null
                        ? run.execute(rows, output, byteLimit, enoughRows(next, stageCount), stopCheck())
                        : rows != null ? operator.execute(rows, output) : operator.finish(output);
                if (slicedInput != null && input.getRowCount() > 0) {
                    slicedInput.add(output.getWrittenBytes());
                }
            } catch (QueryPendingException pending) {
                if (input != null) {
                    pushResumable(stage, input, run, slicedInput != null ? slicedInput : UNSLICED);
                }
                throw pending;
            } catch (RuntimeException e) {
                if (input == null || !isResuming(stage, next)) {
                    failedStage = next - 1;
                    throw e;
                }
                BatchOperator.checkRowError(e);
                if (run != null) {
                    // the stages find the last row that failed one by one, and go on behind it; the consumer drops what came
                    // out before it, once or twice
                    run.leaveBatch();
                    isForcedApart = true;
                    continue;
                }
                pushResumable(stage, input, null, slicedInput != null ? slicedInput : UNSLICED);
                rowError.clear();
                rowError.setError(e);
                if (failedRow == null) {
                    failedRow = new BatchView(0);
                }
                failedRow.setRowError(rowError);
                return passError(failedRow);
            } finally {
                leaveStage(caller);
            }
            if (meter != null) {
                meter.addRows(stage, output);
            }
            switch (progress) {
                case HAVE_MORE_OUTPUT -> {
                    if (input != null) {
                        pushResumable(stage, input, run, slicedInput != null ? slicedInput : UNSLICED);
                    }
                }
                case INPUT_DONE, FINISHED -> {
                    assert input != null || progress == BatchOperator.Progress.FINISHED;
                    dropInputs();
                    finishStage = progress == BatchOperator.Progress.INPUT_DONE ? stage : stage + 1;
                    source.stop();
                }
                case NEED_INPUT -> {
                    assert input != null;
                    if (slicedInput != null && slicedInput.next(input)) {
                        pushResumable(stage, input, run, slicedInput);
                    }
                }
            }
            if (output.getRowCount() == 0) {
                return null;
            }
            input = output;
            stage = next;
            isFreshInput = true;
            resumedRun = null;
            resumedSlice = null;
        }
        return input;
    }

    /**
     * Returns a lightweight check reporting whether the owning segment has stopped, or null when the chain has none.
     */
    @Nullable BooleanSupplier stopCheck() {
        return null;
    }

    /**
     * The access of stage {@code stage} to the scan its input reads in order, see {@link ScanAccess}, or null.
     */
    abstract @Nullable ScanAccess scanAccess(int stage);

    /**
     * The rows that are enough for the stages from {@code stage} on, of the first {@code stageCount}, and their consumer.
     */
    final long enoughRows(int stage, int stageCount) {
        long rows = stageCount == operators.size() ? enoughRows : Long.MAX_VALUE;
        if (hasLimit || rows != Long.MAX_VALUE) {
            for (int i = stageCount - 1; i >= stage; i--) {
                rows = operators.getQuick(i).enoughRows(rows);
            }
        }
        return rows;
    }

    /**
     * Tells the operators from the last of {@code stageCount} down to {@code stage}, which runs next, the rows their
     * consumers still read, and returns the rows the stage reads from its input; a prefix that a count drives has a
     * consumer that reads all of them.
     */
    final long tellDemand(int stage, int stageCount) {
        final long initial = stageCount == operators.size() ? demand : Long.MAX_VALUE;
        if (isDemandSteadyUnlimited && initial == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        long rows = initial;
        boolean allUnlimited = initial == Long.MAX_VALUE;
        for (int i = stageCount - 1; i >= stage; i--) {
            rows = operators.getQuick(i).demand(rows);
            if (rows != Long.MAX_VALUE) {
                allUnlimited = false;
            }
        }
        if (stage == 0 && stageCount == operators.size()) {
            isDemandSteadyUnlimited = allUnlimited;
        } else if (!allUnlimited) {
            isDemandSteadyUnlimited = false;
        }
        return rows;
    }

    /**
     * Whether one of the stages from {@code lo} to {@code hi} goes on after the error of a row.
     */
    private boolean isResuming(int lo, int hi) {
        for (int i = lo; resumingStages != null && i < hi; i++) {
            if (resumingStages.contains(i)) {
                return true;
            }
        }
        return false;
    }

    private void openStage(BatchOperator operator, SymbolTableSource input, long inputSize, @Nullable ScanAccess access, BatchOpen open)
            throws SqlException {
        open.setInputScanAccess(access);
        open.setInputSource(source, retainsInputPages(operator));
        try {
            operator.beginOpen(input, inputSize, open);
        } finally {
            open.setInputSource(null, false);
            open.setInputScanAccess(null);
        }
    }

    /**
     * Drops any pending slices at a normal morsel boundary while preserving completed read sizing across morsels of
     * the same execution.
     */
    final void dropMorselInputs() {
        propagatedInput = null;
        resumableStages.clear();
        pendingInputs.clear();
        pendingRuns.clear();
        pendingSlices.clear();
        for (int i = 0, n = slicedInputs.size(); i < n; i++) {
            final SlicedInput slicedInput = slicedInputs.getQuick(i);
            if (slicedInput != null) {
                slicedInput.leaveBatch();
            }
        }
        for (int i = 0, n = runs.size(); i < n; i++) {
            final NativeRun run = runs.getQuick(i);
            if (run != null) {
                run.leaveMorsel();
            }
        }
        if (longInputs != null) {
            for (int i = 0, n = longInputs.size(); i < n; i++) {
                final SlicedInput longInput = longInputs.getQuick(i);
                if (longInput != null) {
                    longInput.leaveBatch();
                }
            }
        }
    }

    /**
     * The stages read no more of the batches they have not read to the end.
     */
    final void dropInputs() {
        propagatedInput = null;
        resumableStages.clear();
        pendingInputs.clear();
        pendingRuns.clear();
        pendingSlices.clear();
        for (int i = 0, n = slicedInputs.size(); i < n; i++) {
            final SlicedInput slicedInput = slicedInputs.getQuick(i);
            if (slicedInput != null) {
                slicedInput.clear();
            }
        }
        for (int i = 0, n = runs.size(); i < n; i++) {
            final NativeRun run = runs.getQuick(i);
            if (run != null) {
                run.leaveBatch();
            }
        }
        if (longInputs != null) {
            for (int i = 0, n = longInputs.size(); i < n; i++) {
                final SlicedInput longInput = longInputs.getQuick(i);
                if (longInput != null) {
                    longInput.clear();
                }
            }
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

    private void openStages(BatchOpen open, int start, boolean openOutputs) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        SymbolTableSource input = start == 0 ? source : operators.getQuick(start - 1);
        long size = start == 0 ? source.reportedSize() : operators.getQuick(start - 1).reportedSize(reportedSize);
        for (int i = start, n = operators.size(); i < n; i++) {
            final BatchOperator operator = operators.getQuick(i);
            if (openOutputs) {
                outputs.getQuick(i).open(executionContext.getMemoryTracker(), memory);
            }
            final long inputSize = size < 0 && operator.isInputSizeCalculated() ? calculatedSize(i, operator.isDirectCount()) : size;
            final ScanAccess access = scanAccess(i);
            final int caller = enterStage(i);
            try {
                if (operator.waitsAtOpen()) {
                    assert !open.isPending();
                    openingOperator = operator;
                    openingInput = input;
                    openingInputSize = inputSize;
                    openingAccess = access;
                    open.await(openWaitingStage);
                } else {
                    openStage(operator, input, inputSize, access, open);
                }
            } finally {
                leaveStage(caller);
            }
            if (open.isPending()) {
                openingNextStage = i + 1;
                reportedSize = size;
                open.then(openNextStages);
                return;
            }
            openingOperator = null;
            openingInput = null;
            openingAccess = null;
            size = operator.reportedSize(size);
            input = operator;
        }
        reportedSize = size;
        resetStages();
        needsInputCheck = true;
        prepareStage = operators.size() - 1;
    }

    /**
     * Whether the native pages in the batches that reach {@code stage} are those of the source, which keeps them.
     */
    private boolean retainsInputPages(BatchOperator stage) {
        for (int i = 0; operators.getQuick(i) != stage; i++) {
            if (!operators.getQuick(i).traits().isStream()) {
                return false;
            }
        }
        return source.retainsNativePages();
    }

    /**
     * The bytes that the stages from {@code lo} to {@code hi} write for a row, or -1 when one of them cannot tell.
     */
    private long ownedRowBytes(int lo, int hi) {
        long bytes = 0;
        for (int i = lo; i < hi; i++) {
            final long own = operators.getQuick(i).traits().ownedRowBytes();
            if (own < 0) {
                return -1;
            }
            bytes += own;
        }
        return bytes;
    }

    private SymbolTableSource output() {
        final int n = operators.size();
        return n > 0 ? operators.getQuick(n - 1) : source;
    }

    /**
     * Whether any stage in the chain may suspend or wait on a {@link TaskWait.Sink} while running.
     */
    final boolean hasWaitingOperator() {
        for (int i = 0, n = operators.size(); i < n; i++) {
            if (operators.getQuick(i).mayWaitDuringExecution()) {
                return true;
            }
        }
        return false;
    }

    @TestOnly
    public int getOwnedOutputCountForTesting() {
        return outputs.size();
    }

    @TestOnly
    public boolean isOutputsOpenForTesting() {
        return isOutputsOpen;
    }

    /**
     * Populates and opens owned stage output views lazily once single-driver direct execution is confirmed on a
     * {@link DriverPipeline}, leaving them unopened on task-mode executions. {@code isRetained}: whether the consumer keeps
     * batches past the next one, see {@link #retainOutput()}.
     */
    final void openOwnedOutputs(SqlExecutionContext executionContext, boolean isRetained) {
        if (isOutputsOpen) {
            return;
        }
        if (isRetained && !isOutputRetained) {
            isOutputRetained = true;
            poolRetainedOutputs(false);
        }
        if (outputs.size() == 0 && operators.size() > 0) {
            outputs.setPos(operators.size());
            poolRetainedOutputs(false);
        }
        if (outputs.size() > 0) {
            isOutputsOpen = true;
            if (outputPool != null) {
                outputPool.open(executionContext);
            }
            final MemoryTracker tracker = executionContext.getMemoryTracker();
            for (int i = 0, n = outputs.size(); i < n; i++) {
                outputs.getQuick(i).open(tracker, memory);
            }
        }
    }

    /**
     * Makes the outputs of the stages: each that a later stage retains, directly or through stages that pass input columns
     * on, a view that publishes buffers of a pool of the chain, so the batches that stage keeps own their storage and the
     * stage that wrote them writes the next batch elsewhere. The chain decides it while it is built, before a stage
     * writes its first batch.
     */
    private void poolRetainedOutputs() {
        poolRetainedOutputs(true);
    }

    private void poolRetainedOutputs(boolean checkUnopened) {
        assert !checkUnopened || !hasOpened : "stage outputs are pooled before the chain opens";
        boolean isRetained = isOutputRetained;
        for (int i = Math.min(outputs.size(), operators.size()) - 1; i >= 0; i--) {
            if (i < operators.size() - 1) {
                final BatchOperator next = operators.getQuick(i + 1);
                // Any non-blocking operator (including expanding joins, unnest, and streamed windows) can publish
                // columns or row mappings referencing its input batch directly.
                isRetained = next.retainsInput() || isRetained && next.traits().rows() != BatchTraits.Rows.BLOCKING;
            }
            final BatchView stageOutput = outputs.getQuick(i);
            final int columnCount = operators.getQuick(i).getColumnCount();
            if (isRetained && (stageOutput == null || !stageOutput.isPooled())) {
                if (outputPool == null) {
                    outputPool = new BufferPool();
                }
                outputs.setQuick(i, new BatchView(columnCount, BatchRuntime.BATCH_ROW_COUNT, outputPool));
                Misc.free(stageOutput);
            } else if (stageOutput == null) {
                outputs.setQuick(i, BatchView.ofBatches(columnCount));
            }
        }
        if (this instanceof BatchPipeline) {
            final boolean sourceRetained = operators.size() == 0
                    ? isOutputRetained
                    : operators.getQuick(0).retainsInput()
                      || (isRetained && operators.getQuick(0).traits().rows() != BatchTraits.Rows.BLOCKING);
            source.setOutputRetained(sourceRetained);
        }
    }

    /**
     * Runs the stages from {@code lo} to {@code hi} together.
     */
    private void beginRun(int lo, int hi) {
        NativeRun run = runs.getQuiet(lo);
        if (run == null) {
            run = new NativeRun(memory);
            runs.extendAndSet(lo, run);
        }
        boolean isWriting = false;
        try {
            final NativeRun.GroupPushTarget serialGroupTarget = tailGroupTarget == null ? operators.getQuick(hi - 1).asGroupPushTarget() : null;
            final int nativeHi = serialGroupTarget != null ? hi - 1 : hi;
            for (int i = lo; i < nativeHi; i++) {
                operators.getQuick(i).addTo(run);
                isWriting |= slicedInputs.getQuick(i) != null;
            }
            if (serialGroupTarget != null) {
                run.addGroupPush(serialGroupTarget, 0);
            } else if (!isTailGroupBlocked && tailGroupTarget != null && hi == operators.size()) {
                run.addGroupPush(tailGroupTarget, tailGroupDriver);
            } else if (isCountOnly && hi == operators.size()) {
                run.markCountOnly();
            }
            run.open(operators.getQuick(nativeHi - 1), executionContext, isWriting, hi - lo);
        } catch (Throwable th) {
            run.release(th, false);
            throw th;
        }
    }

    /**
     * Chooses once per arriving batch whether {@code stage} executes fused in a {@link NativeRun} or apart.
     * The returned choice stays pinned to the batch in {@link #pendingRuns} until the batch is completely drained,
     * so an operator changing {@link BatchOperator#isApart()} mid-batch never restarts an in-progress batch.
     */
    private @Nullable NativeRun chooseRun(int stage, int stageCount, BatchView input) {
        final int rowCount = input.getRowCount();
        if (rowCount == 0 || stage >= nativeRunEnds.size() || !NativeRun.supports(input)) {
            return null;
        }
        final int hi = nativeRunEnds.getQuick(stage);
        if (hi == 0 || hi > stageCount) {
            return null;
        }
        final boolean isTailGroup = isTailGroupPush(hi);
        if (stage == 0) {
            final boolean isWorthRun = isTailGroup
                    || rowCount > BatchRuntime.BATCH_ROW_COUNT
                    || (hi > 1 && (hasReadBatch || operators.getQuick(0).projectedOutputRows(rowCount) > BatchRuntime.BATCH_ROW_COUNT));
            hasReadBatch = true;
            if (!isWorthRun) {
                return null;
            }
        } else if (!isTailGroup && hi - stage <= 1) {
            return null;
        }
        if (isTailGroup && isResuming(stage, hi)) {
            return null;
        }
        if (isAnyApart(stage, hi)) {
            return null;
        }
        NativeRun run = runs.getQuiet(stage);
        if (run == null || run.getStepCount() == 0) {
            if (hasDeferredOpen(stage + 1, hi)) {
                return null;
            }
            beginRun(stage, hi);
            run = runs.getQuick(stage);
        }
        for (int i = stage; i < hi; i++) {
            operators.getQuick(i).noteFusedRows(rowCount);
        }
        return run;
    }

    private boolean hasNonSharedNativeSymbolTable(int lo, int hi) {
        for (int s = lo; s < hi; s++) {
            if (NativeRun.hasNonSharedSymbolTable(operators.getQuick(s))) {
                return true;
            }
        }
        return false;
    }

    private boolean hasWritingStage(int lo, int hi) {
        for (int s = lo; s < hi; s++) {
            if (slicedInputs.getQuick(s) != null) {
                return true;
            }
        }
        return false;
    }

    private boolean isTailGroupPush(int hi) {
        return (!isTailGroupBlocked && hi == operators.size() && tailGroupTarget != null)
                || (tailGroupTarget == null && hi > 0 && operators.getQuick(hi - 1).asGroupPushTarget() != null);
    }

    private boolean hasDeferredOpen(int lo, int hi) {
        for (int i = lo; i < hi; i++) {
            if (operators.getQuick(i).isDeferredOpen()) {
                return true;
            }
        }
        return false;
    }

    private boolean isAnyApart(int lo, int hi) {
        for (int i = lo; i < hi; i++) {
            if (operators.getQuick(i).isApart()) {
                return true;
            }
        }
        return false;
    }

    /**
     * The most rows that the stages before {@code next} read at once from {@code slicedInput}: those that the consumer needs
     * where a later stage puts out any number of rows for each, so that they compute no values for rows that it does not
     * reach, and else a batch, or all of a long one for {@code run}, which takes it apart itself.
     */
    private int rowLimit(SlicedInput slicedInput, int next, int stageCount, @Nullable NativeRun run) {
        if (next <= multiplyingStage && enoughRows != Long.MAX_VALUE && stageCount == operators.size()) {
            return slicedInput.getNeededRows(enoughRows, rowsOut);
        }
        return run != null ? Integer.MAX_VALUE : BatchRuntime.BATCH_ROW_COUNT;
    }

    /**
     * What gives the stages from {@code stage} to {@code next} their input {@code input} part by part, or null where they read
     * all of it at once: a stage that writes no values, such as a filter that collects the rows of a window for its source,
     * reads the batches of the source as they are. {@code run}: the run of the stages, which takes a long batch, or null.
     * {@code byteLimit}: the bytes that they may write at once, 0 for any number. {@code slicedInput()} slices long
     * batches (> {@link BatchRuntime#BATCH_ROW_COUNT}) for any stage whose operator does not accept long batches.
     */
    private @Nullable SlicedInput slicedInput(int stage, int next, BatchView input, @Nullable NativeRun run, long byteLimit) {
        final SlicedInput slicedInput = run != null ? run.getSlicedInput() : slicedInputs.getQuick(stage);
        if (slicedInput != null && (byteLimit > 0 || next <= multiplyingStage)) {
            return slicedInput;
        }
        if (run != null || input.getRowCount() <= BatchRuntime.BATCH_ROW_COUNT || operators.getQuick(stage).readsLongBatches()) {
            return null;
        }
        if (longInputs == null) {
            longInputs = new ObjList<>(operators.size());
            longInputs.setPos(operators.size());
        }
        SlicedInput longInput = longInputs.getQuick(stage);
        if (longInput == null) {
            longInput = new SlicedInput();
            longInput.open(PlanAnalysis.metricsOf(executionContext));
            longInputs.setQuick(stage, longInput);
        }
        return longInput;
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
