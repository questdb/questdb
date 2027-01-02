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

package io.questdb.griffin.batch.expr;

import io.questdb.griffin.batch.BatchDriver;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.SlicedInput;
import io.questdb.griffin.batch.join.JoinSpec;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativePipelines;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.function.BooleanSupplier;

/**
 * Neighbouring stages of a chain that the Rust engine takes a batch through in one call, see
 * {@code kernel/pipeline.rs}: filters, projections and the probes of joins. The batches between the stages stay in Rust,
 * and the view of the last stage gets its output. Each stage adds what it does as the execution starts, see
 * {@link BatchOperator#addTo}, and keeps what it lends the run until the run is released.
 * <p>
 * {@code SELECT a.x + b.y FROM a JOIN b ON a.k = b.k WHERE a.z > 5} has such a run in the drivers that scan {@code a}: the
 * filter, the probe and the projection.
 */
public final class NativeRun implements ExecutionMemory.Kept, QuietCloseable {
    // in origins: a column that a program of the run computes, or that comes from the build of a join
    private static final int BUILT = -2;
    private static final int COMPUTED = -1;
    // the values of a step in steps, those of its description from the state on
    private static final int STEP_BUILD_OFFSET = 48;
    private static final int STEP_COLUMN_COUNT_OFFSET = 32;
    private static final int STEP_COLUMN_LO = 3;
    private static final int STEP_COLUMNS_OFFSET = 24;
    private static final int STEP_LONGS = NativePipelines.STEP_SIZE / Long.BYTES;
    private static final int STEP_PROBE_OFFSET = 40;
    private static final int STEP_SHARE_OFFSET = 16;
    private static final int STEP_STATE_OFFSET = 8;
    // the columns that the steps return, step after step
    private final IntList columns = new IntList();
    // of the steps, then those of the input columns, then the columns of the steps
    private final KeptBlock descriptions;
    // by input column: the dictionary of a SYMBOL whose texts a step reads, or null; those of the executions before stay
    private final ObjList<NativeDictionary> dictionaries = new ObjList<>();
    // input column indices whose SYMBOL dictionary a step of this execution reads
    private final IntList dictionaryColumns = new IntList();
    private final IntList nextOrigins = new IntList();
    // by column of the last step: the input column it passes on, COMPUTED or BUILT
    private final IntList origins = new IntList();
    // that of the pipeline and the descriptions, or null where the tracker of the query pays for what the run takes
    private final @Nullable ExecutionMemory memory;
    private final LongList steps = new LongList();
    // by column of the last step: the symbol table of one that does not come from the input
    private final ObjList<SymbolTable> symbols = new ObjList<>();
    // by input column: the type that the steps read it as, or 0 for one that they only pass on
    private final IntList types = new IntList();
    // the address of the descriptions in the open execution
    private long address;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // whether the active input batch or a prior probe step can supply external or text-backed slices to computed outputs
    private boolean hasExternalOrTextInput;
    // whether any step in this run is a join probe whose build arena holds variable-length payload bytes
    private boolean hasProbeStep;
    // whether Rust has rows of the batch that it did not finish
    private boolean isBegun;
    private boolean isFirstBatch;
    // whether a step writes values
    private boolean isWriting;
    private @Nullable PlanAnalysis metrics;
    private long pipeline;
    // trailing fused GroupDriver::push sink, or null
    private @Nullable GroupPushTarget groupTarget;
    private int groupDriver;
    private int groupInputColumns;
    private long groupLastingOffset;
    private int groupMorsel;
    private int groupStepIndex = -1;
    private @Nullable Runnable nativeStepObserver;
    // the parts in which the run reads a batch under a memory limit, made as a step first writes values, or null
    private @Nullable SlicedInput slicedInput;
    private int stageCount;
    private int stepCount;
    private @Nullable MemoryTracker tracker;

    /**
     * {@code memory}: that of the run, which stays for the next execution then, or null.
     */
    public NativeRun(@Nullable ExecutionMemory memory) {
        this.memory = memory;
        this.descriptions = new KeptBlock(memory);
    }

    /**
     * Whether any column exposed by {@code operator} carries a non-shared {@link NativeSymbolTable} whose descriptor
     * must be refreshed on {@link #publish} rather than bypassed by a trailing {@code GroupPush} step.
     */
    public static boolean hasNonSharedSymbolTable(BatchOperator operator) {
        return operator instanceof NativeProjection projection && projection.hasNonSharedSymbolTable();
    }

    /**
     * Whether the run can read {@code input}, which the operators read stage by stage otherwise.
     */
    public static boolean supports(BatchView input) {
        return !input.hasRowIds() && input.deferredProjection == null;
    }

    /**
     * Adds a dynamic runtime filter over rows of {@code columnCount} columns, probing {@code rfPtr} on {@code keyColumns}.
     */
    void addDynamicFilter(int columnCount, IntList keyColumns, IntList keyTypes, long rfPtr) {
        final int columnLo = columns.size();
        for (int i = 0, n = keyColumns.size(); i < n; i++) {
            final int col = keyColumns.getQuick(i);
            read(col, keyTypes.getQuick(i));
            columns.add(col);
        }
        for (int i = 0; stepCount == 0 && i < columnCount; i++) {
            origins.add(input(i));
        }
        addStep(NativePipelines.KIND_DYNAMIC_FILTER, 0, 0, columnLo, 0, rfPtr);
    }

    /**
     * Adds a filter of rows of {@code columnCount} columns, by the BOOLEAN that {@code state} computes.
     */
    void addFilter(int columnCount, NativeExpressionState state) {
        read(state);
        for (int i = 0; stepCount == 0 && i < columnCount; i++) {
            origins.add(input(i));
        }
        addStep(NativePipelines.KIND_FILTER, state.getKernelState(), state.getScratchShare(), columns.size(), 0, 0);
    }

    /**
     * Adds the probe {@code probe} of {@code build}, whose pairs {@code residual} decides, or 0 for none.
     */
    public void addProbe(JoinSpec spec, long probe, long build, long residual) {
        final int columnLo = columns.size();
        spec.readProbe(this);
        nextOrigins.clear();
        for (int i = 0, n = spec.getColumnCount(); i < n; i++) {
            final int column = spec.getProbeColumn(i);
            columns.add(spec.getPlace(i));
            nextOrigins.add(column >= 0 ? origin(column) : BUILT);
        }
        // the kernel counts the columns of a probing row
        for (int i = 0, n = spec.getProbe().getColumnCount(); stepCount == 0 && i < n; i++) {
            input(i);
        }
        passOrigins();
        hasProbeStep = true;
        addStep(NativePipelines.KIND_PROBE, residual, 0, columnLo, probe, build);
    }

    /**
     * Adds a projection that passes on the column at each of {@code inputIndexes}, and for -1 computes the next value of
     * {@code state}, which is null when it computes none.
     */
    void addProjection(IntList inputIndexes, @Nullable NativeExpressionState state) {
        final int columnLo = columns.size();
        if (state != null) {
            read(state);
        }
        nextOrigins.clear();
        int computed = 0;
        for (int i = 0, n = inputIndexes.size(); i < n; i++) {
            final int column = inputIndexes.getQuick(i);
            columns.add(column >= 0 ? column : ~computed++);
            nextOrigins.add(column >= 0 ? origin(column) : COMPUTED);
        }
        passOrigins();
        addStep(NativePipelines.KIND_PROJECT, state != null ? state.getKernelState() : 0, state != null ? state.getScratchShare() : 0, columnLo, 0, 0);
    }

    /**
     * Adds a trailing {@link NativePipelines#KIND_GROUP_PUSH} sink step that pushes each intermediate batch directly
     * into {@code target}'s native {@code GroupDriver} for {@code driver} inside the same pipeline call.
     */
    public void addGroupPush(GroupPushTarget target, int driver) {
        assert stepCount > 0 : "group push must follow at least one native step";
        target.describeGroupInputs(this);
        groupTarget = target;
        groupDriver = driver;
        groupInputColumns = origins.size();
        groupStepIndex = stepCount;
        addStep(NativePipelines.KIND_GROUP_PUSH, target.isGroupBackward() ? 1L : 0L, 0L, columns.size(), 0L, 0L);
    }

    /**
     * Whether this run ends in a fused {@link NativePipelines#KIND_GROUP_PUSH} step.
     */
    public boolean hasGroupPush() {
        return groupTarget != null;
    }

    /**
     * Sets the active morsel ordinal for the trailing {@link NativePipelines#KIND_GROUP_PUSH} step.
     */
    public void setGroupMorsel(int morsel) {
        groupMorsel = morsel;
    }

    /**
     * Does what {@link BatchOperator#execute} of its stages does one after another, for a long batch too. The values that a
     * stage computes for a batch are to take {@code batchByteLimit} bytes at most, or as many as they need for 0. The
     * consumer of the last stage has enough with {@code enoughRows} rows, see {@link BatchOperator#enoughRows}. Exits
     * cleanly with zero output rows if {@code isStopped} reports that the owning segment has stopped.
     */
    public BatchOperator.Progress execute(
            BatchView input,
            BatchView output,
            long batchByteLimit,
            long enoughRows,
            @Nullable BooleanSupplier isStopped
    ) {
        if (isStopped != null && isStopped.getAsBoolean()) {
            isBegun = false;
            output.setRowCount(0);
            output.clearRowIds();
            return BatchOperator.Progress.NEED_INPUT;
        }
        final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        if (!isBegun) {
            begin(input, batchByteLimit);
        }
        while (true) {
            if (isStopped != null && isStopped.getAsBoolean()) {
                isBegun = false;
                output.setRowCount(0);
                output.clearRowIds();
                return BatchOperator.Progress.NEED_INPUT;
            }
            BatchDriver.throwIfCancelled(circuitBreaker);
            final Runnable observer = nativeStepObserver;
            if (observer != null) {
                observer.run();
                if (isStopped != null && isStopped.getAsBoolean()) {
                    isBegun = false;
                    output.setRowCount(0);
                    output.clearRowIds();
                    return BatchOperator.Progress.NEED_INPUT;
                }
            }
            switch (NativePipelines.next(pipeline, address, stepCount, rows.allocation != null, enoughRows, rows.getAddress())) {
                case NativeRowBatch.PROGRESS_NOT_DONE -> {
                }
                case NativeRowBatch.PROGRESS_FAILED ->
                        throw NativeExpressions.cellError(NativeRowBatch.failure(rows.getAddress()));
                case NativeRowBatch.PROGRESS_NEEDS_INPUT -> {
                    isBegun = false;
                    if (groupTarget != null) {
                        if (groupTarget.hasGroupTokenReads()) {
                            groupTarget.advanceGroupMorselRows(groupDriver, NativePipelines.groupPushedRows(pipeline));
                        }
                        output.setRowCount(0);
                        output.clearRowIds();
                    } else {
                        publish(input, rows, output);
                    }
                    return BatchOperator.Progress.NEED_INPUT;
                }
                default -> {
                    publish(input, rows, output);
                    return BatchOperator.Progress.HAVE_MORE_OUTPUT;
                }
            }
        }
    }

    /**
     * What gives the run its input part by part, as it does to a stage that writes values, or null when no step does.
     */
    public @Nullable SlicedInput getSlicedInput() {
        return isWriting ? slicedInput : null;
    }

    /**
     * Leaves the batch that it failed in.
     */
    public void leaveBatch() {
        isBegun = false;
        if (slicedInput != null) {
            slicedInput.clear();
        }
    }

    /**
     * Leaves the current morsel, dropping any unfinished slice while keeping completed read sizing for the next morsel.
     */
    public void leaveMorsel() {
        isBegun = false;
        if (slicedInput != null) {
            slicedInput.leaveBatch();
        }
    }

    public int getStageCount() {
        return stageCount;
    }

    public int getStepCount() {
        return stepCount;
    }

    /**
     * Turns a trailing {@link NativePipelines#KIND_FILTER} step into {@link NativePipelines#KIND_FILTER_COUNT}
     * when the consumer reads only the row count and no column values.
     */
    public void markCountOnly() {
        if (stepCount > 0) {
            final int lastStepKindIdx = (stepCount - 1) * STEP_LONGS;
            if (steps.getQuick(lastStepKindIdx) == NativePipelines.KIND_FILTER) {
                steps.setQuick(lastStepKindIdx, NativePipelines.KIND_FILTER_COUNT);
                origins.clear();
            }
        }
    }

    /**
     * Prepares the calls for the steps added, of which {@code last} has the symbol tables of the output. With
     * {@code isWriting}, a step writes values.
     */
    public void open(SymbolTableSource last, SqlExecutionContext context, boolean isWriting, int stageCount) {
        this.stageCount = stageCount;
        this.isWriting = isWriting;
        isFirstBatch = true;
        metrics = PlanAnalysis.metricsOf(context);
        if (isWriting) {
            if (slicedInput == null) {
                slicedInput = new SlicedInput();
            }
            slicedInput.open(metrics);
        }
        circuitBreaker = context.getCircuitBreaker();
        nativeStepObserver = context.getCairoEngine().getBatchTestHooks().getNativeStepObserver();
        if (groupTarget == null) {
            for (int i = 0, n = origins.size(); i < n; i++) {
                symbols.add(origins.getQuick(i) < 0 ? last.getSymbolTable(i) : null);
            }
        }
        final MemoryTracker nextTracker = context.getMemoryTracker();
        if (memory == null && tracker != nextTracker) {
            destroy();
            descriptions.destroy();
        }
        tracker = nextTracker;
        final long size = size();
        address = descriptions.get(size, tracker);
        Vect.memset(address, size, 0);
        final long columnsAddress = inputAddress(types.size());
        for (int i = 0, n = columns.size(); i < n; i++) {
            Unsafe.putInt(columnsAddress + (long) i * Integer.BYTES, columns.getQuick(i));
        }
        for (int i = 0, n = steps.size(); i < n; i++) {
            final boolean isColumnLo = i % STEP_LONGS == STEP_COLUMN_LO;
            final long value = steps.getQuick(i);
            Unsafe.putLong(address + (long) i * Long.BYTES, isColumnLo ? columnsAddress + value * Integer.BYTES : value);
        }
        if (groupTarget != null) {
            groupLastingOffset = size - groupInputColumns;
            final long stepAddr = address + (long) groupStepIndex * NativePipelines.STEP_SIZE;
            Unsafe.putLong(stepAddr + STEP_COLUMNS_OFFSET, groupInputColumns > 0 ? address + groupLastingOffset : 0L);
            Unsafe.putLong(stepAddr + STEP_COLUMN_COUNT_OFFSET, groupInputColumns);
        }
        if (pipeline == 0) {
            pipeline = NativePipelines.create(ExecutionMemory.allocator(memory, MemoryTag.NATIVE_DEFAULT, tracker));
            if (memory != null) {
                memory.add(this);
            }
        }
    }

    /**
     * A step to be added reads the values of its input column {@code column}, of type {@code type}.
     */
    public void read(int column, int type) {
        read(column, type, true);
    }

    /**
     * A step to be added reads the values of its input column {@code column}, of type {@code type}, optionally
     * needing a native symbol dictionary when {@code isDictionaryNeeded} is true.
     */
    public void read(int column, int type, boolean isDictionaryNeeded) {
        final int origin = origin(column);
        if (origin >= 0) {
            assert types.getQuick(origin) == 0 || types.getQuick(origin) == type;
            types.setQuick(origin, type);
            if (isDictionaryNeeded && ColumnType.isSymbol(type)) {
                if (dictionaries.getQuiet(origin) == null) {
                    dictionaries.extendAndSet(origin, new NativeDictionary(memory));
                }
                if (!dictionaryColumns.contains(origin)) {
                    dictionaryColumns.add(origin);
                }
            }
        }
    }

    /**
     * Forgets the steps and frees what the run holds, unless the {@link ExecutionMemory} has it or {@code retainScratch}
     * tells to keep it for the next execution.
     */
    public @Nullable Throwable release(@Nullable Throwable failure, boolean retainScratch) {
        metrics = null;
        failure = NativeDictionary.releaseAll(dictionaries, failure);
        if (memory == null && !retainScratch) {
            destroy();
            descriptions.destroy();
        }
        columns.clear();
        dictionaryColumns.clear();
        origins.clear();
        steps.clear();
        symbols.clear();
        types.clear();
        hasExternalOrTextInput = false;
        hasProbeStep = false;
        isBegun = false;
        groupTarget = null;
        groupDriver = 0;
        groupInputColumns = 0;
        groupLastingOffset = 0;
        groupMorsel = 0;
        groupStepIndex = -1;
        nativeStepObserver = null;
        stageCount = 0;
        stepCount = 0;
        return failure;
    }

    @Override
    public void close() {
        final Throwable failure = release(null, false);
        destroy();
        descriptions.destroy();
        Misc.freeObjListAndKeepObjects(dictionaries);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void destroy() {
        if (pipeline != 0) {
            NativePipelines.destroy(pipeline);
            pipeline = 0;
            if (memory != null) {
                memory.remove(this);
            }
        }
    }

    @Override
    public void renew() {
        NativePipelines.renew(pipeline, memory.getExcessBytes());
    }

    private void addStep(int kind, long state, long share, int columnLo, long probe, long build) {
        steps.add(kind, state, share, columnLo);
        steps.add(columns.size() - columnLo);
        steps.add(probe, build);
        stepCount++;
    }

    private void begin(BatchView input, long batchByteLimit) {
        final int rowCount = input.getRowCount();
        boolean hasExternalOrText = hasProbeStep;
        for (int i = 0, n = types.size(); i < n; i++) {
            final ColumnView column = input.getColumn(i);
            final int type = types.getQuick(i);
            column.describe(inputAddress(i), type);
            if (column.hasExternalPayload()
                    || type != 0 && (ColumnType.isVarchar(type) || ColumnType.isString(type) || ColumnType.isSymbol(type))) {
                hasExternalOrText = true;
            }
        }
        hasExternalOrTextInput = hasExternalOrText;
        for (int i = 0, n = dictionaryColumns.size(); i < n; i++) {
            final int colIdx = dictionaryColumns.getQuick(i);
            final ColumnView column = input.getColumn(colIdx);
            if (column.getSymbolTable() != null) {
                Unsafe.putLong(
                        inputAddress(colIdx) + NativeExpressions.COLUMN_DESC_SYMBOLS_OFFSET,
                        dictionaries.getQuick(colIdx).describe(column, rowCount, tracker)
                );
            }
        }
        if (groupTarget != null) {
            groupTarget.beginGroupPush(groupDriver, groupMorsel);
            final long stepAddr = address + (long) groupStepIndex * NativePipelines.STEP_SIZE;
            Unsafe.putLong(stepAddr + STEP_STATE_OFFSET, groupTarget.isGroupBackward() ? 1L : 0L);
            Unsafe.putLong(stepAddr + STEP_SHARE_OFFSET, groupTarget.getGroupFirstToken(groupDriver));
            Unsafe.putLong(stepAddr + STEP_PROBE_OFFSET, groupTarget.getGroupDriverHandle(groupDriver));
            Unsafe.putLong(stepAddr + STEP_BUILD_OFFSET, groupTarget.getGroupingHandle());
            final boolean isRetaining = groupTarget.isGroupRetainingPages();
            for (int i = 0; i < groupInputColumns; i++) {
                final int origin = origins.getQuick(i);
                final ColumnView originCol = origin >= 0 ? input.getColumn(origin) : null;
                final byte lasts = isRetaining && originCol != null && originCol.isNativePage() && originCol.getDataOwner() != null
                        ? (byte) 1
                        : (byte) 0;
                Unsafe.putByte(address + groupLastingOffset + i, lasts);
            }
        }
        NativePipelines.begin(pipeline, inputAddress(0), types.size(), rowCount, stepCount, batchByteLimit, isFirstBatch);
        isBegun = true;
        isFirstBatch = false;
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.NATIVE_RUN_BATCHES, 1);
        }
    }

    /**
     * Input column {@code column} of the run, which has a place for each column up to it.
     */
    private int input(int column) {
        while (types.size() <= column) {
            types.add(0);
        }
        return column;
    }

    private long inputAddress(int column) {
        return address + (long) stepCount * NativePipelines.STEP_SIZE + (long) column * NativeExpressions.COLUMN_DESC_SIZE;
    }

    /**
     * Where the column that the next step reads as {@code column} comes from.
     */
    private int origin(int column) {
        return stepCount == 0 ? input(column) : origins.getQuick(column);
    }

    private void passOrigins() {
        origins.clear();
        origins.addAll(nextOrigins);
    }

    private void publish(BatchView input, NativeOutputs rows, BatchView output) {
        final long batch = rows.getAddress();
        final int rowCount = NativeRowBatch.rowCount(batch);
        output.setRowCount(rowCount);
        output.clearRowIds();
        if (rowCount > 0 && metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.NATIVE_RUN_OUTPUTS, 1);
        }
        // Rust describes the columns of a batch with rows alone
        for (int i = 0, n = rowCount > 0 ? origins.size() : 0; i < n; i++) {
            final long descriptor = NativeRowBatch.column(batch, i);
            final int origin = origins.getQuick(i);
            if (origin >= 0) {
                output.getColumn(i).ofPicked(input.getColumn(origin), input.getRowCount(), descriptor, rows.allocation);
                continue;
            }
            final SymbolTable table = symbols.getQuick(i);
            if (origin == COMPUTED && table instanceof NativeSymbolTable dictionary && !dictionary.isShared()) {
                // the texts of a column that passes through may have moved as its dictionary grew
                dictionary.of(Unsafe.getLong(descriptor + NativeExpressions.COLUMN_DESC_SYMBOLS_OFFSET));
            }
            final ColumnView target = output.getColumn(i);
            target.ofDescriptor(descriptor, rows.allocation, table);
            if (origin == COMPUTED && !hasExternalOrTextInput && rows.allocation != null) {
                target.clearExternalPayload();
            }
        }
    }

    private void read(NativeExpressionState state) {
        final IntList columns = state.getColumns();
        final IntList types = state.getColumnTypes();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final int column = columns.getQuick(i);
            read(column, types.getQuick(i));
            if (origin(column) >= 0 && ColumnType.isSymbol(types.getQuick(i))) {
                state.addLookups(column, dictionaries.getQuick(origin(column)));
            }
        }
    }

    private long size() {
        return (long) stepCount * NativePipelines.STEP_SIZE + (long) types.size() * NativeExpressions.COLUMN_DESC_SIZE
                + (long) columns.size() * Integer.BYTES + (groupTarget != null ? groupInputColumns : 0L);
    }

    /**
     * Native hash GROUP BY target that accepts batches directly from a trailing {@link NativePipelines#KIND_GROUP_PUSH}
     * step inside {@link NativeRun}.
     */
    public interface GroupPushTarget {
        void advanceGroupMorselRows(int driver, long pushedRows);

        void beginGroupPush(int driver, int morsel);

        void describeGroupInputs(NativeRun run);

        long getGroupDriverHandle(int driver);

        long getGroupFirstToken(int driver);

        long getGroupingHandle();

        boolean hasGroupTokenReads();

        boolean isGroupBackward();

        boolean isGroupRetainingPages();
    }
}
