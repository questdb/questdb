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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultInput;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.agg.AggregateCall;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.agg.GroupSpec;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeGroups;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PhysicalSegment;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.BitSet;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Shared native state and {@link PipelineSink} for a fused HORIZON JOIN + GROUP BY execution.
 * Drivers of the master segment accumulate directly into the Rust {@code HorizonGrouping} inside
 * {@link BatchFusedHorizonAggregate#execute}, then finish and merge through this sink before a
 * downstream {@link Operator} (1T / single-group) or {@link Input} (parallel NT) emits groups via
 * {@code GroupReader}.
 */
public final class FusedHorizonGroups implements ExecutionMemory.Kept, PipelineSink, QuietCloseable {
    public static final int SYMBOL_ORIGIN_NONE = -1;
    public static final int SYMBOL_ORIGIN_MASTER = 0;
    public static final int SYMBOL_ORIGIN_SLAVE = 1;
    public static final int SYMBOL_ORIGIN_COMPUTED = 2;

    private final ObjList<AggregateCall> calls;
    private final LongList driverHandles = new LongList();
    private final BatchHorizonJoin.SharedSpec horizonSpec;
    private final boolean isSpecFixed;
    private final @Nullable ExecutionMemory memory;
    private final ObjList<GroupOutputReader> readers = new ObjList<>();
    private final AtomicInteger refs = new AtomicInteger();
    private final FusedHorizonSpec spec;
    private @Nullable PlanAnalysis analysis;
    private @Nullable BatchFusedHorizonAggregate analysisOperator;
    private int driverCount;
    private long groupSpec;
    private long grouping;
    private boolean isComplete;
    private boolean isDirty;
    private boolean isKept;
    private boolean isMetricsReported;
    private int partCount;
    private @Nullable MemoryTracker tracker;

    FusedHorizonGroups(FusedHorizonSpec spec, ObjList<AggregateCall> calls, BatchHorizonJoin.SharedSpec horizonSpec,
                       @Nullable ExecutionMemory memory) {
        this.spec = spec;
        this.calls = calls;
        this.horizonSpec = horizonSpec;
        this.horizonSpec.retain();
        this.isSpecFixed = GroupSpec.hasFixedParams(calls);
        this.memory = memory;
    }

    @Override
    public void close() {
        final int remaining = refs.decrementAndGet();
        assert remaining >= 0 : "FusedHorizonGroups closed more times than retained";
        if (remaining == 0) {
            destroy();
            destroySpec();
            Misc.free(horizonSpec);
            Misc.freeObjList(calls);
        }
    }

    @Override
    public int combine() {
        reportMetricsOnce();
        final int taskCount = NativeTimeJoins.nextHorizonAggRound(grouping);
        if (taskCount == 0) {
            partCount = NativeTimeJoins.horizonAggParts(grouping);
            isComplete = true;
        }
        return taskCount;
    }

    @Override
    public void destroy() {
        for (int i = 0, n = readers.size(); i < n; i++) {
            readers.getQuick(i).destroy();
        }
        for (int i = 0, n = driverHandles.size(); i < n; i++) {
            final long handle = driverHandles.getQuick(i);
            if (handle != 0) {
                NativeTimeJoins.destroyHorizonAggDriver(handle);
                driverHandles.setQuick(i, 0);
            }
        }
        if (grouping != 0) {
            NativeTimeJoins.destroyHorizonAggGrouping(grouping);
            grouping = 0;
        }
        isComplete = false;
        isDirty = false;
        isMetricsReported = false;
        analysisOperator = null;
        partCount = 0;
        if (isKept && memory != null) {
            memory.remove(this);
            isKept = false;
        }
    }

    @Override
    public boolean finish(int driver) {
        final long handle = driver < driverHandles.size() ? driverHandles.getQuick(driver) : 0;
        if (handle != 0) {
            NativeTimeJoins.finishHorizonAgg(grouping, handle);
        }
        return true;
    }

    @Override
    public int getMemoryTag() {
        return MemoryTag.NATIVE_GROUP_BY_FUNCTION;
    }

    @Override
    public boolean merge(int part, int driver) {
        final long handle = driverHandles.getQuick(driver);
        assert handle != 0 : "merge called on unopened driver " + driver;
        NativeTimeJoins.mergeHorizonAgg(grouping, handle, part);
        return true;
    }

    @Override
    public void push(int driver, int ordinal, BatchView batch) {
        assert batch.getRowCount() == 0 : "fused horizon aggregate must not emit intermediate rows";
    }

    @Override
    public void renew() {
        if (grouping != 0) {
            NativeTimeJoins.renewHorizonAggGrouping(grouping, driverCount, excessBytes());
        }
        for (int i = driverHandles.size() - 1; i >= 0; i--) {
            final long handle = driverHandles.getQuick(i);
            if (handle != 0 && grouping != 0) {
                NativeTimeJoins.renewHorizonAggDriver(handle, grouping, excessBytes());
            }
        }
        for (int i = readers.size() - 1; i >= 0; i--) {
            readers.getQuick(i).renew();
        }
        isComplete = false;
        isDirty = false;
        isMetricsReported = false;
        partCount = 0;
    }

    void addReader(GroupOutputReader reader) {
        readers.add(reader);
    }

    long createReader() {
        return NativeGroups.createReader(groupSpec, null, allocator());
    }

    long excessBytes() {
        return memory != null ? memory.getExcessBytes() : 0;
    }

    int getDriverCount() {
        return driverCount;
    }

    long getGroupingAddress() {
        return grouping;
    }

    int getPartCount() {
        return partCount;
    }

    FusedHorizonSpec getSpec() {
        return spec;
    }

    /**
     * Ensures the native {@code GroupSpec} is open for the execution and returns the native
     * {@code HorizonAggHandle} for {@code driverIndex}. Called sequentially on the opening thread
     * during {@link DriverSegment#beginOpen}.
     */
    long openDriver(int driverIndex, SqlExecutionContext context, BatchFusedHorizonAggregate operator) throws SqlException {
        ensureSpecOpen(context);
        if (analysisOperator == null) {
            analysisOperator = operator;
        }
        while (driverHandles.size() <= driverIndex) {
            driverHandles.add(0);
        }
        long handle = driverHandles.getQuick(driverIndex);
        if (handle == 0) {
            // the kept groups take over the tables of every driver, so all of them come from the memory that counts the groups
            handle = spec.createNativeDriver(horizonSpec.get(), groupSpec, allocator());
            driverHandles.setQuick(driverIndex, handle);
        }
        return handle;
    }

    /**
     * Opens or renews the native {@code HorizonGrouping} for {@code activeDrivers} drivers.
     */
    void openGrouping(BatchOpen open, int activeDrivers) throws SqlException {
        final SqlExecutionContext context = open.getExecutionContext();
        ensureSpecOpen(context);
        if (memory != null && !isKept) {
            memory.add(this);
            isKept = true;
        }
        if (grouping == 0) {
            grouping = NativeTimeJoins.createHorizonAggGrouping(
                    groupSpec,
                    horizonSpec.get(),
                    spec.sinkMode,
                    activeDrivers,
                    spec.expectedGroups,
                    allocator()
            );
            this.driverCount = activeDrivers;
        } else if (isDirty || activeDrivers != this.driverCount) {
            this.driverCount = activeDrivers;
            NativeTimeJoins.renewHorizonAggGrouping(grouping, activeDrivers, 0);
            for (int i = driverHandles.size() - 1; i >= 0; i--) {
                final long handle = driverHandles.getQuick(i);
                if (handle != 0) {
                    NativeTimeJoins.renewHorizonAggDriver(handle, grouping, 0);
                }
            }
            for (int i = readers.size() - 1; i >= 0; i--) {
                readers.getQuick(i).renew();
            }
        }
        isComplete = false;
        isDirty = true;
        isMetricsReported = false;
        partCount = 0;
    }

    private void reportMetricsOnce() {
        if (isMetricsReported || analysis == null || analysisOperator == null) {
            return;
        }
        long expanded = 0;
        long filtered = 0;
        for (int i = 0, n = driverHandles.size(); i < n; i++) {
            final long handle = driverHandles.getQuick(i);
            if (handle != 0) {
                expanded += NativeTimeJoins.horizonAggExpandedRows(handle);
                filtered += NativeTimeJoins.horizonAggFilteredRows(handle);
            }
        }
        analysis.addRows(analysisOperator, filtered);
        analysis.addFact(analysisOperator, "expanded rows", Long.toString(expanded));
        if (filtered != expanded) {
            analysis.addFact(analysisOperator, "filtered rows", Long.toString(filtered));
        }
        isMetricsReported = true;
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        if (memory != null && isComplete && isSpecFixed && failure == null) {
            for (int i = driverHandles.size() - 1; i > 0; i--) {
                final long handle = driverHandles.getQuick(i);
                if (handle != 0) {
                    NativeTimeJoins.destroyHorizonAggDriver(handle);
                    driverHandles.setQuick(i, 0);
                }
            }
            for (int i = readers.size() - 1; i >= 0; i--) {
                final GroupOutputReader reader = readers.getQuick(i);
                if (!reader.isKept()) {
                    reader.destroy();
                }
            }
        } else {
            destroy();
        }
        if (!isSpecFixed) {
            destroySpec();
        }
        return failure;
    }

    void retain() {
        refs.incrementAndGet();
    }

    private long allocator() {
        return ExecutionMemory.allocator(memory, getMemoryTag(), tracker);
    }

    private void destroySpec() {
        if (groupSpec != 0) {
            NativeGroups.destroySpec(groupSpec);
            groupSpec = 0;
        }
        for (int i = 0, n = calls.size(); i < n; i++) {
            calls.getQuick(i).release();
        }
    }

    private void ensureSpecOpen(SqlExecutionContext context) throws SqlException {
        analysis = PlanAnalysis.of(context);
        final MemoryTracker nextTracker = context.getMemoryTracker();
        if (memory == null && tracker != nextTracker) {
            destroy();
        }
        tracker = nextTracker;
        if (groupSpec == 0) {
            groupSpec = spec.createNativeGroupSpec(calls, context);
        }
    }

    /**
     * One post-horizon native expression stage executed inside Rust before sink accumulation.
     */
    public static final class StageSpec {
        public final @Nullable IntList columns;
        public final @Nullable BitSet compactRoots;
        public final @Nullable ObjList<BoundExpression> expressions;
        public final OutputSchema inputSchema;
        public final int kind;
        public final int stateSlot;
        public final @Nullable IntList types;

        private StageSpec(int kind, int stateSlot, OutputSchema inputSchema, @Nullable ObjList<BoundExpression> expressions,
                          @Nullable IntList types, @Nullable BitSet compactRoots, @Nullable IntList columns) {
            this.kind = kind;
            this.stateSlot = stateSlot;
            this.inputSchema = inputSchema;
            this.expressions = expressions;
            this.types = types;
            this.compactRoots = compactRoots;
            this.columns = columns;
        }

        public static StageSpec filter(int stateSlot, OutputSchema inputSchema, BoundExpression predicate) {
            final ObjList<BoundExpression> exprs = new ObjList<>(1);
            exprs.add(predicate);
            final IntList types = new IntList(1);
            types.add(ColumnType.BOOLEAN);
            return new StageSpec(NativeTimeJoins.HORIZON_AGG_STAGE_FILTER, stateSlot, inputSchema, exprs, types, null, null);
        }

        public static StageSpec project(int stateSlot, OutputSchema inputSchema, @Nullable ObjList<BoundExpression> expressions,
                                        @Nullable IntList types, @Nullable BitSet compactRoots, IntList columns) {
            return new StageSpec(NativeTimeJoins.HORIZON_AGG_STAGE_PROJECT, stateSlot, inputSchema, expressions, types, compactRoots, columns);
        }
    }

    /**
     * Immutable plan-time specification for a fused HORIZON JOIN + GROUP BY operator and its sink.
     */
    public static final class FusedHorizonSpec {
        public final LogicalPlan aggChildPlan;
        public final RecordMetadata aggInputMetadata;
        public final OutputSchema aggInputSchema;
        public final IntList argumentColumns;
        public final IntList argumentCounts;
        public final ObjList<FunctionExpression> calls;
        public final IntList conditionColumns;
        public final IntHashSet costlyColumns;
        public final long expectedGroups;
        public final ObjList<AggregateLowering.Family> families;
        public final boolean isMorselOrdered;
        public final IntList keyColumns;
        public final int masterOutputCols;
        public final IntList modeIsComputedSymbol;
        public final int offsetCount;
        public final RecordMetadata outputMetadata;
        public final IntList outputSymbolA;
        public final IntList outputSymbolB;
        public final IntList outputSymbolKind;
        public final boolean readsTokens;
        public final RecordMetadata rowsMetadata;
        public final int sinkMode;
        public final ObjList<StageSpec> stages;
        public final int stateCount;

        public FusedHorizonSpec(
                int sinkMode,
                int masterOutputCols,
                int offsetCount,
                RecordMetadata outputMetadata,
                RecordMetadata rowsMetadata,
                RecordMetadata aggInputMetadata,
                OutputSchema aggInputSchema,
                LogicalPlan aggChildPlan,
                ObjList<FunctionExpression> calls,
                ObjList<AggregateLowering.Family> families,
                IntList argumentCounts,
                IntList argumentColumns,
                IntList conditionColumns,
                IntList keyColumns,
                IntList modeIsComputedSymbol,
                IntList outputSymbolKind,
                IntList outputSymbolA,
                IntList outputSymbolB,
                ObjList<StageSpec> stages,
                int stateCount,
                boolean isMorselOrdered,
                boolean readsTokens,
                IntHashSet costlyColumns
        ) {
            this.sinkMode = sinkMode;
            this.masterOutputCols = masterOutputCols;
            this.offsetCount = offsetCount;
            this.expectedGroups = switch (sinkMode) {
                case NativeTimeJoins.HORIZON_AGG_MODE_DIRECT_SINGLE -> 1L;
                case NativeTimeJoins.HORIZON_AGG_MODE_DIRECT_OFFSET -> offsetCount;
                default -> 0L;
            };
            this.outputMetadata = outputMetadata;
            this.rowsMetadata = rowsMetadata;
            this.aggInputMetadata = aggInputMetadata;
            this.aggInputSchema = aggInputSchema;
            this.aggChildPlan = aggChildPlan;
            this.calls = calls;
            this.families = families;
            this.argumentCounts = argumentCounts;
            this.argumentColumns = argumentColumns;
            this.conditionColumns = conditionColumns;
            this.keyColumns = keyColumns;
            this.modeIsComputedSymbol = modeIsComputedSymbol;
            this.outputSymbolKind = outputSymbolKind;
            this.outputSymbolA = outputSymbolA;
            this.outputSymbolB = outputSymbolB;
            this.stages = stages;
            this.stateCount = stateCount;
            this.isMorselOrdered = isMorselOrdered;
            this.readsTokens = readsTokens;
            this.costlyColumns = costlyColumns;
        }

        public long getGroupBound(long masterRowBound) {
            return switch (sinkMode) {
                case NativeTimeJoins.HORIZON_AGG_MODE_DIRECT_SINGLE -> 1L;
                case NativeTimeJoins.HORIZON_AGG_MODE_DIRECT_OFFSET -> masterRowBound == 0 ? 0L : offsetCount;
                default -> masterRowBound < 0 ? -1L
                        : (offsetCount > 0 && masterRowBound <= Long.MAX_VALUE / offsetCount ? masterRowBound * offsetCount : -1L);
            };
        }

        public RecordMetadata getOutputMetadata() {
            return outputMetadata;
        }

        public boolean isCostly(int column) {
            return costlyColumns.contains(column);
        }

        public boolean isSingleGroup() {
            return sinkMode == NativeTimeJoins.HORIZON_AGG_MODE_DIRECT_SINGLE;
        }

        public String modeName() {
            return switch (sinkMode) {
                case NativeTimeJoins.HORIZON_AGG_MODE_DIRECT_SINGLE -> "direct-single";
                case NativeTimeJoins.HORIZON_AGG_MODE_DIRECT_OFFSET -> "direct-offset";
                default -> "hash";
            };
        }

        ObjList<AggregateCall> bindCalls(ExecutionScope scope) throws SqlException {
            return BatchAggregateCompiler.bind(calls, aggChildPlan, aggInputSchema, aggInputMetadata, scope);
        }

        long createNativeDriver(long horizonSpec, long groupSpec, long allocator) {
            final int stageCount = stages.size();
            int totalCols = 0;
            for (int i = 0; i < stageCount; i++) {
                final IntList cols = stages.getQuick(i).columns;
                if (cols != null) {
                    totalCols += cols.size();
                }
            }
            final long descsBytes = (long) stageCount * NativeTimeJoins.HORIZON_AGG_STAGE_SIZE;
            final long colsBytes = (long) totalCols * Integer.BYTES;
            final long totalBytes = descsBytes + colsBytes;
            final long mem = totalBytes > 0 ? Unsafe.malloc(totalBytes, MemoryTag.NATIVE_DEFAULT) : 0;
            try {
                long colPtr = mem + descsBytes;
                for (int i = 0; i < stageCount; i++) {
                    final StageSpec stage = stages.getQuick(i);
                    final long desc = mem + (long) i * NativeTimeJoins.HORIZON_AGG_STAGE_SIZE;
                    Unsafe.putInt(desc + NativeTimeJoins.HORIZON_AGG_STAGE_KIND_OFFSET, stage.kind);
                    Unsafe.putInt(desc + NativeTimeJoins.HORIZON_AGG_STAGE_STATE_SLOT_OFFSET, stage.stateSlot);
                    if (stage.columns != null) {
                        final int n = stage.columns.size();
                        Unsafe.putLong(desc + NativeTimeJoins.HORIZON_AGG_STAGE_COLUMNS_OFFSET, n > 0 ? colPtr : 0);
                        Unsafe.putLong(desc + NativeTimeJoins.HORIZON_AGG_STAGE_COLUMN_COUNT_OFFSET, n);
                        for (int c = 0; c < n; c++) {
                            Unsafe.putInt(colPtr, stage.columns.getQuick(c));
                            colPtr += Integer.BYTES;
                        }
                    } else {
                        Unsafe.putLong(desc + NativeTimeJoins.HORIZON_AGG_STAGE_COLUMNS_OFFSET, 0);
                        Unsafe.putLong(desc + NativeTimeJoins.HORIZON_AGG_STAGE_COLUMN_COUNT_OFFSET, 0);
                    }
                }
                return NativeTimeJoins.createHorizonAggDriver(
                        horizonSpec,
                        groupSpec,
                        sinkMode,
                        masterOutputCols,
                        mem,
                        stageCount,
                        allocator
                );
            } finally {
                if (mem != 0) {
                    Unsafe.free(mem, totalBytes, MemoryTag.NATIVE_DEFAULT);
                }
            }
        }

        long createNativeGroupSpec(ObjList<AggregateCall> bound, SqlExecutionContext context) throws SqlException {
            final int keyCount = keyColumns.size();
            final int callCount = bound.size();
            final ObjList<LongList> params = new ObjList<>(callCount);
            long paramCount = 0;
            for (int i = 0; i < callCount; i++) {
                final LongList constants = bound.getQuick(i).openParams(context);
                params.add(constants);
                paramCount += constants != null ? constants.size() : 0;
            }
            final long keysOffset = NativeGroups.SPEC_SIZE;
            final long callsOffset = keysOffset + NativeColumns.columnsSize(keyCount);
            final long argumentsOffset = callsOffset + (long) callCount * NativeGroups.CALL_SIZE;
            final long paramsOffset = argumentsOffset + NativeColumns.columnsSize(argumentColumns.size());
            final long size = paramsOffset + paramCount * Long.BYTES;
            final long address = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i < keyCount; i++) {
                    putRowColumn(address + keysOffset + (long) i * NativeColumns.COLUMN_SIZE, keyColumns.getQuick(i));
                }
                long argument = address + argumentsOffset;
                long param = address + paramsOffset;
                int argIdx = 0;
                for (int i = 0; i < callCount; i++) {
                    final AggregateCall call = bound.getQuick(i);
                    final int argCount = argumentCounts.getQuick(i);
                    final LongList constants = params.getQuick(i);
                    final int constantCount = constants != null ? constants.size() : 0;
                    final long desc = address + callsOffset + (long) i * NativeGroups.CALL_SIZE;
                    Unsafe.putInt(desc + NativeGroups.CALL_FUNCTION_OFFSET, call.getFunction());
                    Unsafe.putInt(desc + NativeGroups.CALL_RESULT_OFFSET, call.getResultType());
                    Unsafe.putLong(desc + NativeGroups.CALL_ARGS_OFFSET, argument);
                    Unsafe.putLong(desc + NativeGroups.CALL_ARG_COUNT_OFFSET, argCount);
                    Unsafe.putLong(desc + NativeGroups.CALL_PARAMS_OFFSET, param);
                    Unsafe.putLong(desc + NativeGroups.CALL_PARAM_COUNT_OFFSET, constantCount);
                    Unsafe.putInt(desc + NativeGroups.CALL_CONDITION_OFFSET, conditionColumns.getQuick(i));
                    Unsafe.putInt(desc + NativeGroups.CALL_POSITION_OFFSET, call.getPosition());
                    final int firstArgCol = argCount > 0 ? argumentColumns.getQuick(argIdx) : -1;
                    for (int j = 0; j < argCount; j++) {
                        putRowColumn(argument, argumentColumns.getQuick(argIdx++));
                        argument += NativeColumns.COLUMN_SIZE;
                    }
                    final boolean isSymbolMode = families.getQuick(i) == AggregateLowering.Family.MODE
                            && argCount == 1
                            && ColumnType.isSymbol(rowsMetadata.getColumnType(firstArgCol));
                    final long modeComputed = isSymbolMode ? modeIsComputedSymbol.getQuick(i) : 0L;
                    for (int j = 0; j < constantCount; j++) {
                        Unsafe.putLong(param, isSymbolMode && j == 1 ? modeComputed : constants.getQuick(j));
                        param += Long.BYTES;
                    }
                }
                Unsafe.putLong(address + NativeGroups.SPEC_KEYS_OFFSET, address + keysOffset);
                Unsafe.putLong(address + NativeGroups.SPEC_KEY_COUNT_OFFSET, keyCount);
                Unsafe.putLong(address + NativeGroups.SPEC_ORDERED_COUNT_OFFSET, 0);
                Unsafe.putLong(address + NativeGroups.SPEC_CALLS_OFFSET, address + callsOffset);
                Unsafe.putLong(address + NativeGroups.SPEC_CALL_COUNT_OFFSET, callCount);
                Unsafe.putLong(address + NativeGroups.SPEC_IS_BACKWARD_OFFSET, 0);
                return NativeGroups.createSpec(address, Unsafe.getNativeAllocator(MemoryTag.NATIVE_QUERY_PROGRAM));
            } finally {
                Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
            }
        }

        private void putRowColumn(long address, int column) {
            NativeColumns.putColumn(address, column, NativeExpressionLowering.valueType(rowsMetadata.getColumnType(column)));
        }
    }

    /**
     * Reads complete parts of a {@link FusedHorizonGroups} into {@link BatchView} using Rust's
     * {@code GroupReader}.
     */
    static final class GroupOutputReader {
        private final FusedHorizonGroups groups;
        private final boolean isKept;
        private final ObjList<SymbolTable> symbols = new ObjList<>();
        private long handle;
        private @Nullable SymbolTableSource input;

        GroupOutputReader(FusedHorizonGroups groups, boolean isKept) {
            this.groups = groups;
            this.isKept = isKept;
            groups.addReader(this);
        }

        void begin(int part) {
            if (handle == 0) {
                handle = groups.createReader();
            }
            NativeGroups.beginPart(handle, part);
        }

        void destroy() {
            if (handle != 0) {
                NativeGroups.destroyReader(handle);
                handle = 0;
            }
        }

        SymbolTable getSymbolTable(int columnIndex) {
            return symbols.getQuick(columnIndex);
        }

        boolean isKept() {
            return isKept;
        }

        SymbolTable newSymbolTable(int columnIndex) {
            assert input != null;
            return input.newSymbolTable(columnIndex);
        }

        boolean next(BatchView output) {
            final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
            final int progress = NativeTimeJoins.horizonAggReaderNext(handle, groups.getGroupingAddress(), rows.getAddress());
            final long batch = rows.getAddress();
            final int rowCount = NativeRowBatch.rowCount(batch);
            output.setRowCount(rowCount);
            if (rowCount > 0) {
                for (int i = 0, n = symbols.size(); i < n; i++) {
                    output.getColumn(i).ofDescriptor(NativeRowBatch.column(batch, i), rows.allocation, symbols.getQuick(i));
                }
                output.clearRowIds();
            }
            return progress == NativeRowBatch.PROGRESS_HAS_OUTPUT;
        }

        void open(SymbolTableSource input) {
            this.input = input;
            final RecordMetadata metadata = groups.getSpec().outputMetadata;
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                symbols.add(ColumnType.isSymbol(metadata.getColumnType(i)) ? input.newSymbolTable(i) : null);
            }
        }

        @Nullable Throwable release(@Nullable Throwable failure) {
            input = null;
            failure = Misc.freeObjListIfCloseableBestEffort(failure, symbols);
            symbols.clear();
            return failure;
        }

        void renew() {
            if (handle != 0) {
                NativeGroups.renewReader(handle, groups.excessBytes());
            }
        }
    }

    /**
     * Single-consumer blocking operator (1T fast path and ungrouped {@code DirectSingle}): drains
     * {@link DriverSegment} via {@link DriverSegment#deliverLocally} (zero worker fibers on 1T) and
     * streams complete groups through {@link GroupOutputReader}.
     */
    private static final class Operator implements BatchOperator {
        private final FusedHorizonGroups groups;
        private final GroupOutputReader reader;
        private final DriverSegment segment;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private int part;
        private int partCount;

        private Operator(FusedHorizonGroups groups, DriverSegment segment) {
            this.groups = groups;
            this.groups.retain();
            this.segment = segment;
            this.reader = new GroupOutputReader(groups, true);
        }

        @Override
        public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
            circuitBreaker = open.getExecutionContext().getCircuitBreaker();
            partCount = -1;
            groups.openGrouping(open, segment.getActiveDriverCount());
            reader.open(segment);
            segment.deliverLocally(groups);
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(release(null));
            groups.close();
        }

        @Override
        public Progress execute(BatchView input, BatchView output) {
            assert false : "fused horizon aggregate delivers through local sinks";
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }

        @Override
        public Progress finish(BatchView output) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            if (partCount < 0) {
                partCount = groups.getPartCount();
                part = 0;
                if (partCount > 0) {
                    reader.begin(0);
                }
            }
            if (part == partCount) {
                output.setRowCount(0);
                return Progress.FINISHED;
            }
            if (!reader.next(output) && ++part < partCount) {
                reader.begin(part);
            }
            return part < partCount ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
        }

        @Override
        public int getColumnCount() {
            return groups.getSpec().outputMetadata.getColumnCount();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return reader.getSymbolTable(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return reader.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            // Stop producer drivers before releasing shared grouping state.
            failure = segment.release(failure);
            return groups.release(reader.release(failure));
        }

        @Override
        public long reportedSize(long inputSize) {
            return groups.getSpec().isSingleGroup() ? 1 : -1;
        }

        @Override
        public long rowBound(long inputBound) {
            return groups.getSpec().getGroupBound(inputBound);
        }

        @Override
        public BatchTraits traits() {
            return BatchTraits.BLOCKING;
        }
    }

    /**
     * Parallel {@link ResultInput} over {@link FusedHorizonGroups}: prepares the producer segment
     * through {@link PipelineSink} and lets downstream drivers claim and read complete group parts.
     */
    private static final class Input extends ResultInput {
        private final FusedHorizonGroups groups;

        private Input(DriverSegment segment, FusedHorizonGroups groups) {
            super(segment);
            this.groups = groups;
            this.groups.retain();
        }

        @Override
        public boolean canOpenLate() {
            return true;
        }

        @Override
        public @Nullable Throwable closeResult(@Nullable Throwable failure) {
            return Misc.freeBestEffort(failure, groups);
        }

        @Override
        public int finishPrepare() {
            return groups.getPartCount();
        }

        @Override
        public DriverSource newDriverSource(int driver) {
            return new PartReader(driver == 0);
        }

        @Override
        public void openResult(BatchOpen open) throws SqlException {
            groups.openGrouping(open, segment.getActiveDriverCount());
        }

        @Override
        public @Nullable Throwable releaseResult(@Nullable Throwable failure) {
            return groups.release(failure);
        }

        @Override
        public long rowBound() {
            return groups.getSpec().getGroupBound(segment.rowBound());
        }

        @Override
        public PipelineSink sink() {
            return groups;
        }

        private final class PartReader extends ResultInput.Reader {
            private final GroupOutputReader reader;

            private PartReader(boolean isKept) {
                super(groups.getSpec().outputMetadata.getColumnCount());
                this.reader = new GroupOutputReader(groups, isKept);
            }

            @Override
            public void beginPart(int part) {
                reader.begin(part);
            }

            @Override
            public SymbolTable getSymbolTable(int columnIndex) {
                return reader.getSymbolTable(columnIndex);
            }

            @Override
            public SymbolTable newSymbolTable(int columnIndex) {
                return reader.newSymbolTable(columnIndex);
            }

            @Override
            public void openReader(BatchOpen open) {
                reader.open(segment);
            }

            @Override
            public boolean readNext(BatchView output) {
                return reader.next(output);
            }

            @Override
            public @Nullable Throwable releaseReader(@Nullable Throwable failure) {
                return reader.release(failure);
            }
        }
    }

    /**
     * Physical operator wrapper for the single-consumer {@link Operator}.
     */
    public static final class PhysicalReader extends PhysicalOperator<BatchOperator> {
        private final Handle<FusedHorizonGroups> groupsHandle;
        private final Handle<DriverSegment> segmentHandle;

        public PhysicalReader(Handle<FusedHorizonGroups> groupsHandle, Handle<DriverSegment> segmentHandle) {
            super(BatchTraits.BLOCKING);
            this.groupsHandle = groupsHandle;
            this.segmentHandle = segmentHandle;
        }

        @Override
        public ExplainNode explain(ExplainNode input, int workers) {
            return explainOver(input, null, workers);
        }

        @Override
        protected BatchOperator build(ExecutionScope scope, int driver) {
            final FusedHorizonGroups groups = scope.get(groupsHandle);
            scope.onBuild(this, groups);
            return new Operator(groups, scope.get(segmentHandle));
        }
    }

    /**
     * Physical segment input wrapper for parallel {@link Input}.
     */
    public static final class PhysicalInput extends PhysicalSegmentInput {
        private final Handle<FusedHorizonGroups> groupsHandle;
        private final RecordMetadata metadata;
        private final PhysicalSegment segment;

        public PhysicalInput(PhysicalSegment segment, Handle<FusedHorizonGroups> groupsHandle, RecordMetadata metadata) {
            this.segment = segment;
            this.groupsHandle = groupsHandle;
            this.metadata = metadata;
        }

        @Override
        public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
            segment.addTo(graph, reader);
        }

        @Override
        public ExplainNode explain() {
            return explainOver(segment.explain(), null);
        }

        public RecordMetadata getMetadata() {
            return metadata;
        }

        @Override
        protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
            final DriverSegment rows = segment.instantiate(scope);
            try {
                final FusedHorizonGroups groups = scope.get(groupsHandle);
                scope.onBuild(this, groups);
                return new Input(rows, groups);
            } catch (Throwable th) {
                Misc.free(rows, th);
                throw th;
            }
        }

        @Override
        protected void freeOwned() {
            Misc.free(segment);
        }
    }
}
